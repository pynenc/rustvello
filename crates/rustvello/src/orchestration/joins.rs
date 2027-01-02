//! Stored joins: what `then` and `when_all` start, with no worker waiting.
//!
//! Protocol (no lost and no repeated callback):
//!
//! 1. [`Orchestrator::register_join`] stores the join, then reads the
//!    members' current statuses and records those already final. A member's
//!    final status is written *before* its process looks up its joins, and
//!    the join is written *before* its creator reads the statuses, so one of
//!    the two always sees the other.
//! 2. When a member reaches a final status, [`Orchestrator::report_join_member_final`]
//!    adds it to the finished set of every join it belongs to.
//! 3. The process that sees the set complete claims the join, submits the
//!    callback under an invocation id derived from the join id, then marks
//!    the join completed. A repeated completion finds the callback already
//!    submitted and submits nothing. A join that fails stores its callback
//!    and the steps after it as FAILED (never run, never queued) before
//!    it is marked failed, so joins waiting on those steps complete too.
//! 4. [`Orchestrator::sweep_joins`] (by the process that has the turn) completes open
//!    joins whose members are all final: a crash between a member's final status
//!    and the join update, or a claim whose process died. A join that stays open holds
//!    up no later one: the next pass goes on behind those that this one left.
//! 5. A step can be cancelled before it starts. The cancelled step is written to
//!    the join while nobody has claimed it, so either the canceller or the
//!    process that starts the step decides, never both. Then it is stored as
//!    CANCELLED by the canceller, or by the completion if the canceller died.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;

use rustvello_core::context::get_or_create_runner_context;
use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::failpoints;
use rustvello_core::join::{status_before_start, JoinProgress};
use rustvello_core::publication::{PublicationRoute, SubmissionPublication};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinState, JoinStep};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::{queue_note, Orchestrator};

/// A claim older than this (seconds) belongs to a dead process when the
/// claim is retried outside the sweep; the sweep uses `runner_dead_after_seconds`.
const JOIN_CLAIM_STALE_SECONDS: u64 = 60;

/// Joins that the sweep gets with one read, besides those it goes past.
const JOIN_SWEEP_BATCH: usize = 500;

/// Joins that stay as they are after which a pass ends.
const JOINS_LEFT_PER_PASS: usize = 2000;

/// Key that marks an error description in the results of a `call` join
/// (the literal is repeated in `member_error`).
pub const JOIN_ERROR_KEY: &str = "rustvello_error";

/// Error type stored on a step that never ran because a run before it did not succeed.
pub const EARLIER_RUN_FAILED: &str = "EarlierRunFailed";

/// Error type of a run that ended and was removed before the join could start its step.
const REMOVED: &str = "InvocationRemoved";

/// Error type stored on a step that was cancelled before it started.
const CANCELLED_BEFORE_START: &str = "CancelledBeforeStart";

/// A boxed status change: a final status reports to joins, which may fail
/// more steps, so the call graph loops back here.
type StatusFuture<'a> =
    Pin<Box<dyn Future<Output = RustvelloResult<InvocationStatusRecord>> + Send + 'a>>;

impl Orchestrator {
    /// Store a join and complete it at once when its members already finished.
    pub(crate) async fn register_join(&self, join: &JoinRecord) -> RustvelloResult<()> {
        self.backends.state_backend.create_join(join).await?;
        // Members that finished before the join existed never reported to it.
        let progress = match self.record_ended(&join.join_id, &join.members).await {
            Ok(progress) => progress,
            Err(error) => {
                // The join is stored, so the caller has what it asked for.
                tracing::warn!(join_id = %join.join_id, "members of a new join not checked; the maintenance sweep completes the join: {error}");
                return Ok(());
            }
        };
        if progress.is_some_and(JoinProgress::is_ready) {
            self.complete_join(&join.join_id, JOIN_CLAIM_STALE_SECONDS)
                .await?;
        }
        Ok(())
    }

    /// Report those of `members` that have ended to the join. `None`: none has.
    async fn record_ended(
        &self,
        join_id: &JoinId,
        members: &[InvocationId],
    ) -> RustvelloResult<Option<JoinProgress>> {
        let statuses = self.statuses_of(members).await?;
        let mut progress = None;
        for member in members {
            if statuses
                .get(member)
                .is_some_and(InvocationStatus::is_terminal)
            {
                progress = self
                    .backends
                    .state_backend
                    .record_join_member_final(join_id, member)
                    .await?;
            }
        }
        Ok(progress)
    }

    /// Record a member's final status in each join it belongs to.
    ///
    /// Never fails the caller: the member's status is already stored and the
    /// sweep repairs a join this update missed.
    pub(crate) async fn report_join_member_final(&self, invocation_id: &InvocationId) {
        if let Err(error) = self.try_report_join_member_final(invocation_id).await {
            tracing::warn!(
                %invocation_id,
                "join update failed; the maintenance sweep completes the join: {error}"
            );
        }
    }

    async fn try_report_join_member_final(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        failpoints::boundary("join.member_final", invocation_id.as_str()).await?;
        let joins = self
            .backends
            .state_backend
            .get_member_joins(invocation_id)
            .await?;
        for join_id in joins {
            let progress = self
                .backends
                .state_backend
                .record_join_member_final(&join_id, invocation_id)
                .await?;
            if progress.is_some_and(JoinProgress::is_ready) {
                self.complete_join(&join_id, JOIN_CLAIM_STALE_SECONDS)
                    .await?;
            }
        }
        Ok(())
    }

    /// Complete open joins whose members are all final. Returns how many
    /// joins this pass completed or failed.
    pub(crate) async fn sweep_joins(&self, app_config: &AppConfig) -> RustvelloResult<u32> {
        // Where the statuses are in another store than the joins, the store of the joins
        // does not know which members ended: each open one is looked at.
        let is_one_store = self.publication()?.is_some();
        let joins = &self.backends.state_backend;
        // The lists begin with the oldest join. Those that the last pass left are at the
        // front; if one of them is gone since, a later one waits for the next way round.
        let mut left = self.joins_left.load(Ordering::Relaxed);
        let mut left_now = 0;
        let mut finished = 0;
        while left_now < JOINS_LEFT_PER_PASS {
            let most = left + JOIN_SWEEP_BATCH;
            let listed = if is_one_store {
                joins.ready_joins(most).await?
            } else {
                joins.get_open_joins(most).await?
            };
            let fresh = listed.get(left..).unwrap_or_default();
            let mut done = 0;
            let stale_after = app_config.runner_dead_after_seconds;
            let swept = self
                .at_once
                .each(fresh, |id| self.sweep_one_join(id, stale_after))
                .await;
            for (join_id, swept) in fresh.iter().zip(swept) {
                match swept {
                    Ok(true) => done += 1,
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(%join_id, "join sweep left the join for the next pass: {error}")
                    }
                }
            }
            finished += done;
            left_now += fresh.len() - done;
            let is_end = fresh.len() < JOIN_SWEEP_BATCH;
            left = if is_end { 0 } else { most - done };
            self.joins_left.store(left, Ordering::Relaxed);
            if is_end {
                break;
            }
        }
        Ok(u32::try_from(finished).unwrap_or(u32::MAX))
    }

    async fn sweep_one_join(
        &self,
        join_id: &JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<bool> {
        let Some(join) = self.backends.state_backend.get_join(join_id).await? else {
            return Ok(false);
        };
        let reported: HashSet<&InvocationId> = join.finished.iter().collect();
        let missing: Vec<InvocationId> = join
            .members
            .iter()
            .filter(|member| !reported.contains(member))
            .cloned()
            .collect();
        let progress = self
            .record_ended(join_id, &missing)
            .await?
            .unwrap_or_else(|| JoinProgress::from(&join));
        if !progress.is_ready() {
            return Ok(false);
        }
        self.complete_join(join_id, stale_after_seconds).await
    }

    /// Claim a join whose members are all final, then fail it or submit its
    /// callback. Returns whether this call finished the join.
    async fn complete_join(
        &self,
        join_id: &JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<bool> {
        failpoints::boundary("join.complete.before_claim", join_id.as_str()).await?;
        let Some(join) = self
            .backends
            .state_backend
            .claim_join(join_id, stale_after_seconds)
            .await?
        else {
            return Ok(false);
        };
        failpoints::boundary("join.complete.claimed", join_id.as_str()).await?;

        let callback_id = join.callback_invocation_id();
        let cancelled = join.cancelled_steps.contains(&callback_id);
        if cancelled && join.remaining_steps.is_empty() {
            self.store_cancelled_step(&join.callback, &callback_id)
                .await?;
            self.backends
                .state_backend
                .finish_join(join_id, JoinState::Completed, None)
                .await?;
            return Ok(true);
        }

        let statuses = self.statuses_of(&join.members).await?;
        let mut results = Vec::with_capacity(join.members.len());
        for member in &join.members {
            // `None`: it ended, and was removed since.
            let status = statuses.get(member).copied();
            if status == Some(InvocationStatus::Success) {
                results.push(self.member_result(member).await?);
                continue;
            }
            if join.on_member_failure == JoinFailurePolicy::Fail {
                // Before the join is marked failed, so a crash here is
                // replayed through the stale claim.
                self.fail_join_steps(&join, member, status).await?;
                failpoints::boundary("join.complete.steps_failed", join_id.as_str()).await?;
                self.backends
                    .state_backend
                    .finish_join(join_id, JoinState::Failed, Some(member))
                    .await?;
                tracing::info!(%join_id, %member, ?status, "join failed: a member did not succeed");
                return Ok(true);
            }
            results.push(self.member_error(member, status).await);
        }

        // The next join exists before its only member (this callback) can
        // finish, so it never misses that report.
        if let Some((next, rest)) = join.remaining_steps.split_first() {
            let mut next_join = JoinRecord::new(
                join_id.next_in_chain(),
                vec![callback_id.clone()],
                next.clone(),
                JoinFailurePolicy::Fail,
                rest.to_vec(),
            );
            next_join.cancelled_steps.clone_from(&join.cancelled_steps);
            self.backends.state_backend.create_join(&next_join).await?;
        }
        let mut arguments = SerializedArguments::new();
        for (key, value) in &join.callback.kwargs {
            arguments.insert(key.clone(), value.clone());
        }
        let value = if join.callback.single_result && results.len() == 1 {
            results.swap_remove(0)
        } else {
            serde_json::Value::Array(results)
        };
        arguments.insert(join.callback.arg_name.clone(), value.to_string());
        if cancelled {
            self.store_cancelled_step(&join.callback, &callback_id)
                .await?;
        } else {
            self.publish_join_callback(&join.callback, &callback_id, arguments)
                .await?;
        }
        failpoints::boundary("join.complete.submitted", join_id.as_str()).await?;
        self.backends
            .state_backend
            .finish_join(join_id, JoinState::Completed, None)
            .await?;
        if cancelled {
            // It was final before the next join existed, so it never reported there.
            Box::pin(self.report_join_member_final(&callback_id)).await;
        }
        Ok(true)
    }

    /// A member's result, opened from the payload store when stored.
    async fn member_result(&self, member: &InvocationId) -> RustvelloResult<serde_json::Value> {
        let Some(payload) = self.backends.state_backend.get_result(member).await? else {
            return Ok(serde_json::Value::Null);
        };
        let raw = self.backends.payloads.open_shared(&payload).await?;
        Ok(serde_json::from_str(&raw)
            .unwrap_or_else(|_| serde_json::Value::String(raw.to_string())))
    }

    /// Error description passed to a `call` callback in place of a result.
    async fn member_error(
        &self,
        member: &InvocationId,
        status: Option<InvocationStatus>,
    ) -> serde_json::Value {
        let Some(status) = status else {
            let error = TaskError {
                error_type: REMOVED.to_owned(),
                message: removed_text(member),
                traceback: None,
            };
            return failed_run_value(member, InvocationStatus::Failed, Some(error));
        };
        let stored = self
            .backends
            .state_backend
            .get_error(member)
            .await
            .ok()
            .flatten();
        failed_run_value(member, status, stored)
    }

    /// Submit the callback under its derived id; a no-op when an earlier
    /// attempt already did. Everything submitted is derived from the join,
    /// so a replay is identical to the first submission.
    async fn publish_join_callback(
        &self,
        step: &JoinStep,
        invocation_id: &InvocationId,
        arguments: SerializedArguments,
    ) -> RustvelloResult<()> {
        // The joined results can be large: sealed like any argument.
        let call = self
            .backends
            .payloads
            .seal_call_for(
                invocation_id.as_str(),
                CallDTO::new(step.task_id.clone(), arguments),
            )
            .await?;
        let existing = self.status_if_exists(invocation_id).await?;
        let invocation = callback_invocation(step, invocation_id, &call);
        let caller = get_or_create_runner_context();
        let runner_id = caller.runner_id.clone();

        if let Some(publication) = self.publication()? {
            if existing.is_none() {
                let created = publication
                    .submit(SubmissionPublication {
                        invocation,
                        call: call.clone(),
                        runner_id: runner_id.clone(),
                        runner_context: Some(StoredRunnerContext::from_runtime(&caller)),
                        workflow_root: step.workflow_root,
                        cc_arguments: None,
                        // The task's options are not known here: it joins later.
                        rate: None,
                        route: PublicationRoute {
                            queue: step.queue.clone(),
                            priority: step.priority,
                        },
                    })
                    .await?;
                if created {
                    self.report_published_status(
                        invocation_id,
                        &runner_id,
                        InvocationStatus::Registered,
                        &step.task_id,
                        call.serialized_arguments.0.clone(),
                    )
                    .await?;
                }
            }
            return Ok(());
        }

        // Ordered writes, each idempotent for this id (as for trigger runs).
        // Past Registered the callback is published; while Registered the
        // remaining writes are repeated, and a repeated route is dropped at
        // retrieval because the status can no longer become Pending.
        match existing {
            Some(status) if status != InvocationStatus::Registered => return Ok(()),
            Some(_) => {}
            None => {
                self.backends
                    .invocation_control
                    .register_invocation_with_id(invocation_id, &call, Some(&runner_id))
                    .await?;
            }
        }
        failpoints::boundary("join.callback.registered", invocation_id.as_str()).await?;
        self.store_registered(step, &invocation, &call, &runner_id)
            .await?;
        failpoints::boundary("join.callback.stored", invocation_id.as_str()).await?;
        self.backends
            .broker
            .route_invocation_with_options(
                invocation_id,
                Some(&step.task_id),
                &step.queue,
                step.priority,
            )
            .await
    }

    /// State records of a registered join step, each write idempotent:
    /// invocation, workflow run and the `Registered` history entry.
    async fn store_registered(
        &self,
        step: &JoinStep,
        invocation: &InvocationDTO,
        call: &CallDTO,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        let invocation_id = &invocation.invocation_id;
        self.backends
            .state_backend
            .upsert_invocation(invocation, call)
            .await?;
        if let Some(workflow) = invocation.workflow.as_ref().filter(|_| step.workflow_root) {
            self.backends
                .state_backend
                .store_workflow_run(workflow)
                .await?;
        }
        if !self.has_history(invocation_id).await? {
            let record = self
                .backends
                .invocation_control
                .get_invocation_status(invocation_id)
                .await?;
            self.backends
                .state_backend
                .add_history(
                    &InvocationHistory::new(invocation_id.clone(), record, queue_note(&step.queue))
                        .with_runner(runner_id.clone()),
                )
                .await?;
        }
        Ok(())
    }

    /// Store the callback of a failed join, and the steps after it, as
    /// FAILED: they never run, but joins that wait on them see them final.
    async fn fail_join_steps(
        &self,
        join: &JoinRecord,
        member: &InvocationId,
        status: Option<InvocationStatus>,
    ) -> RustvelloResult<()> {
        let error = TaskError {
            error_type: EARLIER_RUN_FAILED.to_owned(),
            message: self.why_step_never_ran(member, status).await,
            traceback: None,
        };
        for (step_id, step) in join.steps() {
            if join.cancelled_steps.contains(&step_id) {
                self.store_cancelled_step(step, &step_id).await?;
            } else {
                self.store_unrun_step(step, &step_id, &error, InvocationStatus::Failed)
                    .await?;
            }
        }
        Ok(())
    }

    async fn why_step_never_ran(
        &self,
        member: &InvocationId,
        status: Option<InvocationStatus>,
    ) -> String {
        let Some(status) = status else {
            return format!("this step never ran: {}", removed_text(member));
        };
        let state = &self.backends.state_backend;
        let error = state.get_error(member).await.ok().flatten();
        let task_id = state
            .get_invocation(member)
            .await
            .ok()
            .map(|run| run.task_id);
        why_step_never_ran(member, task_id.as_ref(), status, error)
    }

    async fn store_cancelled_step(
        &self,
        step: &JoinStep,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        let error = TaskError {
            error_type: CANCELLED_BEFORE_START.to_owned(),
            message: "cancelled before it started".to_owned(),
            traceback: None,
        };
        self.store_unrun_step(step, invocation_id, &error, InvocationStatus::Cancelled)
            .await
    }

    /// Create one step that never runs, as `end` (FAILED or CANCELLED); resumes a
    /// walk a crash cut short and leaves a step that is already final.
    ///
    /// Never routed. FAILED is reached as REGISTERED, PENDING,
    /// PENDING_RECOVERY, FAILED, the shortest path the status machine allows.
    /// The error is stored first, so recovery leaves a step stuck on the way.
    async fn store_unrun_step(
        &self,
        step: &JoinStep,
        invocation_id: &InvocationId,
        error: &TaskError,
        end: InvocationStatus,
    ) -> RustvelloResult<()> {
        let existing = self.status_if_exists(invocation_id).await?;
        if matches!(existing, Some(status) if status.is_terminal()) {
            return Ok(());
        }
        self.backends
            .state_backend
            .store_error(invocation_id, error)
            .await?;
        let runner_id = get_or_create_runner_context().runner_id;
        if matches!(existing, None | Some(InvocationStatus::Registered)) {
            let mut arguments = SerializedArguments::new();
            for (key, value) in &step.kwargs {
                arguments.insert(key.clone(), value.clone());
            }
            let call = self
                .backends
                .payloads
                .seal_call_for(
                    invocation_id.as_str(),
                    CallDTO::new(step.task_id.clone(), arguments),
                )
                .await?;
            if existing.is_none() {
                self.backends
                    .invocation_control
                    .register_invocation_with_id(invocation_id, &call, Some(&runner_id))
                    .await?;
            }
            let invocation = callback_invocation(step, invocation_id, &call);
            self.store_registered(step, &invocation, &call, &runner_id)
                .await?;
        }
        failpoints::boundary("join.step.registered", invocation_id.as_str()).await?;
        let mut current = existing.unwrap_or(InvocationStatus::Registered);
        loop {
            let next = match (current, end) {
                (status, _) if status.is_terminal() => return Ok(()),
                (_, InvocationStatus::Cancelled) => InvocationStatus::Cancelled,
                (InvocationStatus::Registered, _) => InvocationStatus::Pending,
                (InvocationStatus::Pending, _) => InvocationStatus::PendingRecovery,
                (InvocationStatus::PendingRecovery, _) => InvocationStatus::Failed,
                // Moved by someone else: leave it.
                _ => return Ok(()),
            };
            // The final status reports to the joins that wait on this step.
            current = match self.set_status_boxed(invocation_id, next, &runner_id).await {
                Ok(record) => record.status,
                // Somebody else moved it at the same moment.
                Err(
                    error @ (RustvelloError::InvalidStatusTransition { .. }
                    | RustvelloError::StatusRaceCondition { .. }),
                ) => match self.status_if_exists(invocation_id).await? {
                    Some(status) if status.is_terminal() => return Ok(()),
                    _ => return Err(error),
                },
                Err(error) => return Err(error),
            };
        }
    }

    async fn status_if_exists(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<InvocationStatus>> {
        match self
            .backends
            .invocation_control
            .get_invocation_status(invocation_id)
            .await
        {
            Ok(record) => Ok(Some(record.status)),
            Err(RustvelloError::InvocationNotFound { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The status of any run; a step whose runs before it have not ended is
    /// `Pending`.
    pub async fn run_status(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<InvocationStatus> {
        match self
            .backends
            .invocation_control
            .get_invocation_status(invocation_id)
            .await
        {
            Ok(record) => Ok(record.status),
            Err(error) => {
                status_before_start(&*self.backends.state_backend, invocation_id, error).await
            }
        }
    }

    /// Cancel a step that has not started. `false` when it is being started or
    /// has just started: look at its status again.
    pub(super) async fn cancel_unstarted_step(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        let not_found = || RustvelloError::InvocationNotFound {
            invocation_id: invocation_id.clone(),
        };
        let join = self
            .join_before(invocation_id)
            .await?
            .ok_or_else(not_found)?;
        let steps = join.steps();
        let Some((_, step)) = steps.iter().find(|(id, _)| id == invocation_id) else {
            return Ok(false);
        };
        let state = &self.backends.state_backend;
        if !state.cancel_join_step(&join.join_id, invocation_id).await? {
            return Ok(false);
        }
        failpoints::boundary("join.step.cancelled", invocation_id.as_str()).await?;
        self.store_cancelled_step(step, invocation_id).await?;
        Ok(true)
    }

    /// The join that has to end before the step `invocation_id` can start: the
    /// one its line of steps has reached.
    async fn join_before(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<JoinRecord>> {
        let state = &self.backends.state_backend;
        let key = JoinRecord::step_key(invocation_id);
        match state.first_member_joins(&key, 1).await?.first() {
            Some(join_id) => self.current_link(join_id).await,
            None => Ok(None),
        }
    }

    /// The runs that hold up these steps now: every unfinished run before them
    /// that exists. A worker lends its slot to them.
    pub(crate) async fn runs_before(
        &self,
        steps: &[InvocationId],
    ) -> RustvelloResult<Vec<InvocationId>> {
        let mut runs = Vec::new();
        let mut seen: HashSet<InvocationId> = steps.iter().cloned().collect();
        let mut unstarted = steps.to_vec();
        while !unstarted.is_empty() {
            let mut members = Vec::new();
            for step in &unstarted {
                let Some(join) = self.join_before(step).await? else {
                    continue;
                };
                if !join.state.is_open() {
                    // Started since we looked.
                    runs.push(step.clone());
                    continue;
                }
                let finished: HashSet<&InvocationId> = join.finished.iter().collect();
                let open = join.members.iter().filter(|m| !finished.contains(m));
                members.extend(open.filter(|m| seen.insert((*m).clone())).cloned());
            }
            let statuses = self.statuses_of(&members).await?;
            (members, unstarted) = members
                .into_iter()
                .partition(|id| statuses.contains_key(id));
            runs.append(&mut members);
        }
        Ok(runs)
    }

    fn set_status_boxed<'a>(
        &'a self,
        invocation_id: &'a InvocationId,
        status: InvocationStatus,
        runner_id: &'a RunnerId,
    ) -> StatusFuture<'a> {
        Box::pin(self.set_invocation_status(invocation_id, status, runner_id))
    }

    /// The join a line of steps has reached: its first that is not completed, else
    /// its last. With one step, `join_id` itself.
    async fn current_link(&self, join_id: &JoinId) -> RustvelloResult<Option<JoinRecord>> {
        let mut current = join_id.clone();
        loop {
            // The next join is created when the previous one completes.
            let Some(join) = self.backends.state_backend.get_join(&current).await? else {
                return Ok(None);
            };
            if join.state != JoinState::Completed || join.remaining_steps.is_empty() {
                return Ok(Some(join));
            }
            current = current.next_in_chain();
        }
    }
}

/// Whether a run with this error is a join step that never runs. Recovery leaves it to
/// the join sweep instead of queueing it.
pub(super) fn is_unrun_step(error: &TaskError) -> bool {
    [EARLIER_RUN_FAILED, CANCELLED_BEFORE_START].contains(&error.error_type.as_str())
}

/// The invocation record of a join step, under its derived id.
fn callback_invocation(
    step: &JoinStep,
    invocation_id: &InvocationId,
    call: &CallDTO,
) -> InvocationDTO {
    if step.workflow_root {
        InvocationDTO::with_workflow(
            invocation_id.clone(),
            step.task_id.clone(),
            call.call_id.clone(),
            None,
            WorkflowIdentity::root(invocation_id.clone(), step.task_id.clone()),
        )
    } else {
        InvocationDTO::new(
            invocation_id.clone(),
            step.task_id.clone(),
            call.call_id.clone(),
        )
    }
}

fn removed_text(member: &InvocationId) -> String {
    format!("run {member} was removed before the steps after it began, so nobody knows its result")
}

/// What a `call` step gets in the place of the result of a run that did not succeed.
pub(crate) fn failed_run_value(
    member: &InvocationId,
    status: InvocationStatus,
    stored: Option<TaskError>,
) -> serde_json::Value {
    let (error_type, message) = match (stored, status) {
        (Some(error), _) => (error.error_type, error.message),
        (None, InvocationStatus::Cancelled) => (
            "InvocationCancelled".to_owned(),
            "invocation was cancelled".to_owned(),
        ),
        (None, InvocationStatus::ConcurrencyControlledFinal) => (
            "ConcurrencyControlled".to_owned(),
            "invocation was not run because of concurrency control".to_owned(),
        ),
        (None, other) => (other.to_string(), format!("invocation ended {other}")),
    };
    serde_json::json!({
        "rustvello_error": {
            "invocation_id": member.as_str(),
            "status": status.to_string(),
            "error_type": error_type,
            "message": message,
        }
    })
}

/// Names the run that did not succeed and its error. A step that never ran
/// itself hands on the reason it has, so the first error reaches the end.
pub(crate) fn why_step_never_ran(
    member: &InvocationId,
    task_id: Option<&TaskId>,
    status: InvocationStatus,
    error: Option<TaskError>,
) -> String {
    let ended = match (error, status) {
        (Some(error), InvocationStatus::Failed) => {
            if error.error_type == EARLIER_RUN_FAILED {
                return error.message;
            }
            if error.message.starts_with(&format!("{}:", error.error_type)) {
                format!("failed with {}", error.message)
            } else {
                format!("failed with {error}")
            }
        }
        (_, InvocationStatus::Cancelled) => "was cancelled".to_owned(),
        (_, other) => format!("ended {other}"),
    };
    let task = task_id.map_or_else(
        || "an earlier run".to_owned(),
        |id| format!("{}.{}", id.module(), id.name()),
    );
    format!("this step never ran, because {task} (run {member}) {ended}")
}
