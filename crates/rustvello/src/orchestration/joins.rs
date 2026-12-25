//! Stored joins: group, chain and chord without a waiting worker.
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
//!    and every later chain step as FAILED (never run, never queued) before
//!    it is marked failed, so joins waiting on those steps complete too.
//! 4. [`Orchestrator::sweep_joins`] (run with recovery) completes open joins
//!    whose members are all final: a crash between a member's final status
//!    and the join update, or a claim whose process died.

use std::future::Future;
use std::pin::Pin;

use rustvello_core::context::get_or_create_runner_context;
use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::failpoints;
use rustvello_core::publication::{PublicationRoute, SubmissionPublication};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinState, JoinStep};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::Orchestrator;

/// A claim older than this (seconds) belongs to a dead process when the
/// claim is retried outside the sweep; the sweep uses `runner_dead_after_seconds`.
const JOIN_CLAIM_STALE_SECONDS: u64 = 60;

/// Open joins examined per sweep; the rest wait for the next pass.
const JOIN_SWEEP_BATCH: usize = 500;

/// Key that marks an error description in the results of a `call` join
/// (the literal is repeated in `member_error`).
pub const JOIN_ERROR_KEY: &str = "rustvello_error";

/// Error type stored on a join step that never ran because the join failed.
pub(crate) const JOIN_MEMBER_FAILED_ERROR: &str = "JoinMemberFailed";

/// A boxed status change: a final status reports to joins, which may fail
/// more steps, so the call graph loops back here.
type StatusFuture<'a> =
    Pin<Box<dyn Future<Output = RustvelloResult<InvocationStatusRecord>> + Send + 'a>>;

/// Where a join (or a whole chain) stands.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum JoinOutcome {
    /// Members, or an earlier chain step, are still running: the final
    /// callback has not been submitted yet.
    Waiting,
    /// The final callback was submitted; follow this invocation.
    Submitted(InvocationId),
    /// A member ended without success under the `fail` policy; the callback
    /// never runs (it is stored as FAILED with a `JoinMemberFailed` error).
    /// The member's stored error is read with `StateBackend::get_error`.
    Failed {
        member: InvocationId,
        status: Option<InvocationStatus>,
    },
}

impl Orchestrator {
    /// Store a join and complete it at once when its members already finished.
    pub(crate) async fn register_join(&self, join: &JoinRecord) -> RustvelloResult<()> {
        self.backends.state_backend.create_join(join).await?;
        // Members that finished before the join existed never reported to it.
        let mut latest = None;
        for member in &join.members {
            if self.member_is_final(member).await {
                latest = self
                    .backends
                    .state_backend
                    .record_join_member_final(&join.join_id, member)
                    .await?;
            }
        }
        if let Some(record) = latest {
            if record.state.is_open() && record.all_finished() {
                self.complete_join(&record.join_id, JOIN_CLAIM_STALE_SECONDS)
                    .await?;
            }
        }
        Ok(())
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
            let Some(join) = self
                .backends
                .state_backend
                .record_join_member_final(&join_id, invocation_id)
                .await?
            else {
                continue;
            };
            if join.state.is_open() && join.all_finished() {
                self.complete_join(&join_id, JOIN_CLAIM_STALE_SECONDS)
                    .await?;
            }
        }
        Ok(())
    }

    /// Complete open joins whose members are all final. Returns how many
    /// joins this pass completed or failed.
    pub(crate) async fn sweep_joins(&self, app_config: &AppConfig) -> RustvelloResult<u32> {
        let open = self
            .backends
            .state_backend
            .get_open_joins(JOIN_SWEEP_BATCH)
            .await?;
        let mut finished = 0;
        for join_id in open {
            match self
                .sweep_one_join(&join_id, app_config.runner_dead_after_seconds)
                .await
            {
                Ok(true) => finished += 1,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(%join_id, "join sweep left the join for the next pass: {error}")
                }
            }
        }
        Ok(finished)
    }

    async fn sweep_one_join(
        &self,
        join_id: &JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<bool> {
        let Some(mut join) = self.backends.state_backend.get_join(join_id).await? else {
            return Ok(false);
        };
        for member in join.members.clone() {
            if join.finished.contains(&member) || !self.member_is_final(&member).await {
                continue;
            }
            if let Some(updated) = self
                .backends
                .state_backend
                .record_join_member_final(join_id, &member)
                .await?
            {
                join = updated;
            }
        }
        if !join.state.is_open() || !join.all_finished() {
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

        let mut results = Vec::with_capacity(join.members.len());
        for member in &join.members {
            let status = self
                .backends
                .invocation_control
                .get_invocation_status(member)
                .await?
                .status;
            if status == InvocationStatus::Success {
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
                tracing::info!(%join_id, %member, %status, "join failed: a member did not succeed");
                return Ok(true);
            }
            results.push(self.member_error(member, status).await);
        }

        let callback_id = join.callback_invocation_id();
        // The next chain link exists before its only member (this callback)
        // can finish, so the chain never misses that report.
        if let Some((next, rest)) = join.remaining_steps.split_first() {
            let next_join = JoinRecord::new(
                join_id.next_in_chain(),
                vec![callback_id.clone()],
                next.clone(),
                JoinFailurePolicy::Fail,
                rest.to_vec(),
            );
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
        self.publish_join_callback(&join.callback, &callback_id, arguments)
            .await?;
        failpoints::boundary("join.complete.submitted", join_id.as_str()).await?;
        self.backends
            .state_backend
            .finish_join(join_id, JoinState::Completed, None)
            .await?;
        Ok(true)
    }

    async fn member_is_final(&self, member: &InvocationId) -> bool {
        self.backends
            .invocation_control
            .get_invocation_status(member)
            .await
            .is_ok_and(|record| record.status.is_terminal())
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
        status: InvocationStatus,
    ) -> serde_json::Value {
        let stored = self
            .backends
            .state_backend
            .get_error(member)
            .await
            .ok()
            .flatten();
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
        let existing = match self
            .backends
            .invocation_control
            .get_invocation_status(invocation_id)
            .await
        {
            Ok(record) => Some(record.status),
            Err(RustvelloError::InvocationNotFound { .. }) => None,
            Err(error) => return Err(error),
        };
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
        self.store_registered(step, &invocation, &call, &runner_id)
            .await?;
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
        let registered = self
            .backends
            .state_backend
            .get_history(invocation_id)
            .await?
            .iter()
            .any(|h| h.status_record.status == InvocationStatus::Registered);
        if !registered {
            let record = self
                .backends
                .invocation_control
                .get_invocation_status(invocation_id)
                .await?;
            self.backends
                .state_backend
                .add_history(
                    &InvocationHistory::new(invocation_id.clone(), record, None)
                        .with_runner(runner_id.clone()),
                )
                .await?;
        }
        Ok(())
    }

    /// Store the callback of a failed join, and every later chain step, as
    /// FAILED: they never run, but joins that wait on them see them final.
    async fn fail_join_steps(
        &self,
        join: &JoinRecord,
        member: &InvocationId,
        status: InvocationStatus,
    ) -> RustvelloResult<()> {
        let cause = match self.backends.state_backend.get_error(member).await {
            Ok(Some(cause)) => format!(" (member error {}: {})", cause.error_type, cause.message),
            _ => String::new(),
        };
        let message = format!(
            "join {} failed: member {member} ended {status}; this step never ran{cause}",
            join.join_id
        );
        let error = TaskError {
            error_type: JOIN_MEMBER_FAILED_ERROR.to_owned(),
            message,
            traceback: None,
        };
        let steps = std::iter::once(&join.callback).chain(&join.remaining_steps);
        for (link, step) in steps.enumerate() {
            let step_id = join.join_id.nth_in_chain(link).callback_invocation_id();
            self.fail_join_step(step, &step_id, &error).await?;
        }
        Ok(())
    }

    /// Create one never-run step as FAILED; resumes a walk a crash cut short
    /// and leaves a step that is already final.
    ///
    /// Never routed. FAILED is reached as REGISTERED, PENDING,
    /// PENDING_RECOVERY, FAILED, the shortest path the status machine allows.
    /// The error is stored first, so recovery leaves a step stuck on the way.
    async fn fail_join_step(
        &self,
        step: &JoinStep,
        invocation_id: &InvocationId,
        error: &TaskError,
    ) -> RustvelloResult<()> {
        let existing = match self
            .backends
            .invocation_control
            .get_invocation_status(invocation_id)
            .await
        {
            Ok(record) => Some(record.status),
            Err(RustvelloError::InvocationNotFound { .. }) => None,
            Err(error) => return Err(error),
        };
        if matches!(existing, Some(status) if status.is_terminal()) {
            return Ok(());
        }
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
        self.backends
            .state_backend
            .store_error(invocation_id, error)
            .await?;
        let mut current = existing.unwrap_or(InvocationStatus::Registered);
        loop {
            let next = match current {
                InvocationStatus::Registered => InvocationStatus::Pending,
                InvocationStatus::Pending => InvocationStatus::PendingRecovery,
                InvocationStatus::PendingRecovery => InvocationStatus::Failed,
                // Final, or moved by someone else: leave it.
                _ => return Ok(()),
            };
            // FAILED reports to the joins that wait on this step.
            current = self
                .set_status_boxed(invocation_id, next, &runner_id)
                .await?
                .status;
        }
    }

    fn set_status_boxed<'a>(
        &'a self,
        invocation_id: &'a InvocationId,
        status: InvocationStatus,
        runner_id: &'a RunnerId,
    ) -> StatusFuture<'a> {
        Box::pin(self.set_invocation_status(invocation_id, status, runner_id))
    }

    /// Whether this invocation is a join step stored as never run (recovery
    /// leaves it to the join sweep instead of queueing it).
    pub(crate) async fn is_unrun_join_step(&self, invocation_id: &InvocationId) -> bool {
        self.backends
            .state_backend
            .get_error(invocation_id)
            .await
            .ok()
            .flatten()
            .is_some_and(|error| error.error_type == JOIN_MEMBER_FAILED_ERROR)
    }

    /// The link a chain has reached: its first that is not completed, else its
    /// last. A plain join is its own only link.
    async fn current_link(&self, join_id: &JoinId) -> RustvelloResult<Option<JoinRecord>> {
        let mut current = join_id.clone();
        loop {
            // The next chain link is created when the previous one completes.
            let Some(join) = self.backends.state_backend.get_join(&current).await? else {
                return Ok(None);
            };
            if join.state != JoinState::Completed || join.remaining_steps.is_empty() {
                return Ok(Some(join));
            }
            current = current.next_in_chain();
        }
    }

    /// Where the join `join_id` stands; a chain is followed to its last link.
    pub async fn join_outcome(&self, join_id: &JoinId) -> RustvelloResult<JoinOutcome> {
        let Some(join) = self.current_link(join_id).await? else {
            return Ok(JoinOutcome::Waiting);
        };
        match join.state {
            JoinState::Waiting | JoinState::Claimed => Ok(JoinOutcome::Waiting),
            JoinState::Failed => {
                let member = join
                    .failed_member
                    .clone()
                    .unwrap_or_else(|| join.members.first().cloned().unwrap_or_default());
                let status = self
                    .backends
                    .invocation_control
                    .get_invocation_status(&member)
                    .await
                    .ok()
                    .map(|record| record.status);
                Ok(JoinOutcome::Failed { member, status })
            }
            JoinState::Completed => Ok(JoinOutcome::Submitted(join.callback_invocation_id())),
        }
    }

    /// The runs that hold up the final callback of `join_id` now: the unfinished
    /// members of the link it has reached, then the callback itself.
    pub(super) async fn open_join_runs(
        &self,
        join_id: &JoinId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let Some(join) = self.current_link(join_id).await? else {
            return Ok(Vec::new());
        };
        Ok(match join.state {
            JoinState::Waiting | JoinState::Claimed => join
                .members
                .iter()
                .filter(|member| !join.finished.contains(member))
                .cloned()
                .collect(),
            JoinState::Completed => vec![join.callback_invocation_id()],
            JoinState::Failed => Vec::new(),
        })
    }

    /// The first stored join that waits on `invocation_id`, if any.
    pub async fn join_of_member(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<JoinId>> {
        Ok(self
            .backends
            .state_backend
            .get_member_joins(invocation_id)
            .await?
            .into_iter()
            .next())
    }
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
