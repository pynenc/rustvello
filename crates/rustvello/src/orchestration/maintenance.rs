//! Recovery and runner maintenance use cases.
//!
//! A recovery pass re-queues invocations whose runner died (stale `Running`)
//! or that waited too long (stale `Pending`). One process does it for all (see
//! `turns.rs`), page by page until no lost run is left. Three rules keep a pass from
//! orphaning work:
//!
//! - the route is resolved **before** any status is written, so a task this
//!   process does not know is left untouched for a runner that knows it;
//! - one invocation's error is logged and the pass continues with the next;
//! - invocations left in `RUNNING_RECOVERY` / `PENDING_RECOVERY` (a recovery
//!   interrupted between its two writes) are picked up again once stale.
//!
//! The list of lost runs is a hint. Whoever writes looks again: a store with a
//! publication in the same step as the change, the others right before it.
//!
//! An invocation whose worker died more often than its limit allows fails with
//! `RecoveryLimitExceeded` instead of being re-queued forever. The limit is
//! the task's `max_recoveries` when set (`0`: never recovered, so the body
//! runs at most once), else the app's `max_invocation_recoveries` (`0`: no
//! limit). It is read from the task catalog, also for foreign tasks. A run that was
//! only `Pending` never began, so taking it back costs nothing of the limit.
//!
//! A pass also queues the runs that a process noted and did not queue before it died
//! (see `queueing.rs`).
//!
//! The other sweep, [`Orchestrator::sweep_joins_and_parked`], takes back concurrency
//! places lost in a crash, wakes the runs parked for them, and completes stored joins
//! (see `joins.rs`): an open join whose members are all final gets its callback
//! submitted exactly once.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::failpoints::grace;
use rustvello_core::orchestrator::PLACE_GRACE;
use rustvello_core::page::{PageSize, StaleRun, MAX_BATCH_IDS};
use rustvello_core::publication::{PublicationChange, PublicationRoute, RuntimePublication};
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::InvocationStatus;
use rustvello_proto::trigger::{ConditionContext, StatusContext};

use crate::task_catalog::TaskCatalog;

use super::joins::is_unrun_step;
use super::Orchestrator;

/// Error type stored on an invocation that reached the recovery limit.
pub(crate) const RECOVERY_LIMIT_ERROR: &str = "RecoveryLimitExceeded";

/// Lost places taken back per pass; the rest wait for the next one.
const STALE_PLACES_PER_PASS: usize = 500;

/// Errors of single runs that the summary line of a pass names.
const ERRORS_SHOWN: usize = 5;

/// What a recovery attempt did with one invocation.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RecoveryOutcome {
    /// Re-queued.
    Rerouted,
    /// Failed with `RecoveryLimitExceeded`.
    Failed,
    /// Not stale any more, or changed by someone else; nothing done.
    Skipped,
}

/// A run that needs a recovery: how the store listed it, and what was read about it.
pub(crate) struct LostRun<'a> {
    pub(crate) run: &'a StaleRun,
    /// Its status in the list.
    pub(crate) status: InvocationStatus,
    pub(crate) invocation: &'a InvocationDTO,
    /// How many workers died with it, this time included. 1 when no limit asks.
    pub(crate) losses: usize,
}

impl LostRun<'_> {
    /// Its body may have run. Otherwise a worker took it and never began.
    fn had_begun(&self) -> bool {
        had_begun(self.status)
    }

    /// A recovery wrote its first status and never its second.
    fn is_half_recovered(&self) -> bool {
        matches!(
            self.status,
            InvocationStatus::PendingRecovery | InvocationStatus::RunningRecovery
        )
    }

    fn recovery_status(&self) -> InvocationStatus {
        if self.had_begun() {
            InvocationStatus::RunningRecovery
        } else {
            InvocationStatus::PendingRecovery
        }
    }

    fn stale_after_seconds(&self, app_config: &AppConfig) -> u64 {
        stale_after_seconds(self.status, app_config)
    }
}

fn had_begun(status: InvocationStatus) -> bool {
    matches!(
        status,
        InvocationStatus::Running | InvocationStatus::RunningRecovery
    )
}

fn stale_after_seconds(status: InvocationStatus, app_config: &AppConfig) -> u64 {
    if had_begun(status) {
        app_config.runner_dead_after_seconds
    } else {
        app_config.max_pending_seconds
    }
}

/// What a pass did so far.
#[derive(Default)]
struct Pass {
    recovered: u32,
    failed: u32,
    left: usize,
    first_errors: Vec<String>,
}

impl Pass {
    fn leave(&mut self, invocation_id: &InvocationId, error: &dyn std::fmt::Display) {
        self.left += 1;
        if self.first_errors.len() < ERRORS_SHOWN {
            self.first_errors.push(format!("{invocation_id}: {error}"));
        }
    }

    fn log(&self) {
        if self.failed > 0 {
            tracing::error!(
                "recovery: {} invocation(s) failed with {RECOVERY_LIMIT_ERROR} (recovery limit reached)",
                self.failed
            );
        }
        if self.left > 0 {
            tracing::error!(
                "recovery: {} invocation(s) left for another runner or the next pass: {}{}",
                self.left,
                self.first_errors.join("; "),
                if self.left > self.first_errors.len() {
                    "; ..."
                } else {
                    ""
                }
            );
        }
    }
}

/// What a refused status write means here: another worker took the run back at the
/// same moment, or a user cancelled it. Nothing is left to do. Any other error stays
/// one.
fn already_moved_on(
    invocation_id: &InvocationId,
    error: RustvelloError,
) -> RustvelloResult<RecoveryOutcome> {
    match error {
        RustvelloError::InvalidStatusTransition { .. }
        | RustvelloError::OwnershipViolation { .. }
        | RustvelloError::StatusRaceCondition { .. } => {
            tracing::debug!(%invocation_id, %error, "recovery: the run already moved on");
            Ok(RecoveryOutcome::Skipped)
        }
        error => Err(error),
    }
}

impl Orchestrator {
    /// Recover all stale pending/running invocations and republish them once.
    ///
    /// Returns the number of invocations re-queued. Errors on single
    /// invocations do not stop the pass; they are logged at `ERROR` in one
    /// summary line (the first few named) and the pass goes on. The error is the first
    /// one of a list that could not be read; the pass went on with the others.
    pub(crate) async fn recover_stale_invocations(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_id: &RunnerId,
    ) -> RustvelloResult<u32> {
        // First: once a run has moved on, a change nobody reported is hard to find.
        if let Err(error) = self.sweep_trigger_reports().await {
            tracing::error!("recovery: status changes not reported to triggers: {error}");
        }
        if let Some(triggers) = self.trigger_manager() {
            if let Err(error) = triggers.trim_waiting_conditions().await {
                tracing::error!("recovery: old halves of triggers not removed: {error}");
            }
        }
        let mut pass = Pass::default();
        let mut unread = Ok(());
        for status in [
            InvocationStatus::Pending,
            InvocationStatus::Running,
            InvocationStatus::PendingRecovery,
            InvocationStatus::RunningRecovery,
        ] {
            let done = self
                .recover_all_in(status, app_config, task_catalog, runner_id, &mut pass)
                .await;
            unread = unread.and(done);
        }
        pass.log();
        // Runs whose status says that they are queued, and that nobody queued.
        if let Err(error) = self.sweep_noted_runs(app_config).await {
            tracing::error!("recovery: noted runs not queued: {error}");
        }
        unread.map(|()| pass.recovered)
    }

    /// Complete joins and wake parked runs where the process that had to do it died.
    /// Errors are logged: the next pass tries again.
    pub(crate) async fn sweep_joins_and_parked(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_id: &RunnerId,
    ) {
        if let Err(error) = self.take_back_stale_places(runner_id).await {
            tracing::error!("recovery: concurrency places not taken back: {error}");
        }
        // Parked runs: repair a park or a wake lost in a crash. No time
        // threshold: a key with a free place and a parked run is never right.
        if let Err(error) = self
            .sweep_parked_invocations(app_config, task_catalog, runner_id)
            .await
        {
            tracing::error!("recovery: parked-run sweep failed: {error}");
        }
        // Joins whose last member's report was lost (a crash between the
        // member's final status and the join update, or a dead claimer).
        if let Err(error) = self.sweep_joins(app_config).await {
            tracing::error!("recovery: join sweep failed: {error}");
        }
    }

    /// Take back concurrency places lost in a crash and hand them to parked runs,
    /// also to those of tasks this runner does not know.
    async fn take_back_stale_places(&self, runner_id: &RunnerId) -> RustvelloResult<()> {
        let tasks = self
            .backends
            .invocation_control
            .release_stale_places(grace(PLACE_GRACE), STALE_PLACES_PER_PASS)
            .await?;
        for task_id in &tasks {
            tracing::warn!(%task_id, "concurrency places of dead attempts taken back");
            self.wake_parked(task_id, runner_id).await?;
        }
        Ok(())
    }

    /// Recover every stale run in this status, a page at a time.
    async fn recover_all_in(
        &self,
        status: InvocationStatus,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_id: &RunnerId,
        pass: &mut Pass,
    ) -> RustvelloResult<()> {
        let older = Duration::from_secs(stale_after_seconds(status, app_config));
        let size = PageSize::new(MAX_BATCH_IDS);
        let mut after = None;
        loop {
            let page = self
                .backends
                .invocation_control
                .stale_runs(status, older, after.as_ref(), size)
                .await?;
            if !page.items.is_empty() {
                self.recover_page(
                    status,
                    &page.items,
                    app_config,
                    task_catalog,
                    runner_id,
                    pass,
                )
                .await?;
            }
            after = page.next;
            if after.is_none() {
                return Ok(());
            }
        }
    }

    /// What is the same for all runs of a page is read at once, so a run costs little
    /// more than its own change.
    async fn recover_page(
        &self,
        status: InvocationStatus,
        runs: &[StaleRun],
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_id: &RunnerId,
        pass: &mut Pass,
    ) -> RustvelloResult<()> {
        let state = &self.backends.state_backend;
        let ids: Vec<InvocationId> = runs.iter().map(|run| run.invocation_id.clone()).collect();
        let invocations: HashMap<InvocationId, InvocationDTO> = state
            .get_invocations(&ids)
            .await?
            .into_iter()
            .map(|invocation| (invocation.invocation_id.clone(), invocation))
            .collect();
        // Steps of a failed join, cut short on their way to FAILED: the join
        // sweep finishes them; they must never be queued.
        let unrun_steps: HashSet<InvocationId> = state
            .get_errors(&ids)
            .await?
            .into_iter()
            .filter(|(_, error)| is_unrun_step(error))
            .map(|(id, _)| id)
            .collect();
        let losses = self
            .losses(status, &invocations, app_config, task_catalog)
            .await?;

        let mut lost = Vec::with_capacity(runs.len());
        for run in runs {
            let id = &run.invocation_id;
            if unrun_steps.contains(id) {
                continue;
            }
            let Some(invocation) = invocations.get(id) else {
                pass.leave(id, &"the run has a status and no record");
                continue;
            };
            lost.push(LostRun {
                run,
                status,
                invocation,
                losses: losses.get(id).copied().unwrap_or(1),
            });
        }
        let outcomes = self
            .at_once
            .each(&lost, |lost| async move {
                let outcome = self
                    .recover_one(app_config, task_catalog, runner_id, lost)
                    .await;
                // The dead attempt may have waited; one that was only Pending did not.
                let is_done = matches!(
                    outcome,
                    Ok(RecoveryOutcome::Rerouted | RecoveryOutcome::Failed)
                );
                if is_done && lost.had_begun() {
                    self.clear_waiting(&lost.run.invocation_id).await;
                }
                outcome
            })
            .await;
        for (lost, outcome) in lost.iter().zip(outcomes) {
            match outcome {
                Ok(RecoveryOutcome::Rerouted) => pass.recovered += 1,
                Ok(RecoveryOutcome::Failed) => pass.failed += 1,
                Ok(RecoveryOutcome::Skipped) => {}
                Err(error) => pass.leave(&lost.run.invocation_id, &error),
            }
        }
        Ok(())
    }

    /// How many workers died with each of these runs, this time included. Only for runs
    /// that began and whose task has a limit to compare it with.
    async fn losses(
        &self,
        status: InvocationStatus,
        invocations: &HashMap<InvocationId, InvocationDTO>,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
    ) -> RustvelloResult<HashMap<InvocationId, usize>> {
        if !had_begun(status) {
            return Ok(HashMap::new());
        }
        let limited: Vec<InvocationId> = invocations
            .values()
            .filter(|invocation| {
                let limit = task_catalog.recovery_limit(app_config, &invocation.task_id);
                // With 0 the first loss is one too many, whatever was before.
                limit.is_some_and(|limit| limit > 0)
            })
            .map(|invocation| invocation.invocation_id.clone())
            .collect();
        if limited.is_empty() {
            return Ok(HashMap::new());
        }
        // A half-done recovery has written its entry already.
        let this_time = usize::from(status == InvocationStatus::Running);
        let histories = self
            .backends
            .state_backend
            .get_histories(&limited, PageSize::MAX)
            .await?;
        Ok(histories
            .into_iter()
            .map(|(id, history)| {
                let before = history
                    .iter()
                    .filter(|entry| entry.status_record.status == InvocationStatus::RunningRecovery)
                    .count();
                (id, before + this_time)
            })
            .collect())
    }

    pub(crate) async fn recover_one(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_id: &RunnerId,
        lost: &LostRun<'_>,
    ) -> RustvelloResult<RecoveryOutcome> {
        let invocation_id = &lost.run.invocation_id;
        let task_id = &lost.invocation.task_id;
        // The recovery limit does not need the route: a task no runner knows
        // still ends as FAILED instead of waiting forever.
        if lost.had_begun() {
            if let Some(limit) = task_catalog.recovery_limit(app_config, task_id) {
                if lost.losses > limit as usize {
                    return self.give_up(app_config, runner_id, lost, limit).await;
                }
            }
        }

        // Resolve the route before writing anything: a task this process does
        // not know stays as it is for a runner that knows it.
        let (queue, priority) = task_catalog
            .routing_for(app_config, task_id)
            .ok_or_else(|| RustvelloError::TaskNotRegistered {
                task_id: task_id.clone(),
            })?;
        let recovery_status = lost.recovery_status();
        let resuming = lost.is_half_recovered();

        if let Some(publication) = self.publication()? {
            let route = PublicationRoute { queue, priority };
            let change = if resuming {
                if !self.is_still(lost).await? {
                    return Ok(RecoveryOutcome::Skipped);
                }
                PublicationChange::Reroute(route)
            } else {
                PublicationChange::Recover {
                    status: recovery_status,
                    stale_after_seconds: lost.stale_after_seconds(app_config),
                    route,
                }
            };
            match publication
                .change(invocation_id, runner_id, change, false)
                .await
            {
                Ok(Some(_)) => {}
                Ok(None) => return Ok(RecoveryOutcome::Skipped),
                Err(error) => return already_moved_on(invocation_id, error),
            }
            let statuses: &[InvocationStatus] = if resuming {
                &[InvocationStatus::Rerouted]
            } else {
                &[recovery_status, InvocationStatus::Rerouted]
            };
            for status in statuses {
                self.report_status_with_lookup(invocation_id, runner_id, *status, task_id)
                    .await?;
            }
            return Ok(RecoveryOutcome::Rerouted);
        }

        if !self.is_still(lost).await? {
            return Ok(RecoveryOutcome::Skipped);
        }
        if !resuming {
            if let Err(error) = self
                .set_invocation_status(invocation_id, recovery_status, runner_id)
                .await
            {
                return already_moved_on(invocation_id, error);
            }
        }
        let intent = self
            .note_queueing(invocation_id, task_id, &queue, priority, Duration::ZERO)
            .await?;
        if let Err(error) = self
            .set_invocation_status(invocation_id, InvocationStatus::Rerouted, runner_id)
            .await
        {
            return already_moved_on(invocation_id, error);
        }
        self.queue_noted(&intent, Duration::ZERO).await?;
        Ok(RecoveryOutcome::Rerouted)
    }

    /// Whether the run still has the status it was listed with, since the same moment.
    /// Another worker may have recovered it, and a third one may run it already.
    async fn is_still(&self, lost: &LostRun<'_>) -> RustvelloResult<bool> {
        let id = &lost.run.invocation_id;
        let now = match self
            .backends
            .invocation_control
            .get_invocation_status(id)
            .await
        {
            Ok(now) => now,
            Err(RustvelloError::InvocationNotFound { .. }) => return Ok(false),
            Err(error) => return Err(error),
        };
        // Some stores keep whole milliseconds.
        let apart = (now.timestamp - lost.run.since).abs();
        Ok(now.status == lost.status && apart <= chrono::Duration::milliseconds(1))
    }

    /// Fail an invocation that reached the recovery limit: recovery status
    /// (which takes over ownership from the dead runner), stored error, FAILED.
    async fn give_up(
        &self,
        app_config: &AppConfig,
        runner_id: &RunnerId,
        lost: &LostRun<'_>,
        limit: u32,
    ) -> RustvelloResult<RecoveryOutcome> {
        let invocation_id = &lost.run.invocation_id;
        let error = limit_error(invocation_id, lost.losses.saturating_sub(1), limit);
        if !lost.is_half_recovered() {
            if let Some(publication) = self.publication()? {
                let stale_after_seconds = lost.stale_after_seconds(app_config);
                return self
                    .publish_give_up(&*publication, runner_id, lost, stale_after_seconds, error)
                    .await;
            }
        }
        if !self.is_still(lost).await? {
            return Ok(RecoveryOutcome::Skipped);
        }
        if !lost.is_half_recovered() {
            if let Err(error) = self
                .set_invocation_status(invocation_id, lost.recovery_status(), runner_id)
                .await
            {
                return already_moved_on(invocation_id, error);
            }
        }
        self.backends
            .state_backend
            .store_error(invocation_id, &error)
            .await?;
        if let Err(error) = self
            .set_invocation_status(invocation_id, InvocationStatus::Failed, runner_id)
            .await
        {
            return already_moved_on(invocation_id, error);
        }
        self.wake_after_give_up(invocation_id).await;
        Ok(RecoveryOutcome::Failed)
    }

    /// [`Self::give_up`] in one step, which also looks again whether the run is lost.
    async fn publish_give_up(
        &self,
        publication: &dyn RuntimePublication,
        runner_id: &RunnerId,
        lost: &LostRun<'_>,
        stale_after_seconds: u64,
        error: TaskError,
    ) -> RustvelloResult<RecoveryOutcome> {
        let invocation_id = &lost.run.invocation_id;
        let task_id = &lost.invocation.task_id;
        let failed = InvocationStatus::Failed;
        let arguments = if self.backends.trigger_manager.is_some() {
            self.get_invocation_arguments(invocation_id).await
        } else {
            BTreeMap::new()
        };
        let context = ConditionContext::Status(StatusContext {
            invocation_id: invocation_id.clone(),
            task_id: task_id.clone(),
            status: failed,
            arguments,
        });
        let note = self
            .note_change(invocation_id, runner_id, failed, task_id, vec![context])
            .await?;
        let status = lost.recovery_status();
        let change = PublicationChange::GiveUp {
            status,
            stale_after_seconds,
            error,
        };
        let written = publication
            .change(
                invocation_id,
                runner_id,
                change,
                self.auto_purge_delay_secs > 0,
            )
            .await;
        let record = match self.after_write(note.as_ref(), written).await {
            Ok(Some(record)) => record,
            Ok(None) => {
                if let Some(note) = &note {
                    self.forget_report(note).await;
                }
                return Ok(RecoveryOutcome::Skipped);
            }
            Err(error) => return already_moved_on(invocation_id, error),
        };
        self.report_status_with_lookup(invocation_id, runner_id, status, task_id)
            .await?;
        self.report_change(note.as_ref(), &record).await?;
        self.report_join_member_final(invocation_id).await;
        self.report_workflow_finished(invocation_id, failed).await;
        self.wake_after_give_up(invocation_id).await;
        Ok(RecoveryOutcome::Failed)
    }

    /// The failed run held a concurrency place: hand it to a parked run.
    async fn wake_after_give_up(&self, invocation_id: &InvocationId) {
        if let Err(error) = self.wake_after_release(invocation_id).await {
            tracing::warn!(%invocation_id, "waking parked runs failed (the sweep retries): {error}");
        }
    }
}

fn limit_error(invocation_id: &InvocationId, recovered: usize, limit: u32) -> TaskError {
    TaskError {
        error_type: RECOVERY_LIMIT_ERROR.to_owned(),
        message: if limit == 0 {
            format!(
                "invocation {invocation_id} was not run again after its worker died: the task's \
                 max_recoveries is 0, so it runs at most once"
            )
        } else {
            format!(
                "invocation {invocation_id} was recovered {recovered} time(s) (recovery limit \
                 {limit}: the task's max_recoveries, else max_invocation_recoveries); its worker \
                 died each time. Check that the task does not crash its process, for example by \
                 using too much memory"
            )
        },
        traceback: None,
    }
}
