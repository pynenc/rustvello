//! Recovery and runner maintenance use cases.
//!
//! A recovery pass re-queues invocations whose runner died (stale `Running`)
//! or that waited too long (stale `Pending`). Three rules keep a pass from
//! orphaning work:
//!
//! - the route is resolved **before** any status is written, so a task this
//!   process does not know is left untouched for a runner that knows it;
//! - one invocation's error is logged and the pass continues with the next;
//! - invocations left in `RUNNING_RECOVERY` / `PENDING_RECOVERY` (a recovery
//!   interrupted between its two writes) are picked up again once stale.
//!
//! An invocation recovered as many times as its limit allows fails with
//! `RecoveryLimitExceeded` instead of being re-queued forever. The limit is
//! the task's `max_recoveries` when set (`0`: never recovered, so the body
//! runs at most once), else the app's `max_invocation_recoveries` (`0`: no
//! limit). It is read from the task catalog, also for foreign tasks.
//!
//! Each pass also takes back concurrency places lost in a crash, and wakes the
//! runs parked for them. It sweeps stored joins (see `joins.rs`): an open join whose
//! members are all final gets its callback submitted exactly once. And it queues the
//! runs that a process noted and did not queue before it died (see `queueing.rs`).

use std::time::Duration;

use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::orchestrator::PLACE_GRACE;
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::InvocationStatus;

use crate::task_catalog::TaskCatalog;

use super::Orchestrator;

/// Error type stored on an invocation that reached the recovery limit.
pub(crate) const RECOVERY_LIMIT_ERROR: &str = "RecoveryLimitExceeded";

/// Lost places taken back per pass; the rest wait for the next one.
const STALE_PLACES_PER_PASS: usize = 500;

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
    /// Recover stale pending/running invocations and republish them once.
    ///
    /// Returns the number of invocations re-queued. Errors on single
    /// invocations do not stop the pass; they are logged at `ERROR` in one
    /// summary line (the first few named) and the pass goes on.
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
        let mut candidates: Vec<(InvocationId, InvocationStatus)> = Vec::new();
        for invocation_id in self
            .backends
            .invocation_control
            .get_stale_pending_invocations(app_config.max_pending_seconds)
            .await?
        {
            candidates.push((invocation_id, InvocationStatus::PendingRecovery));
        }
        for invocation_id in self
            .backends
            .invocation_control
            .get_stale_running_invocations(app_config.runner_dead_after_seconds)
            .await?
        {
            candidates.push((invocation_id, InvocationStatus::RunningRecovery));
        }
        candidates.extend(self.interrupted_recoveries(app_config).await);

        let mut recovered = 0;
        let mut failed = 0;
        let mut errors: Vec<String> = Vec::new();
        for (invocation_id, recovery_status) in candidates {
            match self
                .recover_one(
                    app_config,
                    task_catalog,
                    runner_id,
                    &invocation_id,
                    recovery_status,
                )
                .await
            {
                Ok(RecoveryOutcome::Rerouted) => recovered += 1,
                Ok(RecoveryOutcome::Failed) => failed += 1,
                Ok(RecoveryOutcome::Skipped) => continue,
                Err(error) => {
                    errors.push(format!("{invocation_id}: {error}"));
                    continue;
                }
            }
            // The dead attempt may have waited; one that was only Pending did not.
            if recovery_status == InvocationStatus::RunningRecovery {
                self.clear_waiting(&invocation_id).await;
            }
        }
        if failed > 0 {
            tracing::error!(
                "recovery: {failed} invocation(s) failed with {RECOVERY_LIMIT_ERROR} (recovery limit reached)"
            );
        }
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
        if !errors.is_empty() {
            let shown: Vec<&str> = errors.iter().take(5).map(String::as_str).collect();
            tracing::error!(
                "recovery: {} invocation(s) left for another runner or the next pass: {}{}",
                errors.len(),
                shown.join("; "),
                if errors.len() > shown.len() {
                    "; ..."
                } else {
                    ""
                }
            );
        }
        // Runs whose status says that they are queued, and that nobody queued.
        if let Err(error) = self.sweep_noted_runs(app_config).await {
            tracing::error!("recovery: noted runs not queued: {error}");
        }
        // Joins whose last member's report was lost (a crash between the
        // member's final status and the join update, or a dead claimer).
        if let Err(error) = self.sweep_joins(app_config).await {
            tracing::error!("recovery: join sweep failed: {error}");
        }
        Ok(recovered)
    }

    /// Take back concurrency places lost in a crash and hand them to parked runs,
    /// also to those of tasks this runner does not know.
    async fn take_back_stale_places(&self, runner_id: &RunnerId) -> RustvelloResult<()> {
        let tasks = self
            .backends
            .invocation_control
            .release_stale_places(PLACE_GRACE, STALE_PLACES_PER_PASS)
            .await?;
        for task_id in &tasks {
            tracing::warn!(%task_id, "concurrency places of dead attempts taken back");
            self.wake_parked(task_id, runner_id).await?;
        }
        Ok(())
    }

    /// Invocations stuck in a recovery status for longer than the stale
    /// threshold: a recovery that wrote its first status and never its second.
    async fn interrupted_recoveries(
        &self,
        app_config: &AppConfig,
    ) -> Vec<(InvocationId, InvocationStatus)> {
        let mut found = Vec::new();
        for (status, stale_after) in [
            (
                InvocationStatus::PendingRecovery,
                app_config.max_pending_seconds,
            ),
            (
                InvocationStatus::RunningRecovery,
                app_config.runner_dead_after_seconds,
            ),
        ] {
            let ids = match self
                .backends
                .invocation_control
                .get_invocations_by_status(status, None)
                .await
            {
                Ok(ids) => ids,
                Err(error) => {
                    tracing::warn!("recovery: cannot list {status} invocations: {error}");
                    continue;
                }
            };
            let cutoff = chrono::Utc::now()
                - chrono::Duration::seconds(stale_after.min(i64::MAX as u64) as i64);
            for invocation_id in ids {
                if let Ok(record) = self
                    .backends
                    .invocation_control
                    .get_invocation_status(&invocation_id)
                    .await
                {
                    if record.status == status && record.timestamp < cutoff {
                        found.push((invocation_id, status));
                    }
                }
            }
        }
        found
    }

    /// Recoveries already recorded in the invocation's history.
    async fn recovery_count(&self, invocation_id: &InvocationId) -> usize {
        self.backends
            .state_backend
            .get_history(invocation_id)
            .await
            .map_or(0, |history| {
                history
                    .iter()
                    .filter(|entry| {
                        matches!(
                            entry.status_record.status,
                            InvocationStatus::PendingRecovery | InvocationStatus::RunningRecovery
                        )
                    })
                    .count()
            })
    }

    pub(crate) async fn recover_one(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_id: &RunnerId,
        invocation_id: &InvocationId,
        recovery_status: InvocationStatus,
    ) -> RustvelloResult<RecoveryOutcome> {
        let invocation = self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await?;
        let current = self
            .backends
            .invocation_control
            .get_invocation_status(invocation_id)
            .await?
            .status;
        let resuming = matches!(
            current,
            InvocationStatus::PendingRecovery | InvocationStatus::RunningRecovery
        );
        // A step of a failed join, cut short on its way to FAILED: the join
        // sweep finishes it; it must never be queued.
        if self.is_unrun_join_step(invocation_id).await {
            return Ok(RecoveryOutcome::Skipped);
        }

        // The recovery limit does not need the route: a task no runner knows
        // still ends as FAILED instead of waiting forever.
        if let Some(limit) = task_catalog.recovery_limit(app_config, &invocation.task_id) {
            let previous = self.recovery_count(invocation_id).await;
            let attempts = if resuming { previous } else { previous + 1 };
            if attempts > limit as usize {
                return self
                    .fail_recovery_limit(
                        invocation_id,
                        runner_id,
                        recovery_status,
                        resuming,
                        previous,
                        limit,
                    )
                    .await;
            }
        }

        // Resolve the route before writing anything: a task this process does
        // not know stays as it is for a runner that knows it.
        let (queue, priority) = task_catalog
            .routing_for(app_config, &invocation.task_id)
            .ok_or_else(|| RustvelloError::TaskNotRegistered {
                task_id: invocation.task_id.clone(),
            })?;

        if let Some(publication) = self.publication()? {
            let route = rustvello_core::publication::PublicationRoute { queue, priority };
            let change = if resuming {
                rustvello_core::publication::PublicationChange::Reroute(route)
            } else {
                let stale_after_seconds = if recovery_status == InvocationStatus::PendingRecovery {
                    app_config.max_pending_seconds
                } else {
                    app_config.runner_dead_after_seconds
                };
                rustvello_core::publication::PublicationChange::Recover {
                    status: recovery_status,
                    stale_after_seconds,
                    route,
                }
            };
            let recovered = match publication
                .change(invocation_id, runner_id, change, false)
                .await
            {
                Ok(record) => record.is_some(),
                Err(error) => return already_moved_on(invocation_id, error),
            };
            if recovered {
                let arguments = self.get_invocation_arguments(invocation_id).await;
                let statuses: &[InvocationStatus] = if resuming {
                    &[InvocationStatus::Rerouted]
                } else {
                    &[recovery_status, InvocationStatus::Rerouted]
                };
                for status in statuses {
                    self.report_published_status(
                        invocation_id,
                        runner_id,
                        *status,
                        &invocation.task_id,
                        arguments.clone(),
                    )
                    .await?;
                }
                return Ok(RecoveryOutcome::Rerouted);
            }
            return Ok(RecoveryOutcome::Skipped);
        }

        if !resuming {
            match self
                .set_invocation_status(invocation_id, recovery_status, runner_id)
                .await
            {
                Ok(_) => {}
                Err(RustvelloError::InvalidStatusTransition { .. }) => {
                    return Ok(RecoveryOutcome::Skipped)
                }
                Err(error) => return Err(error),
            }
        }

        let intent = self
            .note_queueing(
                invocation_id,
                &invocation.task_id,
                &queue,
                priority,
                Duration::ZERO,
            )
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

    /// Fail an invocation that reached the recovery limit: recovery status
    /// (which takes over ownership from the dead runner), stored error, FAILED.
    async fn fail_recovery_limit(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        recovery_status: InvocationStatus,
        resuming: bool,
        previous: usize,
        limit: u32,
    ) -> RustvelloResult<RecoveryOutcome> {
        if !resuming {
            match self
                .set_invocation_status(invocation_id, recovery_status, runner_id)
                .await
            {
                Ok(_) => {}
                Err(RustvelloError::InvalidStatusTransition { .. }) => {
                    return Ok(RecoveryOutcome::Skipped)
                }
                Err(error) => return Err(error),
            }
        }
        let error = TaskError {
            error_type: RECOVERY_LIMIT_ERROR.to_owned(),
            message: if limit == 0 {
                format!(
                    "invocation {invocation_id} was not run again after its worker died or could \
                     not run it: the task's max_recoveries is 0, so it runs at most once"
                )
            } else {
                format!(
                    "invocation {invocation_id} was recovered {previous} time(s) (recovery limit \
                     {limit}: the task's max_recoveries, else max_invocation_recoveries); its worker \
                     died or could not run it each time. Check that the worker image imports the \
                     task module and that the task does not crash its process"
                )
            },
            traceback: None,
        };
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
        // The failed run held a concurrency place: hand it to a parked run.
        if let Err(error) = self.wake_after_release(invocation_id).await {
            tracing::warn!(%invocation_id, "waking parked runs failed (the sweep retries): {error}");
        }
        Ok(RecoveryOutcome::Failed)
    }
}
