//! Trigger evaluation and atomic service scheduling use cases.

use chrono::{DateTime, Duration, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::failpoints;
use rustvello_core::orchestrator::ActiveRunnerInfo;
use rustvello_core::rate::RateRequest;
use rustvello_core::trigger::{
    ReportNote, TriggerManager, CONSUMED_KEPT_SECONDS, REPORT_GRACE_SECONDS,
};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus, InvocationStatusRecord};
use rustvello_proto::trigger::{ConditionContext, TriggerRunRecord};

use crate::task_catalog::TaskCatalog;

use super::{queue_note, Orchestrator};

/// Pending trigger runs published per iteration; the rest wait for the next one.
const PENDING_TRIGGER_RUN_BATCH: usize = 1000;

/// `skipped_reason` of a trigger run skipped by `skip_if_running`.
pub(crate) const SKIPPED_TASK_RUNNING: &str = "skip_if_running: task still running";

/// Notes of reports read at once, and how many times per pass; the rest wait.
const REPORT_NOTES_PER_PAGE: usize = 200;
const REPORT_PAGES_PER_PASS: usize = 20;

/// How long a status write may still arrive after its note: a process that was
/// suspended, or a slow network. After that the writer is taken for dead.
const REPORT_WRITE_SECONDS: i64 = 3600;

/// The time of a status can come from another clock than the time of its note.
const REPORT_CLOCK_MARGIN_SECONDS: i64 = 3600;

/// What the sweep did with one note.
enum NoteOutcome {
    Reported,
    /// The status was never written, and will not be.
    Dropped,
    /// The status may still be written.
    Kept,
}

impl Orchestrator {
    /// Note what a status about to be written has to report to the triggers. `None`,
    /// without any write, when no trigger watches it.
    ///
    /// Next: write the status, pass the answer through [`Self::after_write`], and
    /// call [`Self::report_change`] with the written record.
    pub(super) async fn note_change(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        status: InvocationStatus,
        task_id: &TaskId,
        contexts: Vec<ConditionContext>,
    ) -> RustvelloResult<Option<ReportNote>> {
        match &self.backends.trigger_manager {
            Some(tm) => {
                tm.note_change(invocation_id, runner_id, status, task_id, contexts)
                    .await
            }
            None => Ok(None),
        }
    }

    /// Pass on the answer to a noted status write. A refused write needs its note no
    /// more; after any other error nobody knows, so the note stays for the sweep.
    pub(super) async fn after_write<T: Send>(
        &self,
        note: Option<&ReportNote>,
        written: RustvelloResult<T>,
    ) -> RustvelloResult<T> {
        let Some(note) = note else {
            return written;
        };
        let refused = matches!(
            written,
            Err(RustvelloError::InvalidStatusTransition { .. }
                | RustvelloError::OwnershipViolation { .. }
                | RustvelloError::StatusRaceCondition { .. }
                | RustvelloError::InvocationNotFound { .. })
        );
        if written.is_ok() {
            failpoints::boundary("trigger.report.committed", &note.note_id).await?;
        } else if refused {
            self.forget_report(note).await;
        }
        written
    }

    /// Record the conditions of a noted status that was just written.
    pub(super) async fn report_change(
        &self,
        note: Option<&ReportNote>,
        record: &InvocationStatusRecord,
    ) -> RustvelloResult<()> {
        if let (Some(tm), Some(note)) = (&self.backends.trigger_manager, note) {
            tm.record_change(note, record.timestamp).await?;
            self.forget_report(note).await;
        }
        Ok(())
    }

    /// A note left behind does no harm: the sweep finds out what became of it.
    async fn forget_report(&self, note: &ReportNote) {
        if let Some(tm) = &self.backends.trigger_manager {
            if let Err(error) = tm.store().clear_report(&note.note_id).await {
                tracing::warn!(note_id = %note.note_id, %error, "trigger report note not removed");
            }
        }
    }

    /// Report the status changes whose process died before it told the triggers.
    /// Returns how many. Part of every maintenance pass, before the parts that move
    /// runs on: a run that kept its status is certain to be found.
    pub async fn sweep_trigger_reports(&self) -> RustvelloResult<u32> {
        self.sweep_trigger_reports_before(Utc::now() - Duration::seconds(REPORT_GRACE_SECONDS))
            .await
    }

    /// [`Self::sweep_trigger_reports`] for the notes written at or before
    /// `noted_before`.
    pub async fn sweep_trigger_reports_before(
        &self,
        noted_before: DateTime<Utc>,
    ) -> RustvelloResult<u32> {
        let Some(tm) = &self.backends.trigger_manager else {
            return Ok(0);
        };
        let mut reported = 0;
        let mut kept = 0;
        let mut failed = 0;
        let mut finished = false;
        for _ in 0..REPORT_PAGES_PER_PASS {
            let notes = tm
                .store()
                .open_reports(noted_before, kept + failed, REPORT_NOTES_PER_PAGE)
                .await?;
            finished = notes.len() < REPORT_NOTES_PER_PAGE;
            for note in notes {
                match self.settle_note(tm, &note).await {
                    Ok(NoteOutcome::Reported) => reported += 1,
                    Ok(NoteOutcome::Dropped) => {}
                    Ok(NoteOutcome::Kept) => kept += 1,
                    Err(error) => {
                        tracing::warn!(note_id = %note.note_id, %error, "trigger report failed; retried next pass");
                        failed += 1;
                    }
                }
            }
            if finished {
                break;
            }
        }
        // Not while an old note is left: it may repeat a condition used long ago.
        if finished && failed == 0 {
            tm.store()
                .forget_consumed_conditions(Utc::now() - Duration::seconds(CONSUMED_KEPT_SECONDS))
                .await?;
        }
        if reported > 0 {
            tracing::info!("triggers: {reported} status change(s) of dead processes reported");
        }
        Ok(reported)
    }

    async fn settle_note(
        &self,
        tm: &TriggerManager,
        note: &ReportNote,
    ) -> RustvelloResult<NoteOutcome> {
        let current = match self
            .backends
            .invocation_control
            .get_invocation_status(&note.invocation_id)
            .await
        {
            Ok(record) => Some(record),
            // Removed since.
            Err(RustvelloError::InvocationNotFound { .. }) => None,
            Err(error) => return Err(error),
        };
        let since = note.noted_at - Duration::seconds(REPORT_CLOCK_MARGIN_SECONDS);
        // Another runner that wrote this status has a note of its own.
        let is_noted = |record: &InvocationStatusRecord, runner: Option<&RunnerId>| {
            record.status == note.status
                && record.timestamp >= since
                && runner.is_none_or(|runner| *runner == note.runner_id)
        };
        let mut changes: Vec<DateTime<Utc>> = current
            .iter()
            .filter(|record| is_noted(record, record.runner_id.as_ref()))
            .map(|record| record.timestamp)
            .collect();
        if changes.is_empty() && current.is_some() {
            // The run went on since.
            changes = self
                .backends
                .state_backend
                .get_history(&note.invocation_id)
                .await?
                .iter()
                .filter(|entry| {
                    let record = &entry.status_record;
                    is_noted(
                        record,
                        entry.runner_id.as_ref().or(record.runner_id.as_ref()),
                    )
                })
                .map(|entry| entry.status_record.timestamp)
                .collect();
        }
        // More than one if this runner made several attempts; those reported before
        // are recorded under the same ids again, which changes nothing.
        for changed_at in &changes {
            tm.record_change(note, *changed_at).await?;
        }
        let may_come = current.is_some_and(|record| !record.status.is_terminal())
            && note.noted_at > Utc::now() - Duration::seconds(REPORT_WRITE_SECONDS);
        if changes.is_empty() && may_come {
            return Ok(NoteOutcome::Kept);
        }
        tm.store().clear_report(&note.note_id).await?;
        Ok(if changes.is_empty() {
            NoteOutcome::Dropped
        } else {
            NoteOutcome::Reported
        })
    }

    pub(crate) async fn run_trigger_iteration(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_id: &RunnerId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.trigger_loop_iteration(runner_id, app_config, task_catalog)
            .await
    }

    pub(crate) async fn run_atomic_services(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_id: &RunnerId,
        service_interval_minutes: f64,
        spread_margin_minutes: f64,
        runner_timeout_seconds: f64,
    ) -> RustvelloResult<Option<Vec<InvocationId>>> {
        self.check_atomic_services(
            runner_id,
            service_interval_minutes,
            spread_margin_minutes,
            runner_timeout_seconds,
            app_config,
            task_catalog,
        )
        .await
    }

    /// Execute one trigger evaluation loop iteration.
    ///
    /// 1. Claim every firing into the trigger outbox (claim, run record and
    ///    condition clear commit together on transactional stores).
    /// 2. Publish every pending run, including runs a crashed process claimed
    ///    but never published, under the run-derived invocation id.
    /// 3. Attach the invocation to its run, which removes it from the outbox.
    ///
    /// A crash between any two steps is repaired by the next iteration, and
    /// the deterministic invocation id makes re-publication idempotent: each
    /// firing yields exactly one logical invocation.
    ///
    /// A run of a trigger with `skip_if_running` whose task's concurrency
    /// check refuses its arguments publishes nothing and is recorded as skipped.
    ///
    /// Returns the invocation IDs published by this iteration.
    pub async fn trigger_loop_iteration(
        &self,
        runner_id: &RunnerId,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let routes = task_catalog.all_routing(app_config);
        let tm = match self.backends.trigger_manager {
            Some(ref tm) => tm,
            None => return Ok(Vec::new()),
        };
        // Fail closed on a mixed deployment before claiming anything.
        let publication = self.publication()?;

        let _ = tm.evaluate_cron_conditions().await?;
        for execution in tm.evaluate_trigger_runs().await? {
            failpoints::boundary("trigger.claimed", execution.run_id.as_str()).await?;
        }

        let mut created_ids = Vec::new();
        for run in tm.pending_trigger_runs(PENDING_TRIGGER_RUN_BATCH).await? {
            let Some(invocation_id) = run.planned_invocation_id.clone() else {
                continue;
            };
            let Some((queue_name, priority)) = routes.get(&run.task_id) else {
                // Another runner that registers the task publishes it.
                tracing::debug!(
                    trigger_run_id = %run.trigger_run_id,
                    task_id = %run.task_id,
                    "trigger run stays pending: task is not registered on this runner"
                );
                continue;
            };
            if self
                .trigger_run_is_skipped(&run, &invocation_id, app_config, task_catalog)
                .await?
            {
                tracing::info!(
                    trigger_run_id = %run.trigger_run_id,
                    task_id = %run.task_id,
                    "trigger run skipped: the task is still running (skip_if_running)"
                );
                tm.skip_trigger_run(&run.trigger_run_id, SKIPPED_TASK_RUNNING)
                    .await?;
                continue;
            }
            let route = rustvello_core::publication::PublicationRoute {
                queue: queue_name.clone(),
                priority: *priority,
            };
            let rate = self.catalog_rate_request(
                app_config,
                task_catalog,
                &run.task_id,
                &json_value_to_serialized_args(&run.arguments),
            )?;
            self.publish_trigger_run(
                &run,
                &invocation_id,
                runner_id,
                route,
                rate,
                publication.as_ref(),
            )
            .await?;
            failpoints::boundary("trigger.published", invocation_id.as_str()).await?;
            tm.complete_trigger_run(&run.trigger_run_id, &invocation_id)
                .await?;
            failpoints::boundary("trigger.completed", invocation_id.as_str()).await?;
            created_ids.push(invocation_id);
        }

        Ok(created_ids)
    }

    /// Whether a pending trigger run must publish nothing: its trigger has
    /// `skip_if_running`, its invocation was not published by an earlier
    /// attempt, and the task's concurrency check refuses the run's arguments.
    /// A task without a concurrency limit counts as limited to one run.
    async fn trigger_run_is_skipped(
        &self,
        run: &TriggerRunRecord,
        invocation_id: &InvocationId,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
    ) -> RustvelloResult<bool> {
        let Some(tm) = &self.backends.trigger_manager else {
            return Ok(false);
        };
        let Some(trigger) = tm.store().get_trigger(&run.trigger_id).await? else {
            return Ok(false);
        };
        if !trigger.skip_if_running {
            return Ok(false);
        }
        match self
            .backends
            .invocation_control
            .get_invocation_status(invocation_id)
            .await
        {
            // Already published before a crash: finish it, never skip it.
            Ok(_) => return Ok(false),
            Err(RustvelloError::InvocationNotFound { .. }) => {}
            Err(error) => return Err(error),
        }
        let Some(task) = task_catalog.get(&run.task_id) else {
            return Ok(false);
        };
        let mut config = task_catalog.resolve_config(app_config, &run.task_id, task.config());
        if config.concurrency_control == ConcurrencyControlType::Unlimited {
            config.concurrency_control = ConcurrencyControlType::Task;
            config.running_concurrency = Some(1);
        }
        let arguments = json_value_to_serialized_args(&run.arguments);
        let cc_args = crate::task_config::concurrency_arguments(
            config.concurrency_control,
            &config.key_arguments,
            &arguments,
        );
        Ok(!self
            .backends
            .invocation_control
            .check_running_concurrency(&run.task_id, &config, cc_args.as_ref())
            .await?)
    }

    /// Publish one claimed trigger run; a no-op when an earlier attempt did.
    async fn publish_trigger_run(
        &self,
        run: &TriggerRunRecord,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        route: rustvello_core::publication::PublicationRoute,
        rate: Option<RateRequest>,
        publication: Option<&std::sync::Arc<dyn rustvello_core::publication::RuntimePublication>>,
    ) -> RustvelloResult<()> {
        let call_dto = CallDTO::new(
            run.task_id.clone(),
            json_value_to_serialized_args(&run.arguments),
        );
        let call_dto = self
            .backends
            .payloads
            .seal_call_for(invocation_id.as_str(), call_dto)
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

        if let Some(publication) = publication {
            // One transaction: an existing invocation is completely published.
            if existing.is_none() {
                let inv_dto = InvocationDTO::new(
                    invocation_id.clone(),
                    run.task_id.clone(),
                    call_dto.call_id.clone(),
                );
                publication
                    .submit(rustvello_core::publication::SubmissionPublication {
                        invocation: inv_dto,
                        call: call_dto.clone(),
                        runner_id: runner_id.clone(),
                        runner_context: None,
                        workflow_root: false,
                        cc_arguments: None,
                        rate,
                        route,
                    })
                    .await?;
            }
            return Ok(());
        }

        // Fallback: ordered writes, each idempotent for this invocation id.
        // Once a worker has moved the invocation past Registered it is
        // published; while it is Registered the remaining writes are repeated.
        // A repeated route can queue a second delivery of the same id, which
        // retrieval drops because the status can no longer become Pending.
        match existing {
            Some(status) if status != InvocationStatus::Registered => return Ok(()),
            Some(_) => {}
            None => {
                self.backends
                    .invocation_control
                    .register_invocation_with_id(invocation_id, &call_dto, Some(runner_id))
                    .await?;
                failpoints::boundary("trigger.fallback.registered", invocation_id.as_str()).await?;
            }
        }
        let inv_dto = InvocationDTO::new(
            invocation_id.clone(),
            run.task_id.clone(),
            call_dto.call_id.clone(),
        );
        self.backends
            .state_backend
            .upsert_invocation(&inv_dto, &call_dto)
            .await?;
        failpoints::boundary("trigger.fallback.stored", invocation_id.as_str()).await?;
        let registered_history = self
            .backends
            .state_backend
            .get_history(invocation_id)
            .await?
            .iter()
            .any(|h| h.status_record.status == InvocationStatus::Registered);
        if !registered_history {
            let record = self
                .backends
                .invocation_control
                .get_invocation_status(invocation_id)
                .await?;
            let note = queue_note(&route.queue);
            let history = InvocationHistory::new(invocation_id.clone(), record, note)
                .with_runner(runner_id.clone());
            self.backends.state_backend.add_history(&history).await?;
        }
        failpoints::boundary("trigger.fallback.history", invocation_id.as_str()).await?;
        self.queue_new(invocation_id, &run.task_id, &route, rate.as_ref())
            .await?;
        failpoints::boundary("trigger.fallback.routed", invocation_id.as_str()).await?;
        Ok(())
    }

    /// Execute one atomic service check: coordination, trigger loop, recording.
    pub async fn check_atomic_services(
        &self,
        runner_id: &RunnerId,
        service_interval_minutes: f64,
        spread_margin_minutes: f64,
        runner_timeout_seconds: f64,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
    ) -> RustvelloResult<Option<Vec<InvocationId>>> {
        self.backends
            .invocation_control
            .register_heartbeat(runner_id, true)
            .await?;

        let active_runners = self
            .backends
            .invocation_control
            .get_active_runners(runner_timeout_seconds as u64, Some(true))
            .await?;

        let now = Utc::now().timestamp() as f64
            + Utc::now().timestamp_subsec_nanos() as f64 / 1_000_000_000.0;

        if !can_run_atomic_service(
            runner_id,
            &active_runners,
            now,
            service_interval_minutes,
            spread_margin_minutes,
        ) {
            return Ok(None);
        }

        let start = Utc::now();
        let created_ids = self
            .trigger_loop_iteration(runner_id, app_config, task_catalog)
            .await?;
        let end = Utc::now();

        self.backends
            .invocation_control
            .record_atomic_service_execution(runner_id, start, end)
            .await?;

        Ok(Some(created_ids))
    }
}

fn can_run_atomic_service(
    runner_id: &RunnerId,
    active_runners: &[ActiveRunnerInfo],
    current_time: f64,
    service_interval_minutes: f64,
    spread_margin_minutes: f64,
) -> bool {
    if active_runners.is_empty() {
        return false;
    }

    let total_runners = active_runners.len();
    if total_runners == 1 {
        return true;
    }

    let runner_position = active_runners
        .iter()
        .position(|r| r.runner_id == *runner_id);
    let runner_position = match runner_position {
        Some(pos) => pos,
        None => return false,
    };

    let service_interval = service_interval_minutes * 60.0;
    let spread_margin = spread_margin_minutes * 60.0;
    let time_slot_size = service_interval / total_runners as f64;

    let start_time = runner_position as f64 * time_slot_size;
    let mut end_time = start_time + time_slot_size - spread_margin;
    if end_time <= start_time {
        end_time = start_time + (time_slot_size / 2.0);
    }

    let time_in_cycle = current_time % service_interval;
    start_time <= time_in_cycle && time_in_cycle < end_time
}

fn json_value_to_serialized_args(value: &serde_json::Value) -> SerializedArguments {
    let mut args = SerializedArguments::new();
    if let serde_json::Value::Object(map) = value {
        for (k, v) in map {
            let v_str = serde_json::to_string(v).unwrap_or_else(|_| v.to_string());
            args.insert(k.clone(), v_str);
        }
    }
    args
}
