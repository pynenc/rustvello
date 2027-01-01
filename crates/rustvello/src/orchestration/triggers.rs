//! Trigger evaluation and atomic service scheduling use cases.

use chrono::{DateTime, Duration, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::failpoints;
use rustvello_core::page::{Order, PageSize, RunFilter};
use rustvello_core::rate::RateRequest;
use rustvello_core::trigger::{
    ReportNote, TriggerManager, CONSUMED_KEPT_SECONDS, REPORT_GRACE_SECONDS,
};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::status::{
    ConcurrencyControlType, InvocationStatus, InvocationStatusRecord, ALL_STATUSES,
};
use rustvello_proto::trigger::{ConditionContext, TriggerRunRecord};

use crate::task_catalog::TaskCatalog;
use crate::task_config::concurrency_arguments;

use super::turns::{atomic_service_round, Service};
use super::{queue_note, Orchestrator};

/// `skipped_reason` of a trigger run skipped by `skip_if_running`.
pub(super) const SKIPPED_TASK_RUNNING: &str = "skip_if_running: task still running";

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
    pub(super) async fn forget_report(&self, note: &ReportNote) {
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
        // The notes come the oldest first.
        let mut oldest_left = None;
        let mut last_read = None;
        for _ in 0..REPORT_PAGES_PER_PASS {
            let notes = tm
                .store()
                .open_reports(noted_before, kept + failed, REPORT_NOTES_PER_PAGE)
                .await?;
            finished = notes.len() < REPORT_NOTES_PER_PAGE;
            last_read = notes.last().map(|note| note.noted_at).or(last_read);
            let outcomes = self
                .at_once
                .each(&notes, |note| self.settle_note(tm, note))
                .await;
            for (note, outcome) in notes.iter().zip(outcomes) {
                match outcome {
                    Ok(NoteOutcome::Reported) => reported += 1,
                    Ok(NoteOutcome::Dropped) => {}
                    Ok(NoteOutcome::Kept) => kept += 1,
                    Err(error) => {
                        tracing::warn!(note_id = %note.note_id, %error, "trigger report failed; retried next pass");
                        failed += 1;
                        oldest_left.get_or_insert(note.noted_at);
                    }
                }
            }
            if finished {
                break;
            }
        }
        if !finished {
            oldest_left = oldest_left.or(last_read);
        }
        // A note that is left may still repeat a condition that was used after it.
        let mut used_before = Utc::now() - Duration::seconds(CONSUMED_KEPT_SECONDS);
        if let Some(noted_at) = oldest_left {
            used_before =
                used_before.min(noted_at - Duration::seconds(REPORT_CLOCK_MARGIN_SECONDS));
        }
        tm.store().forget_consumed_conditions(used_before).await?;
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
                .list_history(&note.invocation_id, None, PageSize::MAX, Order::NewestFirst)
                .await?
                .items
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

    /// Execute one trigger evaluation loop iteration.
    ///
    /// 1. Claim every firing into the trigger outbox (claim, run record and
    ///    condition clear commit together on transactional stores).
    /// 2. Publish the pending runs, including runs a crashed process claimed
    ///    but never published, under the run-derived invocation id. Of very many, a
    ///    part: see `outbox.rs`.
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
        let Some(tm) = &self.backends.trigger_manager else {
            return Ok(Vec::new());
        };
        // Fail closed on a mixed deployment before claiming anything.
        self.publication()?;

        let _ = tm.evaluate_cron_conditions().await?;
        for execution in tm.evaluate_trigger_runs().await? {
            failpoints::boundary("trigger.claimed", execution.run_id.as_str()).await?;
        }
        self.submit_claimed_runs(runner_id, app_config, task_catalog)
            .await
    }

    /// Whether a pending run of a trigger with `skip_if_running` must publish nothing: its
    /// invocation was not published by an earlier attempt, and as many runs as the limit of
    /// the task allows are not over. A task without a limit counts as limited to one.
    ///
    /// Also those that wait in a queue count, because nobody knows when they start: while
    /// all workers are busy, each firing would add one more.
    pub(super) async fn trigger_run_is_skipped(
        &self,
        run: &TriggerRunRecord,
        invocation_id: &InvocationId,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
    ) -> RustvelloResult<bool> {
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
        let control = &self.backends.invocation_control;
        let config = task_catalog.resolve_config(app_config, &run.task_id, task.config());
        let arguments = json_value_to_serialized_args(&run.arguments);
        let mode = config.concurrency_control;
        let limit = match mode {
            ConcurrencyControlType::Unlimited => 1,
            _ => u64::from(config.running_concurrency.unwrap_or(1)),
        };
        let filter = match mode {
            ConcurrencyControlType::Unlimited | ConcurrencyControlType::Task => {
                RunFilter::of_task(run.task_id.clone())
            }
            _ => RunFilter::of_call(CallId::new(
                run.task_id.clone(),
                arguments.compute_args_id(),
            )),
        };
        let open = ALL_STATUSES.iter().copied();
        let open: Vec<_> = open.filter(|status| !status.is_terminal()).collect();
        let filter = filter.with_statuses(&open);
        if control.count_runs(&filter, limit).await?.number() >= limit {
            return Ok(true);
        }
        // Another call may have the same key.
        let key = match mode {
            ConcurrencyControlType::Unlimited | ConcurrencyControlType::Task => return Ok(false),
            mode => concurrency_arguments(mode, &config.key_arguments, &arguments),
        };
        let has_room = control.check_running_concurrency(&run.task_id, &config, key.as_ref());
        Ok(!has_room.await?)
    }

    /// Publish one claimed trigger run; a no-op when an earlier attempt did.
    pub(super) async fn publish_trigger_run(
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
        // A process that died here before may have written it.
        if !self.has_history(invocation_id).await? {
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

    /// One round of the atomic service for a runner with a loop of its own: the
    /// triggers, a look after the store, and a record of both. `None`: another process
    /// has the turn.
    pub async fn check_atomic_services(
        &self,
        runner_id: &RunnerId,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
    ) -> RustvelloResult<Option<Vec<InvocationId>>> {
        let control = &self.backends.invocation_control;
        control.register_heartbeat(runner_id, true).await?;
        let round = async {
            let start = Utc::now();
            let created_ids = self
                .trigger_loop_iteration(runner_id, app_config, task_catalog)
                .await;
            // Also after an error of the triggers: a full store may be its reason.
            self.care_for_store(runner_id).await;
            let created_ids = created_ids?;
            control
                .record_atomic_service_execution(runner_id, start, Utc::now())
                .await?;
            Ok::<_, RustvelloError>(created_ids)
        };
        let every = atomic_service_round(app_config);
        self.in_turn(Service::Triggers, task_catalog, runner_id, every, round)
            .await
            .transpose()
    }
}

pub(super) fn json_value_to_serialized_args(value: &serde_json::Value) -> SerializedArguments {
    let mut args = SerializedArguments::new();
    if let serde_json::Value::Object(map) = value {
        for (k, v) in map {
            let v_str = serde_json::to_string(v).unwrap_or_else(|_| v.to_string());
            args.insert(k.clone(), v_str);
        }
    }
    args
}

#[cfg(all(test, feature = "mem"))]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use rustvello_core::broker::DEFAULT_QUEUE;
    use rustvello_core::page::{
        EventCursor, EventFilter, Page, TriggerRunCursor, TriggerRunFilter,
    };
    use rustvello_core::publication::PublicationRoute;
    use rustvello_core::trigger::TriggerStore;
    use rustvello_mem::broker::MemBroker;
    use rustvello_mem::orchestrator::MemOrchestrator;
    use rustvello_mem::state_backend::MemStateBackend;
    use rustvello_mem::trigger::MemTriggerStore;
    use rustvello_proto::trigger::{
        ConditionId, EventRecord, TriggerCondition, TriggerDefinitionDTO, TriggerDefinitionId,
        TriggerLogic, TriggerRunId, ValidCondition,
    };
    use rustvello_test_suite::whole::{WholeControl, WholeState};

    use super::super::test_store::{forward, stores, Calls};
    use super::*;

    /// The memory store, and how far it was told to forget the used conditions.
    #[derive(Default)]
    struct TestTriggers {
        mem: MemTriggerStore,
        calls: Calls,
        forgotten: Mutex<Vec<DateTime<Utc>>>,
    }

    forward!(TriggerStore for TestTriggers {
        register_condition(condition: [&TriggerCondition]) -> [ConditionId];
        get_condition(id: [&ConditionId]) -> [Option<TriggerCondition>];
        get_conditions_for_task(task_id: [&TaskId]) -> [Vec<(ConditionId, TriggerCondition)>];
        get_cron_conditions() -> [Vec<(ConditionId, TriggerCondition)>];
        get_event_conditions(event_code: [&str]) -> [Vec<(ConditionId, TriggerCondition)>];
        register_trigger(trigger: [&TriggerDefinitionDTO]) -> [()];
        get_trigger(id: [&TriggerDefinitionId]) -> [Option<TriggerDefinitionDTO>];
        get_triggers_for_condition(id: [&ConditionId]) -> [Vec<TriggerDefinitionDTO>];
        remove_triggers_for_task(task_id: [&TaskId]) -> [u32];
        record_valid_condition(valid: [&ValidCondition]) -> [()];
        satisfied_conditions(after: [Option<&ConditionId>], size: [PageSize]) -> [Page<ConditionId, ConditionId>];
        valid_conditions(condition: [&ConditionId], after: [Option<&str>], size: [PageSize]) -> [Page<ValidCondition, String>];
        clear_valid_conditions(ids: [&[String]]) -> [()];
        note_report(note: [&ReportNote]) -> [()];
        clear_report(note_id: [&str]) -> [()];
        open_reports(noted_before: [DateTime<Utc>], skip: [usize], limit: [usize]) -> [Vec<ReportNote>];
        get_last_cron_execution(id: [&ConditionId]) -> [Option<DateTime<Utc>>];
        store_cron_execution(id: [&ConditionId], time: [DateTime<Utc>], expected_last: [Option<DateTime<Utc>>]) -> [bool];
        claim_trigger_run(run_id: [&TriggerRunId]) -> [bool];
        store_event(event: [&EventRecord]) -> [()];
        get_event(event_id: [&str]) -> [Option<EventRecord>];
        list_events(filter: [&EventFilter], after: [Option<&EventCursor>], size: [PageSize]) -> [Page<EventRecord, EventCursor>];
        store_trigger_run(run: [&TriggerRunRecord]) -> [()];
        get_trigger_run(run_id: [&TriggerRunId]) -> [Option<TriggerRunRecord>];
        list_trigger_runs(filter: [&TriggerRunFilter], after: [Option<&TriggerRunCursor>], size: [PageSize]) -> [Page<TriggerRunRecord, TriggerRunCursor>];
        forget_events(before: [DateTime<Utc>], limit: [usize]) -> [usize];
        pending_trigger_runs(after: [Option<&TriggerRunCursor>], size: [PageSize]) -> [Page<TriggerRunRecord, TriggerRunCursor>];
        purge() -> [()];
    } {
        async fn forget_consumed_conditions(
            &self,
            consumed_before: DateTime<Utc>,
        ) -> RustvelloResult<u64> {
            self.forgotten.lock().unwrap().push(consumed_before);
            self.mem.forget_consumed_conditions(consumed_before).await
        }
    });

    /// Fails if a note that can never be settled keeps all used conditions for ever, or if
    /// those go that it may still repeat.
    #[tokio::test]
    async fn a_note_that_always_fails_holds_back_only_what_it_may_repeat() {
        let stores = stores(false);
        let triggers = Arc::new(TestTriggers::default());
        let orchestrator = Orchestrator::for_runner(
            Arc::clone(&stores.control) as _,
            Arc::clone(&stores.state) as _,
            Arc::clone(&stores.broker) as _,
            Some(TriggerManager::new(Arc::clone(&triggers) as _)),
            None,
            0.0,
        );
        let now = Utc::now();
        // Noted so long ago, and the age of the conditions that are forgotten then.
        for (noted, kept) in [
            (Duration::days(30), Duration::days(30) + Duration::hours(1)),
            (Duration::hours(2), Duration::days(7)),
        ] {
            let id = InvocationId::new();
            let unreadable = &stores.control.unreadable;
            unreadable.lock().unwrap().insert(id.clone());
            let note = ReportNote {
                note_id: id.to_string(),
                invocation_id: id,
                runner_id: RunnerId::new(),
                status: InvocationStatus::Success,
                reports: Vec::new(),
                noted_at: now - noted,
            };
            triggers.mem.note_report(&note).await.unwrap();
            orchestrator.sweep_trigger_reports().await.unwrap();
            let before = triggers.forgotten.lock().unwrap().pop().unwrap();
            let age = now - before;
            assert!((age - kept).num_seconds().abs() < 60, "{age} for {noted}");
            triggers.mem.clear_report(&note.note_id).await.unwrap();
        }
    }

    /// A process that dies half-way leaves the run to the next one, which does all the
    /// writes again.
    #[tokio::test]
    async fn a_run_published_twice_is_registered_once_in_its_history() {
        let control = Arc::new(MemOrchestrator::new());
        let state = Arc::new(MemStateBackend::new());
        let broker = Arc::new(MemBroker::new());
        let orchestrator = Orchestrator::for_runner(
            Arc::clone(&control) as _,
            Arc::clone(&state) as _,
            broker,
            None,
            None,
            0.0,
        );
        let id = InvocationId::new();
        let run = TriggerRunRecord {
            trigger_run_id: TriggerRunId::from("run"),
            trigger_id: TriggerDefinitionId::from("trigger"),
            task_id: TaskId::new("tests", "task"),
            logic: TriggerLogic::Or,
            arguments: serde_json::json!({ "x": 1 }),
            participants: Vec::new(),
            claimed_at: Utc::now(),
            executed_at: None,
            planned_invocation_id: Some(id.clone()),
            triggered_invocation_id: None,
            atomic_service_run_id: None,
            atomic_service_runner_id: None,
            skipped_reason: None,
        };
        for _ in 0..2 {
            let route = PublicationRoute {
                queue: DEFAULT_QUEUE.to_owned(),
                priority: 0.0,
            };
            orchestrator
                .publish_trigger_run(&run, &id, &RunnerId::new(), route, None, None)
                .await
                .unwrap();
        }
        let history = state.get_history(&id).await.unwrap();
        let statuses: Vec<_> = history.iter().map(|h| h.status_record.status).collect();
        assert_eq!(statuses, [InvocationStatus::Registered]);
        assert_eq!(control.count_invocations(None, None).await.unwrap(), 1);
    }
}
