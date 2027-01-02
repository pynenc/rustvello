//! M1.1/M1.2: the trigger outbox on the fallback publication path.
//!
//! Backends without a co-located publication transaction (memory, MongoDB)
//! publish a trigger run through ordered, individually idempotent writes. A
//! write failure injected at each boundary aborts the iteration the way a crash
//! would; the next iterations must recover to exactly one logical invocation.
//! The same cases run against a trigger store that uses the default,
//! non-transactional claim sequence (Redis, MongoDB).

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use rustvello::prelude::*;
use rustvello_core::failpoints;
use rustvello_core::page::{
    EventCursor, EventFilter, Page, PageSize, TriggerRunCursor, TriggerRunFilter,
};
use rustvello_core::trigger::{
    trigger_run_invocation_id, ReportNote, TriggerManager, TriggerStore,
};
use rustvello_mem::trigger::MemTriggerStore;
use rustvello_test_suite::whole::{WholeControl, WholeState, WholeTriggers};

/// Failpoints are process-global; the cases run one at a time. No other test of this
/// program fires a trigger in the process of the test.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const EVENT: &str = "fallback_ready";

fn target() -> TaskId {
    TaskId::new("fallback", "target")
}

fn runner() -> RunnerId {
    RunnerId::from_string("fallback-atomic-service")
}

/// Delegates storage to memory but keeps the trait's default (non-atomic) claim.
struct SequentialClaimStore(MemTriggerStore);

#[async_trait]
impl TriggerStore for SequentialClaimStore {
    async fn register_condition(&self, c: &TriggerCondition) -> RustvelloResult<ConditionId> {
        self.0.register_condition(c).await
    }
    async fn get_condition(&self, id: &ConditionId) -> RustvelloResult<Option<TriggerCondition>> {
        self.0.get_condition(id).await
    }
    async fn get_conditions_for_task(
        &self,
        task_id: &TaskId,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        self.0.get_conditions_for_task(task_id).await
    }
    async fn get_cron_conditions(&self) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        self.0.get_cron_conditions().await
    }
    async fn get_event_conditions(
        &self,
        code: &str,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        self.0.get_event_conditions(code).await
    }
    async fn register_trigger(&self, t: &TriggerDefinitionDTO) -> RustvelloResult<()> {
        self.0.register_trigger(t).await
    }
    async fn get_trigger(
        &self,
        id: &TriggerDefinitionId,
    ) -> RustvelloResult<Option<TriggerDefinitionDTO>> {
        self.0.get_trigger(id).await
    }
    async fn get_triggers_for_condition(
        &self,
        id: &ConditionId,
    ) -> RustvelloResult<Vec<TriggerDefinitionDTO>> {
        self.0.get_triggers_for_condition(id).await
    }
    async fn remove_triggers_for_task(&self, task_id: &TaskId) -> RustvelloResult<u32> {
        self.0.remove_triggers_for_task(task_id).await
    }
    async fn record_valid_condition(&self, vc: &ValidCondition) -> RustvelloResult<()> {
        self.0.record_valid_condition(vc).await
    }
    async fn satisfied_conditions(
        &self,
        after: Option<&ConditionId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ConditionId, ConditionId>> {
        self.0.satisfied_conditions(after, size).await
    }
    async fn valid_conditions(
        &self,
        condition: &ConditionId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<ValidCondition, String>> {
        self.0.valid_conditions(condition, after, size).await
    }
    async fn list_events(
        &self,
        filter: &EventFilter,
        after: Option<&EventCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<EventRecord, EventCursor>> {
        self.0.list_events(filter, after, size).await
    }
    async fn list_trigger_runs(
        &self,
        filter: &TriggerRunFilter,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        self.0.list_trigger_runs(filter, after, size).await
    }
    async fn pending_trigger_runs(
        &self,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        self.0.pending_trigger_runs(after, size).await
    }
    async fn clear_valid_conditions(&self, ids: &[String]) -> RustvelloResult<()> {
        self.0.clear_valid_conditions(ids).await
    }
    async fn forget_consumed_conditions(&self, before: DateTime<Utc>) -> RustvelloResult<u64> {
        self.0.forget_consumed_conditions(before).await
    }
    async fn forget_events(&self, before: DateTime<Utc>, limit: usize) -> RustvelloResult<usize> {
        self.0.forget_events(before, limit).await
    }
    async fn note_report(&self, note: &ReportNote) -> RustvelloResult<()> {
        self.0.note_report(note).await
    }
    async fn clear_report(&self, note_id: &str) -> RustvelloResult<()> {
        self.0.clear_report(note_id).await
    }
    async fn open_reports(
        &self,
        noted_before: DateTime<Utc>,
        skip: usize,
        limit: usize,
    ) -> RustvelloResult<Vec<ReportNote>> {
        self.0.open_reports(noted_before, skip, limit).await
    }
    async fn get_last_cron_execution(
        &self,
        id: &ConditionId,
    ) -> RustvelloResult<Option<DateTime<Utc>>> {
        self.0.get_last_cron_execution(id).await
    }
    async fn store_cron_execution(
        &self,
        id: &ConditionId,
        time: DateTime<Utc>,
        expected: Option<DateTime<Utc>>,
    ) -> RustvelloResult<bool> {
        self.0.store_cron_execution(id, time, expected).await
    }
    async fn claim_trigger_run(&self, run_id: &TriggerRunId) -> RustvelloResult<bool> {
        self.0.claim_trigger_run(run_id).await
    }
    async fn store_event(&self, event: &EventRecord) -> RustvelloResult<()> {
        self.0.store_event(event).await
    }
    async fn get_event(&self, id: &str) -> RustvelloResult<Option<EventRecord>> {
        self.0.get_event(id).await
    }
    async fn store_trigger_run(&self, run: &TriggerRunRecord) -> RustvelloResult<()> {
        self.0.store_trigger_run(run).await
    }
    async fn get_trigger_run(
        &self,
        id: &TriggerRunId,
    ) -> RustvelloResult<Option<TriggerRunRecord>> {
        self.0.get_trigger_run(id).await
    }
    async fn purge(&self) -> RustvelloResult<()> {
        self.0.purge().await
    }
}

async fn app(sequential_claims: bool) -> RustvelloApp {
    let mut app = unrouted_app(sequential_claims).await;
    register_target(&mut app);
    app
}

fn register_target(app: &mut RustvelloApp) {
    app.register_task(
        target(),
        TaskConfig::default(),
        Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
}

async fn app_without_triggers(sequential_claims: bool) -> RustvelloApp {
    let mut app = Rustvello::builder()
        .app_id("fallback-faults")
        .memory()
        .build()
        .await
        .unwrap();
    if sequential_claims {
        app.set_trigger_manager(TriggerManager::new(Arc::new(SequentialClaimStore(
            MemTriggerStore::new(),
        ))));
    }
    app
}

async fn unrouted_app(sequential_claims: bool) -> RustvelloApp {
    let app = app_without_triggers(sequential_claims).await;
    let manager = app.trigger_manager().unwrap().clone();
    TriggerBuilder::new()
        .on_event(EVENT)
        .with_static_args(serde_json::json!({"batch": 3}))
        .build_and_register(&target(), manager.store())
        .await
        .unwrap();
    manager
        .emit_event(EVENT, serde_json::json!({}))
        .await
        .unwrap();
    app
}

async fn assert_exactly_once(app: &RustvelloApp, case: &str) {
    let invocations = app
        .orchestrator()
        .get_existing_invocations(&target(), None, ALL_STATUSES)
        .await
        .unwrap();
    assert_eq!(invocations.len(), 1, "{case}: {invocations:?}");
    let invocation_id = &invocations[0];
    let store = app.trigger_manager().unwrap().store();
    let runs = store.get_trigger_runs().await.unwrap();
    assert_eq!(runs.len(), 1, "{case}");
    assert_eq!(
        runs[0].triggered_invocation_id.as_ref(),
        Some(invocation_id),
        "{case}"
    );
    assert_eq!(
        &trigger_run_invocation_id(&runs[0].trigger_run_id),
        invocation_id
    );
    assert!(
        store.get_pending_trigger_runs().await.unwrap().is_empty(),
        "{case}"
    );
    assert!(
        store.get_valid_conditions().await.unwrap().is_empty(),
        "{case}"
    );
    let history = app
        .state_backend()
        .get_history(invocation_id)
        .await
        .unwrap();
    assert_eq!(
        history
            .iter()
            .filter(|h| h.status_record.status == InvocationStatus::Registered)
            .count(),
        1,
        "{case}: one registration"
    );
    // Any duplicate delivery of the same id is dropped at retrieval.
    let mut delivered = Vec::new();
    for _ in 0..3 {
        delivered.extend(app.get_invocations_to_run(10, &runner()).await.unwrap());
    }
    assert_eq!(
        delivered,
        vec![invocation_id.clone()],
        "{case}: one logical delivery"
    );
}

const POINTS: &[&str] = &[
    "trigger.claim.claimed",
    "trigger.claim.recorded",
    "trigger.claimed",
    "trigger.fallback.registered",
    "trigger.fallback.stored",
    "trigger.fallback.history",
    "trigger.fallback.routed",
    "trigger.published",
    "trigger.completed",
];

#[tokio::test]
async fn fallback_trigger_publication_is_exactly_once_after_failure_at_every_boundary() {
    let _serial = SERIAL.lock().await;
    for sequential_claims in [false, true] {
        for point in POINTS {
            // The atomic memory claim has no internal boundaries.
            if !sequential_claims && point.starts_with("trigger.claim.") {
                continue;
            }
            let case = format!("{point} sequential_claims={sequential_claims}");
            let app = app(sequential_claims).await;
            failpoints::arm_error(Some(point));
            let failed = app.trigger_loop_iteration(&runner()).await;
            failpoints::arm_error(None);
            assert!(failed.is_err(), "{case}: failpoint was not reached");
            let recovered = app.trigger_loop_iteration(&runner()).await.unwrap();
            assert!(app
                .trigger_loop_iteration(&runner())
                .await
                .unwrap()
                .is_empty());
            // Only a failure after completion leaves nothing for recovery to do.
            let expected = usize::from(*point != "trigger.completed");
            assert_eq!(
                recovered.len(),
                expected,
                "{case}: recovery publishes the firing"
            );
            assert_exactly_once(&app, &case).await;
        }
    }
}

#[tokio::test]
async fn unrouted_trigger_run_stays_pending_until_a_runner_can_publish_it() {
    let _serial = SERIAL.lock().await;
    let mut app = unrouted_app(false).await;
    assert!(app
        .trigger_loop_iteration(&runner())
        .await
        .unwrap()
        .is_empty());
    let store = app.trigger_manager().unwrap().store();
    assert_eq!(store.get_pending_trigger_runs().await.unwrap().len(), 1);
    register_target(&mut app);
    assert_eq!(
        app.trigger_loop_iteration(&runner()).await.unwrap().len(),
        1
    );
    assert_exactly_once(&app, "unrouted").await;
}

/// A condition shared by two triggers is consumed only after both are claimed.
#[tokio::test]
async fn shared_condition_fires_every_trigger_after_failure_between_claims() {
    let _serial = SERIAL.lock().await;
    for (sequential_claims, point) in [
        (true, "trigger.claim.claimed"),
        (true, "trigger.claim.recorded"),
        (false, "trigger.claimed"),
    ] {
        let case = format!("{point} sequential_claims={sequential_claims}");
        let mut app = app(sequential_claims).await;
        let second = TaskId::new("fallback", "second_target");
        app.register_task(
            second.clone(),
            TaskConfig::default(),
            Arc::new(|_| Ok("null".into())),
        )
        .unwrap();
        let manager = app.trigger_manager().unwrap().clone();
        TriggerBuilder::new()
            .on_event("shared_ready")
            .build_and_register(&target(), manager.store())
            .await
            .unwrap();
        TriggerBuilder::new()
            .on_event("shared_ready")
            .build_and_register(&second, manager.store())
            .await
            .unwrap();
        // Drain the fixture's own firing first.
        app.trigger_loop_iteration(&runner()).await.unwrap();
        manager
            .emit_event("shared_ready", serde_json::json!({}))
            .await
            .unwrap();

        failpoints::arm_error(Some(point));
        assert!(
            app.trigger_loop_iteration(&runner()).await.is_err(),
            "{case}"
        );
        failpoints::arm_error(None);
        app.trigger_loop_iteration(&runner()).await.unwrap();
        app.trigger_loop_iteration(&runner()).await.unwrap();

        for task in [target(), second.clone()] {
            let invocations = app
                .orchestrator()
                .get_existing_invocations(&task, None, ALL_STATUSES)
                .await
                .unwrap();
            // target(): one from the fixture event, one from the shared event.
            let expected = if task == second { 1 } else { 2 };
            assert_eq!(invocations.len(), expected, "{case}: {task}");
        }
        assert!(manager
            .store()
            .get_pending_trigger_runs()
            .await
            .unwrap()
            .is_empty());
    }
}

fn source() -> TaskId {
    TaskId::new("fallback", "source")
}

/// An app whose target is triggered by the source task, and one run of the source.
async fn app_with_source(
    sequential_claims: bool,
    trigger: TriggerBuilder,
) -> (RustvelloApp, InvocationId) {
    let mut app = app_without_triggers(sequential_claims).await;
    register_target(&mut app);
    app.register_task(
        source(),
        TaskConfig::default(),
        Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
    let manager = app.trigger_manager().unwrap().clone();
    trigger
        .with_static_args(serde_json::json!({"batch": 3}))
        .build_and_register(&target(), manager.store())
        .await
        .unwrap();
    let id = app
        .submit(&source(), SerializedArguments::new())
        .await
        .unwrap();
    (app, id)
}

async fn start_source(app: &RustvelloApp, id: &InvocationId) {
    let taken = app.get_invocations_to_run(1, &runner()).await.unwrap();
    assert_eq!(taken, vec![id.clone()]);
    app.set_invocation_status(id, InvocationStatus::Running, &runner())
        .await
        .unwrap();
}

async fn open_reports(app: &RustvelloApp) -> Vec<ReportNote> {
    app.trigger_manager()
        .unwrap()
        .store()
        .open_reports(soon(), 0, 10)
        .await
        .unwrap()
}

/// Every note is old enough for a sweep at this time.
fn soon() -> DateTime<Utc> {
    Utc::now() + Duration::seconds(60)
}

/// Fails if a result is written and its trigger never told, or told twice.
#[tokio::test]
async fn result_fires_exactly_once_after_failure_at_every_report_boundary() {
    let _serial = SERIAL.lock().await;
    for sequential_claims in [false, true] {
        for point in [
            "trigger.report.noted",
            "trigger.report.committed",
            "trigger.report.reported",
        ] {
            let case = format!("{point} sequential_claims={sequential_claims}");
            let (app, id) = app_with_source(
                sequential_claims,
                TriggerBuilder::new().on_result(&source()),
            )
            .await;
            start_source(&app, &id).await;

            failpoints::arm_error(Some(point));
            let failed = app.set_invocation_result(&id, "1", &runner()).await;
            failpoints::arm_error(None);
            assert!(failed.is_err(), "{case}: failpoint was not reached");
            assert_eq!(open_reports(&app).await.len(), 1, "{case}");
            if point == "trigger.report.noted" {
                // Nothing was written, so nothing is reported and the note waits.
                assert_eq!(app.sweep_trigger_reports_before(soon()).await.unwrap(), 0);
                assert_eq!(open_reports(&app).await.len(), 1, "{case}");
                app.set_invocation_result(&id, "1", &runner())
                    .await
                    .unwrap();
            }

            // Conditions that were recorded are consumed before the sweep repeats them.
            app.trigger_loop_iteration(&runner()).await.unwrap();
            let reported = app.sweep_trigger_reports_before(soon()).await.unwrap();
            assert_eq!(reported, 1, "{case}");
            app.trigger_loop_iteration(&runner()).await.unwrap();
            assert_eq!(app.sweep_trigger_reports_before(soon()).await.unwrap(), 0);
            assert!(open_reports(&app).await.is_empty(), "{case}");
            assert_exactly_once(&app, &case).await;
        }
    }
}

/// Fails if a refused status change leaves a note, or fires.
#[tokio::test]
async fn refused_status_change_reports_nothing() {
    let _serial = SERIAL.lock().await;
    let trigger = TriggerBuilder::new().on_status(&source(), &[InvocationStatus::Success]);
    let (app, id) = app_with_source(false, trigger).await;
    // The run was never started.
    app.set_invocation_status(&id, InvocationStatus::Success, &runner())
        .await
        .unwrap_err();
    assert!(open_reports(&app).await.is_empty());
    let created = app.trigger_loop_iteration(&runner()).await.unwrap();
    assert!(created.is_empty());
}

async fn trigger_run_count(app: &RustvelloApp) -> usize {
    app.trigger_manager()
        .unwrap()
        .store()
        .get_trigger_runs()
        .await
        .unwrap()
        .len()
}

/// Fails if a time slot recorded again after it was used pairs with a newer event.
#[tokio::test]
async fn repeated_cron_slot_does_not_fire_an_and_trigger_again() {
    let _serial = SERIAL.lock().await;
    for sequential_claims in [false, true] {
        let app = app_with_and_trigger(
            sequential_claims,
            TriggerBuilder::new()
                .on_cron(&Utc::now().format("%-S %-M %-H * * *").to_string())
                .unwrap()
                .on_event("paired"),
        )
        .await;
        let manager = app.trigger_manager().unwrap().clone();
        let event = serde_json::json!({});
        failpoints::arm_error(Some("trigger.cron.recorded"));
        let failed = app.trigger_loop_iteration(&runner()).await;
        failpoints::arm_error(None);
        assert!(failed.is_err(), "failpoint was not reached");
        let slot = manager.store().get_valid_conditions().await.unwrap();
        assert_eq!(slot.len(), 1);

        manager.emit_event("paired", event.clone()).await.unwrap();
        let created = app.trigger_loop_iteration(&runner()).await.unwrap();
        assert_eq!(created.len(), 1);

        // A slower runner records the slot it saw before the others used it.
        manager
            .store()
            .record_valid_condition(&slot[0])
            .await
            .unwrap();
        manager.emit_event("paired", event).await.unwrap();
        let created = app.trigger_loop_iteration(&runner()).await.unwrap();
        assert!(created.is_empty(), "the slot fired twice");
        assert_eq!(trigger_run_count(&app).await, 1);
    }
}

/// A claimed run of a task that no worker has: it stays in the outbox.
fn waiting_run(number: usize) -> TriggerRunRecord {
    let run_id = TriggerRunId::from(format!("waiting-{number}"));
    TriggerRunRecord {
        planned_invocation_id: Some(trigger_run_invocation_id(&run_id)),
        trigger_run_id: run_id,
        trigger_id: TriggerDefinitionId::from("gone"),
        task_id: TaskId::new("fallback", "gone"),
        logic: TriggerLogic::Or,
        arguments: serde_json::json!({}),
        participants: Vec::new(),
        claimed_at: Utc::now() - Duration::hours(1),
        executed_at: None,
        triggered_invocation_id: None,
        atomic_service_run_id: None,
        atomic_service_runner_id: None,
        skipped_reason: None,
    }
}

/// Fails if a condition used by a claim that was cut short pairs with a newer one, also
/// when more old runs wait than one read of the outbox gets.
#[tokio::test]
async fn interrupted_and_claim_does_not_reuse_its_conditions() {
    let _serial = SERIAL.lock().await;
    for waiting in [0, 1_200] {
        let app = app_with_and_trigger(
            true,
            TriggerBuilder::new().on_event("left").on_event("right"),
        )
        .await;
        let manager = app.trigger_manager().unwrap().clone();
        for number in 0..waiting {
            let run = waiting_run(number);
            manager.store().store_trigger_run(&run).await.unwrap();
        }
        let event = serde_json::json!({});
        manager.emit_event("left", event.clone()).await.unwrap();
        manager.emit_event("right", event.clone()).await.unwrap();
        failpoints::arm_error(Some("trigger.claim.recorded"));
        let failed = app.trigger_loop_iteration(&runner()).await;
        failpoints::arm_error(None);
        assert!(failed.is_err(), "failpoint was not reached");

        manager.emit_event("right", event).await.unwrap();
        let created = app.trigger_loop_iteration(&runner()).await.unwrap();
        assert_eq!(created.len(), 1, "behind {waiting}");
        let created = app.trigger_loop_iteration(&runner()).await.unwrap();
        assert!(created.is_empty(), "behind {waiting}");
        assert_eq!(trigger_run_count(&app).await, 1 + waiting);
    }
}

async fn app_with_and_trigger(sequential_claims: bool, trigger: TriggerBuilder) -> RustvelloApp {
    let mut app = app_without_triggers(sequential_claims).await;
    register_target(&mut app);
    let manager = app.trigger_manager().unwrap().clone();
    trigger
        .with_logic(TriggerLogic::And)
        .build_and_register(&target(), manager.store())
        .await
        .unwrap();
    app
}
