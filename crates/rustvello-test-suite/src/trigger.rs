//! Shared trigger store test definitions.
//!
//! Each function tests a specific behavior of the [`TriggerStore`] trait.
//! Backend crates call these with their concrete implementation.

use chrono::{DateTime, Duration, SubsecRound, Utc};
use rustvello_core::trigger::{NotedReport, ReportNote, TriggerStore};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::status::InvocationStatus;
use rustvello_proto::trigger::{
    ConditionContext, ConditionId, CronCondition, EventCondition, EventContext, EventQuery,
    EventRecord, ExceptionCondition, ResultCondition, StatusCondition, StatusContext,
    TriggerCondition, TriggerDefinitionDTO, TriggerDefinitionId, TriggerLogic, TriggerRunId,
    TriggerRunParticipant, TriggerRunQuery, TriggerRunRecord, ValidCondition,
};

use crate::helpers::test_task_id;

/// Register a condition and retrieve it by ID.
pub async fn test_register_and_get_condition(store: &dyn TriggerStore) {
    let cond = TriggerCondition::Event(EventCondition {
        event_code: "payment".to_string(),
        payload_filter: None,
    });
    let id = store.register_condition(&cond).await.unwrap();
    let got = store.get_condition(&id).await.unwrap();
    assert!(got.is_some());
    assert_eq!(got.unwrap().condition_id(), id);
}

/// Query conditions by source task.
pub async fn test_get_conditions_for_task(store: &dyn TriggerStore) {
    let task_id = test_task_id("task");
    let cond = TriggerCondition::Status(StatusCondition {
        task_id: task_id.clone(),
        statuses: vec![InvocationStatus::Success],
        argument_filter: None,
    });
    store.register_condition(&cond).await.unwrap();

    let conds = store.get_conditions_for_task(&task_id).await.unwrap();
    assert_eq!(conds.len(), 1);

    let other = TaskId::new("mod", "other");
    let conds = store.get_conditions_for_task(&other).await.unwrap();
    assert!(conds.is_empty());
}

/// Query event conditions by event code.
pub async fn test_get_event_conditions(store: &dyn TriggerStore) {
    let cond = TriggerCondition::Event(EventCondition {
        event_code: "payment".to_string(),
        payload_filter: None,
    });
    store.register_condition(&cond).await.unwrap();

    let got = store.get_event_conditions("payment").await.unwrap();
    assert_eq!(got.len(), 1);

    let got = store.get_event_conditions("other").await.unwrap();
    assert!(got.is_empty());
}

/// Query cron conditions.
pub async fn test_get_cron_conditions(store: &dyn TriggerStore) {
    let cond = TriggerCondition::Cron(CronCondition {
        cron_expression: "* * * * *".to_string(),
        min_interval_seconds: 50,
    });
    store.register_condition(&cond).await.unwrap();

    let conds = store.get_cron_conditions().await.unwrap();
    assert_eq!(conds.len(), 1);
}

/// Register a trigger definition and retrieve it.
pub async fn test_register_and_get_trigger(store: &dyn TriggerStore) {
    let task_id = test_task_id("target");
    let cond_ids = vec![ConditionId::from("c1".to_string())];
    let trigger_id =
        TriggerDefinitionDTO::compute_trigger_id(&task_id, &cond_ids, TriggerLogic::Or);

    let trigger = TriggerDefinitionDTO {
        trigger_id: trigger_id.clone(),
        task_id,
        condition_ids: cond_ids,
        logic: TriggerLogic::Or,
        argument_template: Some(serde_json::json!({"key": "value"})),
        skip_if_running: false,
    };
    store.register_trigger(&trigger).await.unwrap();

    let got = store.get_trigger(&trigger_id).await.unwrap();
    assert!(got.is_some());
    let got = got.unwrap();
    assert_eq!(got.logic, TriggerLogic::Or);
    assert!(got.argument_template.is_some());
}

/// Query triggers linked to a condition.
pub async fn test_get_triggers_for_condition(store: &dyn TriggerStore) {
    let cond_id = ConditionId::from("c1".to_string());
    let task_id = test_task_id("target");
    let trigger = TriggerDefinitionDTO {
        trigger_id: TriggerDefinitionDTO::compute_trigger_id(
            &task_id,
            std::slice::from_ref(&cond_id),
            TriggerLogic::Or,
        ),
        task_id,
        condition_ids: vec![cond_id.clone()],
        logic: TriggerLogic::Or,
        argument_template: None,
        skip_if_running: false,
    };
    store.register_trigger(&trigger).await.unwrap();

    let triggers = store.get_triggers_for_condition(&cond_id).await.unwrap();
    assert_eq!(triggers.len(), 1);
}

/// Remove all triggers for a task.
pub async fn test_remove_triggers_for_task(store: &dyn TriggerStore) {
    let task_id = test_task_id("target");
    let trigger = TriggerDefinitionDTO {
        trigger_id: TriggerDefinitionId::from("t1".to_string()),
        task_id: task_id.clone(),
        condition_ids: vec![],
        logic: TriggerLogic::And,
        argument_template: None,
        skip_if_running: false,
    };
    store.register_trigger(&trigger).await.unwrap();

    let removed = store.remove_triggers_for_task(&task_id).await.unwrap();
    assert_eq!(removed, 1);

    let got = store
        .get_trigger(&TriggerDefinitionId::from("t1".to_string()))
        .await
        .unwrap();
    assert!(got.is_none());
}

/// Record, retrieve, and clear valid conditions.
pub async fn test_valid_condition_lifecycle(store: &dyn TriggerStore) {
    let vc = ValidCondition::new(
        ConditionId::from("c1".to_string()),
        ConditionContext::Event(EventContext {
            event_id: "e1".to_string(),
            event_code: "test".to_string(),
            payload: serde_json::json!({}),
        }),
    );
    let vc_id = vc.valid_condition_id.clone();

    store.record_valid_condition(&vc).await.unwrap();
    let vcs = store.get_valid_conditions().await.unwrap();
    assert_eq!(vcs.len(), 1);

    store.clear_valid_conditions(&[vc_id]).await.unwrap();
    let vcs = store.get_valid_conditions().await.unwrap();
    assert!(vcs.is_empty());
}

fn event_condition(key: &str, event_id: &str) -> ValidCondition {
    ValidCondition::with_key(
        ConditionId::from("repeated".to_string()),
        ConditionContext::Event(EventContext {
            event_id: event_id.to_string(),
            event_code: "test".to_string(),
            payload: serde_json::json!({}),
        }),
        key,
    )
}

/// Recording a condition again changes nothing, neither before nor after it was
/// consumed: a report repeated after a crash must not fire twice.
pub async fn test_repeated_valid_condition(store: &dyn TriggerStore) {
    let first = event_condition("slot_1", "first");
    let again = event_condition("slot_1", "again");
    let next = event_condition("slot_2", "next");
    assert_eq!(first.valid_condition_id, again.valid_condition_id);

    store.record_valid_condition(&first).await.unwrap();
    store.record_valid_condition(&again).await.unwrap();
    let valid = store.get_valid_conditions().await.unwrap();
    assert_eq!(valid.len(), 1);
    let ConditionContext::Event(event) = &valid[0].context else {
        panic!("another context: {:?}", valid[0].context);
    };
    assert_eq!(event.event_id, "first");

    let used = [first.valid_condition_id.clone()];
    store.clear_valid_conditions(&used).await.unwrap();
    store.record_valid_condition(&again).await.unwrap();
    assert!(store.get_valid_conditions().await.unwrap().is_empty());
    // Forgetting older ones keeps this one.
    let long_ago = Utc::now() - Duration::days(1);
    assert_eq!(store.forget_consumed_conditions(long_ago).await.unwrap(), 0);
    store.clear_valid_conditions(&used).await.unwrap();
    store.record_valid_condition(&again).await.unwrap();
    assert!(store.get_valid_conditions().await.unwrap().is_empty());

    // Forgetting consumed conditions leaves the ones still to use.
    store.record_valid_condition(&next).await.unwrap();
    store
        .forget_consumed_conditions(Utc::now() + Duration::days(1))
        .await
        .unwrap();
    let valid = store.get_valid_conditions().await.unwrap();
    assert_eq!(valid.len(), 1);
    assert_eq!(valid[0].valid_condition_id, next.valid_condition_id);
}

fn report_note(note_id: &str, noted_at: DateTime<Utc>) -> ReportNote {
    let invocation_id = InvocationId::from_string("noted-run");
    ReportNote {
        note_id: note_id.to_string(),
        invocation_id: invocation_id.clone(),
        runner_id: RunnerId::from_string("noted-runner"),
        status: InvocationStatus::Success,
        reports: vec![NotedReport {
            context: ConditionContext::Status(StatusContext {
                invocation_id,
                task_id: test_task_id("noted"),
                status: InvocationStatus::Success,
                arguments: std::collections::BTreeMap::new(),
            }),
            condition_ids: vec![ConditionId::from("c1".to_string())],
        }],
        noted_at,
    }
}

async fn open_note_ids(
    store: &dyn TriggerStore,
    noted_before: DateTime<Utc>,
    skip: usize,
    limit: usize,
) -> Vec<String> {
    store
        .open_reports(noted_before, skip, limit)
        .await
        .unwrap()
        .into_iter()
        .map(|note| note.note_id)
        .collect()
}

/// Notes of status changes: stored, listed by age, dropped.
pub async fn test_report_notes(store: &dyn TriggerStore) {
    let start = Utc::now().trunc_subsecs(3) - Duration::seconds(100);
    let at = |seconds: i64| start + Duration::seconds(seconds);
    let notes = [("second", 20), ("third", 30), ("first", 10)];
    for (note_id, seconds) in notes {
        let note = report_note(note_id, at(seconds));
        store.note_report(&note).await.unwrap();
    }

    assert_eq!(
        open_note_ids(store, at(100), 0, 10).await,
        ["first", "second", "third"]
    );
    assert_eq!(
        open_note_ids(store, at(20), 0, 10).await,
        ["first", "second"]
    );
    assert_eq!(open_note_ids(store, at(100), 1, 1).await, ["second"]);
    assert!(open_note_ids(store, at(100), 3, 10).await.is_empty());
    assert!(open_note_ids(store, at(9), 0, 10).await.is_empty());

    let note = store.open_reports(at(10), 0, 1).await.unwrap().remove(0);
    assert_eq!(note.invocation_id.as_str(), "noted-run");
    assert_eq!(note.runner_id.as_str(), "noted-runner");
    assert_eq!(note.status, InvocationStatus::Success);
    assert_eq!(note.noted_at, at(10));
    assert_eq!(note.reports.len(), 1);
    assert_eq!(note.reports[0].condition_ids[0].as_str(), "c1");
    assert!(matches!(
        note.reports[0].context,
        ConditionContext::Status(_)
    ));

    store.clear_report("second").await.unwrap();
    store.clear_report("second").await.unwrap();
    assert_eq!(
        open_note_ids(store, at(100), 0, 10).await,
        ["first", "third"]
    );

    store.purge().await.unwrap();
    assert!(open_note_ids(store, at(100), 0, 10).await.is_empty());
}

/// Cron execution with optimistic locking.
pub async fn test_cron_execution_optimistic_lock(store: &dyn TriggerStore) {
    let cond_id = ConditionId::from("cron1".to_string());
    let now = Utc::now();

    // First store succeeds (no previous execution)
    assert!(store
        .store_cron_execution(&cond_id, now, None)
        .await
        .unwrap());

    // Second store with wrong expected value fails
    assert!(!store
        .store_cron_execution(&cond_id, now, None)
        .await
        .unwrap());

    // Store with correct expected value succeeds
    let later = now + chrono::Duration::seconds(60);
    assert!(store
        .store_cron_execution(&cond_id, later, Some(now))
        .await
        .unwrap());
}

/// Claim trigger run deduplication.
pub async fn test_claim_trigger_run_dedup(store: &dyn TriggerStore) {
    let run_id = TriggerRunId::from("run-1".to_string());

    assert!(store.claim_trigger_run(&run_id).await.unwrap());
    assert!(!store.claim_trigger_run(&run_id).await.unwrap());
}

/// Purge clears all trigger data.
pub async fn test_purge_clears_all(store: &dyn TriggerStore) {
    let cond = TriggerCondition::Event(EventCondition {
        event_code: "test".to_string(),
        payload_filter: None,
    });
    store.register_condition(&cond).await.unwrap();
    store.purge().await.unwrap();

    let got = store.get_event_conditions("test").await.unwrap();
    assert!(got.is_empty());
}

/// Multiple cron conditions can coexist and be retrieved.
pub async fn test_multiple_cron_conditions(store: &dyn TriggerStore) {
    let cond1 = TriggerCondition::Cron(CronCondition {
        cron_expression: "0 * * * *".to_string(), // every hour
        min_interval_seconds: 50,
    });
    let cond2 = TriggerCondition::Cron(CronCondition {
        cron_expression: "*/5 * * * *".to_string(), // every 5 minutes
        min_interval_seconds: 240,
    });
    let cond3 = TriggerCondition::Cron(CronCondition {
        cron_expression: "0 0 * * *".to_string(), // daily at midnight
        min_interval_seconds: 3500,
    });

    let id1 = store.register_condition(&cond1).await.unwrap();
    let id2 = store.register_condition(&cond2).await.unwrap();
    let id3 = store.register_condition(&cond3).await.unwrap();

    // All three should be distinct
    assert_ne!(id1, id2);
    assert_ne!(id2, id3);

    let crons = store.get_cron_conditions().await.unwrap();
    assert_eq!(crons.len(), 3);
}

/// Cron execution history: get_last_cron_execution returns None initially,
/// then the stored value.
pub async fn test_cron_execution_history(store: &dyn TriggerStore) {
    let cond_id = ConditionId::from("cron_hist_1".to_string());

    // Initially no execution
    let last = store.get_last_cron_execution(&cond_id).await.unwrap();
    assert!(last.is_none(), "Should have no initial execution");

    // Store an execution
    let now = Utc::now();
    assert!(store
        .store_cron_execution(&cond_id, now, None)
        .await
        .unwrap());

    // Now last execution should be set
    let last = store.get_last_cron_execution(&cond_id).await.unwrap();
    assert!(last.is_some(), "Should have recorded execution");
    let diff = (last.unwrap() - now).num_milliseconds().unsigned_abs();
    assert!(diff < 1000, "Stored timestamp should match");
}

/// Sequential cron executions with correct optimistic lock chaining.
pub async fn test_cron_sequential_executions(store: &dyn TriggerStore) {
    let cond_id = ConditionId::from("cron_seq_1".to_string());
    let t1 = Utc::now() - chrono::Duration::seconds(120);
    let t2 = Utc::now() - chrono::Duration::seconds(60);
    let t3 = Utc::now();

    // First execution (no previous)
    assert!(store
        .store_cron_execution(&cond_id, t1, None)
        .await
        .unwrap());

    // Second with correct expected (t1)
    assert!(store
        .store_cron_execution(&cond_id, t2, Some(t1))
        .await
        .unwrap());

    // Third with wrong expected (t1 instead of t2) → rejected
    assert!(!store
        .store_cron_execution(&cond_id, t3, Some(t1))
        .await
        .unwrap());

    // Third with correct expected (t2)
    assert!(store
        .store_cron_execution(&cond_id, t3, Some(t2))
        .await
        .unwrap());

    // Verify final state
    let last = store.get_last_cron_execution(&cond_id).await.unwrap();
    assert!(last.is_some());
    let diff = (last.unwrap() - t3).num_milliseconds().unsigned_abs();
    assert!(diff < 1000, "Final timestamp should be t3");
}

/// AND trigger logic requires all conditions to be valid.
pub async fn test_trigger_and_logic(store: &dyn TriggerStore) {
    let task_id = test_task_id("and_target");
    let cond1 = TriggerCondition::Event(EventCondition {
        event_code: "evt_a".to_string(),
        payload_filter: None,
    });
    let cond2 = TriggerCondition::Event(EventCondition {
        event_code: "evt_b".to_string(),
        payload_filter: None,
    });
    let id1 = store.register_condition(&cond1).await.unwrap();
    let id2 = store.register_condition(&cond2).await.unwrap();

    let trigger = TriggerDefinitionDTO {
        trigger_id: TriggerDefinitionDTO::compute_trigger_id(
            &task_id,
            &[id1.clone(), id2.clone()],
            TriggerLogic::And,
        ),
        task_id,
        condition_ids: vec![id1.clone(), id2.clone()],
        logic: TriggerLogic::And,
        argument_template: None,
        skip_if_running: false,
    };
    store.register_trigger(&trigger).await.unwrap();

    // Verify both conditions are linked
    let triggers1 = store.get_triggers_for_condition(&id1).await.unwrap();
    let triggers2 = store.get_triggers_for_condition(&id2).await.unwrap();
    assert_eq!(triggers1.len(), 1);
    assert_eq!(triggers2.len(), 1);
    assert_eq!(triggers1[0].logic, TriggerLogic::And);
    assert_eq!(triggers1[0].condition_ids.len(), 2);
}

/// `get_all_conditions` returns every condition type, not just cron.
pub async fn test_get_all_conditions(store: &dyn TriggerStore) {
    // Register one condition per type (Cron, Event, Status, Result, Exception)
    let task_id = test_task_id("all_cond_task");

    let cron = TriggerCondition::Cron(CronCondition {
        cron_expression: "0 0 * * *".to_string(),
        min_interval_seconds: 50,
    });
    let event = TriggerCondition::Event(EventCondition {
        event_code: "all_evt".to_string(),
        payload_filter: None,
    });
    let status = TriggerCondition::Status(StatusCondition {
        task_id: task_id.clone(),
        statuses: vec![InvocationStatus::Success],
        argument_filter: None,
    });
    let result = TriggerCondition::Result(ResultCondition {
        task_id: task_id.clone(),
        argument_filter: None,
        result_filter: None,
    });
    let exception = TriggerCondition::Exception(ExceptionCondition {
        task_id: task_id.clone(),
        exception_types: vec!["ValueError".to_string()],
        argument_filter: None,
    });

    let id_cron = store.register_condition(&cron).await.unwrap();
    let id_event = store.register_condition(&event).await.unwrap();
    let id_status = store.register_condition(&status).await.unwrap();
    let id_result = store.register_condition(&result).await.unwrap();
    let id_exception = store.register_condition(&exception).await.unwrap();

    let all = store.get_all_conditions().await.unwrap();
    let all_ids: std::collections::HashSet<String> =
        all.iter().map(|(id, _)| id.as_str().to_owned()).collect();

    assert!(
        all_ids.contains(id_cron.as_str()),
        "get_all_conditions must include Cron conditions"
    );
    assert!(
        all_ids.contains(id_event.as_str()),
        "get_all_conditions must include Event conditions"
    );
    assert!(
        all_ids.contains(id_status.as_str()),
        "get_all_conditions must include Status conditions"
    );
    assert!(
        all_ids.contains(id_result.as_str()),
        "get_all_conditions must include Result conditions"
    );
    assert!(
        all_ids.contains(id_exception.as_str()),
        "get_all_conditions must include Exception conditions"
    );
    assert!(
        all.len() >= 5,
        "Expected at least 5 conditions, got {}",
        all.len()
    );
}

/// Monitoring-capable stores preserve and query event/run relationships.
pub async fn test_monitoring_records(store: &dyn TriggerStore) {
    let event = EventRecord {
        event_id: "suite-event".into(),
        event_code: "suite-code".into(),
        payload: serde_json::json!({"value": 1}),
        timestamp: Utc::now(),
        matched_condition_ids: vec![ConditionId::from("suite-condition")],
        valid_condition_ids: vec!["suite-valid".into()],
        triggered_invocation_ids: Vec::new(),
        emitted_by_invocation_id: None,
        emitted_by_task_id: None,
        emitted_by_runner_id: None,
    };
    store.store_event(&event).await.unwrap();
    let run = TriggerRunRecord {
        trigger_run_id: TriggerRunId::from("suite-run"),
        trigger_id: TriggerDefinitionId::from("suite-trigger"),
        task_id: test_task_id("suite-target"),
        logic: TriggerLogic::Or,
        arguments: serde_json::json!({}),
        participants: vec![TriggerRunParticipant {
            context_type: "event".into(),
            condition_id: ConditionId::from("suite-condition"),
            valid_condition_id: "suite-valid".into(),
            event_id: Some(event.event_id.clone()),
            source_invocation_id: None,
            context_summary: "suite-code".into(),
        }],
        claimed_at: Utc::now(),
        executed_at: None,
        planned_invocation_id: None,
        triggered_invocation_id: None,
        atomic_service_run_id: None,
        atomic_service_runner_id: None,
        skipped_reason: None,
    };
    store.store_trigger_run(&run).await.unwrap();

    assert_eq!(
        store
            .get_events(&EventQuery {
                event_code: Some("suite-code".into()),
                ..EventQuery::default()
            })
            .await
            .unwrap(),
        vec![event]
    );
    assert_eq!(
        store
            .get_trigger_runs(&TriggerRunQuery {
                event_id: Some("suite-event".into()),
                ..TriggerRunQuery::default()
            })
            .await
            .unwrap(),
        vec![run]
    );
}

/// The trigger outbox: a claim records the run with its planned invocation,
/// consumes its valid conditions, stays pending until completion, and a
/// repeated claim neither re-claims nor resets a completed run.
pub async fn test_trigger_run_outbox(store: &dyn TriggerStore) {
    use rustvello_core::trigger::trigger_run_invocation_id;
    use rustvello_proto::identifiers::InvocationId;

    let vc = ValidCondition {
        valid_condition_id: "outbox-valid".into(),
        condition_id: ConditionId::from("outbox-condition"),
        context: ConditionContext::Event(EventContext {
            event_id: "outbox-event".into(),
            event_code: "outbox".into(),
            payload: serde_json::json!({}),
        }),
    };
    store.record_valid_condition(&vc).await.unwrap();
    let run_id = TriggerRunId::from("outbox-run");
    let planned = trigger_run_invocation_id(&run_id);
    assert_eq!(
        planned,
        trigger_run_invocation_id(&run_id),
        "deterministic id"
    );
    assert!(InvocationId::try_from_string(planned.to_string()).is_ok());
    let record = TriggerRunRecord {
        trigger_run_id: run_id.clone(),
        trigger_id: TriggerDefinitionId::from("outbox-trigger"),
        task_id: test_task_id("outbox-target"),
        logic: TriggerLogic::Or,
        arguments: serde_json::json!({"n": 1}),
        participants: Vec::new(),
        claimed_at: Utc::now(),
        executed_at: None,
        planned_invocation_id: Some(planned.clone()),
        triggered_invocation_id: None,
        atomic_service_run_id: None,
        atomic_service_runner_id: None,
        skipped_reason: None,
    };
    let consumed = [vc.valid_condition_id.clone()];

    assert_eq!(
        store
            .claim_trigger_runs_with_records(std::slice::from_ref(&record), &consumed)
            .await
            .unwrap(),
        vec![true]
    );
    assert!(store.get_valid_conditions().await.unwrap().is_empty());
    let pending = store.get_pending_trigger_runs(10).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].planned_invocation_id.as_ref(), Some(&planned));

    // A second evaluator sees the claim, still consumes a re-recorded condition.
    store.record_valid_condition(&vc).await.unwrap();
    assert_eq!(
        store
            .claim_trigger_runs_with_records(std::slice::from_ref(&record), &consumed)
            .await
            .unwrap(),
        vec![false]
    );
    assert!(store.get_valid_conditions().await.unwrap().is_empty());
    assert_eq!(store.get_pending_trigger_runs(10).await.unwrap().len(), 1);

    // Completion drains the outbox; a late duplicate claim does not reset it.
    let mut completed = record.clone();
    completed.triggered_invocation_id = Some(planned.clone());
    completed.executed_at = Some(Utc::now());
    store.store_trigger_run(&completed).await.unwrap();
    assert!(store.get_pending_trigger_runs(10).await.unwrap().is_empty());
    assert_eq!(
        store
            .claim_trigger_runs_with_records(std::slice::from_ref(&record), &consumed)
            .await
            .unwrap(),
        vec![false]
    );
    assert!(store.get_pending_trigger_runs(10).await.unwrap().is_empty());
    assert_eq!(
        store
            .get_trigger_run(&run_id)
            .await
            .unwrap()
            .unwrap()
            .triggered_invocation_id,
        Some(planned)
    );

    // Records without a planned invocation (written before the outbox) are never pending.
    let mut legacy = record.clone();
    legacy.trigger_run_id = TriggerRunId::from("outbox-legacy");
    legacy.planned_invocation_id = None;
    store.store_trigger_run(&legacy).await.unwrap();
    assert!(store.get_pending_trigger_runs(10).await.unwrap().is_empty());
}

/// A backend's declared guarantees match what its ports actually provide.
///
/// `atomic_publication` may only be declared guaranteed by a control backend
/// that exposes a runtime publication port, and trigger atomicity only by a
/// store whose claim commits atomically.
pub fn test_declared_guarantees(
    control: &dyn rustvello_core::orchestrator::InvocationControlBackend,
    store: &dyn TriggerStore,
) {
    use rustvello_core::guarantees::{backend_guarantees, GuaranteeLevel};
    let profile = control
        .guarantee_profile()
        .expect("backend declares a guarantee profile");
    let declared = backend_guarantees(profile).expect("profile is in the matrix");
    if declared.atomic_publication.level == GuaranteeLevel::Guaranteed {
        assert!(
            control.runtime_publication().is_some(),
            "{profile}: guaranteed atomic publication needs a publication port"
        );
    }
    if control.runtime_publication().is_none() {
        assert_eq!(
            declared.atomic_publication.level,
            GuaranteeLevel::NotSupported,
            "{profile}: no publication port"
        );
    }
    if declared.trigger_atomicity.level == GuaranteeLevel::Guaranteed {
        assert!(
            store.atomic_trigger_claims(),
            "{profile}: guaranteed trigger atomicity needs atomic claims"
        );
    }
}

/// Macro to generate all trigger suite tests for a given setup expression.
///
/// # Example
///
/// ```rust,ignore
/// use rustvello_test_suite::trigger_suite;
/// use rustvello_mem::trigger::MemTriggerStore;
///
/// trigger_suite!(MemTriggerStore::new());
/// ```
#[macro_export]
macro_rules! trigger_suite {
    ($setup:expr) => {
        #[tokio::test]
        async fn suite_trigger_register_and_get_condition() {
            let store = $setup;
            $crate::trigger::test_register_and_get_condition(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_get_conditions_for_task() {
            let store = $setup;
            $crate::trigger::test_get_conditions_for_task(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_get_event_conditions() {
            let store = $setup;
            $crate::trigger::test_get_event_conditions(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_get_cron_conditions() {
            let store = $setup;
            $crate::trigger::test_get_cron_conditions(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_register_and_get_trigger() {
            let store = $setup;
            $crate::trigger::test_register_and_get_trigger(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_get_triggers_for_condition() {
            let store = $setup;
            $crate::trigger::test_get_triggers_for_condition(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_remove_triggers_for_task() {
            let store = $setup;
            $crate::trigger::test_remove_triggers_for_task(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_valid_condition_lifecycle() {
            let store = $setup;
            $crate::trigger::test_valid_condition_lifecycle(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_cron_execution_optimistic_lock() {
            let store = $setup;
            $crate::trigger::test_cron_execution_optimistic_lock(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_claim_trigger_run_dedup() {
            let store = $setup;
            $crate::trigger::test_claim_trigger_run_dedup(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_purge_clears_all() {
            let store = $setup;
            $crate::trigger::test_purge_clears_all(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_multiple_cron_conditions() {
            let store = $setup;
            $crate::trigger::test_multiple_cron_conditions(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_cron_execution_history() {
            let store = $setup;
            $crate::trigger::test_cron_execution_history(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_cron_sequential_executions() {
            let store = $setup;
            $crate::trigger::test_cron_sequential_executions(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_and_logic() {
            let store = $setup;
            $crate::trigger::test_trigger_and_logic(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_get_all_conditions() {
            let store = $setup;
            $crate::trigger::test_get_all_conditions(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_monitoring_records() {
            let store = $setup;
            $crate::trigger::test_monitoring_records(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_repeated_valid_condition() {
            let store = $setup;
            $crate::trigger::test_repeated_valid_condition(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_report_notes() {
            let store = $setup;
            $crate::trigger::test_report_notes(&store).await;
        }

        #[tokio::test]
        async fn suite_trigger_run_outbox() {
            let store = $setup;
            $crate::trigger::test_trigger_run_outbox(&store).await;
        }
    };
}

/// Async-setup variant of [`trigger_suite!`] for testcontainers backends.
///
/// `$setup` is an async expression returning `(_guard, trigger_store)`.
/// Tests are `#[ignore = "requires Docker"]`.
#[macro_export]
macro_rules! async_trigger_suite {
    ($setup:expr) => {
        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_register_and_get_condition() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_register_and_get_condition(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_get_conditions_for_task() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_get_conditions_for_task(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_get_event_conditions() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_get_event_conditions(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_get_cron_conditions() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_get_cron_conditions(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_register_and_get_trigger() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_register_and_get_trigger(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_get_triggers_for_condition() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_get_triggers_for_condition(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_remove_triggers_for_task() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_remove_triggers_for_task(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_valid_condition_lifecycle() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_valid_condition_lifecycle(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_cron_execution_optimistic_lock() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_cron_execution_optimistic_lock(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_claim_trigger_run_dedup() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_claim_trigger_run_dedup(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_purge_clears_all() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_purge_clears_all(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_multiple_cron_conditions() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_multiple_cron_conditions(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_cron_execution_history() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_cron_execution_history(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_cron_sequential_executions() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_cron_sequential_executions(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_and_logic() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_trigger_and_logic(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_get_all_conditions() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_get_all_conditions(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_monitoring_records() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_monitoring_records(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_repeated_valid_condition() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_repeated_valid_condition(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_report_notes() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_report_notes(&store).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_trigger_run_outbox() {
            let (_c, store) = $setup.await;
            $crate::trigger::test_trigger_run_outbox(&store).await;
        }
    };
}
