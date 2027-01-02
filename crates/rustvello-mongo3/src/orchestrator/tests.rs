use std::sync::Arc;

use chrono::Utc;
use mongodb::bson::doc;
use rustvello_core::error::{RustvelloError, TaskError};
use rustvello_core::orchestrator::OrchestratorStatus;
use rustvello_core::state_backend::{StateBackendCore, StateBackendQuery};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::{
    deserialize_record, serialize_record, Mongo3Orchestrator, CC_COL, HEARTBEAT_COL, INTENTS_COL,
    PARKED_COL, PLACES_COL, STATUS_COL, TURNS_COL, WAITERS_COL,
};
use crate::connection::testing;
use crate::fence;
use crate::state_backend::{
    result_fields, workflow_data_id, Mongo3StateBackend, RESULT_COL, WF_DATA_COL,
};

#[test]
fn serialize_deserialize_record_roundtrip() {
    let record = InvocationStatusRecord {
        status: InvocationStatus::Running,
        timestamp: Utc::now(),
        runner_id: Some(RunnerId::new()),
    };
    let json = serialize_record(&record).unwrap();
    let decoded = deserialize_record(&json).unwrap();
    assert_eq!(decoded.status, record.status);
    assert!(decoded.runner_id.is_some());
}

#[test]
fn deserialize_bad_json_returns_serialization_error() {
    let result = deserialize_record("{invalid}");
    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        RustvelloError::Serialization { .. }
    ));
}

#[test]
fn collection_names_are_distinct() {
    let cols = [
        STATUS_COL,
        WAITERS_COL,
        CC_COL,
        HEARTBEAT_COL,
        PARKED_COL,
        PLACES_COL,
        INTENTS_COL,
        TURNS_COL,
    ];
    for (i, a) in cols.iter().enumerate() {
        for (j, b) in cols.iter().enumerate() {
            if i != j {
                assert_ne!(a, b, "collection names at {i} and {j} collide");
            }
        }
    }
}

/// A run that `worker` runs.
async fn separate_run(control: &Mongo3Orchestrator, worker: &RunnerId) -> InvocationId {
    let call = CallDTO::new(TaskId::new("shop", "order"), SerializedArguments::new());
    let id = control.register_invocation(&call).await.unwrap();
    for status in [InvocationStatus::Pending, InvocationStatus::Running] {
        control
            .set_invocation_status(&id, status, Some(worker))
            .await
            .unwrap();
    }
    id
}

/// `worker` looks dead, and `next` runs its run.
async fn replace_worker(control: &Mongo3Orchestrator, id: &InvocationId, next: &RunnerId) {
    for status in [
        InvocationStatus::RunningRecovery,
        InvocationStatus::Rerouted,
        InvocationStatus::Pending,
        InvocationStatus::Running,
    ] {
        control
            .set_invocation_status(id, status, Some(next))
            .await
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_status_is_only_changed_from_the_record_that_was_read() {
    let (_server, pool) = testing::pool().await;
    let control = Mongo3Orchestrator::new(Arc::clone(&pool));
    let (old, new) = (RunnerId::from_string("old"), RunnerId::from_string("new"));
    let id = separate_run(&control, &old).await;
    let read = control.stored_status(&id).await.unwrap();
    replace_worker(&control, &id, &new).await;
    let success = InvocationStatus::Success;
    // The status has the same name as before, but another owner.
    let late = control.replace_status(&id, &read, success, Some(&old));
    let late = late.await.unwrap_err();
    assert!(
        matches!(late, RustvelloError::OwnershipViolation { .. }),
        "{late:?}"
    );

    // The same worker, but a later attempt.
    let read = control.stored_status(&id).await.unwrap();
    replace_worker(&control, &id, &new).await;
    let late = control.replace_status(&id, &read, success, Some(&new));
    let late = late.await.unwrap_err();
    assert!(
        matches!(late, RustvelloError::StatusRaceCondition { .. }),
        "{late:?}"
    );
    let now = control.get_invocation_status(&id).await.unwrap();
    assert_eq!(now.status, InvocationStatus::Running);
    assert_eq!(now.runner_id, Some(new));

    // Two workers take the same run: the second is told what it finds.
    let (old, new) = (RunnerId::from_string("old"), RunnerId::from_string("new"));
    for status in [
        InvocationStatus::RunningRecovery,
        InvocationStatus::Rerouted,
    ] {
        let moved = control.set_invocation_status(&id, status, Some(&new));
        moved.await.unwrap();
    }
    let read = control.stored_status(&id).await.unwrap();
    let pending = InvocationStatus::Pending;
    let taken = control.replace_status(&id, &read, pending, Some(&new));
    taken.await.unwrap();
    let late = control.replace_status(&id, &read, pending, Some(&old));
    let late = late.await.unwrap_err();
    assert!(
        matches!(late, RustvelloError::InvalidStatusTransition { .. }),
        "{late:?}"
    );
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_late_worker_cannot_store_its_result() {
    let (_server, pool) = testing::pool().await;
    let control = Mongo3Orchestrator::new(Arc::clone(&pool));
    let state = Mongo3StateBackend::new(Arc::clone(&pool));
    let (old, new) = (RunnerId::from_string("old"), RunnerId::from_string("new"));
    let (good, stale) = (Payload::inline("1"), Payload::inline("2"));
    let id = separate_run(&control, &old).await;
    replace_worker(&control, &id, &new).await;

    let late = state.store_result_for_runner(&id, &stale, &old).await;
    assert!(
        matches!(late, Err(RustvelloError::OwnershipViolation { .. })),
        "{late:?}"
    );
    let error = TaskError {
        error_type: "Stale".into(),
        message: "late".into(),
        traceback: None,
    };
    let late = state.store_error_for_runner(&id, &error, &old).await;
    assert!(
        matches!(late, Err(RustvelloError::OwnershipViolation { .. })),
        "{late:?}"
    );
    assert_eq!(state.get_result(&id).await.unwrap(), None);
    assert!(state.get_error(&id).await.unwrap().is_none());

    // It was checked just before it was replaced, and it writes before the other.
    let results = pool.db().await.unwrap().collection(RESULT_COL);
    let late = || result_fields(&stale).unwrap();
    assert!(fence::write(&results, id.as_str(), None, late())
        .await
        .unwrap());
    let seen = fence::mark_of(&results, id.as_str()).await.unwrap();
    assert!(seen.is_some());
    state
        .store_result_for_runner(&id, &good, &new)
        .await
        .unwrap();
    // Or after it, whatever it read before the check.
    for seen in [None, seen] {
        assert!(!fence::write(&results, id.as_str(), seen, late())
            .await
            .unwrap());
    }
    assert_eq!(state.get_result(&id).await.unwrap(), Some(good));
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_late_attempt_cannot_replace_a_saved_step() {
    let (_server, pool) = testing::pool().await;
    let state = Mongo3StateBackend::new(Arc::clone(&pool));
    let id = InvocationId::new();
    let (first, second) = (Payload::inline("attempt 1"), Payload::inline("attempt 2"));
    let (good, stale) = (Payload::inline("1"), Payload::inline("2"));
    state
        .set_workflow_data(&id, "guard", &second)
        .await
        .unwrap();
    let save = |guard, value| state.set_workflow_data_if(&id, ("guard", guard), "step", value);
    assert!(save(&second, &good).await.unwrap());
    assert!(!save(&first, &stale).await.unwrap());

    // The late attempt saw its guard just before that changed.
    let data = pool.db().await.unwrap().collection(WF_DATA_COL);
    let step = workflow_data_id(&id, "step");
    let fields = doc! { "value": "2" };
    assert!(!fence::write(&data, &step, None, fields).await.unwrap());
    let step = state.get_workflow_data(&id, "step").await.unwrap();
    assert_eq!(step.as_ref(), Some(&good));
    assert!(save(&second, &stale).await.unwrap(), "its own step");
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_result_is_stored_when_the_statuses_are_in_another_database() {
    let (_server, pool) = testing::pool().await;
    let state = Mongo3StateBackend::new(pool);
    let (id, result) = (InvocationId::new(), Payload::inline("1"));
    let worker = RunnerId::from_string("worker");
    state
        .store_result_for_runner(&id, &result, &worker)
        .await
        .unwrap();
    assert_eq!(state.get_result(&id).await.unwrap(), Some(result));
}
