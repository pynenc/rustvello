//! Shared retention-purge test definitions.
//!
//! The purge removes every stored record of a finished invocation across the
//! control backend, the state backend and the client data store (see
//! `rustvello_core::purge`). These tests run the backend half of a purge pass
//! (`due_for_purge`, `purge_invocation`, `remove_invocation`,
//! `remove_unused`) on backends that share one store.

use std::sync::Arc;
use std::time::Duration;

use rustvello_core::client_data_store::{generate_reference_key, ClientDataStore};
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::state_backend::StateBackend;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::status::InvocationStatus;

use crate::helpers::test_task_id;

/// Control backend, state backend and client data store sharing one store.
pub struct PurgeBackends {
    pub orchestrator: Arc<dyn InvocationControlBackend>,
    pub state_backend: Arc<dyn StateBackend>,
    pub client_data_store: Arc<dyn ClientDataStore>,
}

/// Register an invocation in both backends and record its history.
async fn register(b: &PurgeBackends, call: &CallDTO, runner: &RunnerId) -> InvocationId {
    let id = InvocationId::new();
    let record = b
        .orchestrator
        .register_invocation_with_id(&id, call, Some(runner))
        .await
        .unwrap();
    let invocation = InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone());
    b.state_backend
        .upsert_invocation(&invocation, call)
        .await
        .unwrap();
    b.state_backend
        .add_history(&InvocationHistory::new(id.clone(), record, None).with_runner(runner.clone()))
        .await
        .unwrap();
    id
}

/// Run an invocation to `Success` with `result`, recording the history.
async fn finish(b: &PurgeBackends, id: &InvocationId, runner: &RunnerId, result: &str) {
    for status in [
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Success,
    ] {
        let record = b
            .orchestrator
            .set_invocation_status(id, status, Some(runner))
            .await
            .unwrap();
        b.state_backend
            .add_history(
                &InvocationHistory::new(id.clone(), record, None).with_runner(runner.clone()),
            )
            .await
            .unwrap();
    }
    b.state_backend.store_result(id, result).await.unwrap();
    b.orchestrator.schedule_auto_purge(id).await.unwrap();
}

/// Purge one invocation the way a purge pass does: state, then control, then
/// client data the invocation held.
async fn purge(b: &PurgeBackends, id: &InvocationId) {
    let removed = b.state_backend.purge_invocation(id).await.unwrap();
    b.orchestrator.remove_invocation(id).await.unwrap();
    let later = chrono::Utc::now() + chrono::TimeDelta::seconds(2);
    b.client_data_store
        .remove_unused(&removed.client_data_keys, later)
        .await
        .unwrap();
}

fn call_with(task_id: &TaskId, value: &str) -> CallDTO {
    let mut args = SerializedArguments::new();
    args.insert("payload".to_owned(), value.to_owned());
    CallDTO::new(task_id.clone(), args)
}

/// After the purge of an old finished invocation every read of it reports
/// nothing, while a recent finished one and a running one are untouched.
pub async fn test_purge_removes_every_record(b: &PurgeBackends) {
    let task_id = test_task_id("purge_task");
    let old_runner = RunnerId::new();
    let other_runner = RunnerId::new();

    // Large argument and result kept in the client data store.
    let argument = "argument ".repeat(64);
    let argument_key = generate_reference_key(&argument);
    b.client_data_store
        .store(&argument_key, &argument)
        .await
        .unwrap();
    let result = "result ".repeat(64);
    let result_key = generate_reference_key(&result);
    b.client_data_store
        .store(&result_key, &result)
        .await
        .unwrap();

    let old_call = call_with(&task_id, &argument_key);
    let old = register(b, &old_call, &old_runner).await;
    finish(b, &old, &old_runner, &result_key).await;
    b.state_backend
        .set_workflow_data(&old, "step", "1")
        .await
        .unwrap();
    let child = InvocationId::new();
    b.state_backend
        .store_workflow_sub_invocation(&old, &child)
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(20)).await;
    let cutoff = chrono::Utc::now();
    tokio::time::sleep(Duration::from_millis(20)).await;

    let recent = register(b, &call_with(&task_id, "\"recent\""), &other_runner).await;
    finish(b, &recent, &other_runner, "\"done\"").await;
    let running = register(b, &call_with(&task_id, "\"running\""), &other_runner).await;
    b.orchestrator
        .set_invocation_status(&running, InvocationStatus::Pending, Some(&other_runner))
        .await
        .unwrap();

    let due = b.orchestrator.due_for_purge(cutoff, 100).await.unwrap();
    assert_eq!(
        due,
        vec![old.clone()],
        "only the old finished invocation is due"
    );
    let count_before = b
        .orchestrator
        .count_invocations(Some(&task_id), None)
        .await
        .unwrap();

    purge(b, &old).await;

    // Control records.
    assert!(b.orchestrator.get_invocation_status(&old).await.is_err());
    assert!(!b
        .orchestrator
        .get_invocations_by_task(&task_id)
        .await
        .unwrap()
        .contains(&old));
    assert!(b
        .orchestrator
        .get_invocations_by_call(&old_call.call_id)
        .await
        .unwrap()
        .is_empty());
    assert!(!b
        .orchestrator
        .get_invocations_by_status(InvocationStatus::Success, Some(&task_id))
        .await
        .unwrap()
        .contains(&old));
    assert!(!b
        .orchestrator
        .get_invocation_ids_paginated(Some(&task_id), None, 100, 0)
        .await
        .unwrap()
        .contains(&old));
    assert_eq!(
        b.orchestrator
            .count_invocations(Some(&task_id), None)
            .await
            .unwrap(),
        count_before - 1
    );
    assert_eq!(
        b.orchestrator.get_invocation_retries(&old).await.unwrap(),
        0
    );
    assert!(b
        .orchestrator
        .due_for_purge(chrono::Utc::now(), 100)
        .await
        .unwrap()
        .iter()
        .all(|id| *id != old));

    // State records.
    assert!(b.state_backend.get_invocation(&old).await.is_err());
    assert!(b.state_backend.get_call(&old_call.call_id).await.is_err());
    assert!(b.state_backend.get_history(&old).await.unwrap().is_empty());
    assert!(b.state_backend.get_result(&old).await.unwrap().is_none());
    assert!(b.state_backend.get_error(&old).await.unwrap().is_none());
    assert!(b
        .state_backend
        .get_workflow_data(&old, "step")
        .await
        .unwrap()
        .is_none());
    assert!(b
        .state_backend
        .get_workflow_sub_invocations(&old)
        .await
        .unwrap()
        .is_empty());
    assert!(!b
        .state_backend
        .get_invocation_ids_by_runner(old_runner.as_str(), 0, 0)
        .await
        .unwrap()
        .contains(&old));
    assert!(!b
        .state_backend
        .runner_is_referenced(old_runner.as_str())
        .await
        .unwrap());

    // Client data only it held.
    assert!(b.client_data_store.retrieve(&argument_key).await.is_err());
    assert!(b.client_data_store.retrieve(&result_key).await.is_err());

    // The recent finished and the running invocation are untouched.
    for id in [&recent, &running] {
        assert!(b.orchestrator.get_invocation_status(id).await.is_ok());
        assert!(b.state_backend.get_invocation(id).await.is_ok());
        assert!(!b.state_backend.get_history(id).await.unwrap().is_empty());
    }
    assert_eq!(
        b.state_backend
            .get_result(&recent)
            .await
            .unwrap()
            .as_deref(),
        Some("\"done\"")
    );
    assert!(b
        .state_backend
        .runner_is_referenced(other_runner.as_str())
        .await
        .unwrap());
}

/// A call shared by another invocation, and client data stored again
/// recently, outlive the purge of one of their users.
pub async fn test_purge_keeps_shared_records(b: &PurgeBackends) {
    let task_id = test_task_id("purge_shared_task");
    let runner = RunnerId::new();
    let argument = "shared ".repeat(64);
    let key = generate_reference_key(&argument);
    b.client_data_store.store(&key, &argument).await.unwrap();
    let call = call_with(&task_id, &key);
    let first = register(b, &call, &runner).await;
    let second = register(b, &call, &runner).await;
    finish(b, &first, &runner, "1").await;

    let removed = b.state_backend.purge_invocation(&first).await.unwrap();
    b.orchestrator.remove_invocation(&first).await.unwrap();
    assert!(
        removed.client_data_keys.is_empty(),
        "a shared call keeps its client data"
    );
    assert!(b.state_backend.get_call(&call.call_id).await.is_ok());
    assert!(b.state_backend.get_invocation(&second).await.is_ok());
    assert_eq!(
        b.orchestrator
            .get_invocations_by_call(&call.call_id)
            .await
            .unwrap(),
        vec![second.clone()]
    );

    // Client data stored after the cutoff is kept even when listed.
    let cutoff = chrono::Utc::now() - chrono::TimeDelta::hours(1);
    assert_eq!(
        b.client_data_store
            .remove_unused(std::slice::from_ref(&key), cutoff)
            .await
            .unwrap(),
        0
    );
    assert!(b.client_data_store.retrieve(&key).await.is_ok());
}

/// `due_for_purge` returns the oldest entries first, at most `limit`, and a
/// rescheduled entry moves to the back.
pub async fn test_due_for_purge_is_ordered_and_bounded(b: &PurgeBackends) {
    let task_id = test_task_id("purge_order_task");
    let mut ids = Vec::new();
    for _ in 0..3 {
        let id = b
            .orchestrator
            .register_invocation(&CallDTO::new(task_id.clone(), SerializedArguments::new()))
            .await
            .unwrap();
        b.orchestrator.schedule_auto_purge(&id).await.unwrap();
        ids.push(id);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let now = chrono::Utc::now();
    assert_eq!(
        b.orchestrator.due_for_purge(now, 2).await.unwrap(),
        ids[..2].to_vec()
    );
    // The bound is inclusive and in milliseconds: reschedule after `now`.
    tokio::time::sleep(Duration::from_millis(20)).await;
    b.orchestrator.schedule_auto_purge(&ids[0]).await.unwrap();
    let later = chrono::Utc::now();
    assert_eq!(
        b.orchestrator.due_for_purge(later, 3).await.unwrap(),
        vec![ids[1].clone(), ids[2].clone(), ids[0].clone()]
    );
    assert_eq!(
        b.orchestrator.due_for_purge(now, 3).await.unwrap(),
        vec![ids[1].clone(), ids[2].clone()]
    );
}

#[macro_export]
macro_rules! purge_suite {
    ($setup:expr) => {
        #[tokio::test]
        async fn suite_purge_removes_every_record() {
            let backends = $setup;
            $crate::purge::test_purge_removes_every_record(&backends).await;
        }

        #[tokio::test]
        async fn suite_purge_keeps_shared_records() {
            let backends = $setup;
            $crate::purge::test_purge_keeps_shared_records(&backends).await;
        }

        #[tokio::test]
        async fn suite_purge_due_is_ordered_and_bounded() {
            let backends = $setup;
            $crate::purge::test_due_for_purge_is_ordered_and_bounded(&backends).await;
        }
    };
}

#[macro_export]
macro_rules! async_purge_suite {
    ($setup:expr) => {
        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_purge_removes_every_record() {
            let (_c, backends) = $setup.await;
            $crate::purge::test_purge_removes_every_record(&backends).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_purge_keeps_shared_records() {
            let (_c, backends) = $setup.await;
            $crate::purge::test_purge_keeps_shared_records(&backends).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_purge_due_is_ordered_and_bounded() {
            let (_c, backends) = $setup.await;
            $crate::purge::test_due_for_purge_is_ordered_and_bounded(&backends).await;
        }
    };
}
