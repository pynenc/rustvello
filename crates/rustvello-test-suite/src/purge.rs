//! Shared retention-purge test definitions.
//!
//! The purge removes every stored record of a finished invocation across the
//! control backend and the state backend, then releases the invocation's
//! payload holds so the sweep can delete values nobody else uses (see
//! `rustvello_core::purge`). These tests run the backend half of a purge pass
//! (`due_for_purge`, `purge_invocation`, `remove_invocation`, `release`,
//! `sweep`) on backends that share one store.

use std::sync::Arc;
use std::time::Duration;

use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::payload::{PayloadManager, PayloadStore};
use rustvello_core::state_backend::StateBackend;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::PayloadConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::InvocationStatus;

use crate::helpers::test_task_id;

/// Control backend, state backend and payload store sharing one store.
pub struct PurgeBackends {
    pub orchestrator: Arc<dyn InvocationControlBackend>,
    pub state_backend: Arc<dyn StateBackend>,
    pub payload_store: Arc<dyn PayloadStore>,
}

/// A manager over the backends' payload store that stores values from 64
/// bytes and sweeps with no grace period.
fn payloads(b: &PurgeBackends) -> PayloadManager {
    PayloadManager::new(
        Arc::clone(&b.payload_store),
        PayloadConfig::default()
            .with_inline_threshold(64)
            .with_sweep_grace_secs(0),
    )
}

/// Seal the call's arguments, register the invocation in both backends,
/// record its history and hold its arguments, as a submit does.
async fn register(
    b: &PurgeBackends,
    m: &PayloadManager,
    call: &CallDTO,
    runner: &RunnerId,
) -> InvocationId {
    let call = m.seal_call(call.clone()).await.unwrap();
    let id = InvocationId::new();
    let record = b
        .orchestrator
        .register_invocation_with_id(&id, &call, Some(runner))
        .await
        .unwrap();
    let invocation = InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone());
    b.state_backend
        .upsert_invocation(&invocation, &call)
        .await
        .unwrap();
    b.state_backend
        .add_history(&InvocationHistory::new(id.clone(), record, None).with_runner(runner.clone()))
        .await
        .unwrap();
    m.hold_call(id.as_str(), &call).await.unwrap();
    id
}

/// Run an invocation to `Success` with `result` (sealed and held), recording
/// the history. Returns the stored result.
async fn finish(
    b: &PurgeBackends,
    m: &PayloadManager,
    id: &InvocationId,
    runner: &RunnerId,
    result: &str,
) -> Payload {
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
    let result = m.seal("result", result.to_owned()).await.unwrap();
    b.state_backend.store_result(id, &result).await.unwrap();
    m.hold(id.as_str(), [&result]).await.unwrap();
    b.orchestrator.schedule_auto_purge(id).await.unwrap();
    result
}

/// Purge one invocation the way a purge pass does: state, then control,
/// then its payload holds.
async fn purge(b: &PurgeBackends, m: &PayloadManager, id: &InvocationId) {
    let _removed = b.state_backend.purge_invocation(id).await.unwrap();
    b.orchestrator.remove_invocation(id).await.unwrap();
    m.release(id.as_str()).await.unwrap();
}

/// Sweep with no grace period, after a pause so every earlier use is
/// strictly before the cutoff.
async fn sweep(m: &PayloadManager) -> usize {
    tokio::time::sleep(Duration::from_millis(50)).await;
    m.sweep().await.unwrap()
}

async fn is_stored(m: &PayloadManager, payload: &Payload) -> bool {
    assert!(payload.is_stored(), "expected a stored payload");
    m.meta(&payload.digest()).await.unwrap().is_some()
}

fn call_with(task_id: &TaskId, value: &str) -> CallDTO {
    let mut args = SerializedArguments::new();
    args.insert("payload", value);
    CallDTO::new(task_id.clone(), args)
}

/// After the purge of an old finished invocation every read of it reports
/// nothing and the sweep deletes its stored payloads, while a recent
/// finished one and a running one are untouched.
pub async fn test_purge_removes_every_record(b: &PurgeBackends) {
    let m = payloads(b);
    let task_id = test_task_id("purge_task");
    let old_runner = RunnerId::new();
    let other_runner = RunnerId::new();

    // Large argument, result and workflow data go to the payload store.
    let old_call = call_with(&task_id, &format!("\"{}\"", "argument ".repeat(64)));
    let old = register(b, &m, &old_call, &old_runner).await;
    let stored_call = b.state_backend.get_call(&old_call.call_id).await.unwrap();
    let argument = stored_call.serialized_arguments.0["payload"].clone();
    assert!(argument.is_stored(), "a large argument is stored");
    let result = finish(b, &m, &old, &old_runner, &"\"result\" ".repeat(64)).await;
    assert!(result.is_stored(), "a large result is stored");
    let data = m
        .seal("workflow data", format!("\"{}\"", "data ".repeat(64)))
        .await
        .unwrap();
    b.state_backend
        .set_workflow_data(&old, "step", &data)
        .await
        .unwrap();
    m.hold(old.as_str(), [&data]).await.unwrap();
    let child = InvocationId::new();
    b.state_backend
        .store_workflow_sub_invocation(&old, &child)
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(20)).await;
    let cutoff = chrono::Utc::now();
    tokio::time::sleep(Duration::from_millis(20)).await;

    let recent = register(b, &m, &call_with(&task_id, "\"recent\""), &other_runner).await;
    finish(b, &m, &recent, &other_runner, "\"done\"").await;
    let running = register(b, &m, &call_with(&task_id, "\"running\""), &other_runner).await;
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

    // Held values survive a sweep before the purge.
    assert_eq!(sweep(&m).await, 0);
    purge(b, &m, &old).await;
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

    // Payloads only it held: released, then removed by the sweep.
    assert_eq!(sweep(&m).await, 3, "argument, result and workflow data");
    for payload in [&argument, &result, &data] {
        assert!(!is_stored(&m, payload).await);
    }

    // The recent finished and the running invocation are untouched.
    for id in [&recent, &running] {
        assert!(b.orchestrator.get_invocation_status(id).await.is_ok());
        assert!(b.state_backend.get_invocation(id).await.is_ok());
        assert!(!b.state_backend.get_history(id).await.unwrap().is_empty());
    }
    assert_eq!(
        b.state_backend.get_result(&recent).await.unwrap(),
        Some(Payload::inline("\"done\""))
    );
    assert!(b
        .state_backend
        .runner_is_referenced(other_runner.as_str())
        .await
        .unwrap());
}

/// A call shared by another invocation, and the stored argument they both
/// hold, outlive the purge of one of them; the argument goes once the last
/// one is purged.
pub async fn test_purge_keeps_shared_records(b: &PurgeBackends) {
    let m = payloads(b);
    let task_id = test_task_id("purge_shared_task");
    let runner = RunnerId::new();
    let call = call_with(&task_id, &format!("\"{}\"", "shared ".repeat(64)));
    let first = register(b, &m, &call, &runner).await;
    let second = register(b, &m, &call, &runner).await;
    finish(b, &m, &first, &runner, "1").await;
    let argument = b
        .state_backend
        .get_call(&call.call_id)
        .await
        .unwrap()
        .serialized_arguments
        .0["payload"]
        .clone();
    assert!(argument.is_stored());

    purge(b, &m, &first).await;
    assert!(b.state_backend.get_call(&call.call_id).await.is_ok());
    assert!(b.state_backend.get_invocation(&second).await.is_ok());
    assert_eq!(
        b.orchestrator
            .get_invocations_by_call(&call.call_id)
            .await
            .unwrap(),
        vec![second.clone()]
    );
    assert_eq!(
        sweep(&m).await,
        0,
        "the other invocation holds the argument"
    );
    assert!(is_stored(&m, &argument).await);
    assert_eq!(
        m.open(&argument).await.unwrap(),
        format!("\"{}\"", "shared ".repeat(64))
    );

    purge(b, &m, &second).await;
    assert_eq!(sweep(&m).await, 1);
    assert!(!is_stored(&m, &argument).await);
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
