//! Shared lifecycle test definitions.
//!
//! These tests exercise cross-component interactions that require a broker,
//! orchestrator, and state backend working together — the core invocation
//! lifecycle: register → route → retrieve → execute → store result.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use rustvello_core::broker::Broker;
use rustvello_core::error::TaskError;
use rustvello_core::history_note::HistoryNote;
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
    SuspendPublication,
};
use rustvello_core::state_backend::StateBackend;
use rustvello_core::suspension::{WaitKind, Waiting};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinStep};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use crate::helpers::test_task_id;
use crate::whole::{WholeControl, WholeState};

/// Convenience bundle for passing all three backends.
pub struct BackendTriple {
    pub broker: Arc<dyn Broker>,
    pub orchestrator: Arc<dyn InvocationControlBackend>,
    pub state_backend: Arc<dyn StateBackend>,
}

/// Full happy-path lifecycle: register → route → retrieve → run → store result.
pub async fn test_full_lifecycle_success(b: &BackendTriple) {
    let task_id = test_task_id("lifecycle_task");
    let call = CallDTO::new(task_id.clone(), SerializedArguments::default());
    let runner_id = RunnerId::new();

    // 1. Register invocation via orchestrator
    let inv_id = b.orchestrator.register_invocation(&call).await.unwrap();
    let record = b.orchestrator.get_invocation_status(&inv_id).await.unwrap();
    assert_eq!(record.status, InvocationStatus::Registered);

    // 2. Route via broker
    b.broker.route_invocation(&inv_id).await.unwrap();

    // 3. Retrieve from broker
    let retrieved = b.broker.retrieve_invocation(None).await.unwrap();
    assert_eq!(retrieved, Some(inv_id.clone()));

    // 4. Store invocation data in state backend
    let inv_dto = InvocationDTO::new(inv_id.clone(), task_id, call.call_id.clone());
    b.state_backend
        .upsert_invocation(&inv_dto, &call)
        .await
        .unwrap();

    // 5. Transition: Registered → Pending → Running → Success
    b.orchestrator
        .set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner_id))
        .await
        .unwrap();
    b.orchestrator
        .set_invocation_status(&inv_id, InvocationStatus::Running, Some(&runner_id))
        .await
        .unwrap();
    b.orchestrator
        .set_invocation_status(&inv_id, InvocationStatus::Success, Some(&runner_id))
        .await
        .unwrap();

    // 6. Store result
    b.state_backend
        .store_result(&inv_id, &Payload::inline(r#""done""#))
        .await
        .unwrap();

    // 7. Verify final state
    let status = b.orchestrator.get_invocation_status(&inv_id).await.unwrap();
    assert_eq!(status.status, InvocationStatus::Success);

    let result = b.state_backend.get_result(&inv_id).await.unwrap();
    assert_eq!(result, Some(Payload::inline(r#""done""#)));
}

/// Lifecycle with failure: register → route → retrieve → fail → store error.
pub async fn test_full_lifecycle_failure(b: &BackendTriple) {
    let task_id = test_task_id("failing_task");
    let call = CallDTO::new(task_id.clone(), SerializedArguments::default());
    let runner_id = RunnerId::new();

    let inv_id = b.orchestrator.register_invocation(&call).await.unwrap();
    b.broker.route_invocation(&inv_id).await.unwrap();

    let inv_dto = InvocationDTO::new(inv_id.clone(), task_id, call.call_id.clone());
    b.state_backend
        .upsert_invocation(&inv_dto, &call)
        .await
        .unwrap();

    // Transition to Failed
    b.orchestrator
        .set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner_id))
        .await
        .unwrap();
    b.orchestrator
        .set_invocation_status(&inv_id, InvocationStatus::Running, Some(&runner_id))
        .await
        .unwrap();
    b.orchestrator
        .set_invocation_status(&inv_id, InvocationStatus::Failed, Some(&runner_id))
        .await
        .unwrap();

    // Store error
    let err = TaskError {
        error_type: "RuntimeError".to_string(),
        message: "something broke".to_string(),
        traceback: Some("at test".to_string()),
    };
    b.state_backend.store_error(&inv_id, &err).await.unwrap();

    let status = b.orchestrator.get_invocation_status(&inv_id).await.unwrap();
    assert_eq!(status.status, InvocationStatus::Failed);

    let got_err = b.state_backend.get_error(&inv_id).await.unwrap().unwrap();
    assert_eq!(got_err.error_type, "RuntimeError");
}

/// Multiple invocations with interleaved execution.
pub async fn test_multiple_invocations(b: &BackendTriple) {
    let task_id = test_task_id("multi_task");
    let runner_id = RunnerId::new();

    // Register and route 3 invocations
    let mut inv_ids = Vec::new();
    for i in 0..3 {
        let mut args = SerializedArguments::new();
        args.insert("n", i.to_string());
        let call = CallDTO::new(task_id.clone(), args);
        let inv_id = b.orchestrator.register_invocation(&call).await.unwrap();
        b.broker.route_invocation(&inv_id).await.unwrap();
        inv_ids.push(inv_id);
    }

    // Verify 3 invocations in broker
    assert_eq!(b.broker.count_invocations(None).await.unwrap(), 3);

    // Process them in FIFO order
    for inv_id in &inv_ids {
        let retrieved = b.broker.retrieve_invocation(None).await.unwrap();
        assert_eq!(retrieved.as_ref(), Some(inv_id));

        b.orchestrator
            .set_invocation_status(inv_id, InvocationStatus::Pending, Some(&runner_id))
            .await
            .unwrap();
        b.orchestrator
            .set_invocation_status(inv_id, InvocationStatus::Running, Some(&runner_id))
            .await
            .unwrap();
        b.orchestrator
            .set_invocation_status(inv_id, InvocationStatus::Success, Some(&runner_id))
            .await
            .unwrap();
    }

    // All processed — broker is empty
    assert_eq!(b.broker.count_invocations(None).await.unwrap(), 0);
}

/// Purge across all three backends.
pub async fn test_purge_all_backends(b: &BackendTriple) {
    let task_id = test_task_id("purge_task");
    let call = CallDTO::new(task_id.clone(), SerializedArguments::default());

    let inv_id = b.orchestrator.register_invocation(&call).await.unwrap();
    b.broker.route_invocation(&inv_id).await.unwrap();

    let inv_dto = InvocationDTO::new(inv_id.clone(), task_id, call.call_id.clone());
    b.state_backend
        .upsert_invocation(&inv_dto, &call)
        .await
        .unwrap();
    b.state_backend
        .store_result(&inv_id, &Payload::inline(r#""purged""#))
        .await
        .unwrap();

    // Purge all three
    b.broker.purge(None).await.unwrap();
    b.orchestrator.purge().await.unwrap();
    b.state_backend.purge().await.unwrap();

    // Verify everything is gone
    assert_eq!(b.broker.count_invocations(None).await.unwrap(), 0);
    assert_eq!(
        b.orchestrator.count_invocations(None, None).await.unwrap(),
        0
    );
    assert!(b.state_backend.get_invocation(&inv_id).await.is_err());
}

/// Broker and orchestrator counts stay consistent.
pub async fn test_broker_orchestrator_consistency(b: &BackendTriple) {
    let task_id = test_task_id("consistency_task");
    let runner_id = RunnerId::new();

    let call = CallDTO::new(task_id.clone(), SerializedArguments::default());
    let inv_id = b.orchestrator.register_invocation(&call).await.unwrap();
    b.broker.route_invocation(&inv_id).await.unwrap();

    // Orchestrator has 1 Registered, broker has 1 queued
    assert_eq!(
        b.orchestrator.count_invocations(None, None).await.unwrap(),
        1
    );
    assert_eq!(b.broker.count_invocations(None).await.unwrap(), 1);

    // Retrieve and process
    let _ = b.broker.retrieve_invocation(None).await.unwrap();
    b.orchestrator
        .set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner_id))
        .await
        .unwrap();
    b.orchestrator
        .set_invocation_status(&inv_id, InvocationStatus::Running, Some(&runner_id))
        .await
        .unwrap();
    b.orchestrator
        .set_invocation_status(&inv_id, InvocationStatus::Success, Some(&runner_id))
        .await
        .unwrap();

    // Broker empty, orchestrator still has the record
    assert_eq!(b.broker.count_invocations(None).await.unwrap(), 0);
    assert_eq!(
        b.orchestrator.count_invocations(None, None).await.unwrap(),
        1
    );
}

/// The notes in the history of a run, for the monitor ([`HistoryNote`]).
async fn notes(b: &BackendTriple, id: &InvocationId) -> Vec<HistoryNote> {
    let history = b.state_backend.get_history(id).await.unwrap();
    history
        .iter()
        .filter_map(|entry| HistoryNote::parse(entry.message.as_deref()?))
        .collect()
}

async fn submit_to(publication: &dyn RuntimePublication, queue: &str) -> InvocationId {
    let call = CallDTO::new(test_task_id("noted"), SerializedArguments::new());
    let id = InvocationId::new();
    let submission = SubmissionPublication {
        invocation: InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone()),
        call,
        runner_id: RunnerId::from_string("client"),
        runner_context: None,
        workflow_root: false,
        cc_arguments: None,
        rate: None,
        route: route_to(queue),
    };
    assert!(publication.submit(submission).await.unwrap());
    id
}

fn route_to(queue: &str) -> PublicationRoute {
    PublicationRoute {
        queue: queue.to_owned(),
        priority: 0.0,
    }
}

/// One attempt, ended by `end`.
async fn attempt(publication: &dyn RuntimePublication, id: &InvocationId, end: PublicationChange) {
    let worker = RunnerId::from_string("worker");
    for change in [
        PublicationChange::Status(InvocationStatus::Pending),
        PublicationChange::Status(InvocationStatus::Running),
        end,
    ] {
        let record = publication.change(id, &worker, change, false).await;
        assert!(record.unwrap().is_some());
    }
}

/// The history says which queue a run waits in, what ended an attempt and what a
/// workflow waits for. A backend with a publication writes these notes itself; from
/// the others the engine only needs that they keep the text.
pub async fn test_history_notes(b: &BackendTriple) {
    const HOUR: Duration = Duration::from_secs(3600);
    let until: DateTime<Utc> = "2100-01-01T10:00:00Z".parse().unwrap();
    let error = Some(TaskError {
        error_type: "ConnectionError".to_owned(),
        message: "reset by peer\nsecond line".to_owned(),
        traceback: None,
    });
    let expected = [
        HistoryNote::Queue("critical".to_owned()),
        HistoryNote::NextAttempt {
            at: None,
            error: Some("ConnectionError: reset by peer".to_owned()),
        },
        HistoryNote::Sleep {
            name: "trial".to_owned(),
            until,
        },
    ];

    let Some(publication) = b.orchestrator.runtime_publication() else {
        let id = InvocationId::new();
        for (note, status) in expected.iter().zip([
            InvocationStatus::Registered,
            InvocationStatus::Retry,
            InvocationStatus::Retry,
        ]) {
            let record = InvocationStatusRecord::new(status, None);
            let entry = InvocationHistory::new(id.clone(), record, Some(note.to_string()));
            b.state_backend.add_history(&entry).await.unwrap();
        }
        assert_eq!(notes(b, &id).await, expected);
        return;
    };
    let publication = publication.as_ref();

    let id = submit_to(publication, "critical").await;
    let route = route_to("critical");
    let retry = PublicationChange::Retry {
        route: route.clone(),
        error,
    };
    attempt(publication, &id, retry).await;
    let waiting = Waiting {
        kind: WaitKind::Sleep,
        name: "trial".to_owned(),
        until: Some(until),
        since: Utc::now(),
        attempt: 1,
    };
    let sleep = PublicationChange::Suspend(SuspendPublication {
        route,
        delay: HOUR,
        waiting: waiting.encode().unwrap(),
        signal_key: None,
    });
    attempt(publication, &id, sleep).await;
    assert_eq!(notes(b, &id).await, expected);

    // The default queue is not named, and the time of a delayed attempt is.
    let id = submit_to(publication, "default").await;
    let earliest = Utc::now() + HOUR - TimeDelta::milliseconds(1);
    let retry = PublicationChange::DelayedRetry {
        route: route_to("default"),
        delay: HOUR,
        error: None,
    };
    attempt(publication, &id, retry).await;
    match notes(b, &id).await.as_slice() {
        [HistoryNote::NextAttempt {
            at: Some(at),
            error: None,
        }] => assert!((earliest..=Utc::now() + HOUR).contains(at), "{at}"),
        other => panic!("one delayed attempt: {other:?}"),
    }
}

/// A process can die after the end of a run and before it reports the run to its join.
/// The join is ready all the same: nobody else reports it.
pub async fn test_lost_report_of_a_member(b: &BackendTriple) {
    use InvocationStatus::{Pending, Running, Success};

    let call = CallDTO::new(test_task_id("member"), SerializedArguments::default());
    let worker = RunnerId::from_string("worker");
    let mut members = Vec::new();
    for _ in 0..2 {
        let id = b.orchestrator.register_invocation(&call).await.unwrap();
        let run = InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone());
        b.state_backend
            .upsert_invocation(&run, &call)
            .await
            .unwrap();
        members.push(id);
    }
    let callback = JoinStep {
        task_id: test_task_id("total"),
        kwargs: BTreeMap::new(),
        arg_name: "results".to_owned(),
        queue: "default".to_owned(),
        priority: 0.0,
        workflow_root: false,
        single_result: false,
    };
    let policy = JoinFailurePolicy::Call;
    let join = JoinRecord::new(JoinId::new(), members.clone(), callback, policy, Vec::new());
    assert!(b.state_backend.create_join(&join).await.unwrap());

    let ready = || async move { b.state_backend.ready_joins(10).await.unwrap() };
    for (member, expected) in [
        (&members[0], vec![]),
        (&members[1], vec![join.join_id.clone()]),
    ] {
        for status in [Pending, Running, Success] {
            assert!(ready().await.is_empty(), "a member still runs");
            let record = b
                .orchestrator
                .set_invocation_status(member, status, Some(&worker))
                .await
                .unwrap();
            let entry = InvocationHistory::new(member.clone(), record, None);
            b.state_backend.add_history(&entry).await.unwrap();
        }
        assert_eq!(ready().await, expected);
    }
}

/// Macro to generate all lifecycle suite tests for a given backend triple setup.
///
/// # Example
///
/// ```rust,ignore
/// use rustvello_test_suite::{lifecycle_suite, lifecycle::BackendTriple};
/// use std::sync::Arc;
///
/// lifecycle_suite!({
///     BackendTriple {
///         broker: Arc::new(MemBroker::new()),
///         orchestrator: Arc::new(MemOrchestrator::new()),
///         state_backend: Arc::new(MemStateBackend::new()),
///     }
/// });
/// ```
#[macro_export]
macro_rules! lifecycle_suite {
    ($setup:expr) => {
        $crate::__lifecycle_tests!([]((), $setup));
    };
}

/// Async-setup variant of [`lifecycle_suite!`] for testcontainers backends.
///
/// `$setup` is an async expression returning `(_guard, BackendTriple)`.
/// Tests are `#[ignore = "requires Docker"]`.
#[macro_export]
macro_rules! async_lifecycle_suite {
    ($setup:expr) => {
        $crate::__lifecycle_tests!([ignore = "requires Docker"] $setup.await);
    };
}

/// The tests of [`lifecycle_suite!`] and [`async_lifecycle_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __lifecycle_tests {
    ($attr:tt $setup:expr) => {
        $crate::__suite_tests!($attr $setup, triple {
            suite_lifecycle_full_success: $crate::lifecycle::test_full_lifecycle_success(&triple),
            suite_lifecycle_full_failure: $crate::lifecycle::test_full_lifecycle_failure(&triple),
            suite_lifecycle_multiple_invocations: $crate::lifecycle::test_multiple_invocations(&triple),
            suite_lifecycle_purge_all: $crate::lifecycle::test_purge_all_backends(&triple),
            suite_lifecycle_broker_orchestrator_consistency: $crate::lifecycle::test_broker_orchestrator_consistency(&triple),
            suite_lifecycle_history_notes: $crate::lifecycle::test_history_notes(&triple),
            suite_lifecycle_lost_report_of_a_member: $crate::lifecycle::test_lost_report_of_a_member(&triple),
        });
    };
}
