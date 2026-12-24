//! Shared orchestrator test definitions.
//!
//! Each function tests a specific behavior of the [`Orchestrator`] trait.

use rustvello_core::error::RustvelloError;
use rustvello_core::orchestrator::{InvocationControlBackend, MAX_WAITING_BLOCK};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;

use crate::helpers::{generate_invocation_ids, test_task_id};

fn make_call(task_id: &TaskId) -> CallDTO {
    CallDTO::new(task_id.clone(), SerializedArguments::default())
}

/// Register an invocation and verify initial status is Registered.
pub async fn test_register_invocation(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("test_task");
    let call = make_call(&task_id);
    let inv_id = orch.register_invocation(&call).await.unwrap();

    let record = orch.get_invocation_status(&inv_id).await.unwrap();
    assert_eq!(record.status, InvocationStatus::Registered);
}

/// Transition: Registered → Pending → Running → Success.
pub async fn test_status_transitions(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("test_task");
    let call = make_call(&task_id);
    let inv_id = orch.register_invocation(&call).await.unwrap();

    let runner_id = rustvello_proto::identifiers::RunnerId::new();
    let rec = orch
        .set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner_id))
        .await
        .unwrap();
    assert_eq!(rec.status, InvocationStatus::Pending);

    let rec = orch
        .set_invocation_status(&inv_id, InvocationStatus::Running, Some(&runner_id))
        .await
        .unwrap();
    assert_eq!(rec.status, InvocationStatus::Running);

    let rec = orch
        .set_invocation_status(&inv_id, InvocationStatus::Success, Some(&runner_id))
        .await
        .unwrap();
    assert_eq!(rec.status, InvocationStatus::Success);
}

/// Query invocations by task.
pub async fn test_get_invocations_by_task(orch: &dyn InvocationControlBackend) {
    let task_a = test_task_id("task_a");
    let task_b = test_task_id("task_b");

    let call_a = make_call(&task_a);
    let call_b = make_call(&task_b);

    let inv_a = orch.register_invocation(&call_a).await.unwrap();
    let _inv_b = orch.register_invocation(&call_b).await.unwrap();

    let invs = orch.get_invocations_by_task(&task_a).await.unwrap();
    assert!(invs.contains(&inv_a));
    assert_eq!(invs.len(), 1);
}

/// Query invocations by status.
pub async fn test_get_invocations_by_status(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("test_task");
    let call = make_call(&task_id);
    let inv_id = orch.register_invocation(&call).await.unwrap();

    let registered = orch
        .get_invocations_by_status(InvocationStatus::Registered, None)
        .await
        .unwrap();
    assert!(registered.contains(&inv_id));

    let runner_id = rustvello_proto::identifiers::RunnerId::from_string("test-runner");
    orch.set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner_id))
        .await
        .unwrap();

    let registered = orch
        .get_invocations_by_status(InvocationStatus::Registered, None)
        .await
        .unwrap();
    assert!(!registered.contains(&inv_id));

    let pending = orch
        .get_invocations_by_status(InvocationStatus::Pending, None)
        .await
        .unwrap();
    assert!(pending.contains(&inv_id));
}

/// Concurrency control check.
pub async fn test_concurrency_control(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_task");
    let config = TaskConfig::default();

    let result = orch
        .check_running_concurrency(&task_id, &config, None)
        .await
        .unwrap();
    // With default config (no concurrency limit), should always authorize
    assert!(result);
}

/// Count invocations with optional task/status filters.
pub async fn test_count_invocations(orch: &dyn InvocationControlBackend) {
    let task_a = test_task_id("count_a");
    let task_b = test_task_id("count_b");

    let call_a1 = make_call(&task_a);
    let call_a2 = make_call(&task_a);
    let call_b1 = make_call(&task_b);

    let _inv_a1 = orch.register_invocation(&call_a1).await.unwrap();
    let inv_a2 = orch.register_invocation(&call_a2).await.unwrap();
    let _inv_b1 = orch.register_invocation(&call_b1).await.unwrap();

    // Count all
    let total = orch.count_invocations(None, None).await.unwrap();
    assert_eq!(total, 3);

    // Count by task
    let count_a = orch.count_invocations(Some(&task_a), None).await.unwrap();
    assert_eq!(count_a, 2);

    // Count by status
    let count_reg = orch
        .count_invocations(None, Some(&[InvocationStatus::Registered]))
        .await
        .unwrap();
    assert_eq!(count_reg, 3);

    // Move one to Pending, then count
    let runner_id = rustvello_proto::identifiers::RunnerId::from_string("counter");
    orch.set_invocation_status(&inv_a2, InvocationStatus::Pending, Some(&runner_id))
        .await
        .unwrap();
    let count_reg_a = orch
        .count_invocations(Some(&task_a), Some(&[InvocationStatus::Registered]))
        .await
        .unwrap();
    assert_eq!(count_reg_a, 1);
}

/// Paginate invocation ids.
pub async fn test_get_invocation_ids_paginated(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("paged");
    for _ in 0..5 {
        let call = make_call(&task_id);
        orch.register_invocation(&call).await.unwrap();
    }

    let page1 = orch
        .get_invocation_ids_paginated(Some(&task_id), None, 2, 0)
        .await
        .unwrap();
    assert_eq!(page1.len(), 2);

    let page2 = orch
        .get_invocation_ids_paginated(Some(&task_id), None, 2, 2)
        .await
        .unwrap();
    assert_eq!(page2.len(), 2);

    // No overlap
    for id in &page1 {
        assert!(!page2.contains(id));
    }
}

/// Filter a set of ids by status.
pub async fn test_filter_by_status(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("filter_task");
    let c1 = make_call(&task_id);
    let c2 = make_call(&task_id);
    let c3 = make_call(&task_id);

    let inv1 = orch.register_invocation(&c1).await.unwrap();
    let inv2 = orch.register_invocation(&c2).await.unwrap();
    let inv3 = orch.register_invocation(&c3).await.unwrap();

    let runner_id = rustvello_proto::identifiers::RunnerId::from_string("filter-runner");
    orch.set_invocation_status(&inv2, InvocationStatus::Pending, Some(&runner_id))
        .await
        .unwrap();

    let all = vec![inv1.clone(), inv2.clone(), inv3.clone()];
    let registered = orch
        .filter_by_status(&all, &[InvocationStatus::Registered])
        .await
        .unwrap();
    assert_eq!(registered.len(), 2);
    assert!(registered.contains(&inv1));
    assert!(registered.contains(&inv3));
    assert!(!registered.contains(&inv2));
}

/// Active runner ids based on heartbeat timeout.
pub async fn test_get_active_runner_ids(orch: &dyn InvocationControlBackend) {
    let runner_id = rustvello_proto::identifiers::RunnerId::from_string("active-runner");
    orch.register_heartbeat(&runner_id, false).await.unwrap();

    let active = orch.get_active_runner_ids(60).await.unwrap();
    assert!(active.iter().any(|r| r.to_string() == "active-runner"));
}

/// Purge clears invocations.
pub async fn test_purge(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("purge_task");
    let call = make_call(&task_id);
    let _inv = orch.register_invocation(&call).await.unwrap();

    let before = orch.count_invocations(None, None).await.unwrap();
    assert!(before >= 1);

    orch.purge().await.unwrap();

    let after = orch.count_invocations(None, None).await.unwrap();
    assert_eq!(after, 0);
}

/// Scheduled invocations are removed once their auto-purge age expires
/// (scheduling states that the invocation is done); unscheduled ones stay.
pub async fn test_auto_purge(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("auto_purge_task");
    let call = make_call(&task_id);
    let inv_id = orch.register_invocation(&call).await.unwrap();
    let runner_id = rustvello_proto::identifiers::RunnerId::new();
    for status in [
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Success,
    ] {
        orch.set_invocation_status(&inv_id, status, Some(&runner_id))
            .await
            .unwrap();
    }
    let waiting = orch.register_invocation(&call).await.unwrap();

    orch.schedule_auto_purge(&inv_id).await.unwrap();
    let purged = orch.run_auto_purge(0).await.unwrap();

    assert_eq!(purged, vec![inv_id.clone()]);
    assert!(orch.get_invocation_status(&inv_id).await.is_err());
    assert!(orch.get_invocation_status(&waiting).await.is_ok());
}

// ===========================================================================
// Negative path tests
// ===========================================================================

/// Reject an invalid status transition (Registered → Running skips Pending).
pub async fn test_invalid_status_transition(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("test_task");
    let call = make_call(&task_id);
    let inv_id = orch.register_invocation(&call).await.unwrap();

    let runner_id = rustvello_proto::identifiers::RunnerId::new();
    let result = orch
        .set_invocation_status(&inv_id, InvocationStatus::Running, Some(&runner_id))
        .await;
    assert!(result.is_err(), "Registered → Running should be rejected");
}

/// Reject transition from a terminal state (Success → Pending).
pub async fn test_terminal_state_no_transition(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("test_task");
    let call = make_call(&task_id);
    let inv_id = orch.register_invocation(&call).await.unwrap();

    let runner_id = rustvello_proto::identifiers::RunnerId::new();
    // Drive to Success
    orch.set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner_id))
        .await
        .unwrap();
    orch.set_invocation_status(&inv_id, InvocationStatus::Running, Some(&runner_id))
        .await
        .unwrap();
    orch.set_invocation_status(&inv_id, InvocationStatus::Success, Some(&runner_id))
        .await
        .unwrap();

    // Any transition from Success should fail
    let result = orch
        .set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner_id))
        .await;
    assert!(result.is_err(), "Success → Pending should be rejected");
}

/// Get status of a non-existent invocation should return an error.
pub async fn test_get_missing_invocation(orch: &dyn InvocationControlBackend) {
    let fake_id = rustvello_proto::identifiers::InvocationId::from_string(
        "nonexistent::task||missing-call-id".to_string(),
    );
    let result = orch.get_invocation_status(&fake_id).await;
    assert!(result.is_err(), "Missing invocation should return error");
}

/// CC type = Task with running_concurrency = 1: blocks second invocation.
pub async fn test_cc_task_blocks_duplicate(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_task_block");
    let mut config = TaskConfig::default();
    config.concurrency_control = rustvello_proto::status::ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);

    let call = make_call(&task_id);
    let inv1 = orch.register_invocation(&call).await.unwrap();
    let runner = rustvello_proto::identifiers::RunnerId::from_string("cc-runner");
    orch.set_invocation_status(&inv1, InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();
    orch.index_for_concurrency_control(&inv1, &task_id, Some(&SerializedArguments::new()))
        .await
        .unwrap();

    // Task-level CC: second invocation should be blocked
    let allowed = orch
        .check_running_concurrency(&task_id, &config, Some(&SerializedArguments::new()))
        .await
        .unwrap();
    assert!(!allowed, "Task CC should block second invocation");

    // Remove from index → allowed again
    orch.remove_from_concurrency_index(&inv1).await.unwrap();
    let allowed = orch
        .check_running_concurrency(&task_id, &config, Some(&SerializedArguments::new()))
        .await
        .unwrap();
    assert!(allowed, "Should be allowed after removing from index");
}

/// CC type = Argument: same args blocked, different args allowed.
pub async fn test_cc_argument_same_args_blocked(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_arg_block");
    let mut config = TaskConfig::default();
    config.concurrency_control = rustvello_proto::status::ConcurrencyControlType::Argument;
    config.running_concurrency = Some(1);

    let mut args1 = SerializedArguments::new();
    args1.insert("x", "1");
    let mut args2 = SerializedArguments::new();
    args2.insert("x", "2");

    let call = CallDTO::new(task_id.clone(), args1.clone());
    let inv1 = orch.register_invocation(&call).await.unwrap();
    let runner = rustvello_proto::identifiers::RunnerId::from_string("cc-arg-runner");
    orch.set_invocation_status(&inv1, InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();
    orch.index_for_concurrency_control(&inv1, &task_id, Some(&args1))
        .await
        .unwrap();

    // Same args → blocked
    let allowed = orch
        .check_running_concurrency(&task_id, &config, Some(&args1))
        .await
        .unwrap();
    assert!(!allowed, "Same args should be blocked");

    // Different args → allowed
    let allowed = orch
        .check_running_concurrency(&task_id, &config, Some(&args2))
        .await
        .unwrap();
    assert!(allowed, "Different args should be allowed");
}

/// A waited-for invocation may skip the queue only until a worker has it, and
/// never while it waits for its retry.
pub async fn test_blocking_invocations_are_not_started(orch: &dyn InvocationControlBackend) {
    let call = make_call(&test_task_id("waited_for"));
    let waiter = orch.register_invocation(&call).await.unwrap();
    let child = orch.register_invocation(&call).await.unwrap();
    orch.set_waiting_for(&waiter, &child).await.unwrap();
    let blocking = orch.get_blocking_invocations(8).await.unwrap();
    assert_eq!(blocking, std::slice::from_ref(&child));

    let runner_id = rustvello_proto::identifiers::RunnerId::new();
    for status in [
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Retry,
    ] {
        orch.set_invocation_status(&child, status, Some(&runner_id))
            .await
            .unwrap();
        let blocking = orch.get_blocking_invocations(8).await.unwrap();
        assert!(blocking.is_empty(), "{status}: {blocking:?}");
    }
}

/// Taking an invocation past its queue fails once a worker has started it, also
/// while it waits for its retry, and then changes nothing.
pub async fn test_claim_not_started(orch: &dyn InvocationControlBackend) {
    let call = make_call(&test_task_id("claim_not_started"));
    let id = orch.register_invocation(&call).await.unwrap();
    let first = rustvello_proto::identifiers::RunnerId::new();
    let second = rustvello_proto::identifiers::RunnerId::new();
    let record = orch.claim_not_started(&id, &first).await.unwrap();
    assert_eq!(record.status, InvocationStatus::Pending);
    assert_eq!(record.runner_id.as_ref(), Some(&first));

    for status in [
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Retry,
    ] {
        if status != InvocationStatus::Pending {
            orch.set_invocation_status(&id, status, Some(&first))
                .await
                .unwrap();
        }
        let refused = orch.claim_not_started(&id, &second).await;
        assert!(
            matches!(refused, Err(RustvelloError::InvalidStatusTransition { .. })),
            "{status}: {refused:?}"
        );
        if let Some(publication) = orch.runtime_publication() {
            let refused = publication.claim_not_started(&id, &second).await;
            assert!(!matches!(refused, Ok(Some(_))), "{status}: {refused:?}");
        }
        let stored = orch.get_invocation_status(&id).await.unwrap();
        assert_eq!(stored.status, status);
    }
    if let Some(publication) = orch.runtime_publication() {
        let other = orch.register_invocation(&call).await.unwrap();
        if let Some(record) = publication.claim_not_started(&other, &first).await.unwrap() {
            assert_eq!(record.status, InvocationStatus::Pending);
        }
    }
    // The queue still delivers the retry.
    orch.set_invocation_status(&id, InvocationStatus::Pending, Some(&second))
        .await
        .unwrap();
}

/// CC type = Argument with key_arguments subset: only the subset determines blocking.
pub async fn test_cc_key_arguments_subset(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_keyarg");
    let mut config = TaskConfig::default();
    config.concurrency_control = rustvello_proto::status::ConcurrencyControlType::Argument;
    config.running_concurrency = Some(1);
    config.key_arguments = vec!["order_id".to_string()];

    // Index with key_arguments subset (only "order_id" matters)
    let mut key_args = SerializedArguments::new();
    key_args.insert("order_id", "100");

    let mut full_args1 = SerializedArguments::new();
    full_args1.insert("order_id", "100");
    full_args1.insert("quantity", "5");

    let call = CallDTO::new(task_id.clone(), full_args1.clone());
    let inv1 = orch.register_invocation(&call).await.unwrap();
    let runner = rustvello_proto::identifiers::RunnerId::from_string("key-runner");
    orch.set_invocation_status(&inv1, InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();
    // Index with only the key_argument subset
    orch.index_for_concurrency_control(&inv1, &task_id, Some(&key_args))
        .await
        .unwrap();

    // Same order_id (different quantity) → blocked (keyed on order_id only)
    let allowed = orch
        .check_running_concurrency(&task_id, &config, Some(&key_args))
        .await
        .unwrap();
    assert!(!allowed, "Same key_argument value should be blocked");

    // Different order_id → allowed
    let mut diff_key = SerializedArguments::new();
    diff_key.insert("order_id", "200");
    let allowed = orch
        .check_running_concurrency(&task_id, &config, Some(&diff_key))
        .await
        .unwrap();
    assert!(allowed, "Different key_argument value should be allowed");
}

/// Record and retrieve atomic-service executions.
pub async fn test_atomic_service_timeline(orch: &dyn InvocationControlBackend) {
    let first_runner = rustvello_proto::identifiers::RunnerId::from_string("atomic-runner-1");
    let second_runner = rustvello_proto::identifiers::RunnerId::from_string("atomic-runner-2");
    let now = chrono::Utc::now();

    orch.record_atomic_service_execution(
        &first_runner,
        now - chrono::Duration::seconds(20),
        now - chrono::Duration::seconds(15),
    )
    .await
    .unwrap();
    orch.record_atomic_service_execution(
        &second_runner,
        now - chrono::Duration::seconds(10),
        now - chrono::Duration::seconds(5),
    )
    .await
    .unwrap();

    let timeline = orch.get_atomic_service_timeline().await.unwrap();
    assert_eq!(timeline.len(), 2, "executions must be persisted");
    assert_eq!(timeline[0].runner_id, "atomic-runner-2");
    assert_eq!(timeline[1].runner_id, "atomic-runner-1");
    assert!(timeline
        .iter()
        .all(|execution| execution.duration_secs() > 0.0));
}

/// Stale pending invocations are detected after timeout.
pub async fn test_stale_pending_detection(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("stale_pending");
    let call = make_call(&task_id);
    let inv_id = orch.register_invocation(&call).await.unwrap();

    let runner = rustvello_proto::identifiers::RunnerId::from_string("dead-runner");
    orch.set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();

    // Wait briefly then check with 0-second timeout (immediate stale)
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let stale = orch.get_stale_pending_invocations(0).await.unwrap();
    assert!(
        stale.contains(&inv_id),
        "Should detect stale pending invocation"
    );
}

/// Stale running invocations are detected after timeout.
pub async fn test_stale_running_detection(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("stale_running");
    let call = make_call(&task_id);
    let inv_id = orch.register_invocation(&call).await.unwrap();

    let runner = rustvello_proto::identifiers::RunnerId::from_string("dead-runner-2");
    orch.set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();
    orch.set_invocation_status(&inv_id, InvocationStatus::Running, Some(&runner))
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let stale = orch.get_stale_running_invocations(0).await.unwrap();
    assert!(
        stale.contains(&inv_id),
        "Should detect stale running invocation"
    );
}

/// A runner that has not sent its first heartbeat yet (a worker that just
/// started) is not dead: its fresh RUNNING invocation must not be recovered.
pub async fn test_fresh_running_without_heartbeat_is_not_stale(
    orch: &dyn InvocationControlBackend,
) {
    let task_id = test_task_id("fresh_running_no_heartbeat");
    let call = make_call(&task_id);
    let inv_id = orch.register_invocation(&call).await.unwrap();

    let worker = rustvello_proto::identifiers::RunnerId::from_string("fresh-worker-no-heartbeat");
    orch.set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&worker))
        .await
        .unwrap();
    orch.set_invocation_status(&inv_id, InvocationStatus::Running, Some(&worker))
        .await
        .unwrap();

    let stale = orch.get_stale_running_invocations(300).await.unwrap();
    assert!(
        !stale.contains(&inv_id),
        "a RUNNING invocation of a runner without a heartbeat yet is not stale while fresh"
    );
}

/// Ownership violation: a different runner cannot transition a Pending invocation.
pub async fn test_ownership_violation(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("test_task");
    let call = make_call(&task_id);
    let inv_id = orch.register_invocation(&call).await.unwrap();

    let runner_a = rustvello_proto::identifiers::RunnerId::new();
    let runner_b = rustvello_proto::identifiers::RunnerId::new();

    // runner_a claims the invocation
    orch.set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner_a))
        .await
        .unwrap();

    // runner_b tries to transition it — should be rejected
    let result = orch
        .set_invocation_status(&inv_id, InvocationStatus::Running, Some(&runner_b))
        .await;
    assert!(
        result.is_err(),
        "Different runner should not own this invocation"
    );
}

/// Macro to generate all orchestrator suite tests.
#[macro_export]
macro_rules! orchestrator_suite {
    ($setup:expr) => {
        #[tokio::test]
        async fn suite_orch_register_invocation() {
            let orch = $setup;
            $crate::orchestrator::test_register_invocation(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_status_transitions() {
            let orch = $setup;
            $crate::orchestrator::test_status_transitions(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_get_invocations_by_task() {
            let orch = $setup;
            $crate::orchestrator::test_get_invocations_by_task(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_get_invocations_by_status() {
            let orch = $setup;
            $crate::orchestrator::test_get_invocations_by_status(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_concurrency_control() {
            let orch = $setup;
            $crate::orchestrator::test_concurrency_control(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_count_invocations() {
            let orch = $setup;
            $crate::orchestrator::test_count_invocations(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_get_invocation_ids_paginated() {
            let orch = $setup;
            $crate::orchestrator::test_get_invocation_ids_paginated(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_filter_by_status() {
            let orch = $setup;
            $crate::orchestrator::test_filter_by_status(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_get_active_runner_ids() {
            let orch = $setup;
            $crate::orchestrator::test_get_active_runner_ids(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_purge() {
            let orch = $setup;
            $crate::orchestrator::test_purge(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_auto_purge() {
            let orch = $setup;
            $crate::orchestrator::test_auto_purge(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_invalid_status_transition() {
            let orch = $setup;
            $crate::orchestrator::test_invalid_status_transition(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_terminal_state_no_transition() {
            let orch = $setup;
            $crate::orchestrator::test_terminal_state_no_transition(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_get_missing_invocation() {
            let orch = $setup;
            $crate::orchestrator::test_get_missing_invocation(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_ownership_violation() {
            let orch = $setup;
            $crate::orchestrator::test_ownership_violation(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_cc_task_blocks_duplicate() {
            let orch = $setup;
            $crate::orchestrator::test_cc_task_blocks_duplicate(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_cc_argument_same_args_blocked() {
            let orch = $setup;
            $crate::orchestrator::test_cc_argument_same_args_blocked(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_blocking_invocations_are_not_started() {
            let orch = $setup;
            $crate::orchestrator::test_blocking_invocations_are_not_started(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_claim_not_started() {
            let orch = $setup;
            $crate::orchestrator::test_claim_not_started(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_cc_key_arguments_subset() {
            let orch = $setup;
            $crate::orchestrator::test_cc_key_arguments_subset(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_atomic_service_timeline() {
            let orch = $setup;
            $crate::orchestrator::test_atomic_service_timeline(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_stale_pending_detection() {
            let orch = $setup;
            $crate::orchestrator::test_stale_pending_detection(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_stale_running_detection() {
            let orch = $setup;
            $crate::orchestrator::test_stale_running_detection(&orch).await;
        }

        #[tokio::test]
        async fn suite_orch_fresh_running_without_heartbeat_is_not_stale() {
            let orch = $setup;
            $crate::orchestrator::test_fresh_running_without_heartbeat_is_not_stale(&orch).await;
        }
    };
}

/// Async-setup variant of [`orchestrator_suite!`] for testcontainers backends.
///
/// `$setup` is an async expression returning `(_guard, orchestrator)`.
/// Tests are `#[ignore = "requires Docker"]`.
#[macro_export]
macro_rules! async_orchestrator_suite {
    ($setup:expr) => {
        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_register_invocation() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_register_invocation(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_status_transitions() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_status_transitions(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_get_invocations_by_task() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_get_invocations_by_task(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_get_invocations_by_status() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_get_invocations_by_status(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_concurrency_control() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_concurrency_control(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_count_invocations() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_count_invocations(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_get_invocation_ids_paginated() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_get_invocation_ids_paginated(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_filter_by_status() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_filter_by_status(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_get_active_runner_ids() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_get_active_runner_ids(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_purge() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_purge(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_auto_purge() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_auto_purge(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_invalid_status_transition() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_invalid_status_transition(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_terminal_state_no_transition() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_terminal_state_no_transition(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_get_missing_invocation() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_get_missing_invocation(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_ownership_violation() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_ownership_violation(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_cc_task_blocks_duplicate() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_cc_task_blocks_duplicate(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_cc_argument_same_args_blocked() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_cc_argument_same_args_blocked(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_blocking_invocations_are_not_started() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_blocking_invocations_are_not_started(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_claim_not_started() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_claim_not_started(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_cc_key_arguments_subset() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_cc_key_arguments_subset(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_atomic_service_timeline() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_atomic_service_timeline(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_stale_pending_detection() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_stale_pending_detection(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_stale_running_detection() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_stale_running_detection(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_orch_fresh_running_without_heartbeat_is_not_stale() {
            let (_c, orch) = $setup.await;
            $crate::orchestrator::test_fresh_running_without_heartbeat_is_not_stale(&orch).await;
        }
    };
}

// ---------------------------------------------------------------------------
// Runs that wait for other runs
// ---------------------------------------------------------------------------

async fn register(
    orch: &dyn InvocationControlBackend,
    name: &str,
    count: usize,
) -> Vec<InvocationId> {
    let call = make_call(&test_task_id(name));
    let mut ids = Vec::with_capacity(count);
    for _ in 0..count {
        ids.push(orch.register_invocation(&call).await.unwrap());
    }
    ids
}

fn sorted(mut ids: Vec<InvocationId>) -> Vec<InvocationId> {
    ids.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    ids
}

/// One call records every pair, also more than one block; repeats and pairs
/// that exist do not matter.
pub async fn test_set_waiting_for_many(orch: &dyn InvocationControlBackend) {
    let waiter = InvocationId::new();
    orch.set_waiting_for_many(&waiter, &[]).await.unwrap();
    let mut waited = generate_invocation_ids(MAX_WAITING_BLOCK + 1);
    orch.set_waiting_for(&waiter, &waited[1]).await.unwrap();
    waited.push(waited[0].clone());
    for _ in 0..2 {
        orch.set_waiting_for_many(&waiter, &waited).await.unwrap();
    }
    for id in [&waited[0], &waited[1], &waited[MAX_WAITING_BLOCK]] {
        assert_eq!(
            orch.get_waiters(id).await.unwrap(),
            std::slice::from_ref(&waiter)
        );
    }
}

/// Clearing removes everything one run waits for, and nothing of the others.
pub async fn test_clear_waiting(orch: &dyn InvocationControlBackend) {
    let children = sorted(register(orch, "clear_waiting", 3).await);
    let waiters = generate_invocation_ids(2);
    orch.set_waiting_for_many(&waiters[0], &children)
        .await
        .unwrap();
    orch.set_waiting_for_many(&waiters[1], &children[..1])
        .await
        .unwrap();
    for _ in 0..2 {
        orch.clear_waiting(&waiters[0]).await.unwrap();
        assert_eq!(orch.get_waiters(&children[0]).await.unwrap(), waiters[1..]);
        assert!(orch.get_waiters(&children[1]).await.unwrap().is_empty());
        assert_eq!(orch.get_waited_for(8).await.unwrap(), children[..1]);
    }
    orch.clear_waiting(&InvocationId::new()).await.unwrap();
}

/// Offered are the runs that a worker could take, also in their retry, but not
/// those that wait themselves.
pub async fn test_waited_for_can_be_taken(orch: &dyn InvocationControlBackend) {
    let ids = register(orch, "waited_for_status", 3).await;
    let (waiter, middle, leaf) = (&ids[0], &ids[1], &ids[2]);
    orch.set_waiting_for(waiter, middle).await.unwrap();
    orch.set_waiting_for(middle, leaf).await.unwrap();
    let offered = || async { orch.get_waited_for(8).await.unwrap() };
    assert_eq!(offered().await, std::slice::from_ref(leaf));
    orch.clear_waiting(middle).await.unwrap();
    assert_eq!(offered().await, std::slice::from_ref(middle));

    let runner = rustvello_proto::identifiers::RunnerId::new();
    for (status, available) in [
        (InvocationStatus::Pending, false),
        (InvocationStatus::Running, false),
        (InvocationStatus::Retry, true),
        (InvocationStatus::Pending, false),
        (InvocationStatus::PendingRecovery, false),
        (InvocationStatus::Rerouted, true),
        (InvocationStatus::Cancelled, false),
    ] {
        orch.set_invocation_status(middle, status, Some(&runner))
            .await
            .unwrap();
        let offered = offered().await;
        assert_eq!(offered.contains(middle), available, "{status}");
    }
}

/// The order is by id, so a larger limit gives the same runs and more; a run
/// that two others wait for comes once.
pub async fn test_waited_for_order(orch: &dyn InvocationControlBackend) {
    let children = register(orch, "waited_for_order", 6).await;
    for waiter in generate_invocation_ids(2) {
        orch.set_waiting_for_many(&waiter, &children).await.unwrap();
    }
    let children = sorted(children);
    for limit in [1, 4, 6, 100] {
        let expected = &children[..limit.min(6)];
        assert_eq!(orch.get_waited_for(limit).await.unwrap(), expected);
    }
}

/// The statuses of many runs at once; unknown ones are left out.
pub async fn test_get_invocation_statuses(orch: &dyn InvocationControlBackend) {
    assert!(orch.get_invocation_statuses(&[]).await.unwrap().is_empty());
    let known = register(orch, "many_statuses", 3).await;
    let runner = rustvello_proto::identifiers::RunnerId::new();
    orch.set_invocation_status(&known[1], InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();
    // More than one block, with known runs in both.
    let mut asked = vec![known[0].clone()];
    asked.extend(generate_invocation_ids(500));
    asked.extend_from_slice(&known[1..]);
    let mut statuses = orch.get_invocation_statuses(&asked).await.unwrap();
    statuses.sort_by_key(|(id, _)| known.iter().position(|known| known == id));
    let expected = [
        InvocationStatus::Registered,
        InvocationStatus::Pending,
        InvocationStatus::Registered,
    ];
    let expected: Vec<_> = known.into_iter().zip(expected).collect();
    assert_eq!(statuses, expected);
}

/// Tests of the waiting records and of
/// [`get_invocation_statuses`](rustvello_core::orchestrator::OrchestratorQuery::get_invocation_statuses).
/// Beside [`orchestrator_suite!`], not in it, because the methods have defaults
/// that do less; every built-in backend passes them.
///
/// `$setup` yields `(guard, orchestrator)` with an empty database for each test,
/// and may use `.await`; the guard is `()` if nothing has to live as long as the
/// test. With `ignored:` the tests are `#[ignore = "requires Docker"]`.
///
/// ```rust,ignore
/// mod waiting_suite {
///     use super::*;
///     rustvello_test_suite::waiting_suite!(((), MemOrchestrator::new()));
///     // or, with a container: waiting_suite!(ignored: make_orchestrator().await);
/// }
/// ```
#[macro_export]
macro_rules! waiting_suite {
    (ignored: $setup:expr) => {
        $crate::__waiting_tests!([ignore = "requires Docker"] $setup);
    };
    ($setup:expr) => {
        $crate::__waiting_tests!([] $setup);
    };
}

/// The tests of [`waiting_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __waiting_tests {
    ([$($attr:meta)?] $setup:expr) => {
        $crate::__suite_test!([$($attr)?] $setup, suite_waiting_set_many, o => $crate::orchestrator::test_set_waiting_for_many(&o));
        $crate::__suite_test!([$($attr)?] $setup, suite_waiting_clear, o => $crate::orchestrator::test_clear_waiting(&o));
        $crate::__suite_test!([$($attr)?] $setup, suite_waiting_can_be_taken, o => $crate::orchestrator::test_waited_for_can_be_taken(&o));
        $crate::__suite_test!([$($attr)?] $setup, suite_waiting_order, o => $crate::orchestrator::test_waited_for_order(&o));
        $crate::__suite_test!([$($attr)?] $setup, suite_waiting_many_statuses, o => $crate::orchestrator::test_get_invocation_statuses(&o));
    };
}
