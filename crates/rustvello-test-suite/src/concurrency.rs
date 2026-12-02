//! Dedicated concurrency control test suite.
//!
//! Covers scenarios beyond the basic CC tests in `orchestrator.rs`:
//! - Atomic `try_acquire_concurrency_slot` behavior
//! - Multi-pair argument intersection
//! - Unlimited CC type passthrough
//! - Sentinel empty-args behavior
//! - Slot release re-enables acquisition
//! - Parked runs (`on_concurrency_limit = wait`): park, wake-next, listing, removal

use rustvello_core::orchestrator::{InvocationControlBackend, ParkedInvocation};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use crate::helpers::test_task_id;

/// `try_acquire_concurrency_slot` returns true and indexes when under the limit.
pub async fn test_try_acquire_slot_under_limit(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_acquire_ok");
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(2);

    let mut args = SerializedArguments::new();
    args.insert("x", "1");

    let call = CallDTO::new(task_id.clone(), args.clone());
    let inv1 = orch.register_invocation(&call).await.unwrap();
    let runner = rustvello_proto::identifiers::RunnerId::from_string("acq-runner");
    orch.set_invocation_status(&inv1, InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();

    let acquired = orch
        .try_acquire_concurrency_slot(&inv1, &task_id, &config, Some(&args))
        .await
        .unwrap();
    assert!(acquired, "Should acquire slot when under the limit");
}

/// `try_acquire_concurrency_slot` returns false when at the limit.
pub async fn test_try_acquire_slot_at_limit(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_acquire_full");
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);

    let mut args = SerializedArguments::new();
    args.insert("x", "1");

    // Fill the slot
    let call1 = CallDTO::new(task_id.clone(), args.clone());
    let inv1 = orch.register_invocation(&call1).await.unwrap();
    let runner = rustvello_proto::identifiers::RunnerId::from_string("acq-runner-1");
    orch.set_invocation_status(&inv1, InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();
    let acquired = orch
        .try_acquire_concurrency_slot(&inv1, &task_id, &config, Some(&args))
        .await
        .unwrap();
    assert!(acquired, "First slot should be acquired");

    // Second invocation should be rejected
    let call2 = CallDTO::new(task_id.clone(), args.clone());
    let inv2 = orch.register_invocation(&call2).await.unwrap();
    let runner2 = rustvello_proto::identifiers::RunnerId::from_string("acq-runner-2");
    orch.set_invocation_status(&inv2, InvocationStatus::Pending, Some(&runner2))
        .await
        .unwrap();
    let acquired = orch
        .try_acquire_concurrency_slot(&inv2, &task_id, &config, Some(&args))
        .await
        .unwrap();
    assert!(!acquired, "Second slot should be rejected at limit");
}

/// An invocation whose own slot entry is still indexed (an attempt that
/// recovery rerouted) can acquire its slot again; another invocation cannot.
pub async fn test_own_slot_entry_does_not_block_reacquire(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_own_entry");
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);

    let mut args = SerializedArguments::new();
    args.insert("x", "1");

    let call1 = CallDTO::new(task_id.clone(), args.clone());
    let inv1 = orch.register_invocation(&call1).await.unwrap();
    let runner = rustvello_proto::identifiers::RunnerId::from_string("own-entry-runner");
    orch.set_invocation_status(&inv1, InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();
    assert!(orch
        .try_acquire_concurrency_slot(&inv1, &task_id, &config, Some(&args))
        .await
        .unwrap());
    // The rerouted copy of the same invocation asks again.
    assert!(
        orch.try_acquire_concurrency_slot(&inv1, &task_id, &config, Some(&args))
            .await
            .unwrap(),
        "an invocation's own leftover entry must not count against it"
    );

    let call2 = CallDTO::new(task_id.clone(), args.clone());
    let inv2 = orch.register_invocation(&call2).await.unwrap();
    let runner2 = rustvello_proto::identifiers::RunnerId::from_string("own-entry-runner-2");
    orch.set_invocation_status(&inv2, InvocationStatus::Pending, Some(&runner2))
        .await
        .unwrap();
    assert!(
        !orch
            .try_acquire_concurrency_slot(&inv2, &task_id, &config, Some(&args))
            .await
            .unwrap(),
        "another invocation is still refused at the limit"
    );
}

/// After releasing a slot, a new invocation can acquire it.
pub async fn test_try_acquire_after_release(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_release");
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);

    let mut args = SerializedArguments::new();
    args.insert("x", "1");

    let call1 = CallDTO::new(task_id.clone(), args.clone());
    let inv1 = orch.register_invocation(&call1).await.unwrap();
    let runner = rustvello_proto::identifiers::RunnerId::from_string("rel-runner");
    orch.set_invocation_status(&inv1, InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();
    orch.try_acquire_concurrency_slot(&inv1, &task_id, &config, Some(&args))
        .await
        .unwrap();

    // Release the slot
    orch.remove_from_concurrency_index(&inv1).await.unwrap();

    // New invocation should succeed
    let call2 = CallDTO::new(task_id.clone(), args.clone());
    let inv2 = orch.register_invocation(&call2).await.unwrap();
    let runner2 = rustvello_proto::identifiers::RunnerId::from_string("rel-runner-2");
    orch.set_invocation_status(&inv2, InvocationStatus::Pending, Some(&runner2))
        .await
        .unwrap();
    let acquired = orch
        .try_acquire_concurrency_slot(&inv2, &task_id, &config, Some(&args))
        .await
        .unwrap();
    assert!(acquired, "Should acquire after release");
}

/// Unlimited CC type always acquires the slot.
pub async fn test_unlimited_cc_always_acquires(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_unlimited");
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Unlimited;
    config.running_concurrency = Some(1); // limit is irrelevant for Unlimited

    let mut args = SerializedArguments::new();
    args.insert("x", "1");

    for i in 0..5 {
        let call = CallDTO::new(task_id.clone(), args.clone());
        let inv = orch.register_invocation(&call).await.unwrap();
        let runner = rustvello_proto::identifiers::RunnerId::from_string(format!("unl-{i}"));
        orch.set_invocation_status(&inv, InvocationStatus::Pending, Some(&runner))
            .await
            .unwrap();
        let acquired = orch
            .try_acquire_concurrency_slot(&inv, &task_id, &config, Some(&args))
            .await
            .unwrap();
        assert!(acquired, "Unlimited CC should always acquire (iter {i})");
    }
}

/// Multi-pair arguments: intersection logic blocks only when all pairs match.
pub async fn test_multi_pair_argument_cc(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_multipair");
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Argument;
    config.running_concurrency = Some(1);

    // First invocation: user_id=alice, region=us
    let mut args1 = SerializedArguments::new();
    args1.insert("user_id", "alice");
    args1.insert("region", "us");

    let call1 = CallDTO::new(task_id.clone(), args1.clone());
    let inv1 = orch.register_invocation(&call1).await.unwrap();
    let runner = rustvello_proto::identifiers::RunnerId::from_string("mp-runner");
    orch.set_invocation_status(&inv1, InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();
    orch.index_for_concurrency_control(&inv1, &task_id, Some(&args1))
        .await
        .unwrap();

    // Same user_id, same region → blocked (full intersection)
    let allowed = orch
        .check_running_concurrency(&task_id, &config, Some(&args1))
        .await
        .unwrap();
    assert!(!allowed, "Exact same multi-pair args should be blocked");

    // Same user_id, different region → allowed (partial overlap, not full intersection)
    let mut args_diff_region = SerializedArguments::new();
    args_diff_region.insert("user_id", "alice");
    args_diff_region.insert("region", "eu");
    let allowed = orch
        .check_running_concurrency(&task_id, &config, Some(&args_diff_region))
        .await
        .unwrap();
    assert!(
        allowed,
        "Different region with same user_id should be allowed (no full intersection)"
    );

    // Different user_id, same region → allowed
    let mut args_diff_user = SerializedArguments::new();
    args_diff_user.insert("user_id", "bob");
    args_diff_user.insert("region", "us");
    let allowed = orch
        .check_running_concurrency(&task_id, &config, Some(&args_diff_user))
        .await
        .unwrap();
    assert!(
        allowed,
        "Different user_id with same region should be allowed"
    );
}

/// Empty args use the sentinel `("", "")` pair — task-scoped CC behavior.
pub async fn test_sentinel_empty_args(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_sentinel");
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);

    // Empty SerializedArguments → cc_arg_pairs() returns [("", "")]
    let args = SerializedArguments::new();
    assert_eq!(
        args.cc_arg_pairs(),
        vec![(String::new(), String::new())],
        "Empty args should produce sentinel pair"
    );

    let call = CallDTO::new(task_id.clone(), args.clone());
    let inv1 = orch.register_invocation(&call).await.unwrap();
    let runner = rustvello_proto::identifiers::RunnerId::from_string("sent-runner");
    orch.set_invocation_status(&inv1, InvocationStatus::Pending, Some(&runner))
        .await
        .unwrap();
    orch.index_for_concurrency_control(&inv1, &task_id, Some(&args))
        .await
        .unwrap();

    // Second invocation with same empty args should be blocked
    let allowed = orch
        .check_running_concurrency(&task_id, &config, Some(&args))
        .await
        .unwrap();
    assert!(
        !allowed,
        "Sentinel empty args should block second invocation"
    );
}

/// Empty task-level arguments reserve one atomic slot just like populated arguments.
pub async fn test_atomic_sentinel_empty_args(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_atomic_sentinel");
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);
    let args = SerializedArguments::new();

    let first = orch
        .register_invocation(&CallDTO::new(task_id.clone(), args.clone()))
        .await
        .unwrap();
    let second = orch
        .register_invocation(&CallDTO::new(task_id.clone(), args.clone()))
        .await
        .unwrap();

    assert!(orch
        .try_acquire_concurrency_slot(&first, &task_id, &config, Some(&args))
        .await
        .unwrap());
    assert!(!orch
        .try_acquire_concurrency_slot(&second, &task_id, &config, Some(&args))
        .await
        .unwrap());
}

// ---------------------------------------------------------------------------
// Parked runs
// ---------------------------------------------------------------------------

fn limited(limit: u32, mode: ConcurrencyControlType) -> TaskConfig {
    let mut config = TaskConfig::default();
    config.concurrency_control = mode;
    config.running_concurrency = Some(limit);
    config
}

/// Register a run and set it `ConcurrencyControlled`, as a refusal does.
async fn refused_run(
    orch: &dyn InvocationControlBackend,
    task_id: &TaskId,
    args: &SerializedArguments,
) -> InvocationId {
    let id = orch
        .register_invocation(&CallDTO::new(task_id.clone(), args.clone()))
        .await
        .unwrap();
    orch.set_invocation_status(
        &id,
        InvocationStatus::ConcurrencyControlled,
        Some(&RunnerId::from_string("park-runner")),
    )
    .await
    .unwrap();
    id
}

fn parked(
    id: &InvocationId,
    task_id: &TaskId,
    args: &SerializedArguments,
    limit: u32,
    offset_ms: i64,
) -> ParkedInvocation {
    let mut record = ParkedInvocation::new(
        id.clone(),
        task_id.clone(),
        Some(args),
        limit,
        "default",
        0.0,
    );
    record.parked_at =
        chrono::DateTime::from_timestamp_millis(1_700_000_000_000 + offset_ms).unwrap();
    record
}

/// Parked runs wake oldest first, only while the key has a free place, and
/// a woken run holds the place it was given.
pub async fn test_park_and_wake_next_in_arrival_order(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_park_order");
    let config = limited(1, ConcurrencyControlType::Task);
    let args = SerializedArguments::new();
    let holder = orch
        .register_invocation(&CallDTO::new(task_id.clone(), args.clone()))
        .await
        .unwrap();
    assert!(orch
        .try_acquire_concurrency_slot(&holder, &task_id, &config, Some(&args))
        .await
        .unwrap());

    let first = refused_run(orch, &task_id, &args).await;
    let second = refused_run(orch, &task_id, &args).await;
    // Parked out of order in time; arrival time decides.
    orch.park_invocation(&parked(&second, &task_id, &args, 1, 10))
        .await
        .unwrap();
    orch.park_invocation(&parked(&first, &task_id, &args, 1, 0))
        .await
        .unwrap();
    // Parking again keeps the original place.
    orch.park_invocation(&parked(&first, &task_id, &args, 1, 99))
        .await
        .unwrap();

    let key = SerializedArguments::cc_key(Some(&args));
    assert_eq!(
        orch.get_parked_keys(Some(&task_id)).await.unwrap(),
        vec![(task_id.clone(), key.clone())]
    );
    let order: Vec<InvocationId> = orch
        .get_parked_invocations(&task_id, &key)
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.invocation_id)
        .collect();
    assert_eq!(order, vec![first.clone(), second.clone()]);

    assert!(
        orch.wake_next_parked(&task_id, &key)
            .await
            .unwrap()
            .is_none(),
        "the holder keeps the only place"
    );
    orch.remove_from_concurrency_index(&holder).await.unwrap();

    let woken = orch
        .wake_next_parked(&task_id, &key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(woken.invocation_id, first);
    assert_eq!(woken.limit, 1);
    assert!(
        orch.wake_next_parked(&task_id, &key)
            .await
            .unwrap()
            .is_none(),
        "the woken run holds the place"
    );
    assert!(
        orch.try_acquire_concurrency_slot(&first, &task_id, &config, Some(&args))
            .await
            .unwrap(),
        "the woken run is admitted on its own reservation"
    );
    let left: Vec<InvocationId> = orch
        .get_parked_invocations(&task_id, &key)
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.invocation_id)
        .collect();
    assert_eq!(left, vec![second.clone()]);

    orch.remove_from_concurrency_index(&first).await.unwrap();
    let woken = orch
        .wake_next_parked(&task_id, &key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(woken.invocation_id, second);
    assert!(orch.get_parked_keys(None).await.unwrap().is_empty());
}

/// A parked run that is no longer `ConcurrencyControlled` (cancelled) is
/// dropped instead of woken.
pub async fn test_wake_drops_runs_no_longer_waiting(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_park_cancelled");
    let args = SerializedArguments::new();
    let cancelled = refused_run(orch, &task_id, &args).await;
    orch.park_invocation(&parked(&cancelled, &task_id, &args, 1, 0))
        .await
        .unwrap();
    orch.set_invocation_status(
        &cancelled,
        InvocationStatus::Cancelled,
        Some(&RunnerId::from_string("client")),
    )
    .await
    .unwrap();
    let key = SerializedArguments::cc_key(Some(&args));
    assert!(orch
        .wake_next_parked(&task_id, &key)
        .await
        .unwrap()
        .is_none());
    assert!(orch
        .get_parked_keys(Some(&task_id))
        .await
        .unwrap()
        .is_empty());
}

/// Removing a parked run (cancellation) takes it out of the parked set once.
pub async fn test_remove_parked_invocation(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_park_remove");
    let args = SerializedArguments::new();
    let run = refused_run(orch, &task_id, &args).await;
    orch.park_invocation(&parked(&run, &task_id, &args, 1, 0))
        .await
        .unwrap();
    assert!(orch.remove_parked_invocation(&run).await.unwrap());
    assert!(!orch.remove_parked_invocation(&run).await.unwrap());
    assert!(orch.get_parked_keys(None).await.unwrap().is_empty());
}

/// Argument-level control parks per key: a full key does not hold back a
/// run parked under another key.
pub async fn test_parked_keys_are_independent(orch: &dyn InvocationControlBackend) {
    let task_id = test_task_id("cc_park_keys");
    let config = limited(1, ConcurrencyControlType::Argument);
    let mut busy = SerializedArguments::new();
    busy.insert("account", "\"a\"");
    let mut free = SerializedArguments::new();
    free.insert("account", "\"b\"");

    let holder = orch
        .register_invocation(&CallDTO::new(task_id.clone(), busy.clone()))
        .await
        .unwrap();
    assert!(orch
        .try_acquire_concurrency_slot(&holder, &task_id, &config, Some(&busy))
        .await
        .unwrap());
    let waiting_busy = refused_run(orch, &task_id, &busy).await;
    let waiting_free = refused_run(orch, &task_id, &free).await;
    let busy_record = parked(&waiting_busy, &task_id, &busy, 1, 0);
    let free_record = parked(&waiting_free, &task_id, &free, 1, 1);
    orch.park_invocation(&busy_record).await.unwrap();
    orch.park_invocation(&free_record).await.unwrap();

    let mut keys = orch.get_parked_keys(Some(&task_id)).await.unwrap();
    keys.sort_by(|a, b| a.1.cmp(&b.1));
    let mut expected = vec![
        (task_id.clone(), busy_record.cc_key.clone()),
        (task_id.clone(), free_record.cc_key.clone()),
    ];
    expected.sort_by(|a, b| a.1.cmp(&b.1));
    assert_eq!(keys, expected);

    assert!(orch
        .wake_next_parked(&task_id, &busy_record.cc_key)
        .await
        .unwrap()
        .is_none());
    let woken = orch
        .wake_next_parked(&task_id, &free_record.cc_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(woken.invocation_id, waiting_free);
    assert_eq!(woken.cc_args, free);
}

/// Macro to generate all concurrency control suite tests.
///
/// # Example
///
/// ```rust,ignore
/// use rustvello_test_suite::concurrency_suite;
/// use rustvello_mem::orchestrator::MemOrchestrator;
///
/// concurrency_suite!(MemOrchestrator::new());
/// ```
#[macro_export]
macro_rules! concurrency_suite {
    ($setup:expr) => {
        #[tokio::test]
        async fn suite_cc_try_acquire_under_limit() {
            let orch = $setup;
            $crate::concurrency::test_try_acquire_slot_under_limit(&orch).await;
        }

        #[tokio::test]
        async fn suite_cc_try_acquire_at_limit() {
            let orch = $setup;
            $crate::concurrency::test_try_acquire_slot_at_limit(&orch).await;
        }

        #[tokio::test]
        async fn suite_cc_own_slot_entry_does_not_block_reacquire() {
            let orch = $setup;
            $crate::concurrency::test_own_slot_entry_does_not_block_reacquire(&orch).await;
        }

        #[tokio::test]
        async fn suite_cc_try_acquire_after_release() {
            let orch = $setup;
            $crate::concurrency::test_try_acquire_after_release(&orch).await;
        }

        #[tokio::test]
        async fn suite_cc_unlimited_always_acquires() {
            let orch = $setup;
            $crate::concurrency::test_unlimited_cc_always_acquires(&orch).await;
        }

        #[tokio::test]
        async fn suite_cc_multi_pair_argument() {
            let orch = $setup;
            $crate::concurrency::test_multi_pair_argument_cc(&orch).await;
        }

        #[tokio::test]
        async fn suite_cc_sentinel_empty_args() {
            let orch = $setup;
            $crate::concurrency::test_sentinel_empty_args(&orch).await;
        }

        #[tokio::test]
        async fn suite_cc_atomic_sentinel_empty_args() {
            let orch = $setup;
            $crate::concurrency::test_atomic_sentinel_empty_args(&orch).await;
        }

        #[tokio::test]
        async fn suite_cc_park_and_wake_next_in_arrival_order() {
            let orch = $setup;
            $crate::concurrency::test_park_and_wake_next_in_arrival_order(&orch).await;
        }

        #[tokio::test]
        async fn suite_cc_wake_drops_runs_no_longer_waiting() {
            let orch = $setup;
            $crate::concurrency::test_wake_drops_runs_no_longer_waiting(&orch).await;
        }

        #[tokio::test]
        async fn suite_cc_remove_parked_invocation() {
            let orch = $setup;
            $crate::concurrency::test_remove_parked_invocation(&orch).await;
        }

        #[tokio::test]
        async fn suite_cc_parked_keys_are_independent() {
            let orch = $setup;
            $crate::concurrency::test_parked_keys_are_independent(&orch).await;
        }
    };
}

/// Async-setup variant for testcontainers backends.
#[macro_export]
macro_rules! async_concurrency_suite {
    ($setup:expr) => {
        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_try_acquire_under_limit() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_try_acquire_slot_under_limit(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_try_acquire_at_limit() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_try_acquire_slot_at_limit(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_own_slot_entry_does_not_block_reacquire() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_own_slot_entry_does_not_block_reacquire(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_try_acquire_after_release() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_try_acquire_after_release(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_unlimited_always_acquires() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_unlimited_cc_always_acquires(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_multi_pair_argument() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_multi_pair_argument_cc(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_sentinel_empty_args() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_sentinel_empty_args(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_atomic_sentinel_empty_args() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_atomic_sentinel_empty_args(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_park_and_wake_next_in_arrival_order() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_park_and_wake_next_in_arrival_order(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_wake_drops_runs_no_longer_waiting() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_wake_drops_runs_no_longer_waiting(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_remove_parked_invocation() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_remove_parked_invocation(&orch).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_cc_parked_keys_are_independent() {
            let (_c, orch) = $setup.await;
            $crate::concurrency::test_parked_keys_are_independent(&orch).await;
        }
    };
}
