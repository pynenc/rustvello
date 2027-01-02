//! Recovery of lost runs, and the sweep of joins and parked runs.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{
    InvocationControlBackend, OrchestratorConcurrency, OrchestratorStatus, ParkedInvocation,
};
use rustvello_core::page::{PageSize, StaleRun};
use rustvello_core::state_backend::{StateBackendCore, StateBackendJoin};
use rustvello_mem::broker::MemBroker;
use rustvello_mem::orchestrator::MemOrchestrator;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinState, JoinStep};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};
use rustvello_test_suite::whole::WholeControl;

use super::at_once::AT_ONCE;
use super::claim_tests::{fixture, fixture_over, limited, one_at_a_time, plain, Fixture};
use super::maintenance::{LostRun, RecoveryOutcome};
use super::test_store::{stores, Breaks, Stores, TestControl};
use super::turns::Service;

const HOUR: chrono::Duration = chrono::Duration::hours(1);

fn over(stores: &Stores) -> Fixture {
    fixture_over(
        Arc::clone(&stores.control) as _,
        Arc::clone(&stores.state) as _,
        Arc::clone(&stores.broker) as _,
    )
}

/// A run that `worker` took from the queue, and had begun if its status is `Running`.
/// It is past its time.
async fn lost(stores: &Stores, worker: &RunnerId, status: InvocationStatus) -> InvocationId {
    let id = InvocationId::new();
    let control = &stores.control.mem;
    let call = CallDTO::new(plain(), SerializedArguments::new());
    control
        .register_invocation_with_id(&id, &call, None)
        .await
        .unwrap();
    let invocation = InvocationDTO::new(id.clone(), plain(), call.call_id.clone());
    let state = &stores.state.mem;
    state.upsert_invocation(&invocation, &call).await.unwrap();
    for passed in [InvocationStatus::Pending, InvocationStatus::Running] {
        control
            .set_invocation_status(&id, passed, Some(worker))
            .await
            .unwrap();
        if passed == status {
            break;
        }
    }
    control.backdate_status_for_testing(&id, HOUR).await;
    id
}

/// Recover this run, which the store listed as `Running`.
async fn recover(f: &Fixture, run: &StaleRun, losses: usize) -> RecoveryOutcome {
    let invocation = f.state.get_invocation(&run.invocation_id).await.unwrap();
    let lost = LostRun {
        run,
        status: InvocationStatus::Running,
        invocation: &invocation,
        losses,
    };
    f.orchestrator
        .recover_one(&f.config, &f.catalog, &f.runner, &lost)
        .await
        .unwrap()
}

/// All is back after one round, one process did it, and the work grows with the runs
/// and not with the processes.
#[tokio::test]
async fn the_runs_of_many_dead_workers_come_back_in_one_round() {
    const RUNS: usize = 700; // more than a page
    const PROCESSES: usize = 20;
    let stores = stores(true);
    let f = over(&stores);
    for _ in 0..RUNS / 7 {
        let worker = RunnerId::new();
        for _ in 0..7 {
            lost(&stores, &worker, InvocationStatus::Running).await;
        }
    }
    for process in 0..PROCESSES {
        let runner = RunnerId::new();
        let every = Duration::from_secs(60);
        let round = f
            .orchestrator
            .recover_stale_invocations(&f.config, &f.catalog, &runner);
        let done = f
            .orchestrator
            .in_turn(Service::Recovery, &f.catalog, &runner, every, round)
            .await;
        let expected = (process == 0).then_some(RUNS as u32);
        assert_eq!(done.map(Result::unwrap), expected);
    }
    let calls = stores.calls.take();
    let total: usize = calls.values().sum();
    assert_eq!(calls["change"], RUNS);
    assert_eq!(calls["take_turn"], PROCESSES);
    assert!(total <= 2 * RUNS + PROCESSES + 20, "{total}: {calls:?}");

    let waiting = f.broker.count_invocations(None).await.unwrap();
    assert_eq!(waiting, RUNS);
    let rerouted = [InvocationStatus::Rerouted];
    let control = &stores.control.mem;
    let back = control.count_invocations(None, Some(&rerouted)).await;
    assert_eq!(back.unwrap(), RUNS);
}

/// Fails if the runs of a fast scale down come back one after the other: with a thousand
/// of them the workers that are left would wait for minutes.
#[tokio::test(start_paused = true)]
async fn many_lost_runs_come_back_at_once() {
    for one_step in [true, false] {
        for status in [InvocationStatus::Pending, InvocationStatus::Running] {
            let stores = stores(one_step);
            let f = over(&stores);
            for _ in 0..40 {
                lost(&stores, &RunnerId::new(), status).await;
            }
            let round = f
                .orchestrator
                .recover_stale_invocations(&f.config, &f.catalog, &f.runner);
            let done = stores.calls.are_made_at_once(round).await;
            assert_eq!(done.unwrap(), 40, "{status}, one step: {one_step}");
        }
    }
}

/// The list is old when its last run comes up.
#[tokio::test]
async fn a_run_that_a_living_worker_took_meanwhile_is_left_alone() {
    let stores = stores(false);
    let f = over(&stores);
    let running = InvocationStatus::Running;
    // The second one was lost so often that it would be given up.
    for losses in [1, 9] {
        let id = lost(&stores, &RunnerId::new(), running).await;
        let after = Duration::from_secs(60);
        let listed = f
            .control
            .stale_runs(running, after, None, PageSize::MAX)
            .await
            .unwrap();
        assert_eq!(listed.items.len(), 1);
        f.set_status(
            &id,
            &[
                InvocationStatus::RunningRecovery,
                InvocationStatus::Rerouted,
                InvocationStatus::Pending,
                running,
            ],
        )
        .await;
        let outcome = recover(&f, &listed.items[0], losses).await;
        assert_eq!(outcome, RecoveryOutcome::Skipped);
        assert_eq!(f.status(&id).await, running);
    }
}

/// A run that no worker began did nothing that could kill its process.
#[tokio::test]
async fn only_a_run_that_had_begun_counts_for_the_limit() {
    let (pending, running) = (InvocationStatus::Pending, InvocationStatus::Running);
    let (rerouted, failed) = (InvocationStatus::Rerouted, InvocationStatus::Failed);
    let was_pending = InvocationStatus::PendingRecovery;
    let was_running = InvocationStatus::RunningRecovery;
    // Three recoveries is the default limit.
    for (status, before, end) in [
        (pending, was_pending, rerouted),
        (running, was_pending, rerouted),
        (running, was_running, failed),
    ] {
        let stores = stores(false);
        let f = over(&stores);
        let id = lost(&stores, &RunnerId::new(), status).await;
        for _ in 0..3 {
            let record = InvocationStatusRecord::new(before, None);
            let entry = InvocationHistory::new(id.clone(), record, None);
            f.state.add_history(&entry).await.unwrap();
        }
        f.orchestrator
            .recover_stale_invocations(&f.config, &f.catalog, &f.runner)
            .await
            .unwrap();
        assert_eq!(f.status(&id).await, end, "{status} after {before}");
    }
}

fn calls_of<const N: usize>(calls: [(&'static str, usize); N]) -> BTreeMap<&'static str, usize> {
    BTreeMap::from(calls)
}

/// The store wakes them itself in the transaction that frees a place. Only the keys are
/// read, for limits that have changed.
#[tokio::test]
async fn parked_runs_are_not_searched_where_the_store_wakes_them() {
    let stores = stores(true);
    let f = over(&stores);
    f.orchestrator
        .sweep_joins_and_parked(&f.config, &f.catalog, &f.runner)
        .await;
    let expected = calls_of([
        ("parked_keys", 1),
        ("ready_joins", 1),
        ("release_stale_places", 1),
    ]);
    assert_eq!(stores.calls.take(), expected);
}

fn step() -> JoinStep {
    JoinStep {
        task_id: plain(),
        kwargs: BTreeMap::default(),
        arg_name: "results".to_owned(),
        queue: "default".to_owned(),
        priority: 0.0,
        workflow_root: false,
        single_result: false,
    }
}

#[tokio::test]
async fn a_join_asks_for_its_members_in_blocks() {
    let stores = stores(false);
    let f = over(&stores);
    let call = CallDTO::new(plain(), SerializedArguments::new());
    let mut members = Vec::new();
    for _ in 0..1_200 {
        let id = stores.control.mem.register_invocation(&call).await.unwrap();
        members.push(id);
    }
    let policy = JoinFailurePolicy::Fail;
    let join = JoinRecord::new(JoinId::new(), members, step(), policy, Vec::new());
    f.orchestrator.register_join(&join).await.unwrap();
    let expected = calls_of([("create_join", 1), ("get_invocation_statuses", 3)]);
    assert_eq!(stores.calls.take(), expected);

    assert_eq!(f.orchestrator.sweep_joins(&f.config).await.unwrap(), 0);
    let expected = calls_of([
        ("get_invocation_statuses", 3),
        ("get_join", 1),
        ("get_open_joins", 1),
    ]);
    assert_eq!(stores.calls.take(), expected);
}

/// Fails if the sweep completes the joins that dead processes left one after the other.
#[tokio::test(start_paused = true)]
async fn many_joins_are_completed_at_once() {
    let stores = stores(false);
    let f = over(&stores);
    for _ in 0..40 {
        let member = f.submit(&plain()).await;
        let policy = JoinFailurePolicy::Call;
        let join = JoinRecord::new(JoinId::new(), vec![member.clone()], step(), policy, vec![]);
        f.orchestrator.register_join(&join).await.unwrap();
        let (pending, running) = (InvocationStatus::Pending, InvocationStatus::Running);
        f.set_status(&member, &[pending, running, InvocationStatus::Success])
            .await;
    }
    let sweep = f.orchestrator.sweep_joins(&f.config);
    assert_eq!(stores.calls.are_made_at_once(sweep).await.unwrap(), 40);
}

#[tokio::test]
async fn maintenance_gives_a_lost_place_to_a_parked_run() {
    // Not in the catalog of this worker, so that only the returned task wakes it.
    let unknown = TaskId::new("elsewhere", "limited");
    let control = Arc::new(TestControl::default());
    let f = fixture(
        Arc::clone(&control) as Arc<dyn InvocationControlBackend>,
        Arc::new(MemBroker::new()),
    );
    let args = SerializedArguments::new();
    let ended = f.submit(&unknown).await;
    f.set_status(
        &ended,
        &[
            InvocationStatus::Pending,
            InvocationStatus::Running,
            InvocationStatus::Success,
        ],
    )
    .await;
    // A place that outlived its run.
    assert!(f
        .control
        .try_acquire_concurrency_slot(&ended, &unknown, &one_at_a_time(), Some(&args))
        .await
        .unwrap());
    let parked = f.submit(&unknown).await;
    f.set_status(&parked, &[InvocationStatus::ConcurrencyControlled])
        .await;
    f.control
        .park_invocation(&ParkedInvocation::new(
            parked.clone(),
            unknown.clone(),
            Some(&args),
            1,
            "default".to_owned(),
            0.0,
        ))
        .await
        .unwrap();
    let maintain = || {
        f.orchestrator
            .sweep_joins_and_parked(&f.config, &f.catalog, &f.runner)
    };

    maintain().await;
    assert_eq!(
        f.status(&parked).await,
        InvocationStatus::ConcurrencyControlled
    );

    control.lost_places.lock().unwrap().push((ended, unknown));
    maintain().await;
    assert_eq!(f.status(&parked).await, InvocationStatus::Rerouted);
}

/// Arguments of their own for each customer, and so a key of their own.
fn of_customer(number: usize) -> SerializedArguments {
    let mut args = SerializedArguments::new();
    args.insert("customer", number.to_string());
    args
}

/// A run that holds the one place for these arguments.
async fn take_place(f: &Fixture, task_id: &TaskId, args: &SerializedArguments) -> InvocationId {
    let id = f.submit(task_id).await;
    let config = one_at_a_time();
    let has_place = f
        .control
        .try_acquire_concurrency_slot(&id, task_id, &config, Some(args));
    assert!(has_place.await.unwrap());
    id
}

/// A run that the limit refused, which its task had then.
async fn park(
    f: &Fixture,
    task_id: &TaskId,
    args: &SerializedArguments,
    limit: u32,
) -> InvocationId {
    let id = f.submit(task_id).await;
    f.set_status(&id, &[InvocationStatus::ConcurrencyControlled])
        .await;
    let (task_id, queue) = (task_id.clone(), "default");
    let entry = ParkedInvocation::new(id.clone(), task_id, Some(args), limit, queue, 0.0);
    f.control.park_invocation(&entry).await.unwrap();
    id
}

async fn sweep_parked(f: &Fixture) -> RustvelloResult<u32> {
    f.orchestrator
        .sweep_parked_invocations(&f.config, &f.catalog, &f.runner)
        .await
}

/// Fails if a run that was parked under the limit of an older version of the program
/// waits for a place that this limit gives it only when the store has nothing else to do.
#[tokio::test]
async fn a_parked_run_does_not_wait_for_a_limit_that_is_gone() {
    for one_step in [true, false] {
        let stores = stores(one_step);
        let f = over(&stores);
        let args = SerializedArguments::new();
        // The first task has no limit now. The other has, and its place is taken.
        take_place(&f, &limited(), &args).await;
        let free = park(&f, &plain(), &args, 1).await;
        let refused = park(&f, &limited(), &args, 1).await;

        assert_eq!(sweep_parked(&f).await.unwrap(), 1, "one step: {one_step}");
        assert_eq!(sweep_parked(&f).await.unwrap(), 0);
        assert_eq!(f.status(&free).await, InvocationStatus::Rerouted);
        assert_eq!(
            f.status(&refused).await,
            InvocationStatus::ConcurrencyControlled
        );
    }
}

/// Fails if the runs of a limit that is gone go back to their queue one after the other.
#[tokio::test(start_paused = true)]
async fn many_parked_runs_are_released_at_once() {
    for one_step in [true, false] {
        let stores = stores(one_step);
        let f = over(&stores);
        for _ in 0..40 {
            park(&f, &plain(), &SerializedArguments::new(), 1).await;
        }
        let released = stores.calls.are_made_at_once(sweep_parked(&f)).await;
        assert_eq!(released.unwrap(), 40, "one step: {one_step}");
    }
}

/// Fails if a pass goes on with all runs of a key while the store does not answer: each of
/// them may take as long as the store's patience.
#[tokio::test]
async fn no_answer_ends_the_release_of_parked_runs() {
    let stores = stores(false);
    let f = over(&stores);
    for _ in 0..100 {
        park(&f, &plain(), &SerializedArguments::new(), 1).await;
    }
    let method = "remove_parked_invocation";
    stores.calls.set_broken(method, Breaks::NoAnswer);
    stores.calls.take();
    assert!(sweep_parked(&f).await.is_err());
    assert_eq!(stores.calls.take()[method], AT_ONCE);
}

/// Fails if runs that were parked under a lower limit get one of the new places and not
/// all of them, or if the later ones go on waiting for the old limit.
#[tokio::test]
async fn a_higher_limit_reaches_all_runs_that_wait() {
    const LIMIT: u32 = 10;
    for one_step in [true, false] {
        let stores = stores(one_step);
        let mut f = over(&stores);
        let task_id = TaskId::new("tests", "raised");
        let mut config = one_at_a_time();
        config.running_concurrency = Some(LIMIT);
        f.catalog
            .register_task(task_id.clone(), config, Arc::new(|_| Ok("null".to_owned())))
            .unwrap();
        let args = SerializedArguments::new();
        let holder = take_place(&f, &task_id, &args).await;
        for _ in 0..50 {
            park(&f, &task_id, &args, 1).await;
        }

        assert_eq!(sweep_parked(&f).await.unwrap(), LIMIT - 1, "{one_step}");
        assert_eq!(sweep_parked(&f).await.unwrap(), 0, "one step: {one_step}");
        let waiting = f.control.list_parked(&task_id, "", None, PageSize::MAX);
        let waiting = waiting.await.unwrap().items;
        assert_eq!(waiting.len(), 41);
        assert!(waiting.iter().all(|run| run.limit == LIMIT));

        // The places stay in use when a run ends. The test store with one step gives none
        // away by itself.
        if !one_step {
            f.control
                .remove_from_concurrency_index(&holder)
                .await
                .unwrap();
            f.orchestrator.wake_after_release(&holder).await.unwrap();
            let waiting = f.control.list_parked(&task_id, "", None, PageSize::MAX);
            assert_eq!(waiting.await.unwrap().items.len(), 40);
        }
    }
}

/// Fails if a pass looks at all keys or reads all parked runs, if each pass looks at the
/// same keys, or if a run whose place in the parked set was lost stays out of it.
#[tokio::test]
async fn a_pass_looks_at_a_part_of_the_keys_and_the_next_goes_on_there() {
    const KEYS: usize = 1_100;
    let stores = stores(false);
    let f = over(&stores);
    let mut expected = 1;
    for customer in 0..KEYS {
        let args = of_customer(customer);
        if customer.is_multiple_of(10) {
            expected += 1;
        } else {
            take_place(&f, &limited(), &args).await;
        }
        park(&f, &limited(), &args, 1).await;
    }
    let lost = f.submit(&limited()).await;
    f.set_status(&lost, &[InvocationStatus::ConcurrencyControlled])
        .await;
    stores.calls.take();

    let mut woken = 0;
    for _ in 0..3 {
        woken += sweep_parked(&f).await.unwrap();
        let calls = stores.calls.take();
        assert!(calls["oldest_parked"] <= 500, "{calls:?}");
        assert!(calls["parked_among"] <= 4, "{calls:?}");
        assert!(!calls.contains_key("list_parked"), "{calls:?}");
    }
    assert_eq!(woken, expected);
    assert_eq!(f.status(&lost).await, InvocationStatus::Rerouted);
}

/// Fails if a store that gives places away by itself is asked for the same task again and
/// again, or never again: an end there looks at other keys only when they are few.
#[tokio::test]
async fn every_way_through_the_keys_wakes_each_task_once() {
    let stores = stores(true);
    let f = over(&stores);
    for customer in 0..1_100 {
        park(&f, &limited(), &of_customer(customer), 1).await;
    }
    stores.calls.take();
    for way in 1..3 {
        let mut asked = 0;
        for _ in 0..3 {
            sweep_parked(&f).await.unwrap();
            asked += stores.calls.take().get("wake_parked").unwrap_or(&0);
        }
        assert_eq!(asked, 1, "way {way}");
    }
}

/// Fails if a key whose oldest run cannot be read holds up the keys behind it.
#[tokio::test]
async fn a_parked_run_without_its_record_holds_up_no_other_key() {
    let stores = stores(true);
    let f = over(&stores);
    for customer in 0..3 {
        park(&f, &plain(), &of_customer(customer), 1).await;
    }
    let control = &stores.control.mem;
    let keys = control.parked_keys(None, None, PageSize::MAX).await;
    let mut runs = Vec::new();
    for (task_id, cc_key) in keys.unwrap().items {
        let oldest = control.oldest_parked(&task_id, &cc_key).await;
        runs.push(oldest.unwrap().unwrap().invocation_id);
    }
    for broken in &runs[..2] {
        stores.state.mem.purge_invocation(broken).await.unwrap();
        sweep_parked(&f).await.expect_err("it has no record");
    }
    assert_eq!(sweep_parked(&f).await.unwrap(), 1);
    assert_eq!(f.status(&runs[2]).await, InvocationStatus::Rerouted);
}

/// Fails if the end of a run costs more calls the more keys its task has, or if the run
/// that waits for just this place does not get it.
#[tokio::test]
async fn the_end_of_a_run_wakes_its_own_key_among_many() {
    let stores = stores(false);
    let f = over(&stores);
    let holder = f.submit(&limited()).await;
    let next = park(&f, &limited(), &SerializedArguments::new(), 1).await;
    for customer in 0..100 {
        park(&f, &limited(), &of_customer(customer), 1).await;
    }
    stores.calls.take();
    f.orchestrator.wake_after_release(&holder).await.unwrap();
    let calls = stores.calls.take();
    assert!(calls.values().sum::<usize>() <= 20, "{calls:?}");
    assert_eq!(f.status(&next).await, InvocationStatus::Rerouted);
}

/// A join that has all its members; `member` is the only one.
async fn full_join(stores: &Stores, member: &InvocationId, policy: JoinFailurePolicy) -> JoinId {
    let members = vec![member.clone()];
    let join = JoinRecord::new(JoinId::new(), members, step(), policy, Vec::new());
    let state = &stores.state.mem;
    state.create_join(&join).await.unwrap();
    state
        .record_join_member_final(&join.join_id, member)
        .await
        .unwrap();
    join.join_id
}

/// Fails if joins that nobody can complete hold up the ones behind them, be it with one
/// read or with all that a pass looks at.
#[tokio::test]
async fn joins_that_stay_open_hold_up_no_later_one() {
    for (one_step, broken) in [(true, 2_400), (false, 2_400), (false, 600)] {
        let stores = stores(one_step);
        let f = over(&stores);
        let member = f.submit(&plain()).await;
        let (taken, begun) = (InvocationStatus::Pending, InvocationStatus::Running);
        f.set_status(&member, &[taken, begun, InvocationStatus::Success])
            .await;
        for _ in 0..broken {
            let unknown = InvocationId::new();
            let join_id = full_join(&stores, &unknown, JoinFailurePolicy::Fail).await;
            let step = join_id.callback_invocation_id();
            stores.control.unreadable.lock().unwrap().insert(step);
        }
        let young = full_join(&stores, &member, JoinFailurePolicy::Fail).await;

        let mut finished = 0;
        for _ in 0..2 {
            finished += f.orchestrator.sweep_joins(&f.config).await.unwrap();
        }
        assert_eq!(finished, 1, "one step: {one_step}, behind {broken}");
        let young = stores.state.mem.get_join(&young).await.unwrap().unwrap();
        assert_eq!(young.state, JoinState::Completed);
    }
}

/// Fails if a join whose member is gone is tried again for ever, or does not say why its
/// step has no result.
#[tokio::test]
async fn a_member_that_was_removed_counts_as_one_that_did_not_succeed() {
    for policy in [JoinFailurePolicy::Fail, JoinFailurePolicy::Call] {
        let stores = stores(false);
        let f = over(&stores);
        let removed = InvocationId::new();
        let join_id = full_join(&stores, &removed, policy).await;
        assert_eq!(f.orchestrator.sweep_joins(&f.config).await.unwrap(), 1);

        let step = join_id.callback_invocation_id();
        let state = &stores.state.mem;
        let text = match policy {
            JoinFailurePolicy::Fail => {
                assert_eq!(f.status(&step).await, InvocationStatus::Failed);
                state.get_error(&step).await.unwrap().unwrap().message
            }
            JoinFailurePolicy::Call => {
                let call_id = state.get_invocation(&step).await.unwrap().call_id;
                let args = state.get_call(&call_id).await.unwrap().serialized_arguments;
                args.inline("results").unwrap().to_owned()
            }
        };
        assert!(text.contains(removed.as_str()), "{policy:?}: {text}");
        assert!(text.contains("was removed"), "{policy:?}: {text}");
    }
}

#[tokio::test]
async fn recovery_forgets_what_the_dead_attempt_waited_for() {
    let control = Arc::new(MemOrchestrator::new());
    let f = fixture(
        Arc::clone(&control) as Arc<dyn InvocationControlBackend>,
        Arc::new(MemBroker::new()),
    );
    let parent = f.submit(&plain()).await;
    let child = f.submit(&plain()).await;
    f.set_status(
        &parent,
        &[InvocationStatus::Pending, InvocationStatus::Running],
    )
    .await;
    f.control.set_waiting_for(&parent, &child).await.unwrap();
    control.backdate_status_for_testing(&parent, HOUR).await;

    let recovered = f
        .orchestrator
        .recover_stale_invocations(&f.config, &f.catalog, &RunnerId::new())
        .await
        .unwrap();
    assert_eq!(recovered, 1);
    assert_eq!(f.status(&parent).await, InvocationStatus::Rerouted);
    assert!(f.control.get_waiters(&child).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_run_taken_back_twice_at_the_same_moment_is_no_error() {
    // Three recoveries is the default limit, so the second run fails.
    for (losses, end) in [
        (1, InvocationStatus::Rerouted),
        (4, InvocationStatus::Failed),
    ] {
        let control = Arc::new(TestControl::default());
        let f = fixture(
            Arc::clone(&control) as Arc<dyn InvocationControlBackend>,
            Arc::new(MemBroker::new()),
        );
        let id = f.submit(&plain()).await;
        f.set_status(&id, &[InvocationStatus::Pending, InvocationStatus::Running])
            .await;
        let run = StaleRun {
            invocation_id: id.clone(),
            since: control.get_invocation_status(&id).await.unwrap().timestamp,
        };
        *control.rival.lock().unwrap() = Some(RunnerId::new());

        assert_eq!(recover(&f, &run, losses).await, RecoveryOutcome::Skipped);
        assert_eq!(f.status(&id).await, end);
        assert!(
            control.rival.lock().unwrap().is_none(),
            "the rival came first"
        );
    }
}
