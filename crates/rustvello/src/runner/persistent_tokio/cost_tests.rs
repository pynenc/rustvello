//! What a runner asks of its store: as little as it can, whatever the number of its
//! workers and of the other runners.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustvello_core::broker::Broker;
use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorRecovery, OrchestratorStatus};
use rustvello_core::runner::Runner;
use rustvello_core::state_backend::StateBackendCore;
use rustvello_core::task::{Task, TaskDefinition, TaskFuture, TaskRegistry};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::{AppConfig, TaskConfig};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};
use rustvello_test_suite::whole::WholeControl;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout, Instant};
use tokio_util::sync::CancellationToken;

use super::PersistentTokioRunner;
use crate::orchestration::test_store::{stores, Stores};
use crate::orchestration::{atomic_service_round, Service};

const MINUTE: Duration = Duration::from_secs(60);

fn work() -> TaskId {
    TaskId::new("tests", "work")
}

fn runner(stores: &Stores, workers: usize) -> PersistentTokioRunner {
    let mut registry = TaskRegistry::new();
    registry
        .register(TaskDefinition::new(
            work(),
            TaskConfig::default(),
            Arc::new(|_| Ok("1".to_owned())),
        ))
        .unwrap();
    runner_with(stores, registry, workers)
}

fn runner_with(stores: &Stores, registry: TaskRegistry, workers: usize) -> PersistentTokioRunner {
    PersistentTokioRunner::new(
        "costs".to_owned(),
        AppConfig::default(),
        Arc::clone(&stores.broker) as _,
        Arc::clone(&stores.control) as _,
        Arc::clone(&stores.state) as _,
        Arc::new(registry),
        None,
    )
    .with_num_workers(workers)
}

fn start(runner: &PersistentTokioRunner) -> JoinHandle<RustvelloResult<()>> {
    let runner = runner.clone();
    tokio::spawn(async move { runner.run().await })
}

async fn stop(runner: &PersistentTokioRunner, run: JoinHandle<RustvelloResult<()>>) {
    runner.shutdown().await.unwrap();
    run.await.unwrap().unwrap();
}

async fn submit(stores: &Stores) -> InvocationId {
    submit_to(stores, &work()).await
}

async fn submit_to(stores: &Stores, task: &TaskId) -> InvocationId {
    let call = CallDTO::new(task.clone(), SerializedArguments::new());
    let id = stores.control.mem.register_invocation(&call).await.unwrap();
    let run = InvocationDTO::new(id.clone(), task.clone(), call.call_id.clone());
    let state = &stores.state.mem;
    state.upsert_invocation(&run, &call).await.unwrap();
    let broker = &stores.broker.mem;
    broker.route_invocation_for_task(&id, task).await.unwrap();
    id
}

async fn status(stores: &Stores, id: &InvocationId) -> InvocationStatus {
    let control = &stores.control.mem;
    control.get_invocation_status(id).await.unwrap().status
}

#[tokio::test]
async fn a_plain_run_costs_four_calls() {
    let stores = stores(true);
    let runner = runner(&stores, 1);
    let id = submit(&stores).await;
    assert!(runner.run_one().await.unwrap());
    assert_eq!(status(&stores, &id).await, InvocationStatus::Success);

    let mut calls = stores.calls.take();
    // A runner does these once and not for each run.
    for around in ["store_runner_context", "register_heartbeat"] {
        assert_eq!(calls.remove(around), Some(2), "{around}");
    }
    let expected = BTreeMap::from([
        ("next_delivery", 1),
        ("claim_and_begin", 1),
        ("change", 1),
        ("get_member_joins", 1),
    ]);
    assert_eq!(calls, expected);
}

#[tokio::test(start_paused = true)]
async fn an_idle_worker_rests_long_and_is_woken_by_work() {
    let stores = stores(false);
    let runner = runner(&stores, 1).with_idle_sleep(20);
    let cancel = CancellationToken::new();
    let rests = async || {
        let start = Instant::now();
        assert!(runner.wait_idle(&cancel).await.is_some());
        start.elapsed().as_secs()
    };
    assert_eq!(rests().await, 10);
    let work = async {
        sleep(Duration::from_secs(3)).await;
        submit(&stores).await
    };
    let (rested, _) = tokio::join!(rests(), work);
    assert_eq!(rested, 3);
}

/// It takes a minute and says when it begins.
struct Long {
    id: TaskId,
    config: TaskConfig,
    begins: tokio::sync::mpsc::UnboundedSender<Instant>,
}

impl Task for Long {
    type Params = serde_json::Value;
    type Result = ();

    fn task_id(&self) -> &TaskId {
        &self.id
    }

    fn config(&self) -> &TaskConfig {
        &self.config
    }

    fn run(&self, _: Self::Params) -> RustvelloResult<()> {
        unreachable!("it is asynchronous")
    }

    fn is_async(&self) -> bool {
        true
    }

    fn run_async(&self, _: Self::Params) -> TaskFuture<'_, ()> {
        self.begins.send(Instant::now()).unwrap();
        Box::pin(async {
            sleep(MINUTE).await;
            Ok(())
        })
    }
}

/// Fails if each idle slot asks a store that cannot tell of work, if a burst has to wait
/// for one look after the other, or if slots that find nothing go on calling each other.
#[tokio::test(start_paused = true)]
async fn one_slot_looks_for_all_that_are_idle() {
    const SLOTS: usize = 32;
    let stores = stores(false);
    stores.broker.is_mute.store(true, Ordering::SeqCst);
    let (begins, mut began) = tokio::sync::mpsc::unbounded_channel();
    let mut registry = TaskRegistry::new();
    let long = Long {
        id: work(),
        config: TaskConfig::default(),
        begins,
    };
    registry.register_typed(long).unwrap();
    let runner = runner_with(&stores, registry, SLOTS).with_idle_sleep(50);
    let run = start(&runner);
    sleep(Duration::from_secs(1)).await;
    stores.calls.take();
    sleep(MINUTE).await;
    let looks = stores.calls.take()["next_delivery"];
    assert!(
        (1_100..=1_250).contains(&looks),
        "{looks} looks in a minute"
    );

    for _ in 0..SLOTS {
        submit(&stores).await;
    }
    let submitted = Instant::now();
    for n in 1..=SLOTS {
        let began = began.recv().await.unwrap();
        let after = began - submitted;
        assert!(after <= Duration::from_millis(60), "{n}: {after:?}");
    }
    // All slots are at work: nobody looks.
    stores.calls.take();
    sleep(MINUTE / 2).await;
    assert_eq!(stores.calls.take().get("next_delivery"), None);
    sleep(MINUTE).await;
    stop(&runner, run).await;
}

/// Fails if each slot of a busy worker asks on its own where one question can be for all, or
/// if sharing a question costs an idle worker more of them.
#[tokio::test(start_paused = true)]
async fn slots_that_end_together_share_a_question() {
    const SLOTS: usize = 8;
    let stores = stores(false);
    stores.broker.is_mute.store(true, Ordering::SeqCst);
    stores.broker.gives_many.store(true, Ordering::SeqCst);
    let (begins, mut began) = tokio::sync::mpsc::unbounded_channel();
    let mut registry = TaskRegistry::new();
    let long = Long {
        id: work(),
        config: TaskConfig::default(),
        begins,
    };
    registry.register_typed(long).unwrap();
    let runner = runner_with(&stores, registry, SLOTS).with_idle_sleep(50);
    for _ in 0..2 * SLOTS {
        submit(&stores).await;
    }
    let run = start(&runner);
    for _ in 0..SLOTS {
        began.recv().await.unwrap();
    }
    stores.calls.take();
    // All of them end, and begin the next run.
    for _ in 0..SLOTS {
        began.recv().await.unwrap();
    }
    let looks = stores.calls.take()["next_deliveries"];
    assert!(looks <= SLOTS / 2, "{looks} questions for {SLOTS} slots");

    sleep(MINUTE * 2).await;
    stores.calls.take();
    sleep(MINUTE).await;
    let looks = stores.calls.take()["next_deliveries"];
    assert!(
        (1_100..=1_250).contains(&looks),
        "{looks} questions in an idle minute"
    );
    stop(&runner, run).await;
}

/// Fails if the slots rest while there are only runs at the head of the queue whose limit is
/// reached: a run behind them would wait for a rest per few of them.
#[tokio::test(start_paused = true)]
async fn a_run_behind_many_that_must_wait_begins_at_once() {
    let stores = stores(false);
    stores.broker.is_mute.store(true, Ordering::SeqCst);
    let (begins, mut began) = tokio::sync::mpsc::unbounded_channel();
    let limited = TaskId::new("tests", "limited");
    let mut one_at_a_time = TaskConfig::default();
    one_at_a_time.concurrency_control = ConcurrencyControlType::Task;
    one_at_a_time.running_concurrency = Some(1);
    let mut registry = TaskRegistry::new();
    for (id, config) in [
        (limited.clone(), one_at_a_time),
        (work(), TaskConfig::default()),
    ] {
        let begins = begins.clone();
        registry
            .register_typed(Long { id, config, begins })
            .unwrap();
    }
    let runner = runner_with(&stores, registry, 4).with_idle_sleep(50);
    let run = start(&runner);
    submit_to(&stores, &limited).await;
    began.recv().await.unwrap();

    for _ in 0..1_000 {
        submit_to(&stores, &limited).await;
    }
    submit(&stores).await;
    let submitted = Instant::now();
    let after = began.recv().await.unwrap() - submitted;
    assert!(after <= Duration::from_millis(60), "{after:?}");
    stop(&runner, run).await;
}

#[tokio::test(start_paused = true)]
async fn a_worker_keeps_its_id_while_the_queue_is_away() {
    let stores = stores(false);
    let runner = runner(&stores, 2);
    let workers = || {
        let mut ids = runner.active_worker_ids();
        ids.sort_unstable();
        ids
    };
    stores.broker.is_away.store(true, Ordering::SeqCst);
    let run = start(&runner);
    sleep(Duration::from_secs(1)).await;
    let before = workers();
    assert_eq!(before.len(), 2);
    sleep(MINUTE).await;
    assert!(
        stores.calls.take()["next_delivery"] > 10,
        "they go on asking"
    );
    assert_eq!(workers(), before);

    stores.broker.is_away.store(false, Ordering::SeqCst);
    let id = submit(&stores).await;
    while !status(&stores, &id).await.is_terminal() {
        sleep(Duration::from_millis(100)).await;
    }
    stop(&runner, run).await;
}

/// One call for the runner and one for all its workers.
#[tokio::test(start_paused = true)]
async fn heartbeats_do_not_grow_with_the_workers() {
    let stores = stores(false);
    let runner = runner(&stores, 50);
    let run = start(&runner);
    sleep(runner.control_plane.heartbeat_interval() * 10).await;
    let calls = stores.calls.take();
    for beat in ["register_heartbeat", "register_heartbeats"] {
        // The first one comes at the start.
        assert!((10..=12).contains(&calls[beat]), "{beat}: {calls:?}");
    }
    let alive = stores.control.mem.get_active_runner_ids(60).await.unwrap();
    assert_eq!(alive.len(), 51);
    stop(&runner, run).await;
}

#[tokio::test(start_paused = true)]
async fn one_of_two_runners_does_the_maintenance() {
    let stores = stores(false);
    let runners = [runner(&stores, 1), runner(&stores, 1)];
    let runs = runners.each_ref().map(start);
    let round = atomic_service_round(&AppConfig::default());
    sleep(round * 20).await;
    let calls = stores.calls.take();
    for once in ["forget_runners", "record_atomic_service_execution"] {
        assert!((18..=20).contains(&calls[once]), "{once}: {calls:?}");
    }
    for (runner, run) in runners.iter().zip(runs) {
        stop(runner, run).await;
    }
}

/// Fails if a purge with more to do rests after each pass, or if one that is done does not.
#[tokio::test(start_paused = true)]
async fn work_with_more_to_do_goes_on_without_a_pause() {
    let stores = stores(false);
    let runner = runner(&stores, 1);
    let begun = &Mutex::new(Vec::new());
    // Each third pass is the last one of its round.
    let pass = || {
        Some(async move {
            let mut begun = begun.lock().unwrap();
            begun.push(Instant::now());
            !begun.len().is_multiple_of(3)
        })
    };
    let rounds = runner.in_turns(Service::Purge, MINUTE, pass);
    timeout(MINUTE * 5 / 2, rounds).await.unwrap_err();
    let begun = begun.lock().unwrap();
    assert!(begun[2] - begun[0] < Duration::from_secs(1), "{begun:?}");
    assert!(begun[3] - begun[2] >= MINUTE, "{begun:?}");
}

/// A large future is copied from stack to stack when it starts. At 180 KiB, workers of a
/// debug build ended with a stack overflow.
#[test]
fn a_runner_is_small_enough_to_start_on_any_stack() {
    let stores = stores(false);
    let runner = runner(&stores, 1);
    let size = std::mem::size_of_val(&runner.run_impl());
    assert!(size <= 32 * 1024, "{size} bytes");
}

/// The others need not wait until its turn is over and its heartbeats are old.
#[tokio::test(start_paused = true)]
async fn a_runner_that_stops_leaves_its_turn_and_says_goodbye() {
    let stores = stores(false);
    let control = &stores.control.mem;
    let runner = runner(&stores, 2);
    let run = start(&runner);
    sleep(MINUTE * 10).await;
    let other = RunnerId::new();
    assert!(!control.take_turn("purge", &other, MINUTE).await.unwrap());
    stop(&runner, run).await;
    assert!(control.take_turn("purge", &other, MINUTE).await.unwrap());
    let alive = control.get_active_runner_ids(3600).await.unwrap();
    assert!(alive.is_empty(), "{alive:?}");
}
