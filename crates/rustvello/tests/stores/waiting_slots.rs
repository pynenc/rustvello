//! Tasks that wait for other runs never fill up a worker: its runner lends each of
//! them a slot for the runs it waits for. Every case has fewer slots than waiting
//! tasks, so without the lent slots it would stand still until its time is over.
//!
//! Python tasks, on threads and in processes, are in
//! `py-rustvello/tests/test_waiting_slots.py`.
#![cfg(feature = "sqlite")]

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello::runner::ShutdownOutcome;
use rustvello_core::context::get_or_create_runner_context;
use rustvello_test_suite::whole::{WholeControl, WholeState};

const POLL: Duration = Duration::from_millis(5);
/// No case may need longer, also on a busy machine.
const LIMIT: Duration = Duration::from_secs(60);
/// Longer than any case.
const LONG: Duration = Duration::from_secs(600);

// ---------------------------------------------------------------------------
// Tasks. A body finds its client by the app of the worker that runs it.
// ---------------------------------------------------------------------------

struct Client {
    app: RustvelloApp,
    /// For bodies on a thread that Tokio does not know (Rayon).
    runtime: tokio::runtime::Handle,
    open_bodies: AtomicUsize,
    most_open_bodies: AtomicUsize,
    parent_started: AtomicBool,
    go: AtomicBool,
    gave_up: AtomicBool,
    never_starts: Mutex<Option<InvocationId>>,
}

static CLIENTS: LazyLock<Mutex<HashMap<String, Arc<Client>>>> = LazyLock::new(Mutex::default);

fn client() -> Arc<Client> {
    let app_id = get_or_create_runner_context().app_id;
    Arc::clone(&CLIENTS.lock().unwrap()[&*app_id])
}

/// Counts the bodies between their first and last line.
struct OpenBody(Arc<Client>);

impl OpenBody {
    fn new() -> Self {
        let client = client();
        let open = client.open_bodies.fetch_add(1, Ordering::SeqCst) + 1;
        client.most_open_bodies.fetch_max(open, Ordering::SeqCst);
        Self(client)
    }
}

impl Drop for OpenBody {
    fn drop(&mut self) {
        self.0.open_bodies.fetch_sub(1, Ordering::SeqCst);
    }
}

#[rustvello::task(module = "waiting_slots")]
async fn part(n: u32) -> u32 {
    tokio::time::sleep(Duration::from_millis(10)).await;
    n
}

async fn sum_of_two_parts(n: u32, bounded: bool) -> RustvelloResult<u32> {
    let client = client();
    let mut parts = Vec::new();
    for _ in 0..2 {
        parts.push(
            client
                .app
                .submit_call(&PartTask::new(), PartParams { n })
                .await?,
        );
    }
    let mut sum = 0;
    for part in parts {
        sum += if bounded {
            part.wait_timeout(LONG, POLL).await?
        } else {
            part.wait(POLL).await?
        };
    }
    Ok(sum)
}

#[rustvello::task(module = "waiting_slots")]
async fn waits(n: u32) -> RustvelloResult<u32> {
    sum_of_two_parts(n, false).await
}

#[rustvello::task(module = "waiting_slots")]
async fn waits_with_timeout(n: u32) -> RustvelloResult<u32> {
    sum_of_two_parts(n, true).await
}

#[rustvello::task(module = "waiting_slots", blocking = true)]
fn waits_on_a_thread(n: u32) -> RustvelloResult<u32> {
    let runtime = client().runtime.clone();
    runtime.block_on(sum_of_two_parts(n, false))
}

/// Several waits of one body at once.
#[rustvello::task(module = "waiting_slots")]
async fn waits_together(n: u32) -> RustvelloResult<u32> {
    let client = client();
    let one = client
        .app
        .submit_call(&PartTask::new(), PartParams { n })
        .await?;
    let two = client
        .app
        .submit_call(&PartTask::new(), PartParams { n })
        .await?;
    let (one, two) = tokio::try_join!(one.wait(POLL), two.wait(POLL))?;
    Ok(one + two)
}

/// Waits for a run that waits for a run, `depth` times.
#[rustvello::task(module = "waiting_slots")]
async fn deep(depth: u32) -> RustvelloResult<u32> {
    let _open = OpenBody::new();
    if depth == 0 {
        return Ok(0);
    }
    let client = client();
    let depth = depth - 1;
    let below = client
        .app
        .submit_call(&DeepTask::new(), DeepParams { depth })
        .await?;
    Ok(below.wait(POLL).await? + 1)
}

#[rustvello::task(module = "waiting_slots")]
async fn wide(children: u32) -> RustvelloResult<u32> {
    let _open = OpenBody::new();
    let client = client();
    let mut below = Vec::new();
    for _ in 0..children {
        below.push(
            client
                .app
                .submit_call(&DeepTask::new(), DeepParams { depth: 1 })
                .await?,
        );
    }
    let mut sum = 0;
    for child in below {
        sum += child.wait(POLL).await?;
    }
    Ok(sum)
}

/// Starts to wait only when the test says so.
#[rustvello::task(module = "waiting_slots")]
async fn deep_on_command(depth: u32) -> RustvelloResult<u32> {
    let client = client();
    client.parent_started.store(true, Ordering::SeqCst);
    soon("the test says go", || client.go.load(Ordering::SeqCst)).await;
    let below = client
        .app
        .submit_call(&DeepTask::new(), DeepParams { depth })
        .await?;
    below.wait(POLL).await
}

#[rustvello::task(module = "waiting_slots", queue = "left")]
async fn left_part(n: u32) -> u32 {
    n
}

#[rustvello::task(module = "waiting_slots", queue = "right")]
async fn right_part(n: u32) -> u32 {
    n
}

#[rustvello::task(module = "waiting_slots", queue = "left")]
async fn left_waits_for_right(n: u32) -> RustvelloResult<u32> {
    let client = client();
    let part = client
        .app
        .submit_call(&RightPartTask::new(), RightPartParams { n })
        .await?;
    part.wait(POLL).await
}

#[rustvello::task(module = "waiting_slots", queue = "right")]
async fn right_waits_for_left(n: u32) -> RustvelloResult<u32> {
    let client = client();
    let part = client
        .app
        .submit_call(&LeftPartTask::new(), LeftPartParams { n })
        .await?;
    part.wait(POLL).await
}

const RETRY_DELAY: Duration = Duration::from_millis(300);

/// The time in milliseconds between the first attempt and the second.
#[rustvello::task(
    module = "waiting_slots",
    max_retries = 1,
    retry_delay_ms = 300,
    retry_jitter = "none"
)]
async fn fails_once(submitted_ms: i64) -> RustvelloResult<i64> {
    if get_invocation_context().unwrap().num_retries == 0 {
        return Err(RustvelloError::runner_err("not yet"));
    }
    Ok(chrono::Utc::now().timestamp_millis() - submitted_ms)
}

#[rustvello::task(module = "waiting_slots")]
async fn waits_for_a_retry() -> RustvelloResult<i64> {
    let client = client();
    let submitted_ms = chrono::Utc::now().timestamp_millis();
    let child = client
        .app
        .submit_call(&FailsOnceTask::new(), FailsOnceParams { submitted_ms })
        .await?;
    child.wait(POLL).await
}

/// No worker of these tests serves this queue, so who waits for it waits for ever.
#[rustvello::task(module = "waiting_slots", queue = "nowhere")]
async fn never_starts() -> u32 {
    0
}

async fn wait_for_ever() -> RustvelloResult<u32> {
    let client = client();
    let child = client.app.submit_call(&NeverStartsTask::new(), ()).await?;
    *client.never_starts.lock().unwrap() = Some(child.invocation_id().clone());
    let result = child.wait(POLL).await;
    client.gave_up.store(true, Ordering::SeqCst);
    result
}

#[rustvello::task(module = "waiting_slots")]
async fn waits_for_ever() -> RustvelloResult<u32> {
    wait_for_ever().await
}

#[rustvello::task(module = "waiting_slots", blocking = true)]
fn waits_for_ever_on_a_thread() -> RustvelloResult<u32> {
    let runtime = client().runtime.clone();
    runtime.block_on(wait_for_ever())
}

#[rustvello::task(
    module = "waiting_slots",
    blocking = true,
    timeout_ms = 200,
    timeout_grace_ms = 50,
    retry_on_timeout = false
)]
fn waits_until_its_timeout() -> RustvelloResult<u32> {
    let runtime = client().runtime.clone();
    runtime.block_on(wait_for_ever())
}

#[rustvello::task(module = "waiting_slots")]
async fn waits_a_moment(n: u32) -> RustvelloResult<u32> {
    let client = client();
    let part = client
        .app
        .submit_call(&PartTask::new(), PartParams { n })
        .await?;
    part.wait_timeout(Duration::from_millis(500), POLL).await
}

// ---------------------------------------------------------------------------
// Bench
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum Store {
    Memory,
    Sqlite,
}

struct Bench {
    client: Arc<Client>,
    app_id: String,
    _dir: tempfile::TempDir,
}

/// A client on fresh backends; workers come with [`Bench::worker`].
async fn bench(store: Store, name: &str) -> Bench {
    let dir = tempfile::tempdir().unwrap();
    let app_id = match store {
        Store::Memory => format!("{name}-memory"),
        Store::Sqlite => format!("{name}-sqlite"),
    };
    let path = dir.path().join("slots.db");
    let builder = Rustvello::builder()
        .app_id(app_id.as_str())
        .auto_discover_tasks();
    let app = match store {
        Store::Memory => builder,
        Store::Sqlite => builder.sqlite(path.to_str().unwrap(), app_id.as_str()),
    };
    let client = Arc::new(Client {
        app: app.build().await.unwrap(),
        runtime: tokio::runtime::Handle::current(),
        open_bodies: AtomicUsize::new(0),
        most_open_bodies: AtomicUsize::new(0),
        parent_started: AtomicBool::new(false),
        go: AtomicBool::new(false),
        gave_up: AtomicBool::new(false),
        never_starts: Mutex::default(),
    });
    CLIENTS
        .lock()
        .unwrap()
        .insert(app_id.clone(), Arc::clone(&client));
    Bench {
        client,
        app_id,
        _dir: dir,
    }
}

impl Drop for Bench {
    fn drop(&mut self) {
        if let Ok(mut clients) = CLIENTS.lock() {
            clients.remove(&self.app_id);
        }
    }
}

/// A runner with its `run()` in the background.
struct Running<R> {
    runner: R,
    run: tokio::task::JoinHandle<RustvelloResult<()>>,
}

impl<R: Runner + Clone + 'static> Running<R> {
    fn start(runner: R) -> Self {
        let run = tokio::spawn({
            let runner = runner.clone();
            async move { runner.run().await }
        });
        Self { runner, run }
    }

    async fn drained(self) {
        in_time("the runner drains", self.run)
            .await
            .unwrap()
            .unwrap();
        assert!(self.runner.active_worker_ids().is_empty());
    }

    async fn stop(self) {
        self.runner.shutdown().await.unwrap();
        self.drained().await;
    }
}

impl Bench {
    fn runner(&self, slots: usize, change: impl FnOnce(&mut AppConfig)) -> PersistentTokioRunner {
        let app = &self.client.app;
        let mut config = app.config.clone();
        change(&mut config);
        PersistentTokioRunner::new(
            self.app_id.clone(),
            config,
            app.broker(),
            app.orchestrator(),
            app.state_backend(),
            Arc::new(app.task_registry().clone()),
            None,
        )
        .with_num_workers(slots)
        .with_idle_sleep(5)
    }

    fn worker(&self, slots: usize) -> Running<PersistentTokioRunner> {
        Running::start(self.runner(slots, |_| {}))
    }

    async fn submit<T: Task>(&self, task: &T, params: T::Params) -> InvocationHandle<T::Result> {
        self.client.app.submit_call(task, params).await.unwrap()
    }

    async fn status(&self, id: &InvocationId) -> InvocationStatus {
        self.client.app.get_status(id).await.unwrap()
    }

    async fn ends(&self, id: &InvocationId) -> InvocationStatus {
        until("the run ends", async || self.status(id).await.is_terminal()).await;
        self.status(id).await
    }

    /// Eight parents at once, each `n` giving `2 * n`.
    async fn eight_parents<T>(&self, task: &T, params: impl Fn(u32) -> T::Params)
    where
        T: Task<Result = u32>,
    {
        let mut parents = Vec::new();
        for n in 0..8 {
            parents.push(self.submit(task, params(n)).await);
        }
        for (n, parent) in (0..).zip(parents) {
            let sum = in_time("a parent ends", parent.wait(POLL)).await;
            assert_eq!(sum.unwrap(), 2 * n);
        }
    }

    /// After a parent ended without its child: nobody waits any more, and its worker
    /// takes new work.
    async fn nothing_is_left(&self) {
        let child = self.client.never_starts.lock().unwrap().clone().unwrap();
        assert_eq!(self.status(&child).await, InvocationStatus::Registered);
        let control = self.client.app.orchestrator();
        until("the waiting record is removed", async || {
            control.get_waiters(&child).await.unwrap().is_empty()
        })
        .await;
        let next = self.submit(&PartTask::new(), PartParams { n: 7 }).await;
        let result = in_time("the worker takes new work", next.wait(POLL)).await;
        assert_eq!(result.unwrap(), 7);
    }
}

async fn in_time<F: Future>(what: &str, future: F) -> F::Output {
    tokio::time::timeout(LIMIT, future)
        .await
        .unwrap_or_else(|_| panic!("too late: {what}"))
}

/// [`until`] without backend calls. Its future is `Send`, so tasks can use it too.
async fn soon(what: &str, holds: impl Fn() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < LIMIT, "too late: {what}");
        tokio::time::sleep(POLL).await;
    }
}

async fn until(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    let start = Instant::now();
    while !holds().await {
        assert!(start.elapsed() < LIMIT, "too late: {what}");
        tokio::time::sleep(POLL).await;
    }
}

macro_rules! both {
    ($($name:ident),+ $(,)?) => {
        mod memory {
            $(#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $name() { super::$name(super::bench(super::Store::Memory, stringify!($name)).await).await; })+
        }
        mod sqlite {
            $(#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $name() { super::$name(super::bench(super::Store::Sqlite, stringify!($name)).await).await; })+
        }
    };
}

both!(
    async_tasks_wait,
    async_tasks_wait_with_a_timeout,
    tasks_on_threads_wait,
    one_task_waits_twice_at_once,
    one_slot_carries_a_deep_chain,
    many_waiting_children_open_one_at_a_time,
    two_workers_wait_for_each_other,
    a_child_that_retries_is_run_again_when_due,
    a_cancelled_parent_leaves_nothing,
    a_parent_past_its_timeout_leaves_nothing,
    a_shutdown_lets_a_waiting_chain_finish,
    a_drain_budget_ends_a_wait_without_end,
    no_slot_is_lent_when_that_is_off,
    lent_workers_are_used_again_and_only_for_tasks_that_wait,
);

// ---------------------------------------------------------------------------
// Ways to wait: 2 slots, 8 parents
// ---------------------------------------------------------------------------

async fn async_tasks_wait(bench: Bench) {
    let worker = bench.worker(2);
    let task = WaitsTask::new();
    bench.eight_parents(&task, |n| WaitsParams { n }).await;
    worker.stop().await;
}

async fn async_tasks_wait_with_a_timeout(bench: Bench) {
    let worker = bench.worker(2);
    let task = WaitsWithTimeoutTask::new();
    bench
        .eight_parents(&task, |n| WaitsWithTimeoutParams { n })
        .await;
    worker.stop().await;
}

async fn tasks_on_threads_wait(bench: Bench) {
    let worker = bench.worker(2);
    let task = WaitsOnAThreadTask::new();
    bench
        .eight_parents(&task, |n| WaitsOnAThreadParams { n })
        .await;
    worker.stop().await;
}

async fn one_task_waits_twice_at_once(bench: Bench) {
    let worker = bench.worker(2);
    let task = WaitsTogetherTask::new();
    bench
        .eight_parents(&task, |n| WaitsTogetherParams { n })
        .await;
    worker.stop().await;
}

#[cfg(feature = "rayon")]
fn rayon_worker(bench: &Bench) -> Running<RayonRunner> {
    let app = &bench.client.app;
    let runner = RayonRunner::new(
        bench.app_id.clone(),
        app.config.clone(),
        app.broker(),
        app.orchestrator(),
        app.state_backend(),
        Arc::new(app.task_registry().clone()),
    );
    Running::start(runner.unwrap().with_num_threads(2).unwrap())
}

#[cfg(feature = "rayon")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rayon_tasks_wait_on_their_threads_and_on_the_runtime() {
    let bench = bench(Store::Memory, "rayon").await;
    let worker = rayon_worker(&bench);
    let on_threads = WaitsOnAThreadTask::new();
    bench
        .eight_parents(&on_threads, |n| WaitsOnAThreadParams { n })
        .await;
    let on_the_runtime = WaitsTask::new();
    bench
        .eight_parents(&on_the_runtime, |n| WaitsParams { n })
        .await;
    soon("the slots are given back", || {
        worker.runner.lent_slots() == 0
    })
    .await;
    worker.stop().await;
}

#[cfg(feature = "rayon")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rayon_shutdown_lets_a_waiting_chain_finish() {
    let bench = bench(Store::Memory, "rayon-shutdown").await;
    let worker = rayon_worker(&bench);
    shutdown_during_a_chain(&bench, worker).await;
}

// ---------------------------------------------------------------------------
// Shapes
// ---------------------------------------------------------------------------

async fn one_slot_carries_a_deep_chain(bench: Bench) {
    let worker = bench.worker(1);
    let top = bench
        .submit(&DeepTask::new(), DeepParams { depth: 4 })
        .await;
    let depth = in_time("the chain ends", top.wait(POLL)).await;
    assert_eq!(depth.unwrap(), 4);
    worker.stop().await;
}

/// The own children come first and one after the other, so the bodies open at once
/// are one chain: the parent, a child and its child.
async fn many_waiting_children_open_one_at_a_time(bench: Bench) {
    let worker = bench.worker(1);
    let top = bench
        .submit(&WideTask::new(), WideParams { children: 15 })
        .await;
    let sum = in_time("the parent ends", top.wait(POLL)).await;
    assert_eq!(sum.unwrap(), 15);
    let most = bench.client.most_open_bodies.load(Ordering::SeqCst);
    assert_eq!(most, 3, "bodies open at once");
    worker.stop().await;
}

/// Each worker is full with parents whose children only the other one may run.
async fn two_workers_wait_for_each_other(bench: Bench) {
    let mut parents = Vec::new();
    for n in 0..4 {
        let left = LeftWaitsForRightParams { n };
        parents.push(bench.submit(&LeftWaitsForRightTask::new(), left).await);
        let right = RightWaitsForLeftParams { n };
        parents.push(bench.submit(&RightWaitsForLeftTask::new(), right).await);
    }
    let workers = ["left", "right"].map(|queue| {
        Running::start(bench.runner(1, |config| {
            config.runner_queues = vec![queue.to_owned()];
        }))
    });
    for (index, parent) in parents.iter().enumerate() {
        let result = in_time("a parent ends", parent.wait(POLL)).await;
        assert_eq!(result.unwrap() as usize, index / 2);
    }
    for worker in workers {
        worker.stop().await;
    }
}

async fn a_child_that_retries_is_run_again_when_due(bench: Bench) {
    let worker = bench.worker(1);
    let parent = bench.submit(&WaitsForARetryTask::new(), ()).await;
    let took = in_time("the parent ends", parent.wait(POLL)).await.unwrap();
    assert!(
        took >= RETRY_DELAY.as_millis() as i64,
        "retried after {took} ms"
    );
    worker.stop().await;
}

// ---------------------------------------------------------------------------
// Ends
// ---------------------------------------------------------------------------

async fn a_cancelled_parent_leaves_nothing(bench: Bench) {
    let worker = bench.worker(1);
    let parent = bench.submit(&WaitsForEverTask::new(), ()).await;
    let parent = parent.invocation_id();
    soon("a slot is lent", || worker.runner.lent_slots() == 1).await;
    bench.client.app.cancel(parent).await.unwrap();
    assert_eq!(bench.ends(parent).await, InvocationStatus::Cancelled);
    bench.nothing_is_left().await;
    worker.stop().await;
}

async fn a_parent_past_its_timeout_leaves_nothing(bench: Bench) {
    let worker = bench.worker(1);
    let parent = bench.submit(&WaitsUntilItsTimeoutTask::new(), ()).await;
    let parent = parent.invocation_id();
    assert_eq!(bench.ends(parent).await, InvocationStatus::Failed);
    // Its thread cannot be stopped from outside; it sees that nobody needs it.
    soon("the abandoned body gives up", || {
        bench.client.gave_up.load(Ordering::SeqCst)
    })
    .await;
    bench.nothing_is_left().await;
    worker.stop().await;
}

/// The children are submitted after the shutdown, and one of them waits as well.
async fn shutdown_during_a_chain<R: Runner + Clone + 'static>(bench: &Bench, worker: Running<R>) {
    let params = DeepOnCommandParams { depth: 2 };
    let parent = bench.submit(&DeepOnCommandTask::new(), params).await;
    let client = &bench.client;
    soon("the parent runs", || {
        client.parent_started.load(Ordering::SeqCst)
    })
    .await;
    worker.runner.shutdown().await.unwrap();
    client.go.store(true, Ordering::SeqCst);
    worker.drained().await;
    assert_eq!(parent.result().await.unwrap(), 2);
}

async fn a_shutdown_lets_a_waiting_chain_finish(bench: Bench) {
    let worker = bench.worker(1);
    shutdown_during_a_chain(&bench, worker).await;
}

async fn a_drain_budget_ends_a_wait_without_end(bench: Bench) {
    let runner = bench.runner(1, |_| {});
    let parent = bench.submit(&WaitsForEverOnAThreadTask::new(), ()).await;
    let lent = {
        let runner = runner.clone();
        async move { soon("a slot is lent", || runner.lent_slots() == 1).await }
    };
    let budget = Duration::from_millis(200);
    let run = runner.clone().with_bounded_shutdown(lent, budget);
    let outcome = in_time("the budget ends the drain", run).await.unwrap();
    assert_eq!(outcome, ShutdownOutcome::DeadlineElapsed);
    soon("the body on its thread gives up", || {
        bench.client.gave_up.load(Ordering::SeqCst)
    })
    .await;
    soon("nothing beats any more", || {
        runner.active_worker_ids().is_empty() && runner.lent_slots() == 0
    })
    .await;
    // Left for recovery, like any run of a worker that is gone.
    let status = bench.status(parent.invocation_id()).await;
    assert_eq!(status, InvocationStatus::Running);
}

// ---------------------------------------------------------------------------
// Limits and cost
// ---------------------------------------------------------------------------

async fn no_slot_is_lent_when_that_is_off(bench: Bench) {
    let worker = Running::start(bench.runner(1, |config| config.max_lent_slots = Some(0)));
    let params = WaitsAMomentParams { n: 1 };
    let parent = bench.submit(&WaitsAMomentTask::new(), params).await;
    let parent = parent.invocation_id();
    assert_eq!(bench.ends(parent).await, InvocationStatus::Failed);
    worker.stop().await;
}

async fn lent_workers_are_used_again_and_only_for_tasks_that_wait(bench: Bench) {
    let worker = bench.worker(1);
    let state = bench.client.app.state_backend();
    let runner_id = worker.runner.runner_id().to_string();
    let lent_workers = async || {
        let workers = state.get_runner_contexts_by_parent(&runner_id).await;
        let workers = workers.unwrap();
        workers
            .iter()
            .filter(|worker| worker.runner_cls == "LentWorker")
            .count()
    };
    for n in 0..3 {
        let part = bench.submit(&PartTask::new(), PartParams { n }).await;
        in_time("a part ends", part.wait(POLL)).await.unwrap();
    }
    assert_eq!(lent_workers().await, 0);
    for n in 0..5 {
        let parent = bench.submit(&WaitsTask::new(), WaitsParams { n }).await;
        in_time("a parent ends", parent.wait(POLL)).await.unwrap();
    }
    assert_eq!(lent_workers().await, 1);
    worker.stop().await;
}
