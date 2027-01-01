//! Retry backoff, execution deadlines and user cancellation (in-memory backends;
//! the native async abort tests also run on SQLite).
//!
//! The durable (process-kill) variant of the backoff test lives in
//! `tests/kills/durable_retry_kill.rs`.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_core::task::TaskFn;
use rustvello_test_suite::whole::WholeState;

use crate::{until, LIMIT};

const TASK: (&str, &str) = ("m2", "task");

fn task_id() -> TaskId {
    TaskId::new(TASK.0, TASK.1)
}

/// A worker app and a client app sharing the same in-memory backends.
fn apps(config: TaskConfig, body: TaskFn) -> (RustvelloApp, RustvelloApp) {
    let mut app_config = AppConfig::new("m2-app");
    app_config.cancellation_check_interval_seconds = 0.05;
    let mut worker = RustvelloApp::new(app_config.clone());
    worker
        .register_task(task_id(), config.clone(), body)
        .unwrap();
    let mut client = RustvelloApp::with_backends(
        app_config,
        worker.broker(),
        worker.orchestrator(),
        worker.state_backend(),
        std::sync::Arc::clone(worker.payloads()),
    );
    client
        .register_task(task_id(), config, Arc::new(|_| Ok("null".into())))
        .unwrap();
    (worker, client)
}

fn fail_first(calls: &Arc<AtomicUsize>) -> TaskFn {
    let calls = Arc::clone(calls);
    Arc::new(move |_| {
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(RustvelloError::TaskExecution {
                error_type: "Flaky".into(),
                message: "first attempt fails".into(),
                traceback: None,
                error_types: Vec::new(),
            })
        } else {
            Ok("\"done\"".into())
        }
    })
}

/// A blocking body that returns only when the test lets it, so a run that ends before is
/// one whose worker did not wait for the body.
#[derive(Default)]
struct Held {
    /// The invocation id that each started body has seen.
    started: Mutex<Vec<String>>,
    returned: AtomicUsize,
    go: AtomicBool,
}

impl Held {
    fn body(self: &Arc<Self>) -> TaskFn {
        let held = Arc::clone(self);
        Arc::new(move |_| {
            let id = get_invocation_context().unwrap().invocation_id.to_string();
            held.started.lock().unwrap().push(id);
            let start = Instant::now();
            while !held.go.load(Ordering::SeqCst) && start.elapsed() < LIMIT {
                std::thread::sleep(Duration::from_millis(1));
            }
            held.returned.fetch_add(1, Ordering::SeqCst);
            Ok("\"late\"".into())
        })
    }

    /// So many bodies have started, all of `run`, and none has returned.
    fn assert_open(&self, run: &InvocationId, bodies: usize) {
        assert_eq!(*self.started.lock().unwrap(), vec![run.to_string(); bodies]);
        assert_eq!(self.returned.load(Ordering::SeqCst), 0);
    }

    /// The abandoned bodies return now; then there was time to use their result.
    async fn release(&self) {
        self.go.store(true, Ordering::SeqCst);
        let bodies = self.started.lock().unwrap().len();
        until("the bodies return", || async {
            self.returned.load(Ordering::SeqCst) == bodies
        })
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Lets the bodies go when a test fails: the runtime waits for them at its end.
struct LetGo(Arc<Held>);

impl Drop for LetGo {
    fn drop(&mut self) {
        self.0.go.store(true, Ordering::SeqCst);
    }
}

fn held() -> (Arc<Held>, LetGo) {
    let held = Arc::<Held>::default();
    (Arc::clone(&held), LetGo(held))
}

async fn status(app: &RustvelloApp, id: &InvocationId) -> InvocationStatus {
    app.get_status(id).await.unwrap()
}

// The clock stands still but for the sleeps of the test.
#[tokio::test(start_paused = true)]
async fn retry_waits_for_its_backoff_delay_then_runs_once() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut config = TaskConfig::default();
    config.max_retries = 3;
    config.retry_delay_ms = 400;
    config.retry_jitter = RetryJitter::None;
    let (worker, client) = apps(config, fail_first(&calls));
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    let runner = worker.into_runner();

    assert!(runner.run_one().await.unwrap());
    assert_eq!(status(&client, &id).await, InvocationStatus::Retry);
    // Not due yet: nothing to run, and the broker does not count it.
    for wait in [0, 390] {
        tokio::time::sleep(Duration::from_millis(wait)).await;
        assert!(!runner.run_one().await.unwrap());
        assert_eq!(client.broker().count_invocations(None).await.unwrap(), 0);
    }

    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(runner.run_one().await.unwrap(), "the retry is due");
    assert_eq!(status(&client, &id).await, InvocationStatus::Success);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(!runner.run_one().await.unwrap());
}

#[tokio::test]
async fn zero_delay_keeps_immediate_retries() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut config = TaskConfig::default();
    config.max_retries = 1;
    let (worker, client) = apps(config, fail_first(&calls));
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    let runner = worker.into_runner();
    assert!(runner.run_one().await.unwrap());
    assert!(runner.run_one().await.unwrap());
    assert_eq!(status(&client, &id).await, InvocationStatus::Success);
}

#[tokio::test]
async fn blocking_task_past_its_deadline_fails_with_timeout_error() {
    let (held, _let_go) = held();
    let mut config = TaskConfig::default();
    config.blocking = true;
    config.timeout_ms = Some(150);
    config.timeout_grace_ms = 50;
    let (worker, client) = apps(config, held.body());
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    let runner = worker.into_runner();
    assert!(runner.run_one().await.unwrap());
    held.assert_open(&id, 1);
    assert_eq!(status(&client, &id).await, InvocationStatus::Failed);
    let error = client
        .state_backend()
        .get_error(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(error.error_type, TASK_TIMEOUT_ERROR);
    // The abandoned body finishes later; its result is discarded.
    held.release().await;
    assert_eq!(status(&client, &id).await, InvocationStatus::Failed);
    assert_eq!(client.get_result(&id).await.unwrap(), None);
}

/// The idempotency guide's claim: a timed-out synchronous body keeps running after
/// the deadline, so the retry can run beside it, and both see the same invocation id
/// (the key to make their side effects idempotent). Without `retry_on_timeout` the
/// first attempt is the last.
#[tokio::test]
async fn abandoned_blocking_body_overlaps_its_retry_with_the_same_invocation_id() {
    for (retry_on_timeout, bodies) in [(true, 2), (false, 1)] {
        let (held, _let_go) = held();
        let mut config = TaskConfig::default();
        config.blocking = true;
        config.max_retries = 1;
        config.timeout_ms = Some(150);
        config.timeout_grace_ms = 0;
        config.retry_on_timeout = retry_on_timeout;
        let (worker, client) = apps(config, held.body());
        let id = client
            .submit(&task_id(), SerializedArguments::new())
            .await
            .unwrap();
        let runner = worker.into_runner();
        while runner.run_one().await.unwrap() {}
        held.assert_open(&id, bodies);
        held.release().await;
        assert_eq!(status(&client, &id).await, InvocationStatus::Failed);
        assert_eq!(client.get_result(&id).await.unwrap(), None);
    }
}

#[tokio::test]
async fn inline_sync_task_result_past_deadline_is_discarded() {
    // Non-blocking sync bodies cannot be preempted; the deadline and grace
    // are checked when they return.
    let mut config = TaskConfig::default();
    config.timeout_ms = Some(20);
    config.timeout_grace_ms = 0;
    let body: TaskFn = Arc::new(|_| {
        std::thread::sleep(Duration::from_millis(60));
        Ok("\"late\"".into())
    });
    let (worker, client) = apps(config, body);
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    assert!(worker.into_runner().run_one().await.unwrap());
    assert_eq!(status(&client, &id).await, InvocationStatus::Failed);
    assert_eq!(client.get_result(&id).await.unwrap(), None);
}

#[tokio::test]
async fn cancelled_queued_invocation_never_runs() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (worker, client) = apps(TaskConfig::default(), fail_first(&calls));
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    assert_eq!(client.cancel(&id).await.unwrap(), CancelOutcome::Cancelled);
    assert_eq!(
        client.cancel(&id).await.unwrap(),
        CancelOutcome::AlreadyFinal(InvocationStatus::Cancelled)
    );
    let runner = worker.into_runner();
    while runner.run_one().await.unwrap() {}
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(status(&client, &id).await, InvocationStatus::Cancelled);
    let history = client.state_backend().get_history(&id).await.unwrap();
    assert_eq!(
        history.last().unwrap().status_record.status,
        InvocationStatus::Cancelled
    );
}

#[tokio::test(start_paused = true)]
async fn cancel_during_backoff_prevents_the_retry() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut config = TaskConfig::default();
    config.max_retries = 2;
    config.retry_delay_ms = 200;
    config.retry_jitter = RetryJitter::None;
    let (worker, client) = apps(config, fail_first(&calls));
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    let runner = worker.into_runner();
    assert!(runner.run_one().await.unwrap());
    assert_eq!(status(&client, &id).await, InvocationStatus::Retry);
    assert_eq!(client.cancel(&id).await.unwrap(), CancelOutcome::Cancelled);
    tokio::time::sleep(Duration::from_millis(300)).await;
    while runner.run_one().await.unwrap() {}
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(status(&client, &id).await, InvocationStatus::Cancelled);
}

#[tokio::test]
async fn cancelling_a_running_invocation_abandons_the_attempt_and_discards_its_result() {
    let (held, _let_go) = held();
    let mut config = TaskConfig::default();
    config.blocking = true;
    let (worker, client) = apps(config, held.body());
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    let runner = worker.into_runner();
    let running = tokio::spawn(async move { runner.run_one().await });
    until("the body starts", || async {
        !held.started.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(status(&client, &id).await, InvocationStatus::Running);
    assert_eq!(client.cancel(&id).await.unwrap(), CancelOutcome::Cancelled);
    assert!(running.await.unwrap().unwrap());
    held.assert_open(&id, 1);
    held.release().await;
    assert_eq!(status(&client, &id).await, InvocationStatus::Cancelled);
    assert_eq!(client.get_result(&id).await.unwrap(), None);
}

#[tokio::test]
async fn cancel_of_finished_invocation_changes_nothing() {
    let (worker, client) = apps(TaskConfig::default(), Arc::new(|_| Ok("1".into())));
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    assert!(worker.into_runner().run_one().await.unwrap());
    assert_eq!(
        client.cancel(&id).await.unwrap(),
        CancelOutcome::AlreadyFinal(InvocationStatus::Success)
    );
    assert_eq!(client.get_result(&id).await.unwrap().as_deref(), Some("1"));
}

// ---------------------------------------------------------------------------
// Native async bodies: a deadline or a cancel aborts the body itself
// ---------------------------------------------------------------------------

/// Counts how many body futures were dropped (aborted or finished).
struct CountOnDrop(&'static AtomicUsize);

impl Drop for CountOnDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Probes of one async ticker task: starts, dropped bodies, bodies that came to their
/// end and side effects.
struct Probes {
    starts: AtomicUsize,
    drops: AtomicUsize,
    ends: AtomicUsize,
    ticks: AtomicUsize,
}

impl Probes {
    const fn new() -> Self {
        Self {
            starts: AtomicUsize::new(0),
            drops: AtomicUsize::new(0),
            ends: AtomicUsize::new(0),
            ticks: AtomicUsize::new(0),
        }
    }

    /// Keep producing a side effect every 10 ms until [`LIMIT`] unless aborted.
    async fn tick_forever(&'static self) -> u32 {
        self.starts.fetch_add(1, Ordering::SeqCst);
        let _guard = CountOnDrop(&self.drops);
        let start = Instant::now();
        while start.elapsed() < LIMIT {
            self.ticks.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.ends.fetch_add(1, Ordering::SeqCst);
        0
    }

    /// Wait until `drops` reaches `expected`, then check no body still ticks, and that
    /// the worker waited for none of them to end.
    async fn assert_aborted(&self, expected: usize) {
        until("the async bodies are aborted", || async {
            self.drops.load(Ordering::SeqCst) >= expected
        })
        .await;
        assert_eq!(self.drops.load(Ordering::SeqCst), expected);
        assert_eq!(self.ends.load(Ordering::SeqCst), 0, "a body ran to its end");
        let ticks = self.ticks.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            self.ticks.load(Ordering::SeqCst),
            ticks,
            "an abandoned async body kept producing side effects"
        );
    }
}

static MEM_TIMEOUT: Probes = Probes::new();
static MEM_CANCEL: Probes = Probes::new();
#[cfg(feature = "sqlite")]
static SQLITE_TIMEOUT: Probes = Probes::new();
#[cfg(feature = "sqlite")]
static SQLITE_CANCEL: Probes = Probes::new();

#[rustvello::task(
    module = "m2_async",
    timeout_ms = 100,
    max_retries = 1,
    timeout_grace_ms = 0
)]
async fn mem_timeout_ticker() -> u32 {
    MEM_TIMEOUT.tick_forever().await
}

#[rustvello::task(module = "m2_async")]
async fn mem_cancel_ticker() -> u32 {
    MEM_CANCEL.tick_forever().await
}

#[cfg(feature = "sqlite")]
#[rustvello::task(
    module = "m2_async",
    timeout_ms = 100,
    max_retries = 1,
    timeout_grace_ms = 0
)]
async fn sqlite_timeout_ticker() -> u32 {
    SQLITE_TIMEOUT.tick_forever().await
}

// ---------------------------------------------------------------------------
// Deadline first, then grace: a body that cleans up and returns keeps its result
// ---------------------------------------------------------------------------

static GRACE_CLEANUPS: AtomicUsize = AtomicUsize::new(0);

/// Waits for its deadline, cleans up and returns within the grace period.
#[rustvello::task(module = "m2_async", timeout_ms = 50, timeout_grace_ms = 30_000)]
async fn cleans_up_at_deadline() -> String {
    let signal = current_attempt_signal().expect("runner attempt signal");
    assert!(signal.deadline().is_some());
    tokio::select! {
        () = signal.deadline_reached() => {
            GRACE_CLEANUPS.fetch_add(1, Ordering::SeqCst);
            "cleaned up".to_owned()
        }
        () = tokio::time::sleep(LIMIT) => "late".to_owned(),
    }
}

#[tokio::test]
async fn async_body_that_returns_within_the_grace_succeeds() {
    let (worker, client) = typed_mem_apps(CleansUpAtDeadlineTask::new);
    let id = client
        .submit_call(&CleansUpAtDeadlineTask::new(), ())
        .await
        .unwrap()
        .invocation_id()
        .clone();
    let started = Instant::now();
    assert!(worker.into_runner().run_one().await.unwrap());
    // The rest of the grace is not waited for.
    assert!(started.elapsed() < Duration::from_secs(30));
    assert_eq!(status(&client, &id).await, InvocationStatus::Success);
    assert_eq!(
        client.get_result(&id).await.unwrap().as_deref(),
        Some("\"cleaned up\"")
    );
    assert_eq!(GRACE_CLEANUPS.load(Ordering::SeqCst), 1);
}

/// A blocking body that polls `is_past_deadline()` stops and returns within
/// the grace: its result is kept.
#[tokio::test]
async fn blocking_body_that_stops_at_its_deadline_keeps_its_result() {
    let mut config = TaskConfig::default();
    config.blocking = true;
    config.timeout_ms = Some(50);
    config.timeout_grace_ms = 30_000;
    let body: TaskFn = Arc::new(|_| {
        let signal = current_attempt_signal().expect("runner attempt signal");
        let started = Instant::now();
        while !signal.is_past_deadline() {
            assert!(started.elapsed() < LIMIT);
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok("\"partial\"".into())
    });
    let (worker, client) = apps(config, body);
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    assert!(worker.into_runner().run_one().await.unwrap());
    assert_eq!(status(&client, &id).await, InvocationStatus::Success);
    assert_eq!(
        client.get_result(&id).await.unwrap().as_deref(),
        Some("\"partial\"")
    );
}

/// A body that raises `TaskTimeoutError` after the deadline fails with it, and
/// `retry_on_timeout = false` makes that final.
#[tokio::test]
async fn body_raising_the_timeout_follows_retry_on_timeout() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut config = TaskConfig::default();
    config.blocking = true;
    config.max_retries = 2;
    config.timeout_ms = Some(30);
    config.timeout_grace_ms = 30_000;
    config.retry_on_timeout = false;
    let body: TaskFn = Arc::new({
        let calls = Arc::clone(&calls);
        move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            let signal = current_attempt_signal().expect("runner attempt signal");
            while !signal.is_timed_out() {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(RustvelloError::TaskExecution {
                error_type: TASK_TIMEOUT_ERROR.into(),
                message: "stopped at the deadline".into(),
                traceback: None,
                error_types: vec![TASK_TIMEOUT_ERROR.into()],
            })
        }
    });
    let (worker, client) = apps(config, body);
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    let runner = worker.into_runner();
    while runner.run_one().await.unwrap() {}
    assert_eq!(status(&client, &id).await, InvocationStatus::Failed);
    assert_eq!(calls.load(Ordering::SeqCst), 1, "no retry after a timeout");
    let error = client
        .state_backend()
        .get_error(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(error.error_type, TASK_TIMEOUT_ERROR);
    assert_eq!(error.message, "stopped at the deadline");
}

#[cfg(feature = "sqlite")]
#[rustvello::task(module = "m2_async")]
async fn sqlite_cancel_ticker() -> u32 {
    SQLITE_CANCEL.tick_forever().await
}

/// A worker app and a client app sharing in-memory backends, both with `make()`.
fn typed_mem_apps<T: Task>(make: fn() -> T) -> (RustvelloApp, RustvelloApp) {
    let mut app_config = AppConfig::new("m2-async-app");
    app_config.cancellation_check_interval_seconds = 0.05;
    let mut worker = RustvelloApp::new(app_config.clone());
    worker.register(make()).unwrap();
    let mut client = RustvelloApp::with_backends(
        app_config,
        worker.broker(),
        worker.orchestrator(),
        worker.state_backend(),
        std::sync::Arc::clone(worker.payloads()),
    );
    client.register(make()).unwrap();
    (worker, client)
}

/// A worker app and a client app on one SQLite database, both with `make()`.
#[cfg(feature = "sqlite")]
async fn typed_sqlite_apps<T: Task>(
    make: fn() -> T,
    dir: &tempfile::TempDir,
) -> (RustvelloApp, RustvelloApp) {
    let path = dir.path().join("m2-async.db");
    let path = path.to_str().unwrap();
    let mut apps = Vec::new();
    for _ in 0..2 {
        let mut app = Rustvello::builder()
            .app_id("m2-async-sqlite")
            .sqlite(path, "m2-async-sqlite")
            .build()
            .await
            .unwrap();
        app.config.cancellation_check_interval_seconds = 0.05;
        app.register(make()).unwrap();
        apps.push(app);
    }
    let client = apps.pop().unwrap();
    (apps.pop().unwrap(), client)
}

/// A timed-out async attempt fails with `TaskTimeoutError`, its body is
/// aborted (no side effect after the deadline), and the retry policy applies:
/// the retry times out and is aborted too.
async fn async_timeout_aborts_body_and_retries<T>(
    worker: RustvelloApp,
    client: RustvelloApp,
    task: T,
    probes: &'static Probes,
) where
    T: Task<Params = ()>,
{
    let id = client
        .submit_call(&task, ())
        .await
        .unwrap()
        .invocation_id()
        .clone();
    let runner = worker.into_runner();
    while runner.run_one().await.unwrap() {}
    assert_eq!(status(&client, &id).await, InvocationStatus::Failed);
    let error = client
        .state_backend()
        .get_error(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(error.error_type, TASK_TIMEOUT_ERROR);
    assert_eq!(probes.starts.load(Ordering::SeqCst), 2, "one retry");
    probes.assert_aborted(2).await;
    assert_eq!(client.get_result(&id).await.unwrap(), None);
}

/// Cancelling a running async invocation aborts its body at the next await.
async fn async_cancel_aborts_running_body<T>(
    worker: RustvelloApp,
    client: RustvelloApp,
    task: T,
    probes: &'static Probes,
) where
    T: Task<Params = ()>,
{
    let id = client
        .submit_call(&task, ())
        .await
        .unwrap()
        .invocation_id()
        .clone();
    let runner = Arc::new(worker.into_runner());
    let running = tokio::spawn({
        let runner = Arc::clone(&runner);
        async move { runner.run_one().await }
    });
    until("the body ticks", || async {
        probes.ticks.load(Ordering::SeqCst) >= 3
    })
    .await;
    assert_eq!(status(&client, &id).await, InvocationStatus::Running);
    assert_eq!(client.cancel(&id).await.unwrap(), CancelOutcome::Cancelled);
    assert!(running.await.unwrap().unwrap());
    probes.assert_aborted(1).await;
    assert_eq!(status(&client, &id).await, InvocationStatus::Cancelled);
    assert_eq!(client.get_result(&id).await.unwrap(), None);
    assert_eq!(probes.starts.load(Ordering::SeqCst), 1);
    assert!(!runner.run_one().await.unwrap());
}

#[tokio::test]
async fn async_body_past_its_deadline_is_aborted_and_retried() {
    let (worker, client) = typed_mem_apps(MemTimeoutTickerTask::new);
    let task = MemTimeoutTickerTask::new();
    async_timeout_aborts_body_and_retries(worker, client, task, &MEM_TIMEOUT).await;
}

#[tokio::test]
async fn cancelling_a_running_async_invocation_aborts_its_body() {
    let (worker, client) = typed_mem_apps(MemCancelTickerTask::new);
    let task = MemCancelTickerTask::new();
    async_cancel_aborts_running_body(worker, client, task, &MEM_CANCEL).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_async_body_past_its_deadline_is_aborted_and_retried() {
    let dir = tempfile::tempdir().unwrap();
    let (worker, client) = typed_sqlite_apps(SqliteTimeoutTickerTask::new, &dir).await;
    let task = SqliteTimeoutTickerTask::new();
    async_timeout_aborts_body_and_retries(worker, client, task, &SQLITE_TIMEOUT).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_cancelling_a_running_async_invocation_aborts_its_body() {
    let dir = tempfile::tempdir().unwrap();
    let (worker, client) = typed_sqlite_apps(SqliteCancelTickerTask::new, &dir).await;
    let task = SqliteCancelTickerTask::new();
    async_cancel_aborts_running_body(worker, client, task, &SQLITE_CANCEL).await;
}

/// A blocking sync body cannot be preempted, but it can watch the attempt
/// signal and stop by itself once the runner abandons the attempt.
#[tokio::test]
async fn blocking_body_can_stop_cooperatively_on_its_attempt_signal() {
    let stopped = Arc::new(AtomicUsize::new(0));
    let mut config = TaskConfig::default();
    config.blocking = true;
    config.timeout_ms = Some(100);
    config.timeout_grace_ms = 0;
    let body: TaskFn = Arc::new({
        let stopped = Arc::clone(&stopped);
        move |_| {
            let signal = current_attempt_signal().expect("runner attempt signal");
            let started = Instant::now();
            while !signal.is_abandoned() {
                assert!(started.elapsed() < LIMIT);
                std::thread::sleep(Duration::from_millis(5));
            }
            stopped.fetch_add(1, Ordering::SeqCst);
            Ok("\"stopped\"".into())
        }
    });
    let (worker, client) = apps(config, body);
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    assert!(worker.into_runner().run_one().await.unwrap());
    until("the body sees the abandon signal", || async {
        stopped.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(status(&client, &id).await, InvocationStatus::Failed);
    assert_eq!(client.get_result(&id).await.unwrap(), None);
}
