//! Durable sleep and signals: a waiting workflow holds no worker, uses up no
//! retry, and goes on once. Every case runs in memory (separate writes, the path
//! of every backend without a suspend transaction) and on SQLite.
#![cfg(feature = "sqlite")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_core::history_note::HistoryNote;
use rustvello_core::suspension::{get_waiting, SignalOutcome, WaitKind, Waiting};
use rustvello_proto::call::SerializedArguments;
use rustvello_test_suite::whole::WholeState;

const DEADLINE: Duration = Duration::from_secs(60);
const NAP: Duration = Duration::from_millis(150);
const LONG: Duration = Duration::from_secs(3600);

/// One worker slot, driven by hand, and a client of the same store.
struct Bench {
    client: RustvelloApp,
    runner: TaskRunner,
    _dir: tempfile::TempDir,
}

impl Bench {
    /// Run whatever is due; `false` when nothing was.
    async fn work(&self) -> bool {
        self.runner.run_one().await.unwrap()
    }

    async fn drain(&self) {
        while self.work().await {}
    }

    async fn status(&self, id: &InvocationId) -> InvocationStatus {
        self.client.get_status(id).await.unwrap()
    }

    async fn waiting(&self, id: &InvocationId) -> Option<Waiting> {
        let status = self.status(id).await;
        let state = self.client.state_backend();
        get_waiting(state.as_ref(), id, status).await.unwrap()
    }

    async fn finish(&self, id: &InvocationId) -> String {
        let start = Instant::now();
        while !self.status(id).await.is_terminal() {
            assert!(start.elapsed() < DEADLINE, "{id} did not finish");
            if !self.work().await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        let state = self.client.state_backend();
        match state.get_result(id).await.unwrap() {
            Some(result) => result.as_inline().unwrap().to_owned(),
            None => format!("{:?}", state.get_error(id).await.unwrap()),
        }
    }

    async fn retry_entries(&self, id: &InvocationId) -> usize {
        let state = self.client.state_backend();
        let history = state.get_history(id).await.unwrap();
        history
            .iter()
            .filter(|entry| entry.status_record.status == InvocationStatus::Retry)
            .count()
    }

    async fn notes(&self, id: &InvocationId) -> Vec<HistoryNote> {
        let state = self.client.state_backend();
        let history = state.get_history(id).await.unwrap();
        history
            .iter()
            .filter_map(|entry| HistoryNote::parse(entry.message.as_deref()?))
            .collect()
    }

    async fn submit<T: Task>(&self, task: &T, params: T::Params) -> InvocationId {
        let handle = self.client.submit_call(task, params).await.unwrap();
        handle.invocation_id().clone()
    }
}

#[derive(Clone, Copy)]
enum Store {
    Memory,
    Sqlite,
}

async fn bench(store: Store, name: &str) -> Bench {
    // In memory where the system has such a directory: the sleepers make a thousand
    // commits, and a disk may need 10 ms for each.
    let dir = tempfile::tempdir_in("/dev/shm")
        .or_else(|_| tempfile::tempdir())
        .unwrap();
    let path = dir.path().join("waits.db");
    let builder = Rustvello::builder().app_id(name).auto_discover_tasks();
    let app = match store {
        Store::Memory => builder,
        Store::Sqlite => builder.sqlite(path.to_str().unwrap(), name),
    };
    let app = app.build().await.unwrap();
    // The runner takes the app, so the client is a second one on its backends.
    let mut client = RustvelloApp::with_backends(
        app.config.clone(),
        app.broker(),
        app.orchestrator(),
        app.state_backend(),
        Arc::clone(app.payloads()),
    );
    for entry in rustvello::__private::inventory::iter::<rustvello::app::TaskEntry> {
        (entry.register_fn)(client.task_registry_mut()).unwrap();
    }
    Bench {
        client,
        runner: app.into_runner().with_num_workers(1),
        _dir: dir,
    }
}

macro_rules! both {
    ($($name:ident),+ $(,)?) => {
        mod memory {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $name() { super::$name(super::bench(super::Store::Memory, concat!("w-", stringify!($name))).await).await; })+
        }
        mod sqlite {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $name() { super::$name(super::bench(super::Store::Sqlite, concat!("w-", stringify!($name))).await).await; })+
        }
    };
}

both!(
    three_sleeps_use_no_retry,
    a_signal_after_the_wait_wakes_the_workflow,
    a_signal_before_the_wait_is_kept,
    a_timeout_is_remembered,
    another_signal_does_not_wake,
    a_swallowed_wait_still_waits,
    a_wait_beside_a_step_is_refused,
    a_failure_after_a_sleep_is_an_ordinary_retry,
    the_history_says_why,
    a_waking_workflow_is_never_skipped,
    a_sleeping_workflow_can_be_cancelled,
    signals_that_cannot_be_received,
);

#[rustvello::workflow]
async fn naps() -> RustvelloResult<Vec<u32>> {
    let root = WorkflowRoot::current()?;
    let mut attempts = Vec::new();
    for name in ["one", "two", "three"] {
        // Saved with the attempt that ran it; a repeat would change it.
        let retries = get_invocation_context().unwrap().num_retries;
        attempts.push(
            root.step_async(name, |_| async move { Ok(retries) })
                .await?,
        );
        root.sleep_async(name, NAP).await?;
    }
    Ok(attempts)
}

async fn three_sleeps_use_no_retry(bench: Bench) {
    let start = Instant::now();
    let id = bench.submit(&NapsTask::new(), ()).await;
    assert!(bench.work().await);
    assert_eq!(bench.status(&id).await, InvocationStatus::Retry);
    let waiting = bench.waiting(&id).await.expect("sleeping");
    assert_eq!(
        (waiting.kind, waiting.name.as_str()),
        (WaitKind::Sleep, "one")
    );
    assert!(waiting.until.is_some());

    assert_eq!(bench.finish(&id).await, "[0,0,0]");
    assert!(start.elapsed() >= NAP * 3, "woke early");
    assert_eq!(bench.waiting(&id).await, None);
    assert!(bench.retry_entries(&id).await >= 3);
}

#[rustvello::workflow]
async fn approval(timeout_ms: Option<u64>) -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let timeout = timeout_ms.map(Duration::from_millis);
    let first: Option<String> = root.wait_signal_async("approve", timeout).await?;
    // The body runs again here; the answer above must not change.
    root.sleep_async("pause", NAP).await?;
    Ok(first.unwrap_or_else(|| "nobody".to_owned()))
}

async fn a_signal_after_the_wait_wakes_the_workflow(bench: Bench) {
    let id = bench
        .submit(&ApprovalTask::new(), ApprovalParams { timeout_ms: None })
        .await;
    bench.drain().await;
    let waiting = bench.waiting(&id).await.expect("waiting");
    assert_eq!(waiting.kind, WaitKind::Signal);
    assert_eq!(waiting.until, None);
    assert!(!bench.work().await, "a waiting workflow holds the worker");

    let send = async |who: &str| bench.client.send_signal(&id, "approve", who).await.unwrap();
    assert_eq!(send("ana").await, SignalOutcome::Accepted);
    assert_eq!(send("bob").await, SignalOutcome::AlreadySent);
    assert_eq!(bench.finish(&id).await, "\"ana\"");
    assert_eq!(send("eve").await, SignalOutcome::Finished);
}

async fn a_signal_before_the_wait_is_kept(bench: Bench) {
    let id = bench
        .submit(&ApprovalTask::new(), ApprovalParams { timeout_ms: None })
        .await;
    let sent = bench.client.send_signal(&id, "approve", "early").await;
    assert_eq!(sent.unwrap(), SignalOutcome::Accepted);
    assert_eq!(bench.finish(&id).await, "\"early\"");
}

async fn a_timeout_is_remembered(bench: Bench) {
    let params = ApprovalParams {
        timeout_ms: Some(100),
    };
    let id = bench.submit(&ApprovalTask::new(), params).await;
    let start = Instant::now();
    loop {
        assert!(start.elapsed() < DEADLINE);
        bench.work().await;
        let waiting = bench.waiting(&id).await;
        if waiting.is_some_and(|waiting| waiting.name == "pause") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    bench
        .client
        .send_signal(&id, "approve", "late")
        .await
        .unwrap();
    assert_eq!(bench.finish(&id).await, "\"nobody\"");
}

async fn another_signal_does_not_wake(bench: Bench) {
    let id = bench
        .submit(&ApprovalTask::new(), ApprovalParams { timeout_ms: None })
        .await;
    bench.drain().await;
    bench.client.send_signal(&id, "other", &1).await.unwrap();
    assert!(!bench.work().await);
    bench
        .client
        .send_signal(&id, "approve", "ana")
        .await
        .unwrap();
    assert_eq!(bench.finish(&id).await, "\"ana\"");
}

#[rustvello::workflow]
async fn ignores_errors() -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let slept = root.sleep_async("nap", NAP).await;
    Ok(if slept.is_ok() { "slept" } else { "awake" }.to_owned())
}

/// The runner decides, not the value the body returns.
async fn a_swallowed_wait_still_waits(bench: Bench) {
    let id = bench.submit(&IgnoresErrorsTask::new(), ()).await;
    assert_eq!(bench.finish(&id).await, "\"slept\"");
}

#[rustvello::workflow]
async fn sleeps_beside_a_step() -> RustvelloResult<()> {
    let root = WorkflowRoot::current()?;
    let step = root.step_async("work", |_| async { Ok(1) });
    let (_, slept) = tokio::join!(step, root.sleep_async("nap", NAP));
    slept
}

async fn a_wait_beside_a_step_is_refused(bench: Bench) {
    let id = bench.submit(&SleepsBesideAStepTask::new(), ()).await;
    let error = bench.finish(&id).await;
    assert!(error.contains("beside another step"), "{error}");
}

#[rustvello::workflow(max_retries = 1, retry_delay_ms = 200)]
async fn fails_after_a_sleep() -> RustvelloResult<u32> {
    let root = WorkflowRoot::current()?;
    root.sleep_async("nap", NAP).await?;
    let retries = get_invocation_context().unwrap().num_retries;
    if retries == 0 {
        return Err(RustvelloError::Internal {
            message: "after the sleep".into(),
        });
    }
    Ok(retries)
}

async fn a_failure_after_a_sleep_is_an_ordinary_retry(bench: Bench) {
    let id = bench.submit(&FailsAfterASleepTask::new(), ()).await;
    assert!(bench.work().await);
    assert!(bench.waiting(&id).await.is_some());
    let start = Instant::now();
    while !bench.work().await {
        assert!(start.elapsed() < DEADLINE);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Same status, but this one is a real backoff.
    assert_eq!(bench.status(&id).await, InvocationStatus::Retry);
    assert_eq!(bench.waiting(&id).await, None);
    assert_eq!(bench.finish(&id).await, "1");
}

#[rustvello::workflow(queue = "media")]
async fn resize() -> RustvelloResult<()> {
    Ok(())
}

async fn the_history_says_why(bench: Bench) {
    let queued = bench.submit(&ResizeTask::new(), ()).await;
    let queue = HistoryNote::Queue("media".into());
    assert_eq!(bench.notes(&queued).await, [queue]);

    let id = bench.submit(&FailsAfterASleepTask::new(), ()).await;
    assert_eq!(bench.finish(&id).await, "1");
    let notes = bench.notes(&id).await;
    assert!(
        matches!(notes.first(), Some(HistoryNote::Sleep { name, .. }) if name == "nap"),
        "{notes:?}"
    );
    let Some(HistoryNote::NextAttempt {
        at: Some(_),
        error: Some(error),
    }) = notes.last()
    else {
        panic!("{notes:?}");
    };
    assert!(error.contains("after the sleep"), "{error}");
}

#[rustvello::workflow(concurrency = "task")]
async fn exclusive(naps: bool) -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    if naps {
        root.sleep_async("nap", NAP).await?;
    }
    Ok("done".to_owned())
}

/// `on_concurrency_limit` is "skip" here, which drops new runs.
async fn a_waking_workflow_is_never_skipped(bench: Bench) {
    let sleeper = bench
        .submit(&ExclusiveTask::new(), ExclusiveParams { naps: true })
        .await;
    assert!(bench.work().await);
    assert!(bench.waiting(&sleeper).await.is_some());
    // Take the only place, as a run on another worker would, until the sleeper
    // has been refused.
    let holder = bench
        .submit(&ExclusiveTask::new(), ExclusiveParams { naps: false })
        .await;
    let runner = RunnerId::new();
    let control = bench.client.orchestrator();
    let task_id = Task::task_id(&ExclusiveTask::new()).clone();
    control
        .index_for_concurrency_control(&holder, &task_id, Some(&SerializedArguments::new()))
        .await
        .unwrap();
    for status in [InvocationStatus::Pending, InvocationStatus::Running] {
        control
            .set_invocation_status(&holder, status, Some(&runner))
            .await
            .unwrap();
    }
    let start = Instant::now();
    while bench.status(&sleeper).await != InvocationStatus::ConcurrencyControlled {
        assert!(start.elapsed() < DEADLINE, "never refused");
        let status = bench.status(&sleeper).await;
        assert!(!status.is_terminal(), "dropped or run: {status}");
        bench.work().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    bench.client.cancel(&holder).await.unwrap();
    assert_eq!(bench.finish(&sleeper).await, "\"done\"");
}

#[rustvello::workflow]
async fn long_sleep() -> RustvelloResult<()> {
    WorkflowRoot::current()?.sleep_async("long", LONG).await
}

async fn a_sleeping_workflow_can_be_cancelled(bench: Bench) {
    let id = bench.submit(&LongSleepTask::new(), ()).await;
    bench.drain().await;
    bench.client.cancel(&id).await.unwrap();
    assert_eq!(bench.status(&id).await, InvocationStatus::Cancelled);
    assert_eq!(bench.waiting(&id).await, None);
    assert!(!bench.work().await);
}

#[rustvello::task]
fn plain(x: u32) -> u32 {
    x + 1
}

async fn signals_that_cannot_be_received(bench: Bench) {
    let task = bench.submit(&PlainTask::new(), PlainParams { x: 1 }).await;
    let refused = bench.client.send_signal(&task, "approve", &1).await;
    assert!(matches!(refused, Err(RustvelloError::Configuration { .. })));
    let unknown = bench
        .client
        .send_signal(&InvocationId::new(), "approve", &1)
        .await;
    assert!(matches!(
        unknown,
        Err(RustvelloError::InvocationNotFound { .. })
    ));
    let id = bench.submit(&LongSleepTask::new(), ()).await;
    assert!(bench.client.send_signal(&id, "", &1).await.is_err());
    let bad_json = bench.client.send_signal_json(&id, "a", "{".into()).await;
    assert!(matches!(
        bad_json,
        Err(RustvelloError::Serialization { .. })
    ));
}

/// Launch plan A3: 1,000 sleeping workflows and one worker slot still let
/// other tasks run.
#[tokio::test(flavor = "multi_thread")]
async fn a_thousand_sleepers_and_one_worker() {
    sleepers_leave_the_worker_free(bench(Store::Memory, "w-thousand").await, 1000).await;
}

/// The same with a file, where every sleeper costs a few commits.
#[tokio::test(flavor = "multi_thread")]
async fn two_hundred_sleepers_and_one_worker_on_sqlite() {
    sleepers_leave_the_worker_free(bench(Store::Sqlite, "w-hundreds").await, 200).await;
}

async fn sleepers_leave_the_worker_free(bench: Bench, sleepers: usize) {
    let handles = bench
        .client
        .submit_many_calls(&LongSleepTask::new(), vec![(); sleepers])
        .await
        .unwrap();
    bench.drain().await;
    for handle in &handles {
        assert!(bench.waiting(handle.invocation_id()).await.is_some());
    }
    let calls = (0..50).map(|x| PlainParams { x }).collect();
    let tasks = bench
        .client
        .submit_many_calls(&PlainTask::new(), calls)
        .await
        .unwrap();
    bench.drain().await;
    for task in &tasks {
        assert_eq!(
            bench.status(task.invocation_id()).await,
            InvocationStatus::Success
        );
    }
    assert!(bench.waiting(handles[0].invocation_id()).await.is_some());
}
