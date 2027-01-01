//! Kill test: no accepted run is lost where the status and the queue are not in one
//! transaction.
//!
//! A process is killed (SIGKILL) at every point between the two: while it submits,
//! takes a run, retries, recovers the run of a dead worker, starts a sleep, or
//! submits the child of a workflow. Another worker must finish the run.
//!
//! Runs in `make test-fault-mongo`, on disposable servers: a standalone MongoDB,
//! MongoDB 3.6, and RabbitMQ as the queue of each. `make test-fault-redis` runs the
//! part that Redis does not do in one script: a worker that dies between getting a
//! run and starting it. Such a run comes back after a minute; here after 3 s, see
//! `common::LEASE`.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_test_suite::whole::WholeControl;

use crate::common::{append, at_once, child, comes, dir, role, server, Place, Process};

/// Tells a process the server of the queue, when that is not where the statuses are.
const RABBITMQ: &str = "LOST_RUN_RABBITMQ";

const DELAY_MS: i64 = 2_000;

/// From the note of a run to its queue entry.
const QUEUEING: &[&str] = &["queue.noted", "queue.status", "queue.queued"];

/// From the end of a run to the run after it.
const JOINING: &[&str] = &[
    "join.member_final",
    "join.complete.before_claim",
    "join.complete.claimed",
    "join.callback.registered",
    "join.callback.stored",
    "join.complete.submitted",
];

/// What the killed process does, and where it is killed.
type Roles = &'static [(&'static str, &'static [&'static str])];

const TAKING: Roles = &[
    ("take", &["take.delivered", "take.pending"]),
    ("refuse", &["take.refused"]),
];

const ALL: Roles = &[
    ("submit", QUEUEING),
    ("take", &["take.delivered", "take.pending"]),
    ("refuse", &["take.refused"]),
    ("retry", QUEUEING),
    ("delayed", QUEUEING),
    ("recover", QUEUEING),
    ("sleep", QUEUEING),
    ("child", QUEUEING),
    ("then", JOINING),
    ("submit limited", QUEUEING),
    ("take limited", &["take.delivered", "take.pending"]),
];

/// The app of a child process, for bodies that submit.
static APP: OnceLock<Arc<RustvelloApp>> = OnceLock::new();

/// One durable line per event: `<what> <epoch-ms>`.
fn log(what: &str) {
    let now = chrono::Utc::now().timestamp_millis();
    append(&dir().join("events.log"), &format!("{what} {now}"));
}

fn attempt() -> u32 {
    get_invocation_context()
        .expect("runner context")
        .num_retries
}

/// Its first attempt fails.
fn fail_once() -> RustvelloResult<()> {
    log("start");
    if attempt() > 0 {
        return Ok(());
    }
    Err(RustvelloError::TaskExecution {
        error_type: "Flaky".into(),
        message: "first attempt fails".into(),
        traceback: None,
        error_types: Vec::new(),
    })
}

#[rustvello::task(module = "lost_run")]
async fn once() -> RustvelloResult<()> {
    log("start");
    Ok(())
}

/// Runs after `once`.
#[rustvello::task(module = "lost_run")]
async fn after(before: serde_json::Value) -> RustvelloResult<()> {
    assert!(before.is_null());
    Ok(())
}

#[rustvello::task(module = "lost_run", rate_limit = "2/s")]
async fn limited() -> RustvelloResult<()> {
    log("start");
    Ok(())
}

#[rustvello::task(module = "lost_run", max_retries = 1)]
async fn retried() -> RustvelloResult<()> {
    fail_once()
}

#[rustvello::task(
    module = "lost_run",
    max_retries = 1,
    retry_delay_ms = 2_000,
    retry_jitter = "none"
)]
async fn delayed() -> RustvelloResult<()> {
    fail_once()
}

/// Holds its worker until that is killed.
#[rustvello::task(module = "lost_run")]
async fn stuck() -> RustvelloResult<()> {
    log("start");
    let marker = dir().join("unstuck");
    while !marker.exists() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

/// One at a time; the others are parked.
#[rustvello::task(
    module = "lost_run",
    concurrency = "task",
    on_concurrency_limit = "wait"
)]
async fn alone() -> RustvelloResult<()> {
    log("start");
    // Until the other run was refused, however slow the server is.
    let refused = Place::told().expect("a process of a case").barrier();
    while !refused.exists() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

#[rustvello::workflow]
async fn sleeper() -> RustvelloResult<()> {
    let root = WorkflowRoot::current()?;
    root.sleep_async("nap", Duration::from_secs(1)).await?;
    log("start");
    Ok(())
}

#[rustvello::workflow]
async fn parent() -> RustvelloResult<()> {
    let root = WorkflowRoot::current()?;
    let app = APP.get().expect("the app of this process");
    let child = app
        .submit_step(&root, "child", &OnceTask::new(), ())
        .await?;
    child.wait(Duration::from_millis(20)).await
}

async fn app(place: &Place, rabbitmq: Option<&str>) -> RustvelloApp {
    let mut builder = place
        .builder()
        .max_pending_seconds(2)
        .auto_discover_tasks()
        .heartbeat_interval(1)
        .runner_dead_after_seconds(3)
        .recovery_check_interval(1);
    if let Some(rabbitmq) = rabbitmq {
        builder = builder.rabbitmq(rabbitmq, &place.app_id);
    }
    let app = builder.build().await.unwrap();
    // With transactions the points between the status and the queue do not exist.
    assert_eq!(
        app.require_crash_consistent_publication().is_ok(),
        place.backend == "redis"
    );
    app
}

/// What the processes of a case say, printed when it fails.
const SAID: &str = "stderr.log";

fn start(place: &Place, rabbitmq: Option<&str>, role: &str, failpoint: &str) -> Process {
    let said = std::fs::File::options()
        .create(true)
        .append(true)
        .open(place.dir.join(SAID))
        .unwrap();
    let mut command = child!(lost_run_child);
    command.stderr(said);
    if let Some(rabbitmq) = rabbitmq {
        command.env(RABBITMQ, rabbitmq);
    }
    place.start(command, role, failpoint)
}

async fn until(what: &str, place: &Place, holds: impl AsyncFnMut() -> bool) {
    assert!(
        comes(holds).await,
        "never: {what}\n{}",
        std::fs::read_to_string(place.dir.join(SAID)).unwrap_or_default()
    );
}

/// When each body started.
fn starts(place: &Place) -> Vec<i64> {
    let log = std::fs::read_to_string(place.dir.join("events.log")).unwrap_or_default();
    log.lines()
        .filter_map(|line| line.strip_prefix("start ")?.parse().ok())
        .collect()
}

async fn submit(client: &RustvelloApp, role: &str) -> InvocationId {
    macro_rules! id {
        ($task:expr, $params:expr) => {
            client
                .submit_call(&$task, $params)
                .await
                .unwrap()
                .invocation_id()
                .clone()
        };
    }
    match role {
        "submit" | "take" => id!(OnceTask::new(), ()),
        "submit limited" | "take limited" => id!(LimitedTask::new(), ()),
        "then" => {
            let run = id!(OnceTask::new(), ());
            let step = client
                .then(run, Task::task_id(&AfterTask::new()))
                .submit()
                .await
                .unwrap();
            step.invocation_id().clone()
        }
        "refuse" => id!(AloneTask::new(), ()),
        "retry" => id!(RetriedTask::new(), ()),
        "delayed" => id!(DelayedTask::new(), ()),
        "recover" => id!(StuckTask::new(), ()),
        "sleep" => id!(SleeperTask::new(), ()),
        "child" => id!(ParentTask::new(), ()),
        other => panic!("unknown role {other}"),
    }
}

/// The run that a dead process submitted, or a new one when the process died before
/// its run had a status.
async fn submit_again(client: &RustvelloApp, role: &str) -> InvocationId {
    let (once, limited) = (OnceTask::new(), LimitedTask::new());
    let task_id = match role {
        "submit" => Task::task_id(&once),
        "submit limited" => Task::task_id(&limited),
        other => panic!("{other} does not submit"),
    };
    let found = client
        .orchestrator()
        .get_existing_invocations(task_id, None, ALL_STATUSES)
        .await
        .unwrap();
    match found.into_iter().next() {
        Some(run) => run,
        None => submit(client, role).await,
    }
}

async fn kill_at(place: &Place, rabbitmq: Option<&str>, role: &str, failpoint: &str) {
    let what = format!("{}: {role} at {failpoint}", place.app_id);
    let client = app(place, rabbitmq).await;
    // Connects, which creates the indexes. On a slow disk MongoDB 3.6 takes minutes for
    // those of many cases, and that is not what the deadline is for.
    assert!(client.get_status(&InvocationId::new()).await.is_err());
    let start = |role: &str, failpoint: &str| start(place, rabbitmq, role, failpoint);

    let mut runs = Vec::new();
    if !role.starts_with("submit") {
        runs.push(submit(&client, role).await);
    }
    if role == "refuse" {
        runs.push(submit(&client, role).await);
    }
    if role == "recover" {
        let dead = start("work", "");
        until(&what, place, async || !starts(place).is_empty()).await;
        dead.kill();
        std::fs::write(place.dir.join("unstuck"), "").unwrap();
    }
    let does = if role.starts_with("submit") {
        role
    } else {
        "work"
    };
    let victim = start(does, failpoint);
    let barrier = place.barrier();
    until(&what, place, async || barrier.exists()).await;
    // The barrier stays: `alone` waits for it.
    victim.kill();
    if role.starts_with("submit") {
        runs.push(submit_again(&client, role).await);
    }

    let _survivor = start("work", "");
    for run in &runs {
        until(&format!("{what}: end of {run}"), place, async || {
            client.get_status(run).await.unwrap().is_terminal()
        })
        .await;
        let status = client.get_status(run).await.unwrap();
        assert_eq!(status, InvocationStatus::Success, "{what}");
    }

    let starts = starts(place);
    match role {
        // None of these was running when the process died.
        "submit" | "submit limited" | "take" | "take limited" | "child" | "then" => {
            assert_eq!(starts.len(), 1, "{what}")
        }
        // The dead worker may have been running the other one.
        "refuse" => assert!((2..=3).contains(&starts.len()), "{what}: {starts:?}"),
        // Before the status is written the attempt has not failed yet: recovery runs
        // it again.
        "delayed" if failpoint != "queue.noted" => {
            assert_eq!(starts.len(), 2, "{what}");
            let waited = starts[1] - starts[0];
            assert!(waited >= DELAY_MS, "{what}: retried after {waited} ms");
        }
        _ => assert!((1..=3).contains(&starts.len()), "{what}: {starts:?}"),
    }
}

async fn kill_at_every_point(backend: &str, uri: &str, rabbitmq: Option<String>, roles: Roles) {
    let cases = roles
        .iter()
        .flat_map(|(role, points)| points.iter().map(move |point| (*role, *point)));
    at_once(cases, |(role, point)| {
        let (place, rabbitmq) = (Place::new(backend, Some(uri)), rabbitmq.clone());
        async move { kill_at(&place, rabbitmq.as_deref(), role, point).await }
    })
    .await;
}

fn standalone() -> String {
    server("RUSTVELLO_MONGODB_STANDALONE_URI")
}

fn mongo3() -> String {
    server("RUSTVELLO_MONGODB3_URI")
}

fn rabbitmq() -> String {
    server("RUSTVELLO_RABBITMQ_URI")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_STANDALONE_URI (disposable server)"]
async fn mongodb_standalone_loses_no_run_at_any_point() {
    kill_at_every_point("mongodb", &standalone(), None, ALL).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB3_URI (disposable server)"]
async fn mongodb_36_loses_no_run_at_any_point() {
    kill_at_every_point("mongo3", &mongo3(), None, ALL).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_STANDALONE_URI and RUSTVELLO_RABBITMQ_URI (disposable servers)"]
async fn mongodb_with_rabbitmq_loses_no_run_at_any_point() {
    kill_at_every_point("mongodb", &standalone(), Some(rabbitmq()), ALL).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB3_URI and RUSTVELLO_RABBITMQ_URI (disposable servers)"]
async fn mongodb_36_with_rabbitmq_loses_no_run_at_any_point() {
    kill_at_every_point("mongo3", &mongo3(), Some(rabbitmq()), ALL).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_REDIS_URI (disposable server)"]
async fn redis_loses_no_run_that_a_worker_got() {
    let server = server("RUSTVELLO_REDIS_URI");
    kill_at_every_point("redis", &server, None, TAKING).await;
}

/// Child process body; a no-op unless spawned by the tests above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_run_child() {
    let Some(place) = Place::told() else {
        return;
    };
    tracing_subscriber::fmt()
        .with_env_filter("warn,rustvello=debug")
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();
    let rabbitmq = std::env::var(RABBITMQ).ok();
    let client = app(&place, rabbitmq.as_deref()).await;
    let role = role();
    if role.starts_with("submit") {
        submit(&client, &role).await;
        return;
    }
    assert!(APP.set(Arc::new(client)).is_ok());
    let runner = app(&place, rabbitmq.as_deref()).await.into_runner();
    let runner = runner.with_num_workers(2).with_idle_sleep(20);
    runner.run().await.unwrap();
}
