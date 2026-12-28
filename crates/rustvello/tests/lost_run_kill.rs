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
//! run and starting it. It takes over a minute: such a run comes back after 60 s.
#![cfg(all(
    feature = "fault-injection",
    feature = "mongodb",
    feature = "mongodb3",
    feature = "rabbitmq",
    feature = "redis"
))]

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_core::call::params_to_serialized_arguments;

const DEADLINE: Duration = Duration::from_secs(150);
const DELAY_MS: i64 = 2_000;

/// Cases at a time; the processes of one mostly wait.
const AT_ONCE: usize = 12;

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
    let path = PathBuf::from(std::env::var("LOST_RUN_DIR").unwrap()).join("events.log");
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    log.write_all(format!("{what} {now}\n").as_bytes()).unwrap();
    log.sync_all().unwrap();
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

/// A second submission gets the run of the first one.
#[rustvello::task(module = "lost_run", registration_concurrency = "task")]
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

#[rustvello::task(
    module = "lost_run",
    registration_concurrency = "task",
    rate_limit = "2/s"
)]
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
    let marker = PathBuf::from(std::env::var("LOST_RUN_DIR").unwrap()).join("unstuck");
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
    let refused = PathBuf::from(std::env::var("RUSTVELLO_BARRIER_FILE").unwrap());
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

/// The servers of a case: where the statuses are, and the queue if it is elsewhere.
#[derive(Clone)]
struct Servers {
    backend: &'static str,
    uri: String,
    rabbitmq: Option<String>,
}

async fn app(servers: &Servers, app_id: &str) -> RustvelloApp {
    let mut builder = Rustvello::builder()
        .app_id(app_id)
        .max_pending_seconds(2)
        .auto_discover_tasks()
        .heartbeat_interval(1)
        .runner_dead_after_seconds(3)
        .recovery_check_interval(1);
    builder = match servers.backend {
        "mongodb" => builder.mongodb(&servers.uri, "rvtest", app_id),
        "mongo3" => builder.mongo3(&servers.uri, "rvtest", app_id),
        "redis" => builder.redis(&servers.uri, app_id),
        other => panic!("unsupported backend {other}"),
    };
    if let Some(rabbitmq) = &servers.rabbitmq {
        builder = builder.rabbitmq(rabbitmq, app_id);
    }
    let app = builder.build().await.unwrap();
    // With transactions the points between the status and the queue do not exist.
    assert_eq!(
        app.require_crash_consistent_publication().is_ok(),
        servers.backend == "redis"
    );
    app
}

struct Process(Child);

impl Process {
    fn spawn(servers: &Servers, app_id: &str, dir: &Path, role: &str, failpoint: &str) -> Self {
        // Printed when the case fails.
        let stderr = std::fs::File::options()
            .create(true)
            .append(true)
            .open(dir.join("stderr.log"))
            .unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "lost_run_child", "--nocapture"])
            .env("LOST_RUN_BACKEND", servers.backend)
            .env("LOST_RUN_URI", &servers.uri)
            .env("LOST_RUN_APP", app_id)
            .env("LOST_RUN_DIR", dir)
            .env("LOST_RUN_ROLE", role)
            .env("RUSTVELLO_FAILPOINT", failpoint)
            .env("RUSTVELLO_BARRIER_FILE", dir.join("barrier"))
            .stdout(Stdio::null())
            .stderr(stderr);
        if let Some(rabbitmq) = &servers.rabbitmq {
            command.env("LOST_RUN_RABBITMQ", rabbitmq);
        }
        Self(command.spawn().unwrap())
    }
}

/// `kill` sends SIGKILL.
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn until(what: &str, dir: &Path, mut holds: impl AsyncFnMut() -> bool) {
    let start = Instant::now();
    while !holds().await {
        assert!(
            start.elapsed() < DEADLINE,
            "timed out: {what}\n{}",
            std::fs::read_to_string(dir.join("stderr.log")).unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// When each body started.
fn starts(dir: &Path) -> Vec<i64> {
    let log = std::fs::read_to_string(dir.join("events.log")).unwrap_or_default();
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
        // With `registration_concurrency`: the run that is there, if there is one.
        "submit" => client
            .submit_with_cc(
                Task::task_id(&OnceTask::new()),
                params_to_serialized_arguments(&()).unwrap(),
                None,
            )
            .await
            .unwrap(),
        "submit limited" => client
            .submit_with_cc(
                Task::task_id(&LimitedTask::new()),
                params_to_serialized_arguments(&()).unwrap(),
                None,
            )
            .await
            .unwrap(),
        "take" => id!(OnceTask::new(), ()),
        "take limited" => id!(LimitedTask::new(), ()),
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

async fn kill_at(servers: &Servers, app_id: &str, dir: &Path, role: &str, failpoint: &str) {
    let what = format!("{app_id}: {role} at {failpoint}");
    let client = app(servers, app_id).await;
    // Connects, which creates the indexes. On a slow disk MongoDB 3.6 takes minutes for
    // those of many cases, and that is not what the deadline is for.
    assert!(client.get_status(&InvocationId::new()).await.is_err());
    let barrier = dir.join("barrier");
    let spawn = |role: &str, failpoint: &str| Process::spawn(servers, app_id, dir, role, failpoint);

    let mut runs = Vec::new();
    if !role.starts_with("submit") {
        runs.push(submit(&client, role).await);
    }
    if role == "refuse" {
        runs.push(submit(&client, role).await);
    }
    if role == "recover" {
        let dead = spawn("work", "none");
        until(&what, dir, async || !starts(dir).is_empty()).await;
        drop(dead);
        std::fs::write(dir.join("unstuck"), "").unwrap();
    }
    let victim = spawn(
        if role.starts_with("submit") {
            role
        } else {
            "work"
        },
        failpoint,
    );
    until(&what, dir, async || barrier.exists()).await;
    drop(victim);
    if role.starts_with("submit") {
        // The caller tries again. It gets the run of the dead process, unless that
        // died before the run had a status.
        runs.push(submit(&client, role).await);
    }

    let _survivor = spawn("work", "none");
    for run in &runs {
        until(&format!("{what}: end of {run}"), dir, async || {
            client.get_status(run).await.unwrap().is_terminal()
        })
        .await;
        let status = client.get_status(run).await.unwrap();
        assert_eq!(status, InvocationStatus::Success, "{what}");
    }

    let starts = starts(dir);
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

async fn kill_at_every_point(name: &str, servers: Servers, roles: Roles) {
    let dir = tempfile::tempdir().unwrap();
    let room = Arc::new(tokio::sync::Semaphore::new(AT_ONCE));
    let local = tokio::task::LocalSet::new();
    let mut cases = tokio::task::JoinSet::new();
    let points = roles
        .iter()
        .flat_map(|(role, points)| points.iter().map(move |point| (*role, *point)));
    for (index, (role, point)) in points.enumerate() {
        let (servers, room) = (servers.clone(), Arc::clone(&room));
        let dir = dir.path().join(index.to_string());
        let app_id = format!("lostrun{name}{}x{index}", std::process::id());
        let case = async move {
            let _room = room.acquire_owned().await.unwrap();
            std::fs::create_dir(&dir).unwrap();
            kill_at(&servers, &app_id, &dir, role, point).await;
        };
        cases.spawn_local_on(case, &local);
    }
    let failed = local
        .run_until(async {
            let mut failed = 0;
            while let Some(case) = cases.join_next().await {
                failed += u32::from(case.is_err());
            }
            failed
        })
        .await;
    assert_eq!(failed, 0, "cases failed; their messages are above");
}

fn uri(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name} to a disposable server"))
}

fn standalone() -> Servers {
    Servers {
        backend: "mongodb",
        uri: uri("RUSTVELLO_MONGODB_STANDALONE_URI"),
        rabbitmq: None,
    }
}

fn mongo3() -> Servers {
    Servers {
        backend: "mongo3",
        uri: uri("RUSTVELLO_MONGODB3_URI"),
        rabbitmq: None,
    }
}

fn with_rabbitmq(servers: Servers) -> Servers {
    Servers {
        rabbitmq: Some(uri("RUSTVELLO_RABBITMQ_URI")),
        ..servers
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_STANDALONE_URI (disposable server)"]
async fn mongodb_standalone_loses_no_run_at_any_point() {
    kill_at_every_point("a", standalone(), ALL).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB3_URI (disposable server)"]
async fn mongodb_36_loses_no_run_at_any_point() {
    kill_at_every_point("b", mongo3(), ALL).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_STANDALONE_URI and RUSTVELLO_RABBITMQ_URI (disposable servers)"]
async fn mongodb_with_rabbitmq_loses_no_run_at_any_point() {
    kill_at_every_point("c", with_rabbitmq(standalone()), ALL).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB3_URI and RUSTVELLO_RABBITMQ_URI (disposable servers)"]
async fn mongodb_36_with_rabbitmq_loses_no_run_at_any_point() {
    kill_at_every_point("d", with_rabbitmq(mongo3()), ALL).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_REDIS_URI (disposable server)"]
async fn redis_loses_no_run_that_a_worker_got() {
    let servers = Servers {
        backend: "redis",
        uri: uri("RUSTVELLO_REDIS_URI"),
        rabbitmq: None,
    };
    kill_at_every_point("e", servers, TAKING).await;
}

/// Child process body; a no-op unless spawned by the tests above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_run_child() {
    let Ok(backend) = std::env::var("LOST_RUN_BACKEND") else {
        return;
    };
    tracing_subscriber::fmt()
        .with_env_filter("warn,rustvello=debug")
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();
    let servers = Servers {
        backend: match backend.as_str() {
            "mongodb" => "mongodb",
            "mongo3" => "mongo3",
            _ => "redis",
        },
        uri: std::env::var("LOST_RUN_URI").unwrap(),
        rabbitmq: std::env::var("LOST_RUN_RABBITMQ").ok(),
    };
    let app_id = std::env::var("LOST_RUN_APP").unwrap();
    let client = app(&servers, &app_id).await;
    let role = std::env::var("LOST_RUN_ROLE").unwrap();
    if role.starts_with("submit") {
        submit(&client, &role).await;
        return;
    }
    assert!(APP.set(Arc::new(client)).is_ok());
    let runner = app(&servers, &app_id).await.into_runner();
    let runner = runner.with_num_workers(2).with_idle_sleep(20);
    runner.run().await.unwrap();
}
