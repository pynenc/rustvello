//! Kill test: no accepted run is lost where the status and the queue are not in one
//! transaction.
//!
//! A process is killed (SIGKILL) at every point between the two: while it submits,
//! takes a run, retries, recovers the run of a dead worker, starts a sleep, or
//! submits the child of a workflow. Another worker must finish the run.
//!
//! Runs in `make test-fault-mongo`, on disposable servers: a standalone MongoDB,
//! MongoDB 3.6, and RabbitMQ as the queue of each. It takes over a minute: a run
//! handed to a worker that died before it took it comes back after 60 s.
#![cfg(all(
    feature = "fault-injection",
    feature = "mongodb",
    feature = "mongodb3",
    feature = "rabbitmq"
))]

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;

const DEADLINE: Duration = Duration::from_secs(150);
const DELAY_MS: i64 = 2_000;

/// Cases at a time; the processes of one mostly wait.
const AT_ONCE: usize = 24;

/// From the note of a run to its queue entry.
const QUEUEING: &[&str] = &["queue.noted", "queue.status", "queue.queued"];

/// What the killed process does, and where it is killed.
const ROLES: &[(&str, &[&str])] = &[
    ("submit", QUEUEING),
    ("take", &["take.delivered", "take.pending"]),
    ("refuse", &["take.refused"]),
    ("retry", QUEUEING),
    ("delayed", QUEUEING),
    ("recover", QUEUEING),
    ("sleep", QUEUEING),
    ("child", QUEUEING),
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

#[rustvello::task(module = "lost_run", max_retries = 1)]
async fn retried() -> RustvelloResult<()> {
    fail_once()
}

#[rustvello::task(module = "lost_run", max_retries = 1, retry_delay_ms = 2_000)]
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
    tokio::time::sleep(Duration::from_millis(300)).await;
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
    mongo: &'static str,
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
    builder = match servers.mongo {
        "mongodb" => builder.mongodb(&servers.uri, "rvtest", app_id),
        "mongo3" => builder.mongo3(&servers.uri, "rvtest", app_id),
        other => panic!("unsupported backend {other}"),
    };
    if let Some(rabbitmq) = &servers.rabbitmq {
        builder = builder.rabbitmq(rabbitmq, app_id);
    }
    let app = builder.build().await.unwrap();
    // With transactions the test would prove nothing new.
    assert!(app.require_crash_consistent_publication().is_err());
    app
}

struct Process(Child);

impl Process {
    fn spawn(servers: &Servers, app_id: &str, dir: &Path, role: &str, failpoint: &str) -> Self {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "lost_run_child", "--nocapture"])
            .env("LOST_RUN_MONGO", servers.mongo)
            .env("LOST_RUN_URI", &servers.uri)
            .env("LOST_RUN_APP", app_id)
            .env("LOST_RUN_DIR", dir)
            .env("LOST_RUN_ROLE", role)
            .env("RUSTVELLO_FAILPOINT", failpoint)
            .env("RUSTVELLO_BARRIER_FILE", dir.join("barrier"))
            .stdout(Stdio::null())
            .stderr(Stdio::null());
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

async fn until(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    let start = Instant::now();
    while !holds().await {
        assert!(start.elapsed() < DEADLINE, "timed out: {what}");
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
        "submit" | "take" => id!(OnceTask::new(), ()),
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
    let barrier = dir.join("barrier");
    let spawn = |role: &str, failpoint: &str| Process::spawn(servers, app_id, dir, role, failpoint);

    let mut runs = Vec::new();
    if role != "submit" {
        runs.push(submit(&client, role).await);
    }
    if role == "refuse" {
        runs.push(submit(&client, role).await);
    }
    if role == "recover" {
        let dead = spawn("work", "none");
        until(&what, async || !starts(dir).is_empty()).await;
        drop(dead);
        std::fs::write(dir.join("unstuck"), "").unwrap();
    }
    let victim = spawn(if role == "submit" { role } else { "work" }, failpoint);
    until(&what, async || barrier.exists()).await;
    drop(victim);
    if role == "submit" {
        // The caller tries again, and may get the run of the dead process.
        runs.push(submit(&client, role).await);
    }

    let _survivor = spawn("work", "none");
    for run in &runs {
        until(&what, async || {
            client.get_status(run).await.unwrap().is_terminal()
        })
        .await;
        let status = client.get_status(run).await.unwrap();
        assert_eq!(status, InvocationStatus::Success, "{what}");
    }

    let starts = starts(dir);
    match role {
        // None of these was running when the process died.
        "submit" | "take" | "child" => assert_eq!(starts.len(), 1, "{what}"),
        "refuse" => assert_eq!(starts.len(), 2, "{what}"),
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

async fn kill_at_every_point(name: &str, servers: Servers) {
    let dir = tempfile::tempdir().unwrap();
    let room = Arc::new(tokio::sync::Semaphore::new(AT_ONCE));
    let local = tokio::task::LocalSet::new();
    let mut cases = tokio::task::JoinSet::new();
    let points = ROLES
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
        mongo: "mongodb",
        uri: uri("RUSTVELLO_MONGODB_STANDALONE_URI"),
        rabbitmq: None,
    }
}

fn mongo3() -> Servers {
    Servers {
        mongo: "mongo3",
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
    kill_at_every_point("a", standalone()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB3_URI (disposable server)"]
async fn mongodb_36_loses_no_run_at_any_point() {
    kill_at_every_point("b", mongo3()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_STANDALONE_URI and RUSTVELLO_RABBITMQ_URI (disposable servers)"]
async fn mongodb_with_rabbitmq_loses_no_run_at_any_point() {
    kill_at_every_point("c", with_rabbitmq(standalone())).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB3_URI and RUSTVELLO_RABBITMQ_URI (disposable servers)"]
async fn mongodb_36_with_rabbitmq_loses_no_run_at_any_point() {
    kill_at_every_point("d", with_rabbitmq(mongo3())).await;
}

/// Child process body; a no-op unless spawned by the tests above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_run_child() {
    let Ok(mongo) = std::env::var("LOST_RUN_MONGO") else {
        return;
    };
    let servers = Servers {
        mongo: if mongo == "mongo3" {
            "mongo3"
        } else {
            "mongodb"
        },
        uri: std::env::var("LOST_RUN_URI").unwrap(),
        rabbitmq: std::env::var("LOST_RUN_RABBITMQ").ok(),
    };
    let app_id = std::env::var("LOST_RUN_APP").unwrap();
    let client = app(&servers, &app_id).await;
    if std::env::var("LOST_RUN_ROLE").unwrap() == "submit" {
        submit(&client, "submit").await;
        return;
    }
    assert!(APP.set(Arc::new(client)).is_ok());
    let runner = app(&servers, &app_id).await.into_runner();
    let runner = runner.with_num_workers(2).with_idle_sleep(20);
    runner.run().await.unwrap();
}
