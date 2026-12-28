//! Kill test for durable sleep and signals.
//!
//! A workflow does one thing, sleeps, does another, waits for a signal and does
//! a last one. Its worker is killed (SIGKILL) at every boundary of the sleep and
//! of the signal, and so is the process that sends the signal. A fresh worker, and
//! a sender that tries again, finish the work. Whatever the boundary, the sleep is
//! neither lost nor short, the signal counts once, and every effect happens once.
//!
//! SQLite runs in `make test-fault`. PostgreSQL runs in
//! `make test-fault-postgres`, with `RUSTVELLO_POSTGRES_DSN` set to a
//! disposable database. MongoDB runs in `make test-fault-mongo`, on a replica
//! set: there a kill also leaves a transaction open on the server. Redis runs with
//! the feature `redis-fault-injection` and `RUSTVELLO_REDIS_URI` set to a disposable
//! server. Its scripts are atomic, so there is no boundary inside a change, only
//! before a script and between a script and its answer.
#![cfg(all(feature = "sqlite", feature = "fault-injection"))]

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_core::suspension::{get_waiting, SignalOutcome, WaitKind};

const DEADLINE: Duration = Duration::from_secs(120);
const NAP: Duration = Duration::from_millis(500);

#[derive(Clone, Copy, PartialEq)]
enum Killed {
    Worker,
    /// The signal is already there when the worker gets to it.
    WorkerWithSignal,
    Sender,
    Nobody,
}

const KILLS: [(&str, Killed); 15] = [
    ("step.nap.wait_saved", Killed::Worker),
    ("suspend.before_begin", Killed::Worker),
    ("suspend.status_history", Killed::Worker),
    ("suspend.waiting", Killed::Worker),
    ("suspend.queue", Killed::Worker),
    ("suspend.before_commit", Killed::Worker),
    ("suspend.after_commit", Killed::Worker),
    // The worker that woke the workflow dies.
    ("step.middle.before_run", Killed::Worker),
    ("step.go.wait_saved", Killed::Worker),
    ("step.go.signal_saved", Killed::WorkerWithSignal),
    ("signal.before_begin", Killed::Sender),
    ("signal.stored", Killed::Sender),
    ("signal.before_commit", Killed::Sender),
    ("signal.after_commit", Killed::Sender),
    ("none", Killed::Nobody),
];

/// The same for Redis, and the boundaries of taking and ending a run.
#[cfg(feature = "redis-fault-injection")]
const REDIS_KILLS: [(&str, Killed); 15] = [
    ("step.nap.wait_saved", Killed::Worker),
    ("suspend.before_begin", Killed::Worker),
    ("suspend.after_commit", Killed::Worker),
    ("step.middle.before_run", Killed::Worker),
    ("step.go.wait_saved", Killed::Worker),
    ("step.go.signal_saved", Killed::WorkerWithSignal),
    ("signal.before_begin", Killed::Sender),
    ("signal.after_commit", Killed::Sender),
    // Delivered, but not taken.
    ("delivery.after_commit", Killed::Worker),
    ("status.PENDING.before_begin", Killed::Worker),
    ("status.PENDING.after_commit", Killed::Worker),
    ("execution.after_commit", Killed::Worker),
    ("complete.before_begin", Killed::WorkerWithSignal),
    ("complete.after_commit", Killed::WorkerWithSignal),
    ("none", Killed::Nobody),
];

/// One durable line per effect: `<what> <key> <milliseconds>`.
fn effect(what: &str, key: &str) {
    let path = std::env::var("WAIT_KILL_EFFECTS").unwrap();
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    log.write_all(format!("{what} {key} {now}\n").as_bytes())
        .unwrap();
    log.sync_all().unwrap();
}

#[rustvello::workflow]
async fn trial() -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let act = |what: &'static str| {
        root.step_async(what, move |step| {
            effect(what, &step.key());
            async { Ok(()) }
        })
    };
    act("start").await?;
    root.sleep_async("nap", NAP).await?;
    act("middle").await?;
    let answer: Option<String> = root.wait_signal_async("go", None).await?;
    act("end").await?;
    Ok(answer.unwrap_or_default())
}

async fn app(backend: &str, location: &str, app_id: &str) -> RustvelloApp {
    let builder = Rustvello::builder()
        .app_id(app_id)
        .max_pending_seconds(3)
        .auto_discover_tasks()
        .heartbeat_interval(1)
        .runner_dead_after_seconds(3)
        .recovery_check_interval(1);
    let builder = match backend {
        "sqlite" => builder.sqlite(location, app_id),
        #[cfg(feature = "postgres")]
        "postgres" => builder.postgres_with_options(
            location,
            app_id,
            rustvello::postgres::db::PostgresOptions {
                // Generous budget: CI hosts may be loaded while schemas initialize.
                operation_timeout_ms: 30_000,
                ..Default::default()
            },
        ),
        #[cfg(feature = "mongodb")]
        "mongodb" => builder.mongodb(location, "rvtest", app_id),
        #[cfg(feature = "redis")]
        "redis" => builder.redis_with_options(
            location,
            app_id,
            rustvello::redis::prelude::RedisOptions {
                // Generous budget: many worker processes share one server.
                connection_timeout_ms: 10_000,
                operation_timeout_ms: 30_000,
                // The killed worker may have received a run, but not taken it.
                delivery_lease_ms: 3_000,
                ..Default::default()
            },
        ),
        other => panic!("unsupported backend {other}"),
    };
    let app = builder.build().await.unwrap();
    if matches!(backend, "mongodb" | "redis") {
        // Without transactions the test would prove the wrong thing.
        app.require_crash_consistent_publication().unwrap();
    }
    app
}

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Case {
    backend: &'static str,
    location: String,
    app_id: String,
    dir: PathBuf,
}

impl Case {
    /// A worker, or with `signal_to` a process that sends the signal.
    fn spawn(&self, failpoint: &str, signal_to: Option<&InvocationId>) -> Process {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "wait_kill_child", "--nocapture"])
            .env("WAIT_KILL_BACKEND", self.backend)
            .env("WAIT_KILL_LOCATION", &self.location)
            .env("WAIT_KILL_APP", &self.app_id)
            .env("WAIT_KILL_EFFECTS", self.dir.join("effects.log"))
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        // The runtime and each backend read their own variables.
        for part in ["", "SQLITE_", "POSTGRES_", "MONGO_", "REDIS_"] {
            command
                .env(format!("RUSTVELLO_{part}FAILPOINT"), failpoint)
                .env(
                    format!("RUSTVELLO_{part}BARRIER_FILE"),
                    self.dir.join("barrier"),
                );
        }
        if let Some(id) = signal_to {
            command.env("WAIT_KILL_SIGNAL_TO", id.as_str());
        }
        Process(command.spawn().unwrap())
    }

    /// Wait for the failpoint, then SIGKILL.
    async fn kill_at(&self, failpoint: &str, mut process: Process) {
        let barrier = self.dir.join("barrier");
        until(failpoint, async || barrier.exists()).await;
        process.0.kill().unwrap();
        process.0.wait().unwrap();
    }

    async fn run(&self, failpoint: &str, killed: Killed) {
        let client = app(self.backend, &self.location, &self.app_id).await;
        let handle = client.submit_call(&TrialTask::new(), ()).await.unwrap();
        let id = handle.invocation_id().clone();
        if killed == Killed::WorkerWithSignal {
            let sent = client.send_signal(&id, "go", "yes").await.unwrap();
            assert_eq!(sent, SignalOutcome::Accepted);
        }

        let in_worker = matches!(killed, Killed::Worker | Killed::WorkerWithSignal);
        let first = self.spawn(if in_worker { failpoint } else { "none" }, None);
        let _worker = if in_worker {
            self.kill_at(failpoint, first).await;
            self.spawn("none", None)
        } else {
            first
        };

        if killed != Killed::WorkerWithSignal {
            until(failpoint, async || {
                let status = client.get_status(&id).await.unwrap();
                let state = client.state_backend();
                let waiting = get_waiting(state.as_ref(), &id, status).await.unwrap();
                waiting.is_some_and(|waiting| waiting.kind == WaitKind::Signal)
            })
            .await;
            if killed == Killed::Sender {
                self.kill_at(failpoint, self.spawn(failpoint, Some(&id)))
                    .await;
            }
            // Sent again after a crash: the first one that was stored counts.
            let sent = client.send_signal(&id, "go", "yes").await.unwrap();
            if killed != Killed::Sender {
                assert_eq!(sent, SignalOutcome::Accepted, "{failpoint}");
            }
        }

        until(failpoint, async || {
            client.get_status(&id).await.unwrap().is_terminal()
        })
        .await;
        assert_eq!(
            client.get_result(&id).await.unwrap().as_deref(),
            Some("\"yes\""),
            "{failpoint}"
        );
        let log = std::fs::read_to_string(self.dir.join("effects.log")).unwrap();
        let lines: Vec<Vec<&str>> = log.lines().map(|line| line.split(' ').collect()).collect();
        let effects: Vec<(&str, &str)> = lines.iter().map(|line| (line[0], line[1])).collect();
        let [start, middle, end] = [1, 3, 5].map(|place| format!("{id}:step:{place}"));
        assert_eq!(
            effects,
            [("start", &*start), ("middle", &*middle), ("end", &*end)],
            "{failpoint}"
        );
        let at = |line: usize| lines[line][2].parse::<i64>().unwrap();
        assert!(
            at(1) - at(0) >= NAP.as_millis() as i64,
            "{failpoint}: short"
        );
    }
}

async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let start = Instant::now();
    while !done().await {
        assert!(start.elapsed() < DEADLINE, "timed out at {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Every boundary at once: most of the time is waiting for a dead worker to be
/// noticed.
async fn kill_at_every_boundary(
    backend: &'static str,
    kills: &[(&'static str, Killed)],
    location: impl Fn(&Path) -> String,
) {
    let dir = tempfile::tempdir().unwrap();
    let mut cases = tokio::task::JoinSet::new();
    let local = tokio::task::LocalSet::new();
    for (index, (failpoint, killed)) in kills.iter().copied().enumerate() {
        let dir = dir.path().join(index.to_string());
        std::fs::create_dir(&dir).unwrap();
        let case = Case {
            backend,
            location: location(&dir),
            app_id: format!("waitkill{}x{index}", std::process::id()),
            dir,
        };
        cases.spawn_local_on(async move { case.run(failpoint, killed).await }, &local);
    }
    local
        .run_until(async {
            while let Some(case) = cases.join_next().await {
                case.unwrap();
            }
        })
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_waits_survive_kill_at_every_boundary() {
    kill_at_every_boundary("sqlite", &KILLS, |dir| {
        dir.join("kill.db").to_str().unwrap().to_owned()
    })
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_POSTGRES_DSN (disposable database)"]
async fn postgres_waits_survive_kill_at_every_boundary() {
    let dsn = std::env::var("RUSTVELLO_POSTGRES_DSN").expect("RUSTVELLO_POSTGRES_DSN");
    kill_at_every_boundary("postgres", &KILLS, |_| dsn.clone()).await;
}

/// Fails if the parts of a suspension or of a signal are committed one by one
/// (a sleep without its entry, a signal nobody is woken for), or if the
/// transaction of the killed process blocks the run for longer than the test.
#[cfg(feature = "mongodb-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set)"]
async fn mongodb_waits_survive_kill_at_every_boundary() {
    let uri = std::env::var("RUSTVELLO_MONGODB_URI").expect("RUSTVELLO_MONGODB_URI");
    kill_at_every_boundary("mongodb", &KILLS, |_| uri.clone()).await;
}

/// Fails if a suspension, a signal or a claim is more than one script.
#[cfg(feature = "redis-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_REDIS_URI (disposable server)"]
async fn redis_waits_survive_kill_at_every_boundary() {
    let uri = std::env::var("RUSTVELLO_REDIS_URI").expect("RUSTVELLO_REDIS_URI");
    kill_at_every_boundary("redis", &REDIS_KILLS, |_| uri.clone()).await;
}

/// Child process body; a no-op unless spawned by the tests above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_kill_child() {
    let Ok(backend) = std::env::var("WAIT_KILL_BACKEND") else {
        return;
    };
    let location = std::env::var("WAIT_KILL_LOCATION").unwrap();
    let app_id = std::env::var("WAIT_KILL_APP").unwrap();
    let app = app(&backend, &location, &app_id).await;
    if let Ok(id) = std::env::var("WAIT_KILL_SIGNAL_TO") {
        let id = InvocationId::from_string(id);
        app.send_signal(&id, "go", "yes").await.unwrap();
        return;
    }
    let runner = app.into_runner().with_num_workers(1).with_idle_sleep(20);
    runner.run().await.unwrap();
}
