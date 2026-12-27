//! Kill test for saved steps.
//!
//! A workflow charges, ships (a child task) and notifies, each as a step. Its
//! worker is killed (SIGKILL) at every boundary of a step: before the function
//! runs, after its effect and before the save, after the save, and between
//! saving a child's id and submitting the child. A fresh worker finishes the
//! workflow. Whatever the boundary:
//!
//! - a saved step never runs again, so each effect happens once;
//! - the one exception is a step killed after its effect and before its save:
//!   it runs twice, both times with the same key;
//! - there is one child task. Its body follows the rule of every task: killed
//!   while it runs, it runs again, under the same invocation id.
//!
//! SQLite runs in `make test-fault`. PostgreSQL runs in
//! `make test-fault-postgres`, with `RUSTVELLO_POSTGRES_DSN` set to a
//! disposable database. MongoDB runs in `make test-fault-mongo`, on a replica set.
//! Redis runs with `RUSTVELLO_REDIS_URI` set to a disposable server.
#![cfg(all(feature = "sqlite", feature = "fault-injection"))]

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;

/// More than the 60 s after which MongoDB's queue hands out a run again whose worker
/// died before it took the run.
const DEADLINE: Duration = Duration::from_secs(90);

/// Where the worker dies, and the step that then runs twice.
const KILLS: [(&str, Option<&str>); 8] = [
    ("step.charge.before_run", None),
    ("step.charge.before_save", Some("charge")),
    ("step.charge.after_save", None),
    ("step.ship.child_saved", None),
    // After the child was submitted, before anything else.
    ("step.notify.before_run", None),
    ("step.notify.before_save", Some("notify")),
    ("step.notify.after_save", None),
    // No kill: the plain run, as a control.
    ("none", None),
];

static APP: OnceLock<Arc<RustvelloApp>> = OnceLock::new();

/// One durable line per effect: `<what> <key>`.
fn effect(what: &str, key: &str) {
    let path = std::env::var("STEP_KILL_EFFECTS").unwrap();
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    log.write_all(format!("{what} {key}\n").as_bytes()).unwrap();
    log.sync_all().unwrap();
}

#[rustvello::task]
fn ship(order: String) -> String {
    let id = get_invocation_context().unwrap().invocation_id;
    effect("ship", id.as_str());
    format!("parcel {order}")
}

#[rustvello::workflow]
async fn place_order(order: String) -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let payment = root
        .step_with_input_async("charge", &order, |step| {
            effect("charge", &step.key());
            async { Ok("paid".to_owned()) }
        })
        .await?;
    let params = ShipParams {
        order: order.clone(),
    };
    let app = APP.get().expect("app");
    let parcel = app
        .submit_step(&root, "ship", &ShipTask::new(), params)
        .await?;
    let notice = root
        .step_async("notify", |step| {
            effect("notify", &step.key());
            async { Ok("told".to_owned()) }
        })
        .await?;
    let parcel = parcel.wait(Duration::from_millis(20)).await?;
    Ok(format!("{payment}, {parcel}, {notice}"))
}

async fn app(backend: &str, location: &str, app_id: &str) -> RustvelloApp {
    // How long a child that the killed worker had claimed, but not started,
    // waits before another worker may take it.
    let max_pending = std::env::var("STEP_KILL_MAX_PENDING").map_or(3, |s| s.parse().unwrap());
    let builder = Rustvello::builder()
        .app_id(app_id)
        .max_pending_seconds(max_pending)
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
                // The killed worker may have received the child, but not taken it.
                delivery_lease_ms: 3_000,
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

struct Worker(Child);

impl Drop for Worker {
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
    fn worker(&self, failpoint: &str) -> Worker {
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "step_kill_child", "--nocapture"])
            .env("STEP_KILL_BACKEND", self.backend)
            .env("STEP_KILL_LOCATION", &self.location)
            .env("STEP_KILL_APP", &self.app_id)
            .env("STEP_KILL_EFFECTS", self.dir.join("effects.log"))
            .env("RUSTVELLO_FAILPOINT", failpoint)
            .env("RUSTVELLO_BARRIER_FILE", self.dir.join("barrier"))
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        Worker(child)
    }

    async fn run(&self, failpoint: &str, runs_twice: Option<&str>) {
        let client = app(self.backend, &self.location, &self.app_id).await;
        let params = PlaceOrderParams { order: "A1".into() };
        let handle = client
            .submit_call(&PlaceOrderTask::new(), params)
            .await
            .unwrap();
        let id = handle.invocation_id().clone();

        let mut first = self.worker(failpoint);
        if failpoint != "none" {
            let barrier = self.dir.join("barrier");
            until(failpoint, async || barrier.exists()).await;
            first.0.kill().unwrap();
            first.0.wait().unwrap();
            assert_eq!(
                client.get_status(&id).await.unwrap(),
                InvocationStatus::Running
            );
        }
        let _second = (failpoint != "none").then(|| self.worker("none"));
        let finished = async || client.get_status(&id).await.unwrap().is_terminal();
        if tokio::time::timeout(DEADLINE, until(failpoint, finished))
            .await
            .is_err()
        {
            panic!(
                "{failpoint}: not finished\n{}",
                self.describe(&client).await
            );
        }
        assert_eq!(
            client.get_result(&id).await.unwrap().as_deref(),
            Some("\"paid, parcel A1, told\""),
            "{failpoint}"
        );

        let log = std::fs::read_to_string(self.dir.join("effects.log")).unwrap();
        let children = client
            .orchestrator()
            .get_invocations_by_task(Task::task_id(&ShipTask::new()))
            .await
            .unwrap();
        assert_eq!(children.len(), 1, "{failpoint}: one child");
        for (what, key) in [
            ("charge", format!("{id}:step:1")),
            ("ship", children[0].to_string()),
            ("notify", format!("{id}:step:3")),
        ] {
            let keys: Vec<&str> = log
                .lines()
                .filter_map(|line| line.strip_prefix(what)?.strip_prefix(' '))
                .collect();
            let mut times = if runs_twice == Some(what) { 2 } else { 1 };
            // The killed worker may have been running the child as well.
            if what == "ship" && failpoint.starts_with("step.notify") && keys.len() == 2 {
                times = 2;
            }
            assert_eq!(keys, vec![key.as_str(); times], "{failpoint}: {what}");
        }
    }
}

impl Case {
    /// Every invocation with its history, for a run that did not finish.
    async fn describe(&self, client: &RustvelloApp) -> String {
        let mut out = std::fs::read_to_string(self.dir.join("effects.log")).unwrap_or_default();
        for task in [
            Task::task_id(&PlaceOrderTask::new()),
            Task::task_id(&ShipTask::new()),
        ] {
            let ids = client.orchestrator().get_invocations_by_task(task).await;
            for id in ids.unwrap() {
                out.push_str(&format!("{task} {id}\n"));
                for entry in client.state_backend().get_history(&id).await.unwrap() {
                    let record = entry.status_record;
                    out.push_str(&format!("  {} {}\n", record.timestamp, record.status));
                }
            }
        }
        out
    }
}

async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let start = Instant::now();
    while !done().await {
        assert!(start.elapsed() < DEADLINE * 2, "timed out at {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Every boundary at once: most of the time is waiting for a dead worker to
/// be noticed.
async fn kill_at_every_boundary(backend: &'static str, location: impl Fn(&Path) -> String) {
    let dir = tempfile::tempdir().unwrap();
    let mut cases = tokio::task::JoinSet::new();
    let local = tokio::task::LocalSet::new();
    for (index, (failpoint, runs_twice)) in KILLS.into_iter().enumerate() {
        let dir = dir.path().join(index.to_string());
        std::fs::create_dir(&dir).unwrap();
        let case = Case {
            backend,
            location: location(&dir),
            app_id: format!("stepkill{}x{index}", std::process::id()),
            dir,
        };
        cases.spawn_local_on(async move { case.run(failpoint, runs_twice).await }, &local);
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
async fn sqlite_saved_steps_survive_kill_at_every_boundary() {
    kill_at_every_boundary("sqlite", |dir| {
        dir.join("kill.db").to_str().unwrap().to_owned()
    })
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_POSTGRES_DSN (disposable database)"]
async fn postgres_saved_steps_survive_kill_at_every_boundary() {
    let dsn = std::env::var("RUSTVELLO_POSTGRES_DSN").expect("RUSTVELLO_POSTGRES_DSN");
    kill_at_every_boundary("postgres", |_| dsn.clone()).await;
}

/// Fails if a step is saved outside the check of its attempt, or if saving a
/// child's id and submitting the child can create two children.
#[cfg(feature = "mongodb")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set)"]
async fn mongodb_saved_steps_survive_kill_at_every_boundary() {
    let uri = std::env::var("RUSTVELLO_MONGODB_URI").expect("RUSTVELLO_MONGODB_URI");
    kill_at_every_boundary("mongodb", |_| uri.clone()).await;
}

/// Fails if a step is saved outside the check of its attempt, or if saving a
/// child's id and submitting the child can create two children.
#[cfg(feature = "redis")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_REDIS_URI (disposable server)"]
async fn redis_saved_steps_survive_kill_at_every_boundary() {
    let uri = std::env::var("RUSTVELLO_REDIS_URI").expect("RUSTVELLO_REDIS_URI");
    kill_at_every_boundary("redis", |_| uri.clone()).await;
}

/// Child worker process body; a no-op unless spawned by the tests above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn step_kill_child() {
    let Ok(backend) = std::env::var("STEP_KILL_BACKEND") else {
        return;
    };
    let location = std::env::var("STEP_KILL_LOCATION").unwrap();
    let app_id = std::env::var("STEP_KILL_APP").unwrap();
    let submitter = app(&backend, &location, &app_id).await;
    assert!(APP.set(Arc::new(submitter)).is_ok());
    let runner = app(&backend, &location, &app_id).await.into_runner();
    let runner = runner.with_num_workers(2).with_idle_sleep(20);
    runner.run().await.unwrap();
}
