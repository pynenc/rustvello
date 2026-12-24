//! Kill test for a concurrency limit on MongoDB.
//!
//! Four runs of a task that may run once at a time, and a worker with two slots: one
//! run works and the others are parked. The worker is killed (SIGKILL) between any
//! two steps of taking a place, starting, parking, ending, giving the place back and
//! waking the next run. There these steps are not one transaction, so a new worker
//! must make up for what is missing.
//!
//! Runs in `make test-fault-mongo`, on a disposable replica set. It takes over a
//! minute: a task that was handed to the dead worker, and a place it had, are left
//! alone for 60 s.
#![cfg(feature = "mongodb-fault-injection")]

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;

const RUNS: u32 = 4;
const DEADLINE: Duration = Duration::from_secs(150);

const KILLS: [&str; 13] = [
    "status.PENDING.before_begin",
    "status.PENDING.status",
    "status.PENDING.queue",
    "status.PENDING.after_commit",
    "park.before_commit",
    "park.after_commit",
    "complete.before_commit",
    "complete.after_commit",
    "complete.wake",
    "wake.after_place",
    "reroute.before_begin",
    "reroute.before_commit",
    "reroute.after_commit",
];

/// One durable line per event: `<what> <run>`.
fn log(dir: &Path, what: &str, run: u32) {
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("events.log"))
        .unwrap();
    log.write_all(format!("{what} {run}\n").as_bytes()).unwrap();
    log.sync_all().unwrap();
}

#[rustvello::task(
    module = "limit_kill",
    concurrency = "task",
    on_concurrency_limit = "wait"
)]
async fn alone(run: u32) -> RustvelloResult<u32> {
    let dir = PathBuf::from(std::env::var("LIMIT_KILL_DIR").unwrap());
    log(&dir, "start", run);
    // Long enough for the other slot to ask for a place and be refused.
    tokio::time::sleep(Duration::from_millis(200)).await;
    log(&dir, "end", run);
    Ok(run)
}

async fn app(uri: &str, app_id: &str) -> RustvelloApp {
    let app = Rustvello::builder()
        .app_id(app_id)
        .max_pending_seconds(3)
        .auto_discover_tasks()
        .heartbeat_interval(1)
        .runner_dead_after_seconds(3)
        .recovery_check_interval(1)
        .mongodb(uri, "rvtest", app_id)
        .build()
        .await
        .unwrap();
    // Without transactions the test would prove the wrong thing.
    app.require_crash_consistent_publication().unwrap();
    app
}

struct Worker(Child);

impl Worker {
    fn spawn(uri: &str, app_id: &str, dir: &Path, failpoint: &str) -> Self {
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "limit_kill_child", "--nocapture"])
            .env("LIMIT_KILL_URI", uri)
            .env("LIMIT_KILL_APP", app_id)
            .env("LIMIT_KILL_DIR", dir)
            .env("RUSTVELLO_MONGO_FAILPOINT", failpoint)
            .env("RUSTVELLO_MONGO_BARRIER_FILE", dir.join("barrier"))
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn();
        Self(child.unwrap())
    }
}

/// `kill` sends SIGKILL.
impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn until(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    let start = Instant::now();
    while !holds().await {
        assert!(start.elapsed() < DEADLINE, "timed out at {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// No run starts while another one works. A kill stops the one that works.
fn assert_one_at_a_time(events: &str, failpoint: &str) {
    let mut works = None;
    for event in events.lines() {
        let (what, run) = event.split_once(' ').unwrap();
        match what {
            "start" => assert_eq!(works.replace(run), None, "{failpoint}:\n{events}"),
            "end" => assert_eq!(works.take(), Some(run), "{failpoint}:\n{events}"),
            _ => works = None,
        }
    }
}

async fn kill_at(uri: &str, app_id: &str, dir: &Path, failpoint: &str) {
    let client = app(uri, app_id).await;
    let task = AloneTask::new();
    let mut runs = Vec::new();
    for run in 0..RUNS {
        let handle = client.submit_call(&task, AloneParams { run }).await;
        runs.push(handle.unwrap().invocation_id().clone());
    }

    let first = Worker::spawn(uri, app_id, dir, failpoint);
    let barrier = dir.join("barrier");
    until(failpoint, async || barrier.exists()).await;
    drop(first);
    log(dir, "killed", 0);

    let _second = Worker::spawn(uri, app_id, dir, "none");
    for run in &runs {
        until(failpoint, async || {
            client.get_status(run).await.unwrap().is_terminal()
        })
        .await;
        let status = client.get_status(run).await.unwrap();
        assert_eq!(status, InvocationStatus::Success, "{failpoint}");

        let mut history = client.state_backend().get_history(run).await.unwrap();
        history.sort_by_key(|entry| entry.status_record.timestamp);
        let history: Vec<InvocationStatus> = history
            .iter()
            .map(|entry| entry.status_record.status)
            .collect();
        assert_eq!(history[0], InvocationStatus::Registered, "{failpoint}");
        assert!(
            history
                .windows(2)
                .all(|step| step[0].can_transition_to(step[1])),
            "{failpoint}: a step is missing: {history:?}"
        );
    }
    let events = std::fs::read_to_string(dir.join("events.log")).unwrap();
    assert_one_at_a_time(&events, failpoint);

    // The last place is given back a moment after the last run has ended.
    let control = client.orchestrator();
    until("the last place", async || {
        let stranger = InvocationId::new();
        control
            .try_acquire_concurrency_slot(
                &stranger,
                Task::task_id(&task),
                Task::config(&task),
                None,
            )
            .await
            .unwrap()
    })
    .await;
}

/// Fails if a kill between two of these steps loses a run (an entry removed before
/// `PENDING`, a parked run that nobody wakes), lets two bodies run together (a place
/// given back too early, or counted apart from being taken), keeps a place for good,
/// or leaves a step out of the history.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set)"]
async fn mongodb_limit_holds_and_no_run_is_lost_at_every_boundary() {
    let uri = std::env::var("RUSTVELLO_MONGODB_URI").expect("RUSTVELLO_MONGODB_URI");
    let dir = tempfile::tempdir().unwrap();
    // All at once: most of the time is waiting.
    let mut cases = tokio::task::JoinSet::new();
    let local = tokio::task::LocalSet::new();
    for (index, failpoint) in KILLS.into_iter().enumerate() {
        let (uri, dir) = (uri.clone(), dir.path().join(index.to_string()));
        let case = async move {
            std::fs::create_dir(&dir).unwrap();
            let app_id = format!("limitkill{}x{index}", std::process::id());
            kill_at(&uri, &app_id, &dir, failpoint).await;
        };
        cases.spawn_local_on(case, &local);
    }
    local
        .run_until(async {
            while let Some(case) = cases.join_next().await {
                case.unwrap();
            }
        })
        .await;
}

/// Child process body; a no-op unless spawned by the test above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn limit_kill_child() {
    let Ok(uri) = std::env::var("LIMIT_KILL_URI") else {
        return;
    };
    let app_id = std::env::var("LIMIT_KILL_APP").unwrap();
    let runner = app(&uri, &app_id).await.into_runner();
    let runner = runner.with_num_workers(2).with_idle_sleep(20);
    runner.run().await.unwrap();
}
