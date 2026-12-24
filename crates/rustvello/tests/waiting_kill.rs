//! Kill test for tasks that wait for other runs.
//!
//! A worker with one slot holds a chain: a run waits for a run that waits for a
//! run, the last two in lent slots. The worker is killed (SIGKILL) while the last
//! one works. Recovery must find all three, though two belonged to lent slots, and
//! a fresh worker with one slot must finish them.
#![cfg(feature = "sqlite")]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;

const APP_ID: &str = "waiting-kill";
const DEADLINE: Duration = Duration::from_secs(120);
const POLL: Duration = Duration::from_millis(20);
const DEPTH: u32 = 2;

/// The same id each time the waiting run is executed, so it is submitted once.
fn key_below(waiter: &InvocationId) -> String {
    format!("below-{waiter}")
}

/// Waits for a run that waits for a run, `depth` times. The last one hangs the first
/// time it is executed.
#[rustvello::task(module = "waiting_kill")]
async fn chain(depth: u32) -> RustvelloResult<u32> {
    let dir = PathBuf::from(std::env::var("WAITING_KILL_DIR").unwrap());
    if depth == 0 {
        let first_time = std::fs::File::create_new(dir.join("barrier")).is_ok();
        if first_time {
            std::future::pending::<()>().await;
        }
        return Ok(0);
    }
    let app = app(&dir).await;
    let waiter = get_invocation_context().unwrap().invocation_id;
    let depth = depth - 1;
    let below = app
        .submit_call_with_key(
            &key_below(&waiter),
            &ChainTask::new(),
            ChainParams { depth },
            // Each execution has a trace of its own, and the trace is part of
            // what must be the same when a key is submitted again.
            Some(TraceContextCarrier::default()),
        )
        .await?;
    Ok(below.wait(POLL).await? + 1)
}

async fn app(dir: &Path) -> RustvelloApp {
    Rustvello::builder()
        .app_id(APP_ID)
        .max_pending_seconds(3)
        .auto_discover_tasks()
        .heartbeat_interval(1)
        .runner_dead_after_seconds(3)
        .recovery_check_interval(1)
        .sqlite(dir.join("kill.db").to_str().unwrap(), APP_ID)
        .build()
        .await
        .unwrap()
}

struct Worker(Child);

impl Worker {
    fn spawn(dir: &Path) -> Self {
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "waiting_kill_child", "--nocapture"])
            .env("WAITING_KILL_DIR", dir)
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
        assert!(start.elapsed() < DEADLINE, "too late: {what}");
        tokio::time::sleep(POLL).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_chain_survives_the_kill_of_its_worker() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let client = app(dir).await;
    let task = ChainTask::new();
    let params = ChainParams { depth: DEPTH };
    let top = client.submit_call(&task, params).await.unwrap();
    let mut runs = vec![top.invocation_id().clone()];
    for _ in 0..DEPTH {
        let key = key_below(&runs[runs.len() - 1]);
        runs.push(InvocationId::from_key(Task::task_id(&task), &key));
    }

    let first = Worker::spawn(dir);
    let barrier = dir.join("barrier");
    until("the last run works", async || barrier.exists()).await;
    for run in &runs {
        let status = client.get_status(run).await.unwrap();
        assert_eq!(status, InvocationStatus::Running, "{run}");
    }
    drop(first);

    let _second = Worker::spawn(dir);
    until("the chain ends", async || {
        let status = client.get_status(&runs[0]).await.unwrap();
        status.is_terminal()
    })
    .await;
    assert_eq!(top.result().await.unwrap(), DEPTH);
    let control = client.orchestrator();
    for run in &runs {
        let status = client.get_status(run).await.unwrap();
        assert_eq!(status, InvocationStatus::Success, "{run}");
        let waiters = control.get_waiters(run).await.unwrap();
        assert!(waiters.is_empty(), "{run} is still waited for");
    }
}

/// Child process body; a no-op unless spawned by the test above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_kill_child() {
    let Ok(dir) = std::env::var("WAITING_KILL_DIR") else {
        return;
    };
    let runner = app(Path::new(&dir)).await.into_runner();
    let runner = runner.with_num_workers(1).with_idle_sleep(20);
    runner.run().await.unwrap();
}
