//! Kill test for the `Retry` carry: a worker saves the carry, then dies
//! (SIGKILL) before it records the Retry status.
//!
//! The carry is written before the Retry status, so the invocation is left
//! `RUNNING` with the carry already stored. A fresh worker recovers it and the
//! re-run reads that carry: progress the dead attempt handed over is not lost.
#![cfg(feature = "sqlite-fault-injection")]

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello::Retry;

const DEADLINE: Duration = Duration::from_secs(30);

fn task_id() -> TaskId {
    TaskId::new("carry_kill", "paged")
}

async fn app(db: &Path, attempts: Option<PathBuf>) -> RustvelloApp {
    let mut app = Rustvello::builder()
        .app_id("carrykill")
        .sqlite(db.to_str().unwrap(), "carrykill")
        .heartbeat_interval(1)
        .runner_dead_after_seconds(1)
        .recovery_check_interval(1)
        .build()
        .await
        .unwrap();
    let mut config = TaskConfig::default();
    config.blocking = true;
    config.max_retries = 3;
    let body: rustvello_core::task::TaskFn = Arc::new(move |_| {
        let context = get_invocation_context().expect("runner context");
        // A blocking body runs off the async runtime, so it may block on it.
        let carry = tokio::runtime::Handle::current()
            .block_on(context.retry_carry())
            .unwrap();
        if let Some(path) = &attempts {
            // One line per attempt, fsynced so a kill cannot lose it.
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .unwrap();
            let shown = carry
                .as_ref()
                .map_or_else(|| "null".to_owned(), ToString::to_string);
            writeln!(file, "{} {shown}", context.num_retries).unwrap();
            file.sync_all().unwrap();
        }
        match carry {
            None => Err(Retry::new().carry(serde_json::json!({"cursor": 7})).into()),
            Some(carry) => Ok(carry.to_string()),
        }
    });
    app.register_task(task_id(), config, body).unwrap();
    app
}

struct Worker(Child);

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_worker(dir: &Path, failpoint: Option<&str>) -> Worker {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "retry_carry_child", "--nocapture"])
        .env("CARRY_KILL_DIR", dir)
        .env("RUSTVELLO_BARRIER_FILE", dir.join("barrier"))
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if let Some(point) = failpoint {
        command.env("RUSTVELLO_FAILPOINT", point);
    }
    Worker(command.spawn().unwrap())
}

async fn wait_until(what: &str, mut ready: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ready() {
        assert!(start.elapsed() < DEADLINE, "never reached: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn carry_saved_before_a_kill_reaches_the_recovered_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("carry.db");
    let attempts = dir.path().join("attempts.log");
    let client = app(&db, None).await;
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();

    // The first worker parks right after saving the carry, and dies there.
    let mut first = spawn_worker(dir.path(), Some("retry.carry_saved"));
    let barrier = dir.path().join("barrier");
    wait_until("carry saved", || barrier.exists()).await;
    first.0.kill().unwrap();
    first.0.wait().unwrap();

    assert_eq!(
        client.get_status(&id).await.unwrap(),
        InvocationStatus::Running
    );
    let stored = client.state_backend().get_retry_carry(&id).await.unwrap();
    assert_eq!(stored, Some(Payload::inline(r#"{"cursor":7}"#)));

    // A fresh worker recovers the dead worker's invocation and re-runs it.
    let _second = spawn_worker(dir.path(), None);
    let start = Instant::now();
    while client.get_status(&id).await.unwrap() != InvocationStatus::Success {
        assert!(start.elapsed() < DEADLINE, "never succeeded");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let lines = std::fs::read_to_string(&attempts).unwrap();
    let lines: Vec<&str> = lines.lines().collect();
    assert_eq!(
        lines,
        vec!["0 null", r#"0 {"cursor":7}"#],
        "the re-run read the carry"
    );
    assert_eq!(
        client.get_result(&id).await.unwrap().as_deref(),
        Some(r#"{"cursor":7}"#)
    );
}

/// Child worker process body; a no-op unless spawned by the test above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_carry_child() {
    let Ok(dir) = std::env::var("CARRY_KILL_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let runner = app(&dir.join("carry.db"), Some(dir.join("attempts.log")))
        .await
        .into_runner()
        .with_num_workers(1)
        .with_idle_sleep(20);
    runner.run().await.unwrap();
}
