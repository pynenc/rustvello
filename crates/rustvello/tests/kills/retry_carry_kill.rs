//! Kill test for the `Retry` carry: a worker saves the carry, then dies
//! (SIGKILL) before it records the Retry status.
//!
//! The carry is written before the Retry status, so the invocation is left
//! `RUNNING` with the carry already stored. A fresh worker recovers it and the
//! re-run reads that carry: progress the dead attempt handed over is not lost.

use std::path::PathBuf;
use std::sync::Arc;

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello::Retry;

use crate::common::{append, child, until, Place, Process};

fn task_id() -> TaskId {
    TaskId::new("carry_kill", "paged")
}

/// With `attempts` the task writes them to that file.
async fn app(place: &Place, attempts: Option<PathBuf>) -> RustvelloApp {
    let builder = place
        .builder()
        .heartbeat_interval(1)
        .runner_dead_after_seconds(3)
        .recovery_check_interval(1);
    let mut app = builder.build().await.unwrap();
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
            let shown = carry
                .as_ref()
                .map_or_else(|| "null".to_owned(), ToString::to_string);
            append(path, &format!("{} {shown}", context.num_retries));
        }
        match carry {
            None => Err(Retry::new().carry(serde_json::json!({"cursor": 7})).into()),
            Some(carry) => Ok(carry.to_string()),
        }
    });
    app.register_task(task_id(), config, body).unwrap();
    app
}

fn attempts_of(place: &Place) -> PathBuf {
    place.dir.join("attempts.log")
}

fn worker(place: &Place, point: &str) -> Process {
    place.start(child!(retry_carry_child), "work", point)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn carry_saved_before_a_kill_reaches_the_recovered_attempt() {
    let place = Place::new("sqlite", None);
    let client = app(&place, None).await;
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();

    // The first worker parks right after saving the carry, and dies there.
    let point = "retry.carry_saved";
    let first = worker(&place, point);
    first.kill_at(&place.barrier(), point).await;

    assert_eq!(
        client.get_status(&id).await.unwrap(),
        InvocationStatus::Running
    );
    let stored = client.state_backend().get_retry_carry(&id).await.unwrap();
    assert_eq!(stored, Some(Payload::inline(r#"{"cursor":7}"#)));

    // A fresh worker recovers the dead worker's invocation and re-runs it.
    let _second = worker(&place, "");
    until("the run succeeds", async || {
        client.get_status(&id).await.unwrap() == InvocationStatus::Success
    })
    .await;

    let lines = std::fs::read_to_string(attempts_of(&place)).unwrap();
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
    let Some(place) = Place::told() else {
        return;
    };
    let runner = app(&place, Some(attempts_of(&place))).await.into_runner();
    let runner = runner.with_num_workers(1).with_idle_sleep(20);
    runner.run().await.unwrap();
}
