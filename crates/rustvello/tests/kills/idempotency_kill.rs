//! Kill test for the at-least-once contract and the idempotency-key pattern
//! (roadmap M2.4, `docs/idempotency.md`).
//!
//! A worker process performs two side effects and is then killed (SIGKILL)
//! before it can record the result:
//!
//! * a plain effect (append a line to a log), which is **not** idempotent;
//! * a keyed effect guarded by the invocation id (create a ledger entry named
//!   after the invocation id only if it does not exist yet).
//!
//! A replacement worker recovers the invocation and runs the body again.
//! The test asserts what the guide promises: the body ran twice with the same
//! invocation id (at least once, not exactly once), the plain effect happened
//! twice, the keyed effect happened once, and the invocation has one result.
//!
//! A second test covers the submission side: `submit_call_with_key` turns
//! repeated submissions of one key into one invocation.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_test_suite::whole::WholeState;

use crate::common::{append, child, role, until, Place, Process};

fn task_id() -> TaskId {
    TaskId::new("m24_kill", "charge")
}

async fn app(place: &Place, effects_dir: Option<PathBuf>, hang: bool) -> RustvelloApp {
    let builder = place
        .builder()
        .heartbeat_interval(1)
        .runner_dead_after_seconds(3)
        .recovery_check_interval(1);
    let mut app = builder.build().await.unwrap();
    let body: rustvello_core::task::TaskFn = Arc::new(move |_| {
        let context = get_invocation_context().expect("runner context");
        let invocation_id = context.invocation_id.to_string();
        if let Some(dir) = &effects_dir {
            // Plain side effect: one line per execution of the body.
            let line = format!("{invocation_id} {}", std::process::id());
            append(&dir.join("plain.log"), &line);
            // Keyed side effect: the invocation id is the idempotency key, and
            // "create only if absent" makes a repeated execution a no-op.
            let key = dir.join(format!("ledger-{invocation_id}-charge"));
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&key)
            {
                Ok(mut entry) => {
                    writeln!(entry, "charged by {}", std::process::id()).unwrap();
                    entry.sync_all().unwrap();
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => panic!("ledger write failed: {e}"),
            }
            if hang {
                // Both effects are durable; die before the result is recorded.
                std::fs::write(dir.join("barrier"), b"").unwrap();
                loop {
                    std::thread::park();
                }
            }
        }
        Ok("\"charged\"".into())
    });
    let mut config = TaskConfig::default();
    config.blocking = true;
    app.register_task(task_id(), config, body).unwrap();
    app
}

/// Its first task hangs after the effects when its role is `hang`.
fn worker(place: &Place, role: &str) -> Process {
    place.start(child!(idempotency_child), role, "")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn killed_worker_body_runs_again_and_keyed_effect_applies_once() {
    let place = Place::new("sqlite", None);
    let client = app(&place, None, false).await;
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();

    let first = worker(&place, "hang");
    first.kill_at(&place.barrier(), "both effects").await;
    assert_eq!(
        client.get_status(&id).await.unwrap(),
        InvocationStatus::Running,
        "the killed worker never recorded a result"
    );

    let _replacement = worker(&place, "work");
    until("the recovered invocation succeeds", async || {
        client.get_status(&id).await.unwrap() == InvocationStatus::Success
    })
    .await;

    // At least once: the body ran again, with the same invocation id.
    let plain = std::fs::read_to_string(place.dir.join("plain.log")).unwrap();
    let runs: Vec<(&str, &str)> = plain
        .lines()
        .map(|line| line.split_once(' ').unwrap())
        .collect();
    assert_eq!(
        runs.len(),
        2,
        "plain effect ran once per execution: {runs:?}"
    );
    assert!(runs.iter().all(|(inv, _)| *inv == id.as_str()));
    assert_ne!(runs[0].1, runs[1].1, "two different worker processes");

    // The keyed effect was applied once, by the killed worker.
    let ledger: Vec<_> = std::fs::read_dir(&place.dir)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            name.starts_with("ledger-").then_some(name)
        })
        .collect();
    assert_eq!(ledger, vec![format!("ledger-{id}-charge")]);
    let entry = std::fs::read_to_string(place.dir.join(&ledger[0])).unwrap();
    assert_eq!(entry.trim(), format!("charged by {}", runs[0].1));

    // One logical result, recorded after a recovery.
    assert_eq!(
        client.get_result(&id).await.unwrap().as_deref(),
        Some("\"charged\"")
    );
    let history = client.state_backend().get_history(&id).await.unwrap();
    assert!(history
        .iter()
        .any(|h| h.status_record.status == InvocationStatus::RunningRecovery));
    let successes = history
        .iter()
        .filter(|h| h.status_record.status == InvocationStatus::Success)
        .count();
    assert_eq!(successes, 1);
}

/// Child worker process body; a no-op unless spawned by the test above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idempotency_child() {
    let Some(place) = Place::told() else {
        return;
    };
    let hang = role() == "hang";
    let runner = app(&place, Some(place.dir.clone()), hang)
        .await
        .into_runner();
    let runner = runner.with_num_workers(1).with_idle_sleep(20);
    runner.run().await.unwrap();
}

#[rustvello::task]
fn place_order(order: String, amount: u32) -> String {
    format!("{order}:{amount}")
}

#[tokio::test]
async fn keyed_submission_creates_one_invocation_per_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("keys.db");
    let app = Rustvello::builder()
        .app_id("m24keys")
        .sqlite(db.to_str().unwrap(), "m24keys")
        .auto_discover_tasks()
        .build()
        .await
        .unwrap();
    let task = PlaceOrderTask::new();
    let params = || PlaceOrderParams {
        order: "order-42".into(),
        amount: 10,
    };

    let first = app
        .submit_call_with_key("order-42", &task, params(), None)
        .await
        .unwrap();
    // A client retry after a lost acknowledgement, or a redelivered webhook.
    let again = app
        .submit_call_with_key("order-42", &task, params(), None)
        .await
        .unwrap();
    assert_eq!(first.invocation_id(), again.invocation_id());
    assert_eq!(
        first.invocation_id(),
        &InvocationId::from_key(Task::task_id(&task), "order-42")
    );

    // The same key with other arguments is rejected, not silently merged.
    let conflicting = app
        .submit_call_with_key(
            "order-42",
            &task,
            PlaceOrderParams {
                order: "order-42".into(),
                amount: 11,
            },
            None,
        )
        .await;
    assert!(conflicting.is_err());

    // Another key is another invocation.
    let other = app
        .submit_call_with_key("order-43", &task, params(), None)
        .await
        .unwrap();
    assert_ne!(first.invocation_id(), other.invocation_id());

    let runner = app.into_runner().with_num_workers(1);
    while runner.run_one().await.unwrap() {}
    assert_eq!(
        first.wait(Duration::from_millis(10)).await.unwrap(),
        "order-42:10"
    );
}
