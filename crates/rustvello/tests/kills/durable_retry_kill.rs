//! Kill test for durable retry backoff (roadmap M2.2).
//!
//! A worker process fails the first attempt, commits a Retry with a backoff
//! delay and is killed (SIGKILL) during the backoff. Two fresh worker
//! processes then compete for the invocation. The retry must fire exactly
//! once, and not before the delay: the not-before time lives in the backend,
//! not in the dead worker's memory.
//!
//! SQLite and Celler run in `make test`. PostgreSQL runs when `RUSTVELLO_POSTGRES_DSN`
//! points at a disposable database:
//! `cargo test -p rustvello --features sqlite,postgres --test kills -- --ignored postgres_retry`.
//! MongoDB runs in `make test-fault-mongo`, on a replica set.
//! Redis runs with `RUSTVELLO_REDIS_URI` set to a disposable server.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_test_suite::whole::WholeState;

#[cfg(any(feature = "postgres", feature = "mongodb", feature = "redis"))]
use crate::common::server;
use crate::common::{append, child, until, Place, Process};
#[cfg(feature = "celler")]
use crate::keeper::Keeper;

/// Long enough to see the failure and kill the worker on a slow machine.
const DELAY_MS: u64 = 3_000;

fn task_id() -> TaskId {
    TaskId::new("m2_kill", "flaky")
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
}

fn task_config() -> TaskConfig {
    let mut config = TaskConfig::default();
    config.max_retries = 3;
    config.retry_delay_ms = DELAY_MS;
    config.retry_jitter = RetryJitter::None;
    config
}

/// With `attempts` the task writes them to that file.
async fn app(place: &Place, attempts: Option<PathBuf>) -> RustvelloApp {
    let builder = place.builder().heartbeat_interval(1);
    let mut app = builder.build().await.unwrap();
    // Without it the test would prove the wrong thing.
    app.require_crash_consistent_publication().unwrap();
    let body: rustvello_core::task::TaskFn = Arc::new(move |_| {
        let context = get_invocation_context().expect("runner context");
        if let Some(path) = &attempts {
            // "<num_retries> <epoch-ms>"
            append(path, &format!("{} {}", context.num_retries, now_ms()));
        }
        if context.num_retries == 0 {
            Err(RustvelloError::TaskExecution {
                error_type: "Flaky".into(),
                message: "first attempt fails".into(),
                traceback: None,
                error_types: Vec::new(),
            })
        } else {
            Ok("\"recovered\"".into())
        }
    });
    app.register_task(task_id(), task_config(), body).unwrap();
    app
}

fn attempts_of(place: &Place) -> PathBuf {
    place.dir.join("attempts.log")
}

fn worker(place: &Place) -> Process {
    place.start(child!(durable_retry_child), "work", "")
}

fn read_attempts(path: &Path) -> Vec<(u32, u128)> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| {
            let (retries, at) = line.split_once(' ').unwrap();
            (retries.parse().unwrap(), at.parse().unwrap())
        })
        .collect()
}

async fn wait_for(client: &RustvelloApp, id: &InvocationId, wanted: InvocationStatus) {
    until(&format!("{id} is {wanted}"), async || {
        client.get_status(id).await.unwrap() == wanted
    })
    .await;
}

async fn kill_worker_during_backoff(backend: &str, server: Option<&str>) {
    let place = Place::new(backend, server);
    let attempts = attempts_of(&place);
    let client = app(&place, None).await;
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();

    let first = worker(&place);
    wait_for(&client, &id, InvocationStatus::Retry).await;
    first.kill();
    let killed_at = now_ms();

    let failed = read_attempts(&attempts);
    assert_eq!(failed.len(), 1, "exactly one attempt before the kill");
    let failed_at = failed[0].1;

    // Replacement workers compete for the delayed retry.
    let _second = worker(&place);
    let _third = worker(&place);
    // Still backing off shortly after the kill (if the delay has not passed).
    if now_ms() + 300 < failed_at + u128::from(DELAY_MS) {
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            client.get_status(&id).await.unwrap(),
            InvocationStatus::Retry
        );
        assert_eq!(read_attempts(&attempts).len(), 1);
    }
    wait_for(&client, &id, InvocationStatus::Success).await;
    // Give a duplicate delivery a chance to show up before judging.
    tokio::time::sleep(Duration::from_millis(1_000)).await;

    let all = read_attempts(&attempts);
    assert_eq!(all.len(), 2, "retry fired exactly once: {all:?}");
    let (retries, retried_at) = all[1];
    assert_eq!(retries, 1);
    assert!(
        retried_at >= failed_at + u128::from(DELAY_MS),
        "retry fired {} ms after the failure, before the {DELAY_MS} ms backoff",
        retried_at - failed_at
    );
    assert!(
        retried_at <= failed_at + u128::from(DELAY_MS) + 30_000,
        "retry fired {} ms after the failure",
        retried_at - failed_at
    );
    assert!(
        killed_at < failed_at + u128::from(DELAY_MS),
        "kill happened during backoff"
    );
    let history = client.state_backend().get_history(&id).await.unwrap();
    let retries_recorded = history
        .iter()
        .filter(|h| h.status_record.status == InvocationStatus::Retry)
        .count();
    assert_eq!(retries_recorded, 1);
    let result = client.get_result(&id).await.unwrap();
    assert_eq!(result.as_deref(), Some("\"recovered\""));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_retry_survives_worker_kill_during_backoff_and_fires_once() {
    kill_worker_during_backoff("sqlite", None).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_POSTGRES_DSN (disposable database)"]
async fn postgres_retry_survives_worker_kill_during_backoff_and_fires_once() {
    let server = server("RUSTVELLO_POSTGRES_DSN");
    kill_worker_during_backoff("postgres", Some(&server)).await;
}

/// Fails if the delay is committed after the `RETRY` status (a kill would lose it),
/// or if it is kept by the worker's clock and not by the stored time.
#[cfg(feature = "mongodb")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set)"]
async fn mongodb_retry_survives_worker_kill_during_backoff_and_fires_once() {
    let server = server("RUSTVELLO_MONGODB_URI");
    kill_worker_during_backoff("mongodb", Some(&server)).await;
}

/// Fails if the delay is committed after the `RETRY` status (a kill would lose it),
/// or if it is kept by the worker's clock and not by the stored time.
#[cfg(feature = "redis")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_REDIS_URI (disposable server)"]
async fn redis_retry_survives_worker_kill_during_backoff_and_fires_once() {
    let server = server("RUSTVELLO_REDIS_URI");
    kill_worker_during_backoff("redis", Some(&server)).await;
}

/// Fails if the delay is committed after the `RETRY` status (a kill would lose it),
/// or if it is kept by the worker's clock and not by the stored time.
#[cfg(feature = "celler")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_retry_survives_worker_kill_during_backoff_and_fires_once() {
    let keeper = Keeper::start().await;
    kill_worker_during_backoff("celler", Some(&keeper.address)).await;
    keeper.stop().await;
}

/// Child worker process body; a no-op unless spawned by the tests above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_retry_child() {
    let Some(place) = Place::told() else {
        return;
    };
    let runner = app(&place, Some(attempts_of(&place))).await.into_runner();
    let runner = runner.with_num_workers(2).with_idle_sleep(20);
    runner.run().await.unwrap();
}
