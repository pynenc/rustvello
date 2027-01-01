//! Shared tests of what several workers agree on through the store: who gave a sign of
//! life, whose turn a service is, and which runs are lost.
//!
//! They run as part of the orchestrator suite. The times are those of the store, so no
//! test expects two calls to be fast.

use std::time::Duration;

use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::page::{ActiveRunnerFilter, PageSize, SinceCursor};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::InvocationStatus;
use tokio::time::Instant;

use crate::helpers::test_task_id;

/// Longer than any test.
const HOUR: Duration = Duration::from_secs(3600);

/// Longer than the times of two calls may be rounded.
const MOMENT: Duration = Duration::from_millis(5);

fn workers(names: &[&str]) -> Vec<RunnerId> {
    names.iter().map(|name| RunnerId::from(*name)).collect()
}

async fn sign_of_life(orch: &dyn InvocationControlBackend, name: &str) {
    orch.register_heartbeat(&RunnerId::from(name), true)
        .await
        .unwrap();
}

async fn take(
    orch: &dyn InvocationControlBackend,
    service: &str,
    worker: &str,
    hold: Duration,
) -> bool {
    orch.take_turn(service, &RunnerId::from(worker), hold)
        .await
        .unwrap()
}

/// The workers with a sign of life in this stretch of time, two on a page.
async fn seen_within(
    orch: &dyn InvocationControlBackend,
    seen_within: Duration,
    can_run_atomic_service: Option<bool>,
) -> Vec<String> {
    let filter = ActiveRunnerFilter {
        seen_within,
        can_run_atomic_service,
    };
    let mut names = Vec::new();
    let mut after = None;
    loop {
        let page = orch
            .list_active_runners(&filter, after.as_ref(), PageSize::new(2))
            .await
            .unwrap();
        assert!(page.items.len() <= 2, "a page of 2");
        let found = page.items.iter().map(|runner| runner.runner_id.to_string());
        names.extend(found);
        after = page.next;
        if after.is_none() {
            return names;
        }
    }
}

/// A run that `worker` brought into the last of `statuses`.
async fn run_of(
    orch: &dyn InvocationControlBackend,
    worker: &str,
    statuses: &[InvocationStatus],
) -> InvocationId {
    let call = CallDTO::new(test_task_id("work"), SerializedArguments::default());
    let id = orch.register_invocation(&call).await.unwrap();
    for status in statuses {
        orch.set_invocation_status(&id, *status, Some(&RunnerId::from(worker)))
            .await
            .unwrap();
    }
    id
}

/// Workers come by id, byte by byte, and only those that were asked for.
pub async fn test_active_runner_pages(orch: &dyn InvocationControlBackend) {
    let whole = ["worker-B", "worker-a", "worker-c"];
    orch.register_heartbeats(&workers(&["worker-c", "worker-B", "worker-a"]), true)
        .await
        .unwrap();
    let slots = ["worker-a/1", "worker-a/2"];
    orch.register_heartbeats(&workers(&slots), false)
        .await
        .unwrap();
    orch.register_heartbeats(&[], true).await.unwrap();

    let all = [
        "worker-B",
        "worker-a",
        "worker-a/1",
        "worker-a/2",
        "worker-c",
    ];
    assert_eq!(seen_within(orch, HOUR, None).await, all);
    assert_eq!(seen_within(orch, HOUR, Some(true)).await, whole);
    assert_eq!(seen_within(orch, HOUR, Some(false)).await, slots);

    // Of those that are asked for, without the others.
    let asked = workers(&["worker-a/1", "nobody", "worker-B"]);
    let mut signs = orch.signs_of_life(&asked).await.unwrap();
    signs.sort_by(|a, b| a.runner_id.as_str().cmp(b.runner_id.as_str()));
    let found: Vec<_> = signs
        .iter()
        .map(|worker| (worker.runner_id.as_str(), worker.can_run_atomic_service))
        .collect();
    assert_eq!(found, [("worker-B", true), ("worker-a/1", false)]);
    assert!(orch.signs_of_life(&[]).await.unwrap().is_empty());

    tokio::time::sleep(MOMENT * 10).await;
    let recent = seen_within(orch, MOMENT, None).await;
    assert!(recent.is_empty(), "quiet for ten times as long: {recent:?}");
}

/// One worker has the turn of a service, until its time is over.
pub async fn test_take_turn(orch: &dyn InvocationControlBackend) {
    assert!(take(orch, "purge", "first", HOUR).await);
    assert!(!take(orch, "purge", "second", HOUR).await);
    assert!(take(orch, "purge", "first", HOUR).await, "it has the turn");
    assert!(take(orch, "triggers", "second", HOUR).await, "another one");

    assert!(take(orch, "recovery", "first", MOMENT).await);
    tokio::time::sleep(MOMENT * 4).await;
    assert!(take(orch, "recovery", "second", HOUR).await, "it is over");
    assert!(!take(orch, "recovery", "first", HOUR).await, "it was lost");

    let asked = tokio::join!(
        take(orch, "sweep", "worker-1", HOUR),
        take(orch, "sweep", "worker-2", HOUR),
        take(orch, "sweep", "worker-3", HOUR),
        take(orch, "sweep", "worker-4", HOUR),
    );
    let turns = [asked.0, asked.1, asked.2, asked.3];
    let winners = turns.iter().filter(|turn| **turn).count();
    assert_eq!(winners, 1, "all at once: {turns:?}");
}

/// A worker that stops says goodbye: nobody waits until its time is over.
pub async fn test_leave(orch: &dyn InvocationControlBackend) {
    for name in ["leaves", "leaves/1", "stays"] {
        sign_of_life(orch, name).await;
    }
    assert!(take(orch, "purge", "leaves", HOUR).await);
    assert!(take(orch, "triggers", "stays", HOUR).await);

    for _ in 0..2 {
        orch.leave(&workers(&["leaves", "leaves/1"])).await.unwrap();
        assert_eq!(seen_within(orch, HOUR, None).await, ["stays"]);
    }
    orch.leave(&[]).await.unwrap();
    assert!(take(orch, "purge", "stays", HOUR).await, "free at once");
    assert!(!take(orch, "triggers", "leaves", HOUR).await);
}

/// Workers of long ago are forgotten, a few at a time, the oldest first; but not one
/// that a stored run names.
pub async fn test_forget_runners(orch: &dyn InvocationControlBackend) {
    run_of(orch, "busy", &[InvocationStatus::Pending]).await;
    for name in ["busy", "gone-1", "gone-2"] {
        sign_of_life(orch, name).await;
        tokio::time::sleep(MOMENT).await;
    }
    let forget = |older, most| async move { orch.forget_runners(older, most).await.unwrap() };
    assert_eq!(forget(HOUR, 10).await, 0, "all were there just now");
    assert_eq!(forget(Duration::ZERO, 1).await, 1);
    assert_eq!(seen_within(orch, HOUR, None).await, ["busy", "gone-2"]);
    assert_eq!(forget(Duration::ZERO, 10).await, 1);
    assert_eq!(seen_within(orch, HOUR, None).await, ["busy"]);
}

/// Lost runs come in pages, the longest in their status first. A caller that goes on
/// behind the last line misses none, also when it could not recover some.
pub async fn test_stale_run_pages(orch: &dyn InvocationControlBackend) {
    use InvocationStatus::{Pending, Running};

    let mut taken = Vec::new();
    for _ in 0..5 {
        taken.push(run_of(orch, "lost", &[Pending]).await);
        tokio::time::sleep(MOMENT).await;
    }
    run_of(orch, "lost", &[]).await;
    run_of(orch, "lost", &[Pending, Running]).await;

    let fresh = orch.stale_runs(Pending, HOUR, None, PageSize::MAX).await;
    let fresh = fresh.unwrap();
    assert!(fresh.items.is_empty() && fresh.next.is_none(), "{fresh:?}");
    let mut found = Vec::new();
    let mut after: Option<SinceCursor> = None;
    loop {
        let page = orch
            .stale_runs(Pending, Duration::ZERO, after.as_ref(), PageSize::new(2))
            .await
            .unwrap();
        assert!(page.items.len() <= 2, "a page of 2");
        found.extend(page.items.into_iter().map(|run| run.invocation_id));
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    assert_eq!(found, taken);
}

/// A run is lost when its worker has been quiet for too long, however long the run
/// takes. A worker that gave no sign of life yet counts from the start of the run.
pub async fn test_stale_runs_of_quiet_workers(orch: &dyn InvocationControlBackend) {
    use InvocationStatus::{Pending, Running};
    const QUIET: Duration = Duration::from_millis(200);
    const TRIES: usize = 50;

    let mut runs = Vec::new();
    for worker in ["never", "quiet", "lively"] {
        runs.push(run_of(orch, worker, &[Pending, Running]).await);
    }
    sign_of_life(orch, "quiet").await;
    tokio::time::sleep(QUIET + MOMENT).await;
    for _ in 0..TRIES {
        let asked = Instant::now();
        sign_of_life(orch, "lively").await;
        let page = orch.stale_runs(Running, QUIET, None, PageSize::MAX).await;
        let mut found: Vec<_> = page
            .unwrap()
            .items
            .into_iter()
            .map(|run| run.invocation_id)
            .collect();
        // A slow answer says nothing: the lively worker was quiet too long as well.
        if asked.elapsed() + MOMENT < QUIET {
            found.sort_by_key(|id| runs.iter().position(|run| run == id));
            assert_eq!(found, runs[..2]);
            return;
        }
    }
    panic!("the store never answered two calls within {QUIET:?}");
}
