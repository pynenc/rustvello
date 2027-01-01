//! Concurrency stress tests.
//!
//! Validates backend correctness under contention: every race is run by several threads.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use rustvello::prelude::*;
use rustvello_mem::broker::MemBroker;
use rustvello_mem::orchestrator::MemOrchestrator;
use tokio::sync::Barrier;
use tokio::task::JoinSet;

use crate::{all_ended, starts};

// ---------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------

#[rustvello::task]
fn stress_add(x: i32, y: i32) -> i32 {
    x + y
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn make_registry<T: Task>(task: T) -> Arc<TaskRegistry> {
    Arc::new({
        let mut reg = TaskRegistry::new();
        reg.register_typed(task).unwrap();
        reg
    })
}

fn make_runner(
    app_id: &str,
    app: &RustvelloApp,
    registry: Arc<TaskRegistry>,
) -> PersistentTokioRunner {
    TaskRunner::new(
        app_id.to_string(),
        app.config.clone(),
        app.broker(),
        app.orchestrator(),
        app.state_backend(),
        registry,
        None,
    )
}

// ===========================================================================
// 1. Workers that share one queue
// ===========================================================================

/// 200 runs in one queue: each is started by one worker, once, with its own arguments.
async fn workers_share_200_runs(app_id: &str, runners: usize, workers: usize) {
    let mut app = RustvelloApp::new(AppConfig::new(app_id));
    app.register(StressAddTask::new()).unwrap();
    let calls = (0..200).map(|x| StressAddParams { x, y: 1 }).collect();
    let handles = app
        .submit_many_calls(&StressAddTask::new(), calls)
        .await
        .unwrap();
    let runs: Vec<_> = handles
        .iter()
        .map(|handle| handle.invocation_id().clone())
        .collect();

    let registry = make_registry(StressAddTask::new());
    let mut running = JoinSet::new();
    for _ in 0..runners {
        let runner = make_runner(app_id, &app, Arc::clone(&registry)).with_num_workers(workers);
        running.spawn(runner.with_graceful_shutdown(all_ended(&app, &runs)));
    }
    while let Some(stopped) = running.join_next().await {
        stopped.unwrap().unwrap();
    }

    for (x, handle) in (0..200).zip(&handles) {
        assert_eq!(handle.result().await.unwrap(), x + 1, "run {x}");
        assert_eq!(starts(&app, handle.invocation_id()).await, 1, "run {x}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_200_invocations_single_runner() {
    workers_share_200_runs("stress-single", 1, 8).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_200_invocations_multi_runner() {
    workers_share_200_runs("stress-multi", 4, 4).await;
}

// ===========================================================================
// 2. Concurrent broker route/retrieve
// ===========================================================================

/// 100 concurrent route + 100 concurrent retrieve on a shared broker.
/// Every routed ID must be retrieved exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_concurrent_route_and_retrieve() {
    let n = 100;
    let broker: Arc<dyn Broker> = Arc::new(MemBroker::new());
    let ids: HashSet<_> = (0..n).map(|_| InvocationId::new()).collect();

    // Route all concurrently
    let barrier = Arc::new(Barrier::new(n));
    let mut routes = JoinSet::new();
    for id in ids.clone() {
        let (broker, barrier) = (Arc::clone(&broker), Arc::clone(&barrier));
        routes.spawn(async move {
            barrier.wait().await;
            broker.route_invocation(&id).await.unwrap();
        });
    }
    while let Some(routed) = routes.join_next().await {
        routed.unwrap();
    }
    assert_eq!(broker.count_invocations(None).await.unwrap(), n);

    // Retrieve all concurrently — each should get a unique ID
    let mut retrievals = JoinSet::new();
    for _ in 0..n {
        let (broker, barrier) = (Arc::clone(&broker), Arc::clone(&barrier));
        retrievals.spawn(async move {
            barrier.wait().await;
            broker.retrieve_invocation(None).await.unwrap()
        });
    }
    let mut retrieved = HashSet::new();
    while let Some(id) = retrievals.join_next().await {
        let id = id.unwrap().expect("one for everybody");
        assert!(retrieved.insert(id), "duplicate retrieve");
    }
    assert_eq!(retrieved, ids);
}

// ===========================================================================
// 3. Concurrent status transitions (only one should win)
// ===========================================================================

/// 8 workers claim the same run at the same moment (Registered → Pending), 200 times.
/// Each time one succeeds, and the run is its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_concurrent_status_claim() {
    const CLAIMERS: usize = 8;
    let control = Arc::new(MemOrchestrator::new());
    let call = CallDTO::new(
        TaskId::new("stress", "claim_test"),
        SerializedArguments::new(),
    );
    let mut runs = Vec::new();
    for _ in 0..200 {
        runs.push(control.register_invocation(&call).await.unwrap());
    }
    let runs = Arc::new(runs);

    let barrier = Arc::new(Barrier::new(CLAIMERS));
    let mut claimers = JoinSet::new();
    for _ in 0..CLAIMERS {
        let (control, runs) = (Arc::clone(&control), Arc::clone(&runs));
        let barrier = Arc::clone(&barrier);
        claimers.spawn(async move {
            let me = RunnerId::new();
            let mut won = Vec::new();
            for run in runs.iter() {
                barrier.wait().await;
                let claim =
                    control.set_invocation_status(run, InvocationStatus::Pending, Some(&me));
                if claim.await.is_ok() {
                    won.push((run.clone(), me.clone()));
                }
            }
            won
        });
    }
    let mut owners = HashMap::new();
    while let Some(won) = claimers.join_next().await {
        for (run, claimer) in won.unwrap() {
            assert!(owners.insert(run, claimer).is_none(), "claimed twice");
        }
    }
    for run in runs.iter() {
        let record = control.get_invocation_status(run).await.unwrap();
        assert_eq!(record.runner_id.as_ref(), owners.get(run));
        assert!(record.runner_id.is_some(), "nobody claimed {run}");
    }
}
