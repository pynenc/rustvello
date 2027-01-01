//! Runner hardening tests.
//!
//! Exercises graceful shutdown, multi-runner concurrency, and recovery
//! under real-world conditions.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rustvello::prelude::*;
use rustvello_test_suite::whole::{WholeControl, WholeState};
use tokio::sync::Barrier;
use tokio::task::JoinSet;

use crate::{all_ended, starts, until, LIMIT};

// ---------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------

#[rustvello::task]
fn runner_add(x: i32, y: i32) -> i32 {
    x + y
}

static ACTIVE_TASK_STARTED: AtomicBool = AtomicBool::new(false);

#[rustvello::task]
fn shutdown_active_task() -> String {
    ACTIVE_TASK_STARTED.store(true, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(100));
    "completed".to_string()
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
// 1. Graceful Shutdown
// ===========================================================================

/// with_graceful_shutdown stops the runner when the signal fires, which is no error.
#[tokio::test]
async fn graceful_shutdown_stops_runner() {
    let mut app = RustvelloApp::new(AppConfig::new("shutdown-test"));
    app.register(RunnerAddTask::new()).unwrap();
    let calls = (0..3).map(|x| RunnerAddParams { x, y: x }).collect();
    let handles = app
        .submit_many_calls(&RunnerAddTask::new(), calls)
        .await
        .unwrap();
    let runs: Vec<_> = handles
        .iter()
        .map(|handle| handle.invocation_id().clone())
        .collect();

    let reg = make_registry(RunnerAddTask::new());
    let runner = make_runner("shutdown-test", &app, reg).with_num_workers(2);
    let stopped = runner.with_graceful_shutdown(all_ended(&app, &runs));
    tokio::time::timeout(LIMIT, stopped)
        .await
        .expect("the runner goes on after the signal")
        .unwrap();

    for (x, handle) in (0..3).zip(handles) {
        assert_eq!(handle.result().await.unwrap(), 2 * x);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graceful_shutdown_drains_an_active_invocation() {
    ACTIVE_TASK_STARTED.store(false, Ordering::SeqCst);
    let mut app = RustvelloApp::new(AppConfig::new("shutdown-active"));
    app.register(ShutdownActiveTaskTask::new()).unwrap();
    let handle = app
        .submit_call(&ShutdownActiveTaskTask::new(), ())
        .await
        .unwrap();

    let runner = make_runner(
        "shutdown-active",
        &app,
        make_registry(ShutdownActiveTaskTask::new()),
    )
    .with_num_workers(1);

    runner
        .with_graceful_shutdown(async {
            until("the task starts", || async {
                ACTIVE_TASK_STARTED.load(Ordering::SeqCst)
            })
            .await;
        })
        .await
        .unwrap();

    assert_eq!(handle.status().await.unwrap(), InvocationStatus::Success);
    let result: String = handle.result().await.unwrap();
    assert_eq!(result, "completed");
}

// ===========================================================================
// 2. Multi-Runner Concurrency (more in concurrency_stress_tests.rs)
// ===========================================================================

/// Two runners: second runner.run_one() returning false when queue is empty
/// after first runner drained it.
#[tokio::test]
async fn runner_returns_false_on_empty_queue() {
    let mut app = RustvelloApp::new(AppConfig::new("empty-q"));
    app.register(RunnerAddTask::new()).unwrap();

    app.submit_call(&RunnerAddTask::new(), RunnerAddParams { x: 1, y: 1 })
        .await
        .unwrap();

    let reg = make_registry(RunnerAddTask::new());
    let runner1 = make_runner("empty-q", &app, Arc::clone(&reg));
    let runner2 = make_runner("empty-q", &app, reg);

    // Runner 1 processes the single invocation
    let did_work = runner1.run_one().await.unwrap();
    assert!(did_work);

    // Runner 2 finds nothing
    let did_work = runner2.run_one().await.unwrap();
    assert!(!did_work);
}

// ===========================================================================
// 3. Runner Handles Race Conditions
// ===========================================================================

/// A run that is in the queue four times is taken by four runners at the same moment:
/// one starts it, and for the others that is no error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runner_race_condition_graceful() {
    let mut app = RustvelloApp::new(AppConfig::new("race"));
    app.register(RunnerAddTask::new()).unwrap();
    let reg = make_registry(RunnerAddTask::new());
    let runners: Vec<_> = (0..4)
        .map(|_| make_runner("race", &app, Arc::clone(&reg)))
        .collect();
    let broker = app.broker();

    for round in 0..50 {
        let handle = app
            .submit_call(&RunnerAddTask::new(), RunnerAddParams { x: round, y: 5 })
            .await
            .unwrap();
        let run = handle.invocation_id();
        for _ in 1..runners.len() {
            broker.route_invocation(run).await.unwrap();
        }

        let together = Arc::new(Barrier::new(runners.len()));
        let mut takers = JoinSet::new();
        for runner in &runners {
            let (runner, together) = (runner.clone(), Arc::clone(&together));
            takers.spawn(async move {
                together.wait().await;
                runner.run_one().await
            });
        }
        while let Some(taken) = takers.join_next().await {
            taken.unwrap().unwrap();
        }
        // Whatever is still in the queue starts nothing.
        while broker.count_invocations(None).await.unwrap() > 0 {
            runners[0].run_one().await.unwrap();
        }

        assert_eq!(handle.result().await.unwrap(), round + 5, "round {round}");
        assert_eq!(starts(&app, run).await, 1, "round {round}");
    }
}

/// A finished run cannot start again, and keeps its result.
#[tokio::test]
async fn a_finished_run_does_not_start_again() {
    let mut app = RustvelloApp::new(AppConfig::new("finished"));
    app.register(RunnerAddTask::new()).unwrap();
    let handle = app
        .submit_call(&RunnerAddTask::new(), RunnerAddParams { x: 5, y: 5 })
        .await
        .unwrap();
    let runner = make_runner("finished", &app, make_registry(RunnerAddTask::new()));
    runner.run_one().await.unwrap();

    let again = app
        .orchestrator()
        .set_invocation_status(handle.invocation_id(), InvocationStatus::Running, None)
        .await;
    assert!(again.is_err(), "Success → Running should fail");
    assert_eq!(handle.result().await.unwrap(), 10);
}

// ===========================================================================
// 4. Heartbeat Integration
// ===========================================================================

/// The runner and the worker that ran the task have sent a heartbeat.
#[tokio::test]
async fn runner_heartbeat_registered() {
    let mut app = RustvelloApp::new(AppConfig::new("heartbeat-test"));
    app.register(RunnerAddTask::new()).unwrap();

    let handle = app
        .submit_call(&RunnerAddTask::new(), RunnerAddParams { x: 1, y: 1 })
        .await
        .unwrap();

    let reg = make_registry(RunnerAddTask::new());
    let runner = make_runner("heartbeat-test", &app, reg);
    runner.run_one().await.unwrap();

    let history = app
        .state_backend()
        .get_history(handle.invocation_id())
        .await
        .unwrap();
    let worker = history
        .iter()
        .find(|entry| entry.status_record.status == InvocationStatus::Running)
        .and_then(|entry| entry.status_record.runner_id.clone())
        .expect("the worker that ran it");
    let active = app
        .orchestrator()
        .get_active_runner_ids(3600)
        .await
        .unwrap();
    assert!(active.contains(runner.runner_id()), "{active:?}");
    assert!(active.contains(&worker), "{active:?}");
}
