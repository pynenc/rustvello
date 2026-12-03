//! `Retry` returned by a task body: its delay, budget and carry, and exact
//! `retry_for_errors` matching (in-memory backends).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello::Retry;
use rustvello_core::error::RETRY_BUDGET_EXHAUSTED;
use rustvello_core::task::TaskFn;

fn task_id() -> TaskId {
    TaskId::new("retry_request", "task")
}

/// A worker app and a client app sharing the same in-memory backends.
fn apps(config: TaskConfig, body: TaskFn) -> (RustvelloApp, RustvelloApp) {
    let app_config = AppConfig::new("retry-request-app");
    let mut worker = RustvelloApp::new(app_config.clone());
    worker
        .register_task(task_id(), config.clone(), body)
        .unwrap();
    let mut client = RustvelloApp::with_backends(
        app_config,
        worker.broker(),
        worker.orchestrator(),
        worker.state_backend(),
        std::sync::Arc::clone(worker.payloads()),
    );
    client
        .register_task(task_id(), config, Arc::new(|_| Ok("null".into())))
        .unwrap();
    (worker, client)
}

/// Submit one invocation and run it until it is final (or 5 s passed).
async fn drive(worker: RustvelloApp, client: RustvelloApp) -> (InvocationId, RustvelloApp) {
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    let runner = worker.into_runner();
    let started = Instant::now();
    while !matches!(
        client.get_status(&id).await.unwrap(),
        InvocationStatus::Success | InvocationStatus::Failed
    ) {
        assert!(started.elapsed() < Duration::from_secs(5), "never finished");
        if !runner.run_one().await.unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    (id, client)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn carry_reaches_the_next_attempt_and_each_retry_replaces_it() {
    let seen: Arc<Mutex<Vec<Option<serde_json::Value>>>> = Arc::default();
    let body: TaskFn = {
        let seen = Arc::clone(&seen);
        Arc::new(move |_| {
            let ctx = rustvello_core::context::get_invocation_context().expect("context");
            // A blocking body runs off the async runtime, so it may block on it.
            let carry = tokio::runtime::Handle::current()
                .block_on(ctx.retry_carry())
                .unwrap();
            seen.lock().unwrap().push(carry);
            match ctx.num_retries {
                0 => Err(Retry::new().carry(serde_json::json!({"page": 1})).into()),
                1 => Err(Retry::new().carry(serde_json::json!({"page": 2})).into()),
                _ => Ok("\"done\"".into()),
            }
        })
    };
    let mut config = TaskConfig::default();
    config.blocking = true;
    config.max_retries = 3;
    let (worker, client) = apps(config, body);
    let (id, client) = drive(worker, client).await;

    assert_eq!(
        client.get_status(&id).await.unwrap(),
        InvocationStatus::Success
    );
    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            None,
            Some(serde_json::json!({"page": 1})),
            Some(serde_json::json!({"page": 2})),
        ]
    );
}

#[tokio::test]
async fn retry_without_carry_clears_the_stored_one() {
    let calls = Arc::new(AtomicUsize::new(0));
    let body: TaskFn = {
        let calls = Arc::clone(&calls);
        Arc::new(move |_| match calls.fetch_add(1, Ordering::SeqCst) {
            0 => Err(Retry::new().carry(serde_json::json!(1)).into()),
            1 => Err(Retry::new().into()),
            _ => Ok("null".into()),
        })
    };
    let mut config = TaskConfig::default();
    config.max_retries = 3;
    let (worker, client) = apps(config, body);
    let (id, client) = drive(worker, client).await;
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        client.state_backend().get_retry_carry(&id).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn retry_delay_overrides_the_task_backoff() {
    let calls = Arc::new(AtomicUsize::new(0));
    let body: TaskFn = {
        let calls = Arc::clone(&calls);
        Arc::new(move |_| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(Retry::new().delay(Duration::from_millis(300)).into())
            } else {
                Ok("\"done\"".into())
            }
        })
    };
    let mut config = TaskConfig::default();
    config.max_retries = 1; // retry_delay_ms stays 0: the task alone would retry at once
    let (worker, client) = apps(config, body);
    let id = client
        .submit(&task_id(), SerializedArguments::new())
        .await
        .unwrap();
    let runner = worker.into_runner();
    assert!(runner.run_one().await.unwrap());
    let failed_at = Instant::now();
    assert_eq!(
        client.get_status(&id).await.unwrap(),
        InvocationStatus::Retry
    );
    assert!(!runner.run_one().await.unwrap(), "the retry is not due yet");
    while !runner.run_one().await.unwrap() {
        assert!(
            failed_at.elapsed() < Duration::from_secs(5),
            "retry never fired"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(failed_at.elapsed() >= Duration::from_millis(290));
    assert_eq!(
        client.get_status(&id).await.unwrap(),
        InvocationStatus::Success
    );
}

#[tokio::test]
async fn retry_budget_overrides_the_task_and_ends_with_a_budget_error() {
    let calls = Arc::new(AtomicUsize::new(0));
    let body: TaskFn = {
        let calls = Arc::clone(&calls);
        Arc::new(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(Retry::new().max_retries(2).into())
        })
    };
    // max_retries 0: only the Retry's own budget allows the two retries.
    let (worker, client) = apps(TaskConfig::default(), body);
    let (id, client) = drive(worker, client).await;
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        client.get_status(&id).await.unwrap(),
        InvocationStatus::Failed
    );
    let error = client
        .state_backend()
        .get_error(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(error.error_type, RETRY_BUDGET_EXHAUSTED);
}

#[tokio::test]
async fn exhausted_retry_fails_with_its_own_failure() {
    let body: TaskFn =
        Arc::new(|_| Err(Retry::new().failure("QuotaError", "quota used up").into()));
    let (worker, client) = apps(TaskConfig::default(), body);
    let (id, client) = drive(worker, client).await;
    let error = client
        .state_backend()
        .get_error(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(error.error_type, "QuotaError");
    assert_eq!(error.message, "quota used up");
}

#[tokio::test]
async fn retry_for_errors_matches_exact_type_names() {
    for (retry_for, expected_calls) in [("Error", 1), ("ValueError", 2)] {
        let calls = Arc::new(AtomicUsize::new(0));
        let body: TaskFn = {
            let calls = Arc::clone(&calls);
            Arc::new(move |_| {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(RustvelloError::TaskExecution {
                        error_type: "ValueError".into(),
                        message: "bad".into(),
                        traceback: None,
                        error_types: Vec::new(),
                    })
                } else {
                    Ok("null".into())
                }
            })
        };
        let mut config = TaskConfig::default();
        config.max_retries = 1;
        config.retry_for_errors = vec![retry_for.to_owned()];
        let (worker, client) = apps(config, body);
        drive(worker, client).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            expected_calls,
            "retry_for_errors = [{retry_for:?}]"
        );
    }
}
