//! Stored joins (group, chain, chord) on the in-memory backends.
//!
//! Members are finished through the orchestrator as a worker would, so the
//! final-status hook, the creator's status check and the sweep are each
//! exercised without a running worker.

use std::sync::Arc;
use std::time::Duration;

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;

const RUNNER: &str = "join-test-runner";

fn task(name: &str) -> TaskId {
    TaskId::new("shop", name)
}

fn app() -> RustvelloApp {
    let mut app = RustvelloApp::new(AppConfig::new("joins"));
    for name in ["fetch_price", "total", "double", "send_receipt"] {
        app.register_task(
            task(name),
            TaskConfig::default(),
            Arc::new(|_| Ok("null".into())),
        )
        .unwrap();
    }
    app
}

async fn submit(app: &RustvelloApp, name: &str) -> InvocationId {
    app.submit(&task(name), SerializedArguments::new())
        .await
        .unwrap()
}

async fn run(app: &RustvelloApp, id: &InvocationId) {
    let runner = RunnerId::from_string(RUNNER);
    app.set_invocation_status(id, InvocationStatus::Pending, &runner)
        .await
        .unwrap();
    app.set_invocation_status(id, InvocationStatus::Running, &runner)
        .await
        .unwrap();
}

async fn succeed(app: &RustvelloApp, id: &InvocationId, result: &str) {
    run(app, id).await;
    app.set_invocation_result(id, result, &RunnerId::from_string(RUNNER))
        .await
        .unwrap();
}

async fn fail(app: &RustvelloApp, id: &InvocationId) {
    run(app, id).await;
    app.set_invocation_exception(
        id,
        "PriceUnavailable",
        "no price for item",
        &RunnerId::from_string(RUNNER),
    )
    .await
    .unwrap();
}

async fn argument(app: &RustvelloApp, id: &InvocationId, name: &str) -> serde_json::Value {
    let invocation = app.state_backend().get_invocation(id).await.unwrap();
    let call = app
        .state_backend()
        .get_call(&invocation.call_id)
        .await
        .unwrap();
    let text = app
        .payloads()
        .open(&call.serialized_arguments.0[name])
        .await
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

async fn callbacks(app: &RustvelloApp, name: &str) -> Vec<InvocationId> {
    app.orchestrator()
        .get_existing_invocations(&task(name), None, ALL_STATUSES)
        .await
        .unwrap()
}

/// A join step stored as FAILED because its join failed: a `JoinMemberFailed`
/// error, and a history that never reached RUNNING. Returns the error message.
async fn assert_never_ran(app: &RustvelloApp, id: &InvocationId) -> String {
    assert_eq!(app.get_status(id).await.unwrap(), InvocationStatus::Failed);
    let error = app.state_backend().get_error(id).await.unwrap().unwrap();
    assert_eq!(error.error_type, "JoinMemberFailed");
    let statuses: Vec<InvocationStatus> = app
        .state_backend()
        .get_history(id)
        .await
        .unwrap()
        .iter()
        .map(|h| h.status_record.status)
        .collect();
    assert!(
        !statuses.contains(&InvocationStatus::Running),
        "a never-run step has no RUNNING status: {statuses:?}"
    );
    assert_eq!(statuses.last(), Some(&InvocationStatus::Failed));
    error.message
}

#[tokio::test]
async fn chord_passes_results_in_member_order_once() {
    let app = app();
    let members = [
        submit(&app, "fetch_price").await,
        submit(&app, "fetch_price").await,
        submit(&app, "fetch_price").await,
    ];
    let mut extra = SerializedArguments::new();
    extra.insert("currency", "\"EUR\"");
    let handle = app
        .group(members.clone())
        .then(&task("total"))
        .args(extra)
        .submit()
        .await
        .unwrap();
    assert_eq!(
        app.join_of_member(&members[0]).await.unwrap().as_ref(),
        Some(handle.join_id())
    );
    assert_eq!(
        handle.status(&app).await.unwrap(),
        InvocationStatus::Pending
    );

    // Out of order; a repeated report of the same member changes nothing.
    succeed(&app, &members[2], "3").await;
    succeed(&app, &members[0], "1").await;
    assert_eq!(handle.outcome(&app).await.unwrap(), JoinOutcome::Waiting);
    succeed(&app, &members[1], "2").await;

    let callback = handle.invocation_id().clone();
    assert_eq!(
        handle.outcome(&app).await.unwrap(),
        JoinOutcome::Submitted(callback.clone())
    );
    assert_eq!(callbacks(&app, "total").await, vec![callback.clone()]);
    assert_eq!(
        argument(&app, &callback, "results").await,
        serde_json::json!([1, 2, 3])
    );
    assert_eq!(argument(&app, &callback, "currency").await, "EUR");
    assert_eq!(app.sweep_joins().await.unwrap(), 0, "nothing left open");

    succeed(&app, &callback, "6").await;
    assert_eq!(
        handle.result(&app, Duration::from_secs(5)).await.unwrap(),
        "6"
    );
}

#[tokio::test]
async fn members_final_before_the_join_still_count() {
    let app = app();
    let a = submit(&app, "fetch_price").await;
    let b = submit(&app, "fetch_price").await;
    succeed(&app, &a, "10").await;
    succeed(&app, &b, "20").await;

    let handle = app
        .group([a, b])
        .then(&task("total"))
        .results_arg("prices")
        .submit()
        .await
        .unwrap();

    assert_eq!(
        handle.outcome(&app).await.unwrap(),
        JoinOutcome::Submitted(handle.invocation_id().clone())
    );
    assert_eq!(
        argument(&app, handle.invocation_id(), "prices").await,
        serde_json::json!([10, 20])
    );
}

#[tokio::test]
async fn chain_passes_each_result_to_the_next_step() {
    let app = app();
    let first = submit(&app, "fetch_price").await;
    let handle = app
        .chain(first.clone())
        .then(&task("double"))
        .then(&task("double"))
        .submit()
        .await
        .unwrap();

    succeed(&app, &first, "2").await;
    let steps = callbacks(&app, "double").await;
    assert_eq!(steps.len(), 1, "only the first step is submitted");
    assert_eq!(argument(&app, &steps[0], "result").await, 2);
    assert_ne!(&steps[0], handle.invocation_id());
    assert_eq!(handle.outcome(&app).await.unwrap(), JoinOutcome::Waiting);

    succeed(&app, &steps[0], "4").await;
    let last = handle.invocation_id().clone();
    assert_eq!(argument(&app, &last, "result").await, 4);
    assert_eq!(callbacks(&app, "double").await.len(), 2);

    succeed(&app, &last, "8").await;
    assert_eq!(
        handle.result(&app, Duration::from_secs(5)).await.unwrap(),
        "8"
    );
}

#[tokio::test]
async fn failed_member_fails_the_join_and_skips_the_callback() {
    let app = app();
    let ok = submit(&app, "fetch_price").await;
    let broken = submit(&app, "fetch_price").await;
    let handle = app
        .group([ok.clone(), broken.clone()])
        .then(&task("total"))
        .submit()
        .await
        .unwrap();
    succeed(&app, &ok, "1").await;
    fail(&app, &broken).await;

    match handle.outcome(&app).await.unwrap() {
        JoinOutcome::Failed { member, status, .. } => {
            assert_eq!(member, broken);
            assert_eq!(status, Some(InvocationStatus::Failed));
        }
        other => panic!("expected a failed join, got {other:?}"),
    }
    assert_eq!(handle.status(&app).await.unwrap(), InvocationStatus::Failed);
    match handle.result(&app, Duration::from_secs(1)).await {
        Err(RustvelloError::TaskExecution { error_type, .. }) => {
            assert_eq!(error_type, "PriceUnavailable");
        }
        other => panic!("expected the member's error, got {other:?}"),
    }
    // The callback exists only as FAILED: it never runs.
    assert_eq!(
        callbacks(&app, "total").await,
        vec![handle.invocation_id().clone()]
    );
    assert_never_ran(&app, handle.invocation_id()).await;
}

#[tokio::test]
async fn failed_chain_step_fails_the_chain() {
    let app = app();
    let first = submit(&app, "fetch_price").await;
    let handle = app
        .chain(first.clone())
        .then(&task("double"))
        .then(&task("send_receipt"))
        .submit()
        .await
        .unwrap();
    succeed(&app, &first, "2").await;
    let step = callbacks(&app, "double").await.remove(0);
    fail(&app, &step).await;

    assert!(matches!(
        handle.outcome(&app).await.unwrap(),
        JoinOutcome::Failed { member, .. } if member == step
    ));
    assert_eq!(
        callbacks(&app, "send_receipt").await,
        vec![handle.invocation_id().clone()]
    );
    assert_never_ran(&app, handle.invocation_id()).await;
}

#[tokio::test]
async fn call_policy_passes_an_error_description() {
    let app = app();
    let ok = submit(&app, "fetch_price").await;
    let broken = submit(&app, "fetch_price").await;
    let handle = app
        .group([ok.clone(), broken.clone()])
        .then(&task("total"))
        .on_member_failure(JoinFailurePolicy::Call)
        .submit()
        .await
        .unwrap();
    succeed(&app, &ok, "1").await;
    fail(&app, &broken).await;

    let results = argument(&app, handle.invocation_id(), "results").await;
    assert_eq!(results[0], 1);
    let error = &results[1][rustvello::orchestration::JOIN_ERROR_KEY];
    assert_eq!(error["invocation_id"], broken.as_str());
    assert_eq!(error["status"], "FAILED");
    assert_eq!(error["error_type"], "PriceUnavailable");
    assert_eq!(error["message"], "no price for item");
}

#[tokio::test]
async fn cancelled_member_counts_as_final() {
    let app = app();
    let ok = submit(&app, "fetch_price").await;
    let dropped = submit(&app, "fetch_price").await;
    let handle = app
        .group([ok.clone(), dropped.clone()])
        .then(&task("total"))
        .on_member_failure(JoinFailurePolicy::Call)
        .submit()
        .await
        .unwrap();
    succeed(&app, &ok, "1").await;
    assert!(app.cancel(&dropped).await.unwrap().was_cancelled());

    let results = argument(&app, handle.invocation_id(), "results").await;
    assert_eq!(
        results[1][rustvello::orchestration::JOIN_ERROR_KEY]["status"],
        "CANCELLED"
    );
}

#[tokio::test]
async fn sweep_completes_a_join_whose_report_was_lost_exactly_once() {
    let app = app();
    let member = submit(&app, "fetch_price").await;
    let handle = app
        .group([member.clone()])
        .then(&task("total"))
        .submit()
        .await
        .unwrap();

    // Final status written straight to the control backend: the process
    // "died" before it could report to the join.
    let runner = RunnerId::from_string(RUNNER);
    let control = app.orchestrator();
    for status in [
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Success,
    ] {
        control
            .set_invocation_status(&member, status, Some(&runner))
            .await
            .unwrap();
    }
    app.state_backend()
        .store_result(&member, &Payload::inline("5"))
        .await
        .unwrap();
    assert_eq!(handle.outcome(&app).await.unwrap(), JoinOutcome::Waiting);

    assert_eq!(app.sweep_joins().await.unwrap(), 1);
    assert_eq!(app.sweep_joins().await.unwrap(), 0);
    assert_eq!(
        callbacks(&app, "total").await,
        vec![handle.invocation_id().clone()]
    );
    assert_eq!(
        argument(&app, handle.invocation_id(), "results").await,
        serde_json::json!([5])
    );
}

#[tokio::test]
async fn joins_reject_unknown_callbacks_and_empty_groups() {
    let app = app();
    let member = submit(&app, "fetch_price").await;
    assert!(app
        .group([member.clone()])
        .then(&TaskId::new("shop", "unknown"))
        .submit()
        .await
        .is_err());
    assert!(app
        .group(Vec::<InvocationId>::new())
        .then(&task("total"))
        .submit()
        .await
        .is_err());
    let mut clash = SerializedArguments::new();
    clash.insert("results", "[]");
    assert!(app
        .group([member])
        .then(&task("total"))
        .args(clash)
        .submit()
        .await
        .is_err());
}

#[tokio::test]
async fn join_waiting_on_a_failed_chain_fails() {
    let app = app();
    let first = submit(&app, "fetch_price").await;
    let inner = app
        .chain(first.clone())
        .then(&task("double"))
        .then(&task("send_receipt"))
        .submit()
        .await
        .unwrap();
    let ok = submit(&app, "fetch_price").await;
    let outer = app
        .group([inner.invocation_id().clone(), ok.clone()])
        .then(&task("total"))
        .submit()
        .await
        .unwrap();

    fail(&app, &first).await;
    succeed(&app, &ok, "1").await;

    // Every chain step after the failure is FAILED and never ran.
    let skipped = inner.join_id().callback_invocation_id();
    assert_never_ran(&app, &skipped).await;
    let message = assert_never_ran(&app, inner.invocation_id()).await;
    assert!(message.contains(first.as_str()), "{message}");
    assert!(message.contains("PriceUnavailable"), "{message}");

    // The inner handle still reports the first member's own error.
    match inner.result(&app, Duration::from_secs(1)).await {
        Err(RustvelloError::TaskExecution { error_type, .. }) => {
            assert_eq!(error_type, "PriceUnavailable");
        }
        other => panic!("expected the member's error, got {other:?}"),
    }

    // The outer join fails on the chain's final step, without a sweep.
    match outer.outcome(&app).await.unwrap() {
        JoinOutcome::Failed { member, status } => {
            assert_eq!(&member, inner.invocation_id());
            assert_eq!(status, Some(InvocationStatus::Failed));
        }
        other => panic!("expected a failed join, got {other:?}"),
    }
    match outer.result(&app, Duration::from_secs(1)).await {
        Err(RustvelloError::TaskExecution { error_type, .. }) => {
            assert_eq!(error_type, "JoinMemberFailed");
        }
        other => panic!("expected the chain's error, got {other:?}"),
    }
    assert_never_ran(&app, outer.invocation_id()).await;
    assert_eq!(app.sweep_joins().await.unwrap(), 0, "nothing left open");
}

#[tokio::test]
async fn call_join_waiting_on_a_failed_chain_gets_an_error_description() {
    let app = app();
    let first = submit(&app, "fetch_price").await;
    let inner = app
        .chain(first.clone())
        .then(&task("double"))
        .then(&task("send_receipt"))
        .submit()
        .await
        .unwrap();
    let ok = submit(&app, "fetch_price").await;
    let outer = app
        .group([inner.invocation_id().clone(), ok.clone()])
        .then(&task("total"))
        .on_member_failure(JoinFailurePolicy::Call)
        .submit()
        .await
        .unwrap();

    succeed(&app, &ok, "1").await;
    fail(&app, &first).await;

    assert_eq!(
        outer.outcome(&app).await.unwrap(),
        JoinOutcome::Submitted(outer.invocation_id().clone())
    );
    let results = argument(&app, outer.invocation_id(), "results").await;
    let error = &results[0][rustvello::orchestration::JOIN_ERROR_KEY];
    assert_eq!(error["invocation_id"], inner.invocation_id().as_str());
    assert_eq!(error["status"], "FAILED");
    assert_eq!(error["error_type"], "JoinMemberFailed");
    assert_eq!(results[1], 1);
}

#[tokio::test]
async fn chain_failing_at_the_second_step_fails_every_later_step() {
    let app = app();
    let first = submit(&app, "fetch_price").await;
    let handle = app
        .chain(first.clone())
        .then(&task("double"))
        .then(&task("total"))
        .then(&task("send_receipt"))
        .submit()
        .await
        .unwrap();
    succeed(&app, &first, "2").await;
    let second = callbacks(&app, "double").await.remove(0);
    assert_eq!(second, handle.join_id().callback_invocation_id());
    fail(&app, &second).await;

    let third = handle.join_id().nth_in_chain(1).callback_invocation_id();
    let fourth = handle.join_id().nth_in_chain(2).callback_invocation_id();
    assert_eq!(&fourth, handle.invocation_id());
    for step in [&third, &fourth] {
        let message = assert_never_ran(&app, step).await;
        assert!(message.contains(second.as_str()), "{message}");
    }
    assert_eq!(callbacks(&app, "total").await, vec![third]);
    assert!(matches!(
        handle.outcome(&app).await.unwrap(),
        JoinOutcome::Failed { member, .. } if member == second
    ));
    assert_eq!(handle.status(&app).await.unwrap(), InvocationStatus::Failed);
}
