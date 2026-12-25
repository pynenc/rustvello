//! `then` and `when_all` on the in-memory backends.
//!
//! Runs are finished through the orchestrator as a worker would, so the
//! final-status hook, the creator's status check and the sweep are each
//! exercised without a running worker.

use std::time::Duration;

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_core::invocation::InvocationHandle;

const RUNNER: &str = "join-test-runner";
const POLL: Duration = Duration::from_millis(5);
const LIMIT: Duration = Duration::from_secs(5);

type Step = InvocationHandle<serde_json::Value>;

#[rustvello::task(module = "shop")]
fn fetch_price() -> i64 {
    0
}

#[rustvello::task(module = "shop")]
fn total(prices: Vec<i64>, currency: String) -> String {
    format!("{} {currency}", prices.iter().sum::<i64>())
}

#[rustvello::task(module = "shop")]
fn double(price: i64) -> i64 {
    price * 2
}

#[rustvello::task(module = "shop")]
fn send_receipt(email: String, amount: i64) -> String {
    format!("{email}: {amount}")
}

fn task(name: &str) -> TaskId {
    TaskId::new("shop", name)
}

fn args(values: &[(&str, &str)]) -> SerializedArguments {
    let mut args = SerializedArguments::new();
    for (name, value) in values {
        args.insert(*name, *value);
    }
    args
}

fn app() -> RustvelloApp {
    let mut app = RustvelloApp::new(AppConfig::new("joins"));
    app.register(FetchPriceTask::new()).unwrap();
    app.register(TotalTask::new()).unwrap();
    app.register(DoubleTask::new()).unwrap();
    app.register(SendReceiptTask::new()).unwrap();
    app.register_task(
        task("untyped"),
        TaskConfig::default(),
        std::sync::Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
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

/// A step stored as FAILED because a run before it did not succeed: an `EarlierRunFailed`
/// error, and a history that never reached RUNNING. Returns the error message.
async fn assert_never_ran(app: &RustvelloApp, id: &InvocationId) -> String {
    assert_eq!(app.get_status(id).await.unwrap(), InvocationStatus::Failed);
    let error = app.state_backend().get_error(id).await.unwrap().unwrap();
    assert_eq!(error.error_type, "EarlierRunFailed");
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

/// The join that starts this step.
async fn join_of(app: &RustvelloApp, step: &InvocationId) -> JoinRecord {
    let state = app.state_backend();
    let joins = state
        .get_member_joins(&JoinRecord::step_key(step))
        .await
        .unwrap();
    state.get_join(&joins[0]).await.unwrap().unwrap()
}

/// The step has a status, but nobody submitted it.
async fn assert_not_started(app: &RustvelloApp, step: &Step) {
    assert_eq!(step.status().await.unwrap(), InvocationStatus::Pending);
    assert!(app
        .state_backend()
        .get_invocation(step.invocation_id())
        .await
        .is_err());
}

async fn assert_error(step: &Step, part: &str) {
    let error = step
        .wait_timeout(LIMIT, POLL)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains(part), "{error}");
}

#[tokio::test]
async fn when_all_passes_results_in_the_order_of_the_runs_once() {
    let app = app();
    let runs = [
        submit(&app, "fetch_price").await,
        submit(&app, "fetch_price").await,
        submit(&app, "fetch_price").await,
    ];
    let step = app
        .when_all(&runs)
        .then(&task("total"))
        .args(args(&[("currency", "\"EUR\"")]))
        .submit()
        .await
        .unwrap();
    assert_not_started(&app, &step).await;

    // Out of order.
    succeed(&app, &runs[2], "3").await;
    succeed(&app, &runs[0], "1").await;
    assert_not_started(&app, &step).await;
    succeed(&app, &runs[1], "2").await;

    let id = step.invocation_id();
    assert_eq!(
        app.get_status(id).await.unwrap(),
        InvocationStatus::Registered
    );
    assert_eq!(callbacks(&app, "total").await, vec![id.clone()]);
    assert_eq!(
        argument(&app, id, "prices").await,
        serde_json::json!([1, 2, 3])
    );
    assert_eq!(argument(&app, id, "currency").await, "EUR");
    assert_eq!(app.sweep_joins().await.unwrap(), 0, "nothing left open");

    succeed(&app, id, "\"6 EUR\"").await;
    assert_eq!(step.wait_timeout(LIMIT, POLL).await.unwrap(), "6 EUR");
    assert_eq!(step.typed::<String>().result().await.unwrap(), "6 EUR");
}

#[tokio::test]
async fn runs_that_ended_before_when_all_still_count() {
    let app = app();
    let a = submit(&app, "fetch_price").await;
    let b = submit(&app, "fetch_price").await;
    succeed(&app, &a, "10").await;
    succeed(&app, &b, "20").await;
    let step = app
        .when_all([a, b])
        .then(&task("untyped"))
        .into_arg("both")
        .submit()
        .await
        .unwrap();
    assert_eq!(
        argument(&app, step.invocation_id(), "both").await,
        serde_json::json!([10, 20])
    );
}

#[tokio::test]
async fn one_run_in_when_all_is_still_a_list() {
    let app = app();
    let run = submit(&app, "fetch_price").await;
    succeed(&app, &run, "10").await;
    let step = app
        .when_all([&run])
        .then(&task("total"))
        .submit()
        .await
        .unwrap();
    assert_eq!(
        argument(&app, step.invocation_id(), "prices").await,
        serde_json::json!([10])
    );
}

#[tokio::test]
async fn then_passes_each_result_to_the_first_free_parameter() {
    let app = app();
    let first = submit(&app, "fetch_price").await;
    let receipt = app
        .then(&first, &task("double"))
        .then(&task("send_receipt"))
        .args(args(&[("email", "\"a@example.org\"")]))
        .submit()
        .await
        .unwrap();

    succeed(&app, &first, "2").await;
    let steps = callbacks(&app, "double").await;
    assert_eq!(steps.len(), 1);
    assert_eq!(argument(&app, &steps[0], "price").await, 2);
    assert_not_started(&app, &receipt).await;

    succeed(&app, &steps[0], "4").await;
    let last = receipt.invocation_id();
    assert_eq!(argument(&app, last, "amount").await, 4);
    assert_eq!(argument(&app, last, "email").await, "a@example.org");
    succeed(&app, last, "8").await;
    assert_eq!(receipt.wait_timeout(LIMIT, POLL).await.unwrap(), 8);
}

#[tokio::test]
async fn then_on_a_step_that_has_not_started_waits_for_it() {
    let app = app();
    let first = submit(&app, "fetch_price").await;
    let second = app.then(&first, &task("double")).submit().await.unwrap();
    let third = app.then(&second, &task("double")).submit().await.unwrap();
    let all = app
        .when_all([&third, &second])
        .then(&task("total"))
        .submit()
        .await
        .unwrap();

    succeed(&app, &first, "1").await;
    succeed(&app, second.invocation_id(), "2").await;
    assert_not_started(&app, &all).await;
    succeed(&app, third.invocation_id(), "4").await;
    assert_eq!(
        argument(&app, all.invocation_id(), "prices").await,
        serde_json::json!([4, 2])
    );
}

#[tokio::test]
async fn two_steps_after_one_run_both_start() {
    let app = app();
    let run = submit(&app, "fetch_price").await;
    let a = app.then(&run, &task("double")).submit().await.unwrap();
    let b = app.then(&run, &task("double")).submit().await.unwrap();
    succeed(&app, &run, "5").await;
    for step in [a, b] {
        assert_eq!(argument(&app, step.invocation_id(), "price").await, 5);
    }
}

#[tokio::test]
async fn a_failure_stops_everything_after_it_and_the_end_tells_the_first_error() {
    let app = app();
    let ok = submit(&app, "fetch_price").await;
    let broken = submit(&app, "fetch_price").await;
    let two = app
        .then(&broken, &task("double"))
        .then(&task("double"))
        .submit()
        .await
        .unwrap();
    let all = app
        .when_all([two.invocation_id(), &ok])
        .then(&task("total"))
        .submit()
        .await
        .unwrap();
    let last = app
        .then(&all, &task("untyped"))
        .into_arg("sum")
        .submit()
        .await
        .unwrap();

    fail(&app, &broken).await;
    succeed(&app, &ok, "1").await;

    let middle = join_of(&app, two.invocation_id()).await.steps()[0]
        .0
        .clone();
    let reason = assert_never_ran(&app, &middle).await;
    assert_eq!(
        reason,
        format!(
            "this step never ran, because shop.fetch_price (run {broken}) failed with \
             PriceUnavailable: no price for item"
        )
    );
    for step in [&two, &all, &last] {
        assert_eq!(assert_never_ran(&app, step.invocation_id()).await, reason);
        assert_error(step, "PriceUnavailable: no price for item").await;
    }
    assert_eq!(app.sweep_joins().await.unwrap(), 0, "nothing left open");
}

#[tokio::test]
async fn a_step_that_fails_stops_the_steps_after_it() {
    let app = app();
    let first = submit(&app, "fetch_price").await;
    let end = app
        .then(&first, &task("double"))
        .then(&task("double"))
        .then(&task("double"))
        .submit()
        .await
        .unwrap();
    succeed(&app, &first, "2").await;
    let steps: Vec<InvocationId> = join_of(&app, end.invocation_id())
        .await
        .steps()
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    fail(&app, &steps[0]).await;
    for step in &steps[1..] {
        let reason = assert_never_ran(&app, step).await;
        assert!(reason.contains(steps[0].as_str()), "{reason}");
    }
    assert_eq!(&steps[2], end.invocation_id());
}

#[tokio::test]
async fn call_on_failure_passes_an_error_description() {
    let app = app();
    let ok = submit(&app, "fetch_price").await;
    let broken = submit(&app, "fetch_price").await;
    let dropped = submit(&app, "fetch_price").await;
    let behind = app.then(&broken, &task("double")).submit().await.unwrap();
    let step = app
        .when_all([&ok, &broken, &dropped, behind.invocation_id()])
        .on_failure(JoinFailurePolicy::Call)
        .then(&task("total"))
        .submit()
        .await
        .unwrap();
    succeed(&app, &ok, "1").await;
    fail(&app, &broken).await;
    assert!(app.cancel(&dropped).await.unwrap().was_cancelled());

    let results = argument(&app, step.invocation_id(), "prices").await;
    assert_eq!(results[0], 1);
    let error = |index: usize| &results[index][rustvello::orchestration::JOIN_ERROR_KEY];
    assert_eq!(error(1)["invocation_id"], broken.as_str());
    assert_eq!(error(1)["status"], "FAILED");
    assert_eq!(error(1)["error_type"], "PriceUnavailable");
    assert_eq!(error(1)["message"], "no price for item");
    assert_eq!(error(2)["status"], "CANCELLED");
    assert_eq!(error(3)["error_type"], "EarlierRunFailed");
}

#[tokio::test]
async fn a_cancelled_step_never_starts_and_the_runs_before_it_go_on() {
    let app = app();
    let first = submit(&app, "fetch_price").await;
    let step = app
        .then(&first, &task("double"))
        .then(&task("double"))
        .submit()
        .await
        .unwrap();
    let after = app.then(&step, &task("double")).submit().await.unwrap();

    let id = step.invocation_id();
    assert!(app.cancel(id).await.unwrap().was_cancelled());
    assert_eq!(
        app.cancel(id).await.unwrap(),
        CancelOutcome::AlreadyFinal(InvocationStatus::Cancelled)
    );
    assert_eq!(
        app.get_status(id).await.unwrap(),
        InvocationStatus::Cancelled
    );
    assert!(matches!(
        step.wait_timeout(LIMIT, POLL).await,
        Err(RustvelloError::InvocationCancelled { .. })
    ));
    // What waits on it ends at once, not when the first run does.
    assert_error(&after, "shop.double").await;
    assert_error(&after, "was cancelled").await;

    succeed(&app, &first, "2").await;
    let middle = join_of(&app, id).await.steps()[0].0.clone();
    assert_eq!(argument(&app, &middle, "price").await, 2);
    succeed(&app, &middle, "4").await;
    assert_eq!(
        app.get_status(id).await.unwrap(),
        InvocationStatus::Cancelled
    );
    let statuses: Vec<InvocationStatus> = app
        .state_backend()
        .get_history(id)
        .await
        .unwrap()
        .iter()
        .map(|h| h.status_record.status)
        .collect();
    assert_eq!(
        statuses,
        [InvocationStatus::Registered, InvocationStatus::Cancelled]
    );
    assert_eq!(app.sweep_joins().await.unwrap(), 0, "nothing left open");
}

#[tokio::test]
async fn a_cancelled_step_in_the_middle_stops_the_steps_after_it() {
    let app = app();
    let first = submit(&app, "fetch_price").await;
    let end = app
        .then(&first, &task("double"))
        .then(&task("double"))
        .submit()
        .await
        .unwrap();
    let middle = join_of(&app, end.invocation_id()).await.steps()[0]
        .0
        .clone();
    assert!(app.cancel(&middle).await.unwrap().was_cancelled());
    succeed(&app, &first, "2").await;
    assert_error(&end, "was cancelled").await;
    assert_eq!(app.sweep_joins().await.unwrap(), 0, "nothing left open");
}

#[tokio::test]
async fn a_started_step_is_cancelled_like_any_run() {
    let app = app();
    let first = submit(&app, "fetch_price").await;
    let step = app.then(&first, &task("double")).submit().await.unwrap();
    succeed(&app, &first, "2").await;
    assert!(app
        .cancel(step.invocation_id())
        .await
        .unwrap()
        .was_cancelled());
}

#[tokio::test]
async fn an_unknown_run_is_not_a_step() {
    let app = app();
    let unknown = InvocationId::new();
    for error in [
        app.get_status(&unknown).await.unwrap_err(),
        app.cancel(&unknown).await.unwrap_err(),
        app.handle_of(unknown.clone()).status().await.unwrap_err(),
    ] {
        assert!(matches!(error, RustvelloError::InvocationNotFound { .. }));
    }
}

#[tokio::test]
async fn sweep_starts_a_step_whose_report_was_lost_exactly_once() {
    let app = app();
    let run = submit(&app, "fetch_price").await;
    let step = app
        .when_all([&run])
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
            .set_invocation_status(&run, status, Some(&runner))
            .await
            .unwrap();
    }
    app.state_backend()
        .store_result(&run, &Payload::inline("5"))
        .await
        .unwrap();
    assert_not_started(&app, &step).await;

    assert_eq!(app.sweep_joins().await.unwrap(), 1);
    assert_eq!(app.sweep_joins().await.unwrap(), 0);
    let id = step.invocation_id();
    assert_eq!(callbacks(&app, "total").await, vec![id.clone()]);
    assert_eq!(argument(&app, id, "prices").await, serde_json::json!([5]));
}

#[tokio::test]
async fn a_mistake_is_an_error_at_once() {
    let mut app = app();
    let run = submit(&app, "fetch_price").await;
    let message = |error: RustvelloError| error.to_string();

    let unknown = app
        .then(&run, &TaskId::new("shop", "unknown"))
        .submit()
        .await;
    assert!(matches!(
        unknown,
        Err(RustvelloError::TaskNotRegistered { .. })
    ));
    let nothing = app
        .when_all(Vec::<InvocationId>::new())
        .then(&task("total"));
    assert!(message(nothing.submit().await.unwrap_err()).contains("at least one run"));
    let twice = app
        .then(&run, &task("double"))
        .into_arg("price")
        .args(args(&[("price", "1")]));
    assert!(message(twice.submit().await.unwrap_err()).contains("receives the result"));
    let full = app
        .then(&run, &task("double"))
        .args(args(&[("price", "1")]));
    assert!(message(full.submit().await.unwrap_err()).contains("all its parameters"));
    let names_unknown = app.then(&run, &task("untyped"));
    assert!(message(names_unknown.submit().await.unwrap_err()).contains(".into_arg("));

    app.config.dev_mode_force_sync = true;
    let dev = app.then(&run, &task("double")).submit().await;
    assert!(message(dev.unwrap_err()).contains("dev_mode_force_sync"));
}
