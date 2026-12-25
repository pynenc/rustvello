//! Synchronous dev mode: tasks run at once, and `app.mock` replaces them.

use std::time::Duration;

use rustvello::prelude::*;
use rustvello_core::error::RustvelloError;
use rustvello_core::task::ForeignTaskProxy;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{TaskId, TaskLanguage};
use rustvello_proto::join::JoinFailurePolicy;
use serde_json::json;

#[rustvello::task]
fn price(sku: String) -> i64 {
    unreachable!("the real price of {sku}")
}

#[rustvello::task]
fn double(amount: i64) -> i64 {
    amount * 2
}

#[rustvello::task]
async fn count(prices: Vec<serde_json::Value>) -> usize {
    prices.iter().filter(|price| price.is_i64()).count()
}

fn foreign() -> ForeignTaskProxy<Vec<i64>, i64> {
    ForeignTaskProxy::new(TaskId::for_language(TaskLanguage::Python, "shop", "add_up"))
}

fn app_in(dev_mode: bool) -> RustvelloApp {
    let mut config = AppConfig::new("mock");
    config.dev_mode_force_sync = dev_mode;
    let mut app = RustvelloApp::new(config);
    app.register(PriceTask::new()).unwrap();
    app.register(DoubleTask::new()).unwrap();
    app.register(CountTask::new()).unwrap();
    app.register_foreign(foreign()).unwrap();
    app
}

fn app() -> RustvelloApp {
    app_in(true)
}

fn sku(sku: &str) -> PriceParams {
    PriceParams { sku: sku.into() }
}

fn args(pairs: &[(&str, &str)]) -> SerializedArguments {
    let mut args = SerializedArguments::new();
    for (name, value) in pairs {
        args.insert(*name, *value);
    }
    args
}

fn id_of(task: &impl Task) -> TaskId {
    task.task_id().clone()
}

fn no_price() -> RustvelloError {
    RustvelloError::Configuration {
        message: "no price".into(),
    }
}

#[tokio::test]
async fn every_way_to_run_a_task_uses_the_mock() {
    let app = app();
    let price = PriceTask::new();
    let calls = app
        .mock(&price, |p| Ok(i64::try_from(p.sku.len()).unwrap()))
        .unwrap();

    assert_eq!(
        app.call(&price, sku("a"))
            .await
            .unwrap()
            .result()
            .await
            .unwrap(),
        1
    );
    let run = app.submit_call(&price, sku("ab")).await.unwrap();
    assert_eq!(run.wait(Duration::from_secs(9)).await.unwrap(), 2);
    let many = app
        .submit_many_calls(&price, vec![sku("abc")])
        .await
        .unwrap();
    assert_eq!(many[0].result().await.unwrap(), 3);
    let keyed = app
        .submit_call_with_key("k", &price, sku("abcd"), None)
        .await;
    assert_eq!(keyed.unwrap().result().await.unwrap(), 4);
    let id = app
        .submit(&id_of(&price), args(&[("sku", "\"abcde\"")]))
        .await
        .unwrap();
    assert_eq!(
        app.get_status(&id).await.unwrap(),
        InvocationStatus::Success
    );
    assert_eq!(app.get_result(&id).await.unwrap().as_deref(), Some("5"));
    assert!(!app.cancel(&id).await.unwrap().was_cancelled());

    assert_eq!(calls.count(), 5);
    assert_eq!(
        calls.all()[..2],
        [json!({"sku": "a"}), json!({"sku": "ab"})]
    );
}

#[tokio::test]
async fn a_task_of_another_language_needs_a_mock() {
    let app = app();
    let error = app
        .submit_foreign_call(&foreign(), vec![1])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("app.mock_foreign()"), "{error}");
    let calls = app
        .mock_foreign(&foreign(), |prices| Ok(prices.iter().sum()))
        .unwrap();
    let sum = app
        .submit_foreign_call(&foreign(), vec![1, 2])
        .await
        .unwrap();
    assert_eq!(sum.result().await.unwrap(), 3);
    assert_eq!(calls.all(), [json!([1, 2])]);
}

#[tokio::test]
async fn then_and_when_all_run_at_once() {
    let app = app();
    app.mock(&PriceTask::new(), |_| Ok(5)).unwrap();
    let a = app.call(&PriceTask::new(), sku("a")).await.unwrap();
    let b = app.submit_call(&PriceTask::new(), sku("b")).await.unwrap();
    let twice = app
        .then(&a, &id_of(&DoubleTask::new()))
        .then(&id_of(&DoubleTask::new()))
        .submit()
        .await
        .unwrap();
    assert_eq!(twice.result().await.unwrap(), json!(20));
    let runs = [InvocationId::from(&a), InvocationId::from(&b)];
    let counted = app.when_all(&runs).then(&id_of(&CountTask::new()));
    assert_eq!(
        counted.submit().await.unwrap().result().await.unwrap(),
        json!(2)
    );

    let wrong = app
        .then(&a, &id_of(&DoubleTask::new()))
        .args(args(&[("amount", "1")]))
        .submit()
        .await;
    assert!(wrong
        .unwrap_err()
        .to_string()
        .contains("all its parameters"));
}

#[tokio::test]
async fn a_failure_reaches_the_last_step_as_with_a_worker() {
    let app = app();
    app.mock(&PriceTask::new(), |_| Err(no_price())).unwrap();
    let doubled = app.mock(&DoubleTask::new(), |_| Ok(0)).unwrap();
    let typed = app.call(&PriceTask::new(), sku("a")).await.unwrap();
    let id = InvocationId::from(&typed);
    assert!(matches!(
        typed.result().await.unwrap_err(),
        RustvelloError::Configuration { .. }
    ));

    let double = id_of(&DoubleTask::new());
    let steps = app.then(&id, &double).then(&double).submit().await.unwrap();
    assert_eq!(steps.status().await.unwrap(), InvocationStatus::Failed);
    let error = steps.result().await.unwrap_err().to_string();
    for part in [
        "EarlierRunFailed: this step never ran",
        &format!("price (run {id})"),
        "no price",
    ] {
        assert!(error.contains(part), "{part:?} not in {error}");
    }
    let later = app.then(&steps, &double).submit().await.unwrap();
    assert_eq!(later.result().await.unwrap_err().to_string(), error);
    assert_eq!(doubled.count(), 0);

    let anyway = app
        .when_all([&id])
        .on_failure(JoinFailurePolicy::Call)
        .then(&id_of(&CountTask::new()));
    assert_eq!(
        anyway.submit().await.unwrap().result().await.unwrap(),
        json!(0)
    );
}

#[tokio::test]
async fn mistakes_in_a_test_are_errors() {
    let message = app_in(false)
        .mock(&PriceTask::new(), |_| Ok(1))
        .unwrap_err()
        .to_string();
    assert!(
        message.contains("RUSTVELLO__DEV_MODE_FORCE_SYNC"),
        "{message}"
    );

    let app = app();
    let calls = app.mock(&PriceTask::new(), |_| Ok(1)).unwrap();
    let price = id_of(&PriceTask::new());
    let typo = app.submit(&price, args(&[("skuu", "\"a\"")])).await;
    assert!(typo.unwrap_err().to_string().contains("sku"));
    assert_eq!(calls.count(), 0);
}
