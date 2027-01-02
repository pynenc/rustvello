//! Bulk submit through the app: order, blocks, and what a failure leaves.

use std::collections::HashSet;
use std::sync::Arc;

use rustvello::app::RustvelloApp;
use rustvello::builder::RustvelloBuilder;
use rustvello::prelude::*;
use rustvello_core::error::RustvelloError;

fn task_id() -> TaskId {
    TaskId::new("submit_many", "echo")
}

fn args(x: &str) -> SerializedArguments {
    let mut args = SerializedArguments::new();
    args.insert("x", x);
    args
}

async fn app(builder: RustvelloBuilder, name: &str) -> RustvelloApp {
    let mut config = PayloadConfig::default();
    config.max_payload_size = 1_000_000;
    let mut app = builder
        .app_id(name)
        .payload_config(config)
        .build()
        .await
        .unwrap();
    app.register_task(task_id(), TaskConfig::default(), Arc::new(Ok))
        .unwrap();
    app
}

/// Submit 1,201 tasks and check that they are queued in order.
async fn keeps_order(app: &RustvelloApp) {
    let items = (0..1_201).map(|n| args(&n.to_string())).collect();
    let ids = app.submit_many(&task_id(), items).await.unwrap();
    assert_eq!(ids.iter().collect::<HashSet<_>>().len(), 1_201);
    let broker = app.broker();
    assert_eq!(broker.count_invocations(None).await.unwrap(), 1_201);
    for id in ids.iter().take(600) {
        assert_eq!(
            broker.retrieve_invocation(None).await.unwrap().as_ref(),
            Some(id)
        );
    }
    let empty = app.submit_many(&task_id(), Vec::new()).await.unwrap();
    assert!(empty.is_empty());
}

/// A list of `len` tasks whose item `bad` is too large to submit.
fn with_bad_item(len: usize, bad: usize) -> Vec<SerializedArguments> {
    let large = format!("\"{}\"", "x".repeat(2_000_000));
    (0..len)
        .map(|n| args(if n == bad { &large } else { "1" }))
        .collect()
}

async fn partial(app: &RustvelloApp, len: usize, bad: usize) -> (usize, usize) {
    match app.submit_many(&task_id(), with_bad_item(len, bad)).await {
        Err(RustvelloError::PartialSubmission {
            submitted,
            total,
            source,
        }) => {
            assert_eq!(total, len);
            assert!(matches!(*source, RustvelloError::PayloadTooLarge { .. }));
            (
                submitted,
                app.broker().count_invocations(None).await.unwrap(),
            )
        }
        other => panic!("expected a partial submission, got {other:?}"),
    }
}

#[tokio::test]
async fn memory_submits_one_by_one() {
    let app = app(Rustvello::builder().memory(), "many-memory").await;
    assert_eq!(partial(&app, 5, 3).await, (3, 3));
    app.broker().purge(None).await.unwrap();
    keeps_order(&app).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_saves_a_block_or_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("many.db");
    let app = app(
        Rustvello::builder().sqlite(path.to_str().unwrap(), "many"),
        "many",
    )
    .await;
    let refused = app.submit_many(&task_id(), with_bad_item(500, 499)).await;
    assert!(matches!(
        refused,
        Err(RustvelloError::PayloadTooLarge { .. })
    ));
    assert_eq!(app.broker().count_invocations(None).await.unwrap(), 0);
    // The bad item is in the second block: the first one stays.
    assert_eq!(partial(&app, 700, 600).await, (500, 500));
    app.broker().purge(None).await.unwrap();
    keeps_order(&app).await;
}
