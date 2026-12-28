//! The rate limit pages, their API, and the waits on the other pages.
//!
//! The lines are made directly in the rate limit store. The limits are per day, so
//! nothing gets due while a test runs.

#[allow(dead_code)]
mod common;

use std::sync::Arc;

use common::{create_test_app, should_keep_alive, start_test_server, TestAppSetup, TestServer};
use rustvello_core::publication::PublicationRoute;
use rustvello_core::rate::{waited_message, RateAnswer, RateKey, RateLimitStore, RateRequest};
use rustvello_core::runner::Runner;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::rate::{RateLimitBy, RatePolicy};
use rustvello_proto::status::InvocationStatus;

fn store(setup: &TestAppSetup) -> Arc<dyn RateLimitStore> {
    setup
        .orchestrator
        .rate_limits()
        .expect("a rate limit store")
}

/// Ten starts a day for one key of a task, three of them at once.
fn request(task: &str, key: &str) -> RateRequest {
    let label = if key.is_empty() {
        String::new()
    } else {
        format!("{{customer: <{key}>}}")
    };
    RateRequest::new(
        RateKey::new(TaskId::new("test", task), key),
        label,
        RatePolicy::new("10/d".parse().unwrap(), Some(3)).unwrap(),
        PublicationRoute {
            queue: "default".to_owned(),
            priority: 0.0,
        },
    )
}

/// Put `count` runs in the line, without records of their own.
async fn join(setup: &TestAppSetup, request: &RateRequest, count: usize) -> Vec<InvocationId> {
    let store = store(setup);
    let mut ids = Vec::with_capacity(count);
    for number in 0..count {
        let key = &request.key;
        let id =
            InvocationId::from_string(format!("{}-{}-{number:03}", key.task_id.name(), key.key));
        store.join_line(&id, request).await.unwrap();
        ids.push(id);
    }
    ids
}

async fn start(setup: &TestAppSetup, request: &RateRequest, id: &InvocationId) {
    let answer = store(setup).take_start(id, request).await.unwrap();
    assert!(matches!(answer, RateAnswer::Start { .. }), "{answer:?}");
}

/// Submit a run and put it in the line, as the runtime does.
async fn submit(setup: &TestAppSetup, request: &RateRequest, order: usize) -> InvocationId {
    let mut args = SerializedArguments::new();
    args.insert("order_id", order.to_string());
    let id = setup
        .app
        .submit(&TaskId::new("test", "process_order"), args)
        .await
        .unwrap();
    store(setup).join_line(&id, request).await.unwrap();
    id
}

async fn get(server: &TestServer, path: &str) -> (u16, String) {
    let response = server
        .client()
        .get(format!("{}{path}", server.url))
        .send()
        .await
        .unwrap();
    (response.status().as_u16(), response.text().await.unwrap())
}

async fn get_text(server: &TestServer, path: &str) -> String {
    let (status, body) = get(server, path).await;
    assert_eq!(status, 200, "{path}: {body}");
    body
}

async fn get_json(server: &TestServer, path: &str) -> serde_json::Value {
    serde_json::from_str(&get_text(server, path).await).unwrap()
}

async fn finish(server: TestServer) {
    if should_keep_alive(false) {
        server.keep_alive_until_ctrlc().await;
    } else {
        server.shutdown().await;
    }
}

#[tokio::test]
async fn test_overview_shows_the_longest_line_first() {
    let setup = create_test_app("test-rate-overview");
    let busy = request("send_mail", "k1");
    let runs = join(&setup, &busy, 8).await;
    for id in &runs[..3] {
        start(&setup, &busy, id).await;
    }
    // A limit on a whole task: its burst is free, so its run is ready.
    join(&setup, &request("report", ""), 1).await;
    let server = start_test_server(setup).await;

    let body = get_text(&server, "/rate-limits").await;
    for text in [
        "6 runs",
        "10 per day",
        "burst 3",
        "3 of 10",
        "aria-valuenow=\"30\"",
        "whole task",
        "Holds back work",
        "Ready to start",
    ] {
        assert!(body.contains(text), "{text}");
    }
    assert!(
        body.find("Holds back work").unwrap() < body.find("Ready to start").unwrap(),
        "the longest line comes first"
    );
    assert!(!body.contains("<k1>"), "the label is escaped");
    assert!(body.contains("key?task_id=rust%3A%3Atest.send_mail"));

    let part = get_text(&server, "/rate-limits/refresh?task_id=rust::test.report").await;
    assert!(!part.contains("<html"));
    assert!(part.contains("Ready to start"));
    assert!(
        !part.contains("Holds back work"),
        "only the limits of the task"
    );
    finish(server).await;
}

#[tokio::test]
async fn test_pages_are_bounded_with_many_keys() {
    let setup = create_test_app("test-rate-pages");
    for number in 0..120 {
        join(&setup, &request("send_mail", &format!("k{number:03}")), 1).await;
    }
    let server = start_test_server(setup).await;

    let rows = |body: &str| body.matches("role=\"meter\"").count();
    let first = get_text(&server, "/rate-limits").await;
    assert_eq!(rows(&first), 50);
    assert!(first.contains("limit=50&#38;page=2") || first.contains("limit=50&page=2"));
    let last = get_text(&server, "/rate-limits?page=3").await;
    assert_eq!(rows(&last), 20);
    let largest = get_text(&server, "/rate-limits?limit=100000").await;
    assert_eq!(rows(&largest), 100);

    let page = get_json(&server, "/api/rate-limits?limit=100000&offset=100").await;
    assert_eq!(page["limit"], 100);
    assert_eq!(page["count"], 20);
    assert_eq!(page["has_more"], false);
    let page = get_json(&server, "/api/rate-limits").await;
    assert_eq!(page["count"], 50);
    assert_eq!(page["has_more"], true);
    finish(server).await;
}

#[tokio::test]
async fn test_page_of_one_limit() {
    let setup = create_test_app("test-rate-key");
    let limit = request("send_mail", "k1");
    let runs = join(&setup, &limit, 8).await;
    for id in &runs[..3] {
        start(&setup, &limit, id).await;
    }
    let server = start_test_server(setup).await;

    let path = "?task_id=rust::test.send_mail&key=k1";
    let body = get_text(&server, &format!("/rate-limits/key{path}")).await;
    assert_eq!(body.matches("class=\"rate-window\"").count(), 60);
    assert!(body.contains("rate-column-current"));
    assert!(body.contains(">quota 10</text>"));
    assert!(body.contains("5 runs in line now. If no run joins"));
    assert!(body.contains("Holds back work"));
    let part = get_text(&server, &format!("/rate-limits/key/refresh{path}")).await;
    assert!(!part.contains("<html"));
    assert!(part.contains("rate-quota-line"));

    let report = get_json(&server, &format!("/api/rate-limits/key{path}")).await;
    let limit = &report["rate_limit"];
    assert_eq!(limit["quota"], 10);
    assert_eq!(limit["window"], 86_400);
    assert_eq!(limit["partition_key"], "k1");
    assert_eq!(limit["remaining"], 0);
    assert_eq!(limit["waiting"], 5);
    assert!(limit["last_start"].is_string());
    assert_eq!(limit["starts"].as_array().unwrap().len(), 60);

    for (path, expected) in [
        ("/rate-limits/key?task_id=rust::test.other", 404),
        ("/rate-limits/key", 400),
        ("/rate-limits?task_id=nonsense", 400),
        ("/api/rate-limits/key?task_id=rust::test.other", 404),
        ("/api/rate-limits/key", 400),
        ("/api/rate-limits?task_id=nonsense", 400),
    ] {
        assert_eq!(get(&server, path).await.0, expected, "{path}");
    }
    finish(server).await;
}

#[tokio::test]
async fn test_without_a_limited_task() {
    let server = start_test_server(create_test_app("test-rate-none")).await;
    let body = get_text(&server, "/rate-limits").await;
    assert!(body.contains("waits for a rate limit"));
    assert!(body.contains("No limit to show"));
    let page = get_json(&server, "/api/rate-limits").await;
    assert_eq!(page["supported"], true);
    assert_eq!(page["count"], 0);
    let queue = get_text(&server, "/broker/queue").await;
    assert!(!queue.contains("Waiting for a rate limit"));
    let capabilities = get_json(&server, "/api/capabilities").await;
    assert!(capabilities["json"]["rate_limits"].is_string());
    assert!(capabilities["investigation"]["rate_wait"].is_string());
    finish(server).await;
}

#[tokio::test]
async fn test_queue_page_counts_waiting_runs_apart() {
    let setup = create_test_app("test-rate-queue");
    join(&setup, &request("send_mail", "k1"), 8).await;
    join(&setup, &request("send_mail", "k2"), 2).await;
    join(&setup, &request("report", ""), 1).await;
    let server = start_test_server(setup).await;

    let queue = get_text(&server, "/broker/queue").await;
    assert!(queue.contains("Waiting for a rate limit"));
    assert!(queue.contains("11 runs wait."));
    assert!(queue.contains("/rate-limits?task_id=rust%3A%3Atest.send_mail"));
    let info = get_text(&server, "/broker/refresh").await;
    assert!(info.contains("11 runs wait for a"));

    let report = get_json(&server, "/api/queues").await;
    assert_eq!(
        report["rate_limited"],
        serde_json::json!({
            "total": 11,
            "complete": true,
            "tasks": { "rust::test.report": 1, "rust::test.send_mail": 10 },
        })
    );
    finish(server).await;
}

#[tokio::test]
async fn test_run_page_and_timeline_show_the_wait() {
    let setup = create_test_app("test-rate-run");
    let limit = request("process_order", "");
    let mut runs = Vec::new();
    for order in 0..5 {
        runs.push(submit(&setup, &limit, order).await);
    }
    // The first is taken after its wait, as a worker records it.
    let started = &runs[0];
    start(&setup, &limit, started).await;
    let since = chrono::Utc::now() - chrono::Duration::seconds(90);
    let worker = RunnerId::from_string("worker-1");
    let record = setup
        .orchestrator
        .set_invocation_status(started, InvocationStatus::Pending, Some(&worker))
        .await
        .unwrap();
    setup
        .state_backend
        .add_history(&InvocationHistory::new(
            started.clone(),
            record,
            Some(waited_message(since)),
        ))
        .await
        .unwrap();
    let server = start_test_server(setup).await;

    // The last one is not called yet.
    let last = &runs[4];
    let api = get_json(&server, &format!("/invocations/{last}/api")).await;
    assert_eq!(api["status"], "Registered", "its status does not change");
    let wait = &api["rate_wait"];
    assert_eq!(wait["limit"], "10/d");
    assert_eq!(wait["burst"], 3);
    assert!(wait["due"].is_null());
    assert_eq!(wait["runs_in_line"], 4);
    let report = get_json(&server, &format!("/invocations/{last}/investigation")).await;
    assert_eq!(report["rate_wait"], *wait);
    let body = get_text(&server, &format!("/invocations/{last}")).await;
    assert!(body.contains("Waits for its rate limit (10 per day)"));
    assert!(body.contains("4 runs in line; the last one starts at about"));
    assert!(body.contains("/rate-limits/key?task_id=rust%3A%3Atest.process_order"));

    let api = get_json(&server, &format!("/invocations/{started}/api")).await;
    assert!(api["rate_wait"].is_null());
    let body = get_text(&server, &format!("/invocations/{started}")).await;
    assert!(body.contains("waited 1 min 30 s for its rate limit"));

    let timeline = get_text(&server, "/invocations/timeline?time_range=5m").await;
    assert_eq!(
        timeline.matches("data-wait-kind=\"Rate limit\"").count(),
        1,
        "one row for the limit, not one per run"
    );
    assert!(
        timeline.contains("<b class=\"now n\">4</b>"),
        "the four that wait now"
    );
    assert!(timeline.contains(" of 10/d</span>"), "in use, of limit");
    finish(server).await;
}

/// A burst, the bar filling up, the line draining: the fixture of
/// `scripts/monitoring_rate_limits_clip.cjs`, which records it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "for recording a clip; runs until Ctrl-C"]
async fn rate_limit_clip_fixture() {
    const RUNS: usize = 60;
    let task_id = TaskId::new("shop", "send_mail");
    let register = |app: &mut rustvello::prelude::RustvelloApp| {
        let mut config = TaskConfig::default();
        config.rate_limit = Some("60/m".parse().unwrap());
        config.rate_limit_by = RateLimitBy::Keys;
        config.key_arguments = vec!["customer".to_owned()];
        config.rate_limit_burst = Some(10);
        app.register_task(task_id.clone(), config, Arc::new(|_| Ok("null".to_owned())))
            .unwrap();
    };
    let mut setup = create_test_app("rate-limit-clip");
    register(&mut setup.app);
    setup.task_ids.push(task_id.clone());
    let mut sender = rustvello::prelude::RustvelloApp::with_backends(
        setup.config.clone(),
        Arc::clone(&setup.broker),
        Arc::clone(&setup.orchestrator),
        Arc::clone(&setup.state_backend),
        Arc::clone(&setup.payloads),
    );
    register(&mut sender);
    let worker = std::mem::replace(
        &mut setup.app,
        rustvello::prelude::RustvelloApp::with_backends(
            setup.config.clone(),
            Arc::clone(&setup.broker),
            Arc::clone(&setup.orchestrator),
            Arc::clone(&setup.state_backend),
            Arc::clone(&setup.payloads),
        ),
    );
    let runner = tokio::spawn(async move {
        let _ = worker.into_runner().with_idle_sleep(50).run().await;
    });
    let submissions = tokio::spawn(async move {
        // The script opens the page first.
        tokio::time::sleep(std::time::Duration::from_secs(20)).await;
        for number in 0..RUNS {
            for (customer, share) in [("ada", 1), ("bob", 3)] {
                if number % share == 0 {
                    let mut args = SerializedArguments::new();
                    args.insert("customer", format!("\"{customer}\""));
                    args.insert("mail", number.to_string());
                    sender.submit(&task_id, args).await.unwrap();
                }
            }
        }
    });
    let server = start_test_server(setup).await;
    server.keep_alive_until_ctrlc().await;
    submissions.abort();
    runner.abort();
}
