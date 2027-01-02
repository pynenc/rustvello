#![allow(clippy::clone_on_ref_ptr)]
//! Every page of the dashboard, asked from a real server on a free port with in-memory
//! backends behind it.
//!
//! To look at the pages of a test in a browser:
//!
//! ```bash
//! KEEP_ALIVE=1 cargo test -p rustvello-monitoring \
//!     --test pages test_hierarchical_timeline -- --nocapture
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use rustvello::prelude::{ForeignTaskProxy, RayonRunner, RustvelloApp};
use rustvello_core::context::{InvocationContext, RunnerContext, INVOCATION_CTX, RUNNER_CTX};
use rustvello_core::runner::Runner;
use rustvello_core::state_backend::{StateBackend, StoredRunnerContext};
use rustvello_core::trigger::TriggerStore;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord, ALL_STATUSES};
use rustvello_proto::trigger::{
    ConditionId, EventRecord, TriggerDefinitionId, TriggerLogic, TriggerRunId,
    TriggerRunParticipant, TriggerRunRecord,
};
use rustvello_test_suite::whole::{WholeControl, WholeState};
use tokio::task::JoinHandle;

use crate::common::{
    create_hierarchical_test_app, create_test_app, next_page, register_hierarchical_tasks,
    seed_grandparents_only, seed_hierarchical_invocations, seed_invocations, start_test_server,
    start_test_server_with, TestAppSetup, TestServer,
};

/// For what has to happen: long, because a busy machine is slow.
const PATIENCE: Duration = Duration::from_secs(60);

async fn record_runner_status(
    state_backend: &Arc<dyn StateBackend>,
    invocation_id: &InvocationId,
    runner: &RunnerContext,
    status: InvocationStatus,
) {
    state_backend
        .store_runner_context(&StoredRunnerContext::from_runtime(runner))
        .await
        .expect("store runner context");

    let runner_id = runner.runner_id.clone();
    state_backend
        .add_history(
            &InvocationHistory::new(
                invocation_id.clone(),
                InvocationStatusRecord::new(status, Some(runner_id.clone())),
                None,
            )
            .with_runner(runner_id),
        )
        .await
        .expect("store invocation history");

    // Keep status timestamps strictly ordered for timeline and duration assertions.
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
}

/// The first page of the history of a run, as JSON.
async fn history_of(server: &TestServer, run: &str) -> Vec<serde_json::Value> {
    let page = server.json(&format!("/invocations/{run}/history")).await;
    page["history"].as_array().expect("a list").clone()
}

#[tokio::test]
async fn test_event_and_trigger_run_monitoring_views() {
    let setup = create_test_app("events-monitoring");
    let store: std::sync::Arc<dyn TriggerStore> = std::sync::Arc::clone(&setup.trigger_store);
    let timestamp = chrono::Utc::now();
    let event = EventRecord {
        event_id: "event-monitor-1".into(),
        event_code: "payment_received".into(),
        payload: serde_json::json!({"order_id": "ORD-42"}),
        timestamp,
        matched_condition_ids: vec![ConditionId::from("condition-payment")],
        valid_condition_ids: vec!["valid-payment".into()],
        triggered_invocation_ids: vec![InvocationId::from_string("triggered-invocation")],
        emitted_by_invocation_id: Some(InvocationId::from_string("source-invocation")),
        emitted_by_task_id: Some(TaskId::new("test", "source")),
        emitted_by_runner_id: None,
    };
    store.store_event(&event).await.unwrap();
    let run = TriggerRunRecord {
        trigger_run_id: TriggerRunId::from("trigger-run-monitor-1"),
        trigger_id: TriggerDefinitionId::from("trigger-payment"),
        task_id: TaskId::new("test", "target"),
        logic: TriggerLogic::Or,
        arguments: serde_json::json!({"order_id": "ORD-42"}),
        participants: vec![TriggerRunParticipant {
            context_type: "event".into(),
            condition_id: ConditionId::from("condition-payment"),
            valid_condition_id: "valid-payment".into(),
            event_id: Some(event.event_id.clone()),
            source_invocation_id: None,
            context_summary: "payment_received".into(),
        }],
        claimed_at: timestamp,
        executed_at: Some(timestamp),
        planned_invocation_id: None,
        triggered_invocation_id: Some(InvocationId::from_string("triggered-invocation")),
        atomic_service_run_id: None,
        atomic_service_runner_id: None,
        skipped_reason: None,
    };
    store.store_trigger_run(&run).await.unwrap();

    let server = start_test_server(setup).await;
    let client = server.client();

    let response = client
        .get(format!("{}/events?event_code=payment_received", server.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let list = response.text().await.unwrap();
    assert!(list.contains("event-monitor-1"));
    assert!(list.contains("1 condition met"));
    assert!(list.contains("1 run started"));
    assert!(list.contains("name=\"triggered\""));
    assert!(list.contains("Remove the filter Code payment_received"));
    assert!(list.contains("1 on this page"));
    assert!(list.contains("/events/event-monitor-1/trace"));
    assert!(list.contains("/invocations/timeline?"));
    assert!(list.contains("inv_ids=source-invocation%2Ctriggered-invocation"));
    assert!(list.contains("class=\"evt-at\""));

    let filtered_response = client
        .get(format!(
            "{}/events?event_code=payment_received&triggered=only&matched=only",
            server.url
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(filtered_response.status(), 200);
    let filtered_list = filtered_response.text().await.unwrap();
    assert!(filtered_list.contains("Remove the filter Only started a run"));
    assert!(filtered_list.contains("Remove the filter Only met a condition"));

    let response = client
        .get(format!("{}/events/event-monitor-1", server.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let detail = response.text().await.unwrap();
    assert!(detail.contains("ORD-42"));
    assert!(detail.contains("/trigger-runs/trigger-run-monitor-1"));
    assert!(detail.contains("/events/event-monitor-1/api"));
    assert!(detail.contains("/events/event-monitor-1/trace"));
    assert!(detail.contains("Participants"));
    assert!(detail.contains("selected=source-invocation"));
    assert!(
        !detail.contains("start_date="),
        "event links with invocation scope should let the timeline fit actual invocation history"
    );

    let response = client
        .get(format!("{}/events/event-monitor-1/api", server.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let event_api: serde_json::Value = response.json().await.unwrap();
    assert_eq!(event_api["event"]["event_code"], "payment_received");
    assert_eq!(
        event_api["trigger_runs"][0]["trigger_run_id"],
        "trigger-run-monitor-1"
    );
    assert!(event_api["links"]["timeline"].as_str().is_some_and(|href| {
        href.contains("/invocations/timeline?")
            && href.contains("selected=source-invocation")
            && !href.contains("start_date=")
    }));

    let response = client
        .get(format!("{}/events/event-monitor-1/trace", server.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let trace: serde_json::Value = response.json().await.unwrap();
    assert_eq!(trace["focus_kind"], "event");
    assert!(trace["generated_invocation_ids"]
        .as_array()
        .is_some_and(|ids| ids.iter().any(|id| id == "triggered-invocation")));

    let response = client
        .get(format!("{}/trigger-runs/trigger-run-monitor-1", server.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let run_detail = response.text().await.unwrap();
    assert!(run_detail.contains("condition-payment"));
    assert!(run_detail.contains("valid-payment"));
    assert!(run_detail.contains("/events/event-monitor-1"));

    server.shutdown().await;
}

#[tokio::test]
async fn test_event_timeline_link_fits_generated_invocation_history() {
    let setup = create_test_app("events-generated-invocation-timeline");
    let generated_ids = seed_invocations(&setup.app, 1)
        .await
        .expect("seed generated invocation");
    let generated_id = InvocationId::from_string(generated_ids[0].clone());
    let history = setup
        .state_backend
        .get_history(&generated_id)
        .await
        .expect("generated invocation history");
    let invocation_start = history
        .iter()
        .map(|entry| {
            entry
                .history_timestamp
                .unwrap_or(entry.status_record.timestamp)
        })
        .min()
        .expect("generated invocation has history");

    let store: std::sync::Arc<dyn TriggerStore> = std::sync::Arc::clone(&setup.trigger_store);
    let event_timestamp = invocation_start - chrono::Duration::seconds(1);
    let event = EventRecord {
        event_id: "event-generated-later".into(),
        event_code: "late_trigger".into(),
        payload: serde_json::json!({"order_id": "ORD-late"}),
        timestamp: event_timestamp,
        matched_condition_ids: vec![ConditionId::from("condition-late")],
        valid_condition_ids: vec!["valid-late".into()],
        triggered_invocation_ids: vec![generated_id.clone()],
        emitted_by_invocation_id: None,
        emitted_by_task_id: None,
        emitted_by_runner_id: Some(RunnerId::from_string("runner-event-source")),
    };
    store.store_event(&event).await.unwrap();
    store
        .store_trigger_run(&TriggerRunRecord {
            trigger_run_id: TriggerRunId::from("trigger-run-generated-later"),
            trigger_id: TriggerDefinitionId::from("trigger-late"),
            task_id: TaskId::new("test", "process_order"),
            logic: TriggerLogic::And,
            arguments: serde_json::json!({"order_id": "ORD-late"}),
            participants: vec![TriggerRunParticipant {
                context_type: "event".into(),
                condition_id: ConditionId::from("condition-late"),
                valid_condition_id: "valid-late".into(),
                event_id: Some(event.event_id.clone()),
                source_invocation_id: None,
                context_summary: "late_trigger".into(),
            }],
            claimed_at: invocation_start,
            executed_at: Some(invocation_start),
            planned_invocation_id: None,
            triggered_invocation_id: Some(generated_id.clone()),
            atomic_service_run_id: None,
            atomic_service_runner_id: None,
            skipped_reason: None,
        })
        .await
        .unwrap();

    let server = start_test_server(setup).await;
    let client = server.client();

    let response = client
        .get(format!("{}/events/event-generated-later/api", server.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let event_api: serde_json::Value = response.json().await.unwrap();
    let timeline_path = event_api["links"]["timeline"]
        .as_str()
        .expect("event timeline link");
    assert!(timeline_path.contains("selected="));
    assert!(timeline_path.contains("inv_ids="));
    assert!(
        !timeline_path.contains("start_date=") && !timeline_path.contains("time_range=custom"),
        "event timeline links with invocation IDs must not use event-time-only custom windows"
    );
    let query = timeline_path.split_once('?').expect("timeline query").1;
    let rendered_scope = url::form_urlencoded::parse(query.as_bytes())
        .find_map(|(key, value)| (key == "inv_ids").then(|| value.into_owned()))
        .expect("invocation scope");
    assert_eq!(rendered_scope, generated_ids[0]);

    let timeline = client
        .get(format!("{}{timeline_path}", server.url))
        .send()
        .await
        .expect("event timeline request");
    assert_eq!(timeline.status(), 200);
    let timeline = timeline.text().await.expect("timeline body");
    assert!(
        timeline.contains(&format!("data-invocation-id=\"{}\"", generated_ids[0])),
        "event timeline link should render the generated invocation instead of an empty timeline"
    );
    assert!(
        !timeline.contains("No invocation history in this time range."),
        "generated invocation history should define the visible timeline range"
    );

    let detail = client
        .get(format!("{}/events/event-generated-later", server.url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(detail.contains("event-generated-later"));
    assert!(detail.contains("selected="));
    assert!(!detail.contains("start_date="));

    server.shutdown().await;
}

#[tokio::test]
async fn test_dashboard_home() {
    let setup = create_test_app("test-dashboard");
    seed_invocations(&setup.app, 3)
        .await
        .expect("seed invocations");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client.get(&server.url).send().await.expect("home request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(body.contains("test-dashboard"), "should show app id");
    assert!(body.contains("<h1>Overview</h1>"), "should have its title");
    assert!(body.contains("data-refresh=\"5\""), "a live page refreshes");
    // Nobody works on them, and the page says so.
    assert!(body.contains("3 runs are stuck"), "{body}");
    assert!(body.contains("queue default"), "names the queue");
    assert!(body.contains("nothing starts them: no worker answers"));
    assert!(!body.contains("Nothing wrong"));

    // A range that is over: its end does not move, so the page does not refresh.
    let past = format!(
        "{}/?time_range=custom&start_date=2020-01-01T10:00:00&end_date=2020-01-01T10:15:00",
        server.url
    );
    let resp = client.get(past).send().await.expect("past request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(body.contains("No run in this time range"), "{body}");
    assert!(body.contains("3 runs are stored from other times."));
    assert!(!body.contains("data-refresh="));

    server.finish().await;
}

#[tokio::test]
async fn test_dashboard_home_of_an_app_without_a_run() {
    let server = start_test_server(create_test_app("test-first-run")).await;
    let client = server.client();

    let resp = client.get(&server.url).send().await.expect("home request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(body.contains("Failed runs"), "the tiles stay");
    assert!(body.contains("No run in the last 15 min"), "{body}");
    assert!(body.contains("Look at the"), "offers a larger range");
    assert!(body.contains("send the first one"));
    // No worker was ever seen, so nothing is called fine.
    assert!(body.contains("No worker was seen in the last 15 min"));
    assert!(!body.contains("Nothing wrong"));

    server.finish().await;
}

#[tokio::test]
async fn test_settings_page() {
    let server = start_test_server(create_test_app("test-settings")).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/settings", server.url))
        .send()
        .await
        .expect("settings request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    for text in [
        "In-Memory",
        "href=\"/state-backend\"",
        "5 min of silence",
        "deleted after 7 d",
        "runner_dead_after_seconds",
        " registered</a>",
    ] {
        assert!(body.contains(text), "{text}: {body}");
    }
    assert!(!body.contains("Read-only monitor"));

    server.finish().await;
}

#[tokio::test]
async fn test_broker_page() {
    let setup = create_test_app("test-broker");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/broker", server.url))
        .send()
        .await
        .expect("broker request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(body.contains("<h1>Queues</h1>"), "should have its heading");

    // Test broker queue endpoint
    let resp = client
        .get(format!("{}/broker/queue?limit=5", server.url))
        .send()
        .await
        .expect("broker queue request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("queue body");
    assert!(body.contains("no run waits"), "should show pending count");

    server.finish().await;
}

#[tokio::test]
async fn test_orchestrator_page() {
    let setup = create_test_app("test-orchestrator");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/orchestrator", server.url))
        .send()
        .await
        .expect("orchestrator request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("Orchestrator"),
        "should have orchestrator heading"
    );
    assert!(
        body.contains("In-Memory: it knows the status"),
        "should name the backend"
    );
    assert!(
        body.contains("Runs by status"),
        "should show the runs by status"
    );
    assert!(
        body.contains("Workers that answer"),
        "should count the workers"
    );
    assert!(
        body.contains("Looks for lost runs every"),
        "should show the settings of the recovery"
    );

    server.finish().await;
}

#[tokio::test]
async fn test_state_backend_page() {
    let setup = create_test_app("test-state-backend");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/state-backend", server.url))
        .send()
        .await
        .expect("state-backend request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("<h1>State backend</h1>"),
        "should have its heading"
    );
    assert!(
        body.contains("In-Memory") || body.contains("MemStateBackend"),
        "should show backend type name"
    );
    assert!(body.contains("Danger zone"), "should offer the purge");

    server.finish().await;
}

#[tokio::test]
async fn test_payloads_page() {
    let setup = create_test_app("test-payloads");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/payloads", server.url))
        .send()
        .await
        .expect("payloads request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(body.contains("Payloads"), "should have Payloads heading");
    assert!(body.contains("LocalPayloadStore"), "should name the store");
    assert!(
        body.contains("Kept here from"),
        "should say from which size a value is stored"
    );
    assert!(
        body.contains("zstd level"),
        "should show compression config"
    );
    assert!(body.contains("Sweep now"), "should offer a sweep");
    assert!(body.contains("Danger zone"), "should offer the purge");

    let resp = client
        .get(format!("{}/payloads/{}", server.url, "0".repeat(64)))
        .send()
        .await
        .expect("missing payload request");
    assert_eq!(resp.status(), 404);

    server.finish().await;
}

/// A large argument and result show as a reference on the detail page and
/// in the investigation API; the full text loads only from `/payloads/{digest}`.
#[tokio::test]
async fn test_stored_payloads_show_as_references() {
    let setup = create_test_app("test-payload-refs");
    let state_backend = setup.state_backend.clone();
    let payloads = setup.payloads.clone();
    let task_id = rustvello_proto::identifiers::TaskId::new("test", "process_order");
    let big = format!("\"{}\"", "x".repeat(200_000));
    let mut args = SerializedArguments::new();
    args.insert("order_id", big.clone());
    let inv_id = setup
        .app
        .submit(&task_id, args)
        .await
        .expect("submit with a large argument");
    let result = payloads
        .seal("result", big.clone())
        .await
        .expect("seal result");
    let digest = result.digest().into_owned();
    assert!(result.is_stored(), "200 KB is above the inline threshold");
    rustvello_core::state_backend::StateBackendCore::store_result(
        state_backend.as_ref(),
        &inv_id,
        &result,
    )
    .await
    .expect("store result");

    let server = start_test_server(setup).await;
    let client = server.client();

    let detail = client
        .get(format!("{}/invocations/{inv_id}", server.url))
        .send()
        .await
        .expect("detail request")
        .text()
        .await
        .expect("detail body");
    // The preview, HTML-escaped (`<` becomes an entity).
    assert!(detail.contains("stored 200.0 KB"));
    assert!(detail.contains(&format!("/payloads/{digest}")));
    assert!(
        !detail.contains(&"x".repeat(1000)),
        "the value is never loaded"
    );

    let api: serde_json::Value = client
        .get(format!("{}/invocations/{inv_id}/investigation", server.url))
        .send()
        .await
        .expect("investigation request")
        .json()
        .await
        .expect("investigation json");
    assert_eq!(
        api["result"]["stored_payload"]["link"],
        format!("/payloads/{digest}")
    );
    assert!(api["arguments"]["order_id"]["stored_payload"]["size"].is_u64());

    let full = client
        .get(format!("{}/payloads/{digest}", server.url))
        .send()
        .await
        .expect("payload request");
    assert_eq!(full.status(), 200);
    assert!(full
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("text/plain")));
    assert_eq!(full.text().await.expect("payload body"), big);

    let download = client
        .get(format!("{}/payloads/{digest}?whole=true", server.url))
        .send()
        .await
        .expect("download request");
    assert_eq!(download.status(), 200);
    let name = &download.headers()["content-disposition"];
    assert!(name.to_str().unwrap().starts_with("attachment"));
    assert_eq!(download.text().await.expect("all of it"), big);

    server.finish().await;
}

#[tokio::test]
async fn test_tasks_list() {
    let setup = create_test_app("test-tasks-list");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/tasks", server.url))
        .send()
        .await
        .expect("tasks request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("process_order"),
        "should list registered tasks"
    );
    assert!(
        body.contains("No run in the last 15 min") && body.contains("/tasks?time_range=1w"),
        "a list without runs says where it looked and offers longer ranges"
    );

    server.finish().await;
}

#[tokio::test]
async fn test_tasks_detail() {
    let setup = create_test_app("test-tasks-detail");
    seed_invocations(&setup.app, 2)
        .await
        .expect("seed invocations");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/tasks/rust::test.process_order", server.url))
        .send()
        .await
        .expect("task detail request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("rust::test.process_order"),
        "should show canonical task ID"
    );
    assert!(body.contains("Language"), "should show task language");
    assert!(
        body.contains("rust"),
        "should show Rust as the task language"
    );
    assert!(body.contains("Module"), "should show task module");
    assert!(body.contains("Function"), "should show task function");
    assert!(
        body.contains("Task options") && body.contains("2 waiting"),
        "should show the options and what the task did in the time range"
    );
    assert!(
        body.contains("2 stored, whenever they ran")
            && body.matches("view-in-timeline-link").count() == 2,
        "should show the stored runs, each with its place in the timeline"
    );
    assert!(
        body.contains("task_id=rust%3A%3Atest.process_order"),
        "task timeline actions should preserve the task scope"
    );

    server.finish().await;
}

#[tokio::test]
async fn test_invocations_list() {
    let setup = create_test_app("test-invocations-list");
    let inv_ids = seed_invocations(&setup.app, 3)
        .await
        .expect("seed invocations");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/invocations", server.url))
        .send()
        .await
        .expect("invocations request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("3 runs") && !inv_ids.iter().any(|id| body.contains(id.as_str())),
        "runs that wait for the same reason are one line"
    );

    let body = server.page("/invocations?order=new").await;
    for id in &inv_ids {
        assert!(
            body.contains(&format!("href=\"/invocations/{id}\"")),
            "every run has its line in the plain order"
        );
    }

    server.finish().await;
}

/// The open run is in the address, and the script gets the same column alone.
#[tokio::test]
async fn test_invocations_list_opens_a_run_beside_the_list() {
    let setup = create_test_app("test-invocations-open");
    let inv_ids = seed_invocations(&setup.app, 2)
        .await
        .expect("seed invocations");
    let server = start_test_server(setup).await;
    let (first, second) = (&inv_ids[0], &inv_ids[1]);

    let page = server
        .page(&format!("/invocations?order=new&open={first}"))
        .await;
    assert!(page.contains("Status history") && page.contains("Open full page"));
    assert!(page.contains(&format!("data-open=\"{first}\" class=\"sel\"")));
    assert!(page.contains(&format!("data-open=\"{second}\">")));

    let column = server
        .page(&format!("/invocations/{first}/panel?order=new"))
        .await;
    assert!(column.contains("Status history") && !column.contains("<html"));
    assert!(
        column.contains("href=\"/invocations?order=new\" data-close"),
        "closing goes back to the same list"
    );

    let missing = server
        .client()
        .get(format!("{}/invocations/no-such-run/panel", server.url))
        .send()
        .await
        .expect("panel request");
    assert_eq!(missing.status(), 404);
    let missing = missing.text().await.expect("panel body");
    assert!(missing.contains("There is no run with this id."));

    server.finish().await;
}

/// An old link with a status name selects the tab of that status.
#[tokio::test]
async fn test_invocations_list_old_status_link_selects_its_tab() {
    let setup = create_test_app("test-invocations-status");
    seed_invocations(&setup.app, 1)
        .await
        .expect("seed invocations");
    let server = start_test_server(setup).await;

    let page = server.page("/invocations?status=Failed").await;
    assert!(page.contains("1 run in the last 15 min, none of them failed."));
    assert!(page.contains("href=\"/invocations?state=failed\" class=\"on\""));

    server.finish().await;
}

#[tokio::test]
async fn test_invocations_list_timeline_link_preserves_visible_scope() {
    let setup = create_test_app("test-invocations-list-timeline");
    let inv_ids = seed_invocations(&setup.app, 3)
        .await
        .expect("seed invocations");
    let server = start_test_server(setup).await;
    let client = server.client();

    let response = client
        .get(format!("{}/invocations?state=waiting", server.url))
        .send()
        .await
        .expect("invocations request");
    assert_eq!(response.status(), 200);
    let body = response.text().await.expect("invocations body");
    let action_position = body
        .find("invocation-list-timeline-link")
        .expect("list timeline action");
    let href_start = body[..action_position]
        .rfind("href=\"")
        .expect("list timeline href")
        + 6;
    let href_end = href_start
        + body[href_start..]
            .find('"')
            .expect("end of list timeline href");
    let timeline_path = body[href_start..href_end].replace("&#38;", "&");
    assert!(
        timeline_path.starts_with("/invocations/timeline?")
            && timeline_path.contains("time_range=15m"),
        "the list-level timeline link should carry the visible invocation scope"
    );
    let query = timeline_path.split_once('?').expect("timeline query").1;
    let rendered_scope = url::form_urlencoded::parse(query.as_bytes())
        .find_map(|(key, value)| (key == "inv_ids").then(|| value.into_owned()))
        .expect("invocation scope");
    let rendered_ids = rendered_scope
        .split(',')
        .collect::<std::collections::HashSet<_>>();
    let expected_ids = inv_ids
        .iter()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(rendered_ids, expected_ids);

    let timeline = client
        .get(format!("{}{timeline_path}", server.url))
        .send()
        .await
        .expect("scoped timeline request");
    assert_eq!(timeline.status(), 200);
    let timeline = timeline.text().await.expect("timeline body");
    assert!(timeline.contains("data-timeline-start="));
    for invocation_id in &inv_ids {
        assert!(
            timeline.contains(&format!("data-invocation-id=\"{invocation_id}\"")),
            "scoped timeline should render invocation {invocation_id}"
        );
    }

    // An open run has a link of its own, with the run selected.
    let panel = client
        .get(format!("{}/invocations?open={}", server.url, inv_ids[0]))
        .send()
        .await
        .expect("open run request")
        .text()
        .await
        .expect("open run body");
    let row_href_start = panel
        .find("/invocations/timeline?selected=")
        .expect("link of the run");
    let row_href_end = row_href_start + panel[row_href_start..].find('"').expect("end of the link");
    let row_timeline_path = panel[row_href_start..row_href_end].replace("&#38;", "&");
    let row_timeline = client
        .get(format!("{}{row_timeline_path}", server.url))
        .send()
        .await
        .expect("row timeline request");
    assert_eq!(row_timeline.status(), 200);
    let row_timeline = row_timeline.text().await.expect("row timeline body");
    let row_query = row_timeline_path
        .split_once('?')
        .expect("row timeline query")
        .1;
    let selected_id = url::form_urlencoded::parse(row_query.as_bytes())
        .find_map(|(key, value)| (key == "selected").then(|| value.into_owned()))
        .expect("selected invocation");
    assert!(row_timeline.contains(&format!("data-invocation-id=\"{selected_id}\"")));

    server.finish().await;
}

#[tokio::test]
async fn test_invocations_detail() {
    let setup = create_test_app("test-inv-detail");
    let inv_ids = seed_invocations(&setup.app, 1)
        .await
        .expect("seed invocations");
    let server = start_test_server(setup).await;
    let client = server.client();

    let inv_id = &inv_ids[0];
    let resp = client
        .get(format!("{}/invocations/{inv_id}", server.url))
        .send()
        .await
        .expect("invocation detail request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(body.contains(inv_id), "should show full invocation ID");
    assert!(body.contains("called from outside a task"));
    assert!(body.contains("waits in queue default"));
    assert!(body.contains("data-refresh="), "it did not end yet");
    assert!(body.contains(&format!("/invocations/{inv_id}/rerun")));
    assert!(body.contains("ORD-0000"), "its argument");
    assert!(
        body.contains("<dt>Recoveries</dt>"),
        "the options are known"
    );

    server.finish().await;
}

/// A monitor that changes nothing has no button that would.
#[tokio::test]
async fn test_run_page_read_only_cannot_run_again() {
    let setup = create_test_app("test-inv-read-only");
    let inv_ids = seed_invocations(&setup.app, 1).await.expect("seed");
    let server = start_test_server_with(setup, true).await;
    let page = server
        .client()
        .get(format!("{}/invocations/{}", server.url, inv_ids[0]))
        .send()
        .await
        .expect("run page request")
        .text()
        .await
        .expect("run page body");
    assert!(page.contains(&inv_ids[0]) && !page.contains("/rerun"));
    server.finish().await;
}

#[tokio::test]
async fn test_invocations_history_json() {
    let setup = create_test_app("test-inv-history");
    let inv_ids = seed_invocations(&setup.app, 1)
        .await
        .expect("seed invocations");
    let server = start_test_server(setup).await;
    let client = server.client();

    let inv_id = &inv_ids[0];
    let resp = client
        .get(format!("{}/invocations/{inv_id}/history", server.url))
        .send()
        .await
        .expect("history request");
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.expect("json");
    let entries = body["history"].as_array().expect("a list of entries");
    assert!(body["next"].is_null(), "one page has all: {body}");
    assert!(
        !entries.is_empty(),
        "history should have at least one entry after seeding"
    );
    // Each entry must have status and timestamp fields
    let first = &entries[0];
    assert!(
        first["status"].is_string(),
        "history entry should have a string status field"
    );
    assert!(
        first["timestamp"].is_string(),
        "history entry should have a string timestamp field"
    );
    // The first entry should be Registered (from seeding)
    assert_eq!(
        first["status"].as_str().unwrap(),
        "Registered",
        "first history entry should be Registered"
    );

    server.finish().await;
}

#[tokio::test]
async fn test_invocations_api_json() {
    let setup = create_test_app("test-inv-api");
    let inv_ids = seed_invocations(&setup.app, 1)
        .await
        .expect("seed invocations");
    let server = start_test_server(setup).await;
    let client = server.client();

    let inv_id = &inv_ids[0];
    let resp = client
        .get(format!("{}/invocations/{inv_id}/api", server.url))
        .send()
        .await
        .expect("api request");
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.expect("json");
    assert_eq!(body["invocation_id"], *inv_id);
    assert!(
        body["task_id"].as_str().unwrap().contains("process_order"),
        "API should show the task_id"
    );
    assert!(body["call_id"].is_string(), "API should include call_id");
    assert!(body["status"].is_string(), "API should include status");
    assert!(
        body["created_at"].is_string(),
        "API should include created_at timestamp"
    );
    assert!(
        body["updated_at"].is_string(),
        "API should include updated_at timestamp"
    );

    server.finish().await;
}

#[tokio::test]
async fn test_invocations_timeline() {
    let setup = create_test_app("test-timeline");
    seed_invocations(&setup.app, 5)
        .await
        .expect("seed invocations");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/invocations/timeline", server.url))
        .send()
        .await
        .expect("timeline request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("<h1>Timeline</h1>") && body.contains("5 runs in the last 15 min"),
        "the head says how many runs in which time"
    );
    assert!(
        body.contains("id=\"timeline-zoom-in\"") && body.contains("id=\"timeline-zoom-out\""),
        "should have the zoom buttons"
    );
    assert!(
        body.contains("data-timeline-start=") && body.contains("data-timeline-end="),
        "should expose the time bounds for drag-to-zoom"
    );
    assert!(
        body.contains("data-wait-kind=\"Queue\"") && body.contains("<b class=\"now n\">5</b>"),
        "should say that five runs wait in a queue"
    );
    let timeline_position = body.find("id=\"timeline-container\"").unwrap();
    let histogram_position = body.find("data-histogram-panel").unwrap();
    assert!(timeline_position < histogram_position);
    assert!(body.contains("Apply"), "should have filter Apply button");

    let resp = client
        .get(format!(
            "{}/invocations/timeline?time_range=custom&start_date=2026-09-04T19%3A40%3A35.412070%2B00%3A00&end_date=2026-09-04T19%3A40%3A35.416259%2B00%3A00",
            server.url
        ))
        .send()
        .await
        .expect("custom timeline request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("custom timeline body");
    assert!(
        body.contains(r#"name="start_date" step="0.001" value="2026-09-04T19:40:35.412""#)
            && body.contains(r#"name="end_date" step="0.001" value="2026-09-04T19:40:35.416""#),
        "RFC3339 custom timeline links should be echoed as valid datetime-local values"
    );
    assert!(
        body.contains("No run in 19:40:35 to 19:40:35 UTC, 4 Sep.")
            && body.contains("Look at a longer time"),
        "an empty page says where it looked and offers more"
    );

    server.finish().await;
}

/// Render both directions of a cross-language call:
/// Rust external -> Python task -> Rust child task.
#[tokio::test]
async fn test_timeline_renders_complete_invocation_history() {
    let mut setup = create_test_app("test-timeline-lifecycle");
    let python_task_id = TaskId::for_language(TaskLanguage::Python, "test", "prepare_order");
    setup
        .app
        .register_foreign(ForeignTaskProxy::<String, String>::new(
            python_task_id.clone(),
        ))
        .expect("register Python task proxy");
    setup.task_ids.push(python_task_id.clone());

    let rust_task_id = TaskId::new("test", "process_order");
    let app_id: Arc<str> = Arc::from("test-timeline-lifecycle");
    let rust_external = RunnerContext::new_with_runtime(
        RunnerId::from_string("rust-external"),
        Arc::clone(&app_id),
        "ExternalRunner",
        TaskLanguage::Rust,
        rustvello_proto::identifiers::ExecutorKind::Tokio,
    );
    let python_worker = RunnerContext::new_with_runtime(
        RunnerId::from_string("python-worker"),
        Arc::clone(&app_id),
        "PythonWorker",
        TaskLanguage::Python,
        rustvello_proto::identifiers::ExecutorKind::Python,
    );
    let rust_worker = RunnerContext::new_with_runtime(
        RunnerId::from_string("rust-worker"),
        app_id,
        "RustWorker",
        TaskLanguage::Rust,
        rustvello_proto::identifiers::ExecutorKind::Rayon,
    );

    let mut python_args = SerializedArguments::new();
    python_args.insert("order_id", "ORD-PYTHON");
    let python_invocation_id = RUNNER_CTX
        .scope(
            rust_external,
            setup.app.submit(&python_task_id, python_args),
        )
        .await
        .expect("Rust side should submit the Python task");

    record_runner_status(
        &setup.state_backend,
        &python_invocation_id,
        &python_worker,
        InvocationStatus::Pending,
    )
    .await;
    record_runner_status(
        &setup.state_backend,
        &python_invocation_id,
        &python_worker,
        InvocationStatus::Running,
    )
    .await;

    let python_invocation_context = InvocationContext {
        steps: Default::default(),
        invocation_id: python_invocation_id.clone(),
        task_id: python_task_id.clone(),
        workflow: None,
        is_workflow_defining: false,
        state_backend: Some(Arc::clone(&setup.state_backend)),
        payloads: Some(Arc::clone(&setup.payloads)),
        parent_invocation_id: None,
        num_retries: 0,
        trace_context: Default::default(),
    };
    let mut rust_args = SerializedArguments::new();
    rust_args.insert("order_id", "ORD-RUST");
    let rust_invocation_id = RUNNER_CTX
        .scope(
            python_worker.clone(),
            INVOCATION_CTX.scope(
                python_invocation_context,
                setup.app.submit(&rust_task_id, rust_args),
            ),
        )
        .await
        .expect("Python side should submit the Rust task");

    for status in [
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Success,
    ] {
        record_runner_status(
            &setup.state_backend,
            &rust_invocation_id,
            &rust_worker,
            status,
        )
        .await;
    }
    record_runner_status(
        &setup.state_backend,
        &python_invocation_id,
        &python_worker,
        InvocationStatus::Success,
    )
    .await;

    let server = start_test_server(setup).await;
    let body = server
        .client()
        .get(format!("{}/invocations/timeline", server.url))
        .send()
        .await
        .expect("timeline request")
        .text()
        .await
        .expect("timeline body");

    for (id, task) in [
        (&python_invocation_id, "python::test.prepare_order"),
        (&rust_invocation_id, "rust::test.process_order"),
    ] {
        assert!(
            body.contains(&format!(
                "data-state=\"Success\" data-invocation-id=\"{id}\" data-task-key=\"{task}\""
            )),
            "timeline should render the run of {task} on its worker"
        );
    }
    assert!(
        body.contains("data-wait-kind=\"Queue\""),
        "the time before a worker had them is a wait"
    );
    assert!(body.contains("id=\"run-panel\""), "a run opens in the page");
    let points = body
        .split("id=\"timeline-paths\">")
        .nth(1)
        .and_then(|rest| rest.split("</script>").next())
        .expect("the points of the runs");
    let points: serde_json::Value = serde_json::from_str(points).expect("points as JSON");
    let runs = points["runs"].as_array().expect("runs");
    let at = |id: &InvocationId| {
        runs.iter()
            .position(|run| run["id"] == id.as_str())
            .expect("every run has points")
    };
    let (parent, child) = (at(&python_invocation_id), at(&rust_invocation_id));
    assert_eq!(runs[child]["parent"], parent);
    let rows: Vec<u64> = runs[child]["points"]
        .as_array()
        .expect("points")
        .iter()
        .filter_map(|point| point[0].as_u64())
        .collect();
    assert_eq!(rows.len(), 4, "one point for each status");
    assert_ne!(rows[0], rows[1], "submitted at its parent, run elsewhere");
    for row in rows {
        assert!(
            body.contains(&format!("data-row=\"{row}\"")),
            "the row {row} of a point is on the page"
        );
    }
    assert!(
        body.contains("data-histogram-start=") && body.contains("data-bucket-start="),
        "should render an aligned occupancy histogram"
    );
    assert!(
        body.contains("viewBox=\"0 0 1100 ")
            && body.contains("data-histogram-left=\"0\"")
            && body.contains("data-histogram-right=\"1100\""),
        "the histogram should fill the track of the timeline from edge to edge"
    );
    assert!(
        body.contains("<summary class=\"bt\">Filters</summary>")
            && !body.contains("aria-label=\"Active filters\""),
        "timeline filters should start as a small closed menu"
    );
    assert!(
        body.contains("/static/js/timeline.js") && body.contains("/static/js/histogram.js"),
        "the histogram should show its time on the timeline"
    );
    assert!(
        body.contains("data-statuses=\"pending,running\""),
        "default occupancy should show pending/running with a visible scale"
    );
    assert!(
        body.contains(">Busy Rust slots<")
            && body.contains(">Busy Python slots<")
            && body.contains("python, 1 slot, 1 run,")
            && body.contains("rust, 1 slot, 1 run,"),
        "timeline groups should identify the executing runtimes"
    );
    assert_eq!(
        body.matches("data-worker-id=").count(),
        2,
        "a caller that only submits is no worker"
    );
    assert!(
        body.contains("python::test.prepare_order") && body.contains("rust::test.process_order"),
        "timeline and occupancy should show both canonical task IDs"
    );

    let client = server.client();
    let python_history = history_of(&server, python_invocation_id.as_str()).await;
    let rust_history = history_of(&server, rust_invocation_id.as_str()).await;

    let assert_owner = |history: &[serde_json::Value],
                        status: &str,
                        language: &str,
                        executor: &str,
                        runner_cls: &str| {
        let entry = history
            .iter()
            .find(|entry| entry["status"] == status)
            .unwrap_or_else(|| panic!("missing {status} history entry"));
        assert_eq!(
            entry["runner_info"]["runner_language"], language,
            "unexpected runner language for {status}"
        );
        assert_eq!(
            entry["runner_info"]["runner_cls"], runner_cls,
            "unexpected runner class for {status}"
        );
        assert_eq!(
            entry["runner_info"]["executor_kind"], executor,
            "unexpected executor kind for {status}"
        );
    };
    assert_owner(
        &python_history,
        "Registered",
        "rust",
        "tokio",
        "ExternalRunner",
    );
    assert_owner(
        &python_history,
        "Pending",
        "python",
        "python",
        "PythonWorker",
    );
    assert_owner(
        &python_history,
        "Running",
        "python",
        "python",
        "PythonWorker",
    );
    assert_owner(
        &python_history,
        "Success",
        "python",
        "python",
        "PythonWorker",
    );
    assert_owner(
        &rust_history,
        "Registered",
        "python",
        "python",
        "PythonWorker",
    );
    assert_owner(&rust_history, "Pending", "rust", "rayon", "RustWorker");
    assert_owner(&rust_history, "Running", "rust", "rayon", "RustWorker");
    assert_owner(&rust_history, "Success", "rust", "rayon", "RustWorker");

    for history in [&python_history, &rust_history] {
        let timestamps: Vec<_> = history
            .iter()
            .map(|entry| {
                chrono::DateTime::parse_from_rfc3339(entry["timestamp"].as_str().unwrap()).unwrap()
            })
            .collect();
        assert!(
            timestamps.windows(2).all(|pair| pair[0] <= pair[1]),
            "cross-language timeline history must remain chronological"
        );
    }

    let python_api: serde_json::Value = client
        .get(format!(
            "{}/invocations/{python_invocation_id}/api",
            server.url
        ))
        .send()
        .await
        .expect("Python invocation API request")
        .json()
        .await
        .expect("Python invocation API JSON");
    assert_eq!(python_api["task_id"], "python::test.prepare_order");
    assert_eq!(python_api["task_language"], "python");
    assert!(python_api["parent_invocation_id"].is_null());

    let rust_api: serde_json::Value = client
        .get(format!(
            "{}/invocations/{rust_invocation_id}/api",
            server.url
        ))
        .send()
        .await
        .expect("Rust invocation API request")
        .json()
        .await
        .expect("Rust invocation API JSON");
    assert_eq!(rust_api["task_id"], "rust::test.process_order");
    assert_eq!(rust_api["task_language"], "rust");
    assert_eq!(
        rust_api["parent_invocation_id"],
        python_invocation_id.to_string()
    );

    let family_tree = client
        .get(format!(
            "{}/invocations/{python_invocation_id}/family-tree",
            server.url
        ))
        .send()
        .await
        .expect("cross-language family tree request")
        .text()
        .await
        .expect("cross-language family tree body");
    assert!(
        family_tree.contains("python::test")
            && family_tree.contains("prepare_order")
            && family_tree.contains("rust::test")
            && family_tree.contains("process_order"),
        "family tree should preserve both sides of the cross-language call"
    );

    let detail_body = server
        .client()
        .get(format!("{}/invocations/{python_invocation_id}", server.url))
        .send()
        .await
        .expect("invocation detail request")
        .text()
        .await
        .expect("invocation detail body");
    assert!(
        detail_body.contains("title=\"PythonWorker, python, python-worker\""),
        "the status history names the Python worker and its language"
    );
    let rust_detail_body = server
        .client()
        .get(format!("{}/invocations/{rust_invocation_id}", server.url))
        .send()
        .await
        .expect("Rust invocation detail request")
        .text()
        .await
        .expect("Rust invocation detail body");
    assert!(
        rust_detail_body.contains("title=\"RustWorker, rust, rust-worker\""),
        "the status history names the Rust worker and its language"
    );

    let history_filtered = server
        .client()
        .get(format!(
            "{}/invocations?inv_ids={python_invocation_id},{rust_invocation_id}&status=Pending%2CRunning&status_mode=history",
            server.url,
        ))
        .send()
        .await
        .expect("history status filter request");
    assert_eq!(history_filtered.status(), 200);
    let history_body = history_filtered.text().await.expect("history filter body");
    assert!(
        history_body.contains(&python_invocation_id.to_string()[..8])
            && history_body.contains(&rust_invocation_id.to_string()[..8]),
        "historical pending/running status should match both completed invocations"
    );

    server.finish().await;
}

#[tokio::test]
async fn test_timeline_invocation_scope_filter() {
    let setup = create_test_app("test-timeline-scope");
    let inv_ids = seed_invocations(&setup.app, 2)
        .await
        .expect("seed invocations");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!(
            "{}/invocations/timeline?inv_ids={}",
            server.url, inv_ids[0]
        ))
        .send()
        .await
        .expect("scoped timeline request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains(&format!("data-invocation-id=\"{}\"", inv_ids[0])),
        "scoped timeline should render the requested invocation"
    );
    assert!(
        !body.contains(&format!("data-invocation-id=\"{}\"", inv_ids[1])),
        "scoped timeline should not render unrelated invocations"
    );
    assert!(
        body.contains("aria-label=\"Active filters\"") && body.contains("title=\"Runs: "),
        "the scope is a word that can be taken away"
    );

    server.finish().await;
}

#[tokio::test]
async fn test_timeline_workflow_type_filter() {
    let setup = create_hierarchical_test_app("test-timeline-workflow-filter");
    let broker = setup.broker.clone();
    let orchestrator = setup.orchestrator.clone();
    let state_backend = setup.state_backend.clone();
    let (grandparent_ids, _, _) =
        seed_hierarchical_invocations(&setup.app, &orchestrator, &state_backend, &broker)
            .await
            .expect("seed hierarchy");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!(
            "{}/invocations/timeline?workflow_type=rust::test.grandparent_task",
            server.url
        ))
        .send()
        .await
        .expect("workflow-filtered timeline request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    let timeline_markup = body
        .split("id=\"timeline-container\"")
        .nth(1)
        .and_then(|rest| rest.split("data-histogram-panel").next())
        .expect("timeline container markup");
    assert!(
        timeline_markup.contains("data-task-key=\"rust::test.parent_task\""),
        "workflow filter should keep workflow members"
    );
    assert!(
        timeline_markup.contains("data-task-key=\"rust::test.child_task\""),
        "workflow filter should keep nested workflow members"
    );
    assert!(
        timeline_markup.contains("data-task-key=\"rust::test.grandparent_task\""),
        "workflow filter should keep the defining task"
    );

    let resp = client
        .get(format!(
            "{}/invocations/timeline?workflow_id={}",
            server.url, grandparent_ids[0]
        ))
        .send()
        .await
        .expect("workflow-id-filtered timeline request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    let timeline_markup = body
        .split("id=\"timeline-container\"")
        .nth(1)
        .and_then(|rest| rest.split("data-histogram-panel").next())
        .expect("timeline container markup");
    assert!(
        timeline_markup.contains(&format!("data-invocation-id=\"{}\"", grandparent_ids[0])),
        "workflow ID filter should keep the selected workflow"
    );
    assert!(
        !timeline_markup.contains(&format!("data-invocation-id=\"{}\"", grandparent_ids[1])),
        "workflow ID filter should remove a different workflow"
    );

    let workflow_page = client
        .get(format!(
            "{}/workflows/rust::test.grandparent_task?limit=10",
            server.url
        ))
        .send()
        .await
        .expect("workflow comparison request");
    assert_eq!(workflow_page.status(), 200);
    let workflow_page = workflow_page
        .text()
        .await
        .expect("workflow comparison body");
    assert!(
        workflow_page.contains("Workflow runs")
            && workflow_page.contains("Compared runs")
            && workflow_page.contains("workflow-selection-form"),
        "workflow detail should provide summary, paginated runs, and selection controls"
    );
    assert!(
        workflow_page.contains("Shared occupancy and elapsed-time axes"),
        "workflow comparison should communicate its shared scale"
    );
    assert!(
        workflow_page.contains(&format!("href=\"/invocations/{}\"", grandparent_ids[0]))
            && workflow_page.contains(">Show runs<")
            && workflow_page.contains("/invocations/timeline?"),
        "workflow runs should separate main invocation, run list, and timeline actions"
    );
    assert!(
        !workflow_page.contains(">Compare<"),
        "workflow rows are selected by row click, so no separate compare button is needed"
    );
    assert!(
        workflow_page.contains("workflow_id="),
        "workflow run actions should preserve the workflow id filter"
    );

    let selected_runs = format!("{},{}", grandparent_ids[0], grandparent_ids[1]);
    let workflow_page = client
        .get(format!(
            "{}/workflows/rust::test.grandparent_task?limit=10&histogram_workflow={}",
            server.url, selected_runs
        ))
        .send()
        .await
        .expect("multi workflow comparison request");
    assert_eq!(workflow_page.status(), 200);
    let workflow_page = workflow_page
        .text()
        .await
        .expect("multi workflow comparison body");
    assert!(
        workflow_page.matches("table-primary").count() >= 2,
        "multiple workflow rows should remain selected at once"
    );
    for run in &grandparent_ids[..2] {
        let compared = format!("data-workflow-remove=\"{run}\"");
        assert!(workflow_page.contains(&compared), "{run} has a chart");
    }

    let workflow_run_redirect = client
        .get(format!(
            "{}/workflows/rust::test.grandparent_task/{}",
            server.url, grandparent_ids[1]
        ))
        .send()
        .await
        .expect("workflow run detail redirect");
    assert_eq!(workflow_run_redirect.status(), 200);
    let workflow_run_redirect = workflow_run_redirect
        .text()
        .await
        .expect("workflow run redirected body");
    assert!(
        workflow_run_redirect.contains(&grandparent_ids[1].to_string()),
        "workflow run links should land on the page of its workflow, compared there"
    );

    let invocations_page = client
        .get(format!(
            "{}/invocations?workflow_type=rust::test.grandparent_task&workflow_id={}&limit=20",
            server.url, grandparent_ids[0]
        ))
        .send()
        .await
        .expect("workflow invocations list request");
    assert_eq!(invocations_page.status(), 200);
    let invocations_page = invocations_page
        .text()
        .await
        .expect("workflow invocations list body");
    assert!(
        invocations_page.contains("invocation-list-timeline-link")
            && invocations_page.contains("workflow_type=rust%3A%3Atest.grandparent_task")
            && invocations_page.contains(&format!("workflow_id={}", grandparent_ids[0])),
        "timeline shortcuts from a filtered invocation list should preserve workflow filters"
    );

    server.finish().await;
}

#[tokio::test]
async fn test_runners_page() {
    let setup = create_test_app("test-runners");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/runners", server.url))
        .send()
        .await
        .expect("runners request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("<h1>Workers</h1>") && body.contains("0 workers, 0 slots"),
        "should have its heading and say how many there are"
    );
    assert!(
        body.contains("No worker gave a sign of life"),
        "should say why the table is empty"
    );
    assert!(
        body.contains("Counts as dead after") && body.contains("5 min of silence"),
        "should show the settings with readable units"
    );

    server.finish().await;
}

#[tokio::test]
async fn test_workflows_list() {
    let server = start_test_server(create_test_app("test-workflows")).await;

    let body = server.page("/workflows").await;
    assert!(body.contains("<h1>Workflows</h1>"));
    assert!(body.contains("none has run yet"), "the head says it");
    assert!(body.contains("No workflows found."), "and the table");
    assert!(!body.contains("aria-label=\"Workflow runs\""), "no runs");

    server.finish().await;
}

/// KEEP_ALIVE=1 keeps a deterministic, multi-page comparison fixture running.
#[tokio::test]
async fn test_workflow_comparison_pages() {
    use rustvello_proto::call::CallDTO;
    use rustvello_proto::invocation::{InvocationDTO, WorkflowIdentity};
    let mut setup = create_test_app("workflow-comparison");
    let aggregate = TaskId::new("test", "aggregate");
    setup
        .app
        .register_task(
            aggregate.clone(),
            Default::default(),
            Arc::new(|_| Ok("null".to_owned())),
        )
        .unwrap();
    setup.task_ids.push(aggregate);
    let task = TaskId::new("test", "process_order");
    let base = chrono::Utc::now() - chrono::Duration::hours(2);
    // A run that belongs to the first one and is of another task.
    let mut of_another_task = String::new();
    for run in 0..32 {
        let root = InvocationId::from_string(format!("00000000-0000-4000-8000-{run:012}"));
        let workflow = WorkflowIdentity::root(root.clone(), task.clone());
        setup
            .state_backend
            .store_workflow_run(&workflow)
            .await
            .unwrap();
        for member in 0..(12 + run % 7) {
            let id = if member == 0 {
                root.clone()
            } else {
                InvocationId::new()
            };
            let member_task = if member == 0 || member % 2 == 0 {
                task.clone()
            } else {
                TaskId::new("test", "aggregate")
            };
            if (run, member) == (0, 1) {
                of_another_task = id.to_string();
            }
            let call = CallDTO::new(member_task.clone(), SerializedArguments::new());
            setup
                .orchestrator
                .register_invocation_with_id(&id, &call, None)
                .await
                .unwrap();
            let mut inv = InvocationDTO::with_workflow(
                id.clone(),
                member_task,
                call.call_id.clone(),
                (member != 0).then(|| root.clone()),
                workflow.clone(),
            );
            let start = base + chrono::Duration::seconds(run * 90 + member);
            let duration = if member == 0 {
                25 + run % 10
            } else {
                3 + run % 8
            };
            inv.created_at = start;
            // Backends need not update the invocation DTO when recording status.
            inv.updated_at = start;
            setup
                .state_backend
                .upsert_invocation(&inv, &call)
                .await
                .unwrap();
            for (status, offset) in [
                (InvocationStatus::Registered, 0),
                (InvocationStatus::Pending, 1),
                (InvocationStatus::Running, 2),
                (InvocationStatus::Success, duration),
            ] {
                let runner = RunnerId::from_string(format!("worker-{}", member % (2 + run % 5)));
                let mut record = InvocationStatusRecord::new(status, Some(runner));
                if status != InvocationStatus::Registered {
                    setup
                        .orchestrator
                        .set_invocation_status(&id, status, record.runner_id.as_ref())
                        .await
                        .unwrap();
                }
                record.timestamp = start + chrono::Duration::seconds(offset);
                setup
                    .state_backend
                    .add_history(&InvocationHistory::new(id.clone(), record, None))
                    .await
                    .unwrap();
            }
        }
    }
    let server = start_test_server(setup).await;
    let client = server.client();
    let path = format!("{}/workflows/rust::test.process_order", server.url);
    let empty = client
        .get(format!("{path}?histogram_workflow=&limit=10"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(empty.matches("data-workflow-id=").count(), 10);
    assert!(
        empty.contains("26.0 s"),
        "root duration must follow status history, not DTO updated_at"
    );
    assert!(!empty.contains("class=\"workflow-comparison-run\""));

    // What is compared, and the statuses that count, go along to the next page. No
    // status at all is a choice too.
    let selected = "00000000-0000-4000-8000-000000000031,00000000-0000-4000-8000-000000000000";
    let first = "/workflows/rust::test.process_order";
    for status in ["running", ""] {
        let address =
            format!("{first}?histogram_workflow={selected}&histogram_status={status}&limit=10");
        let next = next_page(&server.page(&address).await).expect("a second page");
        let status = format!("&histogram_status={status}&");
        assert!(next.contains(&status), "{next} has no {status}");
    }
    let address = format!("{first}?histogram_workflow={selected}&limit=10");
    let next = next_page(&server.page(&address).await).expect("a second page");
    let body = server.page(&next).await;
    assert!(body.contains("data-workflow-id=\"00000000-0000-4000-8000-000000000021\""));
    assert_eq!(
        body.matches("data-workflow-id=").count(),
        10,
        "off-page selections must not expand the page"
    );
    assert_eq!(body.matches("class=\"workflow-comparison-run\"").count(), 2);
    assert!(body.contains("histogram-worker-line"));

    let other = format!("{first}?histogram_workflow={of_another_task}");
    let body = server.page(&other).await;
    assert!(
        !body.contains("class=\"workflow-comparison-run\""),
        "a run of another task is no run of this workflow"
    );
    let deep = client
        .get(format!("{path}/00000000-0000-4000-8000-000000000000"))
        .send()
        .await
        .unwrap();
    assert_eq!(deep.status(), 200);
    let deep = deep.text().await.unwrap();
    assert_eq!(
        deep.matches("class=\"workflow-comparison-run\"").count(),
        1,
        "the oldest run is not on the first page, and is compared"
    );
    let members = "/invocations?workflow_id=00000000-0000-4000-8000-000000000000&limit=5";
    server.page(members).await;
    println!("Workflow comparison: {path}");
    server.finish().await;
}

#[tokio::test]
async fn test_switch_app_unknown_returns_404() {
    let setup = create_test_app("test-switch");
    let server = start_test_server(setup).await;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    let resp = client
        .get(format!("{}/switch-app/nonexistent", server.url))
        .send()
        .await
        .expect("switch-app request");
    assert_eq!(resp.status(), 404);

    server.finish().await;
}

#[tokio::test]
async fn test_static_css_served() {
    let setup = create_test_app("test-static");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/static/css/dense.css", server.url))
        .send()
        .await
        .expect("static css request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("--link"),
        "should serve CSS with rustvello design variables"
    );

    let resp = client
        .get(format!("{}/static/js/monitoring.js", server.url))
        .send()
        .await
        .expect("shared monitoring JavaScript request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("JavaScript body");
    assert!(body.contains("timelineFromCurrent") && body.contains("fitWindow"));

    let resp = client
        .get(format!("{}/static/logo.png", server.url))
        .send()
        .await
        .expect("logo request");
    assert_eq!(resp.status(), 200);
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    assert!(
        content_type.contains("image/png"),
        "logo should be served as a PNG asset"
    );

    server.finish().await;
}

#[tokio::test]
async fn test_health_reports_every_component() {
    let setup = create_test_app("test-health");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/health", server.url))
        .send()
        .await
        .expect("health request");
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.expect("health json");
    assert_eq!(body["status"], "ok");
    assert_eq!(body["app_id"], "test-health");
    for component in [
        "broker",
        "orchestrator",
        "state_backend",
        "payload_store",
        "trigger_store",
    ] {
        assert_eq!(body["components"][component]["status"], "ok", "{component}");
    }
    assert_eq!(
        body["components"]["state_backend"]["implementation"],
        "In-Memory"
    );
    assert_eq!(body["runners"]["active"], 0);
    assert!(body["queues"].is_null(), "a probe waits for no count");
    assert_eq!(body["retention"]["purge_hours"], 168.0);
    assert_eq!(body["retention"]["purge"], "after 168 h");
    let problems = body["problems"].as_array().expect("problems");
    assert!(
        problems
            .iter()
            .any(|p| p.as_str().unwrap_or("").contains("no active runners")),
        "{problems:?}"
    );

    let resp = client
        .get(format!("{}/api/health", server.url))
        .send()
        .await
        .expect("api health request");
    assert_eq!(resp.status(), 200);

    server.finish().await;
}

#[tokio::test]
async fn test_json_api_routes() {
    let setup = create_test_app("test-json-api");
    let server = start_test_server(setup).await;
    let client = server.client();

    let caps: serde_json::Value = client
        .get(format!("{}/api/capabilities", server.url))
        .send()
        .await
        .expect("capabilities")
        .json()
        .await
        .expect("json");
    assert_eq!(caps["schema_version"], 1);
    assert_eq!(caps["read_only"], false);
    assert_eq!(caps["json"]["runners"], "/api/runners");
    assert_eq!(caps["pagination"]["default_page_size"], 50);
    assert!(caps["timeline"]["filters"]
        .as_array()
        .is_some_and(|filters| filters.iter().any(|filter| filter == "runner_ids")));
    assert!(caps["investigation"]["waiting"].is_string());
    let guarantees = &caps["guarantees"];
    assert_eq!(guarantees["schema_version"], 1);
    let matrix = guarantees["matrix"].as_array().expect("guarantee matrix");
    for backend in [
        "sqlite",
        "postgres",
        "redis",
        "mongodb",
        "mongodb-standalone",
        "memory",
    ] {
        let row = matrix
            .iter()
            .find(|row| row["backend"] == backend)
            .unwrap_or_else(|| panic!("{backend} row"));
        assert!(row["trigger_atomicity"]["level"].is_string());
    }
    assert!(guarantees["active"]["profile"].is_string());

    let runners: serde_json::Value = client
        .get(format!("{}/api/runners", server.url))
        .send()
        .await
        .expect("runners")
        .json()
        .await
        .expect("json");
    assert_eq!(runners["count"], 0);
    assert!(runners["runners"].as_array().expect("list").is_empty());

    let queues: serde_json::Value = client
        .get(format!("{}/api/queues", server.url))
        .send()
        .await
        .expect("queues")
        .json()
        .await
        .expect("json");
    assert!(queues["queues"].is_object());

    let config: serde_json::Value = client
        .get(format!("{}/api/config", server.url))
        .send()
        .await
        .expect("config")
        .json()
        .await
        .expect("json");
    assert_eq!(config["implementations"]["state_backend"], "In-Memory");
    assert_eq!(config["implementations"]["broker"], "In-Memory");
    assert_eq!(config["config"]["app_id"], "test-json-api");
    assert_eq!(config["retention"]["purge_hours"], 168.0);
    assert_eq!(config["config"]["auto_final_invocation_purge_hours"], 168.0);

    let resp = client
        .get(format!(
            "{}/api/invocations?status=Failed&limit=5",
            server.url
        ))
        .send()
        .await
        .expect("invocations");
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.expect("json");
    assert_eq!(body["limit"], 5);
    assert!(body["invocations"].is_array());

    let resp = client
        .get(format!("{}/api/invocations?status=Bogus", server.url))
        .send()
        .await
        .expect("bad status");
    assert_eq!(resp.status(), 400);

    let named = caps["json"]["invocation_statuses"].as_array();
    let named = named.expect("the names of the statuses");
    assert_eq!(named.len(), ALL_STATUSES.len());
    for status in named {
        let status = status.as_str().expect("a name");
        server
            .json(&format!("/api/invocations?status={status}"))
            .await;
    }

    server.finish().await;
}

#[tokio::test]
async fn test_metrics_route_counts_what_a_worker_could_take_now() {
    let setup = create_test_app("test-metrics");
    seed_invocations(&setup.app, 3).await.expect("three runs");
    let an_hour = std::time::Duration::from_secs(3_600);
    setup
        .broker
        .route_invocation_after(&InvocationId::new(), None, "default", 0.0, an_hour)
        .await
        .expect("a run that waits for its next attempt");
    let broker = setup.broker.clone();
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/metrics", server.url))
        .send()
        .await
        .expect("metrics");
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()["content-type"],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let text = resp.text().await.expect("body");
    for line in [
        "# TYPE rustvello_queue_waiting gauge",
        "rustvello_up{app_id=\"test-metrics\"} 1",
        "rustvello_queue_waiting{app_id=\"test-metrics\",queue=\"default\"} 3",
        "rustvello_runs_running{app_id=\"test-metrics\"} 0",
        "rustvello_active_runners{app_id=\"test-metrics\"} 0",
        "rustvello_triggers_due{app_id=\"test-metrics\"} 0",
    ] {
        assert!(text.lines().any(|found| found == line), "{line}\n{text}");
    }

    // Many readers cost the store no more than one: a young answer is given again.
    broker
        .route_invocation_with_options(&InvocationId::new(), None, "default", 0.0)
        .await
        .expect("a fourth run");
    assert_eq!(server.page("/metrics").await, text);

    let caps: serde_json::Value = client
        .get(format!("{}/api/capabilities", server.url))
        .send()
        .await
        .expect("capabilities")
        .json()
        .await
        .expect("json");
    assert_eq!(caps["metrics"]["path"], "/metrics");

    server.finish().await;
}

#[tokio::test]
async fn test_read_only_monitor_refuses_writes_and_hides_purge() {
    let setup = create_test_app("test-read-only");
    let server = start_test_server_with(setup, true).await;
    let client = server.client();

    let resp = client
        .post(format!("{}/broker/purge", server.url))
        .header("origin", server.url.clone())
        .send()
        .await
        .expect("purge request");
    assert_eq!(resp.status(), 403);
    let body = resp.text().await.expect("body");
    assert!(body.contains("read-only"), "{body}");

    let page = |path: &str| client.get(format!("{}{path}", server.url)).send();
    let settings = page("/settings").await.expect("settings");
    let settings = settings.text().await.expect("html");
    assert!(settings.contains("Read-only monitor"), "says read-only");
    let home = page("/").await.expect("dashboard");
    let home = home.text().await.expect("html");
    let queues = page("/broker").await.expect("queues");
    let queues = queues.text().await.expect("html");
    for body in [settings, home, queues] {
        assert!(!body.contains("/purge"), "no purge button");
    }

    let caps: serde_json::Value = client
        .get(format!("{}/api/capabilities", server.url))
        .send()
        .await
        .expect("capabilities")
        .json()
        .await
        .expect("json");
    assert_eq!(caps["read_only"], true);

    server.finish().await;
}

/// Two runners on tokio and one on rayon, all on the backends of `setup`. They work
/// when this returns, so none of them finds the runs already done.
async fn start_three_runners(setup: &TestAppSetup) -> Vec<JoinHandle<()>> {
    let app = || {
        let mut app = RustvelloApp::with_backends(
            setup.config.clone(),
            setup.broker.clone(),
            setup.orchestrator.clone(),
            setup.state_backend.clone(),
            setup.payloads.clone(),
        );
        register_hierarchical_tasks(
            &mut app,
            &setup.orchestrator,
            &setup.state_backend,
            &setup.broker,
        );
        app
    };
    let mut runners = Vec::new();
    for _ in 0..2 {
        let runner = app().into_runner().with_num_workers(2).with_idle_sleep(20);
        runners.push(tokio::spawn(async move {
            let _ = runner.run().await;
        }));
    }
    let tasks = std::mem::take(app().task_registry_mut());
    let runner = RayonRunner::new(
        setup.config.app_id.clone(),
        setup.config.clone(),
        setup.broker.clone(),
        setup.orchestrator.clone(),
        setup.state_backend.clone(),
        Arc::new(tasks),
    )
    .expect("a rayon runner")
    .with_num_threads(2)
    .expect("its threads");
    runners.push(tokio::spawn(async move {
        let _ = runner.run().await;
    }));

    let began = Instant::now();
    loop {
        let active = setup.orchestrator.get_active_runners(60, Some(true)).await;
        let active = active.expect("active runners").len();
        if active == runners.len() {
            return runners;
        }
        assert!(began.elapsed() < PATIENCE, "only {active} runners started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Wait until `count` runs have succeeded, in the orchestrator and in their histories.
/// Returns all runs.
async fn wait_for_runs(setup: &TestAppSetup, count: usize) -> Vec<InvocationId> {
    let began = Instant::now();
    loop {
        let mut runs = Vec::new();
        let mut ended = 0;
        for task in &setup.task_ids {
            let of_task = setup.orchestrator.get_invocations_by_task(task).await;
            for run in of_task.expect("the runs of a task") {
                let now = setup.orchestrator.get_invocation_status(&run).await;
                let now = now.expect("status").status;
                let history = setup.state_backend.get_history(&run).await;
                let history = history.expect("history");
                let last = history.last().map(|entry| entry.status_record.status);
                let success = InvocationStatus::Success;
                ended += usize::from(now == success && last == Some(success));
                runs.push(run);
            }
        }
        if ended == count {
            assert_eq!(runs.len(), count, "no other run");
            return runs;
        }
        assert!(began.elapsed() < PATIENCE, "{ended} of {count} succeeded");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Families of grandparent, parent and child tasks, run by three runners at the same
/// time, and what the pages and the APIs say about them.
///
/// Only the grandparents are submitted here. Each task submits the runs under it while
/// it runs, so those are registered by a worker. The families are 2, 3, 4, 1 and 2 wide:
/// 5 grandparents, 12 parents and 34 children.
///
/// To explore the dashboard in a browser:
/// ```bash
/// KEEP_ALIVE=1 cargo test -p rustvello-monitoring \
///     --test pages test_hierarchical_timeline -- --nocapture
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_hierarchical_timeline() {
    crate::common::init_tracing();
    let setup = create_hierarchical_test_app("test-hierarchical");
    let runners = start_three_runners(&setup).await;
    let grandparents = seed_grandparents_only(&setup.app).await.expect("seed");
    let runs = wait_for_runs(&setup, 51).await;
    for runner in runners {
        runner.abort();
    }
    let state_backend = setup.state_backend.clone();
    let children_of = async |run: &InvocationId| {
        let children = state_backend.get_child_invocations(run).await;
        children.expect("children")
    };
    let grandparent = &grandparents[0];
    let parents = children_of(grandparent).await;
    assert_eq!(parents.len(), 2, "the first family is two wide");
    let children = children_of(&parents[0]).await;
    assert_eq!(children.len(), 2);
    let server = start_test_server(setup).await;

    // 1. The timeline has all runs, on the workers that ran them.
    let timeline = server.page("/invocations/timeline").await;
    assert!(timeline.contains("51 runs in the last 15 min"));
    assert!(timeline.contains("class=\"bar b-done"), "finished runs");
    let groups = timeline.matches("data-worker-id=").count();
    assert!(groups >= 2, "more than one worker process, not {groups}");
    // The language comes from the stored context of a worker, so every group has one.
    assert_eq!(
        timeline.matches("<div class=\"l\" title=\"rust, ").count(),
        groups,
        "every worker process has a stored context"
    );
    assert!(!timeline.contains("Unknown"), "a worker without a context");
    assert!(!timeline.contains("unassigned"), "a run without a worker");

    // 2. The list has them all, and only those of a task when it is asked for one.
    let list = server.page("/invocations?order=new&limit=100").await;
    for run in &runs {
        assert!(list.contains(&format!("data-open=\"{run}\"")), "{run}");
    }
    let list = "/invocations?task_id=rust::test.child_task&order=new&limit=100";
    let list = server.page(list).await;
    assert_eq!(list.matches("data-open=\"").count(), 34);
    assert!(list.contains(&format!("data-open=\"{}\"", children[0])));

    // 3. The page of a grandparent, and its family.
    let detail = server.page(&format!("/invocations/{grandparent}")).await;
    assert!(detail.contains(grandparent.as_str()));
    assert!(detail.contains("grandparent_task"));
    assert!(detail.contains("this run is its root"));
    let tree = format!("/invocations/{grandparent}/family-tree");
    let tree = server.page(&tree).await;
    for run in parents.iter().chain(&children) {
        assert!(tree.contains(&format!("data-inv-id=\"{run}\"")), "{run}");
    }

    // 4. Every entry of every history names its runner, whose context is stored, and
    // the status of a run is the last one of its history.
    for run in &runs {
        let history = history_of(&server, run.as_str()).await;
        assert_eq!(history[0]["status"], "Registered");
        for entry in &history {
            assert!(entry["runner_id"].is_string(), "{run}: {entry}");
            assert!(entry["runner_info"].is_object(), "{run}: {entry}");
        }
        let api = server.json(&format!("/invocations/{run}/api")).await;
        assert_eq!(api["invocation_id"], run.as_str());
        assert_eq!(api["status"], history[history.len() - 1]["status"]);
    }

    // 5. The API knows the place of a run in its workflow.
    let api = server
        .json(&format!("/invocations/{grandparent}/api"))
        .await;
    assert_eq!(api["is_workflow_defining"], true);
    let above = [
        (&parents[0], grandparent, 1),
        (&children[0], &parents[0], 2),
    ];
    for (run, parent, depth) in above {
        let api = server.json(&format!("/invocations/{run}/api")).await;
        assert_eq!(api["parent_invocation_id"], parent.as_str());
        assert_eq!(api["workflow"]["depth"], depth);
        assert_eq!(api["workflow"]["workflow_id"], grandparent.as_str());
    }

    // 6. The investigation joins provenance, history and navigation.
    let investigation = format!("/invocations/{grandparent}/investigation");
    let investigation = server.json(&investigation).await;
    assert_eq!(investigation["invocation"]["id"], grandparent.as_str());
    assert_eq!(investigation["invocation"]["status"], "Success");
    assert!(investigation["error"].is_null(), "a success has no error");
    assert!(
        investigation["retry_carry"].is_null(),
        "no Retry handed a carry"
    );
    assert!(investigation["history"].is_array());
    assert_eq!(investigation["integrity"]["has_registered_event"], true);
    assert!(investigation["links"]["timeline"]
        .as_str()
        .is_some_and(|link| link.contains("/invocations/timeline")));

    // 7. The page of the workers has its table.
    let workers = server.page("/runners").await;
    assert!(workers.contains("Slots, and what they do"));

    server.finish().await;
}

/// Helper: create a test app, manually register runner contexts + heartbeats,
/// then start the monitoring server. Returns parent and worker runner IDs.
async fn setup_with_runner_contexts() -> (TestServer, String, String) {
    let setup = create_test_app("test-runner-detail");

    let orchestrator = setup.orchestrator.clone();
    let state_backend = setup.state_backend.clone();

    // Create a parent runner context
    let parent_id = uuid::Uuid::new_v4().to_string();
    let parent_ctx = rustvello_core::state_backend::StoredRunnerContext {
        runner_cls: "PersistentTokioRunner".to_owned(),
        runner_language: rustvello_proto::identifiers::TaskLanguage::Rust,
        executor_kind: rustvello_proto::identifiers::ExecutorKind::Tokio,
        runner_id: parent_id.clone(),
        pid: std::process::id(),
        hostname: "test-host".to_owned(),
        thread_id: 1,
        started_at: chrono::Utc::now(),
        parent_runner_id: None,
        parent_runner_cls: None,
    };
    state_backend
        .store_runner_context(&parent_ctx)
        .await
        .expect("store parent ctx");

    // Create a worker (child) runner context
    let worker_id = uuid::Uuid::new_v4().to_string();
    let worker_ctx = rustvello_core::state_backend::StoredRunnerContext {
        runner_cls: "PersistentTokioWorker".to_owned(),
        runner_language: rustvello_proto::identifiers::TaskLanguage::Rust,
        executor_kind: rustvello_proto::identifiers::ExecutorKind::Tokio,
        runner_id: worker_id.clone(),
        pid: std::process::id(),
        hostname: "test-host".to_owned(),
        thread_id: 2,
        started_at: chrono::Utc::now(),
        parent_runner_id: Some(parent_id.clone()),
        parent_runner_cls: Some("PersistentTokioRunner".to_owned()),
    };
    state_backend
        .store_runner_context(&worker_ctx)
        .await
        .expect("store worker ctx");

    // Register heartbeats so they appear as active runners
    let parent_rid = rustvello_proto::identifiers::RunnerId::from_string(parent_id.clone());
    let worker_rid = rustvello_proto::identifiers::RunnerId::from_string(worker_id.clone());
    orchestrator
        .register_heartbeat(&parent_rid, true)
        .await
        .expect("parent heartbeat");
    orchestrator
        .register_heartbeat(&worker_rid, false)
        .await
        .expect("worker heartbeat");

    let server = start_test_server(setup).await;
    (server, parent_id, worker_id)
}

/// A runner and its worker: the page of each, and the way from the list to it.
#[tokio::test]
async fn test_runner_detail_page() {
    let (server, parent_id, worker_id) = setup_with_runner_contexts().await;

    let body = server.page(&format!("/runners/{parent_id}")).await;
    for (text, what) in [
        ("Worker id", "its facts"),
        ("Process, thread", "its facts"),
        ("Language", "its language"),
        ("class=\"lang rust\"", "the badge of the language"),
        ("Last sign of life", "whether it answers"),
        ("Answers", "whether it answers"),
        ("Its turns at the atomic service", "its turns"),
        ("PersistentTokioRunner", "its class"),
        (parent_id.as_str(), "its id"),
        ("test-host", "its host"),
        // The worker in it.
        ("1 of 1 answer", "its slots"),
        (worker_id.as_str(), "the id of its slot"),
        ("PersistentTokioWorker", "the class of its slot"),
    ] {
        assert!(body.contains(text), "{what}: no `{text}`");
    }

    let body = server.page(&format!("/runners/{worker_id}")).await;
    for (text, what) in [
        ("Its worker", "the page of a slot names its worker"),
        ("Slot of test-host", "the page of a slot names its host"),
        ("PersistentTokioRunner", "the class of the runner above it"),
        (parent_id.as_str(), "the id of the runner above it"),
    ] {
        assert!(body.contains(text), "{what}: no `{text}`");
    }

    let body = server.page("/runners").await;
    assert!(body.contains(&format!("/runners/{parent_id}")), "a link");
    assert!(!body.contains("toggleRunnerDetail"), "no inline toggle");

    server.finish().await;
}
