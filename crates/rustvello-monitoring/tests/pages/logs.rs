//! The log page: what pasted lines are linked to.

use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{ExecutorKind, InvocationId, TaskId, TaskLanguage};
use rustvello_proto::invocation::WorkflowIdentity;
use rustvello_proto::trigger::EventRecord;

use crate::common::{
    create_test_app, seed_invocations, start_test_server, start_test_server_with,
    submit_with_parent, TestAppSetup, TestServer,
};

const RUNNER: &str = "a86ab1f8-1234-4678-9abc-def012345678";
const WORKER: &str = "d1241003-aaaa-4bbb-8ccc-ddddeeee0001";
const UNKNOWN: &str = "0badc0de-1111-4222-8333-444455556666";
const NOT_STORED: &str = "not stored here";

async fn store_runner(setup: &TestAppSetup, id: &str, class: &str, parent: Option<&str>) {
    setup
        .state_backend
        .store_runner_context(&StoredRunnerContext {
            runner_cls: class.to_owned(),
            runner_language: TaskLanguage::Rust,
            executor_kind: ExecutorKind::Tokio,
            runner_id: id.to_owned(),
            pid: 4321,
            hostname: "web-1".to_owned(),
            thread_id: 1,
            started_at: chrono::Utc::now(),
            parent_runner_id: parent.map(str::to_owned),
            parent_runner_cls: None,
        })
        .await
        .expect("store runner");
}

/// An app with one run, one runner and its worker.
async fn shop() -> (TestAppSetup, String) {
    let setup = create_test_app("shop");
    let run = seed_invocations(&setup.app, 1)
        .await
        .expect("seed")
        .remove(0);
    store_runner(&setup, RUNNER, "PersistentTokioRunner", None).await;
    store_runner(&setup, WORKER, "PersistentTokioWorker", Some(RUNNER)).await;
    (setup, run)
}

async fn paste(server: &TestServer, text: &str) -> String {
    let response = server
        .client()
        .post(format!("{}/log-explorer/analyze", server.url))
        .form(&[("log", text)])
        .send()
        .await
        .expect("request");
    assert_eq!(response.status(), 200);
    response.text().await.expect("body")
}

async fn open(server: &TestServer, text: &str) -> String {
    let address =
        url::Url::parse_with_params(&format!("{}/log-explorer", server.url), [("log", text)])
            .expect("address");
    let response = server.client().get(address).send().await.expect("request");
    assert_eq!(response.status(), 200);
    response.text().await.expect("body")
}

/// The rows of the lines, without the form above and the lists below.
fn rows(body: &str) -> &str {
    let from = body.find("<ol class=\"lx-lines").expect("the lines");
    let to = body[from..].find("</ol>").expect("the end of the lines");
    &body[from..from + to]
}

#[tokio::test]
async fn every_format_links_run_task_and_worker() {
    let (setup, run) = shop().await;
    let server = start_test_server(setup).await;
    let task = "rust::test.process_order";
    let own =
        format!("[PTR(a86ab1f8).W(d1241003){run}:{task}] rustvello::runner Invocation completed");
    let lines = [
        format!("2026-12-28T10:23:45.123Z INFO  [R] shop {own}"),
        format!(
            r#"{{"timestamp":"2026-12-28T10:23:45.123Z","severity":"INFO","logger":"rustvello::runner","message":"Invocation completed","text":"2026-12-28T10:23:45.123Z INFO  [R] shop {own}","runner_id":"{RUNNER}","worker_id":"{WORKER}","invocation_id":"{run}","task_id":"{task}"}}"#
        ),
        format!(
            "2026-12-28T10:23:45.123456Z  INFO runner{{runner_id={RUNNER} cls=\"PTR\" app_id=\"shop\"}}:worker{{worker_id={WORKER}}}:invocation{{invocation_id={run} task_id={task}}}: rustvello::runner: Invocation completed"
        ),
    ];
    for line in &lines {
        let body = paste(&server, line).await;
        let row = rows(&body);
        for link in [
            format!("/invocations/{run}"),
            format!("/runners/{RUNNER}"),
            format!("/runners/{WORKER}"),
            format!("/tasks/{task}"),
        ] {
            assert!(
                row.contains(&format!("href=\"{link}\"")),
                "{link} in {line}"
            );
        }
        assert!(row.contains("Registered"), "the status now, in {line}");
        assert!(row.contains("web-1"), "the host of the worker, in {line}");
        assert!(
            row.contains("Invocation completed"),
            "the message, in {line}"
        );
        assert!(!row.contains("PTR&quot;") && !row.contains("&#34;PTR"));
        for short in ["a86ab1f8", "d1241003"] {
            assert!(!body.contains(&format!("/runners/{short}\"")), "{line}");
        }
        assert!(
            body.contains("log-svg-timeline-link"),
            "a picture, in {line}"
        );
    }

    let body = paste(&server, &lines.join("\n")).await;
    let together: Vec<&str> = rows(&body).split("<li ").skip(1).collect();
    assert_eq!(together.len(), lines.len());
    for row in together {
        assert!(row.contains(&format!("href=\"/invocations/{run}\"")));
    }
    server.shutdown().await;
}

#[tokio::test]
async fn an_id_alone_is_looked_up() {
    let (setup, run) = shop().await;
    let server = start_test_server(setup).await;
    let body = paste(
        &server,
        &format!(
            "2026-12-28T10:23:45Z WARN  [R] rustvello::recovery taken from {RUNNER}: {run}, not {UNKNOWN}"
        ),
    )
    .await;
    let row = rows(&body);
    assert!(row.contains(&format!("href=\"/invocations/{run}\"")));
    assert!(row.contains(&format!("href=\"/runners/{RUNNER}\"")));
    assert!(row.contains("Registered") && row.contains("process_order"));
    // It may be the id of anything, so it stays text.
    assert!(row.contains(UNKNOWN) && !row.contains(&format!("/{UNKNOWN}")));
    assert!(!row.contains(NOT_STORED));
    assert!(!row.contains("no run or worker"), "the line has links");
    server.shutdown().await;
}

#[tokio::test]
async fn a_run_that_is_not_stored_has_no_link() {
    let (setup, _) = shop().await;
    let server = start_test_server(setup).await;
    let body = paste(
        &server,
        &format!("2026-12-28T10:23:45Z INFO  [R] shop::pay done invocation:{UNKNOWN}"),
    )
    .await;
    assert!(rows(&body).contains(NOT_STORED));
    assert!(!body.contains(&format!("href=\"/invocations/{UNKNOWN}\"")));
    assert!(body.contains("1 run is not stored here"));
    server.shutdown().await;
}

#[tokio::test]
async fn a_line_without_ids_says_why_it_has_no_links() {
    let (setup, _) = shop().await;
    let server = start_test_server(setup).await;
    for level in ["WARN ", "ERROR"] {
        let body = paste(
            &server,
            &format!("2026-12-28T10:23:45Z {level} [R] rustvello::runner Task failed"),
        )
        .await;
        assert!(rows(&body).contains("no run or worker"));
        assert!(body.contains("1 line names no run or worker"));
        assert!(body.contains("log only warnings or errors"));
    }
    server.shutdown().await;
}

#[tokio::test]
async fn an_error_line_with_its_spans_is_linked() {
    let (setup, run) = shop().await;
    let server = start_test_server(setup).await;
    let body = paste(
        &server,
        &format!(
            "2026-12-28T10:23:45Z ERROR [R] shop [PTR(a86ab1f8).W(d1241003){run}:rust::test.process_order] rustvello::runner Task failed\nTraceback (most recent call last):\n  File \"pay.py\", line 3\nValueError: no card\n2026-12-28T10:23:46Z INFO  [R] shop::pay next"
        ),
    )
    .await;
    let row = rows(&body);
    assert!(row.contains("lx-error"));
    assert!(row.contains(&format!("href=\"/invocations/{run}\"")));
    assert!(row.contains("ValueError: no card") && row.contains("3 more lines"));
    assert_eq!(row.matches("<li ").count(), 2, "a traceback is no line");
    server.shutdown().await;
}

#[tokio::test]
async fn other_text_is_shown_and_escaped() {
    let (setup, _) = shop().await;
    let server = start_test_server(setup).await;
    let body = paste(&server, "<script>alert(1)</script>\n{broken json").await;
    assert!(!body.contains("<script>alert(1)"));
    assert!(rows(&body).contains("alert(1)") && rows(&body).contains("{broken json"));
    assert!(body.contains("2 lines do not begin with a time"));

    let body = paste(
        &server,
        "2026-12-28T10:23:45Z INFO  [R] shop::pay <img src=x> task:\"><b>",
    )
    .await;
    assert!(!body.contains("<img src=x") && !rows(&body).contains("<b>"));

    let body = paste(&server, "").await;
    assert!(body.contains("<h1>Logs</h1>") && !body.contains("<ol class=\"lx-lines"));
    server.shutdown().await;
}

#[tokio::test]
async fn the_picture_has_the_parent_of_a_run() {
    let (setup, parent) = shop().await;
    let task = TaskId::new("test", "process_order");
    let parent = InvocationId::from(parent.as_str());
    let child = submit_with_parent(
        &setup.orchestrator,
        &setup.state_backend,
        &setup.broker,
        &task,
        SerializedArguments::new(),
        &parent,
        WorkflowIdentity::child(parent.clone(), task.clone(), parent.clone(), 1),
    )
    .await
    .expect("submit a child");
    let server = start_test_server(setup).await;
    let body = paste(
        &server,
        &format!("2026-12-28T10:23:45Z INFO  [R] shop::pay done invocation:{child}"),
    )
    .await;
    assert!(body.contains("with 1 parent"));
    let picture = body
        .split("id=\"log-svg-container\">")
        .nth(1)
        .expect("a picture");
    for run in [&child, &parent] {
        assert!(picture.contains(&format!("data-invocation-id=\"{run}\"")));
    }
    server.shutdown().await;
}

#[tokio::test]
async fn events_and_trigger_runs() {
    let (setup, run) = shop().await;
    setup
        .trigger_store
        .store_event(&EventRecord {
            event_id: "ev-1".into(),
            event_code: "order_paid".into(),
            payload: serde_json::json!({}),
            timestamp: chrono::Utc::now(),
            matched_condition_ids: Vec::new(),
            valid_condition_ids: Vec::new(),
            triggered_invocation_ids: Vec::new(),
            emitted_by_invocation_id: None,
            emitted_by_task_id: None,
            emitted_by_runner_id: None,
        })
        .await
        .expect("store event");
    let server = start_test_server(setup).await;
    let body = paste(
        &server,
        &format!(
            "2026-12-28T10:23:45Z INFO  [R] shop::pay events:[ev-1] trigger-run:tr-9 condition:c-1 triggered-invocation:{run}"
        ),
    )
    .await;
    let row = rows(&body);
    assert!(row.contains("href=\"/events/ev-1\""));
    assert!(row.contains(NOT_STORED), "no such trigger run");
    assert!(!row.contains("href=\"/trigger-runs/tr-9\""));
    assert!(row.contains("condition:c-1"), "known by name only");
    assert!(row.contains(&format!("href=\"/invocations/{run}\"")));
    assert!(body.contains("order_paid"), "the code of the event");
    server.shutdown().await;
}

#[tokio::test]
async fn a_read_only_monitor_reads_logs_from_the_form_and_the_address() {
    let (setup, run) = shop().await;
    let server = start_test_server_with(setup, true).await;
    let empty = open(&server, "").await;
    assert!(empty.contains("<h1>Logs</h1>") && !empty.contains("<ol class=\"lx-lines"));
    assert!(empty.contains("<textarea") && empty.contains("Analyse"));
    assert!(
        empty.contains("method=\"post\""),
        "a log stays out of the address"
    );

    let line = format!("2026-12-28T10:23:45Z INFO  [R] shop::pay done invocation:{run}");
    let body = open(&server, &line).await;
    assert!(body.contains(&line), "the text stays in the form");
    assert!(rows(&body).contains(&format!("href=\"/invocations/{run}\"")));

    let posted = server
        .client()
        .post(format!("{}/log-explorer/analyze", server.url))
        .header("origin", server.url.clone())
        .form(&[("log", &line)])
        .send()
        .await
        .expect("log form");
    assert_eq!(posted.status(), 200, "reading a log changes nothing");
    let body = posted.text().await.expect("body");
    assert!(rows(&body).contains(&format!("href=\"/invocations/{run}\"")));
    server.shutdown().await;
}
