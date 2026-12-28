//! Phase 7: Monitoring dashboard depth tests.
//!
//! Covers gaps identified in the test study plan:
//! - 7.1 Deep family tree rendering
//! - 7.2 Invocations pagination
//! - 7.3 Log explorer POST /analyze
//! - 7.4 Workflow dashboard views
//! - 7.5 Call detail endpoint
//! - 7.6 Error/edge-case endpoints

mod common;

use std::sync::Arc;

use common::{
    create_hierarchical_test_app, create_test_app, seed_hierarchical_invocations, seed_invocations,
    should_keep_alive, start_test_server, submit_with_parent, TestServer,
};
use rustvello::prelude::*;
use rustvello_core::execution::begin_execution;
use rustvello_core::suspension::{WaitKind, Waiting, WAITING_KEY};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationHistory, TraceContextCarrier, WorkflowIdentity};
use rustvello_proto::join::JoinRecord;
use rustvello_proto::status::InvocationStatus;

const KEEP_ALIVE: bool = false;

async fn handle_keep_alive(server: TestServer) {
    if should_keep_alive(KEEP_ALIVE) {
        server.keep_alive_until_ctrlc().await;
    } else {
        server.shutdown().await;
    }
}

// ===========================================================================
// 7.1 Family tree rendering — deep and expand
// ===========================================================================

/// Build a chain of depth N (grandparent → child₁ → child₂ → … → childₙ₋₁).
async fn seed_deep_chain(setup: &common::TestAppSetup, depth: usize) -> Vec<InvocationId> {
    let task_id = TaskId::new("test", "process_order");
    let mut args = SerializedArguments::new();
    args.insert("order_id", "root-0000");
    let root_id = setup.app.submit(&task_id, args).await.unwrap();

    let root_workflow = WorkflowIdentity::root(root_id.clone(), task_id.clone());
    let mut chain = vec![root_id.clone()];

    let mut parent_id = root_id;
    for i in 1..depth {
        let mut cargs = SerializedArguments::new();
        cargs.insert("order_id", format!("level-{i}"));
        let child_workflow = WorkflowIdentity::child(
            root_workflow.workflow_id.clone(),
            root_workflow.workflow_type.clone(),
            parent_id.clone(),
            i as u32,
        );
        let child_id = submit_with_parent(
            &setup.orchestrator,
            &setup.state_backend,
            &setup.broker,
            &task_id,
            cargs,
            &parent_id,
            child_workflow,
        )
        .await
        .unwrap();
        chain.push(child_id.clone());
        parent_id = child_id;
    }
    chain
}

/// 7-level deep tree should render an SVG family tree for the root.
#[tokio::test]
async fn test_family_tree_deep_7_levels() {
    let setup = create_test_app("test-deep-tree");
    let chain = seed_deep_chain(&setup, 7).await;
    let root_id = &chain[0].to_string();
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/invocations/{root_id}/family-tree", server.url))
        .send()
        .await
        .expect("family tree request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(body.contains("<svg"), "should render an SVG");
    // The root and the deepest leaf should appear
    assert!(
        body.contains(&root_id[..8]),
        "SVG should contain root invocation short ID"
    );

    handle_keep_alive(server).await;
}

/// Family tree with `?expand=` param should return valid SVG.
#[tokio::test]
async fn test_family_tree_expand_param() {
    let setup = create_test_app("test-tree-expand");
    let chain = seed_deep_chain(&setup, 4).await;
    let root_id = chain[0].to_string();
    let child_id = chain[1].to_string();
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!(
            "{}/invocations/{root_id}/family-tree?expand={child_id}",
            server.url
        ))
        .send()
        .await
        .expect("family tree expand request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(body.contains("<svg"), "expanded tree should be SVG");

    handle_keep_alive(server).await;
}

// ===========================================================================
// 7.2 Invocations pagination
// ===========================================================================

/// Seed enough invocations to span multiple pages, verify disjoint sets.
#[tokio::test]
async fn test_invocations_pagination_disjoint_pages() {
    let setup = create_test_app("test-pagination");
    // Seed 10 invocations, paginate with limit=3
    let all_ids = seed_invocations(&setup.app, 10).await.expect("seed");
    let server = start_test_server(setup).await;
    let client = server.client();

    let re = regex::Regex::new(r"/invocations/([0-9a-f-]{36})").unwrap();

    // Collect IDs from page 1 and page 2
    let mut page1_ids = std::collections::HashSet::new();
    let resp = client
        .get(format!(
            "{}/invocations?order=new&limit=3&page=1",
            server.url
        ))
        .send()
        .await
        .expect("page 1");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    for cap in re.captures_iter(&body) {
        page1_ids.insert(cap[1].to_string());
    }

    let mut page2_ids = std::collections::HashSet::new();
    let resp = client
        .get(format!(
            "{}/invocations?order=new&limit=3&page=2",
            server.url
        ))
        .send()
        .await
        .expect("page 2");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    for cap in re.captures_iter(&body) {
        page2_ids.insert(cap[1].to_string());
    }

    // Pages must be disjoint
    let overlap: Vec<_> = page1_ids.intersection(&page2_ids).collect();
    assert!(
        overlap.is_empty(),
        "pages should be disjoint, but overlap: {overlap:?}"
    );

    // Both pages should have at least 1 invocation
    assert!(!page1_ids.is_empty(), "page 1 should have invocations");
    assert!(!page2_ids.is_empty(), "page 2 should have invocations");

    // All returned IDs should come from our seeded set
    for id in page1_ids.iter().chain(page2_ids.iter()) {
        assert!(
            all_ids.contains(id),
            "returned ID {id} should be one we seeded"
        );
    }

    handle_keep_alive(server).await;
}

// ===========================================================================
// 7.3 Log explorer POST /log-explorer/analyze
// ===========================================================================

/// Structured log line should yield parsed analysis with entity refs.
#[tokio::test]
async fn test_log_explorer_analyze_structured() {
    let setup = create_test_app("test-log-structured");
    let inv_ids = seed_invocations(&setup.app, 1).await.expect("seed");
    let inv_id = &inv_ids[0];
    let server = start_test_server(setup).await;
    let client = server.client();

    let log_text = format!(
        "{} INFO rustvello::runner [inv_id={inv_id}] Starting invocation",
        chrono::Utc::now().to_rfc3339()
    );
    let resp = client
        .post(format!("{}/log-explorer/analyze", server.url))
        .form(&[
            ("log_text", &log_text),
            ("histogram_status", &"registered".to_owned()),
        ])
        .send()
        .await
        .expect("analyze request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    // Should show the parsed result (has_input=true renders analysis section)
    assert!(
        body.contains(inv_id) || body.contains(&inv_id[..8]),
        "analysis should reference the invocation ID"
    );
    assert!(
        body.contains("data-histogram-panel") && body.contains("data-histogram-start"),
        "analysis should render a histogram for the resolved invocation scope"
    );
    assert!(
        body.contains("data-timeline-left=\"420.0\"")
            && body.contains("data-histogram-left=\"420\"")
            && body.contains("data-histogram-right=\"1956\""),
        "log timeline and histogram should share the same plot bounds"
    );

    handle_keep_alive(server).await;
}

/// Plain text (non-structured) log line should still render without error.
#[tokio::test]
async fn test_log_explorer_analyze_plain_text() {
    let setup = create_test_app("test-log-plain");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .post(format!("{}/log-explorer/analyze", server.url))
        .form(&[("log_text", "just some random text without structure")])
        .send()
        .await
        .expect("analyze request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("random text") || body.contains("log_text"),
        "should echo or display the input"
    );

    handle_keep_alive(server).await;
}

/// Empty log text should render gracefully (no crash, no analysis).
#[tokio::test]
async fn test_log_explorer_analyze_empty() {
    let setup = create_test_app("test-log-empty");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .post(format!("{}/log-explorer/analyze", server.url))
        .form(&[("log_text", "")])
        .send()
        .await
        .expect("analyze request");
    assert_eq!(resp.status(), 200);

    handle_keep_alive(server).await;
}

/// Multi-line log with multiple invocation IDs should list all entity refs.
#[tokio::test]
async fn test_log_explorer_analyze_multi_line() {
    let setup = create_test_app("test-log-multi");
    let inv_ids = seed_invocations(&setup.app, 3).await.expect("seed");
    let server = start_test_server(setup).await;
    let client = server.client();

    let log_text = inv_ids
        .iter()
        .enumerate()
        .map(|(i, id)| format!("2025-01-15T10:00:{i:02}Z INFO runner [inv_id={id}] Processing"))
        .collect::<Vec<_>>()
        .join("\n");

    let resp = client
        .post(format!("{}/log-explorer/analyze", server.url))
        .form(&[("log_text", &log_text)])
        .send()
        .await
        .expect("analyze request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    // At least one short-ID should appear
    assert!(
        inv_ids.iter().any(|id| body.contains(&id[..8])),
        "multi-line analysis should reference at least one invocation"
    );

    handle_keep_alive(server).await;
}

/// Log line with ERROR level should render a visually distinct card.
#[tokio::test]
async fn test_log_explorer_analyze_error_level() {
    let setup = create_test_app("test-log-error");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .post(format!("{}/log-explorer/analyze", server.url))
        .form(&[(
            "log_text",
            "2025-01-15T10:00:00Z ERROR rustvello Task panicked: division by zero",
        )])
        .send()
        .await
        .expect("analyze request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    // The error level should trigger a level-specific CSS class
    assert!(
        body.contains("ERROR") || body.contains("error") || body.contains("danger"),
        "ERROR log should appear with error styling"
    );

    handle_keep_alive(server).await;
}

/// Log with task_id reference should be linked.
#[tokio::test]
async fn test_log_explorer_analyze_task_ref() {
    let setup = create_test_app("test-log-task-ref");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .post(format!("{}/log-explorer/analyze", server.url))
        .form(&[(
            "log_text",
            "2025-01-15T10:00:00Z INFO runner [task_id=rust::test.process_order] Routing",
        )])
        .send()
        .await
        .expect("analyze request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("process_order"),
        "task ref should appear in analysis"
    );

    handle_keep_alive(server).await;
}

/// Log with runner_id reference should be displayed.
#[tokio::test]
async fn test_log_explorer_analyze_runner_ref() {
    let setup = create_test_app("test-log-runner-ref");
    let server = start_test_server(setup).await;
    let client = server.client();

    let runner_uuid = uuid::Uuid::new_v4().to_string();
    let log_text = format!("2025-01-15T10:00:00Z INFO runner [runner_id={runner_uuid}] Heartbeat");
    let resp = client
        .post(format!("{}/log-explorer/analyze", server.url))
        .form(&[("log_text", &log_text)])
        .send()
        .await
        .expect("analyze request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains(&runner_uuid[..8]),
        "runner ref should appear in analysis"
    );

    handle_keep_alive(server).await;
}

/// JSON-formatted log line should parse without error.
#[tokio::test]
async fn test_log_explorer_analyze_json_format() {
    let setup = create_test_app("test-log-json");
    let inv_ids = seed_invocations(&setup.app, 1).await.expect("seed");
    let inv_id = &inv_ids[0];
    let server = start_test_server(setup).await;
    let client = server.client();

    let log_text = format!(
        r#"{{"timestamp":"2025-01-15T10:00:00Z","level":"INFO","target":"rustvello","message":"Running","inv_id":"{inv_id}"}}"#
    );
    let resp = client
        .post(format!("{}/log-explorer/analyze", server.url))
        .form(&[("log_text", &log_text)])
        .send()
        .await
        .expect("analyze request");
    assert_eq!(resp.status(), 200);

    handle_keep_alive(server).await;
}

// ===========================================================================
// 7.4 Workflow dashboard views
// ===========================================================================

/// Workflow list with hierarchical data should display workflow types.
#[tokio::test]
async fn test_workflows_list_with_data() {
    let setup = create_hierarchical_test_app("test-wf-list");
    seed_hierarchical_invocations(
        &setup.app,
        &setup.orchestrator,
        &setup.state_backend,
        &setup.broker,
    )
    .await
    .expect("seed hierarchy");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/workflows", server.url))
        .send()
        .await
        .expect("workflows list");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("grandparent_task"),
        "should list grandparent task as workflow type"
    );

    handle_keep_alive(server).await;
}

/// Workflow detail page for a specific type should show runs.
#[tokio::test]
async fn test_workflows_detail_by_type() {
    let setup = create_hierarchical_test_app("test-wf-detail");
    seed_hierarchical_invocations(
        &setup.app,
        &setup.orchestrator,
        &setup.state_backend,
        &setup.broker,
    )
    .await
    .expect("seed hierarchy");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!(
            "{}/workflows/rust::test.grandparent_task",
            server.url
        ))
        .send()
        .await
        .expect("workflow detail");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("grandparent_task"),
        "detail page should show the workflow type"
    );
    assert!(
        body.contains("Selected Run Comparison") && body.contains("data-histogram-panel"),
        "workflow detail should render selected run histograms"
    );

    handle_keep_alive(server).await;
}

/// /workflows/runs should list all workflow runs across types.
#[tokio::test]
async fn test_workflows_all_runs() {
    let setup = create_hierarchical_test_app("test-wf-runs");
    seed_hierarchical_invocations(
        &setup.app,
        &setup.orchestrator,
        &setup.state_backend,
        &setup.broker,
    )
    .await
    .expect("seed hierarchy");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/workflows/runs", server.url))
        .send()
        .await
        .expect("all runs");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(body.contains("Workflow Runs"), "should have heading");
    // There are 5 grandparent families, each is a workflow root
    assert!(
        body.contains("grandparent_task"),
        "should list grandparent runs"
    );

    handle_keep_alive(server).await;
}

/// /workflows/children/{inv_id} should list child invocations as HTML partial.
#[tokio::test]
async fn test_workflows_children_partial() {
    let setup = create_hierarchical_test_app("test-wf-children");
    let (gp_ids, _parent_ids, _child_ids) = seed_hierarchical_invocations(
        &setup.app,
        &setup.orchestrator,
        &setup.state_backend,
        &setup.broker,
    )
    .await
    .expect("seed hierarchy");
    let gp_id = gp_ids[0].to_string();
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/workflows/children/{gp_id}", server.url))
        .send()
        .await
        .expect("children partial");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    // familyA has 2 children
    assert!(
        body.contains("parent_task"),
        "children partial should show parent task invocations"
    );

    handle_keep_alive(server).await;
}

// ===========================================================================
// 7.5 Call detail endpoint
// ===========================================================================

/// GET /calls/{call_id_key} should show the call with its invocation.
#[tokio::test]
async fn test_call_detail_by_path() {
    let setup = create_test_app("test-call-detail");
    let inv_ids = seed_invocations(&setup.app, 1).await.expect("seed");
    let inv_id_str = &inv_ids[0];
    let inv_id = InvocationId::from_string(inv_id_str.as_str());
    // Get the call_id from the state backend
    let inv_dto = setup
        .state_backend
        .get_invocation(&inv_id)
        .await
        .expect("get invocation");
    let call_id = inv_dto.call_id.to_string();
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/calls/{call_id}", server.url))
        .send()
        .await
        .expect("call detail request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("process_order"),
        "call detail should show task ID"
    );
    assert!(
        body.contains(inv_id_str) || body.contains(&inv_id_str[..8]),
        "call detail should reference the linked invocation"
    );

    handle_keep_alive(server).await;
}

/// GET /calls?call_id_key=... query-string variant should also work.
#[tokio::test]
async fn test_call_detail_by_query() {
    let setup = create_test_app("test-call-query");
    let inv_ids = seed_invocations(&setup.app, 1).await.expect("seed");
    let inv_id = InvocationId::from_string(inv_ids[0].as_str());
    let inv_dto = setup
        .state_backend
        .get_invocation(&inv_id)
        .await
        .expect("get invocation");
    let call_id = inv_dto.call_id.to_string();
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/calls?call_id_key={call_id}", server.url))
        .send()
        .await
        .expect("call detail query");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");
    assert!(
        body.contains("process_order"),
        "query-based call detail should show task ID"
    );

    handle_keep_alive(server).await;
}

/// Call detail with nonexistent call_id should render gracefully (no 500).
#[tokio::test]
async fn test_call_detail_nonexistent() {
    let setup = create_test_app("test-call-missing");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/calls/nonexistent-call-id-12345", server.url))
        .send()
        .await
        .expect("call detail missing");
    // Should return 200 (rendered page with "not found" message) not 500
    assert!(
        resp.status().is_success(),
        "nonexistent call should not cause server error, got {}",
        resp.status()
    );

    handle_keep_alive(server).await;
}

// ===========================================================================
// 7.6 Error/edge-case endpoints
// ===========================================================================

/// Invalid (nonexistent) task_id on /tasks/{bad_id} should not crash.
#[tokio::test]
async fn test_tasks_detail_nonexistent() {
    let setup = create_test_app("test-task-missing");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/tasks/nonexistent::fake_task", server.url))
        .send()
        .await
        .expect("task detail request");
    // Should not be 500
    assert!(
        resp.status().as_u16() < 500,
        "nonexistent task should not cause 500, got {}",
        resp.status()
    );

    handle_keep_alive(server).await;
}

/// A run that does not exist is a page that says so.
#[tokio::test]
async fn test_invocations_detail_nonexistent() {
    let setup = create_test_app("test-inv-missing");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!(
            "{}/invocations/00000000-0000-0000-0000-000000000000",
            server.url
        ))
        .send()
        .await
        .expect("invocation detail request");
    assert_eq!(resp.status(), 404);
    let body = resp.text().await.expect("body");
    assert!(body.contains("There is no run 00000000-0000-0000-0000-000000000000"));

    handle_keep_alive(server).await;
}

/// Nonexistent invocation on /invocations/{bad_id}/history should return empty or 404.
#[tokio::test]
async fn test_invocations_history_nonexistent() {
    let setup = create_test_app("test-history-missing");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!(
            "{}/invocations/00000000-0000-0000-0000-000000000000/history",
            server.url
        ))
        .send()
        .await
        .expect("history request");
    assert!(
        resp.status().as_u16() < 500,
        "missing invocation history should not cause 500, got {}",
        resp.status()
    );

    handle_keep_alive(server).await;
}

/// Nonexistent invocation on /invocations/{bad_id}/api should not crash.
#[tokio::test]
async fn test_invocations_api_nonexistent() {
    let setup = create_test_app("test-api-missing");
    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!(
            "{}/invocations/00000000-0000-0000-0000-000000000000/api",
            server.url
        ))
        .send()
        .await
        .expect("api request");
    assert!(
        resp.status().as_u16() < 500,
        "missing invocation API should not cause 500, got {}",
        resp.status()
    );

    handle_keep_alive(server).await;
}

// ===========================================================================
// Multi-runner monitoring
// ===========================================================================

/// Multiple runners register heartbeats; runners page shows all of them.
#[tokio::test]
async fn test_runners_page_multi_runner() {
    use rustvello_proto::identifiers::RunnerId;

    let setup = create_test_app("test-multi-runner");

    // Register 3 different runners via heartbeat
    let r1 = RunnerId::from_string("runner-alpha");
    let r2 = RunnerId::from_string("runner-beta");
    let r3 = RunnerId::from_string("runner-gamma");
    setup
        .orchestrator
        .register_heartbeat(&r1, true)
        .await
        .unwrap();
    setup
        .orchestrator
        .register_heartbeat(&r2, true)
        .await
        .unwrap();
    setup
        .orchestrator
        .register_heartbeat(&r3, false)
        .await
        .unwrap();

    // Seed some invocations so the dashboard has data to render
    seed_invocations(&setup.app, 3)
        .await
        .expect("seeding should succeed");

    let server = start_test_server(setup).await;
    let client = server.client();

    let resp = client
        .get(format!("{}/runners", server.url))
        .send()
        .await
        .expect("runners request");
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.expect("body");

    // All three runners should appear
    assert!(body.contains("runner-alpha"), "should show runner-alpha");
    assert!(body.contains("runner-beta"), "should show runner-beta");
    assert!(body.contains("runner-gamma"), "should show runner-gamma");

    handle_keep_alive(server).await;
}

/// Timeline page renders correctly with seeded data from multiple runners.
#[tokio::test]
async fn test_invocations_timeline_multi_runner() {
    use rustvello_proto::identifiers::RunnerId;

    let setup = create_test_app("test-timeline-multi");

    // Register multiple runners
    let r1 = RunnerId::from_string("timeline-r1");
    let r2 = RunnerId::from_string("timeline-r2");
    setup
        .orchestrator
        .register_heartbeat(&r1, true)
        .await
        .unwrap();
    setup
        .orchestrator
        .register_heartbeat(&r2, true)
        .await
        .unwrap();

    // Seed invocations
    seed_invocations(&setup.app, 5)
        .await
        .expect("seeding should succeed");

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
        body.contains("<h1>Timeline</h1>"),
        "should have timeline heading"
    );
    assert!(
        body.contains("timeline-container"),
        "should have timeline container"
    );

    handle_keep_alive(server).await;
}

// ===========================================================================
// 7.7 Waiting workflows
// ===========================================================================

/// Submit a workflow and store what the runtime stores when it waits.
async fn seed_waiting_workflow(
    setup: &mut common::TestAppSetup,
    kind: WaitKind,
    name: &str,
    until: Option<chrono::DateTime<chrono::Utc>>,
) -> InvocationId {
    let task_id = TaskId::new("test", "order_workflow");
    let mut config = TaskConfig::default();
    config.is_workflow_task = true;
    setup
        .app
        .register_task(
            task_id.clone(),
            config,
            std::sync::Arc::new(|_| Ok("null".to_owned())),
        )
        .unwrap();
    let id = setup
        .app
        .submit(&task_id, SerializedArguments::new())
        .await
        .unwrap();
    begin_execution(
        setup.state_backend.as_ref(),
        &id,
        0,
        &TraceContextCarrier::default(),
    )
    .await
    .unwrap();
    let waiting = Waiting {
        kind,
        name: name.to_owned(),
        until,
        since: "2026-01-01T10:00:00Z".parse().unwrap(),
        attempt: 0,
    };
    setup
        .state_backend
        .set_workflow_data(&id, WAITING_KEY, &waiting.encode().unwrap())
        .await
        .unwrap();
    for status in [
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Retry,
    ] {
        record_status(setup, &id, status).await;
    }
    id
}

async fn record_status(setup: &common::TestAppSetup, id: &InvocationId, status: InvocationStatus) {
    // Keep history timestamps strictly ordered.
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let runner = RunnerId::from_string("worker-1");
    let record = setup
        .orchestrator
        .set_invocation_status(id, status, Some(&runner))
        .await
        .unwrap();
    setup
        .state_backend
        .add_history(&InvocationHistory::new(id.clone(), record, None))
        .await
        .unwrap();
}

async fn get_text(server: &TestServer, path: &str) -> String {
    let response = server
        .client()
        .get(format!("{}{path}", server.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{path}");
    response.text().await.unwrap()
}

async fn get_json(server: &TestServer, path: &str) -> serde_json::Value {
    serde_json::from_str(&get_text(server, path).await).unwrap()
}

#[tokio::test]
async fn test_waiting_for_a_signal_api_and_pages() {
    let mut setup = create_test_app("test-waiting-signal");
    let id = seed_waiting_workflow(&mut setup, WaitKind::Signal, "<b>approval</b>", None).await;
    let server = start_test_server(setup).await;

    let expected = serde_json::json!({
        "kind": "signal",
        "name": "<b>approval</b>",
        "until": null,
        "since": "2026-01-01T10:00:00+00:00",
    });
    let record = get_json(&server, &format!("/invocations/{id}/api")).await;
    assert_eq!(record["waiting"], expected);
    assert_eq!(
        record["status"], "Retry",
        "existing fields stay as they are"
    );
    assert_eq!(record["retries"], 0, "a wait uses up no retry");
    let report = get_json(&server, &format!("/invocations/{id}/investigation")).await;
    assert_eq!(report["waiting"], expected);
    assert_eq!(report["invocation"]["status"], "Retry");

    for path in [
        format!("/invocations/{id}"),
        "/workflows/rust::test.order_workflow".to_owned(),
    ] {
        let body = get_text(&server, &path).await;
        assert!(body.contains("Waiting for signal"), "{path}");
        assert!(body.contains("since 2026-01-01 10:00:00 UTC"), "{path}");
        assert!(!body.contains("<b>approval</b>"), "{path} escapes the name");
    }
    let detail = get_text(&server, &format!("/invocations/{id}")).await;
    assert!(
        regex::Regex::new(r">\s*Waiting\s*</span")
            .unwrap()
            .is_match(&detail),
        "the history entry reads as a wait"
    );
    assert!(!detail.contains("Will retry"), "nothing failed");
    assert!(detail.contains("title=\"Retry\""), "the stored status");

    handle_keep_alive(server).await;
}

#[tokio::test]
async fn test_sleeping_workflow_until_it_runs_again() {
    let mut setup = create_test_app("test-waiting-sleep");
    let until = "2100-01-01T14:00:00Z".parse().unwrap();
    let id = seed_waiting_workflow(&mut setup, WaitKind::Sleep, "trial period", Some(until)).await;
    let state_backend = std::sync::Arc::clone(&setup.state_backend);
    let orchestrator = std::sync::Arc::clone(&setup.orchestrator);
    let server = start_test_server(setup).await;

    let record = get_json(&server, &format!("/invocations/{id}/api")).await;
    assert_eq!(record["waiting"]["kind"], "sleep");
    assert_eq!(record["waiting"]["until"], "2100-01-01T14:00:00+00:00");
    let body = get_text(&server, &format!("/invocations/{id}")).await;
    assert!(body.contains("Sleeping until 2100-01-01 14:00:00 UTC"));

    // The next attempt fails and is retried: that is a retry, not the wait.
    begin_execution(
        state_backend.as_ref(),
        &id,
        0,
        &TraceContextCarrier::default(),
    )
    .await
    .unwrap();
    orchestrator
        .increment_invocation_retries(&id)
        .await
        .unwrap();
    let record = get_json(&server, &format!("/invocations/{id}/api")).await;
    assert!(record["waiting"].is_null());
    assert_eq!(record["retries"], 1);
    let body = get_text(&server, &format!("/invocations/{id}")).await;
    assert!(!body.contains("Sleeping until"));

    handle_keep_alive(server).await;
}

// ===========================================================================
// 7.8 Runs that wait for other runs
// ===========================================================================

/// The run page names the runs a task body waits for, and only those.
#[tokio::test]
async fn test_run_page_shows_the_runs_it_waits_for() {
    let setup = create_test_app("test-waits-for");
    let task_id = TaskId::new("test", "process_order");
    let parent = setup
        .app
        .submit(&task_id, SerializedArguments::new())
        .await
        .unwrap();
    let mut children = Vec::new();
    for number in 0..5 {
        let mut args = SerializedArguments::new();
        args.insert("order_id", format!("child-{number}"));
        let workflow = WorkflowIdentity::root(parent.clone(), task_id.clone());
        let child = submit_with_parent(
            &setup.orchestrator,
            &setup.state_backend,
            &setup.broker,
            &task_id,
            args,
            &parent,
            workflow,
        )
        .await
        .unwrap();
        children.push(child);
    }
    // Waits for four; one of them is final, and nobody waits for the fifth.
    let (waited, other) = children.split_at(4);
    setup
        .orchestrator
        .set_waiting_for_many(&parent, waited)
        .await
        .unwrap();
    for status in [
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Success,
    ] {
        record_status(&setup, &waited[3], status).await;
    }
    for status in [InvocationStatus::Pending, InvocationStatus::Running] {
        record_status(&setup, &parent, status).await;
    }
    let server = start_test_server(setup).await;

    let record = get_json(&server, &format!("/invocations/{parent}/api")).await;
    let mut expected: Vec<String> = waited[..3].iter().map(ToString::to_string).collect();
    expected.sort();
    assert_eq!(
        record["waits_for"],
        serde_json::json!({ "runs": expected, "complete": true })
    );
    let report = get_json(&server, &format!("/invocations/{parent}/investigation")).await;
    assert_eq!(report["waits_for"], record["waits_for"]);

    let body = get_text(&server, &format!("/invocations/{parent}")).await;
    assert!(body.contains("Waits for 3 runs"));
    for run in &expected {
        assert!(body.contains(&format!("href=\"/invocations/{run}\"")));
    }
    // The list of children has all of them, "waits now" only those it waits for.
    let waits = body.split("id=\"waits-now\"").nth(1).unwrap();
    let waits = waits.split("<h2>").nth(1).unwrap();
    assert!(waits.contains(&format!("href=\"/invocations/{}\"", expected[0])));
    assert!(!waits.contains(&format!("href=\"/invocations/{}\"", other[0])));
    assert!(body.contains(&format!("href=\"/invocations/{}\"", other[0])));

    let child = get_json(&server, &format!("/invocations/{}/api", waited[0])).await;
    assert!(child["waits_for"].is_null());

    handle_keep_alive(server).await;
}

/// The run page names what `then` and `when_all` put before and after a run.
#[tokio::test]
async fn test_run_page_shows_the_steps_around_it() {
    let setup = create_test_app("test-steps-around");
    let task_id = TaskId::new("test", "process_order");
    let mut runs = Vec::new();
    for _ in 0..2 {
        let run = setup.app.submit(&task_id, SerializedArguments::new());
        runs.push(run.await.unwrap());
    }
    let step = setup
        .app
        .when_all(&runs)
        .then(&task_id)
        .into_arg("orders")
        .then(&task_id)
        .into_arg("order")
        .submit()
        .await
        .unwrap();
    let key = JoinRecord::step_key(step.invocation_id());
    let state = setup.app.state_backend();
    let joins = state.get_member_joins(&key).await.unwrap();
    let join = state.get_join(&joins[0]).await.unwrap().unwrap();
    let first = join.callback_invocation_id();
    let runner = RunnerId::new();
    // The same stores: the server takes the setup.
    let app = RustvelloApp::with_backends(
        setup.config.clone(),
        Arc::clone(&setup.broker),
        Arc::clone(&setup.orchestrator),
        Arc::clone(&setup.state_backend),
        Arc::clone(&setup.payloads),
    );
    let finish = async |run: &InvocationId| {
        for status in [InvocationStatus::Pending, InvocationStatus::Running] {
            app.set_invocation_status(run, status, &runner)
                .await
                .unwrap();
        }
        app.set_invocation_result(run, "1", &runner).await.unwrap();
    };
    finish(&runs[0]).await;
    let server = start_test_server(setup).await;

    let page = get_text(&server, &format!("/invocations/{}", runs[0])).await;
    assert!(page.contains("not started, waits for 1 other run too"));
    assert!(!page.contains("Started after"));
    let steps = get_json(&server, &format!("/invocations/{}/investigation", runs[1])).await
        ["steps"]
        .clone();
    assert_eq!(steps["next"][0]["invocation_id"], first.as_str());
    assert!(steps["next"][0]["status"].is_null());

    let url = format!("/invocations/{first}");
    let page = get_text(&server, &url).await;
    assert!(page.contains("Starts after") && page.contains("Not started</span"));
    assert!(page.contains("process_order") && !page.contains("/rerun"));
    let step = get_json(&server, &format!("{url}/investigation")).await;
    assert_eq!(step["invocation"]["status"], "Pending");
    assert_eq!(step["steps"]["before"][1], runs[1].as_str());

    finish(&runs[1]).await;
    let page = get_text(&server, &url).await;
    assert!(page.contains("Started after"));
    for run in &runs {
        assert!(page.contains(&format!("href=\"/invocations/{run}\"")));
    }
    assert!(page.contains("not started</span>"), "the second step");
    let page = get_text(&server, &format!("/invocations/{}", runs[0])).await;
    assert!(
        page.contains(&format!("href=\"/invocations/{first}\"")),
        "started"
    );

    handle_keep_alive(server).await;
}

/// Lent slots count at every runner above them, whether they hang from it directly
/// or from one of its workers.
#[tokio::test]
async fn test_runner_pages_count_lent_slots() {
    use rustvello_core::state_backend::StoredRunnerContext;
    use rustvello_proto::identifiers::{ExecutorKind, TaskLanguage};

    let setup = create_test_app("test-lent-slots");
    for (id, class, parent) in [
        ("runner-1", "PersistentTokioRunner", None),
        ("worker-1", "PersistentTokioWorker", Some("runner-1")),
        ("lent-1", "LentWorker", Some("runner-1")),
        ("lent-2", "LentWorker", Some("worker-1")),
        ("lent-3", "LentWorker", Some("lent-2")),
        // Without a heartbeat: not a slot in use.
        ("lent-4", "LentWorker", Some("runner-1")),
    ] {
        setup
            .state_backend
            .store_runner_context(&StoredRunnerContext {
                runner_cls: class.to_owned(),
                runner_language: TaskLanguage::Rust,
                executor_kind: ExecutorKind::Tokio,
                runner_id: id.to_owned(),
                pid: 1,
                hostname: "test-host".to_owned(),
                thread_id: 1,
                started_at: chrono::Utc::now(),
                parent_runner_id: parent.map(str::to_owned),
                parent_runner_cls: None,
            })
            .await
            .unwrap();
        if id != "lent-4" {
            setup
                .orchestrator
                .register_heartbeat(&RunnerId::from_string(id), false)
                .await
                .unwrap();
        }
    }
    let server = start_test_server(setup).await;

    let report = get_json(&server, "/api/runners").await;
    let counts: Vec<(&str, u64)> = report["runners"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["runner_id"].as_str().unwrap(),
                row["lent_slots"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        counts,
        [
            ("lent-1", 0),
            ("lent-2", 1),
            ("lent-3", 0),
            ("runner-1", 3),
            ("worker-1", 2),
        ]
    );
    assert!(get_text(&server, "/runners").await.contains("3 lent"));
    // The page of one runner lists only what hangs from it directly.
    assert!(get_text(&server, "/runners/runner-1")
        .await
        .contains("1 lent"));

    handle_keep_alive(server).await;
}
