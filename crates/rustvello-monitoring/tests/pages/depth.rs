//! Pages that need more than a few runs: families, workflows, calls, pages of a list,
//! runs that wait, and ids that nobody knows.

use std::sync::Arc;

use rustvello::prelude::*;
use rustvello_core::execution::begin_execution;
use rustvello_core::suspension::{WaitKind, Waiting, WAITING_KEY};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationHistory, TraceContextCarrier, WorkflowIdentity};
use rustvello_proto::join::JoinRecord;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use crate::common::{
    create_hierarchical_test_app, create_test_app, seed_hierarchical_invocations, seed_invocations,
    start_test_server, submit_with_parent, TestAppSetup,
};

// ===========================================================================
// Families
// ===========================================================================

/// Build a chain of depth N (grandparent → child₁ → child₂ → … → childₙ₋₁).
async fn seed_deep_chain(setup: &TestAppSetup, depth: usize) -> Vec<InvocationId> {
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

/// Seven runs, each started by the one before. From the last one the whole way to it is
/// shown; from the first one the rest is behind a button.
#[tokio::test]
async fn test_family_tree_deep_7_levels() {
    let setup = create_test_app("test-deep-tree");
    let chain = seed_deep_chain(&setup, 7).await;
    let server = start_test_server(setup).await;

    let tree = server
        .page(&format!("/invocations/{}/family-tree", chain[6]))
        .await;
    for pair in chain.windows(2) {
        let line = format!(
            "data-parent-id=\"{}\" data-child-id=\"{}\"",
            pair[0], pair[1]
        );
        assert!(tree.contains(&line), "{line}");
    }
    assert_eq!(tree.matches("data-inv-id=").count(), 7);
    assert!(!tree.contains("data-expand-id="), "nothing is left out");

    let tree = server
        .page(&format!("/invocations/{}/family-tree", chain[0]))
        .await;
    assert_eq!(tree.matches("data-inv-id=").count(), 3);
    assert!(tree.contains(&format!("data-expand-id=\"{}\"", chain[2])));

    server.finish().await;
}

/// `?expand=` opens one more level, under the run that it names.
#[tokio::test]
async fn test_family_tree_expand_param() {
    let setup = create_test_app("test-tree-expand");
    let chain = seed_deep_chain(&setup, 4).await;
    let server = start_test_server(setup).await;

    let path = format!("/invocations/{}/family-tree", chain[0]);
    let last = format!("data-inv-id=\"{}\"", chain[3]);
    let tree = server.page(&path).await;
    assert!(!tree.contains(&last), "it is behind the button");
    let tree = server.page(&format!("{path}?expand={}", chain[2])).await;
    assert!(tree.contains(&last));
    assert!(!tree.contains("data-expand-id="), "nothing is left out");

    server.finish().await;
}

// ===========================================================================
// Pages of the list
// ===========================================================================

/// Every run is on one page of the list, and on only one.
#[tokio::test]
async fn test_invocations_pagination_disjoint_pages() {
    let setup = create_test_app("test-pagination");
    let mut seeded = seed_invocations(&setup.app, 10).await.expect("seed");
    let server = start_test_server(setup).await;

    let row = regex::Regex::new("data-open=\"([0-9a-f-]{36})\"").unwrap();
    let mut listed = Vec::new();
    for (page, rows) in [(1, 3), (2, 3), (3, 3), (4, 1)] {
        let path = format!("/invocations?order=new&limit=3&page={page}");
        let body = server.page(&path).await;
        let found: Vec<String> = row
            .captures_iter(&body)
            .map(|found| found[1].to_owned())
            .collect();
        assert_eq!(found.len(), rows, "page {page}");
        listed.extend(found);
    }
    listed.sort();
    seeded.sort();
    assert_eq!(listed, seeded);

    server.finish().await;
}

// ===========================================================================
// The pictures of a pasted log; `logs` has the rest
// ===========================================================================

/// A line with the id of a run gets the pictures of that run.
#[tokio::test]
async fn test_log_explorer_analyze_structured() {
    let setup = create_test_app("test-log-structured");
    let run = seed_invocations(&setup.app, 1)
        .await
        .expect("seed")
        .remove(0);
    let server = start_test_server(setup).await;

    let log_text = format!(
        "{} INFO rustvello::runner [inv_id={run}] Starting invocation",
        chrono::Utc::now().to_rfc3339()
    );
    let response = server
        .client()
        .post(format!("{}/log-explorer/analyze", server.url))
        .form(&[
            ("log_text", log_text.as_str()),
            ("histogram_status", "registered"),
        ])
        .send()
        .await
        .expect("analyze request");
    assert_eq!(response.status(), 200);
    let body = response.text().await.expect("body");
    assert!(body.contains(&format!("href=\"/invocations/{run}\"")));
    assert!(
        body.contains("data-histogram-panel") && body.contains("data-histogram-start"),
        "analysis should render a histogram for the resolved invocation scope"
    );
    assert!(
        body.contains("lx-times") && body.contains("--hg-label"),
        "the chart should get the label column of the drawing above it"
    );

    server.finish().await;
}

/// A run with more states and more children than a page has. The page says what is not
/// on it and where that is; a program gets all states, page after page.
#[tokio::test]
async fn a_long_run_is_shown_in_part() {
    let setup = create_test_app("test-long-run");
    let run = seed_invocations(&setup.app, 1)
        .await
        .expect("seed")
        .remove(0);
    let run = InvocationId::from(run);
    let task = TaskId::new("test", "process_order");
    let workflow = WorkflowIdentity::root(run.clone(), task.clone());
    for _ in 0..60 {
        submit_with_parent(
            &setup.orchestrator,
            &setup.state_backend,
            &setup.broker,
            &task,
            SerializedArguments::new(),
            &run,
            workflow.clone(),
        )
        .await
        .unwrap();
    }
    // With its registration it has 300 states.
    for number in 1..300 {
        let status = if number % 2 == 1 {
            InvocationStatus::Running
        } else {
            InvocationStatus::Retry
        };
        let record = InvocationStatusRecord::new(status, Some(RunnerId::from("worker-1")));
        let entry = InvocationHistory::new(run.clone(), record, None);
        setup.state_backend.add_history(&entry).await.unwrap();
    }
    let server = start_test_server(setup).await;

    let page = server.page(&format!("/invocations/{run}")).await;
    for text in [
        "the first 20 and the last 200 states in",
        "States are left out here.",
        "47 of the 60 runs that this run started. See all",
    ] {
        assert!(page.contains(text), "{text}");
    }
    assert!(page.contains(&format!("href=\"/invocations?parent={run}\"")));

    let all = server
        .json(&format!("/invocations/{run}/investigation"))
        .await;
    assert_eq!(all["history_gap_at"], 20);

    let children = server.page(&format!("/workflows/children/{run}")).await;
    assert_eq!(children.matches("<tr data-href=").count(), 50);
    assert!(children.contains("These are the newest 50 of 60 runs."));
    assert!(children.contains(&format!("href=\"/invocations?parent={run}\">See all</a>")));

    let mut address = format!("/invocations/{run}/history?limit=120");
    let mut pages = Vec::new();
    loop {
        let page = server.json(&address).await;
        pages.push(page["history"].as_array().expect("a list").len());
        let Some(next) = page["next"].as_str() else {
            break;
        };
        address = next.to_owned();
    }
    assert_eq!(pages, [120, 120, 60]);
    server.finish().await;
}

// ===========================================================================
// Workflows
// ===========================================================================

/// The list of workflows, one workflow, its runs, and the runs that one run started.
#[tokio::test]
async fn test_workflow_pages_with_data() {
    let setup = create_hierarchical_test_app("test-workflows-data");
    let (grandparents, parents, _) = seed_hierarchical_invocations(
        &setup.app,
        &setup.orchestrator,
        &setup.state_backend,
        &setup.broker,
    )
    .await
    .expect("seed hierarchy");
    let server = start_test_server(setup).await;

    let workflow = "/workflows/rust::test.grandparent_task";
    let list = server.page("/workflows").await;
    assert!(
        list.contains("5 runs of 1 workflow"),
        "only the grandparents are workflows"
    );
    assert!(list.contains(&format!("<a href=\"{workflow}\">")));

    let detail = server.page(workflow).await;
    assert!(detail.contains("grandparent_task"));
    assert!(detail.contains("Compared runs") && detail.contains("data-histogram-panel"));
    assert!(detail.contains("Workflow runs"));
    for run in &grandparents {
        assert!(detail.contains(&format!("data-workflow-id=\"{run}\"")));
    }
    // Links from older versions still lead somewhere.
    let runs = server.page("/workflows/runs").await;
    assert!(runs.contains(&format!("<a href=\"{workflow}\">")));

    // The first family is two wide.
    let children = format!("/workflows/children/{}", grandparents[0]);
    let children = server.page(&children).await;
    assert_eq!(children.matches("<tr ").count(), 2);
    for run in &parents[..2] {
        assert!(children.contains(&format!("href=\"/invocations/{run}\"")));
    }
    assert!(children.contains(">parent_task<"));

    server.finish().await;
}

// ===========================================================================
// Calls
// ===========================================================================

/// The page of a call names its task and its run, by either address.
#[tokio::test]
async fn test_call_detail() {
    let setup = create_test_app("test-call-detail");
    let run = seed_invocations(&setup.app, 1)
        .await
        .expect("seed")
        .remove(0);
    let stored = setup
        .state_backend
        .get_invocation(&InvocationId::from_string(run.as_str()))
        .await
        .expect("get invocation");
    let call = stored.call_id.to_string();
    let server = start_test_server(setup).await;

    // A part of it is enough, as when a person copies the short form.
    let part = &call[..call.len() - 8];
    for path in [
        format!("/calls/{call}"),
        format!("/calls?call_id_key={call}"),
        format!("/calls/{part}"),
    ] {
        let body = server.page(&path).await;
        assert!(body.contains("Call of process_order"), "{path}");
        assert!(body.contains("1 run with the same arguments"), "{path}");
        assert!(body.contains(&format!("/invocations/{run}")), "{path}");
    }

    server.finish().await;
}

// ===========================================================================
// Ids that nobody knows
// ===========================================================================

/// An id that nobody knows, on every page that takes one.
#[tokio::test]
async fn test_unknown_ids() {
    let server = start_test_server(create_test_app("test-unknown-ids")).await;
    let run = "/invocations/00000000-0000-0000-0000-000000000000";
    for (path, status, text) in [
        (
            "/calls/nonexistent-call-id-12345".to_owned(),
            200,
            "No stored run has this call.",
        ),
        (
            "/tasks/nonexistent::fake_task".to_owned(),
            200,
            "does not register this task",
        ),
        (
            run.to_owned(),
            404,
            "There is no run 00000000-0000-0000-0000-000000000000",
        ),
        (format!("{run}/api"), 404, "Invocation not found"),
        (format!("{run}/investigation"), 404, "Invocation not found"),
        (format!("{run}/family-tree"), 200, "No family tree data"),
    ] {
        let (found, body) = server.get(&path).await;
        assert_eq!(found, status, "{path}: {body}");
        assert!(body.contains(text), "{path}: {body}");
    }
    let history = server.json(&format!("{run}/history")).await;
    assert_eq!(history, serde_json::json!({ "history": [], "next": null }));

    server.finish().await;
}

// ===========================================================================
// Workers
// ===========================================================================

/// Multiple runners register heartbeats; runners page shows all of them.
#[tokio::test]
async fn test_runners_page_multi_runner() {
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

    server.finish().await;
}

// ===========================================================================
// Waiting workflows
// ===========================================================================

/// Submit a workflow and store what the runtime stores when it waits.
async fn seed_waiting_workflow(
    setup: &mut TestAppSetup,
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

async fn record_status(setup: &TestAppSetup, id: &InvocationId, status: InvocationStatus) {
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
    let record = server.json(&format!("/invocations/{id}/api")).await;
    assert_eq!(record["waiting"], expected);
    assert_eq!(
        record["status"], "Retry",
        "existing fields stay as they are"
    );
    assert_eq!(record["retries"], 0, "a wait uses up no retry");
    let report = server
        .json(&format!("/invocations/{id}/investigation"))
        .await;
    assert_eq!(report["waiting"], expected);
    assert_eq!(report["invocation"]["status"], "Retry");

    for path in [
        format!("/invocations/{id}"),
        "/workflows/rust::test.order_workflow".to_owned(),
    ] {
        let body = server.page(&path).await;
        assert!(body.contains("Waiting for signal"), "{path}");
        assert!(body.contains("since 2026-01-01 10:00:00 UTC"), "{path}");
        assert!(!body.contains("<b>approval</b>"), "{path} escapes the name");
    }
    let detail = server.page(&format!("/invocations/{id}")).await;
    assert!(
        regex::Regex::new(r">\s*Waiting\s*</span")
            .unwrap()
            .is_match(&detail),
        "the history entry reads as a wait"
    );
    assert!(!detail.contains("Will retry"), "nothing failed");
    assert!(detail.contains("title=\"Retry\""), "the stored status");

    server.finish().await;
}

#[tokio::test]
async fn test_sleeping_workflow_until_it_runs_again() {
    let mut setup = create_test_app("test-waiting-sleep");
    let until = "2100-01-01T14:00:00Z".parse().unwrap();
    let id = seed_waiting_workflow(&mut setup, WaitKind::Sleep, "trial period", Some(until)).await;
    let state_backend = std::sync::Arc::clone(&setup.state_backend);
    let orchestrator = std::sync::Arc::clone(&setup.orchestrator);
    let server = start_test_server(setup).await;

    let record = server.json(&format!("/invocations/{id}/api")).await;
    assert_eq!(record["waiting"]["kind"], "sleep");
    assert_eq!(record["waiting"]["until"], "2100-01-01T14:00:00+00:00");
    let body = server.page(&format!("/invocations/{id}")).await;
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
    let record = server.json(&format!("/invocations/{id}/api")).await;
    assert!(record["waiting"].is_null());
    assert_eq!(record["retries"], 1);
    let body = server.page(&format!("/invocations/{id}")).await;
    assert!(!body.contains("Sleeping until"));

    server.finish().await;
}

// ===========================================================================
// Runs that wait for other runs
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

    let record = server.json(&format!("/invocations/{parent}/api")).await;
    let mut expected: Vec<String> = waited[..3].iter().map(ToString::to_string).collect();
    expected.sort();
    assert_eq!(
        record["waits_for"],
        serde_json::json!({ "runs": expected, "complete": true })
    );
    let report = server
        .json(&format!("/invocations/{parent}/investigation"))
        .await;
    assert_eq!(report["waits_for"], record["waits_for"]);

    let body = server.page(&format!("/invocations/{parent}")).await;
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

    let child = server
        .json(&format!("/invocations/{}/api", waited[0]))
        .await;
    assert!(child["waits_for"].is_null());

    server.finish().await;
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

    let page = server.page(&format!("/invocations/{}", runs[0])).await;
    assert!(page.contains("not started, waits for 1 other run too"));
    assert!(!page.contains("Started after"));
    let steps = server
        .json(&format!("/invocations/{}/investigation", runs[1]))
        .await["steps"]
        .clone();
    assert_eq!(steps["next"][0]["invocation_id"], first.as_str());
    assert!(steps["next"][0]["status"].is_null());

    let url = format!("/invocations/{first}");
    let page = server.page(&url).await;
    assert!(page.contains("Starts after") && page.contains("Not started</span"));
    assert!(page.contains("process_order") && !page.contains("/rerun"));
    let step = server.json(&format!("{url}/investigation")).await;
    assert_eq!(step["invocation"]["status"], "Pending");
    assert_eq!(step["steps"]["before"][1], runs[1].as_str());

    finish(&runs[1]).await;
    let page = server.page(&url).await;
    assert!(page.contains("Started after"));
    for run in &runs {
        assert!(page.contains(&format!("href=\"/invocations/{run}\"")));
    }
    assert!(page.contains("not started</span>"), "the second step");
    let page = server.page(&format!("/invocations/{}", runs[0])).await;
    assert!(
        page.contains(&format!("href=\"/invocations/{first}\"")),
        "started"
    );

    server.finish().await;
}

/// The table shows a lent slot below the runner at its top, whether it hangs from it
/// directly or from one of its workers. Programs get the parent of each.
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

    let report = server.json("/api/runners").await;
    let rows = report["runners"].as_array().unwrap();
    let ids: Vec<&str> = rows
        .iter()
        .map(|row| row["runner_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["lent-1", "lent-2", "lent-3", "runner-1", "worker-1"]);
    assert!(server.page("/runners").await.contains("3 lent"));
    // The page of one runner lists only what hangs from it directly.
    assert!(server.page("/runners/runner-1").await.contains("1 lent"));

    server.finish().await;
}
