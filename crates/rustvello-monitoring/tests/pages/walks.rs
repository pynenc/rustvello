//! Lists of events, turns, workflows and workers that go on over several pages.
//! `lists.rs` has those of runs.

use chrono::{Duration, Utc};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::WorkflowIdentity;
use rustvello_proto::trigger::EventRecord;

use crate::common::{create_test_app, next_page, seed_invocations, start_test_server};

/// Five events, turns of the atomic service and workflows: each is on one page of its
/// list, and on only one.
#[tokio::test]
async fn a_walk_over_the_pages_finds_every_line_once() {
    let setup = create_test_app("test-walks");
    let began = Utc::now() - Duration::hours(1);
    for number in 0..5 {
        let at = began + Duration::minutes(number);
        let run = InvocationId::from(format!("run-{number}"));
        let event = EventRecord {
            event_id: format!("event-{number}"),
            event_code: "order_paid".to_owned(),
            payload: serde_json::json!({ "order": number }),
            timestamp: at,
            matched_condition_ids: Vec::new(),
            valid_condition_ids: Vec::new(),
            triggered_invocation_ids: vec![run.clone()],
            emitted_by_invocation_id: None,
            emitted_by_task_id: None,
            emitted_by_runner_id: None,
        };
        setup.trigger_store.store_event(&event).await.unwrap();
        let runner = RunnerId::from(format!("worker-{number}"));
        let end = at + Duration::seconds(1);
        let turn = setup
            .orchestrator
            .record_atomic_service_execution(&runner, at, end);
        turn.await.unwrap();
        let task = TaskId::new("test", format!("flow_{number}"));
        let workflow = WorkflowIdentity::root(run, task);
        let stored = setup.state_backend.store_workflow_run(&workflow);
        stored.await.unwrap();
    }
    let server = start_test_server(setup).await;

    for (first, line) in [
        ("/events?limit=2", "<tr data-href=\"/events/event-"),
        ("/atomic-service?limit=2", "\"><a href=\"/runners/worker-"),
        (
            "/workflows?limit=2",
            "<tr data-href=\"/workflows/rust::test.flow_",
        ),
    ] {
        let mut pages: Vec<Vec<usize>> = Vec::new();
        let mut address = Some(first.to_owned());
        while let Some(path) = address.take() {
            assert!(pages.len() < 5, "{first} has no end");
            let body = server.page(&path).await;
            let has = |number: &usize| body.contains(&format!("{line}{number}\""));
            pages.push((0..5).filter(has).collect());
            address = next_page(&body);
        }
        let sizes: Vec<usize> = pages.iter().map(Vec::len).collect();
        assert_eq!(sizes, [2, 2, 1], "{first}: {pages:?}");
        let mut found = pages.concat();
        found.sort_unstable();
        assert_eq!(found, [0, 1, 2, 3, 4], "{first}");
    }

    // An address of another list, or of an old version.
    for path in ["/events?after=2", "/atomic-service?after=page"] {
        let (status, body) = server.get(path).await;
        assert_eq!(status, 400, "{path}: {body}");
    }

    server.finish().await;
}

/// For a program, `next` of one answer is `after` of the question for the next one.
#[tokio::test]
async fn a_program_goes_on_from_next() {
    let setup = create_test_app("test-walks-api");
    let mut runs = seed_invocations(&setup.app, 5).await.expect("five runs");
    runs.sort_unstable();
    let mut workers: Vec<String> = (0..5).map(|number| format!("worker-{number}")).collect();
    // The order in which they came is not the order of the list.
    for worker in workers.iter().rev() {
        let id = RunnerId::from(worker.as_str());
        let sign = setup.orchestrator.register_heartbeat(&id, true);
        sign.await.unwrap();
    }
    workers.sort_unstable();
    let server = start_test_server(setup).await;

    for (path, list, id, all) in [
        ("/api/invocations", "invocations", "invocation_id", runs),
        ("/api/runners", "runners", "runner_id", workers),
    ] {
        let mut found: Vec<String> = Vec::new();
        let mut after = String::new();
        loop {
            let address = format!("{path}?limit=2&after={after}");
            let page = server.json(&address).await;
            let lines = page[list].as_array().expect("a list");
            assert!((1..=2).contains(&lines.len()), "{address}: {page}");
            found.extend(
                lines
                    .iter()
                    .map(|line| line[id].as_str().unwrap().to_owned()),
            );
            assert!(found.len() <= 5, "{path} has no end");
            let Some(next) = page["next"].as_str() else {
                break;
            };
            after = next.to_owned();
        }
        found.sort_unstable();
        assert_eq!(found, all, "{path}");
    }

    let (status, body) = server.get("/api/invocations?after=page").await;
    assert_eq!(status, 400, "{body}");
    let answer: serde_json::Value = serde_json::from_str(&body).expect("JSON");
    assert!(answer["error"].is_string(), "{body}");

    server.finish().await;
}
