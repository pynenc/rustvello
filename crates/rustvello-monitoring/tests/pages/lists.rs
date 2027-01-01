//! Lists of runs that go on over several pages, and what a page says when it does not
//! have everything.

use std::collections::BTreeSet;

use chrono::{DateTime, Duration, SecondsFormat, Utc};
use rustvello_core::page::RunCursor;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use crate::common::{
    create_test_app, next_page, start_test_server, submit_with_parent, TestAppSetup, TestServer,
};

fn task() -> TaskId {
    TaskId::new("test", "process_order")
}

/// A new run of the one call of these tests.
async fn submit(setup: &TestAppSetup) -> InvocationId {
    let submitted = setup.app.submit(&task(), SerializedArguments::new()).await;
    submitted.unwrap()
}

/// The ids of the runs in the lines of a page.
fn listed(body: &str) -> BTreeSet<String> {
    let line =
        regex::Regex::new("data-(?:open|href)=\"(?:/invocations/)?([0-9a-f-]{36})\"").unwrap();
    line.captures_iter(body)
        .map(|found| found[1].to_owned())
        .collect()
}

/// From page to page until there is no next one: the runs of each.
async fn walk(server: &TestServer, first: &str) -> Vec<BTreeSet<String>> {
    let mut pages = Vec::new();
    let mut address = Some(first.to_owned());
    while let Some(path) = address.take() {
        assert!(pages.len() < 10, "{first} has no end");
        let body = server.page(&path).await;
        pages.push(listed(&body));
        address = next_page(&body);
    }
    pages
}

/// Every stored run is on one page of these lists, and on only one.
#[tokio::test]
async fn a_walk_over_the_pages_finds_every_run_once() {
    let setup = create_test_app("test-walk");
    let mut seeded = BTreeSet::new();
    for _ in 0..10 {
        seeded.insert(submit(&setup).await.to_string());
    }
    let call = CallDTO::new(task(), SerializedArguments::new()).call_id;
    let server = start_test_server(setup).await;

    let later = RunCursor::new(Utc::now() + Duration::hours(1), InvocationId::from(""));
    for first in [
        format!("/invocations?after={later}&limit=4"),
        format!("/invocations?after={later}&limit=4&state=waiting"),
        format!("/tasks/{}?limit=4", task()),
        format!("/calls?call_id_key={call}&limit=4"),
    ] {
        let pages = walk(&server, &first).await;
        let sizes: Vec<usize> = pages.iter().map(BTreeSet::len).collect();
        assert_eq!(sizes, [4, 4, 2], "{first}");
        let found: BTreeSet<String> = pages.into_iter().flatten().collect();
        assert_eq!(found, seeded, "{first}");
    }
    let body = server.page(&format!("/invocations?after={later}")).await;
    assert!(body.contains("10 stored, whenever they ran"));

    server.finish().await;
}

/// A time range without a run, or with the last page of its runs, leads to the older ones.
#[tokio::test]
async fn a_time_range_leads_to_the_runs_before_it() {
    let setup = create_test_app("test-older");
    let run = submit(&setup).await.to_string();
    let server = start_test_server(setup).await;

    let written = |at: DateTime<Utc>| at.to_rfc3339_opts(SecondsFormat::Millis, true);
    let range = |from: Duration| {
        let start = Utc::now() + from;
        format!(
            "/invocations?time_range=custom&start_date={}&end_date={}",
            written(start),
            written(start + Duration::minutes(1))
        )
    };
    let body = server.page(&range(Duration::minutes(5))).await;
    assert!(
        body.contains(">older runs</a>"),
        "an empty page offers them"
    );
    let link = body.split("href=\"").find(|part| part.contains("after="));
    let link = link.and_then(|part| part.split('"').next()).unwrap();
    let link = link.replace("&#38;", "&").replace("&amp;", "&");
    assert_eq!(listed(&server.page(&link).await), BTreeSet::from([run]));

    let body = server.page(&range(-Duration::hours(1))).await;
    assert!(!body.contains(">older runs</a>"), "there are none");

    server.finish().await;
}

/// `/invocations?parent=` has the children of a run, `?workflow=` all of its workflow, in
/// pages and without a time range.
#[tokio::test]
async fn the_children_of_a_run_are_listed_whenever_they_ran() {
    let setup = create_test_app("test-children");
    let other = submit(&setup).await.to_string();
    let parent = submit(&setup).await;
    let mut children = Vec::new();
    for _ in 0..203 {
        let workflow = WorkflowIdentity::child(parent.clone(), task(), parent.clone(), 1);
        let child = submit_with_parent(
            &setup.orchestrator,
            &setup.state_backend,
            &setup.broker,
            &task(),
            SerializedArguments::new(),
            &parent,
            workflow,
        )
        .await;
        children.push(child.unwrap().to_string());
    }
    let server = start_test_server(setup).await;

    for list in ["parent", "workflow"] {
        let first = format!("/invocations?{list}={parent}&order=new");
        let body = server.page(&first).await;
        assert!(body.contains("This page has 200 of them"), "{list}");
        assert!(!listed(&body).contains(&other), "{list}");
        let pages = walk(&server, &first).await;
        let found: BTreeSet<String> = pages.into_iter().flatten().collect();
        let missing = children.iter().filter(|id| !found.contains(*id)).count();
        assert_eq!((missing, found.contains(&other)), (0, false), "{list}");
    }

    server.finish().await;
}

/// A run that waits since `at` and wrote nothing after it.
async fn store_waiting_run(setup: &TestAppSetup, id: &InvocationId, at: DateTime<Utc>) {
    let call = CallDTO::new(task(), SerializedArguments::new());
    let mut run = InvocationDTO::new(id.clone(), task(), call.call_id.clone());
    run.created_at = at;
    let stored = setup.state_backend.upsert_invocation(&run, &call);
    stored.await.unwrap();
    let mut record = InvocationStatusRecord::new(InvocationStatus::Registered, None);
    record.timestamp = at;
    let entry = InvocationHistory::new(id.clone(), record, None);
    setup.state_backend.add_history(&entry).await.unwrap();
    let registered = setup
        .orchestrator
        .register_invocation_with_id(id, &call, None);
    registered.await.unwrap();
    setup
        .broker
        .route_invocation_with_options(id, Some(&task()), "default", 0.0)
        .await
        .unwrap();
}

/// More runs wait than a page reads: it counts them, and does not call the newest ones
/// the first in line.
#[tokio::test]
async fn a_page_that_cannot_read_all_open_runs_says_so() {
    let setup = create_test_app("test-many-open");
    let long_ago = Utc::now() - Duration::hours(1);
    for number in 0..503 {
        let id = InvocationId::from(format!("run-{number}"));
        store_waiting_run(&setup, &id, long_ago).await;
    }
    let server = start_test_server(setup).await;

    let home = server.page("/").await;
    assert!(home.contains("At least 3 more runs are open now"));
    let queues = server.page("/broker").await;
    let row = queues.split("<tr").find(|row| row.contains("503")).unwrap();
    assert!(!row.contains("/invocations/run-"), "the first is not known");
    assert!(!row.contains("class=\"r q\""), "but how long it waits");

    server.finish().await;
}
