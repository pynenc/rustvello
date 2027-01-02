//! What a page may read: at most so many calls to the stores, and so many rows.
//!
//! Every address is asked with 2,000 of everything, and with 4,000. It must read the
//! same from both: a page that reads a whole list fails here, however fast the memory
//! store is. A route without a line in [`BUDGETS`] or [`NOT_COUNTED`] fails too.
//!
//! When a page needs more on purpose, change its line. The failure says what was read.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use chrono::{DateTime, Duration, SecondsFormat, Utc};
use futures_util::{stream, StreamExt};
use regex::Regex;
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_core::publication::PublicationRoute;
use rustvello_core::rate::{RateKey, RateRequest};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_monitoring::state::AppState;
use rustvello_monitoring::AppInstance;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinStep};
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};
use rustvello_proto::trigger::{
    ConditionId, EventRecord, TriggerDefinitionId, TriggerLogic, TriggerRunId,
    TriggerRunParticipant, TriggerRunRecord,
};

use crate::common::counted::{counted, Reads};
use crate::common::store::{bad_quarter, WithStory};
use crate::common::{create_test_app, TestAppSetup};

/// Most calls and most rows of a page that reads the shared window of a time range: its
/// 5,000 newest entries, the open runs, and the records and workers of all of them.
const WINDOW: (usize, usize) = (40, 16_000);
/// Of a page with one list, or of one thing.
const LIST: (usize, usize) = (20, 1_000);
/// Of a page that asks each store for a few numbers.
const NUMBERS: (usize, usize) = (15, 100);

/// Route, an address of it, and its most calls and rows. `long` is a run with everything
/// ([`app_with`]), `run-900000` the newest of its children. `{…}` is filled in by
/// [`address_of`].
const BUDGETS: &[(&str, &str, (usize, usize))] = &[
    ("/", "/", WINDOW),
    ("/health", "/health", NUMBERS),
    ("/metrics", "/metrics", NUMBERS),
    ("/api/capabilities", "/api/capabilities", NUMBERS),
    ("/api/config", "/api/config", NUMBERS),
    ("/api/health", "/api/health", NUMBERS),
    ("/api/invocations", "/api/invocations", LIST),
    ("/api/queues", "/api/queues", NUMBERS),
    ("/api/rate-limits", "/api/rate-limits", LIST),
    (
        "/api/rate-limits/key",
        "/api/rate-limits/key?{limit}",
        NUMBERS,
    ),
    ("/api/runners", "/api/runners", LIST),
    ("/api/store/story", "/api/store/story", NUMBERS),
    ("/atomic-service", "/atomic-service", LIST),
    (
        "/atomic-service/execution",
        "/atomic-service/execution?runner_id=host&{turn}",
        LIST,
    ),
    ("/broker", "/broker", WINDOW),
    ("/broker/queue", "/broker/queue", WINDOW),
    ("/broker/refresh", "/broker/refresh", WINDOW),
    ("/calls", "/calls?call_id_key={call}", LIST),
    ("/calls/{call_id_key}", "/calls/{call}", LIST),
    ("/events", "/events?triggered=all", LIST),
    ("/events/{event_id}", "/events/event-900000", LIST),
    ("/events/{event_id}/api", "/events/event-900000/api", LIST),
    (
        "/events/{event_id}/panel",
        "/events/event-900000/panel",
        LIST,
    ),
    (
        "/events/{event_id}/trace",
        "/events/event-900000/trace",
        LIST,
    ),
    (
        "/events/{event_id}/trigger-runs",
        "/events/event-900000/trigger-runs",
        LIST,
    ),
    ("/invocations", "/invocations", WINDOW),
    // 200 of its children on one page, with the history of each.
    ("/invocations", "/invocations?parent=long", (15, 2_000)),
    ("/invocations/timeline", "/invocations/timeline", WINDOW),
    // One run, and the events and trigger runs of its time: at most 500 of each.
    (
        "/invocations/timeline",
        "/invocations/timeline?inv_ids=long",
        (15, 2_000),
    ),
    // Its waits ask 20 children for 50 waiters each, its steps are 50 joins.
    ("/invocations/{inv_id}", "/invocations/long", (110, 3_500)),
    (
        "/invocations/{inv_id}",
        "/invocations/run-900000",
        (40, 1_000),
    ),
    (
        "/invocations/{inv_id}/api",
        "/invocations/long/api",
        (90, 2_000),
    ),
    // At most 20 runs, each asked for its children.
    (
        "/invocations/{inv_id}/family-tree",
        "/invocations/long/family-tree",
        (30, 100),
    ),
    (
        "/invocations/{inv_id}/family-tree",
        "/invocations/run-900000/family-tree",
        (30, 100),
    ),
    (
        "/invocations/{inv_id}/history",
        "/invocations/long/history",
        LIST,
    ),
    (
        "/invocations/{inv_id}/investigation",
        "/invocations/long/investigation",
        (100, 2_500),
    ),
    (
        "/invocations/{inv_id}/panel",
        "/invocations/long/panel",
        (100, 2_500),
    ),
    ("/log-explorer", "/log-explorer?log=invocation:long", LIST),
    ("/orchestrator", "/orchestrator", LIST),
    ("/payloads", "/payloads", NUMBERS),
    ("/rate-limits", "/rate-limits", LIST),
    ("/rate-limits/key", "/rate-limits/key?{limit}", LIST),
    (
        "/rate-limits/key/refresh",
        "/rate-limits/key/refresh?{limit}",
        LIST,
    ),
    ("/rate-limits/refresh", "/rate-limits/refresh", LIST),
    // The window, and up to 1,000 slots with their contexts.
    ("/runners", "/runners", (50, 19_000)),
    // The attempts of a worker are those of 32 of its slots.
    ("/runners/{runner_id}", "/runners/host", (50, 3_500)),
    ("/runners/{runner_id}", "/runners/slot-busy", LIST),
    ("/settings", "/settings", NUMBERS),
    ("/state-backend", "/state-backend", NUMBERS),
    ("/store", "/store", LIST),
    // It leads to the page of the store.
    (
        "/store/keepers/{name}",
        "/store/keepers/keeper-1.example.org:7717",
        LIST,
    ),
    // At most 1,000 workers and their contexts, to find those on the machine of the keeper.
    (
        "/store/keepers/{name}/panel",
        "/store/keepers/keeper-1.example.org:7717/panel",
        (15, 2_500),
    ),
    ("/tasks", "/tasks", WINDOW),
    (
        "/tasks/{task_id}",
        "/tasks/rust::test.process_order",
        WINDOW,
    ),
    ("/trigger-runs/{run_id}", "/trigger-runs/fire-900000", LIST),
    ("/workflows", "/workflows", LIST),
    (
        "/workflows/children/{invocation_id}",
        "/workflows/children/long",
        LIST,
    ),
    ("/workflows/runs", "/workflows/runs", LIST),
    // One count for each of the 25 runs on the page.
    (
        "/workflows/{workflow_type}",
        "/workflows/rust::test.process_order",
        (50, 1_000),
    ),
    // A compared run: the last states of its newest 1,000 runs.
    (
        "/workflows/{workflow_type}",
        "/workflows/rust::test.process_order?histogram_workflow=long",
        (50, 8_000),
    ),
    // It leads to the page of the workflow with this run compared.
    (
        "/workflows/{workflow_type}/{workflow_id}",
        "/workflows/rust::test.process_order/long",
        (50, 8_000),
    ),
];

/// Routes that this test does not ask, and why.
const NOT_COUNTED: &[(&str, &str)] = &[
    ("/broker/purge", "it deletes"),
    ("/invocations/{inv_id}/rerun", "it starts a run again"),
    ("/payloads/purge", "it deletes"),
    ("/payloads/sweep", "it deletes"),
    (
        "/payloads/{digest}",
        "one value of the payload store, which is not counted",
    ),
    ("/state-backend/purge", "it deletes"),
    (
        "/log-explorer/analyze",
        "as /log-explorer, with the lines in the body",
    ),
    ("/static/{*path}", "a file in the program"),
    (
        "/switch-app/{app_id}",
        "it sets a cookie and leads to the home page",
    ),
];

/// Every run has one of these lives. Two of three did not end.
const LIVES: [&[InvocationStatus]; 3] = [
    &[
        InvocationStatus::Registered,
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Retry,
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Success,
    ],
    &[
        InvocationStatus::Registered,
        InvocationStatus::Pending,
        InvocationStatus::Running,
    ],
    &[InvocationStatus::Registered],
];

fn entry(
    id: &InvocationId,
    status: InvocationStatus,
    runner: Option<&str>,
    at: DateTime<Utc>,
) -> InvocationHistory {
    let mut record = InvocationStatusRecord::new(status, runner.map(RunnerId::from));
    record.timestamp = at;
    InvocationHistory::new(id.clone(), record, None)
}

fn call() -> CallDTO {
    CallDTO::new(
        TaskId::new("test", "process_order"),
        SerializedArguments::new(),
    )
}

/// An app with `count` of everything, all of it in the last 15 minutes: runs of one call,
/// slots of one worker, turns of the atomic service, events, trigger runs, workflow
/// runs, and runs in one queue, one line of a rate limit and one of a concurrency limit.
///
/// The run `long` has a history with `count` states, `count` children that are also its
/// workflow and that it waits for, and `count` steps after it.
///
/// The newest thing has the largest id, 900,000. So the newest ones are the same in an
/// app with twice as much.
async fn app_with(count: usize) -> AppInstance {
    let TestAppSetup {
        config,
        broker,
        orchestrator,
        state_backend: state,
        trigger_store: triggers,
        payloads,
        task_ids,
        ..
    } = create_test_app("test-bounds");
    let now = Utc::now();
    let call = call();
    let task = call.task_id.clone();
    let long = InvocationId::from("long");
    let workflow = WorkflowIdentity::root(long.clone(), task.clone());

    let start = now - Duration::seconds(850);
    let mut run = InvocationDTO::new(long.clone(), task.clone(), call.call_id.clone());
    run.created_at = start;
    run.workflow = Some(workflow.clone());
    state.upsert_invocation(&run, &call).await.unwrap();
    state.store_workflow_run(&workflow).await.unwrap();
    let submitted = orchestrator.register_invocation_with_id(&long, &call, None);
    submitted.await.unwrap();
    let busy = RunnerId::from("slot-busy");
    for status in [InvocationStatus::Pending, InvocationStatus::Running] {
        let change = orchestrator.set_invocation_status(&long, status, Some(&busy));
        change.await.unwrap();
    }
    for number in 0..count {
        let (status, runner) = match number {
            0 => (InvocationStatus::Registered, None),
            _ if number % 2 == 0 => (InvocationStatus::Retry, Some("slot-busy")),
            _ => (InvocationStatus::Running, Some("slot-busy")),
        };
        let at = start + Duration::milliseconds(10 * number as i64);
        let entry = entry(&long, status, runner, at);
        state.add_history(&entry).await.unwrap();
    }

    let worker = StoredRunnerContext::current("host", "TokioRunner");
    state.store_runner_context(&worker).await.unwrap();
    let slot = |id: &str| StoredRunnerContext {
        runner_id: id.to_owned(),
        parent_runner_id: Some("host".to_owned()),
        parent_runner_cls: Some("TokioRunner".to_owned()),
        ..worker.clone()
    };
    state
        .store_runner_context(&slot("slot-busy"))
        .await
        .unwrap();
    for id in ["host", "slot-busy"] {
        let sign = RunnerId::from(id);
        orchestrator.register_heartbeat(&sign, true).await.unwrap();
    }

    let limits = orchestrator.rate_limits().unwrap();
    let limited = RateRequest::new(
        RateKey::new(task.clone(), "k1"),
        "k1".to_owned(),
        RatePolicy::new("10/d".parse().unwrap(), Some(3)).unwrap(),
        PublicationRoute {
            queue: "default".to_owned(),
            priority: 0.0,
        },
    );
    let step = JoinStep {
        task_id: task.clone(),
        kwargs: BTreeMap::new(),
        arg_name: "orders".to_owned(),
        queue: "default".to_owned(),
        priority: 0.0,
        workflow_root: false,
        single_result: true,
    };
    let mut ids = Vec::with_capacity(count);
    for number in (0..count).rev() {
        let name = 900_000 - number;
        let id = InvocationId::from(format!("run-{name}"));
        let submitted = now - Duration::milliseconds(100 * (number as i64 + 1));
        // Slots are listed by their id: the newest has the smallest.
        let own_slot = format!("slot-{number:06}");
        let runner = if number % 2 == 0 {
            "slot-busy"
        } else {
            own_slot.as_str()
        };

        let mut run = InvocationDTO::new(id.clone(), task.clone(), call.call_id.clone());
        run.created_at = submitted;
        run.parent_invocation_id = Some(long.clone());
        run.workflow = Some(workflow.clone());
        state.upsert_invocation(&run, &call).await.unwrap();
        let registered = orchestrator.register_invocation_with_id(&id, &call, None);
        registered.await.unwrap();
        for (step, status) in LIVES[number % 3].iter().enumerate() {
            let runner = (step > 0).then_some(runner);
            if let Some(runner) = runner.map(RunnerId::from) {
                let change = orchestrator.set_invocation_status(&id, *status, Some(&runner));
                change.await.unwrap();
            }
            let at = submitted + Duration::milliseconds(5 * step as i64);
            let entry = entry(&id, *status, runner, at);
            state.add_history(&entry).await.unwrap();
        }

        state.store_runner_context(&slot(&own_slot)).await.unwrap();
        let sign = RunnerId::from(own_slot.as_str());
        orchestrator.register_heartbeat(&sign, true).await.unwrap();
        let end = submitted + Duration::milliseconds(20);
        let turn = orchestrator.record_atomic_service_execution(&sign, submitted, end);
        turn.await.unwrap();

        let queued = broker.route_invocation_with_options(&id, Some(&task), "default", 0.0);
        queued.await.unwrap();
        let parked = ParkedInvocation::new(id.clone(), task.clone(), None, 1, "default", 0.0);
        orchestrator.park_invocation(&parked).await.unwrap();
        limits.join_line(&id, &limited).await.unwrap();

        let flow = InvocationId::from(format!("flow-{name}"));
        let flow = WorkflowIdentity::root(flow, task.clone());
        state.store_workflow_run(&flow).await.unwrap();
        let join = JoinRecord::new(
            JoinId::from_string(format!("join-{name}")),
            vec![long.clone()],
            step.clone(),
            JoinFailurePolicy::Fail,
            Vec::new(),
        );
        state.create_join(&join).await.unwrap();

        let event = event(name, submitted, &id);
        triggers.store_event(&event).await.unwrap();
        let fire = fire(name, submitted, &id, &task);
        triggers.store_trigger_run(&fire).await.unwrap();
        ids.push(id);
    }
    // It waits for all of them, and they wait for the newest one that waits itself.
    orchestrator
        .set_waiting_for_many(&long, &ids)
        .await
        .unwrap();
    let asked = InvocationId::from("run-899998");
    for id in ids.iter().filter(|id| **id != asked) {
        orchestrator.set_waiting_for(id, &asked).await.unwrap();
    }

    AppInstance {
        app_id: config.app_id.clone(),
        config,
        broker,
        orchestrator,
        state_backend: Arc::new(WithStory {
            inner: state,
            story: bad_quarter(now),
            keepers: None,
            away: false,
        }),
        trigger_store: Some(triggers),
        payloads,
        task_ids,
        task_configs: HashMap::from([(task, TaskConfig::default())]),
    }
}

fn event(name: usize, at: DateTime<Utc>, started: &InvocationId) -> EventRecord {
    EventRecord {
        event_id: format!("event-{name}"),
        event_code: "order_paid".to_owned(),
        payload: serde_json::json!({ "order": name }),
        timestamp: at,
        matched_condition_ids: vec![ConditionId::from("paid")],
        valid_condition_ids: Vec::new(),
        triggered_invocation_ids: vec![started.clone()],
        emitted_by_invocation_id: Some(InvocationId::from("long")),
        emitted_by_task_id: None,
        emitted_by_runner_id: None,
    }
}

/// All of them come from one event.
fn fire(name: usize, at: DateTime<Utc>, started: &InvocationId, task: &TaskId) -> TriggerRunRecord {
    TriggerRunRecord {
        trigger_run_id: TriggerRunId::from(format!("fire-{name}")),
        trigger_id: TriggerDefinitionId::from("on-paid"),
        task_id: task.clone(),
        logic: TriggerLogic::Or,
        arguments: serde_json::json!({}),
        participants: vec![TriggerRunParticipant {
            context_type: "event".to_owned(),
            condition_id: ConditionId::from("paid"),
            valid_condition_id: format!("valid-{name}"),
            event_id: Some("event-900000".to_owned()),
            source_invocation_id: Some(InvocationId::from("long")),
            context_summary: "order_paid".to_owned(),
        }],
        claimed_at: at,
        executed_at: Some(at),
        planned_invocation_id: None,
        triggered_invocation_id: Some(started.clone()),
        atomic_service_run_id: None,
        atomic_service_runner_id: None,
        skipped_reason: None,
    }
}

fn address_of(line: &str) -> String {
    let query = |pairs: &[(&str, String)]| {
        url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish()
    };
    let written = |at: DateTime<Utc>| at.to_rfc3339_opts(SecondsFormat::Millis, true);
    let now = Utc::now();
    let call = call();
    line.replace("{call}", &call.call_id.to_string())
        .replace(
            "{limit}",
            &query(&[
                ("task_id", call.task_id.to_string()),
                ("key", "k1".to_owned()),
            ]),
        )
        .replace(
            "{turn}",
            &query(&[
                ("start", written(now - Duration::minutes(15))),
                ("end", written(now)),
            ]),
        )
}

/// Status, body, and what was read. Each time a new monitor answers: it knows nothing
/// from the page before.
async fn ask(client: &reqwest::Client, app: &AppInstance, address: &str) -> (u16, String, Reads) {
    let (app, counter) = counted(app);
    let id = app.app_id.clone();
    let state = AppState::new(HashMap::from([(id.clone(), app)]), &id).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}{address}", listener.local_addr().unwrap());
    let router = rustvello_monitoring::server::build_router(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let answer = client.get(url).send().await.unwrap();
    let status = answer.status().as_u16();
    let body = answer.text().await.unwrap();
    server.abort();
    (status, body, counter.take())
}

/// What is wrong with a line, or `None`.
async fn check(
    client: &reqwest::Client,
    apps: &[AppInstance; 2],
    line: &str,
    budget: (usize, usize),
) -> Option<String> {
    let address = address_of(line);
    let (few, many) = tokio::join!(
        ask(client, &apps[0], &address),
        ask(client, &apps[1], &address)
    );
    for (status, body, _) in [&few, &many] {
        if *status != 200 {
            return Some(format!("{address} answers {status}: {body}"));
        }
    }
    let cost = |reads: &Reads| (reads.calls(), reads.rows());
    let told = |reads: &Reads| {
        let (calls, rows) = cost(reads);
        format!("{calls} calls, {rows} rows: {reads}")
    };
    let (few, many) = (few.2, many.2);
    if cost(&few) != cost(&many) {
        return Some(format!(
            "{address} reads more, or less, when there is more.\n  2,000 of everything: {}\n  \
             4,000 of everything: {}",
            told(&few),
            told(&many)
        ));
    }
    let (calls, rows) = cost(&many);
    (calls > budget.0 || rows > budget.1).then(|| {
        format!(
            "{address} may make {} calls for {} rows. It made {}",
            budget.0,
            budget.1,
            told(&many)
        )
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_reads_the_same_with_twice_as_much() {
    let (few, many) = tokio::join!(tokio::spawn(app_with(2_000)), tokio::spawn(app_with(4_000)));
    let apps = [few.unwrap(), many.unwrap()];
    let client = reqwest::Client::new();
    let problems: Vec<String> = stream::iter(BUDGETS)
        .map(|(_, line, budget)| check(&client, &apps, line, *budget))
        .buffered(4)
        .filter_map(std::future::ready)
        .collect()
        .await;
    assert!(
        problems.is_empty(),
        "{} addresses are not within their line in BUDGETS:\n\n{}",
        problems.len(),
        problems.join("\n\n")
    );
}

/// The routes of the program, read from its source: axum does not list them.
fn routes() -> BTreeSet<String> {
    let source = |file: &str| {
        let path = format!("{}/src/{file}", env!("CARGO_MANIFEST_DIR"));
        std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"))
    };
    let route = Regex::new(r#"\.route\(\s*"([^"]+)""#).unwrap();
    let prefix = Regex::new(r#"^nest\(\s*"([^"]+)""#).unwrap();
    let router = Regex::new(r"(\w+)::router\(\)").unwrap();

    let mut files = vec![(String::new(), "server.rs".to_owned())];
    // One `.nest(..)` or `.merge(..)` after the other.
    let parts = source("routes/mod.rs");
    for part in parts.split("\n        .").skip(1) {
        let prefix = prefix
            .captures(part)
            .map_or_else(String::new, |found| found[1].to_owned());
        for module in router.captures_iter(part) {
            files.push((prefix.clone(), format!("routes/{}.rs", &module[1])));
        }
    }
    let mut routes = BTreeSet::new();
    for (prefix, file) in files {
        let source = source(&file);
        for found in route.captures_iter(&source) {
            let path = &found[1];
            routes.insert(if path == "/" && !prefix.is_empty() {
                prefix.clone()
            } else {
                format!("{prefix}{path}")
            });
        }
    }
    routes
}

#[test]
fn every_route_has_a_budget() {
    let routes = routes();
    assert!(routes.contains("/invocations/{inv_id}"), "{routes:?}");
    let known: BTreeSet<String> = BUDGETS
        .iter()
        .map(|line| line.0)
        .chain(NOT_COUNTED.iter().map(|line| line.0))
        .map(str::to_owned)
        .collect();
    let without: Vec<&String> = routes.difference(&known).collect();
    assert!(
        without.is_empty(),
        "give these routes a line in BUDGETS, in tests/pages/bounds.rs: {without:?}"
    );
    let gone: Vec<&String> = known.difference(&routes).collect();
    assert!(
        gone.is_empty(),
        "these routes are gone, remove their lines from tests/pages/bounds.rs: {gone:?}"
    );
}
