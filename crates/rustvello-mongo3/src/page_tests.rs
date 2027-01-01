//! What a list, a claim or a limit costs, and what becomes of the documents of an older
//! version. What they answer is tested for every backend by `rustvello-test-suite`.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use mongodb::bson::{doc, Bson, Document, Regex};
use rustvello_core::broker::{Broker, DEFAULT_QUEUE};
use rustvello_core::join::StateBackendJoin;
use rustvello_core::orchestrator::{
    OrchestratorBlocking, OrchestratorConcurrency, OrchestratorQuery, OrchestratorRecovery,
    OrchestratorStatus, ParkedInvocation,
};
use rustvello_core::page::{
    ActiveRunnerFilter, Count, EventCursor, EventFilter, HistoryCursor, Order, Page, PageSize,
    RunCursor, RunFilter, RunnerFilter, RunsOf, SinceCursor, TimeRange, TriggerRunCursor,
    TriggerRunFilter, WorkflowRunCursor, MAX_BATCH_IDS,
};
use rustvello_core::state_backend::{StateBackendCore, StateBackendQuery, StateBackendRunner};
use rustvello_core::trigger::TriggerStore;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinStep};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus, InvocationStatusRecord};
use rustvello_proto::trigger::{
    ConditionContext, ConditionId, EventContext, EventRecord, TriggerRunId, ValidCondition,
};
use rustvello_test_suite::whole::WholeControl;

use crate::broker::{Mongo3Broker, QUEUE_COL};
use crate::connection::{testing, MongoPool};
use crate::indexes;
use crate::join::JOIN_COL;
use crate::orchestrator::{Mongo3Orchestrator, ARGUMENTS, HEARTBEAT_COL, STATUS_COL};
use crate::page::{date, Lines, OLDEST};
use crate::state_backend::{Mongo3StateBackend, HISTORY_COL, INV_COL, RUNNER_CTX_COL, WF_RUNS_COL};
use crate::trigger::{Mongo3TriggerStore, EVENT_RECORD_COL, TRIGGER_RUN_RECORD_COL, VALID_COL};

const HOUR: Duration = Duration::from_secs(3600);

/// So many that it shows when all of them are read.
const MANY: u64 = 200;

/// Most keys and documents that the server may read for a few calls, whatever there is.
const FEW: i64 = 40;

struct App {
    _guard: testing::Guard,
    pool: Arc<MongoPool>,
    broker: Mongo3Broker,
    control: Mongo3Orchestrator,
    state: Mongo3StateBackend,
    triggers: Mongo3TriggerStore,
}

impl App {
    async fn new() -> Self {
        let (guard, pool) = testing::pool().await;
        Self {
            _guard: guard,
            broker: Mongo3Broker::new(Arc::clone(&pool)),
            control: Mongo3Orchestrator::new(Arc::clone(&pool)),
            state: Mongo3StateBackend::new(Arc::clone(&pool)),
            triggers: Mongo3TriggerStore::new(Arc::clone(&pool)),
            pool,
        }
    }

    async fn collection(&self, name: &str) -> mongodb::Collection<Document> {
        self.pool.db().await.unwrap().collection(name)
    }

    /// Change every document of a collection.
    async fn change_all(&self, name: &str, change: Document) {
        let collection = self.collection(name).await;
        collection.update_many(doc! {}, change, None).await.unwrap();
    }

    /// As an older version writes the documents: without these fields.
    async fn without(&self, name: &str, fields: &[&str]) {
        let fields = fields
            .iter()
            .map(|field| ((*field).to_owned(), Bson::from("")));
        let fields: Document = fields.collect();
        self.change_all(name, doc! { "$unset": fields }).await;
    }

    async fn insert(&self, name: &str, documents: impl IntoIterator<Item = Document>) {
        let documents: Vec<Document> = documents.into_iter().collect();
        let collection = self.collection(name).await;
        collection.insert_many(documents, None).await.unwrap();
    }

    /// The ids of all documents of a collection, sorted.
    async fn ids(&self, collection: &'static str) -> Vec<String> {
        let all = Lines {
            collection,
            index: indexes::by_id(),
            sort: indexes::by_id(),
            fields: indexes::by_id(),
            most: usize::MAX,
            ..Lines::default()
        };
        let all = all.read(&self.pool).await.unwrap();
        let ids = all.iter().map(|document| document.get_str("_id").unwrap());
        ids.map(ToOwned::to_owned).collect()
    }

    /// What the server did for `ask`, as its profiler describes it.
    async fn statements(&self, ask: impl AsyncFnOnce()) -> Vec<Document> {
        let db = self.pool.db().await.unwrap();
        db.run_command(doc! { "profile": 2 }, None).await.unwrap();
        ask().await;
        db.run_command(doc! { "profile": 0 }, None).await.unwrap();
        let log = db.collection::<Document>("system.profile");
        // Before version 4.0.7 `$not` takes a pattern only in this form.
        let other = Bson::RegularExpression(Regex {
            pattern: r"\.(\$cmd|system\.profile)$".to_owned(),
            options: String::new(),
        });
        let statements = log
            .find(doc! { "ns": { "$not": other } }, None)
            .await
            .unwrap();
        let statements = statements.try_collect().await.unwrap();
        log.drop(None).await.unwrap();
        statements
    }

    /// How many index keys and documents the server read for `ask`.
    async fn read_for(&self, ask: impl AsyncFnOnce()) -> i64 {
        let statements = self.statements(ask).await;
        let number = |statement: &Document, field: &str| match statement.get(field) {
            Some(Bson::Int32(number)) => Some(i64::from(*number)),
            Some(Bson::Int64(number)) => Some(*number),
            _ => None,
        };
        let read: Vec<i64> = statements
            .iter()
            .filter_map(|statement| {
                let keys = number(statement, "keysExamined")?;
                Some(keys + number(statement, "docsExamined").unwrap_or(0))
            })
            .collect();
        assert!(!read.is_empty(), "the profiler tells nothing");
        read.iter().sum()
    }

    /// One thing of each kind, all named `id`, that happened at `at`: a run which starts
    /// a workflow, a child of the run `parent`, an attempt of `parent`, an event and a
    /// valid condition.
    async fn write(&self, id: &str, at: DateTime<Utc>) {
        let run = InvocationId::from_string(id);
        let call = CallDTO::new(task(), SerializedArguments::new());
        let registered = self.control.register_invocation_with_id(&run, &call, None);
        registered.await.unwrap();

        let workflow = WorkflowIdentity {
            workflow_id: run.clone(),
            workflow_type: task(),
            parent_id: None,
            depth: 0,
        };
        self.state.store_workflow_run(&workflow).await.unwrap();
        let mut invocation = InvocationDTO::new(run, task(), call.call_id.clone());
        invocation.parent_invocation_id = Some(parent());
        invocation.workflow = Some(workflow);
        self.state
            .upsert_invocation(&invocation, &call)
            .await
            .unwrap();

        let record = InvocationStatusRecord::new(InvocationStatus::Running, Some(worker()));
        let entry = InvocationHistory::new(parent(), record, Some(id.to_owned()));
        self.state.add_history(&entry).await.unwrap();

        let event = EventRecord {
            event_id: id.to_owned(),
            event_code: "paid".to_owned(),
            payload: serde_json::json!({}),
            timestamp: at,
            matched_condition_ids: vec![ConditionId::from(id)],
            valid_condition_ids: Vec::new(),
            triggered_invocation_ids: Vec::new(),
            emitted_by_invocation_id: Some(parent()),
            emitted_by_task_id: None,
            emitted_by_runner_id: None,
        };
        self.triggers.store_event(&event).await.unwrap();
        let context = ConditionContext::Event(EventContext {
            event_id: event.event_id,
            event_code: event.event_code,
            payload: event.payload,
        });
        let valid = ValidCondition::new(ConditionId::from(id), context);
        self.triggers.record_valid_condition(&valid).await.unwrap();
    }
}

fn task() -> TaskId {
    TaskId::new("shop", "pay")
}

fn parent() -> InvocationId {
    InvocationId::from_string("parent")
}

fn worker() -> RunnerId {
    RunnerId::from_string("worker")
}

/// Every line of a list, read in pages of one line.
async fn all<T, C>(next: impl AsyncFn(Option<C>, PageSize) -> Page<T, C>) -> Vec<T> {
    let mut lines = Vec::new();
    let mut after = None;
    while lines.len() < 100 {
        let page = next(after, PageSize::new(1)).await;
        lines.extend(page.items);
        after = page.next;
        if after.is_none() {
            return lines;
        }
    }
    panic!("the list does not end");
}

/// Every list, its first page and a later one.
async fn ask_for_pages(app: &App) {
    let App {
        control,
        state,
        triggers,
        ..
    } = app;
    let now = Utc::now();
    let (id, task, worker) = (parent(), task(), worker());
    let call = CallDTO::new(task.clone(), SerializedArguments::new());
    let size = PageSize::new(10);
    let statuses = [InvocationStatus::Pending, InvocationStatus::Running];

    let run = RunCursor::new(now, id.clone());
    let since = SinceCursor::new(now, id.clone());
    let entry = HistoryCursor::new(now, "5f0000000000000000000000".to_owned());
    let workflow = WorkflowRunCursor::new(now, id.clone());
    let event = EventCursor::new(now, "event".to_owned());
    let trigger_run = TriggerRunCursor::new(now, TriggerRunId::from("run"));
    let condition = ConditionId::from("condition");
    let parked = (task.clone(), String::new());
    for later in [false, true] {
        let after = later.then_some(&run);
        for filter in [
            RunFilter::default(),
            RunFilter::default().with_statuses(&statuses),
            RunFilter::of_task(task.clone()),
            RunFilter::of_task(task.clone()).with_statuses(&statuses),
            RunFilter::of_call(call.call_id.clone()),
            RunFilter::of_call(call.call_id.clone()).with_statuses(&statuses),
        ] {
            control.list_runs(&filter, after, size).await.unwrap();
        }
        for of in [RunsOf::Parent(id.clone()), RunsOf::Workflow(id.clone())] {
            state.list_related(&of, after, size).await.unwrap();
        }
        let after = later.then_some(&since);
        for status in statuses {
            control.stale_runs(status, HOUR, after, size).await.unwrap();
        }
        control.list_parked(&task, "", after, size).await.unwrap();

        let after = later.then_some(&entry);
        let range = TimeRange::new(now - HOUR, now);
        for order in [Order::NewestFirst, Order::OldestFirst] {
            state.list_history(&id, after, size, order).await.unwrap();
            state.history_page(range, after, size, order).await.unwrap();
        }
        state.list_attempts("worker", after, size).await.unwrap();

        let after = later.then_some(&task);
        state.workflow_types(after, size).await.unwrap();
        let after = later.then_some(&workflow);
        state.list_workflow_runs(&task, after, size).await.unwrap();

        let after = later.then_some(&worker);
        for parent in [None, Some("worker".to_owned())] {
            let id_prefix = Some("w".to_owned());
            let slots = RunnerFilter { parent, id_prefix };
            state
                .list_runner_contexts(&slots, after, size)
                .await
                .unwrap();
        }
        let active = ActiveRunnerFilter {
            seen_within: HOUR,
            can_run_atomic_service: Some(true),
        };
        control
            .list_active_runners(&active, after, size)
            .await
            .unwrap();

        let any = EventFilter::default;
        for filter in [
            any(),
            EventFilter {
                event_code: Some("paid".to_owned()),
                start: Some(now - HOUR),
                ..any()
            },
            EventFilter {
                emitted_by: Some(id.clone()),
                matched: Some(true),
                ..any()
            },
            EventFilter {
                triggered: Some(true),
                ..any()
            },
        ] {
            let after = later.then_some(&event);
            triggers.list_events(&filter, after, size).await.unwrap();
        }
        let any = TriggerRunFilter::default;
        for filter in [
            any(),
            TriggerRunFilter {
                event_id: Some("event".to_owned()),
                end: Some(now),
                ..any()
            },
            TriggerRunFilter {
                source: Some(id.clone()),
                ..any()
            },
            TriggerRunFilter {
                started: Some(id.clone()),
                ..any()
            },
        ] {
            let after = later.then_some(&trigger_run);
            triggers
                .list_trigger_runs(&filter, after, size)
                .await
                .unwrap();
        }
        let after = later.then_some(&trigger_run);
        triggers.pending_trigger_runs(after, size).await.unwrap();
        let after = later.then_some(&condition);
        triggers.satisfied_conditions(after, size).await.unwrap();
        let after = later.then_some("valid");
        triggers
            .valid_conditions(&condition, after, size)
            .await
            .unwrap();
        for of in [None, Some(&task)] {
            let after = later.then_some(&parked);
            control.parked_keys(of, after, size).await.unwrap();
        }
    }
}

/// What a worker or the monitor asks again and again, beside the pages. Not here:
/// `leave` reads the turns, one document per service, and `list_waiters` sorts inside
/// one document.
async fn ask_the_rest(app: &App) {
    let App {
        broker,
        control,
        state,
        triggers,
        ..
    } = app;
    let (id, task, worker) = (parent(), task(), worker());
    let call = CallDTO::new(task.clone(), SerializedArguments::new());
    let ids = [id.clone()];
    let registered = [InvocationStatus::Registered];
    let all = RunFilter::default();
    control.count_runs(&all, 10).await.unwrap();
    control.count_by_status(None, 10).await.unwrap();
    control.count_by_status(Some(&task), 10).await.unwrap();
    let whole_task = SerializedArguments::new();
    let config = limited_to(2);
    for args in [None, Some(&whole_task)] {
        let found = control.find_existing(&task, args, &registered).await;
        found.unwrap();
        let free = control.check_running_concurrency(&task, &config, args);
        assert!(free.await.unwrap());
    }
    control.raise_parked_limit(&task, "", 3, 10).await.unwrap();
    control.parked_among(&ids).await.unwrap();

    for language in TaskLanguage::ALL {
        let next = broker.deliver_for_language_from_queue(language, DEFAULT_QUEUE);
        assert!(next.await.unwrap().is_none());
    }
    for of in [None, Some(&task)] {
        let next = broker.retrieve_invocation_from_queue(DEFAULT_QUEUE, of);
        assert!(next.await.unwrap().is_none());
        broker.count_invocations(of).await.unwrap();
    }

    control.count_active_runners(60).await.unwrap();
    control.get_atomic_service_timeline().await.unwrap();
    control.take_turn("service", &worker, HOUR).await.unwrap();
    let old = "2026-01-02T03:04:05+00:00";
    let heartbeat = doc! { "_id": "gone", "timestamp": old };
    let heartbeats = app.collection(HEARTBEAT_COL).await;
    heartbeats.insert_one(heartbeat, None).await.unwrap();
    assert_eq!(control.forget_runners(HOUR, 10).await.unwrap(), 1);
    control.has_parked(&task).await.unwrap();
    control.has_waiters(&id).await.unwrap();

    state.get_invocations(&ids).await.unwrap();
    state.get_calls(&[call.call_id]).await.unwrap();
    state.get_errors(&ids).await.unwrap();
    state.get_histories(&ids, PageSize::new(10)).await.unwrap();
    state
        .get_runner_contexts(&["worker".to_owned()])
        .await
        .unwrap();
    state.count_attempts("worker", 10).await.unwrap();
    state
        .count_related(&RunsOf::Parent(id.clone()), 10)
        .await
        .unwrap();
    state.count_runs_of_type(&task, 10).await.unwrap();
    state.ready_joins(10).await.unwrap();
    triggers.forget_events(Utc::now(), 10).await.unwrap();
}

fn limited_to(runs: u32) -> TaskConfig {
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Argument;
    config.running_concurrency = Some(runs);
    config
}

/// A list costs the same however long it is: the server walks an index in the order of
/// the list, and neither reads the collection nor sorts it.
#[tokio::test]
#[ignore = "requires Docker"]
async fn every_list_comes_out_of_an_index_in_its_order() {
    let app = App::new().await;
    let statements = app
        .statements(async || {
            ask_for_pages(&app).await;
            ask_the_rest(&app).await;
        })
        .await;
    let (mut indexed, mut wrong) = (0, Vec::new());
    for statement in &statements {
        let plan = statement.get_str("planSummary").unwrap_or_default();
        let sorts = statement.get_bool("hasSortStage").unwrap_or(false);
        if sorts || plan.contains("COLLSCAN") {
            wrong.push(format!("{plan}: {:?}", statement.get("command")));
        }
        indexed += usize::from(plan.contains("IXSCAN"));
    }
    // Else the profiler tells no plans, and this proves nothing.
    assert!(indexed > 50, "{indexed} of {}", statements.len());
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

/// Catches a list that leaves out the documents without its field, shows them twice, or
/// puts them first.
#[tokio::test]
#[ignore = "requires Docker"]
async fn what_an_older_version_wrote_comes_last_in_each_list() {
    let app = App::new().await;
    let App {
        control,
        state,
        triggers,
        ..
    } = &app;
    let now = Utc::now();
    app.write("a", now).await;
    app.write("b", now).await;
    for (collection, fields) in [
        (STATUS_COL, &["created_at", "since"][..]),
        (INV_COL, &["created_at"][..]),
        (WF_RUNS_COL, &["started_at"][..]),
        (HISTORY_COL, &["written", "status"][..]),
        (EVENT_RECORD_COL, &["at", "matched", "triggered"][..]),
        (VALID_COL, &["condition_id"][..]),
    ] {
        app.without(collection, fields).await;
    }
    app.write("0", now).await;
    let expected = ["0", "b", "a"];

    let registered = [InvocationStatus::Registered];
    for filter in [
        RunFilter::default(),
        RunFilter::default().with_statuses(&registered),
        RunFilter::of_task(task()),
    ] {
        let runs = all(async |after, size| {
            let page = control.list_runs(&filter, after.as_ref(), size).await;
            page.unwrap()
        });
        let runs = runs.await;
        let ids: Vec<&str> = runs.iter().map(|run| run.invocation_id.as_str()).collect();
        assert_eq!(ids, expected, "{filter:?}");
    }
    let first = control.find_existing(&task(), None, &registered).await;
    assert_eq!(first.unwrap().unwrap().as_str(), "a");

    let children = RunsOf::Parent(parent());
    let runs = all(async |after, size| {
        let page = state.list_related(&children, after.as_ref(), size).await;
        page.unwrap()
    });
    let runs = runs.await;
    let ids: Vec<&str> = runs.iter().map(|run| run.invocation_id.as_str()).collect();
    assert_eq!(ids, expected);

    let runs = all(async |after, size| {
        let page = state
            .list_workflow_runs(&task(), after.as_ref(), size)
            .await;
        page.unwrap()
    });
    let runs = runs.await;
    let ids = runs.iter().map(|run| run.workflow.workflow_id.as_str());
    assert_eq!(ids.collect::<Vec<_>>(), expected);

    for (order, expected) in [
        (Order::NewestFirst, expected),
        (Order::OldestFirst, ["a", "b", "0"]),
    ] {
        let history = all(async |after, size| {
            let page = state
                .list_history(&parent(), after.as_ref(), size, order)
                .await;
            page.unwrap()
        });
        let history = history.await;
        let entries = history.iter().filter_map(|entry| entry.message.as_deref());
        assert_eq!(entries.collect::<Vec<_>>(), expected);
    }
    let attempts = all(async |after, size| {
        let page = state.list_attempts("worker", after.as_ref(), size).await;
        page.unwrap()
    });
    let attempts = attempts.await;
    let entries = attempts.iter().filter_map(|entry| entry.message.as_deref());
    assert_eq!(entries.collect::<Vec<_>>(), expected);
    let count = |most| state.count_attempts("worker", most);
    assert_eq!(count(3).await.unwrap(), Count::Exact(3));
    assert_eq!(count(2).await.unwrap(), Count::AtLeast(2));

    let paid = Some("paid".to_owned());
    for (event_code, matched, expected) in [
        (None, None, &expected[..]),
        (paid, None, &expected[..]),
        (None, Some(true), &["0"][..]),
    ] {
        let filter = EventFilter {
            event_code,
            matched,
            ..EventFilter::default()
        };
        let events = all(async |after, size| {
            let page = triggers.list_events(&filter, after.as_ref(), size).await;
            page.unwrap()
        });
        let events = events.await;
        let ids: Vec<&str> = events.iter().map(|event| event.event_id.as_str()).collect();
        assert_eq!(ids, expected, "{filter:?}");
    }

    let conditions = all(async |after, size| {
        let page = triggers.satisfied_conditions(after.as_ref(), size).await;
        page.unwrap()
    });
    let conditions = conditions.await;
    let ids: Vec<&str> = conditions.iter().map(ConditionId::as_str).collect();
    assert_eq!(ids, ["0", "a", "b"]);
    for condition in &conditions {
        let page = triggers
            .valid_conditions(condition, None, PageSize::MAX)
            .await;
        assert_eq!(page.unwrap().items.len(), 1);
    }
}

/// Catches a report that says "all are there" too early or never, and a sweep that
/// leaves the join out, because the list of missing members is not stored.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_join_of_an_older_version_gets_complete() {
    let app = App::new().await;
    let step = JoinStep {
        task_id: task(),
        kwargs: std::collections::BTreeMap::new(),
        arg_name: "results".to_owned(),
        queue: "default".to_owned(),
        priority: 0.0,
        workflow_root: false,
        single_result: false,
    };
    let members = ["one", "two"].map(InvocationId::from_string);
    let policy = JoinFailurePolicy::Fail;
    let join = JoinRecord::new(JoinId::new(), members.to_vec(), step, policy, Vec::new());
    assert!(app.state.create_join(&join).await.unwrap());
    app.without(JOIN_COL, &["unreported"]).await;

    let report = |member| app.state.record_join_member_final(&join.join_id, member);
    let progress = report(&members[0]).await.unwrap().unwrap();
    assert!(progress.open && !progress.all_finished);
    assert!(app.state.ready_joins(10).await.unwrap().is_empty());
    // The process of the other one died between its end and the report.
    let ended = InvocationStatus::Success.to_string();
    let ended = doc! { "_id": members[1].as_str(), "status_name": ended };
    let statuses = app.collection(STATUS_COL).await;
    statuses.insert_one(ended, None).await.unwrap();
    assert_eq!(
        app.state.ready_joins(10).await.unwrap(),
        std::slice::from_ref(&join.join_id)
    );
    assert!(report(&members[1]).await.unwrap().unwrap().is_ready());
}

/// Catches a claim that walks over the entries that are not due, or that are for another
/// language: with many of them every claim is slow.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_claim_reads_only_the_ready_work_of_its_language() {
    let app = App::new().await;
    let broker = &app.broker;
    let now = Utc::now();
    let entry = |run: &str, language: &str, priority: f64, due: DateTime<Utc>| {
        doc! {
            "invocation_id": run,
            "task_id": format!("{language}::shop.pay"),
            "language": language,
            "queue_name": DEFAULT_QUEUE,
            "priority": priority,
            "not_before": date(due),
        }
    };
    let delayed = (0..MANY).map(|_| entry("delayed", "rust", 9.0, now + HOUR));
    app.insert(QUEUE_COL, delayed).await;
    let of_another = (0..MANY).map(|_| entry("another", "python", 9.0, OLDEST));
    app.insert(QUEUE_COL, of_another).await;
    let ready = InvocationId::from_string("ready");
    broker
        .route_invocation_with_options(&ready, Some(&task()), DEFAULT_QUEUE, 1.0)
        .await
        .unwrap();
    let waited = entry("waited", "rust", 5.0, now - HOUR);
    app.insert(QUEUE_COL, [waited]).await;

    // A delay that is over does not change the order.
    for expected in [Some("waited"), Some("ready"), None] {
        let mut got = None;
        let read = app.read_for(async || {
            let next = broker.deliver_for_language_from_queue(TaskLanguage::Rust, DEFAULT_QUEUE);
            got = next.await.unwrap();
        });
        let read = read.await;
        let got = got.map(|delivery| delivery.invocation_id.to_string());
        assert_eq!(got.as_deref(), expected);
        assert!(read < FEW, "{read} read for {expected:?}");
    }
    let task = task();
    let read = app.read_for(async || {
        let next = broker.retrieve_invocation_from_queue(DEFAULT_QUEUE, Some(&task));
        assert!(next.await.unwrap().is_none());
    });
    let read = read.await;
    assert!(read < FEW, "{read} read for one task");
}

/// Catches work that stays in the queue for ever after an upgrade, or that a worker of
/// another language gets, because its entry does not say the language.
#[tokio::test]
#[ignore = "requires Docker"]
async fn work_queued_by_an_older_version_is_delivered() {
    let app = App::new().await;
    for language in [TaskLanguage::Rust, TaskLanguage::Python] {
        let task = TaskId::for_language(language, "shop", "pay");
        let run = InvocationId::from_string(language.as_str());
        let route = app.broker.route_invocation_for_task(&run, &task);
        route.await.unwrap();
    }
    app.without(QUEUE_COL, &["language"]).await;
    for language in [TaskLanguage::Python, TaskLanguage::Rust] {
        let next = app
            .broker
            .deliver_for_language_from_queue(language, DEFAULT_QUEUE);
        let run = next.await.unwrap().unwrap().invocation_id;
        assert_eq!(run.as_str(), language.as_str());
    }
}

/// Catches a limit that reads every run with the same arguments and not only as many as
/// it allows: each submission then costs more than the one before.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_limit_reads_no_more_runs_than_it_allows() {
    let app = App::new().await;
    let control = &app.control;
    let now = Utc::now();
    let mut args = SerializedArguments::new();
    args.insert("customer", "7");
    for status in [InvocationStatus::Registered, InvocationStatus::Running] {
        let listed = (0..MANY).map(|n| {
            doc! {
                "_id": format!("{status}-{n:03}"),
                "task_id": task().to_string(),
                ARGUMENTS: SerializedArguments::cc_key(Some(&args)),
                "status_name": status.to_string(),
                "created_at": date(now),
            }
        });
        app.insert(STATUS_COL, listed).await;
    }

    let (task, config) = (task(), limited_to(2));
    let registered = [InvocationStatus::Registered];
    let read = app.read_for(async || {
        let found = control.find_existing(&task, Some(&args), &registered);
        let first = format!("{}-000", InvocationStatus::Registered);
        assert_eq!(found.await.unwrap().unwrap().as_str(), first);
        let free = control.check_running_concurrency(&task, &config, Some(&args));
        assert!(!free.await.unwrap());
        let run = InvocationId::new();
        let got = control.try_acquire_concurrency_slot(&run, &task, &config, Some(&args));
        assert!(!got.await.unwrap());
    });
    let read = read.await;
    assert!(read < FEW, "{read}");
}

/// Catches a page that reads all the pages before it again.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_later_page_costs_no_more_than_the_first() {
    let app = App::new().await;
    let now = Utc::now();
    let mut places = Vec::new();
    for n in 0..MANY {
        let run = InvocationId::from_string(format!("run-{n:03}"));
        let mut parked = ParkedInvocation::new(run, task(), None, 1, DEFAULT_QUEUE, 0.0);
        parked.parked_at = now + Duration::from_millis(n);
        app.control.park_invocation(&parked).await.unwrap();
        places.push(parked.cursor());
    }
    let after = &places[places.len() - 10];
    let mut found = Vec::new();
    let read = app.read_for(async || {
        let (task, size) = (task(), PageSize::new(5));
        let page = app.control.list_parked(&task, "", Some(after), size).await;
        found = page.unwrap().items;
    });
    let read = read.await;
    let found: Vec<&str> = found.iter().map(|run| run.invocation_id.as_str()).collect();
    assert_eq!(
        found,
        ["run-191", "run-192", "run-193", "run-194", "run-195"]
    );
    assert!(read < FEW, "{read}");
}

/// Catches events and trigger runs that stay for ever, because an older version wrote
/// their time only as text.
#[tokio::test]
#[ignore = "requires Docker"]
async fn what_an_older_version_wrote_is_forgotten_too() {
    let app = App::new().await;
    let now = Utc::now();
    for (name, at) in [("old", now - 48 * HOUR), ("new", now)] {
        let at = at.to_rfc3339();
        let event = doc! { "_id": name, "timestamp": &at };
        app.insert(EVENT_RECORD_COL, [event]).await;
        let done = doc! { "_id": name, "claimed_at": &at, "pending": false };
        let waits = doc! { "_id": format!("{name}-waits"), "claimed_at": at, "pending": true };
        app.insert(TRIGGER_RUN_RECORD_COL, [done, waits]).await;
    }
    let forgotten = app.triggers.forget_events(now - 24 * HOUR, 10).await;
    assert_eq!(forgotten.unwrap(), 2);
    assert_eq!(app.ids(EVENT_RECORD_COL).await, ["new"]);
    let runs = app.ids(TRIGGER_RUN_RECORD_COL).await;
    assert_eq!(runs, ["new", "new-waits", "old-waits"]);
}

/// Catches a pass that reads all the old trigger runs which still wait, each time.
#[tokio::test]
#[ignore = "requires Docker"]
async fn waiting_trigger_runs_do_not_slow_forgetting() {
    let app = App::new().await;
    let now = Utc::now();
    let old = date(now - 48 * HOUR);
    let waiting = (0..MANY).map(|n| doc! { "_id": format!("run-{n}"), "at": old, "pending": true });
    app.insert(TRIGGER_RUN_RECORD_COL, waiting).await;
    let done = doc! { "_id": "done", "at": old, "pending": false };
    app.insert(TRIGGER_RUN_RECORD_COL, [done]).await;
    let mut forgotten = 0;
    let read = app.read_for(async || {
        let forget = app.triggers.forget_events(now - 24 * HOUR, 10);
        forgotten = forget.await.unwrap();
    });
    let read = read.await;
    assert_eq!(forgotten, 1);
    assert!(read < FEW, "{read}");
}

/// Catches a pass that looks at all old runners each time, and one that never gets past
/// those that stay.
#[tokio::test]
#[ignore = "requires Docker"]
async fn old_runners_are_looked_at_in_parts() {
    let app = App::new().await;
    let old = (Utc::now() - 48 * HOUR).to_rfc3339();
    let named = || (0..2 * MAX_BATCH_IDS + 10).map(|n| format!("named-{n:04}"));
    let signs = named().map(|name| doc! { "_id": name, "timestamp": &old });
    app.insert(HEARTBEAT_COL, signs).await;
    let gone = doc! { "_id": "gone", "timestamp": Utc::now().to_rfc3339() };
    app.insert(HEARTBEAT_COL, [gone]).await;
    // A slot names each of them, so they stay.
    let slots = named().map(|name| doc! { "_id": format!("{name}/1"), "parent_runner_id": name });
    app.insert(RUNNER_CTX_COL, slots).await;

    let forget = || app.control.forget_runners(Duration::ZERO, 10);
    assert_eq!(forget().await.unwrap(), 0, "it is behind all the others");
    assert_eq!(forget().await.unwrap(), 1);
    app.without(RUNNER_CTX_COL, &["parent_runner_id"]).await;
    assert_eq!(forget().await.unwrap(), 10, "again from the start");
}
