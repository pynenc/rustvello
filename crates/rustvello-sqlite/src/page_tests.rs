//! What a page costs, and what an older file gets when it is opened. What the lists
//! answer is tested for every backend by `rustvello-test-suite`.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rusqlite::Connection;
use rustvello_core::broker::Broker;
use rustvello_core::error::TaskError;
use rustvello_core::join::StateBackendJoin;
use rustvello_core::orchestrator::{
    OrchestratorBlocking, OrchestratorConcurrency, OrchestratorQuery, OrchestratorRecovery,
    OrchestratorStatus, ParkedInvocation,
};
use rustvello_core::page::{
    ActiveRunnerFilter, Count, EventCursor, EventFilter, HistoryCursor, Order, PageSize, RunCursor,
    RunFilter, RunnerFilter, RunsOf, SinceCursor, TimeRange, TriggerRunCursor, TriggerRunFilter,
    WorkflowRunCursor,
};
use rustvello_core::publication::{PublicationChange, RuntimePublication};
use rustvello_core::state_backend::{
    StateBackendCore, StateBackendQuery, StateBackendRunner, StoredRunnerContext,
};
use rustvello_core::trigger::TriggerStore;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::join::JoinId;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};
use rustvello_proto::trigger::{ConditionId, TriggerRunId};
use rustvello_test_suite::whole::{WholeControl, WholeState};

use crate::broker::SqliteBroker;
use crate::db::trace::{plan, Trace};
use crate::db::Database;
use crate::orchestrator::SqliteOrchestrator;
use crate::publication::SqlitePublication;
use crate::publication_tests::submission;
use crate::state_backend::SqliteStateBackend;
use crate::trigger::SqliteTriggerStore;

const HOUR: Duration = Duration::from_secs(3600);

struct App {
    db: Arc<Database>,
    broker: SqliteBroker,
    control: SqliteOrchestrator,
    state: SqliteStateBackend,
    triggers: SqliteTriggerStore,
    publication: SqlitePublication,
}

impl App {
    fn open(db: Database) -> Self {
        let db = Arc::new(db);
        Self {
            broker: SqliteBroker::new(Arc::clone(&db)),
            control: SqliteOrchestrator::new(Arc::clone(&db)),
            state: SqliteStateBackend::new(Arc::clone(&db)),
            triggers: SqliteTriggerStore::new(Arc::clone(&db)),
            publication: SqlitePublication::new(Arc::clone(&db)),
            db,
        }
    }

    fn in_memory() -> Self {
        Self::open(Database::in_memory().unwrap())
    }

    fn sql<T>(&self, run: impl FnOnce(&Connection) -> rusqlite::Result<T>) -> T {
        run(&self.db.conn.lock().unwrap()).unwrap()
    }

    async fn submit(&self) -> InvocationId {
        let submission = submission();
        let id = submission.invocation.invocation_id.clone();
        assert!(self.publication.submit(submission).await.unwrap());
        id
    }
}

/// A question, the index that answers it, and its statements.
type Asked = (&'static str, &'static str, Vec<String>);

/// Every list, its first page and a later one, and what each worker asks again and again.
async fn ask(app: &App) -> Vec<Asked> {
    let trace = Trace::start(&app.db);
    let mut asked: Vec<Asked> = Vec::new();
    let mut by = |name, index| asked.push((name, index, trace.take()));
    let App {
        broker,
        control,
        state,
        triggers,
        ..
    } = app;

    let now = Utc::now();
    let id = InvocationId::from_string("run");
    let task = TaskId::new("shop", "pay");
    let call = CallDTO::new(task.clone(), SerializedArguments::new());
    let worker = RunnerId::from_string("worker");
    let size = PageSize::new(10);
    let order = Order::NewestFirst;

    let run = RunCursor::new(now, id.clone());
    let pending = [InvocationStatus::Pending];
    let entry = HistoryCursor::new(now, "7".to_owned());
    let since = SinceCursor::new(now, id.clone());
    let workflow = WorkflowRunCursor::new(now, id.clone());
    let event = EventCursor::new(now, "event".to_owned());
    let trigger_run = TriggerRunCursor::new(now, TriggerRunId::from("run"));
    let condition = ConditionId::from("condition");
    let parked = (task.clone(), String::new());
    for later in [false, true] {
        let after = later.then_some(&run);
        for (name, index, filter) in [
            ("runs", "idx_invocations_by_time", RunFilter::default()),
            (
                "runs of a status",
                "idx_invocations_by_status",
                RunFilter::default().with_statuses(&pending),
            ),
            (
                "runs of a task",
                "idx_invocations_by_task",
                RunFilter::of_task(task.clone()),
            ),
            (
                "runs of a call",
                "idx_invocations_by_call",
                RunFilter::of_call(call.call_id.clone()).with_statuses(&pending),
            ),
        ] {
            control.list_runs(&filter, after, size).await.unwrap();
            by(name, index);
        }
        for (name, index, of) in [
            (
                "children",
                "idx_invocations_by_parent",
                RunsOf::Parent(id.clone()),
            ),
            (
                "members",
                "idx_invocations_by_workflow",
                RunsOf::Workflow(id.clone()),
            ),
        ] {
            state.list_related(&of, after, size).await.unwrap();
            by(name, index);
        }

        let after = later.then_some(&entry);
        state.list_history(&id, after, size, order).await.unwrap();
        by("history", "idx_history_invocation");
        state.list_attempts("worker", after, size).await.unwrap();
        by("attempts", "idx_history_attempts");
        let range = TimeRange::new(now - HOUR, now);
        state.history_page(range, after, size, order).await.unwrap();
        by("history of an hour", "idx_history_timestamp");

        let after = later.then_some(&task);
        state.workflow_types(after, size).await.unwrap();
        by("workflow types", "idx_workflow_runs_started");
        let after = later.then_some(&workflow);
        state.list_workflow_runs(&task, after, size).await.unwrap();
        by("workflow runs", "idx_workflow_runs_started");

        let after = later.then_some(&worker);
        let every = RunnerFilter::default();
        state
            .list_runner_contexts(&every, after, size)
            .await
            .unwrap();
        by("workers", "autoindex_runner_contexts");
        let slots = RunnerFilter {
            parent: Some("worker".to_owned()),
            id_prefix: Some("w".to_owned()),
        };
        state
            .list_runner_contexts(&slots, after, size)
            .await
            .unwrap();
        by("slots", "idx_runner_contexts_slots");
        let active = ActiveRunnerFilter {
            seen_within: HOUR,
            can_run_atomic_service: Some(true),
        };
        control
            .list_active_runners(&active, after, size)
            .await
            .unwrap();
        by("active workers", "autoindex_runner_heartbeats");

        for (name, index, filter) in [
            ("events", "idx_trg_events_by_time", EventFilter::default()),
            (
                "events of a code",
                "idx_trg_events_by_code",
                EventFilter {
                    event_code: Some("paid".to_owned()),
                    start: Some(now - HOUR),
                    ..EventFilter::default()
                },
            ),
            (
                "events of a run",
                "idx_trg_events_by_emitter",
                EventFilter {
                    emitted_by: Some(id.clone()),
                    ..EventFilter::default()
                },
            ),
            (
                "events that started a run",
                "idx_trg_events_triggered",
                EventFilter {
                    triggered: Some(true),
                    ..EventFilter::default()
                },
            ),
        ] {
            let after = later.then_some(&event);
            triggers.list_events(&filter, after, size).await.unwrap();
            by(name, index);
        }
        let after = later.then_some(&trigger_run);
        let every = TriggerRunFilter::default();
        triggers
            .list_trigger_runs(&every, after, size)
            .await
            .unwrap();
        by("trigger runs", "idx_trg_runs_by_time");
        triggers.pending_trigger_runs(after, size).await.unwrap();
        by("pending trigger runs", "idx_trg_runs_open");
        let after = later.then_some(&condition);
        triggers.satisfied_conditions(after, size).await.unwrap();
        by("satisfied conditions", "idx_trg_vc_pending");
        let after = later.then_some("valid");
        triggers
            .valid_conditions(&condition, after, size)
            .await
            .unwrap();
        by("valid conditions", "idx_trg_vc_pending");

        for of in [None, Some(&task)] {
            let after = later.then_some(&parked);
            control.parked_keys(of, after, size).await.unwrap();
            by("parked keys", "idx_parked_line");
        }
        let after = later.then_some(&since);
        control.list_parked(&task, "", after, size).await.unwrap();
        by("parked runs", "idx_parked_line");
        let after = later.then_some(&id);
        control.list_waiters(&id, after, size).await.unwrap();
        by("waiters", "idx_waiting_for_waiters");
    }

    let all = RunFilter::default();
    control.count_runs(&all, 10).await.unwrap();
    by("count of all runs", "COVERING INDEX");
    control.count_by_status(None, 10).await.unwrap();
    by("runs by status", "idx_invocations_by_status");
    control.count_by_status(Some(&task), 10).await.unwrap();
    by("runs of a task by status", "idx_invocations_by_task");
    state.count_attempts("worker", 10).await.unwrap();
    by("count of attempts", "idx_history_attempts");
    let ids = [id.clone()];
    state.get_histories(&ids, size).await.unwrap();
    by("histories", "idx_history_invocation");
    state.ready_joins(10).await.unwrap();
    by("ready joins", "idx_joins_open");
    let queues = ["default".to_owned()];
    broker
        .next_delivery(TaskLanguage::Rust, &queues)
        .await
        .unwrap();
    by("next delivery", "idx_broker_queue_");
    control.count_active_runners(60).await.unwrap();
    by("count of workers", "idx_runner_heartbeats_last");
    control.forget_runners(HOUR, 10).await.unwrap();
    by("forget workers", "idx_");
    control.has_parked(&task).await.unwrap();
    by("has parked", "idx_parked_line");
    control.oldest_parked(&task, "").await.unwrap();
    by("oldest parked", "idx_parked_line");
    asked
}

/// A page and a question of a worker cost the same however many rows there are: each is
/// read from an index, in its order.
#[tokio::test]
async fn pages_come_out_of_an_index_in_order() {
    let app = App::in_memory();
    let asked = ask(&app).await;
    let next = asked.iter().find(|(name, ..)| *name == "next delivery");
    let statements = &next.unwrap().2;
    for (part, index) in [
        ("SET hidden_until = NULL", "idx_broker_queue_hidden"),
        ("q.waited =", "idx_broker_queue_waited"),
        ("'rust') =", "idx_broker_queue_next"),
    ] {
        let statement = statements.iter().find(|text| text.contains(part));
        let steps = plan(&app.db, statement.expect(part));
        assert!(
            steps.iter().any(|step| step.contains(index)),
            "{part}: {steps:#?}"
        );
    }

    for (name, index, statements) in asked {
        let questions = statements
            .iter()
            .filter(|statement| !statement.starts_with("BEGIN") && *statement != "COMMIT");
        for statement in questions {
            let steps = plan(&app.db, statement);
            assert!(
                steps.iter().any(|step| step.contains(index)),
                "{name}: {steps:#?}"
            );
            for step in &steps {
                assert!(!step.contains("TEMP B-TREE"), "{name}: {steps:#?}");
                // Read from its start is only the index, up to the limit, and what the
                // statement itself made.
                let itself = ["VIRTUAL TABLE", "SCAN (", "SCAN found", "SCAN line"];
                let allowed = step.contains(index) || step == "SCAN CONSTANT ROW";
                assert!(
                    !step.starts_with("SCAN")
                        || allowed
                        || itself.iter().any(|text| step.contains(text)),
                    "{name}: {steps:#?}"
                );
            }
        }
    }
}

/// These sort what they found, which is little: the runs in one status that are taken,
/// those with more arguments than asked for, and the trigger runs of one event.
#[tokio::test]
async fn questions_with_few_answers_search_an_index_too() {
    let App {
        db,
        control,
        triggers,
        ..
    } = &App::in_memory();
    let trace = Trace::start(db);
    let task = TaskId::new("shop", "pay");
    let size = PageSize::new(10);
    let mut args = SerializedArguments::new();
    args.insert("shop", "7");
    args.insert("day", "monday");
    let of_event = TriggerRunFilter {
        event_id: Some("event".to_owned()),
        source: Some(InvocationId::from_string("run")),
        ..TriggerRunFilter::default()
    };
    for status in [InvocationStatus::Pending, InvocationStatus::Running] {
        control.stale_runs(status, HOUR, None, size).await.unwrap();
    }
    control
        .find_existing(&task, Some(&args), &[InvocationStatus::Registered])
        .await
        .unwrap();
    triggers
        .list_trigger_runs(&of_event, None, size)
        .await
        .unwrap();
    let statements = trace.take();
    drop(trace);
    assert_eq!(statements.len(), 5);
    for statement in &statements {
        let steps = plan(db, statement);
        let scan = steps.iter().find(|step| step.starts_with("SCAN"));
        assert_eq!(scan, None, "{statement}: {steps:#?}");
    }
    // The oldest run with just these arguments is the first line of its index.
    let steps = plan(db, &statements[2]).join("\n");
    assert!(steps.contains("idx_cc_arg_place"), "{steps}");
    assert!(steps.contains("place=?"), "{steps}");
    assert!(!steps.contains("TEMP B-TREE"), "{steps}");
}

/// 20,000 runs sleep before the one that is due. A claim does not read them: it finds
/// due ones only, and shows those that came due in steps, the first due one first.
#[tokio::test]
async fn a_claim_passes_over_no_sleeping_run() {
    let app = App::in_memory();
    app.sql(|conn| {
        conn.execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000)
             INSERT INTO broker_queue (id, invocation_id, task_id, queue_name, priority)
                 SELECT i, 'run-' || i, 'rust::shop.pay', 'default', 1 FROM n;
             INSERT INTO broker_reservations (queue_id, expires_at_ms)
                 SELECT id, 9000000000000 FROM broker_queue;
             INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority)
                 VALUES ('due', 'rust::shop.pay', 'default', 0);",
        )
    });
    let count = |filter: &str| -> i64 {
        let sql = format!("SELECT COUNT(*) FROM broker_queue WHERE {filter}");
        app.sql(|conn| conn.query_row(&sql, [], |row| row.get(0)))
    };
    let queues = ["default".to_owned()];
    let claim = |language| {
        let claimed = app.broker.next_delivery(language, &queues);
        async move { claimed.await.unwrap().map(|run| run.invocation_id) }
    };
    assert_eq!(count("hidden_until IS NULL"), 1);
    assert_eq!(claim(TaskLanguage::Rust).await.unwrap().as_str(), "due");
    assert_eq!(claim(TaskLanguage::Rust).await, None);

    // 300 came due, the one with the largest number first.
    app.sql(|conn| {
        conn.execute(
            "UPDATE broker_reservations SET expires_at_ms = 1000 - queue_id WHERE queue_id <= 300",
            [],
        )
    });
    let late = "hidden_until <= 1000";
    let mut claimed = vec![claim(TaskLanguage::Rust).await.unwrap()];
    assert_eq!(claimed[0].as_str(), "run-173");
    assert_eq!(count(late), 300 - 128);
    // A worker that has nothing to do there shows all of them.
    assert_eq!(claim(TaskLanguage::Python).await, None);
    assert_eq!(count(late), 0);
    while let Some(id) = claim(TaskLanguage::Rust).await {
        claimed.push(id);
    }
    claimed.sort();
    claimed.dedup();
    assert_eq!(claimed.len(), 300);
}

/// A list whose filter no index serves looks at 10,000 lines, says where it stopped, and
/// goes on there.
#[tokio::test]
async fn a_page_ends_early_when_few_lines_fit() {
    let app = App::in_memory();
    app.sql(|conn| {
        conn.execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 10001)
             INSERT INTO invocations (invocation_id, task_id, call_id, status, created_at,
                                      updated_at)
                 SELECT 'run-' || i, 'rust::shop.pay', 'rust::shop.pay:no_args',
                     CASE i WHEN 1 THEN 'FAILED' ELSE 'SUCCESS' END,
                     strftime('%Y-%m-%dT%H:%M:%S+00:00', 1767225600 + i, 'unixepoch'),
                     '2026-01-02T03:04:05+00:00'
                 FROM n;
             INSERT INTO trg_events (event_id, event_code, event_timestamp, event_json, matched,
                                     triggered)
                 SELECT invocation_id, 'paid', created_at, json_object(
                         'event_id', invocation_id, 'event_code', 'paid', 'payload', NULL,
                         'timestamp', created_at, 'matched_condition_ids', json_array(),
                         'valid_condition_ids', json_array(),
                         'triggered_invocation_ids', json_array()),
                     1, status = 'FAILED'
                 FROM invocations;",
        )
    });
    let size = PageSize::new(10);
    let task = TaskId::new("shop", "pay");
    let call = CallDTO::new(task, SerializedArguments::new()).call_id;
    let failed = RunFilter::of_call(call).with_statuses(&[InvocationStatus::Failed]);
    let page = app.control.list_runs(&failed, None, size).await.unwrap();
    assert!(page.items.is_empty());
    let after = page.next.as_ref();
    assert_eq!(after.unwrap().id.as_str(), "run-2");
    let page = app.control.list_runs(&failed, after, size).await.unwrap();
    assert_eq!(page.items[0].invocation_id.as_str(), "run-1");
    assert_eq!(page.next, None);
    let count = app.control.count_runs(&failed, 100).await.unwrap();
    assert_eq!(count, Count::AtLeast(0));

    let triggered = EventFilter {
        event_code: Some("paid".to_owned()),
        triggered: Some(true),
        ..EventFilter::default()
    };
    let list = |after| app.triggers.list_events(&triggered, after, size);
    let page = list(None).await.unwrap();
    assert!(page.items.is_empty());
    let page = list(page.next.as_ref()).await.unwrap();
    assert_eq!(page.items[0].event_id, "run-1");
    assert_eq!(page.next, None);
}

/// With a key for each customer the end of a run looks at its own key only. The
/// maintenance looks at all of them, one block after the other.
#[tokio::test]
async fn one_freed_place_looks_at_one_of_many_parked_keys() {
    let app = App::in_memory();
    let task = submission().call.task_id;
    let customer = |number: usize| {
        let mut args = SerializedArguments::new();
        args.insert("customer", number.to_string());
        args
    };
    let parked = |id: &InvocationId, number| {
        let args = customer(number);
        ParkedInvocation::new(id.clone(), task.clone(), Some(&args), 1, "critical", 0.0)
    };
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Argument;
    config.running_concurrency = Some(1);

    let (holder, waiter) = (app.submit().await, app.submit().await);
    let place = app
        .control
        .try_acquire_concurrency_slot(&holder, &task, &config, Some(&customer(500)))
        .await;
    assert!(place.unwrap());
    for number in (0..1000).filter(|number| *number != 500) {
        let other = parked(&InvocationId::new(), number);
        app.control.park_invocation(&other).await.unwrap();
    }
    let worker = RunnerId::from_string("worker");
    let change = |id: &InvocationId, change| {
        let id = id.clone();
        let (app, worker) = (&app, &worker);
        async move {
            app.publication
                .change(&id, worker, change, false)
                .await
                .unwrap()
        }
    };
    change(&waiter, PublicationChange::Park(parked(&waiter, 500))).await;
    for status in [InvocationStatus::Pending, InvocationStatus::Running] {
        change(&holder, PublicationChange::Status(status)).await;
    }

    let trace = Trace::start(&app.db);
    change(&holder, PublicationChange::Success("1".into())).await;
    let statements = trace.take();
    drop(trace);
    assert!(statements.len() < 50, "{statements:#?}");
    let status = app.control.get_invocation_status(&waiter).await.unwrap();
    assert_eq!(status.status, InvocationStatus::Rerouted);

    // The others have no record, so the walk over all keys drops them.
    assert!(app.control.has_parked(&task).await.unwrap());
    let woken = app.publication.wake_parked(&task, &worker).await.unwrap();
    assert!(woken.is_empty());
    assert!(!app.control.has_parked(&task).await.unwrap());
}

/// The tables of the version before, as far as this one changed them.
const OLDER: &str = "
    CREATE TABLE broker_queue (id INTEGER PRIMARY KEY AUTOINCREMENT, invocation_id TEXT NOT NULL,
        task_id TEXT, queue_name TEXT NOT NULL, priority REAL NOT NULL,
        created_at TEXT NOT NULL DEFAULT (datetime('now')));
    CREATE INDEX idx_broker_queue_created ON broker_queue(created_at);
    CREATE INDEX idx_broker_queue_route ON broker_queue(queue_name, priority DESC, id ASC);
    CREATE INDEX idx_broker_queue_task
        ON broker_queue(queue_name, task_id, priority DESC, id ASC);
    CREATE TABLE broker_reservations (queue_id INTEGER PRIMARY KEY,
        expires_at_ms INTEGER NOT NULL);
    CREATE TABLE cc_arg_pairs (invocation_id TEXT NOT NULL, task_id TEXT NOT NULL,
        arg_key TEXT NOT NULL, arg_value TEXT NOT NULL,
        PRIMARY KEY (invocation_id, arg_key, arg_value));
    CREATE INDEX idx_cc_arg_lookup ON cc_arg_pairs(task_id, arg_key, arg_value);
    CREATE TABLE invocations (invocation_id TEXT PRIMARY KEY, task_id TEXT NOT NULL,
        call_id TEXT NOT NULL, status TEXT NOT NULL, created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL, parent_invocation_id TEXT, workflow_id TEXT, workflow_type TEXT,
        workflow_depth INTEGER);
    CREATE INDEX idx_invocations_task ON invocations(task_id);
    CREATE TABLE waiting_for (waiter_id TEXT NOT NULL, waited_on_id TEXT NOT NULL,
        PRIMARY KEY (waiter_id, waited_on_id));
    CREATE TABLE runner_heartbeats (runner_id TEXT PRIMARY KEY, creation_time TEXT NOT NULL,
        last_heartbeat TEXT NOT NULL, can_run_atomic_service INTEGER NOT NULL DEFAULT 0,
        last_service_start TEXT, last_service_end TEXT);
    CREATE TABLE trg_events (event_id TEXT PRIMARY KEY, event_code TEXT NOT NULL,
        event_timestamp TEXT NOT NULL, emitted_by_invocation_id TEXT, event_json TEXT NOT NULL);
    CREATE TABLE workflow_runs (workflow_id TEXT PRIMARY KEY, workflow_type TEXT NOT NULL,
        parent_workflow_id TEXT, depth INTEGER NOT NULL DEFAULT 0);
    CREATE INDEX idx_workflow_runs_type ON workflow_runs(workflow_type);
    CREATE TABLE joins (join_id TEXT PRIMARY KEY, state TEXT NOT NULL, record_json TEXT NOT NULL,
        created_at TEXT NOT NULL);
    CREATE INDEX idx_joins_state ON joins(state, created_at);
    CREATE TABLE join_members (member_id TEXT NOT NULL, join_id TEXT NOT NULL,
        PRIMARY KEY (member_id, join_id));

    INSERT INTO invocations VALUES ('run', 'rust::shop.pay', 'rust::shop.pay:no_args', 'REGISTERED',
        '2026-01-02T03:04:05+00:00', '2026-01-02T03:04:05+00:00', NULL, 'run', 'rust::shop.pay', 0);
    INSERT INTO workflow_runs VALUES ('run', 'rust::shop.pay', NULL, 0);
    INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority) VALUES
        ('other', 'rust::shop.pay', 'default', 9), ('run', 'rust::shop.pay', 'default', 0),
        ('sleeper', 'rust::shop.pay', 'default', 9), ('awake', 'rust::shop.pay', 'default', 9);
    INSERT INTO broker_reservations VALUES (3, 9000000000000), (4, 1);
    INSERT INTO waiting_for VALUES ('parent', 'run');
    INSERT INTO runner_heartbeats VALUES ('worker', '2026-01-02T03:04:05+00:00',
        '2026-01-02T03:04:05+00:00', 1, '2026-01-02T03:04:05+00:00', '2026-01-02T03:04:06+00:00');
    INSERT INTO trg_events VALUES
        ('hit', 'paid', '2026-01-02T03:04:05+00:00', NULL,
         '{\"matched_condition_ids\": [\"a\"], \"triggered_invocation_ids\": [\"b\"]}'),
        ('miss', 'paid', '2026-01-02T03:04:05+00:00', NULL,
         '{\"matched_condition_ids\": [], \"triggered_invocation_ids\": []}');
    INSERT INTO joins VALUES ('join', 'waiting',
        '{\"members\": [\"one\", \"two\"], \"finished\": [\"one\"]}', '2026-01-02T03:04:05.000000Z');
    INSERT INTO join_members VALUES ('one', 'join'), ('two', 'join'), ('step:x', 'join');
";

/// A file of an older version keeps its rows, and gets what the lists need: columns with
/// values for the rows it has, and the indexes.
#[tokio::test]
async fn an_older_file_gets_the_columns_and_the_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let older = Connection::open(dir.path().join("db_test.sqlite")).unwrap();
    older.execute_batch(OLDER).unwrap();
    let mut args = SerializedArguments::new();
    args.insert("day", "monday");
    args.insert("shop", "7");
    for (name, digest) in args.cc_arg_pairs() {
        older
            .execute(
                "INSERT INTO cc_arg_pairs VALUES ('run', 'rust::shop.pay', ?1, ?2)",
                [name, digest],
            )
            .unwrap();
    }
    drop(older);
    let open = || App::open(Database::open(dir.path().join("db.sqlite"), "test").unwrap());
    // The second one finds everything done.
    let app = open();
    drop(open());

    let indexes = |app: &App| -> Vec<String> {
        app.sql(|conn| {
            conn.prepare("SELECT name FROM sqlite_master WHERE type <> 'table' ORDER BY name")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
    };
    assert_eq!(indexes(&app), indexes(&App::in_memory()));

    let task = TaskId::new("shop", "pay");
    let size = PageSize::new(10);
    let runs = app.state.list_workflow_runs(&task, None, size).await;
    let started = runs.unwrap().items[0].started.to_rfc3339();
    assert_eq!(started, "2026-01-02T03:04:05+00:00");
    let flags = app.sql(|conn| {
        conn.prepare("SELECT event_id, matched, triggered FROM trg_events ORDER BY event_id")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<rusqlite::Result<Vec<(String, bool, bool)>>>()
    });
    let expected = [("hit", true, true), ("miss", false, false)];
    assert_eq!(flags, expected.map(|(id, m, t)| (id.to_owned(), m, t)));
    let turns = app.control.get_atomic_service_timeline().await.unwrap();
    assert_eq!(turns.len(), 1);

    // The run has its place, among those with just these arguments.
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Argument;
    let newer = InvocationId::from_string("newer");
    for (limit, free) in [(1, false), (2, true)] {
        config.running_concurrency = Some(limit);
        let place = app
            .control
            .try_acquire_concurrency_slot(&newer, &task, &config, Some(&args))
            .await;
        assert_eq!(place.unwrap(), free);
    }
    let registered = [InvocationStatus::Registered];
    let first = app
        .control
        .find_existing(&task, Some(&args), &registered)
        .await;
    assert_eq!(first.unwrap().unwrap().as_str(), "run");
    let places: i64 = app.sql(|conn| {
        conn.query_row(
            "SELECT COUNT(*) FROM cc_arg_pairs
             WHERE invocation_id = 'run' AND place LIKE '0002:%'",
            [],
            |row| row.get(0),
        )
    });
    assert_eq!(places, 2);

    // Somebody waits for the second entry, the third one sleeps, the last one is due.
    let queues = ["default".to_owned()];
    for expected in [Some("run"), Some("other"), Some("awake"), None] {
        let next = app.broker.next_delivery(TaskLanguage::Rust, &queues).await;
        let next = next.unwrap().map(|next| next.invocation_id.to_string());
        assert_eq!(next.as_deref(), expected);
    }
    let asleep: i64 = app.sql(|conn| {
        conn.query_row(
            "SELECT hidden_until FROM broker_queue WHERE invocation_id = 'sleeper'",
            [],
            |row| row.get(0),
        )
    });
    assert_eq!(asleep, 9_000_000_000_000);

    let join = JoinId::from_string("join");
    let last = InvocationId::from_string("two");
    let progress = app.state.record_join_member_final(&join, &last).await;
    assert!(progress.unwrap().unwrap().is_ready());
}

/// A worker gets a run that somebody waits for, however many entries come before it, and
/// what it needs to start it. Nobody waits any more: it is like all others.
#[tokio::test]
async fn a_run_somebody_waits_for_comes_first() {
    let app = App::in_memory();
    let mut runs = Vec::new();
    for _ in 0..3 {
        runs.push(app.submit().await);
    }
    let parents = [InvocationId::new(), InvocationId::new()];
    for (parent, run) in [(0, 1), (0, 2), (1, 2)] {
        app.control
            .set_waiting_for(&parents[parent], &runs[run])
            .await
            .unwrap();
    }
    app.control.clear_waiting(&parents[0]).await.unwrap();

    let queues = ["other".to_owned(), "critical".to_owned()];
    let mut delivered = Vec::new();
    for _ in 0..3 {
        let next = app.broker.next_delivery(TaskLanguage::Rust, &queues).await;
        let next = next.unwrap().unwrap();
        let run = next.run.expect("the run is in this file");
        assert_eq!(run.invocation.invocation_id, next.invocation_id);
        assert_eq!(run.call.call_id, run.invocation.call_id);
        delivered.push(next.invocation_id);
    }
    let expected = [&runs[2], &runs[0], &runs[1]].map(InvocationId::clone);
    assert_eq!(delivered, expected);
    let next = app.broker.next_delivery(TaskLanguage::Rust, &queues).await;
    assert_eq!(next.unwrap(), None, "all are leased");
}

/// The entry that a worker got is gone when the run has begun; one that is late with an
/// older entry of a retry is refused.
#[tokio::test]
async fn an_old_entry_begins_no_retry() {
    let app = App::in_memory();
    let id = app.submit().await;
    let (first, second) = (RunnerId::new(), RunnerId::new());
    let queues = ["critical".to_owned()];
    let entry = || async {
        let next = app.broker.next_delivery(TaskLanguage::Rust, &queues).await;
        next.unwrap().unwrap().entry.unwrap()
    };
    let trace = rustvello_proto::invocation::TraceContextCarrier::default();
    let old = entry().await;
    let begin = |worker, entry, retries| {
        app.publication
            .claim_and_begin(&id, worker, entry, retries, &trace)
    };
    begin(&first, old, 0).await.unwrap().unwrap();
    let retry = PublicationChange::Retry {
        route: submission().route,
        error: None,
    };
    app.publication
        .change(&id, &first, retry, false)
        .await
        .unwrap();

    let before = app.state.get_history(&id).await.unwrap().len();
    assert!(begin(&second, old, 1).await.is_err());
    assert_eq!(app.state.get_history(&id).await.unwrap().len(), before);
    let new = entry().await;
    let (record, identity) = begin(&second, new, 1).await.unwrap().unwrap();
    assert_eq!(record.runner_id, Some(second));
    assert_eq!(identity.attempt, 1);
    let history = app.state.get_history(&id).await.unwrap();
    let last: Vec<_> = history[before..]
        .iter()
        .map(|entry| entry.status_record.status)
        .collect();
    let both = [InvocationStatus::Pending, InvocationStatus::Running];
    assert_eq!(last, both);
}

/// A run is given up only while its worker is silent.
#[tokio::test]
async fn a_run_whose_worker_came_back_is_not_given_up() {
    let app = App::in_memory();
    let id = app.submit().await;
    let (worker, sweeper) = (RunnerId::new(), RunnerId::new());
    for status in [InvocationStatus::Pending, InvocationStatus::Running] {
        let status = PublicationChange::Status(status);
        app.publication
            .change(&id, &worker, status, false)
            .await
            .unwrap();
    }
    app.sql(|conn| {
        conn.execute(
            "UPDATE status_records SET timestamp = '2026-01-02T03:04:05+00:00'",
            [],
        )
    });
    let give_up = || PublicationChange::GiveUp {
        status: InvocationStatus::RunningRecovery,
        stale_after_seconds: 3600,
        error: TaskError {
            error_type: "Lost".to_owned(),
            message: "recovered too often".to_owned(),
            traceback: None,
        },
    };
    app.control.register_heartbeat(&worker, true).await.unwrap();
    let before = app.state.get_history(&id).await.unwrap().len();
    let kept = app
        .publication
        .change(&id, &sweeper, give_up(), false)
        .await;
    assert_eq!(kept.unwrap(), None);
    assert_eq!(app.state.get_history(&id).await.unwrap().len(), before);

    app.control.leave(&[worker]).await.unwrap();
    let gone = app
        .publication
        .change(&id, &sweeper, give_up(), false)
        .await;
    assert_eq!(gone.unwrap().unwrap().status, InvocationStatus::Failed);
    let error = app.state.get_error(&id).await.unwrap().unwrap();
    assert_eq!(error.error_type, "Lost");
    let history = app.state.get_history(&id).await.unwrap();
    let last: Vec<_> = history[before..]
        .iter()
        .map(|entry| entry.status_record.status)
        .collect();
    let both = [InvocationStatus::RunningRecovery, InvocationStatus::Failed];
    assert_eq!(last, both);
}

/// Only the context is left of a worker that said goodbye. It goes too, after its slots,
/// but not while the history of a run names it.
#[tokio::test]
async fn contexts_of_gone_workers_are_forgotten() {
    let app = App::in_memory();
    let worker = StoredRunnerContext::current("worker", "Runner");
    let named = StoredRunnerContext::current("named", "Runner");
    let slot = worker.new_child("slot", "Slot");
    for context in [&worker, &slot, &named] {
        app.state.store_runner_context(context).await.unwrap();
    }
    app.sql(|conn| {
        conn.execute_batch(
            "UPDATE runner_contexts SET started_at = '2026-01-02T03:04:05+00:00';
             INSERT INTO history (invocation_id, status, runner_id, timestamp)
             VALUES ('run', 'SUCCESS', 'named', '2026-01-02T03:04:05+00:00');",
        )
    });
    for forgotten in [1, 1, 0] {
        let found = app.control.forget_runners(HOUR, 10).await.unwrap();
        assert_eq!(found, forgotten);
    }
    let left = app
        .state
        .list_runner_contexts(&RunnerFilter::default(), None, PageSize::new(10))
        .await
        .unwrap();
    let left: Vec<_> = left.items.into_iter().map(|c| c.runner_id).collect();
    assert_eq!(left, ["named"]);
}

/// The turns of the atomic service are a list of the last ones, not one per worker.
#[tokio::test]
async fn the_timeline_keeps_the_last_turns_of_each_worker() {
    let app = App::in_memory();
    let worker = RunnerId::from_string("worker");
    let first = Utc::now() - HOUR;
    for number in 0..203 {
        let start = first + chrono::Duration::seconds(number);
        app.control
            .record_atomic_service_execution(&worker, start, start)
            .await
            .unwrap();
    }
    let turns = app.control.get_atomic_service_timeline().await.unwrap();
    assert_eq!(turns.len(), 200);
    assert_eq!(turns[0].start, first + chrono::Duration::seconds(202));
    let size = PageSize::new(150);
    let page = app
        .control
        .service_turns(Some(&worker), None, size)
        .await
        .unwrap();
    let rest = app
        .control
        .service_turns(Some(&worker), page.next.as_ref(), size);
    assert_eq!(rest.await.unwrap().items.len(), 50);
}
