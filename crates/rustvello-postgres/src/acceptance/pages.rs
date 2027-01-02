//! What a page costs in big tables, what a schema of an older version gets when it is
//! opened, and that waited-for runs go to one worker each. What the lists answer is tested
//! for every backend by `rustvello-test-suite`.
use super::{connect, dsn, options, submission, Fixture};
use crate::{
    broker::{take, take_any, NEXT_DELIVERIES, NEXT_DELIVERY, SHOW_DUE},
    db::{ended, PostgresOptions, SCHEMA_DDL_VERSION},
    history,
    join::READY_JOINS,
    orchestrator::{blocking, parking, places, recovery},
    page::{distinct, Query},
    prelude::PostgresTriggerStore,
    runs,
    state_backend::{runner as contexts, workflow_runs},
    trigger::{lists, FORGET_RUNS},
};
use chrono::Utc;
use rustvello_core::{
    broker::Broker,
    join::StateBackendJoin,
    orchestrator::{OrchestratorBlocking, OrchestratorConcurrency, OrchestratorQuery},
    page::{
        Count, EventCursor, EventFilter, HistoryCursor, Order, PageSize, RunCursor, RunFilter,
        RunnerFilter, RunsOf, SinceCursor, TimeRange, TriggerRunCursor, TriggerRunFilter,
        WorkflowRunCursor,
    },
    state_backend::StateBackendQuery,
    trigger::TriggerStore,
};
use rustvello_proto::{
    call::{CallDTO, SerializedArguments},
    config::TaskConfig,
    identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage},
    join::JoinId,
    status::{ConcurrencyControlType, InvocationStatus as Status},
    trigger::{ConditionId, TriggerRunId},
};
use rustvello_test_suite::whole::WholeControl;
use std::{collections::HashSet, sync::Arc, time::Duration};
use tokio_postgres::types::ToSql;

const HOUR: Duration = Duration::from_secs(3600);

/// The most rows that a step of a plan may read. The tables have 10,000.
const FEW: f64 = 300.0;

/// Rows by number, each a second older than the one before it.
const MANY: &str = "
    INSERT INTO invocations (invocation_id, task_id, call_id, status, created_at, updated_at,
        parent_invocation_id, workflow_id, workflow_type, workflow_depth)
      SELECT 'run-' || n, 'rust::shop.t' || n % 4, 'call-' || n % 1000,
        CASE n % 2000 WHEN 0 THEN 'RUNNING' WHEN 1 THEN 'PENDING' ELSE 'SUCCESS' END,
        now() - n * interval '1 second', now(), 'run-' || n % 100, 'run-' || n % 100,
        'rust::shop.flow', 1
      FROM generate_series(1, 10000) AS n;
    INSERT INTO status_records SELECT invocation_id, status, 'worker-1', created_at
      FROM invocations;
    INSERT INTO history (invocation_id, status, runner_id, timestamp)
      SELECT 'run-' || n, s, 'worker-' || n % 50, now() - n * interval '1 second'
      FROM generate_series(1, 10000) AS n CROSS JOIN unnest(ARRAY['PENDING', 'RUNNING']) AS s;
    INSERT INTO cc_arg_pairs
      SELECT 'run-' || n, 'rust::shop.t' || n % 4, name, encode(sha256(value::bytea), 'hex')
      FROM generate_series(1, 10000) AS n CROSS JOIN LATERAL (
        VALUES ('region', 'eu'), ('shop', (n % 1000)::text)) AS a(name, value);
    INSERT INTO workflow_runs (workflow_id, workflow_type, started_at)
      SELECT 'run-' || n, 'rust::shop.flow' || n % 5, now() - n * interval '1 second'
      FROM generate_series(1, 10000) AS n;
    INSERT INTO runner_contexts (runner_id, runner_cls, pid, hostname, thread_id, started_at,
        parent_runner_id)
      SELECT 'worker-' || n, 'Runner', 1, 'host', 1, now() - n * interval '1 second',
        CASE WHEN n > 50 THEN 'worker-' || n % 50 END
      FROM generate_series(1, 10000) AS n;
    INSERT INTO parked_invocations (invocation_id, task_id, cc_key, parked_at, record_json)
      SELECT 'run-' || n, 'rust::shop.t' || n % 4, 'key-' || n % 100,
        now() - n * interval '1 second', ''
      FROM generate_series(1, 10000) AS n;
    INSERT INTO waiting_for SELECT 'waiter-' || n, 'run-' || n % 10
      FROM generate_series(1, 10000) AS n;
    INSERT INTO joins (join_id, state, record_json, created_at, unfinished)
      SELECT 'join-' || n, CASE WHEN n % 100 = 0 THEN 'waiting' ELSE 'completed' END, '',
        now() - n * interval '1 second', 1
      FROM generate_series(1, 10000) AS n;
    INSERT INTO join_members (member_id, join_id, finished)
      SELECT 'run-' || n, 'join-' || n, FALSE FROM generate_series(1, 10000) AS n;
    INSERT INTO trg_events (event_id, event_code, event_timestamp, emitted_by_invocation_id,
        event_json, matched, triggered)
      SELECT 'event-' || n, 'code-' || n % 20, now() - n * interval '1 second', 'run-' || n, '',
        TRUE, n % 100 = 0
      FROM generate_series(1, 10000) AS n;
    INSERT INTO trg_trigger_runs (trigger_run_id, claimed_at, planned_invocation_id, run_json)
      SELECT 'run-' || n, now() - n * interval '1 second',
        CASE WHEN n % 2 = 0 OR n > 1000 THEN 'next-' || n END, ''
      FROM generate_series(1, 10000) AS n;
    INSERT INTO trg_trigger_run_events SELECT 'run-' || n, 'event-' || n
      FROM generate_series(1, 10000) AS n;
    INSERT INTO trg_trigger_run_sources SELECT 'run-' || n, 'run-' || n
      FROM generate_series(1, 10000) AS n;
    INSERT INTO trg_valid_conditions (valid_condition_id, condition_id, context_json, consumed_at)
      SELECT 'valid-' || n, 'condition-' || n % 50, '', CASE WHEN n % 3 = 0 THEN now() END
      FROM generate_series(1, 10000) AS n;
    INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority, reserved_until)
      SELECT 'sleeper-' || n, 'rust::shop.t1', 'default', 1,
        now() + (n - 100) * interval '1 hour'
      FROM generate_series(1, 10000) AS n;
    INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority, waited)
      SELECT 'run-' || n, 'rust::shop.t1', 'default', 0, CASE WHEN n > 9900 THEN 'rust' END
      FROM generate_series(1, 10000) AS n;
";

/// Time for a big block of rows, and leases that outlast a test.
fn long() -> PostgresOptions {
    PostgresOptions {
        operation_timeout_ms: 30_000,
        delivery_lease_ms: 60_000,
        ..options()
    }
}

pub(super) async fn patient() -> Fixture {
    let app = format!("pages_{}", RunnerId::new());
    Fixture {
        db: connect(&dsn(), &app, long()).await,
        app,
        id: InvocationId::new(),
    }
}

/// Statistics of the tables of this app only: other tests may use the same server.
async fn analyze(f: &Fixture) {
    let client = f.db.conn().await.unwrap();
    let tables = "SELECT string_agg('ANALYZE ' || quote_ident(tablename), '; ') \
         FROM pg_tables WHERE schemaname = current_schema()";
    let row = client.query_one(tables, &[]).await.unwrap();
    client.batch_execute(row.get(0)).await.unwrap();
}

/// The plan of a statement as it ran, and how many rows its busiest step read.
async fn run(f: &Fixture, sql: &str, params: &[&(dyn ToSql + Sync)]) -> (String, f64) {
    fn number(line: &str, name: &str) -> Option<f64> {
        let (_, rest) = line.split_once(name)?;
        rest.split([' ', ')']).next()?.parse().ok()
    }
    let client = f.db.conn().await.unwrap();
    let explain = format!("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) {sql}");
    let rows = client.query(&explain, params).await.unwrap();
    let lines: Vec<&str> = rows.iter().map(|row| row.get(0)).collect();
    let (mut most, mut loops) = (0.0_f64, 1.0);
    for line in &lines {
        // Rows are told per loop, and those that a step dropped below the step.
        if let Some(found) = number(line, "actual rows=") {
            loops = number(line, "loops=").unwrap_or(1.0);
            most = most.max(found * loops);
        } else if let Some(dropped) = number(line, "Rows Removed by Filter: ") {
            most = most.max(dropped * loops);
        }
    }
    (lines.join("\n"), most)
}

/// A question, the index that answers it, and its statement.
type Asked = (&'static str, &'static str, Query);

/// Every list, its first page or a later one.
fn pages(later: bool) -> Vec<Asked> {
    let size = PageSize::new(10);
    let order = Order::NewestFirst;
    let at = Utc::now() - Duration::from_secs(5000);
    let id = InvocationId::from_string("run-7");
    let task = TaskId::new("shop", "t1");
    let pending = [Status::Pending];
    let mut asked = Vec::new();

    let run = RunCursor::new(at, id.clone());
    let run = later.then_some(&run);
    let call = RunFilter::of_call(submission(&id).call.call_id);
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
        ("runs of a call", "idx_invocations_by_call", call),
    ] {
        asked.push((name, index, runs::page_of_runs(&filter, run, None, size)));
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
        asked.push((name, index, runs::page_related(&of, run, size)));
    }

    let entry = HistoryCursor::new(at, "10000".to_owned());
    let entry = later.then_some(&entry);
    let range = TimeRange::new(Utc::now() - 2 * HOUR, Utc::now());
    for (name, index, query) in [
        (
            "history",
            "idx_history_run",
            history::of_run(&id, entry, size, order),
        ),
        (
            "attempts",
            "idx_history_attempts",
            history::attempts("worker-7", entry, size),
        ),
        (
            "history of two hours",
            "idx_history_by_time",
            history::between(range, entry, size, order),
        ),
    ] {
        asked.push((name, index, query.unwrap()));
    }

    let index = "idx_workflow_runs_started";
    let after = if later { "rust::shop.flow1" } else { "" };
    let types = distinct("workflow_runs", "workflow_type", "", after, size.and_one());
    asked.push(("workflow types", index, types));
    let workflow = WorkflowRunCursor::new(at, id.clone());
    let flow = TaskId::new("shop", "flow1");
    let of_type = workflow_runs(&flow, later.then_some(&workflow), size);
    asked.push(("workflow runs", index, of_type));

    let worker = RunnerId::from_string("worker-20");
    let after = later.then_some(&worker);
    let every = contexts::list(&RunnerFilter::default(), after, size);
    asked.push(("workers", "idx_runner_contexts_by_id", every));
    let slots = RunnerFilter {
        parent: Some("worker-7".to_owned()),
        id_prefix: Some("worker-2".to_owned()),
    };
    let slots = contexts::list(&slots, after, size);
    asked.push(("slots", "idx_runner_contexts_slots", slots));

    let event = EventCursor::new(at, "event-7".to_owned());
    let event = later.then_some(&event);
    for (name, index, filter) in [
        ("events", "idx_trg_events_by_time", EventFilter::default()),
        (
            "events of a code",
            "idx_trg_events_by_code",
            EventFilter {
                event_code: Some("code-7".to_owned()),
                start: Some(Utc::now() - 2 * HOUR),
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
        asked.push((name, index, lists::events(&filter, None, event, size)));
    }
    let trigger_run = TriggerRunCursor::new(at, TriggerRunId::from("run-7"));
    let trigger_run = later.then_some(&trigger_run);
    let of_event = TriggerRunFilter {
        event_id: Some("event-7".to_owned()),
        source: Some(id.clone()),
        ..TriggerRunFilter::default()
    };
    for (name, index, filter) in [
        (
            "trigger runs",
            "idx_trg_runs_by_time",
            TriggerRunFilter::default(),
        ),
        (
            "trigger runs of an event",
            "idx_trg_run_events_event",
            of_event,
        ),
    ] {
        asked.push((name, index, lists::trigger_runs(&filter, trigger_run, size)));
    }
    let pending = lists::pending_runs(trigger_run, size);
    asked.push(("pending trigger runs", "idx_trg_runs_open", pending));
    let condition = ConditionId::from("condition-20");
    let satisfied = lists::satisfied(later.then_some(&condition), size);
    asked.push(("satisfied conditions", "idx_trg_vc_pending", satisfied));
    let valid = lists::valid(&condition, later.then_some("valid-5"), size);
    asked.push(("valid conditions", "idx_trg_vc_pending", valid));

    let of_task = task.to_string();
    for of in [None, Some(of_task.as_str())] {
        let after = later.then_some((of_task.as_str(), "key-5"));
        let keys = parking::lines(of, after, size.and_one());
        asked.push(("parked keys", "idx_parked_line", keys));
    }
    let since = SinceCursor::new(at, id.clone());
    let since = later.then_some(&since);
    let parked = parking::line(&of_task, "key-5", since, size);
    asked.push(("parked runs", "idx_parked_line", parked));
    let waiter = InvocationId::from_string("waiter-5");
    let waiters = blocking::waiters(&id, later.then_some(&waiter), size);
    asked.push(("waiters", "idx_waiting_for_waiters", waiters));
    for status in [Status::Pending, Status::Running] {
        let stale = recovery::stale_page(status, HOUR, since, size);
        asked.push(("lost runs", "idx_invocations_by_status", stale));
    }
    asked
}

/// The other questions with an answer that has a limit.
fn few() -> Vec<Asked> {
    let task = TaskId::new("shop", "t1");
    let of_task = "idx_invocations_by_task";
    // Many runs are in this region, and ten are of this shop too.
    let mut arguments = SerializedArguments::new();
    arguments.insert("region", "eu");
    arguments.insert("shop", "5");
    let (name, pairs) = (task.to_string(), arguments.cc_arg_pairs());
    let waiting = [Status::Registered, Status::Pending];
    let ids = [InvocationId::from_string("run-7")];
    vec![
        (
            "count of all runs",
            "",
            runs::matching(&RunFilter::default()).counted(10),
        ),
        (
            "runs by status",
            "idx_invocations_by_status",
            runs::by_status(None, 10),
        ),
        (
            "runs of a task by status",
            of_task,
            runs::by_status(Some(&task), 10),
        ),
        (
            "the first run",
            of_task,
            runs::existing(&task, None, &waiting),
        ),
        (
            "the first run with these arguments",
            "idx_cc_arg_place",
            runs::existing(&task, Some(&arguments), &waiting),
        ),
        (
            "the places with these arguments",
            "idx_cc_arg_place",
            places::taken(&name, &pairs, "run-5", Some(3)),
        ),
        (
            "the runs at work with these arguments",
            "",
            places::busy(&name, &pairs).counted(3),
        ),
        (
            "histories",
            "idx_history_run",
            history::of_runs(&ids, PageSize::new(10)),
        ),
    ]
}

/// A page and a question of a worker read a few rows, however many there are.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_page_of_a_big_table_reads_a_few_rows() {
    let f = patient().await;
    let mut client = f.db.conn().await.unwrap();
    client.batch_execute(MANY).await.unwrap();
    let tx = client.transaction().await.unwrap();
    places::name_all(&tx).await.unwrap();
    tx.commit().await.unwrap();
    drop(client);
    analyze(&f).await;
    let mut wrong = Vec::new();
    let mut check = |name: &str, index: &str, (plan, most): (String, f64)| {
        if most > FEW || !plan.contains(index) {
            wrong.push(format!("{name}: {most} rows in one step\n{plan}"));
        }
    };
    let asked = [pages(false), pages(true), few()];
    for (name, index, query) in asked.into_iter().flatten() {
        check(name, index, run(&f, query.sql(), &query.params()).await);
    }
    let ready = run(&f, READY_JOINS, &[&ended(), &10_i64]).await;
    check("ready joins", "idx_joins_open", ready);
    let old = Utc::now() - Duration::from_secs(900);
    let forgotten = run(&f, FORGET_RUNS, &[&old, &10_i64]).await;
    check("old trigger runs", "idx_trg_runs_closed", forgotten);

    // No claim reads a run that sleeps, or the runs of another language.
    let shown = run(&f, SHOW_DUE, &[&128_i64]).await;
    check("what came due", "idx_broker_queue_hidden", shown);
    let (queues, lease) = (vec!["default"], 200.0_f64);
    for (language, index) in [
        ("rust", "idx_broker_queue_waited"),
        ("python", "idx_broker_queue_next"),
    ] {
        let next = run(&f, &NEXT_DELIVERY, &[&queues, &language, &lease]).await;
        check("next delivery", index, next);
        let many = [&queues as &(dyn ToSql + Sync), &language, &lease, &8_i64];
        let next = run(&f, &NEXT_DELIVERIES, &many).await;
        check("next deliveries", index, next);
    }
    let of_task: [&(dyn ToSql + Sync); 3] = [&lease, &"default", &"rust::shop.t1"];
    let of_task = run(&f, &take("q.task_id=$3"), &of_task).await;
    check("a run of a task", "idx_broker_queue_of_task", of_task);
    let languages = vec!["rust", "python"];
    let any = run(&f, &take_any(), &[&lease, &"default", &languages]).await;
    check("any run", "idx_broker_queue_next", any);
    let client = f.db.conn().await.unwrap();
    let nobody_waits = "UPDATE broker_queue SET waited=NULL WHERE waited IS NOT NULL";
    client.batch_execute(nobody_waits).await.unwrap();
    drop(client);
    let many = [&queues as &(dyn ToSql + Sync), &"rust", &lease, &8_i64];
    let next = run(&f, &NEXT_DELIVERIES, &many).await;
    check("next deliveries of a queue", "idx_broker_queue_next", next);
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));

    // Reads all contexts at worst, but never all entries of all runs.
    let old = recovery::forgettable("runner_contexts", "started_at", HOUR, 10);
    let (plan, _) = run(&f, old.sql(), &old.params()).await;
    for table in ["history", "invocations"] {
        assert!(!plan.contains(&format!("Seq Scan on {table}")), "{plan}");
    }
}

/// A list whose filter no index serves looks at 10,000 lines, says where it stopped, and
/// goes on there.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_page_ends_early_when_few_lines_fit() {
    let f = patient().await;
    let client = f.db.conn().await.unwrap();
    let many = "
        INSERT INTO invocations (invocation_id, task_id, call_id, status, created_at, updated_at)
          SELECT 'run-' || n, 'rust::shop.pay', 'rust::shop.pay:no_args',
            CASE n WHEN 1 THEN 'FAILED' ELSE 'SUCCESS' END, to_timestamp(n), now()
          FROM generate_series(1, 10001) AS n;
        INSERT INTO trg_events (event_id, event_code, event_timestamp, event_json, matched,
            triggered)
          SELECT invocation_id, 'paid', created_at, json_build_object(
              'event_id', invocation_id, 'event_code', 'paid', 'payload', NULL,
              'timestamp', created_at, 'matched_condition_ids', '[]'::json,
              'valid_condition_ids', '[]'::json, 'triggered_invocation_ids', '[]'::json)::text,
            TRUE, status = 'FAILED'
          FROM invocations;";
    client.batch_execute(many).await.unwrap();
    drop(client);
    let size = PageSize::new(10);
    let control = f.control();
    let call = CallDTO::new(TaskId::new("shop", "pay"), SerializedArguments::new()).call_id;
    let failed = RunFilter::of_call(call).with_statuses(&[Status::Failed]);
    let page = control.list_runs(&failed, None, size).await.unwrap();
    assert!(page.items.is_empty());
    let after = page.next.as_ref();
    assert_eq!(after.unwrap().id.as_str(), "run-2");
    let page = control.list_runs(&failed, after, size).await.unwrap();
    assert_eq!(page.items[0].invocation_id.as_str(), "run-1");
    assert_eq!(page.next, None);
    let count = control.count_runs(&failed, 100).await.unwrap();
    assert_eq!(count, Count::AtLeast(0));

    let triggers = PostgresTriggerStore::new(Arc::clone(&f.db));
    let triggered = EventFilter {
        event_code: Some("paid".to_owned()),
        triggered: Some(true),
        ..EventFilter::default()
    };
    let page = triggers.list_events(&triggered, None, size).await.unwrap();
    assert!(page.items.is_empty());
    let after = page.next.as_ref();
    let page = triggers.list_events(&triggered, after, size).await.unwrap();
    assert_eq!(page.items[0].event_id, "run-1");
    assert_eq!(page.next, None);
}

/// Back to the version before, as far as this one changed the tables, with a few rows.
const OLDER: &str = r#"
    ALTER TABLE workflow_runs DROP COLUMN started_at;
    ALTER TABLE trg_events DROP COLUMN matched, DROP COLUMN triggered;
    ALTER TABLE runner_heartbeats DROP COLUMN creation_time, DROP COLUMN last_service_start,
        DROP COLUMN last_service_end;
    ALTER TABLE joins DROP COLUMN unfinished;
    ALTER TABLE join_members DROP COLUMN finished;
    ALTER TABLE broker_queue DROP COLUMN waited;
    ALTER TABLE cc_arg_pairs DROP COLUMN place, DROP COLUMN submitted;
    DROP TABLE service_turns;
    DROP INDEX idx_invocations_by_time, idx_invocations_by_task, idx_history_run,
        idx_waiting_for_waiters, idx_atomic_service_timeline_turn, idx_joins_open,
        idx_broker_queue_hidden, idx_broker_queue_next, idx_broker_queue_of_task,
        idx_trg_runs_open, idx_trg_runs_closed;
    CREATE INDEX idx_invocations_task ON invocations(task_id);
    CREATE INDEX idx_waiting_for_waited_on ON waiting_for(waited_on_id);
    CREATE INDEX idx_joins_state ON joins(state, created_at);
    CREATE INDEX idx_broker_queue_route ON broker_queue(queue_name, priority DESC, id ASC);
    CREATE INDEX idx_broker_queue_task
        ON broker_queue(queue_name, task_id, priority DESC, id ASC);
    CREATE INDEX idx_cc_arg_lookup ON cc_arg_pairs(task_id, arg_key, arg_value);
    CREATE INDEX idx_trg_runs_pending ON trg_trigger_runs(claimed_at)
        WHERE triggered_invocation_id IS NULL AND planned_invocation_id IS NOT NULL;

    INSERT INTO invocations (invocation_id, task_id, call_id, status, created_at, updated_at)
        VALUES ('run', 'rust::shop.pay', 'rust::shop.pay:no_args', 'REGISTERED',
            '2026-01-02T03:04:05Z', '2026-01-02T03:04:05Z');
    INSERT INTO workflow_runs (workflow_id, workflow_type) VALUES ('run', 'rust::shop.pay');
    INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority, reserved_until)
        VALUES ('other', 'rust::shop.pay', 'default', 9, NULL),
            ('run', 'rust::shop.pay', 'default', 0, NULL),
            ('sleeper', 'rust::shop.pay', 'default', 9, now() + interval '1 hour'),
            ('awake', 'rust::shop.pay', 'default', 9, '2026-01-02T03:04:05Z');
    INSERT INTO waiting_for VALUES ('parent', 'run');
    INSERT INTO runner_heartbeats VALUES ('worker', now(), TRUE);
    INSERT INTO atomic_service_timeline (runner_id, start_time, end_time) VALUES
        ('worker', '2026-01-02T03:04:05Z', '2026-01-02T03:04:06Z'),
        ('worker', '2026-01-02T03:04:05Z', '2026-01-02T03:04:07Z');
    INSERT INTO trg_events (event_id, event_code, event_timestamp, event_json) VALUES
        ('hit', 'paid', now(),
         '{"matched_condition_ids":["a"],"triggered_invocation_ids":["b"]}'),
        ('miss', 'paid', now(), '{"matched_condition_ids":[],"triggered_invocation_ids":[]}');
    INSERT INTO joins VALUES
        ('join', 'waiting', '{"members":["one","two"],"finished":["one"]}', now());
    INSERT INTO join_members VALUES ('one', 'join'), ('two', 'join'), ('step:x', 'join');
"#;

/// The indexes and columns of the tables.
async fn shape(f: &Fixture) -> Vec<String> {
    let client = f.db.conn().await.unwrap();
    let rows = client
        .query(
            "SELECT indexname::text FROM pg_indexes WHERE schemaname = current_schema()
             UNION ALL
             SELECT table_name::text || '.' || column_name::text FROM information_schema.columns
             WHERE table_schema = current_schema()",
            &[],
        )
        .await
        .unwrap();
    let mut names: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
    names.sort_unstable();
    names
}

/// A schema of an older version keeps its rows, and gets what the lists need: columns with
/// values for the rows it has, and the indexes.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn an_older_schema_gets_the_columns_and_the_indexes() {
    let f = patient().await;
    let expected = shape(&f).await;
    let client = f.db.conn().await.unwrap();
    client.batch_execute(OLDER).await.unwrap();
    client
        .execute(
            "UPDATE rustvello_schema_version SET version = $1",
            &[&(SCHEMA_DDL_VERSION - 1)],
        )
        .await
        .unwrap();
    let mut args = SerializedArguments::new();
    args.insert("day", "monday");
    args.insert("shop", "7");
    for (name, digest) in args.cc_arg_pairs() {
        client
            .execute(
                "INSERT INTO cc_arg_pairs VALUES ('run', 'rust::shop.pay', $1, $2)",
                &[&name, &digest],
            )
            .await
            .unwrap();
    }
    drop(client);
    assert_ne!(shape(&f).await, expected);
    let f = Fixture {
        db: connect(&dsn(), &f.app, long()).await,
        app: f.app,
        id: f.id,
    };
    assert_eq!(shape(&f).await, expected);

    let task = TaskId::new("shop", "pay");
    let size = PageSize::new(10);
    let runs = f.state().list_workflow_runs(&task, None, size).await;
    let started = runs.unwrap().items[0].started.to_rfc3339();
    assert_eq!(started, "2026-01-02T03:04:05+00:00");
    let flags: Vec<(String, bool, bool)> =
        f.db.conn()
            .await
            .unwrap()
            .query(
                "SELECT event_id, matched, triggered FROM trg_events ORDER BY event_id",
                &[],
            )
            .await
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect();
    let expected = [("hit", true, true), ("miss", false, false)];
    assert_eq!(flags, expected.map(|(id, m, t)| (id.to_owned(), m, t)));
    let turns = f.control().get_atomic_service_timeline().await.unwrap();
    assert_eq!(turns.len(), 1);
    let active = f.control().get_active_runners(3600, Some(true)).await;
    assert_eq!(active.unwrap().len(), 1);

    // The run has its place, among those with just these arguments.
    let control = f.control();
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Argument;
    let newer = InvocationId::from_string("newer");
    for (limit, free) in [(1, false), (2, true)] {
        config.running_concurrency = Some(limit);
        let place = control
            .try_acquire_concurrency_slot(&newer, &task, &config, Some(&args))
            .await;
        assert_eq!(place.unwrap(), free);
    }
    let first = control
        .find_existing(&task, Some(&args), &[Status::Registered])
        .await;
    assert_eq!(first.unwrap().unwrap().as_str(), "run");
    let named = "cc_arg_pairs WHERE invocation_id = 'run' AND place LIKE '0002:%'";
    assert_eq!(f.count(named).await, 2);

    // Somebody waits for the second entry, the third one sleeps, the last one is due.
    let (broker, queues) = (f.broker(), ["default".to_owned()]);
    for expected in [Some("run"), Some("other"), Some("awake"), None] {
        let next = broker.next_delivery(TaskLanguage::Rust, &queues).await;
        let next = next.unwrap().map(|next| next.invocation_id.to_string());
        assert_eq!(next.as_deref(), expected);
    }

    let join = JoinId::from_string("join");
    let last = InvocationId::from_string("two");
    let progress = f.state().record_join_member_final(&join, &last).await;
    assert!(progress.unwrap().unwrap().is_ready());
    assert_eq!(f.state().ready_joins(10).await.unwrap(), [join]);
}

/// Workers that ask at the same moment get different runs, the waited-for ones first, and
/// no one goes away without a run while there is one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "isolated network gate"]
async fn each_waited_run_goes_to_one_worker() {
    const WORKERS: usize = 4;
    let f = patient().await;
    let runs: Vec<InvocationId> = (0..16).map(|_| InvocationId::new()).collect();
    let block = runs.iter().map(submission).collect();
    f.publication().submit_block(block).await.unwrap();
    // The ones that came last.
    let waited = &runs[8..];
    let waiter = InvocationId::new();
    let control = f.control();
    control.set_waiting_for_many(&waiter, waited).await.unwrap();

    let mut taken = Vec::new();
    for _ in 0..runs.len() / WORKERS {
        let workers: Vec<_> = (0..WORKERS)
            .map(|_| {
                let broker = f.broker();
                tokio::spawn(async move {
                    let queues = ["critical".to_owned()];
                    let next = broker.next_delivery(TaskLanguage::Rust, &queues).await;
                    next.unwrap().expect("there are more runs").invocation_id
                })
            })
            .collect();
        for worker in workers {
            taken.push(worker.await.unwrap());
        }
    }
    let set = |ids: &[InvocationId]| ids.iter().cloned().collect::<HashSet<_>>();
    assert_eq!(set(&taken[..8]), set(waited));
    assert_eq!(set(&taken), set(&runs));
}

/// Pages of a store, not only their statements: ids that sort differently by language and
/// by bytes come once each.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn ids_are_sorted_by_their_bytes() {
    let f = Fixture::new().await;
    let sql = "INSERT INTO trg_valid_conditions (valid_condition_id, condition_id, context_json)
         SELECT id, id, '' FROM unnest(ARRAY['b', 'B', 'a-c', 'ab', 'A', '_a']) AS id";
    let client = f.db.conn().await.unwrap();
    client.batch_execute(sql).await.unwrap();
    drop(client);
    let store = PostgresTriggerStore::new(Arc::clone(&f.db));
    let (mut found, mut after) = (Vec::new(), None);
    loop {
        let size = PageSize::new(2);
        let page = store.satisfied_conditions(after.as_ref(), size).await;
        let page = page.unwrap();
        found.extend(page.items.iter().map(ToString::to_string));
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    assert_eq!(found, ["A", "B", "_a", "a-c", "ab", "b"]);
}
