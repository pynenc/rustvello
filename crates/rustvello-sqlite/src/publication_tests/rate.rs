//! Rate limits: one transaction per change, nothing half-written, and a cost that
//! does not depend on the runs that wait. The rules are in the shared suite.

use std::sync::Arc;
use std::time::Duration;

use rusqlite::{params, Connection};
use rustvello_core::broker::Broker;
use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorBlocking, OrchestratorQuery, OrchestratorStatus};
use rustvello_core::publication::{PublicationChange, RuntimePublication, SubmissionPublication};
use rustvello_core::rate::{
    RateKey, RateLimitQuery, RateLimitStore, RateRequest, RatedClaim, RATE_IDLE, RATE_QUEUE,
};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskLanguage};
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::InvocationStatus;

use super::submission;
use crate::broker::SqliteBroker;
use crate::db::trace::{full_reads, plan, Trace};
use crate::db::Database;
use crate::orchestrator::SqliteOrchestrator;
use crate::publication::SqlitePublication;

const HOUR: Duration = Duration::from_secs(3600);

/// One an hour, so nothing gets due during a test.
fn hourly(key: &str) -> RateRequest {
    let submission = submission();
    RateRequest::new(
        RateKey::new(submission.call.task_id, key),
        "",
        RatePolicy::new("1/h".parse().unwrap(), Some(1)).unwrap(),
        submission.route,
    )
}

struct App {
    db: Arc<Database>,
    publication: SqlitePublication,
    broker: SqliteBroker,
    control: SqliteOrchestrator,
    store: Arc<dyn RateLimitStore>,
    worker: RunnerId,
}

impl App {
    fn open(db: Database) -> Self {
        let db = Arc::new(db);
        let control = SqliteOrchestrator::new(Arc::clone(&db));
        Self {
            publication: SqlitePublication::new(Arc::clone(&db)),
            broker: SqliteBroker::new(Arc::clone(&db)),
            store: control.rate_limits().unwrap(),
            control,
            db,
            worker: RunnerId::from_string("worker"),
        }
    }

    fn in_memory() -> Self {
        Self::open(Database::in_memory().unwrap())
    }

    /// Submit a run, in the line of `rate` or as an older version does.
    async fn submit(&self, rate: Option<&RateRequest>) -> InvocationId {
        let submission = SubmissionPublication {
            rate: rate.cloned(),
            ..submission()
        };
        let id = submission.invocation.invocation_id.clone();
        assert!(self.publication.submit(submission).await.unwrap());
        id
    }

    async fn deliver(&self) -> Option<(InvocationId, i64)> {
        let delivery = self
            .broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, "critical")
            .await
            .unwrap()?;
        Some((delivery.invocation_id, delivery.entry.unwrap()))
    }

    async fn claim(
        &self,
        id: &InvocationId,
        entry: Option<i64>,
        rate: &RateRequest,
    ) -> RustvelloResult<bool> {
        let claim = self
            .publication
            .claim_rated(id, &self.worker, entry, rate)
            .await?;
        Ok(matches!(claim, Some(RatedClaim::Started { .. })))
    }

    /// Deliver the next run and claim it.
    async fn start(&self, rate: &RateRequest) -> InvocationId {
        let (id, entry) = self.deliver().await.expect("a run is due");
        assert!(self.claim(&id, Some(entry), rate).await.unwrap());
        id
    }

    async fn change(&self, id: &InvocationId, status: InvocationStatus) -> RustvelloResult<()> {
        self.publication
            .change(id, &self.worker, PublicationChange::Status(status), false)
            .await
            .map(drop)
    }

    /// `(called, waiting)` as stored for a key.
    fn counters(&self, rate: &RateRequest) -> (u32, u64) {
        self.sql(|conn| {
            conn.query_row(
                "SELECT called, waiting FROM rate_limits WHERE task_id = ?1 AND rate_key = ?2",
                params![rate.key.task_id.to_string(), rate.key.key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
    }

    fn sql<T>(&self, run: impl FnOnce(&Connection) -> rusqlite::Result<T>) -> T {
        run(&self.db.conn.lock().unwrap()).unwrap()
    }

    /// Everything a claim or a cancel writes.
    fn contents(&self) -> Vec<String> {
        let mut contents = Vec::new();
        for table in [
            "status_records",
            "invocations",
            "history",
            "broker_queue",
            "broker_reservations",
            "rate_limits",
            "rate_starts",
        ] {
            self.sql(|conn| {
                let mut statement = conn.prepare(&format!("SELECT * FROM {table}"))?;
                let columns = statement.column_count();
                let mut rows = statement.query([])?;
                while let Some(row) = rows.next()? {
                    let values = (0..columns)
                        .map(|column| row.get::<_, rusqlite::types::Value>(column))
                        .collect::<Result<Vec<_>, _>>()?;
                    contents.push(format!("{table} {values:?}"));
                }
                Ok(())
            });
        }
        contents
    }

    /// Add `count` waiting runs, and as many keys that started just now.
    fn add_backlog(&self, rate: &RateRequest, count: u32) {
        let task = rate.key.task_id.to_string();
        let now = chrono::Utc::now();
        self.sql(|conn| {
            conn.execute(
                "INSERT INTO status_records (invocation_id, status, timestamp)
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1)
                 SELECT printf('waiting-%06d', i), 'REGISTERED', ?2 FROM n",
                params![count, now.to_rfc3339()],
            )?;
            conn.execute(
                "INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority,
                                           rate_key, rate_queue, rate_since)
                 SELECT invocation_id, ?1, '~rate', 0, ?2, 'critical', ?3
                 FROM status_records WHERE invocation_id LIKE 'waiting-%'",
                params![task, rate.key.key, now.timestamp_micros()],
            )?;
            conn.execute(
                "UPDATE rate_limits SET waiting = waiting + ?3
                 WHERE task_id = ?1 AND rate_key = ?2",
                params![task, rate.key.key, count],
            )?;
            conn.execute(
                "INSERT INTO rate_limits (task_id, rate_key, label, rate_limit, burst,
                                          next_at, called, waiting)
                 SELECT ?1, invocation_id, '', '1/h', 1, ?2, 0, 0
                 FROM status_records WHERE invocation_id LIKE 'waiting-%'",
                params![task, now.timestamp_micros()],
            )
        });
    }
}

#[test]
fn the_queue_name_in_the_statements_is_the_one_of_the_contract() {
    assert_eq!(RATE_QUEUE, "~rate");
}

/// The statements of everything a limited task and its monitor do, with a backlog
/// of `waiting` runs and as many quiet keys.
async fn statements(app: &App, waiting: u32) -> Vec<(&'static str, Vec<String>)> {
    let rate = hourly("");
    let ids = vec![app.submit(Some(&rate)).await, app.submit(Some(&rate)).await];
    let newcomer = app.submit(None).await;
    app.add_backlog(&rate, waiting);
    let parent = InvocationId::new();
    let queues = ["critical".to_owned()];
    let query = RateLimitQuery::default();
    let of_task = RateLimitQuery {
        task_id: Some(rate.key.task_id.clone()),
        ..query.clone()
    };

    let trace = Trace::start(&app.db);
    let mut all = Vec::new();
    let mut step = |name| all.push((name, trace.take()));
    app.submit(Some(&rate)).await;
    step("submit");
    let block = (0..50)
        .map(|_| SubmissionPublication {
            rate: Some(hourly("block")),
            ..submission()
        })
        .collect();
    app.publication.submit_block(block).await.unwrap();
    step("submit 50");
    assert_eq!(app.start(&rate).await, ids[0]);
    step("deliver and start");
    assert!(!app.claim(&newcomer, None, &rate).await.unwrap());
    step("refuse a newcomer");
    assert!(!app.claim(&ids[1], None, &rate).await.unwrap());
    step("refuse a called run");
    app.change(&ids[1], InvocationStatus::Cancelled)
        .await
        .unwrap();
    step("cancel");
    let waited = app
        .broker
        .deliver_waited(&ids, TaskLanguage::Rust, &queues)
        .await;
    assert!(waited.unwrap().is_none());
    step("deliver waited");
    app.control
        .set_waiting_for_many(&parent, &ids)
        .await
        .unwrap();
    step("wait");
    app.control.get_waited_for(64).await.unwrap();
    step("waited for");
    app.control.get_invocation_statuses(&ids).await.unwrap();
    step("statuses");
    app.control.clear_waiting(&parent).await.unwrap();
    step("stop waiting");
    app.broker.count_invocations(None).await.unwrap();
    app.broker
        .count_invocations_in_queues(&queues, Some(&rate.key.task_id))
        .await
        .unwrap();
    step("count queued");
    assert_eq!(app.store.lines(None, 10).await.unwrap().len(), 2);
    step("lines");
    app.store
        .repair_line(&rate.key, Some(rate.policy))
        .await
        .unwrap();
    step("repair");
    assert_eq!(app.store.forget_idle(RATE_IDLE, 10).await.unwrap(), 0);
    step("forget");
    app.store.list_rate_limits(&query).await.unwrap();
    step("list");
    app.store.list_rate_limits(&of_task).await.unwrap();
    step("list of a task");
    app.store.get_rate_limit(&rate.key).await.unwrap().unwrap();
    step("one key");
    app.store.rate_waits(&ids).await.unwrap();
    step("waits");
    app.store.waiting_by_task(10).await.unwrap();
    step("by task");
    all
}

/// The same statements with 10 and with 100,000 waiting runs, none of which reads
/// a whole table.
#[tokio::test]
async fn cost_does_not_grow_with_the_backlog() {
    let few = statements(&App::in_memory(), 10).await;
    let app = App::in_memory();
    let many = statements(&app, 100_000).await;
    assert_eq!(few, many);

    for (name, statements) in &many {
        let full = full_reads(&app.db, statements);
        let allowed = match *name {
            // From an index in the order of the answer, up to its limit.
            "list" => "SCAN rate_limits USING INDEX idx_rate_limits_backlog",
            "waited for" => "SCAN wf USING COVERING INDEX idx_waiting_for_waited_on",
            // Only the keys that have a line are in this index.
            "by task" => "SCAN rate_limits USING INDEX idx_rate_limits_line",
            _ => "none",
        };
        assert!(
            full.iter().all(|step| step.starts_with(allowed)),
            "{name}: {full:?}"
        );
        // The lists come from their index in order: a sort reads every key first.
        if name.starts_with("list") {
            for statement in statements {
                let steps = plan(&app.db, statement);
                assert!(
                    !steps
                        .iter()
                        .any(|step| step.contains("TEMP B-TREE FOR ORDER BY")),
                    "{name}: {steps:?}"
                );
            }
        }
        // Waiting runs share one queue name: an index that starts with it would
        // read those of every other key.
        for statement in statements
            .iter()
            .filter(|text| text.contains("rate_key = ?2"))
        {
            let steps = plan(&app.db, statement);
            assert!(
                !steps.iter().any(|step| step.contains("(queue_name=?")),
                "{name}: {steps:?}"
            );
        }
    }

    let count = |name: &str| {
        let (_, statements) = many.iter().find(|(other, _)| *other == name).unwrap();
        statements.len()
    };
    // Delivery is 5 of them, calling the next run 3.
    assert_eq!(count("deliver and start"), 5 + 10 + 3);
    assert_eq!(count("deliver waited"), 1);
    // Joining and calling once per key, not once per run.
    let one_run = count("submit") - 3; // begin, join, commit
    assert_eq!(count("submit 50"), 3 + 50 * one_run + 3);
}

/// A run without a limit runs no statement on the tables of the limits.
#[tokio::test]
async fn work_without_a_limit_costs_nothing_more() {
    let app = App::in_memory();
    let trace = Trace::start(&app.db);
    let id = app.submit(None).await;
    let (delivered, entry) = app.deliver().await.unwrap();
    assert_eq!(delivered, id);
    let before_claim = trace.take();
    app.publication
        .claim_delivered(&id, &app.worker, entry)
        .await
        .unwrap()
        .unwrap();
    let claim = trace.take();
    // Begin, read and write the status, its copy, history, queue, commit.
    assert_eq!(claim.len(), 7, "{claim:#?}");
    app.change(&id, InvocationStatus::Running).await.unwrap();
    let rest = trace.take();
    for statement in [before_claim, claim, rest].concat() {
        for table in ["rate_limits", "rate_starts"] {
            assert!(!statement.contains(table), "{statement}");
        }
    }
}

/// A failure at any write of a start, a refusal or a cancel, as a kill there,
/// leaves everything as it was; the next try succeeds.
#[tokio::test]
async fn a_failed_write_changes_nothing() {
    let claim = [
        "INSERT ON rate_limits",
        "UPDATE ON status_records",
        "UPDATE ON invocations",
        "INSERT ON history",
        "DELETE ON broker_queue",
        "INSERT ON rate_starts",
        "UPDATE ON broker_queue",
        "INSERT ON broker_reservations",
        "UPDATE ON rate_limits",
    ];
    let refusal = ["INSERT ON rate_limits", "UPDATE ON broker_queue"];
    let cancel = [
        "UPDATE ON status_records",
        "INSERT ON history",
        "DELETE ON broker_queue",
        "UPDATE ON rate_limits",
        "UPDATE ON broker_queue",
        "INSERT ON broker_reservations",
    ];
    let cases = [
        ("claim", claim.as_slice()),
        ("refusal", refusal.as_slice()),
        ("cancel", cancel.as_slice()),
    ];
    for (operation, writes) in cases {
        for write in writes {
            let app = App::in_memory();
            let rate = hourly("");
            let ids = [app.submit(Some(&rate)).await, app.submit(Some(&rate)).await];
            let newcomer = app.submit(None).await;
            let before = app.contents();
            app.sql(|conn| {
                conn.execute_batch(&format!(
                    "CREATE TRIGGER reject BEFORE {write}
                     BEGIN SELECT RAISE(ABORT, 'injected'); END"
                ))
            });
            let run = || async {
                match operation {
                    "claim" => app.claim(&ids[0], None, &rate).await.map(|started| {
                        assert!(started);
                    }),
                    "refusal" => app.claim(&newcomer, None, &rate).await.map(|started| {
                        assert!(!started);
                    }),
                    _ => app.change(&ids[0], InvocationStatus::Cancelled).await,
                }
            };
            assert!(run().await.is_err(), "{operation}, {write}");
            assert_eq!(app.contents(), before, "{operation}, {write}");
            app.sql(|conn| conn.execute_batch("DROP TRIGGER reject"));
            run().await.unwrap();
            let line = match operation {
                "refusal" => (1, 2),
                _ => (1, 0),
            };
            assert_eq!(app.counters(&rate), line, "{operation}, {write}");
        }
    }
}

/// Runs whose task got other key arguments leave the old line, which goes on.
#[tokio::test]
async fn a_changed_key_moves_the_run_to_its_new_line() {
    let app = App::in_memory();
    let (old, new) = (hourly("old"), hourly("new"));
    let ids = [
        app.submit(Some(&old)).await,
        app.submit(Some(&old)).await,
        app.submit(Some(&old)).await,
    ];
    let (called, entry) = app.deliver().await.unwrap();
    assert_eq!(called, ids[0]);
    assert!(app.claim(&called, Some(entry), &new).await.unwrap());
    assert_eq!(app.counters(&old), (1, 1));
    assert_eq!(app.counters(&new), (0, 0));

    // A waiting one, and the new key has no start left.
    assert!(!app.claim(&ids[2], None, &new).await.unwrap());
    assert_eq!(app.counters(&old), (1, 0));
    assert_eq!(app.counters(&new), (1, 0));
    let waits = app.store.rate_waits(&ids).await.unwrap();
    let keys: Vec<_> = waits.iter().map(|wait| wait.key.key.as_str()).collect();
    assert_eq!(keys, ["old", "new"]);
}

/// A run queued twice is in the line once.
#[tokio::test]
async fn a_second_queue_entry_is_dropped() {
    let app = App::in_memory();
    let rate = hourly("");
    let ids = [app.submit(Some(&rate)).await, app.submit(Some(&rate)).await];
    let task = &rate.key.task_id;
    for id in &ids {
        app.broker
            .route_invocation_with_options(id, Some(task), "critical", 9.0)
            .await
            .unwrap();
    }
    for id in &ids {
        let (delivered, entry) = app.deliver().await.unwrap();
        assert_eq!(delivered, *id);
        let started = app.claim(id, Some(entry), &rate).await.unwrap();
        assert_eq!(started, *id == ids[0]);
    }
    assert_eq!(app.counters(&rate), (1, 0));
    let entries: i64 =
        app.sql(|conn| conn.query_row("SELECT COUNT(*) FROM broker_queue", [], |row| row.get(0)));
    assert_eq!(entries, 1);
}

#[tokio::test]
async fn a_purge_empties_the_lines() {
    let app = App::in_memory();
    let rate = hourly("");
    for _ in 0..3 {
        app.submit(Some(&rate)).await;
    }
    app.start(&rate).await;
    app.broker.purge(Some(&rate.key.task_id)).await.unwrap();
    assert_eq!(app.counters(&rate), (0, 0));
    assert!(app.store.lines(None, 10).await.unwrap().is_empty());
    let view = app.store.get_rate_limit(&rate.key).await.unwrap().unwrap();
    assert_eq!(view.remaining, 0, "a purge allows no extra start");

    let left = app.submit(Some(&rate)).await;
    app.submit(Some(&rate)).await;
    app.control.remove_invocation(&left).await.unwrap();
    assert_eq!(app.counters(&rate), (1, 0));
    app.control.purge().await.unwrap();
    assert!(app.store.get_rate_limit(&rate.key).await.unwrap().is_none());
    let entries: i64 =
        app.sql(|conn| conn.query_row("SELECT COUNT(*) FROM broker_queue", [], |row| row.get(0)));
    assert_eq!(entries, 0);
}

/// The queue table and the statements of version 0.16.
const OLD_QUEUE: &str = "
    CREATE TABLE broker_queue (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        invocation_id TEXT NOT NULL,
        task_id TEXT,
        queue_name TEXT NOT NULL,
        priority REAL NOT NULL,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
    INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority)
    VALUES ('old-run', 'rust::publication.work', 'critical', 8.0);
";

/// A file of version 0.16 opens with its queue, and a worker of that version goes
/// on beside the new ones. It takes the called run; the repair calls the next.
#[tokio::test]
async fn an_older_file_and_an_older_worker() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.db");
    let older = Connection::open(dir.path().join("app_test.db")).unwrap();
    older.execute_batch(OLD_QUEUE).unwrap();
    let app = App::open(Database::open(&path, "test").unwrap());
    let (id, entry) = app.deliver().await.unwrap();
    assert_eq!(id.as_str(), "old-run");
    app.sql(|conn| conn.execute("DELETE FROM broker_queue WHERE id = ?1", [entry]));

    let rate = hourly("");
    let ids = [app.submit(Some(&rate)).await, app.submit(Some(&rate)).await];
    let next = "SELECT q.invocation_id FROM broker_queue q
         LEFT JOIN broker_reservations r ON r.queue_id = q.id
         WHERE q.queue_name = 'critical' AND (r.queue_id IS NULL OR r.expires_at_ms <= ?1)
         ORDER BY q.priority DESC, q.id ASC LIMIT 1";
    let now = chrono::Utc::now().timestamp_millis();
    let taken: String = older.query_row(next, [now], |row| row.get(0)).unwrap();
    assert_eq!(taken, ids[0].as_str());
    older
        .execute(
            "UPDATE status_records SET status = 'PENDING', runner_id = 'older'
             WHERE invocation_id = ?1",
            [&taken],
        )
        .unwrap();
    older
        .execute(
            "DELETE FROM broker_queue WHERE invocation_id = ?1",
            [&taken],
        )
        .unwrap();
    // And one it submits, which stands in no line.
    older
        .execute(
            "INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority)
             VALUES ('new-run', 'rust::publication.work', 'critical', 8.0)",
            [],
        )
        .unwrap();
    assert_eq!(app.counters(&rate), (1, 1), "it does not know of the line");

    app.store
        .repair_line(&rate.key, Some(rate.policy))
        .await
        .unwrap();
    assert_eq!(app.counters(&rate), (1, 0));
    let waits = app.store.rate_waits(&ids).await.unwrap();
    assert_eq!(waits.len(), 1);
    assert_eq!(waits[0].invocation_id, ids[1]);
    assert!(waits[0].due.is_some(), "called");
}

/// Maintenance drops runs that ended without leaving the line, and brings
/// forward a called one that is due later than its place.
#[tokio::test]
async fn a_repair_drops_ended_runs_and_brings_the_called_one_forward() {
    let app = App::in_memory();
    let rate = hourly("");
    let mut ids = Vec::new();
    for _ in 0..4 {
        ids.push(app.submit(Some(&rate)).await);
    }
    app.sql(|conn| {
        conn.execute(
            "UPDATE status_records SET status = 'CANCELLED' WHERE invocation_id IN (?1, ?2)",
            [ids[0].as_str(), ids[2].as_str()],
        )
    });
    let repair = || app.store.repair_line(&rate.key, Some(rate.policy));
    repair().await.unwrap();
    assert_eq!(app.counters(&rate), (1, 1));

    let later = chrono::Utc::now().timestamp_millis() + 2 * HOUR.as_millis() as i64;
    app.sql(|conn| conn.execute("UPDATE broker_reservations SET expires_at_ms = ?1", [later]));
    assert!(app.deliver().await.is_none());
    repair().await.unwrap();
    assert_eq!(app.start(&rate).await, ids[1]);
}
