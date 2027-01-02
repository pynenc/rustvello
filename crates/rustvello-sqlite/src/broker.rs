use std::cmp::Reverse;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::DateTime;
use rusqlite::{params, OptionalExtension, Transaction};

use rustvello_core::broker::{
    validate_routing, Broker, DeliveredRun, Delivery, QueuedRun, DEFAULT_QUEUE,
};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::rate::RATE_QUEUE;
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::db::{blocking, id_list, lock_err, sql_err, Database};
use crate::orchestrator::rate::remove_entries;
use crate::page::limit;
use crate::runs;

/// SQLite-backed broker with atomic named-queue priority retrieval.
pub struct SqliteBroker {
    db: Arc<Database>,
    reservation_lease: Duration,
}

impl SqliteBroker {
    pub fn new(db: Arc<Database>) -> Self {
        Self {
            db,
            reservation_lease: Duration::from_secs(60),
        }
    }

    /// Set the durable dequeue lease (100ms..=1h; default 60s).
    ///
    /// All consumers should use the same setting. The SQLite orchestrator
    /// acknowledges delivery atomically when Pending commits. Without that
    /// acknowledgment, a later broker poll redelivers after this wall-clock
    /// lease expires. Lease expiry never changes invocation status or owner.
    pub fn with_reservation_lease(mut self, lease: Duration) -> RustvelloResult<Self> {
        if !(Duration::from_millis(100)..=Duration::from_secs(3600)).contains(&lease) {
            return Err(RustvelloError::Configuration {
                message: "SQLite reservation lease must be between 100ms and 1h".into(),
            });
        }
        self.reservation_lease = lease;
        Ok(self)
    }

    /// Hand out the first entry of `queue` that fits.
    async fn reserve(&self, queue: &str, wanted: Wanted) -> RustvelloResult<Option<Delivery>> {
        validate_routing(queue, 0.0)?;
        let queue = queue.to_owned();
        let lease = self.reservation_lease;
        self.db
            .write(move |tx| {
                let head = claim(tx, lease, || queue_head(tx, &queue, &wanted))?;
                Ok(head.map(Head::delivery))
            })
            .await
    }
}

/// What a worker takes out of a queue.
enum Wanted {
    Any,
    Task(String),
    Language(TaskLanguage),
}

/// The entry that is next.
struct Head {
    entry: i64,
    invocation_id: InvocationId,
    priority: f64,
}

impl Head {
    fn lease(&self, tx: &Transaction<'_>, lease: Duration) -> RustvelloResult<()> {
        tx.prepare_cached(
            "INSERT INTO broker_reservations (queue_id, expires_at_ms) VALUES (?1, ?2)
             ON CONFLICT(queue_id) DO UPDATE SET expires_at_ms = excluded.expires_at_ms",
        )
        .map_err(sql_err)?
        .execute(params![self.entry, not_before_ms(lease)])
        .map_err(sql_err)?;
        Ok(())
    }

    fn delivery(self) -> Delivery {
        Delivery::new(self.invocation_id, Some(self.entry))
    }
}

/// Hidden entries that came due and that one look shows at most.
const MOST_SHOWN: usize = 128;

/// Looks of one claim: with the entries that came due after a long stop of all workers
/// it does not show them all in one transaction.
const MOST_LOOKS: usize = 16;

/// Show the entries that are due since the last claim (`hidden_until`), the first due
/// one first. Returns whether there can be more. Their rows in `broker_reservations`
/// stay: they say that the time is over, which is right too.
fn show_due(tx: &Transaction<'_>, now: i64) -> RustvelloResult<bool> {
    let shown = tx
        .prepare_cached(
            "UPDATE broker_queue SET hidden_until = NULL WHERE id IN (
                 SELECT id FROM broker_queue WHERE hidden_until <= ?1
                 ORDER BY hidden_until LIMIT ?2)",
        )
        .map_err(sql_err)?
        .execute(params![now, limit(MOST_SHOWN)])
        .map_err(sql_err)?;
    Ok(shown == MOST_SHOWN)
}

/// Lease what `find` finds among the entries that are due.
fn claim(
    tx: &Transaction<'_>,
    lease: Duration,
    find: impl Fn() -> RustvelloResult<Option<Head>>,
) -> RustvelloResult<Option<Head>> {
    let now = chrono::Utc::now().timestamp_millis();
    for _ in 0..MOST_LOOKS {
        let has_more = show_due(tx, now)?;
        if let Some(head) = find()? {
            head.lease(tx, lease)?;
            return Ok(Some(head));
        }
        if !has_more {
            break;
        }
    }
    Ok(None)
}

/// Entries of ended or taken runs that one look removes at most.
const MOST_REMOVED: usize = 128;

/// The first entry of `queue` (?1) that is due and fits `filter`, where ?2 is `value`. An
/// entry whose run was taken or has ended, published twice, is removed when its turn
/// comes: it would be handed out for ever.
fn head(
    tx: &Transaction<'_>,
    queue: &str,
    filter: &str,
    value: &str,
) -> RustvelloResult<Option<Head>> {
    let sql = format!(
        "SELECT q.id, q.invocation_id, q.priority,
             COALESCE(s.status IN ('REGISTERED', 'RETRY', 'REROUTED'), 1)
         FROM broker_queue q
         LEFT JOIN status_records s ON s.invocation_id = q.invocation_id
         WHERE q.queue_name = ?1 AND q.hidden_until IS NULL AND {filter}
         ORDER BY q.priority DESC, q.id LIMIT 1"
    );
    for _ in 0..MOST_REMOVED {
        let found = tx
            .prepare_cached(&sql)
            .map_err(sql_err)?
            .query_row([queue, value], |row| {
                let head = Head {
                    entry: row.get(0)?,
                    invocation_id: InvocationId::from_string(row.get::<_, String>(1)?),
                    priority: row.get(2)?,
                };
                Ok((head, row.get::<_, bool>(3)?))
            })
            .optional()
            .map_err(sql_err)?;
        match found {
            Some((dead, false)) => remove_entries(tx, "id = ?1", [dead.entry])?,
            found => return Ok(found.map(|(head, _)| head)),
        }
    }
    Ok(None)
}

/// The language of an entry, in the words of `idx_broker_queue_next`: SQLite uses an
/// index of an expression only for the same one. An entry without a task is Rust work.
const LANGUAGE: &str = "COALESCE(substr(q.task_id, 1, instr(q.task_id, '::') - 1), 'rust')";

fn queue_head(tx: &Transaction<'_>, queue: &str, wanted: &Wanted) -> RustvelloResult<Option<Head>> {
    let of_language =
        |language: &TaskLanguage| head(tx, queue, &format!("{LANGUAGE} = ?2"), language.as_str());
    match wanted {
        Wanted::Any => first(TaskLanguage::ALL.iter().map(of_language)),
        Wanted::Task(task) => head(tx, queue, "q.task_id = ?2", task),
        Wanted::Language(language) => of_language(language),
    }
}

/// The one of `heads` that is next.
fn first(
    heads: impl Iterator<Item = RustvelloResult<Option<Head>>>,
) -> RustvelloResult<Option<Head>> {
    let place = |head: &Head| (head.priority, Reverse(head.entry));
    let mut first: Option<Head> = None;
    for head in heads {
        let is_first = |head: &Head| {
            first
                .as_ref()
                .is_none_or(|first| place(head) > place(first))
        };
        if let Some(head) = head?.filter(is_first) {
            first = Some(head);
        }
    }
    Ok(first)
}

/// The first of the runs in `queues` that somebody waits for, in any of them. One search
/// per queue, in the index of these runs only. A run in the line of a rate limit is not
/// among them: it comes when it is called.
fn waited_head(
    tx: &Transaction<'_>,
    queues: &[String],
    language: TaskLanguage,
) -> RustvelloResult<Option<Head>> {
    let filter = "q.waited = ?2 AND q.rate_key IS NULL AND NOT EXISTS (
        SELECT 1 FROM waiting_for w WHERE w.waiter_id = q.invocation_id)";
    let of_queue = |queue: &String| head(tx, queue, filter, language.as_str());
    first(queues.iter().map(of_queue))
}

/// What the worker needs to start the run, if this file has it.
fn delivered_run(tx: &Transaction<'_>, id: &InvocationId) -> RustvelloResult<Option<DeliveredRun>> {
    let Some(invocation) = runs::invocations(tx, std::slice::from_ref(id))?.pop() else {
        return Ok(None);
    };
    let calls = runs::calls(tx, std::slice::from_ref(&invocation.call_id))?.pop();
    let retries = runs::retries(tx, id.as_str())?;
    Ok(calls.map(|call| DeliveredRun {
        invocation,
        call,
        retries,
    }))
}

/// Wall-clock milliseconds at which a delayed entry becomes deliverable.
pub(crate) fn not_before_ms(delay: Duration) -> i64 {
    let delay = i64::try_from(delay.as_millis()).unwrap_or(i64::MAX);
    chrono::Utc::now().timestamp_millis().saturating_add(delay)
}

#[async_trait]
impl Broker for SqliteBroker {
    fn backend_name(&self) -> &'static str {
        "SQLite"
    }

    fn publication_domain(&self) -> Option<rustvello_core::publication::PublicationDomain> {
        Some(Arc::clone(&self.db.domain))
    }

    async fn route_invocation_with_options(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
    ) -> RustvelloResult<()> {
        validate_routing(queue_name, priority)?;
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        let task_id = task_id.map(ToString::to_string);
        let queue_name = queue_name.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority) \
                 VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![invocation_id.as_str(), task_id, queue_name, priority],
            )
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    fn supports_delayed_delivery(&self) -> bool {
        true
    }

    /// The entry is inserted with a delivery lease that nobody holds and that
    /// expires at the not-before time, so retrieval and counts skip it until
    /// then. Both rows commit in one transaction in the database file.
    async fn route_invocation_after(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
        delay: Duration,
    ) -> RustvelloResult<()> {
        validate_routing(queue_name, priority)?;
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        let task_id = task_id.map(ToString::to_string);
        let queue_name = queue_name.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = rusqlite::Transaction::new_unchecked(
                &conn,
                rusqlite::TransactionBehavior::Immediate,
            )
            .map_err(sql_err)?;
            tx.execute(
                "INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority) \
                 VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![invocation_id.as_str(), task_id, queue_name, priority],
            )
            .map_err(sql_err)?;
            let row_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO broker_reservations (queue_id, expires_at_ms) VALUES (?1, ?2)",
                rusqlite::params![row_id, not_before_ms(delay)],
            )
            .map_err(sql_err)?;
            tx.commit().map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn route_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        self.route_invocation_with_options(invocation_id, None, DEFAULT_QUEUE, 0.0)
            .await
    }

    async fn route_invocation_for_task(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
    ) -> RustvelloResult<()> {
        self.route_invocation_with_options(invocation_id, Some(task_id), DEFAULT_QUEUE, 0.0)
            .await
    }

    async fn retrieve_invocation_from_queue(
        &self,
        queue_name: &str,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        let wanted = task_id.map_or(Wanted::Any, |task| Wanted::Task(task.to_string()));
        let delivery = self.reserve(queue_name, wanted).await?;
        Ok(delivery.map(|delivery| delivery.invocation_id))
    }

    async fn retrieve_invocation(
        &self,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.retrieve_invocation_from_queue(DEFAULT_QUEUE, task_id)
            .await
    }

    async fn retrieve_invocation_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<InvocationId>> {
        let delivery = self
            .deliver_for_language_from_queue(language, queue_name)
            .await?;
        Ok(delivery.map(|delivery| delivery.invocation_id))
    }

    async fn deliver_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<Delivery>> {
        self.reserve(queue_name, Wanted::Language(language)).await
    }

    fn picks_next(&self) -> bool {
        true
    }

    async fn next_delivery(
        &self,
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        for queue in queues {
            validate_routing(queue, 0.0)?;
        }
        let queues = queues.to_vec();
        let lease = self.reservation_lease;
        self.db
            .write(move |tx| {
                let next = || -> RustvelloResult<Option<Head>> {
                    let mut next = waited_head(tx, &queues, language)?;
                    for queue in &queues {
                        if next.is_some() {
                            break;
                        }
                        next = queue_head(tx, queue, &Wanted::Language(language))?;
                    }
                    Ok(next)
                };
                let Some(head) = claim(tx, lease, next)? else {
                    return Ok(None);
                };
                let run = delivered_run(tx, &head.invocation_id)?;
                let delivery = head.delivery();
                Ok(Some(match run {
                    Some(run) => delivery.with_run(run),
                    None => delivery,
                }))
            })
            .await
    }

    async fn queued_runs(&self, ids: &[InvocationId]) -> RustvelloResult<Option<Vec<QueuedRun>>> {
        let db = Arc::clone(&self.db);
        let ids = id_list(ids)?;
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut entries = conn
                .prepare_cached(
                    "SELECT invocation_id, id, queue_name, priority, hidden_until FROM broker_queue
                     WHERE invocation_id IN (SELECT value FROM json_each(?1)) AND queue_name <> ?2",
                )
                .map_err(sql_err)?;
            let runs = entries
                .query_map(params![ids, RATE_QUEUE], |row| {
                    let due: Option<i64> = row.get(4)?;
                    Ok(QueuedRun {
                        invocation_id: InvocationId::from_string(row.get::<_, String>(0)?),
                        place: format!("{:020}", row.get::<_, i64>(1)?),
                        queue: row.get(2)?,
                        priority: row.get(3)?,
                        due: due.and_then(DateTime::from_timestamp_millis),
                    })
                })
                .and_then(Iterator::collect)
                .map_err(sql_err)?;
            Ok(Some(runs))
        })
        .await
    }

    async fn ping(&self) -> RustvelloResult<()> {
        self.db.ping().await
    }

    fn delivers_waited(&self) -> bool {
        true
    }

    /// One statement picks the entry and takes the lease.
    async fn deliver_waited(
        &self,
        ids: &[InvocationId],
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        for queue in queues {
            validate_routing(queue, 0.0)?;
        }
        if ids.is_empty() || queues.is_empty() {
            return Ok(None);
        }
        let db = Arc::clone(&self.db);
        let ids = id_list(ids)?;
        let queues =
            serde_json::to_string(queues).map_err(|error| RustvelloError::Serialization {
                message: error.to_string(),
            })?;
        let language = language.to_string();
        let lease_ms = self.reservation_lease.as_millis() as i64;
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let now = chrono::Utc::now().timestamp_millis();
            // CROSS JOIN fixes the order: the ids first. Read to the end, so that
            // the statement's own transaction commits before the answer.
            let delivered = conn
                .prepare_cached(
                    "INSERT INTO broker_reservations (queue_id, expires_at_ms)
                     SELECT q.id, ?5 FROM json_each(?1) w
                     CROSS JOIN broker_queue q ON q.invocation_id = w.value
                     WHERE q.queue_name IN (SELECT value FROM json_each(?2))
                       AND ((q.task_id IS NULL AND ?3 = 'rust') OR q.task_id LIKE ?3 || '::%')
                       AND (q.hidden_until IS NULL OR q.hidden_until <= ?4)
                       AND NOT EXISTS (SELECT 1 FROM status_records s
                            WHERE s.invocation_id = q.invocation_id
                              AND s.status NOT IN ('REGISTERED', 'RETRY', 'REROUTED'))
                     ORDER BY q.priority DESC, q.id LIMIT 1
                     ON CONFLICT (queue_id) DO UPDATE SET expires_at_ms = excluded.expires_at_ms
                     RETURNING queue_id,
                         (SELECT invocation_id FROM broker_queue WHERE id = queue_id)",
                )
                .map_err(sql_err)?
                .query_map(
                    rusqlite::params![ids, queues, language, now, now + lease_ms],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
                )
                .map_err(sql_err)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(sql_err)?;
            Ok(delivered
                .into_iter()
                .next()
                .map(|(entry, id)| Delivery::new(InvocationId::from_string(id), Some(entry))))
        })
        .await
    }

    async fn retrieve_invocation_for_language(
        &self,
        language: TaskLanguage,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.retrieve_invocation_for_language_from_queue(language, DEFAULT_QUEUE)
            .await
    }

    async fn count_invocations_in_queues(
        &self,
        queue_names: &[String],
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<usize> {
        for queue_name in queue_names {
            validate_routing(queue_name, 0.0)?;
        }
        let db = Arc::clone(&self.db);
        let queue_names = queue_names.to_vec();
        let task_id = task_id.map(ToString::to_string);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            // Every queue a user can name sorts before the one of runs that wait
            // for their rate, which are not queued.
            let (queue_filter, queues) = if queue_names.is_empty() {
                ("q.queue_name < ?1", vec![RATE_QUEUE.to_owned()])
            } else {
                ("q.queue_name = ?1", queue_names)
            };
            let task_filter = if task_id.is_some() {
                "q.task_id = ?2"
            } else {
                "?2 IS NULL"
            };
            let those = |due: &str| {
                format!(
                    "(SELECT COUNT(*) FROM broker_queue q
                      WHERE {queue_filter} AND {task_filter} AND {due}
                        AND NOT EXISTS (SELECT 1 FROM status_records s
                            WHERE s.invocation_id = q.invocation_id
                              AND s.status NOT IN ('REGISTERED', 'RETRY', 'REROUTED')))"
                )
            };
            // Apart, as each has its index: those that a claim can take, and those that
            // came due since the last claim.
            let sql = format!(
                "SELECT {} + {}",
                those("q.hidden_until IS NULL"),
                those("q.hidden_until <= ?3")
            );
            let mut statement = conn.prepare_cached(&sql).map_err(sql_err)?;
            let now = chrono::Utc::now().timestamp_millis();
            let mut count = 0i64;
            for queue in queues {
                count += statement
                    .query_row(rusqlite::params![queue, task_id, now], |row| {
                        row.get::<_, i64>(0)
                    })
                    .map_err(sql_err)?;
            }
            Ok(count as usize)
        })
        .await
    }

    async fn count_invocations(&self, task_id: Option<&TaskId>) -> RustvelloResult<usize> {
        self.count_invocations_in_queues(&[], task_id).await
    }

    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let task_id = task_id.map(ToString::to_string);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = rusqlite::Transaction::new_unchecked(
                &conn,
                rusqlite::TransactionBehavior::Immediate,
            )
            .map_err(sql_err)?;
            // The lines of rate limits are empty then. `next_at` stays: a purge
            // allows no extra start.
            for (all, of_task) in [
                (
                    "DELETE FROM broker_queue",
                    "DELETE FROM broker_queue WHERE task_id = ?1",
                ),
                (
                    "UPDATE rate_limits SET called = 0, waiting = 0
                     WHERE called + waiting > 0",
                    "UPDATE rate_limits SET called = 0, waiting = 0
                     WHERE called + waiting > 0 AND task_id = ?1",
                ),
            ] {
                let done = match &task_id {
                    Some(task_id) => tx.execute(of_task, [task_id]),
                    None => tx.execute(all, []),
                };
                done.map_err(sql_err)?;
            }
            tx.commit().map_err(sql_err)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn file_lock_errors_are_visible_and_app_local() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("backend.db");
        let locked = Database::open(&path, "a").unwrap();
        let same_app = Arc::new(Database::open(&path, "a").unwrap());
        let other_app = Arc::new(Database::open(&path, "b").unwrap());
        same_app
            .conn
            .lock()
            .unwrap()
            .busy_timeout(std::time::Duration::from_millis(20))
            .unwrap();
        locked
            .conn
            .lock()
            .unwrap()
            .execute_batch("BEGIN IMMEDIATE")
            .unwrap();

        let same = SqliteBroker::new(Arc::clone(&same_app));
        let other = SqliteBroker::new(Arc::clone(&other_app));
        let id = InvocationId::new();
        let task = TaskId::new("locked", "task");
        assert!(same.route_invocation(&id).await.is_err());
        assert!(same.retrieve_invocation(None).await.is_err());
        assert!(same.retrieve_invocation(Some(&task)).await.is_err());
        assert!(same
            .retrieve_invocation_for_language(TaskLanguage::Rust)
            .await
            .is_err());
        other.route_invocation(&id).await.unwrap();
        assert_eq!(
            other.retrieve_invocation(None).await.unwrap(),
            Some(id.clone())
        );

        locked
            .conn
            .lock()
            .unwrap()
            .execute_batch("ROLLBACK")
            .unwrap();
        same.route_invocation(&id).await.unwrap();
        assert_eq!(same.retrieve_invocation(None).await.unwrap(), Some(id));
        drop((same, other, same_app, other_app, locked));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
