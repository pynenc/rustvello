//! PostgreSQL-backed [`Broker`] implementation.

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use tokio_postgres::{types::ToSql, Row};

use rustvello_core::broker::{validate_routing, Broker, DeliveredRun, Delivery, DEFAULT_QUEUE};
use rustvello_core::error::RustvelloResult;
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::bounded::Step;
use crate::db::Database;
use crate::orchestrator::rate::Leaving;
use crate::page::{limit, value, Query};
use crate::runs::{read_call, read_invocation, CALL, INVOCATION, INVOCATION_COLUMNS};

/// Show the entries that are due since the last claim, the first due one first, at most
/// `$1`. An entry with a `reserved_until` is in no index of the claims, so a claim reads
/// none of the runs that sleep. Another worker shows the locked ones right now.
///
/// It commits alone, before the claim: a worker that dies between the two leaves entries
/// that are due, and every worker can take them. `now()`, as the server searches an index
/// only for a time that stands still.
pub(crate) const SHOW_DUE: &str =
    "UPDATE broker_queue SET reserved_until=NULL WHERE id = ANY(ARRAY(\
       SELECT id FROM broker_queue WHERE reserved_until <= now() \
       ORDER BY reserved_until LIMIT $1 FOR UPDATE SKIP LOCKED)) RETURNING 1";

/// Entries that one look shows at most.
const MOST_SHOWN: usize = 128;

/// Looks of one claim: with the entries that came due after a long stop of all workers
/// it does not show them all before it answers.
const MOST_LOOKS: usize = 16;

/// The language of an entry, in the words of `idx_broker_queue_next`: the server uses an
/// index of an expression only for the same one. An entry without a task is Rust work.
const LANGUAGE: &str = "COALESCE(split_part(q.task_id, '::', 1), 'rust')";

/// Lease, for `$1` milliseconds, the first entry of queue `$2` that is due and fits
/// `filter`, which has the value `$3`.
pub(crate) fn take(filter: &str) -> String {
    format!(
        "UPDATE broker_queue SET reserved_until=clock_timestamp() + $1 * interval '1 millisecond' \
         WHERE id = (\
           SELECT q.id FROM broker_queue q \
           WHERE q.queue_name=$2 AND q.reserved_until IS NULL AND {filter} \
           ORDER BY q.priority DESC, q.id LIMIT 1 FOR UPDATE SKIP LOCKED\
         ) RETURNING invocation_id, id"
    )
}

/// The same for an entry of any of the languages `$3`: one search for each, then the
/// first ones are locked one at a time as in [`DELIVER_WAITED`].
pub(crate) fn take_any() -> String {
    format!(
        "UPDATE broker_queue SET reserved_until=clock_timestamp() + $1 * interval '1 millisecond' \
         WHERE id = (\
           SELECT free.id FROM (\
             SELECT e.id, e.priority FROM unnest($3::text[]) AS l(name) CROSS JOIN LATERAL (\
               SELECT q.id, q.priority FROM broker_queue q \
               WHERE q.queue_name=$2 AND q.reserved_until IS NULL AND {LANGUAGE}=l.name \
               ORDER BY q.priority DESC, q.id LIMIT 32) e \
             ORDER BY e.priority DESC, e.id) due \
           CROSS JOIN LATERAL (\
             SELECT q.id FROM broker_queue q WHERE q.id=due.id AND q.reserved_until IS NULL \
             FOR UPDATE SKIP LOCKED) free \
           ORDER BY due.priority DESC, due.id LIMIT 1\
         ) RETURNING invocation_id, id"
    )
}

/// Lease one of the runs `$1`: the first that is due, by priority, then age.
///
/// One index lookup per id finds the entries, however long the queues are. They
/// are locked one at a time in their order until one is free, so other workers
/// are not kept from the rest.
pub(crate) const DELIVER_WAITED: &str =
    "UPDATE broker_queue SET reserved_until=clock_timestamp() + $5 * interval '1 millisecond' WHERE id = (\
       SELECT due.id FROM (\
         SELECT e.id, e.priority FROM unnest($1::text[]) AS w(id) CROSS JOIN LATERAL (\
           SELECT q.id, q.priority FROM broker_queue q WHERE q.invocation_id=w.id \
             AND (q.queue_name = ANY($2::text[])) IS TRUE \
             AND (q.reserved_until IS NULL OR q.reserved_until <= clock_timestamp()) \
             AND ((q.task_id IS NULL AND $3::text = 'rust') OR q.task_id LIKE $4::text) LIMIT 1) e \
         ORDER BY e.priority DESC, e.id) due \
       CROSS JOIN LATERAL (\
         SELECT q.id FROM broker_queue q WHERE q.id=due.id \
           AND (q.reserved_until IS NULL OR q.reserved_until <= clock_timestamp()) \
         FOR UPDATE SKIP LOCKED) free \
       ORDER BY due.priority DESC, due.id LIMIT 1\
     ) RETURNING invocation_id, id";

/// The next run for a worker of language `$2` that takes from the queues `$1`, with a
/// lease of `$3` milliseconds, and what the worker needs to start it.
///
/// First the runs that somebody waits for: one search per queue in the index of these
/// only, then they are locked one at a time as in [`DELIVER_WAITED`]. Several of them,
/// because other workers may have locked the first ones; with more workers than that at
/// once, this one takes a run from its place in the queue instead. A run in the line of a
/// rate limit is not among them: it comes when it is called. Whether a run waits itself is
/// asked as in `WAITED_FOR`.
///
/// `COALESCE` asks the second question only if the first one finds nothing, and that one
/// goes from queue to queue until one has an entry.
pub(crate) static NEXT_DELIVERY: LazyLock<String> = LazyLock::new(|| {
    format!(
        "WITH taken AS (\
           UPDATE broker_queue SET reserved_until=clock_timestamp() + $3 * interval '1 millisecond' \
           WHERE id = COALESCE((\
             SELECT free.id FROM (\
               SELECT e.id, e.priority FROM unnest($1::text[]) AS w(name) CROSS JOIN LATERAL (\
                 SELECT q.id, q.priority FROM broker_queue q \
                 WHERE q.queue_name=w.name AND q.waited=$2::text AND q.rate_key IS NULL \
                   AND q.reserved_until IS NULL \
                   AND (SELECT b.waiter_id FROM waiting_for b \
                     WHERE b.waiter_id >= q.invocation_id ORDER BY b.waiter_id LIMIT 1) \
                     IS DISTINCT FROM q.invocation_id \
                 ORDER BY q.priority DESC, q.id LIMIT 32) e \
               ORDER BY e.priority DESC, e.id) due \
             CROSS JOIN LATERAL (\
               SELECT q.id FROM broker_queue q WHERE q.id=due.id AND q.reserved_until IS NULL \
               FOR UPDATE SKIP LOCKED) free \
             ORDER BY due.priority DESC, due.id LIMIT 1\
           ), (\
             SELECT free.id FROM (\
               SELECT name, place FROM unnest($1::text[]) WITH ORDINALITY AS w(name, place) \
               ORDER BY place) w \
             CROSS JOIN LATERAL (\
               SELECT q.id FROM broker_queue q \
               WHERE q.queue_name=w.name AND q.reserved_until IS NULL AND {LANGUAGE}=$2::text \
               ORDER BY q.priority DESC, q.id LIMIT 1 FOR UPDATE SKIP LOCKED) free \
             ORDER BY w.place LIMIT 1\
           )) RETURNING invocation_id, id\
         ) SELECT {INVOCATION}, {CALL}, COALESCE(n.count, 0), t.invocation_id, t.id \
         FROM taken t \
         LEFT JOIN invocations i ON i.invocation_id=t.invocation_id \
         LEFT JOIN calls c ON c.call_id=i.call_id \
         LEFT JOIN retries n ON n.invocation_id=t.invocation_id"
    )
});

/// The first column of [`NEXT_DELIVERY`] after the run and its call.
const AFTER_CALL: usize = INVOCATION_COLUMNS + 3;

fn read_next(row: &Row) -> RustvelloResult<Delivery> {
    let id = InvocationId::from_string(row.get::<_, String>(AFTER_CALL + 1));
    let delivery = Delivery::new(id, Some(row.get(AFTER_CALL + 2)));
    let text = |column: usize| row.get::<_, Option<&str>>(column);
    if text(0).is_none() || text(INVOCATION_COLUMNS).is_none() {
        return Ok(delivery);
    }
    Ok(delivery.with_run(DeliveredRun {
        invocation: read_invocation(row)?,
        call: read_call(row, INVOCATION_COLUMNS)?,
        retries: u32::try_from(row.get::<_, i32>(AFTER_CALL)).unwrap_or(0),
    }))
}

/// PostgreSQL-backed broker with atomic priority dequeue via `SKIP LOCKED`.
pub struct PostgresBroker {
    db: Arc<Database>,
}

impl PostgresBroker {
    pub fn new(db: Arc<Database>) -> Self {
        Self { db }
    }

    /// What `sql` leases among the entries that are due. One wait for the server, unless
    /// many came due and none of the first ones is for this worker.
    async fn claim(
        &self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> RustvelloResult<Option<Row>> {
        let client = self.db.conn().await?;
        let most = limit(MOST_SHOWN);
        let shown: [&(dyn ToSql + Sync); 1] = [&most];
        let steps = [
            Step {
                sql: SHOW_DUE,
                params: &shown,
            },
            Step { sql, params },
        ];
        for _ in 0..MOST_LOOKS {
            let mut answers = client.send_together(None, &steps, None).await?;
            let found = answers.pop().and_then(|rows| rows.into_iter().next());
            let has_more = answers.iter().any(|shown| shown.len() == MOST_SHOWN);
            if found.is_some() || !has_more {
                return Ok(found);
            }
        }
        Ok(None)
    }

    /// The lease as the statements take it.
    fn lease(&self) -> f64 {
        self.db.options.delivery_lease_ms as f64
    }
}

/// How many entries are due, of a task and in some queues; without a queue in all of them.
/// Those that no claim has shown yet are counted apart, as each part has its index.
pub(crate) fn queued(queues: &[String], task: Option<&TaskId>) -> Query {
    let mut query = Query::new("SELECT (");
    for (select, due) in [
        ("SELECT COUNT(*)", "reserved_until IS NULL"),
        (") + (SELECT COUNT(*)", "reserved_until <= now()"),
    ] {
        query.add(&format!("{select} FROM broker_queue"), []);
        query.filter(due, []);
        if queues.is_empty() {
            // Runs that wait for their rate limit are not queued.
            query.filter("queue_name <> '~rate'", []);
        } else {
            query.filter("queue_name = ANY(?)", [value(queues.to_vec())]);
        }
        if let Some(task) = task {
            query.filter("task_id = ?", [value(task.to_string())]);
        }
    }
    query.add(")", []);
    query
}

/// The entry a delivery statement leased, after its commit.
async fn delivered(row: Option<Row>) -> RustvelloResult<Option<Delivery>> {
    let Some(row) = row else {
        return Ok(None);
    };
    let id = InvocationId::from_string(row.get::<_, String>(0));
    crate::failpoints::boundary("delivery.after_commit", id.as_str()).await?;
    Ok(Some(Delivery::new(id, Some(row.get(1)))))
}

#[async_trait]
impl Broker for PostgresBroker {
    fn backend_name(&self) -> &'static str {
        "PostgreSQL"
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
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let task_id = task_id.map(ToString::to_string);
        crate::publication::publish_routed(
            &self.db,
            &tx,
            invocation_id.as_str(),
            task_id.as_deref(),
            &rustvello_core::publication::PublicationRoute {
                queue: queue_name.into(),
                priority,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    fn supports_delayed_delivery(&self) -> bool {
        true
    }

    /// Inserts the entry and its not-before time (database clock) in one
    /// transaction; retrieval and counts skip it until it is due.
    async fn route_invocation_after(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
        delay: std::time::Duration,
    ) -> RustvelloResult<()> {
        validate_routing(queue_name, priority)?;
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let task_id = task_id.map(ToString::to_string);
        crate::publication::publish_routed(
            &self.db,
            &tx,
            invocation_id.as_str(),
            task_id.as_deref(),
            &rustvello_core::publication::PublicationRoute {
                queue: queue_name.into(),
                priority,
            },
        )
        .await?;
        crate::publication::delay_delivery(&tx, invocation_id.as_str(), delay).await?;
        tx.commit().await?;
        Ok(())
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
        validate_routing(queue_name, 0.0)?;
        let lease = self.lease();
        let row = if let Some(task_id) = task_id {
            let task_id = task_id.to_string();
            self.claim(&take("q.task_id=$3"), &[&lease, &queue_name, &task_id])
                .await?
        } else {
            let languages: Vec<&str> = TaskLanguage::ALL.iter().map(|l| l.as_str()).collect();
            self.claim(&take_any(), &[&lease, &queue_name, &languages])
                .await?
        };
        let delivery = delivered(row).await?;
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
        validate_routing(queue_name, 0.0)?;
        let sql = take(&format!("{LANGUAGE}=$3"));
        let row = self
            .claim(&sql, &[&self.lease(), &queue_name, &language.as_str()])
            .await?;
        delivered(row).await
    }

    fn picks_next(&self) -> bool {
        true
    }

    async fn next_delivery(
        &self,
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        for queue_name in queues {
            validate_routing(queue_name, 0.0)?;
        }
        if queues.is_empty() {
            return Ok(None);
        }
        let row = self
            .claim(
                &NEXT_DELIVERY,
                &[&queues, &language.as_str(), &self.lease()],
            )
            .await?;
        let Some(delivery) = row.as_ref().map(read_next).transpose()? else {
            return Ok(None);
        };
        let id = delivery.invocation_id.as_str();
        crate::failpoints::boundary("delivery.after_commit", id).await?;
        Ok(Some(delivery))
    }

    async fn ping(&self) -> RustvelloResult<()> {
        self.db.ping().await
    }

    fn delivers_waited(&self) -> bool {
        true
    }

    async fn deliver_waited(
        &self,
        ids: &[InvocationId],
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        for queue_name in queues {
            validate_routing(queue_name, 0.0)?;
        }
        if ids.is_empty() || queues.is_empty() {
            return Ok(None);
        }
        let ids: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
        let language = language.to_string();
        let prefix = format!("{language}::%");
        let client = self.db.conn().await?;
        let row = client
            .query_opt(
                DELIVER_WAITED,
                &[&ids, &queues, &language, &prefix, &self.lease()],
            )
            .await?;
        delivered(row).await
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
        let rows = queued(queue_names, task_id).rows(&self.db).await?;
        let count = rows.first().map_or(0, |row| row.get::<_, i64>(0));
        Ok(usize::try_from(count).unwrap_or(usize::MAX))
    }

    async fn count_invocations(&self, task_id: Option<&TaskId>) -> RustvelloResult<usize> {
        self.count_invocations_in_queues(&[], task_id).await
    }

    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let task = task_id.map(ToString::to_string);
        let mut leaving = Leaving::default();
        leaving.unqueue_all(&tx, task.as_deref()).await?;
        leaving
            .settle(&tx, task.as_deref().unwrap_or_default())
            .await?;
        tx.commit().await?;
        Ok(())
    }
}
