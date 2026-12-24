//! PostgreSQL-backed [`Broker`] implementation.

use std::sync::Arc;

use async_trait::async_trait;

use rustvello_core::broker::{validate_routing, Broker, Delivery, DEFAULT_QUEUE};
use rustvello_core::error::RustvelloResult;
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::db::{pg_err, Database};
use crate::orchestrator::rate::Leaving;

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

/// PostgreSQL-backed broker with atomic priority dequeue via `SKIP LOCKED`.
pub struct PostgresBroker {
    db: Arc<Database>,
}

impl PostgresBroker {
    pub fn new(db: Arc<Database>) -> Self {
        Self { db }
    }
}

/// The entry a delivery statement leased, after its commit.
async fn delivered(row: Option<tokio_postgres::Row>) -> RustvelloResult<Option<Delivery>> {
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
        let client = self.db.conn().await?;
        let row = match task_id {
            Some(task_id) => {
                let task_id = task_id.to_string();
                client
                    .query_opt(
                        "UPDATE broker_queue SET reserved_until=clock_timestamp() + $3 * interval '1 millisecond' WHERE id = (\
                           SELECT id FROM broker_queue \
                           WHERE queue_name = $1 AND task_id = $2 AND (reserved_until IS NULL OR reserved_until <= clock_timestamp()) \
                           ORDER BY priority DESC, id ASC LIMIT 1 \
                           FOR UPDATE SKIP LOCKED\
                         ) RETURNING invocation_id",
                        &[&queue_name, &task_id, &(self.db.options.delivery_lease_ms as f64)],
                    )
                    .await
                    .map_err(pg_err)?
            }
            None => client
                .query_opt(
                    "UPDATE broker_queue SET reserved_until=clock_timestamp() + $2 * interval '1 millisecond' WHERE id = (\
                       SELECT id FROM broker_queue WHERE queue_name = $1 AND (reserved_until IS NULL OR reserved_until <= clock_timestamp()) \
                       ORDER BY priority DESC, id ASC LIMIT 1 \
                       FOR UPDATE SKIP LOCKED\
                     ) RETURNING invocation_id",
                    &[&queue_name, &(self.db.options.delivery_lease_ms as f64)],
                )
                .await
                .map_err(pg_err)?,
        };
        let id = row.map(|row| InvocationId::from_string(row.get::<_, String>(0)));
        if let Some(id) = &id {
            crate::failpoints::boundary("delivery.after_commit", id.as_str()).await?;
        }
        Ok(id)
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
        let client = self.db.conn().await?;
        let language = language.to_string();
        let prefix = format!("{language}::%");
        let row = client
            .query_opt(
                "UPDATE broker_queue SET reserved_until=clock_timestamp() + $4 * interval '1 millisecond' WHERE id = (\
                   SELECT id FROM broker_queue \
                   WHERE queue_name = $1 AND (reserved_until IS NULL OR reserved_until <= clock_timestamp()) \
                     AND ((task_id IS NULL AND $2 = 'rust') OR task_id LIKE $3) \
                   ORDER BY priority DESC, id ASC LIMIT 1 \
                   FOR UPDATE SKIP LOCKED\
                 ) RETURNING invocation_id, id",
                &[&queue_name, &language, &prefix, &(self.db.options.delivery_lease_ms as f64)],
            )
            .await
            .map_err(pg_err)?;
        delivered(row).await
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
                &[
                    &ids,
                    &queues,
                    &language,
                    &prefix,
                    &(self.db.options.delivery_lease_ms as f64),
                ],
            )
            .await
            .map_err(pg_err)?;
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
        let client = self.db.conn().await?;
        let task_id = task_id.map(ToString::to_string);
        let mut count = 0i64;
        if queue_names.is_empty() {
            // Runs that wait for their rate limit are not queued.
            let row = match task_id {
                Some(task_id) => client
                    .query_one(
                        "SELECT COUNT(*) FROM broker_queue WHERE task_id = $1 AND queue_name <> '~rate' AND (reserved_until IS NULL OR reserved_until <= clock_timestamp())",
                        &[&task_id],
                    )
                    .await
                    .map_err(pg_err)?,
                None => client
                    .query_one("SELECT COUNT(*) FROM broker_queue WHERE queue_name <> '~rate' AND (reserved_until IS NULL OR reserved_until <= clock_timestamp())", &[])
                    .await
                    .map_err(pg_err)?,
            };
            count = row.get(0);
        } else {
            for queue_name in queue_names {
                let row = match &task_id {
                    Some(task_id) => client
                        .query_one(
                            "SELECT COUNT(*) FROM broker_queue \
                             WHERE queue_name = $1 AND task_id = $2 AND (reserved_until IS NULL OR reserved_until <= clock_timestamp())",
                            &[queue_name, task_id],
                        )
                        .await
                        .map_err(pg_err)?,
                    None => client
                        .query_one(
                            "SELECT COUNT(*) FROM broker_queue WHERE queue_name = $1 AND (reserved_until IS NULL OR reserved_until <= clock_timestamp())",
                            &[queue_name],
                        )
                        .await
                        .map_err(pg_err)?,
                };
                count += row.get::<_, i64>(0);
            }
        }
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
