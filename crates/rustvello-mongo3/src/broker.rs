use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::TryStreamExt;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, Bson, DateTime, Document};
use mongodb::options::{FindOneAndDeleteOptions, FindOneAndUpdateOptions, FindOptions};

use rustvello_core::broker::{validate_routing, Broker, Delivery, DEFAULT_QUEUE};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::connection::{mongo_err, MongoPool};

const COLLECTION: &str = "broker_queue";

/// Field of a delivered entry: a new value each time it is handed out, which
/// [`Delivery::entry`] carries. An entry that was handed out again is not removed by
/// the worker that had it before.
const DELIVERY_FIELD: &str = "delivery";

/// How long a delivered entry stays hidden, waiting for [`Broker::settle`].
const DELIVERY_LEASE_MS: i64 = 60_000;

/// The first entry by priority, then by age.
fn first() -> Document {
    doc! { "priority": -1, "_id": 1 }
}

/// Different for each delivery: an object id without its time is a random number of
/// this process and a counter.
fn new_token() -> i64 {
    let [_, _, _, _, token @ ..] = ObjectId::new().bytes();
    i64::from_be_bytes(token)
}

/// Not-before time of an entry that is due at once: the Unix epoch, so a
/// worker whose clock runs behind the producer's never hides ready work.
fn due_at_once() -> DateTime {
    DateTime::from_millis(0)
}

/// Not-before time of a delayed entry, on this worker's clock, rounded up to
/// the next millisecond so the entry is never delivered early.
fn due_after(delay: Duration) -> DateTime {
    let delay_ms = i64::try_from(delay.as_micros().div_ceil(1000)).unwrap_or(i64::MAX);
    DateTime::from_millis(DateTime::now().timestamp_millis().saturating_add(delay_ms))
}

/// Matches entries whose not-before time has passed.
fn due_now() -> Document {
    doc! { "$lte": DateTime::now() }
}

/// Matches work for `language`; an entry without a task is Rust work.
fn for_language(language: TaskLanguage) -> Document {
    let tasks = doc! { "task_id": { "$regex": format!("^{language}::") } };
    if language == TaskLanguage::Rust {
        doc! { "$or": [{ "task_id": Bson::Null }, tasks] }
    } else {
        tasks
    }
}

#[non_exhaustive]
pub struct Mongo3Broker {
    pool: Arc<MongoPool>,
}

impl Mongo3Broker {
    pub fn new(pool: Arc<MongoPool>) -> Self {
        Self { pool }
    }

    async fn insert_entry(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
        delay: Option<Duration>,
    ) -> RustvelloResult<()> {
        validate_routing(queue_name, priority)?;
        let db = self.pool.db().await?;
        // Read the clock once connected: a first connection (and its index
        // creation) can take longer than a short delay.
        let not_before = delay.map_or_else(due_at_once, due_after);
        let task_id = task_id.map_or(Bson::Null, |task| Bson::String(task.to_string()));
        db.collection::<Document>(COLLECTION)
            .insert_one(
                doc! {
                    "invocation_id": invocation_id.to_string(),
                    "task_id": task_id,
                    "queue_name": queue_name,
                    "priority": priority,
                    "not_before": not_before,
                },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    fn invocation_id(document: &Document) -> RustvelloResult<InvocationId> {
        let value = document
            .get_str("invocation_id")
            .map_err(|error| RustvelloError::state_backend(error.to_string()))?;
        Ok(InvocationId::from_string(value.to_owned()))
    }

    /// Take the first entry that matches. `leased`: it is only hidden for
    /// [`DELIVERY_LEASE_MS`], until [`Broker::settle`] removes it, so a worker killed
    /// before its claim loses nothing. Otherwise nobody would remove it, so it goes
    /// at once.
    ///
    /// The end of the lease is on this worker's clock: MongoDB 3.6 has no update that
    /// adds to its own. If the clocks of the workers differ, the entry comes back
    /// that much earlier or later; the claim still lets only one worker have the run.
    async fn take(
        &self,
        filter: Document,
        sort: Option<Document>,
        leased: bool,
    ) -> RustvelloResult<Option<Delivery>> {
        let db = self.pool.db().await?;
        let queue = db.collection::<Document>(COLLECTION);
        let token = leased.then(new_token);
        let entry = if let Some(token) = token {
            let hidden_until = DateTime::now().timestamp_millis() + DELIVERY_LEASE_MS;
            let lease = doc! { "$set": {
                "not_before": DateTime::from_millis(hidden_until),
                DELIVERY_FIELD: token,
            } };
            let options = FindOneAndUpdateOptions::builder().sort(sort).build();
            queue.find_one_and_update(filter, lease, options).await
        } else {
            let options = FindOneAndDeleteOptions::builder().sort(sort).build();
            queue.find_one_and_delete(filter, options).await
        };
        let Some(entry) = entry.map_err(mongo_err)? else {
            return Ok(None);
        };
        Ok(Some(Delivery::new(Self::invocation_id(&entry)?, token)))
    }

    async fn take_for_language(
        &self,
        language: TaskLanguage,
        queue_name: &str,
        leased: bool,
    ) -> RustvelloResult<Option<Delivery>> {
        validate_routing(queue_name, 0.0)?;
        let filter = doc! {
            "queue_name": queue_name,
            "not_before": due_now(),
            "$and": [for_language(language)],
        };
        self.take(filter, Some(first()), leased).await
    }
}

#[async_trait]
impl Broker for Mongo3Broker {
    fn backend_name(&self) -> &'static str {
        "MongoDB 3.6"
    }

    async fn route_invocation_with_options(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
    ) -> RustvelloResult<()> {
        self.insert_entry(invocation_id, task_id, queue_name, priority, None)
            .await
    }

    fn supports_delayed_delivery(&self) -> bool {
        true
    }

    /// Stores the entry with a `not_before` time on this worker's clock
    /// (there is no server clock to read in a plain insert). Retrieval and
    /// counts skip it until then; it survives any worker restart. Clock skew
    /// between workers shifts the delivery time by that skew.
    async fn route_invocation_after(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
        delay: Duration,
    ) -> RustvelloResult<()> {
        self.insert_entry(invocation_id, task_id, queue_name, priority, Some(delay))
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
        validate_routing(queue_name, 0.0)?;
        let mut filter = doc! { "queue_name": queue_name, "not_before": due_now() };
        if let Some(task_id) = task_id {
            filter.insert("task_id", task_id.to_string());
        }
        let taken = self.take(filter, Some(first()), false).await?;
        Ok(taken.map(|delivery| delivery.invocation_id))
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
        let taken = self.take_for_language(language, queue_name, false).await?;
        Ok(taken.map(|delivery| delivery.invocation_id))
    }

    async fn deliver_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<Delivery>> {
        self.take_for_language(language, queue_name, true).await
    }

    async fn settle(&self, invocation_id: &InvocationId, entry: i64) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        db.collection::<Document>(COLLECTION)
            .delete_one(
                doc! { "invocation_id": invocation_id.as_str(), DELIVERY_FIELD: entry },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    fn delivers_waited(&self) -> bool {
        true
    }

    /// Finds the entries of `ids` by the index on `invocation_id`, then takes
    /// the first one nobody else took meanwhile. Sorted here: asked to sort, the
    /// server could walk the whole queue in its order instead.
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
        let filter = doc! {
            "invocation_id": { "$in": ids },
            "queue_name": { "$in": queues },
            "not_before": due_now(),
            "$and": [for_language(language)],
        };
        let options = FindOptions::builder()
            .projection(doc! { "priority": 1 })
            .build();
        let db = self.pool.db().await?;
        let col = db.collection::<Document>(COLLECTION);
        let mut due: Vec<Document> = col
            .find(filter, options)
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)?;
        due.sort_by_key(|entry| entry.get_object_id("_id").ok());
        // Stable: entries of one priority stay in the order of their age.
        let priority = |entry: &Document| entry.get_f64("priority").unwrap_or(0.0);
        due.sort_by(|a, b| priority(b).total_cmp(&priority(a)));
        for entry in due {
            let Some(id) = entry.get("_id") else {
                continue;
            };
            let still_due = doc! { "_id": id.clone(), "not_before": due_now() };
            let taken = self.take(still_due, None, true).await?;
            if taken.is_some() {
                return Ok(taken);
            }
        }
        Ok(None)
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
        let mut filter = doc! { "not_before": due_now() };
        if !queue_names.is_empty() {
            filter.insert("queue_name", doc! { "$in": queue_names });
        }
        if let Some(task_id) = task_id {
            filter.insert("task_id", task_id.to_string());
        }
        let db = self.pool.db().await?;
        let count = db
            .collection::<Document>(COLLECTION)
            .count_documents(filter, None)
            .await
            .map_err(mongo_err)?;
        Ok(usize::try_from(count).unwrap_or(usize::MAX))
    }

    async fn count_invocations(&self, task_id: Option<&TaskId>) -> RustvelloResult<usize> {
        self.count_invocations_in_queues(&[], task_id).await
    }

    /// Removes due, delayed and leased entries alike.
    async fn forget_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        db.collection::<Document>(COLLECTION)
            .delete_many(doc! { "invocation_id": invocation_id.to_string() }, None)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()> {
        let filter = task_id.map_or_else(Document::new, |task_id| {
            doc! { "task_id": task_id.to_string() }
        });
        let db = self.pool.db().await?;
        db.collection::<Document>(COLLECTION)
            .delete_many(filter, None)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::testing;

    #[test]
    fn every_delivery_has_its_own_token() {
        assert_ne!(new_token(), new_token());
    }

    async fn deliver(broker: &Mongo3Broker) -> Option<Delivery> {
        broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, DEFAULT_QUEUE)
            .await
            .unwrap()
    }

    async fn deliver_waited(broker: &Mongo3Broker, run: &InvocationId) -> Option<Delivery> {
        let queues = [DEFAULT_QUEUE.to_owned()];
        broker
            .deliver_waited(std::slice::from_ref(run), TaskLanguage::Rust, &queues)
            .await
            .unwrap()
    }

    async fn queue_of(pool: &MongoPool) -> mongodb::Collection<Document> {
        pool.db().await.unwrap().collection(COLLECTION)
    }

    /// As if the lease of every entry had ended.
    async fn end_leases(queue: &mongodb::Collection<Document>) {
        queue
            .update_many(
                doc! {},
                doc! { "$set": { "not_before": due_at_once() } },
                None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn a_delivered_entry_comes_back_until_it_is_settled() {
        let (_server, pool) = testing::pool().await;
        let broker = Mongo3Broker::new(Arc::clone(&pool));
        let queue = queue_of(&pool).await;
        let run = InvocationId::new();
        broker.route_invocation(&run).await.unwrap();

        let first = deliver(&broker).await.unwrap();
        assert_eq!(first.invocation_id, run);
        assert_eq!(deliver(&broker).await, None);
        assert_eq!(deliver_waited(&broker, &run).await, None);
        assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
        assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
        assert_eq!(queue.count_documents(doc! {}, None).await.unwrap(), 1);

        // Its worker was killed: the entry is handed out again, as another delivery.
        end_leases(&queue).await;
        let second = deliver_waited(&broker, &run).await.unwrap();
        assert_eq!(second.invocation_id, run);
        assert_ne!(first.entry, second.entry);

        let (old, new) = (first.entry.unwrap(), second.entry.unwrap());
        broker.settle(&run, old).await.unwrap();
        broker.settle(&InvocationId::new(), new).await.unwrap();
        assert_eq!(queue.count_documents(doc! {}, None).await.unwrap(), 1);
        broker.settle(&run, new).await.unwrap();
        assert_eq!(queue.count_documents(doc! {}, None).await.unwrap(), 0);
        broker.settle(&run, new).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn a_leased_entry_is_forgotten_with_its_run() {
        let (_server, pool) = testing::pool().await;
        let broker = Mongo3Broker::new(Arc::clone(&pool));
        let run = InvocationId::new();
        broker.route_invocation(&run).await.unwrap();
        assert!(deliver(&broker).await.is_some());
        broker.forget_invocation(&run).await.unwrap();
        let queue = queue_of(&pool).await;
        assert_eq!(queue.count_documents(doc! {}, None).await.unwrap(), 0);
    }

    /// Who retrieves an entry never settles it, so it must not come back.
    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn a_retrieved_entry_is_gone() {
        let (_server, pool) = testing::pool().await;
        let broker = Mongo3Broker::new(Arc::clone(&pool));
        let queue = queue_of(&pool).await;
        let run = InvocationId::new();

        broker.route_invocation(&run).await.unwrap();
        let got = broker.retrieve_invocation(None).await.unwrap();
        assert_eq!(got.as_ref(), Some(&run));
        assert_eq!(queue.count_documents(doc! {}, None).await.unwrap(), 0);
        broker.route_invocation(&run).await.unwrap();
        let got = broker
            .retrieve_invocation_for_language(TaskLanguage::Rust)
            .await
            .unwrap();
        assert_eq!(got.as_ref(), Some(&run));
        assert_eq!(queue.count_documents(doc! {}, None).await.unwrap(), 0);
    }
}
