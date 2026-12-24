use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mongodb::bson::{doc, Bson, DateTime, Document};
use mongodb::options::FindOneAndDeleteOptions;

use rustvello_core::broker::{validate_routing, Broker, DEFAULT_QUEUE};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::connection::{mongo_err, MongoPool};

const COLLECTION: &str = "broker_queue";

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

    fn priority_options() -> FindOneAndDeleteOptions {
        FindOneAndDeleteOptions::builder()
            .sort(doc! { "priority": -1, "_id": 1 })
            .build()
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
        let db = self.pool.db().await?;
        db.collection::<Document>(COLLECTION)
            .find_one_and_delete(filter, Some(Self::priority_options()))
            .await
            .map_err(mongo_err)?
            .as_ref()
            .map(Self::invocation_id)
            .transpose()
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
        validate_routing(queue_name, 0.0)?;
        let language_filter = if language == TaskLanguage::Rust {
            doc! { "$or": [
                { "task_id": Bson::Null },
                { "task_id": { "$regex": format!("^{language}::") } }
            ] }
        } else {
            doc! { "task_id": { "$regex": format!("^{language}::") } }
        };
        let filter = doc! {
            "queue_name": queue_name,
            "not_before": due_now(),
            "$and": [language_filter],
        };
        let db = self.pool.db().await?;
        db.collection::<Document>(COLLECTION)
            .find_one_and_delete(filter, Some(Self::priority_options()))
            .await
            .map_err(mongo_err)?
            .as_ref()
            .map(Self::invocation_id)
            .transpose()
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

    /// Removes due and delayed entries alike.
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
