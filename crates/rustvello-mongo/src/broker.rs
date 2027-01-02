use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, Bson, DateTime, Document};
use mongodb::options::{FindOneAndDeleteOptions, FindOneAndUpdateOptions, Hint};

use rustvello_core::broker::{validate_routing, Broker, Delivery, QueuedRun, DEFAULT_QUEUE};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::failpoints::grace;
use rustvello_core::publication::PublicationDomain;
use rustvello_core::rate::RATE_QUEUE;
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::connection::{mongo_err, MongoPool};
use crate::indexes;
use crate::orchestrator::rate;
use crate::page::{self, Lines};
use crate::publication::delivered_entry;
use crate::transaction;

pub(crate) const QUEUE_COL: &str = "broker_queue";

/// Field of a queue entry: a random number, new at each delivery. It is the
/// [`Delivery::entry`], so an entry whose lease ended and that was delivered
/// again, or that was replaced, refuses the worker that came late.
pub(crate) const DELIVERY_FIELD: &str = "delivery";

/// How long a delivered entry stays hidden, waiting for its run to be claimed or for
/// [`Broker::settle`], in milliseconds.
pub(crate) fn delivery_lease_ms() -> i64 {
    i64::try_from(grace(Duration::from_secs(60)).as_millis()).unwrap_or(i64::MAX)
}

/// Not-before time of an entry that is ready: the Unix epoch, so a worker whose clock runs
/// behind the producer's never hides ready work. Claims hand out only entries with this
/// very time; see `make_ready`.
pub(crate) fn due_at_once() -> DateTime {
    DateTime::from_millis(0)
}

/// Not-before time of a delayed entry, on this worker's clock, rounded up to
/// the next millisecond so the entry is never delivered early.
fn due_after(delay: Duration) -> DateTime {
    let delay_ms = i64::try_from(delay.as_micros().div_ceil(1000)).unwrap_or(i64::MAX);
    DateTime::from_millis(DateTime::now().timestamp_millis().saturating_add(delay_ms))
}

/// Matches entries whose not-before time has passed: neither delayed nor leased.
fn due_now() -> Document {
    doc! { "$lte": DateTime::now() }
}

/// The language of a task by its id as text. An id of an old version without one is of Rust.
pub(crate) fn language_of(task: &str) -> &str {
    let named = task.split_once("::");
    named.map_or(TaskLanguage::Rust.as_str(), |(language, _)| language)
}

/// Matches work for one language. Entries without a task are Rust's.
fn for_language(language: TaskLanguage) -> Document {
    let of_task = doc! { "task_id": { "$regex": format!("^{language}::") } };
    if language == TaskLanguage::Rust {
        doc! { "$or": [{ "task_id": Bson::Null }, of_task] }
    } else {
        of_task
    }
}

/// Work of this queue, for `language` or for all of them, in [`indexes::claims`]. An entry
/// of an older version has no `language`; only its task says it.
fn work_of(queue_name: &str, language: Option<TaskLanguage>) -> Document {
    let asked = |known: &TaskLanguage| language.is_none_or(|language| language == *known);
    let mut languages: Vec<Bson> = TaskLanguage::ALL
        .into_iter()
        .filter(asked)
        .map(|language| language.as_str().into())
        .collect();
    languages.push(Bson::Null);
    let mut work = doc! { "queue_name": queue_name, "language": { "$in": languages } };
    if let Some(language) = language {
        work.insert("$and", vec![for_language(language)]);
    }
    work
}

/// Work of this queue for one task, in [`indexes::claims_of_task`].
fn work_of_task(queue_name: &str, task_id: &TaskId) -> Document {
    doc! { "queue_name": queue_name, "task_id": task_id.to_string() }
}

/// The keys of the index that finds the entries of an invocation.
fn of_invocation() -> Document {
    doc! { "invocation_id": 1 }
}

/// Hide the entry and note this delivery, on the server's clock: the time of a
/// worker whose clock is wrong would end the lease early.
fn lease(token: i64) -> Document {
    doc! { "$set": {
        "not_before": { "$add": ["$$NOW", delivery_lease_ms()] },
        DELIVERY_FIELD: token,
    } }
}

/// Most entries that one claim makes ready; the next claims do the rest.
const READY_BATCH: usize = 200;

#[non_exhaustive]
pub struct MongoBroker {
    pool: Arc<MongoPool>,
}

impl MongoBroker {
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
        let language = task_id
            .map_or(TaskLanguage::Rust, TaskId::language)
            .as_str();
        let task_id = task_id.map_or(Bson::Null, |task| Bson::String(task.to_string()));
        db.collection::<Document>(QUEUE_COL)
            .insert_one(doc! {
                "invocation_id": invocation_id.to_string(),
                "task_id": task_id,
                "language": language,
                "queue_name": queue_name,
                "priority": priority,
                "not_before": not_before,
            })
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    /// Make the entries of `work` ready whose delay or lease is over: they get the time of
    /// [`due_at_once`]. Each claim does this first and then looks only at ready entries.
    /// So it never reads those that are not due, however many, and those that were
    /// delayed stand among the others by their priority.
    async fn make_ready(&self, work: &Document, index: &Document) -> RustvelloResult<()> {
        let over = doc! { "$gt": due_at_once(), "$lte": DateTime::now() };
        let mut filter = work.clone();
        filter.insert("not_before", over.clone());
        let entries = Lines {
            collection: QUEUE_COL,
            filter,
            index: index.clone(),
            fields: indexes::by_id(),
            most: READY_BATCH,
            ..Lines::default()
        };
        let entries = entries.read(&self.pool).await?;
        if entries.is_empty() {
            return Ok(());
        }
        let ids: Vec<Bson> = entries
            .iter()
            .filter_map(|entry| entry.get("_id").cloned())
            .collect();
        // Not one that was handed out or put off again since.
        let same = doc! { "_id": { "$in": ids }, "not_before": over };
        let ready = doc! { "$set": { "not_before": due_at_once() } };
        let update = doc! { "q": same, "u": ready, "multi": true };
        let command = doc! { "update": QUEUE_COL, "updates": [update] };
        transaction::brief(&self.pool, command).await
    }

    /// [`Self::deliver`] the first ready entry of `work`, which `index` has in that order.
    async fn claim(
        &self,
        mut work: Document,
        index: Document,
        settles: bool,
    ) -> RustvelloResult<Option<Delivery>> {
        self.make_ready(&work, &index).await?;
        work.insert("not_before", due_at_once());
        self.deliver(work, index, settles).await
    }

    /// Hand out the first entry that matches, by priority and then age.
    ///
    /// If the caller `settles` it, or the claim removes it in the end, the entry is
    /// only hidden for [`delivery_lease_ms`], so a worker killed before its claim
    /// loses nothing. Otherwise nobody would remove it, so it goes at once.
    async fn deliver(
        &self,
        filter: Document,
        index: Document,
        settles: bool,
    ) -> RustvelloResult<Option<Delivery>> {
        let db = self.pool.db().await?;
        let queue = db.collection::<Document>(QUEUE_COL);
        let first = doc! { "priority": -1, "_id": 1 };
        let index = self.pool.indexed().then_some(Hint::Keys(index));
        let leased = settles || self.pool.keeps_delivered_entries();
        let token = leased.then(rand::random::<i64>);
        let entry = transaction::single(&self.pool, async move |limit| {
            if let Some(token) = token {
                let options = FindOneAndUpdateOptions::builder()
                    .sort(first.clone())
                    .hint(index.clone())
                    .max_time(limit)
                    .build();
                queue
                    .find_one_and_update(filter.clone(), vec![lease(token)])
                    .with_options(options)
                    .await
            } else {
                let options = FindOneAndDeleteOptions::builder()
                    .sort(first.clone())
                    .hint(index.clone())
                    .max_time(limit)
                    .build();
                queue
                    .find_one_and_delete(filter.clone())
                    .with_options(options)
                    .await
            }
        })
        .await?;
        let Some(entry) = entry else {
            return Ok(None);
        };
        let invocation_id = Self::invocation_id(&entry)?;
        if token.is_some() {
            crate::failpoints::boundary("delivery.after_commit", invocation_id.as_str()).await?;
        }
        Ok(Some(Delivery::new(invocation_id, token)))
    }

    async fn deliver_for_language(
        &self,
        language: TaskLanguage,
        queue_name: &str,
        settles: bool,
    ) -> RustvelloResult<Option<Delivery>> {
        validate_routing(queue_name, 0.0)?;
        let work = work_of(queue_name, Some(language));
        self.claim(work, indexes::claims(), settles).await
    }

    fn invocation_id(document: &Document) -> RustvelloResult<InvocationId> {
        let value = document
            .get_str("invocation_id")
            .map_err(|error| RustvelloError::state_backend(error.to_string()))?;
        Ok(InvocationId::from_string(value.to_owned()))
    }
}

#[async_trait]
impl Broker for MongoBroker {
    fn publication_domain(&self) -> Option<PublicationDomain> {
        self.pool.domain()
    }

    fn backend_name(&self) -> &'static str {
        "MongoDB"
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
        let (work, index) = match task_id {
            Some(task_id) => (work_of_task(queue_name, task_id), indexes::claims_of_task()),
            None => (work_of(queue_name, None), indexes::claims()),
        };
        let delivery = self.claim(work, index, false).await?;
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
            .deliver_for_language(language, queue_name, false)
            .await?;
        Ok(delivery.map(|delivery| delivery.invocation_id))
    }

    async fn deliver_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<Delivery>> {
        self.deliver_for_language(language, queue_name, true).await
    }

    async fn settle(&self, invocation_id: &InvocationId, entry: i64) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        db.collection::<Document>(QUEUE_COL)
            .delete_one(delivered_entry(invocation_id, entry))
            .await
            .map_err(mongo_err)?;
        Ok(())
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
        let filter = doc! {
            "invocation_id": { "$in": ids },
            "queue_name": { "$in": queues },
            "not_before": due_now(),
            "$and": [for_language(language)],
        };
        // Read the entries of these runs and sort them. Without the hint the server
        // may walk a long queue in order instead, looking for one of them.
        self.deliver(filter, of_invocation(), true).await
    }

    async fn retrieve_invocation_for_language(
        &self,
        language: TaskLanguage,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.retrieve_invocation_for_language_from_queue(language, DEFAULT_QUEUE)
            .await
    }

    async fn queued_runs(&self, ids: &[InvocationId]) -> RustvelloResult<Option<Vec<QueuedRun>>> {
        let ids: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
        let entries = Lines {
            collection: QUEUE_COL,
            filter: doc! { "invocation_id": { "$in": ids }, "queue_name": { "$ne": RATE_QUEUE } },
            index: of_invocation(),
            most: usize::MAX,
            ..Lines::default()
        };
        let mut runs = Vec::new();
        for entry in entries.read(&self.pool).await? {
            let place = entry.get_object_id("_id").map(ObjectId::to_hex);
            let due = entry.get_datetime("not_before").ok().copied();
            runs.push(QueuedRun {
                invocation_id: Self::invocation_id(&entry)?,
                place: place.unwrap_or_default(),
                queue: entry
                    .get_str("queue_name")
                    .unwrap_or(DEFAULT_QUEUE)
                    .to_owned(),
                priority: entry.get_f64("priority").unwrap_or_default(),
                due: due.filter(|due| *due != due_at_once()).and_then(|due| {
                    chrono::DateTime::from_timestamp_millis(due.timestamp_millis())
                }),
            });
        }
        Ok(Some(runs))
    }

    async fn count_invocations_in_queues(
        &self,
        queue_names: &[String],
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<usize> {
        for queue_name in queue_names {
            validate_routing(queue_name, 0.0)?;
        }
        // The indexes begin with the queue, so it is always in the filter; every name is
        // more than the empty one. Then the count reads the entries that are due, only in
        // the index.
        let queues = if queue_names.is_empty() {
            doc! { "$gt": "" }
        } else {
            doc! { "$in": queue_names }
        };
        let mut due = doc! { "queue_name": queues, "not_before": due_now() };
        let mut index = indexes::claims();
        if let Some(task_id) = task_id {
            due.insert("task_id", task_id.to_string());
            index = indexes::claims_of_task();
        }
        let count = page::count(&self.pool, QUEUE_COL, due, index, u64::MAX).await?;
        Ok(usize::try_from(count.number()).unwrap_or(usize::MAX))
    }

    async fn count_invocations(&self, task_id: Option<&TaskId>) -> RustvelloResult<usize> {
        self.count_invocations_in_queues(&[], task_id).await
    }

    /// Removes due, delayed and leased entries alike.
    async fn forget_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        db.collection::<Document>(QUEUE_COL)
            .delete_many(doc! { "invocation_id": invocation_id.to_string() })
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()> {
        let filter = task_id.map_or_else(Document::new, |task_id| {
            doc! { "task_id": task_id.to_string() }
        });
        let db = self.pool.db().await?;
        db.collection::<Document>(QUEUE_COL)
            .delete_many(filter)
            .await
            .map_err(mongo_err)?;
        if self.pool.keeps_delivered_entries() {
            // The lines of rate limits are entries of this queue too.
            rate::forget_lines(&self.pool, task_id).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lease_is_measured_on_the_servers_clock() {
        let update = lease(7);
        let set = update.get_document("$set").unwrap();
        assert_eq!(set.get_i64(DELIVERY_FIELD).unwrap(), 7);
        let until = set.get_document("not_before").unwrap();
        let sum = until.get_array("$add").unwrap();
        assert_eq!(sum[0].as_str(), Some("$$NOW"));
        assert_eq!(sum[1].as_i64(), Some(60_000));
    }

    #[test]
    fn entries_without_a_task_are_work_for_rust_only() {
        assert!(for_language(TaskLanguage::Rust).contains_key("$or"));
        let python = for_language(TaskLanguage::Python);
        let pattern = python.get_document("task_id").unwrap();
        assert_eq!(pattern.get_str("$regex").unwrap(), "^python::");
    }

    /// Else a claim reads and sorts entries that are not ready, or not for this worker.
    #[test]
    fn a_claim_names_every_key_before_the_order() {
        let task = TaskId::new("shop", "order");
        for (work, index) in [
            (work_of("default", None), indexes::claims()),
            (
                work_of("default", Some(TaskLanguage::Python)),
                indexes::claims(),
            ),
            (work_of_task("default", &task), indexes::claims_of_task()),
        ] {
            let before_order = index.keys().take_while(|key| *key != "priority");
            for key in before_order.filter(|key| *key != "not_before") {
                assert!(work.contains_key(key), "{key} of {index}");
            }
        }
    }

    #[test]
    fn work_for_a_language_has_the_entries_without_one_too() {
        let languages = |work: &Document| {
            let language = work.get_document("language").unwrap();
            language.get_array("$in").unwrap().clone()
        };
        let python = work_of("default", Some(TaskLanguage::Python));
        assert_eq!(languages(&python), [Bson::from("python"), Bson::Null]);
        assert!(python.contains_key("$and"), "their task says it");
        let all = work_of("default", None);
        assert_eq!(languages(&all).len(), TaskLanguage::ALL.len() + 1);
    }

    #[test]
    fn a_task_id_says_its_language() {
        assert_eq!(language_of("python::shop.order"), "python");
        assert_eq!(language_of("shop.order"), "rust");
    }

    async fn deliver(broker: &MongoBroker) -> Option<Delivery> {
        broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, DEFAULT_QUEUE)
            .await
            .unwrap()
    }

    async fn deliver_waited(broker: &MongoBroker, run: &InvocationId) -> Option<Delivery> {
        let queues = [DEFAULT_QUEUE.to_owned()];
        broker
            .deliver_waited(std::slice::from_ref(run), TaskLanguage::Rust, &queues)
            .await
            .unwrap()
    }

    async fn queue_of(pool: &MongoPool) -> mongodb::Collection<Document> {
        pool.db().await.unwrap().collection(QUEUE_COL)
    }

    /// As if the lease of every entry had ended.
    async fn end_leases(queue: &mongodb::Collection<Document>) {
        queue
            .update_many(doc! {}, doc! { "$set": { "not_before": due_at_once() } })
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn a_delivered_entry_comes_back_until_it_is_settled() {
        let (_server, pool) = crate::connection::testing::separate_pool().await;
        let broker = MongoBroker::new(Arc::clone(&pool));
        let queue = queue_of(&pool).await;
        let run = InvocationId::new();
        broker.route_invocation(&run).await.unwrap();

        let first = deliver(&broker).await.unwrap();
        assert_eq!(first.invocation_id, run);
        assert_eq!(deliver(&broker).await, None);
        assert_eq!(deliver_waited(&broker, &run).await, None);
        assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
        assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
        assert_eq!(queue.count_documents(doc! {}).await.unwrap(), 1);

        // Its worker was killed: the entry is handed out again, as another delivery.
        end_leases(&queue).await;
        let second = deliver_waited(&broker, &run).await.unwrap();
        assert_eq!(second.invocation_id, run);
        assert_ne!(first.entry, second.entry);

        let (old, new) = (first.entry.unwrap(), second.entry.unwrap());
        broker.settle(&run, old).await.unwrap();
        broker.settle(&InvocationId::new(), new).await.unwrap();
        assert_eq!(queue.count_documents(doc! {}).await.unwrap(), 1);
        broker.settle(&run, new).await.unwrap();
        assert_eq!(queue.count_documents(doc! {}).await.unwrap(), 0);
        broker.settle(&run, new).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn a_leased_entry_is_forgotten_with_its_run() {
        let (_server, pool) = crate::connection::testing::separate_pool().await;
        let broker = MongoBroker::new(Arc::clone(&pool));
        let run = InvocationId::new();
        broker.route_invocation(&run).await.unwrap();
        assert!(deliver(&broker).await.is_some());
        broker.forget_invocation(&run).await.unwrap();
        let queue = queue_of(&pool).await;
        assert_eq!(queue.count_documents(doc! {}).await.unwrap(), 0);
    }

    /// Who retrieves an entry never settles it, so it must not come back.
    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn a_retrieved_entry_is_kept_only_where_the_claim_removes_it() {
        let (_server, pool) = crate::connection::testing::pool().await;
        let broker = MongoBroker::new(Arc::clone(&pool));
        let queue = queue_of(&pool).await;
        let run = InvocationId::new();

        broker.route_invocation(&run).await.unwrap();
        let got = broker.retrieve_invocation(None).await.unwrap();
        assert_eq!(got.as_ref(), Some(&run));
        assert_eq!(queue.count_documents(doc! {}).await.unwrap(), 0);
        broker.route_invocation(&run).await.unwrap();
        let got = broker
            .retrieve_invocation_for_language(TaskLanguage::Rust)
            .await
            .unwrap();
        assert_eq!(got.as_ref(), Some(&run));
        assert_eq!(queue.count_documents(doc! {}).await.unwrap(), 0);

        if !pool.transactions() {
            return;
        }
        pool.note_orchestrator();
        pool.note_state_backend();
        broker.route_invocation(&run).await.unwrap();
        let got = broker.retrieve_invocation(None).await.unwrap();
        assert_eq!(got.as_ref(), Some(&run));
        assert_eq!(queue.count_documents(doc! {}).await.unwrap(), 1);
        assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
        end_leases(&queue).await;
        assert!(deliver(&broker).await.unwrap().entry.is_some());
    }

    #[test]
    fn a_delay_is_rounded_up() {
        let before = DateTime::now().timestamp_millis();
        let due = due_after(Duration::from_micros(1_500)).timestamp_millis();
        assert!(due >= before + 2);
    }
}
