use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mongodb::bson::{doc, Document};
use mongodb::{ClientSession, Database};

use rustvello_core::error::{status_machine_error_to_rustvello, RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{
    claim_refused, require_not_started, OrchestratorConcurrency, OrchestratorStatus,
};
use rustvello_core::page::MAX_BATCH_IDS;
use rustvello_core::publication::RuntimePublication;
use rustvello_core::queue_intent::QueueIntents;
use rustvello_core::rate::RateLimitStore;
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::{status_record_transition, InvocationStatus, InvocationStatusRecord};

use super::intents::MongoQueueIntents;
use super::rate::{self, Leaving, MongoRateLimits, Runs, RATED};
use super::{deserialize_record, status_names, MongoOrchestrator, AUTO_PURGE_COL, STATUS_COL};
use crate::connection::{is_duplicate_key, mongo_err};
use crate::page::date;
use crate::publication::{remove_entries, status_fields, MongoPublication};
use crate::submission::{forget_submissions, SUBMISSIONS_COL};
use crate::transaction::{self, TxError};

/// PURGE RECORDS (control, MongoDB): collections holding one invocation's
/// control records under its `_id`; the status first.
const CONTROL_RECORDS: &[&str] = &[
    STATUS_COL,
    super::WAITERS_COL,
    MongoOrchestrator::RETRIES_COL,
    super::INTENTS_COL,
];

/// Collections that the transactions of this crate write too.
impl MongoOrchestrator {
    pub(crate) const WAITERS_COL: &'static str = super::WAITERS_COL;
    pub(crate) const HEARTBEAT_COL: &'static str = super::HEARTBEAT_COL;
    pub(crate) const RETRIES_COL: &'static str = "orch_retries";
}

/// Pauses between two looks of [`wait_for_end`](OrchestratorStatus::wait_for_end): a
/// tenth of the wait so far, so that an end is seen at most that much late.
const FIRST_PAUSE: Duration = Duration::from_millis(50);
const LONGEST_PAUSE: Duration = Duration::from_secs(1);

/// A status record, and the text it is stored as.
pub(super) struct StoredStatus {
    text: String,
    pub(super) record: InvocationStatusRecord,
}

impl MongoOrchestrator {
    pub(super) async fn stored_status(&self, id: &InvocationId) -> RustvelloResult<StoredStatus> {
        let document = self
            .pool
            .db()
            .await?
            .collection::<Document>(STATUS_COL)
            .find_one(doc! { "_id": id.as_str() })
            .await
            .map_err(mongo_err)?
            .ok_or_else(|| RustvelloError::InvocationNotFound {
                invocation_id: id.clone(),
            })?;
        let text = document
            .get_str("record")
            .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
        Ok(StoredStatus {
            record: deserialize_record(text)?,
            text: text.to_owned(),
        })
    }

    /// Set the next status, only while the record is exactly the one that was read.
    /// The name of the status is not enough: a run that was recovered and taken
    /// again has the same one, with another owner.
    pub(super) async fn replace_status(
        &self,
        id: &InvocationId,
        old: &StoredStatus,
        status: InvocationStatus,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let next = |record: &InvocationStatusRecord| {
            status_record_transition(Some(record), status, runner_id)
                .map_err(|e| status_machine_error_to_rustvello(e, id, record.status))
        };
        let new_record = next(&old.record)?;
        let result = self
            .pool
            .db()
            .await?
            .collection::<Document>(STATUS_COL)
            .update_one(
                doc! { "_id": id.as_str(), "record": old.text.as_str() },
                doc! { "$set": status_fields(&new_record)?, "$unset": { RATED: "" } },
            )
            .await
            .map_err(mongo_err)?;
        if result.matched_count > 0 {
            return Ok(new_record);
        }
        // Somebody was faster. Tell what a worker is told that asks after that.
        let now = self.stored_status(id).await?.record;
        next(&now)?;
        Err(RustvelloError::StatusRaceCondition {
            invocation_id: id.clone(),
            previous_status: old.record.status,
            expected_status: status,
            actual_status: now.status,
        })
    }
}

impl MongoOrchestrator {
    /// Whether one of these runs has ended or is unknown.
    async fn one_has_ended(&self, ids: &[&str]) -> RustvelloResult<bool> {
        let db = self.pool.db().await?;
        for block in ids.chunks(MAX_BATCH_IDS) {
            let open = doc! {
                "_id": { "$in": block },
                "status_name": { "$nin": status_names(InvocationStatus::final_statuses()) },
            };
            let open = db
                .collection::<Document>(STATUS_COL)
                .count_documents(open)
                .await
                .map_err(mongo_err)?;
            if open < block.len() as u64 {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Everything the orchestrator and the queue know of one run. The status document
/// goes first, so no other transaction about this run commits beside it.
async fn remove_records(
    db: &Database,
    session: &mut ClientSession,
    id: &InvocationId,
) -> Result<Leaving, TxError> {
    let status = db
        .collection::<Document>(STATUS_COL)
        .find_one_and_delete(doc! { "_id": id.as_str() })
        .session(&mut *session)
        .await?;
    let more = [super::PARKED_COL, SUBMISSIONS_COL, AUTO_PURGE_COL];
    for &collection in CONTROL_RECORDS[1..].iter().chain(&more) {
        db.collection::<Document>(collection)
            .delete_one(doc! { "_id": id.as_str() })
            .session(&mut *session)
            .await?;
    }
    let mut leaving = Leaving::new(status.as_ref().is_some_and(rate::is_rated));
    remove_entries(db, session, id, &mut leaving).await?;
    Ok(leaving)
}

#[async_trait]
impl OrchestratorStatus for MongoOrchestrator {
    fn backend_name(&self) -> &'static str {
        "MongoDB"
    }

    fn guarantee_profile(&self) -> Option<&'static str> {
        Some(self.pool.guarantee_profile())
    }

    fn runtime_publication(&self) -> Option<Arc<dyn RuntimePublication>> {
        let publication = MongoPublication::new(&self.pool)?;
        Some(Arc::new(publication))
    }

    fn rate_limits(&self) -> Option<Arc<dyn RateLimitStore>> {
        Some(Arc::new(MongoRateLimits {
            pool: Arc::clone(&self.pool),
        }))
    }

    /// Also on a replica set: the queue may be in another system.
    fn queue_intents(&self) -> Option<Arc<dyn QueueIntents>> {
        Some(Arc::new(MongoQueueIntents {
            pool: Arc::clone(&self.pool),
        }))
    }

    async fn register_invocation(&self, call: &CallDTO) -> RustvelloResult<InvocationId> {
        let id = InvocationId::new();
        self.register_invocation_with_id(&id, call, None).await?;
        Ok(id)
    }

    async fn get_invocation_status(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        Ok(self.stored_status(invocation_id).await?.record)
    }

    async fn set_invocation_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let old = self.stored_status(invocation_id).await?;
        self.replace_status(invocation_id, &old, status, runner_id)
            .await
    }

    /// The write counts only if the run is still as it was checked, so a retry
    /// stored in between is never started early.
    async fn claim_not_started(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let old = self.stored_status(invocation_id).await?;
        require_not_started(invocation_id, old.record.status)?;
        let pending = InvocationStatus::Pending;
        match self
            .replace_status(invocation_id, &old, pending, Some(runner_id))
            .await
        {
            Err(RustvelloError::StatusRaceCondition { actual_status, .. }) => {
                Err(claim_refused(invocation_id, actual_status))
            }
            taken => taken,
        }
    }

    async fn register_invocation_with_id(
        &self,
        invocation_id: &InvocationId,
        call: &CallDTO,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let record = InvocationStatusRecord {
            status: InvocationStatus::Registered,
            timestamp: Utc::now(),
            runner_id: runner_id.cloned(),
        };
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(STATUS_COL);
        let mut doc_to_insert = doc! {
            "_id": invocation_id.to_string(),
            "task_id": call.task_id.to_string(),
            "call_id": call.call_id.to_string(),
            "created_at": date(record.timestamp),
        };
        doc_to_insert.extend(status_fields(&record)?);
        // Insert only if not already present; ignore duplicate key error
        match col.insert_one(doc_to_insert).await {
            Ok(_) => {}
            Err(e) if is_duplicate_key(&e) => {}
            Err(e) => return Err(mongo_err(e)),
        }
        Ok(record)
    }

    /// Asks again and again: only a replica set could tell of a change by itself.
    async fn wait_for_end(&self, ids: &[InvocationId], at_most: Duration) -> RustvelloResult<()> {
        let ids: BTreeSet<&str> = ids.iter().map(InvocationId::as_str).collect();
        let ids = Vec::from_iter(ids);
        let started = tokio::time::Instant::now();
        let look = async {
            while !self.one_has_ended(&ids).await? {
                let pause = started.elapsed() / 10;
                tokio::time::sleep(pause.clamp(FIRST_PAUSE, LONGEST_PAUSE)).await;
            }
            Ok(())
        };
        tokio::time::timeout(at_most, look).await.unwrap_or(Ok(()))
    }

    async fn increment_invocation_retries(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<u32> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(Self::RETRIES_COL);
        let filter = doc! { "_id": invocation_id.to_string() };
        let update = doc! { "$inc": { "count": 1 } };
        col.update_one(filter, update)
            .upsert(true)
            .await
            .map_err(mongo_err)?;
        // Read back the new value
        let result = col
            .find_one(doc! { "_id": invocation_id.to_string() })
            .await
            .map_err(mongo_err)?;
        match result {
            Some(d) => Ok(d.get_i32("count").unwrap_or(0) as u32),
            None => Ok(0),
        }
    }

    async fn get_invocation_retries(&self, invocation_id: &InvocationId) -> RustvelloResult<u32> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(Self::RETRIES_COL);
        let result = col
            .find_one(doc! { "_id": invocation_id.to_string() })
            .await
            .map_err(mongo_err)?;
        Ok(result.and_then(|d| d.get_i32("count").ok()).unwrap_or(0) as u32)
    }

    async fn remove_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let inv_str = invocation_id.to_string();
        // PURGE RECORDS (control, MongoDB): ordered deletes; the task and call
        // indexes are fields of the status document. Schedule entry last.
        self.remove_from_concurrency_index(invocation_id).await?;
        if self.pool.transactions() {
            let id = invocation_id.clone();
            let leaving = transaction::run(&self.pool, async move |session| {
                remove_records(&db, session, &id).await
            })
            .await?;
            leaving.settle(&self.pool, Runs::Queue).await;
            return Ok(());
        }
        self.remove_parked_invocation(invocation_id).await?;
        for col_name in CONTROL_RECORDS {
            db.collection::<mongodb::bson::Document>(col_name)
                .delete_one(doc! { "_id": &inv_str })
                .await
                .map_err(mongo_err)?;
        }
        db.collection::<mongodb::bson::Document>(AUTO_PURGE_COL)
            .delete_one(doc! { "_id": &inv_str })
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        if self.pool.transactions() {
            forget_submissions(&db).await?;
        }
        for col_name in [
            STATUS_COL,
            super::WAITERS_COL,
            super::CC_COL,
            super::ADMISSION_COL,
            super::HEARTBEAT_COL,
            super::TURNS_COL,
            Self::RETRIES_COL,
            AUTO_PURGE_COL,
            super::PARKED_COL,
            super::INTENTS_COL,
        ]
        .into_iter()
        .chain(rate::PURGED)
        {
            db.collection::<mongodb::bson::Document>(col_name)
                .delete_many(doc! {})
                .await
                .map_err(mongo_err)?;
        }
        Ok(())
    }

    async fn schedule_auto_purge(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(AUTO_PURGE_COL);
        col.update_one(
            doc! { "_id": invocation_id.as_str() },
            doc! { "$set": { "scheduled_at": Utc::now().timestamp_millis() } },
        )
        .upsert(true)
        .await
        .map_err(mongo_err)?;
        Ok(())
    }

    async fn due_for_purge(
        &self,
        older_than: DateTime<Utc>,
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(AUTO_PURGE_COL);
        let mut cursor = col
            .find(doc! { "scheduled_at": { "$lte": older_than.timestamp_millis() } })
            .sort(doc! { "scheduled_at": 1 })
            .limit(i64::try_from(limit).unwrap_or(i64::MAX))
            .await
            .map_err(mongo_err)?;
        let mut due = Vec::new();
        use futures_util::StreamExt;
        while let Some(item) = StreamExt::next(&mut cursor).await {
            let document = item.map_err(mongo_err)?;
            let id = document
                .get_str("_id")
                .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
            due.push(InvocationId::from_string(id));
        }
        Ok(due)
    }
}
