use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mongodb::bson::{doc, Document};

use rustvello_core::error::{status_machine_error_to_rustvello, RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{
    claim_refused, require_not_started, OrchestratorConcurrency, OrchestratorStatus,
};
use rustvello_core::page::MAX_BATCH_IDS;
use rustvello_core::queue_intent::QueueIntents;
use rustvello_core::rate::RateLimitStore;
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::{status_record_transition, InvocationStatus, InvocationStatusRecord};

use super::intents::MongoQueueIntents;
use super::rate::{self, MongoRateLimits, RATED};
use super::{
    deserialize_record, serialize_record, status_names, Mongo3Orchestrator, AUTO_PURGE_COL, CC_COL,
    HEARTBEAT_COL, STATUS_COL, WAITERS_COL,
};
use crate::connection::{is_duplicate_key, mongo_err};
use crate::page::date;

/// PURGE RECORDS (control, MongoDB 3.6): collections holding one invocation's
/// control records under its `_id`.
const CONTROL_RECORDS: &[&str] = &[STATUS_COL, WAITERS_COL, "orch_retries", super::INTENTS_COL];

/// Pauses between two looks of [`wait_for_end`](OrchestratorStatus::wait_for_end): a
/// tenth of the wait so far, so that an end is seen at most that much late.
const FIRST_PAUSE: Duration = Duration::from_millis(50);
const LONGEST_PAUSE: Duration = Duration::from_secs(1);

/// The fields of a status document that change with the status.
fn status_fields(record: &InvocationStatusRecord) -> RustvelloResult<Document> {
    Ok(doc! {
        "status_name": record.status.to_string(),
        "runner_id": record.runner_id.as_ref().map(RunnerId::as_str),
        "since": date(record.timestamp),
        "record": serialize_record(record)?,
    })
}

/// A status record, and the text it is stored as.
pub(super) struct StoredStatus {
    text: String,
    pub(super) record: InvocationStatusRecord,
}

impl Mongo3Orchestrator {
    pub(super) async fn stored_status(&self, id: &InvocationId) -> RustvelloResult<StoredStatus> {
        let document = self
            .pool
            .db()
            .await?
            .collection::<Document>(STATUS_COL)
            .find_one(doc! { "_id": id.as_str() }, None)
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
                None,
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
                .count_documents(open, None)
                .await
                .map_err(mongo_err)?;
            if open < block.len() as u64 {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[async_trait]
impl OrchestratorStatus for Mongo3Orchestrator {
    fn backend_name(&self) -> &'static str {
        "MongoDB 3.6"
    }

    fn guarantee_profile(&self) -> Option<&'static str> {
        Some("mongodb3")
    }

    fn rate_limits(&self) -> Option<Arc<dyn RateLimitStore>> {
        Some(Arc::new(MongoRateLimits {
            pool: Arc::clone(&self.pool),
        }))
    }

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
        match col.insert_one(doc_to_insert, None).await {
            Ok(_) => {}
            Err(e) if is_duplicate_key(&e) => {}
            Err(e) => return Err(mongo_err(e)),
        }
        Ok(record)
    }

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
        let col = db.collection::<mongodb::bson::Document>("orch_retries");
        let filter = doc! { "_id": invocation_id.to_string() };
        let update = doc! { "$inc": { "count": 1 } };
        col.update_one(
            filter,
            update,
            Some(
                mongodb::options::UpdateOptions::builder()
                    .upsert(true)
                    .build(),
            ),
        )
        .await
        .map_err(mongo_err)?;
        // Read back the new value
        let result = col
            .find_one(doc! { "_id": invocation_id.to_string() }, None)
            .await
            .map_err(mongo_err)?;
        match result {
            Some(d) => Ok(d.get_i32("count").unwrap_or(0) as u32),
            None => Ok(0),
        }
    }

    async fn get_invocation_retries(&self, invocation_id: &InvocationId) -> RustvelloResult<u32> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>("orch_retries");
        let result = col
            .find_one(doc! { "_id": invocation_id.to_string() }, None)
            .await
            .map_err(mongo_err)?;
        Ok(result.and_then(|d| d.get_i32("count").ok()).unwrap_or(0) as u32)
    }

    async fn remove_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let inv_str = invocation_id.to_string();
        // PURGE RECORDS (control, MongoDB 3.6): ordered deletes; the task and
        // call indexes are fields of the status document. Schedule entry last.
        self.remove_from_concurrency_index(invocation_id).await?;
        self.remove_parked_invocation(invocation_id).await?;
        for col_name in CONTROL_RECORDS {
            db.collection::<mongodb::bson::Document>(col_name)
                .delete_one(doc! { "_id": &inv_str }, None)
                .await
                .map_err(mongo_err)?;
        }
        db.collection::<mongodb::bson::Document>(AUTO_PURGE_COL)
            .delete_one(doc! { "_id": &inv_str }, None)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        for col_name in [
            STATUS_COL,
            WAITERS_COL,
            CC_COL,
            HEARTBEAT_COL,
            super::TURNS_COL,
            "orch_retries",
            AUTO_PURGE_COL,
            super::PARKED_COL,
            super::PLACES_COL,
            super::INTENTS_COL,
        ]
        .into_iter()
        .chain(rate::PURGED)
        {
            db.collection::<mongodb::bson::Document>(col_name)
                .delete_many(doc! {}, None)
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
            Some(
                mongodb::options::UpdateOptions::builder()
                    .upsert(true)
                    .build(),
            ),
        )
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
        let options = mongodb::options::FindOptions::builder()
            .sort(doc! { "scheduled_at": 1 })
            .limit(i64::try_from(limit).unwrap_or(i64::MAX))
            .build();
        let mut cursor = col
            .find(
                doc! { "scheduled_at": { "$lte": older_than.timestamp_millis() } },
                Some(options),
            )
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
