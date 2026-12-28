use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mongodb::bson::{doc, Document};
use mongodb::{ClientSession, Database};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::trigger::{ReportNote, TriggerStore};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::trigger::{
    ConditionId, EventQuery, EventRecord, TriggerCondition, TriggerDefinitionDTO,
    TriggerDefinitionId, TriggerRunId, TriggerRunQuery, TriggerRunRecord, ValidCondition,
};

use crate::connection::{is_duplicate_key, mongo_err, MongoPool};
use crate::failpoints::boundary;
use crate::publication::{find_all, upsert};
use crate::transaction::{self, TxError};

const COND_COL: &str = "trg_conditions";
const TRIGGER_COL: &str = "trg_definitions";
const VALID_COL: &str = "trg_valid_conditions";
const CRON_EXEC_COL: &str = "trg_cron_executions";
const RUN_COL: &str = "trg_runs";
const EVENT_RECORD_COL: &str = "trg_event_records";
const TRIGGER_RUN_RECORD_COL: &str = "trg_trigger_run_records";
const REPORT_COL: &str = "trg_report_notes";

/// Not consumed yet. A consumed condition keeps its document for a while, without
/// the data, so recording the id again does nothing.
fn unconsumed() -> Document {
    doc! { "consumed_at": { "$exists": false } }
}

/// Filter and update that consume these conditions.
fn consume(ids: &[String]) -> (Document, Document) {
    let mut filter = unconsumed();
    filter.insert("_id", doc! { "$in": ids });
    let update = doc! {
        "$set": { "consumed_at": mongodb::bson::DateTime::now() },
        "$unset": { "data": "" },
    };
    (filter, update)
}

fn bson_time(at: DateTime<Utc>) -> mongodb::bson::DateTime {
    mongodb::bson::DateTime::from_millis(at.timestamp_millis())
}

/// MongoDB-backed trigger store.
#[non_exhaustive]
pub struct MongoTriggerStore {
    pool: Arc<MongoPool>,
}

impl MongoTriggerStore {
    pub fn new(pool: Arc<MongoPool>) -> Self {
        Self { pool }
    }
}

/// What is stored of a trigger run beside its `_id`.
fn trigger_run_fields(run: &TriggerRunRecord) -> RustvelloResult<Document> {
    let json = serde_json::to_string(run).map_err(|e| RustvelloError::Serialization {
        message: e.to_string(),
    })?;
    Ok(doc! {
        "data": json,
        "claimed_at": run.claimed_at.to_rfc3339(),
        "triggered_invocation_id": run.triggered_invocation_id.as_ref().map(ToString::to_string),
        "pending": run.is_pending(),
    })
}

/// Which of these documents exist.
async fn existing(
    db: &Database,
    session: &mut ClientSession,
    collection: &str,
    ids: &[&str],
) -> Result<HashSet<String>, TxError> {
    let found = find_all(db, session, collection, doc! { "_id": { "$in": ids } }).await?;
    Ok(found
        .iter()
        .filter_map(|document| document.get_str("_id").ok().map(ToOwned::to_owned))
        .collect())
}

async fn claim_runs(
    db: &Database,
    session: &mut ClientSession,
    records: &[TriggerRunRecord],
    consumed: &[String],
) -> Result<Vec<bool>, TxError> {
    let ids: Vec<&str> = records
        .iter()
        .map(|record| record.trigger_run_id.as_str())
        .collect();
    let mut taken = existing(db, session, RUN_COL, &ids).await?;
    let mut recorded = existing(db, session, TRIGGER_RUN_RECORD_COL, &ids).await?;
    let mut claims = Vec::new();
    let mut claimed = Vec::with_capacity(records.len());
    for (record, id) in records.iter().zip(ids) {
        let first = taken.insert(id.to_owned());
        if first {
            claims.push(doc! { "_id": id, "claimed": true });
        }
        if recorded.insert(id.to_owned()) || first {
            let fields = trigger_run_fields(record)?;
            upsert(db, session, TRIGGER_RUN_RECORD_COL, id, fields).await?;
        }
        claimed.push(first);
    }
    if !claims.is_empty() {
        // Claimed by another process meanwhile: the transaction starts again.
        db.collection::<Document>(RUN_COL)
            .insert_many(claims)
            .session(&mut *session)
            .await?;
    }
    if !consumed.is_empty() {
        let (filter, update) = consume(consumed);
        db.collection::<Document>(VALID_COL)
            .update_many(filter, update)
            .session(&mut *session)
            .await?;
    }
    let subject = records
        .first()
        .map_or("", |record| record.trigger_run_id.as_str());
    boundary("trigger.claim.before_commit", subject).await?;
    Ok(claimed)
}

#[async_trait]
impl TriggerStore for MongoTriggerStore {
    async fn register_condition(
        &self,
        condition: &TriggerCondition,
    ) -> RustvelloResult<ConditionId> {
        let cond_id = condition.condition_id();
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(COND_COL);
        let json = serde_json::to_string(condition).map_err(|e| RustvelloError::Serialization {
            message: e.to_string(),
        })?;

        let task_ids: Vec<String> = condition
            .source_task_ids()
            .iter()
            .map(ToString::to_string)
            .collect();

        // Classify condition type for efficient server-side queries
        let condition_type = match condition {
            TriggerCondition::Cron(_) => "Cron",
            TriggerCondition::Event(_) => "Event",
            TriggerCondition::Status(_) => "Status",
            TriggerCondition::Result(_) => "Result",
            TriggerCondition::Exception(_) => "Exception",
            TriggerCondition::Composite(_) => "Composite",
            _ => "Other",
        };

        let mut set_fields = doc! {
            "data": &json,
            "task_ids": &task_ids,
            "condition_type": condition_type,
        };

        // Store event_code for direct querying
        if let TriggerCondition::Event(ev) = condition {
            set_fields.insert("event_code", ev.event_code.clone());
        }

        let update_doc = doc! { "$set": set_fields };

        let filter = doc! { "_id": cond_id.as_str().to_owned() };
        col.update_one(filter, update_doc)
            .upsert(true)
            .await
            .map_err(mongo_err)?;

        Ok(cond_id)
    }

    async fn get_condition(&self, id: &ConditionId) -> RustvelloResult<Option<TriggerCondition>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(COND_COL);
        let filter = doc! { "_id": &id.as_str() };
        let result = col.find_one(filter).await.map_err(mongo_err)?;
        match result {
            Some(d) => {
                let s = d
                    .get_str("data")
                    .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
                let c: TriggerCondition =
                    serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                Ok(Some(c))
            }
            None => Ok(None),
        }
    }

    async fn get_conditions_for_task(
        &self,
        task_id: &TaskId,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(COND_COL);
        let filter = doc! { "task_ids": task_id.to_string() };
        let mut cursor = col.find(filter).await.map_err(mongo_err)?;

        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let (Ok(id), Ok(data)) = (d.get_str("_id"), d.get_str("data")) {
                let cond: TriggerCondition =
                    serde_json::from_str(data).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push((ConditionId::from(id.to_string()), cond));
            }
        }
        Ok(result)
    }

    async fn get_cron_conditions(&self) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(COND_COL);
        // Server-side filter by condition_type instead of fetching all and filtering client-side
        let mut cursor = col
            .find(doc! { "condition_type": "Cron" })
            .await
            .map_err(mongo_err)?;

        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let (Ok(id), Ok(data)) = (d.get_str("_id"), d.get_str("data")) {
                let cond: TriggerCondition =
                    serde_json::from_str(data).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push((ConditionId::from(id.to_string()), cond));
            }
        }
        Ok(result)
    }

    async fn get_event_conditions(
        &self,
        event_code: &str,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(COND_COL);
        // Server-side filter by condition_type and event_code
        let mut cursor = col
            .find(doc! { "condition_type": "Event", "event_code": event_code })
            .await
            .map_err(mongo_err)?;

        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let (Ok(id), Ok(data)) = (d.get_str("_id"), d.get_str("data")) {
                let cond: TriggerCondition =
                    serde_json::from_str(data).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push((ConditionId::from(id.to_string()), cond));
            }
        }
        Ok(result)
    }

    async fn register_trigger(&self, trigger: &TriggerDefinitionDTO) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(TRIGGER_COL);
        let json = serde_json::to_string(trigger).map_err(|e| RustvelloError::Serialization {
            message: e.to_string(),
        })?;

        let cond_ids: Vec<String> = trigger
            .condition_ids
            .iter()
            .map(|c| c.as_str().to_owned())
            .collect();

        let filter = doc! { "_id": &trigger.trigger_id.as_str() };
        let update = doc! {
            "$set": {
                "data": &json,
                "task_id": trigger.task_id.to_string(),
                "condition_ids": &cond_ids,
            }
        };
        col.update_one(filter, update)
            .upsert(true)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn get_trigger(
        &self,
        id: &TriggerDefinitionId,
    ) -> RustvelloResult<Option<TriggerDefinitionDTO>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(TRIGGER_COL);
        let filter = doc! { "_id": &id.as_str() };
        let result = col.find_one(filter).await.map_err(mongo_err)?;
        match result {
            Some(d) => {
                let s = d
                    .get_str("data")
                    .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
                let t: TriggerDefinitionDTO =
                    serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                Ok(Some(t))
            }
            None => Ok(None),
        }
    }

    async fn get_triggers_for_condition(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Vec<TriggerDefinitionDTO>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(TRIGGER_COL);
        let filter = doc! { "condition_ids": cond_id.as_str() };
        let mut cursor = col.find(filter).await.map_err(mongo_err)?;

        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(s) = d.get_str("data") {
                let t: TriggerDefinitionDTO =
                    serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push(t);
            }
        }
        Ok(result)
    }

    async fn remove_triggers_for_task(&self, task_id: &TaskId) -> RustvelloResult<u32> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(TRIGGER_COL);
        let filter = doc! { "task_id": task_id.to_string() };
        let result = col.delete_many(filter).await.map_err(mongo_err)?;
        Ok(u32::try_from(result.deleted_count).unwrap_or(u32::MAX))
    }

    async fn record_valid_condition(&self, vc: &ValidCondition) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(VALID_COL);
        let json = serde_json::to_string(vc).map_err(|e| RustvelloError::Serialization {
            message: e.to_string(),
        })?;
        let filter = doc! { "_id": &vc.valid_condition_id };
        let update = doc! { "$setOnInsert": { "data": &json } };
        match col.update_one(filter, update).upsert(true).await {
            Ok(_) => Ok(()),
            // Another process recorded it at the same time.
            Err(e) if is_duplicate_key(&e) => Ok(()),
            Err(e) => Err(mongo_err(e)),
        }
    }

    async fn get_valid_conditions(&self) -> RustvelloResult<Vec<ValidCondition>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(VALID_COL);
        let mut cursor = col.find(unconsumed()).await.map_err(mongo_err)?;

        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(s) = d.get_str("data") {
                let vc: ValidCondition =
                    serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push(vc);
            }
        }
        Ok(result)
    }

    async fn clear_valid_conditions(&self, ids: &[String]) -> RustvelloResult<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(VALID_COL);
        let (filter, update) = consume(ids);
        col.update_many(filter, update).await.map_err(mongo_err)?;
        Ok(())
    }

    async fn forget_consumed_conditions(
        &self,
        consumed_before: DateTime<Utc>,
    ) -> RustvelloResult<u64> {
        let db = self.pool.db().await?;
        let col = db.collection::<Document>(VALID_COL);
        let filter = doc! { "consumed_at": { "$lt": bson_time(consumed_before) } };
        let forgotten = col.delete_many(filter).await.map_err(mongo_err)?;
        Ok(forgotten.deleted_count)
    }

    async fn note_report(&self, note: &ReportNote) -> RustvelloResult<()> {
        let json = serde_json::to_string(note).map_err(|e| RustvelloError::Serialization {
            message: e.to_string(),
        })?;
        let db = self.pool.db().await?;
        let col = db.collection::<Document>(REPORT_COL);
        let document = doc! {
            "_id": &note.note_id,
            "noted_at": bson_time(note.noted_at),
            "data": json,
        };
        col.insert_one(document).await.map_err(mongo_err)?;
        Ok(())
    }

    async fn clear_report(&self, note_id: &str) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<Document>(REPORT_COL);
        col.delete_one(doc! { "_id": note_id })
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn open_reports(
        &self,
        noted_before: DateTime<Utc>,
        skip: usize,
        limit: usize,
    ) -> RustvelloResult<Vec<ReportNote>> {
        // No limit at all is what 0 means to the server.
        if limit == 0 {
            return Ok(Vec::new());
        }
        let db = self.pool.db().await?;
        let col = db.collection::<Document>(REPORT_COL);
        let mut cursor = col
            .find(doc! { "noted_at": { "$lte": bson_time(noted_before) } })
            .sort(doc! { "noted_at": 1, "_id": 1 })
            .skip(skip as u64)
            .limit(i64::try_from(limit).unwrap_or(i64::MAX))
            .await
            .map_err(mongo_err)?;
        let mut notes = Vec::new();
        use futures_util::StreamExt;
        while let Some(item) = StreamExt::next(&mut cursor).await {
            let document = item.map_err(mongo_err)?;
            let json = document
                .get_str("data")
                .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
            let note: ReportNote =
                serde_json::from_str(json).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            notes.push(note);
        }
        Ok(notes)
    }

    async fn get_last_cron_execution(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Option<DateTime<Utc>>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(CRON_EXEC_COL);
        let filter = doc! { "_id": cond_id.as_str() };
        let result = col.find_one(filter).await.map_err(mongo_err)?;
        match result {
            Some(d) => {
                let ts = d
                    .get_str("timestamp")
                    .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
                let dt = DateTime::parse_from_rfc3339(ts)
                    .map(|d| d.with_timezone(&Utc))
                    .map_err(|e| RustvelloError::Serialization {
                        message: format!("cron timestamp: {}", e),
                    })?;
                Ok(Some(dt))
            }
            None => Ok(None),
        }
    }

    async fn store_cron_execution(
        &self,
        cond_id: &ConditionId,
        time: DateTime<Utc>,
        expected_last: Option<DateTime<Utc>>,
    ) -> RustvelloResult<bool> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(CRON_EXEC_COL);

        // Atomic compare-and-swap: filter includes the expected timestamp value
        let filter = match expected_last {
            Some(ts) => doc! { "_id": cond_id.as_str(), "timestamp": ts.to_rfc3339() },
            None => doc! { "_id": cond_id.as_str(), "timestamp": { "$exists": false } },
        };
        let update = doc! { "$set": { "timestamp": time.to_rfc3339() } };

        let result = col
            .update_one(filter, update)
            .upsert(expected_last.is_none())
            .await;

        match result {
            Ok(r) => Ok(r.matched_count > 0 || r.upserted_id.is_some()),
            // Another runner was faster on the first execution.
            Err(e) if is_duplicate_key(&e) => Ok(false),
            Err(e) => Err(mongo_err(e)),
        }
    }

    async fn claim_trigger_run(&self, run_id: &TriggerRunId) -> RustvelloResult<bool> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(RUN_COL);
        let doc = doc! { "_id": run_id.as_str().to_owned(), "claimed": true };
        match col.insert_one(doc).await {
            Ok(_) => Ok(true),
            Err(e) if is_duplicate_key(&e) => Ok(false),
            Err(e) => Err(mongo_err(e)),
        }
    }

    fn atomic_trigger_claims(&self) -> bool {
        self.pool.transactions()
    }

    async fn claim_trigger_runs_with_records(
        &self,
        records: &[TriggerRunRecord],
        consumed: &[String],
    ) -> RustvelloResult<Vec<bool>> {
        if self.pool.transactions() {
            let db = self.pool.db().await?;
            let (runs, conditions) = (records.to_vec(), consumed.to_vec());
            let claimed = transaction::run(&self.pool, async move |session| {
                claim_runs(&db, session, &runs, &conditions).await
            })
            .await?;
            let subject = records
                .first()
                .map_or("", |record| record.trigger_run_id.as_str());
            boundary("trigger.claim.after_commit", subject).await?;
            return Ok(claimed);
        }
        // The default of the trait: the next evaluation repairs what a kill left.
        let mut claimed = Vec::with_capacity(records.len());
        for record in records {
            let run_id = record.trigger_run_id.as_str();
            let first = self.claim_trigger_run(&record.trigger_run_id).await?;
            rustvello_core::failpoints::boundary("trigger.claim.claimed", run_id).await?;
            let recorded = !first
                && self
                    .get_trigger_run(&record.trigger_run_id)
                    .await?
                    .is_some();
            if !recorded {
                self.store_trigger_run(record).await?;
            }
            rustvello_core::failpoints::boundary("trigger.claim.recorded", run_id).await?;
            claimed.push(first);
        }
        self.clear_valid_conditions(consumed).await?;
        Ok(claimed)
    }

    async fn store_event(&self, event: &EventRecord) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(EVENT_RECORD_COL);
        let json = serde_json::to_string(event).map_err(|e| RustvelloError::Serialization {
            message: e.to_string(),
        })?;
        col.update_one(
            doc! { "_id": &event.event_id },
            doc! {
                "$set": {
                    "data": json,
                    "event_code": &event.event_code,
                    "timestamp": event.timestamp.to_rfc3339(),
                    "emitted_by_invocation_id": event.emitted_by_invocation_id.as_ref().map(ToString::to_string),
                }
            },
        )
        .upsert(true)
        .await
        .map_err(mongo_err)?;
        Ok(())
    }

    async fn get_event(&self, event_id: &str) -> RustvelloResult<Option<EventRecord>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(EVENT_RECORD_COL);
        let record = col
            .find_one(doc! { "_id": event_id })
            .await
            .map_err(mongo_err)?;
        record
            .map(|value| {
                let json = value
                    .get_str("data")
                    .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
                serde_json::from_str(json).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })
            })
            .transpose()
    }

    async fn get_events(&self, query: &EventQuery) -> RustvelloResult<Vec<EventRecord>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(EVENT_RECORD_COL);
        let mut cursor = col.find(doc! {}).await.map_err(mongo_err)?;
        let mut events = Vec::new();
        use futures_util::StreamExt;
        while let Some(item) = StreamExt::next(&mut cursor).await {
            let document = item.map_err(mongo_err)?;
            let json = document
                .get_str("data")
                .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
            let event: EventRecord =
                serde_json::from_str(json).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            if query
                .event_code
                .as_ref()
                .is_some_and(|code| code != &event.event_code)
                || query
                    .emitted_by_invocation_id
                    .as_ref()
                    .is_some_and(|id| event.emitted_by_invocation_id.as_ref() != Some(id))
                || query.start.is_some_and(|start| event.timestamp < start)
                || query.end.is_some_and(|end| event.timestamp > end)
            {
                continue;
            }
            events.push(event);
        }
        events.sort_by_key(|left| std::cmp::Reverse(left.timestamp));
        if let Some(limit) = query.limit {
            events.truncate(limit);
        }
        Ok(events)
    }

    async fn store_trigger_run(&self, run: &TriggerRunRecord) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(TRIGGER_RUN_RECORD_COL);
        col.update_one(
            doc! { "_id": run.trigger_run_id.as_str() },
            doc! { "$set": trigger_run_fields(run)? },
        )
        .upsert(true)
        .await
        .map_err(mongo_err)?;
        Ok(())
    }

    async fn get_pending_trigger_runs(
        &self,
        limit: usize,
    ) -> RustvelloResult<Vec<TriggerRunRecord>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(TRIGGER_RUN_RECORD_COL);
        let mut cursor = col
            .find(doc! { "pending": true })
            .sort(doc! { "claimed_at": 1 })
            .limit(i64::try_from(limit).unwrap_or(i64::MAX))
            .await
            .map_err(mongo_err)?;
        let mut runs = Vec::new();
        use futures_util::StreamExt;
        while let Some(item) = StreamExt::next(&mut cursor).await {
            let document = item.map_err(mongo_err)?;
            let json = document
                .get_str("data")
                .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
            let run: TriggerRunRecord =
                serde_json::from_str(json).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            runs.push(run);
        }
        Ok(runs)
    }

    async fn get_trigger_run(
        &self,
        run_id: &TriggerRunId,
    ) -> RustvelloResult<Option<TriggerRunRecord>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(TRIGGER_RUN_RECORD_COL);
        let record = col
            .find_one(doc! { "_id": run_id.as_str() })
            .await
            .map_err(mongo_err)?;
        record
            .map(|value| {
                let json = value
                    .get_str("data")
                    .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
                serde_json::from_str(json).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })
            })
            .transpose()
    }

    async fn get_trigger_runs(
        &self,
        query: &TriggerRunQuery,
    ) -> RustvelloResult<Vec<TriggerRunRecord>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(TRIGGER_RUN_RECORD_COL);
        let mut cursor = col.find(doc! {}).await.map_err(mongo_err)?;
        let mut runs = Vec::new();
        use futures_util::StreamExt;
        while let Some(item) = StreamExt::next(&mut cursor).await {
            let document = item.map_err(mongo_err)?;
            let json = document
                .get_str("data")
                .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
            let run: TriggerRunRecord =
                serde_json::from_str(json).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            if query
                .event_id
                .as_ref()
                .is_some_and(|event_id| !run.event_ids().contains(&event_id.as_str()))
                || query
                    .source_invocation_id
                    .as_ref()
                    .is_some_and(|invocation_id| {
                        !run.source_invocation_ids().contains(&invocation_id)
                    })
                || query
                    .triggered_invocation_id
                    .as_ref()
                    .is_some_and(|invocation_id| {
                        run.triggered_invocation_id.as_ref() != Some(invocation_id)
                    })
                || query.start.is_some_and(|start| run.claimed_at < start)
                || query.end.is_some_and(|end| run.claimed_at > end)
            {
                continue;
            }
            runs.push(run);
        }
        runs.sort_by_key(|left| std::cmp::Reverse(left.claimed_at));
        if let Some(limit) = query.limit {
            runs.truncate(limit);
        }
        Ok(runs)
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        for col_name in [
            COND_COL,
            TRIGGER_COL,
            VALID_COL,
            CRON_EXEC_COL,
            RUN_COL,
            EVENT_RECORD_COL,
            TRIGGER_RUN_RECORD_COL,
            REPORT_COL,
        ] {
            let col = db.collection::<mongodb::bson::Document>(col_name);
            col.delete_many(doc! {}).await.map_err(mongo_err)?;
        }
        Ok(())
    }

    async fn get_all_conditions(&self) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(COND_COL);
        let mut cursor = col.find(doc! {}).await.map_err(mongo_err)?;

        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let (Ok(id), Ok(data)) = (d.get_str("_id"), d.get_str("data")) {
                let cond: TriggerCondition =
                    serde_json::from_str(data).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push((ConditionId::from(id.to_string()), cond));
            }
        }
        Ok(result)
    }
}
