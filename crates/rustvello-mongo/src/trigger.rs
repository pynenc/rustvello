use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mongodb::bson::{doc, Bson, Document};
use mongodb::{ClientSession, Database};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{
    EventCursor, EventFilter, Order, Page, PageSize, TriggerRunCursor, TriggerRunFilter,
};
use rustvello_core::trigger::{ReportNote, TriggerStore};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::trigger::{
    ConditionId, EventRecord, TriggerCondition, TriggerDefinitionDTO, TriggerDefinitionId,
    TriggerRunId, TriggerRunRecord, ValidCondition,
};

use crate::connection::{is_duplicate_key, mongo_err, MongoPool};
use crate::failpoints::boundary;
use crate::indexes;
use crate::orchestrator::blocking;
use crate::page::{self, date, Lines};
use crate::publication::{find_all, upsert};
use crate::transaction::{self, TxError};

const COND_COL: &str = "trg_conditions";
const TRIGGER_COL: &str = "trg_definitions";
pub(crate) const VALID_COL: &str = "trg_valid_conditions";
const CRON_EXEC_COL: &str = "trg_cron_executions";
const RUN_COL: &str = "trg_runs";
pub(crate) const EVENT_RECORD_COL: &str = "trg_event_records";
pub(crate) const TRIGGER_RUN_RECORD_COL: &str = "trg_trigger_run_records";
const REPORT_COL: &str = "trg_report_notes";

/// Not consumed yet. A consumed condition keeps its document for a while, without
/// the data, so recording the id again does nothing. It is no longer listed under its
/// condition: its `condition_id` is empty.
fn unconsumed() -> Document {
    doc! { "consumed_at": { "$exists": false } }
}

/// Filter and update that consume these conditions.
fn consume(ids: &[String]) -> (Document, Document) {
    let mut filter = unconsumed();
    filter.insert("_id", doc! { "$in": ids });
    let update = doc! {
        "$set": { "consumed_at": mongodb::bson::DateTime::now(), "condition_id": "" },
        "$unset": { "data": "" },
    };
    (filter, update)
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

    /// Delete these lines, and before them what the collections in `also` have under the
    /// same ids. Returns how many lines.
    async fn forget(&self, lines: Lines, also: &[&str]) -> RustvelloResult<usize> {
        let collection = lines.collection;
        let old = lines.read(&self.pool).await?;
        let ids: Vec<&str> = old
            .iter()
            .filter_map(|line| line.get_str("_id").ok())
            .collect();
        if ids.is_empty() {
            return Ok(0);
        }
        let db = self.pool.db().await?;
        for name in also.iter().copied().chain([collection]) {
            db.collection::<Document>(name)
                .delete_many(doc! { "_id": { "$in": &ids } })
                .await
                .map_err(mongo_err)?;
        }
        Ok(ids.len())
    }

    /// Give the events or trigger runs of an older version the date they are listed and
    /// forgotten by. It had their time as text in the field `said`. One call does a
    /// bounded part, so every pass calls it again.
    async fn adopt_dates(&self, collection: &'static str, said: &str) -> RustvelloResult<()> {
        let undated = Lines {
            collection,
            filter: doc! { "at": Bson::Null },
            index: indexes::by_moment(),
            fields: doc! { said: 1 },
            most: PageSize::MAX.get(),
            ..Lines::default()
        };
        let undated = undated.read(&self.pool).await?;
        if undated.is_empty() {
            return Ok(());
        }
        let updates: Vec<Document> = undated
            .iter()
            .filter_map(|line| {
                let same = doc! { "_id": line.get("_id")?.clone(), "at": Bson::Null };
                Some(doc! { "q": same, "u": { "$set": { "at": date(said_time(line, said)) } } })
            })
            .collect();
        let command = doc! { "update": collection, "updates": updates, "ordered": false };
        let db = self.pool.db().await?;
        // Without upserts there is nothing to repeat.
        blocking::update_all(&db, command, "dating the lines of an older version").await?;
        Ok(())
    }

    async fn page_of_trigger_runs(
        &self,
        mut lines: Lines,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        lines.most = size.and_one();
        let page = Page::of(lines.read(&self.pool).await?, size, |last| {
            let id = last.get_str("_id").unwrap_or_default();
            TriggerRunCursor::new(page::time(last, "at"), id.into())
        });
        let items = page.items.iter().map(page::from_data);
        Ok(Page {
            items: items.collect::<RustvelloResult<_>>()?,
            next: page.next,
        })
    }

    /// Give the conditions of an older version the field they are listed by.
    async fn adopt_conditions(&self) -> RustvelloResult<()> {
        let mut filter = unconsumed();
        filter.insert("condition_id", Bson::Null);
        let old = Lines {
            collection: VALID_COL,
            filter,
            index: indexes::valid_by_condition(),
            most: PageSize::MAX.get(),
            ..Lines::default()
        };
        let mut found: HashMap<ConditionId, Vec<String>> = HashMap::new();
        for document in old.read(&self.pool).await? {
            let valid: ValidCondition = page::from_data(&document)?;
            let same = found.entry(valid.condition_id).or_default();
            same.push(valid.valid_condition_id);
        }
        let db = self.pool.db().await?;
        for (condition, ids) in found {
            let mut these = unconsumed();
            these.insert("_id", doc! { "$in": ids });
            let listed = doc! { "$set": { "condition_id": condition.as_str() } };
            db.collection::<Document>(VALID_COL)
                .update_many(these, listed)
                .await
                .map_err(mongo_err)?;
        }
        Ok(())
    }
}

/// The time that an older version wrote as text. One that cannot be read is the oldest.
fn said_time(line: &Document, field: &str) -> DateTime<Utc> {
    line.get_str(field)
        .ok()
        .and_then(|text| DateTime::parse_from_rfc3339(text).ok())
        .map_or(page::OLDEST, |at| at.with_timezone(&Utc))
}

/// The ids of the oldest events from before `before`.
fn old_events(before: DateTime<Utc>, most: usize) -> Lines {
    Lines {
        collection: EVENT_RECORD_COL,
        filter: doc! { "at": { "$lt": date(before) } },
        index: indexes::by_moment(),
        sort: page::sorted_by("at", Order::OldestFirst),
        fields: doc! { "_id": 1 },
        most,
        ..Lines::default()
    }
}

/// The ids of the oldest trigger runs from before `before`. The pending ones stay, and
/// the index has them apart: however many there are, they are not read.
fn old_trigger_runs(before: DateTime<Utc>, most: usize) -> Lines {
    Lines {
        collection: TRIGGER_RUN_RECORD_COL,
        filter: doc! { "pending": false, "at": { "$lt": date(before) } },
        index: indexes::by_moment_with("pending"),
        sort: page::sorted_by("at", Order::OldestFirst),
        fields: doc! { "_id": 1 },
        most,
        ..Lines::default()
    }
}

/// Claimed trigger runs whose run is not submitted yet, the first claimed first; the
/// caller says how many.
fn pending_runs(after: Option<&TriggerRunCursor>) -> Lines {
    let order = Order::OldestFirst;
    let after = after.map(|after| (after.claimed, after.id.as_str().into()));
    let mut filter = page::part("at", (None, None), after, order);
    filter.insert("pending", true);
    Lines {
        collection: TRIGGER_RUN_RECORD_COL,
        filter,
        index: indexes::by_moment_with("pending"),
        sort: page::sorted_by("at", order),
        ..Lines::default()
    }
}

/// The events that fit, the newest first; the caller says how many.
///
/// The index is in the order of the time only below one value of each field before it,
/// so a flag that nobody asked for gets all its values. An event of an older version
/// has no flags: it is in the list, but not when somebody asks for a flag.
fn events(wanted: &EventFilter, after: Option<&EventCursor>) -> Lines {
    const EMITTED_BY: &str = "emitted_by_invocation_id";
    let order = Order::NewestFirst;
    let after = after.map(|after| (after.at, after.id.as_str().into()));
    let mut filter = page::part("at", (wanted.start, wanted.end), after, order);
    let mut index = indexes::by_moment();
    if let Some(run) = &wanted.emitted_by {
        filter.insert(EMITTED_BY, run.as_str());
        index = indexes::by_moment_with(EMITTED_BY);
    } else if wanted.event_code.is_some() {
        let any = doc! { "$in": [Bson::Null, false, true] };
        filter.extend(doc! { "matched": any.clone(), "triggered": any });
        index = indexes::events_by_code();
    } else if wanted.matched.is_some() || wanted.triggered.is_some() {
        let any = doc! { "$in": [false, true] };
        filter.extend(doc! { "matched": any.clone(), "triggered": any });
        index = indexes::events_by_use();
    }
    if let Some(code) = &wanted.event_code {
        filter.insert("event_code", code.as_str());
    }
    for (flag, value) in [("matched", wanted.matched), ("triggered", wanted.triggered)] {
        if let Some(value) = value {
            filter.insert(flag, value);
        }
    }
    Lines {
        collection: EVENT_RECORD_COL,
        filter,
        index,
        sort: page::sorted_by("at", order),
        ..Lines::default()
    }
}

/// The trigger runs that fit, the last claimed first; the caller says how many.
fn trigger_runs(wanted: &TriggerRunFilter, after: Option<&TriggerRunCursor>) -> Lines {
    let order = Order::NewestFirst;
    let after = after.map(|after| (after.claimed, after.id.as_str().into()));
    let mut filter = page::part("at", (wanted.start, wanted.end), after, order);
    let mut index = indexes::by_moment();
    let fields = [
        (
            "triggered_invocation_id",
            wanted.started.as_ref().map(InvocationId::as_str),
        ),
        (
            "source_ids",
            wanted.source.as_ref().map(InvocationId::as_str),
        ),
        ("event_ids", wanted.event_id.as_deref()),
    ];
    for (field, value) in fields {
        if let Some(value) = value {
            filter.insert(field, value);
            index = indexes::by_moment_with(field);
        }
    }
    Lines {
        collection: TRIGGER_RUN_RECORD_COL,
        filter,
        index,
        sort: page::sorted_by("at", order),
        ..Lines::default()
    }
}

/// What is stored of a trigger run beside its `_id`.
fn trigger_run_fields(run: &TriggerRunRecord) -> RustvelloResult<Document> {
    let json = serde_json::to_string(run).map_err(|e| RustvelloError::Serialization {
        message: e.to_string(),
    })?;
    let sources = run.source_invocation_ids().into_iter();
    let sources: Vec<&str> = sources.map(InvocationId::as_str).collect();
    Ok(doc! {
        "data": json,
        "at": date(run.claimed_at),
        "event_ids": run.event_ids(),
        "source_ids": sources,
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
        let condition = vc.condition_id.as_str();
        let update = doc! { "$setOnInsert": { "data": &json, "condition_id": condition } };
        match col.update_one(filter, update).upsert(true).await {
            Ok(_) => Ok(()),
            // Another process recorded it at the same time.
            Err(e) if is_duplicate_key(&e) => Ok(()),
            Err(e) => Err(mongo_err(e)),
        }
    }

    async fn satisfied_conditions(
        &self,
        after: Option<&ConditionId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ConditionId, ConditionId>> {
        if after.is_none() {
            self.adopt_conditions().await?;
        }
        // Those that were consumed are under the empty id.
        let after = after.map_or("", ConditionId::as_str);
        let db = self.pool.db().await?;
        let found = db
            .collection::<Document>(VALID_COL)
            .distinct("condition_id", doc! { "condition_id": { "$gt": after } })
            .await
            .map_err(mongo_err)?;
        let found = found.iter().filter_map(Bson::as_str);
        let mut ids: Vec<ConditionId> = found.map(ConditionId::from).collect();
        ids.sort_unstable();
        Ok(Page::of(ids, size, ConditionId::clone))
    }

    async fn valid_conditions(
        &self,
        condition: &ConditionId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<ValidCondition, String>> {
        let mut filter = unconsumed();
        filter.insert("condition_id", condition.as_str());
        if let Some(after) = after {
            filter.insert("_id", doc! { "$gt": after });
        }
        let valid = Lines {
            collection: VALID_COL,
            filter,
            index: indexes::valid_by_condition(),
            sort: indexes::by_id(),
            most: size.and_one(),
            ..Lines::default()
        };
        let valid = valid.read(&self.pool).await?;
        let valid = valid.iter().map(page::from_data);
        let valid: Vec<ValidCondition> = valid.collect::<RustvelloResult<_>>()?;
        Ok(Page::of(valid, size, |last| {
            last.valid_condition_id.clone()
        }))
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
        let filter = doc! { "consumed_at": { "$lt": date(consumed_before) } };
        let forgotten = col.delete_many(filter).await.map_err(mongo_err)?;
        Ok(forgotten.deleted_count)
    }

    async fn forget_events(&self, before: DateTime<Utc>, limit: usize) -> RustvelloResult<usize> {
        self.adopt_dates(EVENT_RECORD_COL, "timestamp").await?;
        self.adopt_dates(TRIGGER_RUN_RECORD_COL, "claimed_at")
            .await?;
        let events = self.forget(old_events(before, limit), &[]).await?;
        // The claims first: what a kill leaves is a run that the next pass still finds.
        let runs = self
            .forget(old_trigger_runs(before, limit - events), &[RUN_COL])
            .await?;
        Ok(events + runs)
    }

    async fn note_report(&self, note: &ReportNote) -> RustvelloResult<()> {
        let json = serde_json::to_string(note).map_err(|e| RustvelloError::Serialization {
            message: e.to_string(),
        })?;
        let db = self.pool.db().await?;
        let col = db.collection::<Document>(REPORT_COL);
        let document = doc! {
            "_id": &note.note_id,
            "noted_at": date(note.noted_at),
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
            .find(doc! { "noted_at": { "$lte": date(noted_before) } })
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
                    "at": date(event.timestamp),
                    "matched": event.is_matched(),
                    "triggered": event.is_triggered(),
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

    async fn list_events(
        &self,
        filter: &EventFilter,
        after: Option<&EventCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<EventRecord, EventCursor>> {
        let mut lines = events(filter, after);
        lines.most = size.and_one();
        let page = Page::of(lines.read(&self.pool).await?, size, |last| {
            let id = last.get_str("_id").unwrap_or_default();
            EventCursor::new(page::time(last, "at"), id.to_owned())
        });
        let items = page.items.iter().map(page::from_data);
        Ok(Page {
            items: items.collect::<RustvelloResult<_>>()?,
            next: page.next,
        })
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

    async fn pending_trigger_runs(
        &self,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        self.page_of_trigger_runs(pending_runs(after), size).await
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

    async fn list_trigger_runs(
        &self,
        filter: &TriggerRunFilter,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        self.page_of_trigger_runs(trigger_runs(filter, after), size)
            .await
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
}
