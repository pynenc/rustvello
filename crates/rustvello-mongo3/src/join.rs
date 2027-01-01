//! Stored joins on MongoDB (driver 2, servers from 3.6): one document per join in `state_joins`.
//!
//! `record` holds the join as created (JSON); `members` holds its index keys, and
//! `unreported` the members that nobody reported as ended. The last report is the one
//! that leaves it empty, so no report has to read the join.
//!
//! `members`, `finished`, `cancelled_steps`, `state`,
//! `claimed_at` (ms) and `failed_member` are fields, so every change is one
//! conditional single-document update (atomic in MongoDB).

use std::collections::HashSet;

use async_trait::async_trait;
use mongodb::bson::{doc, Bson, Document};
use mongodb::error::{ErrorKind, WriteFailure};
use mongodb::options::{FindOneAndUpdateOptions, FindOptions, ReturnDocument};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::join::{JoinProgress, StateBackendJoin};
use rustvello_core::page::{Order, MAX_BATCH_IDS};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::{JoinId, JoinRecord, JoinState};
use rustvello_proto::status::InvocationStatus;

use crate::connection::mongo_err;
use crate::indexes;
use crate::orchestrator::{status_names, STATUS_COL};
use crate::page;
use crate::state_backend::Mongo3StateBackend;

pub(crate) const JOIN_COL: &str = "state_joins";

fn serialization(e: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Serialization {
        message: e.to_string(),
    }
}

fn strings(document: &Document, field: &str) -> Vec<String> {
    document.get_array(field).map_or_else(
        |_| Vec::new(),
        |values| {
            values
                .iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        },
    )
}

fn from_document(document: &Document) -> RustvelloResult<JoinRecord> {
    let record = document
        .get_str("record")
        .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
    let mut join: JoinRecord = serde_json::from_str(record).map_err(serialization)?;
    join.set_finished(
        strings(document, "finished")
            .into_iter()
            .map(InvocationId::from_string),
    );
    join.state = document
        .get_str("state")
        .map_err(|e| RustvelloError::state_backend(e.to_string()))?
        .parse()
        .map_err(RustvelloError::state_backend)?;
    join.claimed_at = document
        .get_i64("claimed_at")
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis);
    for step in strings(document, "cancelled_steps") {
        let step = InvocationId::from_string(step);
        if !join.cancelled_steps.contains(&step) {
            join.cancelled_steps.push(step);
        }
    }
    join.failed_member = document
        .get_str("failed_member")
        .ok()
        .map(|id| InvocationId::from_string(id.to_owned()));
    Ok(join)
}

fn ids(documents: Vec<Document>) -> Vec<JoinId> {
    documents
        .iter()
        .filter_map(|d| d.get_str("_id").ok())
        .map(|id| JoinId::from_string(id.to_owned()))
        .collect()
}

/// Open joins that may be ready, the oldest first, from the place after `after`. This
/// looks at one member that was not reported: while it runs, the join is not ready. A
/// join of an older version has no such list and is always among them.
fn maybe_ready(after: Option<&Document>, most: usize) -> Vec<Document> {
    let mut open = doc! { "state": { "$in": ["waiting", "claimed"] } };
    if let Some(last) = after {
        let at = last.get_i64("created_at").unwrap_or(0);
        let id = last.get_str("_id").unwrap_or_default();
        open.insert("created_at", doc! { "$gte": at });
        open.extend(page::past("created_at", at, id, Order::OldestFirst));
    }
    let ended = status_names(InvocationStatus::final_statuses());
    vec![
        doc! { "$match": open },
        doc! { "$sort": { "created_at": 1, "_id": 1 } },
        doc! { "$project": {
            "state": 1,
            "created_at": 1,
            "unreported": { "$slice": ["$unreported", 1] },
        } },
        doc! { "$lookup": {
            "from": STATUS_COL,
            "localField": "unreported",
            "foreignField": "_id",
            "as": "run",
        } },
        doc! { "$match": { "$or": [
            { "state": "claimed" },
            { "unreported": { "$in": [Bson::Null, Bson::Array(Vec::new())] } },
            { "run.status_name": { "$in": ended } },
        ] } },
        doc! { "$limit": i64::try_from(most).unwrap_or(i64::MAX) },
        doc! { "$project": { "state": 1, "created_at": 1, "unreported": 1 } },
    ]
}

impl Mongo3StateBackend {
    /// Whether every member has ended: reported here, or in its status. It stops at
    /// the first block with a run that has not.
    async fn all_ended(&self, join_id: &JoinId) -> RustvelloResult<bool> {
        let Some(join) = self.get_join(join_id).await? else {
            return Ok(false);
        };
        let reported: HashSet<&InvocationId> = join.finished.iter().collect();
        let missing: HashSet<&str> = join
            .members
            .iter()
            .filter(|member| !reported.contains(member))
            .map(InvocationId::as_str)
            .collect();
        let missing: Vec<&str> = missing.into_iter().collect();
        for block in missing.chunks(MAX_BATCH_IDS) {
            let ended = doc! {
                "_id": { "$in": block },
                "status_name": { "$in": status_names(InvocationStatus::final_statuses()) },
            };
            let wanted = block.len() as u64;
            let index = indexes::by_id();
            let ended = page::count(&self.pool, STATUS_COL, ended, index, wanted).await?;
            if ended.number() < wanted {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn find_join_ids(
        &self,
        filter: Document,
        limit: Option<i64>,
    ) -> RustvelloResult<Vec<JoinId>> {
        use futures_util::StreamExt;
        let db = self.pool.db().await?;
        let col = db.collection::<Document>(JOIN_COL);
        let options = FindOptions::builder()
            .sort(doc! { "created_at": 1, "_id": 1 })
            .projection(doc! { "_id": 1 })
            .limit(limit)
            .build();
        let mut cursor = col.find(filter, options).await.map_err(mongo_err)?;
        let mut documents = Vec::new();
        while let Some(item) = StreamExt::next(&mut cursor).await {
            documents.push(item.map_err(mongo_err)?);
        }
        Ok(ids(documents))
    }

    /// Delete every join (part of `purge`).
    pub(crate) async fn purge_joins(&self) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        db.collection::<Document>(JOIN_COL)
            .delete_many(doc! {}, None)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }
}

#[async_trait]
impl StateBackendJoin for Mongo3StateBackend {
    async fn create_join(&self, join: &JoinRecord) -> RustvelloResult<bool> {
        let record = serde_json::to_string(join).map_err(serialization)?;
        let index: Vec<String> = join.index_keys().iter().map(ToString::to_string).collect();
        let mut seen = HashSet::new();
        let members = join.members.iter().map(InvocationId::as_str);
        let unreported: Vec<&str> = members.filter(|member| seen.insert(*member)).collect();
        let document = doc! {
            "_id": join.join_id.to_string(),
            "record": record,
            "members": index,
            "finished": Vec::<String>::new(),
            "unreported": unreported,
            "state": JoinState::Waiting.as_str(),
            "created_at": join.created_at.timestamp_millis(),
        };
        let db = self.pool.db().await?;
        match db
            .collection::<Document>(JOIN_COL)
            .insert_one(document, None)
            .await
        {
            Ok(_) => Ok(true),
            Err(e) if matches!(*e.kind, ErrorKind::Write(WriteFailure::WriteError(ref we)) if we.code == 11000) => {
                Ok(false)
            }
            Err(e) => Err(mongo_err(e)),
        }
    }

    async fn get_join(&self, join_id: &JoinId) -> RustvelloResult<Option<JoinRecord>> {
        let db = self.pool.db().await?;
        let found = db
            .collection::<Document>(JOIN_COL)
            .find_one(doc! { "_id": join_id.to_string() }, None)
            .await
            .map_err(mongo_err)?;
        found.as_ref().map(from_document).transpose()
    }

    async fn get_member_joins(&self, member: &InvocationId) -> RustvelloResult<Vec<JoinId>> {
        self.find_join_ids(doc! { "members": member.to_string() }, None)
            .await
    }

    async fn first_member_joins(
        &self,
        member: &InvocationId,
        limit: usize,
    ) -> RustvelloResult<Vec<JoinId>> {
        let limit = i64::try_from(limit).ok();
        self.find_join_ids(doc! { "members": member.to_string() }, limit)
            .await
    }

    async fn cancel_join_step(
        &self,
        join_id: &JoinId,
        step: &InvocationId,
    ) -> RustvelloResult<bool> {
        let db = self.pool.db().await?;
        let result = db
            .collection::<Document>(JOIN_COL)
            .update_one(
                doc! { "_id": join_id.to_string(), "state": "waiting" },
                doc! { "$addToSet": { "cancelled_steps": step.to_string() } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(result.matched_count == 1)
    }

    async fn record_join_member_final(
        &self,
        join_id: &JoinId,
        member: &InvocationId,
    ) -> RustvelloResult<Option<JoinProgress>> {
        let which = doc! { "_id": join_id.to_string(), "members": member.as_str() };
        let report = doc! {
            "$addToSet": { "finished": member.as_str() },
            "$pull": { "unreported": member.as_str() },
        };
        let options = FindOneAndUpdateOptions::builder()
            .return_document(ReturnDocument::After)
            .projection(doc! { "state": 1, "unreported": { "$slice": 1 } })
            .build();
        let db = self.pool.db().await?;
        let join = db
            .collection::<Document>(JOIN_COL)
            .find_one_and_update(which, report, options)
            .await
            .map_err(mongo_err)?;
        if let Some(join) = join {
            // Without the list it was written by an older version.
            if let Ok(unreported) = join.get_array("unreported") {
                let state = join.get_str("state").map_err(serialization)?;
                let state: JoinState = state.parse().map_err(RustvelloError::state_backend)?;
                return Ok(Some(JoinProgress {
                    open: state.is_open(),
                    all_finished: unreported.is_empty(),
                }));
            }
        }
        let join = self.get_join(join_id).await?;
        Ok(join.as_ref().map(JoinProgress::from))
    }

    async fn claim_join(
        &self,
        join_id: &JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<Option<JoinRecord>> {
        let now = chrono::Utc::now().timestamp_millis();
        let stale_ms = i64::try_from(stale_after_seconds.saturating_mul(1000)).unwrap_or(i64::MAX);
        let cutoff = now.saturating_sub(stale_ms);
        let db = self.pool.db().await?;
        let result = db
            .collection::<Document>(JOIN_COL)
            .update_one(
                doc! {
                    "_id": join_id.to_string(),
                    "$or": [
                        { "state": "waiting" },
                        { "state": "claimed", "claimed_at": { "$lte": cutoff } },
                    ],
                },
                doc! { "$set": { "state": "claimed", "claimed_at": now } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        if result.matched_count != 1 {
            return Ok(None);
        }
        self.get_join(join_id).await
    }

    async fn finish_join(
        &self,
        join_id: &JoinId,
        state: JoinState,
        failed_member: Option<&InvocationId>,
    ) -> RustvelloResult<()> {
        if state.is_open() {
            return Ok(());
        }
        let db = self.pool.db().await?;
        db.collection::<Document>(JOIN_COL)
            .update_one(
                doc! {
                    "_id": join_id.to_string(),
                    "state": { "$in": ["waiting", "claimed"] },
                },
                doc! { "$set": {
                    "state": state.as_str(),
                    "failed_member": failed_member.map(ToString::to_string),
                } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn get_open_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        self.find_join_ids(
            doc! { "state": { "$in": ["waiting", "claimed"] } },
            Some(i64::try_from(limit).unwrap_or(i64::MAX)),
        )
        .await
    }

    async fn ready_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        let mut ready = Vec::new();
        let mut after: Option<Document> = None;
        while ready.len() < limit {
            let most = limit - ready.len();
            let stages = maybe_ready(after.as_ref(), most);
            let index = indexes::joins_by_age();
            let joins = page::aggregate(&self.pool, JOIN_COL, index, stages).await?;
            for join in &joins {
                let id = JoinId::from_string(join.get_str("_id").map_err(serialization)?);
                let state = join.get_str("state").unwrap_or_default();
                let claimed = state == JoinState::Claimed.as_str();
                let all_reported = join.get_array("unreported").is_ok_and(Vec::is_empty);
                if claimed || all_reported || self.all_ended(&id).await? {
                    ready.push(id);
                }
            }
            if joins.len() < most {
                break;
            }
            after = joins.into_iter().next_back();
        }
        Ok(ready)
    }

    async fn remove_finished_joins_of(&self, member: &InvocationId) -> RustvelloResult<usize> {
        // The member index is the join document's `members` field, so one
        // delete removes each finished join with its index entries; an open
        // join does not match the filter.
        let db = self.pool.db().await?;
        let result = db
            .collection::<Document>(JOIN_COL)
            .delete_many(
                doc! {
                    "members": member.to_string(),
                    "state": { "$in": ["completed", "failed"] },
                },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(usize::try_from(result.deleted_count).unwrap_or(usize::MAX))
    }
}
