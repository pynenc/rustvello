use async_trait::async_trait;
use futures_util::TryStreamExt;
use mongodb::bson::{doc, Document};
use mongodb::options::FindOptions;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::OrchestratorQuery;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{CallId, InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;

use super::rate::RATED;
use super::{cc_pair_mongo_key, Mongo3Orchestrator, CC_COL, STATUS_COL, WAITERS_COL};
use crate::connection::mongo_err;

/// Ids per statement of `get_invocation_statuses`.
const STATUS_BLOCK: usize = 500;

/// Runs in one of `statuses` that somebody waits for and that wait for nobody, by
/// id. The status comes before the second lookup: a run that waits itself is
/// nearly always running, and may wait for thousands. A run in the line of a rate
/// limit is left out.
fn waited_for(statuses: &[InvocationStatus], limit: usize) -> Vec<Document> {
    let statuses: Vec<String> = statuses.iter().map(ToString::to_string).collect();
    vec![
        doc! { "$match": { "waiters": { "$type": "string" } } },
        doc! { "$sort": { "_id": 1 } },
        doc! { "$project": { "_id": 1 } },
        doc! { "$lookup": {
            "from": STATUS_COL,
            "localField": "_id",
            "foreignField": "_id",
            "as": "run",
        } },
        doc! { "$match": {
            "run.status_name": { "$in": statuses },
            format!("run.{RATED}"): { "$ne": true },
        } },
        doc! { "$project": { "_id": 1 } },
        doc! { "$lookup": {
            "from": WAITERS_COL,
            "localField": "_id",
            "foreignField": "waiters",
            "as": "waits_for",
        } },
        doc! { "$match": { "waits_for": { "$size": 0 } } },
        doc! { "$limit": i64::try_from(limit).unwrap_or(i64::MAX) },
        doc! { "$project": { "_id": 1 } },
    ]
}

impl Mongo3Orchestrator {
    async fn find_waited_for(
        &self,
        statuses: &[InvocationStatus],
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        // The server refuses a limit of 0.
        if limit == 0 {
            return Ok(Vec::new());
        }
        let db = self.pool.db().await?;
        let documents: Vec<Document> = db
            .collection::<Document>(WAITERS_COL)
            .aggregate(waited_for(statuses, limit), None)
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)?;
        Ok(documents
            .iter()
            .filter_map(|document| document.get_str("_id").ok())
            .map(|id| InvocationId::from_string(id.to_owned()))
            .collect())
    }
}

#[async_trait]
impl OrchestratorQuery for Mongo3Orchestrator {
    async fn get_invocations_by_task(
        &self,
        task_id: &TaskId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(STATUS_COL);
        let filter = doc! { "task_id": task_id.to_string() };
        let mut cursor = col.find(filter, None).await.map_err(mongo_err)?;

        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(id) = d.get_str("_id") {
                result.push(InvocationId::from_string(id.to_string()));
            }
        }
        Ok(result)
    }

    async fn get_invocations_by_call(
        &self,
        call_id: &CallId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(STATUS_COL);
        let filter = doc! { "call_id": call_id.to_string() };
        let mut cursor = col.find(filter, None).await.map_err(mongo_err)?;

        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(id) = d.get_str("_id") {
                result.push(InvocationId::from_string(id.to_string()));
            }
        }
        Ok(result)
    }

    async fn get_invocations_by_status(
        &self,
        status: InvocationStatus,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(STATUS_COL);

        // Server-side filter using the indexed status_name field
        let mut filter = doc! { "status_name": status.to_string() };
        if let Some(tid) = task_id {
            filter.insert("task_id", tid.to_string());
        }

        let mut cursor = col.find(filter, None).await.map_err(mongo_err)?;
        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(id) = d.get_str("_id") {
                result.push(InvocationId::from_string(id.to_string()));
            }
        }
        Ok(result)
    }

    async fn count_invocations(
        &self,
        task_id: Option<&TaskId>,
        statuses: Option<&[InvocationStatus]>,
    ) -> RustvelloResult<usize> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(STATUS_COL);
        let mut filter = doc! {};
        if let Some(tid) = task_id {
            filter.insert("task_id", tid.to_string());
        }
        if let Some(statuses) = statuses {
            let status_strs: Vec<mongodb::bson::Bson> = statuses
                .iter()
                .map(|s| mongodb::bson::Bson::String(s.to_string()))
                .collect();
            filter.insert("status_name", doc! { "$in": status_strs });
        }
        let count = col.count_documents(filter, None).await.map_err(mongo_err)?;
        Ok(count as usize)
    }

    async fn get_invocation_ids_paginated(
        &self,
        task_id: Option<&TaskId>,
        statuses: Option<&[InvocationStatus]>,
        limit: usize,
        offset: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(STATUS_COL);
        let mut filter = doc! {};
        if let Some(tid) = task_id {
            filter.insert("task_id", tid.to_string());
        }
        if let Some(statuses) = statuses {
            let status_strs: Vec<mongodb::bson::Bson> = statuses
                .iter()
                .map(|s| mongodb::bson::Bson::String(s.to_string()))
                .collect();
            filter.insert("status_name", doc! { "$in": status_strs });
        }
        let find_opts = mongodb::options::FindOptions::builder()
            .skip(Some(offset as u64))
            .limit(Some(limit as i64))
            .build();
        let mut cursor = col.find(filter, Some(find_opts)).await.map_err(mongo_err)?;
        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(id) = d.get_str("_id") {
                result.push(InvocationId::from_string(id.to_string()));
            }
        }
        Ok(result)
    }

    async fn get_blocking_invocations(&self, max_num: usize) -> RustvelloResult<Vec<InvocationId>> {
        let statuses = [InvocationStatus::Registered, InvocationStatus::Rerouted];
        self.find_waited_for(&statuses, max_num).await
    }

    async fn get_waited_for(&self, limit: usize) -> RustvelloResult<Vec<InvocationId>> {
        let statuses = [
            InvocationStatus::Registered,
            InvocationStatus::Rerouted,
            InvocationStatus::Retry,
        ];
        self.find_waited_for(&statuses, limit).await
    }

    async fn get_invocation_statuses(
        &self,
        invocation_ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, InvocationStatus)>> {
        let mut statuses = Vec::with_capacity(invocation_ids.len());
        let db = self.pool.db().await?;
        let col = db.collection::<Document>(STATUS_COL);
        for block in invocation_ids.chunks(STATUS_BLOCK) {
            let ids: Vec<&str> = block.iter().map(InvocationId::as_str).collect();
            let options = FindOptions::builder()
                .projection(doc! { "status_name": 1 })
                .build();
            let documents: Vec<Document> = col
                .find(doc! { "_id": { "$in": ids } }, options)
                .await
                .map_err(mongo_err)?
                .try_collect()
                .await
                .map_err(mongo_err)?;
            for document in &documents {
                let (Ok(id), Ok(name)) = (document.get_str("_id"), document.get_str("status_name"))
                else {
                    continue;
                };
                let status = name
                    .parse()
                    .map_err(|message| RustvelloError::Serialization { message })?;
                statuses.push((InvocationId::from_string(id.to_owned()), status));
            }
        }
        Ok(statuses)
    }

    async fn get_existing_invocations(
        &self,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Vec<InvocationId>> {
        // Empty statuses means "no filter — return all" (matches mem/sqlite).
        let db = self.pool.db().await?;
        let status_strs: Vec<mongodb::bson::Bson> = statuses
            .iter()
            .map(|s| mongodb::bson::Bson::String(s.to_string()))
            .collect();

        let candidates: Vec<String> = match cc_args {
            Some(args) => {
                // Arg-level CC: per-pair intersection
                let pairs = args.cc_arg_pairs();
                let col = db.collection::<mongodb::bson::Document>(CC_COL);
                let mut result: Option<std::collections::HashSet<String>> = None;
                for (k, v) in &pairs {
                    let mongo_key = cc_pair_mongo_key(task_id, k, v);
                    let filter = doc! { "_id": &mongo_key };
                    let members: Vec<String> =
                        match col.find_one(filter, None).await.map_err(mongo_err)? {
                            Some(d) => {
                                let empty = Vec::new();
                                d.get_array("invocations")
                                    .unwrap_or(&empty)
                                    .iter()
                                    .filter_map(|v| v.as_str().map(ToString::to_string))
                                    .collect()
                            }
                            None => Vec::new(),
                        };
                    let set: std::collections::HashSet<String> = members.into_iter().collect();
                    result = Some(match result {
                        Some(prev) => prev.intersection(&set).cloned().collect(),
                        None => set,
                    });
                    if result
                        .as_ref()
                        .is_some_and(std::collections::HashSet::is_empty)
                    {
                        break;
                    }
                }
                result.map(|s| s.into_iter().collect()).unwrap_or_default()
            }
            None => {
                // Task-level CC: all invocations for this task
                let col = db.collection::<mongodb::bson::Document>(STATUS_COL);
                let mut filter = doc! { "task_id": task_id.to_string() };
                if !statuses.is_empty() {
                    filter.insert("status_name", doc! { "$in": &status_strs });
                }
                let mut cursor = col.find(filter, None).await.map_err(mongo_err)?;
                let mut result = Vec::new();
                use futures_util::StreamExt;
                while let Some(doc_result) = StreamExt::next(&mut cursor).await {
                    let d = doc_result.map_err(mongo_err)?;
                    if let Ok(id) = d.get_str("_id") {
                        result.push(InvocationId::from_string(id.to_string()));
                    }
                }
                return Ok(result);
            }
        };

        if candidates.is_empty() {
            return Ok(Vec::new());
        }

        // Filter candidates by status (empty statuses = no filter)
        if statuses.is_empty() {
            return Ok(candidates
                .into_iter()
                .map(InvocationId::from_string)
                .collect());
        }
        let col = db.collection::<mongodb::bson::Document>(STATUS_COL);
        let bson_ids: Vec<mongodb::bson::Bson> = candidates
            .into_iter()
            .map(mongodb::bson::Bson::String)
            .collect();
        let filter = doc! {
            "_id": { "$in": &bson_ids },
            "status_name": { "$in": &status_strs },
        };
        let mut cursor = col.find(filter, None).await.map_err(mongo_err)?;
        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(id) = d.get_str("_id") {
                result.push(InvocationId::from_string(id.to_string()));
            }
        }
        Ok(result)
    }
}
