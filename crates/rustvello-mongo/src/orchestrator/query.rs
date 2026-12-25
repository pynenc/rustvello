use async_trait::async_trait;
use futures_util::TryStreamExt;
use mongodb::bson::{doc, Document};
use mongodb::Cursor;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::OrchestratorQuery;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{CallId, InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;

use super::rate::RATED;
use super::{concurrency, status_names, MongoOrchestrator, STATUS_COL, WAITERS_COL};
use crate::connection::mongo_err;

/// Most ids in one statement.
const MAX_IDS: usize = 500;

/// The `_id` of every document, in order.
async fn ids(cursor: Cursor<Document>) -> RustvelloResult<Vec<InvocationId>> {
    let documents: Vec<Document> = cursor.try_collect().await.map_err(mongo_err)?;
    Ok(documents
        .iter()
        .filter_map(|document| document.get_str("_id").ok())
        .map(|id| InvocationId::from_string(id.to_owned()))
        .collect())
}

fn of_task(task_id: Option<&TaskId>, statuses: Option<&[InvocationStatus]>) -> Document {
    let mut filter = Document::new();
    if let Some(task_id) = task_id {
        filter.insert("task_id", task_id.to_string());
    }
    if let Some(statuses) = statuses {
        filter.insert("status_name", doc! { "$in": status_names(statuses) });
    }
    filter
}

/// Runs in one of `statuses` that somebody waits for and that wait for nobody, by
/// id. The status comes before the second lookup: a run that waits itself is
/// nearly always running, and may wait for thousands. A run in the line of a rate
/// limit is left out.
fn waited_for(statuses: &[InvocationStatus], limit: usize) -> Vec<Document> {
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
            "run.status_name": { "$in": status_names(statuses) },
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

impl MongoOrchestrator {
    async fn find_ids(&self, filter: Document) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let cursor = db
            .collection::<Document>(STATUS_COL)
            .find(filter)
            .projection(doc! { "_id": 1 })
            .await
            .map_err(mongo_err)?;
        ids(cursor).await
    }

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
        let cursor = db
            .collection::<Document>(WAITERS_COL)
            .aggregate(waited_for(statuses, limit))
            .await
            .map_err(mongo_err)?;
        ids(cursor).await
    }
}

#[async_trait]
impl OrchestratorQuery for MongoOrchestrator {
    async fn get_invocations_by_task(
        &self,
        task_id: &TaskId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.find_ids(of_task(Some(task_id), None)).await
    }

    async fn get_invocations_by_call(
        &self,
        call_id: &CallId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.find_ids(doc! { "call_id": call_id.to_string() }).await
    }

    async fn get_invocations_by_status(
        &self,
        status: InvocationStatus,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.find_ids(of_task(task_id, Some(&[status]))).await
    }

    async fn count_invocations(
        &self,
        task_id: Option<&TaskId>,
        statuses: Option<&[InvocationStatus]>,
    ) -> RustvelloResult<usize> {
        let db = self.pool.db().await?;
        let count = db
            .collection::<Document>(STATUS_COL)
            .count_documents(of_task(task_id, statuses))
            .await
            .map_err(mongo_err)?;
        Ok(usize::try_from(count).unwrap_or(usize::MAX))
    }

    async fn get_invocation_ids_paginated(
        &self,
        task_id: Option<&TaskId>,
        statuses: Option<&[InvocationStatus]>,
        limit: usize,
        offset: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let cursor = db
            .collection::<Document>(STATUS_COL)
            .find(of_task(task_id, statuses))
            .projection(doc! { "_id": 1 })
            .skip(offset as u64)
            .limit(limit as i64)
            .await
            .map_err(mongo_err)?;
        ids(cursor).await
    }

    async fn filter_by_status(
        &self,
        invocation_ids: &[InvocationId],
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Vec<InvocationId>> {
        let found: std::collections::HashMap<_, _> = self
            .get_invocation_statuses(invocation_ids)
            .await?
            .into_iter()
            .collect();
        Ok(invocation_ids
            .iter()
            .filter(|id| {
                found
                    .get(*id)
                    .is_some_and(|status| statuses.contains(status))
            })
            .cloned()
            .collect())
    }

    async fn get_blocking_invocations(&self, max_num: usize) -> RustvelloResult<Vec<InvocationId>> {
        self.find_waited_for(
            &[InvocationStatus::Registered, InvocationStatus::Rerouted],
            max_num,
        )
        .await
    }

    async fn get_waited_for(&self, limit: usize) -> RustvelloResult<Vec<InvocationId>> {
        self.find_waited_for(
            &[
                InvocationStatus::Registered,
                InvocationStatus::Rerouted,
                InvocationStatus::Retry,
            ],
            limit,
        )
        .await
    }

    async fn get_invocation_statuses(
        &self,
        invocation_ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, InvocationStatus)>> {
        let db = self.pool.db().await?;
        let runs = db.collection::<Document>(STATUS_COL);
        let mut statuses = Vec::with_capacity(invocation_ids.len());
        for block in invocation_ids.chunks(MAX_IDS) {
            let wanted: Vec<&str> = block.iter().map(InvocationId::as_str).collect();
            let documents: Vec<Document> = runs
                .find(doc! { "_id": { "$in": wanted } })
                .projection(doc! { "status_name": 1 })
                .await
                .map_err(mongo_err)?
                .try_collect()
                .await
                .map_err(mongo_err)?;
            for document in documents {
                let (Ok(id), Ok(status)) =
                    (document.get_str("_id"), document.get_str("status_name"))
                else {
                    continue;
                };
                let status = status
                    .parse::<InvocationStatus>()
                    .map_err(RustvelloError::state_backend)?;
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
        // No statuses: all of them.
        let mut filter = if statuses.is_empty() {
            Document::new()
        } else {
            of_task(None, Some(statuses))
        };
        match cc_args {
            Some(args) => {
                let runs =
                    concurrency::runs_with(&self.pool, task_id, &args.cc_arg_pairs()).await?;
                if runs.is_empty() || statuses.is_empty() {
                    return Ok(runs.into_iter().map(InvocationId::from_string).collect());
                }
                filter.insert("_id", doc! { "$in": Vec::from_iter(runs) });
            }
            None => {
                filter.insert("task_id", task_id.to_string());
            }
        }
        self.find_ids(filter).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_filter_has_only_what_was_asked() {
        assert!(of_task(None, None).is_empty());
        let task = TaskId::new("shop", "order");
        let filter = of_task(Some(&task), Some(&[InvocationStatus::Retry]));
        assert_eq!(filter.get_str("task_id").unwrap(), task.to_string());
        let wanted = filter.get_document("status_name").unwrap();
        assert_eq!(wanted.get_array("$in").unwrap()[0].as_str(), Some("RETRY"));
    }

    #[test]
    fn runs_waited_for_come_in_a_fixed_order_before_the_limit() {
        let stages: Vec<String> = waited_for(&[InvocationStatus::Retry], 64)
            .iter()
            .filter_map(|stage| stage.keys().next().cloned())
            .collect();
        let sort = stages.iter().position(|stage| stage == "$sort").unwrap();
        let limit = stages.iter().position(|stage| stage == "$limit").unwrap();
        assert!(sort < limit);
    }
}
