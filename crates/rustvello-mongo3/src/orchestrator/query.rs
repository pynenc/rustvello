use async_trait::async_trait;
use futures_util::future::try_join_all;
use futures_util::TryStreamExt;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::FindOptions;
use mongodb::Cursor;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::OrchestratorQuery;
use rustvello_core::page::{
    Count, Order, Page, PageSize, RunCursor, RunFilter, RunRow, MAX_BATCH_IDS,
};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{CallId, InvocationId, TaskId};
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use super::rate::RATED;
use super::{
    deserialize_record, status_names, Mongo3Orchestrator, ARGUMENTS, STATUS_COL, WAITERS_COL,
};
use crate::connection::mongo_err;
use crate::indexes;
use crate::page::{self, Lines};

fn id_of(document: &Document) -> Option<InvocationId> {
    let id = document.get_str("_id").ok()?;
    Some(InvocationId::from_string(id.to_owned()))
}

/// The `_id` of every document, in order.
async fn ids(cursor: Cursor<Document>) -> RustvelloResult<Vec<InvocationId>> {
    let documents: Vec<Document> = cursor.try_collect().await.map_err(mongo_err)?;
    Ok(documents.iter().filter_map(id_of).collect())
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

/// The filter for these runs, and the index that has them in the order of their
/// submission. `None`: no run can fit.
fn selected(filter: &RunFilter) -> Option<(Document, Document)> {
    let mut wanted = Document::new();
    let statuses = if filter.statuses.is_empty() {
        ALL_STATUSES
    } else {
        filter.statuses.as_slice()
    };
    // The indexes of a call and of a task are sorted within one status only. With each
    // one named, the server merges them; otherwise it reads all runs and sorts them.
    let all = filter.call.is_none() && filter.task.is_none() && filter.statuses.is_empty();
    if !all {
        wanted.insert("status_name", doc! { "$in": status_names(statuses) });
    }
    let index = match (&filter.call, &filter.task) {
        (Some(call), task) => {
            if task.as_ref().is_some_and(|task| *task != call.task_id) {
                return None;
            }
            wanted.insert("call_id", call.to_string());
            indexes::runs_by_call()
        }
        (None, Some(task)) => {
            wanted.insert("task_id", task.to_string());
            indexes::runs_by_task()
        }
        (None, None) if all => indexes::runs(),
        (None, None) => indexes::runs_by_status(),
    };
    Some((wanted, index))
}

fn run_row(document: &Document) -> RustvelloResult<RunRow> {
    let text = |field: &str| {
        document
            .get_str(field)
            .map_err(|e| RustvelloError::state_backend(e.to_string()))
    };
    let damaged = |error: &dyn std::fmt::Display| RustvelloError::Serialization {
        message: format!("run in the list: {error}"),
    };
    let record = deserialize_record(text("record")?)?;
    Ok(RunRow {
        invocation_id: InvocationId::from_string(text("_id")?.to_owned()),
        task_id: text("task_id")?
            .parse::<TaskId>()
            .map_err(|e| damaged(&e))?,
        call_id: text("call_id")?
            .parse::<CallId>()
            .map_err(|e| damaged(&e))?,
        status: record.status,
        since: record.timestamp,
        runner_id: record.runner_id,
        submitted: page::time(document, "created_at"),
    })
}

/// One statement that counts the runs of each status, no further than one more than
/// `most`. It starts from any one document, because a pipeline needs one.
fn counts(task: Option<&TaskId>, most: u64) -> Vec<Document> {
    let stop = i64::try_from(most).unwrap_or(i64::MAX).saturating_add(1);
    let mut stages = vec![
        doc! { "$sort": { "_id": 1 } },
        doc! { "$limit": 1 },
        doc! { "$project": { "_id": 1 } },
    ];
    for status in ALL_STATUSES {
        let status = status.to_string();
        let mut runs = doc! { "status_name": &status };
        if let Some(task) = task {
            runs.insert("task_id", task.to_string());
        }
        stages.push(doc! { "$lookup": {
            "from": STATUS_COL,
            "pipeline": [{ "$match": runs }, { "$limit": stop }, { "$count": "n" }],
            "as": status,
        } });
    }
    stages
}

/// How many runs of `status` the answer to [`counts`] has.
fn counted(answer: &Document, status: InvocationStatus) -> u64 {
    let n = answer
        .get_array(status.to_string())
        .ok()
        .and_then(|counts| counts.first()?.as_document()?.get("n"));
    match n {
        Some(Bson::Int32(n)) => u64::try_from(*n).unwrap_or(0),
        Some(Bson::Int64(n)) => u64::try_from(*n).unwrap_or(0),
        _ => 0,
    }
}

/// The run submitted first.
fn oldest(runs: Vec<Document>) -> Option<InvocationId> {
    let place = |run: &Document| {
        let id = run.get_str("_id").unwrap_or_default().to_owned();
        (page::time(run, "created_at"), id)
    };
    let (_, id) = runs.iter().map(place).min()?;
    Some(InvocationId::from_string(id))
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
        let cursor = db
            .collection::<Document>(WAITERS_COL)
            .aggregate(waited_for(statuses, limit), None)
            .await
            .map_err(mongo_err)?;
        ids(cursor).await
    }
}

#[async_trait]
impl OrchestratorQuery for Mongo3Orchestrator {
    async fn list_runs(
        &self,
        filter: &RunFilter,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<RunRow, RunCursor>> {
        let Some((mut filter, index)) = selected(filter) else {
            return Ok(Page::empty());
        };
        let after = after.map(|after| (after.submitted, after.id.as_str().into()));
        let order = Order::NewestFirst;
        filter.extend(page::part("created_at", (None, None), after, order));
        let runs = Lines {
            collection: STATUS_COL,
            filter,
            index,
            sort: page::sorted_by("created_at", order),
            fields: doc! { "task_id": 1, "call_id": 1, "record": 1, "created_at": 1 },
            most: size.and_one(),
            ..Lines::default()
        }
        .read(&self.pool)
        .await?;
        let rows: Vec<RunRow> = runs.iter().map(run_row).collect::<RustvelloResult<_>>()?;
        Ok(Page::of(rows, size, RunRow::cursor))
    }

    async fn count_runs(&self, filter: &RunFilter, most: u64) -> RustvelloResult<Count> {
        match selected(filter) {
            Some((filter, index)) => page::count(&self.pool, STATUS_COL, filter, index, most).await,
            None => Ok(Count::Exact(0)),
        }
    }

    async fn count_by_status(
        &self,
        task: Option<&TaskId>,
        most: u64,
    ) -> RustvelloResult<Vec<(InvocationStatus, Count)>> {
        let stages = counts(task, most);
        let answer = page::aggregate(&self.pool, STATUS_COL, indexes::by_id(), stages).await?;
        // Without any run there is no document at all.
        let Some(answer) = answer.first() else {
            return Ok(Vec::new());
        };
        Ok(ALL_STATUSES
            .iter()
            .map(|status| (*status, counted(answer, *status)))
            .filter(|(_, found)| *found > 0)
            .map(|(status, found)| (status, Count::up_to(found, most)))
            .collect())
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
        for block in invocation_ids.chunks(MAX_BATCH_IDS) {
            let wanted: Vec<&str> = block.iter().map(InvocationId::as_str).collect();
            let options = FindOptions::builder()
                .projection(doc! { "status_name": 1 })
                .build();
            let documents: Vec<Document> = runs
                .find(doc! { "_id": { "$in": wanted } }, options)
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

    async fn find_existing(
        &self,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Option<InvocationId>> {
        let statuses = if statuses.is_empty() {
            ALL_STATUSES
        } else {
            statuses
        };
        // One read from the end of the index per status.
        let first = statuses.iter().map(|status| {
            let mut filter = of_task(Some(task_id), Some(&[*status]));
            let mut index = indexes::runs_by_task();
            if let Some(args) = cc_args {
                filter.insert(ARGUMENTS, SerializedArguments::cc_key(Some(args)));
                index = indexes::runs_by_arguments();
            }
            Lines {
                collection: STATUS_COL,
                filter,
                index,
                sort: page::sorted_by("created_at", Order::OldestFirst),
                fields: doc! { "created_at": 1 },
                most: 1,
                ..Lines::default()
            }
            .read(&self.pool)
        });
        let found = try_join_all(first).await?;
        Ok(oldest(found.into_iter().flatten().collect()))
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
    fn every_filter_of_runs_has_an_index_in_the_order_of_submission() {
        let task = TaskId::new("shop", "order");
        let call = CallId::new(task.clone(), "args");
        let done = [InvocationStatus::Success];
        let of_task = RunFilter::of_task(task.clone());
        let of_call = RunFilter::of_call(call.clone());
        for (filter, first) in [
            (RunFilter::default(), "created_at"),
            (RunFilter::default().with_statuses(&done), "status_name"),
            (of_task.clone(), "task_id"),
            (of_task.with_statuses(&done), "task_id"),
            (of_call.clone(), "call_id"),
            (of_call.with_statuses(&done), "call_id"),
        ] {
            let (wanted, index) = selected(&filter).unwrap();
            let keys: Vec<&String> = index.keys().collect();
            assert_eq!(keys[0], first);
            let time = keys.iter().position(|key| *key == "created_at").unwrap();
            assert!(keys[..time].iter().all(|key| wanted.contains_key(key)));
        }
        let mut other = RunFilter::of_call(call);
        other.task = Some(TaskId::new("shop", "refund"));
        assert!(selected(&other).is_none(), "a call belongs to one task");
    }

    #[test]
    fn a_count_by_status_reads_each_answer() {
        let stages = counts(None, u64::MAX);
        assert_eq!(stages.len(), 3 + ALL_STATUSES.len());
        let answer = doc! { "_id": "run", "RETRY": [{ "n": 3 }], "FAILED": [] };
        assert_eq!(counted(&answer, InvocationStatus::Retry), 3);
        assert_eq!(counted(&answer, InvocationStatus::Failed), 0);
        assert_eq!(counted(&answer, InvocationStatus::Running), 0);
    }

    #[test]
    fn a_run_without_a_time_of_submission_is_the_oldest() {
        let now = page::date(chrono::Utc::now());
        let runs = vec![
            doc! { "_id": "a", "created_at": now },
            doc! { "_id": "c" },
            doc! { "_id": "b" },
        ];
        assert_eq!(oldest(runs), Some(InvocationId::from_string("b")));
        assert_eq!(oldest(Vec::new()), None);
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
