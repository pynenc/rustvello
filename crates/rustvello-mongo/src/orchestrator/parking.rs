//! Parked runs (`on_concurrency_limit = wait`): one document per run.

use futures_util::TryStreamExt;
use mongodb::bson::{doc, Document};
use mongodb::options::FindOneAndDeleteOptions;
use mongodb::{ClientSession, Collection};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{ParkedInvocation, MAX_WAKES_PER_KEY};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;

use super::{concurrency, PARKED_COL, STATUS_COL};
use crate::connection::{mongo_err, MongoPool};
use crate::transaction::{self, TxError};

async fn collection(pool: &MongoPool) -> RustvelloResult<Collection<Document>> {
    Ok(pool.db().await?.collection(PARKED_COL))
}

fn serialization(error: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("parked invocation: {error}"),
    }
}

fn decode(document: &Document) -> RustvelloResult<ParkedInvocation> {
    let record = document.get_str("record").map_err(serialization)?;
    serde_json::from_str(record).map_err(serialization)
}

/// The update of an upsert by `_id` that leaves a run already parked as it is, so
/// it keeps its place in the order.
fn entry(parked: &ParkedInvocation) -> RustvelloResult<Document> {
    let record = serde_json::to_string(parked).map_err(serialization)?;
    Ok(doc! { "$setOnInsert": {
        "task_id": parked.task_id.to_string(),
        "cc_key": &parked.cc_key,
        "parked_at_us": parked.parked_at.timestamp_micros(),
        "record": record,
    } })
}

fn by_id(invocation_id: &InvocationId) -> Document {
    doc! { "_id": invocation_id.as_str() }
}

/// Park a run as part of a transaction; a run already parked keeps its place.
pub(crate) async fn park(
    pool: &MongoPool,
    session: &mut ClientSession,
    parked: &ParkedInvocation,
) -> Result<(), TxError> {
    collection(pool)
        .await?
        .update_one(by_id(&parked.invocation_id), entry(parked)?)
        .upsert(true)
        .session(session)
        .await?;
    Ok(())
}

/// Remove a run from the parked set as part of a transaction; returns whether it
/// was parked.
pub(crate) async fn unpark(
    pool: &MongoPool,
    session: &mut ClientSession,
    invocation_id: &InvocationId,
) -> Result<bool, TxError> {
    let result = collection(pool)
        .await?
        .delete_one(by_id(invocation_id))
        .session(session)
        .await?;
    Ok(result.deleted_count > 0)
}

/// [`park`] as a write of its own.
pub(super) async fn park_alone(pool: &MongoPool, parked: &ParkedInvocation) -> RustvelloResult<()> {
    collection(pool)
        .await?
        .update_one(by_id(&parked.invocation_id), entry(parked)?)
        .upsert(true)
        .await
        .map_err(mongo_err)?;
    Ok(())
}

/// [`unpark`] as a write of its own.
pub(super) async fn unpark_alone(
    pool: &MongoPool,
    invocation_id: &InvocationId,
) -> RustvelloResult<bool> {
    let parked = collection(pool).await?;
    let run = by_id(invocation_id);
    let removed = transaction::single(pool, async move |limit| {
        let options = FindOneAndDeleteOptions::builder().max_time(limit).build();
        parked
            .find_one_and_delete(run.clone())
            .with_options(options)
            .await
    })
    .await?;
    Ok(removed.is_some())
}

/// Take a free place of `(task, key)` for its oldest parked run and remove that
/// run from the parked set. Entries of runs that no longer wait are dropped.
///
/// The place comes first: after a kill in between, the run is still parked, and
/// the next call finds its place already taken for it. If two callers meet, only
/// the one that removes the entry gets the run.
pub(super) async fn wake_next(
    pool: &MongoPool,
    task_id: &TaskId,
    cc_key: &str,
) -> RustvelloResult<Option<ParkedInvocation>> {
    let parked = collection(pool).await?;
    let statuses: Collection<Document> = pool.db().await?.collection(STATUS_COL);
    for _ in 0..MAX_WAKES_PER_KEY {
        let Some(oldest) = parked
            .find_one(doc! { "task_id": task_id.to_string(), "cc_key": cc_key })
            .sort(doc! { "parked_at_us": 1, "_id": 1 })
            .await
            .map_err(mongo_err)?
        else {
            return Ok(None);
        };
        let candidate = decode(&oldest)?;
        let id = &candidate.invocation_id;
        let waits = statuses
            .find_one(by_id(id))
            .projection(doc! { "status_name": 1 })
            .await
            .map_err(mongo_err)?
            .is_some_and(|status| {
                status.get_str("status_name").ok()
                    == Some(InvocationStatus::ConcurrencyControlled.to_string().as_str())
            });
        if waits
            && !concurrency::take(pool, id, task_id, candidate.limit, &candidate.cc_args).await?
        {
            return Ok(None);
        }
        crate::failpoints::boundary("wake.after_place", id.as_str()).await?;
        if unpark_alone(pool, id).await? && waits {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

/// Every `(task, key)` with parked runs, in order, optionally of one task.
pub(super) async fn keys(
    pool: &MongoPool,
    task_id: Option<&TaskId>,
) -> RustvelloResult<Vec<(TaskId, String)>> {
    let mut pipeline = Vec::with_capacity(3);
    if let Some(task_id) = task_id {
        pipeline.push(doc! { "$match": { "task_id": task_id.to_string() } });
    }
    pipeline.push(doc! { "$group": { "_id": { "task": "$task_id", "key": "$cc_key" } } });
    pipeline.push(doc! { "$sort": { "_id": 1 } });
    let groups: Vec<Document> = collection(pool)
        .await?
        .aggregate(pipeline)
        .await
        .map_err(mongo_err)?
        .try_collect()
        .await
        .map_err(mongo_err)?;
    groups
        .iter()
        .map(|group| {
            let id = group.get_document("_id").map_err(serialization)?;
            let task = id.get_str("task").map_err(serialization)?;
            let key = id.get_str("key").map_err(serialization)?;
            Ok((
                task.parse::<TaskId>().map_err(serialization)?,
                key.to_owned(),
            ))
        })
        .collect()
}

/// Parked runs of one key, oldest first.
pub(super) async fn list(
    pool: &MongoPool,
    task_id: &TaskId,
    cc_key: &str,
) -> RustvelloResult<Vec<ParkedInvocation>> {
    let documents: Vec<Document> = collection(pool)
        .await?
        .find(doc! { "task_id": task_id.to_string(), "cc_key": cc_key })
        .sort(doc! { "parked_at_us": 1, "_id": 1 })
        .await
        .map_err(mongo_err)?
        .try_collect()
        .await
        .map_err(mongo_err)?;
    documents.iter().map(decode).collect()
}

#[cfg(test)]
mod tests {
    use rustvello_proto::call::SerializedArguments;

    use super::*;

    #[test]
    fn a_parked_run_is_stored_whole_and_never_replaced() {
        let mut args = SerializedArguments::new();
        args.insert("region", "\"eu\"");
        let task = TaskId::new("shop", "order");
        let parked =
            ParkedInvocation::new(InvocationId::new(), task, Some(&args), 2, "default", 1.5);
        let update = entry(&parked).unwrap();
        assert_eq!(update.len(), 1, "an entry that exists is left alone");
        let stored = update.get_document("$setOnInsert").unwrap();
        assert_eq!(decode(stored).unwrap(), parked);
        assert_eq!(stored.get_str("cc_key").unwrap(), parked.cc_key);
    }

    #[test]
    fn a_damaged_entry_is_an_error() {
        assert!(decode(&doc! {}).is_err());
        assert!(decode(&doc! { "record": "{" }).is_err());
    }
}
