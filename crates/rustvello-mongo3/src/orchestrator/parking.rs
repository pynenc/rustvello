//! Parked runs (`on_concurrency_limit = wait`): one document per run.

use mongodb::bson::{doc, Document};
use mongodb::Collection;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_core::page::{Order, Page, PageSize, SinceCursor};
use rustvello_proto::identifiers::{InvocationId, TaskId};

use super::PARKED_COL;
use crate::connection::{is_duplicate_key, mongo_err, MongoPool};
use crate::indexes;
use crate::page::{self, Lines};

async fn collection(pool: &MongoPool) -> RustvelloResult<Collection<Document>> {
    Ok(pool.db().await?.collection(PARKED_COL))
}

fn serialization(error: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("parked invocation: {error}"),
    }
}

/// The `limit` beside the record counts when it is the larger one: [`raise_limit`]
/// writes only there.
fn decode(document: &Document) -> RustvelloResult<ParkedInvocation> {
    let record = document.get_str("record").map_err(serialization)?;
    let mut parked: ParkedInvocation = serde_json::from_str(record).map_err(serialization)?;
    let limit = document.get_i64("limit").ok();
    if let Some(raised) = limit.and_then(|limit| u32::try_from(limit).ok()) {
        parked.limit = parked.limit.max(raised);
    }
    Ok(parked)
}

fn entry(parked: &ParkedInvocation) -> RustvelloResult<Document> {
    let record = serde_json::to_string(parked).map_err(serialization)?;
    Ok(doc! {
        "_id": parked.invocation_id.as_str(),
        "task_id": parked.task_id.to_string(),
        "cc_key": &parked.cc_key,
        "parked_at_us": parked.parked_at.timestamp_micros(),
        "limit": i64::from(parked.limit),
        "record": record,
    })
}

/// Park a run; one already parked keeps its place.
pub(super) async fn park(pool: &MongoPool, parked: &ParkedInvocation) -> RustvelloResult<()> {
    match collection(pool)
        .await?
        .insert_one(entry(parked)?, None)
        .await
    {
        Ok(_) => Ok(()),
        // Already parked.
        Err(error) if is_duplicate_key(&error) => Ok(()),
        Err(error) => Err(mongo_err(error)),
    }
}

/// Remove a run from the parked set; returns whether it was parked.
pub(super) async fn unpark(
    pool: &MongoPool,
    invocation_id: &InvocationId,
) -> RustvelloResult<bool> {
    let result = collection(pool)
        .await?
        .delete_one(doc! { "_id": invocation_id.as_str() }, None)
        .await
        .map_err(mongo_err)?;
    Ok(result.deleted_count > 0)
}

/// Parked runs, in the order of [`indexes::parked_by_key`].
fn in_order(filter: Document, fields: Document, most: usize) -> Lines {
    Lines {
        collection: PARKED_COL,
        filter,
        index: indexes::parked_by_key(),
        sort: indexes::parked_by_key(),
        fields,
        most,
        ..Lines::default()
    }
}

pub(super) async fn has(pool: &MongoPool, task_id: &TaskId) -> RustvelloResult<bool> {
    let of_task = doc! { "task_id": task_id.to_string() };
    let one = in_order(of_task, doc! { "_id": 1 }, 1).read(pool).await?;
    Ok(!one.is_empty())
}

/// One page of the keys with parked runs, by task and key, optionally of one task.
///
/// The index has a line for each parked run. It is read in blocks, and after the last
/// key of a block the next read begins at another key: a key with many runs costs one
/// block.
pub(super) async fn keys(
    pool: &MongoPool,
    task_id: Option<&TaskId>,
    after: Option<&(TaskId, String)>,
    size: PageSize,
) -> RustvelloResult<Page<(TaskId, String), (TaskId, String)>> {
    let only = task_id.map(ToString::to_string);
    let mut last = after.map(|(task, key)| (task.to_string(), key.clone()));
    let mut found: Vec<(String, String)> = Vec::new();
    while found.len() < size.and_one() {
        let block = keys_after(pool, only.as_deref(), last.as_ref()).await?;
        let Some(end) = block.last().cloned() else {
            break;
        };
        found.extend(block);
        found.dedup();
        last = Some(end);
    }
    let keys = found
        .into_iter()
        .take(size.and_one())
        .map(|(task, key)| Ok((task.parse::<TaskId>().map_err(serialization)?, key)))
        .collect::<RustvelloResult<Vec<_>>>()?;
    Ok(Page::of(keys, size, Clone::clone))
}

/// `(task, key)` of the parked runs that follow `after`, each run on its own. Empty at
/// the end of the list.
async fn keys_after(
    pool: &MongoPool,
    task: Option<&str>,
    after: Option<&(String, String)>,
) -> RustvelloResult<Vec<(String, String)>> {
    // First the other keys of the same task, then the tasks behind it. Two conditions
    // in one filter would make the server read the runs of the last key again.
    let mut filters = Vec::with_capacity(2);
    match (task, after) {
        (Some(task), None) => filters.push(doc! { "task_id": task }),
        (None, None) => filters.push(Document::new()),
        (_, Some((last, key))) => {
            filters.push(doc! { "task_id": last, "cc_key": { "$gt": key } });
            if task.is_none() {
                filters.push(doc! { "task_id": { "$gt": last } });
            }
        }
    }
    let fields = doc! { "_id": 0, "task_id": 1, "cc_key": 1 };
    for filter in filters {
        let block = in_order(filter, fields.clone(), PageSize::MAX.get());
        let block = block.read(pool).await?;
        if !block.is_empty() {
            return block
                .iter()
                .map(|run| {
                    let task = run.get_str("task_id").map_err(serialization)?;
                    let key = run.get_str("cc_key").map_err(serialization)?;
                    Ok((task.to_owned(), key.to_owned()))
                })
                .collect();
        }
    }
    Ok(Vec::new())
}

/// One page of the parked runs of one key, oldest first.
pub(super) async fn list(
    pool: &MongoPool,
    task_id: &TaskId,
    cc_key: &str,
    after: Option<&SinceCursor>,
    size: PageSize,
) -> RustvelloResult<Page<ParkedInvocation, SinceCursor>> {
    let mut filter = doc! { "task_id": task_id.to_string(), "cc_key": cc_key };
    if let Some(after) = after {
        let at = after.since.timestamp_micros();
        filter.insert("parked_at_us", doc! { "$gte": at });
        let id = after.id.as_str();
        filter.extend(page::past("parked_at_us", at, id, Order::OldestFirst));
    }
    let runs = in_order(filter, Document::new(), size.and_one());
    let runs = runs.read(pool).await?;
    let runs: Vec<ParkedInvocation> = runs.iter().map(decode).collect::<RustvelloResult<_>>()?;
    Ok(Page::of(runs, size, ParkedInvocation::cursor))
}

/// Those of `ids` that are parked.
pub(super) async fn among(
    pool: &MongoPool,
    ids: &[InvocationId],
) -> RustvelloResult<Vec<InvocationId>> {
    let ids: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
    let parked = Lines {
        collection: PARKED_COL,
        filter: doc! { "_id": { "$in": ids } },
        index: indexes::by_id(),
        fields: doc! { "_id": 1 },
        most: usize::MAX,
        ..Lines::default()
    };
    let parked = parked.read(pool).await?;
    let ids = parked.iter().filter_map(|run| run.get_str("_id").ok());
    Ok(ids.map(InvocationId::from).collect())
}

/// Give this limit to those of the `most` oldest parked runs of the key that have a
/// smaller one; returns how many. The record of a run stays as it was written.
pub(super) async fn raise_limit(
    pool: &MongoPool,
    task_id: &TaskId,
    cc_key: &str,
    limit: u32,
    most: usize,
) -> RustvelloResult<usize> {
    let of_key = doc! { "task_id": task_id.to_string(), "cc_key": cc_key };
    let oldest = in_order(of_key, doc! { "_id": 1 }, most).read(pool).await?;
    let oldest: Vec<&str> = oldest
        .iter()
        .filter_map(|run| run.get_str("_id").ok())
        .collect();
    if oldest.is_empty() {
        return Ok(0);
    }
    let raised = collection(pool)
        .await?
        .update_many(
            doc! { "_id": { "$in": oldest } },
            doc! { "$max": { "limit": i64::from(limit) } },
            None,
        )
        .await
        .map_err(mongo_err)?;
    Ok(usize::try_from(raised.modified_count).unwrap_or(usize::MAX))
}

#[cfg(test)]
mod tests {
    use rustvello_proto::call::SerializedArguments;

    use super::*;

    #[test]
    fn a_parked_run_is_stored_whole() {
        let mut args = SerializedArguments::new();
        args.insert("region", "\"eu\"");
        let task = TaskId::new("shop", "order");
        let parked =
            ParkedInvocation::new(InvocationId::new(), task, Some(&args), 2, "default", 1.5);
        let stored = entry(&parked).unwrap();
        assert_eq!(decode(&stored).unwrap(), parked);
        assert_eq!(stored.get_str("cc_key").unwrap(), parked.cc_key);
    }

    #[test]
    fn a_raised_limit_replaces_only_a_smaller_one() {
        let task = TaskId::new("shop", "order");
        let parked = ParkedInvocation::new(InvocationId::new(), task, None, 2, "default", 1.0);
        let record = serde_json::to_string(&parked).unwrap();
        for (field, limit) in [(None, 2), (Some(1_i64), 2), (Some(5), 5)] {
            let mut stored = doc! { "record": &record };
            if let Some(field) = field {
                stored.insert("limit", field);
            }
            assert_eq!(decode(&stored).unwrap().limit, limit, "{field:?}");
        }
    }

    #[test]
    fn a_damaged_entry_is_an_error() {
        assert!(decode(&doc! {}).is_err());
        assert!(decode(&doc! { "record": "{" }).is_err());
    }
}
