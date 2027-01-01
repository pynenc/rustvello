//! Runs that an older version listed by their limited arguments.
//!
//! Up to 0.21 every argument pair of a task had one document in [`CC_COL`], with the ids
//! of all its runs in an array, so each submission cost more than the one before. Now
//! the status of a run has its arguments ([`ARGUMENTS`]). Whoever connects first moves
//! what is left in the arrays. A worker of an older version that still runs fills them
//! again; the next process that connects moves that too.

use std::collections::BTreeMap;

use futures_util::TryStreamExt;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::AggregateOptions;
use mongodb::Database;

use rustvello_core::error::RustvelloResult;
use rustvello_core::page::MAX_BATCH_IDS;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::payload::{Codec, Payload, PayloadRef};
use rustvello_proto::status::InvocationStatus;

use super::{blocking, status_names, ARGUMENTS, CC_COL, PLACES_COL, STATUS_COL};
use crate::connection::mongo_err;

/// Move the runs of every array to their own documents, then remove the arrays. Safe to
/// repeat after a kill, and in two processes at once: what a run has is never changed.
pub(crate) async fn adopt_listed_runs(db: &Database) -> RustvelloResult<()> {
    let arrays = db.collection::<Document>(CC_COL);
    // Each value that ever was in use left one of these.
    arrays
        .delete_many(doc! { "invocations": { "$size": 0 } }, None)
        .await
        .map_err(mongo_err)?;
    // Before the runs are read, so that an array which grows meanwhile is not removed.
    let sizes = [
        doc! { "$match": { "invocations": { "$exists": true } } },
        doc! { "$project": { "n": { "$size": "$invocations" } } },
    ];
    let sizes: Vec<Document> = arrays
        .aggregate(sizes, None)
        .await
        .map_err(mongo_err)?
        .try_collect()
        .await
        .map_err(mongo_err)?;
    if sizes.is_empty() {
        return Ok(());
    }
    let runs = [
        doc! { "$match": { "invocations": { "$exists": true } } },
        doc! { "$unwind": "$invocations" },
        doc! { "$group": { "_id": "$invocations", "pairs": { "$push": "$_id" } } },
    ];
    let options = AggregateOptions::builder().allow_disk_use(true).build();
    let mut runs = arrays.aggregate(runs, options).await.map_err(mongo_err)?;
    let mut block = Vec::with_capacity(MAX_BATCH_IDS);
    let mut moved = 0;
    while let Some(run) = runs.try_next().await.map_err(mongo_err)? {
        block.push(run);
        if block.len() == MAX_BATCH_IDS {
            moved += write_keys(db, &block).await?;
            block.clear();
        }
    }
    moved += write_keys(db, &block).await?;
    for sizes in sizes.chunks(MAX_BATCH_IDS) {
        let unchanged = sizes.iter().map(|array| {
            let (id, n) = (array.get("_id").cloned(), array.get("n").cloned());
            doc! { "q": { "_id": id, "invocations": { "$size": n } }, "limit": 1 }
        });
        let unchanged: Vec<Document> = unchanged.collect();
        db.run_command(
            doc! { "delete": CC_COL, "deletes": unchanged, "ordered": false },
            None,
        )
        .await
        .map_err(mongo_err)?;
    }
    tracing::info!("moved the limited arguments of {moved} runs from an older version");
    Ok(())
}

/// Write the key of each run to its documents. Returns how many runs had arrays.
async fn write_keys(db: &Database, runs: &[Document]) -> RustvelloResult<usize> {
    let keys: BTreeMap<&str, String> = runs
        .iter()
        .filter_map(|run| {
            let pairs = run.get_array("pairs").ok()?.iter().filter_map(Bson::as_str);
            Some((run.get_str("_id").ok()?, key_of(pairs)))
        })
        .collect();
    if keys.is_empty() {
        return Ok(0);
    }
    // A run that has ended limits nobody.
    let unfinished = doc! { "$nin": status_names(InvocationStatus::final_statuses()) };
    for (collection, mut same) in [
        (STATUS_COL, doc! { "status_name": unfinished }),
        (PLACES_COL, Document::new()),
    ] {
        same.insert(ARGUMENTS, doc! { "$exists": false });
        let updates = keys.iter().map(|(id, key)| {
            let mut same = same.clone();
            same.insert("_id", *id);
            doc! { "q": same, "u": { "$set": { ARGUMENTS: key } } }
        });
        let updates: Vec<Document> = updates.collect();
        let command = doc! { "update": collection, "updates": updates, "ordered": false };
        blocking::update_all(db, command, "moving the limited arguments of runs").await?;
    }
    Ok(keys.len())
}

/// [`SerializedArguments::cc_key`] of the arguments whose arrays had these ids:
/// `<task>\x1f<argument>\x1f<digest of its value>`.
fn key_of<'a>(pairs: impl Iterator<Item = &'a str>) -> String {
    let mut args = SerializedArguments::new();
    for pair in pairs {
        let mut parts = pair.splitn(3, '\x1f').skip(1);
        let (Some(name), Some(digest)) = (parts.next(), parts.next()) else {
            continue;
        };
        // Both are empty for the limit of a whole task.
        if !digest.is_empty() {
            // Only the digest counts for the key.
            let value = PayloadRef {
                digest: digest.to_owned(),
                size: 0,
                stored_size: 0,
                codec: Codec::None,
            };
            args.insert(name, Payload::Stored(value));
        }
    }
    SerializedArguments::cc_key(Some(&args))
}

#[cfg(test)]
mod tests {
    use rustvello_proto::identifiers::TaskId;

    use super::*;

    /// As an older version names the arrays.
    fn array_ids(task: &TaskId, args: &SerializedArguments) -> Vec<String> {
        args.cc_arg_pairs()
            .iter()
            .map(|(name, digest)| format!("{task}\x1f{name}\x1f{digest}"))
            .collect()
    }

    /// Else a run that was submitted before the upgrade limits nobody after it.
    #[test]
    fn the_key_is_the_one_of_the_same_arguments_today() {
        let task = TaskId::new("shop", "order");
        let mut args = SerializedArguments::new();
        for (name, value) in [("region", "\"eu\""), ("customer", "7")] {
            args.insert(name, value);
            let ids = array_ids(&task, &args);
            // The server gives them in any order.
            let key = key_of(ids.iter().rev().map(String::as_str));
            assert_eq!(key, SerializedArguments::cc_key(Some(&args)));
        }
        let whole_task = array_ids(&task, &SerializedArguments::new());
        assert_eq!(key_of(whole_task.iter().map(String::as_str)), "");
    }
}
