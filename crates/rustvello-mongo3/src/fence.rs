//! Writes that a worker which is late cannot make. This crate has no transactions.
//!
//! A worker can stall between the check that a run is still its own and the write
//! of the result, while another worker gets the run and ends it. So each such write
//! leaves a new [`MARK`] in the document, and replaces only what it knows:
//!
//! 1. take the mark of the document; at first, assume that there is none,
//! 2. check that the run is still ours,
//! 3. write, only if the document has that mark; if not, start again.
//!
//! If the other worker wrote after step 2, step 3 changes nothing, and the next
//! step 2 refuses. If it did not write yet, it will write over this. No clock is
//! compared, so it does not matter if those of the workers differ.

use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::{FindOneOptions, UpdateOptions};
use mongodb::Collection;

use rustvello_core::error::{RustvelloError, RustvelloResult};

use crate::connection::{is_duplicate_key, mongo_err};

/// Field of a document: a new value at each write. Readers ignore it.
const MARK: &str = "mark";

/// Every try but the last one means that another worker wrote in between, which
/// happens once or twice at most.
pub(crate) const MAX_TRIES: usize = 10;

/// `fields` with a new mark. For the writes without a check too, so that a late
/// worker does not overwrite them.
pub(crate) fn marked(mut fields: Document) -> Document {
    fields.insert(MARK, ObjectId::new());
    fields
}

/// The mark of the document `id`, if both exist.
pub(crate) async fn mark_of(
    collection: &Collection<Document>,
    id: &str,
) -> RustvelloResult<Option<ObjectId>> {
    let options = FindOneOptions::builder()
        .projection(doc! { MARK: 1 })
        .build();
    let document = collection
        .find_one(doc! { "_id": id }, options)
        .await
        .map_err(mongo_err)?;
    Ok(document.and_then(|document| document.get_object_id(MARK).ok()))
}

/// Set `fields` of the document `id` if its mark is still `seen`. `None`: if it has
/// none, or does not exist. False: somebody else wrote it, and nothing was changed.
pub(crate) async fn write(
    collection: &Collection<Document>,
    id: &str,
    seen: Option<ObjectId>,
    fields: Document,
) -> RustvelloResult<bool> {
    let expected = match seen {
        Some(mark) => Bson::ObjectId(mark),
        None => Bson::Document(doc! { "$exists": false }),
    };
    let result = collection
        .update_one(
            doc! { "_id": id, MARK: expected },
            doc! { "$set": marked(fields) },
            UpdateOptions::builder().upsert(seen.is_none()).build(),
        )
        .await;
    match result {
        Ok(result) => Ok(result.matched_count > 0 || result.upserted_id.is_some()),
        // The document exists, with a mark.
        Err(error) if is_duplicate_key(&error) => Ok(false),
        Err(error) => Err(mongo_err(error)),
    }
}

pub(crate) fn too_many_writers() -> RustvelloError {
    RustvelloError::state_backend(
        "MongoDB: too many workers wrote the same document at the same time",
    )
}
