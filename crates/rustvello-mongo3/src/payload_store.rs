//! Stored payloads on MongoDB 3.6+ (driver 2.x).
//!
//! Three collections:
//!
//! - `payloads`: one manifest per value, `{_id: digest, size, stored_size,
//!   codec, chunks, used_at}`;
//! - `payload_chunks`: the bytes, `{_id: "<digest>:<n>", d: digest, n, data,
//!   at}`, at most [`CHUNK_SIZE`] bytes each;
//! - `payload_holders`: who uses a value, `{_id: "<digest>\u{1f}<holder>", d:
//!   digest, h: holder}`, one small document per pair, so one value can be
//!   shared by any number of invocations.
//!
//! Chunks are written first and the manifest last, so a value exists only
//! once it is complete.
//!
//! The sweep needs no transaction. `hold` sets the manifest's `used_at`
//! before it writes the holder documents, and the sweep deletes a manifest
//! only with `used_at < cutoff` (one atomic single-document delete), after
//! finding no holder. So a hold that starts before that delete always wins.
//! A hold that comes after it can only name a value nobody used for the
//! whole grace period (an hour by default), while a value is sealed, which
//! refreshes `used_at`, seconds before it is held.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use mongodb::bson::spec::BinarySubtype;
use mongodb::bson::{doc, Binary, Bson, Document};
use mongodb::error::{ErrorKind, WriteFailure};
use mongodb::options::{FindOneOptions, FindOptions, InsertManyOptions};
use mongodb::{Collection, Database};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::payload::{PayloadStore, StoredPayload, CHUNK_SIZE};
use rustvello_proto::payload::{Codec, PayloadRef};

use crate::connection::{mongo_err, MongoPool};

pub(crate) const PAYLOADS_COL: &str = "payloads";
pub(crate) const CHUNKS_COL: &str = "payload_chunks";
pub(crate) const HOLDERS_COL: &str = "payload_holders";

/// Chunks sent in one `insert_many`, to bound the memory of one command.
const CHUNKS_PER_INSERT: usize = 8;

/// MongoDB duplicate-key error code.
const DUPLICATE_KEY: i32 = 11000;

/// MongoDB-backed payload store.
#[non_exhaustive]
pub struct Mongo3PayloadStore {
    pool: Arc<MongoPool>,
}

impl Mongo3PayloadStore {
    pub fn new(pool: Arc<MongoPool>) -> Self {
        Self { pool }
    }
}

fn now() -> mongodb::bson::DateTime {
    mongodb::bson::DateTime::now()
}

fn bson_time(at: DateTime<Utc>) -> mongodb::bson::DateTime {
    mongodb::bson::DateTime::from_millis(at.timestamp_millis())
}

fn chunk_id(digest: &str, n: usize) -> String {
    format!("{digest}:{n}")
}

/// Holder document id; the unit separator never appears in a digest.
fn holder_id(digest: &str, holder: &str) -> String {
    format!("{digest}\u{1f}{holder}")
}

fn chunk_count(stored_size: usize) -> usize {
    stored_size.div_ceil(CHUNK_SIZE)
}

fn as_u64(value: Option<&Bson>) -> Option<u64> {
    match value? {
        Bson::Int32(v) => u64::try_from(*v).ok(),
        Bson::Int64(v) => u64::try_from(*v).ok(),
        Bson::Double(v) if *v >= 0.0 => Some(*v as u64),
        _ => None,
    }
}

/// The manifest's description of its payload.
fn manifest_ref(digest: &str, manifest: &Document) -> RustvelloResult<(PayloadRef, u64)> {
    let field = |name: &str| {
        as_u64(manifest.get(name)).ok_or_else(|| {
            RustvelloError::payload_corrupt(format!(
                "payload {digest}: manifest field {name:?} missing or invalid"
            ))
        })
    };
    let codec_name = manifest.get_str("codec").unwrap_or_default();
    let codec = Codec::parse(codec_name).ok_or_else(|| {
        RustvelloError::payload_corrupt(format!("payload {digest}: unknown codec {codec_name:?}"))
    })?;
    let meta = PayloadRef {
        digest: digest.to_owned(),
        size: field("size")?,
        stored_size: field("stored_size")?,
        codec,
    };
    Ok((meta, field("chunks")?))
}

/// Whether every write error of a failed insert is a duplicate key.
fn only_duplicates(error: &mongodb::error::Error) -> bool {
    match &*error.kind {
        ErrorKind::BulkWrite(failure) => {
            failure.write_concern_error.is_none()
                && failure
                    .write_errors
                    .as_ref()
                    .is_some_and(|errors| errors.iter().all(|e| e.code == DUPLICATE_KEY))
        }
        ErrorKind::Write(WriteFailure::WriteError(e)) => e.code == DUPLICATE_KEY,
        _ => false,
    }
}

/// The three collections of the store.
struct Collections {
    payloads: Collection<Document>,
    chunks: Collection<Document>,
    holders: Collection<Document>,
}

impl Mongo3PayloadStore {
    async fn collections(&self) -> RustvelloResult<Collections> {
        let db: Database = self.pool.db().await?;
        Ok(Collections {
            payloads: db.collection::<Document>(PAYLOADS_COL),
            chunks: db.collection::<Document>(CHUNKS_COL),
            holders: db.collection::<Document>(HOLDERS_COL),
        })
    }

    /// Insert the chunks of `bytes`; an existing chunk is the same bytes, so
    /// a duplicate is fine. Returns whether any chunk was already there.
    async fn insert_chunks(
        chunks: &Collection<Document>,
        digest: &str,
        bytes: &[u8],
    ) -> RustvelloResult<bool> {
        let mut found_existing = false;
        let parts: Vec<(usize, &[u8])> = bytes.chunks(CHUNK_SIZE).enumerate().collect();
        for batch in parts.chunks(CHUNKS_PER_INSERT) {
            let at = now();
            let docs: Vec<Document> = batch
                .iter()
                .map(|(n, part)| {
                    let data = Bson::Binary(Binary {
                        subtype: BinarySubtype::Generic,
                        bytes: part.to_vec(),
                    });
                    doc! {
                        "_id": chunk_id(digest, *n),
                        "d": digest,
                        "n": i64::try_from(*n).unwrap_or(i64::MAX),
                        "data": data,
                        "at": at,
                    }
                })
                .collect();
            let unordered = InsertManyOptions::builder().ordered(false).build();
            match chunks.insert_many(docs, unordered).await {
                Ok(_) => {}
                Err(e) if only_duplicates(&e) => found_existing = true,
                Err(e) => return Err(mongo_err(e)),
            }
        }
        Ok(found_existing)
    }
}

#[async_trait]
impl PayloadStore for Mongo3PayloadStore {
    async fn put(&self, meta: &PayloadRef, bytes: &[u8]) -> RustvelloResult<()> {
        let Collections {
            payloads, chunks, ..
        } = self.collections().await?;
        let digest = meta.digest.as_str();

        // Already stored: only refresh its last-used time.
        let touched = payloads
            .update_one(
                doc! { "_id": digest },
                doc! { "$set": { "used_at": now() } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        if touched.matched_count > 0 {
            return Ok(());
        }

        let expected = chunk_count(bytes.len());
        let mut attempts = 0;
        while Self::insert_chunks(&chunks, digest, bytes).await? {
            // Chunks left by a crashed upload: mark them fresh so the sweep
            // spares them, then check none was swept meanwhile.
            chunks
                .update_many(doc! { "d": digest }, doc! { "$set": { "at": now() } }, None)
                .await
                .map_err(mongo_err)?;
            let present = chunks
                .count_documents(doc! { "d": digest }, None)
                .await
                .map_err(mongo_err)?;
            if present >= expected as u64 {
                break;
            }
            attempts += 1;
            if attempts >= 3 {
                return Err(RustvelloError::state_backend(format!(
                    "payload {digest}: chunks keep disappearing during upload"
                )));
            }
        }

        let manifest = doc! {
            "_id": digest,
            "size": i64::try_from(meta.size).unwrap_or(i64::MAX),
            "stored_size": i64::try_from(bytes.len()).unwrap_or(i64::MAX),
            "codec": meta.codec.as_str(),
            "chunks": i64::try_from(expected).unwrap_or(i64::MAX),
            "used_at": now(),
        };
        match payloads.insert_one(manifest, None).await {
            Ok(_) => Ok(()),
            // Another writer finished first: same value, refresh it.
            Err(e) if only_duplicates(&e) => {
                payloads
                    .update_one(
                        doc! { "_id": digest },
                        doc! { "$set": { "used_at": now() } },
                        None,
                    )
                    .await
                    .map_err(mongo_err)?;
                Ok(())
            }
            Err(e) => Err(mongo_err(e)),
        }
    }

    async fn get(&self, digest: &str) -> RustvelloResult<StoredPayload> {
        let Collections {
            payloads, chunks, ..
        } = self.collections().await?;
        let manifest = payloads
            .find_one(doc! { "_id": digest }, None)
            .await
            .map_err(mongo_err)?
            .ok_or_else(|| {
                RustvelloError::payload_corrupt(format!("stored payload {digest} not found"))
            })?;
        let (meta, count) = manifest_ref(digest, &manifest)?;

        let mut bytes = Vec::with_capacity(usize::try_from(meta.stored_size).unwrap_or(0));
        let mut next: u64 = 0;
        let in_order = FindOptions::builder().sort(doc! { "n": 1 }).build();
        let mut cursor = chunks
            .find(doc! { "d": digest }, in_order)
            .await
            .map_err(mongo_err)?;
        while let Some(chunk) = cursor.next().await {
            let chunk = chunk.map_err(mongo_err)?;
            if as_u64(chunk.get("n")) != Some(next) {
                return Err(RustvelloError::payload_corrupt(format!(
                    "payload {digest}: chunk {next} missing"
                )));
            }
            let data = chunk.get_binary_generic("data").map_err(|e| {
                RustvelloError::payload_corrupt(format!("payload {digest}: chunk {next}: {e}"))
            })?;
            bytes.extend_from_slice(data);
            next += 1;
        }
        if next != count || bytes.len() as u64 != meta.stored_size {
            return Err(RustvelloError::payload_corrupt(format!(
                "payload {digest}: found {next} of {count} chunks, {} of {} bytes",
                bytes.len(),
                meta.stored_size
            )));
        }
        Ok(StoredPayload { meta, bytes })
    }

    async fn meta(&self, digest: &str) -> RustvelloResult<Option<PayloadRef>> {
        let Collections { payloads, .. } = self.collections().await?;
        let manifest = payloads
            .find_one(doc! { "_id": digest }, None)
            .await
            .map_err(mongo_err)?;
        manifest
            .map(|m| manifest_ref(digest, &m).map(|(meta, _)| meta))
            .transpose()
    }

    async fn hold(&self, holder: &str, digests: &[String]) -> RustvelloResult<()> {
        if digests.is_empty() {
            return Ok(());
        }
        let Collections {
            payloads, holders, ..
        } = self.collections().await?;
        // Refresh first: the sweep then spares these values (see module doc).
        payloads
            .update_many(
                doc! { "_id": { "$in": digests.to_vec() } },
                doc! { "$set": { "used_at": now() } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        let docs: Vec<Document> = digests
            .iter()
            .map(|d| doc! { "_id": holder_id(d, holder), "d": d, "h": holder })
            .collect();
        let unordered = InsertManyOptions::builder().ordered(false).build();
        match holders.insert_many(docs, unordered).await {
            Ok(_) => Ok(()),
            // Already held by this holder.
            Err(e) if only_duplicates(&e) => Ok(()),
            Err(e) => Err(mongo_err(e)),
        }
    }

    async fn release(&self, holder: &str) -> RustvelloResult<()> {
        let Collections { holders, .. } = self.collections().await?;
        holders
            .delete_many(doc! { "h": holder }, None)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn sweep(&self, used_before: DateTime<Utc>) -> RustvelloResult<usize> {
        let Collections {
            payloads,
            chunks,
            holders,
        } = self.collections().await?;
        let cutoff = bson_time(used_before);
        let unused = doc! { "used_at": { "$lt": cutoff } };

        let mut candidates = Vec::new();
        let ids_only = FindOptions::builder().projection(doc! { "_id": 1 }).build();
        let mut cursor = payloads
            .find(unused.clone(), ids_only)
            .await
            .map_err(mongo_err)?;
        while let Some(item) = cursor.next().await {
            let item = item.map_err(mongo_err)?;
            if let Ok(id) = item.get_str("_id") {
                candidates.push(id.to_owned());
            }
        }

        let mut removed = 0;
        for digest in candidates {
            let id_only = FindOneOptions::builder()
                .projection(doc! { "_id": 1 })
                .build();
            let held = holders
                .find_one(doc! { "d": &digest }, id_only)
                .await
                .map_err(mongo_err)?
                .is_some();
            if held {
                continue;
            }
            // Same filter again: a concurrent put or hold refreshed
            // `used_at` first, so it wins.
            let mut filter = unused.clone();
            filter.insert("_id", digest.as_str());
            let deleted = payloads.delete_one(filter, None).await.map_err(mongo_err)?;
            if deleted.deleted_count == 0 {
                continue;
            }
            removed += 1;
            // Only old chunks: a concurrent put marks the ones it needs fresh.
            chunks
                .delete_many(doc! { "d": &digest, "at": { "$lt": cutoff } }, None)
                .await
                .map_err(mongo_err)?;
        }

        // Chunks of uploads that never wrote their manifest.
        let orphans = chunks
            .distinct("d", doc! { "at": { "$lt": cutoff } }, None)
            .await
            .map_err(mongo_err)?;
        for digest in orphans.iter().filter_map(Bson::as_str) {
            let id_only = FindOneOptions::builder()
                .projection(doc! { "_id": 1 })
                .build();
            let has_manifest = payloads
                .find_one(doc! { "_id": digest }, id_only)
                .await
                .map_err(mongo_err)?
                .is_some();
            if !has_manifest {
                chunks
                    .delete_many(doc! { "d": digest, "at": { "$lt": cutoff } }, None)
                    .await
                    .map_err(mongo_err)?;
            }
        }
        Ok(removed)
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let all = self.collections().await?;
        for col in [&all.payloads, &all.chunks, &all.holders] {
            col.delete_many(doc! {}, None).await.map_err(mongo_err)?;
        }
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "MongoDB 3.6"
    }

    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        let Ok(Collections { payloads, .. }) = self.collections().await else {
            return Vec::new();
        };
        let pipeline = vec![doc! { "$group": {
            "_id": Bson::Null,
            "payloads": { "$sum": 1 },
            "stored_bytes": { "$sum": "$stored_size" },
        } }];
        let Ok(mut cursor) = payloads.aggregate(pipeline, None).await else {
            return Vec::new();
        };
        let (count, bytes) = match cursor.next().await {
            Some(Ok(totals)) => (
                as_u64(totals.get("payloads")).unwrap_or(0),
                as_u64(totals.get("stored_bytes")).unwrap_or(0),
            ),
            Some(Err(_)) => return Vec::new(),
            None => (0, 0),
        };
        vec![
            ("payloads", count.to_string()),
            ("stored_bytes", bytes.to_string()),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_count_rounds_up() {
        assert_eq!(chunk_count(0), 0);
        assert_eq!(chunk_count(1), 1);
        assert_eq!(chunk_count(CHUNK_SIZE), 1);
        assert_eq!(chunk_count(CHUNK_SIZE + 1), 2);
    }

    #[test]
    fn manifest_round_trips() {
        let manifest = doc! {
            "_id": "abc",
            "size": 10_i64,
            "stored_size": 7_i64,
            "codec": "zstd",
            "chunks": 1_i64,
        };
        let (meta, chunks) = manifest_ref("abc", &manifest).unwrap();
        assert_eq!(meta.size, 10);
        assert_eq!(meta.stored_size, 7);
        assert_eq!(meta.codec, Codec::Zstd);
        assert_eq!(chunks, 1);
    }

    #[test]
    fn manifest_with_unknown_codec_is_corrupt() {
        let manifest =
            doc! { "size": 1_i64, "stored_size": 1_i64, "codec": "lz4", "chunks": 1_i64 };
        assert!(manifest_ref("abc", &manifest).is_err());
    }
}
