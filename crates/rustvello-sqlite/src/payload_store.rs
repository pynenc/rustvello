//! SQLite [`PayloadStore`]: large values kept in chunks next to the state.
//!
//! Three tables (created in `db.rs`):
//!
//! - `payloads`: one manifest per value (digest, sizes, codec, chunk count,
//!   last-used time in microseconds since the epoch);
//! - `payload_chunks`: the stored bytes, in chunks of at most [`CHUNK_SIZE`];
//! - `payload_holders`: which invocation (or the pinned holder) uses a value.
//!
//! A put writes its chunks and then the manifest in one transaction, so a
//! crashed upload leaves nothing behind.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::payload::{PayloadStore, StoredPayload, CHUNK_SIZE};
use rustvello_proto::payload::{Codec, PayloadRef};

use crate::db::{blocking, lock_err, sql_err, Database};

/// SQLite-backed payload store.
pub struct SqlitePayloadStore {
    db: Arc<Database>,
}

impl SqlitePayloadStore {
    pub fn new(db: Arc<Database>) -> Self {
        Self { db }
    }
}

fn corrupt(digest: &str, why: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::payload_corrupt(format!("stored payload {digest}: {why}"))
}

fn to_i64(value: u64, what: &str) -> RustvelloResult<i64> {
    i64::try_from(value).map_err(|_| RustvelloError::Serialization {
        message: format!("payload {what} too large: {value}"),
    })
}

/// Read the manifest of `digest`: its description and chunk count.
fn manifest(
    conn: &rusqlite::Connection,
    digest: &str,
) -> RustvelloResult<Option<(PayloadRef, i64)>> {
    let row: Option<(i64, i64, String, i64)> = conn
        .query_row(
            "SELECT size, stored_size, codec, chunks FROM payloads WHERE digest = ?1",
            [digest],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(sql_err)?;
    let Some((size, stored_size, codec, chunks)) = row else {
        return Ok(None);
    };
    let codec =
        Codec::parse(&codec).ok_or_else(|| corrupt(digest, format!("unknown codec {codec:?}")))?;
    let meta = PayloadRef {
        digest: digest.to_owned(),
        size: u64::try_from(size).map_err(|_| corrupt(digest, "negative size"))?,
        stored_size: u64::try_from(stored_size)
            .map_err(|_| corrupt(digest, "negative stored size"))?,
        codec,
    };
    Ok(Some((meta, chunks)))
}

#[async_trait]
impl PayloadStore for SqlitePayloadStore {
    async fn put(&self, meta: &PayloadRef, bytes: &[u8]) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let meta = meta.clone();
        let bytes = bytes.to_vec();
        blocking(move || {
            let now = Utc::now().timestamp_micros();
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            let touched = tx
                .execute(
                    "UPDATE payloads SET used_at = ?2 WHERE digest = ?1",
                    params![meta.digest, now],
                )
                .map_err(sql_err)?;
            if touched == 0 {
                // Chunks first; an identical chunk left behind is kept.
                let mut count: i64 = 0;
                {
                    let mut insert = tx
                        .prepare_cached(
                            "INSERT OR IGNORE INTO payload_chunks (digest, n, data)
                             VALUES (?1, ?2, ?3)",
                        )
                        .map_err(sql_err)?;
                    for chunk in bytes.chunks(CHUNK_SIZE) {
                        insert
                            .execute(params![meta.digest, count, chunk])
                            .map_err(sql_err)?;
                        count += 1;
                    }
                }
                // Manifest last.
                tx.execute(
                    "INSERT INTO payloads (digest, size, stored_size, codec, chunks, used_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        meta.digest,
                        to_i64(meta.size, "size")?,
                        to_i64(meta.stored_size, "stored size")?,
                        meta.codec.as_str(),
                        count,
                        now,
                    ],
                )
                .map_err(sql_err)?;
            }
            tx.commit().map_err(sql_err)
        })
        .await
    }

    async fn get(&self, digest: &str) -> RustvelloResult<StoredPayload> {
        let db = Arc::clone(&self.db);
        let digest = digest.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            // One read snapshot for the manifest and every chunk.
            let tx = conn.unchecked_transaction().map_err(sql_err)?;
            let (meta, chunks) =
                manifest(&tx, &digest)?.ok_or_else(|| corrupt(&digest, "not found"))?;
            let mut bytes = Vec::with_capacity(usize::try_from(meta.stored_size).unwrap_or(0));
            let mut next: i64 = 0;
            {
                let mut select = tx
                    .prepare_cached(
                        "SELECT n, data FROM payload_chunks
                         WHERE digest = ?1 AND n < ?2 ORDER BY n",
                    )
                    .map_err(sql_err)?;
                let mut rows = select.query(params![digest, chunks]).map_err(sql_err)?;
                while let Some(row) = rows.next().map_err(sql_err)? {
                    let n: i64 = row.get(0).map_err(sql_err)?;
                    if n != next {
                        return Err(corrupt(&digest, format!("chunk {next} missing")));
                    }
                    let data = row.get_ref(1).map_err(sql_err)?;
                    bytes.extend_from_slice(data.as_blob().map_err(|e| corrupt(&digest, e))?);
                    next += 1;
                }
            }
            tx.commit().map_err(sql_err)?;
            if next != chunks {
                return Err(corrupt(
                    &digest,
                    format!("{next} chunks, expected {chunks}"),
                ));
            }
            if bytes.len() as u64 != meta.stored_size {
                return Err(corrupt(
                    &digest,
                    format!(
                        "{} stored bytes, expected {}",
                        bytes.len(),
                        meta.stored_size
                    ),
                ));
            }
            Ok(StoredPayload { meta, bytes })
        })
        .await
    }

    async fn meta(&self, digest: &str) -> RustvelloResult<Option<PayloadRef>> {
        let db = Arc::clone(&self.db);
        let digest = digest.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            Ok(manifest(&conn, &digest)?.map(|(meta, _)| meta))
        })
        .await
    }

    async fn hold(&self, holder: &str, digests: &[String]) -> RustvelloResult<()> {
        if digests.is_empty() {
            return Ok(());
        }
        let db = Arc::clone(&self.db);
        let holder = holder.to_owned();
        let digests = digests.to_vec();
        blocking(move || {
            let now = Utc::now().timestamp_micros();
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            for digest in &digests {
                // Only a value that exists gets a holder.
                let touched = tx
                    .execute(
                        "UPDATE payloads SET used_at = ?2 WHERE digest = ?1",
                        params![digest, now],
                    )
                    .map_err(sql_err)?;
                if touched > 0 {
                    tx.execute(
                        "INSERT OR IGNORE INTO payload_holders (digest, holder) VALUES (?1, ?2)",
                        params![digest, holder],
                    )
                    .map_err(sql_err)?;
                }
            }
            tx.commit().map_err(sql_err)
        })
        .await
    }

    async fn release(&self, holder: &str) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let holder = holder.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute("DELETE FROM payload_holders WHERE holder = ?1", [&holder])
                .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn sweep(&self, used_before: DateTime<Utc>) -> RustvelloResult<usize> {
        let db = Arc::clone(&self.db);
        let cutoff = used_before.timestamp_micros();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            // The write lock is held from the start: what is selected is
            // exactly what is deleted.
            let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            let digests: Vec<String> = {
                let mut select = tx
                    .prepare(
                        "SELECT digest FROM payloads p WHERE used_at < ?1
                         AND NOT EXISTS (
                             SELECT 1 FROM payload_holders h WHERE h.digest = p.digest)",
                    )
                    .map_err(sql_err)?;
                let rows = select.query_map([cutoff], |r| r.get(0)).map_err(sql_err)?;
                rows.collect::<Result<_, _>>().map_err(sql_err)?
            };
            for digest in &digests {
                tx.execute(
                    "DELETE FROM payloads WHERE digest = ?1 AND used_at < ?2
                     AND NOT EXISTS (
                         SELECT 1 FROM payload_holders h WHERE h.digest = payloads.digest)",
                    params![digest, cutoff],
                )
                .map_err(sql_err)?;
                tx.execute("DELETE FROM payload_chunks WHERE digest = ?1", [digest])
                    .map_err(sql_err)?;
            }
            tx.commit().map_err(sql_err)?;
            Ok(digests.len())
        })
        .await
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            tx.execute_batch(
                "DELETE FROM payload_holders;
                 DELETE FROM payload_chunks;
                 DELETE FROM payloads;",
            )
            .map_err(sql_err)?;
            tx.commit().map_err(sql_err)
        })
        .await
    }

    fn backend_name(&self) -> &'static str {
        "SQLite"
    }

    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        let db = Arc::clone(&self.db);
        let stats = blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.query_row(
                "SELECT COUNT(*), COALESCE(SUM(stored_size), 0) FROM payloads",
                [],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )
            .map_err(sql_err)
        })
        .await;
        match stats {
            Ok((count, bytes)) => vec![
                ("payloads", count.to_string()),
                ("stored_bytes", bytes.to_string()),
            ],
            Err(_) => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> SqlitePayloadStore {
        SqlitePayloadStore::new(Arc::new(Database::in_memory().unwrap()))
    }

    fn meta_of(bytes: &[u8]) -> PayloadRef {
        PayloadRef {
            digest: rustvello_proto::payload::digest_of(bytes),
            size: bytes.len() as u64,
            stored_size: bytes.len() as u64,
            codec: Codec::None,
        }
    }

    #[tokio::test]
    async fn values_over_one_chunk_come_back_whole() {
        let s = store();
        let bytes: Vec<u8> = (0..CHUNK_SIZE * 2 + 17).map(|i| (i % 251) as u8).collect();
        let meta = meta_of(&bytes);
        s.put(&meta, &bytes).await.unwrap();
        s.put(&meta, &bytes).await.unwrap();
        let got = s.get(&meta.digest).await.unwrap();
        assert_eq!(got.meta, meta);
        assert_eq!(got.bytes, bytes);
    }

    #[tokio::test]
    async fn a_missing_chunk_is_corruption() {
        let s = store();
        let bytes = vec![7u8; CHUNK_SIZE + 1];
        let meta = meta_of(&bytes);
        s.put(&meta, &bytes).await.unwrap();
        {
            let conn = s.db.conn.lock().unwrap();
            conn.execute("DELETE FROM payload_chunks WHERE n = 1", [])
                .unwrap();
        }
        let err = s.get(&meta.digest).await.unwrap_err();
        assert!(err.to_string().contains(&meta.digest), "{err}");
    }

    #[tokio::test]
    async fn sweep_keeps_held_and_recent_values() {
        let s = store();
        let held = meta_of(b"held");
        let loose = meta_of(b"loose");
        s.put(&held, b"held").await.unwrap();
        s.put(&loose, b"loose").await.unwrap();
        s.hold("inv-1", std::slice::from_ref(&held.digest))
            .await
            .unwrap();
        let before_put = Utc::now() - chrono::TimeDelta::hours(1);
        assert_eq!(s.sweep(before_put).await.unwrap(), 0);
        let later = Utc::now() + chrono::TimeDelta::seconds(1);
        assert_eq!(s.sweep(later).await.unwrap(), 1);
        assert!(s.meta(&held.digest).await.unwrap().is_some());
        assert!(s.meta(&loose.digest).await.unwrap().is_none());
        s.release("inv-1").await.unwrap();
        assert_eq!(s.sweep(later).await.unwrap(), 1);
        let left: i64 =
            s.db.conn
                .lock()
                .unwrap()
                .query_row("SELECT COUNT(*) FROM payload_chunks", [], |r| r.get(0))
                .unwrap();
        assert_eq!(left, 0);
    }
}
