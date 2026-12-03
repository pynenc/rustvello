//! PostgreSQL [`PayloadStore`]: large values kept in chunks next to the state.
//!
//! Three tables in the app schema (created in `db.rs`):
//!
//! - `payloads`: one manifest per value (digest, sizes, codec, chunk count,
//!   last-used time);
//! - `payload_chunks`: the stored bytes, in chunks of at most [`CHUNK_SIZE`];
//! - `payload_holders`: which invocation (or the pinned holder) uses a value.
//!
//! A put writes its chunks and then the manifest in one transaction, so a
//! crashed upload leaves nothing behind.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::payload::{PayloadStore, StoredPayload, CHUNK_SIZE};
use rustvello_proto::payload::{Codec, PayloadRef};

use crate::db::Database;

/// Chunks read per query.
const CHUNKS_PER_READ: i32 = 8;

/// Manifests deleted per sweep transaction.
const SWEEP_BATCH: i64 = 32;

/// PostgreSQL-backed payload store.
pub struct PostgresPayloadStore {
    db: Arc<Database>,
}

impl PostgresPayloadStore {
    pub fn new(db: Arc<Database>) -> Self {
        Self { db }
    }

    /// Extra time for moving `bytes`: one operation timeout per chunk.
    fn budget(&self, bytes: u64) -> Duration {
        let chunks = bytes.div_ceil(CHUNK_SIZE as u64);
        Duration::from_millis(self.db.options.operation_timeout_ms)
            .saturating_mul(u32::try_from(chunks).unwrap_or(u32::MAX))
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

/// Read a manifest row `(size, stored_size, codec, chunks)`.
fn manifest(digest: &str, row: &tokio_postgres::Row) -> RustvelloResult<(PayloadRef, i32)> {
    let size: i64 = row.get(0);
    let stored_size: i64 = row.get(1);
    let codec: String = row.get(2);
    let chunks: i32 = row.get(3);
    let codec =
        Codec::parse(&codec).ok_or_else(|| corrupt(digest, format!("unknown codec {codec:?}")))?;
    let meta = PayloadRef {
        digest: digest.to_owned(),
        size: u64::try_from(size).map_err(|_| corrupt(digest, "negative size"))?,
        stored_size: u64::try_from(stored_size)
            .map_err(|_| corrupt(digest, "negative stored size"))?,
        codec,
    };
    Ok((meta, chunks))
}

#[async_trait]
impl PayloadStore for PostgresPayloadStore {
    async fn put(&self, meta: &PayloadRef, bytes: &[u8]) -> RustvelloResult<()> {
        let now = Utc::now();
        let mut client = self.db.conn().await?;
        client.extend_deadline(self.budget(bytes.len() as u64));
        let tx = client.transaction().await?;
        let touched = tx
            .execute(
                "UPDATE payloads SET used_at = $2 WHERE digest = $1",
                &[&meta.digest, &now],
            )
            .await?;
        if touched == 0 {
            // Chunks first; an identical chunk left by a concurrent upload is kept.
            let mut count: i32 = 0;
            for chunk in bytes.chunks(CHUNK_SIZE) {
                tx.execute(
                    "INSERT INTO payload_chunks (digest, n, data) VALUES ($1, $2, $3)
                     ON CONFLICT (digest, n) DO NOTHING",
                    &[&meta.digest, &count, &chunk],
                )
                .await?;
                count += 1;
            }
            // Manifest last.
            tx.execute(
                "INSERT INTO payloads (digest, size, stored_size, codec, chunks, used_at)
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT (digest) DO UPDATE SET used_at = EXCLUDED.used_at",
                &[
                    &meta.digest,
                    &to_i64(meta.size, "size")?,
                    &to_i64(meta.stored_size, "stored size")?,
                    &meta.codec.as_str(),
                    &count,
                    &now,
                ],
            )
            .await?;
        }
        tx.commit().await
    }

    async fn get(&self, digest: &str) -> RustvelloResult<StoredPayload> {
        let mut client = self.db.conn().await?;
        let mut tx = client.transaction().await?;
        // One snapshot for the manifest and every chunk.
        tx.batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .await?;
        let row = tx
            .query_opt(
                "SELECT size, stored_size, codec, chunks FROM payloads WHERE digest = $1",
                &[&digest],
            )
            .await?
            .ok_or_else(|| corrupt(digest, "not found"))?;
        let (meta, chunks) = manifest(digest, &row)?;
        tx.extend_deadline(self.budget(meta.stored_size));
        let mut bytes = Vec::with_capacity(usize::try_from(meta.stored_size).unwrap_or(0));
        let mut next: i32 = 0;
        while next < chunks {
            let end = next.saturating_add(CHUNKS_PER_READ).min(chunks);
            let rows = tx
                .query(
                    "SELECT n, data FROM payload_chunks
                     WHERE digest = $1 AND n >= $2 AND n < $3 ORDER BY n",
                    &[&digest, &next, &end],
                )
                .await?;
            for row in rows {
                let n: i32 = row.get(0);
                if n != next {
                    return Err(corrupt(digest, format!("chunk {next} missing")));
                }
                bytes.extend_from_slice(row.get::<_, &[u8]>(1));
                next += 1;
            }
            if next < end {
                return Err(corrupt(digest, format!("chunk {next} missing")));
            }
        }
        tx.commit().await?;
        if bytes.len() as u64 != meta.stored_size {
            return Err(corrupt(
                digest,
                format!(
                    "{} stored bytes, expected {}",
                    bytes.len(),
                    meta.stored_size
                ),
            ));
        }
        Ok(StoredPayload { meta, bytes })
    }

    async fn meta(&self, digest: &str) -> RustvelloResult<Option<PayloadRef>> {
        let client = self.db.conn().await?;
        let row = client
            .query_opt(
                "SELECT size, stored_size, codec, chunks FROM payloads WHERE digest = $1",
                &[&digest],
            )
            .await?;
        row.map(|row| manifest(digest, &row).map(|(meta, _)| meta))
            .transpose()
    }

    async fn hold(&self, holder: &str, digests: &[String]) -> RustvelloResult<()> {
        if digests.is_empty() {
            return Ok(());
        }
        let client = self.db.conn().await?;
        // Touching the manifest locks it, so a concurrent sweep keeps it.
        client
            .execute(
                "WITH touched AS (
                     UPDATE payloads SET used_at = $3
                     WHERE digest = ANY($1::text[]) RETURNING digest
                 )
                 INSERT INTO payload_holders (digest, holder)
                 SELECT digest, $2::text FROM touched
                 ON CONFLICT (digest, holder) DO NOTHING",
                &[&digests, &holder, &Utc::now()],
            )
            .await?;
        Ok(())
    }

    async fn release(&self, holder: &str) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        client
            .execute("DELETE FROM payload_holders WHERE holder = $1", &[&holder])
            .await?;
        Ok(())
    }

    async fn sweep(&self, used_before: DateTime<Utc>) -> RustvelloResult<usize> {
        let mut removed = 0;
        loop {
            let mut client = self.db.conn().await?;
            let mut tx = client.transaction().await?;
            let rows = tx
                .query(
                    "DELETE FROM payloads WHERE digest IN (
                         SELECT p.digest FROM payloads p
                         WHERE p.used_at < $1
                           AND NOT EXISTS (
                               SELECT 1 FROM payload_holders h WHERE h.digest = p.digest)
                         LIMIT $2 FOR UPDATE SKIP LOCKED)
                     AND used_at < $1
                     AND NOT EXISTS (
                         SELECT 1 FROM payload_holders h WHERE h.digest = payloads.digest)
                     RETURNING digest, stored_size",
                    &[&used_before, &SWEEP_BATCH],
                )
                .await?;
            let freed: i64 = rows.iter().map(|row| row.get::<_, i64>(1)).sum();
            tx.extend_deadline(self.budget(u64::try_from(freed).unwrap_or(0)));
            for row in &rows {
                let digest: &str = row.get(0);
                tx.execute("DELETE FROM payload_chunks WHERE digest = $1", &[&digest])
                    .await?;
            }
            tx.commit().await?;
            removed += rows.len();
            if (rows.len() as i64) < SWEEP_BATCH {
                break;
            }
        }
        Ok(removed)
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        client
            .batch_execute("TRUNCATE payloads, payload_chunks, payload_holders")
            .await
    }

    fn backend_name(&self) -> &'static str {
        "PostgreSQL"
    }

    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        let Ok(client) = self.db.conn().await else {
            return Vec::new();
        };
        let Ok(row) = client
            .query_one(
                "SELECT COUNT(*), COALESCE(SUM(stored_size), 0)::BIGINT FROM payloads",
                &[],
            )
            .await
        else {
            return Vec::new();
        };
        vec![
            ("payloads", row.get::<_, i64>(0).to_string()),
            ("stored_bytes", row.get::<_, i64>(1).to_string()),
        ]
    }
}
