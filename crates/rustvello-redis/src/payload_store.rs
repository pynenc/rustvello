//! Redis payload store: large values in 1 MiB chunks.
//!
//! Layout under the key prefix `p` (see [`RedisPool::prefix`]):
//! - `p payload:m:<digest>`: hash manifest `{size, stored_size, codec, chunks}`;
//! - `p payload:c:<digest>:<n>`: chunk `n`, at most [`CHUNK_SIZE`] bytes;
//! - `p payload:h:<digest>`: set of holders;
//! - `p payload:by_holder:<holder>`: set of digests the holder holds;
//! - `p payload:used`: sorted set digest -> last used time (ms);
//! - `p payload:count`, `p payload:stored_bytes`: counters for statistics.
//!
//! A digest enters `payload:used` before its first chunk is written, so the
//! sweep also finds the chunks of an upload that crashed before its manifest.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::payload::{PayloadStore, StoredPayload, CHUNK_SIZE};
use rustvello_proto::payload::{Codec, PayloadRef};

use crate::connection::{delete_all, redis_err, RedisPool};

/// Mark a digest used now; returns 1 when its manifest exists.
const TOUCH_SCRIPT: &str = r"
redis.call('ZADD', KEYS[2], ARGV[1], ARGV[2])
return redis.call('EXISTS', KEYS[1])
";

/// Write the manifest (once) after all chunks, then mark it used.
/// KEYS: manifest, used, count, stored_bytes.
const FINISH_SCRIPT: &str = r"
if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('HSET', KEYS[1], 'size', ARGV[1], 'stored_size', ARGV[2],
        'codec', ARGV[3], 'chunks', ARGV[4])
    redis.call('INCR', KEYS[3])
    redis.call('INCRBY', KEYS[4], ARGV[2])
end
redis.call('ZADD', KEYS[2], ARGV[5], ARGV[6])
return 1
";

/// Hold the digests that exist. KEYS: used, holder index.
/// ARGV: payload key root, now, holder, digests...
const HOLD_SCRIPT: &str = r"
local root, now, holder = ARGV[1], ARGV[2], ARGV[3]
local held = 0
for i = 4, #ARGV do
    local d = ARGV[i]
    if redis.call('EXISTS', root .. 'm:' .. d) == 1 then
        redis.call('SADD', root .. 'h:' .. d, holder)
        redis.call('SADD', KEYS[2], d)
        redis.call('ZADD', KEYS[1], now, d)
        held = held + 1
    end
end
return held
";

/// Drop every hold of a holder. KEYS: holder index. ARGV: key root, holder.
const RELEASE_SCRIPT: &str = r"
-- short: the large values of one run.
for _, d in ipairs(redis.call('SMEMBERS', KEYS[1])) do
    redis.call('SREM', ARGV[1] .. 'h:' .. d, ARGV[2])
end
redis.call('DEL', KEYS[1])
return 1
";

/// Delete one payload if nobody holds it and it was not used since the
/// cutoff. Also deletes chunks left by a crashed upload (written in order
/// from 0). KEYS: manifest, holders, used, count, stored_bytes.
/// ARGV: digest, cutoff (ms), chunk key root. Returns how many manifests went, and how
/// many digests stay as old as they are, because somebody holds them.
const SWEEP_SCRIPT: &str = r"
local score = redis.call('ZSCORE', KEYS[3], ARGV[1])
if not score or tonumber(score) >= tonumber(ARGV[2]) then return {0, 0} end
if redis.call('SCARD', KEYS[2]) > 0 then return {0, 1} end
local removed = 0
local n = 0
local chunks = redis.call('HGET', KEYS[1], 'chunks')
if chunks then
    n = tonumber(chunks)
    for i = 0, n - 1 do redis.call('DEL', ARGV[3] .. i) end
    local stored = redis.call('HGET', KEYS[1], 'stored_size') or '0'
    redis.call('DEL', KEYS[1])
    redis.call('DECR', KEYS[4])
    redis.call('DECRBY', KEYS[5], stored)
    removed = 1
end
while redis.call('DEL', ARGV[3] .. n) == 1 do n = n + 1 end
redis.call('ZREM', KEYS[3], ARGV[1])
return {removed, 0}
";

/// Digests that one step of a sweep asks for.
const SWEEP_STEP: usize = 500;

/// Redis-backed [`PayloadStore`].
#[non_exhaustive]
pub struct RedisPayloadStore {
    pool: Arc<RedisPool>,
    /// `p payload:`
    root: String,
    used_key: String,
    count_key: String,
    bytes_key: String,
}

impl RedisPayloadStore {
    /// A store in the same Redis (and key prefix) as `pool`.
    pub fn new(pool: Arc<RedisPool>) -> Self {
        let root = format!("{}payload:", pool.prefix());
        Self {
            used_key: format!("{root}used"),
            count_key: format!("{root}count"),
            bytes_key: format!("{root}stored_bytes"),
            root,
            pool,
        }
    }

    fn manifest_key(&self, digest: &str) -> String {
        format!("{}m:{digest}", self.root)
    }

    fn chunk_root(&self, digest: &str) -> String {
        format!("{}c:{digest}:", self.root)
    }

    fn holders_key(&self, digest: &str) -> String {
        format!("{}h:{digest}", self.root)
    }

    fn holder_index_key(&self, holder: &str) -> String {
        format!("{}by_holder:{holder}", self.root)
    }

    async fn read_meta(
        &self,
        conn: &mut redis::aio::MultiplexedConnection,
        digest: &str,
    ) -> RustvelloResult<Option<(PayloadRef, u64)>> {
        let fields: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(self.manifest_key(digest))
            .arg("size")
            .arg("stored_size")
            .arg("codec")
            .arg("chunks")
            .query_async(conn)
            .await
            .map_err(redis_err)?;
        let [size, stored_size, codec, chunks] = fields.as_slice() else {
            return Err(corrupt(digest, "unexpected manifest reply"));
        };
        let (Some(size), Some(stored_size), Some(codec), Some(chunks)) =
            (size, stored_size, codec, chunks)
        else {
            return Ok(None);
        };
        let number = |text: &str| {
            text.parse::<u64>()
                .map_err(|_| corrupt(digest, "manifest has a bad number"))
        };
        let codec = Codec::parse(codec.as_str()).ok_or_else(|| corrupt(digest, "unknown codec"))?;
        Ok(Some((
            PayloadRef {
                digest: digest.to_owned(),
                size: number(size.as_str())?,
                stored_size: number(stored_size.as_str())?,
                codec,
            },
            number(chunks.as_str())?,
        )))
    }
}

fn corrupt(digest: &str, why: &str) -> RustvelloError {
    RustvelloError::payload_corrupt(format!("stored payload {digest}: {why}"))
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

#[async_trait]
impl PayloadStore for RedisPayloadStore {
    async fn put(&self, meta: &PayloadRef, bytes: &[u8]) -> RustvelloResult<()> {
        let digest = meta.digest.as_str();
        let manifest = self.manifest_key(digest);
        let mut conn = self.pool.conn().await?;
        let exists: i64 = redis::Script::new(TOUCH_SCRIPT)
            .key(&manifest)
            .key(&self.used_key)
            .arg(now_ms())
            .arg(digest)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        if exists == 1 {
            return Ok(());
        }
        // One chunk per command, so no command moves a huge value.
        let chunk_root = self.chunk_root(digest);
        let mut chunks: u64 = 0;
        for (n, chunk) in bytes.chunks(CHUNK_SIZE).enumerate() {
            redis::cmd("SET")
                .arg(format!("{chunk_root}{n}"))
                .arg(chunk)
                .query_async::<()>(&mut conn)
                .await
                .map_err(redis_err)?;
            chunks += 1;
        }
        redis::Script::new(FINISH_SCRIPT)
            .key(&manifest)
            .key(&self.used_key)
            .key(&self.count_key)
            .key(&self.bytes_key)
            .arg(meta.size)
            .arg(meta.stored_size)
            .arg(meta.codec.as_str())
            .arg(chunks)
            .arg(now_ms())
            .arg(digest)
            .invoke_async::<i64>(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(())
    }

    async fn get(&self, digest: &str) -> RustvelloResult<StoredPayload> {
        let mut conn = self.pool.conn().await?;
        let (meta, chunks) = self
            .read_meta(&mut conn, digest)
            .await?
            .ok_or_else(|| corrupt(digest, "not found"))?;
        let expected = usize::try_from(meta.stored_size)
            .map_err(|_| corrupt(digest, "stored size too large"))?;
        let chunk_root = self.chunk_root(digest);
        let mut bytes = Vec::with_capacity(expected);
        for n in 0..chunks {
            let chunk: Option<Vec<u8>> = redis::cmd("GET")
                .arg(format!("{chunk_root}{n}"))
                .query_async(&mut conn)
                .await
                .map_err(redis_err)?;
            let chunk = chunk
                .ok_or_else(|| corrupt(digest, &format!("chunk {n} of {chunks} is missing")))?;
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() != expected {
            return Err(corrupt(
                digest,
                &format!("{} stored bytes, expected {expected}", bytes.len()),
            ));
        }
        Ok(StoredPayload { meta, bytes })
    }

    async fn meta(&self, digest: &str) -> RustvelloResult<Option<PayloadRef>> {
        let mut conn = self.pool.conn().await?;
        Ok(self.read_meta(&mut conn, digest).await?.map(|(m, _)| m))
    }

    async fn hold(&self, holder: &str, digests: &[String]) -> RustvelloResult<()> {
        if digests.is_empty() {
            return Ok(());
        }
        let mut conn = self.pool.conn().await?;
        let script = redis::Script::new(HOLD_SCRIPT);
        let mut invocation = script.prepare_invoke();
        invocation
            .key(&self.used_key)
            .key(self.holder_index_key(holder))
            .arg(&self.root)
            .arg(now_ms())
            .arg(holder);
        for digest in digests {
            invocation.arg(digest);
        }
        invocation
            .invoke_async::<i64>(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(())
    }

    async fn release(&self, holder: &str) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        redis::Script::new(RELEASE_SCRIPT)
            .key(self.holder_index_key(holder))
            .arg(&self.root)
            .arg(holder)
            .invoke_async::<i64>(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(())
    }

    async fn sweep(&self, used_before: DateTime<Utc>) -> RustvelloResult<usize> {
        let cutoff = used_before.timestamp_millis();
        let mut conn = self.pool.conn().await?;
        let script = redis::Script::new(SWEEP_SCRIPT);
        let mut removed = 0;
        // The payloads that stay, because somebody holds them, are in front of the next
        // step. One that goes or is used meanwhile moves the others: the next sweep
        // finds what this one passed over.
        let mut kept = 0;
        loop {
            let old: Vec<String> = redis::cmd("ZRANGEBYSCORE")
                .arg(&self.used_key)
                .arg("-inf")
                .arg(format!("({cutoff}"))
                .arg("LIMIT")
                .arg(kept)
                .arg(SWEEP_STEP)
                .query_async(&mut conn)
                .await
                .map_err(redis_err)?;
            // One script per payload: each removal is atomic on its own.
            for digest in &old {
                let (gone, stays): (usize, usize) = script
                    .key(self.manifest_key(digest))
                    .key(self.holders_key(digest))
                    .key(&self.used_key)
                    .key(&self.count_key)
                    .key(&self.bytes_key)
                    .arg(digest)
                    .arg(cutoff)
                    .arg(self.chunk_root(digest))
                    .invoke_async(&mut conn)
                    .await
                    .map_err(redis_err)?;
                removed += gone;
                kept += stays;
            }
            if old.len() < SWEEP_STEP {
                return Ok(removed);
            }
        }
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        delete_all(&mut conn, &self.root).await
    }

    fn backend_name(&self) -> &'static str {
        "Redis"
    }

    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        let Ok(mut conn) = self.pool.conn().await else {
            return Vec::new();
        };
        let counters: Result<(Option<i64>, Option<i64>), _> = redis::cmd("MGET")
            .arg(&self.count_key)
            .arg(&self.bytes_key)
            .query_async(&mut conn)
            .await;
        match counters {
            Ok((count, bytes)) => vec![
                ("payloads", count.unwrap_or(0).max(0).to_string()),
                ("stored_bytes", bytes.unwrap_or(0).max(0).to_string()),
            ],
            Err(_) => Vec::new(),
        }
    }
}
