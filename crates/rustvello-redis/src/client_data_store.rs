use std::sync::Arc;

use async_trait::async_trait;
use redis::AsyncCommands;

use rustvello_core::client_data_store::ClientDataStore;
use rustvello_core::error::RustvelloResult;

use crate::connection::{redis_err, scan_keys, RedisPool};

/// Redis-backed client data store.
///
/// Uses simple GET/SET with content-hash keys for deduplication.
#[non_exhaustive]
pub struct RedisClientDataStore {
    pool: Arc<RedisPool>,
    key_prefix: String,
    /// Sorted set: key → when it was last stored (ms).
    stored_key: String,
}

impl RedisClientDataStore {
    pub fn new(pool: Arc<RedisPool>) -> Self {
        let p = pool.prefix();
        Self {
            key_prefix: format!("{p}cds:"),
            stored_key: format!("{p}cds_stored"),
            pool,
        }
    }
}

#[async_trait]
impl ClientDataStore for RedisClientDataStore {
    fn backend_name(&self) -> &'static str {
        "Redis"
    }

    async fn store(&self, key: &str, value: &str) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        let rkey = format!("{}{}", self.key_prefix, key);
        redis::pipe()
            .atomic()
            .set(&rkey, value)
            .zadd(&self.stored_key, key, chrono::Utc::now().timestamp_millis())
            .query_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn remove_unused(
        &self,
        keys: &[String],
        stored_before: chrono::DateTime<chrono::Utc>,
    ) -> RustvelloResult<usize> {
        let script = redis::Script::new(
            r#"
            local removed = 0
            for i = 3, #ARGV do
                local score = redis.call('ZSCORE', ARGV[2], ARGV[i])
                if score and tonumber(score) < tonumber(ARGV[1]) then
                    redis.call('DEL', KEYS[1] .. ARGV[i])
                    redis.call('ZREM', ARGV[2], ARGV[i])
                    removed = removed + 1
                end
            end
            return removed
            "#,
        );
        let mut conn = self.pool.conn().await?;
        let mut invocation = script.prepare_invoke();
        invocation
            .key(&self.key_prefix)
            .arg(stored_before.timestamp_millis())
            .arg(&self.stored_key);
        for key in keys {
            invocation.arg(key);
        }
        let removed: i64 = invocation
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(usize::try_from(removed).unwrap_or(0))
    }

    async fn retrieve(&self, key: &str) -> RustvelloResult<String> {
        let mut conn = self.pool.conn().await?;
        let rkey = format!("{}{}", self.key_prefix, key);
        let val: Option<String> = conn.get(&rkey).await.map_err(redis_err)?;
        val.ok_or_else(|| {
            rustvello_core::error::RustvelloError::state_backend(format!(
                "CDS key not found: {}",
                key
            ))
        })
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        let keys = scan_keys(&mut conn, &format!("{}*", self.key_prefix)).await?;
        if !keys.is_empty() {
            conn.del::<_, ()>(keys).await.map_err(redis_err)?;
        }
        conn.del::<_, ()>(&self.stored_key)
            .await
            .map_err(redis_err)?;
        Ok(())
    }
}
