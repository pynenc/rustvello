use async_trait::async_trait;
use chrono::{DateTime, Utc};
use redis::AsyncCommands;

use rustvello_core::error::RustvelloError;
use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::OrchestratorStatus;
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::{
    deserialize_status_record, prefixed_key, rate, serialize_status_record, RedisOrchestrator,
};
use crate::broker::line_script;
use crate::connection::redis_err;

#[async_trait]
impl OrchestratorStatus for RedisOrchestrator {
    fn backend_name(&self) -> &'static str {
        "Redis"
    }

    fn guarantee_profile(&self) -> Option<&'static str> {
        Some("redis")
    }

    fn runtime_publication(
        &self,
    ) -> Option<std::sync::Arc<dyn rustvello_core::publication::RuntimePublication>> {
        Some(std::sync::Arc::new(
            crate::publication::RedisPublication::new(std::sync::Arc::clone(&self.pool)),
        ))
    }

    fn rate_limits(&self) -> Option<std::sync::Arc<dyn rustvello_core::rate::RateLimitStore>> {
        Some(std::sync::Arc::new(rate::RedisRateLimits::new(
            std::sync::Arc::clone(&self.pool),
        )))
    }

    async fn register_invocation(&self, call: &CallDTO) -> RustvelloResult<InvocationId> {
        let inv_id = InvocationId::new();
        let record = InvocationStatusRecord {
            status: InvocationStatus::Registered,
            timestamp: Utc::now(),
            runner_id: None,
        };
        let mut conn = self.pool.conn().await?;

        let task_key = prefixed_key(&self.task_inv_prefix, &call.task_id.to_string());
        let call_key = prefixed_key(&self.call_inv_prefix, &call.call_id.to_string());
        redis::pipe()
            .atomic()
            .set(self.status_key(&inv_id), serialize_status_record(&record)?)
            .sadd(&task_key, inv_id.as_str())
            .sadd(&call_key, inv_id.as_str())
            .sadd(
                prefixed_key(&self.inv_idx_prefix, inv_id.as_str()),
                &[&task_key, &call_key],
            )
            .query_async::<()>(&mut conn)
            .await
            .map_err(redis_err)?;

        Ok(inv_id)
    }

    async fn get_invocation_status(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let mut conn = self.pool.conn().await?;
        let val: Option<String> = conn
            .get(self.status_key(invocation_id))
            .await
            .map_err(redis_err)?;
        match val {
            Some(s) => deserialize_status_record(&s),
            None => Err(RustvelloError::InvocationNotFound {
                invocation_id: invocation_id.clone(),
            }),
        }
    }

    async fn set_invocation_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        use rustvello_proto::status::status_record_transition;

        let status_key = self.status_key(invocation_id);

        // Lua CAS script: atomically compare-and-set the status record.
        // KEYS[1] = status key
        // ARGV[1] = expected current status name (e.g. "Pending")
        // ARGV[2] = new JSON record to write
        // Returns: 1 = success, 0 = key not found, -1 = status conflict
        let cas_script = redis::Script::new(
            r#"
            local current = redis.call('GET', KEYS[1])
            if current == false then
                return 0
            end
            local current_status = string.match(current, '^{"status":"([^"]*)"')
            -- The record stores `ConcurrencyControlled`, ARGV[1] is the
            -- display name `CONCURRENCY_CONTROLLED`: compare without case
            -- and underscores, or a two-word status never matches.
            local function norm(s) return (string.gsub(string.upper(s or ''), '_', '')) end
            if norm(current_status) ~= norm(ARGV[1]) then
                return -1
            end
            redis.call('SET', KEYS[1], ARGV[2])
            return 1
            "#,
        );

        // CAS retry loop: read → validate in Rust → atomic write in Lua
        loop {
            let current_record = self.get_invocation_status(invocation_id).await?;
            let expected_status = current_record.status.to_string();

            let new_record = status_record_transition(Some(&current_record), status, runner_id)
                .map_err(|e| {
                    rustvello_core::error::status_machine_error_to_rustvello(
                        e,
                        invocation_id,
                        current_record.status,
                    )
                })?;

            let new_record_json = serialize_status_record(&new_record)?;

            let mut conn = self.pool.conn().await?;
            let result: i32 = cas_script
                .key(&status_key)
                .arg(&expected_status)
                .arg(&new_record_json)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;

            match result {
                1 => return Ok(new_record),
                0 => {
                    return Err(RustvelloError::InvocationNotFound {
                        invocation_id: invocation_id.clone(),
                    })
                }
                _ => continue, // CAS conflict — retry
            }
        }
    }

    async fn register_invocation_with_id(
        &self,
        invocation_id: &InvocationId,
        call: &CallDTO,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let record = InvocationStatusRecord {
            status: InvocationStatus::Registered,
            timestamp: Utc::now(),
            runner_id: runner_id.cloned(),
        };
        let mut conn = self.pool.conn().await?;
        // Only set if not already present (NX = set if not exists)
        // SET ... NX returns OK (Some) when set, nil (None) when key exists.
        // Parse as Option<String> to propagate real connection errors.
        let result: Option<String> = redis::cmd("SET")
            .arg(self.status_key(invocation_id))
            .arg(serialize_status_record(&record)?)
            .arg("NX")
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        let was_set = result.is_some();
        if was_set {
            // Index by task and call, and remember both sets for removal
            let task_key = prefixed_key(&self.task_inv_prefix, &call.task_id.to_string());
            let call_key = prefixed_key(&self.call_inv_prefix, &call.call_id.to_string());
            redis::pipe()
                .atomic()
                .sadd(&task_key, invocation_id.as_str())
                .sadd(&call_key, invocation_id.as_str())
                .sadd(
                    prefixed_key(&self.inv_idx_prefix, invocation_id.as_str()),
                    &[&task_key, &call_key],
                )
                .query_async::<()>(&mut conn)
                .await
                .map_err(redis_err)?;
        }
        Ok(record)
    }

    async fn increment_invocation_retries(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<u32> {
        let key = prefixed_key(&self.retries_prefix, invocation_id.as_str());
        let mut conn = self.pool.conn().await?;
        let count: i64 = conn.incr(&key, 1i64).await.map_err(redis_err)?;
        Ok(u32::try_from(count).unwrap_or(0))
    }

    async fn get_invocation_retries(&self, invocation_id: &InvocationId) -> RustvelloResult<u32> {
        let key = prefixed_key(&self.retries_prefix, invocation_id.as_str());
        let mut conn = self.pool.conn().await?;
        let val: Option<i64> = conn.get(&key).await.map_err(redis_err)?;
        Ok(u32::try_from(val.unwrap_or(0)).unwrap_or(0))
    }

    async fn remove_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        // PURGE RECORDS (control, Redis): every per-invocation key or set
        // member below, removed in one script; the schedule entry is last.
        let script = line_script(
            r#"
            local p, id = ARGV[1], ARGV[2]
            -- Out of the line of its rate limit, which goes on.
            if read_run(p, id) and forget_entry(p, id) then add_count(p, -1) end
            local idx = p .. 'orch:inv_idx:' .. id
            for _, key in ipairs(redis.call('SMEMBERS', idx)) do redis.call('SREM', key, id) end
            local cc_rev = p .. 'orch:cc_rev:' .. id
            for _, key in ipairs(redis.call('SMEMBERS', cc_rev)) do redis.call('SREM', key, id) end
            redis.call('DEL', idx, cc_rev,
                p .. 'orch:status:' .. id,
                p .. 'orch:retries:' .. id,
                p .. 'orch:waiters:' .. id,
                p .. 'publication:submission:' .. id)
            redis.call('ZREM', p .. 'orch:auto_purge', id)
            return 1
            "#,
        );
        let mut conn = self.pool.conn().await?;
        rustvello_core::orchestrator::OrchestratorConcurrency::remove_parked_invocation(
            self,
            invocation_id,
        )
        .await?;
        script
            .arg(self.pool.prefix())
            .arg(invocation_id.as_str())
            .invoke_async::<i64>(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(())
    }

    async fn purge(&self) -> RustvelloResult<()> {
        // First, so that no run of a line stays queued.
        rate::empty_lines(&self.pool, None).await?;
        let mut conn = self.pool.conn().await?;
        let patterns = [
            format!("{}*", self.status_prefix),
            format!("{}*", self.task_inv_prefix),
            format!("{}*", self.call_inv_prefix),
            format!("{}*", self.waiters_prefix),
            format!("{}orch:waiting_for:*", self.pool.prefix()),
            format!("{}orch:waited_for", self.pool.prefix()),
            format!("{}*", self.cc_prefix),
            format!("{}*", self.cc_rev_prefix),
            format!("{}*", self.heartbeat_prefix),
            format!("{}*", self.retries_prefix),
            self.auto_purge_key.clone(),
            format!("{}*", self.inv_idx_prefix),
            format!("{}orch:parked*", self.pool.prefix()),
            format!("{}rate:*", self.pool.prefix()),
        ];
        for pattern in &patterns {
            let keys = crate::connection::scan_keys(&mut conn, pattern).await?;
            if !keys.is_empty() {
                redis::cmd("DEL")
                    .arg(&keys)
                    .query_async::<()>(&mut conn)
                    .await
                    .map_err(redis_err)?;
            }
        }
        Ok(())
    }

    async fn schedule_auto_purge(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        conn.zadd::<_, _, _, ()>(
            &self.auto_purge_key,
            invocation_id.as_str(),
            Utc::now().timestamp_millis(),
        )
        .await
        .map_err(redis_err)
    }

    async fn due_for_purge(
        &self,
        older_than: DateTime<Utc>,
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let mut conn = self.pool.conn().await?;
        let ids: Vec<String> = redis::cmd("ZRANGEBYSCORE")
            .arg(&self.auto_purge_key)
            .arg("-inf")
            .arg(older_than.timestamp_millis())
            .arg("LIMIT")
            .arg(0)
            .arg(limit)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(ids.into_iter().map(InvocationId::from_string).collect())
    }
}
