use std::sync::LazyLock;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use redis::AsyncCommands;

use rustvello_core::error::RustvelloError;
use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorQuery, OrchestratorStatus};
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::concurrency::PLACES_LUA;
use super::{
    deserialize_status_record, prefixed_key, rate, serialize_status_record, RedisOrchestrator,
};
use crate::broker::{line_script, list_script};
use crate::connection::{delete_all, redis_err};

/// ARGV: prefix, run, status record, its time (µs), task and call. A run that is there
/// already stays as it is.
const REGISTER_LUA: &str = r#"
local p, id = ARGV[1], ARGV[2]
if redis.call('EXISTS', p .. 'orch:status:' .. id) == 1 then return end
add_run(p, id, ARGV[5], ARGV[6], ARGV[4])
set_status(p, id, ARGV[3], ARGV[4])
"#;

/// ARGV: prefix, run, the status record as it was read, the new one, its time (µs).
/// Returns 1, 0 for an unknown run, or -1 when the record changed.
///
/// The whole record is compared: another run of the same status may belong to the worker
/// that replaced this one.
const SET_LUA: &str = r#"
local p, id = ARGV[1], ARGV[2]
local current = redis.call('GET', p .. 'orch:status:' .. id)
if not current then return 0 end
if current ~= ARGV[3] then return -1 end
set_status(p, id, ARGV[4], ARGV[5])
return 1
"#;

/// PURGE RECORDS (control, Redis): every key of a run and every line about it, removed
/// in one script; the schedule entry is last. ARGV: prefix and run.
const REMOVE_LUA: &str = r#"
local p, id = ARGV[1], ARGV[2]
-- Out of the line of its rate limit, which goes on.
if read_run(p, id) and forget_entry(p, id) then add_count(p, -1) end
remove_run(p, id)
unmark_waited(p, id)
release_place(p, id)
redis.call('DEL', p .. 'orch:retries:' .. id,
    p .. 'orch:waiters:' .. id,
    p .. 'orch:waiting_for:' .. id,
    p .. 'publication:submission:' .. id)
redis.call('ZREM', p .. 'orch:auto_purge', id)
"#;

/// Pauses between two looks at the runs somebody waits for: they grow, so that a short
/// run is seen at once and a long one costs little.
const FIRST_PAUSE: Duration = Duration::from_millis(25);
const LONGEST_PAUSE: Duration = Duration::from_millis(250);

impl RedisOrchestrator {
    async fn register(
        &self,
        id: &InvocationId,
        call: &CallDTO,
        runner_id: Option<RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| list_script(REGISTER_LUA));
        let record = InvocationStatusRecord {
            status: InvocationStatus::Registered,
            timestamp: Utc::now(),
            runner_id,
        };
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(id.as_str())
            .arg(serialize_status_record(&record)?)
            .arg(record.timestamp.timestamp_micros())
            .arg(call.task_id.to_string())
            .arg(call.call_id.to_string())
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(record)
    }

    /// Returns when one of `ids` has ended or is unknown.
    async fn first_end(&self, ids: &[InvocationId]) -> RustvelloResult<()> {
        let mut pause = FIRST_PAUSE;
        loop {
            let statuses = self.get_invocation_statuses(ids).await?;
            let has_ended = statuses.iter().any(|(_, status)| status.is_terminal());
            if has_ended || statuses.len() < ids.len() {
                return Ok(());
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(LONGEST_PAUSE);
        }
    }
}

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
        self.register(&inv_id, call, None).await?;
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

        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| list_script(SET_LUA));
        let status_key = self.status_key(invocation_id);

        // CAS retry loop: read → validate in Rust → atomic write in Lua
        loop {
            let mut conn = self.pool.conn().await?;
            let current: Option<String> = conn.get(&status_key).await.map_err(redis_err)?;
            let current = current.ok_or_else(|| RustvelloError::InvocationNotFound {
                invocation_id: invocation_id.clone(),
            })?;
            let current_record = deserialize_status_record(&current)?;

            let new_record = status_record_transition(Some(&current_record), status, runner_id)
                .map_err(|e| {
                    rustvello_core::error::status_machine_error_to_rustvello(
                        e,
                        invocation_id,
                        current_record.status,
                    )
                })?;

            let new_record_json = serialize_status_record(&new_record)?;

            let result: i32 = SCRIPT
                .arg(self.pool.prefix())
                .arg(invocation_id.as_str())
                .arg(&current)
                .arg(&new_record_json)
                .arg(new_record.timestamp.timestamp_micros())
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
        self.register(invocation_id, call, runner_id.cloned()).await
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
        static SCRIPT: LazyLock<redis::Script> =
            LazyLock::new(|| line_script(&[PLACES_LUA, REMOVE_LUA].concat()));
        rustvello_core::orchestrator::OrchestratorConcurrency::remove_parked_invocation(
            self,
            invocation_id,
        )
        .await?;
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(invocation_id.as_str())
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn wait_for_end(&self, ids: &[InvocationId], at_most: Duration) -> RustvelloResult<()> {
        // Its time is over: nobody ended.
        tokio::time::timeout(at_most, self.first_end(ids))
            .await
            .unwrap_or(Ok(()))
    }

    async fn purge(&self) -> RustvelloResult<()> {
        // First, so that no run of a line stays queued.
        rate::empty_lines(&self.pool, None).await?;
        let mut conn = self.pool.conn().await?;
        for part in ["orch:", "rate:"] {
            delete_all(&mut conn, &format!("{}{part}", self.pool.prefix())).await?;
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
