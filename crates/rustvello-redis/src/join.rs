//! Stored joins on Redis.
//!
//! Keys (under the app prefix):
//! - `state:join:{id}`: the join as created (JSON, never changed);
//! - `state:join_fin:{id}`: set of finished members;
//! - `state:join_state:{id}`: hash with `state`, `claimed_at` (ms),
//!   `failed_member`, `index` (the index keys, JSON), and one field
//!   `cancelled:{step}` per cancelled step;
//! - `state:join_member:{key}`: list of the joins with this index key;
//! - `state:joins_open`: sorted set of open joins by creation time (ms).
//!
//! Creation, cancelling a step, claim, finish and the removal of finished joins are Lua
//! scripts, so each is atomic.

use std::collections::HashMap;

use async_trait::async_trait;
use redis::AsyncCommands;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::join::StateBackendJoin;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::{JoinId, JoinRecord, JoinState};

use crate::connection::{redis_err, scan_keys};
use crate::state_backend::RedisStateBackend;

const CREATE_SCRIPT: &str = r"
if redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('HSET', KEYS[2], 'state', 'waiting')
redis.call('HSET', KEYS[2], 'index', ARGV[4])
redis.call('ZADD', KEYS[3], ARGV[3], ARGV[2])
for i = 4, #KEYS do
    redis.call('RPUSH', KEYS[i], ARGV[2])
end
return 1
";

const CLAIM_SCRIPT: &str = r"
local state = redis.call('HGET', KEYS[1], 'state')
if state == 'claimed' then
    local at = tonumber(redis.call('HGET', KEYS[1], 'claimed_at') or '0')
    if tonumber(ARGV[1]) - at < tonumber(ARGV[2]) then
        return 0
    end
elseif state ~= 'waiting' then
    return 0
end
redis.call('HSET', KEYS[1], 'state', 'claimed')
redis.call('HSET', KEYS[1], 'claimed_at', ARGV[1])
return 1
";

const CANCEL_STEP_SCRIPT: &str = r"
if redis.call('HGET', KEYS[1], 'state') ~= 'waiting' then
    return 0
end
redis.call('HSET', KEYS[1], ARGV[1], '1')
return 1
";

/// Prefix of the fields that name the cancelled steps.
const CANCELLED_FIELD: &str = "cancelled:";

const FINISH_SCRIPT: &str = r"
local state = redis.call('HGET', KEYS[1], 'state')
if state ~= 'waiting' and state ~= 'claimed' then
    return 0
end
redis.call('HSET', KEYS[1], 'state', ARGV[1])
if ARGV[3] ~= '' then
    redis.call('HSET', KEYS[1], 'failed_member', ARGV[3])
end
redis.call('ZREM', KEYS[2], ARGV[2])
return 1
";

/// Remove the finished joins of one member with every member-index entry.
/// ARGV: prefix, member. Returns how many joins were removed.
const REMOVE_FINISHED_SCRIPT: &str = r"
local p, member = ARGV[1], ARGV[2]
local index = p .. 'state:join_member:' .. member
local seen, removed = {}, 0
for _, id in ipairs(redis.call('LRANGE', index, 0, -1)) do
    if not seen[id] then
        seen[id] = true
        local state = redis.call('HGET', p .. 'state:join_state:' .. id, 'state')
        if state == 'completed' or state == 'failed' then
            local keys = redis.call('HGET', p .. 'state:join_state:' .. id, 'index')
            if keys then
                for _, key in ipairs(cjson.decode(keys)) do
                    redis.call('LREM', p .. 'state:join_member:' .. key, 0, id)
                end
            end
            redis.call('LREM', index, 0, id)
            redis.call('DEL', p .. 'state:join:' .. id, p .. 'state:join_fin:' .. id,
                p .. 'state:join_state:' .. id)
            redis.call('ZREM', p .. 'state:joins_open', id)
            removed = removed + 1
        end
    end
end
return removed
";

fn serialization(e: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Serialization {
        message: e.to_string(),
    }
}

impl RedisStateBackend {
    fn join_key(&self, kind: &str, id: &str) -> String {
        format!("{}state:{kind}:{id}", self.pool.prefix())
    }

    fn joins_open_key(&self) -> String {
        format!("{}state:joins_open", self.pool.prefix())
    }

    /// Delete every join key (part of `purge`).
    pub(crate) async fn purge_joins(&self) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        let pattern = format!("{}state:join*", self.pool.prefix());
        let keys = scan_keys(&mut conn, &pattern).await?;
        if !keys.is_empty() {
            conn.del::<_, ()>(keys).await.map_err(redis_err)?;
        }
        Ok(())
    }

    async fn load_join(&self, join_id: &JoinId) -> RustvelloResult<Option<JoinRecord>> {
        let mut conn = self.pool.conn().await?;
        let id = join_id.as_str();
        let definition: Option<String> = conn
            .get(self.join_key("join", id))
            .await
            .map_err(redis_err)?;
        let Some(definition) = definition else {
            return Ok(None);
        };
        let mut join: JoinRecord = serde_json::from_str(&definition).map_err(serialization)?;
        let finished: Vec<String> = conn
            .smembers(self.join_key("join_fin", id))
            .await
            .map_err(redis_err)?;
        join.set_finished(finished.into_iter().map(InvocationId::from_string));
        let progress: HashMap<String, String> = conn
            .hgetall(self.join_key("join_state", id))
            .await
            .map_err(redis_err)?;
        if let Some(state) = progress.get("state") {
            join.state = state.parse().map_err(RustvelloError::state_backend)?;
        }
        join.claimed_at = progress
            .get("claimed_at")
            .and_then(|ms| ms.parse::<i64>().ok())
            .and_then(chrono::DateTime::from_timestamp_millis);
        for step in progress
            .keys()
            .filter_map(|f| f.strip_prefix(CANCELLED_FIELD))
        {
            let step = InvocationId::from_string(step.to_owned());
            if !join.cancelled_steps.contains(&step) {
                join.cancelled_steps.push(step);
            }
        }
        join.failed_member = progress
            .get("failed_member")
            .map(|id| InvocationId::from_string(id.clone()));
        Ok(Some(join))
    }
}

#[async_trait]
impl StateBackendJoin for RedisStateBackend {
    async fn create_join(&self, join: &JoinRecord) -> RustvelloResult<bool> {
        let id = join.join_id.as_str();
        let mut definition = join.clone();
        definition.finished.clear();
        definition.state = JoinState::Waiting;
        definition.claimed_at = None;
        definition.failed_member = None;
        let json = serde_json::to_string(&definition).map_err(serialization)?;
        let script = redis::Script::new(CREATE_SCRIPT);
        let mut invocation = script.prepare_invoke();
        invocation
            .key(self.join_key("join", id))
            .key(self.join_key("join_state", id))
            .key(self.joins_open_key());
        let index = join.index_keys();
        for key in &index {
            invocation.key(self.join_key("join_member", key.as_str()));
        }
        invocation
            .arg(json)
            .arg(id)
            .arg(join.created_at.timestamp_millis())
            .arg(serde_json::to_string(&index).map_err(serialization)?);
        let mut conn = self.pool.conn().await?;
        let created: i32 = invocation
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(created == 1)
    }

    async fn get_join(&self, join_id: &JoinId) -> RustvelloResult<Option<JoinRecord>> {
        self.load_join(join_id).await
    }

    async fn get_member_joins(&self, member: &InvocationId) -> RustvelloResult<Vec<JoinId>> {
        let mut conn = self.pool.conn().await?;
        let ids: Vec<String> = conn
            .lrange(self.join_key("join_member", member.as_str()), 0, -1)
            .await
            .map_err(redis_err)?;
        let mut joins: Vec<JoinId> = Vec::with_capacity(ids.len());
        for id in ids {
            let id = JoinId::from_string(id);
            if !joins.contains(&id) {
                joins.push(id);
            }
        }
        Ok(joins)
    }

    async fn cancel_join_step(
        &self,
        join_id: &JoinId,
        step: &InvocationId,
    ) -> RustvelloResult<bool> {
        let mut conn = self.pool.conn().await?;
        let cancelled: i32 = redis::Script::new(CANCEL_STEP_SCRIPT)
            .key(self.join_key("join_state", join_id.as_str()))
            .arg(format!("{CANCELLED_FIELD}{step}"))
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(cancelled == 1)
    }

    async fn record_join_member_final(
        &self,
        join_id: &JoinId,
        member: &InvocationId,
    ) -> RustvelloResult<Option<JoinRecord>> {
        let Some(join) = self.load_join(join_id).await? else {
            return Ok(None);
        };
        if join.members.contains(member) && !join.finished.contains(member) {
            let mut conn = self.pool.conn().await?;
            conn.sadd::<_, _, ()>(self.join_key("join_fin", join_id.as_str()), member.as_str())
                .await
                .map_err(redis_err)?;
            return self.load_join(join_id).await;
        }
        Ok(Some(join))
    }

    async fn claim_join(
        &self,
        join_id: &JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<Option<JoinRecord>> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let stale_ms = stale_after_seconds.saturating_mul(1000).to_string();
        let mut conn = self.pool.conn().await?;
        let claimed: i32 = redis::Script::new(CLAIM_SCRIPT)
            .key(self.join_key("join_state", join_id.as_str()))
            .arg(now_ms)
            .arg(stale_ms)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        if claimed != 1 {
            return Ok(None);
        }
        self.load_join(join_id).await
    }

    async fn finish_join(
        &self,
        join_id: &JoinId,
        state: JoinState,
        failed_member: Option<&InvocationId>,
    ) -> RustvelloResult<()> {
        if state.is_open() {
            return Ok(());
        }
        let mut conn = self.pool.conn().await?;
        let _: i32 = redis::Script::new(FINISH_SCRIPT)
            .key(self.join_key("join_state", join_id.as_str()))
            .key(self.joins_open_key())
            .arg(state.as_str())
            .arg(join_id.as_str())
            .arg(failed_member.map_or("", InvocationId::as_str))
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(())
    }

    async fn get_open_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut conn = self.pool.conn().await?;
        let stop = isize::try_from(limit).unwrap_or(isize::MAX) - 1;
        let ids: Vec<String> = conn
            .zrange(self.joins_open_key(), 0, stop)
            .await
            .map_err(redis_err)?;
        Ok(ids.into_iter().map(JoinId::from_string).collect())
    }

    async fn remove_finished_joins_of(&self, member: &InvocationId) -> RustvelloResult<usize> {
        let mut conn = self.pool.conn().await?;
        let removed: i64 = redis::Script::new(REMOVE_FINISHED_SCRIPT)
            .arg(self.pool.prefix())
            .arg(member.as_str())
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(usize::try_from(removed).unwrap_or(0))
    }
}
