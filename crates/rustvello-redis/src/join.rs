//! Stored joins on Redis.
//!
//! Keys (under the app prefix):
//! - `state:join:{id}`: the join as created (JSON, never changed);
//! - `state:join_left:{id}`: sorted set of the members that have not ended. It is gone
//!   when all have;
//! - `state:join_state:{id}`: hash with `state`, `claimed_at` (ms),
//!   `failed_member`, `index` (the index keys, JSON), and one field
//!   `cancelled:{step}` per cancelled step;
//! - `state:join_member:{key}`: sorted set of the joins with this index key;
//! - `state:joins_open`: sorted set of the open joins;
//! - `state:joins_ready`: those of them that may be completed: all members have ended, or
//!   somebody claimed it.
//!
//! The last three are by creation time (µs). Everything that changes a join is a Lua
//! script, so each change is atomic. A run that ends takes itself out of `join_left` in
//! the script that writes its status (`set_status` in [`crate::lists`]), so a sweep
//! reads `joins_ready` and no other join.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use async_trait::async_trait;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::join::{JoinProgress, StateBackendJoin};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::{JoinId, JoinRecord, JoinState};

use crate::broker::{broker_script, list_script};
use crate::connection::redis_err;
use crate::lists::{decode, encode};
use crate::state_backend::RedisStateBackend;

/// ARGV: prefix, join, its definition (JSON), creation time (µs), index keys (JSON).
const CREATE_LUA: &str = r#"
local p, id, at = ARGV[1], ARGV[2], ARGV[4]
local definition, left = p .. 'state:join:' .. id, p .. 'state:join_left:' .. id
if redis.call('EXISTS', definition) == 1 then return 0 end
redis.call('SET', definition, ARGV[3])
redis.call('HSET', p .. 'state:join_state:' .. id, 'state', 'waiting', 'index', ARGV[5])
redis.call('ZADD', p .. 'state:joins_open', at, id)
for _, key in ipairs(cjson.decode(ARGV[5])) do
    redis.call('ZADD', p .. 'state:join_member:' .. key, at, id)
end
for _, member in ipairs(cjson.decode(ARGV[3]).members) do
    local record = redis.call('GET', p .. 'orch:status:' .. member)
    if not (record and HAS_ENDED[status_in(record)]) then
        redis.call('ZADD', left, 0, member)
    end
end
if redis.call('EXISTS', left) == 0 then redis.call('ZADD', p .. 'state:joins_ready', at, id) end
return 1
"#;

/// ARGV: prefix, join, member. Returns whether the join is open and whether it misses
/// nobody now, or nothing for an unknown join.
const REPORT_LUA: &str = r#"
local p, id = ARGV[1], ARGV[2]
local state = redis.call('HGET', p .. 'state:join_state:' .. id, 'state')
if not state then return false end
end_member(p, id, ARGV[3])
local open = state == 'waiting' or state == 'claimed'
return {open and 1 or 0, 1 - redis.call('EXISTS', p .. 'state:join_left:' .. id)}
"#;

/// ARGV: prefix, join, after how long (ms) a claim counts as left behind.
const CLAIM_LUA: &str = r#"
local p, id, now = ARGV[1], ARGV[2], server_now_ms()
local key = p .. 'state:join_state:' .. id
local state = redis.call('HGET', key, 'state')
if state == 'claimed' then
    local at = tonumber(redis.call('HGET', key, 'claimed_at') or '0')
    if now - at < tonumber(ARGV[3]) then return 0 end
elseif state ~= 'waiting' then
    return 0
end
redis.call('HSET', key, 'state', 'claimed', 'claimed_at', now)
-- If the claimer dies, a sweep finds the join there.
local created = redis.call('ZSCORE', p .. 'state:joins_open', id)
if created then redis.call('ZADD', p .. 'state:joins_ready', created, id) end
return 1
"#;

/// ARGV: prefix, join, the field of the step.
const CANCEL_STEP_LUA: &str = r#"
local key = ARGV[1] .. 'state:join_state:' .. ARGV[2]
if redis.call('HGET', key, 'state') ~= 'waiting' then return 0 end
redis.call('HSET', key, ARGV[3], '1')
return 1
"#;

/// Prefix of the fields that name the cancelled steps.
const CANCELLED_FIELD: &str = "cancelled:";

/// ARGV: prefix, join, its final state, the failed member or empty.
const FINISH_LUA: &str = r#"
local p, id = ARGV[1], ARGV[2]
local key = p .. 'state:join_state:' .. id
local state = redis.call('HGET', key, 'state')
if state ~= 'waiting' and state ~= 'claimed' then return end
redis.call('HSET', key, 'state', ARGV[3])
if ARGV[4] ~= '' then redis.call('HSET', key, 'failed_member', ARGV[4]) end
redis.call('ZREM', p .. 'state:joins_open', id)
redis.call('ZREM', p .. 'state:joins_ready', id)
"#;

/// Remove the finished joins of one member with every member-index entry.
/// ARGV: prefix, member. Returns how many joins were removed.
const REMOVE_FINISHED_LUA: &str = r#"
local p, index, removed = ARGV[1], ARGV[1] .. 'state:join_member:' .. ARGV[2], 0
-- short: the joins that one run is a member of.
for _, id in ipairs(redis.call('ZRANGE', index, 0, -1)) do
    local found = redis.call('HMGET', p .. 'state:join_state:' .. id, 'state', 'index')
    if found[1] == 'completed' or found[1] == 'failed' then
        for _, key in ipairs(cjson.decode(found[2])) do
            redis.call('ZREM', p .. 'state:join_member:' .. key, id)
        end
        redis.call('DEL', p .. 'state:join:' .. id, p .. 'state:join_left:' .. id,
            p .. 'state:join_state:' .. id)
        removed = removed + 1
    end
end
return removed
"#;

impl RedisStateBackend {
    /// The first of the open joins in one of the lists by time.
    async fn first_joins(&self, list: &str, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut conn = self.pool.conn().await?;
        let ids: Vec<String> = redis::cmd("ZRANGE")
            .arg(self.key(list))
            .arg(0)
            .arg(limit - 1)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(ids.into_iter().map(JoinId::from_string).collect())
    }
}

#[async_trait]
impl StateBackendJoin for RedisStateBackend {
    async fn create_join(&self, join: &JoinRecord) -> RustvelloResult<bool> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| list_script(CREATE_LUA));
        let mut definition = join.clone();
        definition.finished.clear();
        definition.state = JoinState::Waiting;
        definition.claimed_at = None;
        definition.failed_member = None;
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(join.join_id.as_str())
            .arg(encode(&definition, "join")?)
            .arg(join.created_at.timestamp_micros())
            .arg(encode(&join.index_keys(), "index of a join")?)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn get_join(&self, join_id: &JoinId) -> RustvelloResult<Option<JoinRecord>> {
        let id = join_id.as_str();
        let mut conn = self.pool.conn().await?;
        let (definition, left, progress): (
            Option<String>,
            HashSet<String>,
            HashMap<String, String>,
        ) = redis::pipe()
            .atomic()
            .get(self.key(&format!("join:{id}")))
            // short: no longer than the join itself, which is read whole.
            .zrange(self.key(&format!("join_left:{id}")), 0, -1)
            // short: as above, with the cancelled steps.
            .hgetall(self.key(&format!("join_state:{id}")))
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        let Some(definition) = definition else {
            return Ok(None);
        };
        let mut join: JoinRecord = decode(&definition)?;
        let finished: Vec<InvocationId> = join
            .members
            .iter()
            .filter(|member| !left.contains(member.as_str()))
            .cloned()
            .collect();
        join.set_finished(finished);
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

    async fn get_member_joins(&self, member: &InvocationId) -> RustvelloResult<Vec<JoinId>> {
        self.first_member_joins(member, usize::MAX).await
    }

    async fn first_member_joins(
        &self,
        member: &InvocationId,
        limit: usize,
    ) -> RustvelloResult<Vec<JoinId>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let last = i64::try_from(limit).map_or(-1, |limit| limit - 1);
        let mut conn = self.pool.conn().await?;
        let ids: Vec<String> = redis::cmd("ZRANGE")
            .arg(self.key(&format!("join_member:{member}")))
            .arg(0)
            // short: the joins that one run is a member of.
            .arg(last)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(ids.into_iter().map(JoinId::from_string).collect())
    }

    async fn cancel_join_step(
        &self,
        join_id: &JoinId,
        step: &InvocationId,
    ) -> RustvelloResult<bool> {
        static SCRIPT: LazyLock<redis::Script> =
            LazyLock::new(|| redis::Script::new(CANCEL_STEP_LUA));
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(join_id.as_str())
            .arg(format!("{CANCELLED_FIELD}{step}"))
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn record_join_member_final(
        &self,
        join_id: &JoinId,
        member: &InvocationId,
    ) -> RustvelloResult<Option<JoinProgress>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| list_script(REPORT_LUA));
        let mut conn = self.pool.conn().await?;
        let progress: Option<(bool, bool)> = SCRIPT
            .arg(self.pool.prefix())
            .arg(join_id.as_str())
            .arg(member.as_str())
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(progress.map(|(open, all_finished)| JoinProgress { open, all_finished }))
    }

    async fn claim_join(
        &self,
        join_id: &JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<Option<JoinRecord>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| broker_script(CLAIM_LUA));
        let mut conn = self.pool.conn().await?;
        let claimed: bool = SCRIPT
            .arg(self.pool.prefix())
            .arg(join_id.as_str())
            .arg(stale_after_seconds.saturating_mul(1000))
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        if !claimed {
            return Ok(None);
        }
        self.get_join(join_id).await
    }

    async fn finish_join(
        &self,
        join_id: &JoinId,
        state: JoinState,
        failed_member: Option<&InvocationId>,
    ) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| redis::Script::new(FINISH_LUA));
        if state.is_open() {
            return Ok(());
        }
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(join_id.as_str())
            .arg(state.as_str())
            .arg(failed_member.map_or("", InvocationId::as_str))
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn get_open_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        self.first_joins("joins_open", limit).await
    }

    async fn ready_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        self.first_joins("joins_ready", limit).await
    }

    async fn remove_finished_joins_of(&self, member: &InvocationId) -> RustvelloResult<usize> {
        static SCRIPT: LazyLock<redis::Script> =
            LazyLock::new(|| redis::Script::new(REMOVE_FINISHED_LUA));
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(member.as_str())
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)
    }
}
