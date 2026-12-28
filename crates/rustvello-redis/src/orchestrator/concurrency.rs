use std::sync::LazyLock;

use async_trait::async_trait;
use redis::AsyncCommands;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorConcurrency, ParkedInvocation, PLACE_GRACE};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use super::{
    cc_pair_redis_key, deserialize_status_record, parking, prefixed_key, RedisOrchestrator,
};
use crate::broker::line_script;
use crate::connection::redis_err;

/// Lua helpers for concurrency places. A place is held by an id in the set of every
/// `(name, digest)` pair of its run; `orch:cc_rev:<id>` names those sets.
pub(crate) const PLACES_LUA: &str = r#"
local function names_from(first)
    local names = {}
    for n = first, #ARGV do names[ARGV[n]] = true end
    return names
end

local function status_of(p, id)
    local record = redis.call('GET', p .. 'orch:status:' .. id)
    return record and cjson.decode(record)['status']
end

local function release_place(p, id)
    local reverse = p .. 'orch:cc_rev:' .. id
    for _, key in ipairs(redis.call('SMEMBERS', reverse)) do redis.call('SREM', key, id) end
    redis.call('DEL', reverse)
end

-- Take the place in all `keys` while fewer than `limit` other runs hold it.
local function take_place(p, id, keys, limit, ended)
    local holders = nil
    for _, key in ipairs(keys) do
        local both = {}
        for _, holder in ipairs(redis.call('SMEMBERS', key)) do
            if holders == nil or holders[holder] then both[holder] = true end
        end
        holders = both
    end
    holders = holders or {}
    -- Its own place, left by an attempt that recovery rerouted, does not count.
    holders[id] = nil
    local active = 0
    for _ in next, holders do active = active + 1 end
    if active >= limit then
        -- Nobody frees the place of a run that ended before it took one.
        for holder in next, holders do
            if ended[status_of(p, holder)] then
                release_place(p, holder)
                active = active - 1
            end
        end
    end
    if active >= limit then return false end
    for _, key in ipairs(keys) do
        redis.call('SADD', key, id)
        redis.call('SADD', p .. 'orch:cc_rev:' .. id, key)
    end
    return true
end
"#;

/// Body of [`OrchestratorConcurrency::try_acquire_concurrency_slot`]. KEYS: the sets
/// of the pairs. ARGV: 1 prefix, 2 id, 3 limit, 4 [`PLACE_GRACE`] in ms, then the
/// final statuses.
///
/// A slow worker may ask for a run that another one took and ended since. It gets
/// no place then, because nobody would free it. The answer is still yes when the
/// claim that follows is refused anyway: a no would drop or park the run.
pub(crate) const ACQUIRE_LUA: &str = r#"
local p, id = ARGV[1], ARGV[2]
local ended = names_from(5)
local status = status_of(p, id)
if ended[status] then return 1 end
if status == 'ConcurrencyControlled' then
    -- Parked. Only a woken run has a place.
    return redis.call('SISMEMBER', KEYS[1], id)
end
if status == 'Retry' and not read_run(p, id) then
    -- A claim that takes so long that the retry is due confirms its place.
    local entry = find_entry(p, id)
    if entry and entry.due and entry.due > server_now_ms() + tonumber(ARGV[4]) then return 1 end
end
if take_place(p, id, KEYS, tonumber(ARGV[3]), ended) then return 1 end
return 0
"#;

/// The final statuses as they are stored.
pub(crate) fn final_statuses() -> Vec<String> {
    ALL_STATUSES
        .iter()
        .filter(|status| status.is_terminal())
        .map(|status| format!("{status:?}"))
        .collect()
}

#[async_trait]
impl OrchestratorConcurrency for RedisOrchestrator {
    /// **Note:** This check-and-decide pattern is inherently subject to TOCTOU
    /// races in multi-process deployments. Two concurrent callers may both read
    /// the same count and both admit a new invocation, briefly exceeding the
    /// concurrency limit. Prefer `try_acquire_concurrency_slot` which is atomic.
    async fn check_running_concurrency(
        &self,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        let task_str = task_id.to_string();
        let mut conn = self.pool.conn().await?;

        // Get candidate invocation IDs via per-pair intersection
        let candidates: Vec<String> = match cc_args {
            Some(args) => {
                let pairs = args.cc_arg_pairs();
                let mut result: Option<std::collections::HashSet<String>> = None;
                for (k, v) in &pairs {
                    let key = cc_pair_redis_key(&self.cc_prefix, &task_str, k, v);
                    let members: Vec<String> = conn.smembers(&key).await.map_err(redis_err)?;
                    let set: std::collections::HashSet<String> = members.into_iter().collect();
                    result = Some(match result {
                        Some(prev) => prev.intersection(&set).cloned().collect(),
                        None => set,
                    });
                    if result
                        .as_ref()
                        .is_some_and(std::collections::HashSet::is_empty)
                    {
                        break;
                    }
                }
                result.map(|s| s.into_iter().collect()).unwrap_or_default()
            }
            None => conn
                .smembers(prefixed_key(&self.task_inv_prefix, &task_str))
                .await
                .map_err(redis_err)?,
        };

        if candidates.is_empty() {
            let limit = task_config.running_concurrency.unwrap_or(1) as usize;
            return Ok(0 < limit);
        }

        // Batch-fetch all status records with MGET
        let mut cmd = redis::cmd("MGET");
        for inv_str in &candidates {
            cmd.arg(prefixed_key(&self.status_prefix, inv_str));
        }
        let values: Vec<Option<String>> = cmd.query_async(&mut conn).await.map_err(redis_err)?;

        // Count only non-terminal (Pending/Running) invocations
        let count = values
            .iter()
            .filter(|val| {
                val.as_deref()
                    .and_then(|s| deserialize_status_record(s).ok())
                    .is_some_and(|record| {
                        matches!(
                            record.status,
                            InvocationStatus::Pending | InvocationStatus::Running
                        )
                    })
            })
            .count();

        let limit = task_config.running_concurrency.unwrap_or(1) as usize;
        Ok(count < limit)
    }

    async fn index_for_concurrency_control(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<()> {
        let Some(args) = cc_args else {
            return Ok(());
        };
        let task_str = task_id.to_string();
        let rev_key = prefixed_key(&self.cc_rev_prefix, invocation_id.as_str());
        let mut pipe = redis::pipe();
        pipe.atomic();
        for (k, v) in &args.cc_arg_pairs() {
            let redis_key = cc_pair_redis_key(&self.cc_prefix, &task_str, k, v);
            // The reverse set names the sets to remove the run from.
            pipe.sadd(&redis_key, invocation_id.as_str())
                .ignore()
                .sadd(&rev_key, &redis_key)
                .ignore();
        }
        let mut conn = self.pool.conn().await?;
        pipe.query_async::<()>(&mut conn).await.map_err(redis_err)
    }

    async fn remove_from_concurrency_index(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
            redis::Script::new(&[PLACES_LUA, "release_place(ARGV[1], ARGV[2])\nreturn 1"].concat())
        });
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(invocation_id.as_str())
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    /// One script checks the limit and takes the place, so no other run can come
    /// between: it counts the runs that hold a place in the sets of all pairs, and
    /// if there is room it adds this one to them and to its reverse set.
    async fn try_acquire_concurrency_slot(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        static SCRIPT: LazyLock<redis::Script> =
            LazyLock::new(|| line_script(&[PLACES_LUA, ACQUIRE_LUA].concat()));
        if task_config.concurrency_control
            == rustvello_proto::status::ConcurrencyControlType::Unlimited
        {
            self.index_for_concurrency_control(invocation_id, task_id, cc_args)
                .await?;
            return Ok(true);
        }

        let Some(args) = cc_args else {
            return self
                .check_running_concurrency(task_id, task_config, cc_args)
                .await;
        };

        let task_str = task_id.to_string();
        let mut invocation = SCRIPT.prepare_invoke();
        for (k, v) in &args.cc_arg_pairs() {
            invocation.key(cc_pair_redis_key(&self.cc_prefix, &task_str, k, v));
        }
        invocation
            .arg(self.pool.prefix())
            .arg(invocation_id.as_str())
            .arg(task_config.running_concurrency.unwrap_or(1))
            .arg(PLACE_GRACE.as_millis() as u64)
            .arg(final_statuses());
        let mut conn = self.pool.conn().await?;
        let result: i32 = invocation
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(result == 1)
    }

    async fn park_invocation(&self, parked: &ParkedInvocation) -> RustvelloResult<()> {
        parking::park(&self.pool, parked).await
    }

    async fn wake_next_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Option<ParkedInvocation>> {
        parking::reserve_next(&self.pool, task_id, cc_key).await
    }

    async fn get_parked_keys(
        &self,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Vec<(TaskId, String)>> {
        parking::keys(&self.pool, task_id).await
    }

    async fn get_parked_invocations(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Vec<ParkedInvocation>> {
        parking::list(&self.pool, task_id, cc_key).await
    }

    async fn remove_parked_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        parking::unpark(&self.pool, invocation_id).await
    }
}
