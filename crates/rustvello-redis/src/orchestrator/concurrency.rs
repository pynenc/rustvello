use std::sync::LazyLock;

use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorConcurrency, ParkedInvocation, PLACE_GRACE};
use rustvello_core::page::{Page, PageSize, RunFilter, SinceCursor};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use super::{parking, RedisOrchestrator};
use crate::broker::{line_script, list_script};
use crate::connection::redis_err;

/// Lua helpers for concurrency places, after the ones of the lists. The runs that count
/// for one limit are in the list `orch:cc:<name>`, by the time they were submitted. The
/// name is [`place_name`]: one for all limited arguments together, so nobody has to look
/// for the runs that several lists share. `orch:cc_rev:<id>` has the names of a run.
pub(crate) const PLACES_LUA: &str = r#"
local function status_of(p, id)
    local record = redis.call('GET', p .. 'orch:status:' .. id)
    return record and cjson.decode(record)['status']
end

local function hold_place(p, id, name)
    redis.call('ZADD', p .. 'orch:cc:' .. name, submitted_at(p, id), id)
    redis.call('SADD', p .. 'orch:cc_rev:' .. id, name)
end

-- Returns the names of what it left.
local function release_place(p, id)
    local reverse = p .. 'orch:cc_rev:' .. id
    -- short: one for the limit of the task, and one for that of its submissions.
    local names = redis.call('SMEMBERS', reverse)
    for _, name in ipairs(names) do redis.call('ZREM', p .. 'orch:cc:' .. name, id) end
    redis.call('DEL', reverse)
    return names
end

-- Take the place while fewer than `limit` other runs hold it. Its own place, left by an
-- attempt that recovery rerouted, does not count.
local function take_place(p, id, name, limit)
    local key = p .. 'orch:cc:' .. name
    local others = redis.call('ZCARD', key)
    if redis.call('ZSCORE', key, id) then others = others - 1 end
    -- Nobody frees the place of a run that ended before it took one. So the limit is
    -- reached only if `limit` of the others have not ended. Who ended is looked for among
    -- the oldest, and behind those at the next try.
    local seen, active = 0, 0
    for _ = 1, LOOKS do
        if others < limit or active >= limit then break end
        local holder = redis.call('ZRANGE', key, seen, seen)[1]
        if holder ~= id and HAS_ENDED[status_of(p, holder)] then
            release_place(p, holder)
            others = others - 1
        else
            seen = seen + 1
            if holder ~= id then active = active + 1 end
        end
    end
    if others >= limit then return false end
    hold_place(p, id, name)
    return true
end
"#;

/// Body of [`OrchestratorConcurrency::try_acquire_concurrency_slot`]. ARGV: prefix, id,
/// [`place_name`], limit, [`PLACE_GRACE`] in ms.
///
/// A slow worker may ask for a run that another one took and ended since. It gets
/// no place then, because nobody would free it. The answer is still yes when the
/// claim that follows is refused anyway: a no would drop or park the run.
pub(crate) const ACQUIRE_LUA: &str = r#"
local p, id, name = ARGV[1], ARGV[2], ARGV[3]
local status = status_of(p, id)
if HAS_ENDED[status] then return 1 end
if status == 'ConcurrencyControlled' then
    -- Parked. Only a woken run has a place.
    return redis.call('ZSCORE', p .. 'orch:cc:' .. name, id) and 1 or 0
end
if status == 'Retry' and not read_run(p, id) then
    -- A claim that takes so long that the retry is due confirms its place.
    local entry = find_entry(p, id)
    if entry and entry.due and entry.due > server_now_ms() + tonumber(ARGV[5]) then return 1 end
end
if take_place(p, id, name, tonumber(ARGV[4])) then return 1 end
return 0
"#;

/// What the runs of `task` with these limited arguments share: the task, and one digest
/// of the names and the values of all of them. Parked runs wait under the same name.
pub(crate) fn place_name(task: &TaskId, args: &SerializedArguments) -> String {
    parking::member(&task.to_string(), &SerializedArguments::cc_key(Some(args)))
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
        if task_config.concurrency_control == ConcurrencyControlType::Unlimited {
            return Ok(true);
        }
        let limit = task_config.running_concurrency.unwrap_or(1);
        let statuses = [InvocationStatus::Pending, InvocationStatus::Running];
        let taken = match cc_args {
            Some(args) => {
                let found = self.existing(task_id, args, &statuses, limit as usize);
                found.await?.len() as u64
            }
            None => {
                let filter = RunFilter::of_task(task_id.clone()).with_statuses(&statuses);
                self.count_lists(&self.lists(&filter))
                    .await?
                    .iter()
                    .sum::<u64>()
            }
        };
        Ok(taken < u64::from(limit))
    }

    async fn index_for_concurrency_control(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
            list_script(&[PLACES_LUA, "hold_place(ARGV[1], ARGV[2], ARGV[3])\n"].concat())
        });
        let Some(args) = cc_args else {
            return Ok(());
        };
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(invocation_id.as_str())
            .arg(place_name(task_id, args))
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn remove_from_concurrency_index(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
            list_script(&[PLACES_LUA, "release_place(ARGV[1], ARGV[2])\n"].concat())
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
    /// between: it counts the runs in the list of these arguments, and if there is room
    /// it adds this one to the list and the list to the names of the run.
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

        let mut conn = self.pool.conn().await?;
        let result: i32 = SCRIPT
            .arg(self.pool.prefix())
            .arg(invocation_id.as_str())
            .arg(place_name(task_id, args))
            .arg(task_config.running_concurrency.unwrap_or(1))
            .arg(PLACE_GRACE.as_millis() as u64)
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

    async fn has_parked(&self, task_id: &TaskId) -> RustvelloResult<bool> {
        let first = self
            .parked_keys(Some(task_id), None, PageSize::new(1))
            .await?;
        Ok(!first.items.is_empty())
    }

    async fn parked_keys(
        &self,
        task_id: Option<&TaskId>,
        after: Option<&(TaskId, String)>,
        size: PageSize,
    ) -> RustvelloResult<Page<(TaskId, String), (TaskId, String)>> {
        parking::keys(&self.pool, task_id, after, size).await
    }

    async fn list_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<ParkedInvocation, SinceCursor>> {
        parking::list(&self.pool, task_id, cc_key, after, size).await
    }

    async fn parked_among(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<InvocationId>> {
        parking::among(&self.pool, ids).await
    }

    async fn raise_parked_limit(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        limit: u32,
        most: usize,
    ) -> RustvelloResult<usize> {
        parking::raise_limit(&self.pool, task_id, cc_key, limit, most).await
    }

    async fn remove_parked_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        parking::unpark(&self.pool, invocation_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two limits never share a list, whatever the arguments are, and a large argument
    /// does not make a long key.
    #[test]
    fn a_place_has_one_name_for_all_its_arguments() {
        let (pay, send) = (TaskId::new("orders", "pay"), TaskId::new("orders", "send"));
        let args = |pairs: &[(&str, &str)]| {
            let mut args = SerializedArguments::new();
            for (name, value) in pairs {
                args.insert(*name, *value);
            }
            args
        };
        let both = args(&[("customer", "1"), ("shop", "2")]);
        let names = [
            place_name(&pay, &both),
            place_name(&send, &both),
            place_name(&pay, &args(&[("customer", "1")])),
            place_name(&pay, &args(&[("customer", "2"), ("shop", "1")])),
            place_name(&pay, &args(&[])),
        ];
        for (n, name) in names.iter().enumerate() {
            assert!(!names[..n].contains(name), "{names:?}");
        }
        assert_eq!(names[4], format!("{pay}\x1f"), "a limit of the whole task");
        let large = place_name(&pay, &args(&[("text", "x".repeat(100_000).as_str())]));
        assert!(large.len() < 200, "{}", large.len());
    }
}
