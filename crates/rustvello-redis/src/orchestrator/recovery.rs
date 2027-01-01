//! Signs of life, turns of the services, and the runs that a dead worker left.
//!
//! Layout under the key prefix `p`, besides the lists of [`crate::lists`]:
//!
//! - `p orch:heartbeats:1` and `p orch:heartbeats:0`: sorted sets of the workers, and of
//!   the slots inside them, by the time of their last sign;
//! - `p orch:runner_ids`: sorted set, by name, of all of them;
//! - `p orch:runner:<id>`: hash of one: `atomic` (which of the two lists), `born` (its
//!   first sign), `start` and `end` of its last turn;
//! - `p orch:turn:<service>`: who has the turn; it expires. `p orch:turns` names them.
//!
//! Signs and turns are on the clock of the server: workers with clocks that disagree
//! still agree on who is alive.

use std::sync::LazyLock;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use redis::AsyncCommands;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{
    page_of_turns, ActiveRunnerInfo, AtomicServiceExecution, OrchestratorRecovery,
};
use rustvello_core::page::{
    ActiveRunnerFilter, Page, PageSize, SinceCursor, StaleRun, TurnCursor, MAX_PAGE,
};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::InvocationStatus;

use super::RedisOrchestrator;
use crate::broker::{broker_script, delay_millis, list_script};
use crate::connection::redis_err;
use crate::lists::{decode, encode, micros, place, place_args, time};

/// Most workers whose signs one script writes or removes.
const RUNNERS_BLOCK: usize = 500;

/// After so many scripts, each of which looks at 1,000 names, a page of workers ends with
/// those it has, and its cursor says where to go on. It is never empty then, because some
/// only ask whether anybody is alive.
const SCRIPTS_PER_PAGE: usize = 10;

/// ARGV: prefix, `1` for workers or `0` for slots, then their ids.
const SIGNS_LUA: &str = r#"
local p, kind, now = ARGV[1], ARGV[2], server_now_us()
for n = 3, #ARGV do
    local id = ARGV[n]
    local runner = p .. 'orch:runner:' .. id
    local before = redis.call('HGET', runner, 'atomic')
    if before ~= kind then
        if before then redis.call('ZREM', p .. 'orch:heartbeats:' .. before, id) end
        redis.call('HSETNX', runner, 'born', now)
        redis.call('HSET', runner, 'atomic', kind)
        redis.call('ZADD', p .. 'orch:runner_ids', 0, id)
    end
    redis.call('ZADD', p .. 'orch:heartbeats:' .. kind, now, id)
    redis.call('ZADD', p .. 'orch:runners', now, id)
end
"#;

/// Lua helper of the scripts that remove a worker.
const REMOVE_SIGNS_LUA: &str = r#"
local function remove_signs(p, id)
    redis.call('ZREM', p .. 'orch:heartbeats:1', id)
    redis.call('ZREM', p .. 'orch:heartbeats:0', id)
    redis.call('ZREM', p .. 'orch:runner_ids', id)
    redis.call('DEL', p .. 'orch:runner:' .. id)
end
"#;

/// ARGV: prefix, then the workers that stop. What is stored about them stays until
/// [`FORGET_LUA`] finds that no run names them.
const LEAVE_LUA: &str = r#"
local p, now = ARGV[1], server_now_us()
-- short: one name per service.
local services = redis.call('SMEMBERS', p .. 'orch:turns')
for n = 2, #ARGV do
    local id = ARGV[n]
    remove_signs(p, id)
    redis.call('ZADD', p .. 'orch:runners', 'XX', now, id)
    for _, service in ipairs(services) do
        local turn = p .. 'orch:turn:' .. service
        if redis.call('GET', turn) == id then redis.call('DEL', turn) end
    end
end
"#;

/// ARGV: prefix, for how long (µs) a worker was silent, and how many to forget. One that
/// a stored run names stays, and is looked at again after as long, so that those never
/// block the others. Returns how many it forgot.
///
/// A worker that is silent for a day leaves the list of the active ones in any case:
/// that list is read by id, so the dead ones in it cost time.
const FORGET_LUA: &str = r#"
local p, now, most, forgotten = ARGV[1], server_now_us(), tonumber(ARGV[3]), 0
local a_day = 24 * 3600 * 1000000
local silent = redis.call('ZRANGEBYSCORE', p .. 'orch:runners', '-inf',
    whole(now - tonumber(ARGV[2])), 'LIMIT', 0, 1000)
for _, id in ipairs(silent) do
    if forgotten >= most then break end
    if redis.call('HEXISTS', p .. 'state:runner_refs', id) == 1
        or redis.call('HEXISTS', p .. 'orch:runner_runs', id) == 1 then
        redis.call('ZADD', p .. 'orch:runners', now, id)
        if (last_sign(p, id) or 0) < now - a_day then remove_signs(p, id) end
    else
        remove_signs(p, id)
        drop_runner(p, id)
        redis.call('ZREM', p .. 'orch:runners', id)
        forgotten = forgotten + 1
    end
end
return forgotten
"#;

/// ARGV: prefix, service, worker, for how long (ms).
const TURN_LUA: &str = r#"
local p, turn = ARGV[1], ARGV[1] .. 'orch:turn:' .. ARGV[2]
local owner = redis.call('GET', turn)
if owner and owner ~= ARGV[3] then return 0 end
redis.call('SET', turn, ARGV[3], 'PX', ARGV[4])
redis.call('SADD', p .. 'orch:turns', ARGV[2])
return 1
"#;

/// A stretch of the runs in a status, those longest in it first. ARGV: prefix, status,
/// for how long (µs) without news, the time that is so long ago on the clock of the
/// workers, time and id of the place to begin after, and how many. Each row: id, since
/// when, and whether it needs a recovery.
const STALE_LUA: &str = r#"
local p, status, now = ARGV[1], ARGV[2], server_now_us()
local after, cutoff = tonumber(ARGV[3]), tonumber(ARGV[4])
local rows = {}
local found = page_after(p .. 'orch:since:' .. status, ARGV[5], ARGV[6], tonumber(ARGV[7]), false)
for n = 1, #found, 2 do
    local id, since = found[n], tonumber(found[n + 1])
    local stale = since < cutoff
    if status == 'Running' then
        local record = redis.call('GET', p .. 'orch:status:' .. id)
        local runner = record and cjson.decode(record).runner_id
        local sign = runner and runner ~= cjson.null and last_sign(p, runner)
        -- Without one, its worker just started, or stopped long ago: the time decides.
        if sign then stale = sign < now - after end
    end
    table.insert(rows, {id, since, stale and 1 or 0})
end
return rows
"#;

/// ARGV: prefix, `1`, `0` or empty for both, for how long (µs) a sign counts, the bound
/// that the names begin at, and how many rows. Each row: id, last sign, `atomic`, `born`,
/// `start` and `end`. Returns the rows, then the last name that it looked at, or an empty
/// text if there are no more: a killed worker keeps its name for as long as a history has
/// it, so there may be many without a sign.
const ACTIVE_LUA: &str = r#"
local p, kind, rows = ARGV[1], ARGV[2], {}
local cutoff, lines = server_now_us() - tonumber(ARGV[3]), tonumber(ARGV[5])
local ids = redis.call('ZRANGEBYLEX', p .. 'orch:runner_ids', ARGV[4], '+', 'LIMIT', 0, LOOKS)
for _, id in ipairs(ids) do
    local sign = last_sign(p, id)
    if sign and sign >= cutoff then
        local runner = redis.call('HMGET', p .. 'orch:runner:' .. id, 'atomic', 'born', 'start', 'end')
        if kind == '' or kind == runner[1] then
            table.insert(rows, {id, sign, runner[1], runner[2], runner[3], runner[4]})
        end
    end
    if #rows >= lines then return {rows, id} end
end
return {rows, #ids == LOOKS and ids[#ids] or ''}
"#;

/// The records of these workers. ARGV: prefix, then their ids.
const SIGNS_OF_LUA: &str = r#"
local p, rows = ARGV[1], {}
for i = 2, #ARGV do
    local id = ARGV[i]
    local runner = redis.call('HMGET', p .. 'orch:runner:' .. id, 'atomic', 'born', 'start', 'end')
    local sign = last_sign(p, id)
    if sign and runner[1] then
        table.insert(rows, {id, sign, runner[1], runner[2], runner[3], runner[4]})
    end
end
return rows
"#;

/// Record a turn; the last 200 are kept. ARGV: prefix, worker, the turn as JSON, its
/// start and its end (µs). The number tells two equal turns apart.
const TURN_DONE_LUA: &str = r#"
local p, runner = ARGV[1], ARGV[1] .. 'orch:runner:' .. ARGV[2]
local number = redis.call('INCR', p .. 'orch:atomic_timeline_sequence')
local timeline = p .. 'orch:atomic_timeline'
redis.call('ZADD', timeline, ARGV[4], whole(number) .. ':' .. ARGV[3])
redis.call('ZREMRANGEBYRANK', timeline, 0, -201)
if redis.call('EXISTS', runner) == 1 then
    redis.call('HSET', runner, 'start', ARGV[4], 'end', ARGV[5])
end
"#;

/// As the script returns a worker.
type StoredRunner = (String, i64, String, i64, Option<i64>, Option<i64>);

fn active_runner((id, sign, atomic, born, start, end): StoredRunner) -> ActiveRunnerInfo {
    ActiveRunnerInfo {
        runner_id: RunnerId::from_string(id),
        creation_time: time(born),
        last_heartbeat: time(sign),
        can_run_atomic_service: atomic == "1",
        last_service_start: start.map(time),
        last_service_end: end.map(time),
    }
}

fn kind(can_run_atomic_service: bool) -> &'static str {
    if can_run_atomic_service {
        "1"
    } else {
        "0"
    }
}

impl RedisOrchestrator {}

#[async_trait]
impl OrchestratorRecovery for RedisOrchestrator {
    async fn register_heartbeat(
        &self,
        runner_id: &RunnerId,
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        self.register_heartbeats(std::slice::from_ref(runner_id), can_run_atomic_service)
            .await
    }

    async fn register_heartbeats(
        &self,
        runner_ids: &[RunnerId],
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| broker_script(SIGNS_LUA));
        let mut conn = self.pool.conn().await?;
        for block in runner_ids.chunks(RUNNERS_BLOCK) {
            let ids: Vec<&str> = block.iter().map(RunnerId::as_str).collect();
            SCRIPT
                .arg(self.pool.prefix())
                .arg(kind(can_run_atomic_service))
                .arg(ids)
                .invoke_async::<()>(&mut conn)
                .await
                .map_err(redis_err)?;
        }
        Ok(())
    }

    async fn leave(&self, runner_ids: &[RunnerId]) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> =
            LazyLock::new(|| broker_script(&[REMOVE_SIGNS_LUA, LEAVE_LUA].concat()));
        let mut conn = self.pool.conn().await?;
        for block in runner_ids.chunks(RUNNERS_BLOCK) {
            let ids: Vec<&str> = block.iter().map(RunnerId::as_str).collect();
            SCRIPT
                .arg(self.pool.prefix())
                .arg(ids)
                .invoke_async::<()>(&mut conn)
                .await
                .map_err(redis_err)?;
        }
        Ok(())
    }

    async fn forget_runners(&self, older: Duration, most: usize) -> RustvelloResult<usize> {
        static SCRIPT: LazyLock<redis::Script> =
            LazyLock::new(|| list_script(&[REMOVE_SIGNS_LUA, FORGET_LUA].concat()));
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(micros(older))
            .arg(most)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn take_turn(
        &self,
        service: &str,
        runner_id: &RunnerId,
        hold: Duration,
    ) -> RustvelloResult<bool> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| broker_script(TURN_LUA));
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(service)
            .arg(runner_id.as_str())
            .arg(delay_millis(hold).max(1))
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn stale_runs(
        &self,
        status: InvocationStatus,
        older: Duration,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<StaleRun, SinceCursor>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| list_script(STALE_LUA));
        let older = micros(older);
        let cutoff = Utc::now().timestamp_micros().saturating_sub(older);
        let mut reached = after.map(|after| place(after.since, after.id.as_str()));
        let mut found = Vec::new();
        let mut conn = self.pool.conn().await?;
        loop {
            let (score, id) = place_args(reached.as_ref());
            let rows: Vec<(String, i64, bool)> = SCRIPT
                .arg(self.pool.prefix())
                .arg(format!("{status:?}"))
                .arg(older)
                .arg(cutoff)
                .arg(score)
                .arg(id)
                .arg(MAX_PAGE)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            // Where only the time decides, all behind the first good one are good too.
            let is_last = rows.len() < MAX_PAGE
                || (status != InvocationStatus::Running && rows.iter().any(|row| !row.2));
            reached = rows.last().map(|(id, since, _)| (*since, id.clone()));
            for (id, since, is_stale) in rows {
                if is_stale {
                    found.push(StaleRun {
                        invocation_id: InvocationId::from_string(id),
                        since: time(since),
                    });
                }
            }
            if is_last || found.len() > size.get() {
                return Ok(Page::of(found, size, StaleRun::cursor));
            }
        }
    }

    async fn list_active_runners(
        &self,
        filter: &ActiveRunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ActiveRunnerInfo, RunnerId>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| list_script(ACTIVE_LUA));
        let mut reached = after.map(ToString::to_string);
        let mut found: Vec<ActiveRunnerInfo> = Vec::new();
        let mut conn = self.pool.conn().await?;
        let mut scripts = 0;
        loop {
            let begin = reached.map_or_else(|| "-".to_owned(), |name| format!("({name}"));
            let (rows, name): (Vec<StoredRunner>, String) = SCRIPT
                .arg(self.pool.prefix())
                .arg(filter.can_run_atomic_service.map_or("", kind))
                .arg(micros(filter.seen_within))
                .arg(begin)
                .arg(size.and_one() - found.len())
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            found.extend(rows.into_iter().map(active_runner));
            if name.is_empty() || found.len() > size.get() {
                return Ok(Page::of(found, size, |runner: &ActiveRunnerInfo| {
                    runner.runner_id.clone()
                }));
            }
            scripts += 1;
            if scripts >= SCRIPTS_PER_PAGE && !found.is_empty() {
                return Ok(Page {
                    items: found,
                    next: Some(RunnerId::from_string(name)),
                });
            }
            reached = Some(name);
        }
    }

    async fn signs_of_life(
        &self,
        runner_ids: &[RunnerId],
    ) -> RustvelloResult<Vec<ActiveRunnerInfo>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| list_script(SIGNS_OF_LUA));
        let mut conn = self.pool.conn().await?;
        let mut script = SCRIPT.arg(self.pool.prefix());
        for id in runner_ids {
            script.arg(id.as_str());
        }
        let rows: Vec<StoredRunner> = script.invoke_async(&mut conn).await.map_err(redis_err)?;
        Ok(rows.into_iter().map(active_runner).collect())
    }

    async fn count_active_runners(&self, timeout_seconds: u64) -> RustvelloResult<Option<usize>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
            broker_script(
                r#"
                local cutoff = whole(server_now_us() - tonumber(ARGV[2]))
                return redis.call('ZCOUNT', ARGV[1] .. 'orch:heartbeats:1', cutoff, '+inf')
                "#,
            )
        });
        let mut conn = self.pool.conn().await?;
        let count: usize = SCRIPT
            .arg(self.pool.prefix())
            .arg(micros(Duration::from_secs(timeout_seconds)))
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(Some(count))
    }

    async fn record_atomic_service_execution(
        &self,
        runner_id: &RunnerId,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| broker_script(TURN_DONE_LUA));
        let execution = AtomicServiceExecution {
            runner_id: runner_id.to_string(),
            start,
            end,
        };
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(runner_id.as_str())
            .arg(encode(&execution, "atomic service execution")?)
            .arg(start.timestamp_micros())
            .arg(end.timestamp_micros())
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn service_turns(
        &self,
        runner_id: Option<&RunnerId>,
        after: Option<&TurnCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<AtomicServiceExecution, TurnCursor>> {
        // The script that writes a turn keeps the last 200.
        let mut conn = self.pool.conn().await?;
        let members: Vec<String> = conn
            .zrevrange(&self.atomic_timeline_key, 0, 199)
            .await
            .map_err(redis_err)?;
        let turn = |member: &String| {
            let (_, value) =
                member
                    .split_once(':')
                    .ok_or_else(|| RustvelloError::Serialization {
                        message: "invalid atomic service timeline member".into(),
                    })?;
            decode(value)
        };
        let turns: Vec<_> = members.iter().map(turn).collect::<RustvelloResult<_>>()?;
        Ok(page_of_turns(turns, runner_id, after, size))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stored_worker_is_read() {
        let runner = active_runner(("web-1".into(), 9, "1".into(), 3, Some(4), None));
        assert_eq!(runner.runner_id.as_str(), "web-1");
        assert_eq!(
            (runner.creation_time, runner.last_heartbeat),
            (time(3), time(9))
        );
        assert!(runner.can_run_atomic_service);
        assert_eq!(runner.last_service_start, Some(time(4)));
        assert_eq!(runner.last_service_end, None);
    }
}
