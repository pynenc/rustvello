//! Rate limits in Redis; the rules are in [`rustvello_core::rate`].
//!
//! Every change is one script, which nothing can interrupt, and reads the clock
//! of the server. Times are microseconds, exact in a Lua number until the year
//! 2255. Layout under the key prefix `p`, where `<key>` is the task id, `\x1f` and
//! the rate key:
//!
//! - `p rate:key:<key>`: hash with `label`, `limit`, `burst`, `gap` (between two
//!   starts) and `next_at`;
//! - `p rate:waiting:<key>`: sorted set of the queue entries that wait, scored by
//!   priority, so its end is called next. A waiting run has no other queue entry,
//!   but counts for the admission limit;
//! - `p rate:called:<key>`: the same for the called ones, scored by minus their
//!   not-before time. Those are also entries of their real queue;
//! - `p rate:runs`: hash of every run in a line: its entry, queue, priority, when
//!   it joined, and `<key>`. It stays as it is until the run leaves;
//! - `p rate:starts:<key>`: hash of the starts per period. Redis lets it expire.
//!
//! The counters of a key are the sizes of its two sets. Sorted sets of keys answer
//! the rest: `p rate:lines` (with a line, by name), `p rate:idle` (without one, by
//! `next_at`), `p rate:backlog` and `p rate:keys:<task>` (by minus the runs in
//! line), and `p rate:tasks` (tasks, by minus the runs in line).
//!
//! A run in a line is not in `orch:waited_for`: the first read drops it there, and
//! it comes back when the run leaves. So a poll never walks along a line.

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::rate::{
    RateCall, RateKey, RateLimitPage, RateLimitQuery, RateLimitStore, RateLimitView, RateRow,
    RateState, RateWait, RATE_MAINTENANCE_BATCH,
};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::rate::{RateLimit, RatePolicy};
use rustvello_proto::status::InvocationStatus;

use crate::broker::line_script;
use crate::connection::{redis_err, RedisPool};
use crate::lists::{micros, time};

/// Lua helpers of the scripts that change a line or remove a queue entry, after
/// the ones of the broker and of the lists.
pub(crate) const LINE_LUA: &str = r#"
-- rustvello_core::rate::RATE_WINDOWS
local RATE_WINDOWS = 60

local function of_key(p, name, key)
    return p .. 'rate:' .. name .. ':' .. key
end

local function parse_run(record)
    local field = split_all(record)
    return {member = field[1], queue = field[2], priority = field[3], since = field[4],
        task = field[5], key = field[5] .. '\31' .. field[6]}
end

local function read_run(p, id)
    local record = redis.call('HGET', p .. 'rate:runs', id)
    if not record then return nil end
    return parse_run(record)
end

local function save_run(p, id, run)
    redis.call('HSET', p .. 'rate:runs', id, run.member .. '\31' .. run.queue .. '\31'
        .. run.priority .. '\31' .. run.since .. '\31' .. run.key)
end

-- The limit of a request, from four arguments.
local function policy_at(first)
    return {label = ARGV[first], limit = ARGV[first + 1],
        burst = tonumber(ARGV[first + 2]), gap = tonumber(ARGV[first + 3])}
end

-- RateState::cut
local function cut_next_at(p, key, policy, now)
    local next_at = tonumber(redis.call('HGET', of_key(p, 'key', key), 'next_at') or '0')
    return math.min(next_at, now + policy.burst * policy.gap)
end

-- RateState::due, for a `next_at` that is cut
local function due_at(next_at, policy, now, ahead)
    return math.max(math.max(next_at, now) + (ahead - policy.burst + 1) * policy.gap, now)
end

local function save_key(p, key, next_at, policy)
    local row = of_key(p, 'key', key)
    redis.call('HSET', row, 'next_at', whole(next_at), 'limit', policy.limit,
        'burst', policy.burst, 'gap', whole(policy.gap))
    redis.call('HSETNX', row, 'label', policy.label)
end

-- Bring the sorted sets of keys up to date; the last step of every change.
local function index_key(p, key)
    local line = redis.call('ZCARD', of_key(p, 'waiting', key))
        + redis.call('ZCARD', of_key(p, 'called', key))
    if line == 0 then
        local next_at = redis.call('HGET', of_key(p, 'key', key), 'next_at') or '0'
        redis.call('ZADD', p .. 'rate:idle', next_at, key)
    end
    local stored = redis.call('ZSCORE', p .. 'rate:backlog', key)
    local before = 0 - tonumber(stored or '0')
    if stored and before == line then return end
    local task = split_once(key)
    redis.call('ZADD', p .. 'rate:backlog', 0 - line, key)
    redis.call('ZADD', p .. 'rate:keys:' .. task, 0 - line, key)
    if line > 0 then
        redis.call('ZADD', p .. 'rate:lines', 0, key)
        redis.call('ZREM', p .. 'rate:idle', key)
    else
        redis.call('ZREM', p .. 'rate:lines', key)
    end
    if tonumber(redis.call('ZINCRBY', p .. 'rate:tasks', before - line, task)) >= 0 then
        redis.call('ZREM', p .. 'rate:tasks', task)
    end
end

-- Queue a run from `due` on, and note it as called. Returns whether it had a
-- queue entry, which is replaced.
local function call_run(p, id, run, due, now)
    local had = remove_entry(p, id)
    redis.call('ZADD', of_key(p, 'called', run.key), 0 - due, run.member)
    if due <= now then
        enqueue(p, id, run.queue, run.member, run.priority, run.task)
    else
        -- Rounded up: no run is offered before it may start.
        enqueue_due(p, id, run.queue, run.member, run.priority, run.task, math.ceil(due / 1000))
    end
    return had
end

-- Call the next waiting runs of a key. Returns their not-before times by id.
local function call_next(p, key, now)
    local calls = {}
    local row = redis.call('HMGET', of_key(p, 'key', key), 'next_at', 'burst', 'gap')
    if row[1] then
        local policy = {burst = tonumber(row[2]), gap = tonumber(row[3])}
        local ahead = redis.call('ZCARD', of_key(p, 'called', key))
        if ahead < policy.burst then
            local waiting = of_key(p, 'waiting', key)
            local free = policy.burst - ahead
            for _, member in ipairs(redis.call('ZREVRANGE', waiting, 0, free - 1)) do
                local id = entry_id(member)
                local run = read_run(p, id)
                redis.call('ZREM', waiting, member)
                if run and run.member == member then
                    calls[id] = due_at(tonumber(row[1]), policy, now, ahead)
                    call_run(p, id, run, calls[id], now)
                    ahead = ahead + 1
                end
            end
        end
    end
    index_key(p, key)
    return calls
end

-- Put a run with this queue entry in the line, and call the next ones.
local function join_line(p, id, entry, key, policy, now)
    local task = split_once(key)
    save_run(p, id, {member = entry.member, queue = entry.queue, priority = entry.priority,
        since = whole(now), task = task, key = key})
    redis.call('ZADD', of_key(p, 'waiting', key), entry.priority, entry.member)
    save_key(p, key, cut_next_at(p, key, policy, now), policy)
    return call_next(p, key, now)
end

-- Take a run out of its line; its queue entry stays. Returns whether it waited,
-- so that it had none.
local function take_out(p, id, run)
    redis.call('HDEL', p .. 'rate:runs', id)
    if redis.call('EXISTS', p .. 'orch:waiters:' .. id) == 1 then
        redis.call('ZADD', p .. 'orch:waited_for', 0, id)
    end
    if redis.call('ZREM', of_key(p, 'waiting', run.key), run.member) == 1 then return true end
    redis.call('ZREM', of_key(p, 'called', run.key), run.member)
    return false
end

-- Drop one entry of a line, whatever became of its run.
local function drop_member(p, set, member)
    local id = entry_id(member)
    local run = read_run(p, id)
    if run and run.member == member then
        take_out(p, id, run)
        return run
    end
    redis.call('ZREM', set, member)
    return nil
end

-- Take up to `limit` runs out of a line, called ones first: back to their queue,
-- due now, or removed from it.
local function empty_line(p, key, limit, requeue)
    local gone = 0
    for _, name in ipairs({'called', 'waiting'}) do
        local set = of_key(p, name, key)
        local members = {}
        if limit > 0 then members = redis.call('ZREVRANGE', set, 0, limit - 1) end
        limit = limit - #members
        for _, member in ipairs(members) do
            local id = entry_id(member)
            local run = drop_member(p, set, member)
            if requeue and name == 'waiting' then
                if run then enqueue(p, id, run.queue, member, run.priority, run.task) end
            elseif requeue then
                local entry = find_entry(p, id)
                if entry and entry.due then promote(p, entry.queue, entry.member) end
            elseif name == 'waiting' or remove_entry(p, id) then
                gone = gone + 1
            end
        end
    end
    add_count(p, 0 - gone)
    index_key(p, key)
end

-- Whether a run is queued, leased, delayed or in a line.
local function has_entry(p, id)
    return redis.call('HEXISTS', p .. 'broker:queued_by_inv', id) == 1
        or redis.call('HEXISTS', p .. 'broker:leased_by_inv', id) == 1
        or redis.call('HEXISTS', p .. 'broker:delayed_by_inv', id) == 1
        or redis.call('HEXISTS', p .. 'rate:runs', id) == 1
end

-- Remove a run from its queue. One in the line of a rate limit leaves it, and
-- the next ones are called. Returns whether it counted as queued.
local function forget_entry(p, id)
    local had = remove_entry(p, id)
    local run = read_run(p, id)
    if run then
        if take_out(p, id, run) then had = true end
        call_next(p, run.key, server_now_us())
    end
    return had
end

-- Whether a retry may start: not before its delay is over, and only with its present
-- entry if the worker names one. One in the line of a rate limit was called.
local function may_retry(p, id, number)
    if read_run(p, id) then return true end
    local entry = find_entry(p, id)
    if number ~= '' and not (entry and entry_number(entry.member) == number) then return false end
    return not (entry and entry.due and entry.due > server_now_ms())
end
"#;

/// Body of `claim_rated`. KEYS: the status. ARGV: 1 prefix, 2 id, 3 the status
/// and 4 the record in `rate:runs` as they were read, 5 key, 6 to 9 the limit,
/// 10 length of a period, 11 queue, 12 priority, 13 whether it is a retry, then
/// what a start writes: 14 status, 15 invocation, 16 history, 17 its time, 18 worker.
///
/// Answers `changed` (read again), `early` (a retry before its delay), `waiting`
/// with the not-before time if it is called, or `started` with the time in line.
pub(crate) const CLAIM_LUA: &str = r#"
local p, id, key = ARGV[1], ARGV[2], ARGV[5]
if redis.call('GET', KEYS[1]) ~= ARGV[3]
    or (redis.call('HGET', p .. 'rate:runs', id) or '') ~= ARGV[4] then
    return {'changed'}
end
local policy, now = policy_at(6), server_now_us()
local run = nil
if ARGV[4] ~= '' then run = parse_run(ARGV[4]) end
local in_line = run ~= nil and run.key == key
if in_line and redis.call('ZSCORE', of_key(p, 'waiting', key), run.member) then
    return {'waiting', ''}
end
local entry = run or find_entry(p, id)
if ARGV[13] == '1' and not run and not (entry and (entry.due or 0) <= now / 1000) then
    return {'early'}
end

local waited_elsewhere = false
if run and not in_line then
    -- The task's key changed since it joined: out of the old line.
    waited_elsewhere = take_out(p, id, run)
    call_next(p, run.key, now)
end

-- RateState::decide
local next_at = cut_next_at(p, key, policy, now)
local ahead = 0
if not in_line then
    ahead = redis.call('ZCARD', of_key(p, 'waiting', key))
        + redis.call('ZCARD', of_key(p, 'called', key))
end
local due = due_at(next_at, policy, now, ahead)
if ahead == 0 and due <= now then
    save_key(p, key, math.max(next_at, now) + policy.gap, policy)

    local width = tonumber(ARGV[10])
    local starts = of_key(p, 'starts', key)
    if redis.call('HINCRBY', starts, whole(now - now % width), 1) == 1 then
        local kept = (RATE_WINDOWS + 1) * width
        redis.call('PEXPIRE', starts, whole(kept / 1000))
        if redis.call('HLEN', starts) > 2 * RATE_WINDOWS then
            -- short: about two fields per period that is kept.
            for _, at in ipairs(redis.call('HKEYS', starts)) do
                if tonumber(at) <= now - kept then redis.call('HDEL', starts, at) end
            end
        end
    end

    if in_line then take_out(p, id, run) end
    if remove_entry(p, id) or waited_elsewhere then add_count(p, -1) end
    set_status(p, id, ARGV[14], ARGV[17])
    redis.call('SET', p .. 'state:inv:' .. id, ARGV[15])
    add_history(p, id, ARGV[16], ARGV[17], ARGV[18], 'Pending')
    call_next(p, key, now)
    if in_line then return {'started', whole(now - tonumber(run.since))} end
    return {'started', ''}
end

if in_line then
    save_key(p, key, next_at, policy)
    if not call_run(p, id, run, due, now) then add_count(p, 1) end
    call_next(p, key, now)
    return {'waiting', whole(due)}
end
if not entry then
    entry = {member = new_member(p, id), queue = ARGV[11], priority = ARGV[12]}
end
if not (remove_entry(p, id) or waited_elsewhere) then add_count(p, 1) end
local called = join_line(p, id, entry, key, policy, now)[id]
if called then return {'waiting', whole(called)} end
return {'waiting', ''}
"#;

/// ARGV: prefix, key, the limit (four), most waiting runs to look at, then the
/// statuses of a run that can start.
const REPAIR: &str = r#"
local p, key, policy = ARGV[1], ARGV[2], policy_at(3)
if redis.call('EXISTS', of_key(p, 'key', key)) == 0 then return end
local ready = {}
for n = 8, #ARGV do ready[ARGV[n]] = true end
local function can_start(id)
    local record = redis.call('GET', p .. 'orch:status:' .. id)
    return record and ready[cjson.decode(record).status]
end

-- Only the front of a long line, the part that is called next.
local gone = 0
local waiting = of_key(p, 'waiting', key)
for _, member in ipairs(redis.call('ZREVRANGE', waiting, 0, tonumber(ARGV[7]) - 1)) do
    if not can_start(entry_id(member)) then
        drop_member(p, waiting, member)
        gone = gone + 1
    end
end

local now = server_now_us()
local next_at = cut_next_at(p, key, policy, now)
save_key(p, key, next_at, policy)
local called, ahead = of_key(p, 'called', key), 0
-- short: no more runs are called than the burst.
local members = redis.call('ZREVRANGE', called, 0, -1, 'WITHSCORES')
for n = 1, #members, 2 do
    local member, due = members[n], 0 - tonumber(members[n + 1])
    local id = entry_id(member)
    local entry, run = find_entry(p, id), read_run(p, id)
    if not can_start(id) then
        drop_member(p, called, member)
        if remove_entry(p, id) then gone = gone + 1 end
    elseif not run or not entry or entry.member ~= member then
        -- An older worker took it, and may have queued it again since.
        drop_member(p, called, member)
    else
        -- Later than its place in the line allows.
        local first = due_at(next_at, policy, now, ahead)
        if due > first then call_run(p, id, run, first, now) end
        ahead = ahead + 1
    end
end
add_count(p, 0 - gone)
call_next(p, key, now)
"#;

/// ARGV: prefix, key, limit.
const DISSOLVE: &str = r#"
local p, key = ARGV[1], ARGV[2]
if redis.call('EXISTS', of_key(p, 'key', key)) == 1 then
    empty_line(p, key, tonumber(ARGV[3]), true)
end
"#;

/// ARGV: prefix, a sorted set of keys by minus their runs in line, limit. Removes
/// runs of the longest line; 0 when there is none.
const EMPTY: &str = r#"
local p = ARGV[1]
local key = redis.call('ZRANGEBYSCORE', p .. ARGV[2], '-inf', '(0', 'LIMIT', 0, 1)[1]
if not key then return 0 end
empty_line(p, key, tonumber(ARGV[3]), false)
return 1
"#;

/// ARGV: prefix, idle time, limit.
const FORGET: &str = r#"
local p = ARGV[1]
local before = whole(server_now_us() - tonumber(ARGV[2]))
local keys = redis.call('ZRANGEBYSCORE', p .. 'rate:idle', '-inf', before, 'LIMIT', 0, ARGV[3])
for _, key in ipairs(keys) do
    local task = split_once(key)
    redis.call('DEL', of_key(p, 'key', key))
    redis.call('ZREM', p .. 'rate:idle', key)
    redis.call('ZREM', p .. 'rate:backlog', key)
    redis.call('ZREM', p .. 'rate:keys:' .. task, key)
end
return #keys
"#;

/// ARGV: prefix, then a sorted set of keys with the first and last index, or an
/// empty name and one key. The time comes first, then one row per key.
const ROWS: &str = r#"
local p, keys = ARGV[1], {ARGV[3]}
if ARGV[2] ~= '' then keys = redis.call('ZRANGE', p .. ARGV[2], ARGV[3], ARGV[4]) end
local rows = {{whole(server_now_us())}}
for _, key in ipairs(keys) do
    local stored = redis.call('HMGET', of_key(p, 'key', key), 'label', 'limit', 'burst', 'next_at')
    if stored[2] then
        local row = {key, stored[1] or '', stored[2], stored[3], stored[4],
            whole(redis.call('ZCARD', of_key(p, 'called', key))),
            whole(redis.call('ZCARD', of_key(p, 'waiting', key)))}
        -- short: about two fields per period that is kept.
        for _, value in ipairs(redis.call('HGETALL', of_key(p, 'starts', key))) do
            table.insert(row, value)
        end
        table.insert(rows, row)
    end
end
return rows
"#;

/// ARGV: prefix, the ids.
const WAITS: &str = r#"
local p, waits = ARGV[1], {}
for n = 2, #ARGV do
    local run = read_run(p, ARGV[n])
    if run then
        local limit = redis.call('HMGET', of_key(p, 'key', run.key), 'limit', 'burst', 'label')
        local score = redis.call('ZSCORE', of_key(p, 'called', run.key), run.member)
        local due = ''
        if score then due = whole(0 - tonumber(score)) end
        if limit[1] then
            table.insert(waits, {ARGV[n], run.key, run.since, limit[1], limit[2], due,
                limit[3] or ''})
        end
    end
end
return waits
"#;

/// ARGV: prefix, key, time. Moves the leases of called runs too.
const AGE: &str = r#"
local p, key, by = ARGV[1], ARGV[2], tonumber(ARGV[3])
local row = of_key(p, 'key', key)
local next_at = redis.call('HGET', row, 'next_at')
if not next_at then return end
redis.call('HSET', row, 'next_at', whole(tonumber(next_at) - by))
for _, name in ipairs({'called', 'waiting'}) do
    local set = of_key(p, name, key)
    -- short: only tests move the time.
    for _, member in ipairs(redis.call('ZRANGE', set, 0, -1)) do
        local id = entry_id(member)
        local run = read_run(p, id)
        run.since = whole(tonumber(run.since) - by)
        save_run(p, id, run)
        if name == 'called' then
            local due = 0 - tonumber(redis.call('ZINCRBY', set, by, member))
            local entry = find_entry(p, id)
            if entry and entry.due then
                redis.call('ZADD', p .. 'broker:delayed:' .. entry.queue, math.ceil(due / 1000), member)
            elseif redis.call('ZSCORE', p .. 'broker:leases', member) then
                redis.call('ZINCRBY', p .. 'broker:leases', 0 - math.ceil(by / 1000), member)
            end
        end
    end
end
index_key(p, key)
"#;

/// A key as the scripts name it. In the order of the bytes these names sort by
/// task id, then key: no task id has a character below the separator.
pub(crate) fn key_text(key: &RateKey) -> String {
    format!("{}\x1f{}", key.task_id, key.key)
}

fn read_key(text: &str) -> RustvelloResult<RateKey> {
    let (task, key) = text
        .split_once('\x1f')
        .ok_or_else(|| malformed("key", text))?;
    Ok(RateKey::new(read_task(task)?, key))
}

fn read_task(task: &str) -> RustvelloResult<TaskId> {
    task.parse().map_err(|_| malformed("task id", task))
}

fn malformed(what: &str, value: &str) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("stored rate limit: invalid {what} {value:?}"),
    }
}

/// The arguments that `policy_at` reads.
pub(crate) fn policy_args(label: &str, policy: RatePolicy) -> Vec<String> {
    vec![
        label.to_owned(),
        policy.limit().to_string(),
        policy.burst().to_string(),
        policy.gap_us().to_string(),
    ]
}

/// When a run with this record in `rate:runs` joined, if it is in the line of `key`.
pub(crate) fn joined_at(record: &str, key: &str) -> Option<DateTime<Utc>> {
    let mut fields = record.splitn(5, '\x1f');
    let since = fields.nth(3)?;
    (fields.next()? == key).then(|| since.parse().ok().map(time))?
}

fn number<T: std::str::FromStr>(row: &[String], column: usize) -> RustvelloResult<T> {
    let value = text(row, column)?;
    value.parse().map_err(|_| malformed("number", value))
}

fn text(row: &[String], column: usize) -> RustvelloResult<&str> {
    row.get(column)
        .map(String::as_str)
        .ok_or_else(|| malformed("row", &row.join(" ")))
}

fn read_policy(row: &[String], column: usize) -> RustvelloResult<RatePolicy> {
    let limit = text(row, column)?;
    let burst = number(row, column + 1)?;
    limit
        .parse::<RateLimit>()
        .and_then(|limit| RatePolicy::new(limit, Some(burst)))
        .map_err(|_| malformed("limit", limit))
}

/// A row of [`ROWS`].
fn read_row(row: &[String]) -> RustvelloResult<RateRow> {
    let counted = row.get(7..).unwrap_or_default();
    Ok(RateRow {
        key: read_key(text(row, 0)?)?,
        label: text(row, 1)?.to_owned(),
        policy: read_policy(row, 2)?,
        state: RateState {
            next_at: number(row, 4)?,
            called: number(row, 5)?,
            waiting: number(row, 6)?,
        },
        counted: counted
            .chunks(2)
            .map(|pair| Ok((number(pair, 0)?, number(pair, 1)?)))
            .collect::<RustvelloResult<_>>()?,
    })
}

/// A row of [`WAITS`].
fn read_wait(row: &[String]) -> RustvelloResult<RateWait> {
    let due = match text(row, 5)? {
        "" => None,
        _ => Some(time(number(row, 5)?)),
    };
    Ok(RateWait::new(
        InvocationId::from_string(text(row, 0)?),
        read_key(text(row, 1)?)?,
        read_policy(row, 3)?,
        time(number(row, 2)?),
        due,
    )
    .with_label(text(row, 6)?))
}

/// Remove the runs in the lines of one task, or of all, from their queues.
/// `next_at` stays: a purge allows no extra start.
pub(crate) async fn empty_lines(pool: &RedisPool, task_id: Option<&TaskId>) -> RustvelloResult<()> {
    let keys = task_id.map_or_else(
        || "rate:backlog".to_owned(),
        |task| format!("rate:keys:{task}"),
    );
    let script = line_script(EMPTY);
    let mut conn = pool.conn().await?;
    loop {
        let more: i64 = script
            .arg(pool.prefix())
            .arg(&keys)
            .arg(RATE_MAINTENANCE_BATCH)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        if more == 0 {
            return Ok(());
        }
    }
}

/// Everything outside the claim. The publication takes the starts and keeps the
/// line, so the first three methods of the port stay unsupported.
pub(crate) struct RedisRateLimits {
    pool: Arc<RedisPool>,
}

impl RedisRateLimits {
    pub(crate) fn new(pool: Arc<RedisPool>) -> Self {
        Self { pool }
    }

    /// The views of the keys that `arguments` of [`ROWS`] name.
    async fn views(
        &self,
        arguments: &[String],
        with_starts: bool,
    ) -> RustvelloResult<Vec<RateLimitView>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| line_script(ROWS));
        let mut conn = self.pool.conn().await?;
        let rows: Vec<Vec<String>> = SCRIPT
            .arg(self.pool.prefix())
            .arg(arguments)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        let Some((now, rows)) = rows.split_first() else {
            return Ok(Vec::new());
        };
        let now = number(now, 0)?;
        rows.iter()
            .map(|row| Ok(RateLimitView::new(read_row(row)?, now, with_starts)))
            .collect()
    }
}

#[async_trait]
impl RateLimitStore for RedisRateLimits {
    async fn lines(&self, after: Option<&RateKey>, limit: usize) -> RustvelloResult<Vec<RateKey>> {
        let first = after.map_or_else(|| "-".to_owned(), |key| format!("({}", key_text(key)));
        let mut conn = self.pool.conn().await?;
        let keys: Vec<String> = redis::cmd("ZRANGEBYLEX")
            .arg(format!("{}rate:lines", self.pool.prefix()))
            .arg(first)
            .arg("+")
            .arg("LIMIT")
            .arg(0)
            .arg(limit)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        keys.iter().map(|key| read_key(key)).collect()
    }

    async fn repair_line(
        &self,
        key: &RateKey,
        policy: Option<RatePolicy>,
    ) -> RustvelloResult<Vec<RateCall>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| line_script(REPAIR));
        static WITHOUT_LIMIT: LazyLock<redis::Script> = LazyLock::new(|| line_script(DISSOLVE));
        let mut conn = self.pool.conn().await?;
        let done = if let Some(policy) = policy {
            // As in a stored status record.
            let ready: Vec<String> = InvocationStatus::available_for_run_statuses()
                .iter()
                .map(|status| format!("{status:?}"))
                .collect();
            SCRIPT
                .arg(self.pool.prefix())
                .arg(key_text(key))
                .arg(policy_args("", policy))
                .arg(RATE_MAINTENANCE_BATCH)
                .arg(ready)
                .invoke_async::<()>(&mut conn)
                .await
        } else {
            WITHOUT_LIMIT
                .arg(self.pool.prefix())
                .arg(key_text(key))
                .arg(RATE_MAINTENANCE_BATCH)
                .invoke_async::<()>(&mut conn)
                .await
        };
        done.map_err(redis_err)?;
        Ok(Vec::new())
    }

    /// Only keys: Redis lets the counted starts expire itself.
    async fn forget_idle(&self, idle: Duration, limit: usize) -> RustvelloResult<usize> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| line_script(FORGET));
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(micros(idle))
            .arg(limit)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn list_rate_limits(&self, query: &RateLimitQuery) -> RustvelloResult<RateLimitPage> {
        let size = query.page_size();
        let keys = query.task_id.as_ref().map_or_else(
            || "rate:backlog".to_owned(),
            |task| format!("rate:keys:{task}"),
        );
        let first = i64::try_from(query.offset).unwrap_or(i64::MAX);
        // One row more than the page.
        let last = first.saturating_add(size as i64);
        let views = self
            .views(&[keys, first.to_string(), last.to_string()], false)
            .await?;
        Ok(RateLimitPage::new(views, size))
    }

    async fn get_rate_limit(&self, key: &RateKey) -> RustvelloResult<Option<RateLimitView>> {
        let views = self.views(&[String::new(), key_text(key)], true).await?;
        Ok(views.into_iter().next())
    }

    async fn rate_waits(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<RateWait>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| line_script(WAITS));
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
        let mut conn = self.pool.conn().await?;
        let waits: Vec<Vec<String>> = SCRIPT
            .arg(self.pool.prefix())
            .arg(ids)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        waits.iter().map(|row| read_wait(row)).collect()
    }

    async fn waiting_by_task(&self, limit: usize) -> RustvelloResult<Vec<(TaskId, u64)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let last = i64::try_from(limit - 1).unwrap_or(i64::MAX);
        let mut conn = self.pool.conn().await?;
        let tasks: Vec<(String, f64)> = redis::cmd("ZRANGE")
            .arg(format!("{}rate:tasks", self.pool.prefix()))
            .arg(0)
            .arg(last)
            .arg("WITHSCORES")
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        tasks
            .iter()
            .map(|(task, score)| Ok((read_task(task)?, -score as u64)))
            .collect()
    }

    async fn age_for_testing(&self, key: &RateKey, by: Duration) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        line_script(AGE)
            .arg(self.pool.prefix())
            .arg(key_text(key))
            .arg(micros(by))
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_core::rate::RATE_WINDOWS;

    #[test]
    fn the_scripts_know_the_number_of_periods() {
        assert!(LINE_LUA.contains(&format!("local RATE_WINDOWS = {RATE_WINDOWS}\n")));
    }

    /// What a start runs reads no set from end to end.
    #[test]
    fn a_start_reads_no_whole_line() {
        for script in [LINE_LUA, CLAIM_LUA] {
            assert!(!script.contains("0, -1"));
        }
    }

    #[test]
    fn a_key_is_read_back_from_its_name() {
        for key in ["", "0a1b"] {
            let key = RateKey::new(TaskId::new("shop.mail", "send"), key);
            assert_eq!(read_key(&key_text(&key)).unwrap(), key);
        }
        assert!(read_key("rust::shop.send").is_err());
    }

    #[test]
    fn a_record_tells_when_its_run_joined() {
        let record = "0001:id\x1fdefault\x1f2.5\x1f1800000000123456\x1frust::shop.send\x1fk1";
        let since = joined_at(record, "rust::shop.send\x1fk1").unwrap();
        assert_eq!(since.timestamp_micros(), 1_800_000_000_123_456);
        assert_eq!(joined_at(record, "rust::shop.send\x1fk2"), None);
        assert_eq!(joined_at("", "rust::shop.send\x1fk1"), None);
    }
}
