use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_trait::async_trait;
use chrono::DateTime;

use rustvello_core::broker::{
    validate_routing, Broker, DeliveredRun, Delivery, QueuedRun, DEFAULT_QUEUE,
};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::connection::{delete_all, redis_err, RedisPool};
use crate::failpoints::boundary;
use crate::lists::{decode, LISTS_LUA};
use crate::orchestrator::rate::{self, LINE_LUA};

/// Most due delayed entries that one script promotes. The rest are promoted by the
/// next claims, and a count that needs all of them asks again.
const PROMOTE_BATCH: u32 = 1_000;

/// Longest delay kept exactly: due times stay below 2^53 milliseconds, the
/// largest integer a Lua number holds without rounding.
const MAX_DELAY_MS: u64 = 1 << 52;

/// Lua helpers shared by the broker and publication scripts.
///
/// Every queued invocation lives in exactly one of three places, indexed by
/// invocation id:
///
/// - **queued**: `broker:queue:<queue>\x1f<language>` (sorted set scored by priority, so
///   that a worker never reads what only another language can run) and
///   `broker:metadata:<queue>` (member to task id), indexed by
///   `broker:queued_by_inv`. `broker:by_task:<queue>` counts them per task, and
///   `broker:waited:<queue>\x1f<language>` has once more those that somebody waits for;
/// - **leased**: delivered to a worker under a delivery lease
///   (`broker:leases`, `broker:lease_payload`), indexed by
///   `broker:leased_by_inv`;
/// - **delayed**: `broker:delayed:<queue>` (sorted set scored by the due time
///   in milliseconds of the Redis server clock) and `broker:delayed_meta:<queue>`
///   (member to `priority \31 task id`), indexed by `broker:delayed_by_inv`.
///
/// A delayed entry keeps the member (and so the routing sequence) it was given
/// when it was routed. Once due, it is moved into the queue with its priority,
/// so due entries are delivered in the same priority-then-FIFO order as
/// entries routed without a delay. All three places count towards the queue
/// admission limit (`broker:count`), as do the runs that wait for their rate
/// ([`crate::orchestrator::rate`]), which are in none of them. `broker:queues` names
/// every queue that was used since the last purge.
pub(crate) const BROKER_LUA: &str = r#"
-- Most lines that one script looks at: Redis serves nobody else meanwhile. The caller
-- asks again for more.
local LOOKS = 1000

local function server_now_us()
    local now = redis.call('TIME')
    return tonumber(now[1]) * 1000000 + tonumber(now[2])
end

local function server_now_ms()
    return math.floor(server_now_us() / 1000)
end

-- Lua itself writes only 14 digits of a number.
local function whole(number)
    return string.format('%.0f', number)
end

local function split_once(value)
    local split = string.find(value, '\31', 1, true)
    return string.sub(value, 1, split - 1), string.sub(value, split + 1)
end

local function split_all(value)
    local fields = {}
    for field in string.gmatch(value .. '\31', '([^\31]*)\31') do table.insert(fields, field) end
    return fields
end

-- A member is `<19 digits>:<id>`: 2^63 - 1 minus the sequence, so that of two
-- members with one priority the older one is larger. In two halves, because a
-- Lua number is exact to 2^53 only.
local function new_member(p, id)
    local sequence = redis.call('INCR', p .. 'broker:sequence')
    local high = 9223372036 - math.floor(sequence / 1000000000)
    local low = 854775807 - sequence % 1000000000
    if low < 0 then high, low = high - 1, low + 1000000000 end
    return string.format('%010.0f%09.0f:%s', high, low, id)
end

local function entry_id(member)
    return string.sub(member, string.find(member, ':', 1, true) + 1)
end

-- What tells the entries of one run apart: the digits in front of its member.
local function entry_number(member)
    return string.sub(member, 1, 19)
end

local function add_count(p, change)
    if change == 0 then return end
    local count = tonumber(redis.call('GET', p .. 'broker:count') or '0')
    redis.call('SET', p .. 'broker:count', math.max(0, count + change))
end

local function is_full(p, limit)
    return tonumber(redis.call('GET', p .. 'broker:count') or '0') >= tonumber(limit)
end

-- Of a task, by its id. An entry without a task is for Rust.
local function language_of(task)
    return string.match(task, '^(%a+)::') or 'rust'
end

local function queue_key(p, queue, language)
    return p .. 'broker:queue:' .. queue .. '\31' .. language
end

local function waited_key(p, queue, language)
    return p .. 'broker:waited:' .. queue .. '\31' .. language
end

-- The task of a queued entry, or an empty text.
local function task_of(p, queue, member)
    return redis.call('HGET', p .. 'broker:metadata:' .. queue, member) or ''
end

-- Where a run is queued, leased or delayed; `due` (ms) only if it is delayed.
local function find_entry(p, id)
    local queued = redis.call('HGET', p .. 'broker:queued_by_inv', id)
    if queued then
        local queue, member = split_once(queued)
        local key = queue_key(p, queue, language_of(task_of(p, queue, member)))
        local priority = redis.call('ZSCORE', key, member) or '0'
        return {queue = queue, member = member, priority = priority}
    end
    local leased = redis.call('HGET', p .. 'broker:leased_by_inv', id)
    if leased then
        local payload = redis.call('HGET', p .. 'broker:lease_payload', leased)
        if not payload then return nil end
        local field = split_all(payload)
        return {queue = field[2], member = leased, priority = field[5]}
    end
    local delayed = redis.call('HGET', p .. 'broker:delayed_by_inv', id)
    if delayed then
        local queue, member = split_once(delayed)
        local meta = redis.call('HGET', p .. 'broker:delayed_meta:' .. queue, member)
        local due = redis.call('ZSCORE', p .. 'broker:delayed:' .. queue, member)
        if not meta or not due then return nil end
        local priority = split_once(meta)
        return {queue = queue, member = member, priority = priority, due = tonumber(due)}
    end
    return nil
end

-- Take an entry out of a queue. Returns its task and its priority.
local function dequeue(p, id, queue, member)
    local task = task_of(p, queue, member)
    local language = language_of(task)
    local key = queue_key(p, queue, language)
    local priority = redis.call('ZSCORE', key, member) or '0'
    if redis.call('ZREM', key, member) == 1 then
        local tasks = p .. 'broker:by_task:' .. queue
        if redis.call('HINCRBY', tasks, task, -1) <= 0 then redis.call('HDEL', tasks, task) end
    end
    redis.call('HDEL', p .. 'broker:metadata:' .. queue, member)
    redis.call('HDEL', p .. 'broker:queued_by_inv', id)
    redis.call('ZREM', waited_key(p, queue, language), member)
    return task, priority
end

-- Remove a queued, leased or delayed entry. Returns whether there was one.
local function remove_entry(p, id)
    local queued = redis.call('HGET', p .. 'broker:queued_by_inv', id)
    if queued then
        local queue, member = split_once(queued)
        dequeue(p, id, queue, member)
    end
    local leased = redis.call('HGET', p .. 'broker:leased_by_inv', id)
    if leased then
        redis.call('ZREM', p .. 'broker:leases', leased)
        redis.call('HDEL', p .. 'broker:lease_payload', leased)
        redis.call('HDEL', p .. 'broker:leased_by_inv', id)
    end
    local delayed = redis.call('HGET', p .. 'broker:delayed_by_inv', id)
    if delayed then
        local queue, member = split_once(delayed)
        redis.call('ZREM', p .. 'broker:delayed:' .. queue, member)
        redis.call('HDEL', p .. 'broker:delayed_meta:' .. queue, member)
        redis.call('HDEL', p .. 'broker:delayed_by_inv', id)
    end
    return (queued or leased or delayed) and true or false
end

local function enqueue(p, id, queue, member, priority, task)
    local language = language_of(task)
    if redis.call('ZADD', queue_key(p, queue, language), priority, member) == 1 then
        redis.call('HINCRBY', p .. 'broker:by_task:' .. queue, task, 1)
    end
    redis.call('HSET', p .. 'broker:metadata:' .. queue, member, task)
    redis.call('HSET', p .. 'broker:queued_by_inv', id, queue .. '\31' .. member)
    redis.call('SADD', p .. 'broker:queues', queue)
    if redis.call('EXISTS', p .. 'orch:waiters:' .. id) == 1 then
        redis.call('ZADD', waited_key(p, queue, language), priority, member)
    end
end

-- Somebody waits for a run: a queue hands it out before the others.
local function mark_waited(p, id)
    redis.call('ZADD', p .. 'orch:waited_for', 0, id)
    local queued = redis.call('HGET', p .. 'broker:queued_by_inv', id)
    if not queued then return end
    local queue, member = split_once(queued)
    local language = language_of(task_of(p, queue, member))
    local priority = redis.call('ZSCORE', queue_key(p, queue, language), member)
    if priority then redis.call('ZADD', waited_key(p, queue, language), priority, member) end
end

-- Nobody waits for it any more.
local function unmark_waited(p, id)
    redis.call('ZREM', p .. 'orch:waited_for', id)
    local queued = redis.call('HGET', p .. 'broker:queued_by_inv', id)
    if not queued then return end
    local queue, member = split_once(queued)
    local language = language_of(task_of(p, queue, member))
    redis.call('ZREM', waited_key(p, queue, language), member)
end

local function enqueue_due(p, id, queue, member, priority, task, due_ms)
    redis.call('ZADD', p .. 'broker:delayed:' .. queue, due_ms, member)
    redis.call('HSET', p .. 'broker:delayed_meta:' .. queue, member, priority .. '\31' .. task)
    redis.call('HSET', p .. 'broker:delayed_by_inv', id, queue .. '\31' .. member)
    redis.call('SADD', p .. 'broker:queues', queue)
end

-- Queue a run after `delay_ms`, or now if that is empty.
local function enqueue_after(p, id, queue, member, priority, task, delay_ms)
    if delay_ms == '' then
        enqueue(p, id, queue, member, priority, task)
    else
        local due = server_now_ms() + tonumber(delay_ms)
        enqueue_due(p, id, queue, member, priority, task, due)
    end
end

local function promote(p, queue, member)
    local delayed_key = p .. 'broker:delayed:' .. queue
    local meta_key = p .. 'broker:delayed_meta:' .. queue
    local meta = redis.call('HGET', meta_key, member)
    local id = entry_id(member)
    if meta and redis.call('HGET', p .. 'broker:delayed_by_inv', id) == queue .. '\31' .. member then
        local priority, task = split_once(meta)
        redis.call('HDEL', p .. 'broker:delayed_by_inv', id)
        enqueue(p, id, queue, member, priority, task)
    end
    redis.call('ZREM', delayed_key, member)
    redis.call('HDEL', meta_key, member)
end

local function promote_due(p, queue, limit)
    local delayed_key = p .. 'broker:delayed:' .. queue
    local due = redis.call('ZRANGEBYSCORE', delayed_key, '-inf', server_now_ms(), 'LIMIT', 0, limit)
    for _, member in ipairs(due) do promote(p, queue, member) end
    return #due
end
"#;

/// Lua helpers of the scripts that hand out entries, after [`BROKER_LUA`]. A lease ends
/// at a time in milliseconds on the clock of the server.
const DELIVERY_LUA: &str = r#"
-- Back into their queue; with very many at once, the rest at the next look.
local function restore_expired(p)
    local leases_key, payload_key = p .. 'broker:leases', p .. 'broker:lease_payload'
    local expired = redis.call('ZRANGEBYSCORE', leases_key, '-inf', server_now_ms(),
        'LIMIT', 0, 1000)
    for _, member in ipairs(expired) do
        local payload = redis.call('HGET', payload_key, member)
        redis.call('ZREM', leases_key, member)
        redis.call('HDEL', payload_key, member)
        if payload then
            -- id, queue, member, task (empty: none), priority
            local fields = split_all(payload)
            if #fields == 5 and redis.call('HGET', p .. 'broker:leased_by_inv', fields[1]) == member then
                redis.call('HDEL', p .. 'broker:leased_by_inv', fields[1])
                enqueue(p, fields[1], fields[2], fields[3], fields[5], fields[4])
            end
        end
    end
end

-- The first entry of the list `key` of this queue if it comes before `best`, else `best`.
local function first_of(best, queue, key)
    local first = redis.call('ZREVRANGE', key, 0, 0, 'WITHSCORES')
    if not first[1] then return best end
    local member, score = first[1], tonumber(first[2])
    if best and (score < best.score or (score == best.score and member < best.member)) then
        return best
    end
    return {queue = queue, member = member, score = score}
end

-- Move an entry from its queue to the worker, for `lease_ms`. Returns its run, and what
-- names the entry.
local function lease(p, queue, member, lease_ms)
    local id = entry_id(member)
    local task, priority = dequeue(p, id, queue, member)
    redis.call('ZADD', p .. 'broker:leases', server_now_ms() + tonumber(lease_ms), member)
    redis.call('HSET', p .. 'broker:lease_payload', member,
        id .. '\31' .. queue .. '\31' .. member .. '\31' .. task .. '\31' .. priority)
    redis.call('HSET', p .. 'broker:leased_by_inv', id, member)
    return id, entry_number(member)
end
"#;

/// Lease the first entry of a queue. ARGV: prefix, queue, the lease (ms),
/// [`PROMOTE_BATCH`], then the languages it may have.
const POP_LUA: &str = r#"
local p, queue, best = ARGV[1], ARGV[2], nil
promote_due(p, queue, tonumber(ARGV[4]))
restore_expired(p)
for n = 5, #ARGV do best = first_of(best, queue, queue_key(p, queue, ARGV[n])) end
if not best then return nil end
return {lease(p, queue, best.member, ARGV[3])}
"#;

/// Lease the first entry of one task. ARGV: prefix, queue, the lease (ms),
/// [`PROMOTE_BATCH`], the task, then score and member of the entry to go on behind, or
/// empty. Returns 1 with the run and what names the entry, 0 with the place to go on
/// behind, or nothing.
const POP_TASK_LUA: &str = r#"
local p, queue, task = ARGV[1], ARGV[2], ARGV[5]
if ARGV[6] == '' then
    promote_due(p, queue, tonumber(ARGV[4]))
    restore_expired(p)
end
if redis.call('HEXISTS', p .. 'broker:by_task:' .. queue, task) == 0 then return nil end
local found = page_after(queue_key(p, queue, language_of(task)), ARGV[6], ARGV[7], LOOKS, true)
for n = 1, #found, 2 do
    if task_of(p, queue, found[n]) == task then return {1, lease(p, queue, found[n], ARGV[3])} end
end
if #found < 2 * LOOKS then return nil end
return {0, found[#found], found[#found - 1]}
"#;

/// Body of [`Broker::queued_runs`]. ARGV: prefix, then the runs. Returns of each that has an
/// entry its number among them, and the entry; a due time only if it is delayed.
const ENTRIES_LUA: &str = r#"
local found = {}
for n = 2, #ARGV do
    local entry = find_entry(ARGV[1], ARGV[n])
    if entry then
        table.insert(found, {n - 1, entry_number(entry.member), entry.queue,
            tostring(entry.priority), entry.due or false})
    end
end
return found
"#;

/// Body of [`Broker::next_delivery`]. ARGV: prefix, language, the lease (ms),
/// [`PROMOTE_BATCH`], then the queues. Returns the run and what names its entry, then
/// what this Redis has of the run: itself, its call, and its retries.
const NEXT_LUA: &str = r#"
local p, language = ARGV[1], ARGV[2]
restore_expired(p)
local best = nil
for n = 5, #ARGV do
    promote_due(p, ARGV[n], tonumber(ARGV[4]))
    best = first_of(best, ARGV[n], waited_key(p, ARGV[n], language))
end
for n = 5, #ARGV do
    if best then break end
    best = first_of(nil, ARGV[n], queue_key(p, ARGV[n], language))
end
if not best then return nil end
local id, number = lease(p, best.queue, best.member, ARGV[3])
local call = redis.call('HGET', p .. 'orch:run:' .. id, 'call') or ''
return {id, number, redis.call('GET', p .. 'state:inv:' .. id),
    redis.call('GET', p .. 'state:call:' .. call), redis.call('GET', p .. 'orch:retries:' .. id)}
"#;

/// Body of [`Broker::deliver_waited`]: ARGV has the prefix, the language, the lease
/// (ms), the number of queues, the queues, then the ids. It looks each id up, and reads
/// no queue.
const DELIVER_WAITED_LUA: &str = r#"
local p, language = ARGV[1], ARGV[2]
local first_id = 5 + tonumber(ARGV[4])
local wanted = {}
for n = 5, first_id - 1 do wanted[ARGV[n]] = true end
restore_expired(p)
local server_now, best = server_now_ms(), nil
for n = first_id, #ARGV do
    local id = ARGV[n]
    local place = redis.call('HGET', p .. 'broker:queued_by_inv', id)
    if not place then
        local delayed = redis.call('HGET', p .. 'broker:delayed_by_inv', id)
        if delayed then
            local queue, member = split_once(delayed)
            local due = redis.call('ZSCORE', p .. 'broker:delayed:' .. queue, member)
            if wanted[queue] and due and tonumber(due) <= server_now then
                promote(p, queue, member)
                place = delayed
            end
        end
    end
    if place then
        local queue, member = split_once(place)
        if wanted[queue] then
            -- Nothing for a run of another language.
            local priority = redis.call('ZSCORE', queue_key(p, queue, language), member)
            if priority then
                local score = tonumber(priority)
                if not best or score > best.score or (score == best.score and member > best.member) then
                    best = {queue = queue, member = member, score = score}
                end
            end
        end
    end
end
if not best then return nil end
return {lease(p, best.queue, best.member, ARGV[3])}
"#;

/// ARGV: prefix, [`PROMOTE_BATCH`], a task or empty for all, then the queues, or none
/// for all of them. Due entries count as queued: all of them are counted where they are,
/// those of one task only once they are queued. Returns -1 when more are due than one
/// script moves; the caller asks again.
const COUNT_LUA: &str = r#"
local p, batch, task = ARGV[1], tonumber(ARGV[2]), ARGV[3]
local queues, count = {}, 0
for n = 4, #ARGV do table.insert(queues, ARGV[n]) end
-- short: one name per queue.
if #queues == 0 then queues = redis.call('SMEMBERS', p .. 'broker:queues') end
for _, queue in ipairs(queues) do
    if task == '' then
        count = count + redis.call('HLEN', p .. 'broker:metadata:' .. queue)
            + redis.call('ZCOUNT', p .. 'broker:delayed:' .. queue, '-inf', server_now_ms())
    else
        batch = batch - promote_due(p, queue, batch)
        if batch <= 0 then return -1 end
        count = count + tonumber(redis.call('HGET', p .. 'broker:by_task:' .. queue, task) or '0')
    end
end
return count
"#;

/// Remove the entries of one task. It walks the entries of all tasks, about 1,000 per
/// call: only a purge asks. ARGV: prefix, task, then the number of an index below and
/// the place in it. Returns the next two; after the last index, the number is 4.
const PURGE_TASK_LUA: &str = r#"
local p, task = ARGV[1], ARGV[2]
local index = {'broker:queued_by_inv', 'broker:delayed_by_inv', 'broker:leased_by_inv'}
local which, cursor = tonumber(ARGV[3]), ARGV[4]
local step = redis.call('HSCAN', p .. index[which], cursor, 'COUNT', 1000)
local removed = 0
for n = 1, #step[2], 2 do
    local id, place = step[2][n], step[2][n + 1]
    local found = nil
    if which == 1 then
        local queue, member = split_once(place)
        found = redis.call('HGET', p .. 'broker:metadata:' .. queue, member)
    elseif which == 2 then
        local queue, member = split_once(place)
        local meta = redis.call('HGET', p .. 'broker:delayed_meta:' .. queue, member)
        if meta then
            local _, of = split_once(meta)
            found = of
        end
    else
        local payload = redis.call('HGET', p .. 'broker:lease_payload', place)
        if payload then found = split_all(payload)[4] end
    end
    if found == task and remove_entry(p, id) then removed = removed + 1 end
end
add_count(p, 0 - removed)
if step[1] ~= '0' then return {which, step[1]} end
return {which + 1, '0'}
"#;

/// Remove the entry of a run that a worker still has under this number. ARGV: prefix,
/// id, number.
const SETTLE_LUA: &str = r#"
local p, id = ARGV[1], ARGV[2]
local leased = redis.call('HGET', p .. 'broker:leased_by_inv', id)
if leased and entry_number(leased) == ARGV[3] and remove_entry(p, id) then add_count(p, -1) end
"#;

/// Build a script from [`BROKER_LUA`] followed by `body`.
pub(crate) fn broker_script(body: &str) -> redis::Script {
    redis::Script::new(&[BROKER_LUA, body].concat())
}

/// The same for a script that reads or changes a list, with [`LISTS_LUA`].
pub(crate) fn list_script(body: &str) -> redis::Script {
    broker_script(&[LISTS_LUA, body].concat())
}

/// The same for a script that removes entries or changes a line, with
/// [`LINE_LUA`].
pub(crate) fn line_script(body: &str) -> redis::Script {
    list_script(&[LINE_LUA, body].concat())
}

/// The same for a script that hands out entries, with [`DELIVERY_LUA`].
fn delivery_script(body: &str) -> redis::Script {
    list_script(&[DELIVERY_LUA, body].concat())
}

/// The entry that a script has leased to this worker: its run, and its number.
async fn delivered(leased: Option<(String, String)>) -> RustvelloResult<Option<Delivery>> {
    let Some((id, number)) = leased else {
        return Ok(None);
    };
    boundary("delivery.after_commit", &id).await?;
    let number = number.parse().map_err(|_| RustvelloError::Serialization {
        message: format!("queue entry of {id}: invalid number {number:?}"),
    })?;
    let id = InvocationId::from_string(id);
    Ok(Some(Delivery::new(id, Some(number))))
}

/// An entry as the scripts name it ([`Delivery::entry`]).
pub(crate) fn entry_text(entry: i64) -> String {
    format!("{entry:019}")
}

/// Delay in whole milliseconds, capped at [`MAX_DELAY_MS`].
pub(crate) fn delay_millis(delay: Duration) -> u64 {
    u64::try_from(delay.as_millis())
        .unwrap_or(u64::MAX)
        .min(MAX_DELAY_MS)
}

/// Redis broker backed by one priority sorted set per logical queue.
///
/// Delayed deliveries ([`Broker::route_invocation_after`]) wait in a
/// per-queue sorted set (`broker:delayed:<queue>`) scored by their due time
/// on the Redis server clock. Every claim first moves the due entries of the
/// queues it reads into the normal queue, in the same script, so a delayed entry
/// is invisible until due and then delivered once. Claims never SCAN: their cost
/// does not grow with history, nor with what waits for another language.
#[non_exhaustive]
pub struct RedisBroker {
    pool: Arc<RedisPool>,
}

impl RedisBroker {
    pub fn new(pool: Arc<RedisPool>) -> Self {
        Self { pool }
    }

    /// Queue an invocation now (`delay` is `None`) or after `delay`.
    ///
    /// Replaces any queued, leased or delayed entry of the same invocation, and
    /// its place in the line of a rate limit.
    async fn route_entry(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
        delay: Option<Duration>,
    ) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
            line_script(
                r#"
            local p, id = ARGV[1], ARGV[2]
            if is_full(p, ARGV[6]) and not has_entry(p, id) then return 0 end
            if not forget_entry(p, id) then add_count(p, 1) end
            enqueue_after(p, id, ARGV[3], new_member(p, id), ARGV[5], ARGV[4], ARGV[7])
            return 1
            "#,
            )
        });
        validate_routing(queue_name, priority)?;
        let mut conn = self.pool.conn().await?;
        let task_id = task_id.map_or_else(String::new, ToString::to_string);
        let delay_ms = delay.map_or_else(String::new, |delay| delay_millis(delay).to_string());
        let accepted: i32 = SCRIPT
            .arg(self.pool.prefix())
            .arg(invocation_id.as_str())
            .arg(queue_name)
            .arg(task_id)
            .arg(priority)
            .arg(self.pool.options.max_queue_rows)
            .arg(delay_ms)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        if accepted == 1 {
            Ok(())
        } else {
            Err(RustvelloError::Configuration {
                message: "Redis queue admission capacity reached".into(),
            })
        }
    }

    /// Lease the first entry of a queue that is for one of `languages`.
    async fn pop(
        &self,
        queue_name: &str,
        languages: &[TaskLanguage],
    ) -> RustvelloResult<Option<Delivery>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| delivery_script(POP_LUA));
        validate_routing(queue_name, 0.0)?;
        let languages: Vec<&str> = languages
            .iter()
            .copied()
            .map(TaskLanguage::as_str)
            .collect();
        let mut conn = self.pool.conn().await?;
        let leased: Option<(String, String)> = SCRIPT
            .arg(self.pool.prefix())
            .arg(queue_name)
            .arg(self.pool.options.delivery_lease_ms)
            .arg(PROMOTE_BATCH)
            .arg(languages)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        delivered(leased).await
    }

    /// Lease the first entry of one task. No list has them alone, so this walks the
    /// queue, a stretch per script.
    async fn pop_task(
        &self,
        queue_name: &str,
        task_id: &TaskId,
    ) -> RustvelloResult<Option<Delivery>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| delivery_script(POP_TASK_LUA));
        validate_routing(queue_name, 0.0)?;
        let task_id = task_id.to_string();
        let mut behind = (String::new(), String::new());
        let mut conn = self.pool.conn().await?;
        loop {
            let found: Option<(i32, String, String)> = SCRIPT
                .arg(self.pool.prefix())
                .arg(queue_name)
                .arg(self.pool.options.delivery_lease_ms)
                .arg(PROMOTE_BATCH)
                .arg(&task_id)
                .arg(&behind.0)
                .arg(&behind.1)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            match found {
                Some((0, score, member)) => behind = (score, member),
                Some((_, id, number)) => return delivered(Some((id, number))).await,
                None => return Ok(None),
            }
        }
    }
}

#[async_trait]
impl Broker for RedisBroker {
    fn backend_name(&self) -> &'static str {
        "Redis"
    }

    fn publication_domain(&self) -> Option<rustvello_core::publication::PublicationDomain> {
        Some(Arc::clone(&self.pool.domain))
    }

    async fn route_invocation_with_options(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
    ) -> RustvelloResult<()> {
        self.route_entry(invocation_id, task_id, queue_name, priority, None)
            .await
    }

    fn supports_delayed_delivery(&self) -> bool {
        true
    }

    /// The entry waits in the queue's delayed set, scored by its due time on
    /// the Redis server clock, so worker clocks and restarts do not matter.
    /// It replaces any queued, leased or delayed entry of the invocation.
    async fn route_invocation_after(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
        delay: Duration,
    ) -> RustvelloResult<()> {
        self.route_entry(invocation_id, task_id, queue_name, priority, Some(delay))
            .await
    }

    async fn route_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        self.route_invocation_with_options(invocation_id, None, DEFAULT_QUEUE, 0.0)
            .await
    }

    async fn route_invocation_for_task(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
    ) -> RustvelloResult<()> {
        self.route_invocation_with_options(invocation_id, Some(task_id), DEFAULT_QUEUE, 0.0)
            .await
    }

    async fn retrieve_invocation_from_queue(
        &self,
        queue_name: &str,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        let delivery = match task_id {
            Some(task_id) => self.pop_task(queue_name, task_id).await?,
            None => self.pop(queue_name, &TaskLanguage::ALL).await?,
        };
        Ok(delivery.map(|delivery| delivery.invocation_id))
    }

    async fn retrieve_invocation(
        &self,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.retrieve_invocation_from_queue(DEFAULT_QUEUE, task_id)
            .await
    }

    async fn retrieve_invocation_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<InvocationId>> {
        let delivery = self
            .deliver_for_language_from_queue(language, queue_name)
            .await?;
        Ok(delivery.map(|delivery| delivery.invocation_id))
    }

    async fn deliver_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<Delivery>> {
        self.pop(queue_name, &[language]).await
    }

    /// Removes the entry only while a worker has it under this number: a run that was
    /// queued again since has another one.
    async fn settle(&self, invocation_id: &InvocationId, entry: i64) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| broker_script(SETTLE_LUA));
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(invocation_id.as_str())
            .arg(entry_text(entry))
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn forget_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
            line_script("if forget_entry(ARGV[1], ARGV[2]) then add_count(ARGV[1], -1) end")
        });
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(invocation_id.as_str())
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    fn picks_next(&self) -> bool {
        true
    }

    /// One script for all queues. Those that somebody waits for are in lists of their
    /// own, per queue and language, so it reads the first of each.
    async fn next_delivery(
        &self,
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| delivery_script(NEXT_LUA));
        for queue_name in queues {
            validate_routing(queue_name, 0.0)?;
        }
        if queues.is_empty() {
            return Ok(None);
        }
        let mut conn = self.pool.conn().await?;
        let next: Option<NextRow> = SCRIPT
            .arg(self.pool.prefix())
            .arg(language.as_str())
            .arg(self.pool.options.delivery_lease_ms)
            .arg(PROMOTE_BATCH)
            .arg(queues)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        let Some((id, number, invocation, call, retries)) = next else {
            return Ok(None);
        };
        let run = delivered_run(invocation.as_deref(), call.as_deref(), retries);
        let delivery = delivered(Some((id, number))).await?;
        Ok(delivery.map(|delivery| match run {
            Some(run) => delivery.with_run(run),
            None => delivery,
        }))
    }

    fn delivers_waited(&self) -> bool {
        true
    }

    /// Looks each id up in one script. A due entry that is still in the delayed
    /// set counts as queued.
    async fn deliver_waited(
        &self,
        ids: &[InvocationId],
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        for queue_name in queues {
            validate_routing(queue_name, 0.0)?;
        }
        if ids.is_empty() || queues.is_empty() {
            return Ok(None);
        }
        let ids: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
        static SCRIPT: LazyLock<redis::Script> =
            LazyLock::new(|| delivery_script(DELIVER_WAITED_LUA));
        let mut conn = self.pool.conn().await?;
        let leased: Option<(String, String)> = SCRIPT
            .arg(self.pool.prefix())
            .arg(language.as_str())
            .arg(self.pool.options.delivery_lease_ms)
            .arg(queues.len())
            .arg(queues)
            .arg(ids)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        delivered(leased).await
    }

    async fn retrieve_invocation_for_language(
        &self,
        language: TaskLanguage,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.retrieve_invocation_for_language_from_queue(language, DEFAULT_QUEUE)
            .await
    }

    async fn queued_runs(&self, ids: &[InvocationId]) -> RustvelloResult<Option<Vec<QueuedRun>>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| broker_script(ENTRIES_LUA));
        let names: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
        let mut conn = self.pool.conn().await?;
        let found: Vec<(usize, String, String, f64, Option<i64>)> = SCRIPT
            .arg(self.pool.prefix())
            .arg(names)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        let runs = found.into_iter().map(|(at, number, queue, priority, due)| {
            // The older entry has the larger number.
            let number: i64 = number.parse().unwrap_or_default();
            QueuedRun {
                invocation_id: ids[at - 1].clone(),
                place: format!("{:020}", i64::MAX - number),
                queue,
                priority,
                due: due.and_then(DateTime::from_timestamp_millis),
            }
        });
        Ok(Some(runs.collect()))
    }

    async fn count_invocations_in_queues(
        &self,
        queue_names: &[String],
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<usize> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| broker_script(COUNT_LUA));
        for queue_name in queue_names {
            validate_routing(queue_name, 0.0)?;
        }
        let task_id = task_id.map_or_else(String::new, ToString::to_string);
        let mut conn = self.pool.conn().await?;
        loop {
            let count: i64 = SCRIPT
                .arg(self.pool.prefix())
                .arg(PROMOTE_BATCH)
                .arg(&task_id)
                .arg(queue_names)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            // Less than nothing: not all due entries are queued yet.
            if let Ok(count) = usize::try_from(count) {
                return Ok(count);
            }
        }
    }

    async fn count_invocations(&self, task_id: Option<&TaskId>) -> RustvelloResult<usize> {
        self.count_invocations_in_queues(&[], task_id).await
    }

    /// Removes queued, leased and delayed entries (of one task, or all), and those
    /// in the line of a rate limit.
    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()> {
        rate::empty_lines(&self.pool, task_id).await?;
        let mut conn = self.pool.conn().await?;
        let Some(task_id) = task_id else {
            return delete_all(&mut conn, &format!("{}broker:", self.pool.prefix())).await;
        };
        let script = broker_script(PURGE_TASK_LUA);
        let task_id = task_id.to_string();
        let (mut index, mut cursor) = (1, "0".to_owned());
        while index <= 3 {
            let next: (i32, String) = script
                .arg(self.pool.prefix())
                .arg(&task_id)
                .arg(index)
                .arg(&cursor)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            (index, cursor) = next;
        }
        Ok(())
    }
}

/// A row of [`NEXT_LUA`].
type NextRow = (String, String, Option<String>, Option<String>, Option<u32>);

/// The run of a delivery, if this Redis has all of it. What cannot be read is left to the
/// worker, which then says what is wrong with the run.
fn delivered_run(
    invocation: Option<&str>,
    call: Option<&str>,
    retries: Option<u32>,
) -> Option<DeliveredRun> {
    Some(DeliveredRun {
        invocation: decode(invocation?).ok()?,
        call: decode(call?).ok()?,
        retries: retries.unwrap_or(0),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::concurrency::{ACQUIRE_LUA, PLACES_LUA};
    use crate::orchestrator::parking::RESERVE_LUA;
    use crate::publication::{change_body, BEGIN_LUA, SIGNAL_LUA, SUBMIT_LUA};

    /// The scripts compare the digits of a member with the text of an entry.
    #[test]
    fn an_entry_has_the_digits_of_its_member() {
        let first = "9223372036854775806:run-1";
        let entry: i64 = first[..19].parse().unwrap();
        assert_eq!(entry_text(entry), first[..19]);
        assert_eq!(entry_text(42).len(), 19);
    }

    #[test]
    fn delay_is_whole_milliseconds_and_capped() {
        assert_eq!(delay_millis(Duration::from_micros(1_500)), 1);
        assert_eq!(delay_millis(Duration::from_secs(2)), 2_000);
        assert_eq!(delay_millis(Duration::MAX), MAX_DELAY_MS);
    }

    /// A Lua function that is not defined before its first use fails only when
    /// that line runs.
    #[test]
    fn script_helpers_are_defined_before_their_use() {
        for script in [
            [
                BROKER_LUA,
                LISTS_LUA,
                DELIVERY_LUA,
                POP_LUA,
                POP_TASK_LUA,
                NEXT_LUA,
                DELIVER_WAITED_LUA,
            ]
            .concat(),
            [BROKER_LUA, COUNT_LUA, PURGE_TASK_LUA, SETTLE_LUA].concat(),
            [BROKER_LUA, LISTS_LUA, LINE_LUA, rate::CLAIM_LUA].concat(),
            [
                BROKER_LUA, LISTS_LUA, LINE_LUA, PLACES_LUA, SUBMIT_LUA, SIGNAL_LUA,
            ]
            .concat(),
            [BROKER_LUA, LISTS_LUA, LINE_LUA, BEGIN_LUA].concat(),
            [BROKER_LUA, LISTS_LUA, LINE_LUA, &change_body()].concat(),
            [BROKER_LUA, LISTS_LUA, LINE_LUA, PLACES_LUA, ACQUIRE_LUA].concat(),
            [BROKER_LUA, LISTS_LUA, PLACES_LUA, RESERVE_LUA].concat(),
        ] {
            let mut helpers = 0;
            for (defined_at, _) in script.match_indices("local function ") {
                let name = &script[defined_at + "local function ".len()..];
                let call = &name[..=name.find('(').unwrap()];
                let first_use = script
                    .match_indices(call)
                    .map(|(at, _)| at)
                    .find(|at| !script[..*at].ends_with(|c: char| c == '_' || c.is_alphanumeric()))
                    .unwrap();
                assert!(first_use > defined_at, "{call} is used too early");
                helpers += 1;
            }
            assert!(helpers > 10);
        }
    }
}
