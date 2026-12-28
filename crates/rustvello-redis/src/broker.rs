use std::collections::BTreeSet;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_trait::async_trait;
use redis::AsyncCommands;

use rustvello_core::broker::{validate_routing, Broker, Delivery, DEFAULT_QUEUE};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::connection::{redis_err, scan_keys, RedisPool};
use crate::failpoints::boundary;
use crate::orchestrator::rate::{self, LINE_LUA};

/// Most due delayed entries one claim promotes before it picks work.
///
/// Bounds the work of a single claim script; the rest are promoted by the
/// next claims. Counts promote every due entry before counting.
const PROMOTE_BATCH: u32 = 1_000;

/// Longest delay kept exactly: due times stay below 2^53 milliseconds, the
/// largest integer a Lua number holds without rounding.
const MAX_DELAY_MS: u64 = 1 << 52;

/// Lua helpers shared by the broker and publication scripts.
///
/// Every queued invocation lives in exactly one of three places, indexed by
/// invocation id:
///
/// - **queued**: `broker:queue:<queue>` (sorted set scored by priority) and
///   `broker:metadata:<queue>` (member to task id), indexed by
///   `broker:queued_by_inv`;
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
/// ([`crate::orchestrator::rate`]), which are in none of them.
pub(crate) const BROKER_LUA: &str = r#"
local function server_now_us()
    local now = redis.call('TIME')
    return tonumber(now[1]) * 1000000 + tonumber(now[2])
end

local function server_now_ms()
    return math.floor(server_now_us() / 1000)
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

local function add_count(p, change)
    if change == 0 then return end
    local count = tonumber(redis.call('GET', p .. 'broker:count') or '0')
    redis.call('SET', p .. 'broker:count', math.max(0, count + change))
end

local function is_full(p, limit)
    return tonumber(redis.call('GET', p .. 'broker:count') or '0') >= tonumber(limit)
end

-- Where a run is queued, leased or delayed; `due` (ms) only if it is delayed.
local function find_entry(p, id)
    local queued = redis.call('HGET', p .. 'broker:queued_by_inv', id)
    if queued then
        local queue, member = split_once(queued)
        local priority = redis.call('ZSCORE', p .. 'broker:queue:' .. queue, member) or '0'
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

-- Remove a queued, leased or delayed entry. Returns whether there was one.
local function remove_entry(p, id)
    local queued = redis.call('HGET', p .. 'broker:queued_by_inv', id)
    if queued then
        local queue, member = split_once(queued)
        redis.call('ZREM', p .. 'broker:queue:' .. queue, member)
        redis.call('HDEL', p .. 'broker:metadata:' .. queue, member)
        redis.call('HDEL', p .. 'broker:queued_by_inv', id)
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
    redis.call('ZADD', p .. 'broker:queue:' .. queue, priority, member)
    redis.call('HSET', p .. 'broker:metadata:' .. queue, member, task)
    redis.call('HSET', p .. 'broker:queued_by_inv', id, queue .. '\31' .. member)
end

local function enqueue_due(p, id, queue, member, priority, task, due_ms)
    redis.call('ZADD', p .. 'broker:delayed:' .. queue, due_ms, member)
    redis.call('HSET', p .. 'broker:delayed_meta:' .. queue, member, priority .. '\31' .. task)
    redis.call('HSET', p .. 'broker:delayed_by_inv', id, queue .. '\31' .. member)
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

/// Lua helpers of the scripts that hand out entries, after [`BROKER_LUA`].
///
/// `now` is the worker's clock in milliseconds, on which leases are kept.
const DELIVERY_LUA: &str = r#"
local function restore_expired(p, now)
    local leases_key, payload_key = p .. 'broker:leases', p .. 'broker:lease_payload'
    for _, member in ipairs(redis.call('ZRANGEBYSCORE', leases_key, '-inf', now)) do
        local payload = redis.call('HGET', payload_key, member)
        if payload then
            -- id, queue, member, task (empty: none), priority
            local fields = split_all(payload)
            if #fields == 5 and redis.call('HGET', p .. 'broker:leased_by_inv', fields[1]) == member then
                redis.call('HDEL', p .. 'broker:leased_by_inv', fields[1])
                enqueue(p, fields[1], fields[2], fields[3], fields[5], fields[4])
            end
        end
        redis.call('ZREM', leases_key, member)
        redis.call('HDEL', payload_key, member)
    end
end

local function is_for_language(task, language)
    if task == '' then return language == 'rust' end
    return string.sub(task, 1, string.len(language) + 2) == language .. '::'
end

local function lease(p, id, queue, member, task, priority, expires)
    redis.call('ZREM', p .. 'broker:queue:' .. queue, member)
    redis.call('HDEL', p .. 'broker:metadata:' .. queue, member)
    redis.call('HDEL', p .. 'broker:queued_by_inv', id)
    redis.call('ZADD', p .. 'broker:leases', expires, member)
    redis.call('HSET', p .. 'broker:lease_payload', member,
        id .. '\31' .. queue .. '\31' .. member .. '\31' .. task .. '\31' .. priority)
    redis.call('HSET', p .. 'broker:leased_by_inv', id, member)
end
"#;

/// Body of [`Broker::deliver_waited`]: ARGV has the prefix, the language, the
/// worker's clock, the lease, the number of queues, the queues, then the ids. It
/// looks each id up, and reads no queue.
const DELIVER_WAITED_LUA: &str = r#"
local p, language, now = ARGV[1], ARGV[2], tonumber(ARGV[3])
local first_id = 6 + tonumber(ARGV[5])
local wanted = {}
for n = 6, first_id - 1 do wanted[ARGV[n]] = true end
restore_expired(p, now)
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
            local task = redis.call('HGET', p .. 'broker:metadata:' .. queue, member) or ''
            local priority = redis.call('ZSCORE', p .. 'broker:queue:' .. queue, member)
            if priority and is_for_language(task, language) then
                local score = tonumber(priority)
                if not best or score > best.score or (score == best.score and member > best.member) then
                    best = {id = id, queue = queue, member = member, task = task,
                        priority = priority, score = score}
                end
            end
        end
    end
end
if not best then return nil end
lease(p, best.id, best.queue, best.member, best.task, best.priority, now + tonumber(ARGV[4]))
return best.id
"#;

/// Build a script from [`BROKER_LUA`] followed by `body`.
fn broker_script(body: &str) -> redis::Script {
    redis::Script::new(&[BROKER_LUA, body].concat())
}

/// The same for a script that removes entries or changes a line, with
/// [`LINE_LUA`].
pub(crate) fn line_script(body: &str) -> redis::Script {
    broker_script(&[LINE_LUA, body].concat())
}

/// The same for a script that hands out entries, with [`DELIVERY_LUA`].
fn delivery_script(body: &str) -> redis::Script {
    broker_script(&[DELIVERY_LUA, body].concat())
}

/// An id that a script has leased to this worker.
async fn delivered(id: Option<String>) -> RustvelloResult<Option<InvocationId>> {
    if let Some(id) = &id {
        boundary("delivery.after_commit", id).await?;
    }
    Ok(id.map(InvocationId::from_string))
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
/// on the Redis server clock. Every claim and every count first moves the due
/// entries of the queues it reads into the normal queue, in the same script,
/// so a delayed entry is invisible until due and then delivered once. Claims
/// never SCAN: their cost does not grow with history.
#[non_exhaustive]
pub struct RedisBroker {
    pool: Arc<RedisPool>,
    prefix: String,
    queue_prefix: String,
    metadata_prefix: String,
    delayed_prefix: String,
    delayed_meta_prefix: String,
    sequence_key: String,
    queued_by_inv_key: String,
    leases_key: String,
    lease_payload_key: String,
    leased_by_inv_key: String,
    delayed_by_inv_key: String,
    count_key: String,
}

impl RedisBroker {
    pub fn new(pool: Arc<RedisPool>) -> Self {
        let prefix = pool.prefix().to_owned();
        Self {
            queue_prefix: format!("{prefix}broker:queue:"),
            metadata_prefix: format!("{prefix}broker:metadata:"),
            delayed_prefix: format!("{prefix}broker:delayed:"),
            delayed_meta_prefix: format!("{prefix}broker:delayed_meta:"),
            sequence_key: format!("{prefix}broker:sequence"),
            queued_by_inv_key: format!("{prefix}broker:queued_by_inv"),
            leases_key: format!("{prefix}broker:leases"),
            lease_payload_key: format!("{prefix}broker:lease_payload"),
            leased_by_inv_key: format!("{prefix}broker:leased_by_inv"),
            delayed_by_inv_key: format!("{prefix}broker:delayed_by_inv"),
            count_key: format!("{prefix}broker:count"),
            prefix,
            pool,
        }
    }

    fn queue_key(&self, queue_name: &str) -> String {
        format!("{}{queue_name}", self.queue_prefix)
    }

    fn metadata_key(&self, queue_name: &str) -> String {
        format!("{}{queue_name}", self.metadata_prefix)
    }

    /// Names of every queue that has queued or delayed entries.
    ///
    /// Uses SCAN; only counts and purges call it, never a claim.
    async fn known_queues(&self) -> RustvelloResult<BTreeSet<String>> {
        let mut conn = self.pool.conn().await?;
        let mut queues = BTreeSet::new();
        for prefix in [&self.queue_prefix, &self.delayed_prefix] {
            for key in scan_keys(&mut conn, &format!("{prefix}*")).await? {
                if let Some(queue_name) = key.strip_prefix(prefix.as_str()) {
                    queues.insert(queue_name.to_owned());
                }
            }
        }
        Ok(queues)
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
            .arg(&self.prefix)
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

    /// Lease the first entry that matches. The queue is read in growing steps, so
    /// entries behind it cost nothing.
    async fn pop_matching(
        &self,
        queue_name: &str,
        mode: &str,
        value: &str,
    ) -> RustvelloResult<Option<InvocationId>> {
        let script = delivery_script(
            r#"
            local p, queue, now = ARGV[1], ARGV[2], tonumber(ARGV[3])
            local mode, value = ARGV[6], ARGV[7]
            promote_due(p, queue, tonumber(ARGV[5]))
            restore_expired(p, now)
            local queue_key = p .. 'broker:queue:' .. queue
            local metadata_key = p .. 'broker:metadata:' .. queue
            local start, step = 0, 16
            while true do
                local members = redis.call('ZREVRANGE', queue_key, start, start + step - 1)
                for _, member in ipairs(members) do
                    local task = redis.call('HGET', metadata_key, member) or ''
                    if mode == 'all' or (mode == 'task' and task == value)
                        or (mode == 'language' and is_for_language(task, value)) then
                        local priority = redis.call('ZSCORE', queue_key, member) or '0'
                        local id = entry_id(member)
                        lease(p, id, queue, member, task, priority, now + tonumber(ARGV[4]))
                        return id
                    end
                end
                if #members < step then return nil end
                start, step = start + step, math.min(step * 4, 1024)
            end
            "#,
        );
        let mut conn = self.pool.conn().await?;
        let id: Option<String> = script
            .arg(&self.prefix)
            .arg(queue_name)
            .arg(chrono::Utc::now().timestamp_millis())
            .arg(self.pool.options.delivery_lease_ms)
            .arg(PROMOTE_BATCH)
            .arg(mode)
            .arg(value)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        delivered(id).await
    }

    /// Promote every due delayed entry of `queue_name`, then count its queue.
    async fn count_matching(
        &self,
        queue_name: &str,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<usize> {
        let mut conn = self.pool.conn().await?;
        let script = broker_script(
            r#"
            local p, queue, limit = ARGV[1], ARGV[2], tonumber(ARGV[3])
            while promote_due(p, queue, limit) >= limit do end
            local queue_key = p .. 'broker:queue:' .. queue
            if ARGV[4] == 'all' then return redis.call('ZCARD', queue_key) end
            local metadata_key = p .. 'broker:metadata:' .. queue
            local count = 0
            for _, member in ipairs(redis.call('ZRANGE', queue_key, 0, -1)) do
                if redis.call('HGET', metadata_key, member) == ARGV[5] then
                    count = count + 1
                end
            end
            return count
            "#,
        );
        script
            .arg(&self.prefix)
            .arg(queue_name)
            .arg(PROMOTE_BATCH)
            .arg(if task_id.is_some() { "task" } else { "all" })
            .arg(task_id.map_or_else(String::new, ToString::to_string))
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)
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
        validate_routing(queue_name, 0.0)?;
        match task_id {
            Some(task_id) => {
                self.pop_matching(queue_name, "task", &task_id.to_string())
                    .await
            }
            None => self.pop_matching(queue_name, "all", "").await,
        }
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
        validate_routing(queue_name, 0.0)?;
        self.pop_matching(queue_name, "language", language.as_str())
            .await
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
        let script = delivery_script(DELIVER_WAITED_LUA);
        let mut conn = self.pool.conn().await?;
        let id: Option<String> = script
            .arg(&self.prefix)
            .arg(language.as_str())
            .arg(chrono::Utc::now().timestamp_millis())
            .arg(self.pool.options.delivery_lease_ms)
            .arg(queues.len())
            .arg(queues)
            .arg(ids)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(delivered(id).await?.map(|id| Delivery::new(id, None)))
    }

    async fn retrieve_invocation_for_language(
        &self,
        language: TaskLanguage,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.retrieve_invocation_for_language_from_queue(language, DEFAULT_QUEUE)
            .await
    }

    async fn count_invocations_in_queues(
        &self,
        queue_names: &[String],
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<usize> {
        let queues: Vec<String> = if queue_names.is_empty() {
            self.known_queues().await?.into_iter().collect()
        } else {
            queue_names.to_vec()
        };
        let mut total = 0;
        for queue_name in queues {
            validate_routing(&queue_name, 0.0)?;
            total += self.count_matching(&queue_name, task_id).await?;
        }
        Ok(total)
    }

    async fn count_invocations(&self, task_id: Option<&TaskId>) -> RustvelloResult<usize> {
        self.count_invocations_in_queues(&[], task_id).await
    }

    /// Removes queued, leased and delayed entries (of one task, or all), and those
    /// in the line of a rate limit.
    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()> {
        rate::empty_lines(&self.pool, task_id).await?;
        let queues = self.known_queues().await?;
        let mut conn = self.pool.conn().await?;
        if let Some(task_id) = task_id {
            let task_id = task_id.to_string();
            let script = broker_script(
                r#"
                local p, task, queue = ARGV[1], ARGV[2], ARGV[3]
                local removed = 0
                local queue_key = p .. 'broker:queue:' .. queue
                local metadata_key = p .. 'broker:metadata:' .. queue
                for _, member in ipairs(redis.call('ZRANGE', queue_key, 0, -1)) do
                    if redis.call('HGET', metadata_key, member) == task then
                        redis.call('ZREM', queue_key, member)
                        redis.call('HDEL', metadata_key, member)
                        redis.call('HDEL', p .. 'broker:queued_by_inv', entry_id(member))
                        removed = removed + 1
                    end
                end
                local delayed_key = p .. 'broker:delayed:' .. queue
                local delayed_meta_key = p .. 'broker:delayed_meta:' .. queue
                for _, member in ipairs(redis.call('ZRANGE', delayed_key, 0, -1)) do
                    local meta = redis.call('HGET', delayed_meta_key, member)
                    local entry_task = ''
                    if meta then
                        local _, value = split_once(meta)
                        entry_task = value
                    end
                    if entry_task == task then
                        redis.call('ZREM', delayed_key, member)
                        redis.call('HDEL', delayed_meta_key, member)
                        local id = entry_id(member)
                        if redis.call('HGET', p .. 'broker:delayed_by_inv', id) == queue .. '\31' .. member then
                            redis.call('HDEL', p .. 'broker:delayed_by_inv', id)
                            removed = removed + 1
                        end
                    end
                end
                add_count(p, 0 - removed)
                return removed
                "#,
            );
            for queue_name in &queues {
                let _: i64 = script
                    .arg(&self.prefix)
                    .arg(&task_id)
                    .arg(queue_name)
                    .invoke_async(&mut conn)
                    .await
                    .map_err(redis_err)?;
            }
            let leased_script = redis::Script::new(
                r#"
                local removed = 0
                local entries = redis.call('HGETALL', KEYS[2])
                for index = 1, #entries, 2 do
                    local member, payload = entries[index], entries[index + 1]
                    local fields = {}
                    for field in string.gmatch(payload, '([^\31]+)') do table.insert(fields, field) end
                    if #fields == 5 and fields[4] == ARGV[1] then
                        redis.call('ZREM', KEYS[1], member)
                        redis.call('HDEL', KEYS[2], member)
                        redis.call('HDEL', KEYS[3], fields[1])
                        removed = removed + 1
                    end
                end
                local count = tonumber(redis.call('GET', KEYS[4]) or '0')
                redis.call('SET', KEYS[4], math.max(0, count - removed))
                return removed
                "#,
            );
            let _: i64 = leased_script
                .key(&self.leases_key)
                .key(&self.lease_payload_key)
                .key(&self.leased_by_inv_key)
                .key(&self.count_key)
                .arg(&task_id)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
        } else {
            let mut keys: Vec<String> = queues
                .iter()
                .flat_map(|queue_name| {
                    [
                        self.queue_key(queue_name),
                        self.metadata_key(queue_name),
                        format!("{}{queue_name}", self.delayed_prefix),
                        format!("{}{queue_name}", self.delayed_meta_prefix),
                    ]
                })
                .collect();
            keys.extend(scan_keys(&mut conn, &format!("{}*", self.metadata_prefix)).await?);
            keys.extend(scan_keys(&mut conn, &format!("{}*", self.delayed_meta_prefix)).await?);
            keys.push(self.sequence_key.clone());
            keys.push(self.queued_by_inv_key.clone());
            keys.push(self.leases_key.clone());
            keys.push(self.lease_payload_key.clone());
            keys.push(self.leased_by_inv_key.clone());
            keys.push(self.delayed_by_inv_key.clone());
            keys.push(self.count_key.clone());
            conn.del::<_, ()>(keys).await.map_err(redis_err)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::concurrency::{ACQUIRE_LUA, PLACES_LUA};
    use crate::orchestrator::parking::RESERVE_LUA;
    use crate::publication::{CHANGE_LUA, SIGNAL_LUA};

    fn test_pool() -> Arc<RedisPool> {
        Arc::new(RedisPool::new("redis://localhost/", "test_app").unwrap())
    }

    #[test]
    fn queue_name_format() {
        let broker = RedisBroker::new(test_pool());
        assert_eq!(
            broker.queue_key("payments"),
            "rustvello:test_app:broker:queue:payments"
        );
        assert_eq!(broker.delayed_prefix, "rustvello:test_app:broker:delayed:");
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
            [BROKER_LUA, DELIVERY_LUA, DELIVER_WAITED_LUA].concat(),
            [BROKER_LUA, LINE_LUA, rate::CLAIM_LUA].concat(),
            [BROKER_LUA, LINE_LUA, SIGNAL_LUA].concat(),
            [BROKER_LUA, LINE_LUA, PLACES_LUA, CHANGE_LUA].concat(),
            [BROKER_LUA, LINE_LUA, PLACES_LUA, ACQUIRE_LUA].concat(),
            [BROKER_LUA, PLACES_LUA, RESERVE_LUA].concat(),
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
