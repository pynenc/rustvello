use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use redis::AsyncCommands;

use rustvello_core::broker::{validate_routing, Broker, DEFAULT_QUEUE};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::connection::{redis_err, scan_keys, RedisPool};

const MAX_SEQUENCE: u64 = i64::MAX as u64;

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
/// admission limit (`broker:count`).
pub(crate) const BROKER_LUA: &str = r#"
local function server_now_ms()
    local now = redis.call('TIME')
    return tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
end

local function split_once(value)
    local split = string.find(value, '\31', 1, true)
    return string.sub(value, 1, split - 1), string.sub(value, split + 1)
end

local function has_entry(p, id)
    return redis.call('HEXISTS', p .. 'broker:queued_by_inv', id) == 1
        or redis.call('HEXISTS', p .. 'broker:leased_by_inv', id) == 1
        or redis.call('HEXISTS', p .. 'broker:delayed_by_inv', id) == 1
end

local function forget_entry(p, id)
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
end

local function enqueue(p, id, queue, member, priority, task)
    redis.call('ZADD', p .. 'broker:queue:' .. queue, priority, member)
    redis.call('HSET', p .. 'broker:metadata:' .. queue, member, task)
    redis.call('HSET', p .. 'broker:queued_by_inv', id, queue .. '\31' .. member)
end

local function enqueue_delayed(p, id, queue, member, priority, task, delay_ms)
    local due = server_now_ms() + tonumber(delay_ms)
    redis.call('ZADD', p .. 'broker:delayed:' .. queue, due, member)
    redis.call('HSET', p .. 'broker:delayed_meta:' .. queue, member, priority .. '\31' .. task)
    redis.call('HSET', p .. 'broker:delayed_by_inv', id, queue .. '\31' .. member)
end

local function promote_due(p, queue, limit)
    local delayed_key = p .. 'broker:delayed:' .. queue
    local meta_key = p .. 'broker:delayed_meta:' .. queue
    local due = redis.call('ZRANGEBYSCORE', delayed_key, '-inf', server_now_ms(), 'LIMIT', 0, limit)
    for _, member in ipairs(due) do
        local meta = redis.call('HGET', meta_key, member)
        local split = string.find(member, ':', 1, true)
        local id = string.sub(member, split + 1)
        if meta and redis.call('HGET', p .. 'broker:delayed_by_inv', id) == queue .. '\31' .. member then
            local priority, task = split_once(meta)
            redis.call('HDEL', p .. 'broker:delayed_by_inv', id)
            enqueue(p, id, queue, member, priority, task)
        end
        redis.call('ZREM', delayed_key, member)
        redis.call('HDEL', meta_key, member)
    end
    return #due
end
"#;

/// Build a script from [`BROKER_LUA`] followed by `body`.
pub(crate) fn broker_script(body: &str) -> redis::Script {
    redis::Script::new(&[BROKER_LUA, body].concat())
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

    fn queue_member(sequence: u64, invocation_id: &InvocationId) -> RustvelloResult<String> {
        if sequence > MAX_SEQUENCE {
            return Err(RustvelloError::broker_err(
                "Redis broker sequence exhausted",
            ));
        }
        Ok(format!(
            "{:019}:{}",
            MAX_SEQUENCE - sequence,
            invocation_id.as_str()
        ))
    }

    fn invocation_id_from_member(member: &str) -> RustvelloResult<InvocationId> {
        let (_, invocation_id) = member.split_once(':').ok_or_else(|| {
            RustvelloError::broker_err(format!("invalid Redis broker member: {member}"))
        })?;
        Ok(InvocationId::from_string(invocation_id.to_owned()))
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
    /// Replaces any queued, leased or delayed entry of the same invocation.
    async fn route_entry(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
        delay: Option<Duration>,
    ) -> RustvelloResult<()> {
        validate_routing(queue_name, priority)?;
        let mut conn = self.pool.conn().await?;
        let sequence: u64 = conn
            .incr(&self.sequence_key, 1u64)
            .await
            .map_err(redis_err)?;
        let member = Self::queue_member(sequence, invocation_id)?;
        let task_id = task_id.map_or_else(String::new, ToString::to_string);
        let delay_ms = delay.map_or_else(String::new, |delay| delay_millis(delay).to_string());
        let script = broker_script(
            r#"
            local p, id, queue, member = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
            local had = has_entry(p, id)
            local count_key = p .. 'broker:count'
            local count = tonumber(redis.call('GET', count_key) or '0')
            if not had and count >= tonumber(ARGV[7]) then return 0 end
            forget_entry(p, id)
            if ARGV[8] == '' then
                enqueue(p, id, queue, member, ARGV[6], ARGV[5])
            else
                enqueue_delayed(p, id, queue, member, ARGV[6], ARGV[5], ARGV[8])
            end
            if not had then redis.call('SET', count_key, count + 1) end
            return 1
            "#,
        );
        let accepted: i32 = script
            .arg(&self.prefix)
            .arg(invocation_id.as_str())
            .arg(queue_name)
            .arg(&member)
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

    async fn pop_matching(
        &self,
        queue_name: &str,
        mode: &str,
        value: &str,
    ) -> RustvelloResult<Option<InvocationId>> {
        let script = broker_script(
            r#"
            promote_due(ARGV[8], ARGV[7], tonumber(ARGV[9]))
            local expired = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', ARGV[3])
            for _, leased_member in ipairs(expired) do
                local payload = redis.call('HGET', KEYS[4], leased_member)
                if payload then
                    local fields = {}
                    for field in string.gmatch(payload, '([^\31]+)') do table.insert(fields, field) end
                    if #fields == 5 and redis.call('HGET', KEYS[5], fields[1]) == leased_member then
                        redis.call('ZADD', ARGV[4] .. fields[2], tonumber(fields[5]), fields[3])
                        redis.call('HSET', ARGV[5] .. fields[2], fields[3], fields[4])
                        redis.call('HSET', KEYS[6], fields[1], fields[2] .. '\31' .. fields[3])
                        redis.call('HDEL', KEYS[5], fields[1])
                    end
                end
                redis.call('ZREM', KEYS[3], leased_member)
                redis.call('HDEL', KEYS[4], leased_member)
            end
            local members = redis.call('ZREVRANGE', KEYS[1], 0, -1)
            for _, member in ipairs(members) do
                local task = redis.call('HGET', KEYS[2], member) or ''
                local matches = ARGV[1] == 'all'
                if ARGV[1] == 'task' then
                    matches = task == ARGV[2]
                elseif ARGV[1] == 'language' then
                    if task == '' then
                        matches = ARGV[2] == 'rust'
                    else
                        matches = string.sub(task, 1, string.len(ARGV[2]) + 2) == ARGV[2] .. '::'
                    end
                end
                if matches then
                    local priority = redis.call('ZSCORE', KEYS[1], member) or '0'
                    redis.call('ZREM', KEYS[1], member)
                    redis.call('HDEL', KEYS[2], member)
                    local split = string.find(member, ':', 1, true)
                    local id = string.sub(member, split + 1)
                    redis.call('HDEL', KEYS[6], id)
                    redis.call('ZADD', KEYS[3], tonumber(ARGV[3]) + tonumber(ARGV[6]), member)
                    redis.call('HSET', KEYS[4], member,
                        id .. '\31' .. ARGV[7] .. '\31' .. member .. '\31' .. task .. '\31' .. priority)
                    redis.call('HSET', KEYS[5], id, member)
                    return member
                end
            end
            return nil
            "#,
        );
        let mut conn = self.pool.conn().await?;
        let member: Option<String> = script
            .key(self.queue_key(queue_name))
            .key(self.metadata_key(queue_name))
            .key(&self.leases_key)
            .key(&self.lease_payload_key)
            .key(&self.leased_by_inv_key)
            .key(&self.queued_by_inv_key)
            .arg(mode)
            .arg(value)
            .arg(chrono::Utc::now().timestamp_millis())
            .arg(&self.queue_prefix)
            .arg(&self.metadata_prefix)
            .arg(self.pool.options.delivery_lease_ms)
            .arg(queue_name)
            .arg(&self.prefix)
            .arg(PROMOTE_BATCH)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        member
            .as_deref()
            .map(Self::invocation_id_from_member)
            .transpose()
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

    /// Removes queued, leased and delayed entries (of one task, or all).
    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()> {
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
                        local split = string.find(member, ':', 1, true)
                        redis.call('HDEL', p .. 'broker:queued_by_inv', string.sub(member, split + 1))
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
                        local split = string.find(member, ':', 1, true)
                        local id = string.sub(member, split + 1)
                        if redis.call('HGET', p .. 'broker:delayed_by_inv', id) == queue .. '\31' .. member then
                            redis.call('HDEL', p .. 'broker:delayed_by_inv', id)
                            removed = removed + 1
                        end
                    end
                end
                local count = tonumber(redis.call('GET', p .. 'broker:count') or '0')
                redis.call('SET', p .. 'broker:count', math.max(0, count - removed))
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

    #[test]
    fn scripts_start_with_the_shared_helpers() {
        let script = [BROKER_LUA, "return 1"].concat();
        for helper in [
            "server_now_ms",
            "forget_entry",
            "enqueue_delayed",
            "promote_due",
        ] {
            assert!(script.contains(&format!("local function {helper}(")));
        }
    }
}
