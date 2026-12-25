//! Who waits for whom, kept three ways, each changed in one script:
//!
//! - `orch:waiters:<id>`: set of the runs that wait for a run. The end of a run
//!   deletes it;
//! - `orch:waiting_for:<id>`: set of the runs a run waits for, so that all its
//!   waits are cleared without a search;
//! - `orch:waited_for`: every run waited for, a sorted set in the order of the ids.
//!
//! The first one counts: an entry of the others without it is out of date, and is
//! removed when it is read.

use async_trait::async_trait;
use redis::AsyncCommands;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorBlocking, MAX_WAITING_BLOCK};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::status::InvocationStatus;

use super::{prefixed_key, RedisOrchestrator};
use crate::connection::redis_err;

/// ARGV: prefix, the waiting run, the runs it waits for.
const SET_WAITING: &str = r#"
local p, waiter = ARGV[1], ARGV[2]
for n = 3, #ARGV do
    redis.call('SADD', p .. 'orch:waiters:' .. ARGV[n], waiter)
    redis.call('SADD', p .. 'orch:waiting_for:' .. waiter, ARGV[n])
    redis.call('ZADD', p .. 'orch:waited_for', 0, ARGV[n])
end
"#;

/// ARGV: prefix, the run that waits no more.
const CLEAR_WAITING: &str = r#"
local p, waiter = ARGV[1], ARGV[2]
local waits = p .. 'orch:waiting_for:' .. waiter
for _, id in ipairs(redis.call('SMEMBERS', waits)) do
    local waiters = p .. 'orch:waiters:' .. id
    redis.call('SREM', waiters, waiter)
    if redis.call('EXISTS', waiters) == 0 then
        redis.call('ZREM', p .. 'orch:waited_for', id)
    end
end
redis.call('DEL', waits)
"#;

/// ARGV: prefix, the run that ended. Returns its waiters.
const RELEASE_WAITERS: &str = r#"
local p, id = ARGV[1], ARGV[2]
local key = p .. 'orch:waiters:' .. id
local waiters = redis.call('SMEMBERS', key)
for _, waiter in ipairs(waiters) do
    redis.call('SREM', p .. 'orch:waiting_for:' .. waiter, id)
end
redis.call('DEL', key)
redis.call('ZREM', p .. 'orch:waited_for', id)
return waiters
"#;

/// ARGV: prefix, limit, the statuses. Runs waited for, in one of the statuses and
/// not waiting themselves, by id. Reads the index in steps, up to the limit. A run
/// in the line of a rate limit ([`super::rate`]) leaves the index until it leaves
/// the line, so that the next polls do not read it again.
const WAITED_FOR: &str = r#"
local p, limit = ARGV[1], tonumber(ARGV[2])
local index = p .. 'orch:waited_for'
local wanted = {}
for n = 3, #ARGV do wanted[ARGV[n]] = true end

local function waits(id)
    local key = p .. 'orch:waiting_for:' .. id
    for _, other in ipairs(redis.call('SMEMBERS', key)) do
        if redis.call('SISMEMBER', p .. 'orch:waiters:' .. other, id) == 1 then return true end
        redis.call('SREM', key, other)
    end
    return false
end

local found, start, step = {}, 0, 256
while #found < limit do
    local ids = redis.call('ZRANGE', index, start, start + step - 1)
    if #ids == 0 then break end
    start = start + #ids
    for _, id in ipairs(ids) do
        if #found >= limit then break end
        local record = redis.call('GET', p .. 'orch:status:' .. id)
        if redis.call('EXISTS', p .. 'orch:waiters:' .. id) == 0 then
            redis.call('ZREM', index, id)
            start = start - 1
        elseif record and wanted[cjson.decode(record).status] and not waits(id) then
            if redis.call('HEXISTS', p .. 'rate:runs', id) == 1 then
                redis.call('ZREM', index, id)
                start = start - 1
            else
                table.insert(found, id)
            end
        end
    end
end
return found
"#;

impl RedisOrchestrator {
    /// Runs in one of `statuses` that somebody waits for, that wait for nobody and
    /// stand in no line of a rate limit.
    pub(super) async fn waited_for(
        &self,
        statuses: &[InvocationStatus],
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        // As in a stored status record.
        let statuses: Vec<String> = statuses.iter().map(|s| format!("{s:?}")).collect();
        let script = redis::Script::new(WAITED_FOR);
        let mut conn = self.pool.conn().await?;
        let ids: Vec<String> = script
            .arg(self.pool.prefix())
            .arg(limit)
            .arg(statuses)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(ids.into_iter().map(InvocationId::from_string).collect())
    }
}

#[async_trait]
impl OrchestratorBlocking for RedisOrchestrator {
    async fn set_waiting_for(
        &self,
        waiter: &InvocationId,
        waited_on: &InvocationId,
    ) -> RustvelloResult<()> {
        self.set_waiting_for_many(waiter, std::slice::from_ref(waited_on))
            .await
    }

    async fn set_waiting_for_many(
        &self,
        waiter: &InvocationId,
        waited_on: &[InvocationId],
    ) -> RustvelloResult<()> {
        if waited_on.is_empty() {
            return Ok(());
        }
        let script = redis::Script::new(SET_WAITING);
        let mut conn = self.pool.conn().await?;
        for block in waited_on.chunks(MAX_WAITING_BLOCK) {
            let ids: Vec<&str> = block.iter().map(InvocationId::as_str).collect();
            script
                .arg(self.pool.prefix())
                .arg(waiter.as_str())
                .arg(ids)
                .invoke_async::<()>(&mut conn)
                .await
                .map_err(redis_err)?;
        }
        Ok(())
    }

    async fn clear_waiting(&self, waiter: &InvocationId) -> RustvelloResult<()> {
        let script = redis::Script::new(CLEAR_WAITING);
        let mut conn = self.pool.conn().await?;
        script
            .arg(self.pool.prefix())
            .arg(waiter.as_str())
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn get_waiters(&self, waited_on: &InvocationId) -> RustvelloResult<Vec<InvocationId>> {
        let mut conn = self.pool.conn().await?;
        let members: Vec<String> = conn
            .smembers(prefixed_key(&self.waiters_prefix, waited_on.as_str()))
            .await
            .map_err(redis_err)?;
        Ok(members.into_iter().map(InvocationId::from_string).collect())
    }

    async fn release_waiters(
        &self,
        completed: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let script = redis::Script::new(RELEASE_WAITERS);
        let mut conn = self.pool.conn().await?;
        let waiters: Vec<String> = script
            .arg(self.pool.prefix())
            .arg(completed.as_str())
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(waiters.into_iter().map(InvocationId::from_string).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_proto::status::InvocationStatusRecord;

    /// The script compares the names that a status record is stored with.
    #[test]
    fn statuses_are_named_as_in_the_stored_record() {
        for status in [
            InvocationStatus::Registered,
            InvocationStatus::Rerouted,
            InvocationStatus::Retry,
        ] {
            let record = InvocationStatusRecord {
                status,
                runner_id: None,
                timestamp: chrono::Utc::now(),
            };
            let stored = super::super::serialize_status_record(&record).unwrap();
            assert!(stored.contains(&format!("\"status\":\"{status:?}\"")));
        }
    }
}
