//! Who waits for whom, kept three ways, each changed in one script:
//!
//! - `orch:waiters:<id>`: the runs that wait for a run, a sorted set by id. The end of a
//!   run deletes it;
//! - `orch:waiting_for:<id>`: set of the runs a run waits for, so that all its
//!   waits are cleared without a search;
//! - `orch:waited_for`: every run waited for, a sorted set in the order of the ids.
//!   While it is queued, its entry is also in `broker:waited:<queue>\x1f<language>`.
//!
//! The first one counts: an entry of the others without it is out of date, and is
//! removed when it is read.

use std::sync::LazyLock;

use async_trait::async_trait;
use redis::AsyncCommands;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorBlocking, MAX_WAITING_BLOCK};
use rustvello_core::page::{Page, PageSize};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::status::InvocationStatus;

use super::{prefixed_key, RedisOrchestrator};
use crate::broker::broker_script;
use crate::connection::redis_err;
use crate::lists::names;

/// ARGV: prefix, the waiting run, the runs it waits for.
const SET_WAITING: &str = r#"
local p, waiter = ARGV[1], ARGV[2]
for n = 3, #ARGV do
    redis.call('ZADD', p .. 'orch:waiters:' .. ARGV[n], 0, waiter)
    redis.call('SADD', p .. 'orch:waiting_for:' .. waiter, ARGV[n])
    mark_waited(p, ARGV[n])
end
"#;

/// ARGV: prefix, the run that waits no more, how many of its waits one call clears.
/// Returns how many it cleared.
const CLEAR_WAITING: &str = r#"
local p, waiter = ARGV[1], ARGV[2]
local waits = redis.call('SPOP', p .. 'orch:waiting_for:' .. waiter, ARGV[3])
for _, id in ipairs(waits) do
    local waiters = p .. 'orch:waiters:' .. id
    redis.call('ZREM', waiters, waiter)
    if redis.call('EXISTS', waiters) == 0 then unmark_waited(p, id) end
end
return #waits
"#;

/// ARGV: prefix, the run that ended. What its waiters wait for is put right when it is
/// read, so this costs the same with a thousand of them.
const CLEAR_WAITERS: &str = r#"
redis.call('DEL', ARGV[1] .. 'orch:waiters:' .. ARGV[2])
unmark_waited(ARGV[1], ARGV[2])
"#;

/// ARGV: prefix, limit, the bound that the ids begin at, the statuses. Runs waited for, in
/// one of the statuses and not waiting themselves, by id. Returns them, then the bound to
/// go on with, or an empty text if there are no more. A run in the line of a rate limit
/// ([`super::rate`]) leaves the index until it leaves the line, so that the next polls do
/// not read it again.
const WAITED_FOR: &str = r#"
local p, limit, begin = ARGV[1], tonumber(ARGV[2]), ARGV[3]
local index, wanted, found, looks = p .. 'orch:waited_for', {}, {}, 0
for n = 4, #ARGV do wanted[ARGV[n]] = true end

-- Whether a run waits for another one. It forgets those that ended; nil if they were too
-- many for one script, and then the next one goes on with the same run.
local function waits(id)
    local key = p .. 'orch:waiting_for:' .. id
    while looks < LOOKS do
        looks = looks + 1
        local other = redis.call('SRANDMEMBER', key)
        if not other then return false end
        if redis.call('ZSCORE', p .. 'orch:waiters:' .. other, id) then return true end
        redis.call('SREM', key, other)
    end
    return nil
end

local ids = redis.call('ZRANGEBYLEX', index, begin, '+', 'LIMIT', 0, LOOKS)
for _, id in ipairs(ids) do
    local record = redis.call('GET', p .. 'orch:status:' .. id)
    if redis.call('EXISTS', p .. 'orch:waiters:' .. id) == 0 then
        redis.call('ZREM', index, id)
    elseif record and wanted[cjson.decode(record).status] then
        local is_waiting = waits(id)
        if is_waiting == nil then return {found, begin} end
        if not is_waiting and redis.call('HEXISTS', p .. 'rate:runs', id) == 1 then
            redis.call('ZREM', index, id)
        elseif not is_waiting then
            table.insert(found, id)
        end
    end
    begin = '(' .. id
    if #found >= limit then return {found, begin} end
end
return {found, #ids == LOOKS and begin or ''}
"#;

impl RedisOrchestrator {
    /// Runs in one of `statuses` that somebody waits for, that wait for nobody and
    /// stand in no line of a rate limit.
    pub(super) async fn waited_for(
        &self,
        statuses: &[InvocationStatus],
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| broker_script(WAITED_FOR));
        // As in a stored status record.
        let statuses: Vec<String> = statuses.iter().map(|s| format!("{s:?}")).collect();
        let mut found = Vec::new();
        let mut begin = "-".to_owned();
        let mut conn = self.pool.conn().await?;
        while found.len() < limit && !begin.is_empty() {
            let (ids, next): (Vec<String>, String) = SCRIPT
                .arg(self.pool.prefix())
                .arg(limit - found.len())
                .arg(begin)
                .arg(&statuses)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            found.extend(ids.into_iter().map(InvocationId::from_string));
            begin = next;
        }
        Ok(found)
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
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| broker_script(SET_WAITING));
        let mut conn = self.pool.conn().await?;
        for block in waited_on.chunks(MAX_WAITING_BLOCK) {
            let ids: Vec<&str> = block.iter().map(InvocationId::as_str).collect();
            SCRIPT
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
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| broker_script(CLEAR_WAITING));
        let mut conn = self.pool.conn().await?;
        loop {
            let cleared: usize = SCRIPT
                .arg(self.pool.prefix())
                .arg(waiter.as_str())
                .arg(MAX_WAITING_BLOCK)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            if cleared < MAX_WAITING_BLOCK {
                return Ok(());
            }
        }
    }

    async fn has_waiters(&self, waited_on: &InvocationId) -> RustvelloResult<bool> {
        let mut conn = self.pool.conn().await?;
        conn.exists(prefixed_key(&self.waiters_prefix, waited_on.as_str()))
            .await
            .map_err(redis_err)
    }

    async fn list_waiters(
        &self,
        waited_on: &InvocationId,
        after: Option<&InvocationId>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationId, InvocationId>> {
        let key = prefixed_key(&self.waiters_prefix, waited_on.as_str());
        let after = after.map(InvocationId::as_str);
        let mut conn = self.pool.conn().await?;
        let ids = names(&mut conn, &key, "", after, size.and_one()).await?;
        let ids = ids.into_iter().map(InvocationId::from_string).collect();
        Ok(Page::of(ids, size, InvocationId::clone))
    }

    async fn clear_waiters(&self, completed: &InvocationId) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| broker_script(CLEAR_WAITERS));
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(completed.as_str())
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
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
