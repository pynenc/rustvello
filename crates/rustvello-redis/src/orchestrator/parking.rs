//! Parked runs (`on_concurrency_limit = wait`).
//!
//! Layout under the key prefix `p`:
//! - `p orch:parked:<task>\x1f<cc_key>`: sorted set of parked ids, scored by park time;
//! - `p orch:parked_rec`: hash id -> JSON [`ParkedInvocation`];
//! - `p orch:parked_keys`: sorted set, by name, of `<task>\x1f<cc_key>` with parked runs.
//!
//! The runs that hold the places of a key are in the list of the same name
//! ([`super::concurrency`]).
//!
//! Shared by the orchestrator and the publication.

use std::sync::LazyLock;

use redis::AsyncCommands;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_core::page::{Page, PageSize, SinceCursor};
use rustvello_proto::identifiers::{InvocationId, TaskId};

use super::concurrency::PLACES_LUA;
use crate::broker::list_script;
use crate::connection::{redis_err, RedisPool};
use crate::lists::{decode, encode, names, place, place_args};

pub(crate) fn member(task: &str, cc_key: &str) -> String {
    format!("{task}\x1f{cc_key}")
}

fn queue_key(prefix: &str, task: &str, cc_key: &str) -> String {
    format!("{prefix}orch:parked:{}", member(task, cc_key))
}

fn records_key(prefix: &str) -> String {
    format!("{prefix}orch:parked_rec")
}

fn keys_key(prefix: &str) -> String {
    format!("{prefix}orch:parked_keys")
}

/// The task and the key of a [`member`].
pub(crate) fn parse_member(member: &str) -> RustvelloResult<(TaskId, String)> {
    let (task, cc_key) = member.split_once('\x1f').unwrap_or((member, ""));
    let task = task
        .parse::<TaskId>()
        .map_err(|error| RustvelloError::Serialization {
            message: format!("parked task id {task}: {error}"),
        })?;
    Ok((task, cc_key.to_owned()))
}

/// A parked run as it is stored: member of `orch:parked_keys` (also the suffix of
/// its queue), score and record. Empty for a change that parks nothing.
#[derive(Default)]
pub(crate) struct StoredParked {
    pub(crate) member: String,
    pub(crate) score: f64,
    pub(crate) json: String,
}

pub(crate) fn stored(parked: &ParkedInvocation) -> RustvelloResult<StoredParked> {
    Ok(StoredParked {
        member: member(&parked.task_id.to_string(), &parked.cc_key),
        score: parked.parked_at.timestamp_micros() as f64,
        json: encode(parked, "parked invocation")?,
    })
}

/// Park a run; a run already parked keeps its place. The publication does the same
/// together with the status.
pub(crate) async fn park(pool: &RedisPool, parked: &ParkedInvocation) -> RustvelloResult<()> {
    let prefix = pool.prefix();
    let StoredParked {
        member,
        score,
        json,
    } = stored(parked)?;
    let mut conn = pool.conn().await?;
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("ZADD")
        .arg(format!("{prefix}orch:parked:{member}"))
        .arg("NX")
        .arg(score)
        .arg(parked.invocation_id.as_str())
        .ignore()
        .cmd("HSETNX")
        .arg(records_key(prefix))
        .arg(parked.invocation_id.as_str())
        .arg(json)
        .ignore()
        .cmd("ZADD")
        .arg(keys_key(prefix))
        .arg(0)
        .arg(member)
        .ignore();
    pipe.query_async::<()>(&mut conn).await.map_err(redis_err)
}

/// KEYS: the parked runs of the key, their records, the keys with parked runs. ARGV:
/// prefix and the member of the last set. Returns the record of the run that got the
/// place, or an empty text when it only removed runs that do not wait any more: then the
/// caller asks again.
pub(crate) const RESERVE_LUA: &str = r#"
local p, name = ARGV[1], ARGV[2]
for _ = 1, LOOKS do
    local first = redis.call('ZRANGE', KEYS[1], 0, 0)
    if #first == 0 then
        redis.call('ZREM', KEYS[3], name)
        return false
    end
    local id = first[1]
    local record = redis.call('HGET', KEYS[2], id)
    local waits = record and status_of(p, id) == 'ConcurrencyControlled'
    if waits and not take_place(p, id, name, tonumber(cjson.decode(record)['limit'])) then
        return false
    end
    redis.call('ZREM', KEYS[1], id)
    redis.call('HDEL', KEYS[2], id)
    if waits then
        if redis.call('EXISTS', KEYS[1]) == 0 then redis.call('ZREM', KEYS[3], name) end
        return record
    end
end
return ''
"#;

/// Atomically reserve a free place of `(task, cc_key)` for its oldest parked
/// run (indexing it like slot admission) and remove it from the parked set.
pub(crate) async fn reserve_next(
    pool: &RedisPool,
    task_id: &TaskId,
    cc_key: &str,
) -> RustvelloResult<Option<ParkedInvocation>> {
    static SCRIPT: LazyLock<redis::Script> =
        LazyLock::new(|| list_script(&[PLACES_LUA, RESERVE_LUA].concat()));
    let prefix = pool.prefix();
    let task = task_id.to_string();
    let mut conn = pool.conn().await?;
    loop {
        let record: Option<String> = SCRIPT
            .key(queue_key(prefix, &task, cc_key))
            .key(records_key(prefix))
            .key(keys_key(prefix))
            .arg(prefix)
            .arg(member(&task, cc_key))
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        if record.as_deref() != Some("") {
            return record.as_deref().map(decode).transpose();
        }
    }
}

/// KEYS: the parked runs of the key, and their records. ARGV: the limit, and how many
/// runs to look at. Only the number changes in a record: reading and writing all of it
/// would round its priority. Returns how many it changed.
const RAISE_LUA: &str = r#"
local limit, raised = tonumber(ARGV[1]), 0
for _, id in ipairs(redis.call('ZRANGE', KEYS[1], 0, tonumber(ARGV[2]) - 1)) do
    local record = redis.call('HGET', KEYS[2], id)
    -- A quote inside a text is written \", so the first match is the field itself.
    local stored = record and string.match(record, '"limit":(%d+)')
    if stored and tonumber(stored) < limit then
        record = string.gsub(record, '"limit":%d+', '"limit":' .. ARGV[1], 1)
        redis.call('HSET', KEYS[2], id, record)
        raised = raised + 1
    end
end
return raised
"#;

/// Give this limit to the `most` oldest parked runs of a key that have a smaller one.
/// Returns how many.
pub(crate) async fn raise_limit(
    pool: &RedisPool,
    task_id: &TaskId,
    cc_key: &str,
    limit: u32,
    most: usize,
) -> RustvelloResult<usize> {
    static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| redis::Script::new(RAISE_LUA));
    // To the script, none would mean all.
    if most == 0 {
        return Ok(0);
    }
    let prefix = pool.prefix();
    let mut conn = pool.conn().await?;
    SCRIPT
        .key(queue_key(prefix, &task_id.to_string(), cc_key))
        .key(records_key(prefix))
        .arg(limit)
        .arg(most)
        .invoke_async(&mut conn)
        .await
        .map_err(redis_err)
}

/// Those of `ids` that are parked.
pub(crate) async fn among(
    pool: &RedisPool,
    ids: &[InvocationId],
) -> RustvelloResult<Vec<InvocationId>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let records = records_key(pool.prefix());
    let mut pipe = redis::pipe();
    for id in ids {
        pipe.hexists(&records, id.as_str());
    }
    let mut conn = pool.conn().await?;
    let found: Vec<bool> = pipe.query_async(&mut conn).await.map_err(redis_err)?;
    let parked = ids.iter().zip(found).filter(|(_, is_parked)| *is_parked);
    Ok(parked.map(|(id, _)| id.clone()).collect())
}

/// One page of the keys with parked runs, optionally for one task.
pub(crate) async fn keys(
    pool: &RedisPool,
    task_id: Option<&TaskId>,
    after: Option<&(TaskId, String)>,
    size: PageSize,
) -> RustvelloResult<Page<(TaskId, String), (TaskId, String)>> {
    let begin = task_id.map_or_else(String::new, |task| member(&task.to_string(), ""));
    let after = after.map(|(task, cc_key)| member(&task.to_string(), cc_key));
    let mut conn = pool.conn().await?;
    let members = names(
        &mut conn,
        &keys_key(pool.prefix()),
        &begin,
        after.as_deref(),
        size.and_one(),
    )
    .await?;
    let keys = members
        .iter()
        .map(|member| parse_member(member))
        .collect::<RustvelloResult<Vec<_>>>()?;
    Ok(Page::of(keys, size, Clone::clone))
}

/// KEYS: the parked runs of the key, and their records. ARGV: time and id of the place
/// that the page begins after, and how many.
const LIST_LUA: &str = r#"
local found = page_after(KEYS[1], ARGV[1], ARGV[2], tonumber(ARGV[3]), false)
local records = {}
for n = 1, #found, 2 do
    local record = redis.call('HGET', KEYS[2], found[n])
    if record then table.insert(records, record) end
end
return records
"#;

/// One page of the parked runs of a key, oldest first.
pub(crate) async fn list(
    pool: &RedisPool,
    task_id: &TaskId,
    cc_key: &str,
    after: Option<&SinceCursor>,
    size: PageSize,
) -> RustvelloResult<Page<ParkedInvocation, SinceCursor>> {
    static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| list_script(LIST_LUA));
    let prefix = pool.prefix();
    let after = after.map(|after| place(after.since, after.id.as_str()));
    let (score, id) = place_args(after.as_ref());
    let mut conn = pool.conn().await?;
    let records: Vec<String> = SCRIPT
        .key(queue_key(prefix, &task_id.to_string(), cc_key))
        .key(records_key(prefix))
        .arg(score)
        .arg(id)
        .arg(size.and_one())
        .invoke_async(&mut conn)
        .await
        .map_err(redis_err)?;
    let parked = records
        .iter()
        .map(|json| decode(json))
        .collect::<RustvelloResult<Vec<_>>>()?;
    Ok(Page::of(parked, size, ParkedInvocation::cursor))
}

/// Remove a run from the parked set; returns whether it was parked.
pub(crate) async fn unpark(
    pool: &RedisPool,
    invocation_id: &InvocationId,
) -> RustvelloResult<bool> {
    let prefix = pool.prefix();
    let mut conn = pool.conn().await?;
    let record: Option<String> = conn
        .hget(records_key(prefix), invocation_id.as_str())
        .await
        .map_err(redis_err)?;
    let Some(record) = record else {
        return Ok(false);
    };
    let parked: ParkedInvocation = decode(&record)?;
    let task = parked.task_id.to_string();
    let script = redis::Script::new(
        r#"
        redis.call('ZREM', KEYS[1], ARGV[1])
        local removed = redis.call('HDEL', KEYS[2], ARGV[1])
        if redis.call('ZCARD', KEYS[1]) == 0 then redis.call('ZREM', KEYS[3], ARGV[2]) end
        return removed
        "#,
    );
    let removed: i32 = script
        .key(queue_key(prefix, &task, &parked.cc_key))
        .key(records_key(prefix))
        .key(keys_key(prefix))
        .arg(invocation_id.as_str())
        .arg(member(&task, &parked.cc_key))
        .invoke_async(&mut conn)
        .await
        .map_err(redis_err)?;
    Ok(removed == 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_proto::call::SerializedArguments;

    /// [`RAISE_LUA`] changes the first number with this name in the text of a record.
    #[test]
    fn the_first_limit_in_a_record_is_its_limit() {
        let mut args = SerializedArguments::new();
        args.insert("limit", "3");
        args.insert("text", r#""limit":4"#);
        let task = TaskId::new("orders", "pay");
        let id = InvocationId::new();
        let parked = ParkedInvocation::new(id, task, Some(&args), 7, "limit", 0.1);
        let json = stored(&parked).unwrap().json;
        let numbers: Vec<&str> = json
            .split("\"limit\":")
            .skip(1)
            .filter(|rest| rest.starts_with(|first: char| first.is_ascii_digit()))
            .collect();
        assert_eq!(numbers.len(), 1, "{json}");
        assert!(numbers[0].starts_with("7,"), "{json}");
    }
}
