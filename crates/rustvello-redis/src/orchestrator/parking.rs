//! Parked runs (`on_concurrency_limit = wait`).
//!
//! Layout under the key prefix `p`:
//! - `p orch:parked:<task>\x1f<cc_key>`: sorted set of parked ids, scored by park time;
//! - `p orch:parked_rec`: hash id -> JSON [`ParkedInvocation`], plus
//!   `cc_pairs` (the `(name, digest)` pairs its concurrency keys use);
//! - `p orch:parked_keys`: set of `<task>\x1f<cc_key>` with parked runs.
//!
//! Shared by the orchestrator and the publication.

use redis::AsyncCommands;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_proto::identifiers::{InvocationId, TaskId};

use crate::connection::{redis_err, RedisPool};

fn member(task: &str, cc_key: &str) -> String {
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

fn decode(json: &str) -> RustvelloResult<ParkedInvocation> {
    serde_json::from_str(json).map_err(|error| RustvelloError::Serialization {
        message: format!("parked invocation: {error}"),
    })
}

/// Park a run; a run already parked keeps its place.
pub(crate) async fn park(pool: &RedisPool, parked: &ParkedInvocation) -> RustvelloResult<()> {
    let prefix = pool.prefix();
    let task = parked.task_id.to_string();
    // The wake script builds index keys from digests, which Lua cannot
    // compute: store the pairs with the record.
    let mut record =
        serde_json::to_value(parked).map_err(|error| RustvelloError::Serialization {
            message: format!("parked invocation: {error}"),
        })?;
    if let Some(fields) = record.as_object_mut() {
        fields.insert(
            "cc_pairs".into(),
            serde_json::json!(parked.cc_args.cc_arg_pairs()),
        );
    }
    let json = record.to_string();
    let mut conn = pool.conn().await?;
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("ZADD")
        .arg(queue_key(prefix, &task, &parked.cc_key))
        .arg("NX")
        .arg(parked.parked_at.timestamp_micros() as f64)
        .arg(parked.invocation_id.as_str())
        .ignore()
        .cmd("HSETNX")
        .arg(records_key(prefix))
        .arg(parked.invocation_id.as_str())
        .arg(json)
        .ignore()
        .cmd("SADD")
        .arg(keys_key(prefix))
        .arg(member(&task, &parked.cc_key))
        .ignore();
    pipe.query_async::<()>(&mut conn).await.map_err(redis_err)
}

/// Atomically reserve a free place of `(task, cc_key)` for its oldest parked
/// run (indexing it like slot admission) and remove it from the parked set.
pub(crate) async fn reserve_next(
    pool: &RedisPool,
    task_id: &TaskId,
    cc_key: &str,
) -> RustvelloResult<Option<ParkedInvocation>> {
    let prefix = pool.prefix();
    let task = task_id.to_string();
    let script = redis::Script::new(
        r#"
        local p, task, keys_member = ARGV[1], ARGV[2], ARGV[3]
        while true do
            local first = redis.call('ZRANGE', KEYS[1], 0, 0)
            if #first == 0 then
                redis.call('SREM', KEYS[3], keys_member)
                return false
            end
            local id = first[1]
            local record = redis.call('HGET', KEYS[2], id)
            local status = redis.call('GET', p .. 'orch:status:' .. id)
            local waiting = false
            if record and status then
                waiting = cjson.decode(status)['status'] == 'ConcurrencyControlled'
            end
            if not waiting then
                redis.call('ZREM', KEYS[1], id)
                redis.call('HDEL', KEYS[2], id)
            else
                local parked = cjson.decode(record)
                local pair_keys = {}
                for _, pair in ipairs(parked['cc_pairs'] or {}) do
                    table.insert(pair_keys, p .. 'orch:cc:' .. task .. '\31' .. pair[1] .. '\31' .. pair[2])
                end
                if #pair_keys == 0 then
                    table.insert(pair_keys, p .. 'orch:cc:' .. task .. '\31\31')
                end
                local intersection = nil
                for _, key in ipairs(pair_keys) do
                    local members = redis.call('SMEMBERS', key)
                    local next_set = {}
                    for _, m in ipairs(members) do
                        if intersection == nil or intersection[m] then next_set[m] = true end
                    end
                    intersection = next_set
                end
                local active = 0
                for m, _ in pairs(intersection or {}) do
                    if m ~= id then active = active + 1 end
                end
                if active >= tonumber(parked['limit']) then return false end
                local reverse = p .. 'orch:cc_rev:' .. id
                for _, key in ipairs(pair_keys) do
                    redis.call('SADD', key, id)
                    redis.call('SADD', reverse, key)
                end
                redis.call('ZREM', KEYS[1], id)
                redis.call('HDEL', KEYS[2], id)
                if redis.call('ZCARD', KEYS[1]) == 0 then
                    redis.call('SREM', KEYS[3], keys_member)
                end
                return record
            end
        end
        "#,
    );
    let mut conn = pool.conn().await?;
    let record: Option<String> = script
        .key(queue_key(prefix, &task, cc_key))
        .key(records_key(prefix))
        .key(keys_key(prefix))
        .arg(prefix)
        .arg(&task)
        .arg(member(&task, cc_key))
        .invoke_async(&mut conn)
        .await
        .map_err(redis_err)?;
    record.as_deref().map(decode).transpose()
}

/// Keys with parked runs, optionally for one task.
pub(crate) async fn keys(
    pool: &RedisPool,
    task_id: Option<&TaskId>,
) -> RustvelloResult<Vec<(TaskId, String)>> {
    let mut conn = pool.conn().await?;
    let members: Vec<String> = conn
        .smembers(keys_key(pool.prefix()))
        .await
        .map_err(redis_err)?;
    let mut found = Vec::new();
    for entry in members {
        let Some((task, cc_key)) = entry.split_once('\x1f') else {
            continue;
        };
        let task = task
            .parse::<TaskId>()
            .map_err(|error| RustvelloError::Serialization {
                message: format!("parked task id {task}: {error}"),
            })?;
        if task_id.is_none_or(|wanted| *wanted == task) {
            found.push((task, cc_key.to_owned()));
        }
    }
    Ok(found)
}

/// Parked runs of one key, oldest first.
pub(crate) async fn list(
    pool: &RedisPool,
    task_id: &TaskId,
    cc_key: &str,
) -> RustvelloResult<Vec<ParkedInvocation>> {
    let prefix = pool.prefix();
    let mut conn = pool.conn().await?;
    let ids: Vec<String> = conn
        .zrange(queue_key(prefix, &task_id.to_string(), cc_key), 0, -1)
        .await
        .map_err(redis_err)?;
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let records: Vec<Option<String>> = redis::cmd("HMGET")
        .arg(records_key(prefix))
        .arg(&ids)
        .query_async(&mut conn)
        .await
        .map_err(redis_err)?;
    records.iter().flatten().map(|json| decode(json)).collect()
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
    let parked = decode(&record)?;
    let task = parked.task_id.to_string();
    let script = redis::Script::new(
        r#"
        redis.call('ZREM', KEYS[1], ARGV[1])
        local removed = redis.call('HDEL', KEYS[2], ARGV[1])
        if redis.call('ZCARD', KEYS[1]) == 0 then redis.call('SREM', KEYS[3], ARGV[2]) end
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
