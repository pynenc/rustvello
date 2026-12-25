//! Crash-consistent publication for co-located Redis runtime ports.

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use redis::AsyncCommands;
use rustvello_core::{
    broker::validate_routing,
    error::{status_machine_error_to_rustvello, RustvelloError, RustvelloResult},
    orchestrator::claim_refused,
    publication::{
        PublicationChange, PublicationDomain, PublicationRoute, RuntimePublication,
        SubmissionPublication,
    },
    rate::{waited_message, RateRequest, RatedClaim},
};
use rustvello_proto::{
    call::SerializedArguments,
    identifiers::{InvocationId, RunnerId},
    invocation::{ExecutionAttemptIdentity, InvocationDTO, InvocationHistory, TraceContextCarrier},
    payload::Payload,
    status::{status_record_transition, InvocationStatus, InvocationStatusRecord},
};

use crate::broker::{delay_millis, line_script};
use crate::connection::{redis_err, RedisPool};
use crate::orchestrator::rate::{joined_at, key_text, policy_args, time, CLAIM_LUA};

/// Body of [`RuntimePublication::submit`]. ARGV 14 is the key of the rate limit,
/// empty without one; the limit itself follows from 23 on.
const SUBMIT_LUA: &str = r#"
local p = ARGV[1]
local id = ARGV[2]
local publication = p .. 'publication:submission:' .. id
local existing = redis.call('GET', publication)
if existing then
    if existing == '' then return -2 end
    if existing ~= ARGV[3] then return -3 end
    return 0
end
local inv_key = p .. 'state:inv:' .. id
local status_key = p .. 'orch:status:' .. id
if redis.call('EXISTS', inv_key, status_key, p .. 'state:history:' .. id,
    p .. 'state:result:' .. id, p .. 'state:error:' .. id,
    p .. 'state:wf_data:' .. id) > 0 then return -6 end
local call_key = p .. 'state:call:' .. ARGV[5]
local old_call = redis.call('GET', call_key)
if old_call and old_call ~= ARGV[6] then return -5 end
if is_full(p, ARGV[13]) then return -4 end

redis.call('SET', inv_key, ARGV[4])
redis.call('SET', call_key, ARGV[6])
redis.call('SET', status_key, ARGV[7])
redis.call('SADD', p .. 'orch:task_inv:' .. ARGV[10], id)
redis.call('SADD', p .. 'orch:call_inv:' .. ARGV[5], id)
redis.call('SADD', p .. 'orch:inv_idx:' .. id,
    p .. 'orch:task_inv:' .. ARGV[10], p .. 'orch:call_inv:' .. ARGV[5])
redis.call('SADD', p .. 'state:call_inv:' .. ARGV[5], id)
redis.call('RPUSH', p .. 'state:history:' .. id, ARGV[8])
redis.call('ZADD', p .. 'state:history_ts', ARGV[9], ARGV[8])
if ARGV[15] ~= '' then redis.call('SADD', p .. 'state:wf:' .. ARGV[15], id) end
if ARGV[16] ~= '' then redis.call('SADD', p .. 'state:child:' .. ARGV[16], id) end
if ARGV[19] == '1' and ARGV[15] ~= '' then
    redis.call('SADD', p .. 'state:wf_types', ARGV[17])
    redis.call('HSET', p .. 'state:wf_runs:' .. ARGV[17], ARGV[15], ARGV[18])
end
if ARGV[21] ~= '' then redis.call('SETNX', p .. 'state:runner:' .. ARGV[20], ARGV[21]) end
local pairs = cjson.decode(ARGV[22])
local reverse = p .. 'orch:cc_rev:' .. id
for _, pair in ipairs(pairs) do
    local key = p .. 'orch:cc:' .. ARGV[10] .. '\31' .. pair[1] .. '\31' .. pair[2]
    redis.call('SADD', key, id)
    redis.call('SADD', reverse, key)
end
local member = new_member(p, id)
if ARGV[14] == '' then
    enqueue(p, id, ARGV[11], member, ARGV[12], ARGV[10])
else
    local entry = {member = member, queue = ARGV[11], priority = ARGV[12]}
    join_line(p, id, entry, ARGV[14], policy_at(23), server_now_us())
end
add_count(p, 1)
redis.call('SET', publication, ARGV[3])
return 1
"#;

/// Body of [`RuntimePublication::change`].
const CHANGE_LUA: &str = r#"
local p, id = ARGV[1], ARGV[2]
if redis.call('GET', KEYS[1]) ~= ARGV[3] then return 0 end
if ARGV[21] ~= '' then
    local heartbeat = redis.call('GET', ARGV[21])
    if ARGV[22] == '__missing__' then
        if heartbeat then return -2 end
    elseif heartbeat ~= ARGV[22] then return -2 end
end
local queued = ARGV[17] == '1'
if queued and is_full(p, ARGV[20]) and not has_entry(p, id) then return -4 end
local had = forget_entry(p, id)
add_count(p, (queued and 1 or 0) - (had and 1 or 0))
redis.call('SET', KEYS[1], ARGV[4])
redis.call('SET', p .. 'state:inv:' .. id, ARGV[5])
redis.call('RPUSH', p .. 'state:history:' .. id, ARGV[6])
redis.call('ZADD', p .. 'state:history_ts', ARGV[8], ARGV[6])
if ARGV[7] ~= '' then
    redis.call('RPUSH', p .. 'state:history:' .. id, ARGV[7])
    redis.call('ZADD', p .. 'state:history_ts', ARGV[9], ARGV[7])
end
if ARGV[10] == 'result' then redis.call('SET', p .. 'state:result:' .. id, ARGV[11]) end
if ARGV[10] == 'error' then redis.call('SET', p .. 'state:error:' .. id, ARGV[11]) end
if ARGV[12] == '1' then redis.call('INCR', p .. 'orch:retries:' .. id) end
if queued then
    enqueue_after(p, id, ARGV[18], new_member(p, id), ARGV[19], ARGV[16], ARGV[23])
end
if ARGV[13] == '1' then
    redis.call('DEL', p .. 'orch:waiters:' .. id)
    local reverse = p .. 'orch:cc_rev:' .. id
    for _, key in ipairs(redis.call('SMEMBERS', reverse)) do redis.call('SREM', key, id) end
    redis.call('DEL', reverse)
    if ARGV[14] == '1' then redis.call('ZADD', p .. 'orch:auto_purge', ARGV[15], id) end
end
return 1
"#;

/// A run as it is stored.
struct StoredRun {
    /// As stored, to notice a change.
    status_json: String,
    status: InvocationStatusRecord,
    invocation: InvocationDTO,
}

pub(crate) struct RedisPublication {
    pool: Arc<RedisPool>,
}

impl RedisPublication {
    pub(crate) fn new(pool: Arc<RedisPool>) -> Self {
        Self { pool }
    }

    async fn current(&self, id: &InvocationId) -> RustvelloResult<StoredRun> {
        let mut conn = self.pool.conn().await?;
        let stored = self
            .read_run(id)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        decode_run(id, stored)
    }

    /// The commands whose answers [`decode_run`] takes.
    fn read_run(&self, id: &InvocationId) -> redis::Pipeline {
        let prefix = self.pool.prefix();
        let mut pipe = redis::pipe();
        pipe.get(format!("{prefix}orch:status:{}", id.as_str()))
            .get(format!("{prefix}state:inv:{}", id.as_str()));
        pipe
    }
}

fn decode_run(
    id: &InvocationId,
    (status_json, invocation_json): (Option<String>, Option<String>),
) -> RustvelloResult<StoredRun> {
    let status_json = status_json.ok_or_else(|| RustvelloError::InvocationNotFound {
        invocation_id: id.clone(),
    })?;
    let invocation_json =
        invocation_json.ok_or_else(|| configuration("invocation state is incomplete"))?;
    Ok(StoredRun {
        status: decode(&status_json, "status record")?,
        invocation: decode(&invocation_json, "invocation")?,
        status_json,
    })
}

fn configuration(message: impl Into<String>) -> RustvelloError {
    RustvelloError::Configuration {
        message: message.into(),
    }
}

fn encode<T: serde::Serialize>(value: &T, purpose: &str) -> RustvelloResult<String> {
    serde_json::to_string(value).map_err(|error| RustvelloError::Serialization {
        message: format!("{purpose}: {error}"),
    })
}

fn decode<T: serde::de::DeserializeOwned>(value: &str, purpose: &str) -> RustvelloResult<T> {
    serde_json::from_str(value).map_err(|error| RustvelloError::Serialization {
        message: format!("{purpose}: {error}"),
    })
}

fn history_json(
    id: &InvocationId,
    record: &InvocationStatusRecord,
    runner: &RunnerId,
    message: Option<String>,
) -> RustvelloResult<String> {
    encode(
        &InvocationHistory::new(id.clone(), record.clone(), message).with_runner(runner.clone()),
        "invocation history",
    )
}

fn validate_route(route: &PublicationRoute) -> RustvelloResult<()> {
    validate_routing(&route.queue, route.priority)?;
    if route.queue.len() > 256 {
        return Err(configuration("queue name exceeds 256 bytes"));
    }
    Ok(())
}

#[async_trait]
impl RuntimePublication for RedisPublication {
    fn domain(&self) -> PublicationDomain {
        Arc::clone(&self.pool.domain)
    }

    /// A delayed retry is written to the queue's delayed set in the same
    /// script as the Retry status, history and retry counter; the due time is
    /// taken from the Redis server clock.
    fn supports_delayed_retry(&self) -> bool {
        true
    }

    fn limits_rates(&self) -> bool {
        true
    }

    /// One script checks the status, spends the start, sets `Pending` and calls the
    /// next runs, so nothing is lost or wasted. `entry` is not needed: Redis hands
    /// out none, and a retry is only taken once its queue entry is due.
    async fn claim_rated(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        _entry: Option<i64>,
        rate: &RateRequest,
    ) -> RustvelloResult<Option<RatedClaim>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| line_script(CLAIM_LUA));
        validate_route(&rate.route)?;
        let prefix = self.pool.prefix();
        let key = key_text(&rate.key);
        let mut conn = self.pool.conn().await?;
        for _ in 0..8 {
            let (status_json, invocation_json, line): (
                Option<String>,
                Option<String>,
                Option<String>,
            ) = self
                .read_run(id)
                .hget(format!("{prefix}rate:runs"), id.as_str())
                .query_async(&mut conn)
                .await
                .map_err(redis_err)?;
            let StoredRun {
                status_json,
                status: old,
                mut invocation,
            } = decode_run(id, (status_json, invocation_json))?;
            if !old.status.is_available_for_run() {
                return Err(claim_refused(id, old.status));
            }
            let record =
                status_record_transition(Some(&old), InvocationStatus::Pending, Some(runner))
                    .map_err(|error| status_machine_error_to_rustvello(error, id, old.status))?;
            invocation.status = record.status;
            invocation.updated_at = record.timestamp;
            let line = line.unwrap_or_default();
            let message = joined_at(&line, &key).map(waited_message);

            let answer: Vec<String> = SCRIPT
                .key(format!("{prefix}orch:status:{}", id.as_str()))
                .arg(prefix)
                .arg(id.as_str())
                .arg(&status_json)
                .arg(&line)
                .arg(&key)
                .arg(policy_args(&rate.label, rate.policy))
                .arg(rate.policy.window_us())
                .arg(&rate.route.queue)
                .arg(rate.route.priority)
                .arg(i32::from(old.status == InvocationStatus::Retry))
                .arg(encode(&record, "status record")?)
                .arg(encode(&invocation, "invocation")?)
                .arg(history_json(id, &record, runner, message)?)
                .arg(record.timestamp.timestamp_millis())
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            let us = answer.get(1).and_then(|us| us.parse::<i64>().ok());
            match answer.first().map(String::as_str) {
                Some("changed") => {}
                Some("early") => return Err(claim_refused(id, old.status)),
                Some("waiting") => return Ok(Some(RatedClaim::waiting(us.map(time)))),
                Some("started") => {
                    let waited = us.map(|us| Duration::from_micros(us.max(0).unsigned_abs()));
                    return Ok(Some(RatedClaim::started(record, waited)));
                }
                _ => return Err(configuration("unexpected Redis claim response")),
            }
        }
        Err(configuration("status changed concurrently"))
    }

    async fn begin_execution(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        retries: u32,
        incoming: &TraceContextCarrier,
    ) -> RustvelloResult<ExecutionAttemptIdentity> {
        use rustvello_core::execution::{next_execution_identity, IDENTITY_KEY};

        for _ in 0..8 {
            let StoredRun {
                status_json,
                status,
                ..
            } = self.current(id).await?;
            if status.status != InvocationStatus::Running
                || status.runner_id.as_ref() != Some(runner)
            {
                return Err(configuration(
                    "execution identity requires current Running ownership",
                ));
            }
            let key = format!("{}state:wf_data:{}", self.pool.prefix(), id.as_str());
            let mut conn = self.pool.conn().await?;
            let prior_json: Option<String> =
                conn.hget(&key, IDENTITY_KEY).await.map_err(redis_err)?;
            // Workflow data holds payload text; the identity is always inline.
            let prior = prior_json
                .as_deref()
                .map(|value| {
                    let payload = Payload::decode_text(value).map_err(|error| {
                        RustvelloError::Serialization {
                            message: format!("execution identity: {error}"),
                        }
                    })?;
                    let text = rustvello_core::payload::expect_inline(&payload, IDENTITY_KEY)?;
                    decode(text, "execution identity")
                })
                .transpose()?;
            let identity = next_execution_identity(prior, retries, incoming)?;
            let identity_json =
                Payload::Inline(encode(&identity, "execution identity")?).encode_text();
            let script = redis::Script::new(
                r#"
                if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
                local current = redis.call('HGET', KEYS[2], ARGV[2])
                if ARGV[3] == 'missing' then
                    if current then return 0 end
                elseif current ~= ARGV[3] then
                    return 0
                end
                redis.call('HSET', KEYS[2], ARGV[2], ARGV[4])
                return 1
                "#,
            );
            let changed: i32 = script
                .key(format!("{}orch:status:{}", self.pool.prefix(), id.as_str()))
                .key(key)
                .arg(&status_json)
                .arg(IDENTITY_KEY)
                .arg(prior_json.as_deref().unwrap_or("missing"))
                .arg(&identity_json)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            if changed == 1 {
                return Ok(identity);
            }
        }
        Err(configuration("execution identity changed concurrently"))
    }

    async fn submit(&self, s: SubmissionPublication) -> RustvelloResult<bool> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| line_script(SUBMIT_LUA));
        validate_route(&s.route)?;
        // Where the run is queued.
        let route = s.rate.as_ref().map_or(&s.route, |rate| &rate.route);
        validate_route(route)?;
        let inv = &s.invocation;
        if inv.task_id != s.call.task_id || inv.call_id != s.call.call_id {
            return Err(configuration("invocation and call identities differ"));
        }
        let identity = encode(
            &serde_json::json!({
                "call": s.call,
                "parent": inv.parent_invocation_id,
                "workflow": inv.workflow,
                "trace": inv.trace_context,
                "queue": s.route.queue,
                "priority": s.route.priority,
                "workflow_root": s.workflow_root,
                "cc": s.cc_arguments,
            }),
            "submission identity",
        )?;
        if identity.len() > self.pool.options.max_payload_bytes as usize {
            return Err(configuration("submission exceeds payload limit"));
        }

        let invocation_json = encode(inv, "invocation")?;
        let call_json = encode(&s.call, "call")?;
        let status = InvocationStatusRecord {
            status: InvocationStatus::Registered,
            runner_id: Some(s.runner_id.clone()),
            timestamp: Utc::now(),
        };
        let status_json = encode(&status, "status record")?;
        let history = history_json(&inv.invocation_id, &status, &s.runner_id, None)?;
        let workflow_id = inv
            .workflow
            .as_ref()
            .map(|workflow| workflow.workflow_id.as_str())
            .unwrap_or_default();
        let workflow_type = inv
            .workflow
            .as_ref()
            .map(|workflow| workflow.workflow_type.to_string())
            .unwrap_or_default();
        let workflow_json = inv
            .workflow
            .as_ref()
            .map(|workflow| encode(workflow, "workflow"))
            .transpose()?
            .unwrap_or_default();
        let parent_id = inv
            .parent_invocation_id
            .as_ref()
            .map(InvocationId::as_str)
            .unwrap_or_default();
        let runner_json = s
            .runner_context
            .as_ref()
            .map(|context| encode(context, "runner context"))
            .transpose()?
            .unwrap_or_default();
        let cc_pairs = s
            .cc_arguments
            .as_ref()
            .map(SerializedArguments::cc_arg_pairs)
            .unwrap_or_default();
        let cc_json = encode(&cc_pairs, "concurrency keys")?;
        let mut conn = self.pool.conn().await?;
        let (rate_key, policy) = match &s.rate {
            Some(rate) => (key_text(&rate.key), policy_args(&rate.label, rate.policy)),
            None => (String::new(), Vec::new()),
        };
        let code: i32 = SCRIPT
            .arg(self.pool.prefix())
            .arg(inv.invocation_id.as_str())
            .arg(identity)
            .arg(invocation_json)
            .arg(s.call.call_id.to_string())
            .arg(call_json)
            .arg(status_json)
            .arg(history)
            .arg(status.timestamp.timestamp_millis())
            .arg(inv.task_id.to_string())
            .arg(&route.queue)
            .arg(route.priority)
            .arg(self.pool.options.max_queue_rows)
            .arg(rate_key)
            .arg(workflow_id)
            .arg(parent_id)
            .arg(workflow_type)
            .arg(workflow_json)
            .arg(if s.workflow_root { "1" } else { "0" })
            .arg(s.runner_id.as_str())
            .arg(runner_json)
            .arg(cc_json)
            .arg(policy)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        match code {
            1 => Ok(true),
            0 => Ok(false),
            -2 => Err(configuration("submission ID was removed; use a fresh ID")),
            -3 => Err(configuration(
                "submission ID already accepted with different content or lineage",
            )),
            -4 => Err(configuration("Redis queue admission capacity reached")),
            -5 => Err(configuration("call identity already has different content")),
            -6 => Err(configuration(
                "submission ID belongs to a legacy invocation; use a fresh ID",
            )),
            _ => Err(configuration("unexpected Redis publication response")),
        }
    }

    async fn change(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        change: PublicationChange,
        auto_purge: bool,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| line_script(CHANGE_LUA));
        for _ in 0..8 {
            let StoredRun {
                status_json: old_json,
                status: old,
                mut invocation,
            } = self.current(id).await?;
            let mut heartbeat_key = String::new();
            let mut heartbeat_value = String::new();
            let mut records = Vec::with_capacity(2);
            let route = match &change {
                PublicationChange::Recover {
                    status,
                    stale_after_seconds,
                    route,
                } => {
                    let expected = match status {
                        InvocationStatus::PendingRecovery => InvocationStatus::Pending,
                        InvocationStatus::RunningRecovery => InvocationStatus::Running,
                        _ => return Err(configuration("invalid recovery status")),
                    };
                    if old.status != expected {
                        return Ok(None);
                    }
                    let cutoff = Utc::now()
                        - chrono::Duration::seconds((*stale_after_seconds).min(31_536_000) as i64);
                    let last_seen = if expected == InvocationStatus::Pending {
                        Some(old.timestamp)
                    } else {
                        heartbeat_key = format!(
                            "{}orch:heartbeat:{}",
                            self.pool.prefix(),
                            old.runner_id
                                .as_ref()
                                .map(RunnerId::as_str)
                                .unwrap_or_default()
                        );
                        let mut conn = self.pool.conn().await?;
                        let value: Option<String> =
                            conn.get(&heartbeat_key).await.map_err(redis_err)?;
                        heartbeat_value = value.clone().unwrap_or_else(|| "__missing__".into());
                        value
                            .as_deref()
                            .map(chrono::DateTime::parse_from_rfc3339)
                            .transpose()
                            .map_err(|_| configuration("invalid runner heartbeat"))?
                            .map(|value| value.with_timezone(&Utc))
                    };
                    if last_seen.is_some_and(|timestamp| timestamp >= cutoff) {
                        return Ok(None);
                    }
                    let recovery = status_record_transition(Some(&old), *status, Some(runner))
                        .map_err(|error| {
                            status_machine_error_to_rustvello(error, id, old.status)
                        })?;
                    records.push(recovery.clone());
                    records.push(
                        status_record_transition(
                            Some(&recovery),
                            InvocationStatus::Rerouted,
                            Some(runner),
                        )
                        .map_err(|error| {
                            status_machine_error_to_rustvello(error, id, recovery.status)
                        })?,
                    );
                    Some(route)
                }
                PublicationChange::Retry(route)
                | PublicationChange::Reroute(route)
                | PublicationChange::DelayedRetry { route, .. } => Some(route),
                _ => None,
            };
            let target = match &change {
                PublicationChange::Status(status) => *status,
                PublicationChange::Retry(_) | PublicationChange::DelayedRetry { .. } => {
                    InvocationStatus::Retry
                }
                PublicationChange::Success(_) => InvocationStatus::Success,
                PublicationChange::Failure(_) => InvocationStatus::Failed,
                PublicationChange::Recover { .. } => InvocationStatus::Rerouted,
                // The script drops the queued or leased entry; the run is
                // parked right after the status commits.
                PublicationChange::Park(_) => InvocationStatus::ConcurrencyControlled,
                PublicationChange::Reroute(_) => InvocationStatus::Rerouted,
                PublicationChange::Suspend(_) => {
                    return Err(configuration(
                        "Redis cannot suspend a workflow in one transaction",
                    ))
                }
            };
            if matches!(
                change,
                PublicationChange::Success(_) | PublicationChange::Failure(_)
            ) && (old.status != InvocationStatus::Running
                || old.runner_id.as_ref() != Some(runner))
            {
                return Err(RustvelloError::OwnershipViolation {
                    invocation_id: id.clone(),
                    from_status: old.status,
                    to_status: target,
                    current_owner: old
                        .runner_id
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_default(),
                    attempted_owner: runner.to_string(),
                    reason: "completion requires current Running ownership".into(),
                });
            }
            if records.is_empty() {
                records.push(
                    status_record_transition(Some(&old), target, Some(runner)).map_err(
                        |error| status_machine_error_to_rustvello(error, id, old.status),
                    )?,
                );
            }
            let final_record = records.last().expect("status transition exists").clone();
            invocation.status = final_record.status;
            invocation.updated_at = final_record.timestamp;
            let invocation_json = encode(&invocation, "invocation")?;
            let status_json = encode(&final_record, "status record")?;
            let histories = records
                .iter()
                .map(|record| history_json(id, record, runner, None))
                .collect::<RustvelloResult<Vec<_>>>()?;
            let (payload_mode, payload) = match &change {
                PublicationChange::Success(result) => ("result", result.encode_text()),
                PublicationChange::Failure(error) => ("error", encode(error, "task error")?),
                _ => ("none", String::new()),
            };
            if payload.len() > self.pool.options.max_payload_bytes as usize {
                return Err(configuration("completion payload exceeds limit"));
            }
            if let Some(route) = route {
                validate_route(route)?;
            }
            let task = invocation.task_id.to_string();
            let mut conn = self.pool.conn().await?;
            let route_queue = route.map(|value| value.queue.as_str()).unwrap_or_default();
            let route_priority = route.map_or(0.0, |value| value.priority);
            let delay_ms = match &change {
                PublicationChange::DelayedRetry { delay, .. } => delay_millis(*delay).to_string(),
                _ => String::new(),
            };
            let code: i32 = SCRIPT
                .key(format!("{}orch:status:{}", self.pool.prefix(), id.as_str()))
                .arg(self.pool.prefix())
                .arg(id.as_str())
                .arg(&old_json)
                .arg(status_json)
                .arg(invocation_json)
                .arg(&histories[0])
                .arg(histories.get(1).map(String::as_str).unwrap_or_default())
                .arg(records[0].timestamp.timestamp_millis())
                .arg(
                    records
                        .get(1)
                        .unwrap_or(&records[0])
                        .timestamp
                        .timestamp_millis(),
                )
                .arg(payload_mode)
                .arg(payload)
                .arg(
                    if matches!(
                        change,
                        PublicationChange::Retry(_) | PublicationChange::DelayedRetry { .. }
                    ) {
                        "1"
                    } else {
                        "0"
                    },
                )
                .arg(if final_record.status.is_terminal() {
                    "1"
                } else {
                    "0"
                })
                .arg(if auto_purge { "1" } else { "0" })
                .arg(final_record.timestamp.timestamp_millis())
                .arg(task)
                .arg(if route.is_some() { "1" } else { "0" })
                .arg(route_queue)
                .arg(route_priority)
                .arg(self.pool.options.max_queue_rows)
                .arg(heartbeat_key)
                .arg(heartbeat_value)
                .arg(delay_ms)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            match code {
                1 => {
                    if let PublicationChange::Park(parked) = &change {
                        // Not atomic with the status: a crash here leaves a
                        // ConcurrencyControlled run the maintenance sweep parks.
                        crate::orchestrator::parking::park(&self.pool, parked).await?;
                    }
                    return Ok(Some(final_record));
                }
                0 if matches!(change, PublicationChange::Recover { .. }) => return Ok(None),
                0 => continue,
                -2 => return Ok(None),
                -4 => return Err(configuration("Redis queue admission capacity reached")),
                _ => return Err(configuration("unexpected Redis transition response")),
            }
        }
        Err(configuration("status changed concurrently"))
    }
}
