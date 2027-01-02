//! Crash-consistent publication for co-located Redis runtime ports.

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use rustvello_core::{
    broker::validate_routing,
    error::{status_machine_error_to_rustvello, RustvelloError, RustvelloResult},
    execution::{next_execution_identity, IDENTITY_KEY},
    orchestrator::{claim_refused, require_not_started, MAX_WAKES_PER_KEY},
    page::WorkflowRun,
    publication::{
        PublicationChange, PublicationDomain, PublicationRoute, RuntimePublication,
        SubmissionPublication, SuspendPublication,
    },
    rate::{RateRequest, RatedClaim},
    suspension::{signal_key, SignalOutcome, Waiting, WAITING_KEY},
};
use rustvello_proto::{
    identifiers::{InvocationId, RunnerId, TaskId},
    invocation::{ExecutionAttemptIdentity, InvocationDTO, InvocationHistory, TraceContextCarrier},
    payload::Payload,
    status::{status_record_transition, InvocationStatus, InvocationStatusRecord},
};

use crate::broker::{delay_millis, entry_text, line_script};
use crate::connection::{redis_err, RedisPool};
use crate::failpoints::boundary;
use crate::lists::{decode, encode, micros, time};
use crate::orchestrator::concurrency::{place_name, PLACES_LUA};
use crate::orchestrator::parking;
use crate::orchestrator::rate::{joined_at, key_text, policy_args, CLAIM_LUA};
use crate::state_backend::decode_payload;

/// Body of [`RuntimePublication::submit`]. ARGV 9 is the time of the status and 23 the
/// one of the submission. ARGV 14 is the key of the rate limit, empty without one; the
/// limit itself follows from 25 on. ARGV 22 is the [`place_name`] of the run if its
/// limited arguments count from now on, else empty.
pub(crate) const SUBMIT_LUA: &str = r#"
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

local at = ARGV[23]
redis.call('SET', inv_key, ARGV[4])
redis.call('SET', call_key, ARGV[6])
add_run(p, id, ARGV[10], ARGV[5], at)
set_status(p, id, ARGV[7], ARGV[9])
redis.call('SADD', p .. 'state:call_inv:' .. ARGV[5], id)
add_history(p, id, ARGV[8], ARGV[9], ARGV[20], 'Registered')
if ARGV[15] ~= '' then redis.call('ZADD', p .. 'state:wf:' .. ARGV[15], at, id) end
if ARGV[16] ~= '' then redis.call('ZADD', p .. 'state:child:' .. ARGV[16], at, id) end
if ARGV[19] == '1' and ARGV[15] ~= '' then
    add_workflow_run(p, ARGV[17], ARGV[15], ARGV[18], at)
end
if ARGV[21] ~= '' and redis.call('EXISTS', p .. 'state:runner:' .. ARGV[20]) == 0 then
    save_runner(p, ARGV[20], ARGV[21], ARGV[24])
end
if ARGV[22] ~= '' then hold_place(p, id, ARGV[22]) end
local member = new_member(p, id)
if ARGV[14] == '' then
    enqueue(p, id, ARGV[11], member, ARGV[12], ARGV[10])
else
    local entry = {member = member, queue = ARGV[11], priority = ARGV[12]}
    join_line(p, id, entry, ARGV[14], policy_at(25), server_now_us())
end
add_count(p, 1)
redis.call('SET', publication, ARGV[3])
return 1
"#;

/// Body of [`RuntimePublication::change`]. KEYS: the status. ARGV: 1 prefix, 2 id,
/// 3 the status as it was read, 4 new status, 5 invocation, 6 and 7 history entries
/// (the second may be empty), 8 and 9 their times, 10 `result`, `error` or `none`,
/// 11 that payload, 12 whether it uses a retry, 13 whether it is final, 14 whether to
/// purge it later, 15 time, 16 task, 17 whether to queue it, 18 queue, 19 priority,
/// 20 the worker that must have died and 21 for how long (µs), 22 delay, 23 whether it
/// gives its concurrency place back, 24 whether it starts a retry, 25 what a workflow
/// waits for, 26 the field for it, 27 the signal that ends the wait, 28 to 30 the
/// parked run ([`parking::StoredParked`]), 31 whether the run has its status for as long
/// as 21, 32 the queue entry that starts the retry, if the worker names one, 33 who
/// changes it. The times of 8 and 9 are microseconds, the one of 15 milliseconds.
///
/// Returns 1, or another number if nothing changed, and then the keys whose parked runs
/// may have the place that the run gave back ([`parking::member`]).
///
/// The signs of life of a worker are on the clock of the server, so its look at them
/// here does not depend on how well the clocks of two machines agree.
///
/// The admission limit is not asked: a full queue must not lose a retry or a
/// recovery of a run that was accepted.
const CHANGE_LUA: &str = r#"
local p, id = ARGV[1], ARGV[2]
if redis.call('GET', KEYS[1]) ~= ARGV[3] then return {0, {}} end
if ARGV[20] ~= '' then
    local sign = last_sign(p, ARGV[20])
    if sign then
        if sign >= server_now_us() - tonumber(ARGV[21]) then return {-2, {}} end
    elseif ARGV[31] == '0' then
        -- A worker that just started has not sent one yet.
        return {-2, {}}
    end
end
-- A worker whose delivery is older than this retry must not cut its delay.
if ARGV[24] == '1' and not may_retry(p, id, ARGV[32]) then return {-5, {}} end
local queued = ARGV[17] == '1'
local had = forget_entry(p, id)
add_count(p, (queued and 1 or 0) - (had and 1 or 0))
set_status(p, id, ARGV[4], ARGV[9])
redis.call('SET', p .. 'state:inv:' .. id, ARGV[5])
-- Of two entries the first one is of a recovery, so only the last can be `Running`.
local status = status_in(ARGV[4])
if ARGV[7] == '' then
    add_history(p, id, ARGV[6], ARGV[8], ARGV[33], status)
else
    add_history(p, id, ARGV[6], ARGV[8], ARGV[33], '')
    add_history(p, id, ARGV[7], ARGV[9], ARGV[33], status)
end
if ARGV[10] == 'result' then redis.call('SET', p .. 'state:result:' .. id, ARGV[11]) end
if ARGV[10] == 'error' then redis.call('SET', p .. 'state:error:' .. id, ARGV[11]) end
if ARGV[12] == '1' then redis.call('INCR', p .. 'orch:retries:' .. id) end
local delay = ARGV[22]
if ARGV[25] ~= '' then
    local data = p .. 'state:wf_data:' .. id
    redis.call('HSET', data, ARGV[26], ARGV[25])
    -- The signal came first: nobody will send it again, so go on now.
    if ARGV[27] ~= '' and redis.call('HEXISTS', data, ARGV[27]) == 1 then delay = '' end
end
if queued then
    enqueue_after(p, id, ARGV[18], new_member(p, id), ARGV[19], ARGV[16], delay)
end
local wake = {}
if ARGV[23] == '1' then wake = keys_to_wake(p, ARGV[16], release_place(p, id)) end
if ARGV[28] ~= '' then
    redis.call('ZADD', p .. 'orch:parked:' .. ARGV[28], 'NX', ARGV[29], id)
    redis.call('HSET', p .. 'orch:parked_rec', id, ARGV[30])
    redis.call('ZADD', p .. 'orch:parked_keys', 0, ARGV[28])
end
if ARGV[13] == '1' then
    redis.call('DEL', p .. 'orch:waiters:' .. id)
    unmark_waited(p, id)
    if ARGV[14] == '1' then redis.call('ZADD', p .. 'orch:auto_purge', ARGV[15], id) end
end
return {1, wake}
"#;

/// Lua helper of [`CHANGE_LUA`]. `freed` are the names of the places that a run of `task`
/// gave back. Parked runs of another key cannot use them, but of a task with few keys all
/// are looked at, which repairs at once what a crash left. With more than 16 keys that
/// would cost each run that ends too much, and the maintenance does it.
const TO_WAKE_LUA: &str = r#"
local function keys_to_wake(p, task, freed)
    if #freed == 0 then return {} end
    local first = '[' .. task .. '\31'
    local keys = redis.call('ZRANGEBYLEX', p .. 'orch:parked_keys', first, first .. '\255',
        'LIMIT', 0, 17)
    if #keys <= 16 then return keys end
    keys = {}
    for _, name in ipairs(freed) do
        if redis.call('EXISTS', p .. 'orch:parked:' .. name) == 1 then table.insert(keys, name) end
    end
    return keys
end
"#;

/// Body of [`RuntimePublication::send_signal`]. KEYS: the status. ARGV: 1 prefix,
/// 2 id, 3 the status as it was read, 4 field of the signal, 5 its value, 6 whether
/// the workflow waits for it. Returns whether the value was stored, or -1 when the
/// status changed.
///
/// The status and what the workflow waits for change in one script, so the
/// unchanged status means that argument 6 still holds. An entry in the line of a
/// rate limit keeps its turn.
pub(crate) const SIGNAL_LUA: &str = r#"
local p, id = ARGV[1], ARGV[2]
if redis.call('GET', KEYS[1]) ~= ARGV[3] then return -1 end
local stored = redis.call('HSETNX', p .. 'state:wf_data:' .. id, ARGV[4], ARGV[5])
if ARGV[6] == '1' and not read_run(p, id) then
    local entry = find_entry(p, id)
    if entry and entry.due then promote(p, entry.queue, entry.member) end
end
return stored
"#;

/// Body of [`RuntimePublication::claim_and_begin`]. ARGV: 1 prefix, 2 id, 3 the queue
/// entry, 4 the identity of the attempt before as it was read, empty for none, 5 the
/// field for it, 6 the new one, 7 the status `Running` and 8 its time as the invocation
/// has it, 9 and 10 the history entries, 11 and 12 their times (µs), 13 the worker, then
/// the statuses of a run that can start.
///
/// Answers `begun`, `again` with the identity that was there instead, `refused` with the
/// status, `apart` for a run without its invocation here, or `missing`.
pub(crate) const BEGIN_LUA: &str = r#"
local p, id = ARGV[1], ARGV[2]
local record = redis.call('GET', p .. 'orch:status:' .. id)
if not record then return {'missing'} end
local invocation = redis.call('GET', p .. 'state:inv:' .. id)
if not invocation then return {'apart'} end
local status, can_start = status_in(record), false
for n = 14, #ARGV do can_start = can_start or ARGV[n] == status end
if not can_start or (status == 'Retry' and not may_retry(p, id, ARGV[3])) then
    return {'refused', record}
end
local data = p .. 'state:wf_data:' .. id
local before = redis.call('HGET', data, ARGV[5]) or ''
if before ~= ARGV[4] then return {'again', before} end

if forget_entry(p, id) then add_count(p, -1) end
set_status(p, id, ARGV[7], ARGV[12])
-- A quote inside a text is written \", so the first match is the field itself.
invocation = string.gsub(invocation, '"status":"%a+"', '"status":"Running"', 1)
invocation = string.gsub(invocation, '"updated_at":"[^"]*"', '"updated_at":' .. ARGV[8], 1)
redis.call('SET', p .. 'state:inv:' .. id, invocation)
add_history(p, id, ARGV[9], ARGV[11], ARGV[13], 'Pending')
add_history(p, id, ARGV[10], ARGV[12], ARGV[13], 'Running')
redis.call('HSET', data, ARGV[5], ARGV[6])
return {'begun'}
"#;

/// The script of [`CHANGE_LUA`], without the helpers of [`line_script`].
pub(crate) fn change_body() -> String {
    [PLACES_LUA, TO_WAKE_LUA, CHANGE_LUA].concat()
}

/// Name of a change in the failpoints.
fn operation(change: &PublicationChange) -> String {
    let name = match change {
        PublicationChange::Recover { .. } => "recover",
        PublicationChange::GiveUp { .. } => "give_up",
        PublicationChange::Retry { .. } | PublicationChange::DelayedRetry { .. } => "retry",
        PublicationChange::Suspend(_) => "suspend",
        PublicationChange::Reroute(_) => "reroute",
        PublicationChange::Park(_) => "park",
        PublicationChange::Success(_) | PublicationChange::Failure(_) => "complete",
        PublicationChange::Status(status) => return format!("status.{status}"),
    };
    name.to_owned()
}

/// Which runs a change may touch besides what the rules of the statuses say.
#[derive(Clone, Copy)]
enum Only {
    Any,
    /// While no worker has taken the run yet.
    NotStarted,
    /// A retry only with this queue entry.
    Entry(i64),
}

fn flag(value: bool) -> &'static str {
    if value {
        "1"
    } else {
        "0"
    }
}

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

    /// Status and invocation of a run, as text.
    async fn stored(&self, id: &InvocationId) -> RustvelloResult<(Option<String>, Option<String>)> {
        let mut conn = self.pool.conn().await?;
        self.read_run(id)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)
    }

    /// The commands whose answers [`decode_run`] takes.
    fn read_run(&self, id: &InvocationId) -> redis::Pipeline {
        let prefix = self.pool.prefix();
        let mut pipe = redis::pipe();
        pipe.get(format!("{prefix}orch:status:{}", id.as_str()))
            .get(format!("{prefix}state:inv:{}", id.as_str()));
        pipe
    }

    /// Give the places that a run just left to the parked runs of these keys. A wake lost
    /// here is repeated by the maintenance pass, so a failure is only logged.
    async fn wake_parked_keys(&self, keys: &[String], runner: &RunnerId) {
        for key in keys {
            let woken = match parking::parse_member(key) {
                Ok((task, cc_key)) => self.wake_parked_key(&task, &cc_key, runner).await,
                Err(error) => Err(error),
            };
            if let Err(error) = woken {
                tracing::warn!("waking parked runs of {key:?} failed (the sweep retries): {error}");
            }
        }
    }

    async fn wake_parked_key(
        &self,
        task: &TaskId,
        cc_key: &str,
        runner: &RunnerId,
    ) -> RustvelloResult<()> {
        for _ in 0..MAX_WAKES_PER_KEY {
            let Some(parked) = parking::reserve_next(&self.pool, task, cc_key).await? else {
                break;
            };
            let route = PublicationChange::Reroute(PublicationRoute {
                queue: parked.queue,
                priority: parked.priority,
            });
            match self
                .change(&parked.invocation_id, runner, route, false)
                .await
            {
                // Cancelled meanwhile, which gave the place back.
                Ok(_) | Err(RustvelloError::InvalidStatusTransition { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// [`RuntimePublication::change`], for the runs that `only` names.
    async fn apply(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        change: &PublicationChange,
        auto_purge: bool,
        only: Only,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| line_script(&change_body()));
        let operation = operation(change);
        boundary(&format!("{operation}.before_begin"), id.as_str()).await?;
        for _ in 0..8 {
            let stored = self.stored(id).await?;
            if !matches!(only, Only::Any) && matches!(stored, (Some(_), None)) {
                // Registered without the publication: the caller writes step by step.
                return Ok(None);
            }
            let StoredRun {
                status_json: old_json,
                status: old,
                mut invocation,
            } = decode_run(id, stored)?;
            if matches!(only, Only::NotStarted) {
                require_not_started(id, old.status)?;
            }
            let target = match change {
                PublicationChange::Status(status) => *status,
                PublicationChange::Retry { .. }
                | PublicationChange::DelayedRetry { .. }
                | PublicationChange::Suspend(_) => InvocationStatus::Retry,
                PublicationChange::Success(_) => InvocationStatus::Success,
                PublicationChange::Failure(_) | PublicationChange::GiveUp { .. } => {
                    InvocationStatus::Failed
                }
                PublicationChange::Park(_) => InvocationStatus::ConcurrencyControlled,
                PublicationChange::Recover { .. } | PublicationChange::Reroute(_) => {
                    InvocationStatus::Rerouted
                }
            };
            let route = match change {
                PublicationChange::Recover { route, .. }
                | PublicationChange::Retry { route, .. }
                | PublicationChange::Reroute(route)
                | PublicationChange::DelayedRetry { route, .. }
                | PublicationChange::Suspend(SuspendPublication { route, .. }) => Some(route),
                _ => None,
            };
            let mut records = Vec::with_capacity(2);
            let mut lost = LostRun::default();
            if let Some((status, stale_after_seconds)) = change.recovery() {
                let Some(found) = LostRun::look(&old, status, stale_after_seconds)? else {
                    return Ok(None);
                };
                lost = found;
                let recovery = status_record_transition(Some(&old), status, Some(runner))
                    .map_err(|error| status_machine_error_to_rustvello(error, id, old.status))?;
                let end = status_record_transition(Some(&recovery), target, Some(runner))
                    .map_err(|error| status_machine_error_to_rustvello(error, id, status))?;
                records.extend([recovery, end]);
            }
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
                .map(|record| history_json(id, record, runner, change.message()))
                .collect::<RustvelloResult<Vec<_>>>()?;
            let (payload_mode, payload) = match change {
                PublicationChange::Success(result) => ("result", result.encode_text()),
                PublicationChange::Failure(error) | PublicationChange::GiveUp { error, .. } => {
                    ("error", encode(error, "task error")?)
                }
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
            let delay_ms = match change {
                PublicationChange::DelayedRetry { delay, .. }
                | PublicationChange::Suspend(SuspendPublication { delay, .. }) => {
                    delay_millis(*delay).to_string()
                }
                _ => String::new(),
            };
            let uses_retry = matches!(
                change,
                PublicationChange::Retry { .. } | PublicationChange::DelayedRetry { .. }
            );
            // A rerouted run keeps its place: it was reserved for it, or it is the
            // one of the attempt that died, which the next attempt takes over.
            let ends_attempt = uses_retry || matches!(change, PublicationChange::Suspend(_));
            let is_final = final_record.status.is_terminal();
            let entry = match only {
                Only::Entry(entry) => entry_text(entry),
                Only::Any | Only::NotStarted => String::new(),
            };
            let starts_retry = old.status == InvocationStatus::Retry
                && final_record.status == InvocationStatus::Pending;
            let (waiting, signal) = match change {
                PublicationChange::Suspend(suspend) => (
                    suspend.waiting.encode_text(),
                    suspend.signal_key.as_deref().unwrap_or_default(),
                ),
                _ => (String::new(), ""),
            };
            let parked = match change {
                PublicationChange::Park(parked) => parking::stored(parked)?,
                _ => parking::StoredParked::default(),
            };
            let (code, wake): (i32, Vec<String>) = SCRIPT
                .key(format!("{}orch:status:{}", self.pool.prefix(), id.as_str()))
                .arg(self.pool.prefix())
                .arg(id.as_str())
                .arg(&old_json)
                .arg(status_json)
                .arg(invocation_json)
                .arg(&histories[0])
                .arg(histories.get(1).map(String::as_str).unwrap_or_default())
                .arg(records[0].timestamp.timestamp_micros())
                .arg(final_record.timestamp.timestamp_micros())
                .arg(payload_mode)
                .arg(payload)
                .arg(flag(uses_retry))
                .arg(flag(is_final))
                .arg(flag(auto_purge))
                .arg(final_record.timestamp.timestamp_millis())
                .arg(task)
                .arg(flag(route.is_some()))
                .arg(route_queue)
                .arg(route_priority)
                .arg(lost.runner)
                .arg(lost.after_us)
                .arg(delay_ms)
                .arg(flag(ends_attempt || is_final))
                .arg(flag(starts_retry))
                .arg(waiting)
                .arg(WAITING_KEY)
                .arg(signal)
                .arg(parked.member)
                .arg(parked.score)
                .arg(parked.json)
                .arg(flag(lost.is_old))
                .arg(entry)
                .arg(runner.as_str())
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            match code {
                1 => {
                    boundary(&format!("{operation}.after_commit"), id.as_str()).await?;
                    self.wake_parked_keys(&wake, runner).await;
                    return Ok(Some(final_record));
                }
                0 if change.recovery().is_some() => return Ok(None),
                0 => continue,
                -2 => return Ok(None),
                -5 => return Err(claim_refused(id, old.status)),
                _ => return Err(configuration("unexpected Redis transition response")),
            }
        }
        Err(configuration("status changed concurrently"))
    }
}

/// What the script looks at again before it changes a lost run.
#[derive(Default)]
struct LostRun {
    /// Whose signs of life count; empty when only the time of the status does.
    runner: String,
    after_us: i64,
    /// Whether the run is in its status for that long, on the clock of the workers.
    is_old: bool,
}

impl LostRun {
    /// `None`: the run is in another status, or not long enough in this one.
    fn look(
        old: &InvocationStatusRecord,
        recovery: InvocationStatus,
        stale_after_seconds: u64,
    ) -> RustvelloResult<Option<Self>> {
        let expected = match recovery {
            InvocationStatus::PendingRecovery => InvocationStatus::Pending,
            InvocationStatus::RunningRecovery => InvocationStatus::Running,
            _ => return Err(configuration("invalid recovery status")),
        };
        let after = Duration::from_secs(stale_after_seconds.min(31_536_000));
        let is_old = old.timestamp < Utc::now() - after;
        let runner = match &old.runner_id {
            Some(runner) if expected == InvocationStatus::Running => runner.to_string(),
            _ => String::new(),
        };
        if old.status != expected || (runner.is_empty() && !is_old) {
            return Ok(None);
        }
        Ok(Some(Self {
            runner,
            after_us: micros(after),
            is_old,
        }))
    }
}

/// The execution identity of the attempt before. Workflow data holds payload text; the
/// identity is always inline.
fn decode_identity(text: &str) -> RustvelloResult<ExecutionAttemptIdentity> {
    let payload = Payload::decode_text(text).map_err(|error| RustvelloError::Serialization {
        message: format!("execution identity: {error}"),
    })?;
    let json = rustvello_core::payload::expect_inline(&payload, IDENTITY_KEY)?;
    decode(json)
}

fn encode_identity(identity: &ExecutionAttemptIdentity) -> RustvelloResult<String> {
    Ok(Payload::Inline(encode(identity, "execution identity")?).encode_text())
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
        status: decode(&status_json)?,
        invocation: decode(&invocation_json)?,
        status_json,
    })
}

fn configuration(message: impl Into<String>) -> RustvelloError {
    RustvelloError::Configuration {
        message: message.into(),
    }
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
    /// next runs, so nothing is lost or wasted. `entry` is not needed: a retry is only
    /// taken once its present queue entry is due.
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
        boundary("claim_rated.before_begin", id.as_str()).await?;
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
            let message = joined_at(&line, &key).map(|since| rate.waited_message(since));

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
                .arg(record.timestamp.timestamp_micros())
                .arg(runner.as_str())
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            let us = answer.get(1).and_then(|us| us.parse::<i64>().ok());
            match answer.first().map(String::as_str) {
                Some("changed") => {}
                Some("early") => return Err(claim_refused(id, old.status)),
                Some("waiting") => return Ok(Some(RatedClaim::waiting(us.map(time)))),
                Some("started") => {
                    boundary("claim_rated.after_commit", id.as_str()).await?;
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
        boundary("execution.before_begin", id.as_str()).await?;
        let prefix = self.pool.prefix();
        let status_key = format!("{prefix}orch:status:{}", id.as_str());
        let key = format!("{prefix}state:wf_data:{}", id.as_str());
        let mut conn = self.pool.conn().await?;
        for _ in 0..8 {
            let (status_json, prior_json): (Option<String>, Option<String>) = redis::pipe()
                .get(&status_key)
                .hget(&key, IDENTITY_KEY)
                .query_async(&mut conn)
                .await
                .map_err(redis_err)?;
            let status_json = status_json.ok_or_else(|| RustvelloError::InvocationNotFound {
                invocation_id: id.clone(),
            })?;
            let status: InvocationStatusRecord = decode(&status_json)?;
            if status.status != InvocationStatus::Running
                || status.runner_id.as_ref() != Some(runner)
            {
                return Err(configuration(
                    "execution identity requires current Running ownership",
                ));
            }
            let prior = prior_json.as_deref().map(decode_identity).transpose()?;
            let identity = next_execution_identity(prior, retries, incoming)?;
            let identity_json = encode_identity(&identity)?;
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
                .key(&status_key)
                .key(&key)
                .arg(&status_json)
                .arg(IDENTITY_KEY)
                .arg(prior_json.as_deref().unwrap_or("missing"))
                .arg(&identity_json)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            if changed == 1 {
                boundary("execution.after_commit", id.as_str()).await?;
                return Ok(identity);
            }
        }
        Err(configuration("execution identity changed concurrently"))
    }

    /// One script, and one call for a first attempt: it says what it found when a run
    /// had an attempt before, and is then called again with the identity after that one.
    async fn claim_and_begin(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        entry: i64,
        retries: u32,
        incoming: &TraceContextCarrier,
    ) -> RustvelloResult<Option<(InvocationStatusRecord, ExecutionAttemptIdentity)>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| line_script(BEGIN_LUA));
        boundary("claim_and_begin.before_begin", id.as_str()).await?;
        // As in a stored status record.
        let can_start: Vec<String> = InvocationStatus::available_for_run_statuses()
            .iter()
            .map(|status| format!("{status:?}"))
            .collect();
        let mut conn = self.pool.conn().await?;
        let mut before = String::new();
        for _ in 0..8 {
            let prior = if before.is_empty() {
                None
            } else {
                Some(decode_identity(&before)?)
            };
            let identity = next_execution_identity(prior, retries, incoming)?;
            let pending = InvocationStatusRecord {
                status: InvocationStatus::Pending,
                runner_id: Some(runner.clone()),
                timestamp: Utc::now(),
            };
            let running =
                status_record_transition(Some(&pending), InvocationStatus::Running, Some(runner))
                    .map_err(|error| status_machine_error_to_rustvello(error, id, pending.status))?;
            let answer: Vec<String> = SCRIPT
                .arg(self.pool.prefix())
                .arg(id.as_str())
                .arg(entry_text(entry))
                .arg(&before)
                .arg(IDENTITY_KEY)
                .arg(encode_identity(&identity)?)
                .arg(encode(&running, "status record")?)
                .arg(encode(&running.timestamp, "time")?)
                .arg(history_json(id, &pending, runner, None)?)
                .arg(history_json(id, &running, runner, None)?)
                .arg(pending.timestamp.timestamp_micros())
                .arg(running.timestamp.timestamp_micros())
                .arg(runner.as_str())
                .arg(&can_start)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            let mut answer = answer.into_iter();
            let (what, found) = (answer.next(), answer.next().unwrap_or_default());
            match what.as_deref() {
                Some("begun") => {
                    boundary("claim_and_begin.after_commit", id.as_str()).await?;
                    return Ok(Some((running, identity)));
                }
                Some("again") => before = found,
                Some("refused") => {
                    let status: InvocationStatusRecord = decode(&found)?;
                    return Err(claim_refused(id, status.status));
                }
                // Registered without the publication: the caller writes step by step.
                Some("apart") => return Ok(None),
                Some("missing") => {
                    return Err(RustvelloError::InvocationNotFound {
                        invocation_id: id.clone(),
                    })
                }
                _ => return Err(configuration("unexpected Redis claim response")),
            }
        }
        Err(configuration("execution identity changed concurrently"))
    }

    async fn submit(&self, s: SubmissionPublication) -> RustvelloResult<bool> {
        static SCRIPT: LazyLock<redis::Script> =
            LazyLock::new(|| line_script(&[PLACES_LUA, SUBMIT_LUA].concat()));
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
        let history = history_json(&inv.invocation_id, &status, &s.runner_id, s.message())?;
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
            .map(|workflow| {
                let run = WorkflowRun {
                    workflow: workflow.clone(),
                    started: inv.created_at,
                };
                encode(&run, "workflow run")
            })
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
        let runner_parent = s
            .runner_context
            .as_ref()
            .and_then(|context| context.parent_runner_id.as_deref())
            .unwrap_or_default();
        let place = s
            .cc_arguments
            .as_ref()
            .map(|args| place_name(&inv.task_id, args))
            .unwrap_or_default();
        boundary("submit.before_begin", inv.invocation_id.as_str()).await?;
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
            .arg(status.timestamp.timestamp_micros())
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
            .arg(place)
            .arg(inv.created_at.timestamp_micros())
            .arg(runner_parent)
            .arg(policy)
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        boundary("submit.after_commit", inv.invocation_id.as_str()).await?;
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
        self.apply(id, runner, &change, auto_purge, Only::Any).await
    }

    fn suspends_in_transaction(&self) -> bool {
        true
    }

    async fn send_signal(
        &self,
        workflow_id: &InvocationId,
        name: &str,
        value: &Payload,
    ) -> RustvelloResult<SignalOutcome> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| line_script(SIGNAL_LUA));
        let id = workflow_id.as_str();
        let prefix = self.pool.prefix();
        let status_key = format!("{prefix}orch:status:{id}");
        boundary("signal.before_begin", id).await?;
        let mut conn = self.pool.conn().await?;
        for _ in 0..8 {
            let (status_json, (identity, waiting)): (
                Option<String>,
                (Option<String>, Option<String>),
            ) = redis::pipe()
                .get(&status_key)
                .cmd("HMGET")
                .arg(format!("{prefix}state:wf_data:{id}"))
                .arg(IDENTITY_KEY)
                .arg(WAITING_KEY)
                .query_async(&mut conn)
                .await
                .map_err(redis_err)?;
            let status_json = status_json.ok_or_else(|| RustvelloError::InvocationNotFound {
                invocation_id: workflow_id.clone(),
            })?;
            let status: InvocationStatusRecord = decode(&status_json)?;
            if status.status.is_terminal() {
                return Ok(SignalOutcome::Finished);
            }
            let identity = decode_payload(identity)?;
            let waiting = decode_payload(waiting)?;
            let waits = Waiting::current(status.status, identity.as_ref(), waiting.as_ref())?
                .is_some_and(|waiting| waiting.is_for_signal(name));
            let stored: i32 = SCRIPT
                .key(&status_key)
                .arg(prefix)
                .arg(id)
                .arg(&status_json)
                .arg(signal_key(name))
                .arg(value.encode_text())
                .arg(flag(waits))
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            if stored < 0 {
                continue;
            }
            boundary("signal.after_commit", id).await?;
            return Ok(if stored == 1 {
                SignalOutcome::Accepted
            } else {
                SignalOutcome::AlreadySent
            });
        }
        Err(configuration("status changed concurrently"))
    }

    async fn claim_not_started(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        let change = PublicationChange::Status(InvocationStatus::Pending);
        self.apply(id, runner, &change, false, Only::NotStarted)
            .await
    }

    async fn claim_delivered(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        entry: i64,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        let change = PublicationChange::Status(InvocationStatus::Pending);
        self.apply(id, runner, &change, false, Only::Entry(entry))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_proto::call::{CallDTO, SerializedArguments};

    /// [`BEGIN_LUA`] writes these two fields into the text of an invocation, where it
    /// finds them first.
    #[test]
    fn the_status_and_the_time_are_the_first_of_their_name() {
        let call = CallDTO::new(TaskId::new("shop", "pay"), SerializedArguments::new());
        let misleading = r#""status":"Failed","updated_at":"never""#;
        let id = InvocationId::from_string(misleading);
        let invocation = InvocationDTO::new(id, call.task_id, call.call_id);
        let json = encode(&invocation, "invocation").unwrap();
        let first = |field: &str| {
            let (_, value) = json.split_once(&format!("\"{field}\":")).unwrap();
            value.split(',').next().unwrap().to_owned()
        };
        assert_eq!(first("status"), "\"Registered\"");
        let time = encode(&invocation.updated_at, "time").unwrap();
        assert_eq!(first("updated_at"), time);
    }
}
