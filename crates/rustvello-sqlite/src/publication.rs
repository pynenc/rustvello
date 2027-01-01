//! Same-database publication transactions. No awaits or external I/O inside a transaction.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use rusqlite::{params, OptionalExtension, Transaction};
use rustvello_core::error::{status_machine_error_to_rustvello, RustvelloError, RustvelloResult};
use rustvello_core::execution::{next_execution_identity, IDENTITY_KEY};
use rustvello_core::orchestrator::{claim_refused, require_not_started, MAX_WAKES_PER_KEY};
use rustvello_core::publication::{
    PublicationChange, PublicationDomain, PublicationRoute, RuntimePublication,
    SubmissionPublication, SuspendPublication,
};
use rustvello_core::rate::{RateRequest, RatedClaim};
use rustvello_core::suspension::{signal_key, SignalOutcome, Waiting, WAITING_KEY};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{ExecutionAttemptIdentity, TraceContextCarrier};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{status_record_transition, InvocationStatus, InvocationStatusRecord};

use crate::db::{ago, blocking, lock_err, parse_status, parse_timestamp, sql_err, Database};
use crate::failpoints::boundary;
use crate::orchestrator::{parking, places, rate};
use crate::state_backend::decode_payload;

/// Parked keys that one transaction of [`SqlitePublication::wake_parked`] looks at:
/// every other writer of the file waits for it.
const KEYS_AT_ONCE: usize = 100;

pub(crate) struct SqlitePublication {
    db: Arc<Database>,
}

impl SqlitePublication {
    pub(crate) fn new(db: Arc<Database>) -> Self {
        Self { db }
    }
}

fn configuration(message: &str) -> RustvelloError {
    RustvelloError::Configuration {
        message: message.into(),
    }
}

fn validate_route(route: &PublicationRoute) -> RustvelloResult<()> {
    if route.queue.is_empty() || !route.priority.is_finite() {
        return Err(configuration(
            "publication requires a nonempty queue and finite priority",
        ));
    }
    Ok(())
}

/// Delete the queue entries of a run; one in the line of a rate limit leaves it.
fn dequeue(tx: &Transaction<'_>, id: &str) -> RustvelloResult<()> {
    rate::remove_entries(tx, "invocation_id = ?1", [id])
}

fn publish(
    tx: &Transaction<'_>,
    id: &str,
    task: &str,
    route: &PublicationRoute,
) -> RustvelloResult<()> {
    validate_route(route)?;
    // Replace any old reservation/delivery without changing the invocation identity.
    dequeue(tx, id)?;
    tx.execute("INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority) VALUES (?1, ?2, ?3, ?4)",
        params![id, task, route.queue, route.priority]).map_err(sql_err)?;
    Ok(())
}

/// Hide the invocation's queued entry until `delay` elapses (durable retry backoff).
fn delay_delivery(tx: &Transaction<'_>, id: &str, delay: Duration) -> RustvelloResult<()> {
    tx.execute(
        "INSERT INTO broker_reservations (queue_id, expires_at_ms)
         SELECT id, ?2 FROM broker_queue WHERE invocation_id = ?1
         ON CONFLICT(queue_id) DO UPDATE SET expires_at_ms = excluded.expires_at_ms",
        params![id, crate::broker::not_before_ms(delay)],
    )
    .map_err(sql_err)?;
    Ok(())
}

/// The payload stored under `key` in the workflow's data.
fn workflow_value(
    tx: &Transaction<'_>,
    id: &InvocationId,
    key: &str,
) -> RustvelloResult<Option<Payload>> {
    let text: Option<String> = tx
        .query_row(
            "SELECT data_value FROM workflow_data WHERE workflow_id=?1 AND data_key=?2",
            [id.as_str(), key],
            |r| r.get(0),
        )
        .optional()
        .map_err(sql_err)?;
    text.as_deref().map(decode_payload).transpose()
}

fn history(
    tx: &Transaction<'_>,
    id: &str,
    record: &InvocationStatusRecord,
    runner: &RunnerId,
    message: Option<&str>,
) -> RustvelloResult<()> {
    tx.execute("INSERT INTO history (invocation_id, status, runner_id, timestamp, history_timestamp, message) VALUES (?1, ?2, ?3, ?4, ?4, ?5)",
        params![id, record.status.to_string(), runner.as_str(), record.timestamp.to_rfc3339(), message]).map_err(sql_err)?;
    Ok(())
}

fn current(tx: &Transaction<'_>, id: &InvocationId) -> RustvelloResult<InvocationStatusRecord> {
    let row: Option<(String, Option<String>, String)> = tx
        .query_row(
            "SELECT status, runner_id, timestamp FROM status_records WHERE invocation_id = ?1",
            [id.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(sql_err)?;
    let (status, runner, timestamp) = row.ok_or_else(|| RustvelloError::InvocationNotFound {
        invocation_id: id.clone(),
    })?;
    Ok(InvocationStatusRecord {
        status: parse_status(&status)?,
        runner_id: runner.map(RunnerId::from_string),
        timestamp: parse_timestamp(&timestamp)?,
    })
}

/// The checked next status; writes nothing.
fn next_record(
    id: &InvocationId,
    runner: &RunnerId,
    old: &InvocationStatusRecord,
    status: InvocationStatus,
) -> RustvelloResult<InvocationStatusRecord> {
    status_record_transition(Some(old), status, Some(runner))
        .map_err(|e| status_machine_error_to_rustvello(e, id, old.status))
}

/// Write a status with its history entry.
fn save_status(
    tx: &Transaction<'_>,
    id: &InvocationId,
    runner: &RunnerId,
    record: &InvocationStatusRecord,
    message: Option<&str>,
) -> RustvelloResult<()> {
    let status = record.status;
    tx.execute(
        "UPDATE status_records SET status=?1, runner_id=?2, timestamp=?3 WHERE invocation_id=?4",
        params![
            status.to_string(),
            record.runner_id.as_ref().map(RunnerId::as_str),
            record.timestamp.to_rfc3339(),
            id.as_str()
        ],
    )
    .map_err(sql_err)?;
    tx.execute(
        "UPDATE invocations SET status=?1, updated_at=?2 WHERE invocation_id=?3",
        params![
            status.to_string(),
            record.timestamp.to_rfc3339(),
            id.as_str()
        ],
    )
    .map_err(sql_err)?;
    history(tx, id.as_str(), record, runner, message)
}

fn transition(
    tx: &Transaction<'_>,
    id: &InvocationId,
    runner: &RunnerId,
    old: &InvocationStatusRecord,
    status: InvocationStatus,
    message: Option<&str>,
) -> RustvelloResult<InvocationStatusRecord> {
    let record = next_record(id, runner, old, status)?;
    save_status(tx, id, runner, &record, message)?;
    if status == InvocationStatus::Pending || status.is_terminal() {
        dequeue(tx, id.as_str())?;
    }
    Ok(record)
}

/// Wake parked runs of `task` with one of `keys` that has a free place: reserve the
/// place, record `Rerouted` and queue the run, inside the caller's transaction.
fn wake_keys(
    tx: &Transaction<'_>,
    task: &str,
    keys: &[String],
    runner: &RunnerId,
) -> RustvelloResult<Vec<InvocationId>> {
    let mut woken = Vec::new();
    for key in keys {
        for _ in 0..MAX_WAKES_PER_KEY {
            let Some(parked) = parking::reserve_next(tx, task, key)? else {
                break;
            };
            let old = current(tx, &parked.invocation_id)?;
            transition(
                tx,
                &parked.invocation_id,
                runner,
                &old,
                InvocationStatus::Rerouted,
                None,
            )?;
            let route = PublicationRoute {
                queue: parked.queue.clone(),
                priority: parked.priority,
            };
            publish(tx, parked.invocation_id.as_str(), task, &route)?;
            woken.push(parked.invocation_id);
        }
    }
    Ok(woken)
}

/// Write one submission inside the caller's transaction; `false` is a replay.
fn submit_in(tx: &Transaction<'_>, s: &SubmissionPublication) -> RustvelloResult<bool> {
    validate_route(&s.route)?;
    let inv = &s.invocation;
    if inv.task_id != s.call.task_id || inv.call_id != s.call.call_id {
        return Err(configuration("invocation and call identities differ"));
    }
    let identity = serde_json::to_string(&serde_json::json!({
        "call": s.call, "parent": inv.parent_invocation_id, "workflow": inv.workflow,
        "trace": inv.trace_context, "queue": s.route.queue, "priority": s.route.priority,
        "workflow_root": s.workflow_root, "cc": s.cc_arguments,
    }))
    .map_err(|e| configuration(&e.to_string()))?;
    let id = inv.invocation_id.as_str();
    let existing: Option<String> = tx
        .query_row(
            "SELECT identity_json FROM submission_publications WHERE invocation_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()
        .map_err(sql_err)?;
    if let Some(existing) = existing {
        if existing.is_empty() {
            return Err(configuration("submission ID was removed; use a fresh ID"));
        }
        if existing != identity {
            return Err(configuration(
                "submission ID already accepted with different content or lineage",
            ));
        }
        return Ok(false);
    }
    let occupied: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM invocations WHERE invocation_id=?1 UNION ALL SELECT 1 FROM history WHERE invocation_id=?1 UNION ALL SELECT 1 FROM results WHERE invocation_id=?1 UNION ALL SELECT 1 FROM errors WHERE invocation_id=?1 UNION ALL SELECT 1 FROM workflow_data WHERE workflow_id=?1 UNION ALL SELECT 1 FROM workflow_runs WHERE workflow_id=?1)", [id], |r| r.get(0)).map_err(sql_err)?;
    if occupied {
        return Err(configuration(
            "submission ID belongs to a legacy invocation; use a fresh ID",
        ));
    }
    let now = Utc::now();
    let timestamp = now.to_rfc3339();
    let wf = inv.workflow.as_ref();
    tx.execute("INSERT INTO invocations (invocation_id,task_id,call_id,status,created_at,updated_at,parent_invocation_id,workflow_id,workflow_type,workflow_depth,traceparent,tracestate) VALUES (?1,?2,?3,'REGISTERED',?4,?4,?5,?6,?7,?8,?9,?10)",
        params![id, inv.task_id.to_string(), inv.call_id.to_string(), timestamp,
            inv.parent_invocation_id.as_ref().map(InvocationId::as_str), wf.map(|w| w.workflow_id.as_str()), wf.map(|w| w.workflow_type.to_string()), wf.map(|w| w.depth), inv.trace_context.traceparent, inv.trace_context.tracestate]).map_err(sql_err)?;
    tx.execute("INSERT INTO status_records (invocation_id,status,runner_id,timestamp) VALUES (?1,'REGISTERED',?2,?3)", params![id,s.runner_id.as_str(),timestamp]).map_err(sql_err)?;
    boundary("submit.control", id)?;
    tx.execute(
        "UPDATE invocations SET workflow_parent_id=?1 WHERE invocation_id=?2",
        params![
            wf.and_then(|w| w.parent_id.as_ref())
                .map(InvocationId::as_str),
            id
        ],
    )
    .map_err(sql_err)?;
    let args = serde_json::to_string(&s.call.serialized_arguments.0)
        .map_err(|e| configuration(&e.to_string()))?;
    tx.execute("INSERT INTO calls (call_id,task_id,serialized_arguments) VALUES (?1,?2,?3) ON CONFLICT(call_id) DO NOTHING", params![s.call.call_id.to_string(),s.call.task_id.to_string(),args]).map_err(sql_err)?;
    boundary("submit.call", id)?;
    if s.workflow_root {
        if let Some(w) = wf {
            tx.execute("INSERT INTO workflow_runs (workflow_id,workflow_type,parent_workflow_id,depth,started_at) VALUES (?1,?2,?3,?4,?5)", params![w.workflow_id.as_str(),w.workflow_type.to_string(),w.parent_id.as_ref().map(InvocationId::as_str),w.depth,timestamp]).map_err(sql_err)?;
        }
    }
    boundary("submit.workflow", id)?;
    if let Some(c) = &s.runner_context {
        tx.execute("INSERT OR IGNORE INTO runner_contexts (runner_id,runner_cls,runner_language,executor_kind,pid,hostname,thread_id,started_at,parent_runner_id,parent_runner_cls) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)", params![c.runner_id,c.runner_cls,c.runner_language.to_string(),c.executor_kind.to_string(),c.pid,c.hostname,c.thread_id,c.started_at.to_rfc3339(),c.parent_runner_id,c.parent_runner_cls]).map_err(sql_err)?;
    }
    history(
        tx,
        id,
        &InvocationStatusRecord {
            status: InvocationStatus::Registered,
            runner_id: Some(s.runner_id.clone()),
            timestamp: now,
        },
        &s.runner_id,
        s.message().as_deref(),
    )?;
    boundary("submit.history", id)?;
    let task = inv.task_id.to_string();
    if let Some(args) = &s.cc_arguments {
        let pairs = args.cc_arg_pairs();
        places::write(tx, &task, &pairs, id, Some(&timestamp))?;
    }
    if let Some(rate) = &s.rate {
        validate_route(&rate.route)?;
        let since = now.timestamp_micros();
        rate::enqueue(tx, id, &task, &rate.key.key, &rate.route, since)?;
    } else {
        publish(tx, id, &task, &s.route)?;
    }
    boundary("submit.queue", id)?;
    tx.execute(
        "INSERT INTO submission_publications (invocation_id,identity_json) VALUES (?1,?2)",
        params![id, identity],
    )
    .map_err(sql_err)?;
    Ok(true)
}

/// Let the runs of a block that were queued as waiting join their lines: once per
/// key, however many they are.
fn join_lines(
    tx: &Transaction<'_>,
    submissions: &[SubmissionPublication],
    created: &[bool],
) -> RustvelloResult<()> {
    let mut joined: BTreeMap<(String, &str), (&RateRequest, u64)> = BTreeMap::new();
    for (submission, created) in submissions.iter().zip(created) {
        if let (Some(rate), true) = (&submission.rate, *created) {
            let key = (rate.key.task_id.to_string(), rate.key.key.as_str());
            joined.entry(key).or_insert((rate, 0)).1 += 1;
        }
    }
    for ((task, _), (rate, runs)) in joined {
        rate::join(tx, &task, rate, runs, rate::now_us())?;
    }
    Ok(())
}

/// Whether a worker that got `entry` from the queue may still take the run: a
/// retry only while that entry is queued.
fn require_queued(
    id: &InvocationId,
    status: InvocationStatus,
    queued: bool,
) -> RustvelloResult<()> {
    if status == InvocationStatus::Retry && !queued {
        return Err(claim_refused(id, status));
    }
    Ok(())
}

fn is_queued(tx: &Transaction<'_>, entry: i64) -> RustvelloResult<bool> {
    let queued = tx
        .query_row(
            "SELECT 1 FROM broker_queue WHERE id=?1",
            [entry],
            |_| Ok(()),
        )
        .optional()
        .map_err(sql_err)?;
    Ok(queued.is_some())
}

/// Name the next attempt of a run that `Running` was written for, and store it.
fn begin_in(
    tx: &Transaction<'_>,
    id: &InvocationId,
    retries: u32,
    incoming: &TraceContextCarrier,
) -> RustvelloResult<ExecutionAttemptIdentity> {
    // Stored like any workflow value: an inline payload in text form.
    let previous = workflow_value(tx, id, IDENTITY_KEY)?
        .map(|payload| {
            let json = payload
                .as_inline()
                .ok_or_else(|| configuration("invalid persisted execution identity"))?;
            serde_json::from_str(json).map_err(|e| configuration(&e.to_string()))
        })
        .transpose()?;
    let identity = next_execution_identity(previous, retries, incoming)?;
    let value = Payload::Inline(
        serde_json::to_string(&identity).map_err(|e| configuration(&e.to_string()))?,
    )
    .encode_text();
    tx.execute(
        "INSERT OR REPLACE INTO workflow_data (workflow_id,data_key,data_value) VALUES (?1,?2,?3)",
        params![id.as_str(), IDENTITY_KEY, value],
    )
    .map_err(sql_err)?;
    Ok(identity)
}

/// The recovery status of a run that is still lost, or `None`: its worker came back, or
/// somebody else was faster.
fn recover_in(
    tx: &Transaction<'_>,
    id: &InvocationId,
    runner: &RunnerId,
    old: &InvocationStatusRecord,
    (status, stale_after_seconds): (InvocationStatus, u64),
) -> RustvelloResult<Option<InvocationStatusRecord>> {
    let expected = match status {
        InvocationStatus::PendingRecovery => InvocationStatus::Pending,
        InvocationStatus::RunningRecovery => InvocationStatus::Running,
        _ => return Err(configuration("invalid recovery status")),
    };
    if old.status != expected {
        return Ok(None);
    }
    let heartbeat: Option<String> = if expected == InvocationStatus::Running {
        tx.query_row(
            "SELECT last_heartbeat FROM runner_heartbeats WHERE runner_id=?1",
            [old.runner_id.as_ref().map(RunnerId::as_str)],
            |r| r.get(0),
        )
        .optional()
        .map_err(sql_err)?
    } else {
        None
    };
    // A runner without a heartbeat yet (a worker that just started) counts from its
    // RUNNING status time.
    let last_seen = heartbeat
        .as_deref()
        .map(parse_timestamp)
        .transpose()?
        .unwrap_or(old.timestamp);
    if last_seen >= ago(Duration::from_secs(stale_after_seconds)) {
        return Ok(None);
    }
    transition(tx, id, runner, old, status, None).map(Some)
}

/// `claim_rated` inside the caller's transaction.
fn claim_rated_in(
    tx: &Transaction<'_>,
    id: &InvocationId,
    runner: &RunnerId,
    entry: Option<i64>,
    request: &RateRequest,
) -> RustvelloResult<RatedClaim> {
    let point = |stage: &str| boundary(&format!("claim_rated.{stage}"), id.as_str());
    let old = current(tx, id)?;
    let entries = rate::entries(tx, id.as_str())?;
    match entry {
        Some(entry) => {
            let queued = entries.iter().any(|queued| queued.id == entry);
            require_queued(id, old.status, queued)?;
        }
        None => require_not_started(id, old.status)?,
    }
    let record = next_record(id, runner, &old, InvocationStatus::Pending)?;
    let now = rate::now_us();
    let (state, since) = match rate::attempt(tx, id.as_str(), entries, request, now)? {
        rate::Attempt::Wait { due } => {
            point("refused")?;
            return Ok(RatedClaim::waiting(due));
        }
        rate::Attempt::Start { state, since } => (state, since),
    };
    point("spent")?;
    let message = since.map(|since| request.waited_message(since));
    save_status(tx, id, runner, &record, message.as_deref())?;
    point("status_history")?;
    // The start already took the run out of the counters of its line.
    tx.execute(
        "DELETE FROM broker_queue WHERE invocation_id=?1",
        [id.as_str()],
    )
    .map_err(sql_err)?;
    let task = request.key.task_id.to_string();
    rate::count_start(tx, &task, request, now)?;
    point("counted")?;
    rate::call_next(tx, &task, &request.key.key, request.policy, state, now)?;
    let waited = since.map(|since| {
        let waited = now.saturating_sub(since.timestamp_micros());
        Duration::from_micros(u64::try_from(waited).unwrap_or(0))
    });
    Ok(RatedClaim::started(record, waited))
}

impl SqlitePublication {
    /// Set `Pending` for a worker if `allowed`, which sees the current status.
    async fn claim(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        allowed: impl Fn(&Transaction<'_>, &InvocationId, InvocationStatus) -> RustvelloResult<()>
            + Send
            + 'static,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let db = Arc::clone(&self.db);
        let id = id.clone();
        let runner = runner.clone();
        blocking(move || {
            let point = |stage: &str| boundary(&format!("status.PENDING.{stage}"), id.as_str());
            point("before_begin")?;
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            let old = current(&tx, &id)?;
            allowed(&tx, &id, old.status)?;
            let record = transition(&tx, &id, &runner, &old, InvocationStatus::Pending, None)?;
            point("status_history")?;
            point("before_commit")?;
            tx.commit().map_err(sql_err)?;
            point("after_commit")?;
            Ok(record)
        })
        .await
    }
}

#[async_trait]
impl RuntimePublication for SqlitePublication {
    fn domain(&self) -> PublicationDomain {
        Arc::clone(&self.db.domain)
    }

    fn supports_delayed_retry(&self) -> bool {
        true
    }

    fn wakes_parked_in_transaction(&self) -> bool {
        true
    }

    async fn wake_parked(
        &self,
        task_id: &TaskId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let mut woken = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let (task, runner) = (task_id.to_string(), runner_id.clone());
            let (of_these, last) = self
                .db
                .write(move |tx| {
                    let keys = parking::keys_of_task(tx, &task, after.as_deref(), KEYS_AT_ONCE)?;
                    let woken = wake_keys(tx, &task, &keys, &runner)?;
                    let is_full = keys.len() == KEYS_AT_ONCE;
                    Ok((woken, keys.into_iter().next_back().filter(|_| is_full)))
                })
                .await?;
            woken.extend(of_these);
            after = last;
            if after.is_none() {
                return Ok(woken);
            }
        }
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
        let db = Arc::clone(&self.db);
        let id = workflow_id.clone();
        let name = name.to_owned();
        let value = value.encode_text();
        blocking(move || {
            let point = |stage: &str| boundary(&format!("signal.{stage}"), id.as_str());
            point("before_begin")?;
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            let status = current(&tx, &id)?.status;
            if status.is_terminal() {
                return Ok(SignalOutcome::Finished);
            }
            let stored = tx
                .execute(
                    "INSERT INTO workflow_data (workflow_id,data_key,data_value) VALUES (?1,?2,?3)
                     ON CONFLICT(workflow_id,data_key) DO NOTHING",
                    params![id.as_str(), signal_key(&name), value],
                )
                .map_err(sql_err)?;
            if stored == 0 {
                return Ok(SignalOutcome::AlreadySent);
            }
            point("stored")?;
            let identity = workflow_value(&tx, &id, IDENTITY_KEY)?;
            let waiting = workflow_value(&tx, &id, WAITING_KEY)?;
            if Waiting::current(status, identity.as_ref(), waiting.as_ref())?
                .is_some_and(|waiting| waiting.is_for_signal(&name))
            {
                // An entry without a reservation is due now. One in the line of a
                // rate limit keeps its turn.
                tx.execute(
                    "DELETE FROM broker_reservations WHERE queue_id IN
                     (SELECT id FROM broker_queue WHERE invocation_id=?1 AND rate_key IS NULL)",
                    [id.as_str()],
                )
                .map_err(sql_err)?;
            }
            point("before_commit")?;
            tx.commit().map_err(sql_err)?;
            point("after_commit")?;
            Ok(SignalOutcome::Accepted)
        })
        .await
    }

    async fn claim_not_started(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        let not_started =
            |_: &Transaction<'_>, id: &InvocationId, status| require_not_started(id, status);
        self.claim(id, runner, not_started).await.map(Some)
    }

    async fn claim_delivered(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        entry: i64,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        let still_queued = move |tx: &Transaction<'_>, id: &InvocationId, status| {
            if status != InvocationStatus::Retry {
                return Ok(());
            }
            require_queued(id, status, is_queued(tx, entry)?)
        };
        self.claim(id, runner, still_queued).await.map(Some)
    }

    async fn claim_and_begin(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        entry: i64,
        retries: u32,
        incoming: &TraceContextCarrier,
    ) -> RustvelloResult<Option<(InvocationStatusRecord, ExecutionAttemptIdentity)>> {
        let db = Arc::clone(&self.db);
        let (id, runner, incoming) = (id.clone(), runner.clone(), incoming.clone());
        blocking(move || {
            let point = |stage: &str| boundary(&format!("claim_and_begin.{stage}"), id.as_str());
            point("before_begin")?;
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            let old = current(&tx, &id)?;
            require_queued(&id, old.status, is_queued(&tx, entry)?)?;
            // Nobody sees `Pending`: only its history entry is written.
            let pending = next_record(&id, &runner, &old, InvocationStatus::Pending)?;
            history(&tx, id.as_str(), &pending, &runner, None)?;
            dequeue(&tx, id.as_str())?;
            let running = transition(&tx, &id, &runner, &pending, InvocationStatus::Running, None)?;
            point("status_history")?;
            let identity = begin_in(&tx, &id, retries, &incoming)?;
            point("before_commit")?;
            tx.commit().map_err(sql_err)?;
            point("after_commit")?;
            Ok(Some((running, identity)))
        })
        .await
    }

    fn limits_rates(&self) -> bool {
        true
    }

    async fn claim_rated(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        entry: Option<i64>,
        rate: &RateRequest,
    ) -> RustvelloResult<Option<RatedClaim>> {
        let db = Arc::clone(&self.db);
        let (id, runner, rate) = (id.clone(), runner.clone(), rate.clone());
        blocking(move || {
            let point = |stage: &str| boundary(&format!("claim_rated.{stage}"), id.as_str());
            point("before_begin")?;
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            let claim = claim_rated_in(&tx, &id, &runner, entry, &rate)?;
            point("before_commit")?;
            tx.commit().map_err(sql_err)?;
            point("after_commit")?;
            Ok(Some(claim))
        })
        .await
    }

    async fn begin_execution(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        retries: u32,
        incoming: &TraceContextCarrier,
    ) -> RustvelloResult<ExecutionAttemptIdentity> {
        let db = Arc::clone(&self.db);
        let (id, runner, incoming) = (id.clone(), runner.clone(), incoming.clone());
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            let old = current(&tx, &id)?;
            if old.status != InvocationStatus::Running || old.runner_id.as_ref() != Some(&runner) {
                return Err(configuration(
                    "execution identity requires current Running ownership",
                ));
            }
            let identity = begin_in(&tx, &id, retries, &incoming)?;
            boundary("execution.before_commit", id.as_str())?;
            tx.commit().map_err(sql_err)?;
            boundary("execution.after_commit", id.as_str())?;
            Ok(identity)
        })
        .await
    }

    async fn submit(&self, s: SubmissionPublication) -> RustvelloResult<bool> {
        Ok(self.submit_block(vec![s]).await?[0])
    }

    fn submits_blocks_atomically(&self) -> bool {
        true
    }

    async fn submit_block(
        &self,
        submissions: Vec<SubmissionPublication>,
    ) -> RustvelloResult<Vec<bool>> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let Some(first) = submissions.first() else {
                return Ok(Vec::new());
            };
            let id = first.invocation.invocation_id.as_str();
            boundary("submit.before_begin", id)?;
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            let created = submissions
                .iter()
                .map(|submission| submit_in(&tx, submission))
                .collect::<RustvelloResult<Vec<_>>>()?;
            if !created.contains(&true) {
                return Ok(created);
            }
            join_lines(&tx, &submissions, &created)?;
            boundary("submit.before_commit", id)?;
            tx.commit().map_err(sql_err)?;
            boundary("submit.after_commit", id)?;
            Ok(created)
        })
        .await
    }

    async fn change(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        change: PublicationChange,
        auto_purge: bool,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        let db = Arc::clone(&self.db);
        let id = id.clone();
        let runner = runner.clone();
        blocking(move || {
            let status_operation;
            let operation = match &change {
                PublicationChange::Recover { .. } => "recover",
                PublicationChange::GiveUp { .. } => "give_up",
                PublicationChange::Retry { .. } | PublicationChange::DelayedRetry { .. } => "retry",
                PublicationChange::Suspend(_) => "suspend",
                PublicationChange::Reroute(_) => "reroute",
                PublicationChange::Park(_) => "park",
                PublicationChange::Success(_) | PublicationChange::Failure(_) => "complete",
                PublicationChange::Status(status) => {
                    status_operation = format!("status.{status}");
                    &status_operation
                },
            };
            let point = |stage: &str| boundary(&format!("{operation}.{stage}"), id.as_str());
            point("before_begin")?;
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Immediate).map_err(sql_err)?;
            let mut old = current(&tx, &id)?;
            let was_parked = old.status == InvocationStatus::ConcurrencyControlled;
            if let PublicationChange::Park(parked) = &change {
                let record = transition(&tx, &id, &runner, &old, InvocationStatus::ConcurrencyControlled, None)?;
                point("status_history")?;
                dequeue(&tx, id.as_str())?;
                parking::park(&tx, parked)?;
                point("parked")?;
                // A place freed between the refusal and this park wakes nobody else.
                let task = parked.task_id.to_string();
                let keys = parking::keys_to_wake(&tx, &task, &parked.cc_args.cc_arg_pairs())?;
                wake_keys(&tx, &task, &keys, &runner)?;
                point("before_commit")?;
                tx.commit().map_err(sql_err)?;
                point("after_commit")?;
                return Ok(Some(record));
            }
            if let Some(recovery) = change.recovery() {
                let Some(recovered) = recover_in(&tx, &id, &runner, &old, recovery)? else {
                    return Ok(None);
                };
                old = recovered;
                point("recovery_status")?;
            }
            let route = match &change {
                PublicationChange::Recover { route, .. }
                | PublicationChange::Retry { route, .. } | PublicationChange::Reroute(route)
                | PublicationChange::DelayedRetry { route, .. }
                | PublicationChange::Suspend(SuspendPublication { route, .. }) => Some(route),
                _ => None,
            };
            let status = match &change {
                PublicationChange::Status(s) => *s,
                PublicationChange::Retry { .. } | PublicationChange::DelayedRetry { .. }
                | PublicationChange::Suspend(_) => InvocationStatus::Retry,
                PublicationChange::Success(_) => InvocationStatus::Success,
                PublicationChange::Failure(_) | PublicationChange::GiveUp { .. } => InvocationStatus::Failed,
                _ => InvocationStatus::Rerouted,
            };
            if matches!(change, PublicationChange::Success(_) | PublicationChange::Failure(_))
                && (old.status != InvocationStatus::Running || old.runner_id.as_ref() != Some(&runner)) {
                return Err(RustvelloError::OwnershipViolation {
                    invocation_id: id.clone(), from_status: old.status, to_status: status,
                    current_owner: old.runner_id.as_ref().map(ToString::to_string).unwrap_or_default(),
                    attempted_owner: runner.to_string(), reason: "completion payload requires current Running ownership".into(),
                });
            }
            // State-machine validation and ownership fencing precede every payload write.
            let record = transition(&tx, &id, &runner, &old, status, change.message().as_deref())?;
            point("status_history")?;
            let mut delay = match &change {
                PublicationChange::DelayedRetry { delay, .. } => Some(*delay),
                _ => None,
            };
            match &change {
                PublicationChange::Suspend(suspend) => {
                    tx.execute("INSERT OR REPLACE INTO workflow_data (workflow_id,data_key,data_value) VALUES (?1,?2,?3)", params![id.as_str(),WAITING_KEY,suspend.waiting.encode_text()]).map_err(sql_err)?;
                    // `send_signal` cannot run between this check and the commit.
                    let signalled: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM workflow_data WHERE workflow_id=?1 AND data_key=?2)", params![id.as_str(),suspend.signal_key], |r| r.get(0)).map_err(sql_err)?;
                    if !signalled {
                        delay = Some(suspend.delay);
                    }
                    point("waiting")?;
                }
                PublicationChange::Retry { .. } | PublicationChange::DelayedRetry { .. } => {
                    tx.execute("INSERT INTO retries (invocation_id,retry_count) VALUES (?1,1) ON CONFLICT(invocation_id) DO UPDATE SET retry_count=retry_count+1", [id.as_str()]).map_err(sql_err)?;
                    point("counter")?;
                }
                PublicationChange::Success(result) => {
                    tx.execute("INSERT OR REPLACE INTO results (invocation_id,result) VALUES (?1,?2)", params![id.as_str(),result.encode_text()]).map_err(sql_err)?;
                    point("payload")?;
                }
                PublicationChange::Failure(error) | PublicationChange::GiveUp { error, .. } => {
                    tx.execute("INSERT OR REPLACE INTO errors (invocation_id,error_type,message,traceback) VALUES (?1,?2,?3,?4)", params![id.as_str(),error.error_type,error.message,error.traceback]).map_err(sql_err)?;
                    point("payload")?;
                }
                _ => {}
            }
            let mut freed: Vec<places::Pair> = Vec::new();
            if let Some(route) = route {
                let task: String = tx.query_row("SELECT task_id FROM invocations WHERE invocation_id=?1", [id.as_str()], |r| r.get(0)).map_err(sql_err)?;
                publish(&tx, id.as_str(), &task, route)?;
                if let Some(delay) = delay {
                    delay_delivery(&tx, id.as_str(), delay)?;
                }
                freed.extend(places::release(&tx, id.as_str())?);
                point("queue")?;
            }
            if was_parked {
                parking::unpark(&tx, id.as_str())?;
            }
            if status.is_terminal() {
                tx.execute("DELETE FROM waiting_for WHERE waited_on_id=?1", [id.as_str()]).map_err(sql_err)?;
                freed.extend(places::release(&tx, id.as_str())?);
                if auto_purge {
                    tx.execute("INSERT OR REPLACE INTO auto_purge_schedule (invocation_id,scheduled_at) VALUES (?1,?2)", params![id.as_str(),record.timestamp.to_rfc3339()]).map_err(sql_err)?;
                }
                point("terminal_effects")?;
            }
            if !freed.is_empty() {
                // The freed place goes to the oldest parked run of the task,
                // in this transaction: no window where it is lost.
                point("wake")?;
                let task: String = tx.query_row("SELECT task_id FROM invocations WHERE invocation_id=?1", [id.as_str()], |r| r.get(0)).map_err(sql_err)?;
                let keys = parking::keys_to_wake(&tx, &task, &freed)?;
                wake_keys(&tx, &task, &keys, &runner)?;
            }
            point("before_commit")?;
            tx.commit().map_err(sql_err)?;
            point("after_commit")?;
            Ok(Some(record))
        }).await
    }
}
