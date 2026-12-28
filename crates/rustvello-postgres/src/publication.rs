//! Atomic task publication in one PostgreSQL transaction domain.

use crate::{
    bounded::Transaction,
    db::{parse_status, Database},
    failpoints::boundary,
    orchestrator::{
        parking,
        rate::{self, Leaving},
    },
    state_backend::decode_payload,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::orchestrator::{claim_refused, require_not_started, MAX_WAKES_PER_KEY};
use rustvello_core::{
    error::{status_machine_error_to_rustvello, RustvelloError, RustvelloResult},
    execution::IDENTITY_KEY,
    publication::{
        PublicationChange, PublicationDomain, PublicationRoute, RuntimePublication,
        SubmissionPublication, SuspendPublication,
    },
    rate::{RateRequest, RatedClaim},
    suspension::{signal_key, SignalOutcome, Waiting, WAITING_KEY},
};
use rustvello_proto::{
    identifiers::{InvocationId, RunnerId, TaskId},
    payload::Payload,
    status::{status_record_transition, InvocationStatus, InvocationStatusRecord},
};
use std::sync::Arc;
use tokio_postgres::Row;

pub(crate) struct PostgresPublication {
    pub(crate) db: Arc<Database>,
}

pub(crate) fn invalid(message: &str) -> RustvelloError {
    RustvelloError::Configuration {
        message: message.into(),
    }
}

/// Queue work that was already accepted, replacing its earlier entry. Never
/// refused by `max_queue_rows`: a full queue must not lose a retry or a recovery.
pub(crate) async fn publish(
    tx: &Transaction<'_>,
    id: &str,
    task: Option<&str>,
    route: &PublicationRoute,
    leaving: &mut Leaving,
) -> RustvelloResult<()> {
    validate_route(route)?;
    leaving.unqueue(tx, id).await?;
    tx.execute(
        "INSERT INTO broker_queue (invocation_id,task_id,queue_name,priority) VALUES ($1,$2,$3,$4)",
        &[&id, &task, &route.queue, &route.priority],
    )
    .await?;
    Ok(())
}

/// Queue an entry routed straight through the broker port.
pub(crate) async fn publish_routed(
    db: &Database,
    tx: &Transaction<'_>,
    id: &str,
    task: Option<&str>,
    route: &PublicationRoute,
) -> RustvelloResult<()> {
    // No status row fences this path: two routes of one ID leave one entry.
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':route:' || $1, 0))",
        &[&id],
    )
    .await?;
    let max = db.options.max_queue_rows;
    if db.admission.must_count(1, max) {
        let depth: i64 = tx
            .query_one(QUEUE_DEPTH, &[&(i64::from(max) + 1)])
            .await?
            .get(0);
        db.admission.counted(depth);
        if depth >= i64::from(max) {
            return Err(invalid(QUEUE_FULL));
        }
    }
    let mut leaving = Leaving::default();
    publish(tx, id, task, route, &mut leaving).await?;
    leaving.settle(tx, id).await
}

pub(crate) const QUEUE_FULL: &str = "Postgres queue admission capacity reached";
/// Counts no further than the limit needs.
pub(crate) const QUEUE_DEPTH: &str =
    "SELECT COUNT(*) FROM (SELECT 1 FROM broker_queue LIMIT $1) entries";

pub(crate) fn validate_route(route: &PublicationRoute) -> RustvelloResult<()> {
    rustvello_core::broker::validate_routing(&route.queue, route.priority)?;
    if route.queue.len() > 256 {
        return Err(invalid("queue name exceeds 256 bytes"));
    }
    Ok(())
}

/// Hide the invocation's queued entry until `delay` elapses on the database
/// clock (durable retry backoff). Reuses the delivery lease column: a lease
/// nobody holds that expires at the not-before time.
pub(crate) async fn delay_delivery(
    tx: &Transaction<'_>,
    id: &str,
    delay: std::time::Duration,
) -> RustvelloResult<()> {
    let delay_ms = delay.as_millis().min(i64::MAX as u128) as f64;
    tx.execute(
        "UPDATE broker_queue SET reserved_until = clock_timestamp() + $2 * interval '1 millisecond' \
         WHERE invocation_id = $1",
        &[&id, &delay_ms],
    )
    .await?;
    Ok(())
}

async fn now(tx: &Transaction<'_>) -> RustvelloResult<DateTime<Utc>> {
    Ok(tx.query_one("SELECT clock_timestamp()", &[]).await?.get(0))
}

/// Locks the status row: nobody changes the status before the commit.
pub(crate) const CURRENT: &str =
    "SELECT status,runner_id,timestamp FROM status_records WHERE invocation_id=$1 FOR UPDATE";

pub(crate) async fn current(
    tx: &Transaction<'_>,
    id: &InvocationId,
) -> RustvelloResult<InvocationStatusRecord> {
    let row = tx
        .query_opt(CURRENT, &[&id.as_str()])
        .await?
        .ok_or_else(|| RustvelloError::InvocationNotFound {
            invocation_id: id.clone(),
        })?;
    read_record(&row)
}

/// A row of [`CURRENT`].
pub(crate) fn read_record(row: &Row) -> RustvelloResult<InvocationStatusRecord> {
    Ok(InvocationStatusRecord {
        status: parse_status(row.get::<_, &str>(0))?,
        runner_id: row.get::<_, Option<String>>(1).map(RunnerId::from_string),
        timestamp: row.get(2),
    })
}

async fn history(
    tx: &Transaction<'_>,
    id: &str,
    record: &InvocationStatusRecord,
    runner: &RunnerId,
    message: Option<&str>,
) -> RustvelloResult<()> {
    tx.execute("INSERT INTO history (invocation_id,status,runner_id,timestamp,history_timestamp,message) VALUES ($1,$2,$3,$4,$4,$5)",
        &[&id,&record.status.to_string(),&runner.as_str(),&record.timestamp,&message]).await?;
    Ok(())
}

async fn transition(
    tx: &Transaction<'_>,
    id: &InvocationId,
    runner: &RunnerId,
    old: &InvocationStatusRecord,
    status: InvocationStatus,
    message: Option<&str>,
    leaving: &mut Leaving,
) -> RustvelloResult<InvocationStatusRecord> {
    let mut record = status_record_transition(Some(old), status, Some(runner))
        .map_err(|e| status_machine_error_to_rustvello(e, id, old.status))?;
    record.timestamp = now(tx).await?;
    tx.execute(
        "UPDATE status_records SET status=$1,runner_id=$2,timestamp=$3 WHERE invocation_id=$4",
        &[
            &status.to_string(),
            &record.runner_id.as_ref().map(RunnerId::as_str),
            &record.timestamp,
            &id.as_str(),
        ],
    )
    .await?;
    tx.execute(
        "UPDATE invocations SET status=$1,updated_at=$2 WHERE invocation_id=$3",
        &[&status.to_string(), &record.timestamp, &id.as_str()],
    )
    .await?;
    history(tx, id.as_str(), &record, runner, message).await?;
    if status == InvocationStatus::Pending || status.is_terminal() {
        leaving.unqueue(tx, id.as_str()).await?;
    }
    Ok(record)
}

/// Wake parked runs of `task` whose key has a free place: reserve the place,
/// record `Rerouted` and queue the run, inside the caller's transaction.
async fn wake_task(
    tx: &Transaction<'_>,
    task: &str,
    runner: &RunnerId,
    leaving: &mut Leaving,
) -> RustvelloResult<Vec<InvocationId>> {
    let mut woken = Vec::new();
    for key in parking::keys_of_task(tx, task).await? {
        for _ in 0..MAX_WAKES_PER_KEY {
            let Some(parked) = parking::reserve_next(tx, task, &key).await? else {
                break;
            };
            let old = current(tx, &parked.invocation_id).await?;
            transition(
                tx,
                &parked.invocation_id,
                runner,
                &old,
                InvocationStatus::Rerouted,
                None,
                leaving,
            )
            .await?;
            let route = PublicationRoute {
                queue: parked.queue.clone(),
                priority: parked.priority,
            };
            publish(
                tx,
                parked.invocation_id.as_str(),
                Some(task),
                &route,
                leaving,
            )
            .await?;
            woken.push(parked.invocation_id);
        }
    }
    Ok(woken)
}

impl PostgresPublication {
    /// Set `Pending` for a worker that got the invocation as queue entry
    /// `entry`, or past its queue (`None`).
    async fn claim(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        entry: Option<i64>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        boundary("status.PENDING.before_begin", id.as_str()).await?;
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let old = current(&tx, id).await?;
        match entry {
            None => require_not_started(id, old.status)?,
            Some(entry) if old.status == InvocationStatus::Retry => {
                tx.query_opt("SELECT 1 FROM broker_queue WHERE id=$1", &[&entry])
                    .await?
                    .ok_or_else(|| claim_refused(id, old.status))?;
            }
            Some(_) => {}
        }
        // In a line only if the task just lost its rate limit.
        let mut leaving = Leaving::default();
        let pending = InvocationStatus::Pending;
        let record = transition(&tx, id, runner, &old, pending, None, &mut leaving).await?;
        boundary("status.PENDING.status_history", id.as_str()).await?;
        leaving.settle(&tx, id.as_str()).await?;
        boundary("status.PENDING.before_commit", id.as_str()).await?;
        tx.commit().await?;
        boundary("status.PENDING.after_commit", id.as_str()).await?;
        Ok(record)
    }
}

#[async_trait]
impl RuntimePublication for PostgresPublication {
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
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let task = task_id.to_string();
        let mut leaving = Leaving::default();
        let woken = wake_task(&tx, &task, runner_id, &mut leaving).await?;
        leaving.settle(&tx, &task).await?;
        tx.commit().await?;
        Ok(woken)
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
        let id = workflow_id.as_str();
        boundary("signal.before_begin", id).await?;
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        // Locked in its own statement, as in `change`: a statement that waits
        // for the lock reads the other tables as they were before the wait, so
        // `waiting` must be read by the next one.
        let status = current(&tx, workflow_id).await?.status;
        if status.is_terminal() {
            return Ok(SignalOutcome::Finished);
        }
        let row = tx
            .query_one(
                "WITH stored AS (\
                   INSERT INTO workflow_data (workflow_id,data_key,data_value) VALUES ($1,$2,$3) \
                   ON CONFLICT (workflow_id,data_key) DO NOTHING RETURNING data_key\
                 ) SELECT EXISTS(SELECT 1 FROM stored), \
                   (SELECT data_value FROM workflow_data WHERE workflow_id=$1 AND data_key=$4), \
                   (SELECT data_value FROM workflow_data WHERE workflow_id=$1 AND data_key=$5)",
                &[
                    &id,
                    &signal_key(name),
                    &value.encode_text(),
                    &IDENTITY_KEY,
                    &WAITING_KEY,
                ],
            )
            .await?;
        if !row.get::<_, bool>(0) {
            return Ok(SignalOutcome::AlreadySent);
        }
        boundary("signal.stored", id).await?;
        let payload = |column: usize| {
            row.get::<_, Option<&str>>(column)
                .map(decode_payload)
                .transpose()
        };
        let (identity, waiting) = (payload(1)?, payload(2)?);
        if Waiting::current(status, identity.as_ref(), waiting.as_ref())?
            .is_some_and(|waiting| waiting.is_for_signal(name))
        {
            tx.execute(
                "UPDATE broker_queue SET reserved_until=NULL WHERE invocation_id=$1",
                &[&id],
            )
            .await?;
        }
        boundary("signal.before_commit", id).await?;
        tx.commit().await?;
        boundary("signal.after_commit", id).await?;
        Ok(SignalOutcome::Accepted)
    }

    async fn claim_not_started(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        self.claim(id, runner, None).await.map(Some)
    }

    async fn claim_delivered(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        entry: i64,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        self.claim(id, runner, Some(entry)).await.map(Some)
    }

    fn limits_rates(&self) -> bool {
        true
    }

    async fn claim_rated(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        entry: Option<i64>,
        request: &RateRequest,
    ) -> RustvelloResult<Option<RatedClaim>> {
        rate::claim(&self.db, id, runner, entry, request)
            .await
            .map(Some)
    }

    async fn begin_execution(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        retries: u32,
        incoming: &rustvello_proto::invocation::TraceContextCarrier,
    ) -> RustvelloResult<rustvello_proto::invocation::ExecutionAttemptIdentity> {
        use rustvello_core::execution::next_execution_identity;
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let old = current(&tx, id).await?;
        if old.status != InvocationStatus::Running || old.runner_id.as_ref() != Some(runner) {
            return Err(invalid(
                "execution identity requires current Running ownership",
            ));
        }
        let encoded = tx
            .query_opt(
                "SELECT data_value FROM workflow_data WHERE workflow_id=$1 AND data_key=$2",
                &[&id.as_str(), &IDENTITY_KEY],
            )
            .await?;
        // Stored like any workflow value: an inline payload in text form.
        let previous = encoded
            .map(|row| {
                let text = row.get::<_, &str>(0);
                let payload = rustvello_proto::payload::Payload::decode_text(text)
                    .map_err(|_| invalid("invalid persisted execution identity"))?;
                let json = payload
                    .as_inline()
                    .ok_or_else(|| invalid("invalid persisted execution identity"))?;
                serde_json::from_str::<rustvello_proto::invocation::ExecutionAttemptIdentity>(json)
                    .map_err(|_| invalid("invalid persisted execution identity"))
            })
            .transpose()?;
        let identity = next_execution_identity(previous, retries, incoming)?;
        let value = rustvello_proto::payload::Payload::Inline(
            serde_json::to_string(&identity).map_err(|_| invalid("invalid execution identity"))?,
        )
        .encode_text();
        tx.execute("INSERT INTO workflow_data (workflow_id,data_key,data_value) VALUES ($1,$2,$3) ON CONFLICT (workflow_id,data_key) DO UPDATE SET data_value=$3",
            &[&id.as_str(),&IDENTITY_KEY,&value]).await?;
        boundary("execution.before_commit", id.as_str()).await?;
        tx.commit().await?;
        boundary("execution.after_commit", id.as_str()).await?;
        Ok(identity)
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
        crate::submission::submit_block(&self.db, &submissions).await
    }

    async fn change(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        change: PublicationChange,
        auto_purge: bool,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        let operation = match &change {
            PublicationChange::Recover { .. } => "recover".into(),
            PublicationChange::Retry { .. } | PublicationChange::DelayedRetry { .. } => {
                "retry".into()
            }
            PublicationChange::Suspend(_) => "suspend".into(),
            PublicationChange::Reroute(_) => "reroute".into(),
            PublicationChange::Park(_) => "park".into(),
            PublicationChange::Success(_) | PublicationChange::Failure(_) => "complete".into(),
            PublicationChange::Status(status) => format!("status.{status}"),
        };
        boundary(&format!("{operation}.before_begin"), id.as_str()).await?;
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let mut old = current(&tx, id).await?;
        let was_parked = old.status == InvocationStatus::ConcurrencyControlled;
        // Settled right before the commit, see the lock order in `rate`.
        let mut leaving = Leaving::default();
        if let PublicationChange::Park(parked) = &change {
            let record = transition(
                &tx,
                id,
                runner,
                &old,
                InvocationStatus::ConcurrencyControlled,
                None,
                &mut leaving,
            )
            .await?;
            boundary("park.status_history", id.as_str()).await?;
            leaving.unqueue(&tx, id.as_str()).await?;
            parking::park(&tx, parked).await?;
            boundary("park.parked", id.as_str()).await?;
            // A place freed between the refusal and this park wakes nobody else.
            wake_task(&tx, &parked.task_id.to_string(), runner, &mut leaving).await?;
            leaving.settle(&tx, id.as_str()).await?;
            boundary("park.before_commit", id.as_str()).await?;
            tx.commit().await?;
            boundary("park.after_commit", id.as_str()).await?;
            return Ok(Some(record));
        }
        let route = match &change {
            PublicationChange::Recover {
                status,
                stale_after_seconds,
                route,
            } => {
                let expected = match status {
                    InvocationStatus::PendingRecovery => InvocationStatus::Pending,
                    InvocationStatus::RunningRecovery => InvocationStatus::Running,
                    _ => return Err(invalid("invalid recovery status")),
                };
                if old.status != expected {
                    return Ok(None);
                }
                let cutoff = now(&tx).await?
                    - chrono::Duration::seconds((*stale_after_seconds).min(31_536_000) as i64);
                let heartbeat = tx
                    .query_opt(
                        "SELECT last_heartbeat FROM runner_heartbeats WHERE runner_id=$1",
                        &[&old.runner_id.as_ref().map(RunnerId::as_str)],
                    )
                    .await?;
                let last_seen = if expected == InvocationStatus::Pending {
                    Some(old.timestamp)
                } else {
                    // A runner without a heartbeat yet (a worker that just
                    // started) counts from its RUNNING status time.
                    heartbeat
                        .map(|row| row.get::<_, DateTime<Utc>>(0))
                        .or(Some(old.timestamp))
                };
                if last_seen.is_some_and(|t| t >= cutoff) {
                    return Ok(None);
                }
                old = transition(&tx, id, runner, &old, *status, None, &mut leaving).await?;
                boundary("recover.recovery_status", id.as_str()).await?;
                Some(route)
            }
            PublicationChange::Retry { route, .. }
            | PublicationChange::Reroute(route)
            | PublicationChange::DelayedRetry { route, .. }
            | PublicationChange::Suspend(SuspendPublication { route, .. }) => Some(route),
            _ => None,
        };
        let status = match &change {
            PublicationChange::Status(s) => *s,
            PublicationChange::Retry { .. }
            | PublicationChange::DelayedRetry { .. }
            | PublicationChange::Suspend(_) => InvocationStatus::Retry,
            PublicationChange::Success(_) => InvocationStatus::Success,
            PublicationChange::Failure(_) => InvocationStatus::Failed,
            _ => InvocationStatus::Rerouted,
        };
        if matches!(
            change,
            PublicationChange::Success(_) | PublicationChange::Failure(_)
        ) && (old.status != InvocationStatus::Running || old.runner_id.as_ref() != Some(runner))
        {
            return Err(RustvelloError::OwnershipViolation {
                invocation_id: id.clone(),
                from_status: old.status,
                to_status: status,
                current_owner: old
                    .runner_id
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default(),
                attempted_owner: runner.to_string(),
                reason: "completion requires current Running ownership".into(),
            });
        }
        let message = change.message();
        let record = transition(
            &tx,
            id,
            runner,
            &old,
            status,
            message.as_deref(),
            &mut leaving,
        )
        .await?;
        boundary(&format!("{operation}.status_history"), id.as_str()).await?;
        let mut delay = match &change {
            PublicationChange::DelayedRetry { delay, .. } => Some(*delay),
            _ => None,
        };
        match &change {
            PublicationChange::Suspend(suspend) => {
                // The status row is locked since `current`, in an earlier
                // statement: this one sees every signal committed before, and
                // a later `send_signal` waits and then sees this wait.
                let signalled: bool = tx
                    .query_one(
                        "WITH waiting AS (\
                           INSERT INTO workflow_data (workflow_id,data_key,data_value) VALUES ($1,$2,$3) \
                           ON CONFLICT (workflow_id,data_key) DO UPDATE SET data_value=EXCLUDED.data_value\
                         ) SELECT EXISTS(SELECT 1 FROM workflow_data WHERE workflow_id=$1 AND data_key=$4)",
                        &[
                            &id.as_str(),
                            &WAITING_KEY,
                            &suspend.waiting.encode_text(),
                            &suspend.signal_key,
                        ],
                    )
                    .await?
                    .get(0);
                if !signalled {
                    delay = Some(suspend.delay);
                }
                boundary("suspend.waiting", id.as_str()).await?;
            }
            PublicationChange::Retry { .. } | PublicationChange::DelayedRetry { .. } => {
                tx.execute("INSERT INTO retries (invocation_id,count) VALUES ($1,1) ON CONFLICT (invocation_id) DO UPDATE SET count=retries.count+1", &[&id.as_str()]).await?;
                boundary("retry.counter", id.as_str()).await?;
            }
            PublicationChange::Success(result) => {
                let result = result.encode_text();
                if result.len() > self.db.options.max_payload_bytes as usize {
                    return Err(invalid("result exceeds payload limit"));
                }
                tx.execute("INSERT INTO results (invocation_id,result) VALUES ($1,$2) ON CONFLICT (invocation_id) DO UPDATE SET result=$2", &[&id.as_str(),&result]).await?;
                boundary("complete.payload", id.as_str()).await?;
            }
            PublicationChange::Failure(error) => {
                if error.error_type.len()
                    + error.message.len()
                    + error.traceback.as_ref().map_or(0, String::len)
                    > self.db.options.max_payload_bytes as usize
                {
                    return Err(invalid("error exceeds payload limit"));
                }
                tx.execute("INSERT INTO errors (invocation_id,error_type,message,traceback) VALUES ($1,$2,$3,$4) ON CONFLICT (invocation_id) DO UPDATE SET error_type=$2,message=$3,traceback=$4", &[&id.as_str(),&error.error_type,&error.message,&error.traceback]).await?;
                boundary("complete.payload", id.as_str()).await?;
            }
            _ => {}
        }
        let mut released = false;
        if let Some(route) = route {
            let task: String = tx
                .query_one(
                    "SELECT task_id FROM invocations WHERE invocation_id=$1",
                    &[&id.as_str()],
                )
                .await?
                .get(0);
            publish(&tx, id.as_str(), Some(&task), route, &mut leaving).await?;
            if let Some(delay) = delay {
                delay_delivery(&tx, id.as_str(), delay).await?;
            }
            released |= tx
                .execute(
                    "DELETE FROM cc_arg_pairs WHERE invocation_id=$1",
                    &[&id.as_str()],
                )
                .await?
                > 0;
            boundary(&format!("{operation}.queue"), id.as_str()).await?;
        }
        if was_parked {
            parking::unpark(&tx, id.as_str()).await?;
        }
        if status.is_terminal() {
            tx.execute(
                "DELETE FROM waiting_for WHERE waited_on_id=$1",
                &[&id.as_str()],
            )
            .await?;
            released |= tx
                .execute(
                    "DELETE FROM cc_arg_pairs WHERE invocation_id=$1",
                    &[&id.as_str()],
                )
                .await?
                > 0;
            if auto_purge {
                tx.execute("INSERT INTO auto_purge_schedule (invocation_id,scheduled_at) VALUES ($1,$2) ON CONFLICT (invocation_id) DO UPDATE SET scheduled_at=$2", &[&id.as_str(),&record.timestamp]).await?;
            }
            boundary("complete.terminal_effects", id.as_str()).await?;
        }
        if released {
            // The freed place goes to the oldest parked run of the task, in
            // this transaction: no window where it is lost.
            boundary(&format!("{operation}.wake"), id.as_str()).await?;
            let task: String = tx
                .query_one(
                    "SELECT task_id FROM invocations WHERE invocation_id=$1",
                    &[&id.as_str()],
                )
                .await?
                .get(0);
            wake_task(&tx, &task, runner, &mut leaving).await?;
        }
        leaving.settle(&tx, id.as_str()).await?;
        boundary(&format!("{operation}.before_commit"), id.as_str()).await?;
        tx.commit().await?;
        boundary(&format!("{operation}.after_commit"), id.as_str()).await?;
        Ok(Some(record))
    }
}
