//! Atomic task publication on MongoDB servers that have transactions.
//!
//! **Taking a run alone is no transaction.** One update of its status document decides
//! who gets it; then the queue entry is removed and the history written. A worker
//! killed in between leaves a `Pending` run: recovery queues it again and writes
//! the missing history entry, and a queue entry left behind is refused because of
//! the status. So a dead worker never blocks another run here.
//!
//! **Everything else is one transaction**, also to take a run and begin it at once
//! ([`begin_delivered`]): that waits once for the disk instead of five times. It writes
//! the status document first ([`lock`]) and then only documents of that run, never one
//! that other runs share: MongoDB keeps the transaction of a killed worker open for a
//! while, and what it wrote stays blocked. The place under a concurrency limit is
//! shared, so it is given back after the commit.
//!
//! The line of a rate limit is shared too. A claim spends the start before it takes
//! the run ([`rate::decide`]), and whatever leaves a line is counted, and the next
//! runs called, after it is saved ([`Leaving`]).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use futures_util::future::join;
use futures_util::TryStreamExt;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::{FindOneAndUpdateOptions, ReturnDocument};
use mongodb::{ClientSession, Database};

use rustvello_core::error::{status_machine_error_to_rustvello, RustvelloError, RustvelloResult};
use rustvello_core::execution::{next_execution_identity, IDENTITY_KEY};
use rustvello_core::orchestrator::{claim_refused, require_not_started};
use rustvello_core::publication::{
    PublicationChange, PublicationDomain, PublicationRoute, RuntimePublication,
    SubmissionPublication, SuspendPublication,
};
use rustvello_core::rate::{RateRequest, RatedClaim};
use rustvello_core::suspension::{signal_key, SignalOutcome, Waiting, WAITING_KEY};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::{
    ExecutionAttemptIdentity, InvocationHistory, TraceContextCarrier,
};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{status_record_transition, InvocationStatus, InvocationStatusRecord};

use crate::broker::{due_at_once, language_of, DELIVERY_FIELD, QUEUE_COL};
use crate::connection::{is_duplicate_key, mongo_err, MongoPool};
use crate::failpoints::boundary;
use crate::orchestrator::{
    concurrency, deserialize_record, parking,
    rate::{self, Leaving, Runs, LINE, RATED},
    serialize_record, MongoOrchestrator, ARGUMENTS, AUTO_PURGE_COL, STATUS_COL,
};
use crate::page::date;
use crate::state_backend::{
    error_fields, history_document, payload_field, result_fields, workflow_data_fields,
    workflow_data_id, ERROR_COL, HISTORY_COL, RESULT_COL, WF_DATA_COL,
};
use crate::transaction::{self, TxError};

/// Field of the status document: `_id` of the history entry of the last claim.
/// It is chosen before the claim, so a recovery can see if that entry is missing,
/// and write it, and a slow worker cannot write it twice.
const PENDING_HISTORY: &str = "pending_history";

/// A claim compares and sets. It starts again when the status changed in between,
/// which another worker can only do a few times before the run is taken.
const CLAIM_ATTEMPTS: usize = 5;

pub(crate) struct MongoPublication {
    pool: Arc<MongoPool>,
    domain: PublicationDomain,
}

pub(crate) fn invalid(message: &str) -> RustvelloError {
    RustvelloError::Configuration {
        message: message.into(),
    }
}

pub(crate) fn validate_route(route: &PublicationRoute) -> RustvelloResult<()> {
    rustvello_core::broker::validate_routing(&route.queue, route.priority)?;
    if route.queue.len() > 256 {
        return Err(invalid("queue name exceeds 256 bytes"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Documents
// ---------------------------------------------------------------------------

/// The fields of a status document that change with the status.
pub(crate) fn status_fields(record: &InvocationStatusRecord) -> RustvelloResult<Document> {
    Ok(doc! {
        "record": serialize_record(record)?,
        "status_name": record.status.to_string(),
        "runner_id": record.runner_id.as_ref().map(ToString::to_string),
        "since": date(record.timestamp),
    })
}

pub(crate) fn queue_entry(
    id: &InvocationId,
    task: &str,
    route: &PublicationRoute,
    not_before: Option<mongodb::bson::DateTime>,
) -> Document {
    doc! {
        "_id": ObjectId::new(),
        "invocation_id": id.as_str(),
        "task_id": task,
        "language": language_of(task),
        "queue_name": &route.queue,
        "priority": route.priority,
        "not_before": not_before.unwrap_or_else(due_at_once),
    }
}

/// `at` comes from the server, cut to the millisecond, so the sum is rounded up:
/// a delayed entry is never due early.
fn due_after(at: DateTime<Utc>, delay: Duration) -> mongodb::bson::DateTime {
    let delay_ms = i64::try_from(delay.as_micros().div_ceil(1000)).unwrap_or(i64::MAX);
    mongodb::bson::DateTime::from_millis(
        at.timestamp_millis()
            .saturating_add(delay_ms)
            .saturating_add(1),
    )
}

/// The status record exactly as it is stored.
fn record_text(document: &Document) -> RustvelloResult<&str> {
    document
        .get_str("record")
        .map_err(|e| RustvelloError::state_backend(e.to_string()))
}

fn stored_record(document: &Document) -> RustvelloResult<InvocationStatusRecord> {
    deserialize_record(record_text(document)?)
}

pub(crate) fn server_time(document: &Document, field: &str) -> RustvelloResult<DateTime<Utc>> {
    document
        .get_datetime(field)
        .ok()
        .and_then(|at| DateTime::from_timestamp_millis(at.timestamp_millis()))
        .ok_or_else(|| RustvelloError::state_backend(format!("no server time in field {field:?}")))
}

/// Adds 1 to a counter of the document, missing or not. Two transactions that both
/// do it cannot both commit; writing an equal value again would not conflict.
pub(crate) fn next_count(field: &str) -> Document {
    doc! { "$add": [{ "$ifNull": [format!("${field}"), 0] }, 1] }
}

// ---------------------------------------------------------------------------
// Steps of a transaction
// ---------------------------------------------------------------------------

/// The status document of a run, blocked for others until the transaction ends.
pub(crate) struct Locked {
    pub(crate) record: InvocationStatusRecord,
    /// The server's clock.
    at: DateTime<Utc>,
    task: String,
    pending_history: Option<ObjectId>,
    /// The run may be in the line of a rate limit.
    rated: bool,
}

impl Locked {
    pub(crate) fn is_run_by(&self, runner: &RunnerId) -> bool {
        self.record.status == InvocationStatus::Running
            && self.record.runner_id.as_ref() == Some(runner)
    }
}

/// The first statement of every transaction about a run: read its status document
/// by writing it, so that two of them cannot both commit.
pub(crate) async fn lock(
    db: &Database,
    session: &mut ClientSession,
    id: &InvocationId,
) -> Result<Locked, TxError> {
    let document = db
        .collection::<Document>(STATUS_COL)
        .find_one_and_update(
            doc! { "_id": id.as_str() },
            vec![doc! { "$set": { "n": next_count("n"), "at": "$$NOW" } }],
        )
        .return_document(ReturnDocument::After)
        .session(&mut *session)
        .await?
        .ok_or_else(|| RustvelloError::InvocationNotFound {
            invocation_id: id.clone(),
        })?;
    Ok(Locked {
        record: stored_record(&document)?,
        at: server_time(&document, "at")?,
        task: document
            .get_str("task_id")
            .map_err(|e| RustvelloError::state_backend(e.to_string()))?
            .to_owned(),
        pending_history: document.get_object_id(PENDING_HISTORY).ok(),
        rated: rate::is_rated(&document),
    })
}

pub(crate) async fn find_all(
    db: &Database,
    session: &mut ClientSession,
    collection: &str,
    filter: Document,
) -> Result<Vec<Document>, TxError> {
    let mut cursor = db
        .collection::<Document>(collection)
        .find(filter)
        .session(&mut *session)
        .await?;
    let mut found = Vec::new();
    while let Some(document) = cursor.next(&mut *session).await {
        found.push(document?);
    }
    Ok(found)
}

/// Set fields of the document `id`, or create it.
pub(crate) async fn upsert(
    db: &Database,
    session: &mut ClientSession,
    collection: &str,
    id: &str,
    fields: Document,
) -> Result<(), TxError> {
    db.collection::<Document>(collection)
        .update_one(doc! { "_id": id }, doc! { "$set": fields })
        .upsert(true)
        .session(&mut *session)
        .await?;
    Ok(())
}

/// Change the status and write its history entry.
#[allow(clippy::too_many_arguments)]
async fn transition(
    db: &Database,
    session: &mut ClientSession,
    id: &InvocationId,
    runner: &RunnerId,
    old: &InvocationStatusRecord,
    status: InvocationStatus,
    at: DateTime<Utc>,
    message: Option<String>,
) -> Result<InvocationStatusRecord, TxError> {
    let mut record = status_record_transition(Some(old), status, Some(runner))
        .map_err(|e| status_machine_error_to_rustvello(e, id, old.status))?;
    record.timestamp = at;
    let mut gone = doc! { RATED: "" };
    let queued_again = [InvocationStatus::Retry, InvocationStatus::Rerouted];
    if status.is_terminal() || queued_again.contains(&status) {
        // The attempt is over, and its index has only runs that count for a limit.
        gone.insert(ARGUMENTS, "");
    }
    db.collection::<Document>(STATUS_COL)
        .update_one(
            doc! { "_id": id.as_str() },
            doc! { "$set": status_fields(&record)?, "$unset": gone },
        )
        .session(&mut *session)
        .await?;
    db.collection::<Document>(HISTORY_COL)
        .insert_one(history_entry(id, &record, runner, message)?)
        .session(&mut *session)
        .await?;
    Ok(record)
}

fn history_entry(
    id: &InvocationId,
    record: &InvocationStatusRecord,
    runner: &RunnerId,
    message: Option<String>,
) -> RustvelloResult<Document> {
    history_document(
        &InvocationHistory::new(id.clone(), record.clone(), message).with_runner(runner.clone()),
    )
}

/// The history entry of a claim, under the `_id` that the status document names.
fn pending_entry(
    entry: ObjectId,
    id: &InvocationId,
    record: &InvocationStatusRecord,
    message: Option<String>,
) -> RustvelloResult<Document> {
    let owner = record
        .runner_id
        .as_ref()
        .ok_or_else(|| RustvelloError::state_backend("a PENDING status has no runner"))?;
    let mut document = history_entry(id, record, owner, message)?;
    document.insert("_id", entry);
    Ok(document)
}

/// Remove the queue entries of the run and add this one.
async fn publish(
    db: &Database,
    session: &mut ClientSession,
    id: &InvocationId,
    entry: Document,
    leaving: &mut Leaving,
) -> Result<(), TxError> {
    remove_entries(db, session, id, leaving).await?;
    db.collection::<Document>(QUEUE_COL)
        .insert_one(entry)
        .session(&mut *session)
        .await?;
    Ok(())
}

/// Remove the queue entries of the run. If it may be in a line, `leaving` learns in
/// which one; any other run costs one statement.
pub(crate) async fn remove_entries(
    db: &Database,
    session: &mut ClientSession,
    id: &InvocationId,
    leaving: &mut Leaving,
) -> Result<(), TxError> {
    let queue = db.collection::<Document>(QUEUE_COL);
    let entries = doc! { "invocation_id": id.as_str() };
    if !leaving.rated {
        queue.delete_many(entries).session(&mut *session).await?;
        return Ok(());
    }
    while let Some(entry) = queue
        .find_one_and_delete(entries.clone())
        .session(&mut *session)
        .await?
    {
        leaving.add(&entry);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Taking a run
// ---------------------------------------------------------------------------

/// How a worker got the run it wants to take.
#[derive(Clone, Copy)]
enum Offer {
    /// Whatever its status allows.
    Any,
    /// Past its queue: only if no worker has taken it yet.
    NotStarted,
    /// Delivered by its queue; the number is in [`DELIVERY_FIELD`].
    Entry(i64),
}

async fn read_status(db: &Database, id: &InvocationId) -> RustvelloResult<Document> {
    db.collection::<Document>(STATUS_COL)
        .find_one(doc! { "_id": id.as_str() })
        .await
        .map_err(mongo_err)?
        .ok_or_else(|| RustvelloError::InvocationNotFound {
            invocation_id: id.clone(),
        })
}

pub(crate) fn delivered_entry(id: &InvocationId, entry: i64) -> Document {
    doc! { "invocation_id": id.as_str(), DELIVERY_FIELD: entry }
}

/// The record of a run that `runner` takes.
fn pending_record(
    id: &InvocationId,
    runner: &RunnerId,
    old: &InvocationStatusRecord,
) -> RustvelloResult<InvocationStatusRecord> {
    status_record_transition(Some(old), InvocationStatus::Pending, Some(runner))
        .map_err(|e| status_machine_error_to_rustvello(e, id, old.status))
}

/// The update that takes a run, on the server's clock. The record is stored as
/// JSON text, so the server puts the time into that text.
fn pending_update(
    id: &InvocationId,
    runner: &RunnerId,
    old: &InvocationStatusRecord,
    history: ObjectId,
) -> RustvelloResult<Document> {
    let record = pending_record(id, runner, old)?;
    let text = serialize_record(&record)?;
    let time = serde_json::to_string(&record.timestamp)
        .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
    let (before, after) = text
        .rsplit_once(time.trim_matches('"'))
        .ok_or_else(|| RustvelloError::state_backend("a status record has no time"))?;
    Ok(doc! { "$set": {
        "record": { "$concat": [
            { "$literal": before },
            { "$dateToString": { "date": "$$NOW", "format": "%Y-%m-%dT%H:%M:%S.%LZ" } },
            { "$literal": after },
        ] },
        "status_name": record.status.to_string(),
        "runner_id": { "$literal": runner.as_str() },
        "since": "$$NOW",
        PENDING_HISTORY: history,
        "n": next_count("n"),
    } })
}

impl MongoPublication {
    /// `None` without transactions.
    pub(crate) fn new(pool: &Arc<MongoPool>) -> Option<Self> {
        pool.domain().map(|domain| Self {
            pool: Arc::clone(pool),
            domain,
        })
    }

    /// Set `Pending`, then remove the queue entry, then write the history; see the
    /// module text for a kill in between.
    async fn claim(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        offer: Offer,
    ) -> RustvelloResult<InvocationStatusRecord> {
        boundary("status.PENDING.before_begin", id.as_str()).await?;
        let db = self.pool.db().await?;
        // Remove only an entry from before the claim. If this worker stalls after
        // it, recovery may have queued the run again.
        let used = if let Offer::Entry(entry) = offer {
            vec![delivered_entry(id, entry)]
        } else {
            db.collection::<Document>(QUEUE_COL)
                .find(doc! { "invocation_id": id.as_str() })
                .projection(doc! { "_id": 1 })
                .await
                .map_err(mongo_err)?
                .try_collect()
                .await
                .map_err(mongo_err)?
        };
        let (record, leaving) = self.take(&db, id, runner, offer, used, None).await?;
        // Only if the task had a rate limit until now.
        leaving.settle(&self.pool, Runs::Queue).await;
        Ok(record)
    }

    /// `used`: a filter for each queue entry to remove. `message` is for the history.
    async fn take(
        &self,
        db: &Database,
        id: &InvocationId,
        runner: &RunnerId,
        offer: Offer,
        used: Vec<Document>,
        message: Option<String>,
    ) -> RustvelloResult<(InvocationStatusRecord, Leaving)> {
        let history = ObjectId::new();
        let record = self.set_pending(db, id, runner, offer, history).await?;
        boundary("status.PENDING.status", id.as_str()).await?;
        let leaving = self.remove_used(id, used).await;
        boundary("status.PENDING.queue", id.as_str()).await?;
        match db
            .collection::<Document>(HISTORY_COL)
            .insert_one(pending_entry(history, id, &record, message)?)
            .await
        {
            // This worker was slow, and recovery has written it.
            Err(error) if is_duplicate_key(&error) => {}
            result => {
                result.map_err(mongo_err)?;
            }
        }
        boundary("status.PENDING.after_commit", id.as_str()).await?;
        Ok((record, leaving))
    }

    async fn remove_used(&self, id: &InvocationId, used: Vec<Document>) -> Leaving {
        let mut leaving = Leaving::default();
        for entry in used {
            match rate::remove_one(&self.pool, Runs::Queue, entry).await {
                Ok(entry) => entry.iter().for_each(|entry| leaving.add(entry)),
                // The status refuses it, and the end of the attempt removes it.
                Err(error) => tracing::warn!(
                    invocation = %id,
                    "a used queue entry was not removed: {error}"
                ),
            }
        }
        leaving
    }

    /// Spend a start, then take the run as [`Self::claim`] does; or put it in the
    /// line.
    async fn claim_with_rate(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        offer: Offer,
        request: &RateRequest,
    ) -> RustvelloResult<RatedClaim> {
        boundary("claim_rated.before_begin", id.as_str()).await?;
        let db = self.pool.db().await?;
        let status = read_status(&db, id).await?;
        let old = stored_record(&status)?;
        // Read after the status, as in `set_pending`.
        let mut entries = rate::entries(&self.pool, Runs::Queue, id).await?;
        match offer {
            Offer::NotStarted => require_not_started(id, old.status)?,
            Offer::Entry(entry)
                if old.status == InvocationStatus::Retry
                    && entries.iter().all(|own| own.delivery != Some(entry)) =>
            {
                return Err(claim_refused(id, old.status));
            }
            Offer::Any | Offer::Entry(_) => {}
        }
        pending_record(id, runner, &old)?;
        // A run has one entry, unless something queued it twice.
        let more = entries.split_off(entries.len().min(1));
        let more: Vec<Document> = more.into_iter().map(|entry| entry.named).collect();
        let own = entries.pop();
        if own.as_ref().is_some_and(|own| own.waits) {
            let leaving = self.remove_used(id, more).await;
            leaving.settle(&self.pool, Runs::Queue).await;
            return Ok(RatedClaim::waiting(None));
        }

        let line = rate::line_of(&request.key);
        let called = own.as_ref().is_some_and(|own| own.is_in(&line));
        let key = rate::decide(&self.pool, request, called).await?;
        boundary("claim_rated.spent", id.as_str()).await?;
        if !key.started {
            let record = Some(record_text(&status)?);
            let refused = rate::refuse(
                &self.pool,
                Runs::Queue,
                id,
                own.as_ref(),
                request,
                &key,
                record,
            )
            .await?;
            if !refused.in_line {
                return Err(claim_refused(id, old.status));
            }
            let leaving = self.remove_used(id, more).await;
            leaving.settle(&self.pool, Runs::Queue).await;
            return Ok(RatedClaim::waiting(refused.due.map(rate::time)));
        }

        let since = own.as_ref().and_then(|own| own.since(&line));
        let message = since.map(|since| request.waited_message(rate::time(since)));
        let used = own.into_iter().map(|own| own.named).chain(more).collect();
        let (record, leaving) = self.take(&db, id, runner, offer, used, message).await?;
        join(
            rate::count_start(&self.pool, &request.key, &key),
            leaving.settle(&self.pool, Runs::Queue),
        )
        .await;
        Ok(RatedClaim::started(
            record,
            since.map(|since| key.waited(since)),
        ))
    }

    /// The step that decides who gets the run.
    async fn set_pending(
        &self,
        db: &Database,
        id: &InvocationId,
        runner: &RunnerId,
        offer: Offer,
        history: ObjectId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let statuses = db.collection::<Document>(STATUS_COL);
        // A run that nobody took yet needs no read first.
        let mut old = InvocationStatusRecord {
            status: InvocationStatus::Registered,
            runner_id: None,
            timestamp: Utc::now(),
        };
        let mut filter = doc! { "_id": id.as_str(), "status_name": { "$in": [
            InvocationStatus::Registered.to_string(),
            InvocationStatus::Rerouted.to_string(),
        ] } };
        for _ in 0..CLAIM_ATTEMPTS {
            let update = pending_update(id, runner, &old, history)?;
            let target = statuses.clone();
            let taken = transaction::single(&self.pool, async move |limit| {
                let options = FindOneAndUpdateOptions::builder()
                    .return_document(ReturnDocument::After)
                    .max_time(limit)
                    .build();
                target
                    .find_one_and_update(filter.clone(), vec![update.clone()])
                    .with_options(options)
                    .await
            })
            .await?;
            if let Some(document) = taken {
                return stored_record(&document);
            }
            let document = read_status(db, id).await?;
            old = stored_record(&document)?;
            match offer {
                Offer::NotStarted => require_not_started(id, old.status)?,
                // Asked after the status was read: whoever took the run before
                // that has replaced the entry, and whoever does it later changes
                // the status.
                Offer::Entry(entry) if old.status == InvocationStatus::Retry => {
                    db.collection::<Document>(QUEUE_COL)
                        .find_one(delivered_entry(id, entry))
                        .await
                        .map_err(mongo_err)?
                        .ok_or_else(|| claim_refused(id, old.status))?;
                }
                Offer::Any | Offer::Entry(_) => {}
            }
            filter = doc! { "_id": id.as_str(), "record": record_text(&document)? };
        }
        Err(claim_refused(id, old.status))
    }
}

// ---------------------------------------------------------------------------
// Changing a run
// ---------------------------------------------------------------------------

/// One [`RuntimePublication::change`], with all that its transaction needs.
struct Change {
    pool: Arc<MongoPool>,
    db: Database,
    id: InvocationId,
    runner: RunnerId,
    change: PublicationChange,
    /// Its name in the boundaries.
    operation: String,
    auto_purge: bool,
}

struct Changed {
    record: InvocationStatusRecord,
    was: InvocationStatus,
    leaving: Leaving,
}

fn operation(change: &PublicationChange) -> String {
    match change {
        PublicationChange::Recover { .. } => "recover".into(),
        PublicationChange::GiveUp { .. } => "give_up".into(),
        PublicationChange::Retry { .. } | PublicationChange::DelayedRetry { .. } => "retry".into(),
        PublicationChange::Suspend(_) => "suspend".into(),
        PublicationChange::Reroute(_) => "reroute".into(),
        PublicationChange::Park(_) => "park".into(),
        PublicationChange::Success(_) | PublicationChange::Failure(_) => "complete".into(),
        PublicationChange::Status(status) => format!("status.{status}"),
    }
}

/// The status after the change.
fn new_status(change: &PublicationChange) -> InvocationStatus {
    match change {
        PublicationChange::Status(status) => *status,
        PublicationChange::Retry { .. }
        | PublicationChange::DelayedRetry { .. }
        | PublicationChange::Suspend(_) => InvocationStatus::Retry,
        PublicationChange::Success(_) => InvocationStatus::Success,
        PublicationChange::Failure(_) | PublicationChange::GiveUp { .. } => {
            InvocationStatus::Failed
        }
        PublicationChange::Park(_) => InvocationStatus::ConcurrencyControlled,
        PublicationChange::Reroute(_) | PublicationChange::Recover { .. } => {
            InvocationStatus::Rerouted
        }
    }
}

fn new_route(change: &PublicationChange) -> Option<&PublicationRoute> {
    match change {
        PublicationChange::Retry { route, .. }
        | PublicationChange::Reroute(route)
        | PublicationChange::DelayedRetry { route, .. }
        | PublicationChange::Recover { route, .. }
        | PublicationChange::Suspend(SuspendPublication { route, .. }) => Some(route),
        PublicationChange::Status(_)
        | PublicationChange::Park(_)
        | PublicationChange::Success(_)
        | PublicationChange::Failure(_)
        | PublicationChange::GiveUp { .. } => None,
    }
}

impl Change {
    async fn boundary(&self, step: &str) -> RustvelloResult<()> {
        boundary(&format!("{}.{step}", self.operation), self.id.as_str()).await
    }

    /// The body of the transaction. `None`: the run is not lost any more.
    async fn apply(&self, session: &mut ClientSession) -> Result<Option<Changed>, TxError> {
        let (db, id, runner) = (&self.db, &self.id, &self.runner);
        let mut locked = lock(db, session, id).await?;
        let was = locked.record.status;
        let mut leaving = Leaving::new(locked.rated);
        let status = new_status(&self.change);
        let recovery = self.change.recovery();
        if let Some((recovery, stale_after_seconds)) = recovery {
            if !self
                .is_stale(session, &locked, recovery, stale_after_seconds)
                .await?
            {
                return Ok(None);
            }
        }
        // The worker that took the run writes this entry before it goes on.
        if was == InvocationStatus::Pending && status != InvocationStatus::Running {
            self.add_missing_history(session, &locked).await?;
        }
        if let Some((recovery, _)) = recovery {
            locked.record = transition(
                db,
                session,
                id,
                runner,
                &locked.record,
                recovery,
                locked.at,
                None,
            )
            .await?;
            self.boundary("recovery_status").await?;
            // The history is sorted by time.
            locked.at += TimeDelta::microseconds(1);
        }
        let ends = matches!(
            self.change,
            PublicationChange::Success(_) | PublicationChange::Failure(_)
        );
        if ends && !locked.is_run_by(runner) {
            return Err(self.not_the_owner(&locked.record, status).into());
        }
        let record = transition(
            db,
            session,
            id,
            runner,
            &locked.record,
            status,
            locked.at,
            self.change.message(),
        )
        .await?;
        self.boundary("status_history").await?;

        let delay = self.store_details(session, &mut leaving).await?;
        if let Some(route) = new_route(&self.change) {
            validate_route(route)?;
            let not_before = delay.map(|delay| due_after(locked.at, delay));
            let entry = queue_entry(id, &locked.task, route, not_before);
            publish(db, session, id, entry, &mut leaving).await?;
            self.boundary("queue").await?;
        }
        if was == InvocationStatus::ConcurrencyControlled {
            parking::unpark(&self.pool, session, id).await?;
        }
        if status.is_terminal() {
            self.finish(session, &record, &mut leaving).await?;
        }
        self.boundary("before_commit").await?;
        Ok(Some(Changed {
            record,
            was,
            leaving,
        }))
    }

    async fn is_stale(
        &self,
        session: &mut ClientSession,
        locked: &Locked,
        recovery: InvocationStatus,
        stale_after_seconds: u64,
    ) -> Result<bool, TxError> {
        let expected = match recovery {
            InvocationStatus::PendingRecovery => InvocationStatus::Pending,
            InvocationStatus::RunningRecovery => InvocationStatus::Running,
            _ => return Err(invalid("invalid recovery status").into()),
        };
        let record = &locked.record;
        if record.status != expected {
            return Ok(false);
        }
        let mut last_seen = record.timestamp;
        if let (InvocationStatus::Running, Some(runner)) = (expected, &record.runner_id) {
            // A worker that just started has no heartbeat yet: its run counts from
            // the time it began.
            last_seen = self
                .db
                .collection::<Document>(MongoOrchestrator::HEARTBEAT_COL)
                .find_one(doc! { "_id": runner.as_str() })
                .session(&mut *session)
                .await?
                .and_then(|beat| DateTime::parse_from_rfc3339(beat.get_str("timestamp").ok()?).ok())
                .map_or(last_seen, |beat| beat.with_timezone(&Utc));
        }
        let limit = i64::try_from(stale_after_seconds.min(31_536_000)).unwrap_or(i64::MAX);
        Ok(last_seen < locked.at - TimeDelta::seconds(limit))
    }

    /// A worker killed right after it took the run has not written it. Recoveries
    /// are counted from the history, so it must be complete.
    async fn add_missing_history(
        &self,
        session: &mut ClientSession,
        locked: &Locked,
    ) -> Result<(), TxError> {
        let Some(entry) = locked.pending_history else {
            return Ok(()); // Taken by a worker before 0.17.
        };
        let history = self.db.collection::<Document>(HISTORY_COL);
        let written = history
            .find_one(doc! { "_id": entry })
            .projection(doc! { "_id": 1 })
            .session(&mut *session)
            .await?
            .is_some();
        if !written {
            history
                .insert_one(pending_entry(entry, &self.id, &locked.record, None)?)
                .session(&mut *session)
                .await?;
        }
        Ok(())
    }

    /// What this kind of change stores beside the status. Returns how long the new
    /// queue entry waits.
    async fn store_details(
        &self,
        session: &mut ClientSession,
        leaving: &mut Leaving,
    ) -> Result<Option<Duration>, TxError> {
        let (db, id) = (&self.db, self.id.as_str());
        match &self.change {
            PublicationChange::Suspend(suspend) => {
                let waiting = workflow_data_fields(&self.id, WAITING_KEY, &suspend.waiting)?;
                let key = workflow_data_id(&self.id, WAITING_KEY);
                upsert(db, session, WF_DATA_COL, &key, waiting).await?;
                // A signal sent meanwhile writes the status document too, so one of
                // the two transactions starts again and sees the other.
                let mut arrived = false;
                if let Some(signal) = &suspend.signal_key {
                    arrived = db
                        .collection::<Document>(WF_DATA_COL)
                        .find_one(doc! { "_id": workflow_data_id(&self.id, signal) })
                        .projection(doc! { "_id": 1 })
                        .session(&mut *session)
                        .await?
                        .is_some();
                }
                self.boundary("waiting").await?;
                Ok((!arrived).then_some(suspend.delay))
            }
            PublicationChange::Retry { .. } | PublicationChange::DelayedRetry { .. } => {
                db.collection::<Document>(MongoOrchestrator::RETRIES_COL)
                    .update_one(doc! { "_id": id }, doc! { "$inc": { "count": 1 } })
                    .upsert(true)
                    .session(&mut *session)
                    .await?;
                self.boundary("counter").await?;
                Ok(match &self.change {
                    PublicationChange::DelayedRetry { delay, .. } => Some(*delay),
                    _ => None,
                })
            }
            PublicationChange::Park(parked) => {
                remove_entries(db, session, &self.id, leaving).await?;
                parking::park(&self.pool, session, parked).await?;
                self.boundary("parked").await?;
                Ok(None)
            }
            PublicationChange::Success(result) => {
                upsert(db, session, RESULT_COL, id, result_fields(result)?).await?;
                self.boundary("payload").await?;
                Ok(None)
            }
            PublicationChange::Failure(error) | PublicationChange::GiveUp { error, .. } => {
                upsert(db, session, ERROR_COL, id, error_fields(error)?).await?;
                self.boundary("payload").await?;
                Ok(None)
            }
            PublicationChange::Status(_)
            | PublicationChange::Reroute(_)
            | PublicationChange::Recover { .. } => Ok(None),
        }
    }

    async fn finish(
        &self,
        session: &mut ClientSession,
        record: &InvocationStatusRecord,
        leaving: &mut Leaving,
    ) -> Result<(), TxError> {
        let (db, id) = (&self.db, self.id.as_str());
        remove_entries(db, session, &self.id, leaving).await?;
        db.collection::<Document>(MongoOrchestrator::WAITERS_COL)
            .delete_one(doc! { "_id": id })
            .session(&mut *session)
            .await?;
        if self.auto_purge {
            let at = doc! { "scheduled_at": record.timestamp.timestamp_millis() };
            upsert(db, session, AUTO_PURGE_COL, id, at).await?;
        }
        boundary("complete.terminal_effects", id).await?;
        Ok(())
    }

    fn not_the_owner(
        &self,
        old: &InvocationStatusRecord,
        status: InvocationStatus,
    ) -> RustvelloError {
        RustvelloError::OwnershipViolation {
            invocation_id: self.id.clone(),
            from_status: old.status,
            to_status: status,
            current_owner: old
                .runner_id
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
            attempted_owner: self.runner.to_string(),
            reason: "completion requires current Running ownership".into(),
        }
    }
}

/// Store a signal, and wake the workflow if it waits for it.
async fn store_signal(
    db: &Database,
    session: &mut ClientSession,
    workflow: &InvocationId,
    name: &str,
    value: &Payload,
) -> Result<SignalOutcome, TxError> {
    let status = lock(db, session, workflow).await?.record.status;
    if status.is_terminal() {
        return Ok(SignalOutcome::Finished);
    }
    let key = signal_key(name);
    let keys = [key.as_str(), IDENTITY_KEY, WAITING_KEY].map(|key| workflow_data_id(workflow, key));
    let stored = find_all(
        db,
        session,
        WF_DATA_COL,
        doc! { "_id": { "$in": keys.to_vec() } },
    )
    .await?;
    let find = |key: &str| {
        stored
            .iter()
            .find(|document| document.get_str("key").ok() == Some(key))
    };
    if find(&key).is_some() {
        return Ok(SignalOutcome::AlreadySent);
    }
    let payload = |key: &str| {
        find(key)
            .map(|document| payload_field(document, "value"))
            .transpose()
            .map(Option::flatten)
    };
    let (identity, waiting) = (payload(IDENTITY_KEY)?, payload(WAITING_KEY)?);
    let mut signal = workflow_data_fields(workflow, &key, value)?;
    signal.insert("_id", workflow_data_id(workflow, &key));
    db.collection::<Document>(WF_DATA_COL)
        .insert_one(signal)
        .session(&mut *session)
        .await?;
    boundary("signal.stored", workflow.as_str()).await?;
    if Waiting::current(status, identity.as_ref(), waiting.as_ref())?
        .is_some_and(|waiting| waiting.is_for_signal(name))
    {
        db.collection::<Document>(QUEUE_COL)
            .update_many(
                // One in the line of a rate limit comes when it is called.
                doc! { "invocation_id": workflow.as_str(), LINE: Bson::Null },
                doc! { "$set": { "not_before": due_at_once() } },
            )
            .session(&mut *session)
            .await?;
    }
    boundary("signal.before_commit", workflow.as_str()).await?;
    Ok(SignalOutcome::Accepted)
}

/// Give the attempt that starts now its number and its trace.
async fn new_identity(
    db: &Database,
    session: &mut ClientSession,
    id: &InvocationId,
    runner: &RunnerId,
    retries: u32,
    incoming: &TraceContextCarrier,
) -> Result<ExecutionAttemptIdentity, TxError> {
    if !lock(db, session, id).await?.is_run_by(runner) {
        return Err(invalid("execution identity requires current Running ownership").into());
    }
    let identity = next_identity(db, session, id, retries, incoming).await?;
    boundary("execution.before_commit", id.as_str()).await?;
    Ok(identity)
}

/// Take a delivered run and begin it. Nobody sees `Pending`: only its history entry is
/// written.
async fn begin_delivered(
    db: &Database,
    session: &mut ClientSession,
    id: &InvocationId,
    runner: &RunnerId,
    entry: i64,
    retries: u32,
    incoming: &TraceContextCarrier,
) -> Result<(InvocationStatusRecord, ExecutionAttemptIdentity, Leaving), TxError> {
    let locked = lock(db, session, id).await?;
    let old = &locked.record;
    if old.status == InvocationStatus::Retry {
        db.collection::<Document>(QUEUE_COL)
            .find_one(delivered_entry(id, entry))
            .projection(doc! { "_id": 1 })
            .session(&mut *session)
            .await?
            .ok_or_else(|| claim_refused(id, old.status))?;
    }
    let mut pending = pending_record(id, runner, old)?;
    pending.timestamp = locked.at;
    let mut leaving = Leaving::new(locked.rated);
    remove_entries(db, session, id, &mut leaving).await?;
    db.collection::<Document>(HISTORY_COL)
        .insert_one(history_entry(id, &pending, runner, None)?)
        .session(&mut *session)
        .await?;
    // The history is sorted by time.
    let at = locked.at + TimeDelta::microseconds(1);
    let running = InvocationStatus::Running;
    let record = transition(db, session, id, runner, &pending, running, at, None).await?;
    boundary("claim_and_begin.status_history", id.as_str()).await?;
    let identity = next_identity(db, session, id, retries, incoming).await?;
    boundary("claim_and_begin.before_commit", id.as_str()).await?;
    Ok((record, identity, leaving))
}

/// The number and the trace of the attempt that starts in this transaction.
async fn next_identity(
    db: &Database,
    session: &mut ClientSession,
    id: &InvocationId,
    retries: u32,
    incoming: &TraceContextCarrier,
) -> Result<ExecutionAttemptIdentity, TxError> {
    let key = workflow_data_id(id, IDENTITY_KEY);
    let previous = db
        .collection::<Document>(WF_DATA_COL)
        .find_one(doc! { "_id": &key })
        .session(&mut *session)
        .await?
        .map(|document| {
            payload_field(&document, "value")
                .ok()
                .flatten()
                .as_ref()
                .and_then(Payload::as_inline)
                .and_then(|json| serde_json::from_str(json).ok())
                .ok_or_else(|| invalid("invalid persisted execution identity"))
        })
        .transpose()?;
    let identity = next_execution_identity(previous, retries, incoming)?;
    let value = Payload::Inline(
        serde_json::to_string(&identity).map_err(|_| invalid("invalid execution identity"))?,
    );
    let fields = workflow_data_fields(id, IDENTITY_KEY, &value)?;
    upsert(db, session, WF_DATA_COL, &key, fields).await?;
    Ok(identity)
}

#[async_trait]
impl RuntimePublication for MongoPublication {
    fn domain(&self) -> PublicationDomain {
        Arc::clone(&self.domain)
    }

    fn needs_own_queue(&self) -> bool {
        false
    }

    fn supports_delayed_retry(&self) -> bool {
        true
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
        boundary("signal.before_begin", workflow_id.as_str()).await?;
        let db = self.pool.db().await?;
        let (id, name, value) = (workflow_id.clone(), name.to_owned(), value.clone());
        let outcome = transaction::run(&self.pool, async move |session| {
            store_signal(&db, session, &id, &name, &value).await
        })
        .await?;
        boundary("signal.after_commit", workflow_id.as_str()).await?;
        Ok(outcome)
    }

    async fn claim_not_started(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        self.claim(id, runner, Offer::NotStarted).await.map(Some)
    }

    async fn claim_delivered(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        entry: i64,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        self.claim(id, runner, Offer::Entry(entry)).await.map(Some)
    }

    async fn claim_and_begin(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        entry: i64,
        retries: u32,
        incoming: &TraceContextCarrier,
    ) -> RustvelloResult<Option<(InvocationStatusRecord, ExecutionAttemptIdentity)>> {
        boundary("claim_and_begin.before_begin", id.as_str()).await?;
        let db = self.pool.db().await?;
        let (run, owner, trace) = (id.clone(), runner.clone(), incoming.clone());
        let (record, identity, leaving) = transaction::run(&self.pool, async move |session| {
            begin_delivered(&db, session, &run, &owner, entry, retries, &trace).await
        })
        .await?;
        boundary("claim_and_begin.after_commit", id.as_str()).await?;
        leaving.settle(&self.pool, Runs::Queue).await;
        Ok(Some((record, identity)))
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
        let offer = entry.map_or(Offer::NotStarted, Offer::Entry);
        self.claim_with_rate(id, runner, offer, rate)
            .await
            .map(Some)
    }

    async fn begin_execution(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        retries: u32,
        incoming: &TraceContextCarrier,
    ) -> RustvelloResult<ExecutionAttemptIdentity> {
        let db = self.pool.db().await?;
        let (run, owner, trace) = (id.clone(), runner.clone(), incoming.clone());
        let identity = transaction::run(&self.pool, async move |session| {
            new_identity(&db, session, &run, &owner, retries, &trace).await
        })
        .await?;
        boundary("execution.after_commit", id.as_str()).await?;
        Ok(identity)
    }

    async fn submit(&self, submission: SubmissionPublication) -> RustvelloResult<bool> {
        Ok(self.submit_block(vec![submission]).await?[0])
    }

    fn submits_blocks_atomically(&self) -> bool {
        true
    }

    async fn submit_block(
        &self,
        submissions: Vec<SubmissionPublication>,
    ) -> RustvelloResult<Vec<bool>> {
        crate::submission::submit_block(&self.pool, submissions).await
    }

    async fn change(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        change: PublicationChange,
        auto_purge: bool,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        if matches!(change, PublicationChange::Status(InvocationStatus::Pending)) {
            return self.claim(id, runner, Offer::Any).await.map(Some);
        }
        let operation = operation(&change);
        boundary(&format!("{operation}.before_begin"), id.as_str()).await?;
        let status = new_status(&change);
        let ends_attempt = status.is_terminal() || new_route(&change).is_some();
        let place = if ends_attempt {
            concurrency::place_of(&self.pool, id).await?
        } else {
            None
        };
        let job = Change {
            pool: Arc::clone(&self.pool),
            db: self.pool.db().await?,
            id: id.clone(),
            runner: runner.clone(),
            change,
            operation: operation.clone(),
            auto_purge,
        };
        let changed =
            transaction::run(&self.pool, async move |session| job.apply(session).await).await?;
        let Some(Changed {
            record,
            was,
            leaving,
        }) = changed
        else {
            return Ok(None);
        };
        boundary(&format!("{operation}.after_commit"), id.as_str()).await?;
        // A parked run is only queued again after it was given a place.
        let woken = was == InvocationStatus::ConcurrencyControlled && !status.is_terminal();
        if let Some(place) = place.filter(|_| !woken) {
            if let Err(error) = concurrency::release(&self.pool, &place).await {
                // The change is saved; the maintenance pass gives the place back.
                tracing::warn!(invocation = %id, "a concurrency place was not freed: {error}");
            }
        }
        leaving.settle(&self.pool, Runs::Queue).await;
        boundary(&format!("{operation}.wake"), id.as_str()).await?;
        Ok(Some(record))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_delayed_entry_is_never_due_early() {
        let at = DateTime::from_timestamp_millis(1_000).unwrap();
        let due = |micros| due_after(at, Duration::from_micros(micros)).timestamp_millis();
        // The server cut up to a millisecond from its clock.
        assert_eq!(due(0), 1_001);
        assert_eq!(due(1), 1_002);
        assert_eq!(due(5_000), 1_006);
        assert_eq!(
            due_after(at, Duration::MAX).timestamp_millis(),
            i64::MAX,
            "no overflow"
        );
    }

    #[test]
    fn the_server_puts_its_time_into_the_record() {
        let (id, runner) = (InvocationId::new(), RunnerId::from_string("$worker"));
        let old = InvocationStatusRecord::new(InvocationStatus::Registered, None);
        let update = pending_update(&id, &runner, &old, ObjectId::new()).unwrap();
        let set = update.get_document("$set").unwrap();
        let parts = set
            .get_document("record")
            .unwrap()
            .get_array("$concat")
            .unwrap();
        let literal = |part: &Bson| {
            let part = part.as_document().unwrap();
            part.get_str("$literal").unwrap().to_owned()
        };
        // `$dateToString` answers in this form.
        let time = "2026-12-24T10:00:00.120Z";
        let text = format!("{}{time}{}", literal(&parts[0]), literal(&parts[2]));
        let record = deserialize_record(&text).unwrap();
        assert_eq!(record.status, InvocationStatus::Pending);
        assert_eq!(record.runner_id, Some(runner));
        assert_eq!(
            record.timestamp.to_rfc3339(),
            "2026-12-24T10:00:00.120+00:00"
        );
    }

    #[test]
    fn only_a_run_that_may_be_taken_becomes_pending() {
        let (id, runner) = (InvocationId::new(), RunnerId::new());
        let running = InvocationStatusRecord::new(InvocationStatus::Running, Some(runner.clone()));
        let refused = pending_update(&id, &runner, &running, ObjectId::new()).unwrap_err();
        assert!(matches!(
            refused,
            RustvelloError::InvalidStatusTransition { .. }
        ));
    }
}
