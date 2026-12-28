//! Rate limits on MongoDB 3.6; the rules are in [`rustvello_core::rate`].
//!
//! This server has no update that computes with its own clock. So a change of a key
//! reads its document, computes with this worker's clock, and writes only if
//! nobody changed the key since ([`update_key`]). Clocks that differ between
//! workers move a start by that much.
//!
//! - [`LIMITS_COL`]: one document per key. `_id` is the *line*: task id and key.
//!   `line` is `called + waiting` for the indexes, `n` counts the changes.
//! - [`STARTS_COL`]: starts per key and period.
//! - [`RUNS_COL`]: one record per run in a line. The queue is separate, so a called
//!   run is in both.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::{
    AggregateOptions, FindOneAndUpdateOptions, FindOptions, Hint, UpdateOptions,
};
use mongodb::Collection;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::publication::PublicationRoute;
use rustvello_core::rate::{
    oldest_window_us, window_start_us, RateAnswer, RateCall, RateDecision, RateKey, RateLimitPage,
    RateLimitQuery, RateLimitStore, RateLimitView, RateRequest, RateRow, RateState, RateWait,
    RATE_CALL_LOST_AFTER, RATE_MAINTENANCE_BATCH, RATE_WINDOWS,
};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::rate::{RateLimit, RatePolicy};
use rustvello_proto::status::InvocationStatus;

use super::STATUS_COL;
use crate::connection::{is_duplicate_key, mongo_err, MongoPool};

pub(crate) const LIMITS_COL: &str = "rate_limits";
pub(crate) const STARTS_COL: &str = "rate_starts";
pub(crate) const RUNS_COL: &str = "rate_runs";

/// Collections that a purge of everything empties.
pub(super) const PURGED: [&str; 3] = [LIMITS_COL, STARTS_COL, RUNS_COL];

/// Field of a status document: the run is in a line, or was since its last status.
pub(super) const RATED: &str = "rated";

/// Between task id and key. It sorts before every character of a task id, so lines
/// are in the order of `(task id, key)`.
const SEPARATOR: char = '\x1f';

/// Of all that change a key at once, one succeeds each time.
const MAX_ATTEMPTS: u64 = 500;

/// The field that marks a key with a hole in its line, see `settle`.
const HOLE: &str = "hole";

/// How often [`MongoRateLimits::settle`] looks again when others changed the key
/// meanwhile.
const MAX_SEARCHES: usize = 20;

/// How often a repair counts the runs of a key that changes meanwhile.
const MAX_COUNTS: usize = 3;

/// The `_id` of a key.
fn line_of(key: &RateKey) -> String {
    format!("{}{SEPARATOR}{}", key.task_id, key.key)
}

fn key_of(line: &str) -> RustvelloResult<RateKey> {
    let (task, key) = line
        .split_once(SEPARATOR)
        .ok_or_else(|| damaged("a line without a key"))?;
    Ok(RateKey::new(task.parse::<TaskId>().map_err(damaged)?, key))
}

/// The `_id` of the starts of one period; they sort by time.
fn start_id(line: &str, at: i64) -> String {
    format!("{line}{SEPARATOR}{at:020}")
}

fn damaged(error: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("stored rate limit: {error}"),
    }
}

fn now_us() -> i64 {
    Utc::now().timestamp_micros()
}

fn time(us: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(us).unwrap_or(DateTime::<Utc>::MAX_UTC)
}

fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

fn count_of(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

/// A number of a document; 0 when it is missing.
fn int(document: &Document, field: &str) -> i64 {
    match document.get(field) {
        Some(Bson::Int64(value)) => *value,
        Some(Bson::Int32(value)) => i64::from(*value),
        _ => 0,
    }
}

fn text<'a>(document: &'a Document, field: &str) -> RustvelloResult<&'a str> {
    document.get_str(field).map_err(damaged)
}

fn read_policy(key: &Document) -> RustvelloResult<RatePolicy> {
    let limit: RateLimit = text(key, "rate_limit")?.parse().map_err(damaged)?;
    let burst = u32::try_from(int(key, "burst")).ok();
    RatePolicy::new(limit, burst).map_err(damaged)
}

fn has_hole(key: &Document) -> bool {
    key.get_bool(HOLE).unwrap_or(false)
}

fn read_state(key: &Document) -> RateState {
    RateState {
        next_at: int(key, "next_at"),
        called: u32::try_from(int(key, "called")).unwrap_or(0),
        waiting: u64::try_from(int(key, "waiting")).unwrap_or(0),
    }
}

fn state_fields(state: &RateState) -> Document {
    let waiting = i64::try_from(state.waiting).unwrap_or(i64::MAX);
    doc! {
        "next_at": state.next_at,
        "called": i64::from(state.called),
        "waiting": waiting,
        "line": i64::from(state.called).saturating_add(waiting),
    }
}

/// The task, the key and the limit. A label is only given once.
fn known_fields(
    key: &RateKey,
    label: &str,
    policy: RatePolicy,
    stored: Option<&Document>,
) -> Document {
    let old = stored
        .and_then(|key| key.get_str("label").ok())
        .unwrap_or_default();
    doc! {
        "task_id": key.task_id.to_string(),
        "rate_key": &key.key,
        "label": if old.is_empty() { label } else { old },
        "rate_limit": policy.limit().to_string(),
        "burst": i64::from(policy.burst()),
    }
}

/// Runs that left the line, by what they were.
#[derive(Clone, Copy, Default)]
struct Left {
    called: u32,
    waiting: u64,
}

impl Left {
    /// `run` was removed from its line.
    fn of(run: &Document) -> Self {
        let waits = waits(run);
        Self {
            called: u32::from(!waits),
            waiting: u64::from(waits),
        }
    }

    /// A run that was counted as waiting did not join.
    fn unless(joined: bool) -> Self {
        Self {
            called: 0,
            waiting: u64::from(!joined),
        }
    }
}

fn waits(run: &Document) -> bool {
    run.get_bool("waits").unwrap_or(false)
}

/// The record of a run that joins the line of `request`.
fn waiting_run(id: &InvocationId, request: &RateRequest, since: i64) -> Document {
    doc! {
        "_id": id.as_str(),
        "seq": ObjectId::new(),
        "task_id": request.key.task_id.to_string(),
        "rate_line": line_of(&request.key),
        "waits": true,
        "queue_name": &request.route.queue,
        "priority": request.route.priority,
        "rate_since": since,
    }
}

/// This record alone: a run that joins again gets another `seq`.
fn named(run: &Document) -> Document {
    ["_id", "seq", "rate_line", "waits"]
        .into_iter()
        .filter_map(|field| Some((field.to_owned(), run.get(field)?.clone())))
        .collect()
}

/// The call of a run for the time `due`.
fn call(run: &Document, now: i64, due: i64) -> RustvelloResult<RateCall> {
    let delay = u64::try_from(due.saturating_sub(now)).unwrap_or(0);
    Ok(RateCall::new(
        InvocationId::from_string(text(run, "_id")?.to_owned()),
        text(run, "task_id")?.parse().map_err(damaged)?,
        PublicationRoute {
            queue: text(run, "queue_name")?.to_owned(),
            priority: run.get_f64("priority").unwrap_or(0.0),
        },
        Duration::from_micros(delay),
    ))
}

// ---------------------------------------------------------------------------
// Indexes
// ---------------------------------------------------------------------------

/// Runs of a line: called ones, then waiting ones in the order they are called.
fn runs_index() -> Document {
    doc! { "rate_line": 1, "waits": 1, "priority": -1, "seq": 1 }
}

fn runs_order() -> Document {
    doc! { "waits": 1, "priority": -1, "seq": 1 }
}

/// Keys that have a line.
fn open_lines_index() -> Document {
    doc! { "_id": 1, "task_id": 1, "line": 1 }
}

/// Keys without a line, by age.
fn idle_index() -> Document {
    doc! { "line": 1, "next_at": 1 }
}

/// Keys by the length of their line.
fn page_index(of_task: bool) -> Document {
    if of_task {
        doc! { "task_id": 1, "line": -1, "_id": 1 }
    } else {
        doc! { "line": -1, "_id": 1 }
    }
}

fn expired_index() -> Document {
    doc! { "expires_at": 1 }
}

/// Collection, keys, and which documents the index has (`None`: all).
pub(crate) fn indexes() -> Vec<(&'static str, Document, Option<Document>)> {
    let has_a_line = doc! { "line": { "$gt": 0 } };
    vec![
        (RUNS_COL, runs_index(), None),
        (LIMITS_COL, open_lines_index(), Some(has_a_line)),
        (LIMITS_COL, idle_index(), None),
        (LIMITS_COL, page_index(false), None),
        (LIMITS_COL, page_index(true), None),
        (STARTS_COL, expired_index(), None),
    ]
}

// ---------------------------------------------------------------------------
// The store
// ---------------------------------------------------------------------------

/// Its first three methods are used by every app: there is no publication here.
pub(super) struct MongoRateLimits {
    pub(super) pool: Arc<MongoPool>,
}

/// What an update of a key saw and stored.
struct Updated<T> {
    answer: T,
    state: RateState,
    policy: RatePolicy,
    now: i64,
    n: i64,
    /// Somebody gave back a place that was not the last: see `settle`.
    hole: bool,
}

impl MongoRateLimits {
    async fn collection(&self, name: &str) -> RustvelloResult<Collection<Document>> {
        Ok(self.pool.db().await?.collection(name))
    }

    /// The index by its keys, if it exists for sure.
    fn hint(&self, index: Document) -> Option<Hint> {
        self.pool.indexed().then_some(Hint::Keys(index))
    }

    async fn aggregate(
        &self,
        name: &str,
        index: Document,
        pipeline: Vec<Document>,
    ) -> RustvelloResult<Vec<Document>> {
        let options = AggregateOptions::builder().hint(self.hint(index)).build();
        self.collection(name)
            .await?
            .aggregate(pipeline, options)
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)
    }

    async fn find(
        &self,
        name: &str,
        filter: Document,
        options: impl Into<Option<FindOptions>>,
    ) -> RustvelloResult<Vec<Document>> {
        self.collection(name)
            .await?
            .find(filter, options)
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)
    }

    /// Called runs of a line, then waiting ones, each in their order.
    async fn front(&self, filter: Document) -> RustvelloResult<Vec<Document>> {
        let options = FindOptions::builder()
            .sort(runs_order())
            .limit(count_of(RATE_MAINTENANCE_BATCH))
            .hint(self.hint(runs_index()))
            .build();
        self.find(RUNS_COL, filter, options).await
    }

    /// Compare and set: `change` gets the stored state and a time, and runs again if
    /// somebody was faster. Without a `request`, a missing key stays missing and the
    /// answer is `None`.
    async fn update_key<T: Send>(
        &self,
        line: &str,
        request: Option<&RateRequest>,
        change: impl Fn(&mut RateState, RatePolicy, i64) -> T + Send,
    ) -> RustvelloResult<Option<Updated<T>>> {
        let limits = self.collection(LIMITS_COL).await?;
        for attempt in 0..MAX_ATTEMPTS {
            let stored = limits
                .find_one(doc! { "_id": line }, None)
                .await
                .map_err(mongo_err)?;
            let policy = match (request, &stored) {
                (Some(request), _) => request.policy,
                (None, Some(stored)) => read_policy(stored)?,
                (None, None) => return Ok(None),
            };
            let mut state = stored.as_ref().map(read_state).unwrap_or_default();
            let now = now_us();
            let answer = change(&mut state, policy, now);
            let n = stored.as_ref().map_or(0, |key| int(key, "n")) + 1;
            let hole = stored.as_ref().is_some_and(has_hole);
            let mut fields = request.map_or_else(Document::new, |request| {
                known_fields(&request.key, &request.label, policy, stored.as_ref())
            });
            fields.extend(state_fields(&state));
            if write_key(&limits, line, n, fields).await? {
                return Ok(Some(Updated {
                    answer,
                    state,
                    policy,
                    now,
                    n,
                    hole,
                }));
            }
            // Partly by chance, so that two workers do not meet again.
            let chance = u64::from(ObjectId::new().bytes()[11]) % 8;
            tokio::time::sleep(Duration::from_millis(attempt.min(8) + chance)).await;
        }
        Err(RustvelloError::state_backend(
            "MongoDB: too many workers changed one rate limit at the same time",
        ))
    }

    async fn update_known_key<T: Send>(
        &self,
        request: &RateRequest,
        change: impl Fn(&mut RateState, RatePolicy, i64) -> T + Send,
    ) -> RustvelloResult<Updated<T>> {
        self.update_key(&line_of(&request.key), Some(request), change)
            .await?
            .ok_or_else(|| damaged("the key was not stored"))
    }

    /// Lower the counters by the runs that left, then call the next ones. Everyone
    /// who puts a run in the line does this afterwards, so the last one calls it.
    async fn settle(&self, line: &str, mut left: Left) -> RustvelloResult<Vec<RateCall>> {
        let mut calls = Vec::new();
        let mut hole = None;
        for _ in 0..MAX_SEARCHES {
            // Called ones are counted first, and taken off the waiting ones last.
            let reserve = move |state: &mut RateState, policy, now| {
                state.called = state.called.saturating_sub(left.called);
                state.waiting = state.waiting.saturating_sub(left.waiting);
                state.next_at = state.cut(policy, now);
                let due = state.next_calls(policy, now);
                state.called += due.len() as u32;
                due
            };
            let Some(reserved) = self.update_key(line, None, reserve).await? else {
                break;
            };
            if reserved.answer.is_empty() {
                break;
            }
            let mut moved = 0;
            for due in &reserved.answer {
                let Some(run) = self.call_first(line, *due).await? else {
                    break;
                };
                calls.push(call(&run, reserved.now, *due)?);
                moved += 1;
            }
            let missing = reserved.answer.len() - moved;
            let count = move |state: &mut RateState, _, _| {
                state.called = state.called.saturating_sub(missing as u32);
                state.waiting = state.waiting.saturating_sub(moved as u64);
            };
            let after = self.update_key(line, None, count).await?;
            // Another worker reserved a later place at the same time, so the start of the
            // place that was given back would pass unused. This one, and whoever finishes
            // later and sees the mark, moves the called runs forward.
            if let Some(after) = &after {
                let filled = reserved.state.called.saturating_sub(missing as u32);
                let gave_back_between = missing > 0 && after.state.called > filled;
                if gave_back_between {
                    self.collection(LIMITS_COL)
                        .await?
                        .update_one(doc! { "_id": line }, doc! { "$set": { HOLE: true } }, None)
                        .await
                        .map_err(mongo_err)?;
                }
                if gave_back_between || after.hole {
                    hole = Some(reserved.policy);
                }
            }
            // Runs that were counted have no record yet. Whoever writes it calls the
            // run afterwards, but may have found no room while we held it: look
            // again if anybody was there.
            if missing == 0 || after.is_none_or(|after| after.n == reserved.n + 1) {
                break;
            }
            left = Left::default();
        }
        if let Some(policy) = hole {
            calls.extend(self.bring_forward(line, policy).await?);
        }
        Ok(calls)
    }

    async fn call_first(&self, line: &str, due: i64) -> RustvelloResult<Option<Document>> {
        let options = FindOneAndUpdateOptions::builder()
            .sort(runs_order())
            .build();
        self.collection(RUNS_COL)
            .await?
            .find_one_and_update(
                doc! { "rate_line": line, "waits": true },
                doc! { "$set": { "waits": false, "not_before": due } },
                options,
            )
            .await
            .map_err(mongo_err)
    }

    async fn run(&self, id: &InvocationId) -> RustvelloResult<Option<Document>> {
        self.collection(RUNS_COL)
            .await?
            .find_one(doc! { "_id": id.as_str() }, None)
            .await
            .map_err(mongo_err)
    }

    /// Remove a run from its line and call the next ones.
    async fn remove(&self, filter: Document) -> RustvelloResult<Vec<RateCall>> {
        let removed = self
            .collection(RUNS_COL)
            .await?
            .find_one_and_delete(filter, None)
            .await
            .map_err(mongo_err)?;
        match removed {
            Some(run) => self.settle(text(&run, "rate_line")?, Left::of(&run)).await,
            None => Ok(Vec::new()),
        }
    }

    /// False: the run is in a line already.
    async fn insert(&self, run: Document) -> RustvelloResult<bool> {
        match self.collection(RUNS_COL).await?.insert_one(run, None).await {
            Ok(_) => Ok(true),
            Err(error) if is_duplicate_key(&error) => Ok(false),
            Err(error) => Err(mongo_err(error)),
        }
    }

    /// A called run waits in the line of `request` from now on. False: it is not
    /// called any more.
    async fn change_line(
        &self,
        run: &Document,
        request: &RateRequest,
        now: i64,
    ) -> RustvelloResult<bool> {
        let update = doc! {
            "$set": {
                "task_id": request.key.task_id.to_string(),
                "rate_line": line_of(&request.key),
                "waits": true,
                "rate_since": now,
            },
            "$unset": { "not_before": "" },
        };
        let result = self
            .collection(RUNS_COL)
            .await?
            .update_one(named(run), update, None)
            .await
            .map_err(mongo_err)?;
        Ok(result.matched_count > 0)
    }

    /// Note that the run is in a line, before it joins.
    async fn mark(&self, id: &InvocationId) -> RustvelloResult<()> {
        self.collection(STATUS_COL)
            .await?
            .update_one(
                doc! { "_id": id.as_str() },
                doc! { "$set": { RATED: true } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    /// Count a start in its period, for the monitor only: the limit does not need it.
    async fn count_start(&self, line: &str, policy: RatePolicy, now: i64) -> RustvelloResult<()> {
        let at = window_start_us(policy, now);
        let expires_at = at + (RATE_WINDOWS as i64 + 1) * policy.window_us();
        let starts = self.collection(STARTS_COL).await?;
        let options = UpdateOptions::builder().upsert(true).build();
        loop {
            let counted = starts
                .update_one(
                    doc! { "_id": start_id(line, at) },
                    doc! {
                        "$inc": { "starts": 1_i64 },
                        "$setOnInsert": { "window_at": at, "expires_at": expires_at },
                    },
                    options.clone(),
                )
                .await;
            match counted {
                Ok(_) => return Ok(()),
                // Another first start of this period: now the document is there.
                Err(error) if is_duplicate_key(&error) => {}
                Err(error) => return Err(mongo_err(error)),
            }
        }
    }

    /// The limit refused a called run: it gets a new time.
    async fn delay(
        &self,
        run: &Document,
        state: &RateState,
        policy: RatePolicy,
        now: i64,
    ) -> RustvelloResult<Vec<RateCall>> {
        let due = state.due(policy, now, 0);
        let mut calls = Vec::new();
        if self.set_time(run, due).await? {
            calls.push(call(run, now, due)?);
        }
        if state.waiting > 0 && state.called < policy.burst() {
            let line = text(run, "rate_line")?;
            calls.extend(self.settle(line, Left::default()).await?);
        }
        Ok(calls)
    }

    /// Change the not-before time of a called run. False: it is not called any more,
    /// or for another time.
    async fn set_time(&self, run: &Document, due: i64) -> RustvelloResult<bool> {
        let mut unchanged = named(run);
        unchanged.insert("not_before", int(run, "not_before"));
        let result = self
            .collection(RUNS_COL)
            .await?
            .update_one(unchanged, doc! { "$set": { "not_before": due } }, None)
            .await
            .map_err(mongo_err)?;
        Ok(result.matched_count > 0)
    }

    /// Remove called and waiting runs that ended, or started, without leaving.
    async fn drop_ended(&self, line: &str) -> RustvelloResult<()> {
        let not_started = [
            InvocationStatus::Registered,
            InvocationStatus::Rerouted,
            InvocationStatus::Retry,
        ]
        .map(|status| status.to_string());
        let pipeline = vec![
            doc! { "$match": { "rate_line": line } },
            doc! { "$sort": runs_order() },
            doc! { "$limit": count_of(RATE_MAINTENANCE_BATCH) },
            doc! { "$lookup": {
                "from": STATUS_COL,
                "localField": "_id",
                "foreignField": "_id",
                "as": "run",
            } },
            doc! { "$match": { "run.status_name": { "$nin": not_started.to_vec() } } },
        ];
        let ended = self.aggregate(RUNS_COL, runs_index(), pipeline).await?;
        let runs = self.collection(RUNS_COL).await?;
        for run in &ended {
            runs.delete_one(named(run), None).await.map_err(mongo_err)?;
        }
        Ok(())
    }

    /// Set the counters to what the records say, and store the limit. Only if the
    /// key did not change since it was counted; a busy key is left for the next
    /// time.
    async fn recount(&self, key: &RateKey, policy: Option<RatePolicy>) -> RustvelloResult<()> {
        let line = line_of(key);
        let limits = self.collection(LIMITS_COL).await?;
        for _ in 0..MAX_COUNTS {
            let stored = limits
                .find_one(doc! { "_id": &line }, None)
                .await
                .map_err(mongo_err)?;
            let pipeline = vec![
                doc! { "$match": { "rate_line": &line } },
                doc! { "$group": { "_id": "$waits", "runs": { "$sum": 1_i64 } } },
            ];
            let counts = self.aggregate(RUNS_COL, runs_index(), pipeline).await?;
            let count = |waits: bool| {
                counts
                    .iter()
                    .find(|count| count.get_bool("_id").ok() == Some(waits))
                    .map_or(0, |count| int(count, "runs"))
            };
            let mut state = stored.as_ref().map(read_state).unwrap_or_default();
            state.called = u32::try_from(count(false)).unwrap_or(u32::MAX);
            state.waiting = u64::try_from(count(true)).unwrap_or(0);
            if stored.is_none() && (policy.is_none() || state.line() == 0) {
                return Ok(());
            }
            let mut fields = Document::new();
            if let Some(policy) = policy {
                state.next_at = state.cut(policy, now_us());
                fields = known_fields(key, "", policy, stored.as_ref());
            }
            fields.extend(state_fields(&state));
            let n = stored.as_ref().map_or(0, |key| int(key, "n")) + 1;
            if write_key(&limits, &line, n, fields).await? {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Give an earlier time to called runs that are due later than their place in
    /// the line, after the limit was raised or a clock went back, and call those
    /// again whose queue entry seems to be lost.
    async fn bring_forward(
        &self,
        line: &str,
        policy: RatePolicy,
    ) -> RustvelloResult<Vec<RateCall>> {
        let mut called = self
            .front(doc! { "rate_line": line, "waits": false })
            .await?;
        let stored = self
            .collection(LIMITS_COL)
            .await?
            .find_one(doc! { "_id": line }, None)
            .await
            .map_err(mongo_err)?;
        let state = stored.as_ref().map(read_state).unwrap_or_default();
        let now = now_us();
        called.sort_by_key(|run| int(run, "not_before"));
        let mut calls = Vec::new();
        for (ahead, run) in (0_u64..).zip(&called) {
            let due = state.due(policy, now, ahead);
            let old = int(run, "not_before");
            let lost = old.saturating_add(micros(RATE_CALL_LOST_AFTER)) <= now;
            if (old > due || lost) && self.set_time(run, due).await? {
                calls.push(call(run, now, due)?);
            }
        }
        // Everybody who has a place has a run: nobody comes back with a later time.
        if let Some(key) = stored.filter(has_hole) {
            if called.len() == state.called as usize {
                self.collection(LIMITS_COL)
                    .await?
                    .update_one(
                        doc! { "_id": line, "n": int(&key, "n") },
                        doc! { "$unset": { HOLE: "" } },
                        None,
                    )
                    .await
                    .map_err(mongo_err)?;
            }
        }
        Ok(calls)
    }

    /// Give back the runs of a task without a limit, due now.
    async fn release(&self, line: &str) -> RustvelloResult<Vec<RateCall>> {
        let freed = self.front(doc! { "rate_line": line }).await?;
        if freed.is_empty() {
            return Ok(Vec::new());
        }
        let field = |field: &str| -> Vec<Bson> {
            let values = freed.iter().filter_map(|run| run.get(field));
            values.cloned().collect()
        };
        let calls = freed
            .iter()
            .map(|run| call(run, 0, 0))
            .collect::<RustvelloResult<_>>()?;
        self.collection(RUNS_COL)
            .await?
            .delete_many(
                doc! { "_id": { "$in": field("_id") }, "seq": { "$in": field("seq") } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        self.collection(STATUS_COL)
            .await?
            .update_many(
                doc! { "_id": { "$in": field("_id") } },
                doc! { "$unset": { RATED: "" } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(calls)
    }

    /// Delete at most `limit` documents that match `filter`.
    async fn forget(
        &self,
        name: &str,
        index: Document,
        filter: Document,
        limit: usize,
    ) -> RustvelloResult<usize> {
        let options = FindOptions::builder()
            .projection(doc! { "_id": 1 })
            .limit(count_of(limit))
            .hint(self.hint(index))
            .build();
        let found = self.find(name, filter.clone(), options).await?;
        if found.is_empty() {
            return Ok(0);
        }
        let ids: Vec<Bson> = found
            .iter()
            .filter_map(|document| document.get("_id").cloned())
            .collect();
        // Asked again: a key may be in use since.
        let mut these = filter;
        these.insert("_id", doc! { "$in": ids });
        let deleted = self
            .collection(name)
            .await?
            .delete_many(these, None)
            .await
            .map_err(mongo_err)?;
        Ok(usize::try_from(deleted.deleted_count).unwrap_or(usize::MAX))
    }

    /// The views of keys, in their order.
    async fn views(
        &self,
        keys: &[Document],
        with_starts: bool,
    ) -> RustvelloResult<Vec<RateLimitView>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let now = now_us();
        let mut read = Vec::with_capacity(keys.len());
        let mut periods = Vec::with_capacity(keys.len());
        for key in keys {
            let (line, policy) = (text(key, "_id")?, read_policy(key)?);
            let oldest = if with_starts {
                oldest_window_us(policy, now)
            } else {
                window_start_us(policy, now)
            };
            periods.push(doc! { "_id": {
                "$gte": start_id(line, oldest),
                "$lte": start_id(line, i64::MAX),
            } });
            read.push((line, policy));
        }
        let counted = self.find(STARTS_COL, doc! { "$or": periods }, None).await?;
        let mut starts: HashMap<&str, Vec<(i64, u64)>> = HashMap::new();
        for count in &counted {
            let (line, _) = text(count, "_id")?
                .rsplit_once(SEPARATOR)
                .ok_or_else(|| damaged("starts without a period"))?;
            let number = u64::try_from(int(count, "starts")).unwrap_or(0);
            starts
                .entry(line)
                .or_default()
                .push((int(count, "window_at"), number));
        }
        keys.iter()
            .zip(read)
            .map(|(key, (line, policy))| {
                let row = RateRow {
                    key: key_of(line)?,
                    label: key.get_str("label").unwrap_or_default().to_owned(),
                    policy,
                    state: read_state(key),
                    counted: starts.remove(line).unwrap_or_default(),
                };
                Ok(RateLimitView::new(row, now, with_starts))
            })
            .collect()
    }
}

/// Write the `n`th change of a key. False: somebody else wrote it first.
async fn write_key(
    limits: &Collection<Document>,
    line: &str,
    n: i64,
    mut fields: Document,
) -> RustvelloResult<bool> {
    fields.insert("n", n);
    if n == 1 {
        fields.insert("_id", line);
        return match limits.insert_one(fields, None).await {
            Ok(_) => Ok(true),
            Err(error) if is_duplicate_key(&error) => Ok(false),
            Err(error) => Err(mongo_err(error)),
        };
    }
    let unchanged = doc! { "_id": line, "n": n - 1 };
    let result = limits
        .update_one(unchanged, doc! { "$set": fields }, None)
        .await
        .map_err(mongo_err)?;
    Ok(result.matched_count > 0)
}

#[async_trait]
impl RateLimitStore for MongoRateLimits {
    async fn join_line(
        &self,
        invocation_id: &InvocationId,
        request: &RateRequest,
    ) -> RustvelloResult<Vec<RateCall>> {
        self.mark(invocation_id).await?;
        let raised = self
            .update_known_key(request, |state, policy, now| {
                state.next_at = state.cut(policy, now);
                state.waiting += 1;
            })
            .await?;
        let run = waiting_run(invocation_id, request, raised.now);
        let joined = self.insert(run).await?;
        self.settle(&line_of(&request.key), Left::unless(joined))
            .await
    }

    async fn take_start(
        &self,
        invocation_id: &InvocationId,
        request: &RateRequest,
    ) -> RustvelloResult<RateAnswer> {
        let line = line_of(&request.key);
        let own = self.run(invocation_id).await?;
        if own.as_ref().is_some_and(waits) {
            return Ok(RateAnswer::Wait { calls: Vec::new() });
        }
        let called = own
            .as_ref()
            .filter(|run| run.get_str("rate_line").ok() == Some(line.as_str()));
        let was_called = called.is_some();
        // A run that is refused and was not called joins: it is counted as waiting
        // before its record says so.
        let decided = self
            .update_known_key(request, move |state, policy, now| {
                match state.decide(policy, now, was_called) {
                    RateDecision::Start { next_at } => {
                        state.next_at = next_at;
                        true
                    }
                    RateDecision::Wait { next_at, .. } => {
                        state.next_at = next_at;
                        state.waiting += u64::from(!was_called);
                        false
                    }
                }
            })
            .await?;
        let (policy, now) = (decided.policy, decided.now);

        if decided.answer {
            // The start is spent and the queue has forgotten the run: from here on
            // nothing may keep it from starting. A repair puts the line right.
            if let Err(error) = self.count_start(&line, policy, now).await {
                tracing::warn!("a start under a rate limit was not counted: {error}");
            }
            let calls = match &own {
                Some(run) => self.remove(named(run)).await.unwrap_or_else(|error| {
                    tracing::warn!("the next runs of a rate limit were not called: {error}");
                    Vec::new()
                }),
                None => Vec::new(),
            };
            let waited = called.map(|run| now - int(run, "rate_since"));
            return Ok(RateAnswer::Start {
                waited: waited.map(|us| Duration::from_micros(u64::try_from(us).unwrap_or(0))),
                calls,
            });
        }

        if let Some(run) = called {
            let calls = self.delay(run, &decided.state, policy, now).await?;
            return Ok(RateAnswer::Wait { calls });
        }
        self.mark(invocation_id).await?;
        let mut calls = Vec::new();
        let joined = match &own {
            // Called in another line, because its key arguments changed.
            Some(run) => {
                let changed = self.change_line(run, request, now).await?;
                if changed {
                    let old = text(run, "rate_line")?;
                    calls = self.settle(old, Left::of(run)).await?;
                }
                changed
            }
            None => {
                self.insert(waiting_run(invocation_id, request, now))
                    .await?
            }
        };
        calls.extend(self.settle(&line, Left::unless(joined)).await?);
        Ok(RateAnswer::Wait { calls })
    }

    async fn leave_line(&self, invocation_id: &InvocationId) -> RustvelloResult<Vec<RateCall>> {
        self.remove(doc! { "_id": invocation_id.as_str() }).await
    }

    /// Two statements: this server cannot search two collections in one.
    async fn lines(&self, after: Option<&RateKey>, limit: usize) -> RustvelloResult<Vec<RateKey>> {
        if limit == 0 {
            return Ok(Vec::new()); // The server refuses a limit of 0.
        }
        let after = after.map(line_of).unwrap_or_default();
        let counted = vec![
            doc! { "$match": { "line": { "$gt": 0 }, "_id": { "$gt": &after } } },
            doc! { "$sort": { "_id": 1 } },
            doc! { "$limit": count_of(limit) },
            doc! { "$project": { "_id": 1 } },
        ];
        // The counters of a key can be 0 when it was repaired while a run joined.
        let with_runs = vec![
            doc! { "$match": { "rate_line": { "$gt": &after } } },
            doc! { "$sort": { "rate_line": 1 } },
            doc! { "$group": { "_id": "$rate_line" } },
            doc! { "$sort": { "_id": 1 } },
            doc! { "$limit": count_of(limit) },
        ];
        let counted = self
            .aggregate(LIMITS_COL, open_lines_index(), counted)
            .await?;
        let with_runs = self.aggregate(RUNS_COL, runs_index(), with_runs).await?;
        let lines = counted
            .iter()
            .chain(&with_runs)
            .map(|line| text(line, "_id"))
            .collect::<RustvelloResult<BTreeSet<&str>>>()?;
        lines.into_iter().take(limit).map(key_of).collect()
    }

    async fn repair_line(
        &self,
        key: &RateKey,
        policy: Option<RatePolicy>,
    ) -> RustvelloResult<Vec<RateCall>> {
        let line = line_of(key);
        let Some(policy) = policy else {
            let calls = self.release(&line).await?;
            self.recount(key, None).await?;
            return Ok(calls);
        };
        self.drop_ended(&line).await?;
        self.recount(key, Some(policy)).await?;
        let mut calls = self.bring_forward(&line, policy).await?;
        calls.extend(self.settle(&line, Left::default()).await?);
        Ok(calls)
    }

    async fn forget_idle(&self, idle: Duration, limit: usize) -> RustvelloResult<usize> {
        if limit == 0 {
            return Ok(0); // For the server, 0 is no limit.
        }
        let now = now_us();
        let idle = doc! { "line": 0, "next_at": { "$lte": now.saturating_sub(micros(idle)) } };
        let keys = self.forget(LIMITS_COL, idle_index(), idle, limit).await?;
        let expired = doc! { "expires_at": { "$lte": now } };
        let starts = self
            .forget(STARTS_COL, expired_index(), expired, limit)
            .await?;
        Ok(keys + starts)
    }

    async fn list_rate_limits(&self, query: &RateLimitQuery) -> RustvelloResult<RateLimitPage> {
        let size = query.page_size();
        let task = query.task_id.as_ref().map(ToString::to_string);
        let index = page_index(task.is_some());
        let of_task = task.map_or_else(Document::new, |task| doc! { "task_id": task });
        let pipeline = vec![
            doc! { "$match": of_task },
            doc! { "$sort": { "line": -1, "_id": 1 } },
            doc! { "$skip": count_of(query.offset) },
            doc! { "$limit": count_of(size + 1) },
        ];
        let keys = self.aggregate(LIMITS_COL, index, pipeline).await?;
        Ok(RateLimitPage::new(self.views(&keys, false).await?, size))
    }

    async fn get_rate_limit(&self, key: &RateKey) -> RustvelloResult<Option<RateLimitView>> {
        let keys = self
            .find(LIMITS_COL, doc! { "_id": line_of(key) }, None)
            .await?;
        Ok(self.views(&keys, true).await?.pop())
    }

    async fn rate_waits(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<RateWait>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
        let pipeline = vec![
            doc! { "$match": { "_id": { "$in": ids } } },
            doc! { "$lookup": {
                "from": LIMITS_COL,
                "localField": "rate_line",
                "foreignField": "_id",
                "as": "key",
            } },
            doc! { "$unwind": "$key" },
        ];
        self.aggregate(RUNS_COL, doc! { "_id": 1 }, pipeline)
            .await?
            .iter()
            .map(|run| {
                let key = run.get_document("key").map_err(damaged)?;
                let since = time(int(run, "rate_since"));
                let due = (!waits(run)).then(|| time(int(run, "not_before")).max(since));
                Ok(RateWait::new(
                    InvocationId::from_string(text(run, "_id")?.to_owned()),
                    key_of(text(run, "rate_line")?)?,
                    read_policy(key)?,
                    since,
                    due,
                )
                .with_label(key.get_str("label").unwrap_or_default()))
            })
            .collect()
    }

    async fn waiting_by_task(&self, limit: usize) -> RustvelloResult<Vec<(TaskId, u64)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let pipeline = vec![
            doc! { "$match": { "line": { "$gt": 0 } } },
            doc! { "$group": { "_id": "$task_id", "line": { "$sum": "$line" } } },
            doc! { "$sort": { "line": -1, "_id": 1 } },
            doc! { "$limit": count_of(limit) },
        ];
        self.aggregate(LIMITS_COL, open_lines_index(), pipeline)
            .await?
            .iter()
            .map(|task| {
                let line = u64::try_from(int(task, "line")).unwrap_or(0);
                Ok((text(task, "_id")?.parse().map_err(damaged)?, line))
            })
            .collect()
    }

    async fn age_for_testing(&self, key: &RateKey, by: Duration) -> RustvelloResult<()> {
        let (line, earlier) = (line_of(key), micros(by).saturating_neg());
        let runs = self.collection(RUNS_COL).await?;
        for (waits, times) in [
            (true, doc! { "rate_since": earlier }),
            (false, doc! { "rate_since": earlier, "not_before": earlier }),
        ] {
            runs.update_many(
                doc! { "rate_line": &line, "waits": waits },
                doc! { "$inc": times },
                None,
            )
            .await
            .map_err(mongo_err)?;
        }
        self.collection(LIMITS_COL)
            .await?
            .update_one(
                doc! { "_id": &line },
                doc! { "$inc": { "next_at": earlier } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(())
    }
}
