//! Rate limits on MongoDB; the rules are in [`rustvello_core::rate`], see
//! "Without row locks" there.
//!
//! Nothing here runs in a transaction. A start is spent, and a counter changed,
//! with one update of the key's document on the server's clock.
//!
//! - [`LIMITS_COL`]: one document per key. `_id` is the *line*: task id and key.
//!   `called` and `waiting` count its runs, `line` is their sum for the indexes,
//!   and `n` counts the changes.
//! - [`STARTS_COL`]: starts per key and period.
//! - The runs in a line are entries with the field [`LINE`], in one of two
//!   collections, see [`Runs`]. A waiting one has the queue [`RATE_QUEUE`] and no
//!   not-before time, so no count of due entries includes it.
//!
//! The status document of a run that joins a line gets the mark [`RATED`] first,
//! and loses it when its status changes. So a run without a limit costs no
//! statement: only the end of a marked one looks at the entries it removes.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::future::{join_all, try_join_all};
use futures_util::TryStreamExt;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::{
    AggregateOptions, FindOneAndDeleteOptions, FindOneAndUpdateOptions, FindOneOptions,
    FindOptions, Hint, ReturnDocument,
};
use mongodb::Collection;

use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use rustvello_core::publication::PublicationRoute;
use rustvello_core::rate::{
    oldest_window_us, window_start_us, RateAnswer, RateCall, RateKey, RateLimitPage,
    RateLimitQuery, RateLimitStore, RateLimitView, RateRequest, RateRow, RateState, RateWait,
    RATE_CALL_LOST_AFTER, RATE_MAINTENANCE_BATCH, RATE_QUEUE, RATE_WINDOWS,
};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::rate::{RateLimit, RatePolicy};
use rustvello_proto::status::InvocationStatus;

use super::{status_names, STATUS_COL};
use crate::broker::{delivery_lease_ms, due_at_once, DELIVERY_FIELD, QUEUE_COL};
use crate::connection::{is_duplicate_key, mongo_err, MongoPool};
use crate::failpoints::boundary;
use crate::publication::next_count;
use crate::transaction;

pub(crate) const LIMITS_COL: &str = "rate_limits";
pub(crate) const STARTS_COL: &str = "rate_starts";
pub(crate) const RUNS_COL: &str = "rate_runs";

/// Field of a run in a line: the `_id` of its key.
pub(crate) const LINE: &str = "rate_line";

/// Field of a status document: the run may be in a line.
pub(crate) const RATED: &str = "rated";

/// Between task id and key. It sorts before every character of a task id, so lines
/// are in the order of `(task id, key)`.
const SEPARATOR: char = '\x1f';

/// Two first runs of a key may both try to create its document; the server then
/// refuses one of them.
const MAX_CREATE_RACES: usize = 5;

/// Statements sent at the same time.
const AT_ONCE: usize = 16;

/// A transaction about another run hides its entry: after this time that run is
/// passed over, so that a dead worker does not stop the line.
const PASS_AFTER: Duration = Duration::from_millis(200);

/// Runs passed over in one search for the next one.
const MAX_PASSED: usize = 3;

/// How often [`settle`] looks again when others changed the key meanwhile.
const MAX_SEARCHES: usize = 20;

/// How often a repair counts the runs of a key that changes meanwhile.
const MAX_COUNTS: usize = 3;

/// Where the runs of a line are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Runs {
    /// With the publication: they are the queue entries themselves.
    Queue,
    /// Without it (no transactions, or a queue in another system): records of this
    /// store, one per run. A called one is in the queue too.
    Own,
}

const BOTH: [Runs; 2] = [Runs::Queue, Runs::Own];

impl Runs {
    fn collection(self) -> &'static str {
        match self {
            Self::Queue => QUEUE_COL,
            Self::Own => RUNS_COL,
        }
    }

    /// The field that tells the age of an entry.
    fn order(self) -> &'static str {
        match self {
            Self::Queue => "_id",
            Self::Own => "seq",
        }
    }

    /// The fields that name one entry. A run that joins again gets another one.
    fn name(self) -> &'static [&'static str] {
        match self {
            Self::Queue => &["_id"],
            Self::Own => &["_id", "seq"],
        }
    }

    /// The order in which waiting runs are called.
    fn sort(self) -> Document {
        let order = self.order();
        doc! { "priority": -1, order: 1 }
    }

    /// The index of the lines. The queue name comes last, so that counting reads
    /// no entry.
    pub(crate) fn index(self) -> Document {
        let order = self.order();
        doc! { LINE: 1, "priority": -1, order: 1, "queue_name": 1 }
    }

    /// The entries of one run.
    fn of(self, id: &InvocationId) -> Document {
        match self {
            Self::Queue => doc! { "invocation_id": id.as_str() },
            Self::Own => doc! { "_id": id.as_str() },
        }
    }

    /// The not-before time of a called run. In the queue, one that is due now gets
    /// the oldest time, so that a worker whose clock is behind sees it too.
    fn not_before(self, now: i64, due: i64) -> mongodb::bson::DateTime {
        if self == Self::Queue && due <= now {
            due_at_once()
        } else {
            mongodb::bson::DateTime::from_millis(millis(due))
        }
    }
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

/// The `_id` of a key.
pub(crate) fn line_of(key: &RateKey) -> String {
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

/// The starts of a line from the period `at` on.
fn starts_from(line: &str, at: i64) -> Document {
    doc! { "_id": { "$gte": start_id(line, at), "$lte": start_id(line, i64::MAX) } }
}

fn damaged(error: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("stored rate limit: {error}"),
    }
}

pub(crate) fn time(us: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(us).unwrap_or(DateTime::<Utc>::MAX_UTC)
}

fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

/// Rounded up: nothing is due early.
fn millis(us: i64) -> i64 {
    us.saturating_add(999).div_euclid(1000)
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

fn is_waiting(entry: &Document) -> bool {
    entry.get_str("queue_name").ok() == Some(RATE_QUEUE)
}

/// Whether the run of this status document may be in a line.
pub(crate) fn is_rated(status: &Document) -> bool {
    status.get_bool(RATED).unwrap_or(false)
}

/// What a key's document says after an update of it, or when it was read.
pub(crate) struct Key {
    pub(crate) state: RateState,
    pub(crate) policy: RatePolicy,
    /// The server's clock.
    pub(crate) now: i64,
    /// After [`decide`]: the start is spent.
    pub(crate) started: bool,
    /// After [`reserve_update`]: how many runs are to be called.
    reserved: u32,
    /// See [`note_hole`].
    hole: bool,
    n: i64,
}

impl Key {
    fn read(document: &Document) -> RustvelloResult<Self> {
        let limit: RateLimit = text(document, "rate_limit")?.parse().map_err(damaged)?;
        let burst = u32::try_from(int(document, "burst")).ok();
        let count = |field| u32::try_from(int(document, field)).unwrap_or(0);
        Ok(Self {
            state: RateState {
                next_at: int(document, "next_at"),
                called: count("called"),
                waiting: u64::try_from(int(document, "waiting")).unwrap_or(0),
            },
            policy: RatePolicy::new(limit, burst).map_err(damaged)?,
            now: int(document, "now"),
            started: document.get_bool("started").unwrap_or(false),
            reserved: count("reserved"),
            hole: document.get_bool(HOLE).unwrap_or(false),
            n: int(document, "n"),
        })
    }

    /// How long a run that joined at `since` stood in the line.
    pub(crate) fn waited(&self, since: i64) -> Duration {
        Duration::from_micros(u64::try_from(self.now - since).unwrap_or(0))
    }
}

// ---------------------------------------------------------------------------
// Updates of a key, each one atomic step
// ---------------------------------------------------------------------------

fn now_us() -> Document {
    doc! { "$multiply": [{ "$toLong": "$$NOW" }, 1000_i64] }
}

fn counter(field: &str) -> Document {
    doc! { "$ifNull": [format!("${field}"), 0_i64] }
}

fn plus(field: &str, by: i64) -> Document {
    doc! { "$add": [counter(field), by] }
}

fn minus(field: &str, by: i64) -> Document {
    doc! { "$max": [0_i64, { "$subtract": [counter(field), by] }] }
}

/// The task, the key and the limit, with the time. A label is only given once.
fn known(key: &RateKey, label: &str, policy: RatePolicy) -> Document {
    doc! {
        "task_id": { "$literal": key.task_id.to_string() },
        "rate_key": { "$literal": &key.key },
        "label": { "$cond": [{ "$gt": ["$label", ""] }, "$label", { "$literal": label }] },
        "rate_limit": policy.limit().to_string(),
        "burst": i64::from(policy.burst()),
        "gap_us": policy.gap_us(),
        "window_us": policy.window_us(),
        "now": now_us(),
    }
}

/// [`RateState::cut`], after a stage that set `now`.
fn cut() -> Document {
    let latest = doc! { "$add": ["$now", { "$multiply": ["$burst", "$gap_us"] }] };
    doc! { "$min": [counter("next_at"), latest] }
}

/// The last stage of every update.
fn changed() -> Document {
    doc! { "$set": {
        "line": { "$add": ["$called", "$waiting"] },
        "n": next_count("n"),
    } }
}

/// [`RateState::decide`]. A run that is refused and was not called joins: it is
/// counted as waiting before its entry says so.
fn decide_update(request: &RateRequest, called: bool) -> Vec<Document> {
    let policy = request.policy;
    let gap = policy.gap_us();
    let ahead_of_time = i64::from(policy.burst() - 1) * gap;
    let mut first = known(&request.key, &request.label, policy);
    first.insert("called", counter("called"));
    first.insert("waiting", counter("waiting"));
    let nobody_before = doc! { "$or": [
        called,
        { "$lte": [{ "$add": ["$called", "$waiting"] }, 0_i64] },
    ] };
    let in_time = doc! { "$gte": ["$now", { "$subtract": ["$next_at", ahead_of_time] }] };
    let start = doc! { "$add": [{ "$max": ["$next_at", "$now"] }, gap] };
    let joined = doc! { "$add": ["$waiting", 1_i64] };
    vec![
        doc! { "$set": first },
        doc! { "$set": { "next_at": cut() } },
        doc! { "$set": { "started": { "$and": [in_time, nobody_before] } } },
        doc! { "$set": {
            "next_at": { "$cond": ["$started", start, "$next_at"] },
            "waiting": { "$cond": [{ "$or": ["$started", called] }, "$waiting", joined] },
        } },
        changed(),
    ]
}

/// Count runs that are about to join.
fn raise_update(request: &RateRequest, joining: i64) -> Vec<Document> {
    let mut first = known(&request.key, &request.label, request.policy);
    first.insert("called", counter("called"));
    first.insert("waiting", plus("waiting", joining));
    vec![
        doc! { "$set": first },
        doc! { "$set": { "next_at": cut() } },
        changed(),
    ]
}

/// Take out the runs that left, and count as called those that are called next.
/// They still count as waiting, until [`moved_update`].
fn reserve_update(left: Left) -> Vec<Document> {
    let free = doc! { "$min": [{ "$subtract": ["$burst", "$called"] }, "$waiting"] };
    vec![
        doc! { "$set": {
            "now": now_us(),
            "called": minus("called", left.called),
            "waiting": minus("waiting", left.waiting),
        } },
        doc! { "$set": { "next_at": cut(), "reserved": { "$max": [0_i64, free] } } },
        doc! { "$set": { "called": { "$add": ["$called", "$reserved"] } } },
        changed(),
    ]
}

/// `moved` runs are called now; `missing` were counted, but not found.
fn moved_update(moved: i64, missing: i64) -> Vec<Document> {
    vec![
        doc! { "$set": {
            "called": minus("called", missing),
            "waiting": minus("waiting", moved),
        } },
        changed(),
    ]
}

async fn collection(pool: &MongoPool, name: &str) -> RustvelloResult<Collection<Document>> {
    Ok(pool.db().await?.collection(name))
}

/// `None`: there is no such key, and `create` is false.
async fn update_key(
    pool: &MongoPool,
    line: &str,
    update: Vec<Document>,
    create: bool,
) -> RustvelloResult<Option<Key>> {
    let limits = collection(pool, LIMITS_COL).await?;
    let mut races = 0;
    loop {
        let result = limits
            .find_one_and_update(doc! { "_id": line }, update.clone())
            .upsert(create)
            .return_document(ReturnDocument::After)
            .await;
        match result {
            Ok(document) => return document.as_ref().map(Key::read).transpose(),
            Err(error) if is_duplicate_key(&error) && races < MAX_CREATE_RACES => races += 1,
            Err(error) => return Err(mongo_err(error)),
        }
    }
}

async fn create_key(
    pool: &MongoPool,
    request: &RateRequest,
    update: Vec<Document>,
) -> RustvelloResult<Key> {
    update_key(pool, &line_of(&request.key), update, true)
        .await?
        .ok_or_else(|| damaged("the key was not stored"))
}

/// Spend a start, if the run may start now; see [`Key::started`].
pub(crate) async fn decide(
    pool: &MongoPool,
    request: &RateRequest,
    called: bool,
) -> RustvelloResult<Key> {
    create_key(pool, request, decide_update(request, called)).await
}

async fn raise(pool: &MongoPool, request: &RateRequest, joining: i64) -> RustvelloResult<Key> {
    create_key(pool, request, raise_update(request, joining)).await
}

/// Count a start in its period, for the monitor only: the limit does not need it.
pub(crate) async fn count_start(pool: &MongoPool, key: &RateKey, start: &Key) {
    let at = window_start_us(start.policy, start.now);
    let expires_at = at + (RATE_WINDOWS as i64 + 1) * start.policy.window_us();
    let counted = async {
        collection(pool, STARTS_COL)
            .await?
            .update_one(
                doc! { "_id": start_id(&line_of(key), at) },
                doc! {
                    "$inc": { "starts": 1_i64 },
                    "$setOnInsert": {
                        "task_id": key.task_id.to_string(),
                        "rate_key": &key.key,
                        "window_at": at,
                        "expires_at": expires_at,
                    },
                },
            )
            .upsert(true)
            .await
            .map_err(mongo_err)
    };
    if let Err(error) = counted.await {
        tracing::warn!("a start under a rate limit was not counted: {error}");
    }
}

// ---------------------------------------------------------------------------
// Entries
// ---------------------------------------------------------------------------

/// An entry of the run that a worker wants to take.
pub(crate) struct Entry {
    /// The filter for this entry alone.
    pub(crate) named: Document,
    line: Option<String>,
    /// Waiting in its line, not called.
    pub(crate) waits: bool,
    /// When it joined its line.
    since: Option<i64>,
    /// The last delivery by the queue.
    pub(crate) delivery: Option<i64>,
}

impl Entry {
    fn read(runs: Runs, document: &Document) -> Self {
        Self {
            named: named(runs, document),
            line: document.get_str(LINE).ok().map(ToOwned::to_owned),
            waits: is_waiting(document),
            since: document.get_i64("rate_since").ok(),
            delivery: document.get_i64(DELIVERY_FIELD).ok(),
        }
    }

    pub(crate) fn is_in(&self, line: &str) -> bool {
        self.line.as_deref() == Some(line)
    }

    /// When it joined `line`; `None` if it is not in it.
    pub(crate) fn since(&self, line: &str) -> Option<i64> {
        self.since.filter(|_| self.is_in(line))
    }
}

fn named(runs: Runs, document: &Document) -> Document {
    runs.name()
        .iter()
        .filter_map(|field| Some(((*field).to_owned(), document.get(field)?.clone())))
        .collect()
}

/// The entries of a run: first a waiting one, then a called one.
pub(crate) async fn entries(
    pool: &MongoPool,
    runs: Runs,
    id: &InvocationId,
) -> RustvelloResult<Vec<Entry>> {
    let found: Vec<Document> = collection(pool, runs.collection())
        .await?
        .find(runs.of(id))
        .await
        .map_err(mongo_err)?
        .try_collect()
        .await
        .map_err(mongo_err)?;
    let mut entries: Vec<Entry> = found
        .iter()
        .map(|document| Entry::read(runs, document))
        .collect();
    entries.sort_by_key(|entry| (!entry.waits, entry.line.is_none()));
    Ok(entries)
}

/// A new entry of a run that joined the line of `request` at `since`.
pub(crate) fn waiting_entry(
    runs: Runs,
    id: &InvocationId,
    request: &RateRequest,
    since: i64,
) -> Document {
    let order = runs.order();
    // The queue's `order` is `_id` itself, and replaces the run there.
    let mut entry = doc! { "_id": id.as_str(), order: ObjectId::new() };
    entry.extend(doc! {
        "invocation_id": id.as_str(),
        "task_id": request.key.task_id.to_string(),
        "language": request.key.task_id.language().as_str(),
        "queue_name": RATE_QUEUE,
        "priority": request.route.priority,
        "rate_key": &request.key.key,
        LINE: line_of(&request.key),
        "rate_queue": &request.route.queue,
        "rate_since": since,
    });
    entry
}

/// Change one document that a transaction may have in hand. Returns it as it was
/// before; `None` if nothing matches.
async fn change_one(
    pool: &MongoPool,
    name: &str,
    filter: Document,
    update: Vec<Document>,
) -> RustvelloResult<Option<Document>> {
    let documents = collection(pool, name).await?;
    transaction::single(pool, async move |limit| {
        let options = FindOneAndUpdateOptions::builder().max_time(limit).build();
        documents
            .find_one_and_update(filter.clone(), update.clone())
            .with_options(options)
            .await
    })
    .await
}

/// Remove one entry and return it, as [`change_one`].
pub(crate) async fn remove_one(
    pool: &MongoPool,
    runs: Runs,
    filter: Document,
) -> RustvelloResult<Option<Document>> {
    let documents = collection(pool, runs.collection()).await?;
    transaction::single(pool, async move |limit| {
        let options = FindOneAndDeleteOptions::builder().max_time(limit).build();
        documents
            .find_one_and_delete(filter.clone())
            .with_options(options)
            .await
    })
    .await
}

/// Note that the run may be in a line from now on. With `record`, only if its
/// status is still that one; false if not.
pub(crate) async fn mark(
    pool: &MongoPool,
    id: &InvocationId,
    record: Option<&str>,
) -> RustvelloResult<bool> {
    let mut filter = doc! { "_id": id.as_str() };
    if let Some(record) = record {
        filter.insert("record", record);
    }
    let update = vec![doc! { "$set": { RATED: true } }];
    let before = change_one(pool, STATUS_COL, filter, update).await?;
    Ok(before.is_some())
}

// ---------------------------------------------------------------------------
// The line
// ---------------------------------------------------------------------------

/// Runs that left one line, by what they were.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Left {
    called: i64,
    waiting: i64,
}

/// The lines that removed entries were in. The counters go down after the entries
/// are gone, see [`Self::settle`].
#[derive(Debug, Default)]
#[must_use]
pub(crate) struct Leaving {
    /// Whether the run may be in a line at all.
    pub(crate) rated: bool,
    lines: BTreeMap<String, Left>,
}

impl Leaving {
    pub(crate) fn new(rated: bool) -> Self {
        Self {
            rated,
            lines: BTreeMap::new(),
        }
    }

    /// `entry` was removed.
    pub(crate) fn add(&mut self, entry: &Document) {
        let Ok(line) = entry.get_str(LINE) else {
            return;
        };
        let left = self.lines.entry(line.to_owned()).or_default();
        if is_waiting(entry) {
            left.waiting += 1;
        } else {
            left.called += 1;
        }
    }

    /// Lower the counters and call the next runs. What a failure leaves undone is
    /// made up for by the repair of the line, so it is only logged: the change that
    /// removed the entries is saved.
    pub(crate) async fn settle(self, pool: &MongoPool, runs: Runs) -> Vec<Call> {
        let mut calls = Vec::new();
        for (line, left) in self.lines {
            calls.extend(settle_or_warn(pool, runs, &line, left).await);
        }
        calls
    }
}

/// A run that was called now.
#[derive(Debug, Clone)]
pub(crate) struct Call {
    id: InvocationId,
    task_id: TaskId,
    route: PublicationRoute,
    now: i64,
    due: i64,
}

impl Call {
    fn read(entry: &Document, now: i64, due: i64) -> RustvelloResult<Self> {
        Ok(Self {
            id: InvocationId::from_string(text(entry, "invocation_id")?.to_owned()),
            task_id: text(entry, "task_id")?.parse().map_err(damaged)?,
            route: PublicationRoute {
                queue: text(entry, "rate_queue")?.to_owned(),
                priority: entry.get_f64("priority").unwrap_or(0.0),
            },
            now,
            due,
        })
    }

    fn into_rate_call(self) -> RateCall {
        let delay_ms = u64::try_from(millis(self.due - self.now)).unwrap_or(0);
        RateCall::new(
            self.id,
            self.task_id,
            self.route,
            Duration::from_millis(delay_ms),
        )
    }
}

fn rate_calls(calls: Vec<Call>) -> Vec<RateCall> {
    calls.into_iter().map(Call::into_rate_call).collect()
}

async fn settle_or_warn(pool: &MongoPool, runs: Runs, line: &str, left: Left) -> Vec<Call> {
    match settle(pool, runs, line, left).await {
        Ok(calls) => calls,
        Err(error) => {
            tracing::warn!("the next runs of a rate limit were not called: {error}");
            Vec::new()
        }
    }
}

/// Lower the counters by the runs that left, then call the next ones. Everyone who
/// puts a run in the line does this afterwards, so the last one calls it.
async fn settle(
    pool: &MongoPool,
    runs: Runs,
    line: &str,
    mut left: Left,
) -> RustvelloResult<Vec<Call>> {
    let mut calls = Vec::new();
    let mut hole = None;
    for _ in 0..MAX_SEARCHES {
        let Some(key) = update_key(pool, line, reserve_update(left), false).await? else {
            break;
        };
        if key.reserved == 0 {
            break;
        }
        boundary("rate.reserved", line).await?;
        let called = call_next(pool, runs, line, &key).await?;
        boundary("rate.called", line).await?;
        let moved = called.len() as i64;
        let missing = i64::from(key.reserved) - moved;
        calls.extend(called);
        let after = update_key(pool, line, moved_update(moved, missing), false).await?;
        if let Some(after) = &after {
            let filled = i64::from(key.state.called) - missing;
            let gave_back_between = missing > 0 && i64::from(after.state.called) > filled;
            if gave_back_between {
                note_hole(pool, line).await?;
            }
            if gave_back_between || after.hole {
                hole = Some(key.policy);
            }
        }
        // Runs that were counted have no entry yet. Whoever puts it there calls it
        // afterwards, but may have found no room while we held it: look again if
        // anybody was there.
        if missing == 0 || after.is_none_or(|after| after.n == key.n + 1) {
            break;
        }
        left = Left::default();
    }
    if let Some(policy) = hole {
        calls.extend(bring_forward(pool, runs, line, policy).await?);
    }
    Ok(calls)
}

/// The key has a hole: see [`note_hole`].
const HOLE: &str = "hole";

/// Two workers reserve places in the line at the same time. One of them finds no run
/// for its place and gives it back; others have places after it, so the earlier start
/// would pass unused. This one, and whoever finishes later and sees the mark, moves
/// the called runs forward. [`bring_forward`] removes the mark once nobody is between
/// a place and its run.
async fn note_hole(pool: &MongoPool, line: &str) -> RustvelloResult<()> {
    collection(pool, LIMITS_COL)
        .await?
        .update_one(doc! { "_id": line }, doc! { "$set": { HOLE: true } })
        .await
        .map_err(mongo_err)?;
    Ok(())
}

/// Call the first `key.reserved` waiting runs; fewer if there are not so many.
async fn call_next(
    pool: &MongoPool,
    runs: Runs,
    line: &str,
    key: &Key,
) -> RustvelloResult<Vec<Call>> {
    let before = key.state.called.saturating_sub(key.reserved);
    let due: Vec<i64> = (before..key.state.called)
        .map(|ahead| key.state.due(key.policy, key.now, u64::from(ahead)))
        .collect();
    let mut calls = Vec::new();
    // Those that are due together are called at the same time, the others in order.
    for together in due.chunk_by(|a, b| a == b) {
        for some in together.chunks(AT_ONCE) {
            let searches: Vec<_> = some
                .iter()
                .map(|due| call_first(pool, runs, line, key.now, *due))
                .collect();
            let found = try_join_all(searches).await?;
            let all = found.iter().all(Option::is_some);
            calls.extend(found.into_iter().flatten());
            if !all {
                return Ok(calls);
            }
        }
    }
    Ok(calls)
}

/// Call the first waiting run of the line. The search and the change are one step,
/// so two callers never take the same one.
async fn call_first(
    pool: &MongoPool,
    runs: Runs,
    line: &str,
    now: i64,
    due: i64,
) -> RustvelloResult<Option<Call>> {
    let entries = collection(pool, runs.collection()).await?;
    let hint = line_hint(pool, runs);
    let mut filter = doc! { LINE: line, "queue_name": RATE_QUEUE };
    let update = vec![doc! { "$set": {
        "queue_name": "$rate_queue",
        "not_before": runs.not_before(now, due),
    } }];
    let mut passed: Vec<Bson> = Vec::new();
    let mut tries = 0;
    let called = transaction::single(pool, async move |limit| {
        if tries > 0 {
            // The first one is in somebody's transaction, who takes it out of the
            // line and then calls the next run, or is dead.
            let options = FindOneOptions::builder()
                .sort(runs.sort())
                .hint(hint.clone())
                .projection(doc! { "_id": 1 })
                .build();
            let first = entries
                .find_one(filter.clone())
                .with_options(options)
                .await?;
            match first.as_ref().and_then(|entry| entry.get("_id")) {
                Some(id) if tries <= MAX_PASSED => passed.push(id.clone()),
                _ => return Ok(None),
            }
            filter.insert("_id", doc! { "$nin": passed.clone() });
        }
        tries += 1;
        let options = FindOneAndUpdateOptions::builder()
            .sort(runs.sort())
            .hint(hint.clone())
            .max_time(limit.map(|_| PASS_AFTER))
            .build();
        entries
            .find_one_and_update(filter.clone(), update.clone())
            .with_options(options)
            .await
    })
    .await?;
    called.map(|entry| Call::read(&entry, now, due)).transpose()
}

/// The planner may otherwise walk the queue `~rate`, which has the waiting runs of
/// every key.
fn line_hint(pool: &MongoPool, runs: Runs) -> Option<Hint> {
    pool.indexed().then(|| Hint::Keys(runs.index()))
}

/// What became of a run that may not start yet.
pub(crate) struct Refused {
    /// False: another worker took the run, or it ended, meanwhile.
    pub(crate) in_line: bool,
    /// Its not-before time, if it is called.
    pub(crate) due: Option<i64>,
    calls: Vec<Call>,
}

/// After [`decide`] said no: a called run gets a new time, any other joins the
/// line, where it is counted already. `own`: its entry, if it has one. `record`:
/// the status it was read with; if that changed since, the run does not join.
pub(crate) async fn refuse(
    pool: &MongoPool,
    runs: Runs,
    id: &InvocationId,
    own: Option<&Entry>,
    request: &RateRequest,
    key: &Key,
    record: Option<&str>,
) -> RustvelloResult<Refused> {
    let line = line_of(&request.key);
    let not_waiting = || doc! { "$ne": RATE_QUEUE };
    if let Some(own) = own.filter(|own| own.is_in(&line)) {
        let due = key.state.due(key.policy, key.now, 0);
        let mut filter = own.named.clone();
        filter.insert(LINE, line.as_str());
        filter.insert("queue_name", not_waiting());
        let update = vec![doc! { "$set": { "not_before": runs.not_before(key.now, due) } }];
        let entry = change_one(pool, runs.collection(), filter, update).await?;
        let mut calls = entry
            .iter()
            .map(|entry| Call::read(entry, key.now, due))
            .collect::<RustvelloResult<Vec<_>>>()?;
        if key.state.waiting > 0 && key.state.called < key.policy.burst() {
            calls.extend(settle(pool, runs, &line, Left::default()).await?);
        }
        return Ok(Refused {
            in_line: entry.is_some(),
            due: Some(due),
            calls,
        });
    }

    let mut calls = Vec::new();
    let joined = if !mark(pool, id, record).await? && record.is_some() {
        false
    } else if let Some(own) = own {
        let mut filter = own.named.clone();
        // As it was read: another worker may have put it in the line since.
        let old_line = own.line.clone().map_or(Bson::Null, Bson::String);
        filter.insert(LINE, old_line);
        filter.insert("queue_name", not_waiting());
        let update = vec![
            doc! { "$set": {
                "task_id": { "$literal": request.key.task_id.to_string() },
                "rate_key": { "$literal": &request.key.key },
                LINE: { "$literal": &line },
                "queue_name": RATE_QUEUE,
                "rate_queue": "$queue_name",
                "rate_since": key.now,
            } },
            doc! { "$unset": ["not_before", DELIVERY_FIELD] },
        ];
        let entry = change_one(pool, runs.collection(), filter, update).await?;
        // Called in another line, because its key arguments changed.
        if let Some(entry) = &entry {
            let mut old = Leaving::default();
            old.add(entry);
            calls.extend(old.settle(pool, runs).await);
        }
        entry.is_some()
    } else {
        insert(pool, runs, waiting_entry(runs, id, request, key.now)).await?
    };
    let left = Left {
        called: 0,
        waiting: i64::from(!joined),
    };
    calls.extend(settle(pool, runs, &line, left).await?);
    Ok(Refused {
        in_line: joined,
        due: calls
            .iter()
            .find(|call| call.id == *id)
            .map(|call| call.due),
        calls,
    })
}

/// False: the run has a record already.
async fn insert(pool: &MongoPool, runs: Runs, entry: Document) -> RustvelloResult<bool> {
    let entries = collection(pool, runs.collection()).await?;
    match entries.insert_one(entry).await {
        Ok(_) => Ok(true),
        Err(error) if is_duplicate_key(&error) => Ok(false),
        Err(error) => Err(mongo_err(error)),
    }
}

/// The limited runs of a submission: they are counted before its transaction, and
/// called after it.
pub(crate) struct Joining {
    /// The line of each run of the block.
    lines: Vec<Option<String>>,
}

impl Joining {
    pub(crate) async fn raise(
        pool: &MongoPool,
        requests: &[Option<&RateRequest>],
    ) -> RustvelloResult<Self> {
        let mut lines = Vec::with_capacity(requests.len());
        let mut counts: BTreeMap<String, (&RateRequest, i64)> = BTreeMap::new();
        for request in requests.iter().copied() {
            let line = request.map(|request| line_of(&request.key));
            if let (Some(line), Some(request)) = (&line, request) {
                let count = counts.entry(line.clone()).or_insert((request, 0));
                *count = (request, count.1 + 1);
            }
            lines.push(line);
        }
        let counts: Vec<(&RateRequest, i64)> = counts.into_values().collect();
        for some in counts.chunks(AT_ONCE) {
            let raised: Vec<_> = some
                .iter()
                .map(|(request, count)| raise(pool, request, *count))
                .collect();
            try_join_all(raised).await?;
        }
        Ok(Self { lines })
    }

    /// The transaction committed; `created` says which runs are new.
    pub(crate) async fn settle(self, pool: &MongoPool, created: &[bool]) {
        let mut lines: BTreeMap<&str, Left> = BTreeMap::new();
        for (line, created) in self.lines.iter().zip(created) {
            if let Some(line) = line {
                lines.entry(line).or_default().waiting += i64::from(!created);
            }
        }
        let lines: Vec<(&str, Left)> = lines.into_iter().collect();
        for some in lines.chunks(AT_ONCE) {
            let settled: Vec<_> = some
                .iter()
                .map(|(line, left)| settle_or_warn(pool, Runs::Queue, line, *left))
                .collect();
            join_all(settled).await;
        }
    }

    /// The submission failed. After a timeout it may still be committed: then the
    /// counters stay, because too high is safe.
    pub(crate) async fn give_up(self, pool: &MongoPool, error: &RustvelloError) {
        let unknown = matches!(
            error,
            RustvelloError::Infrastructure {
                kind: InfraErrorKind::Timeout,
                ..
            }
        );
        if !unknown {
            let none = vec![false; self.lines.len()];
            self.settle(pool, &none).await;
        }
    }
}

/// The queue entries of these tasks are gone, or those of all tasks.
pub(crate) async fn forget_lines(pool: &MongoPool, task: Option<&TaskId>) -> RustvelloResult<()> {
    let mut filter = doc! { "line": { "$gt": 0 } };
    if let Some(task) = task {
        filter.insert("task_id", task.to_string());
    }
    collection(pool, LIMITS_COL)
        .await?
        .update_many(
            filter,
            doc! {
                "$set": { "called": 0_i64, "waiting": 0_i64, "line": 0_i64 },
                "$inc": { "n": 1 },
            },
        )
        .await
        .map_err(mongo_err)?;
    Ok(())
}

/// Collections that a purge of everything empties.
pub(crate) const PURGED: [&str; 3] = [LIMITS_COL, STARTS_COL, RUNS_COL];

// ---------------------------------------------------------------------------
// The store
// ---------------------------------------------------------------------------

/// The index of the keys that have a line.
pub(crate) fn open_lines_index() -> Document {
    doc! { "_id": 1, "task_id": 1, "line": 1 }
}

/// Keys without a line, by age.
pub(crate) fn idle_index() -> Document {
    doc! { "line": 1, "next_at": 1 }
}

/// Keys by the length of their line.
pub(crate) fn page_index(of_task: bool) -> Document {
    if of_task {
        doc! { "task_id": 1, "line": -1, "_id": 1 }
    } else {
        doc! { "line": -1, "_id": 1 }
    }
}

fn of_invocation() -> Document {
    doc! { "invocation_id": 1 }
}

fn count_of(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

async fn aggregate(
    pool: &MongoPool,
    name: &str,
    index: Document,
    pipeline: Vec<Document>,
) -> RustvelloResult<Vec<Document>> {
    let documents = collection(pool, name).await?;
    let hint = pool.indexed().then_some(Hint::Keys(index));
    documents
        .aggregate(pipeline)
        .with_options(AggregateOptions::builder().hint(hint).build())
        .await
        .map_err(mongo_err)?
        .try_collect()
        .await
        .map_err(mongo_err)
}

/// Entries of a line, in its order.
async fn front(
    pool: &MongoPool,
    runs: Runs,
    filter: Document,
    limit: usize,
) -> RustvelloResult<Vec<Document>> {
    let options = FindOptions::builder()
        .sort(runs.sort())
        .hint(line_hint(pool, runs))
        .limit(count_of(limit))
        .build();
    collection(pool, runs.collection())
        .await?
        .find(filter)
        .with_options(options)
        .await
        .map_err(mongo_err)?
        .try_collect()
        .await
        .map_err(mongo_err)
}

/// Give an earlier time to called runs that are due later than their place in
/// the line, after the limit was raised or the clock went back. Beside another
/// queue also call those again whose queue entry seems to be lost.
async fn bring_forward(
    pool: &MongoPool,
    runs: Runs,
    line: &str,
    policy: RatePolicy,
) -> RustvelloResult<Vec<Call>> {
    let filter = doc! { LINE: line, "queue_name": { "$ne": RATE_QUEUE } };
    let mut called = front(pool, runs, filter, RATE_MAINTENANCE_BATCH).await?;
    let pipeline = vec![
        doc! { "$match": { "_id": line } },
        doc! { "$set": { "now": now_us() } },
    ];
    let stored = aggregate(pool, LIMITS_COL, doc! { "_id": 1 }, pipeline).await?;
    let Some(key) = stored.first().map(Key::read).transpose()? else {
        return Ok(Vec::new());
    };
    let now = key.now;
    called.sort_by_key(|entry| entry.get_datetime("not_before").ok().copied());
    let mut calls = Vec::new();
    for (ahead, entry) in (0_u64..).zip(&called) {
        let Ok(old) = entry.get_datetime("not_before") else {
            continue;
        };
        let due = key.state.due(policy, now, ahead);
        let at = old.timestamp_millis();
        let late = at > millis(due);
        let again = match runs {
            // Due and hidden for no longer than a delivery: a worker has it.
            Runs::Queue => late && (due > now || at > millis(now) + delivery_lease_ms()),
            Runs::Own => late || at.saturating_mul(1000) + micros(RATE_CALL_LOST_AFTER) <= now,
        };
        if !again {
            continue;
        }
        let mut unchanged = named(runs, entry);
        unchanged.insert("not_before", *old);
        let update = vec![doc! { "$set": { "not_before": runs.not_before(now, due) } }];
        let changed = change_one(pool, runs.collection(), unchanged, update).await?;
        if changed.is_some() {
            calls.push(Call::read(entry, now, due)?);
        }
    }
    // Everybody who has a place has a run: nobody comes back with a later time.
    if key.hole && called.len() == key.state.called as usize {
        collection(pool, LIMITS_COL)
            .await?
            .update_one(
                doc! { "_id": line, "n": key.n },
                doc! { "$unset": { HOLE: "" } },
            )
            .await
            .map_err(mongo_err)?;
    }
    Ok(calls)
}

/// Rate limits outside the claim. The first three methods are for apps without
/// the publication; the others serve both kinds, because one server can have runs
/// of both: see [`Runs`].
pub(crate) struct MongoRateLimits {
    pub(crate) pool: Arc<MongoPool>,
}

impl MongoRateLimits {
    /// Remove the runs at the front of the line that ended, or started, without
    /// leaving it.
    async fn drop_ended(&self, runs: Runs, line: &str) -> RustvelloResult<()> {
        let not_started = status_names(&[
            InvocationStatus::Registered,
            InvocationStatus::Rerouted,
            InvocationStatus::Retry,
        ]);
        let pipeline = vec![
            doc! { "$match": { LINE: line } },
            doc! { "$sort": runs.sort() },
            doc! { "$limit": count_of(RATE_MAINTENANCE_BATCH) },
            doc! { "$lookup": {
                "from": STATUS_COL,
                "localField": "invocation_id",
                "foreignField": "_id",
                "as": "run",
            } },
            doc! { "$match": { "run.status_name": { "$nin": not_started } } },
        ];
        let ended = aggregate(&self.pool, runs.collection(), runs.index(), pipeline).await?;
        for entry in &ended {
            remove_one(&self.pool, runs, named(runs, entry)).await?;
        }
        Ok(())
    }

    /// Send runs of a task without a limit back to their queues, due now.
    async fn release(&self, runs: Runs, line: &str) -> RustvelloResult<Vec<Call>> {
        let freed = front(
            &self.pool,
            runs,
            doc! { LINE: line },
            RATE_MAINTENANCE_BATCH,
        )
        .await?;
        if freed.is_empty() {
            return Ok(Vec::new());
        }
        let field = |field: &str| -> Vec<Bson> {
            let values = freed.iter().filter_map(|entry| entry.get(field));
            values.cloned().collect()
        };
        let entries = collection(&self.pool, runs.collection()).await?;
        let mut these = doc! { "_id": { "$in": field("_id") } };
        let mut calls = Vec::new();
        match runs {
            Runs::Queue => {
                these.insert(LINE, line);
                let update = vec![
                    doc! { "$set": { "queue_name": "$rate_queue", "not_before": due_at_once() } },
                    doc! { "$unset": ["rate_key", LINE, "rate_queue", "rate_since"] },
                ];
                entries
                    .update_many(these, update)
                    .await
                    .map_err(mongo_err)?;
            }
            Runs::Own => {
                these.insert("seq", doc! { "$in": field("seq") });
                calls = freed
                    .iter()
                    .map(|entry| Call::read(entry, 0, 0))
                    .collect::<RustvelloResult<_>>()?;
                entries.delete_many(these).await.map_err(mongo_err)?;
            }
        }
        collection(&self.pool, STATUS_COL)
            .await?
            .update_many(
                doc! { "_id": { "$in": field("invocation_id") } },
                doc! { "$unset": { RATED: "" } },
            )
            .await
            .map_err(mongo_err)?;
        Ok(calls)
    }

    /// Called and waiting runs of the line, as their entries say.
    async fn count_runs(&self, line: &str) -> RustvelloResult<(i64, i64)> {
        let matched = doc! { "$match": { LINE: line } };
        let kind = doc! { "$project": {
            "_id": 0,
            "waits": { "$eq": ["$queue_name", RATE_QUEUE] },
        } };
        let pipeline = vec![
            matched.clone(),
            kind.clone(),
            doc! { "$unionWith": { "coll": RUNS_COL, "pipeline": [matched, kind] } },
            doc! { "$group": { "_id": "$waits", "runs": { "$sum": 1_i64 } } },
        ];
        let counts = aggregate(&self.pool, QUEUE_COL, Runs::Queue.index(), pipeline).await?;
        let count = |waits: bool| {
            counts
                .iter()
                .find(|count| count.get_bool("_id").ok() == Some(waits))
                .map_or(0, |count| int(count, "runs"))
        };
        Ok((count(false), count(true)))
    }

    /// Set the counters to what the entries say, and store the limit. Only if the
    /// key did not change since it was counted; a busy key is left for the next
    /// time.
    async fn recount(
        &self,
        key: &RateKey,
        line: &str,
        policy: Option<RatePolicy>,
    ) -> RustvelloResult<()> {
        let limits = collection(&self.pool, LIMITS_COL).await?;
        for _ in 0..MAX_COUNTS {
            let stored = limits
                .find_one(doc! { "_id": line })
                .await
                .map_err(mongo_err)?;
            let (called, waiting) = self.count_runs(line).await?;
            if stored.is_none() && (policy.is_none() || called + waiting == 0) {
                return Ok(());
            }
            let version = stored
                .as_ref()
                .and_then(|key| key.get("n").cloned())
                .unwrap_or(Bson::Null);
            let mut fields = policy.map_or_else(Document::new, |policy| known(key, "", policy));
            fields.insert("called", called);
            fields.insert("waiting", waiting);
            let mut update = vec![doc! { "$set": fields }];
            if policy.is_some() {
                update.push(doc! { "$set": { "next_at": cut() } });
            }
            update.push(changed());
            let written = limits
                .update_one(doc! { "_id": line, "n": version }, update)
                .upsert(stored.is_none())
                .await;
            match written {
                Ok(result) if result.matched_count == 0 && result.upserted_id.is_none() => {}
                Err(error) if is_duplicate_key(&error) => {}
                Ok(_) => return Ok(()),
                Err(error) => return Err(mongo_err(error)),
            }
        }
        Ok(())
    }

    /// Delete at most `limit` documents that match `filter`.
    async fn forget(
        &self,
        name: &str,
        index: Document,
        filter: Document,
        limit: usize,
    ) -> RustvelloResult<usize> {
        let documents = collection(&self.pool, name).await?;
        let options = FindOptions::builder()
            .hint(self.pool.indexed().then_some(Hint::Keys(index)))
            .projection(doc! { "_id": 1 })
            .limit(count_of(limit))
            .build();
        let found: Vec<Document> = documents
            .find(filter.clone())
            .with_options(options)
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)?;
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
        let deleted = documents.delete_many(these).await.map_err(mongo_err)?;
        Ok(usize::try_from(deleted.deleted_count).unwrap_or(usize::MAX))
    }

    /// The views of keys that were read with `now`, in their order.
    async fn views(
        &self,
        keys: &[Document],
        with_starts: bool,
    ) -> RustvelloResult<Vec<RateLimitView>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut read = Vec::with_capacity(keys.len());
        let mut periods = Vec::with_capacity(keys.len());
        for document in keys {
            let (line, key) = (text(document, "_id")?, Key::read(document)?);
            let oldest = if with_starts {
                oldest_window_us(key.policy, key.now)
            } else {
                window_start_us(key.policy, key.now)
            };
            periods.push(starts_from(line, oldest));
            read.push((line, key));
        }
        let counted: Vec<Document> = collection(&self.pool, STARTS_COL)
            .await?
            .find(doc! { "$or": periods })
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)?;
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
            .map(|(document, (line, key))| {
                let row = RateRow {
                    key: key_of(line)?,
                    label: document.get_str("label").unwrap_or_default().to_owned(),
                    policy: key.policy,
                    state: key.state,
                    counted: starts.remove(line).unwrap_or_default(),
                };
                Ok(RateLimitView::new(row, key.now, with_starts))
            })
            .collect()
    }
}

/// Lines that have entries, from the index of the entries: the counters of such a
/// key can be 0 when it was repaired in the middle of a submission.
fn lines_with_runs(runs: Runs, after: &str, limit: usize) -> Document {
    doc! { "$unionWith": { "coll": runs.collection(), "pipeline": [
        { "$match": { LINE: { "$gt": after } } },
        // Sorted, the server jumps from line to line in the index.
        { "$sort": { LINE: 1 } },
        { "$group": { "_id": format!("${LINE}") } },
        { "$sort": { "_id": 1 } },
        { "$limit": count_of(limit) },
    ] } }
}

#[async_trait]
impl RateLimitStore for MongoRateLimits {
    async fn join_line(
        &self,
        invocation_id: &InvocationId,
        request: &RateRequest,
    ) -> RustvelloResult<Vec<RateCall>> {
        let pool = &self.pool;
        mark(pool, invocation_id, None).await?;
        let key = raise(pool, request, 1).await?;
        let entry = waiting_entry(Runs::Own, invocation_id, request, key.now);
        let joined = insert(pool, Runs::Own, entry).await?;
        let left = Left {
            called: 0,
            waiting: i64::from(!joined),
        };
        let calls = settle(pool, Runs::Own, &line_of(&request.key), left).await?;
        Ok(rate_calls(calls))
    }

    async fn take_start(
        &self,
        invocation_id: &InvocationId,
        request: &RateRequest,
    ) -> RustvelloResult<RateAnswer> {
        let pool = &self.pool;
        let own = entries(pool, Runs::Own, invocation_id).await?.pop();
        if own.as_ref().is_some_and(|own| own.waits) {
            return Ok(RateAnswer::Wait { calls: Vec::new() });
        }
        let line = line_of(&request.key);
        let called = own.as_ref().is_some_and(|own| own.is_in(&line));
        let key = decide(pool, request, called).await?;
        if !key.started {
            let refused = refuse(
                pool,
                Runs::Own,
                invocation_id,
                own.as_ref(),
                request,
                &key,
                None,
            )
            .await?;
            return Ok(RateAnswer::Wait {
                calls: rate_calls(refused.calls),
            });
        }
        // The start is spent and the queue has forgotten the run: from here on
        // nothing may keep it from starting.
        count_start(pool, &request.key, &key).await;
        let mut left = Leaving::default();
        if let Some(own) = &own {
            match remove_one(pool, Runs::Own, own.named.clone()).await {
                Ok(entry) => entry.iter().for_each(|entry| left.add(entry)),
                Err(error) => tracing::warn!(
                    invocation = %invocation_id,
                    "a started run was not taken out of its line: {error}"
                ),
            }
        }
        let calls = left.settle(pool, Runs::Own).await;
        Ok(RateAnswer::Start {
            waited: own
                .and_then(|own| own.since(&line))
                .map(|since| key.waited(since)),
            calls: rate_calls(calls),
        })
    }

    async fn leave_line(&self, invocation_id: &InvocationId) -> RustvelloResult<Vec<RateCall>> {
        let mut left = Leaving::default();
        let own = Runs::Own.of(invocation_id);
        if let Some(entry) = remove_one(&self.pool, Runs::Own, own).await? {
            left.add(&entry);
        }
        Ok(rate_calls(left.settle(&self.pool, Runs::Own).await))
    }

    async fn lines(&self, after: Option<&RateKey>, limit: usize) -> RustvelloResult<Vec<RateKey>> {
        if limit == 0 {
            return Ok(Vec::new()); // The server refuses a limit of 0.
        }
        let after = after.map(line_of).unwrap_or_default();
        let first = [
            doc! { "$sort": { "_id": 1 } },
            doc! { "$limit": count_of(limit) },
        ];
        let mut pipeline = vec![
            doc! { "$match": { "line": { "$gt": 0 }, "_id": { "$gt": &after } } },
            first[0].clone(),
            first[1].clone(),
            doc! { "$project": { "_id": 1 } },
        ];
        pipeline.extend(BOTH.map(|runs| lines_with_runs(runs, &after, limit)));
        pipeline.push(doc! { "$group": { "_id": "$_id" } });
        pipeline.extend(first);
        aggregate(&self.pool, LIMITS_COL, open_lines_index(), pipeline)
            .await?
            .iter()
            .map(|line| key_of(text(line, "_id")?))
            .collect()
    }

    async fn repair_line(
        &self,
        key: &RateKey,
        policy: Option<RatePolicy>,
    ) -> RustvelloResult<Vec<RateCall>> {
        let line = line_of(key);
        let mut calls = Vec::new();
        let Some(policy) = policy else {
            for runs in BOTH {
                calls.extend(self.release(runs, &line).await?);
            }
            self.recount(key, &line, None).await?;
            return Ok(rate_calls(calls));
        };
        for runs in BOTH {
            self.drop_ended(runs, &line).await?;
        }
        self.recount(key, &line, Some(policy)).await?;
        for runs in BOTH {
            let mut called = bring_forward(&self.pool, runs, &line, policy).await?;
            called.extend(settle(&self.pool, runs, &line, Left::default()).await?);
            // The queue has its own already.
            if runs == Runs::Own {
                calls.extend(called);
            }
        }
        Ok(rate_calls(calls))
    }

    /// On this worker's clock: a key that is forgotten an hour after its last use
    /// can only be missed by one that is wrong by an hour.
    async fn forget_idle(&self, idle: Duration, limit: usize) -> RustvelloResult<usize> {
        if limit == 0 {
            return Ok(0); // For the server, 0 is no limit.
        }
        let now = Utc::now().timestamp_micros();
        let idle = doc! { "line": 0, "next_at": { "$lte": now.saturating_sub(micros(idle)) } };
        let keys = self.forget(LIMITS_COL, idle_index(), idle, limit).await?;
        let expired = doc! { "expires_at": { "$lte": now } };
        let index = doc! { "expires_at": 1 };
        let starts = self.forget(STARTS_COL, index, expired, limit).await?;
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
            doc! { "$set": { "now": now_us() } },
        ];
        let keys = aggregate(&self.pool, LIMITS_COL, index, pipeline).await?;
        Ok(RateLimitPage::new(self.views(&keys, false).await?, size))
    }

    async fn get_rate_limit(&self, key: &RateKey) -> RustvelloResult<Option<RateLimitView>> {
        let pipeline = vec![
            doc! { "$match": { "_id": line_of(key) } },
            doc! { "$set": { "now": now_us() } },
        ];
        let keys = aggregate(&self.pool, LIMITS_COL, doc! { "_id": 1 }, pipeline).await?;
        Ok(self.views(&keys, true).await?.pop())
    }

    async fn rate_waits(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<RateWait>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
        let pipeline = vec![
            doc! { "$match": { "invocation_id": { "$in": &ids }, LINE: { "$type": "string" } } },
            doc! { "$unionWith": { "coll": RUNS_COL, "pipeline": [
                { "$match": { "_id": { "$in": &ids } } },
            ] } },
            doc! { "$lookup": {
                "from": LIMITS_COL,
                "localField": LINE,
                "foreignField": "_id",
                "as": "key",
            } },
            doc! { "$unwind": "$key" },
        ];
        let entries = aggregate(&self.pool, QUEUE_COL, of_invocation(), pipeline).await?;
        let mut seen = HashSet::new();
        let mut waits = Vec::with_capacity(entries.len());
        for entry in &entries {
            let id = text(entry, "invocation_id")?;
            if !seen.insert(id) {
                continue;
            }
            let row = entry.get_document("key").map_err(damaged)?;
            let key = Key::read(row)?;
            let since = time(int(entry, "rate_since"));
            // One that was due when it was called has the oldest time.
            let due = (!is_waiting(entry)).then(|| {
                entry
                    .get_datetime("not_before")
                    .ok()
                    .and_then(|at| DateTime::from_timestamp_millis(at.timestamp_millis()))
                    .map_or(since, |at| at.max(since))
            });
            let wait = RateWait::new(
                InvocationId::from_string(id.to_owned()),
                key_of(text(entry, LINE)?)?,
                key.policy,
                since,
                due,
            );
            waits.push(wait.with_label(row.get_str("label").unwrap_or_default()));
        }
        Ok(waits)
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
        aggregate(&self.pool, LIMITS_COL, open_lines_index(), pipeline)
            .await?
            .iter()
            .map(|task| {
                let line = u64::try_from(int(task, "line")).unwrap_or(0);
                Ok((text(task, "_id")?.parse().map_err(damaged)?, line))
            })
            .collect()
    }

    async fn age_for_testing(&self, key: &RateKey, by: Duration) -> RustvelloResult<()> {
        let (line, by_us) = (line_of(key), micros(by));
        let is_delayed = doc! { "$eq": [{ "$type": "$not_before" }, "date"] };
        // Never before the time of an entry that is ready.
        let earlier = doc! { "$max": [
            crate::broker::due_at_once(),
            { "$subtract": ["$not_before", by_us / 1000] },
        ] };
        for runs in BOTH {
            collection(&self.pool, runs.collection())
                .await?
                .update_many(
                    doc! { LINE: &line },
                    vec![doc! { "$set": {
                        "rate_since": { "$subtract": ["$rate_since", by_us] },
                        "not_before": { "$cond": [
                            is_delayed.clone(),
                            earlier.clone(),
                            "$$REMOVE",
                        ] },
                    } }],
                )
                .await
                .map_err(mongo_err)?;
        }
        collection(&self.pool, LIMITS_COL)
            .await?
            .update_one(
                doc! { "_id": &line },
                doc! { "$inc": { "next_at": by_us.saturating_neg() } },
            )
            .await
            .map_err(mongo_err)?;
        Ok(())
    }
}
