//! Rate limits: at most N starts per period, counted over all workers.
//!
//! The options are parsed in [`rustvello_proto::rate`]. This module has the
//! algorithm as pure functions of a time ([`RateState`]), what a backend is
//! handed ([`RateRequest`]) and answers, the port for everything outside the
//! claim ([`RateLimitStore`]), and what the monitor shows ([`RateLimitView`]).
//!
//! # Algorithm
//!
//! GCRA (generic cell rate algorithm), a token bucket stored as one time. With
//! `gap = period / N` and a burst `B`, a key has `next_at`; a run may start when
//! `now >= next_at - (B - 1) * gap`, and the start sets
//! `next_at = max(next_at, now) + gap`. No period sees more than `N + B - 1`
//! starts. A start is a run taken by a worker (`Pending`): also a retry, a
//! recovery and a resumed workflow.
//!
//! All times are whole microseconds since the Unix epoch, on **one clock per
//! database**: the server's, read after the key is locked. A backend stores them
//! as integers, or in a type that is exact to the microsecond.
//!
//! # The line of a key
//!
//! Runs that may not start yet stand in the line of their key, by priority, then
//! oldest entry first. A run in the line is either
//!
//! - **called**: queued in its real queue with a not-before time. At most `B`
//!   runs of a key are called; or
//! - **waiting**: no worker is offered it. Where the queue is a table, its entry
//!   keeps its id and moves to the queue [`RATE_QUEUE`], and the real queue name
//!   is stored beside it.
//!
//! Every change of a line ends by *calling the next runs*: the first
//! [`RateState::next_calls`] waiting ones. This holds for a start, a refusal, a
//! submission and every other exit (cancelled, parked, dropped, purged).
//! A queue entry of a limited task that never joined the line (a retry, or one
//! from an older version) is a *newcomer*: it starts only if the line is empty.
//!
//! # Locks
//!
//! In a transaction: the status row, then the run's own queue entry, then the
//! key's row as the last lock that can block. A transaction with several keys
//! locks them in the order of `(task id as text, key)`. Waiting entries are
//! picked after that, skipping locked ones (`SKIP LOCKED`): who holds such an
//! entry is leaving the line and will call the next run itself.
//!
//! # Without row locks
//!
//! A backend whose open transactions would block others (MongoDB) never writes
//! the key's row in a transaction, but in single atomic updates around it, each
//! safe to repeat:
//!
//! - the start is spent before the run is `Pending`: a kill in between wastes it;
//! - a counter is raised **before** the runs' entries change and lowered **after**,
//!   so a kill leaves it too high, never too low: runs wait longer than they must
//!   until [`RateLimitStore::repair_line`] counts again;
//! - the next runs are called last.

use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::InvocationStatusRecord;
use serde::Serialize;

use crate::error::{RustvelloError, RustvelloResult};
use crate::history_note::{cut, one_line, HistoryNote};
use crate::publication::PublicationRoute;

/// Queue name of waiting runs. No user queue can have it:
/// [`validate_routing`](crate::broker::validate_routing) refuses the `~`.
pub const RATE_QUEUE: &str = "~rate";

/// Periods shown per key, the current one included.
pub const RATE_WINDOWS: usize = 60;

/// Default and largest page of [`RateLimitQuery`].
pub const RATE_PAGE: usize = 50;
pub const MAX_RATE_PAGE: usize = 100;

/// A key without a line is forgotten this long after its `next_at`.
pub const RATE_IDLE: Duration = Duration::from_secs(3600);

/// Most rows one maintenance statement reads or deletes.
pub const RATE_MAINTENANCE_BATCH: usize = 1000;

/// Where a [`RateLimitStore`] takes the starts itself: a called run that did not start this long
/// after its time is called again, because its queue entry may be lost.
pub const RATE_CALL_LOST_AFTER: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------------------
// The algorithm
// ---------------------------------------------------------------------------

/// The stored state of one key. A key without a row is `RateState::default()`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RateState {
    pub next_at: i64,
    /// Called runs that have not started or left yet.
    pub called: u32,
    pub waiting: u64,
}

/// The answer for one run. `next_at` is to be stored in both cases.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RateDecision {
    Start {
        next_at: i64,
    },
    /// `due`: when this run could start if nothing leaves the line.
    Wait {
        next_at: i64,
        due: i64,
    },
}

impl RateState {
    /// Runs in the line.
    pub fn line(&self) -> u64 {
        u64::from(self.called) + self.waiting
    }

    /// `next_at`, cut to the latest value this policy can produce. It is above
    /// that only when the clock went back or the limit was raised.
    ///
    /// The cut value must be **stored** also when the run is refused: computed
    /// anew each time it would move along with the clock, and nothing would start
    /// until the clock reached the old value.
    pub fn cut(&self, policy: RatePolicy, now: i64) -> i64 {
        let latest = now.saturating_add(i64::from(policy.burst()).saturating_mul(policy.gap_us()));
        self.next_at.min(latest)
    }

    /// When the run with `ahead` runs before it can start, not before `now`.
    pub fn due(&self, policy: RatePolicy, now: i64, ahead: u64) -> i64 {
        let ahead = i64::try_from(ahead).unwrap_or(i64::MAX);
        let steps = ahead.saturating_sub(i64::from(policy.burst()) - 1);
        self.cut(policy, now)
            .max(now)
            .saturating_add(steps.saturating_mul(policy.gap_us()))
            .max(now)
    }

    /// May a run start now? `called`: it was called; otherwise it is a newcomer,
    /// and the line goes first. Changes nothing: the caller stores `next_at` and
    /// the counters.
    ///
    /// In SQL this is one statement on the key's row, which also locks it. No row
    /// back means refused:
    ///
    /// ```sql
    /// INSERT INTO rate_limits AS r (...) VALUES (...)
    /// ON CONFLICT (task_id, rate_key) DO UPDATE
    ///   SET next_at = GREATEST(LEAST(r.next_at, :now + :burst * :gap), :now) + :gap,
    ///       called = r.called - :called
    ///   WHERE :now >= LEAST(r.next_at, :now + :burst * :gap) - (:burst - 1) * :gap
    ///     AND (:called = 1 OR r.called + r.waiting = 0)
    /// RETURNING next_at, called, waiting
    /// ```
    ///
    /// `:now` must be the clock function itself, written in `SET` and `WHERE`: a
    /// parameter or `EXCLUDED` value is read before the wait for the lock.
    pub fn decide(&self, policy: RatePolicy, now: i64, called: bool) -> RateDecision {
        let next_at = self.cut(policy, now);
        let ahead = if called { 0 } else { self.line() };
        let due = self.due(policy, now, ahead);
        if ahead == 0 && due <= now {
            RateDecision::Start {
                next_at: next_at.max(now).saturating_add(policy.gap_us()),
            }
        } else {
            RateDecision::Wait { next_at, due }
        }
    }

    /// The not-before times of the waiting runs to call now, for the first
    /// waiting run first. Empty when `B` runs are called or none waits. The
    /// caller moves as many from `waiting` to `called`.
    pub fn next_calls(&self, policy: RatePolicy, now: i64) -> Vec<i64> {
        let free = u64::from(policy.burst().saturating_sub(self.called));
        let first = u64::from(self.called);
        (first..first + free.min(self.waiting))
            .map(|ahead| self.due(policy, now, ahead))
            .collect()
    }

    /// Starts allowed at this moment, 0 to `B`, not counting the line.
    pub fn remaining(&self, policy: RatePolicy, now: i64) -> u32 {
        let burst = i64::from(policy.burst());
        let used_us = self.cut(policy, now).max(now) - now;
        let free = burst - (used_us + policy.gap_us() - 1) / policy.gap_us();
        u32::try_from(free.clamp(0, burst)).unwrap_or(0)
    }
}

/// Start of the period that contains `at`; periods are aligned to the epoch.
/// Starts are counted under this value, together with or right after the start.
pub fn window_start_us(policy: RatePolicy, at: i64) -> i64 {
    at - at.rem_euclid(policy.window_us())
}

/// Start of the oldest period shown at `now`; older counts are not read.
pub fn oldest_window_us(policy: RatePolicy, now: i64) -> i64 {
    window_start_us(policy, now) - (RATE_WINDOWS as i64 - 1) * policy.window_us()
}

// ---------------------------------------------------------------------------
// What a backend is handed, and what it answers
// ---------------------------------------------------------------------------

/// What one limit counts: a task, or one value of its key arguments.
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct RateKey {
    pub task_id: TaskId,
    /// [`SerializedArguments::cc_key`](rustvello_proto::call::SerializedArguments::cc_key)
    /// of the key arguments; empty for a limit on the whole task.
    pub key: String,
}

impl RateKey {
    pub fn new(task_id: TaskId, key: impl Into<String>) -> Self {
        Self {
            task_id,
            key: key.into(),
        }
    }

    /// The key as a person knows it, from its stored label: `customer 42` for
    /// `{customer_id: 42}`; `None` for a limit on the whole task.
    ///
    /// The history and the monitor both use it, so a wait has the same name while it
    /// lasts and after it. A label that hides or cuts the values does not tell two
    /// keys apart, so it gets the first characters of the key.
    pub fn words(&self, label: &str) -> Option<String> {
        if self.key.is_empty() {
            return None;
        }
        let digest: String = self.key.chars().take(8).collect();
        let arguments = label
            .strip_prefix('{')
            .and_then(|label| label.strip_suffix('}'));
        let words = match arguments {
            None | Some("") => format!("key {digest}"),
            Some(names) if !names.contains(": ") => {
                let names: Vec<&str> = names.split(", ").map(without_id).collect();
                format!("{} {digest}", names.join(", "))
            }
            Some(arguments) => {
                let words: Vec<String> = arguments.split(", ").map(argument_words).collect();
                let words = words.join(", ");
                if arguments.contains("...") {
                    format!("{words} {digest}")
                } else {
                    words
                }
            }
        };
        Some(cut(&one_line(&words)))
    }
}

/// `customer` for `customer_id`.
fn without_id(name: &str) -> &str {
    name.strip_suffix("_id")
        .filter(|name| !name.is_empty())
        .unwrap_or(name)
}

/// `customer 42` for `customer_id: 42`. Any other text is a part of a value.
fn argument_words(argument: &str) -> String {
    argument.split_once(": ").map_or_else(
        || argument.trim_matches('"').to_owned(),
        |(name, value)| format!("{} {}", without_id(name), value.trim_matches('"')),
    )
}

/// The rate limit of one run, resolved from the task's configuration.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct RateRequest {
    pub key: RateKey,
    /// The key for people, for example `{customer_id: 42}`, printed with the
    /// app's `argument_print_mode`. Stored when the key's row is created; empty
    /// for a limit on the whole task.
    pub label: String,
    /// Stored in the key's row at every write, so the monitor shows the limit
    /// the workers use.
    pub policy: RatePolicy,
    /// Where the run is queued when it is called. A queue entry that exists
    /// keeps its own.
    pub route: PublicationRoute,
}

impl RateRequest {
    pub fn new(
        key: RateKey,
        label: impl Into<String>,
        policy: RatePolicy,
        route: PublicationRoute,
    ) -> Self {
        Self {
            key,
            label: label.into(),
            policy,
            route,
        }
    }

    /// Message of the `Pending` history entry of a run that waited for this limit,
    /// so that the monitor can show the wait after it is over.
    pub fn waited_message(&self, since: DateTime<Utc>) -> String {
        let key = self.key.words(&self.label);
        HistoryNote::Rated { since, key }.to_string()
    }
}

/// Result of
/// [`RuntimePublication::claim_rated`](crate::publication::RuntimePublication::claim_rated).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub enum RatedClaim {
    /// The run is `Pending` and belongs to the worker.
    #[non_exhaustive]
    Started {
        record: InvocationStatusRecord,
        /// Time in the line; `None` for a run that never stood in it.
        waited: Option<Duration>,
    },
    /// Over the limit: the run is in the line and its status did not change. The
    /// worker forgets it, but keeps its concurrency place for it.
    #[non_exhaustive]
    Waiting {
        /// Its not-before time, if it is called.
        due: Option<DateTime<Utc>>,
    },
}

impl RatedClaim {
    pub fn started(record: InvocationStatusRecord, waited: Option<Duration>) -> Self {
        Self::Started { record, waited }
    }

    pub fn waiting(due: Option<DateTime<Utc>>) -> Self {
        Self::Waiting { due }
    }
}

/// A run to queue now with `delay`, because a [`RateLimitStore`] that does not
/// own the queue called it.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct RateCall {
    pub invocation_id: InvocationId,
    pub task_id: TaskId,
    pub route: PublicationRoute,
    pub delay: Duration,
}

impl RateCall {
    pub fn new(
        invocation_id: InvocationId,
        task_id: TaskId,
        route: PublicationRoute,
        delay: Duration,
    ) -> Self {
        Self {
            invocation_id,
            task_id,
            route,
            delay,
        }
    }
}

/// Answer of [`RateLimitStore::take_start`]. The caller queues `calls` first,
/// in both cases; the run itself can be among them when it has to wait.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum RateAnswer {
    /// The start is spent. The caller sets `Pending`.
    Start {
        waited: Option<Duration>,
        calls: Vec<RateCall>,
    },
    /// The run is in the line. Its queue entry must not come back otherwise.
    Wait { calls: Vec<RateCall> },
}

/// [`RateRequest::waited_message`] without the key.
pub fn waited_message(since: DateTime<Utc>) -> String {
    HistoryNote::Rated { since, key: None }.to_string()
}

/// The time in a [`waited_message`], with a key or without; `None` for any other
/// message.
pub fn waited_since(message: &str) -> Option<DateTime<Utc>> {
    match HistoryNote::parse(message)? {
        HistoryNote::Rated { since, .. } => Some(since),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// The port
// ---------------------------------------------------------------------------

fn not_supported<T>(method: &str) -> RustvelloResult<T> {
    Err(RustvelloError::NotSupported {
        backend: "rate limit store".to_owned(),
        method: method.to_owned(),
    })
}

/// Rate limits outside the claim, from
/// [`OrchestratorStatus::rate_limits`](crate::orchestrator::OrchestratorStatus::rate_limits).
///
/// There are two kinds of stores:
///
/// - **With a publication**: a
///   [`RuntimePublication`](crate::publication::RuntimePublication) whose
///   `limits_rates` is true takes starts, and its `submit` and `change` keep the
///   line. The first three methods here are never called.
/// - **Without** (memory, MongoDB standalone, or a queue in another system): the
///   first three methods are used. Each is one atomic step on the store's own
///   records; the queue is separate, so they return the runs the caller must
///   queue with [`Broker::route_invocation_after`](crate::broker::Broker::route_invocation_after).
///   The store remembers a called run until it starts or leaves, and
///   [`Self::repair_line`] returns it again if its queue entry got lost. A crash
///   can waste a start, never add one.
#[async_trait]
pub trait RateLimitStore: Send + Sync {
    /// A submitted run joins the line, in place of being queued. Called after
    /// all its other records are written. A run already in a line stays as it is.
    async fn join_line(
        &self,
        invocation_id: &InvocationId,
        request: &RateRequest,
    ) -> RustvelloResult<Vec<RateCall>> {
        let _ = (invocation_id, request);
        not_supported("join_line")
    }

    /// Take a start for a run a worker is about to claim, or put it in the line.
    /// The store knows if the run was called. One that is waiting, offered
    /// because somebody waits for it, stays where it is.
    async fn take_start(
        &self,
        invocation_id: &InvocationId,
        request: &RateRequest,
    ) -> RustvelloResult<RateAnswer> {
        let _ = (invocation_id, request);
        not_supported("take_start")
    }

    /// A run left without a start (cancelled, parked, dropped). Does nothing for
    /// a run that is in no line.
    async fn leave_line(&self, invocation_id: &InvocationId) -> RustvelloResult<Vec<RateCall>> {
        let _ = invocation_id;
        not_supported("leave_line")
    }

    /// Keys that have a line, ordered by `(task id as text, key)`, after `after`,
    /// at most `limit`. One indexed statement; it is all a maintenance pass costs
    /// when nothing is limited.
    ///
    /// A store that does not change the counters together with the runs also finds
    /// the keys of runs its counters miss (from the index of the queue entries by
    /// key): a repair between raising a counter and committing the runs lowers it
    /// again, and such a run would otherwise wait for ever.
    async fn lines(&self, after: Option<&RateKey>, limit: usize) -> RustvelloResult<Vec<RateKey>>;

    /// Put one line right: count it again from the runs
    /// themselves, drop those that ended, call the next ones, and bring forward
    /// called ones that are due later than their place in the line
    /// ([`RateState::due`]). An older worker, which knows nothing of the line,
    /// can take a called run without calling the next.
    ///
    /// Under the key's lock where there is one; else the new counters are written
    /// only if the key did not change since it was counted. Safe to repeat.
    ///
    /// `policy` is `None` when the task has no limit any more: every run goes back
    /// to its queue, due now, at most [`RATE_MAINTENANCE_BATCH`] per call; the
    /// caller repeats while the key is in [`Self::lines`]. The caller must not ask
    /// this for a task it does not know.
    ///
    /// A store that owns the queue queues the runs itself and returns none.
    async fn repair_line(
        &self,
        key: &RateKey,
        policy: Option<RatePolicy>,
    ) -> RustvelloResult<Vec<RateCall>>;

    /// Delete keys without a line whose `next_at` is `idle` or longer ago, and
    /// counted starts older than [`RATE_WINDOWS`] of their periods, at most
    /// `limit` of each. Safe at any time: a missing key is a free one.
    async fn forget_idle(&self, idle: Duration, limit: usize) -> RustvelloResult<usize>;

    /// One page for the monitor, the longest lines first. Reads the counters of
    /// the keys, never the waiting runs, and leaves [`RateLimitView::starts`]
    /// empty.
    async fn list_rate_limits(&self, query: &RateLimitQuery) -> RustvelloResult<RateLimitPage>;

    /// One key with its [`RateLimitView::starts`]; `None` when it is unknown.
    async fn get_rate_limit(&self, key: &RateKey) -> RustvelloResult<Option<RateLimitView>>;

    /// Those of `ids` that are in a line now, in any order. One statement; at
    /// most [`MAX_SUBMIT_BLOCK`](crate::publication::MAX_SUBMIT_BLOCK) ids.
    async fn rate_waits(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<RateWait>>;

    /// Runs in line per task, most first, at most `limit`. Adds up the counters of
    /// the keys that have a line.
    async fn waiting_by_task(&self, limit: usize) -> RustvelloResult<Vec<(TaskId, u64)>>;

    /// Move every stored time of a key (`next_at`, not-before and joining times)
    /// `by` into the past, so that tests need not sleep.
    #[doc(hidden)]
    async fn age_for_testing(&self, key: &RateKey, by: Duration) -> RustvelloResult<()> {
        let _ = (key, by);
        not_supported("age_for_testing")
    }
}

// ---------------------------------------------------------------------------
// Monitoring
// ---------------------------------------------------------------------------

/// Which keys to list.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RateLimitQuery {
    pub task_id: Option<TaskId>,
    /// At most [`MAX_RATE_PAGE`]; see [`Self::page_size`].
    pub limit: usize,
    pub offset: usize,
}

impl Default for RateLimitQuery {
    fn default() -> Self {
        Self {
            task_id: None,
            limit: RATE_PAGE,
            offset: 0,
        }
    }
}

impl RateLimitQuery {
    /// `limit` within 1 to [`MAX_RATE_PAGE`]. A backend asks its database for one
    /// row more, to know if there is another page.
    pub fn page_size(&self) -> usize {
        self.limit.clamp(1, MAX_RATE_PAGE)
    }
}

/// Keys ordered by runs in line (most first), then `(task id as text, key)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct RateLimitPage {
    pub rate_limits: Vec<RateLimitView>,
    pub has_more: bool,
}

impl RateLimitPage {
    /// From the rows of a query for one more than `page_size`.
    pub fn new(mut rate_limits: Vec<RateLimitView>, page_size: usize) -> Self {
        let has_more = rate_limits.len() > page_size;
        rate_limits.truncate(page_size);
        Self {
            rate_limits,
            has_more,
        }
    }
}

/// Starts counted in one period.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct RateWindow {
    pub start: DateTime<Utc>,
    pub starts: u64,
}

/// What a backend stores about one key, for [`RateLimitView::new`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateRow {
    pub key: RateKey,
    pub label: String,
    pub policy: RatePolicy,
    pub state: RateState,
    /// Counted starts as `(window_start_us, starts)`, in any order: the current
    /// period for a list, all from [`oldest_window_us`] for one key.
    pub counted: Vec<(i64, u64)>,
}

/// One key as the monitor, the API and `app.rate_limits()` show it. The words
/// are those of the IETF draft on rate limit headers where it has one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct RateLimitView {
    /// The task id as text.
    pub task_id: String,
    pub partition_key: String,
    pub label: String,
    /// The limit as written, for example `10/m`.
    pub limit: String,
    /// Starts allowed per window.
    pub quota: u32,
    /// Length of a window in seconds.
    pub window: u32,
    pub burst: u32,
    /// Starts in the current window. It can exceed `quota` by `burst - 1`.
    pub used: u64,
    /// Starts allowed at this moment.
    pub remaining: u32,
    /// When the whole burst is free again, if nothing starts until then.
    pub reset: DateTime<Utc>,
    /// Runs in line.
    pub waiting: u64,
    /// When the next run in line can start; `None` without a line.
    pub next_start: Option<DateTime<Utc>>,
    /// When the last run in line starts if none joins; `None` without a line.
    pub last_start: Option<DateTime<Utc>>,
    /// The last [`RATE_WINDOWS`] windows, oldest first, empty ones included.
    /// Empty in a list.
    pub starts: Vec<RateWindow>,
}

fn time(us: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(us).unwrap_or(DateTime::<Utc>::MAX_UTC)
}

impl RateLimitView {
    /// The view at `now`, on the clock of the stored times. `with_starts` fills
    /// [`Self::starts`].
    pub fn new(row: RateRow, now: i64, with_starts: bool) -> Self {
        let (policy, state) = (row.policy, row.state);
        let width = policy.window_us();
        let current = window_start_us(policy, now);
        // Sums what falls in the window: counted under a shorter period, before
        // the limit changed, several values can.
        let starts_in = |start: i64| -> u64 {
            row.counted
                .iter()
                .filter(|(at, _)| (start..start.saturating_add(width)).contains(at))
                .map(|(_, starts)| starts)
                .sum()
        };
        let starts = if with_starts {
            (0..RATE_WINDOWS as i64)
                .map(|index| oldest_window_us(policy, now) + index * width)
                .map(|start| RateWindow {
                    start: time(start),
                    starts: starts_in(start),
                })
                .collect()
        } else {
            Vec::new()
        };
        let line = state.line();
        let in_line = |ahead: u64| time(state.due(policy, now, ahead));
        Self {
            task_id: row.key.task_id.to_string(),
            partition_key: row.key.key,
            label: row.label,
            limit: policy.limit().to_string(),
            quota: policy.limit().quota(),
            window: policy.limit().period().seconds(),
            burst: policy.burst(),
            used: starts_in(current),
            remaining: state.remaining(policy, now),
            reset: time(state.cut(policy, now).max(now)),
            waiting: line,
            next_start: (line > 0).then(|| in_line(0)),
            last_start: line.checked_sub(1).map(in_line),
            starts,
        }
    }
}

/// Why one run does not start yet.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct RateWait {
    pub invocation_id: InvocationId,
    pub key: RateKey,
    /// The key for people, as in [`RateLimitView::label`]; empty when not known.
    pub label: String,
    pub policy: RatePolicy,
    /// When it joined the line.
    pub since: DateTime<Utc>,
    /// Its not-before time once it is called.
    pub due: Option<DateTime<Utc>>,
}

impl RateWait {
    pub fn new(
        invocation_id: InvocationId,
        key: RateKey,
        policy: RatePolicy,
        since: DateTime<Utc>,
        due: Option<DateTime<Utc>>,
    ) -> Self {
        Self {
            invocation_id,
            key,
            label: String::new(),
            policy,
            since,
            due,
        }
    }

    #[must_use]
    pub fn with_label(mut self, label: impl Into<String>) -> Self {
        self.label = label.into();
        self
    }

    /// See [`RateKey::words`].
    pub fn key_words(&self) -> Option<String> {
        self.key.words(&self.label)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: i64 = 1_000_000;
    /// Any time far from zero.
    const T0: i64 = 1_800_000_000 * SECOND;

    fn policy(limit: &str, burst: u32) -> RatePolicy {
        RatePolicy::new(limit.parse().unwrap(), Some(burst)).unwrap()
    }

    fn state(next_at: i64, called: u32, waiting: u64) -> RateState {
        RateState {
            next_at,
            called,
            waiting,
        }
    }

    /// Try one start of a called run (or one with an empty line), and store what
    /// a backend would.
    fn start(state: &mut RateState, policy: RatePolicy, now: i64) -> bool {
        match state.decide(policy, now, true) {
            RateDecision::Start { next_at } => {
                state.next_at = next_at;
                true
            }
            RateDecision::Wait { next_at, .. } => {
                state.next_at = next_at;
                false
            }
        }
    }

    #[test]
    fn without_burst_starts_are_one_gap_apart() {
        let policy = policy("10/m", 1);
        let mut key = RateState::default();
        assert!(start(&mut key, policy, T0));
        assert_eq!(key.next_at, T0 + 6 * SECOND);
        assert!(!start(&mut key, policy, T0 + 6 * SECOND - 1));
        assert!(start(&mut key, policy, T0 + 6 * SECOND));
    }

    #[test]
    fn a_quiet_key_allows_its_burst_and_no_more() {
        let policy = policy("10/m", 3);
        let mut key = RateState::default();
        for left in [3, 2, 1] {
            assert_eq!(key.remaining(policy, T0), left);
            assert!(start(&mut key, policy, T0));
        }
        assert_eq!(key.remaining(policy, T0), 0);
        assert!(!start(&mut key, policy, T0));
        assert!(start(&mut key, policy, T0 + 6 * SECOND));
        assert!(!start(&mut key, policy, T0 + 6 * SECOND));
        // Quiet for a day: the burst is back, not more.
        let later = T0 + 86_400 * SECOND;
        assert_eq!(key.remaining(policy, later), 3);
        assert_eq!((0..9).filter(|_| start(&mut key, policy, later)).count(), 3);
    }

    #[test]
    fn no_period_sees_more_than_n_plus_burst_minus_one() {
        for (limit, burst) in [("10/m", 1), ("7/s", 3), ("3/s", 1), ("100/s", 100)] {
            let policy = policy(limit, burst);
            let most = (policy.limit().quota() + burst - 1) as usize;
            let mut key = RateState::default();
            let mut starts = Vec::new();
            // Attempts at uneven times, with quiet stretches in between.
            let (mut now, mut seed) = (T0, 7_u64);
            for _ in 0..20_000 {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let step = (seed >> 33) as i64;
                now += if step % 97 == 0 {
                    policy.window_us()
                } else {
                    step % (policy.gap_us() / 2)
                };
                if start(&mut key, policy, now) {
                    starts.push(now);
                }
            }
            let window = policy.window_us();
            let busiest = (0..starts.len())
                .map(|i| starts.partition_point(|at| *at < starts[i] + window) - i)
                .max()
                .unwrap();
            assert!(busiest <= most, "{limit} burst {burst}: {busiest} > {most}");

            // Starting at the first possible moment uses all of it.
            let mut key = RateState::default();
            let mut now = T0;
            let mut started = 0;
            while now < T0 + window {
                assert!(start(&mut key, policy, now));
                started += 1;
                now = key.due(policy, now, 0);
            }
            assert_eq!(started, most, "{limit} burst {burst}");
        }
    }

    #[test]
    fn a_clock_that_goes_back_delays_at_most_the_burst() {
        let policy = policy("10/m", 1);
        let mut key = RateState::default();
        assert!(start(&mut key, policy, T0));
        let back = T0 - 3600 * SECOND;
        assert!(!start(&mut key, policy, back));
        assert_eq!(key.next_at, back + 6 * SECOND, "the cut value is stored");
        assert!(!start(&mut key, policy, back + 5 * SECOND));
        assert!(start(&mut key, policy, back + 6 * SECOND));
    }

    #[test]
    fn a_changed_limit_counts_from_the_next_decision() {
        let mut key = RateState::default();
        assert!(start(&mut key, policy("1/h", 1), T0));
        // Raised: the hour is not waited for.
        let raised = policy("10/m", 1);
        assert!(!start(&mut key, raised, T0 + SECOND));
        assert!(start(&mut key, raised, T0 + 7 * SECOND));
        // Lowered: the time already promised holds, then the new gap.
        let lowered = policy("1/h", 1);
        assert!(start(&mut key, lowered, T0 + 13 * SECOND));
        assert!(!start(&mut key, lowered, T0 + 3600 * SECOND));
        assert!(start(&mut key, lowered, T0 + 3613 * SECOND));
    }

    #[test]
    fn a_newcomer_goes_behind_the_line() {
        let policy = policy("10/m", 1);
        let key = state(T0 - SECOND, 1, 2);
        assert_eq!(
            key.decide(policy, T0, false),
            RateDecision::Wait {
                next_at: T0 - SECOND,
                due: T0 + 18 * SECOND
            }
        );
        assert_eq!(
            key.decide(policy, T0, true),
            RateDecision::Start {
                next_at: T0 + 6 * SECOND
            }
        );
        assert!(matches!(
            RateState::default().decide(policy, T0, false),
            RateDecision::Start { .. }
        ));
    }

    #[test]
    fn calls_fill_up_to_the_burst_one_gap_apart() {
        let one = policy("10/m", 1);
        let after_start = state(T0 + 6 * SECOND, 0, 3);
        assert_eq!(after_start.next_calls(one, T0), [T0 + 6 * SECOND]);
        assert!(state(T0, 1, 3).next_calls(one, T0).is_empty());
        assert!(state(T0, 0, 0).next_calls(one, T0).is_empty());

        let three = policy("10/m", 3);
        assert_eq!(
            state(0, 0, 5).next_calls(three, T0),
            [T0, T0, T0],
            "a free key: the whole burst now"
        );
        assert_eq!(
            state(T0 + 18 * SECOND, 1, 5).next_calls(three, T0),
            [T0 + 12 * SECOND, T0 + 18 * SECOND]
        );
        // The limit was lowered while more were called.
        assert!(state(T0, 3, 5).next_calls(one, T0).is_empty());
    }

    #[test]
    fn called_runs_are_allowed_exactly_when_due() {
        let policy = policy("7/s", 3);
        let mut key = state(0, 0, 50);
        let mut now = T0;
        let mut due = std::collections::VecDeque::new();
        for _ in 0..50 {
            let calls = key.next_calls(policy, now);
            key.called += calls.len() as u32;
            key.waiting -= calls.len() as u64;
            due.extend(calls);
            now = due.pop_front().unwrap();
            assert!(start(&mut key, policy, now), "refused at its own time");
            key.called -= 1;
        }
        assert_eq!(key.line(), 0);
    }

    #[test]
    fn huge_lines_do_not_overflow() {
        let policy = policy("1/d", 1);
        let key = state(i64::MAX, 0, u64::MAX / 2);
        assert_eq!(key.due(policy, T0, u64::MAX), i64::MAX);
        assert_eq!(key.next_calls(policy, T0).len(), 1);
    }

    #[test]
    fn the_view_tells_quota_line_and_recent_starts() {
        let policy = policy("10/m", 1);
        // T0 is the start of a minute.
        let now = T0 + 20 * SECOND;
        let row = RateRow {
            key: RateKey::new(TaskId::new("shop", "send"), "k1"),
            label: "{customer_id: 42}".into(),
            policy,
            state: state(now + 4 * SECOND, 1, 4),
            counted: vec![(T0 - 60 * SECOND, 10), (T0, 3)],
        };
        let view = RateLimitView::new(row.clone(), now, true);
        assert_eq!((view.quota, view.window, view.burst), (10, 60, 1));
        assert_eq!((view.used, view.remaining, view.waiting), (3, 0, 5));
        assert_eq!(view.limit, "10/m");
        assert_eq!(view.reset, time(now + 4 * SECOND));
        assert_eq!(view.next_start, Some(time(now + 4 * SECOND)));
        assert_eq!(view.last_start, Some(time(now + 28 * SECOND)));
        assert_eq!(view.starts.len(), RATE_WINDOWS);
        assert_eq!(view.starts[59].start, time(T0));
        let counts: Vec<u64> = view.starts[57..].iter().map(|w| w.starts).collect();
        assert_eq!(counts, [0, 10, 3]);

        let quiet = RateLimitView::new(
            RateRow {
                state: RateState::default(),
                ..row
            },
            now,
            false,
        );
        assert_eq!((quiet.remaining, quiet.reset), (1, time(now)));
        assert_eq!((quiet.next_start, quiet.last_start), (None, None));
        assert!(quiet.starts.is_empty());
    }

    #[test]
    fn a_page_knows_if_there_is_more() {
        let view = |key: &str| {
            RateLimitView::new(
                RateRow {
                    key: RateKey::new(TaskId::new("shop", "send"), key),
                    label: String::new(),
                    policy: policy("1/s", 1),
                    state: RateState::default(),
                    counted: Vec::new(),
                },
                T0,
                false,
            )
        };
        let page = RateLimitPage::new(vec![view("a"), view("b"), view("c")], 2);
        assert!(page.has_more);
        assert_eq!(page.rate_limits.len(), 2);
        assert!(!RateLimitPage::new(vec![view("a")], 1).has_more);
        let query = |limit| RateLimitQuery {
            limit,
            ..Default::default()
        };
        assert_eq!(query(0).page_size(), 1);
        assert_eq!(query(5000).page_size(), MAX_RATE_PAGE);
    }

    #[test]
    fn the_wait_can_be_read_back_from_the_history() {
        let since = time(T0 + 123_456);
        let request = |key: &str, label: &str| {
            let route = PublicationRoute {
                queue: "default".into(),
                priority: 0.0,
            };
            let key = RateKey::new(TaskId::new("shop", "sync"), key);
            RateRequest::new(key, label, policy("10/m", 1), route)
        };
        let whole_task = request("", "").waited_message(since);
        assert_eq!(waited_since(&whole_task), Some(since));
        let keyed = request("0a1b2c3d4e", "{customer_id: 42}").waited_message(since);
        assert_eq!(waited_since(&keyed), Some(since));
        assert!(keyed.ends_with(", key: customer 42"), "{keyed}");
        assert_eq!(waited_since("retried"), None);
        assert_eq!(waited_since("waited for its rate limit since noon"), None);
    }

    #[test]
    fn a_key_has_words_that_tell_it_from_others() {
        let key = RateKey::new(TaskId::new("shop", "sync"), "0a1b2c3d4e");
        for (label, words) in [
            ("{customer_id: 42}", "customer 42"),
            ("{customer: \"acme\"}", "customer acme"),
            (
                "{customer_id: 42, region: \"eu\"}",
                "customer 42, region eu",
            ),
            ("{name: \"a, b\"}", "name a, b"),
            ("{text: \"a long te...}", "text a long te... 0a1b2c3d"),
            ("{customer_id, region}", "customer, region 0a1b2c3d"),
            ("<arguments hidden>", "key 0a1b2c3d"),
            ("", "key 0a1b2c3d"),
        ] {
            assert_eq!(key.words(label).as_deref(), Some(words), "{label}");
        }
        assert_eq!(RateKey::new(key.task_id, "").words("{a: 1}"), None);
    }

    #[test]
    fn no_user_queue_can_be_the_rate_queue() {
        assert!(crate::broker::validate_routing(RATE_QUEUE, 0.0).is_err());
    }
}
