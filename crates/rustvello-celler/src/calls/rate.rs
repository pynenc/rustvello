//! Rate limits: the line of every key, and the starts ([`rustvello_core::rate`]).
//!
//! A run in a line is a queue entry of this store, or, when the queue is in
//! another system, only a place in the line ([`Shown::Elsewhere`]); then the
//! caller gets the runs to queue.

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::claim_refused;
use rustvello_core::publication::PublicationRoute;
use rustvello_core::rate::{
    oldest_window_us, window_start_us, RateAnswer, RateCall, RateDecision, RateKey, RateLimitPage,
    RateLimitQuery, RateLimitStore, RateLimitView, RateRequest, RateRow, RateState, RateWait,
    RATE_CALL_LOST_AFTER, RATE_MAINTENANCE_BATCH, RATE_WINDOWS,
};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::rate::RatePolicy;

use crate::call;
use crate::call::Entry as Listed;
use crate::calls::broker::{can_start, entries_of, micros, shown_from, way};
use crate::calls::cold;
use crate::id::{time, Id};
use crate::rows::queue::{Entry, InLine, LineKey, Rate, RateStarts, Shown};
use crate::rows::Stat;
use crate::state::App;
use crate::tx::Tx;
use crate::Link;

pub(crate) const CALLS: &[Listed] = &[
    Listed::of::<JoinLine>(),
    Listed::of::<TakeStart>(),
    Listed::of::<LeaveLine>(),
    Listed::of::<RateLines>(),
    Listed::of::<RepairLine>(),
    Listed::of::<ForgetIdleRates>(),
    Listed::of::<ListRates>(),
    Listed::of::<GetRate>(),
    Listed::of::<RateWaits>(),
    Listed::of::<RatedTasks>(),
    Listed::of::<AgeRate>(),
];

/// Nothing when `us` is negative.
pub(crate) fn duration(us: i64) -> Duration {
    Duration::from_micros(u64::try_from(us).unwrap_or(0))
}

// ---------------------------------------------------------------------------
// The key's row
// ---------------------------------------------------------------------------

/// `next_at`, and the line as it is now.
fn state(app: &App, rate: &Rate) -> RateState {
    let line = app.index().queue.lines.get(&rate.no);
    RateState {
        next_at: rate.next_at,
        called: line.map_or(0, |line| {
            u32::try_from(line.called.len()).unwrap_or(u32::MAX)
        }),
        waiting: line.map_or(0, |line| line.waiting.len() as u64),
    }
}

/// Store the row with the numbers of its line.
fn save(tx: &mut Tx<'_>, mut rate: Rate) -> RustvelloResult<()> {
    let state = state(tx.app(), &rate);
    rate.called = state.called;
    rate.waiting = state.waiting;
    tx.put(rate)
}

fn by_number(app: &App, no: u64) -> RustvelloResult<Rate> {
    app.index()
        .queue
        .rates
        .get(&no)
        .and_then(|at| app.get::<Rate>(at))
        .ok_or_else(|| RustvelloError::state_backend(format!("rate limit {no} is not stored")))
}

/// Runs left the line without calling the next ones.
pub(crate) fn recount(tx: &mut Tx<'_>, no: u64) -> RustvelloResult<()> {
    let rate = by_number(tx.app(), no)?;
    save(tx, rate)
}

/// The row of a request, with the limit the worker uses. Stored only if it is new.
fn row(tx: &mut Tx<'_>, request: &RateRequest) -> RustvelloResult<Rate> {
    let at = LineKey::from(&request.key);
    if let Some(mut rate) = tx.get::<Rate>(&at) {
        set_policy(&mut rate, request.policy, tx.now());
        return Ok(rate);
    }
    let rate = Rate {
        at,
        no: tx.next_seq()?,
        label: Box::from(request.label.as_str()),
        policy: request.policy,
        // The clock may stand before 1970.
        next_at: tx.now().min(0),
        called: 0,
        waiting: 0,
    };
    tx.put(rate.clone())?;
    Ok(rate)
}

fn set_policy(rate: &mut Rate, policy: RatePolicy, now: i64) {
    let state = RateState {
        next_at: rate.next_at,
        ..RateState::default()
    };
    rate.policy = policy;
    rate.next_at = state.cut(policy, now);
}

/// Count a start in its period, for people.
fn count_start(tx: &mut Tx<'_>, rate: &Rate) -> RustvelloResult<()> {
    let window = window_start_us(rate.policy, tx.now());
    let kept = (RATE_WINDOWS as i64 + 1) * rate.policy.window_us();
    let key = (rate.at.clone(), window);
    let mut counted = tx.get::<RateStarts>(&key).unwrap_or_else(|| RateStarts {
        at: rate.at.clone(),
        window,
        starts: 0,
        end: window + kept,
    });
    counted.starts += 1;
    tx.put(counted)
}

// ---------------------------------------------------------------------------
// The line
// ---------------------------------------------------------------------------

/// The call of a run whose queue is in another system.
fn call_of(app: &App, entry: &Entry, due: i64, now: i64) -> RustvelloResult<RateCall> {
    let task = entry
        .task
        .ok_or_else(|| RustvelloError::state_backend("a run in a line has no task".to_owned()))?;
    let route = PublicationRoute {
        queue: app.text(entry.queue).to_string(),
        priority: entry.priority.value(),
    };
    let delay = duration(due.saturating_sub(now));
    Ok(RateCall::new(
        entry.run.run(),
        app.task(task)?,
        route,
        delay,
    ))
}

/// Give a run in the line its not-before time. The answer is for a queue in
/// another system.
fn call_run(tx: &mut Tx<'_>, mut entry: Entry, due: i64) -> RustvelloResult<Option<RateCall>> {
    if let Some(line) = &mut entry.line {
        line.called = Some(due);
    }
    if !entry.is_here() {
        let call = call_of(tx.app(), &entry, due, tx.now())?;
        tx.put(entry)?;
        return Ok(Some(call));
    }
    entry.shown = shown_from(tx, entry.lang, entry.queue, due);
    tx.put(entry)?;
    Ok(None)
}

/// Call the next waiting runs of a line, and store its row.
fn call_next(tx: &mut Tx<'_>, rate: Rate) -> RustvelloResult<Vec<RateCall>> {
    let mut calls = Vec::new();
    for due in state(tx.app(), &rate).next_calls(rate.policy, tx.now()) {
        let app = tx.app();
        let next = app
            .index()
            .queue
            .lines
            .get(&rate.no)
            .and_then(|line| line.waiting.first())
            .and_then(|(_, no)| app.get::<Entry>(no));
        let Some(entry) = next else { break };
        calls.extend(call_run(tx, entry, due)?);
    }
    save(tx, rate)?;
    Ok(calls)
}

/// Delete an entry. A run in a line leaves it, and the next ones are called.
pub(crate) fn remove(tx: &mut Tx<'_>, entry: &Entry) -> RustvelloResult<Vec<RateCall>> {
    tx.delete::<Entry>(&entry.no)?;
    let Some(line) = &entry.line else {
        return Ok(Vec::new());
    };
    let rate = by_number(tx.app(), line.rate)?;
    call_next(tx, rate)
}

/// Whether a run is in a line.
pub(crate) fn is_in_line(app: &App, run: &Id) -> bool {
    entries_of(app, run)
        .iter()
        .any(|entry| entry.line.is_some())
}

/// A new run at the end of a line, as a waiting one. [`joined`] follows, once for
/// all runs that a call puts into the line.
pub(crate) fn join(
    tx: &mut Tx<'_>,
    run: Id,
    request: &RateRequest,
    here: bool,
) -> RustvelloResult<()> {
    let rate = row(tx, request)?;
    let entry = new_entry(tx, run, request)?;
    put_waiting(tx, entry, &rate, here)
}

/// Runs joined the line of this request: store its limit and call the next ones.
pub(crate) fn joined(tx: &mut Tx<'_>, request: &RateRequest) -> RustvelloResult<Vec<RateCall>> {
    let rate = row(tx, request)?;
    call_next(tx, rate)
}

fn new_entry(tx: &mut Tx<'_>, run: Id, request: &RateRequest) -> RustvelloResult<Entry> {
    let route = &request.route;
    let way = way(tx, Some(&request.key.task_id), &route.queue, route.priority)?;
    Ok(Entry {
        no: tx.next_seq()?,
        run,
        task: way.task,
        lang: way.lang,
        queue: way.queue,
        priority: way.priority,
        delivered: 0,
        shown: Shown::Waiting,
        line: None,
    })
}

fn put_waiting(tx: &mut Tx<'_>, entry: Entry, rate: &Rate, here: bool) -> RustvelloResult<()> {
    let since = tx.now();
    tx.put(Entry {
        shown: if here {
            Shown::Waiting
        } else {
            Shown::Elsewhere
        },
        line: Some(Box::new(InLine {
            rate: rate.no,
            since,
            called: None,
        })),
        ..entry
    })
}

// ---------------------------------------------------------------------------
// A claim
// ---------------------------------------------------------------------------

pub(crate) enum Attempt {
    /// The start is spent and the entry is gone. `since`: when the run joined the
    /// line, if it was in it.
    Start { since: Option<i64> },
    /// The run is in the line; its not-before time if it is called.
    Wait { due: Option<i64> },
}

/// Take a start for a run, or put it in the line. `here`: its queue is in this
/// store; else the caller has to queue the runs in the answer.
pub(crate) fn attempt(
    tx: &mut Tx<'_>,
    run: &Id,
    request: &RateRequest,
    here: bool,
) -> RustvelloResult<(Attempt, Vec<RateCall>)> {
    let mut calls = Vec::new();
    let mut own: Option<Entry> = None;
    // One entry, unless something queued the run twice.
    for entry in entries_of(tx.app(), run) {
        if entry.is_here() != here {
            continue;
        }
        let Some(kept) = own.take() else {
            own = Some(entry);
            continue;
        };
        let (kept, other) = if kept.line.is_none() && entry.line.is_some() {
            (entry, kept)
        } else {
            (kept, entry)
        };
        calls.extend(remove(tx, &other)?);
        own = Some(kept);
    }

    let line = own.as_ref().and_then(|entry| entry.line.clone());
    let key = LineKey::from(&request.key);
    let old = line
        .as_ref()
        .and_then(|line| tx.app().index().queue.rates.get(&line.rate));
    let is_own = old == Some(&key);
    let since = line.as_ref().filter(|_| is_own).map(|line| line.since);
    if line
        .filter(|_| is_own)
        .is_some_and(|line| line.called.is_none())
    {
        return Ok((Attempt::Wait { due: None }, calls));
    }
    if let (Some(_), None) = (old, since) {
        // The task's key changed since it joined: out of the old line.
        if let Some(entry) = own.take() {
            calls.extend(remove(tx, &entry)?);
            own = Some(Entry {
                no: tx.next_seq()?,
                line: None,
                ..entry
            });
        }
    }

    let mut rate = row(tx, request)?;
    let now = tx.now();
    match state(tx.app(), &rate).decide(rate.policy, now, since.is_some()) {
        RateDecision::Start { next_at } => {
            rate.next_at = next_at;
            if let Some(entry) = own {
                tx.delete::<Entry>(&entry.no)?;
            }
            count_start(tx, &rate)?;
            calls.extend(call_next(tx, rate)?);
            Ok((Attempt::Start { since }, calls))
        }
        RateDecision::Wait { next_at, due } => {
            rate.next_at = next_at;
            let called = own.is_some() && since.is_some();
            let entry = match own {
                Some(entry) => entry,
                None => new_entry(tx, run.clone(), request)?,
            };
            if called {
                calls.extend(call_run(tx, entry, due)?);
                calls.extend(call_next(tx, rate)?);
                return Ok((Attempt::Wait { due: Some(due) }, calls));
            }
            let no = entry.no;
            put_waiting(tx, entry, &rate, here)?;
            calls.extend(call_next(tx, rate)?);
            let due = tx
                .get::<Entry>(&no)
                .and_then(|entry| entry.line)
                .and_then(|line| line.called);
            Ok((Attempt::Wait { due }, calls))
        }
    }
}

// ---------------------------------------------------------------------------
// The calls for a queue in another system
// ---------------------------------------------------------------------------

call! {
    /// A run joins the line in place of being queued.
    Write JoinLine { run: InvocationId, request: RateRequest } -> Vec<RateCall> = join_line
}

fn join_line(call: &JoinLine, tx: &mut Tx<'_>) -> RustvelloResult<Vec<RateCall>> {
    let run = Id::from(&call.run);
    if is_in_line(tx.app(), &run) {
        return Ok(Vec::new());
    }
    join(tx, run, &call.request, false)?;
    joined(tx, &call.request)
}

call! {
    /// Take a start for a run that a worker is about to claim.
    Write TakeStart { run: InvocationId, request: RateRequest } -> RateAnswer = take_start
}

fn take_start(call: &TakeStart, tx: &mut Tx<'_>) -> RustvelloResult<RateAnswer> {
    let run = Id::from(&call.run);
    cold::wake(tx, &run)?;
    if let Some(stat) = tx.get::<Stat>(&run) {
        let status = stat.status.status();
        if !can_start(status) {
            return Err(claim_refused(&call.run, status));
        }
    }
    let now = tx.now();
    let (attempt, calls) = attempt(tx, &run, &call.request, false)?;
    Ok(match attempt {
        Attempt::Start { since } => RateAnswer::Start {
            waited: since.map(|since| duration(now.saturating_sub(since))),
            calls,
        },
        Attempt::Wait { .. } => RateAnswer::Wait { calls },
    })
}

call! {
    /// A run left without a start.
    Write LeaveLine { run: InvocationId } -> Vec<RateCall> = leave_line
}

fn leave_line(call: &LeaveLine, tx: &mut Tx<'_>) -> RustvelloResult<Vec<RateCall>> {
    let mut calls = Vec::new();
    for entry in entries_of(tx.app(), &Id::from(&call.run)) {
        if entry.line.is_some() {
            calls.extend(remove(tx, &entry)?);
        }
    }
    Ok(calls)
}

// ---------------------------------------------------------------------------
// Maintenance
// ---------------------------------------------------------------------------

fn rate_key(at: &LineKey) -> RustvelloResult<RateKey> {
    let task = at
        .task
        .parse::<TaskId>()
        .map_err(|error| RustvelloError::Serialization {
            message: format!("task id {} of a rate limit: {error}", at.task),
        })?;
    Ok(RateKey::new(task, &*at.key))
}

call! {
    /// Keys that have a line, in order.
    Read RateLines { after: Option<RateKey>, limit: usize } -> Vec<RateKey> = lines
}

fn lines(call: &RateLines, tx: &mut Tx<'_>) -> RustvelloResult<Vec<RateKey>> {
    let from = call
        .after
        .as_ref()
        .map_or(Bound::Unbounded, |after| Bound::Excluded(after.into()));
    tx.app()
        .index()
        .queue
        .with_line
        .range((from, Bound::<LineKey>::Unbounded))
        .take(call.limit.min(RATE_MAINTENANCE_BATCH))
        .map(rate_key)
        .collect()
}

call! {
    /// Put one line right; without a policy, empty a batch of it.
    Write RepairLine { key: RateKey, policy: Option<RatePolicy> } -> Vec<RateCall> = repair_line
}

fn repair_line(call: &RepairLine, tx: &mut Tx<'_>) -> RustvelloResult<Vec<RateCall>> {
    let Some(mut rate) = tx.get::<Rate>(&LineKey::from(&call.key)) else {
        return Ok(Vec::new());
    };
    let now = tx.now();
    let mut called: Vec<Entry> = Vec::new();
    let mut waiting: Vec<Entry> = Vec::new();
    let app = tx.app();
    if let Some(line) = app.index().queue.lines.get(&rate.no) {
        called.extend(line.called.iter().filter_map(|(_, no)| app.get(no)));
        let front = line.waiting.iter().take(RATE_MAINTENANCE_BATCH);
        waiting.extend(front.filter_map(|(_, no)| app.get(no)));
    }
    called.sort_by_key(|entry| (entry.priority, entry.no));

    let mut calls = Vec::new();
    let Some(policy) = call.policy else {
        for mut entry in called
            .into_iter()
            .chain(waiting)
            .take(RATE_MAINTENANCE_BATCH)
        {
            if entry.is_here() {
                entry.line = None;
                entry.shown = shown_from(tx, entry.lang, entry.queue, now);
                tx.put(entry)?;
            } else {
                calls.push(call_of(tx.app(), &entry, now, now)?);
                tx.delete::<Entry>(&entry.no)?;
            }
        }
        save(tx, rate)?;
        return Ok(calls);
    };

    let is_over = |app: &App, entry: &Entry| {
        app.get::<Stat>(&entry.run)
            .is_none_or(|stat| !can_start(stat.status.status()))
    };
    let (ended, called): (Vec<Entry>, Vec<Entry>) = called
        .into_iter()
        .partition(|entry| is_over(tx.app(), entry));
    waiting.retain(|entry| is_over(tx.app(), entry));
    for entry in ended.into_iter().chain(waiting) {
        tx.delete::<Entry>(&entry.no)?;
    }

    set_policy(&mut rate, policy, now);
    let state = state(tx.app(), &rate);
    for (ahead, entry) in (0..).zip(called) {
        let due = state.due(policy, now, ahead);
        let at = entry.line.as_ref().and_then(|line| line.called);
        let is_late = at.is_none_or(|at| at > due);
        let again = if entry.is_here() {
            is_late && matches!(entry.shown, Shown::From(_))
        } else {
            // Or its queue entry got lost.
            is_late || at.is_some_and(|at| at.saturating_add(micros(RATE_CALL_LOST_AFTER)) <= now)
        };
        if again {
            calls.extend(call_run(tx, entry, due)?);
        }
    }
    calls.extend(call_next(tx, rate)?);
    Ok(calls)
}

call! {
    /// Delete keys that were not used for `idle` and have no line, and old counts
    /// of starts.
    Write ForgetIdleRates { idle: Duration, limit: usize } -> usize = forget_idle
}

fn forget_idle(call: &ForgetIdleRates, tx: &mut Tx<'_>) -> RustvelloResult<usize> {
    let limit = call.limit.min(RATE_MAINTENANCE_BATCH);
    let now = tx.now();
    let before = now.saturating_sub(micros(call.idle));
    let queue = &tx.app().index().queue;
    let idle: Vec<LineKey> = queue
        .idle
        .iter()
        .take_while(|(next_at, _)| *next_at <= before)
        .take(limit)
        .map(|(_, at)| at.clone())
        .collect();
    let old: Vec<(LineKey, i64)> = queue
        .starts_end
        .iter()
        .take_while(|(end, _, _)| *end <= now)
        .take(limit)
        .map(|(_, at, window)| (at.clone(), *window))
        .collect();
    for at in &idle {
        tx.delete::<Rate>(at)?;
    }
    for key in &old {
        tx.delete::<RateStarts>(key)?;
    }
    Ok(idle.len() + old.len())
}

// ---------------------------------------------------------------------------
// For people
// ---------------------------------------------------------------------------

fn view(app: &App, rate: &Rate, now: i64, with_starts: bool) -> RustvelloResult<RateLimitView> {
    let from = if with_starts {
        oldest_window_us(rate.policy, now)
    } else {
        window_start_us(rate.policy, now)
    };
    let row = RateRow {
        key: rate_key(&rate.at)?,
        label: rate.label.to_string(),
        policy: rate.policy,
        state: state(app, rate),
        counted: app
            .range::<RateStarts>((rate.at.clone(), from)..=(rate.at.clone(), i64::MAX))
            .map(|counted| (counted.window, counted.starts))
            .collect(),
    };
    Ok(RateLimitView::new(row, now, with_starts))
}

call! {
    /// One page of limits, the longest lines first.
    Read ListRates { query: RateLimitQuery } -> RateLimitPage = list_rates
}

fn list_rates(call: &ListRates, tx: &mut Tx<'_>) -> RustvelloResult<RateLimitPage> {
    let query = &call.query;
    let size = query.page_size();
    let app = tx.app();
    let queue = &app.index().queue;
    let keys: Vec<LineKey> = match &query.task_id {
        Some(task) => {
            let task: Arc<str> = Arc::from(task.to_string());
            queue
                .longest_of_task
                .range((Arc::clone(&task), Reverse(u64::MAX), Arc::from(""))..)
                .take_while(|(of, _, _)| *of == task)
                .skip(query.offset)
                .take(size + 1)
                .map(|(task, _, key)| LineKey {
                    task: Arc::clone(task),
                    key: Arc::clone(key),
                })
                .collect()
        }
        None => queue
            .longest
            .iter()
            .skip(query.offset)
            .take(size + 1)
            .map(|(_, at)| at.clone())
            .collect(),
    };
    let rates = keys
        .iter()
        .filter_map(|at| app.get::<Rate>(at))
        .map(|rate| view(app, &rate, tx.now(), false))
        .collect::<RustvelloResult<Vec<_>>>()?;
    Ok(RateLimitPage::new(rates, size))
}

call! {
    /// One limit with its last starts.
    Read GetRate { key: RateKey } -> Option<RateLimitView> = get_rate
}

fn get_rate(call: &GetRate, tx: &mut Tx<'_>) -> RustvelloResult<Option<RateLimitView>> {
    let app = tx.app();
    app.get::<Rate>(&LineKey::from(&call.key))
        .map(|rate| view(app, &rate, tx.now(), true))
        .transpose()
}

call! {
    /// Those of the runs that are in a line.
    Read RateWaits { runs: Vec<InvocationId> } -> Vec<RateWait> = rate_waits
}

fn rate_waits(call: &RateWaits, tx: &mut Tx<'_>) -> RustvelloResult<Vec<RateWait>> {
    let app = tx.app();
    let mut waits = Vec::new();
    for run in &call.runs {
        let entries = entries_of(app, &Id::from(run));
        let Some(line) = entries.into_iter().find_map(|entry| entry.line) else {
            continue;
        };
        let rate = by_number(app, line.rate)?;
        let wait = RateWait::new(
            run.clone(),
            rate_key(&rate.at)?,
            rate.policy,
            time(line.since),
            line.called.map(time),
        );
        waits.push(wait.with_label(&*rate.label));
    }
    Ok(waits)
}

call! {
    /// Runs in line per task, most first.
    Read RatedTasks { limit: usize } -> Vec<(TaskId, u64)> = rated_tasks
}

fn rated_tasks(call: &RatedTasks, tx: &mut Tx<'_>) -> RustvelloResult<Vec<(TaskId, u64)>> {
    let tasks: BTreeSet<(Reverse<u64>, Arc<str>)> = tx
        .app()
        .index()
        .queue
        .line_of_task
        .iter()
        .map(|(task, runs)| (Reverse(*runs), Arc::clone(task)))
        .collect();
    tasks
        .into_iter()
        .take(call.limit)
        .map(|(Reverse(runs), task)| {
            let key = rate_key(&LineKey {
                task,
                key: Arc::from(""),
            })?;
            Ok((key.task_id, runs))
        })
        .collect()
}

call! {
    /// Move the times of a key into the past, for tests.
    Write AgeRate { key: RateKey, by: Duration } -> () = age_rate
}

fn age_rate(call: &AgeRate, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let Some(mut rate) = tx.get::<Rate>(&LineKey::from(&call.key)) else {
        return Ok(());
    };
    let by = micros(call.by);
    let app = tx.app();
    let line = app.index().queue.lines.get(&rate.no);
    let numbers = line.into_iter().flat_map(|line| {
        let called = line.called.iter().map(|(_, no)| *no);
        called.chain(line.waiting.iter().map(|(_, no)| *no))
    });
    let entries: Vec<Entry> = numbers.filter_map(|no| app.get(&no)).collect();
    rate.next_at -= by;
    tx.put(rate)?;
    for mut entry in entries {
        if let Some(line) = &mut entry.line {
            line.since -= by;
            line.called = line.called.map(|due| due - by);
        }
        entry.shown = match entry.shown {
            Shown::From(due) => shown_from(tx, entry.lang, entry.queue, due - by),
            Shown::Leased(until) => Shown::Leased(until - by),
            other => other,
        };
        tx.put(entry)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// The adapter
// ---------------------------------------------------------------------------

/// The rate limits of an app, outside the claim.
pub struct CellerRates {
    link: Link,
}

impl CellerRates {
    pub fn new(link: Link) -> Self {
        Self { link }
    }
}

#[async_trait]
impl RateLimitStore for CellerRates {
    async fn join_line(
        &self,
        invocation_id: &InvocationId,
        request: &RateRequest,
    ) -> RustvelloResult<Vec<RateCall>> {
        let (run, request) = (invocation_id.clone(), request.clone());
        self.link.call(JoinLine { run, request }).await
    }

    async fn take_start(
        &self,
        invocation_id: &InvocationId,
        request: &RateRequest,
    ) -> RustvelloResult<RateAnswer> {
        let (run, request) = (invocation_id.clone(), request.clone());
        self.link.call(TakeStart { run, request }).await
    }

    async fn leave_line(&self, invocation_id: &InvocationId) -> RustvelloResult<Vec<RateCall>> {
        let run = invocation_id.clone();
        self.link.call(LeaveLine { run }).await
    }

    async fn lines(&self, after: Option<&RateKey>, limit: usize) -> RustvelloResult<Vec<RateKey>> {
        let after = after.cloned();
        self.link.call(RateLines { after, limit }).await
    }

    async fn repair_line(
        &self,
        key: &RateKey,
        policy: Option<RatePolicy>,
    ) -> RustvelloResult<Vec<RateCall>> {
        let key = key.clone();
        self.link.call(RepairLine { key, policy }).await
    }

    async fn forget_idle(&self, idle: Duration, limit: usize) -> RustvelloResult<usize> {
        self.link.call(ForgetIdleRates { idle, limit }).await
    }

    async fn list_rate_limits(&self, query: &RateLimitQuery) -> RustvelloResult<RateLimitPage> {
        let query = query.clone();
        self.link.call(ListRates { query }).await
    }

    async fn get_rate_limit(&self, key: &RateKey) -> RustvelloResult<Option<RateLimitView>> {
        let key = key.clone();
        self.link.call(GetRate { key }).await
    }

    async fn rate_waits(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<RateWait>> {
        let runs = ids.to_vec();
        self.link.call(RateWaits { runs }).await
    }

    async fn waiting_by_task(&self, limit: usize) -> RustvelloResult<Vec<(TaskId, u64)>> {
        self.link.call(RatedTasks { limit }).await
    }

    async fn age_for_testing(&self, key: &RateKey, by: Duration) -> RustvelloResult<()> {
        let key = key.clone();
        self.link.call(AgeRate { key, by }).await
    }
}
