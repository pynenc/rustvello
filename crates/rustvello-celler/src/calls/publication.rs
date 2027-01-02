//! The steps of a run in one change each: submit, take, start, end, wake.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::DateTime;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::execution::IDENTITY_KEY;
use rustvello_core::history_note::HistoryNote;
use rustvello_core::invocation::SavedOn;
use rustvello_core::observability::allocate_execution_trace_context;
use rustvello_core::orchestrator::{claim_refused, require_not_started, MAX_WAKES_PER_KEY};
use rustvello_core::publication::{
    PublicationChange, PublicationDomain, PublicationRoute, RuntimePublication,
    SubmissionPublication, SuspendPublication,
};
use rustvello_core::rate::{RateRequest, RatedClaim};
use rustvello_core::suspension::{signal_key, SignalOutcome, Waiting, WAITING_KEY};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{ExecutionAttemptIdentity, InvocationDTO, TraceContextCarrier};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};
use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::Xxh3;

use crate::body::encode_arguments;
use crate::call;
use crate::call::Entry as Listed;
use crate::calls::broker::{dequeue, enqueue, entries_of, micros, shown_from, way, Way, SLICE};
use crate::calls::cold;
use crate::calls::limits::{loosen, park, release, reserve, reserve_next};
use crate::calls::rate::{attempt, duration, join, joined, Attempt};
use crate::calls::removed::is_removed;
use crate::calls::shared::{
    flow_data, record, save_call, save_error, save_flow_data, save_flow_run, save_result, save_run,
    save_runner,
};
use crate::calls::status::{draw, holds, next, note, save, status_of, Start};
use crate::id::{time, Id, Sym};
use crate::rows::queue::{lang, Entry, Prio, Shown};
use crate::rows::work::{pairs, whole, Parked, Place, Worker};
use crate::rows::{
    CallKey, Fault, FlowData, FlowRun, Hist, NameKind, Outcome, Run, RunnerInfo, Stat,
};
use crate::state::{task_text, App};
use crate::tx::Tx;
use crate::Link;

pub(crate) const CALLS: &[Listed] = &[
    Listed::of::<Submit>(),
    Listed::of::<Claim>(),
    Listed::of::<ClaimRated>(),
    Listed::of::<ClaimAndBegin>(),
    Listed::of::<BeginExecution>(),
    Listed::of::<Change>(),
    Listed::of::<WakeParked>(),
    Listed::of::<SendSignal>(),
];

/// A part of a call that holds a user's data: never printed.
#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct Private<T>(pub(super) T);

impl<T> fmt::Debug for Private<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("..")
    }
}

fn configuration(message: &str) -> RustvelloError {
    RustvelloError::Configuration {
        message: message.to_owned(),
    }
}

fn check_route(route: &PublicationRoute) -> RustvelloResult<()> {
    if route.queue.is_empty() || !route.priority.is_finite() {
        return Err(configuration(
            "publication requires a nonempty queue and finite priority",
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Submit
// ---------------------------------------------------------------------------

/// Everything a repeated submission has to bring again. Part of the format:
/// another hash would refuse repeats of older submissions.
fn submission_hash(submission: &SubmissionPublication) -> u128 {
    let mut hash = Xxh3::new();
    let mut add = |part: &[u8]| {
        hash.update(&(part.len() as u64).to_le_bytes());
        hash.update(part);
    };
    let mut maybe = |part: Option<&[u8]>| match part {
        Some(part) => {
            add(&[1]);
            add(part);
        }
        None => add(&[0]),
    };
    let run = &submission.invocation;
    let call = &submission.call;
    maybe(Some(task_text(&call.task_id).as_bytes()));
    maybe(Some(call.call_id.args_id.as_bytes()));
    maybe(Some(&encode_arguments(&call.serialized_arguments)));
    maybe(
        run.parent_invocation_id
            .as_ref()
            .map(|id| id.as_str().as_bytes()),
    );
    let flow = run.workflow.as_ref();
    maybe(flow.map(|flow| flow.workflow_id.as_str().as_bytes()));
    maybe(
        flow.map(|flow| task_text(&flow.workflow_type))
            .as_deref()
            .map(str::as_bytes),
    );
    maybe(flow.and_then(|flow| Some(flow.parent_id.as_ref()?.as_str().as_bytes())));
    maybe(
        flow.map(|flow| flow.depth.to_le_bytes())
            .as_ref()
            .map(|depth| &depth[..]),
    );
    maybe(run.trace_context.traceparent.as_deref().map(str::as_bytes));
    maybe(run.trace_context.tracestate.as_deref().map(str::as_bytes));
    maybe(Some(submission.route.queue.as_bytes()));
    maybe(Some(&submission.route.priority.to_bits().to_le_bytes()));
    maybe(Some(&[u8::from(submission.workflow_root)]));
    maybe(
        submission
            .cc_arguments
            .as_ref()
            .map(encode_arguments)
            .as_deref(),
    );
    hash.digest128()
}

call! {
    /// Store new runs and queue them, all or none; for each whether it is new.
    Submit Submit { runs: Vec<(u128, Private<SubmissionPublication>)> } -> Vec<bool> = submit,
    brings = submitted, from_outside = is_from_outside
}

fn submitted(call: &Submit) -> usize {
    call.runs.len()
}

/// A run that another one submits names its parent. What a worker submits beside
/// that, like the last task of a join or the run of a trigger, comes under the id
/// of a worker that sends signs of life.
fn is_from_outside(call: &Submit, app: Option<&App>) -> bool {
    let is_worker = |runner: &RunnerId| app.is_some_and(|app| app.has::<Worker>(&Id::from(runner)));
    !call.runs.iter().any(|(_, Private(submission))| {
        submission.invocation.parent_invocation_id.is_some() || is_worker(&submission.runner_id)
    })
}

fn submit(call: &Submit, tx: &mut Tx<'_>) -> RustvelloResult<Vec<bool>> {
    let mut lines: BTreeMap<(String, &str), &RateRequest> = BTreeMap::new();
    let mut created = Vec::with_capacity(call.runs.len());
    for (hash, Private(submission)) in &call.runs {
        let is_new = submit_one(tx, submission, *hash)?;
        if let (Some(rate), true) = (&submission.rate, is_new) {
            let key = (rate.key.task_id.to_string(), rate.key.key.as_str());
            lines.entry(key).or_insert(rate);
        }
        created.push(is_new);
    }
    // Once per key, however many runs joined.
    for rate in lines.into_values() {
        joined(tx, rate)?;
    }
    Ok(created)
}

/// The submission of a run that came from another database, where nothing tells the hash
/// of its own. Stored with these runs, so it never changes.
pub(crate) const IMPORTED: u128 = 0;

/// Whether an imported run is the one that is submitted again. Its lineage is its parent.
fn is_again(app: &App, stored: &Run, run: &InvocationDTO) -> bool {
    app.task_sym(&run.task_id) == Some(stored.task)
        && stored.call == CallKey::new(stored.task, &run.call_id)
        && stored.parent == run.parent_invocation_id.as_ref().map(Id::from)
}

fn submit_one(
    tx: &mut Tx<'_>,
    submission: &SubmissionPublication,
    hash: u128,
) -> RustvelloResult<bool> {
    check_route(&submission.route)?;
    let run = &submission.invocation;
    if run.task_id != submission.call.task_id || run.call_id != submission.call.call_id {
        return Err(configuration("invocation and call identities differ"));
    }
    let id = Id::from(&run.invocation_id);
    let in_file = cold::peek(tx, &id)?;
    let stored = match &in_file {
        Some(run) => run.get::<Run>(),
        None => tx.get::<Run>(&id),
    };
    if let Some(stored) = stored {
        let has_status = match &in_file {
            Some(run) => run.stat().is_some(),
            None => tx.has::<Stat>(&id),
        };
        return match stored.submission {
            None => Err(configuration(
                "submission ID belongs to a legacy invocation; use a fresh ID",
            )),
            Some(_) if !has_status => Err(removed()),
            Some(IMPORTED) if is_again(tx.app(), &stored, run) => Ok(false),
            Some(first) if first != hash => Err(configuration(
                "submission ID already accepted with different content or lineage",
            )),
            Some(_) => Ok(false),
        };
    }
    if in_file.is_some() || is_occupied(tx.app(), &id) || is_removed(tx.app(), &id) {
        return Err(removed());
    }

    let mut run = run.clone();
    run.status = InvocationStatus::Registered;
    run.created_at = tx.now_utc();
    run.updated_at = run.created_at;
    let key = save_call(tx, &submission.call)?;
    let (task, call) = (key.task, key.short());
    save_run(tx, &run, key, Some(hash))?;
    if let (true, Some(flow)) = (submission.workflow_root, &run.workflow) {
        save_flow_run(tx, flow)?;
    }
    if let Some(runner) = &submission.runner_context {
        if !tx.has::<RunnerInfo>(&Id::new(&runner.runner_id)) {
            save_runner(tx, runner)?;
        }
    }
    let runner = Id::from(&submission.runner_id);
    let stat = Stat {
        id: id.clone(),
        status: InvocationStatus::Registered.into(),
        since: tx.now(),
        runner: Some(runner.clone()),
        task,
        call,
        retries: 0,
        purge_at: None,
        held: tx.store_now(),
        start: 0,
        created: tx.now(),
        args: None,
    };
    note(tx, &stat, &runner, submission.message())?;
    tx.put(stat)?;
    if let Some(arguments) = &submission.cc_arguments {
        reserve(tx, &id, task, pairs(arguments))?;
    }
    if let Some(rate) = &submission.rate {
        check_route(&rate.route)?;
        join(tx, id, rate, true)?;
    } else {
        let route = &submission.route;
        let way = way(tx, Some(&run.task_id), &route.queue, route.priority)?;
        enqueue(tx, id, way, None)?;
    }
    Ok(true)
}

fn removed() -> RustvelloError {
    configuration("submission ID was removed; use a fresh ID")
}

/// Whether anything is stored under an id that has no run.
fn is_occupied(app: &App, id: &Id) -> bool {
    app.has::<Stat>(id)
        || app.has::<Outcome>(id)
        || app.has::<Fault>(id)
        || app.has::<FlowRun>(id)
        || app
            .next_key::<Hist>(&(id.clone(), 0))
            .is_some_and(|(run, _)| run == id)
        || app
            .next_key::<FlowData>(&(id.clone(), Arc::from("")))
            .is_some_and(|(flow, _)| flow == id)
}

// ---------------------------------------------------------------------------
// Queue, places, parked runs
// ---------------------------------------------------------------------------

/// Queue a run again: whatever entry it had is gone.
fn publish(
    tx: &mut Tx<'_>,
    run: &Id,
    task: Sym,
    route: &PublicationRoute,
    delay: Option<Duration>,
) -> RustvelloResult<()> {
    check_route(route)?;
    dequeue(tx, run)?;
    let way = Way {
        task: Some(task),
        lang: lang(tx.app().task(task)?.language()),
        queue: tx.sym(NameKind::Queue, &route.queue)?,
        priority: Prio::new(route.priority),
    };
    enqueue(tx, run.clone(), way, delay)
}

/// A task with more parked keys than this wakes only the key of the place that
/// was given back; maintenance looks at all of them.
const FEW_KEYS: usize = 16;

/// A place with these arguments may be free: wake runs that wait for it.
fn wake_after(tx: &mut Tx<'_>, task: Sym, freed: u128, runner: &Id) -> RustvelloResult<()> {
    let parked = &tx.app().index().work;
    let mut keys: Vec<Arc<str>> = keys_after(parked, task, None).take(FEW_KEYS + 1).collect();
    if keys.len() > FEW_KEYS {
        keys = parked
            .parked_with
            .range((task, freed, Arc::from(""))..)
            .take_while(|((of, with, _), _)| (*of, *with) == (task, freed))
            .map(|((_, _, key), _)| Arc::clone(key))
            .collect();
    }
    for key in keys {
        wake_key(tx, task, &key, runner)?;
    }
    Ok(())
}

fn keys_after<'a>(
    work: &'a crate::rows::work::WorkIndex,
    task: Sym,
    after: Option<&str>,
) -> impl Iterator<Item = Arc<str>> + 'a {
    use std::ops::Bound;
    let from = after.map_or(Bound::Included((task, Arc::from(""))), |after| {
        Bound::Excluded((task, Arc::from(after)))
    });
    work.parked_keys
        .range((from, Bound::Unbounded))
        .take_while(move |((of, _), _)| *of == task)
        .map(|((_, key), _)| Arc::clone(key))
}

/// Give the free places of a key to its oldest parked runs and queue them.
fn wake_key(
    tx: &mut Tx<'_>,
    task: Sym,
    key: &Arc<str>,
    runner: &Id,
) -> RustvelloResult<Vec<InvocationId>> {
    let mut woken = Vec::new();
    for _ in 0..MAX_WAKES_PER_KEY {
        let Some(parked) = reserve_next(tx, task, key)? else {
            break;
        };
        let old = status_of(tx, &Id::from(&parked.invocation_id))?;
        let new = next(tx, &old, InvocationStatus::Rerouted, Some(runner))?;
        note(tx, &new, runner, None)?;
        save(tx, &old, new)?;
        let route = PublicationRoute {
            queue: parked.queue,
            priority: parked.priority,
        };
        publish(tx, &old.id, task, &route, None)?;
        woken.push(parked.invocation_id);
    }
    Ok(woken)
}

/// Woken runs, and the key to go on after.
type Woken = (Vec<InvocationId>, Option<String>);

call! {
    /// Wake parked runs of a task whose key has a free place, a slice at a time.
    Write WakeParked { task: TaskId, runner: RunnerId, after: Option<String> } -> Woken = wake_parked
}

fn wake_parked(call: &WakeParked, tx: &mut Tx<'_>) -> RustvelloResult<Woken> {
    let mut woken = Vec::new();
    let Some(task) = tx.app().task_sym(&call.task) else {
        return Ok((woken, None));
    };
    let runner = Id::from(&call.runner);
    let work = &tx.app().index().work;
    let keys: Vec<Arc<str>> = keys_after(work, task, call.after.as_deref())
        .take(SLICE)
        .collect();
    let mut next = keys.last().filter(|_| keys.len() == SLICE).cloned();
    for key in keys {
        woken.extend(wake_key(tx, task, &key, &runner)?);
        if woken.len() >= SLICE {
            next = Some(key);
            break;
        }
    }
    Ok((woken, next.map(|key| key.to_string())))
}

// ---------------------------------------------------------------------------
// Take a run
// ---------------------------------------------------------------------------

/// Whether a worker may take the run. With a delivery, a retry only while its
/// entry is still queued: a later retry has its own entry and its own delay.
fn check_claim(
    tx: &mut Tx<'_>,
    run: &InvocationId,
    old: &Stat,
    delivery: Option<i64>,
) -> RustvelloResult<()> {
    tx.takes(run);
    let status = old.status.status();
    let Some(delivery) = delivery else {
        return require_not_started(run, status);
    };
    let is_queued = || {
        tx.get::<Entry>(&Entry::no_of(delivery))
            .is_some_and(|entry| entry.run == old.id)
    };
    if status == InvocationStatus::Retry && !is_queued() {
        return Err(claim_refused(run, status));
    }
    Ok(())
}

call! {
    /// Take a run: with the number of its delivery, or past its queue if no worker
    /// has started it.
    Write Claim {
        run: InvocationId,
        runner: RunnerId,
        delivery: Option<i64>,
    } -> InvocationStatusRecord = claim
}

fn claim(call: &Claim, tx: &mut Tx<'_>) -> RustvelloResult<InvocationStatusRecord> {
    let old = status_of(tx, &Id::from(&call.run))?;
    check_claim(tx, &call.run, &old, call.delivery)?;
    let runner = Id::from(&call.runner);
    let new = next(tx, &old, InvocationStatus::Pending, Some(&runner))?;
    let answer = record(&new);
    note(tx, &new, &runner, None)?;
    save(tx, &old, new)?;
    Ok(answer)
}

call! {
    /// Take a run of a task with a rate limit, or leave it in the line.
    Write ClaimRated {
        run: InvocationId,
        runner: RunnerId,
        delivery: Option<i64>,
        request: RateRequest,
    } -> RatedClaim = claim_rated
}

fn claim_rated(call: &ClaimRated, tx: &mut Tx<'_>) -> RustvelloResult<RatedClaim> {
    let old = status_of(tx, &Id::from(&call.run))?;
    check_claim(tx, &call.run, &old, call.delivery)?;
    let runner = Id::from(&call.runner);
    let new = next(tx, &old, InvocationStatus::Pending, Some(&runner))?;
    let since = match attempt(tx, &old.id, &call.request, true)?.0 {
        Attempt::Wait { due } => return Ok(RatedClaim::waiting(due.map(time))),
        Attempt::Start { since } => since,
    };
    let answer = record(&new);
    let message = since.map(|since| call.request.waited_message(time(since)));
    note(tx, &new, &runner, message)?;
    save(tx, &old, new)?;
    let waited = since.map(|since| duration(tx.now().saturating_sub(since)));
    Ok(RatedClaim::started(answer, waited))
}

// ---------------------------------------------------------------------------
// Execute
// ---------------------------------------------------------------------------

fn always<C>(_: &C) -> bool {
    true
}

call! {
    /// The identity of the attempt that starts now. `fresh` is a trace context the
    /// client made for it: a repeat brings the same one and gets the same answer.
    Write BeginExecution {
        run: InvocationId,
        runner: RunnerId,
        retries: u32,
        incoming: TraceContextCarrier,
        fresh: TraceContextCarrier,
    } -> ExecutionAttemptIdentity = begin_execution, starts = always
}

fn begin_execution(
    call: &BeginExecution,
    tx: &mut Tx<'_>,
) -> RustvelloResult<ExecutionAttemptIdentity> {
    let id = Id::from(&call.run);
    let old = status_of(tx, &id)?;
    if old.status != InvocationStatus::Running.into()
        || old.runner.as_ref() != Some(&Id::from(&call.runner))
    {
        return Err(configuration(
            "execution identity requires current Running ownership",
        ));
    }
    identity(tx, id, call.retries, &call.incoming, &call.fresh)
}

/// Store and answer the identity of the attempt with the trace context `fresh`.
fn identity(
    tx: &mut Tx<'_>,
    id: Id,
    retries: u32,
    incoming: &TraceContextCarrier,
    fresh: &TraceContextCarrier,
) -> RustvelloResult<ExecutionAttemptIdentity> {
    let previous = flow_data(tx, &id, IDENTITY_KEY)?
        .map(|stored| {
            let json = stored
                .as_inline()
                .ok_or_else(|| configuration("invalid persisted execution identity"))?;
            serde_json::from_str::<ExecutionAttemptIdentity>(json)
                .map_err(|error| configuration(&error.to_string()))
        })
        .transpose()?;
    if let Some(previous) = &previous {
        let span = |trace: &TraceContextCarrier| {
            let parent = trace.traceparent.as_deref()?;
            Some(parent.split('-').nth(2)?.to_owned())
        };
        let last = span(&previous.execution_trace_context);
        if last.is_some() && last == span(fresh) {
            return Ok(previous.clone());
        }
    }
    let attempt = match &previous {
        None => retries,
        Some(previous) => previous
            .attempt
            .checked_add(1)
            .ok_or_else(|| RustvelloError::state_backend("execution attempt counter exhausted"))?
            .max(retries),
    };
    let trace = match &previous {
        // Attempts without a parent share the trace of the first one.
        Some(previous) if incoming.is_empty() => {
            same_trace(&previous.execution_trace_context, fresh)
        }
        _ => fresh.clone(),
    };
    let identity = ExecutionAttemptIdentity {
        attempt,
        execution_trace_context: trace,
        previous_attempt_trace_context: previous
            .map(|previous| previous.execution_trace_context)
            .unwrap_or_default(),
    };
    let json =
        serde_json::to_string(&identity).map_err(|error| configuration(&error.to_string()))?;
    save_flow_data(tx, id, IDENTITY_KEY, &Payload::Inline(json))?;
    Ok(identity)
}

type Begun = (InvocationStatusRecord, ExecutionAttemptIdentity);

call! {
    /// Take a delivered run and start it: [`Claim`], [`Start`] and [`BeginExecution`] in
    /// one step. A repeat with the same `start` and `fresh` gets the same yes.
    Write ClaimAndBegin {
        run: InvocationId,
        runner: RunnerId,
        delivery: i64,
        /// As in [`Start`].
        start: u32,
        retries: u32,
        incoming: TraceContextCarrier,
        fresh: TraceContextCarrier,
    } -> Begun = claim_and_begin, starts = always
}

fn claim_and_begin(call: &ClaimAndBegin, tx: &mut Tx<'_>) -> RustvelloResult<Begun> {
    let old = status_of(tx, &Id::from(&call.run))?;
    let runner = Id::from(&call.runner);
    let answer = if holds(&old, &runner, call.start) {
        record(&old)
    } else {
        check_claim(tx, &call.run, &old, Some(call.delivery))?;
        let pending = next(tx, &old, InvocationStatus::Pending, Some(&runner))?;
        let mut new = next(tx, &pending, InvocationStatus::Running, Some(&runner))?;
        new.start = call.start;
        note(tx, &pending, &runner, None)?;
        note(tx, &new, &runner, None)?;
        let answer = record(&new);
        save(tx, &old, new)?;
        answer
    };
    let identity = identity(tx, old.id, call.retries, &call.incoming, &call.fresh)?;
    Ok((answer, identity))
}

/// The new span of `fresh` in the trace of `parent`. A `traceparent` is version,
/// trace, span and flags.
fn same_trace(parent: &TraceContextCarrier, fresh: &TraceContextCarrier) -> TraceContextCarrier {
    let parts = |trace: &TraceContextCarrier| -> Option<[String; 4]> {
        let text = trace.traceparent.as_deref()?;
        let parts: Vec<String> = text.split('-').map(str::to_owned).collect();
        parts.try_into().ok()
    };
    let (Some([_, trace, _, flags]), Some([version, _, span, _])) = (parts(parent), parts(fresh))
    else {
        return fresh.clone();
    };
    TraceContextCarrier {
        traceparent: Some(format!("{version}-{trace}-{span}-{flags}")),
        tracestate: parent.tracestate.clone(),
    }
}

// ---------------------------------------------------------------------------
// Change a run
// ---------------------------------------------------------------------------

call! {
    /// Change a run with all that belongs to it. `None`: there is nothing to
    /// recover any more.
    Write Change {
        run: InvocationId,
        runner: RunnerId,
        change: Private<PublicationChange>,
        auto_purge: bool,
    } -> Option<InvocationStatusRecord> = change
}

fn change(call: &Change, tx: &mut Tx<'_>) -> RustvelloResult<Option<InvocationStatusRecord>> {
    // A run that its limit refuses was never claimed.
    tx.takes(&call.run);
    let id = Id::from(&call.run);
    let runner = Id::from(&call.runner);
    let mut old = status_of(tx, &id)?;
    let was_parked = old.status == InvocationStatus::ConcurrencyControlled.into();
    let change = &call.change.0;

    if let PublicationChange::Park(parked) = change {
        let to = InvocationStatus::ConcurrencyControlled;
        let new = next(tx, &old, to, Some(&runner))?;
        let answer = record(&new);
        note(tx, &new, &runner, None)?;
        save(tx, &old, new)?;
        // One it has since its submission: others may wait for it.
        loosen(tx, &id)?;
        park(tx, parked)?;
        // A place freed between the refusal and this step wakes nobody else.
        let task = tx.task(&parked.task_id)?;
        wake_after(tx, task, whole(&pairs(&parked.cc_args)), &runner)?;
        return Ok(Some(answer));
    }

    if let PublicationChange::Recover {
        status,
        stale_after_seconds,
        ..
    }
    | PublicationChange::GiveUp {
        status,
        stale_after_seconds,
        ..
    } = change
    {
        let expected = match status {
            InvocationStatus::PendingRecovery => InvocationStatus::Pending,
            InvocationStatus::RunningRecovery => InvocationStatus::Running,
            _ => return Err(configuration("invalid recovery status")),
        };
        if old.status != expected.into() {
            return Ok(None);
        }
        if last_sign(tx.app(), &old) >= seconds_ago(tx, *stale_after_seconds) {
            return Ok(None);
        }
        let new = next(tx, &old, *status, Some(&runner))?;
        note(tx, &new, &runner, None)?;
        save(tx, &old, new.clone())?;
        old = new;
    }

    let (route, delay) = match change {
        PublicationChange::Recover { route, .. }
        | PublicationChange::Retry { route, .. }
        | PublicationChange::Reroute(route) => (Some(route), None),
        PublicationChange::DelayedRetry { route, delay, .. } => (Some(route), Some(*delay)),
        PublicationChange::Suspend(SuspendPublication {
            route,
            delay,
            signal_key,
            ..
        }) => {
            let is_signalled = signal_key
                .as_ref()
                .is_some_and(|key| tx.has::<FlowData>(&(id.clone(), Arc::from(key.as_str()))));
            (Some(route), (!is_signalled).then_some(*delay))
        }
        _ => (None, None),
    };
    let status = match change {
        PublicationChange::Status(status) => *status,
        PublicationChange::Retry { .. }
        | PublicationChange::DelayedRetry { .. }
        | PublicationChange::Suspend(_) => InvocationStatus::Retry,
        PublicationChange::Success(_) => InvocationStatus::Success,
        PublicationChange::Failure(_) | PublicationChange::GiveUp { .. } => {
            InvocationStatus::Failed
        }
        _ => InvocationStatus::Rerouted,
    };
    let ends = matches!(
        change,
        PublicationChange::Success(_) | PublicationChange::Failure(_)
    );
    if ends
        && (old.status != InvocationStatus::Running.into() || old.runner.as_ref() != Some(&runner))
    {
        return Err(RustvelloError::OwnershipViolation {
            invocation_id: call.run.clone(),
            from_status: old.status.status(),
            to_status: status,
            current_owner: old
                .runner
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
            attempted_owner: runner.to_string(),
            reason: "completion payload requires current Running ownership".to_owned(),
        });
    }

    // Checked before anything is written.
    let mut new = next(tx, &old, status, Some(&runner))?;
    let answer = record(&new);
    match change {
        PublicationChange::Suspend(suspend) => {
            save_flow_data(tx, id.clone(), WAITING_KEY, &suspend.waiting)?;
        }
        PublicationChange::Retry { .. } | PublicationChange::DelayedRetry { .. } => {
            new.retries = new.retries.saturating_add(1);
        }
        PublicationChange::Success(result) => save_result(tx, id.clone(), result)?,
        PublicationChange::Failure(error) | PublicationChange::GiveUp { error, .. } => {
            save_error(tx, id.clone(), error)?;
        }
        _ => {}
    }
    if status.is_terminal() && call.auto_purge {
        new.purge_at = Some(new.since);
    }
    note(tx, &new, &runner, message(tx, change))?;
    save(tx, &old, new)?;
    if let Some(route) = route {
        publish(tx, &id, old.task, route, delay)?;
    }
    if was_parked {
        tx.delete::<Parked>(&id)?;
    }
    if status.is_terminal() {
        release(tx, &id)?;
    }
    if route.is_some() || status.is_terminal() {
        if let Some(place) = tx.get::<Place>(&id) {
            tx.delete::<Place>(&id)?;
            // The oldest parked run gets it in the same step.
            wake_after(tx, old.task, whole(&place.pairs), &runner)?;
        }
    } else {
        loosen(tx, &id)?;
    }
    Ok(Some(answer))
}

/// [`PublicationChange::message`] on the time of the frame.
fn message(tx: &Tx<'_>, change: &PublicationChange) -> Option<String> {
    let PublicationChange::DelayedRetry { delay, error, .. } = change else {
        return change.message();
    };
    let at = tx.now().saturating_add(micros(*delay));
    let at = DateTime::from_timestamp_micros(at);
    Some(HistoryNote::next_attempt(at, error.as_ref()).to_string())
}

/// Store time of the last sign that the run is in good hands: when it became
/// pending or started, or a later sign of life of the worker that runs it.
pub(crate) fn last_sign(app: &App, stat: &Stat) -> i64 {
    let is_running = stat.status == InvocationStatus::Running.into();
    let worker = stat.runner.as_ref().filter(|_| is_running);
    // One that was silent for long, or has no sign of life yet, has just started it.
    worker
        .and_then(|worker| app.get::<Worker>(worker))
        .map_or(stat.held, |worker| worker.beat.max(stat.held))
}

/// This many seconds ago in store time.
pub(crate) fn seconds_ago(tx: &Tx<'_>, seconds: u64) -> i64 {
    tx.store_now()
        .saturating_sub(micros(Duration::from_secs(seconds)))
}

call! {
    /// Store a signal of a workflow, and let one that waits for it run now.
    Write SendSignal {
        run: InvocationId,
        name: String,
        value: Payload,
    } -> SignalOutcome = send_signal
}

fn send_signal(call: &SendSignal, tx: &mut Tx<'_>) -> RustvelloResult<SignalOutcome> {
    let id = Id::from(&call.run);
    if cold::is_over(tx, &id)? {
        return Ok(SignalOutcome::Finished);
    }
    let status = status_of(tx, &id)?.status.status();
    if status.is_terminal() {
        return Ok(SignalOutcome::Finished);
    }
    let key = signal_key(&call.name);
    if tx.has::<FlowData>(&(id.clone(), Arc::from(key.as_str()))) {
        return Ok(SignalOutcome::AlreadySent);
    }
    save_flow_data(tx, id.clone(), &key, &call.value)?;
    if status != InvocationStatus::Retry {
        return Ok(SignalOutcome::Accepted);
    }
    let identity = flow_data(tx, &id, IDENTITY_KEY)?;
    let waiting = flow_data(tx, &id, WAITING_KEY)?;
    let waits = Waiting::current(status, identity.as_ref(), waiting.as_ref())?
        .is_some_and(|waiting| waiting.is_for_signal(&call.name));
    if waits {
        for entry in entries_of(tx.app(), &id) {
            // One in the line of a rate limit keeps its turn.
            if matches!(entry.shown, Shown::From(_)) && entry.line.is_none() {
                let now = tx.now();
                let shown = shown_from(tx, entry.lang, entry.queue, now);
                tx.put(Entry { shown, ..entry })?;
            }
        }
    }
    Ok(SignalOutcome::Accepted)
}

// ---------------------------------------------------------------------------
// The adapter
// ---------------------------------------------------------------------------

/// The one-step changes of an app.
pub struct CellerPublication {
    link: Link,
}

impl CellerPublication {
    pub fn new(link: Link) -> Self {
        Self { link }
    }
}

#[async_trait]
impl RuntimePublication for CellerPublication {
    fn domain(&self) -> PublicationDomain {
        self.link.domain()
    }

    fn needs_own_queue(&self) -> bool {
        false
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
        let (mut woken, mut after) = (Vec::new(), None);
        loop {
            let call = WakeParked {
                task: task_id.clone(),
                runner: runner_id.clone(),
                after,
            };
            let (runs, next) = self.link.call(call).await?;
            woken.extend(runs);
            after = next;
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
        self.link
            .call(SendSignal {
                run: workflow_id.clone(),
                name: name.to_owned(),
                value: value.clone(),
            })
            .await
    }

    async fn claim_not_started(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        let call = Claim {
            run: invocation_id.clone(),
            runner: runner_id.clone(),
            delivery: None,
        };
        self.link.call(call).await.map(Some)
    }

    async fn claim_delivered(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        entry: i64,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        let call = Claim {
            run: invocation_id.clone(),
            runner: runner_id.clone(),
            delivery: Some(entry),
        };
        self.link.call(call).await.map(Some)
    }

    fn limits_rates(&self) -> bool {
        true
    }

    async fn claim_rated(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        entry: Option<i64>,
        rate: &RateRequest,
    ) -> RustvelloResult<Option<RatedClaim>> {
        let call = ClaimRated {
            run: invocation_id.clone(),
            runner: runner_id.clone(),
            delivery: entry,
            request: rate.clone(),
        };
        self.link.call(call).await.map(Some)
    }

    async fn begin_execution(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        retries: u32,
        incoming: &TraceContextCarrier,
    ) -> RustvelloResult<ExecutionAttemptIdentity> {
        self.link
            .call(BeginExecution {
                run: invocation_id.clone(),
                runner: runner_id.clone(),
                retries,
                incoming: incoming.clone(),
                fresh: allocate_execution_trace_context(incoming),
            })
            .await
    }

    async fn claim_and_begin(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        entry: i64,
        retries: u32,
        incoming: &TraceContextCarrier,
    ) -> RustvelloResult<Option<Begun>> {
        let call = ClaimAndBegin {
            run: invocation_id.clone(),
            runner: runner_id.clone(),
            delivery: entry,
            start: draw(),
            retries,
            incoming: incoming.clone(),
            fresh: allocate_execution_trace_context(incoming),
        };
        self.link.call(call).await.map(Some)
    }

    async fn submit(&self, submission: SubmissionPublication) -> RustvelloResult<bool> {
        let (is_new, _) = self.submit_saved(submission).await?;
        Ok(is_new)
    }

    async fn submit_saved(
        &self,
        submission: SubmissionPublication,
    ) -> RustvelloResult<(bool, Option<SavedOn>)> {
        let (created, saved_on) = self.submit_block_saved(vec![submission]).await?;
        Ok((created.first().copied().unwrap_or(false), saved_on))
    }

    fn submits_blocks_atomically(&self) -> bool {
        true
    }

    async fn submit_block(
        &self,
        submissions: Vec<SubmissionPublication>,
    ) -> RustvelloResult<Vec<bool>> {
        let (created, _) = self.submit_block_saved(submissions).await?;
        Ok(created)
    }

    async fn submit_block_saved(
        &self,
        submissions: Vec<SubmissionPublication>,
    ) -> RustvelloResult<(Vec<bool>, Option<SavedOn>)> {
        if submissions.is_empty() {
            return Ok((Vec::new(), None));
        }
        let runs = submissions
            .into_iter()
            .map(|submission| (submission_hash(&submission), Private(submission)))
            .collect();
        self.link.submit(Submit { runs }).await
    }

    async fn change(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        change: PublicationChange,
        auto_purge: bool,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        if let PublicationChange::Status(InvocationStatus::Running) = change {
            let start = Start {
                run: invocation_id.clone(),
                runner: runner_id.clone(),
                history: true,
                start: draw(),
            };
            return self.link.call(start).await.map(Some);
        }
        self.link
            .call(Change {
                run: invocation_id.clone(),
                runner: runner_id.clone(),
                change: Private(change),
                auto_purge,
            })
            .await
    }
}
