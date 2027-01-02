//! Move the runs of one app from another database into a new store.
//!
//! The source is read through the traits of the backends, page by page, and nothing in it
//! changes. The new store is a usual one that this process has open meanwhile: the runs go
//! through its door in calls of a bounded size, and its own work brings the finished ones
//! into files. It lies beside its later place and moves there when everything was checked,
//! so nobody takes half a store for a whole one.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::future::{poll_fn, Future};
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use rustvello_core::broker::{Broker, QueuedRun, DEFAULT_QUEUE};
use rustvello_core::error::{RustvelloResult, TaskError};
use rustvello_core::history_note::HistoryNote;
use rustvello_core::orchestrator::{InvocationControlBackend, ParkedInvocation};
use rustvello_core::page::{Order, PageSize, RunCursor, RunFilter, RunRow, RunnerFilter};
use rustvello_core::payload::PayloadStore;
use rustvello_core::state_backend::{StateBackend, StateBackendQuery, StateBackendRunner};
use rustvello_core::trigger::TriggerStore;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord, ALL_STATUSES};
use serde::{Deserialize, Serialize};

use super::refused;
use super::restore::{can_move_to, is_free};
use super::stopped::Stopped;
use super::verify::verify;
use crate::body::encode_payload;
use crate::calls::broker::{can_start, shown_from, way};
use crate::calls::publication::IMPORTED;
use crate::calls::shared::{
    add_history, flow, save_call, save_error, save_flow_data, save_result, save_run,
};
use crate::id::{micros, Id};
use crate::keeper::{FolderStore, StoreSettings};
use crate::link::Link;
use crate::rows::queue::Entry;
use crate::rows::{Carry, FlowRun, St, Stat};
use crate::tx::Tx;
use crate::{CellerOrchestrator, CellerPayloadStore, CellerStateBackend};

/// Runs that are read together.
const PAGE: usize = 200;
/// Questions about single runs that are open at a time.
const AT_ONCE: usize = 8;
/// A run with more entries in its history is asked for them alone.
const FEW_ENTRIES: usize = 100;
/// One call brings about so many bytes at most, or a single larger run.
const CALL_BYTES: usize = 4 << 20;
/// Runs that one call puts into their queues.
const CALL_ENTRIES: usize = 1_000;
/// The databases count up to here, which is more than any has.
const ALL: u64 = 1 << 40;
/// What is only counted to be refused is counted up to here.
const MANY: usize = 10_000;
/// How long the store's own work gets to make room in memory without any progress.
const PATIENCE: Duration = Duration::from_secs(10);

type Counts = BTreeMap<St, u64>;

/// The parts of the app in its old database.
#[derive(Clone, Copy)]
pub struct Source<'a> {
    pub states: &'a dyn StateBackend,
    pub control: &'a dyn InvocationControlBackend,
    pub payloads: &'a dyn PayloadStore,
    pub triggers: &'a dyn TriggerStore,
    pub broker: &'a dyn Broker,
}

#[derive(Clone, Copy, Default)]
pub struct ImportOptions<'a> {
    /// Leave all runs that have not ended where they are.
    pub finished_only: bool,
    /// Queue the runs that a worker had again, as after the loss of that worker.
    pub restart_running: bool,
    /// The priority of a task, for runs whose own the source does not show.
    pub priority: Option<&'a dyn Fn(&TaskId) -> f64>,
}

/// What the new store has, and what not.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Imported {
    pub runs: u64,
    pub statuses: Vec<(InvocationStatus, u64)>,
    /// Of them, those that wait in a queue now.
    pub queued: u64,
    /// Of these, those that a worker had, or that waited for a place of their limit.
    pub again: u64,
    /// Of these, those that got the priority 0 because nothing says another one.
    pub no_priority: u64,
    pub payloads: u64,
    /// Runs that are only in the source, because only finished ones were asked for.
    pub left: u64,
    /// Runs of which the source has a status and nothing else.
    pub lost_runs: u64,
    /// Large values that the source does not have any more.
    pub lost_payloads: u64,
    /// Finished runs of which the source does not have the arguments any more.
    pub lost_calls: u64,
}

/// Move the runs of `app` into a new store in the folder `new`, which has to be empty or
/// not there yet. `tell` hears how many runs of how many are there.
///
/// Nobody may work with the source meanwhile. What cannot come along is counted first,
/// and then nothing is copied.
pub async fn import(
    source: Source<'_>,
    app: &str,
    new: &Path,
    options: ImportOptions<'_>,
    tell: &dyn Fn(u64, u64),
) -> RustvelloResult<Imported> {
    is_free(new)?;
    can_move_to(new)?;
    let counts = counted(source.control).await?;
    if counts.is_empty() {
        return Err(refused(format!(
            "there are no runs of the app {app}: is that its name?"
        )));
    }
    refuse(source, &counts, options).await?;

    let place = new.parent().filter(|place| !place.as_os_str().is_empty());
    let place = place.unwrap_or_else(|| Path::new("."));
    let unmade = |error: std::io::Error| {
        refused(format!(
            "a folder in {} cannot be made: {error}",
            place.display()
        ))
    };
    std::fs::create_dir_all(place).map_err(unmade)?;
    // It goes with everything in it, however this ends.
    let half = tempfile::Builder::new()
        .prefix(".celler-import-")
        .tempdir_in(place)
        .map_err(unmade)?;
    let folder = half.path().join("store");
    std::fs::create_dir(&folder).map_err(unmade)?;

    let settings = StoreSettings {
        // Finished runs have waited long enough.
        cold_seconds: 0,
        refuge: false,
        ..StoreSettings::default()
    };
    let store = FolderStore::open(&folder, settings)?;
    let (brought, done) = {
        let mut coming = Coming::new(source, options, tell, &store, app);
        (coming.all(&counts).await, coming.done)
    };
    let closed = store.close();
    // Its readers have files open until nobody has it any more, and Windows moves no
    // folder with an open file in it.
    debug_assert_eq!(Arc::strong_count(&store), 1);
    drop(store);
    brought?;
    closed?;

    let checked = verify(&Stopped::open(&folder)?);
    if let Some(fault) = checked.faults.first() {
        return Err(refused(format!(
            "the new store is not whole, so it was removed: {}: {}",
            fault.place, fault.what
        )));
    }
    let moved = if new.exists() {
        std::fs::remove_dir(new)
    } else {
        Ok(())
    };
    moved
        .and_then(|()| move_to(&folder, new))
        .map_err(|error| {
            refused(format!(
                "the store cannot move to {}: {error}",
                new.display()
            ))
        })?;
    Ok(done)
}

/// On Windows a virus scanner has each new file open for a moment, and then the folder
/// does not move.
fn move_to(folder: &Path, new: &Path) -> std::io::Result<()> {
    let began = Instant::now();
    loop {
        match std::fs::rename(folder, new) {
            Err(error)
                if cfg!(windows)
                    && error.kind() == ErrorKind::PermissionDenied
                    && began.elapsed() < Duration::from_secs(5) =>
            {
                std::thread::sleep(Duration::from_millis(50));
            }
            moved => return moved,
        }
    }
}

async fn counted(control: &dyn InvocationControlBackend) -> RustvelloResult<Counts> {
    let found = control.count_by_status(None, ALL).await?;
    let found = found.into_iter();
    Ok(found
        .map(|(status, count)| (St::from(status), count.number()))
        .filter(|(_, runs)| *runs > 0)
        .collect())
}

fn sum(counts: &Counts, which: impl Fn(InvocationStatus) -> bool) -> u64 {
    let counts = counts.iter().filter(|(status, _)| which(status.status()));
    counts.map(|(_, runs)| runs).sum()
}

/// A worker has it, or had it when it was lost.
fn is_held(status: InvocationStatus) -> bool {
    !status.is_terminal() && !can_start(status) && status != InvocationStatus::ConcurrencyControlled
}

fn or_more(found: usize) -> String {
    if found < MANY {
        found.to_string()
    } else {
        format!("{found} or more")
    }
}

/// An error that names everything that cannot come along, with its numbers.
async fn refuse(
    source: Source<'_>,
    counts: &Counts,
    options: ImportOptions<'_>,
) -> RustvelloResult<()> {
    if options.finished_only {
        return Ok(());
    }
    let mut left = Vec::new();
    let held = sum(counts, is_held);
    if held > 0 && !options.restart_running {
        left.push(format!(
            "{held} runs that a worker has, also those that wait for the result of another run. \
             With `--restart-running` they go back into their queue and run again, as after the \
             loss of a worker"
        ));
    }
    let queued = sum(counts, can_start);
    if queued > 0 && options.priority.is_none() && !has_queue(source).await? {
        left.push(format!(
            "{queued} queued runs: their queue is not in this database, so it does not show their \
             priority. Say `--priority '*=0'` when no task has one, else a \
             `--priority '<task>=<number>'` for each that has"
        ));
    }
    let joins = source.states.get_open_joins(MANY).await?.len();
    if joins > 0 {
        left.push(format!("{} joins that are not finished", or_more(joins)));
    }
    if let Some(rates) = source.control.rate_limits() {
        let waiting = rates.waiting_by_task(MANY).await?;
        let waiting: u64 = waiting.iter().map(|(_, runs)| runs).sum();
        if waiting > 0 {
            left.push(format!("{waiting} runs in the line of a rate limit"));
        }
    }
    let triggered = pending_triggers(source.triggers).await?;
    if triggered > 0 {
        left.push(format!(
            "{} triggers that fired and have not submitted their run",
            or_more(triggered)
        ));
    }
    if left.is_empty() {
        return Ok(());
    }
    Err(refused(format!(
        "nothing was copied, because this cannot come along:\n- {}\nStart the old app again until \
         it has done them, or take only what is finished with `--finished-only`.",
        left.join("\n- ")
    )))
}

/// Whether the queued runs of the source have their places there. Those of an app with
/// another broker are not there, none of them.
async fn has_queue(source: Source<'_>) -> RustvelloResult<bool> {
    let mut pages = Pages::of(source, can_start);
    while let Some(rows) = pages.more().await? {
        let ids: Vec<InvocationId> = rows.into_iter().map(|row| row.invocation_id).collect();
        match source.broker.queued_runs(&ids).await? {
            None => return Ok(false),
            Some(found) if !found.is_empty() => return Ok(true),
            Some(_) => {}
        }
    }
    Ok(false)
}

async fn pending_triggers(triggers: &dyn TriggerStore) -> RustvelloResult<usize> {
    let mut found = 0;
    let mut after = None;
    while found < MANY {
        let page = triggers
            .pending_trigger_runs(after.as_ref(), PageSize::MAX)
            .await?;
        found += page.items.len();
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    Ok(found)
}

/// Ask the same about every item, some at a time: one by one, the way to a database and
/// back would take most of the time.
async fn each<'a, I, T, F>(items: &'a [I], ask: impl Fn(&'a I) -> F) -> RustvelloResult<Vec<T>>
where
    F: Future<Output = RustvelloResult<T>>,
{
    let mut answers = Vec::with_capacity(items.len());
    for some in items.chunks(AT_ONCE) {
        let mut open: Vec<_> = some
            .iter()
            .map(|item| (Box::pin(ask(item)), None))
            .collect();
        poll_fn(|cx| {
            let mut waits = false;
            for (asked, answer) in &mut open {
                if answer.is_some() {
                    continue;
                }
                match asked.as_mut().poll(cx) {
                    Poll::Ready(Ok(new)) => *answer = Some(new),
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Pending => waits = true,
                }
            }
            if waits {
                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            }
        })
        .await?;
        answers.extend(open.into_iter().filter_map(|(_, answer)| answer));
    }
    Ok(answers)
}

/// The runs of the source with some statuses, the last submitted first.
struct Pages<'a> {
    control: &'a dyn InvocationControlBackend,
    filter: RunFilter,
    after: Option<RunCursor>,
    over: bool,
}

impl<'a> Pages<'a> {
    fn of(source: Source<'a>, which: impl Fn(InvocationStatus) -> bool) -> Self {
        let statuses = ALL_STATUSES.iter().copied();
        let statuses: Vec<_> = statuses.filter(|status| which(*status)).collect();
        Self {
            control: source.control,
            filter: RunFilter::default().with_statuses(&statuses),
            after: None,
            over: false,
        }
    }

    async fn more(&mut self) -> RustvelloResult<Option<Vec<RunRow>>> {
        if self.over {
            return Ok(None);
        }
        let page = self
            .control
            .list_runs(&self.filter, self.after.as_ref(), PageSize::new(PAGE))
            .await?;
        self.over = page.next.is_none();
        self.after = page.next;
        Ok(Some(page.items))
    }
}

// ---------------------------------------------------------------------------
// Reading one run
// ---------------------------------------------------------------------------

/// What every run is asked for alone.
struct Rest {
    retries: u32,
    result: Option<Payload>,
    carry: Option<Payload>,
    saved: Vec<(String, Payload)>,
}

async fn rest(source: Source<'_>, row: &RunRow) -> RustvelloResult<Rest> {
    let id = &row.invocation_id;
    let result = if row.status == InvocationStatus::Success {
        source.states.get_result(id).await?
    } else {
        None
    };
    Ok(Rest {
        retries: source.control.get_invocation_retries(id).await?,
        result,
        carry: source.states.get_retry_carry(id).await?,
        saved: saved(source.states, id).await?,
    })
}

/// Everything that was saved under this run: steps, signals that came early, and what the
/// engine notes of any run.
async fn saved(
    states: &dyn StateBackend,
    run: &InvocationId,
) -> RustvelloResult<Vec<(String, Payload)>> {
    let mut all = Vec::new();
    let mut after = None;
    loop {
        let page = states
            .list_workflow_data(run, after.as_deref(), PageSize::MAX)
            .await?;
        let values = each(&page.items, |name| states.get_workflow_data(run, name)).await?;
        let values = page.items.into_iter().zip(values);
        all.extend(values.filter_map(|(name, value)| Some((name, value?))));
        after = page.next;
        if after.is_none() {
            return Ok(all);
        }
    }
}

async fn history(
    states: &dyn StateBackend,
    run: &InvocationId,
) -> RustvelloResult<Vec<InvocationHistory>> {
    let mut all = Vec::new();
    let mut after = None;
    loop {
        let page = states
            .list_history(run, after.as_ref(), PageSize::MAX, Order::OldestFirst)
            .await?;
        all.extend(page.items);
        after = page.next;
        if after.is_none() {
            return Ok(all);
        }
    }
}

async fn parked(
    control: &dyn InvocationControlBackend,
) -> RustvelloResult<HashMap<InvocationId, ParkedInvocation>> {
    let mut all = HashMap::new();
    let mut after_key = None;
    loop {
        let keys = control
            .parked_keys(None, after_key.as_ref(), PageSize::MAX)
            .await?;
        for (task, key) in &keys.items {
            let mut after = None;
            loop {
                let page = control
                    .list_parked(task, key, after.as_ref(), PageSize::MAX)
                    .await?;
                let runs = page.items.into_iter();
                all.extend(runs.map(|run| (run.invocation_id.clone(), run)));
                after = page.next;
                if after.is_none() {
                    break;
                }
            }
        }
        after_key = keys.next;
        if after_key.is_none() {
            return Ok(all);
        }
    }
}

/// The queue that its submission named.
fn queue_of(history: &[InvocationHistory]) -> String {
    let messages = history.iter().filter_map(|entry| entry.message.as_deref());
    let named = messages
        .filter_map(HistoryNote::parse)
        .find_map(|note| match note {
            HistoryNote::Queue(queue) => Some(queue),
            _ => None,
        });
    named.unwrap_or_else(|| DEFAULT_QUEUE.to_owned())
}

/// When a run that waits for its next attempt is due. A workflow that waits for a signal
/// may look at once: it goes on waiting when there is none.
fn due_of(history: &[InvocationHistory]) -> Option<i64> {
    let last = history.last()?;
    if last.status_record.status != InvocationStatus::Retry {
        return None;
    }
    match HistoryNote::parse(last.message.as_deref()?)? {
        HistoryNote::NextAttempt { at, .. } => at.map(micros),
        HistoryNote::Sleep { until, .. } => Some(micros(until)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// The calls
// ---------------------------------------------------------------------------

/// Everything of one run, as it was read.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct OneRun {
    run: InvocationDTO,
    call: CallDTO,
    status: InvocationStatus,
    since: DateTime<Utc>,
    runner: Option<RunnerId>,
    retries: u32,
    /// Retention may remove it when it is old enough.
    purge: bool,
    history: Vec<InvocationHistory>,
    result: Option<Payload>,
    error: Option<TaskError>,
    carry: Option<Payload>,
    saved: Vec<(String, Payload)>,
}

/// The data of a user is never printed.
impl fmt::Debug for OneRun {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.run.invocation_id.as_str())
    }
}

impl OneRun {
    fn payloads(&self) -> impl Iterator<Item = &Payload> {
        let arguments = self.call.serialized_arguments.0.values();
        let saved = self.saved.iter().map(|(_, value)| value);
        arguments
            .chain(&self.result)
            .chain(&self.carry)
            .chain(saved)
    }

    /// About how many bytes it takes in a call.
    fn bytes(&self) -> usize {
        let texts = self.payloads().filter_map(Payload::as_inline);
        let texts: usize = texts.map(str::len).sum();
        let error = self.error.as_ref().map_or(0, |error| {
            error.message.len() + error.traceback.as_ref().map_or(0, String::len)
        });
        1_000 + 200 * self.history.len() + texts + error
    }

    /// Nobody works on it any more: it goes the way that the engine gives a run whose
    /// worker was lost, or whose limit has a place again.
    fn start_again(&mut self) {
        let lost = match self.status {
            InvocationStatus::Pending => Some(InvocationStatus::PendingRecovery),
            InvocationStatus::Running => Some(InvocationStatus::RunningRecovery),
            _ => None,
        };
        let id = self.run.invocation_id.clone();
        for status in lost.into_iter().chain([InvocationStatus::Rerouted]) {
            let record = InvocationStatusRecord::new(status, None);
            self.since = record.timestamp;
            let why = (status == InvocationStatus::Rerouted).then(|| "moved to a new store".into());
            self.history
                .push(InvocationHistory::new(id.clone(), record, why));
        }
        self.status = InvocationStatus::Rerouted;
        self.runner = None;
    }
}

crate::call! {
    /// Write runs as they were in another database, without their places in a queue.
    Write BringRuns { runs: Vec<OneRun> } -> () = bring_runs
}

fn bring_runs(call: &BringRuns, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    call.runs.iter().try_for_each(|one| bring_run(tx, one))
}

fn bring_run(tx: &mut Tx<'_>, one: &OneRun) -> RustvelloResult<()> {
    let id = Id::from(&one.run.invocation_id);
    let created = micros(one.run.created_at);
    let since = micros(one.since);
    let key = save_call(tx, &one.call)?;
    let (task, call) = (key.task, key.short());
    // As its submission writes it: what came later is in the row of its status.
    let mut run = one.run.clone();
    run.status = InvocationStatus::Registered;
    run.updated_at = run.created_at;
    save_run(tx, &run, key, Some(IMPORTED))?;
    if run.is_workflow_defining() {
        if let Some(workflow) = &run.workflow {
            let flow = flow(tx, workflow)?;
            tx.put(FlowRun {
                id: flow.id,
                kind: flow.kind,
                parent: flow.parent,
                depth: flow.depth,
                started: created,
            })?;
        }
    }
    for entry in &one.history {
        add_history(tx, entry)?;
    }
    if let Some(result) = &one.result {
        save_result(tx, id.clone(), result)?;
    }
    if let Some(error) = &one.error {
        save_error(tx, id.clone(), error)?;
    }
    if let Some(carry) = &one.carry {
        let carry = tx.put_body(&encode_payload(carry))?;
        tx.put(Carry {
            run: id.clone(),
            carry,
        })?;
    }
    for (name, value) in &one.saved {
        save_flow_data(tx, id.clone(), name, value)?;
    }
    tx.put(Stat {
        id,
        status: one.status.into(),
        since,
        runner: one.runner.as_ref().map(Id::from),
        task,
        call,
        retries: one.retries,
        purge_at: one.purge.then_some(since),
        held: tx.store_now(),
        start: 0,
        created,
        args: None,
    })
}

/// A run that waits for its place in a queue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct InLine {
    run: InvocationId,
    task: TaskId,
    queue: String,
    priority: f64,
    due: i64,
}

/// What orders the queued runs: first those with a [`QueuedRun::place`], by that, then
/// the others by the time of their status.
type Place = (bool, String, DateTime<Utc>);

crate::call! {
    /// Put runs that are there into their queues, in this order.
    Write QueueRuns { runs: Vec<InLine> } -> () = queue_runs
}

fn queue_runs(call: &QueueRuns, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    for one in &call.runs {
        let way = way(tx, Some(&one.task), &one.queue, one.priority)?;
        let shown = shown_from(tx, way.lang, way.queue, one.due);
        let no = tx.next_seq()?;
        tx.put(Entry {
            no,
            run: Id::from(&one.run),
            task: way.task,
            lang: way.lang,
            queue: way.queue,
            priority: way.priority,
            delivered: 0,
            shown,
            line: None,
        })?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// The way from one to the other
// ---------------------------------------------------------------------------

/// The new store while the runs come.
struct Coming<'a> {
    source: Source<'a>,
    options: ImportOptions<'a>,
    tell: &'a dyn Fn(u64, u64),
    store: Arc<FolderStore>,
    link: Link,
    /// Runs that are to come.
    all: u64,
    /// The source keeps a list for retention.
    purges: bool,
    parked: HashMap<InvocationId, ParkedInvocation>,
    line: Vec<(Place, InLine)>,
    /// Runs that were read, by their status there, and runs that were written, by their
    /// status here.
    read: Counts,
    written: Counts,
    /// Waiting for the store's own work has helped so far.
    makes_room: bool,
    done: Imported,
}

impl<'a> Coming<'a> {
    fn new(
        source: Source<'a>,
        options: ImportOptions<'a>,
        tell: &'a dyn Fn(u64, u64),
        store: &Arc<FolderStore>,
        app: &str,
    ) -> Self {
        Self {
            source,
            options,
            tell,
            store: Arc::clone(store),
            link: Link::in_folder(Arc::clone(store), app),
            all: 0,
            purges: false,
            parked: HashMap::new(),
            line: Vec::new(),
            read: Counts::new(),
            written: Counts::new(),
            makes_room: true,
            done: Imported::default(),
        }
    }

    async fn all(&mut self, counts: &Counts) -> RustvelloResult<()> {
        let source = self.source;
        let wanted = |status: InvocationStatus| status.is_terminal() || !self.options.finished_only;
        let wanted: Counts = counts
            .iter()
            .filter(|(status, _)| wanted(status.status()))
            .map(|(status, runs)| (*status, *runs))
            .collect();
        self.all = wanted.values().sum();
        self.done.left = counts.values().sum::<u64>() - self.all;
        // A run is in this list when its app has retention. Which ones are is not asked:
        // the list cannot be read in pages, and the app puts all of them there.
        self.purges = !source
            .control
            .due_for_purge(Utc::now(), 1)
            .await?
            .is_empty();

        self.about_the_app().await?;
        if !self.options.finished_only {
            // First, so that the finished runs of a workflow that goes on stay in memory.
            self.parked = parked(source.control).await?;
            self.runs(true).await?;
            self.queue().await?;
        }
        self.runs(false).await?;

        if counted(source.control).await? != *counts {
            return Err(refused(
                "the runs of the source changed while they were copied, so the copy was removed: \
                 stop every program that uses this app, and begin again"
                    .to_owned(),
            ));
        }
        if self.read != wanted {
            return Err(refused(format!(
                "the source counts other runs than it lists, so the copy was removed: {wanted:?} \
                 are counted, and {:?} came",
                self.read
            )));
        }
        let control = CellerOrchestrator::new(self.link.clone());
        let here = counted(&control).await?;
        if here != self.written {
            return Err(refused(format!(
                "the new store has other numbers than the source, so it was removed: {here:?} \
                 instead of {:?}",
                self.written
            )));
        }
        let statuses = here.into_iter();
        self.done.statuses = statuses
            .map(|(status, runs)| (status.status(), runs))
            .collect();
        Ok(())
    }

    async fn about_the_app(&self) -> RustvelloResult<()> {
        let states = CellerStateBackend::new(self.link.clone());
        for (app, json) in self.source.states.get_all_app_infos().await? {
            states.store_app_info(&app, &json).await?;
        }
        let mut after = None;
        loop {
            let page = self
                .source
                .states
                .list_runner_contexts(&RunnerFilter::default(), after.as_ref(), PageSize::MAX)
                .await?;
            each(&page.items, |runner| states.store_runner_context(runner)).await?;
            after = page.next;
            if after.is_none() {
                return Ok(());
            }
        }
    }

    /// Bring the runs that go on, or those that ended.
    async fn runs(&mut self, go_on: bool) -> RustvelloResult<()> {
        let mut pages = Pages::of(self.source, |status| status.is_terminal() != go_on);
        while let Some(rows) = pages.more().await? {
            if !rows.is_empty() {
                self.page(&rows, go_on).await?;
            }
            (self.tell)(self.done.runs, self.all);
            self.make_room().await;
        }
        Ok(())
    }

    async fn page(&mut self, rows: &[RunRow], go_on: bool) -> RustvelloResult<()> {
        let source = self.source;
        let ids: Vec<InvocationId> = rows.iter().map(|row| row.invocation_id.clone()).collect();
        let runs = source.states.get_invocations(&ids).await?.into_iter();
        let mut runs: HashMap<InvocationId, InvocationDTO> =
            runs.map(|run| (run.invocation_id.clone(), run)).collect();
        let calls: HashSet<&CallId> = runs.values().map(|run| &run.call_id).collect();
        let calls: Vec<CallId> = calls.into_iter().cloned().collect();
        let calls = source.states.get_calls(&calls).await?.into_iter();
        let calls: HashMap<CallId, CallDTO> =
            calls.map(|call| (call.call_id.clone(), call)).collect();
        let errors = source.states.get_errors(&ids).await?;
        let mut errors: HashMap<InvocationId, TaskError> = errors.into_iter().collect();
        let mut histories = self.histories(&ids).await?;
        let mut entries = HashMap::new();
        if go_on {
            let mut found = source.broker.queued_runs(&ids).await?.unwrap_or_default();
            // Of several entries of one run the first one counts.
            found.sort_by(|left, right| right.place.cmp(&left.place));
            let found = found.into_iter();
            entries.extend(found.map(|entry| (entry.invocation_id.clone(), entry)));
        }
        let rests = each(rows, |row| rest(source, row)).await?;

        let mut call = Vec::new();
        let mut bytes = 0;
        for (row, rest) in rows.iter().zip(rests) {
            *self.read.entry(row.status.into()).or_default() += 1;
            let id = &row.invocation_id;
            let Some(run) = runs.remove(id) else {
                self.done.lost_runs += 1;
                continue;
            };
            let arguments = calls.get(&run.call_id).cloned();
            if arguments.is_none() {
                if go_on {
                    return Err(refused(format!(
                        "the source does not have the arguments of the run {id} any more, and it \
                         has not ended: it cannot start again. `--finished-only` leaves all such \
                         runs out"
                    )));
                }
                self.done.lost_calls += 1;
            }
            let mut one = OneRun {
                call: arguments.unwrap_or_else(|| CallDTO {
                    call_id: run.call_id.clone(),
                    task_id: run.task_id.clone(),
                    serialized_arguments: SerializedArguments::new(),
                }),
                run,
                status: row.status,
                since: row.since,
                runner: row.runner_id.clone(),
                retries: rest.retries,
                purge: self.purges && !go_on,
                history: histories.remove(id).unwrap_or_default(),
                result: rest.result,
                error: errors.remove(id),
                carry: rest.carry,
                saved: rest.saved,
            };
            if go_on {
                self.line_up(&mut one, entries.remove(id));
            }
            self.large_values(&one).await?;
            *self.written.entry(one.status.into()).or_default() += 1;
            bytes += one.bytes();
            call.push(one);
            if bytes >= CALL_BYTES {
                self.bring(std::mem::take(&mut call)).await?;
                bytes = 0;
            }
        }
        self.bring(call).await
    }

    async fn bring(&mut self, runs: Vec<OneRun>) -> RustvelloResult<()> {
        if runs.is_empty() {
            return Ok(());
        }
        let brought = runs.len() as u64;
        self.link.call(BringRuns { runs }).await?;
        self.done.runs += brought;
        Ok(())
    }

    /// The whole history of each of these runs.
    async fn histories(
        &self,
        ids: &[InvocationId],
    ) -> RustvelloResult<HashMap<InvocationId, Vec<InvocationHistory>>> {
        let states = self.source.states;
        let most = PageSize::new(FEW_ENTRIES);
        let found = states.get_histories(ids, most).await?;
        let mut found: HashMap<_, _> = found.into_iter().collect();
        let long: Vec<InvocationId> = found
            .iter()
            .filter(|(_, entries)| entries.len() >= FEW_ENTRIES)
            .map(|(id, _)| id.clone())
            .collect();
        let whole = each(&long, |id| history(states, id)).await?;
        found.extend(long.into_iter().zip(whole));
        Ok(found)
    }

    /// Remember the queue of a run that goes on. All of them are queued together, in the
    /// order that they had.
    fn line_up(&mut self, one: &mut OneRun, entry: Option<QueuedRun>) {
        let (since, task) = (one.since, one.run.task_id.clone());
        let parked = self.parked.remove(&one.run.invocation_id);
        let (queue, priority) = match (&entry, parked) {
            (Some(entry), _) => (entry.queue.clone(), Some(entry.priority)),
            (None, Some(parked)) => (parked.queue, Some(parked.priority)),
            (None, None) => {
                let priority = self.options.priority.map(|of| of(&task));
                (queue_of(&one.history), priority)
            }
        };
        if priority.is_none() {
            self.done.no_priority += 1;
        }
        let due = if can_start(one.status) {
            let due = entry
                .as_ref()
                .map_or_else(|| due_of(&one.history), |entry| entry.due.map(micros));
            due.unwrap_or(micros(since))
        } else {
            one.start_again();
            self.done.again += 1;
            micros(one.since)
        };
        let place = entry.map(|entry| entry.place);
        let place = (place.is_none(), place.unwrap_or_default(), since);
        let in_line = InLine {
            run: one.run.invocation_id.clone(),
            task,
            queue,
            priority: priority.unwrap_or_default(),
            due,
        };
        self.line.push((place, in_line));
    }

    async fn queue(&mut self) -> RustvelloResult<()> {
        let mut line = std::mem::take(&mut self.line);
        line.sort_by(|(left, _), (right, _)| left.cmp(right));
        self.done.queued = line.len() as u64;
        let line: Vec<InLine> = line.into_iter().map(|(_, one)| one).collect();
        for runs in line.chunks(CALL_ENTRIES) {
            let runs = runs.to_vec();
            self.link.call(QueueRuns { runs }).await?;
        }
        Ok(())
    }

    /// Bring the large values that a run names, and let it hold them.
    async fn large_values(&mut self, one: &OneRun) -> RustvelloResult<()> {
        let named = one.payloads().filter_map(Payload::as_stored);
        let digests: Vec<String> = named.map(|stored| stored.digest.clone()).collect();
        if digests.is_empty() {
            return Ok(());
        }
        let payloads = CellerPayloadStore::new(self.link.clone());
        for digest in &digests {
            if payloads.meta(digest).await?.is_some() {
                continue;
            }
            if self.source.payloads.meta(digest).await?.is_none() {
                self.done.lost_payloads += 1;
                continue;
            }
            let stored = self.source.payloads.get(digest).await?;
            payloads.put(&stored.meta, &stored.bytes).await?;
            self.done.payloads += 1;
        }
        let holder = one.run.invocation_id.as_str();
        payloads.hold(holder, &digests).await
    }

    /// The store brings finished runs into files by itself. When they come faster than
    /// that, it gets the time it needs, as long as it helps.
    async fn make_room(&mut self) {
        let mut least = u64::MAX;
        let mut since = Instant::now();
        while self.makes_room {
            let status = self.store.status();
            if status.memory_bytes <= status.memory_budget / 2 {
                return;
            }
            if status.memory_bytes < least {
                least = status.memory_bytes;
                since = Instant::now();
            }
            self.makes_room = since.elapsed() < PATIENCE;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use rustvello_core::orchestrator::OrchestratorStatus;
    use rustvello_core::publication::{
        PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
    };
    use rustvello_core::state_backend::StateBackendCore;
    use rustvello_mem::broker::MemBroker;
    use rustvello_proto::identifiers::TaskLanguage;
    use rustvello_proto::invocation::{TraceContextCarrier, WorkflowIdentity};
    use rustvello_proto::payload::{Codec, PayloadRef};
    use rustvello_sqlite::broker::SqliteBroker;
    use rustvello_sqlite::db::Database;
    use rustvello_sqlite::orchestrator::SqliteOrchestrator;
    use rustvello_sqlite::payload_store::SqlitePayloadStore;
    use rustvello_sqlite::state_backend::SqliteStateBackend;
    use rustvello_sqlite::trigger::SqliteTriggerStore;
    use tempfile::TempDir;

    use super::*;
    use crate::CellerBroker;

    const LARGE: &[u8] = b"a large value";

    /// An app in a SQLite database.
    struct Old {
        place: TempDir,
        control: SqliteOrchestrator,
        states: SqliteStateBackend,
        payloads: SqlitePayloadStore,
        triggers: SqliteTriggerStore,
        publication: Arc<dyn RuntimePublication>,
        broker: SqliteBroker,
    }

    fn worker() -> RunnerId {
        RunnerId::from("w-1")
    }

    fn error() -> TaskError {
        TaskError {
            error_type: "ValueError".to_owned(),
            message: "no such order".to_owned(),
            traceback: None,
        }
    }

    fn route(queue: &str, priority: f64) -> PublicationRoute {
        PublicationRoute {
            queue: queue.to_owned(),
            priority,
        }
    }

    fn submission(
        id: &str,
        on: PublicationRoute,
        order: Payload,
        flow: bool,
    ) -> SubmissionPublication {
        let run = InvocationId::from(id);
        let task = TaskId::new("shop", "pay");
        let mut arguments = SerializedArguments::new();
        arguments.insert("order", order);
        let call = CallDTO::new(task.clone(), arguments);
        let mut invocation = InvocationDTO::new(run.clone(), task.clone(), call.call_id.clone());
        invocation.workflow = flow.then(|| WorkflowIdentity::root(run, task));
        SubmissionPublication {
            invocation,
            call,
            runner_id: RunnerId::from("client"),
            runner_context: None,
            workflow_root: flow,
            cc_arguments: None,
            rate: None,
            route: on,
        }
    }

    fn large() -> PayloadRef {
        PayloadRef {
            digest: "large".to_owned(),
            size: LARGE.len() as u64,
            stored_size: LARGE.len() as u64,
            codec: Codec::None,
        }
    }

    impl Old {
        fn new() -> Self {
            let place = TempDir::new().unwrap();
            let db = Arc::new(Database::open(place.path().join("old.db"), "shop").unwrap());
            let control = SqliteOrchestrator::new(Arc::clone(&db));
            Self {
                publication: control.runtime_publication().unwrap(),
                control,
                states: SqliteStateBackend::new(Arc::clone(&db)),
                payloads: SqlitePayloadStore::new(Arc::clone(&db)),
                triggers: SqliteTriggerStore::new(Arc::clone(&db)),
                broker: SqliteBroker::new(db),
                place,
            }
        }

        fn source(&self) -> Source<'_> {
            Source {
                states: &self.states,
                control: &self.control,
                payloads: &self.payloads,
                triggers: &self.triggers,
                broker: &self.broker,
            }
        }

        fn new_folder(&self) -> PathBuf {
            self.place.path().join("new.celler")
        }

        async fn import(&self, options: ImportOptions<'_>) -> RustvelloResult<Imported> {
            import(
                self.source(),
                "shop",
                &self.new_folder(),
                options,
                &|_, _| {},
            )
            .await
        }

        /// A queued run with its id as the argument, or with a large one.
        async fn submit(&self, id: &str, on: PublicationRoute, order: Payload, flow: bool) {
            let submission = submission(id, on, order, flow);
            assert!(self.publication.submit(submission).await.unwrap());
        }

        async fn queue(&self, id: &str, queue: &str, priority: f64) {
            let order = Payload::inline(format!("\"{id}\""));
            self.submit(id, route(queue, priority), order, false).await;
        }

        async fn change(&self, id: &str, change: PublicationChange) {
            let run = InvocationId::from(id);
            let by = worker();
            let changed = self.publication.change(&run, &by, change, false);
            assert!(changed.await.unwrap().is_some());
        }

        /// A worker takes it.
        async fn start(&self, id: &str) {
            for status in [InvocationStatus::Pending, InvocationStatus::Running] {
                self.change(id, PublicationChange::Status(status)).await;
            }
        }

        async fn finish(&self, id: &str) {
            self.start(id).await;
            let result = Payload::inline("42");
            self.change(id, PublicationChange::Success(result)).await;
        }
    }

    /// The new store, opened as an app does it.
    fn open(folder: &Path) -> (Arc<FolderStore>, Link) {
        let store = FolderStore::open(folder, StoreSettings::default()).unwrap();
        let link = Link::in_folder(Arc::clone(&store), "shop");
        (store, link)
    }

    async fn whole_history(states: &dyn StateBackend, id: &InvocationId) -> Vec<String> {
        let entries = history(states, id).await.unwrap().into_iter();
        entries
            .map(|entry| {
                let record = entry.status_record;
                format!(
                    "{} {} {:?} {:?}",
                    record.status,
                    micros(record.timestamp),
                    record.runner_id,
                    entry.message
                )
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finished_runs_come_with_all_that_belongs_to_them() {
        let old = Old::new();
        old.payloads.put(&large(), LARGE).await.unwrap();
        let order = Payload::Stored(large());
        old.submit("done", route("default", 0.0), order, false)
            .await;
        old.finish("done").await;
        old.queue("failed", "media", 0.0).await;
        old.start("failed").await;
        let retry = PublicationChange::Retry {
            route: route("media", 0.0),
            error: Some(error()),
        };
        old.change("failed", retry).await;
        old.start("failed").await;
        old.change("failed", PublicationChange::Failure(error()))
            .await;
        let order = Payload::inline("1");
        old.submit("flow", route("default", 0.0), order, true).await;
        let flow = InvocationId::from("flow");
        for name in ["step:1", "signal:paid"] {
            let value = Payload::inline(name);
            let saved = old.states.set_workflow_data(&flow, name, &value);
            saved.await.unwrap();
        }
        old.finish("flow").await;

        let done = old.import(ImportOptions::default()).await.unwrap();
        assert_eq!((done.runs, done.queued, done.payloads), (3, 0, 1));
        let statuses = [
            (InvocationStatus::Success, 2),
            (InvocationStatus::Failed, 1),
        ];
        assert_eq!(done.statuses, statuses);
        assert!(verify(&Stopped::open(&old.new_folder()).unwrap()).is_whole());

        let (_store, link) = open(&old.new_folder());
        let states = CellerStateBackend::new(link.clone());
        let control = CellerOrchestrator::new(link.clone());
        for id in ["done", "failed", "flow"].map(InvocationId::from) {
            let was = old.states.get_invocation(&id).await.unwrap();
            let is = states.get_invocation(&id).await.unwrap();
            assert_eq!(is.status, was.status);
            assert_eq!(micros(is.created_at), micros(was.created_at));
            assert_eq!(is.workflow, was.workflow);
            assert_eq!(is.call_id, was.call_id);
            assert_eq!(
                states.get_call(&is.call_id).await.unwrap(),
                old.states.get_call(&was.call_id).await.unwrap()
            );
            assert_eq!(
                states.get_result(&id).await.unwrap(),
                old.states.get_result(&id).await.unwrap()
            );
            assert_eq!(
                whole_history(&states, &id).await,
                whole_history(&old.states, &id).await
            );
            assert_eq!(
                control.get_invocation_retries(&id).await.unwrap(),
                old.control.get_invocation_retries(&id).await.unwrap()
            );
            let (is, was) = (
                control.get_invocation_status(&id).await.unwrap(),
                old.control.get_invocation_status(&id).await.unwrap(),
            );
            assert_eq!(micros(is.timestamp), micros(was.timestamp));
        }
        let failed = states.get_error(&InvocationId::from("failed")).await;
        assert_eq!(failed.unwrap().unwrap().message, error().message);
        for name in ["step:1", "signal:paid"] {
            let value = states.get_workflow_data(&flow, name).await.unwrap();
            assert_eq!(value, Some(Payload::inline(name)));
        }
        let task = TaskId::new("shop", "pay");
        let flows = states
            .list_workflow_runs(&task, None, PageSize::MAX)
            .await
            .unwrap();
        assert_eq!(flows.items.len(), 1);
        let payloads = CellerPayloadStore::new(link);
        assert_eq!(payloads.get("large").await.unwrap().bytes, LARGE);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_worker_takes_the_queued_runs_in_the_order_they_had() {
        let old = Old::new();
        // The ids say nothing about the order.
        for (id, queue, priority) in [
            ("m", "default", 0.0),
            ("c", "default", 0.0),
            ("x", "default", 5.0),
            ("k", "media", -1.0),
            ("a", "default", 0.0),
            ("b", "media", 2.5),
        ] {
            old.queue(id, queue, priority).await;
        }
        old.queue("later", "media", 0.0).await;
        old.start("later").await;
        let retry = PublicationChange::DelayedRetry {
            route: route("media", 0.0),
            delay: Duration::from_secs(3_600),
            error: None,
        };
        old.change("later", retry).await;

        let done = old.import(ImportOptions::default()).await.unwrap();
        assert_eq!((done.runs, done.queued, done.again), (7, 7, 0));
        assert_eq!(done.no_priority, 0);

        let (store, link) = open(&old.new_folder());
        let broker = CellerBroker::new(link);
        for (queue, order) in [
            ("default", vec!["x", "m", "c", "a"]),
            ("media", vec!["b", "k"]),
        ] {
            let mut came = Vec::new();
            while let Some(next) = broker
                .deliver_for_language_from_queue(TaskLanguage::Rust, queue)
                .await
                .unwrap()
            {
                came.push(next.invocation_id.to_string());
            }
            assert_eq!(came, order, "{queue}");
        }
        let due = store
            .look(|state| {
                let app = state.app(state.app_no("shop").unwrap()).unwrap();
                app.index().queue.delayed.first().map(|(due, _)| *due)
            })
            .unwrap();
        let left = due.unwrap() - micros(Utc::now());
        assert!((3_000_000_000..=3_600_000_000).contains(&left), "{left}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_cannot_come_along_is_counted_and_nothing_is_copied() {
        let old = Old::new();
        for id in ["r-1", "r-2"] {
            old.queue(id, "default", 0.0).await;
            old.start(id).await;
        }
        old.queue("queued", "default", 0.0).await;
        old.queue("done", "default", 0.0).await;
        old.finish("done").await;

        let error = old.import(ImportOptions::default()).await.unwrap_err();
        let error = error.to_string();
        assert!(error.contains("- 2 runs that a worker has"), "{error}");
        assert!(error.contains("--restart-running"), "{error}");
        assert!(!error.contains("priority"), "{error}");
        assert!(!old.new_folder().exists());

        // The queue of an app with another broker is not in its database.
        let blind = Source {
            broker: &MemBroker::new(),
            ..old.source()
        };
        let options = ImportOptions {
            restart_running: true,
            ..ImportOptions::default()
        };
        let folder = old.new_folder();
        let error = import(blind, "shop", &folder, options, &|_, _| {}).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains("- 1 queued runs"), "{error}");
        let options = ImportOptions {
            priority: Some(&|_| 7.0),
            ..options
        };
        let done = import(blind, "shop", &folder, options, &|_, _| {}).await;
        let done = done.unwrap();
        assert_eq!((done.runs, done.queued, done.again), (4, 3, 2));
        assert_eq!(done.no_priority, 0);

        let (_store, link) = open(&folder);
        let run = InvocationId::from("r-1");
        let states = CellerStateBackend::new(link.clone());
        let entries = history(&states, &run).await.unwrap().into_iter();
        let statuses: Vec<_> = entries.map(|entry| entry.status_record.status).collect();
        assert_eq!(
            statuses,
            [
                InvocationStatus::Registered,
                InvocationStatus::Pending,
                InvocationStatus::Running,
                InvocationStatus::RunningRecovery,
                InvocationStatus::Rerouted,
            ]
        );
        // A worker can begin it.
        let broker = CellerBroker::new(link.clone());
        let mut came = Vec::new();
        while let Some(next) = broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, "default")
            .await
            .unwrap()
        {
            came.push(next);
        }
        let again = came.iter().find(|next| next.invocation_id == run).unwrap();
        let publication = CellerOrchestrator::new(link).runtime_publication().unwrap();
        let begun = publication
            .claim_and_begin(
                &run,
                &worker(),
                again.entry.unwrap(),
                0,
                &TraceContextCarrier::default(),
            )
            .await;
        assert!(begun.unwrap().is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_finished_runs_come_when_only_they_are_asked_for() {
        let old = Old::new();
        old.queue("done", "default", 0.0).await;
        old.finish("done").await;
        old.queue("running", "default", 0.0).await;
        old.start("running").await;
        old.queue("queued", "default", 0.0).await;
        let options = ImportOptions {
            finished_only: true,
            ..ImportOptions::default()
        };
        let done = old.import(options).await.unwrap();
        assert_eq!((done.runs, done.queued, done.left), (1, 0, 2));
        assert_eq!(done.statuses, [(InvocationStatus::Success, 1)]);
        // Never into a folder with something in it.
        let error = old.import(options).await.unwrap_err();
        assert!(error.to_string().contains("not an empty folder"), "{error}");
        let running = old.control.get_invocation_status(&"running".into()).await;
        assert_eq!(running.unwrap().status, InvocationStatus::Running);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_import_that_is_cut_off_leaves_no_folder() {
        let old = Old::new();
        for id in ["one", "two"] {
            old.queue(id, "default", 0.0).await;
        }
        old.finish("one").await;
        let first = tokio::sync::Notify::new();
        let folder = old.new_folder();
        let tell = |_: u64, _: u64| first.notify_one();
        let importing = import(
            old.source(),
            "shop",
            &folder,
            ImportOptions::default(),
            &tell,
        );
        tokio::select! {
            biased;
            () = first.notified() => {}
            done = importing => panic!("nobody cut it off: {done:?}"),
        }
        let left = std::fs::read_dir(old.place.path()).unwrap();
        let left: Vec<_> = left.map(|file| file.unwrap().file_name()).collect();
        let is_new = |name: &std::ffi::OsString| !name.to_string_lossy().starts_with("old");
        assert!(!left.iter().any(is_new), "{left:?}");
    }

    /// A client with a key, and a workflow that wakes up and runs again from its first line,
    /// submit what is there already.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_run_that_came_along_is_not_submitted_a_second_time() {
        let old = Old::new();
        let on = || route("default", 0.0);
        let child = || {
            let mut child = submission("child", on(), Payload::inline("1"), false);
            child.invocation.parent_invocation_id = Some("flow".into());
            child
        };
        assert!(old.publication.submit(child()).await.unwrap());
        old.queue("done", "default", 0.0).await;
        old.finish("done").await;
        old.import(ImportOptions::default()).await.unwrap();

        let (_store, link) = open(&old.new_folder());
        let publication = CellerOrchestrator::new(link).runtime_publication().unwrap();
        let done = |order: &str| submission("done", on(), Payload::inline(order), false);
        assert!(!publication.submit(child()).await.unwrap());
        assert!(!publication.submit(done("\"done\"")).await.unwrap());
        // Under the same id, and not the same.
        let mut of_another = child();
        of_another.invocation.parent_invocation_id = Some("other".into());
        for wrong in [done("2"), of_another] {
            let error = publication.submit(wrong).await.unwrap_err().to_string();
            assert!(error.contains("different content"), "{error}");
        }
    }

    /// A run that a worker would start with no arguments does the wrong work.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_run_without_its_arguments_comes_only_when_it_has_ended() {
        let old = Old::new();
        for id in ["done", "queued"] {
            old.queue(id, "default", 0.0).await;
        }
        old.finish("done").await;
        let db = rusqlite::Connection::open(old.place.path().join("old_shop.db")).unwrap();
        db.execute("DELETE FROM calls", []).unwrap();

        let error = old.import(ImportOptions::default()).await.unwrap_err();
        let error = error.to_string();
        assert!(error.contains("the arguments of the run queued"), "{error}");
        assert!(!old.new_folder().exists());
        let options = ImportOptions {
            finished_only: true,
            ..ImportOptions::default()
        };
        let done = old.import(options).await.unwrap();
        assert_eq!((done.runs, done.lost_calls, done.left), (1, 1, 1));
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_place_that_the_store_cannot_move_to_is_refused_before_the_work() {
        let old = Old::new();
        old.queue("queued", "default", 0.0).await;
        let real = old.place.path().join("real");
        std::fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, old.new_folder()).unwrap();
        let copied = std::cell::Cell::new(false);
        let folder = old.new_folder();
        let tell = |_: u64, _: u64| copied.set(true);
        let options = ImportOptions::default();
        let error = import(old.source(), "shop", &folder, options, &tell).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains("is a link"), "{error}");
        assert!(!copied.get());
    }
}
