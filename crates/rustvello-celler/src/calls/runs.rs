//! Runs, their calls, results, errors, history and retry carries: the core of
//! the state backend.

// Every call has a function of the same shape, also one that cannot fail.
#![allow(clippy::unnecessary_wraps)]

use std::future::Future;

use async_trait::async_trait;
use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::page::{HistoryCursor, Order, Page, PageSize, MAX_BATCH_IDS};
use rustvello_core::purge::PurgedState;
use rustvello_core::state_backend::StateBackendCore;
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::InvocationStatus;
use serde::{Deserialize, Serialize};

use super::cold;
use super::removed::note;
use super::shared::{
    add_history, call_dto_of, history_dto, not_found, run_dto_of, save_call, save_error,
    save_result, save_run, stat,
};
use super::store::clear;
use super::triggers::length;
use super::worker_pages::{cursor, place};
use crate::body::{encode_payload, Body, Files};
use crate::call::{Entry, Reply};
use crate::cold::seal::delete_run;
use crate::cold::ColdRun;
use crate::id::{time, Id};
use crate::link::Link;
use crate::row::Row;
use crate::rows::state::{AppInfo, JoinEnds, JoinHead, JoinPart, JoinPlan};
use crate::rows::{
    Call, CallKey, Carry, Fault, FlowData, FlowRun, Hist, Outcome, Run, RunnerInfo, Stat,
};
use crate::state::App;
use crate::tx::Tx;

pub(crate) const CALLS: &[Entry] = &[
    Entry::of::<SaveRun>(),
    Entry::of::<GetRun>(),
    Entry::of::<GetRuns>(),
    Entry::of::<GetCall>(),
    Entry::of::<GetCalls>(),
    Entry::of::<SaveResult>(),
    Entry::of::<GetResult>(),
    Entry::of::<SaveError>(),
    Entry::of::<GetError>(),
    Entry::of::<GetErrors>(),
    Entry::of::<AddHistory>(),
    Entry::of::<GetHistory>(),
    Entry::of::<LastHistory>(),
    Entry::of::<SetCarry>(),
    Entry::of::<GetCarry>(),
    Entry::of::<PurgeRun>(),
    Entry::of::<PurgeState>(),
    Entry::of::<StateSizes>(),
];

/// Rows that one call deletes at most (rule 27).
const DELETES: usize = 5_000;
/// Rows that one call of a list answers at most (rule 27).
pub(super) const ROWS: usize = 1_000;
/// History entries that one call reads at most, more or less, for many runs.
const LINES: usize = 10_000;
/// Bytes after which an answer about many runs ends; the caller asks for the rest.
const MUCH: usize = 4 << 20;

/// Runs, results, history, workflows, workers and joins of one app.
#[derive(Clone)]
pub struct CellerStateBackend {
    pub(super) link: Link,
}

impl CellerStateBackend {
    pub fn new(link: Link) -> Self {
        Self { link }
    }
}

crate::call! {
    /// Store or update a run and its call.
    Submit SaveRun { run: InvocationDTO, call: CallDTO } -> () = upsert
}

fn upsert(call: &SaveRun, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let id = Id::from(&call.run.invocation_id);
    cold::wake(tx, &id)?;
    let before = tx.get::<Run>(&id);
    save_call(tx, &call.call)?;
    // The run may name another call than the one it brings; both are kept.
    let task = tx.task(&call.run.call_id.task_id)?;
    let key = CallKey::new(task, &call.run.call_id);
    save_run(tx, &call.run, key, before.and_then(|run| run.submission))
}

crate::call! {
    Read GetRun { id: Id } -> InvocationDTO = get_run
}

fn get_run(call: &GetRun, tx: &mut Tx<'_>) -> RustvelloResult<Reply<InvocationDTO>> {
    if let Some(run) = tx.get::<Run>(&call.id) {
        return live_run(tx, &run).map(Reply::Now);
    }
    let id = call.id.clone();
    Ok(cold::later(tx, &call.id, move |rows, _| {
        let run = rows.map(cold_run).transpose()?.flatten();
        run.ok_or_else(|| not_found(&id))
    }))
}

/// A worker asks this for each run that it takes: it looks at the two rows of the run
/// only, so that it waits for no change of another one.
fn live_run(tx: &Tx<'_>, run: &Run) -> RustvelloResult<InvocationDTO> {
    let stat = tx.get::<Stat>(&run.id);
    run_dto_of(run, stat.as_ref(), |task| tx.peek().task(task))
}

fn cold_run(rows: &ColdRun) -> RustvelloResult<Option<InvocationDTO>> {
    let run = rows.get::<Run>();
    run.map(|run| run_dto_of(&run, rows.stat().as_ref(), |task| rows.task(task)))
        .transpose()
}

crate::call! {
    /// Those of these runs that exist.
    Read GetRuns { ids: Vec<Id> } -> Vec<InvocationDTO> = get_runs
}

fn get_runs(call: &GetRuns, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Vec<InvocationDTO>>> {
    let (mut found, mut elsewhere) = (Vec::with_capacity(call.ids.len()), Vec::new());
    for id in &call.ids {
        match tx.get::<Run>(id) {
            Some(run) => found.push(live_run(tx, &run)?),
            None => elsewhere.push(id.clone()),
        }
    }
    let view = cold::view(tx);
    if elsewhere.is_empty() || view.is_empty() {
        return Ok(Reply::Now(found));
    }
    Ok(Reply::later(move |files| {
        for id in &elsewhere {
            if let Some(rows) = view.run(files, id)? {
                found.extend(cold_run(&rows)?);
            }
        }
        Ok(found)
    }))
}

/// What there is about some of the ids that a call names, in their order. It ends early
/// when it is large.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Batch<T> {
    found: Vec<T>,
    /// How many ids it answers, from the first one on.
    asked: usize,
}

impl<T> Batch<T> {
    /// `read` gives the bytes of a thing, more or less, and the thing.
    fn of<I>(
        ids: Vec<I>,
        mut read: impl FnMut(I) -> RustvelloResult<Option<(usize, T)>>,
    ) -> RustvelloResult<Self> {
        let (mut found, mut asked, mut size) = (Vec::new(), 0, 0);
        for id in ids {
            if size >= MUCH {
                break;
            }
            asked += 1;
            if let Some((more, thing)) = read(id)? {
                size += more;
                found.push(thing);
            }
        }
        Ok(Self { found, asked })
    }
}

/// Ask about all of these, some at a time.
async fn in_batches<I, T, A>(ids: &[I], ask: impl Fn(Vec<I>) -> A) -> RustvelloResult<Vec<T>>
where
    I: Clone,
    A: Future<Output = RustvelloResult<Batch<T>>>,
{
    let (mut found, mut rest) = (Vec::with_capacity(ids.len()), ids);
    while !rest.is_empty() {
        let next = &rest[..rest.len().min(MAX_BATCH_IDS)];
        let batch = ask(next.to_vec()).await?;
        found.extend(batch.found);
        rest = &rest[batch.asked.clamp(1, next.len())..];
    }
    Ok(found)
}

crate::call! {
    Read GetCall { id: CallId } -> CallDTO = get_call
}

fn get_call(call: &GetCall, tx: &mut Tx<'_>) -> RustvelloResult<Reply<CallDTO>> {
    let (id, row) = (call.id.clone(), call_row(tx, &call.id));
    Ok(Reply::later(move |files| {
        let row = row(files)?;
        let row =
            row.ok_or_else(|| RustvelloError::state_backend(format!("call not found: {id}")))?;
        call_dto_of(&row, id.task_id, files)
    }))
}

/// The row of a call: it is in memory, or its runs may all be in files.
fn call_row(
    tx: &Tx<'_>,
    id: &CallId,
) -> impl FnOnce(&dyn Files) -> RustvelloResult<Option<Call>> + Send + 'static {
    let key = tx.task_of(&id.task_id).map(|task| CallKey::new(task, id));
    let row = key.as_ref().and_then(|key| tx.get::<Call>(key));
    // Without the task there is no such call, wherever it could be.
    let elsewhere = key.filter(|_| row.is_none());
    let elsewhere = elsewhere.map(|key| (key, cold::view(tx)));
    move |files: &dyn Files| match elsewhere {
        Some((key, view)) => {
            let run = view.run_with_call(files, &key)?;
            Ok(run.and_then(|run| run.get::<Call>()))
        }
        None => Ok(row),
    }
}

crate::call! {
    /// Those of these calls that exist.
    Read GetCalls { ids: Vec<CallId> } -> Batch<CallDTO> = get_calls
}

fn get_calls(call: &GetCalls, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Batch<CallDTO>>> {
    let rows = call.ids.iter();
    let rows: Vec<_> = rows
        .map(|id| (id.task_id.clone(), call_row(tx, id)))
        .collect();
    Ok(Reply::later(move |files| {
        Batch::of(rows, |(task, row)| {
            let Some(row) = row(files)? else {
                return Ok(None);
            };
            let size = length(&row.arguments);
            Ok(Some((size, call_dto_of(&row, task, files)?)))
        })
    }))
}

/// A worker may store what a run ended with only while it holds the run.
fn check_owner(
    tx: &Tx<'_>,
    id: &Id,
    owner: Option<&RunnerId>,
    end: InvocationStatus,
) -> RustvelloResult<()> {
    let Some(owner) = owner else {
        return Ok(());
    };
    let stat = stat(tx, id)?;
    if stat.status.status() == InvocationStatus::Running && stat.runner == Some(Id::from(owner)) {
        return Ok(());
    }
    Err(RustvelloError::OwnershipViolation {
        invocation_id: id.run(),
        from_status: stat.status.status(),
        to_status: end,
        current_owner: stat
            .runner
            .map(|runner| runner.to_string())
            .unwrap_or_default(),
        attempted_owner: owner.to_string(),
        reason: "completion payload requires current Running ownership".into(),
    })
}

crate::call! {
    /// `owner`: only while this worker runs it.
    Write SaveResult { run: Id, result: Payload, owner: Option<RunnerId> } -> () = put_result
}

fn put_result(call: &SaveResult, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    cold::wake(tx, &call.run)?;
    check_owner(
        tx,
        &call.run,
        call.owner.as_ref(),
        InvocationStatus::Success,
    )?;
    save_result(tx, call.run.clone(), &call.result)
}

crate::call! {
    Read GetResult { run: Id } -> Option<Payload> = get_result
}

fn get_result(call: &GetResult, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Option<Payload>>> {
    Ok(body_of(
        tx,
        &call.run,
        |row: Outcome| row.result,
        |files, body| files.payload(body),
    ))
}

crate::call! {
    /// `owner`: only while this worker runs it.
    Write SaveError { run: Id, error: TaskError, owner: Option<RunnerId> } -> () = put_error
}

fn put_error(call: &SaveError, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    cold::wake(tx, &call.run)?;
    check_owner(tx, &call.run, call.owner.as_ref(), InvocationStatus::Failed)?;
    save_error(tx, call.run.clone(), &call.error)
}

crate::call! {
    Read GetError { run: Id } -> Option<TaskError> = get_error
}

fn get_error(call: &GetError, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Option<TaskError>>> {
    Ok(body_of(tx, &call.run, |row: Fault| row.error, read_error))
}

fn read_error(files: &dyn Files, body: &Body) -> RustvelloResult<TaskError> {
    serde_json::from_slice(&files.body(body)?)
        .map_err(|error| RustvelloError::payload_corrupt(format!("a stored error: {error}")))
}

type Errors = Batch<(InvocationId, TaskError)>;

crate::call! {
    /// The errors of those of these runs that have one.
    Read GetErrors { runs: Vec<Id> } -> Errors = get_errors
}

fn get_errors(call: &GetErrors, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Errors>> {
    let rows = call.runs.iter();
    let rows: Vec<_> = rows
        .map(|run| (run.run(), row_of::<Fault>(tx, run)))
        .collect();
    Ok(Reply::later(move |files| {
        Batch::of(rows, |(run, row)| {
            let Some(row) = row(files)? else {
                return Ok(None);
            };
            let size = length(&row.error);
            Ok(Some((size, (run, read_error(files, &row.error)?))))
        })
    }))
}

crate::call! {
    Write AddHistory { entry: InvocationHistory } -> () = add
}

fn add(call: &AddHistory, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    cold::wake(tx, &Id::from(&call.entry.invocation_id))?;
    add_history(tx, &call.entry)
}

type History = Page<InvocationHistory, HistoryCursor>;

crate::call! {
    /// The history of one run in the order of writing, from either end.
    Read GetHistory {
        run: Id,
        after: Option<HistoryCursor>,
        size: PageSize,
        order: Order,
    } -> History = get_history
}

fn get_history(call: &GetHistory, tx: &mut Tx<'_>) -> RustvelloResult<Reply<History>> {
    let after = call.after.as_ref().map(place).transpose()?;
    let part = Part {
        after: after.map(|(_, seq)| seq),
        order: call.order,
        most: call.size.and_one(),
    };
    let live = part.of_memory(tx.table::<Hist>(), &call.run);
    let size = call.size;
    Ok(cold::later(tx, &call.run, move |run, _| {
        let rows = run.map_or(live, |run| part.of_file(run));
        let page = Page::of(rows, size, |row| cursor((row.at, row.seq, row.run.clone())));
        Ok(page.map(|row| history_dto(&row)))
    }))
}

/// A part of the history of a run.
#[derive(Clone, Copy)]
struct Part {
    /// Begin after the entry with this number.
    after: Option<u64>,
    order: Order,
    most: usize,
}

impl Part {
    fn of_memory(self, app: &App, run: &Id) -> Vec<Hist> {
        let key = |seq| (run.clone(), seq);
        match self.order {
            Order::OldestFirst => {
                let first = self.after.map_or(0, |seq| seq.saturating_add(1));
                let rows = app.range::<Hist>(key(first)..=key(u64::MAX));
                rows.take(self.most).collect()
            }
            Order::NewestFirst => {
                let rows = app.range::<Hist>(key(0)..key(self.after.unwrap_or(u64::MAX)));
                rows.rev().take(self.most).collect()
            }
        }
    }

    fn of_file(self, run: &ColdRun) -> Vec<Hist> {
        let mut rows = run.all::<Hist>();
        rows.retain(|row| {
            self.after.is_none_or(|after| match self.order {
                Order::OldestFirst => row.seq > after,
                Order::NewestFirst => row.seq < after,
            })
        });
        if self.order == Order::NewestFirst {
            rows.reverse();
        }
        rows.truncate(self.most);
        rows
    }
}

type Histories = Batch<(InvocationId, Vec<InvocationHistory>)>;

crate::call! {
    /// The last entries of each of these runs, the oldest of them first. A run without a
    /// history is left out.
    Read LastHistory { runs: Vec<Id>, most: PageSize } -> Histories = last_history
}

fn last_history(call: &LastHistory, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Histories>> {
    let part = Part {
        after: None,
        order: Order::NewestFirst,
        most: call.most.get(),
    };
    let (mut lists, mut read) = (Vec::new(), 0);
    for run in &call.runs {
        if read >= LINES {
            break;
        }
        let live = part.of_memory(tx.table::<Hist>(), run);
        read += live.len();
        lists.push((run.clone(), live, cold::files_for(tx, run)));
    }
    Ok(Reply::later(move |files| {
        Batch::of(lists, |(id, live, view)| {
            let run = view.map(|view| view.run(files, &id)).transpose()?.flatten();
            let rows = run.map_or(live, |run| part.of_file(&run));
            if rows.is_empty() {
                return Ok(None);
            }
            // The fields of an entry, and its text.
            let size = |row: &Hist| 200 + row.note.as_deref().map_or(0, str::len);
            let size = rows.iter().map(size).sum();
            Ok(Some((
                size,
                (id.run(), rows.iter().rev().map(history_dto).collect()),
            )))
        })
    }))
}

crate::call! {
    Write SetCarry { run: Id, carry: Option<Payload> } -> () = set_carry
}

fn set_carry(call: &SetCarry, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let run = call.run.clone();
    cold::wake(tx, &run)?;
    let Some(carry) = &call.carry else {
        tx.delete::<Carry>(&run)?;
        return Ok(());
    };
    let carry = tx.put_body(&encode_payload(carry))?;
    tx.put(Carry { run, carry })
}

crate::call! {
    Read GetCarry { run: Id } -> Option<Payload> = get_carry
}

fn get_carry(call: &GetCarry, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Option<Payload>>> {
    Ok(body_of(
        tx,
        &call.run,
        |row: Carry| row.carry,
        |files, body| files.payload(body),
    ))
}

/// Read the one text of a kind that a run has, wherever the run is.
fn body_of<R: Row<Key = Id>, A: 'static>(
    tx: &Tx<'_>,
    run: &Id,
    body: impl Fn(R) -> Body + Send + 'static,
    read: impl Fn(&dyn Files, &Body) -> RustvelloResult<A> + Send + 'static,
) -> Reply<Option<A>> {
    let row = row_of::<R>(tx, run);
    Reply::later(move |files| {
        let row = row(files)?;
        row.map(|row| read(files, &body(row))).transpose()
    })
}

/// The one row of a kind that a run has: it is in memory, or the run may be in a file.
fn row_of<R: Row<Key = Id>>(
    tx: &Tx<'_>,
    run: &Id,
) -> impl FnOnce(&dyn Files) -> RustvelloResult<Option<R>> + Send + 'static {
    let row = tx.get::<R>(run);
    let view = if row.is_none() {
        cold::files_for(tx, run)
    } else {
        None
    };
    let run = run.clone();
    move |files: &dyn Files| match view {
        Some(view) => Ok(view.run(files, &run)?.and_then(|run| run.get::<R>())),
        None => Ok(row),
    }
}

/// Delete these rows, as long as there is room in the slice.
fn delete_all<R: Row>(tx: &mut Tx<'_>, keys: Vec<R::Key>, room: &mut usize) -> RustvelloResult<()> {
    *room = room.saturating_sub(keys.len());
    for key in keys {
        tx.delete::<R>(&key)?;
    }
    Ok(())
}

crate::call! {
    /// Remove what the state backend knows of one run. `true`: more is left.
    Write PurgeRun { run: Id } -> bool = purge_run
}

/// PURGE RECORDS (state, Celler): every row of a run that is not the business of
/// the orchestrator part. The run itself goes last, so a purge that was cut
/// short goes on.
fn purge_run(call: &PurgeRun, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let id = &call.run;
    let mut room = DELETES;
    cold::forget_state(tx, id)?;

    let keys = tx
        .app()
        .range::<Hist>((id.clone(), 0)..=(id.clone(), u64::MAX))
        .take(room)
        .map(|row| row.key())
        .collect();
    delete_all::<Hist>(tx, keys, &mut room)?;

    let keys = super::flows::data_keys(tx.app(), id).take(room).collect();
    delete_all::<FlowData>(tx, keys, &mut room)?;

    if room == 0 {
        return Ok(true);
    }
    tx.delete::<Outcome>(id)?;
    tx.delete::<Fault>(id)?;
    tx.delete::<Carry>(id)?;
    tx.delete::<FlowRun>(id)?;
    let was_here = tx.has::<Run>(id);
    delete_run(tx, id)?;
    if was_here && !tx.has::<Stat>(id) {
        note(tx, id)?;
    }
    Ok(false)
}

crate::call! {
    /// Remove a slice of everything that the state backend holds. `true`: more is left.
    Write PurgeState {} -> bool = purge_state
}

fn purge_state(_: &PurgeState, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let mut room = DELETES;
    cold::clear_state(tx, &mut room)?;
    clear_runs(tx, &mut room)?;
    clear::<Call>(tx, &mut room)?;
    clear::<Outcome>(tx, &mut room)?;
    clear::<Fault>(tx, &mut room)?;
    clear::<Carry>(tx, &mut room)?;
    clear::<Hist>(tx, &mut room)?;
    clear::<FlowRun>(tx, &mut room)?;
    clear::<FlowData>(tx, &mut room)?;
    clear::<AppInfo>(tx, &mut room)?;
    clear::<RunnerInfo>(tx, &mut room)?;
    // Without its head a join is not there, so nobody sees one without members.
    clear::<JoinHead>(tx, &mut room)?;
    clear::<JoinPart>(tx, &mut room)?;
    clear::<JoinEnds>(tx, &mut room)?;
    clear::<JoinPlan>(tx, &mut room)?;
    Ok(room == 0)
}

/// The ids of runs that have no status any more are gone with them: note them.
fn clear_runs(tx: &mut Tx<'_>, room: &mut usize) -> RustvelloResult<()> {
    // A run and its note: two rows.
    let half = room.div_ceil(2);
    let ids: Vec<Id> = tx.app().all::<Run>().take(half).map(|run| run.id).collect();
    *room = room.saturating_sub(ids.len());
    for id in &ids {
        if !tx.has::<Stat>(id) {
            note(tx, id)?;
        }
    }
    delete_all::<Run>(tx, ids, room)
}

crate::call! {
    Read StateSizes {} -> Sizes = sizes
}

/// Numbers about the state of one app, for people.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct Sizes {
    runs: u64,
    calls: u64,
    results: u64,
    errors: u64,
    history: u64,
    workflows: u64,
    open_joins: u64,
    joins: u64,
    runners: u64,
    /// Finished runs that are in files, the files, and their bytes.
    cold_runs: u64,
    cold_files: u64,
    cold_bytes: u64,
    /// Times of the first and the last history entry.
    first: Option<i64>,
    last: Option<i64>,
}

fn sizes(_: &StateSizes, tx: &mut Tx<'_>) -> RustvelloResult<Sizes> {
    let app = tx.app();
    let index = app.index();
    let history = &index.base.history;
    let files = || index.cold.view.files.values();
    let cold_runs = files().map(|file| u64::from(file.states)).sum();
    let times = || files().filter_map(|file| file.history);
    Ok(Sizes {
        runs: app.len::<Run>() as u64 + cold_runs,
        cold_runs,
        cold_files: files().count() as u64,
        cold_bytes: files().map(|file| file.size).sum(),
        calls: app.len::<Call>() as u64,
        results: app.len::<Outcome>() as u64,
        errors: app.len::<Fault>() as u64,
        history: app.len::<Hist>() as u64,
        workflows: app.len::<FlowRun>() as u64 + index.cold.flows.values().sum::<u64>(),
        open_joins: index.state.open_joins.len() as u64,
        joins: app.len::<JoinHead>() as u64,
        runners: app.len::<RunnerInfo>() as u64,
        first: (history.first().map(|entry| entry.0).into_iter())
            .chain(times().map(|(first, _)| first))
            .min(),
        last: (history.last().map(|entry| entry.0).into_iter())
            .chain(times().map(|(_, last)| last))
            .max(),
    })
}

#[async_trait]
impl StateBackendCore for CellerStateBackend {
    fn publication_domain(&self) -> Option<rustvello_core::publication::PublicationDomain> {
        Some(self.link.domain())
    }

    async fn upsert_invocation(
        &self,
        invocation: &InvocationDTO,
        call: &CallDTO,
    ) -> RustvelloResult<()> {
        self.link
            .call(SaveRun {
                run: invocation.clone(),
                call: call.clone(),
            })
            .await
    }

    async fn get_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<InvocationDTO> {
        self.link
            .call(GetRun {
                id: invocation_id.into(),
            })
            .await
    }

    async fn get_call(&self, call_id: &CallId) -> RustvelloResult<CallDTO> {
        self.link
            .call(GetCall {
                id: call_id.clone(),
            })
            .await
    }

    async fn get_invocations(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<InvocationDTO>> {
        let mut found = Vec::with_capacity(ids.len());
        for ids in ids.chunks(MAX_BATCH_IDS) {
            let ids = ids.iter().map(Id::from).collect();
            found.extend(self.link.call(GetRuns { ids }).await?);
        }
        Ok(found)
    }

    async fn get_calls(&self, ids: &[CallId]) -> RustvelloResult<Vec<CallDTO>> {
        in_batches(ids, |ids| self.link.call(GetCalls { ids })).await
    }

    async fn store_result(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
    ) -> RustvelloResult<()> {
        self.link
            .call(SaveResult {
                run: invocation_id.into(),
                result: result.clone(),
                owner: None,
            })
            .await
    }

    async fn store_result_for_runner(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        self.link
            .call(SaveResult {
                run: invocation_id.into(),
                result: result.clone(),
                owner: Some(runner_id.clone()),
            })
            .await
    }

    async fn get_result(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<Payload>> {
        self.link
            .call(GetResult {
                run: invocation_id.into(),
            })
            .await
    }

    async fn store_error(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
    ) -> RustvelloResult<()> {
        self.link
            .call(SaveError {
                run: invocation_id.into(),
                error: error.clone(),
                owner: None,
            })
            .await
    }

    async fn store_error_for_runner(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        self.link
            .call(SaveError {
                run: invocation_id.into(),
                error: error.clone(),
                owner: Some(runner_id.clone()),
            })
            .await
    }

    async fn get_error(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<TaskError>> {
        self.link
            .call(GetError {
                run: invocation_id.into(),
            })
            .await
    }

    async fn get_errors(
        &self,
        ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, TaskError)>> {
        let runs: Vec<Id> = ids.iter().map(Id::from).collect();
        in_batches(&runs, |runs| self.link.call(GetErrors { runs })).await
    }

    async fn add_history(&self, history: &InvocationHistory) -> RustvelloResult<()> {
        self.link
            .call(AddHistory {
                entry: history.clone(),
            })
            .await
    }

    async fn list_history(
        &self,
        invocation_id: &InvocationId,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        self.link
            .call(GetHistory {
                run: invocation_id.into(),
                after: after.cloned(),
                size,
                order,
            })
            .await
    }

    async fn get_histories(
        &self,
        ids: &[InvocationId],
        most: PageSize,
    ) -> RustvelloResult<Vec<(InvocationId, Vec<InvocationHistory>)>> {
        let runs: Vec<Id> = ids.iter().map(Id::from).collect();
        in_batches(&runs, |runs| self.link.call(LastHistory { runs, most })).await
    }

    async fn set_retry_carry(
        &self,
        invocation_id: &InvocationId,
        carry: Option<&Payload>,
    ) -> RustvelloResult<()> {
        self.link
            .call(SetCarry {
                run: invocation_id.into(),
                carry: carry.cloned(),
            })
            .await
    }

    async fn get_retry_carry(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<Payload>> {
        self.link
            .call(GetCarry {
                run: invocation_id.into(),
            })
            .await
    }

    async fn purge(&self) -> RustvelloResult<()> {
        while self.link.call(PurgeState {}).await? {}
        Ok(())
    }

    async fn purge_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<PurgedState> {
        while self
            .link
            .call(PurgeRun {
                run: invocation_id.into(),
            })
            .await?
        {}
        Ok(PurgedState::default())
    }

    fn backend_name(&self) -> &'static str {
        "Celler"
    }

    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        let Ok(sizes) = self.link.call(StateSizes {}).await else {
            return Vec::new();
        };
        // What belongs to runs in files is not counted one by one.
        let live = |all, in_memory| if sizes.cold_runs == 0 { all } else { in_memory };
        let mut stats: Vec<(&'static str, String)> = [
            ("Invocations", sizes.runs),
            ("Invocations In Files", sizes.cold_runs),
            ("Files Of Finished Runs", sizes.cold_files),
            ("Bytes In These Files", sizes.cold_bytes),
            (live("Calls", "Calls In Memory"), sizes.calls),
            (live("Results", "Results In Memory"), sizes.results),
            (live("Errors", "Errors In Memory"), sizes.errors),
            (
                live("History Entries", "History Entries In Memory"),
                sizes.history,
            ),
            ("Workflows", sizes.workflows),
            ("Joins", sizes.joins),
            ("Open Joins", sizes.open_joins),
            ("Runner Contexts", sizes.runners),
        ]
        .into_iter()
        .map(|(name, n)| (name, n.to_string()))
        .collect();
        for (name, at) in [
            ("Oldest Record", sizes.first),
            ("Newest Record", sizes.last),
        ] {
            if let Some(at) = at {
                stats.push((name, time(at).format("%Y-%m-%d %H:%M:%S").to_string()));
            }
        }
        stats
    }
}

#[cfg(test)]
#[path = "runs_tests.rs"]
mod tests;
