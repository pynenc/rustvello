//! Workers in pages, and what they did: who lives, which runs lost their worker, the turns
//! of the global service, attempts and history. How a page is made: [`super::pages`].

use std::cmp::Reverse;
use std::ops::Bound;
use std::time::Duration;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{ActiveRunnerInfo, AtomicServiceExecution};
use rustvello_core::page::{
    ActiveRunnerFilter, Count, HistoryCursor, Order, Page, PageSize, RunnerFilter, SinceCursor,
    StaleRun, TimeRange, TurnCursor, MAX_BATCH_IDS,
};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::identifiers::RunnerId;
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatus;

use super::pages::{fill, walk, Largest, Tally, VISITS};
use super::publication::last_sign;
use super::runners::read;
use super::runs::CellerStateBackend;
use super::shared::history_dto;
use super::status::CellerOrchestrator;
use crate::call::{Entry, Reply};
use crate::cold::merge::{by_attempt, by_time, by_time_down, Merge, Moment};
use crate::cold::ColdView;
use crate::id::{micros, time, Id};
use crate::rows::work::{Service, Worker};
use crate::rows::{Hist, RunnerInfo, St, Stat};
use crate::state::App;
use crate::tx::Tx;

pub(crate) const CALLS: &[Entry] = &[
    Entry::of::<ListStale>(),
    Entry::of::<ListWorkers>(),
    Entry::of::<SignsOfLife>(),
    Entry::of::<CountWorkers>(),
    Entry::of::<ListTurns>(),
    Entry::of::<GetRunners>(),
    Entry::of::<ListRunners>(),
    Entry::of::<ListAttempts>(),
    Entry::of::<CountAttempts>(),
    Entry::of::<ListHistory>(),
];

/// So long ago in store time.
fn ago(tx: &Tx<'_>, time: Duration) -> i64 {
    let time = i64::try_from(time.as_micros()).unwrap_or(i64::MAX);
    tx.store_now().saturating_sub(time)
}

// ---------------------------------------------------------------------------
// Signs of life
// ---------------------------------------------------------------------------

type StaleRuns = Page<StaleRun, SinceCursor>;

crate::call! {
    /// Runs without a sign for longer than `older`, the longest in their status first. What
    /// decides is the store's own time (rule 16): that of the last sign of its worker for a
    /// run in `Running`, that of the change of status for the others.
    Read ListStale {
        status: InvocationStatus,
        older: Duration,
        after: Option<SinceCursor>,
        size: PageSize,
    } -> StaleRuns = list_stale
}

fn list_stale(call: &ListStale, tx: &mut Tx<'_>) -> RustvelloResult<StaleRuns> {
    let app = tx.app();
    let base = &app.index().base;
    let status = St::from(call.status);
    let after = call.after.as_ref();
    let after = after.map(|after| (micros(after.since), Id::from(&after.id)));
    let tasks = base.task_status.keys().filter(|(_, of)| *of == status);
    let lists = tasks.map(|&(task, _)| {
        let from = match &after {
            Some((since, id)) => Bound::Excluded((task, status, *since, id.clone())),
            None => Bound::Included((task, status, i64::MIN, Id::first())),
        };
        let keys = base.by_task.range((from, Bound::Unbounded));
        keys.take_while(move |key| (key.0, key.1) == (task, status))
            .map(|key| Reverse((key.2, key.3.clone())))
    });
    let entries = Largest::new(lists.collect()).map(|Reverse(key)| key);
    let since = ago(tx, call.older);
    let stale = walk(entries, call.size, |(_, id)| {
        let is_stale = |stat: &Stat| last_sign(app, stat) < since;
        app.get::<Stat>(id).filter(is_stale).map(drop)
    });
    stale.page(
        Vec::new(),
        call.size,
        |(since, id)| SinceCursor::new(time(since), id.run()),
        |(since, id), ()| {
            Ok(Some(StaleRun {
                invocation_id: id.run(),
                since: time(*since),
            }))
        },
    )
}

type Workers = Page<ActiveRunnerInfo, RunnerId>;

crate::call! {
    /// Workers with a recent sign of life, by id.
    Read ListWorkers {
        filter: ActiveRunnerFilter,
        after: Option<RunnerId>,
        size: PageSize,
    } -> Workers = list_workers
}

fn list_workers(call: &ListWorkers, tx: &mut Tx<'_>) -> RustvelloResult<Workers> {
    let app = tx.app();
    let first = ago(tx, call.filter.seen_within);
    let kind = call.filter.can_run_atomic_service;
    let from = call.after.as_ref().map(Id::from);
    let from = from.map_or(Bound::Unbounded, Bound::Excluded);
    let ids = app.range::<Worker>((from, Bound::Unbounded));
    let workers = walk(ids.map(|worker| worker.id), call.size, |id| {
        app.get::<Worker>(id).filter(|worker| {
            worker.beat >= first && kind.is_none_or(|runs| worker.runs_service == runs)
        })
    });
    workers.page(
        Vec::new(),
        call.size,
        |id| id.runner(),
        |_, worker| Ok(Some(worker_dto(&worker))),
    )
}

fn worker_dto(worker: &Worker) -> ActiveRunnerInfo {
    ActiveRunnerInfo {
        runner_id: worker.id.runner(),
        creation_time: time(worker.created),
        last_heartbeat: time(worker.seen),
        can_run_atomic_service: worker.runs_service,
        last_service_start: worker.service_start.map(time),
        last_service_end: worker.service_end.map(time),
    }
}

crate::call! {
    /// The records of these workers, however old their last sign is.
    Read SignsOfLife { runners: Vec<RunnerId> } -> Vec<ActiveRunnerInfo> = signs_of_life
}

fn signs_of_life(call: &SignsOfLife, tx: &mut Tx<'_>) -> RustvelloResult<Vec<ActiveRunnerInfo>> {
    let app = tx.app();
    let ids = call.runners.iter().take(MAX_BATCH_IDS).map(Id::from);
    let workers = ids.filter_map(|id| app.get::<Worker>(&id));
    Ok(workers.map(|worker| worker_dto(&worker)).collect())
}

/// Store time of a sign of life, and whose.
type Beat = (i64, Id);

crate::call! {
    /// How many whole workers, without the slots inside them, gave a sign of life in this
    /// last time; and where to go on.
    Read CountWorkers { within: Duration, after: Option<Beat> } -> (usize, Option<Beat>) = count_workers
}

fn count_workers(call: &CountWorkers, tx: &mut Tx<'_>) -> RustvelloResult<(usize, Option<Beat>)> {
    let app = tx.app();
    let from = match &call.after {
        Some(after) => Bound::Excluded(after.clone()),
        None => Bound::Included((ago(tx, call.within), Id::first())),
    };
    let beats = &app.index().work.beats;
    let mut found = 0;
    for (step, beat) in beats.range((from, Bound::Unbounded)).enumerate() {
        let worker = app.see::<Worker>(&beat.1);
        found += usize::from(worker.is_some_and(|worker| worker.runs_service));
        if step + 1 == VISITS {
            return Ok((found, Some(beat.clone())));
        }
    }
    Ok((found, None))
}

type Turns = Page<AtomicServiceExecution, TurnCursor>;

crate::call! {
    /// The turns of the global service that are kept, of all workers or of one, the last
    /// one first. They are few ([`super::workers::SERVICES`]).
    Read ListTurns {
        runner: Option<RunnerId>,
        after: Option<TurnCursor>,
        size: PageSize,
    } -> Turns = list_turns
}

fn list_turns(call: &ListTurns, tx: &mut Tx<'_>) -> RustvelloResult<Turns> {
    let runner = call.runner.as_ref().map(Id::from);
    let turns = tx.app().all::<Service>();
    let turns = turns
        .filter(|service| runner.as_ref().is_none_or(|id| service.worker == *id))
        .map(|service| AtomicServiceExecution {
            runner_id: service.worker.to_string(),
            start: time(service.start),
            end: time(service.end),
        });
    let place = |turn: &AtomicServiceExecution| {
        TurnCursor::new(turn.start, RunnerId::from(turn.runner_id.as_str()))
    };
    let (after, order) = (call.after.as_ref(), Order::NewestFirst);
    Ok(Page::pick(turns, after, call.size, order, place))
}

// ---------------------------------------------------------------------------
// Contexts
// ---------------------------------------------------------------------------

crate::call! {
    /// The contexts of those of these workers that have one.
    Read GetRunners { runners: Vec<String> } -> Vec<StoredRunnerContext> = get_runners
}

fn get_runners(
    call: &GetRunners,
    tx: &mut Tx<'_>,
) -> RustvelloResult<Reply<Vec<StoredRunnerContext>>> {
    let ids = call.runners.iter().map(|id| Id::new(id));
    let infos: Vec<RunnerInfo> = ids.filter_map(|id| tx.get::<RunnerInfo>(&id)).collect();
    Ok(Reply::Ready(Box::new(move || {
        infos.iter().map(read).collect()
    })))
}

type Contexts = Page<StoredRunnerContext, RunnerId>;

crate::call! {
    /// Contexts of workers, by id.
    Read ListRunners { filter: RunnerFilter, after: Option<RunnerId>, size: PageSize } -> Contexts = list_runners
}

fn list_runners(call: &ListRunners, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Contexts>> {
    let app = tx.app();
    let prefix = call.filter.id_prefix.as_deref().unwrap_or_default();
    // Ids stand in the order of their text, so those with a prefix are neighbours.
    let first = Id::new(prefix);
    let from = match call.after.as_ref().map(Id::from) {
        Some(after) if after >= first => Bound::Excluded(after),
        _ => Bound::Included(first),
    };
    let ids: Box<dyn Iterator<Item = Id> + '_> = match &call.filter.parent {
        None => {
            let infos = app.range::<RunnerInfo>((from, Bound::Unbounded));
            Box::new(infos.map(|info| info.id))
        }
        Some(parent) => {
            let parent = Id::new(parent);
            let from = from.map(|id| (parent.clone(), id));
            let children = &app.index().base.runners_by_parent;
            let children = children.range((from, Bound::Unbounded));
            let children = children.take_while(move |child| child.0 == parent);
            Box::new(children.map(|child| child.1.clone()))
        }
    };
    let ids = ids.take_while(|id| id.with_text(|id| id.starts_with(prefix)));
    let size = call.size;
    let infos = walk(ids, size, |id| app.get::<RunnerInfo>(id));
    Ok(Reply::Ready(Box::new(move || {
        let cursor = |id: Id| id.runner();
        infos.page(Vec::new(), size, cursor, |_, info| read(&info).map(Some))
    })))
}

// ---------------------------------------------------------------------------
// History
// ---------------------------------------------------------------------------

/// The place of a history entry. Its number tells it from all others.
pub(super) fn cursor((at, seq, _): Moment) -> HistoryCursor {
    HistoryCursor::new(time(at), seq.to_string())
}

/// Time and number of the entry that a cursor names.
pub(super) fn place(cursor: &HistoryCursor) -> RustvelloResult<(i64, u64)> {
    let seq = cursor.entry.parse::<u64>().map_err(|_| {
        RustvelloError::state_backend(format!(
            "{:?} is no place in a history of this store: ask for the first page again",
            cursor.entry
        ))
    })?;
    Ok((micros(cursor.at), seq))
}

/// Where a walk down goes on. No run has an empty id, so the entry itself is not in it.
fn before(cursor: Option<&HistoryCursor>) -> RustvelloResult<Option<Moment>> {
    let place = cursor.map(place).transpose()?;
    Ok(place.map(|(at, seq)| (at, seq, Id::first())))
}

type History = Page<InvocationHistory, HistoryCursor>;

fn entry(app: &App, (_, seq, run): &Moment) -> Option<Option<Hist>> {
    app.get::<Hist>(&(run.clone(), *seq)).map(Some)
}

fn line<K>(_: &K, row: Option<Hist>) -> RustvelloResult<Option<InvocationHistory>> {
    Ok(row.as_ref().map(history_dto))
}

crate::call! {
    /// What a worker began to run, the last start first.
    Read ListAttempts { runner: Id, after: Option<HistoryCursor>, size: PageSize } -> History = list_attempts
}

/// The attempts of a worker in memory, before `before`.
fn attempts_of<'a>(
    app: &'a App,
    runner: &Id,
    before: Option<&Moment>,
) -> impl Iterator<Item = Reverse<Moment>> + 'a {
    let (at, seq) = before.map_or((i64::MAX, 0), |before| (before.0, before.1));
    let first = (runner.clone(), i64::MIN, 0, Id::first());
    let end = (runner.clone(), at, seq, Id::first());
    let attempts = app.index().base.attempts.range(first..end).rev();
    attempts.map(|(_, at, seq, run)| Reverse((*at, *seq, run.clone())))
}

fn list_attempts(call: &ListAttempts, tx: &mut Tx<'_>) -> RustvelloResult<Reply<History>> {
    let app = tx.app();
    let before = before(call.after.as_ref())?;
    let entries = attempts_of(app, &call.runner, before.as_ref());
    let live = walk(entries, call.size, |Reverse(key)| entry(app, key));
    let (view, runner, size) = (ColdView::of(app), call.runner.clone(), call.size);
    Ok(Reply::later(move |files| {
        let sources = by_attempt(&view, files, &runner, before.as_ref());
        live.page(sources, size, |Reverse(key)| cursor(key), line)
    }))
}

crate::call! {
    /// How many attempts a worker began, counted no further than `most`.
    Read CountAttempts { runner: Id, most: u64 } -> Count = count_attempts
}

fn count_attempts(call: &CountAttempts, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Count>> {
    let app = tx.app();
    let mut tally = Tally::new(call.most);
    let entries = attempts_of(app, &call.runner, None);
    tally.walk(entries.map(|_| Ok(true)), VISITS)?;
    let view = ColdView::of(app);
    if !tally.goes_on() || view.is_empty() {
        return Ok(Reply::Now(tally.count()));
    }
    let runner = call.runner.clone();
    Ok(Reply::later(move |files| {
        let entries = Merge::new(Vec::new(), by_attempt(&view, files, &runner, None));
        tally.walk(entries.map(|entry| entry.map(|_| true)), VISITS)?;
        Ok(tally.count())
    }))
}

crate::call! {
    /// The history of all runs in a stretch of time.
    Read ListHistory {
        range: TimeRange,
        after: Option<HistoryCursor>,
        size: PageSize,
        order: Order,
    } -> History = list_history
}

fn list_history(call: &ListHistory, tx: &mut Tx<'_>) -> RustvelloResult<Reply<History>> {
    let app = tx.app();
    let history = &app.index().base.history;
    let (view, size) = (ColdView::of(app), call.size);
    let range = (micros(call.range.start), micros(call.range.end));
    let first = (range.0, 0, Id::first());
    let end = (range.1.saturating_add(1), 0, Id::first());
    if call.order == Order::NewestFirst {
        let before = before(call.after.as_ref())?;
        let end = match &before {
            Some(before) => before.clone().min(end),
            None => end,
        };
        let entries = history.range(first..end).rev();
        let entries = entries.map(|key| Reverse(key.clone()));
        let live = walk(entries, size, |Reverse(key)| entry(app, key));
        return Ok(Reply::later(move |files| {
            let sources = by_time_down(&view, files, range, before.as_ref());
            live.page(sources, size, |Reverse(key)| cursor(key), line)
        }));
    }
    let after = call.after.as_ref().map(place).transpose()?;
    // The next number at the same time: no entry of an empty id stands there.
    let after = after.map(|(at, seq)| (at, seq.saturating_add(1), Id::first()));
    let from = match &after {
        Some(after) => after.clone().max(first),
        None => first,
    };
    let live = walk(history.range(from..end).cloned(), size, |key| {
        entry(app, key)
    });
    Ok(Reply::later(move |files| {
        let sources = by_time(&view, files, range, after.as_ref());
        live.page(sources, size, cursor, line)
    }))
}

// ---------------------------------------------------------------------------
// The adapters
// ---------------------------------------------------------------------------

impl CellerOrchestrator {
    pub(crate) async fn page_of_stale(
        &self,
        status: InvocationStatus,
        older: Duration,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<StaleRun, SinceCursor>> {
        fill(size, after.cloned(), |after, size| {
            self.link.call(ListStale {
                status,
                older,
                after,
                size,
            })
        })
        .await
    }

    pub(crate) async fn page_of_workers(
        &self,
        filter: &ActiveRunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ActiveRunnerInfo, RunnerId>> {
        fill(size, after.cloned(), |after, size| {
            let filter = filter.clone();
            self.link.call(ListWorkers {
                filter,
                after,
                size,
            })
        })
        .await
    }

    pub(crate) async fn how_many_workers(&self, within: Duration) -> RustvelloResult<usize> {
        let (mut total, mut after) = (0, None);
        loop {
            let (found, more) = self.link.call(CountWorkers { within, after }).await?;
            total += found;
            after = more;
            if after.is_none() {
                return Ok(total);
            }
        }
    }

    pub(crate) async fn page_of_turns(
        &self,
        runner: Option<&RunnerId>,
        after: Option<&TurnCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<AtomicServiceExecution, TurnCursor>> {
        self.link
            .call(ListTurns {
                runner: runner.cloned(),
                after: after.cloned(),
                size,
            })
            .await
    }
}

impl CellerStateBackend {
    pub(crate) async fn runner_contexts(
        &self,
        ids: &[String],
    ) -> RustvelloResult<Vec<StoredRunnerContext>> {
        let mut contexts = Vec::with_capacity(ids.len());
        for ids in ids.chunks(MAX_BATCH_IDS) {
            let runners = ids.to_vec();
            contexts.extend(self.link.call(GetRunners { runners }).await?);
        }
        Ok(contexts)
    }

    pub(crate) async fn page_of_runners(
        &self,
        filter: &RunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<StoredRunnerContext, RunnerId>> {
        self.link
            .call(ListRunners {
                filter: filter.clone(),
                after: after.cloned(),
                size,
            })
            .await
    }

    pub(crate) async fn page_of_attempts(
        &self,
        runner_id: &str,
        after: Option<&HistoryCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        self.link
            .call(ListAttempts {
                runner: Id::new(runner_id),
                after: after.cloned(),
                size,
            })
            .await
    }

    pub(crate) async fn how_many_attempts(
        &self,
        runner_id: &str,
        most: u64,
    ) -> RustvelloResult<Count> {
        let runner = Id::new(runner_id);
        self.link.call(CountAttempts { runner, most }).await
    }

    pub(crate) async fn page_of_history(
        &self,
        range: TimeRange,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        self.link
            .call(ListHistory {
                range,
                after: after.cloned(),
                size,
                order,
            })
            .await
    }
}
