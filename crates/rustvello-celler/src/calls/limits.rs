//! Concurrency limits, the runs they made wait, and who waits for whom.

use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rustvello_core::broker::validate_routing;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{
    OrchestratorBlocking, OrchestratorConcurrency, ParkedInvocation, MAX_WAITING_BLOCK,
};
use rustvello_core::page::{Page, PageSize, SinceCursor};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use crate::call;
use crate::call::Entry as Listed;
use crate::calls::broker::{micros, SLICE};
use crate::calls::cold;
use crate::calls::pages::numbers;
use crate::calls::rate::is_in_line;
use crate::calls::shared::ids;
use crate::calls::status::CellerOrchestrator;
use crate::id::{micros as time_micros, Id, Sym};
use crate::rows::work::{pairs, whole, Parked, Place, Wait};
use crate::rows::{St, Stat};
use crate::state::App;
use crate::tx::Tx;

pub(crate) const CALLS: &[Listed] = &[
    Listed::of::<CountActive>(),
    Listed::of::<IndexPlace>(),
    Listed::of::<TakePlace>(),
    Listed::of::<GiveBackPlace>(),
    Listed::of::<ReleaseStale>(),
    Listed::of::<Park>(),
    Listed::of::<WakeNext>(),
    Listed::of::<ParkedKeys>(),
    Listed::of::<ListParked>(),
    Listed::of::<ParkedAmong>(),
    Listed::of::<RaiseParked>(),
    Listed::of::<Unpark>(),
    Listed::of::<WaitFor>(),
    Listed::of::<StopWaiting>(),
    Listed::of::<Waiters>(),
    Listed::of::<ReleaseWaiters>(),
];

// ---------------------------------------------------------------------------
// Places
// ---------------------------------------------------------------------------

/// Whether the place of a run with this status may be left over from an attempt.
fn is_loose(app: &App, run: &Id) -> bool {
    app.get::<Stat>(run).is_none_or(|stat| {
        let status = stat.status.status();
        status.is_terminal()
            || matches!(
                status,
                InvocationStatus::Retry | InvocationStatus::ConcurrencyControlled
            )
    })
}

fn holds(place: &Place, task: Sym, asked: &[u128]) -> bool {
    place.task == task && asked.iter().all(|pair| place.pairs.contains(pair))
}

/// Other runs that hold all these arguments: what a limit counts. May stop
/// counting at `enough`.
fn held_by_others(app: &App, task: Sym, asked: &[u128], run: &Id, enough: u64) -> u64 {
    let work = &app.index().work;
    let counted = match (work.key_of_places(task, asked), asked) {
        (None, _) => return 0,
        (Some((pair, true)), [_]) => work.places_with.get(&(task, pair)),
        (Some((all, true)), _) => work.places_whole.get(&(task, all)),
        (Some((rarest, false)), _) => {
            return work
                .places
                .range((task, rarest, Id::first())..)
                .take_while(|(of, with, _)| (*of, *with) == (task, rarest))
                .filter(|(_, _, holder)| holder != run)
                .filter_map(|(_, _, holder)| app.get::<Place>(holder))
                .filter(|place| holds(place, task, asked))
                .take(usize::try_from(enough).unwrap_or(usize::MAX))
                .count() as u64;
        }
    };
    let own = app
        .get::<Place>(run)
        .is_some_and(|place| holds(&place, task, asked));
    counted.copied().unwrap_or(0) - u64::from(own)
}

/// Give a run a place, or confirm the one it has.
pub(crate) fn reserve(
    tx: &mut Tx<'_>,
    run: &Id,
    task: Sym,
    asked: Vec<u128>,
) -> RustvelloResult<()> {
    let mut all = asked;
    if let Some(place) = tx.get::<Place>(run).filter(|place| place.task == task) {
        all.extend(place.pairs);
        all.sort_unstable();
        all.dedup();
    }
    let place = Place {
        run: run.clone(),
        task,
        pairs: all,
        at: tx.store_now(),
        loose: is_loose(tx.app(), run),
    };
    tx.put(place)
}

/// The run may have left the statuses in which a place is its own: then
/// maintenance takes the place back if nobody does before.
pub(crate) fn loosen(tx: &mut Tx<'_>, run: &Id) -> RustvelloResult<()> {
    let Some(place) = tx.get::<Place>(run).filter(|place| !place.loose) else {
        return Ok(());
    };
    if is_loose(tx.app(), run) {
        tx.put(Place {
            loose: true,
            ..place
        })?;
    }
    Ok(())
}

call! {
    /// Runs of a task that a worker has, up to `enough`; with arguments only those
    /// that have a place with them.
    Read CountActive {
        task: TaskId,
        arguments: Option<SerializedArguments>,
        enough: u64,
    } -> u64 = count_active
}

fn count_active(call: &CountActive, tx: &mut Tx<'_>) -> RustvelloResult<u64> {
    let app = tx.app();
    let Some(task) = app.task_sym(&call.task) else {
        return Ok(0);
    };
    let base = &app.index().base;
    let active = [InvocationStatus::Pending, InvocationStatus::Running].map(St::from);
    let Some(arguments) = &call.arguments else {
        let count = |status| base.task_status.get(&(task, status)).copied();
        return Ok(active.into_iter().filter_map(count).sum());
    };
    let asked = pairs(arguments);
    let enough = usize::try_from(call.enough).unwrap_or(usize::MAX);
    let runs = active
        .into_iter()
        .flat_map(|status| {
            base.by_task
                .range((task, status, i64::MIN, Id::first())..)
                .take_while(move |(of, with, _, _)| (*of, *with) == (task, status))
        })
        .filter_map(|(_, _, _, run)| app.get::<Place>(run))
        .filter(|place| holds(place, task, &asked))
        .take(enough)
        .count();
    Ok(runs as u64)
}

call! {
    /// Note the arguments of a run, which count for the limit from now on.
    Write IndexPlace {
        run: InvocationId,
        task: TaskId,
        arguments: SerializedArguments,
    } -> () = index_place
}

fn index_place(call: &IndexPlace, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let task = tx.task(&call.task)?;
    reserve(tx, &Id::from(&call.run), task, pairs(&call.arguments))
}

call! {
    /// Take or confirm a place if fewer than `limit` others have one.
    Write TakePlace {
        run: InvocationId,
        task: TaskId,
        arguments: SerializedArguments,
        limit: u32,
    } -> bool = take_place
}

fn take_place(call: &TakePlace, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let run = Id::from(&call.run);
    let asked = pairs(&call.arguments);
    let limit = u64::from(call.limit);
    let others = tx.app().task_sym(&call.task).map_or(0, |task| {
        held_by_others(tx.app(), task, &asked, &run, limit)
    });
    if others >= limit {
        return Ok(false);
    }
    let task = tx.task(&call.task)?;
    reserve(tx, &run, task, asked)?;
    Ok(true)
}

call! {
    /// The run needs its place no longer.
    Write GiveBackPlace { run: InvocationId } -> () = give_back_place
}

fn give_back_place(call: &GiveBackPlace, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    tx.delete::<Place>(&Id::from(&call.run)).map(drop)
}

/// The place a walk goes on after.
type LoosePlace = (i64, Id);

call! {
    /// Take back places whose run no longer needs one, a slice at a time.
    Write ReleaseStale {
        held_for: Duration,
        limit: usize,
        after: Option<LoosePlace>,
    } -> (Vec<TaskId>, Option<LoosePlace>) = release_stale, asks = true
}

fn release_stale(
    call: &ReleaseStale,
    tx: &mut Tx<'_>,
) -> RustvelloResult<(Vec<TaskId>, Option<LoosePlace>)> {
    let last = tx.store_now().saturating_sub(micros(call.held_for));
    let from = call.after.clone().map_or(Bound::Unbounded, Bound::Excluded);
    let places: Vec<LoosePlace> = tx
        .app()
        .index()
        .work
        .loose
        .range((from, Bound::Unbounded))
        .take_while(|(at, _)| *at <= last)
        .take(SLICE)
        .cloned()
        .collect();
    let mut next = places.last().filter(|_| places.len() == SLICE).cloned();
    let mut tasks = Vec::new();
    for (at, run) in places {
        let Some(place) = tx.get::<Place>(&run) else {
            continue;
        };
        if !is_loose(tx.app(), &run) {
            tx.put(Place {
                loose: false,
                ..place
            })?;
        } else if !is_in_line(tx.app(), &run) {
            tx.delete::<Place>(&run)?;
            tasks.push(tx.app().task(place.task)?);
            if tasks.len() >= call.limit {
                next = Some((at, run));
                break;
            }
        }
    }
    Ok((tasks, next))
}

// ---------------------------------------------------------------------------
// Parked runs
// ---------------------------------------------------------------------------

fn decode(parked: &Parked) -> RustvelloResult<ParkedInvocation> {
    serde_json::from_str(&parked.json).map_err(|error| RustvelloError::Serialization {
        message: format!("parked invocation: {error}"),
    })
}

fn encode(parked: &ParkedInvocation) -> RustvelloResult<Box<str>> {
    let json = serde_json::to_string(parked).map_err(|error| RustvelloError::Serialization {
        message: format!("parked invocation: {error}"),
    })?;
    Ok(json.into_boxed_str())
}

/// Park a run; one that is parked already keeps its turn.
pub(crate) fn park(tx: &mut Tx<'_>, parked: &ParkedInvocation) -> RustvelloResult<()> {
    let run = Id::from(&parked.invocation_id);
    if tx.has::<Parked>(&run) {
        return Ok(());
    }
    // It has to go back to its queue in the step that frees a place.
    validate_routing(&parked.queue, parked.priority)?;
    let row = Parked {
        run,
        task: tx.task(&parked.task_id)?,
        key: Arc::from(parked.cc_key.as_str()),
        at: time_micros(parked.parked_at),
        seq: tx.next_seq()?,
        whole: whole(&pairs(&parked.cc_args)),
        json: encode(parked)?,
    };
    tx.put(row)
}

/// Reserve a free place of a key for its oldest parked run, and take that run out
/// of the parked ones. Runs that wait no longer are dropped on the way.
pub(crate) fn reserve_next(
    tx: &mut Tx<'_>,
    task: Sym,
    key: &Arc<str>,
) -> RustvelloResult<Option<ParkedInvocation>> {
    for _ in 0..SLICE {
        let app = tx.app();
        let from = (task, Arc::clone(key), i64::MIN, 0, Id::first());
        let next = app
            .index()
            .work
            .parked
            .range(from..)
            .next()
            .filter(|(of, with, ..)| *of == task && with == key)
            .and_then(|(.., run)| app.get::<Parked>(run));
        let Some(parked) = next else {
            return Ok(None);
        };
        let run = parked.run.clone();
        let waits = app
            .get::<Stat>(&run)
            .is_some_and(|stat| stat.status == InvocationStatus::ConcurrencyControlled.into());
        if !waits {
            tx.delete::<Parked>(&run)?;
            continue;
        }
        let candidate = decode(&parked)?;
        let asked = pairs(&candidate.cc_args);
        let limit = u64::from(candidate.limit);
        if held_by_others(app, task, &asked, &run, limit) >= limit {
            return Ok(None);
        }
        reserve(tx, &run, task, asked)?;
        tx.delete::<Parked>(&run)?;
        return Ok(Some(candidate));
    }
    Ok(None)
}

call! {
    /// Keep a refused run until a place of its key is free.
    Write Park { parked: ParkedInvocation } -> () = park_one
}

fn park_one(call: &Park, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    park(tx, &call.parked)
}

call! {
    /// The oldest parked run of a key, with a place reserved for it.
    Write WakeNext { task: TaskId, key: String } -> Option<ParkedInvocation> = wake_next
}

fn wake_next(call: &WakeNext, tx: &mut Tx<'_>) -> RustvelloResult<Option<ParkedInvocation>> {
    let Some(task) = tx.app().task_sym(&call.task) else {
        return Ok(None);
    };
    reserve_next(tx, task, &Arc::from(call.key.as_str()))
}

/// A task and a key that have parked runs.
type ParkedKey = (TaskId, String);

call! {
    /// Keys that have parked runs, by the task id as text, then the key. Asked after each
    /// run of a task with a limit: the answer waits for changes of parked runs only.
    Read ParkedKeys {
        task: Option<TaskId>,
        after: Option<ParkedKey>,
        size: PageSize,
    } -> Page<ParkedKey, ParkedKey> = parked_keys
}

fn parked_keys(call: &ParkedKeys, tx: &mut Tx<'_>) -> RustvelloResult<Page<ParkedKey, ParkedKey>> {
    let app = tx.table::<Parked>();
    let keys = &app.index().work.parked_keys;
    let text = |key: &str| -> Arc<str> { Arc::from(key) };
    let tasks: Vec<Sym> = match &call.task {
        Some(task) => tx.task_of(task).into_iter().collect(),
        None => numbers(|from| {
            let first = keys.range((from, text(""))..).next();
            first.map(|((task, _), _)| *task)
        }),
    };
    let tasks = tasks.into_iter().map(|number| {
        let task = app.task(number)?;
        Ok::<_, RustvelloError>((task.to_string(), task, number))
    });
    let mut tasks = tasks.collect::<RustvelloResult<Vec<(String, TaskId, Sym)>>>()?;
    tasks.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let after = call.after.as_ref();
    let after = after.map(|(task, key)| (task.to_string(), key.as_str()));
    let mut found = Vec::new();
    for (name, task, number) in tasks {
        let from = match &after {
            Some((last, _)) if name < *last => continue,
            Some((last, key)) if name == *last => Bound::Excluded((number, text(key))),
            _ => Bound::Included((number, text(""))),
        };
        let keys = keys.range((from, Bound::Unbounded));
        let keys = keys.take_while(|((of, _), _)| *of == number);
        let room = call.size.and_one() - found.len();
        found.extend(
            keys.take(room)
                .map(|((_, key), _)| (task.clone(), key.to_string())),
        );
    }
    Ok(Page::of(found, call.size, ParkedKey::clone))
}

type ParkedRuns = Page<ParkedInvocation, SinceCursor>;

call! {
    /// Parked runs of a key, the first one parked first; of the same moment by id.
    Read ListParked {
        task: TaskId,
        key: String,
        after: Option<SinceCursor>,
        size: PageSize,
    } -> ParkedRuns = list_parked
}

fn list_parked(call: &ListParked, tx: &mut Tx<'_>) -> RustvelloResult<ParkedRuns> {
    let app = tx.table::<Parked>();
    let Some(task) = tx.task_of(&call.task) else {
        return Ok(Page::empty());
    };
    let key: Arc<str> = Arc::from(call.key.as_str());
    let after = call.after.as_ref();
    let after = after.map(|after| (time_micros(after.since), Id::from(&after.id)));
    let first = after.as_ref().map_or(i64::MIN, |after| after.0);
    let parked = &app.index().work.parked;
    let entries = parked.range((task, Arc::clone(&key), first, 0, Id::first())..);
    let entries = entries.take_while(|(of, with, ..)| *of == task && *with == key);
    let mut runs: Vec<(i64, Id)> = Vec::new();
    for (.., at, _, run) in entries {
        // The index has those of one moment in the order in which they came.
        let is_later = runs.last().is_some_and(|last| last.0 < *at);
        if is_later && runs.len() >= call.size.and_one() {
            break;
        }
        let place = (*at, run.clone());
        if after.as_ref().is_none_or(|after| place > *after) {
            runs.push(place);
        }
    }
    runs.sort_unstable();
    runs.truncate(call.size.and_one());
    let rows = runs.iter().filter_map(|(_, run)| app.get::<Parked>(run));
    let runs = rows.map(|parked| decode(&parked));
    let runs = runs.collect::<RustvelloResult<Vec<ParkedInvocation>>>()?;
    Ok(Page::of(runs, call.size, ParkedInvocation::cursor))
}

call! {
    /// Those of the runs that are parked.
    Read ParkedAmong { runs: Vec<InvocationId> } -> Vec<InvocationId> = parked_among
}

fn parked_among(call: &ParkedAmong, tx: &mut Tx<'_>) -> RustvelloResult<Vec<InvocationId>> {
    let is_parked = |run: &&InvocationId| tx.has::<Parked>(&Id::from(*run));
    Ok(call.runs.iter().filter(is_parked).cloned().collect())
}

call! {
    /// The limit of a task was raised: give it to those of the oldest parked runs of a key
    /// that have a smaller one. How many; it looks at [`SLICE`] runs at most.
    Write RaiseParked { task: TaskId, key: String, limit: u32, most: usize } -> usize = raise_parked
}

fn raise_parked(call: &RaiseParked, tx: &mut Tx<'_>) -> RustvelloResult<usize> {
    let Some(task) = tx.task_of(&call.task) else {
        return Ok(0);
    };
    let key: Arc<str> = Arc::from(call.key.as_str());
    let app = tx.app();
    let from = (task, Arc::clone(&key), i64::MIN, 0, Id::first());
    let oldest: Vec<Parked> = (app.index().work.parked.range(from..))
        .take_while(|(of, with, ..)| *of == task && *with == key)
        .take(call.most.min(SLICE))
        .filter_map(|(.., run)| app.get::<Parked>(run))
        .collect();
    let mut raised = 0;
    for row in oldest {
        let mut parked = decode(&row)?;
        if parked.limit < call.limit {
            parked.limit = call.limit;
            let json = encode(&parked)?;
            tx.put(Parked { json, ..row })?;
            raised += 1;
        }
    }
    Ok(raised)
}

call! {
    /// Whether the run was parked.
    Write Unpark { run: InvocationId } -> bool = unpark
}

fn unpark(call: &Unpark, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    tx.delete::<Parked>(&Id::from(&call.run))
}

#[async_trait]
impl OrchestratorConcurrency for CellerOrchestrator {
    async fn check_running_concurrency(
        &self,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        if task_config.concurrency_control == ConcurrencyControlType::Unlimited {
            return Ok(true);
        }
        let limit = u64::from(task_config.running_concurrency.unwrap_or(1));
        let active = self
            .link
            .call(CountActive {
                task: task_id.clone(),
                arguments: cc_args.cloned(),
                enough: limit,
            })
            .await?;
        Ok(active < limit)
    }

    async fn index_for_concurrency_control(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<()> {
        let Some(arguments) = cc_args else {
            return Ok(());
        };
        self.link
            .call(IndexPlace {
                run: invocation_id.clone(),
                task: task_id.clone(),
                arguments: arguments.clone(),
            })
            .await
    }

    async fn remove_from_concurrency_index(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        let run = invocation_id.clone();
        self.link.call(GiveBackPlace { run }).await
    }

    async fn try_acquire_concurrency_slot(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        if task_config.concurrency_control == ConcurrencyControlType::Unlimited {
            return Ok(true);
        }
        self.link
            .call(TakePlace {
                run: invocation_id.clone(),
                task: task_id.clone(),
                arguments: cc_args.cloned().unwrap_or_default(),
                limit: task_config.running_concurrency.unwrap_or(1),
            })
            .await
    }

    async fn release_stale_places(
        &self,
        held_for: Duration,
        limit: usize,
    ) -> RustvelloResult<Vec<TaskId>> {
        let mut tasks: Vec<TaskId> = Vec::new();
        let (mut released, mut after) = (0, None);
        while released < limit {
            let call = ReleaseStale {
                held_for,
                limit: limit - released,
                after,
            };
            let (found, next) = self.link.call(call).await?;
            released += found.len();
            for task in found {
                if !tasks.contains(&task) {
                    tasks.push(task);
                }
            }
            after = next;
            if after.is_none() {
                break;
            }
        }
        Ok(tasks)
    }

    async fn park_invocation(&self, parked: &ParkedInvocation) -> RustvelloResult<()> {
        let parked = parked.clone();
        self.link.call(Park { parked }).await
    }

    async fn wake_next_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Option<ParkedInvocation>> {
        let (task, key) = (task_id.clone(), cc_key.to_owned());
        self.link.call(WakeNext { task, key }).await
    }

    async fn has_parked(&self, task_id: &TaskId) -> RustvelloResult<bool> {
        let first = self.parked_keys(Some(task_id), None, PageSize::new(1));
        Ok(!first.await?.items.is_empty())
    }

    async fn parked_keys(
        &self,
        task_id: Option<&TaskId>,
        after: Option<&(TaskId, String)>,
        size: PageSize,
    ) -> RustvelloResult<Page<(TaskId, String), (TaskId, String)>> {
        self.link
            .call(ParkedKeys {
                task: task_id.cloned(),
                after: after.cloned(),
                size,
            })
            .await
    }

    async fn list_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<ParkedInvocation, SinceCursor>> {
        self.link
            .call(ListParked {
                task: task_id.clone(),
                key: cc_key.to_owned(),
                after: after.cloned(),
                size,
            })
            .await
    }

    async fn parked_among(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<InvocationId>> {
        let runs = ids.to_vec();
        self.link.call(ParkedAmong { runs }).await
    }

    async fn raise_parked_limit(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        limit: u32,
        most: usize,
    ) -> RustvelloResult<usize> {
        self.link
            .call(RaiseParked {
                task: task_id.clone(),
                key: cc_key.to_owned(),
                limit,
                most,
            })
            .await
    }

    async fn remove_parked_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        let run = invocation_id.clone();
        self.link.call(Unpark { run }).await
    }
}

// ---------------------------------------------------------------------------
// Who waits for whom
// ---------------------------------------------------------------------------

/// Remove what `run` waits for, a slice at a time; whether there may be more.
pub(crate) fn stop_waiting(tx: &mut Tx<'_>, run: &Id) -> RustvelloResult<bool> {
    let on: Vec<Id> = tx
        .table::<Wait>()
        .index()
        .work
        .waits_of
        .range((run.clone(), Id::first())..)
        .take_while(|(waiter, _)| waiter == run)
        .take(SLICE)
        .map(|(_, on)| on.clone())
        .collect();
    let more = on.len() == SLICE;
    for on in on {
        tx.delete::<Wait>(&(on, run.clone()))?;
    }
    Ok(more)
}

/// Up to `most` runs that wait for `run`, by id, after this one.
fn waiters_of(app: &App, run: &Id, after: Id, most: usize) -> Vec<Id> {
    let from = Bound::Excluded((run.clone(), after));
    app.range::<Wait>((from, Bound::Unbounded))
        .take_while(|wait| wait.on == *run)
        .take(most)
        .map(|wait| wait.waiter)
        .collect()
}

/// Nobody waits for this run any more; who did, a slice at a time. Rows that stay
/// go when their waiter stops waiting. Asked for each run that ends: when nobody waits,
/// that is one look, and the answer waits for changes of waiting runs only.
pub(crate) fn release(tx: &mut Tx<'_>, run: &Id) -> RustvelloResult<Vec<Id>> {
    let app = tx.table::<Wait>();
    if !app.index().work.waited_for.contains_key(run) {
        return Ok(Vec::new());
    }
    let waiters = waiters_of(app, run, Id::first(), SLICE);
    for waiter in &waiters {
        tx.delete::<Wait>(&(run.clone(), waiter.clone()))?;
    }
    Ok(waiters)
}

call! {
    /// Note that one run waits for others.
    Write WaitFor { waiter: InvocationId, runs: Vec<InvocationId> } -> () = wait_for
}

fn wait_for(call: &WaitFor, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let waiter = Id::from(&call.waiter);
    for run in &call.runs {
        let on = Id::from(run);
        cold::wake(tx, &on)?;
        tx.put(Wait {
            on,
            waiter: waiter.clone(),
        })?;
    }
    Ok(())
}

call! {
    /// Whether there may be more to remove.
    Write StopWaiting { waiter: InvocationId } -> bool = stop_waiting_call
}

fn stop_waiting_call(call: &StopWaiting, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    stop_waiting(tx, &Id::from(&call.waiter))
}

type WaitingRuns = Page<InvocationId, InvocationId>;

call! {
    /// Who waits for this run, by id.
    Read Waiters {
        run: InvocationId,
        after: Option<InvocationId>,
        size: PageSize,
    } -> WaitingRuns = waiters
}

fn waiters(call: &Waiters, tx: &mut Tx<'_>) -> RustvelloResult<WaitingRuns> {
    // No run has an empty id.
    let after = call.after.as_ref().map_or_else(Id::first, Id::from);
    let (app, run) = (tx.table::<Wait>(), Id::from(&call.run));
    let waiters = waiters_of(app, &run, after, call.size.and_one());
    Ok(Page::of(ids(&waiters), call.size, InvocationId::clone))
}

call! {
    /// This run is over: nobody waits for it any more. Whether there may be more to
    /// remove.
    Write ReleaseWaiters { run: InvocationId } -> bool = release_waiters
}

fn release_waiters(call: &ReleaseWaiters, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    Ok(release(tx, &Id::from(&call.run))?.len() == SLICE)
}

#[async_trait]
impl OrchestratorBlocking for CellerOrchestrator {
    async fn set_waiting_for(
        &self,
        waiter: &InvocationId,
        waited_on: &InvocationId,
    ) -> RustvelloResult<()> {
        self.set_waiting_for_many(waiter, std::slice::from_ref(waited_on))
            .await
    }

    async fn set_waiting_for_many(
        &self,
        waiter: &InvocationId,
        waited_on: &[InvocationId],
    ) -> RustvelloResult<()> {
        for runs in waited_on.chunks(MAX_WAITING_BLOCK) {
            let (waiter, runs) = (waiter.clone(), runs.to_vec());
            self.link.call(WaitFor { waiter, runs }).await?;
        }
        Ok(())
    }

    async fn clear_waiting(&self, waiter: &InvocationId) -> RustvelloResult<()> {
        loop {
            let waiter = waiter.clone();
            if !self.link.call(StopWaiting { waiter }).await? {
                return Ok(());
            }
        }
    }

    async fn has_waiters(&self, waited_on: &InvocationId) -> RustvelloResult<bool> {
        let first = self.list_waiters(waited_on, None, PageSize::new(1));
        Ok(!first.await?.items.is_empty())
    }

    async fn clear_waiters(&self, completed: &InvocationId) -> RustvelloResult<()> {
        let run = || completed.clone();
        while self.link.call(ReleaseWaiters { run: run() }).await? {}
        Ok(())
    }

    async fn list_waiters(
        &self,
        waited_on: &InvocationId,
        after: Option<&InvocationId>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationId, InvocationId>> {
        self.link
            .call(Waiters {
                run: waited_on.clone(),
                after: after.cloned(),
                size,
            })
            .await
    }
}
