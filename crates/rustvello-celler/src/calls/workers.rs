//! Signs of life of workers, whose turn it is, and the end of those that are gone.
//!
//! What decides is the store's own time (rule 16); the wall time is for people.

use std::cmp::Reverse;
use std::ops::Bound;
use std::sync::{Arc, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{
    ActiveRunnerInfo, AtomicServiceExecution, OrchestratorRecovery,
};
use rustvello_core::page::{ActiveRunnerFilter, Page, PageSize, SinceCursor, StaleRun, TurnCursor};
use rustvello_proto::identifiers::RunnerId;
use rustvello_proto::status::InvocationStatus;

use super::runners::{is_named_by_a_live_run, read, unnamed, ContextsAlone};
use super::worker_pages::SignsOfLife;
use crate::call;
use crate::call::{Entry as Listed, Reply};
use crate::calls::broker::{self, SLICE};
use crate::calls::status::CellerOrchestrator;
use crate::engine::Engine;
use crate::id::{micros, Id};
use crate::rows::store::Turn;
use crate::rows::work::{Service, Worker};
use crate::rows::RunnerInfo;
use crate::state::App;
use crate::tx::{Times, Tx};

pub(crate) const CALLS: &[Listed] = &[
    Listed::of::<Heartbeat>(),
    Listed::of::<Leave>(),
    Listed::of::<TakeTurn>(),
    Listed::of::<SilentWorkers>(),
    Listed::of::<ForgetWorkers>(),
    Listed::of::<RecordService>(),
];

/// The sign of life of a worker goes after so long without a new one, also when runs
/// name the worker (store time). One that no run names goes much earlier, see
/// [`OrchestratorRecovery::forget_runners`].
const GONE: i64 = 30 * 24 * 3_600 * 1_000_000;

/// Runs of the global service that are kept, as in the other backends.
pub(crate) const SERVICES: usize = 200;

call! {
    /// These are alive: a worker and its slots.
    Write Heartbeat { runners: Vec<RunnerId>, runs_service: bool } -> () = heartbeat
}

fn heartbeat(call: &Heartbeat, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    for runner in &call.runners {
        let id = Id::from(runner);
        let old = tx.get::<Worker>(&id);
        tx.put(Worker {
            id,
            created: old.as_ref().map_or(tx.now(), |old| old.created),
            seen: tx.now(),
            beat: tx.store_now(),
            runs_service: call.runs_service,
            service_start: old.as_ref().and_then(|old| old.service_start),
            service_end: old.and_then(|old| old.service_end),
        })?;
    }
    Ok(())
}

call! {
    /// These stopped in good order: nobody has to wait until they count as dead. Their
    /// contexts stay as long as a run names them.
    Write Leave { runners: Vec<RunnerId> } -> () = leave
}

fn leave(call: &Leave, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let gone: Vec<Id> = call.runners.iter().map(Id::from).collect();
    for id in &gone {
        tx.delete::<Worker>(id)?;
    }
    // One row per service: there are few.
    let turns = tx.table::<Turn>().all::<Turn>();
    let held: Vec<Arc<str>> = turns
        .filter(|turn| gone.contains(&turn.runner))
        .map(|turn| turn.service)
        .collect();
    for service in &held {
        tx.delete::<Turn>(service)?;
    }
    Ok(())
}

call! {
    /// The runner does the service for so many microseconds of store time from now on,
    /// unless another one holds it.
    Write TakeTurn { service: String, runner: Id, hold: i64 } -> bool = take_turn, asks = true
}

fn take_turn(call: &TakeTurn, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let service: Arc<str> = Arc::from(call.service.as_str());
    let now = tx.store_now();
    let is_held = |turn: Turn| turn.runner != call.runner && turn.until > now;
    if tx.get::<Turn>(&service).is_some_and(is_held) {
        return Ok(false);
    }
    tx.put(Turn {
        service,
        runner: call.runner.clone(),
        until: now.saturating_add(call.hold),
    })?;
    Ok(true)
}

/// Where the next slice of workers begins: their last sign of life and their id.
type AfterWorker = Option<(i64, Id)>;

call! {
    /// Workers without a sign of life for so many microseconds that no run names, the
    /// oldest sign first.
    Read SilentWorkers { older: i64, after: AfterWorker } -> (Vec<Id>, AfterWorker) = silent_workers
}

fn silent_workers(
    call: &SilentWorkers,
    tx: &mut Tx<'_>,
) -> RustvelloResult<Reply<(Vec<Id>, AfterWorker)>> {
    let before = tx.store_now().saturating_sub(call.older);
    let app = tx.app();
    let from = call.after.clone().map_or(Bound::Unbounded, Bound::Excluded);
    let beats = &app.index().work.beats;
    let silent = beats
        .range((from, Bound::Unbounded))
        .take_while(|(beat, _)| *beat < before);
    let (mut found, mut last, mut looked) = (Vec::new(), None, 0);
    for entry in silent.take(SLICE) {
        looked += 1;
        if !is_named_by_a_live_run(app, &entry.1) {
            found.push(entry.1.clone());
        }
        last = Some(entry.clone());
    }
    Ok(unnamed(app, found, last.filter(|_| looked == SLICE)))
}

call! {
    /// Drop these workers and their contexts. Those stay that gave a sign of life
    /// meanwhile, that a run names by now or whose slots are still known.
    Write ForgetWorkers { workers: Vec<Id>, older: i64 } -> usize = forget_workers
}

fn forget_workers(call: &ForgetWorkers, tx: &mut Tx<'_>) -> RustvelloResult<usize> {
    let mut left = call.workers.clone();
    // A worker can go once its slots are gone, so look again after each round.
    loop {
        let before = left.len();
        let mut stay = Vec::new();
        for id in left {
            if !may_go(tx, &id, call.older) {
                stay.push(id);
                continue;
            }
            tx.delete::<Worker>(&id)?;
            tx.delete::<RunnerInfo>(&id)?;
        }
        left = stay;
        if left.is_empty() || left.len() == before {
            return Ok(call.workers.len() - left.len());
        }
    }
}

fn may_go(tx: &Tx<'_>, id: &Id, older: i64) -> bool {
    let app = tx.app();
    let is_silent = match (app.get::<Worker>(id), app.get::<RunnerInfo>(id)) {
        (Some(worker), _) => worker.beat < tx.store_now().saturating_sub(older),
        (None, Some(info)) => began_before(&info, tx.now().saturating_sub(older)),
        (None, None) => false,
    };
    let slots = &app.index().base.runners_by_parent;
    let first = slots.range((id.clone(), Id::first())..).next();
    let has_slots = first.is_some_and(|(parent, _)| parent == id);
    is_silent && !has_slots && !is_named_by_a_live_run(app, id)
}

/// For a context without a sign of life: it is as old as its start. One that cannot be
/// read stays.
pub(super) fn began_before(info: &RunnerInfo, wall: i64) -> bool {
    read(info).is_ok_and(|runner| micros(runner.started_at) < wall)
}

call! {
    /// The worker ran the global service.
    Write RecordService {
        runner: RunnerId,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    } -> () = record_service
}

fn record_service(call: &RecordService, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let id = Id::from(&call.runner);
    let (start, end) = (micros(call.start), micros(call.end));
    // Only a heartbeat makes a worker known.
    if let Some(worker) = tx.get::<Worker>(&id) {
        tx.put(Worker {
            service_start: Some(start),
            service_end: Some(end),
            ..worker
        })?;
    }
    let no = tx.next_seq()?;
    tx.put(Service {
        no,
        worker: id,
        start,
        end,
    })?;
    while tx.app().len::<Service>() > SERVICES {
        let oldest = tx.app().index().work.services.last();
        let Some((_, Reverse(no))) = oldest.copied() else {
            break;
        };
        tx.delete::<Service>(&no)?;
    }
    Ok(())
}

/// A worker that is long gone.
pub(crate) fn next_gone(app: &App, times: Times) -> Option<&Id> {
    let (beat, id) = app.index().work.beats.first()?;
    (*beat < times.store.saturating_sub(GONE)).then_some(id)
}

/// Before the calls of a frame: drop the rows of workers that are long gone.
pub(crate) fn forget_gone(engine: &mut Engine) -> RustvelloResult<()> {
    let times = engine.times();
    let gone = |app: &App| next_gone(app, times).cloned();
    let apps: Vec<u32> = engine
        .state
        .busy_apps()
        .filter(|app| gone(app).is_some())
        .map(|app| app.no)
        .collect();
    if apps.is_empty() {
        return Ok(());
    }
    engine.upkeep(|tx| {
        let mut room = SLICE;
        for app in apps {
            tx.enter_no(app);
            while let Some(id) = gone(tx.app()).filter(|_| room > 0) {
                room -= 1;
                tx.delete::<Worker>(&id)?;
            }
        }
        Ok(())
    })
}

/// After which silent worker and after which context the next look for workers to forget
/// goes on. Old workers that a stored run names have to stay, and there can be thousands:
/// so a pass looks at one slice, and does not begin with the oldest again each time.
#[derive(Debug, Clone, Default)]
pub(crate) struct Search {
    silent: AfterWorker,
    alone: Option<Id>,
}

impl CellerOrchestrator {
    fn search(&self) -> MutexGuard<'_, Search> {
        self.search.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Forget those of `found` that may go. How many went.
    async fn forget_found(&self, workers: Vec<Id>, older: i64) -> RustvelloResult<usize> {
        if workers.is_empty() {
            return Ok(0);
        }
        self.link.call(ForgetWorkers { workers, older }).await
    }
}

#[async_trait]
impl OrchestratorRecovery for CellerOrchestrator {
    async fn register_heartbeat(
        &self,
        runner_id: &RunnerId,
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        self.register_heartbeats(std::slice::from_ref(runner_id), can_run_atomic_service)
            .await
    }

    async fn register_heartbeats(
        &self,
        runner_ids: &[RunnerId],
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        for some in runner_ids.chunks(SLICE) {
            let call = Heartbeat {
                runners: some.to_vec(),
                runs_service: can_run_atomic_service,
            };
            self.link.call(call).await?;
        }
        Ok(())
    }

    async fn leave(&self, runner_ids: &[RunnerId]) -> RustvelloResult<()> {
        for some in runner_ids.chunks(SLICE) {
            let runners = some.to_vec();
            self.link.call(Leave { runners }).await?;
        }
        Ok(())
    }

    async fn forget_runners(&self, older: Duration, most: usize) -> RustvelloResult<usize> {
        let older = broker::micros(older);
        let Search { silent, alone } = self.search().clone();
        let after = silent;
        let (mut found, next) = self.link.call(SilentWorkers { older, after }).await?;
        let has_room = found.len() <= most;
        found.truncate(most);
        let mut gone = self.forget_found(found, older).await?;
        if has_room {
            self.search().silent = next;
        }
        // Those that said goodbye, or never gave a sign of life.
        let after = alone;
        let (mut found, next) = self.link.call(ContextsAlone { older, after }).await?;
        let room = most - gone;
        let has_room = found.len() <= room;
        found.truncate(room);
        gone += self.forget_found(found, older).await?;
        if has_room {
            self.search().alone = next;
        }
        Ok(gone)
    }

    async fn take_turn(
        &self,
        service: &str,
        runner_id: &RunnerId,
        hold: Duration,
    ) -> RustvelloResult<bool> {
        let call = TakeTurn {
            service: service.to_owned(),
            runner: Id::from(runner_id),
            hold: broker::micros(hold),
        };
        self.link.call(call).await
    }

    async fn stale_runs(
        &self,
        status: InvocationStatus,
        older: Duration,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<StaleRun, SinceCursor>> {
        self.page_of_stale(status, older, after, size).await
    }

    async fn list_active_runners(
        &self,
        filter: &ActiveRunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ActiveRunnerInfo, RunnerId>> {
        self.page_of_workers(filter, after, size).await
    }

    async fn signs_of_life(
        &self,
        runner_ids: &[RunnerId],
    ) -> RustvelloResult<Vec<ActiveRunnerInfo>> {
        let runners = runner_ids.to_vec();
        self.link.call(SignsOfLife { runners }).await
    }

    async fn count_active_runners(&self, timeout_seconds: u64) -> RustvelloResult<Option<usize>> {
        let within = Duration::from_secs(timeout_seconds);
        Ok(Some(self.how_many_workers(within).await?))
    }

    async fn record_atomic_service_execution(
        &self,
        runner_id: &RunnerId,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> RustvelloResult<()> {
        self.link
            .call(RecordService {
                runner: runner_id.clone(),
                start,
                end,
            })
            .await
    }

    async fn service_turns(
        &self,
        runner_id: Option<&RunnerId>,
        after: Option<&TurnCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<AtomicServiceExecution, TurnCursor>> {
        self.page_of_turns(runner_id, after, size).await
    }
}
