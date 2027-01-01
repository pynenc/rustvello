//! The status of runs: registration, transitions, retries, removal.
//!
//! The rules of the transitions are those of the engine's status machine; here
//! they work on rows, and the time comes from the frame.

use std::any::Any;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::error::{status_machine_error_to_rustvello, RustvelloResult};
use rustvello_core::guarantees;
use rustvello_core::orchestrator::{require_not_started, OrchestratorStatus};
use rustvello_core::publication::RuntimePublication;
use rustvello_core::queue_intent::QueueIntents;
use rustvello_core::rate::RateLimitStore;
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::status::{
    get_status_definition, validate_ownership, validate_transition, InvocationStatus,
    InvocationStatusRecord, StatusMachineError,
};

use crate::call;
use crate::call::{Call as _, Entry as Listed, Reply};
use crate::calls::broker::{can_start, dequeue, entries_of, SLICE};
use crate::calls::cold;
use crate::calls::intents::{drop_intent, CellerIntents};
use crate::calls::limits::{loosen, release, stop_waiting};
use crate::calls::lists::{StatusesOf, STATUS_BLOCK};
use crate::calls::publication::{CellerPublication, ClaimAndBegin};
use crate::calls::rate::{recount, CellerRates};
use crate::calls::removed;
use crate::calls::shared::{ids, not_found, record};
use crate::calls::store::clear;
use crate::calls::workers::Search;
use crate::cold::ColdRun;
use crate::id::{micros, Id};
use crate::link::Wants;
use crate::rows::queue::{Entry, Rate, RateStarts};
use crate::rows::store::Intent;
use crate::rows::work::{Parked, Place, Service, Wait, Worker};
use crate::rows::{CallKey, Hist, Run, Stat};
use crate::tx::Tx;
use crate::Link;

pub(crate) const CALLS: &[Listed] = &[
    Listed::of::<RegisterRun>(),
    Listed::of::<SetStatus>(),
    Listed::of::<Start>(),
    Listed::of::<NotStarted>(),
    Listed::of::<GetStatus>(),
    Listed::of::<AddRetry>(),
    Listed::of::<GetRetries>(),
    Listed::of::<RemoveRun>(),
    Listed::of::<SchedulePurge>(),
    Listed::of::<DueForPurge>(),
    Listed::of::<PurgeControl>(),
];

// ---------------------------------------------------------------------------
// Transitions
// ---------------------------------------------------------------------------

/// The status of a run that a call is about to change. One that ended long ago
/// comes back into memory for it.
pub(crate) fn status_of(tx: &mut Tx<'_>, run: &Id) -> RustvelloResult<Stat> {
    if let Some(stat) = tx.get::<Stat>(run) {
        return Ok(stat);
    }
    cold::wake(tx, run)?;
    tx.get::<Stat>(run).ok_or_else(|| not_found(run))
}

/// The checked next status of a run; writes nothing.
pub(crate) fn next(
    tx: &Tx<'_>,
    old: &Stat,
    to: InvocationStatus,
    runner: Option<&Id>,
) -> RustvelloResult<Stat> {
    let from = old.status.status();
    let refused = |error| status_machine_error_to_rustvello(error, &old.id.run(), from);
    validate_transition(Some(from), to)
        .map_err(|error| refused(StatusMachineError::Transition(error)))?;
    let (was, is) = (get_status_definition(from), get_status_definition(to));
    let is_foreign = was.requires_ownership && runner != old.runner.as_ref();
    let is_unnamed = is.acquires_ownership && runner.is_none();
    if !is.overrides_ownership && (is_foreign || is_unnamed) {
        // Asked again only for its error.
        let runner = runner.map(Id::runner);
        validate_ownership(Some(&record(old)), to, runner.as_ref())
            .map_err(|error| refused(StatusMachineError::Ownership(error)))?;
    }
    let owner = if is.releases_ownership {
        None
    } else if is.acquires_ownership {
        runner.cloned()
    } else {
        old.runner.clone()
    };
    Ok(Stat {
        status: to.into(),
        since: tx.now(),
        runner: owner,
        held: tx.store_now(),
        start: 0,
        ..old.clone()
    })
}

/// Store a status that [`next`] checked. A run that no worker may take any more
/// has no queue entry.
pub(crate) fn save(tx: &mut Tx<'_>, old: &Stat, new: Stat) -> RustvelloResult<()> {
    let is = new.status;
    tx.put(new)?;
    if is.is_final() {
        tx.run_ended(&old.id);
    }
    if can_start(old.status.status()) && !can_start(is.status()) {
        dequeue(tx, &old.id)?;
    }
    Ok(())
}

/// The history entry of a status, written by `writer`.
pub(crate) fn note(
    tx: &mut Tx<'_>,
    stat: &Stat,
    writer: &Id,
    message: Option<String>,
) -> RustvelloResult<()> {
    let seq = tx.next_seq()?;
    tx.put(Hist {
        run: stat.id.clone(),
        seq,
        status: stat.status,
        // As in SQLite: the worker that made the change, also when nobody owns
        // the run afterwards.
        owner: Some(writer.clone()),
        at: stat.since,
        writer: None,
        registered_by: None,
        seen: None,
        note: message.map(String::into_boxed_str),
    })
}

// ---------------------------------------------------------------------------
// The calls
// ---------------------------------------------------------------------------

call! {
    /// A new run, before it is in a queue.
    Submit RegisterRun {
        run: InvocationId,
        task: TaskId,
        call: CallId,
        runner: Option<RunnerId>,
    } -> InvocationStatusRecord = register_run
}

fn register_run(call: &RegisterRun, tx: &mut Tx<'_>) -> RustvelloResult<InvocationStatusRecord> {
    let id = Id::from(&call.run);
    cold::wake(tx, &id)?;
    let task = tx.task(&call.task)?;
    let old = tx.get::<Stat>(&id);
    let key = CallKey::new(task, &call.call);
    let new = Stat {
        // Without its row nothing else says which call it is.
        args: (!tx.has::<Run>(&id)).then(|| Box::new(key.args.clone())),
        id,
        status: InvocationStatus::Registered.into(),
        since: tx.now(),
        runner: call.runner.as_ref().map(Id::from),
        task,
        call: key.short(),
        retries: old.as_ref().map_or(0, |old| old.retries),
        created: old.as_ref().map_or(tx.now(), |old| old.created),
        purge_at: old.and_then(|old| old.purge_at),
        held: tx.store_now(),
        start: 0,
    };
    let answer = record(&new);
    tx.put(new)?;
    Ok(answer)
}

call! {
    /// Change a status. The history is the caller's.
    Write SetStatus {
        run: InvocationId,
        status: InvocationStatus,
        runner: Option<RunnerId>,
        /// Only if no worker has taken the run yet.
        not_started: bool,
    } -> InvocationStatusRecord = set_status
}

fn set_status(call: &SetStatus, tx: &mut Tx<'_>) -> RustvelloResult<InvocationStatusRecord> {
    let old = status_of(tx, &Id::from(&call.run))?;
    if call.not_started {
        require_not_started(&call.run, old.status.status())?;
    }
    let runner = call.runner.as_ref().map(Id::from);
    let new = next(tx, &old, call.status, runner.as_ref())?;
    let answer = record(&new);
    save(tx, &old, new)?;
    loosen(tx, &old.id)?;
    Ok(answer)
}

fn always<C>(_: &C) -> bool {
    true
}

call! {
    /// A worker starts a run it holds: the only way to `Running`. A repeat with the
    /// same `start` gets the same yes.
    Write Start {
        run: InvocationId,
        runner: RunnerId,
        /// Write the history entry too.
        history: bool,
        /// A number the client draws for this start, not 0.
        start: u32,
    } -> InvocationStatusRecord = start, starts = always
}

fn start(call: &Start, tx: &mut Tx<'_>) -> RustvelloResult<InvocationStatusRecord> {
    let old = status_of(tx, &Id::from(&call.run))?;
    let runner = Id::from(&call.runner);
    if holds(&old, &runner, call.start) {
        return Ok(record(&old));
    }
    let mut new = next(tx, &old, InvocationStatus::Running, Some(&runner))?;
    new.start = call.start;
    let answer = record(&new);
    if call.history {
        note(tx, &new, &runner, None)?;
    }
    save(tx, &old, new)?;
    Ok(answer)
}

/// Whether the worker has the run since this very start.
pub(crate) fn holds(stat: &Stat, runner: &Id, start: u32) -> bool {
    start != 0
        && stat.start == start
        && stat.status == InvocationStatus::Running.into()
        && stat.runner.as_ref() == Some(runner)
}

call! {
    /// The yes to [`Start`] came too late, and the worker did not start the run. It
    /// is pending again and overdue, so the next recovery queues it. `false`: it
    /// is no longer this start that holds it.
    Write NotStarted {
        run: InvocationId,
        runner: RunnerId,
        history: bool,
        start: u32,
    } -> bool = take_back_start
}

fn take_back_start(call: &NotStarted, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let runner = Id::from(&call.runner);
    let Some(old) = tx.get::<Stat>(&Id::from(&call.run)) else {
        return Ok(false);
    };
    if !holds(&old, &runner, call.start) {
        return Ok(false);
    }
    let new = Stat {
        status: InvocationStatus::Pending.into(),
        since: tx.now(),
        held: i64::MIN,
        start: 0,
        ..old
    };
    if call.history {
        let why = "the answer to its start came too late".to_owned();
        note(tx, &new, &runner, Some(why))?;
    }
    tx.put(new)?;
    Ok(true)
}

/// Whether a call of this name says "I start this run" and is taken back by
/// [`NotStarted`].
pub(crate) fn is_start(name: &str) -> bool {
    [Start::NAME, ClaimAndBegin::NAME].contains(&name)
}

/// What takes this call back, when it is a start.
pub(crate) fn takes_back(call: &dyn Any) -> Option<NotStarted> {
    if let Some(start) = call.downcast_ref::<Start>() {
        return Some(NotStarted {
            run: start.run.clone(),
            runner: start.runner.clone(),
            history: start.history,
            start: start.start,
        });
    }
    let both = call.downcast_ref::<ClaimAndBegin>()?;
    Some(NotStarted {
        run: both.run.clone(),
        runner: both.runner.clone(),
        history: true,
        start: both.start,
    })
}

/// What all starts have when they go over the network, which names the fields.
#[derive(serde::Deserialize)]
pub(crate) struct AnyStart {
    pub run: InvocationId,
    runner: RunnerId,
    /// [`ClaimAndBegin`] always writes it and does not say so.
    #[serde(default = "yes")]
    history: bool,
    start: u32,
}

fn yes() -> bool {
    true
}

/// The call that takes back a start, both as they go over the network; `None` when
/// it cannot be read.
pub(crate) fn not_started(call: &[u8]) -> Option<(&'static str, Vec<u8>)> {
    let AnyStart {
        run,
        runner,
        history,
        start,
    } = call::from_wire(call).ok()?;
    let back = NotStarted {
        run,
        runner,
        history,
        start,
    };
    Some((NotStarted::NAME, call::to_wire(&back).ok()?))
}

/// A number for a [`Start`]. Asking the system for a random one each time takes
/// longer than the call itself, so only the first number of a process comes from
/// there. The process id is part of every number: a forked process has the same
/// first number and the same count.
pub(crate) fn draw() -> u32 {
    static FIRST: LazyLock<u64> = LazyLock::new(|| uuid::Uuid::new_v4().as_u64_pair().0);
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let parts = [
        *FIRST,
        COUNT.fetch_add(1, Ordering::Relaxed),
        u64::from(std::process::id()),
    ];
    let mut bytes = [0; 24];
    for (to, part) in bytes.as_chunks_mut::<8>().0.iter_mut().zip(parts) {
        *to = part.to_le_bytes();
    }
    xxhash_rust::xxh3::xxh3_64(&bytes) as u32 | 1
}

call! {
    /// The status record of a run.
    Read GetStatus { run: InvocationId } -> InvocationStatusRecord = get_status
}

fn get_status(call: &GetStatus, tx: &mut Tx<'_>) -> RustvelloResult<Reply<InvocationStatusRecord>> {
    let run = Id::from(&call.run);
    if let Some(stat) = tx.get::<Stat>(&run) {
        return Ok(Reply::Now(record(&stat)));
    }
    let id = run.clone();
    Ok(cold::later(tx, &run, move |run, _| {
        let stat = run.and_then(ColdRun::stat);
        stat.map(|stat| record(&stat)).ok_or_else(|| not_found(&id))
    }))
}

call! {
    /// Count one more retry; how many there are.
    Write AddRetry { run: InvocationId } -> u32 = add_retry
}

fn add_retry(call: &AddRetry, tx: &mut Tx<'_>) -> RustvelloResult<u32> {
    let mut stat = status_of(tx, &Id::from(&call.run))?;
    stat.retries = stat.retries.saturating_add(1);
    let retries = stat.retries;
    tx.put(stat)?;
    Ok(retries)
}

call! {
    /// Retries of a run; 0 for an unknown one.
    Read GetRetries { run: InvocationId } -> u32 = get_retries
}

fn get_retries(call: &GetRetries, tx: &mut Tx<'_>) -> RustvelloResult<Reply<u32>> {
    let run = Id::from(&call.run);
    if let Some(stat) = tx.get::<Stat>(&run) {
        return Ok(Reply::Now(stat.retries));
    }
    Ok(cold::later(tx, &run, |run, _| {
        let stat = run.and_then(ColdRun::stat);
        Ok(stat.map_or(0, |stat| stat.retries))
    }))
}

call! {
    /// Remove what is kept to run it. Whether there may be more to remove.
    Write RemoveRun { run: InvocationId } -> bool = remove_run
}

fn remove_run(call: &RemoveRun, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let run = Id::from(&call.run);
    cold::forget_status(tx, &run)?;
    if stop_waiting(tx, &run)? || release(tx, &run)?.len() == SLICE {
        return Ok(true);
    }
    dequeue(tx, &run)?;
    for entry in entries_of(tx.app(), &run) {
        // Its queue is elsewhere: maintenance calls the next one.
        tx.delete::<Entry>(&entry.no)?;
        if let Some(line) = entry.line {
            recount(tx, line.rate)?;
        }
    }
    tx.delete::<Place>(&run)?;
    tx.delete::<Parked>(&run)?;
    drop_intent(tx, &run)?;
    delete_stat(tx, &run)?;
    Ok(false)
}

/// Delete the status of a run. When that was the last thing known of it, its id
/// is remembered.
fn delete_stat(tx: &mut Tx<'_>, run: &Id) -> RustvelloResult<()> {
    if !tx.delete::<Stat>(run)? {
        return Ok(());
    }
    tx.run_ended(run);
    if !tx.has::<Run>(run) {
        removed::note(tx, run)?;
    }
    Ok(())
}

call! {
    /// Its retention begins now.
    Write SchedulePurge { run: InvocationId } -> () = schedule_purge
}

fn schedule_purge(call: &SchedulePurge, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let run = Id::from(&call.run);
    cold::wake(tx, &run)?;
    let Some(mut stat) = tx.get::<Stat>(&run) else {
        return Ok(());
    };
    stat.purge_at = Some(tx.now());
    tx.put(stat)
}

call! {
    /// Runs whose retention began at this time or before, oldest first.
    Read DueForPurge { older_than: DateTime<Utc>, limit: usize } -> Vec<InvocationId> = due_for_purge
}

fn due_for_purge(call: &DueForPurge, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Vec<InvocationId>>> {
    let last = micros(call.older_than);
    let live = tx
        .app()
        .index()
        .base
        .to_purge
        .iter()
        .take_while(|(at, _)| *at <= last)
        .take(call.limit)
        .cloned()
        .collect();
    Ok(cold::due(tx, live, last, call.limit, |runs| Ok(ids(&runs))))
}

call! {
    /// Remove a slice of everything the orchestrator keeps; whether there is more.
    Write PurgeControl {} -> bool = purge_control
}

fn purge_control(_: &PurgeControl, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let in_line: Vec<u64> = tx
        .app()
        .index()
        .queue
        .lines
        .values()
        .flat_map(|line| {
            let called = line.called.iter().map(|(_, no)| *no);
            called.chain(line.waiting.iter().map(|(_, no)| *no))
        })
        .take(SLICE)
        .collect();
    for no in &in_line {
        tx.delete::<Entry>(no)?;
    }
    if in_line.len() == SLICE {
        return Ok(true);
    }
    let mut room = SLICE - in_line.len();
    // First, so that no file takes in runs that go here.
    cold::clear_status(tx, &mut room)?;
    clear::<Rate>(tx, &mut room)?;
    clear::<RateStarts>(tx, &mut room)?;
    clear::<Place>(tx, &mut room)?;
    clear::<Parked>(tx, &mut room)?;
    clear::<Wait>(tx, &mut room)?;
    clear::<Intent>(tx, &mut room)?;
    let runs: Vec<Id> = tx
        .app()
        .all::<Stat>()
        .take(room)
        .map(|stat| stat.id)
        .collect();
    room -= runs.len();
    for run in &runs {
        delete_stat(tx, run)?;
    }
    clear::<Worker>(tx, &mut room)?;
    clear::<Service>(tx, &mut room)?;
    Ok(room == 0)
}

// ---------------------------------------------------------------------------
// The adapter
// ---------------------------------------------------------------------------

/// Longest wait for the end of more runs than one question can name.
const LOOK_AGAIN: Duration = Duration::from_millis(250);

/// The orchestrator of an app: statuses, limits, waits, lists and workers.
pub struct CellerOrchestrator {
    pub(crate) link: Link,
    /// Where the search for workers that nobody needs goes on.
    pub(crate) search: Mutex<Search>,
}

impl CellerOrchestrator {
    pub fn new(link: Link) -> Self {
        let search = Mutex::default();
        Self { link, search }
    }
}

#[async_trait]
impl OrchestratorStatus for CellerOrchestrator {
    fn runtime_publication(&self) -> Option<Arc<dyn RuntimePublication>> {
        Some(Arc::new(CellerPublication::new(self.link.clone())))
    }

    fn rate_limits(&self) -> Option<Arc<dyn RateLimitStore>> {
        Some(Arc::new(CellerRates::new(self.link.clone())))
    }

    fn queue_intents(&self) -> Option<Arc<dyn QueueIntents>> {
        Some(Arc::new(CellerIntents::new(self.link.clone())))
    }

    fn guarantee_profile(&self) -> Option<&'static str> {
        Some(if self.link.is_memory() {
            guarantees::CELLER_MEMORY
        } else {
            guarantees::CELLER
        })
    }

    async fn register_invocation(&self, call: &CallDTO) -> RustvelloResult<InvocationId> {
        let invocation_id = InvocationId::new();
        self.register_invocation_with_id(&invocation_id, call, None)
            .await?;
        Ok(invocation_id)
    }

    async fn register_invocation_with_id(
        &self,
        invocation_id: &InvocationId,
        call: &CallDTO,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        self.link
            .call(RegisterRun {
                run: invocation_id.clone(),
                task: call.task_id.clone(),
                call: call.call_id.clone(),
                runner: runner_id.cloned(),
            })
            .await
    }

    async fn increment_invocation_retries(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<u32> {
        let run = invocation_id.clone();
        self.link.call(AddRetry { run }).await
    }

    async fn get_invocation_retries(&self, invocation_id: &InvocationId) -> RustvelloResult<u32> {
        let run = invocation_id.clone();
        self.link.call(GetRetries { run }).await
    }

    async fn remove_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        loop {
            let run = invocation_id.clone();
            if !self.link.call(RemoveRun { run }).await? {
                return Ok(());
            }
        }
    }

    async fn get_invocation_status(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let run = invocation_id.clone();
        self.link.call(GetStatus { run }).await
    }

    async fn set_invocation_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        if let (InvocationStatus::Running, Some(runner)) = (status, runner_id) {
            return self
                .link
                .call(Start {
                    run: invocation_id.clone(),
                    runner: runner.clone(),
                    history: false,
                    start: draw(),
                })
                .await;
        }
        self.link
            .call(SetStatus {
                run: invocation_id.clone(),
                status,
                runner: runner_id.cloned(),
                not_started: false,
            })
            .await
    }

    async fn claim_not_started(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        self.link
            .call(SetStatus {
                run: invocation_id.clone(),
                status: InvocationStatus::Pending,
                runner: Some(runner_id.clone()),
                not_started: true,
            })
            .await
    }

    async fn wait_for_end(&self, ids: &[InvocationId], at_most: Duration) -> RustvelloResult<()> {
        let (some, at_most) = match ids.get(..STATUS_BLOCK) {
            Some(some) if some.len() < ids.len() => (some, at_most.min(LOOK_AGAIN)),
            _ => (ids, at_most),
        };
        let seen = self.link.work_seen();
        // One that ended between the look of the caller and now ends the wait too.
        let runs = some.to_vec();
        let known = self.link.call(StatusesOf { runs }).await?;
        if known.len() < some.len() || known.iter().any(|(_, status)| status.is_terminal()) {
            return Ok(());
        }
        let wants = Wants {
            app: Arc::clone(self.link.app()),
            language: None,
            queues: Vec::new(),
            runs: some.to_vec(),
        };
        self.link.wait(seen, &wants, at_most).await;
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "Celler"
    }

    async fn purge(&self) -> RustvelloResult<()> {
        while self.link.call(PurgeControl {}).await? {}
        Ok(())
    }

    async fn schedule_auto_purge(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let run = invocation_id.clone();
        self.link.call(SchedulePurge { run }).await
    }

    async fn due_for_purge(
        &self,
        older_than: DateTime<Utc>,
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.link.call(DueForPurge { older_than, limit }).await
    }
}
