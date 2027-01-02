//! One extra slot for a task body that waits for other runs.
//!
//! A body keeps its worker slot while it waits. If every slot held such a body, no
//! run they wait for could start. So when a body begins its first wait, its worker
//! lends it one [`LentSlot`], which works beside the body until the attempt ends:
//!
//! 1. It takes the runs the body waits for.
//! 2. If this worker can start none of them, it takes another run that somebody
//!    waits for. During a shutdown, and once most slots are lent, only one that a
//!    body of its own chain waits for (see [`WaitingBody`]).
//! 3. It never takes new work, and nothing at all while the body computes.
//!
//! A run in a lent slot that waits gets a slot of its own. So every chain of waits
//! ends in a run that computes, or in a free slot that may start what is missing.
//!
//! A lent slot is a worker of its own for the backends: with its id, its stored
//! context (class [`LENT_WORKER_CLS`]) and its heartbeats, so recovery treats what
//! it runs like any other run.
//!
//! The slot is a separate Tokio task, because a body may block the task it runs in.
//! It ends in three ways, and none may leave work behind that nobody owns:
//!
//! - the body ends, by whatever reason: the slot finishes the run it has and stops,
//!   and only then does the worker take new work;
//! - the worker is dropped (the drain budget is over): the slot is aborted with it,
//!   its heartbeats stop, and recovery takes its run;
//! - it panics or fails: it goes on as a new worker with a new id.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use rustvello_core::context::RunnerContext;
use rustvello_core::error::RustvelloResult;
use rustvello_core::observability::{EventEmitter, WorkerLifecycleEvent, WorkerTelemetryContext};
use rustvello_core::page::MAX_BATCH_IDS;
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_core::waiting::WaitHandle;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::control_plane::{RegisteredWorker, RunnerControlPlane, WorkerStates};
use super::executor::TaskExecutor;
use super::executor_common::{execute_invocation_common, ExecutionDeps};
use super::timers::uneven;
use crate::orchestration::Candidate;
use crate::task_config::concurrency_arguments;

/// Worker class of a lent slot in runner contexts; the monitor counts them by it.
pub(crate) const LENT_WORKER_CLS: &str = "LentWorker";

/// Pause after a look that found nothing; it doubles up to [`IDLE_MAX`].
const IDLE_MIN: Duration = Duration::from_millis(50);
const IDLE_MAX: Duration = Duration::from_millis(500);
/// Time without progress after which the slot looks for a limit it waits on itself.
const STUCK_AFTER: Duration = Duration::from_secs(5);

const DEFAULT_MAX_LENT: usize = 256;
/// Lent slots per process of a pool: each is one more interpreter.
const DEFAULT_LENT_PER_PROCESS: usize = 4;
/// Tokio has 512 blocking threads. A waiting `def` body holds one, and so does a
/// SQLite call; without a rest for these calls no wait would ever see its end.
const MAX_BLOCKED_THREADS: usize = 448;

/// Most slots a worker lends. `0`: none.
pub(crate) fn max_lent_slots(config: &AppConfig, num_workers: usize, processes: bool) -> usize {
    match config.max_lent_slots {
        Some(max) => (max as usize).min(Semaphore::MAX_PERMITS),
        None if processes => num_workers.saturating_mul(DEFAULT_LENT_PER_PROCESS),
        None => MAX_BLOCKED_THREADS
            .saturating_sub(num_workers)
            .clamp(1, DEFAULT_MAX_LENT),
    }
}

/// What the lent slots of one runner share.
pub(crate) struct Lender {
    control_plane: RunnerControlPlane,
    emitter: Arc<dyn EventEmitter>,
    /// The executor of the normal slots, which makes those of the lent ones.
    executor: Arc<dyn TaskExecutor>,
    workers: WorkerStates,
    main_ctx: RunnerContext,
    span: tracing::Span,
    max: usize,
    permits: Arc<Semaphore>,
    /// Lent now; the runner reports it.
    lent: Arc<AtomicUsize>,
    /// Ids of ended slots, used again so that the stored contexts do not pile up.
    free_ids: Mutex<Vec<RunnerId>>,
    told_first: AtomicBool,
    told_full: AtomicBool,
}

impl Lender {
    /// `None` when `max` is 0. Call it inside the runner's span.
    pub(crate) fn new(
        control_plane: &RunnerControlPlane,
        emitter: &Arc<dyn EventEmitter>,
        executor: Arc<dyn TaskExecutor>,
        workers: &WorkerStates,
        main_ctx: &RunnerContext,
        max: usize,
        lent: &Arc<AtomicUsize>,
    ) -> Option<Arc<Self>> {
        (max > 0).then(|| {
            Arc::new(Self {
                control_plane: control_plane.clone(),
                emitter: Arc::clone(emitter),
                executor,
                workers: Arc::clone(workers),
                main_ctx: main_ctx.clone(),
                span: tracing::Span::current(),
                max,
                permits: Arc::new(Semaphore::new(max)),
                lent: Arc::clone(lent),
                free_ids: Mutex::default(),
                told_first: AtomicBool::new(false),
                told_full: AtomicBool::new(false),
            })
        })
    }

    /// Report the end of the lent workers, and return who they were. Call it when no
    /// slot is lent any more.
    pub(crate) fn close(&self) -> Vec<RunnerId> {
        let ids = self.take_free_ids();
        for id in &ids {
            self.emit_stopped(&self.context(id.clone()));
        }
        ids
    }

    fn take_free_ids(&self) -> Vec<RunnerId> {
        std::mem::take(&mut *self.free_ids.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn context(&self, id: RunnerId) -> RunnerContext {
        self.main_ctx.new_child_with_cls(id, LENT_WORKER_CLS)
    }

    fn emit_stopped(&self, ctx: &RunnerContext) {
        self.emitter
            .on_worker_lifecycle(&WorkerLifecycleEvent::stopped(
                WorkerTelemetryContext::from(ctx),
            ));
    }

    /// Wait for a free place under `max`; `None` when the body ended first.
    async fn permit(&self, ended: &CancellationToken) -> Option<OwnedSemaphorePermit> {
        if !self.told_first.swap(true, Ordering::Relaxed) {
            tracing::info!(
                max_lent_slots = self.max,
                "a task waits for other runs: lending it an extra slot for them"
            );
        }
        if let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() {
            return Some(permit);
        }
        if !self.told_full.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                max_lent_slots = self.max,
                "all extra slots are lent; more waiting tasks get none until one is free, so \
                 the runs they wait for may not start. Raise max_lent_slots \
                 (RUSTVELLO__MAX_LENT_SLOTS) or add workers"
            );
        }
        tokio::select! {
            () = ended.cancelled() => None,
            permit = Arc::clone(&self.permits).acquire_owned() => permit.ok(),
        }
    }

    /// Whether slots may still take runs that no body of their chain waits for.
    /// The second half of the slots is kept for the chains that are open already:
    /// they need one more at each step, and could not end without it.
    fn has_room(&self) -> bool {
        self.permits.available_permits() * 2 + 1 >= self.max
    }

    /// Become a worker: with a stored context and a first heartbeat before the
    /// first claim, or another runner could take the claimed run for abandoned.
    async fn enter(self: &Arc<Self>) -> RustvelloResult<LentWorker> {
        let free = self
            .free_ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop();
        let known = free.is_some();
        let id = free.unwrap_or_default();
        let ctx = self.context(id.clone());
        if !known {
            let stored = StoredRunnerContext::from_runtime(&ctx);
            if let Err(error) = self
                .control_plane
                .state_backend
                .store_runner_context(&stored)
                .await
            {
                tracing::warn!(worker_id = %id, %error, "context of a lent slot not stored");
            }
            self.emitter
                .on_worker_lifecycle(&WorkerLifecycleEvent::started(
                    WorkerTelemetryContext::from(&ctx),
                ));
        }
        self.lent.fetch_add(1, Ordering::Relaxed);
        let worker = LentWorker {
            registered: Some(RegisteredWorker::new(&self.workers, id.clone())),
            lender: Arc::clone(self),
            ctx,
            unharmed: false,
        };
        self.control_plane.heartbeat(&id, false).await?;
        Ok(worker)
    }
}

/// The identity of a lent slot while it is in use.
struct LentWorker {
    registered: Option<RegisteredWorker>,
    lender: Arc<Lender>,
    ctx: RunnerContext,
    /// It ended well, so another slot may use its id. Otherwise it may still own a
    /// run in the backend, and new heartbeats would keep that from recovery.
    unharmed: bool,
}

impl Drop for LentWorker {
    fn drop(&mut self) {
        // Before the id is free: who takes it next registers it again.
        self.registered = None;
        self.lender.lent.fetch_sub(1, Ordering::Relaxed);
        if self.unharmed {
            self.lender
                .free_ids
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(self.ctx.runner_id.clone());
        } else {
            self.lender.emit_stopped(&self.ctx);
        }
    }
}

/// A body that waits, and the body whose lent slot it runs in.
pub(crate) struct WaitingBody {
    invocation_id: InvocationId,
    waits: WaitHandle,
    outer: Option<Arc<WaitingBody>>,
}

impl WaitingBody {
    pub(crate) fn new(
        invocation_id: InvocationId,
        waits: WaitHandle,
        outer: Option<Arc<WaitingBody>>,
    ) -> Self {
        Self {
            invocation_id,
            waits,
            outer,
        }
    }

    /// What this body and all around it wait for. The slots of the outer bodies are
    /// taken by the inner ones, so only the innermost slot can start their runs.
    fn chain_targets(&self) -> Vec<InvocationId> {
        let mut seen = HashSet::new();
        std::iter::successors(Some(self), |body| body.outer.as_deref())
            .flat_map(|body| body.waits.targets())
            .filter(|target| seen.insert(target.clone()))
            .collect()
    }

    fn waits_for(&self, invocation_id: &InvocationId) -> bool {
        self.waits.targets().contains(invocation_id)
    }
}

/// The slot lent to one attempt. Dropping it aborts what the slot runs.
pub(crate) struct LentSlot {
    ended: CancellationToken,
    task: JoinSet<()>,
}

impl LentSlot {
    pub(crate) fn start(
        lender: &Arc<Lender>,
        deps: &Arc<ExecutionDeps>,
        body: WaitingBody,
    ) -> Self {
        let ended = CancellationToken::new();
        let slot = Slot {
            lender: Arc::clone(lender),
            deps: Arc::clone(deps),
            body: Arc::new(body),
            ended: ended.clone(),
        };
        let mut task = JoinSet::new();
        task.spawn(slot.serve_despite_panics());
        Self { ended, task }
    }

    /// The body ended: take no more work.
    pub(crate) fn body_ended(&self) {
        self.ended.cancel();
    }

    /// Wait until the slot has finished the run it has.
    pub(crate) async fn finish(mut self) {
        self.body_ended();
        while let Some(ended) = self.task.join_next().await {
            if let Err(error) = ended {
                tracing::error!(%error, "lent slot failed");
            }
        }
    }
}

struct Slot {
    lender: Arc<Lender>,
    deps: Arc<ExecutionDeps>,
    body: Arc<WaitingBody>,
    ended: CancellationToken,
}

impl Slot {
    /// A panic (task bodies have theirs caught, middleware does not) must not cost
    /// the body its slot, or it may wait for ever.
    async fn serve_despite_panics(self) {
        let Some(_permit) = self.lender.permit(&self.ended).await else {
            return;
        };
        let slot = Arc::new(self);
        while !slot.ended.is_cancelled() {
            let mut serving = JoinSet::new();
            serving.spawn(Arc::clone(&slot).serve());
            match serving.join_next().await {
                Some(Err(error)) if error.is_panic() => {
                    tracing::error!(%error, "lent slot panicked; starting it again");
                }
                _ => return,
            }
            slot.pause(IDLE_MAX).await;
        }
    }

    /// Work until the body ends. After an error, go on as another worker: the one
    /// that failed may still own its run in the backend.
    async fn serve(self: Arc<Self>) {
        let mut failures = 0u32;
        while !self.ended.is_cancelled() {
            match self.serve_as_one_worker(&mut failures).await {
                Ok(()) => return,
                Err(error) => {
                    tracing::warn!(%error, "lent slot failed; going on as a new worker");
                    self.pause_after_failure(&mut failures).await;
                }
            }
        }
    }

    async fn serve_as_one_worker(&self, failures: &mut u32) -> RustvelloResult<()> {
        let executor = self.lender.executor.lend()?;
        let mut worker = self.lender.enter().await?;
        let span = self
            .lender
            .span
            .in_scope(|| crate::logging::worker_span(&worker.ctx.runner_id));
        span.record("lent", true);
        self.work(&worker.ctx, executor.as_ref(), failures)
            .instrument(span)
            .await?;
        worker.unharmed = true;
        Ok(())
    }

    async fn work(
        &self,
        worker_ctx: &RunnerContext,
        executor: &dyn TaskExecutor,
        failures: &mut u32,
    ) -> RustvelloResult<()> {
        let waits = &self.body.waits;
        let mut idle = IDLE_MIN;
        let mut last_progress = Instant::now();
        // Nothing found since the last progress: look further than the own runs.
        let mut look_further = false;
        let mut checked_limit = false;
        while !self.ended.is_cancelled() {
            if !waits.is_waiting() {
                tokio::select! {
                    () = self.ended.cancelled() => return Ok(()),
                    () = waits.waiting() => {}
                }
                idle = IDLE_MIN;
                look_further = false;
                last_progress = Instant::now();
            }
            // Never cancelled half-way: a claimed run has to be executed.
            let claimed = match self.claim(look_further).await {
                Ok(claimed) => claimed,
                Err(error) => {
                    // It has no run yet, so it stays the same worker.
                    tracing::warn!(%error, "lent slot could not ask for work; it tries again");
                    self.pause_after_failure(failures).await;
                    continue;
                }
            };
            if let Some(candidate) = claimed {
                execute_invocation_common(
                    &self.deps,
                    &candidate,
                    "Lent slot",
                    worker_ctx,
                    executor,
                    Some(&self.body),
                )
                .await?;
                *failures = 0;
                idle = IDLE_MIN;
                look_further = false;
                last_progress = Instant::now();
                continue;
            }
            look_further = true;
            if !checked_limit && last_progress.elapsed() >= STUCK_AFTER {
                checked_limit = true;
                self.warn_about_own_limit().await;
            }
            tokio::select! {
                () = self.ended.cancelled() => return Ok(()),
                () = waits.resumed() => idle = IDLE_MIN,
                () = tokio::time::sleep(idle) => idle = (idle * 2).min(IDLE_MAX),
            }
        }
        Ok(())
    }

    async fn pause_after_failure(&self, failures: &mut u32) {
        *failures = (*failures + 1).min(6);
        let full = Duration::from_millis((50u64 << *failures).min(5_000));
        self.pause(uneven(full)).await;
    }

    async fn pause(&self, time: Duration) {
        tokio::select! {
            () = self.ended.cancelled() => {}
            () = tokio::time::sleep(time) => {}
        }
    }

    async fn claim(&self, look_further: bool) -> RustvelloResult<Option<Candidate>> {
        let control_plane = &self.lender.control_plane;
        let own = self.body.waits.targets();
        let (targets, only_these) = if look_further {
            let mut targets = self.body.chain_targets();
            let statuses = self.deps.lifecycle.statuses_of(&targets).await?;
            // The body sees at its next poll that all it waits for has ended;
            // work taken until then would only make the chain longer.
            let ended = |id| {
                statuses
                    .get(id)
                    .is_some_and(rustvello_core::prelude::InvocationStatus::is_terminal)
            };
            if !own.is_empty() && own.iter().all(ended) {
                return Ok(None);
            }
            // Steps that do not exist as runs yet: start what they wait for.
            let unstarted: Vec<InvocationId> = targets
                .iter()
                .filter(|id| !statuses.contains_key(*id))
                .cloned()
                .collect();
            if !unstarted.is_empty() {
                targets.extend(control_plane.lifecycle().runs_before(&unstarted).await?);
            }
            (
                targets,
                control_plane.is_shutdown() || !self.lender.has_room(),
            )
        } else {
            (own, true)
        };
        control_plane
            .lifecycle()
            .claim_waited(
                &control_plane.config,
                &control_plane.task_catalog,
                control_plane.runner_language,
                &targets,
                only_these,
            )
            .await
    }

    async fn warn_about_own_limit(&self) {
        match self.run_blocked_by_chain().await {
            Ok(Some(blocked)) => tracing::warn!(
                waiting = %blocked.waiter,
                parked = %blocked.run,
                holder = %blocked.holder,
                task_id = %blocked.task_id,
                running_concurrency = blocked.limit,
                "a task waits for a run that cannot start before the task ends: the limit \
                 running_concurrency counts both. Raise the limit, or do not wait inside it"
            ),
            Ok(None) => {}
            Err(error) => tracing::debug!(%error, "waiting task not checked for its own limit"),
        }
    }

    /// The first parked run this body waits for, if the concurrency place it needs
    /// belongs to this body or to one that waits for it.
    async fn run_blocked_by_chain(&self) -> RustvelloResult<Option<BlockedRun>> {
        let mut own = self.body.waits.targets();
        own.truncate(MAX_BATCH_IDS);
        let statuses = self.deps.lifecycle.get_invocation_statuses(&own).await?;
        let Some((run, _)) = statuses
            .into_iter()
            .find(|(_, status)| *status == InvocationStatus::ConcurrencyControlled)
        else {
            return Ok(None);
        };
        let Some(wanted) = self.concurrency_place(&run).await? else {
            return Ok(None);
        };
        let mut body = &self.body;
        loop {
            if self.concurrency_place(&body.invocation_id).await?.as_ref() == Some(&wanted) {
                return Ok(Some(BlockedRun {
                    run,
                    waiter: self.body.invocation_id.clone(),
                    holder: body.invocation_id.clone(),
                    task_id: wanted.task_id,
                    limit: wanted.limit,
                }));
            }
            match &body.outer {
                Some(outer) if outer.waits_for(&body.invocation_id) => body = outer,
                _ => return Ok(None),
            }
        }
    }

    /// What a run counts for under the concurrency limit of its task, if it has one.
    async fn concurrency_place(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<ConcurrencyPlace>> {
        let state_backend = &self.deps.state_backend;
        let invocation = state_backend.get_invocation(invocation_id).await?;
        let Some(task) = self.deps.task_catalog.get(&invocation.task_id) else {
            return Ok(None);
        };
        let config = self.deps.task_catalog.resolve_config(
            &self.deps.app_config,
            &invocation.task_id,
            task.config(),
        );
        if config.concurrency_control == ConcurrencyControlType::Unlimited {
            return Ok(None);
        }
        let call = state_backend.get_call(&invocation.call_id).await?;
        Ok(Some(ConcurrencyPlace {
            task_id: invocation.task_id,
            arguments: concurrency_arguments(
                config.concurrency_control,
                &config.key_arguments,
                &call.serialized_arguments,
            ),
            limit: config.running_concurrency.unwrap_or(1),
        }))
    }
}

#[derive(PartialEq)]
struct ConcurrencyPlace {
    task_id: TaskId,
    arguments: Option<SerializedArguments>,
    limit: u32,
}

/// A parked run that waits for `holder`, which waits for it.
struct BlockedRun {
    run: InvocationId,
    waiter: InvocationId,
    holder: InvocationId,
    task_id: TaskId,
    limit: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cap_follows_the_setting_then_the_kind_of_worker() {
        let mut config = AppConfig::default();
        assert_eq!(max_lent_slots(&config, 4, false), 256);
        assert_eq!(max_lent_slots(&config, 300, false), 148);
        assert_eq!(max_lent_slots(&config, 1_000, false), 1);
        assert_eq!(max_lent_slots(&config, 3, true), 12);
        config.max_lent_slots = Some(0);
        assert_eq!(max_lent_slots(&config, 4, false), 0);
        config.max_lent_slots = Some(7);
        assert_eq!(max_lent_slots(&config, 4, true), 7);
    }

    #[test]
    fn a_chain_looks_for_the_runs_of_all_its_bodies() {
        let run = |id: &str| InvocationId::from_string(id);
        let body = |id: &str, outer| {
            WaitingBody::new(InvocationId::from_string(id), WaitHandle::new(), outer)
        };
        let parent = Arc::new(body("parent", None));
        let child = body("child", Some(Arc::clone(&parent)));
        let _parent_waits = parent.waits.begin_wait([run("child"), run("sibling")]);
        let child_waits = child.waits.begin_wait([run("grandchild"), run("sibling")]);
        assert_eq!(
            child.chain_targets(),
            [run("grandchild"), run("sibling"), run("child")]
        );
        assert!(parent.waits_for(&child.invocation_id));
        assert!(!child.waits_for(&parent.invocation_id));
        drop(child_waits);
        assert_eq!(child.chain_targets(), [run("child"), run("sibling")]);
    }

    /// A task with a limit of one run that waits for itself: the limit holds the
    /// second run back until the first one ends, which waits for the second.
    #[cfg(feature = "mem")]
    #[tokio::test]
    async fn a_run_held_back_by_the_limit_of_its_own_chain_is_found() {
        use rustvello_core::broker::Broker;
        use rustvello_core::observability::NoopEmitter;
        use rustvello_core::orchestrator::InvocationControlBackend;
        use rustvello_core::state_backend::StateBackend;
        use rustvello_core::task::{TaskDefinition, TaskRegistry};
        use rustvello_proto::call::CallDTO;
        use rustvello_proto::config::TaskConfig;
        use rustvello_proto::identifiers::TaskLanguage;
        use rustvello_proto::invocation::InvocationDTO;

        use crate::runner::executor::TokioExecutor;

        let task_id = TaskId::new("lending", "calls_itself");
        let mut config = TaskConfig::default();
        config.concurrency_control = ConcurrencyControlType::Argument;
        config.running_concurrency = Some(1);
        let mut registry = TaskRegistry::new();
        registry
            .register(TaskDefinition::new(
                task_id.clone(),
                config,
                Arc::new(|_| Ok("null".to_owned())),
            ))
            .unwrap();
        let broker: Arc<dyn Broker> = Arc::new(rustvello_mem::broker::MemBroker::new());
        let orchestrator: Arc<dyn InvocationControlBackend> =
            Arc::new(rustvello_mem::orchestrator::MemOrchestrator::new());
        let state_backend: Arc<dyn StateBackend> =
            Arc::new(rustvello_mem::state_backend::MemStateBackend::new());
        let control_plane = RunnerControlPlane::new(
            TaskLanguage::Rust,
            "lending".to_owned(),
            AppConfig::default(),
            broker,
            Arc::clone(&orchestrator),
            Arc::clone(&state_backend),
            Arc::new(registry),
            None,
        );
        let emitter: Arc<dyn EventEmitter> = Arc::new(NoopEmitter);
        let lender = Lender::new(
            &control_plane,
            &emitter,
            Arc::new(TokioExecutor::new(1)),
            &WorkerStates::default(),
            &RunnerContext::new(RunnerId::new(), Arc::from("lending"), "Test"),
            1,
            &Arc::default(),
        )
        .unwrap();
        let deps = Arc::new(ExecutionDeps {
            lifecycle: control_plane.lifecycle(),
            state_backend: Arc::clone(&state_backend),
            emitter,
            middlewares: Vec::new(),
            task_catalog: Arc::clone(&control_plane.task_catalog),
            app_config: control_plane.config.clone(),
            worker_states: None,
            lender: Some(Arc::clone(&lender)),
            stopping: control_plane.stopping(),
        });
        let submit = async |argument: &str| {
            let mut arguments = SerializedArguments::new();
            arguments.insert("key", argument);
            let call = CallDTO::new(task_id.clone(), arguments);
            let id = orchestrator.register_invocation(&call).await.unwrap();
            let invocation = InvocationDTO::new(id.clone(), task_id.clone(), call.call_id.clone());
            state_backend
                .upsert_invocation(&invocation, &call)
                .await
                .unwrap();
            id
        };
        let body = |id: &InvocationId, waits_for: &InvocationId, outer| {
            let waits = WaitHandle::new();
            let guard = waits.begin_wait([waits_for.clone()]);
            (WaitingBody::new(id.clone(), waits, outer), guard)
        };

        let first = submit("a").await;
        let middle = submit("b").await;
        let parked = submit("a").await;
        let (outer, _outer_waits) = body(&first, &middle, None);
        let (inner, _inner_waits) = body(&middle, &parked, Some(Arc::new(outer)));
        let slot = Slot {
            lender,
            deps,
            body: Arc::new(inner),
            ended: CancellationToken::new(),
        };
        assert!(slot.run_blocked_by_chain().await.unwrap().is_none());

        orchestrator
            .set_invocation_status(&parked, InvocationStatus::ConcurrencyControlled, None)
            .await
            .unwrap();
        let blocked = slot.run_blocked_by_chain().await.unwrap().expect("found");
        assert_eq!(
            (&blocked.run, &blocked.waiter, &blocked.holder),
            (&parked, &middle, &first)
        );
        assert_eq!((blocked.task_id, blocked.limit), (task_id.clone(), 1));
    }
}
