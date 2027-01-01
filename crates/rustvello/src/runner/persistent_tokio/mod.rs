use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use rustvello_core::broker::Broker;
use rustvello_core::context::RunnerContext;
use rustvello_core::error::RustvelloResult;
use rustvello_core::middleware::TaskMiddleware;
use rustvello_core::observability::{
    CompositeEmitter, EventEmitter, EventLevel, NoopEmitter, WorkerLifecycleEvent, WorkerState,
    WorkerTelemetryContext,
};
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::runner::Runner;
use rustvello_core::state_backend::StateBackend;
use rustvello_core::task::TaskRegistry;
use rustvello_core::trigger::TriggerManager;
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{RunnerId, TaskLanguage};

use tracing::Instrument;

use super::control_plane::{RunnerControlPlane, WorkerStates};
use super::executor::{SubprocessExecutor, SubprocessSpec, TaskExecutor, TokioExecutor};
use super::lookout::Lookout;
use crate::task_catalog::TaskCatalog;

mod execution;
mod gauges;
mod worker;

#[cfg(all(test, feature = "mem"))]
mod cost_tests;

/// A persistent worker pool runner using tokio tasks.
///
/// Spawns N persistent worker tasks that each independently poll the broker
/// for work. Each worker has a unique UUID identity (child of the main runner)
/// and its own WorkerState, following pynenc's hierarchical runner pattern.
///
/// # Worker Identity
///
/// The main runner has a `runner_id`. Each worker gets a unique `RunnerId`
/// (UUID) and a child `RunnerContext` with the main runner as parent.
/// All status transitions use the worker's runner_id, enabling per-worker
/// monitoring and attribution.
///
/// # Waiting tasks
///
/// A task that waits for other runs keeps its worker. Its worker lends it one extra
/// slot, which runs only work that somebody waits for, so N workers never fill up
/// with N waiting tasks. At most `max_lent_slots` of the configuration are lent.
/// The body has to run on a thread of its own or be `async`: mark a synchronous
/// Rust task that waits as `blocking`.
///
/// # Shutdown
///
/// `shutdown()` is safe to call from any thread or task via a cloned handle. The
/// runner takes no new work then, but still starts the runs that its running tasks
/// wait for, because they could not end without them.
pub struct PersistentTokioRunner {
    /// Main runner identity (parent of all workers).
    runner_id: RunnerId,
    control_plane: RunnerControlPlane,
    executor: Arc<dyn TaskExecutor>,
    /// Set when task code runs in worker processes instead of this process.
    subprocess: Option<SubprocessSpec>,
    pub(crate) middlewares: Vec<Arc<dyn TaskMiddleware>>,
    pub(crate) emitter: Arc<dyn EventEmitter>,
    /// Per-worker state: maps worker RunnerId → WorkerState.
    pub(crate) worker_states: WorkerStates,
    lent_slots: Arc<AtomicUsize>,
    lookout: Arc<Lookout>,
    pub(crate) idle_sleep_ms: u64,
    pub(crate) num_workers: usize,
}

impl Clone for PersistentTokioRunner {
    fn clone(&self) -> Self {
        Self {
            runner_id: self.runner_id.clone(),
            control_plane: self.control_plane.clone(),
            executor: Arc::clone(&self.executor),
            subprocess: self.subprocess.clone(),
            middlewares: self.middlewares.clone(),
            emitter: Arc::clone(&self.emitter),
            worker_states: Arc::clone(&self.worker_states),
            lent_slots: Arc::clone(&self.lent_slots),
            lookout: Arc::clone(&self.lookout),
            idle_sleep_ms: self.idle_sleep_ms,
            num_workers: self.num_workers,
        }
    }
}

impl std::fmt::Debug for PersistentTokioRunner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PersistentTokioRunner")
            .field("runner_id", &self.runner_id)
            .field("app_id", &self.control_plane.app_id)
            .field("num_workers", &self.num_workers)
            .field(
                "subprocess",
                &self.subprocess.as_ref().map(|spec| &spec.command),
            )
            .finish_non_exhaustive()
    }
}

impl PersistentTokioRunner {
    pub fn new(
        app_id: String,
        config: AppConfig,
        broker: Arc<dyn Broker>,
        orchestrator: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        task_registry: Arc<TaskRegistry>,
        trigger_manager: Option<TriggerManager>,
    ) -> Self {
        Self::new_for_language(
            TaskLanguage::Rust,
            app_id,
            config,
            broker,
            orchestrator,
            state_backend,
            task_registry,
            trigger_manager,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_for_language(
        runner_language: TaskLanguage,
        app_id: String,
        config: AppConfig,
        broker: Arc<dyn Broker>,
        orchestrator: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        task_registry: Arc<TaskRegistry>,
        trigger_manager: Option<TriggerManager>,
    ) -> Self {
        Self::from_control_plane(RunnerControlPlane::new(
            runner_language,
            app_id,
            config,
            broker,
            orchestrator,
            state_backend,
            task_registry,
            trigger_manager,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_with_catalog(
        app_id: String,
        config: AppConfig,
        broker: Arc<dyn Broker>,
        orchestrator: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        task_catalog: Arc<TaskCatalog>,
        trigger_manager: Option<TriggerManager>,
    ) -> Self {
        Self::from_control_plane(RunnerControlPlane::with_catalog(
            TaskLanguage::Rust,
            app_id,
            config,
            broker,
            orchestrator,
            state_backend,
            task_catalog,
            trigger_manager,
        ))
    }

    fn from_control_plane(control_plane: RunnerControlPlane) -> Self {
        let num_workers = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
        Self {
            runner_id: RunnerId::new(),
            control_plane,
            executor: Arc::new(TokioExecutor::new(num_workers)),
            subprocess: None,
            middlewares: Vec::new(),
            emitter: Arc::new(NoopEmitter),
            worker_states: WorkerStates::default(),
            lent_slots: Arc::default(),
            lookout: Arc::default(),
            idle_sleep_ms: 50,
            num_workers,
        }
    }

    pub fn new_python(
        app_id: String,
        config: AppConfig,
        broker: Arc<dyn Broker>,
        orchestrator: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        task_registry: Arc<TaskRegistry>,
        trigger_manager: Option<TriggerManager>,
    ) -> Self {
        Self::new_for_language(
            TaskLanguage::Python,
            app_id,
            config,
            broker,
            orchestrator,
            state_backend,
            task_registry,
            trigger_manager,
        )
    }

    pub fn with_idle_sleep(mut self, ms: u64) -> Self {
        self.idle_sleep_ms = ms;
        self
    }

    /// For tests of dead workers, whose times are whole seconds otherwise: send the
    /// heartbeats, and look for lost runs, every `beat`. The runner then also starts
    /// with a `runner_dead_after_seconds` shorter than two heartbeats of the
    /// configuration; the test has to keep `beat` well below it.
    #[doc(hidden)]
    pub fn with_test_beat(mut self, beat: std::time::Duration) -> Self {
        self.control_plane.set_test_beat(beat);
        self
    }

    /// How many tasks run at once. Tasks that wait for others come on top, see
    /// [`Self::lent_slots`].
    pub fn with_num_workers(mut self, n: usize) -> Self {
        self.num_workers = n.max(1);
        self.executor = match &self.subprocess {
            Some(spec) => Arc::new(SubprocessExecutor::new(spec.clone(), self.num_workers)),
            None => Arc::new(TokioExecutor::new(self.num_workers)),
        };
        self
    }

    /// Run task code in a pool of `num_workers` worker processes instead of this process.
    ///
    /// Each worker speaks the JSON-lines protocol of the subprocess executor; the control
    /// plane, heartbeats and recovery stay here. For Python this gives one interpreter, and
    /// therefore one GIL, per worker.
    pub fn with_subprocess_executor(mut self, mut spec: SubprocessSpec) -> Self {
        self.control_plane.executor_kind = spec.kind;
        if spec.expected_tasks.is_empty() {
            // Every task of this runner's language must exist in the worker too.
            let language = self.control_plane.runner_language;
            spec.expected_tasks = self
                .control_plane
                .task_catalog
                .registry()
                .task_ids()
                .into_iter()
                .filter(|task_id| task_id.language() == language)
                .map(ToString::to_string)
                .collect();
            spec.expected_tasks.sort();
        }
        self.executor = Arc::new(SubprocessExecutor::new(spec.clone(), self.num_workers));
        self.subprocess = Some(spec);
        self
    }

    /// Whether task code runs in worker processes.
    pub fn uses_subprocess_executor(&self) -> bool {
        self.subprocess.is_some()
    }

    pub fn num_workers(&self) -> usize {
        self.num_workers
    }

    /// Extra slots lent now to tasks that wait for other runs.
    pub fn lent_slots(&self) -> usize {
        self.lent_slots.load(Ordering::Relaxed)
    }

    pub fn with_middleware(mut self, middleware: impl TaskMiddleware + 'static) -> Self {
        self.middlewares.push(Arc::new(middleware));
        self
    }

    pub fn with_event_emitter(
        mut self,
        level: EventLevel,
        emitter: impl EventEmitter + 'static,
    ) -> Self {
        let mut composite = CompositeEmitter::new();
        let prev = std::mem::replace(&mut self.emitter, Arc::new(NoopEmitter));
        composite.add_shared_sink(EventLevel::DistributedTracing, prev);
        composite.add_sink(level, emitter);
        self.emitter = Arc::new(composite);
        self
    }

    pub(crate) fn with_shared_event_emitter(mut self, emitter: Arc<dyn EventEmitter>) -> Self {
        self.emitter = emitter;
        self
    }

    /// The payload layer of the backends: opens stored arguments, stores
    /// large results and lets the retention purge release them. Without it
    /// the runner handles only values under the inline threshold (64 KiB).
    pub fn with_payloads(mut self, payloads: Arc<rustvello_core::payload::PayloadManager>) -> Self {
        self.control_plane.set_payloads(payloads);
        self
    }

    /// Get a snapshot of the current worker state for a specific worker.
    pub fn worker_state(&self) -> HashMap<RunnerId, WorkerState> {
        self.worker_states
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub async fn with_graceful_shutdown<F>(self, signal: F) -> RustvelloResult<()>
    where
        F: std::future::Future<Output = ()> + Send,
    {
        let control_plane = self.control_plane.clone();
        tokio::pin!(signal);
        let run_future = self.run();
        tokio::pin!(run_future);
        tokio::select! {
            result = &mut run_future => result,
            _ = &mut signal => {
                tracing::info!("Shutdown signal received, draining...");
                control_plane.request_shutdown();
                run_future.await
            }
        }
    }

    pub(crate) fn is_shutdown(&self) -> bool {
        self.control_plane.is_shutdown()
    }

    pub(crate) async fn wait_for_shutdown(&self) {
        self.control_plane.wait_for_shutdown().await;
    }
}

#[async_trait::async_trait]
impl Runner for PersistentTokioRunner {
    fn runner_id(&self) -> &RunnerId {
        &self.runner_id
    }

    fn runner_cls(&self) -> &str {
        "PersistentTokioRunner"
    }

    fn max_parallel_slots(&self) -> usize {
        self.num_workers
    }

    fn active_worker_ids(&self) -> Vec<RunnerId> {
        self.worker_states
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .cloned()
            .collect()
    }

    async fn run(&self) -> RustvelloResult<()> {
        let runner_span =
            crate::logging::runner_span(&self.runner_id, "PTR", &self.control_plane.app_id);
        self.run_impl().instrument(runner_span).await
    }

    /// Enter a temporary worker session, poll once, and stop on empty, success or error.
    /// It runs one task, so a task that waits gets no extra slot.
    async fn run_one(&self) -> RustvelloResult<bool> {
        let ctx = RunnerContext::new_with_runtime(
            self.runner_id.clone(),
            Arc::clone(&self.control_plane.app_id),
            "PersistentTokioRunner",
            self.control_plane.runner_language,
            self.control_plane.executor_kind,
        );

        let runner_ctx = rustvello_core::state_backend::StoredRunnerContext::from_runtime(&ctx);
        if let Err(e) = self
            .control_plane
            .state_backend
            .store_runner_context(&runner_ctx)
            .await
        {
            tracing::warn!("Failed to store runner context: {}", e);
        }
        let worker_runner_id = RunnerId::new();
        let worker_ctx = ctx.new_child_with_cls(worker_runner_id.clone(), "PersistentTokioWorker");
        let worker_sb_ctx =
            rustvello_core::state_backend::StoredRunnerContext::from_runtime(&worker_ctx);
        if let Err(e) = self
            .control_plane
            .state_backend
            .store_runner_context(&worker_sb_ctx)
            .await
        {
            tracing::warn!(
                "Failed to store worker context for worker:{}: {}",
                worker_runner_id,
                e
            );
        }

        {
            let mut states = self
                .worker_states
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            states.insert(
                worker_runner_id.clone(),
                WorkerState::new(worker_runner_id.clone()),
            );
        }

        if let Err(e) = self.control_plane.heartbeat(&self.runner_id, true).await {
            tracing::warn!("run_one: main runner heartbeat failed: {}", e);
        }
        if let Err(e) = self.control_plane.heartbeat(&worker_runner_id, false).await {
            tracing::warn!("run_one: worker heartbeat failed: {}", e);
        }

        self.emitter
            .on_worker_lifecycle(&WorkerLifecycleEvent::started(
                WorkerTelemetryContext::from(&ctx),
            ));
        self.emitter
            .on_worker_lifecycle(&WorkerLifecycleEvent::started(
                WorkerTelemetryContext::from(&worker_ctx),
            ));
        let result = async {
            match self.control_plane.claim_next().await? {
                Some(candidate) => {
                    self.execute_invocation(&candidate, &worker_ctx, None)
                        .await?;
                    Ok(true)
                }
                None => Ok(false),
            }
        }
        .await;
        self.worker_states
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&worker_runner_id);
        self.emitter
            .on_worker_lifecycle(&WorkerLifecycleEvent::stopped(
                WorkerTelemetryContext::from(&worker_ctx),
            ));
        self.emitter
            .on_worker_lifecycle(&WorkerLifecycleEvent::stopped(
                WorkerTelemetryContext::from(&ctx),
            ));
        result
    }

    async fn shutdown(&self) -> RustvelloResult<()> {
        self.control_plane.request_shutdown();
        Ok(())
    }

    async fn heartbeat(&self) -> RustvelloResult<()> {
        self.control_plane.heartbeat(&self.runner_id, true).await?;
        tracing::trace!("runner:{} heartbeat", self.runner_id);
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::type_complexity, clippy::needless_borrows_for_generic_args)]
mod tests;
