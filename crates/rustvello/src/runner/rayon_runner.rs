use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use rustvello_core::broker::Broker;
use rustvello_core::context::RunnerContext;
#[cfg(test)]
use rustvello_core::error::RustvelloError;
use rustvello_core::error::RustvelloResult;
use rustvello_core::middleware::TaskMiddleware;
use rustvello_core::observability::{
    CompositeEmitter, EventEmitter, EventLevel, NoopEmitter, WorkerLifecycleEvent,
    WorkerTelemetryContext,
};
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::runner::Runner;
use rustvello_core::state_backend::StateBackend;
use rustvello_core::task::TaskRegistry;
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{ExecutorKind, RunnerId, TaskLanguage};

use tracing::Instrument;

use super::control_plane::{lock_workers, RegisteredWorker, RunnerControlPlane, WorkerStates};
use super::executor::RayonExecutor;
use super::executor_common::{execute_invocation_common, ExecutionDeps};
use super::lending::{max_lent_slots, Lender};
use super::timers::after_errors;
use crate::orchestration::Candidate;

/// Between two looks at a store that cannot tell of work.
const IDLE_PAUSE: std::time::Duration = std::time::Duration::from_millis(100);

/// A runner that executes tasks on a rayon thread pool.
///
/// Uses tokio for async broker polling and I/O, and rayon's work-stealing
/// thread pool for CPU-bound task execution. A `tokio::sync::oneshot` channel
/// bridges the two runtimes.
///
/// Each invocation gets a unique `RunnerId` and child `RunnerContext` —
/// same hierarchical identity model as other runners.
///
/// A task that waits for other runs keeps its Rayon thread. It gets one extra slot,
/// with a pool of one thread, which runs only work that somebody waits for; at most
/// `max_lent_slots` of the configuration.
///
/// Best for: CPU-bound tasks that would block the tokio runtime.
///
/// **Limitations:**
/// - Does not fire triggers after task completion. Use [`PersistentTokioRunner`]
///   if trigger evaluation is needed.
/// - Tokio task-locals (`InvocationContext`, `RunnerContext`) are not available
///   inside rayon threads.
pub struct RayonRunner {
    runner_id: RunnerId,
    control_plane: RunnerControlPlane,
    middlewares: Vec<Arc<dyn TaskMiddleware>>,
    emitter: Arc<dyn EventEmitter>,
    /// Tracks active workers on the rayon pool.
    active_tasks: WorkerStates,
    /// Stable logical worker identities leased while a Rayon slot is active.
    worker_slots: Arc<std::sync::Mutex<Vec<RunnerId>>>,
    lent_slots: Arc<AtomicUsize>,
    /// Number of rayon threads (= max concurrent tasks).
    num_threads: usize,
    executor: RayonExecutor,
}

impl Clone for RayonRunner {
    fn clone(&self) -> Self {
        Self {
            runner_id: self.runner_id.clone(),
            control_plane: self.control_plane.clone(),
            middlewares: self.middlewares.clone(),
            emitter: Arc::clone(&self.emitter),
            active_tasks: Arc::clone(&self.active_tasks),
            worker_slots: Arc::clone(&self.worker_slots),
            lent_slots: Arc::clone(&self.lent_slots),
            num_threads: self.num_threads,
            executor: self.executor.clone(),
        }
    }
}

impl std::fmt::Debug for RayonRunner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RayonRunner")
            .field("runner_id", &self.runner_id)
            .field("app_id", &self.control_plane.app_id)
            .field("num_threads", &self.num_threads)
            .finish_non_exhaustive()
    }
}

impl RayonRunner {
    pub fn new(
        app_id: String,
        config: AppConfig,
        broker: Arc<dyn Broker>,
        orchestrator: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        task_registry: Arc<TaskRegistry>,
    ) -> RustvelloResult<Self> {
        let num_threads = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
        Ok(Self {
            runner_id: RunnerId::new(),
            control_plane: RunnerControlPlane::new(
                TaskLanguage::Rust,
                app_id,
                config,
                broker,
                orchestrator,
                state_backend,
                task_registry,
                None,
            )
            .with_executor_kind(ExecutorKind::Rayon),
            middlewares: Vec::new(),
            emitter: Arc::new(NoopEmitter),
            active_tasks: WorkerStates::default(),
            worker_slots: Arc::new(std::sync::Mutex::new(Self::build_worker_slots(num_threads))),
            lent_slots: Arc::default(),
            num_threads,
            executor: RayonExecutor::new(num_threads)?,
        })
    }

    pub fn with_num_threads(mut self, n: usize) -> RustvelloResult<Self> {
        let n = n.max(1);
        self.num_threads = n;
        self.executor = RayonExecutor::new(n)?;
        self.worker_slots = Arc::new(std::sync::Mutex::new(Self::build_worker_slots(n)));
        Ok(self)
    }

    fn build_worker_slots(num_threads: usize) -> Vec<RunnerId> {
        (0..num_threads.max(1)).map(|_| RunnerId::new()).collect()
    }

    fn worker_slot_ids(&self) -> Vec<RunnerId> {
        self.worker_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn acquire_worker_slot(&self) -> Option<RunnerId> {
        self.worker_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop()
    }

    fn release_worker_slot(&self, worker_id: RunnerId) {
        self.worker_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(worker_id);
    }

    /// Extra slots lent now to tasks that wait for other runs.
    pub fn lent_slots(&self) -> usize {
        self.lent_slots.load(Ordering::Relaxed)
    }

    pub fn with_middleware(mut self, middleware: impl TaskMiddleware + 'static) -> Self {
        self.middlewares.push(Arc::new(middleware));
        self
    }

    /// The payload layer of the backends: opens stored arguments and stores
    /// large results. Without it the runner handles only values under the
    /// inline threshold (64 KiB).
    pub fn with_payloads(mut self, payloads: Arc<rustvello_core::payload::PayloadManager>) -> Self {
        self.control_plane.set_payloads(payloads);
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

    fn is_shutdown(&self) -> bool {
        self.control_plane.is_shutdown()
    }

    async fn wait_for_shutdown(&self) {
        self.control_plane.wait_for_shutdown().await;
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

    /// Execute a single invocation, using rayon for the task function itself.
    ///
    /// Broker interactions and status updates are async (tokio).
    /// The actual task execution is dispatched to the rayon pool via a oneshot channel.
    async fn execute_invocation(
        &self,
        candidate: &Candidate,
        worker_ctx: &RunnerContext,
        lender: Option<&Arc<Lender>>,
    ) -> RustvelloResult<()> {
        let deps = Arc::new(ExecutionDeps {
            lifecycle: self
                .control_plane
                .lifecycle()
                .with_workflow_emitter(Arc::clone(&self.emitter)),
            state_backend: Arc::clone(&self.control_plane.state_backend),
            emitter: Arc::clone(&self.emitter),
            middlewares: self.middlewares.clone(),
            task_catalog: Arc::clone(&self.control_plane.task_catalog),
            app_config: self.control_plane.config.clone(),
            worker_states: Some(Arc::clone(&self.active_tasks)),
            lender: lender.cloned(),
            stopping: self.control_plane.stopping(),
        });

        execute_invocation_common(
            &deps,
            candidate,
            "RayonRunner worker",
            worker_ctx,
            &self.executor,
            None,
        )
        .await
    }

    /// Give the slot of a failed worker a new id. The old one may still own an
    /// invocation, which heartbeats of the next task would keep from recovery.
    async fn renew(&self, lease: &mut SlotLease, worker_ctx: &RunnerContext) {
        let id = RunnerId::new();
        let mut worker_ctx = worker_ctx.clone();
        worker_ctx.runner_id = id.clone();
        let stored = rustvello_core::state_backend::StoredRunnerContext::from_runtime(&worker_ctx);
        if let Err(error) = self
            .control_plane
            .state_backend
            .store_runner_context(&stored)
            .await
        {
            tracing::warn!(worker_id = %id, %error, "context of a renewed worker not stored");
        }
        lease.id = id;
    }
}

/// The worker slot of one running task. The slot is free again when this is
/// dropped, also by a panic.
struct SlotLease {
    slots: Arc<std::sync::Mutex<Vec<RunnerId>>>,
    id: RunnerId,
    /// `None` once the heartbeats have to end.
    registered: Option<RegisteredWorker>,
    /// The next task may use the id: the task before it has ended.
    unharmed: bool,
}

impl Drop for SlotLease {
    fn drop(&mut self) {
        // Before the id is free: who takes it next registers it again.
        self.registered = None;
        let id = if self.unharmed {
            self.id.clone()
        } else {
            RunnerId::new()
        };
        self.slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(id);
    }
}

#[async_trait::async_trait]
impl Runner for RayonRunner {
    fn runner_id(&self) -> &RunnerId {
        &self.runner_id
    }

    fn runner_cls(&self) -> &str {
        "RayonRunner"
    }

    fn max_parallel_slots(&self) -> usize {
        self.num_threads
    }

    fn active_worker_ids(&self) -> Vec<RunnerId> {
        lock_workers(&self.active_tasks).keys().cloned().collect()
    }

    async fn run(&self) -> RustvelloResult<()> {
        let runner_span =
            crate::logging::runner_span(&self.runner_id, "RR", &self.control_plane.app_id);

        async {
            tracing::info!(
                "RayonRunner starting (num_threads={}, app_id={}, pid={})",
                self.num_threads,
                self.control_plane.app_id,
                std::process::id()
            );
            let runner_ctx =
                rustvello_core::state_backend::StoredRunnerContext::current_with_runtime(
                    self.runner_id.to_string(),
                    "RayonRunner",
                    self.control_plane.runner_language,
                    self.control_plane.executor_kind,
                );
            // Fail at once when a backend refuses this runner's reads or writes;
            // this also stores the runner context and the first heartbeat.
            self.control_plane
                .startup_check(&self.runner_id, &runner_ctx)
                .await?;

            for worker_runner_id in self.worker_slot_ids() {
                let worker_ctx = runner_ctx.new_child(worker_runner_id.to_string(), "RayonWorker");
                if let Err(e) = self
                    .control_plane
                    .state_backend
                    .store_runner_context(&worker_ctx)
                    .await
                {
                    tracing::warn!(
                        "Failed to store worker context for worker:{}: {}",
                        worker_runner_id,
                        e
                    );
                }
            }

            let main_ctx = RunnerContext::new_with_runtime(
                self.runner_id.clone(),
                Arc::clone(&self.control_plane.app_id),
                "RayonRunner",
                self.control_plane.runner_language,
                self.control_plane.executor_kind,
            );
            self.emitter
                .on_worker_lifecycle(&WorkerLifecycleEvent::started(
                    WorkerTelemetryContext::from(&main_ctx),
                ));
            for worker_runner_id in self.worker_slot_ids() {
                self.emitter
                    .on_worker_lifecycle(&WorkerLifecycleEvent::started(
                        WorkerTelemetryContext::from(
                            &main_ctx.new_child_with_cls(worker_runner_id, "RayonWorker"),
                        ),
                    ));
            }
            let semaphore = Arc::new(tokio::sync::Semaphore::new(self.num_threads));
            let mut handles = tokio::task::JoinSet::new();

            let cancel = self.control_plane.cancellation_token();

            // Until this returns or is dropped. The loop below may stand still, and
            // the last tasks end after it.
            let heartbeats = self
                .control_plane
                .keep_alive(&self.runner_id, &self.active_tasks);
            let lender = Lender::new(
                &self.control_plane,
                &self.emitter,
                Arc::new(self.executor.clone()),
                &self.active_tasks,
                &main_ctx,
                max_lent_slots(&self.control_plane.config, self.num_threads, false),
                &self.lent_slots,
            );

            let mut failures = 0_u32;
            while !self.is_shutdown() {
                let permit = tokio::select! {
                    p = Arc::clone(&semaphore).acquire_owned() => {
                        match p {
                            Ok(permit) => permit,
                            Err(_) => break,
                        }
                    }
                    _ = self.wait_for_shutdown() => break,
                };

                let claimed = self
                    .control_plane
                    .unless_stopped(self.control_plane.claim_next())
                    .await;
                let candidate = match claimed.transpose().map(Option::flatten) {
                    Ok(Some(candidate)) => {
                        failures = 0;
                        candidate
                    }
                    Ok(None) => {
                        failures = 0;
                        drop(permit);
                        if !self.control_plane.wait_for_work(IDLE_PAUSE, &cancel).await {
                            break;
                        }
                        continue;
                    }
                    Err(error) => {
                        // The store is away for a moment, for example. The tasks that
                        // run go on, and so does this runner.
                        tracing::warn!(%error, "RayonRunner could not ask for work; it tries again");
                        drop(permit);
                        failures = failures.saturating_add(1);
                        tokio::select! {
                            () = tokio::time::sleep(after_errors(failures)) => {}
                            () = cancel.cancelled() => break,
                        }
                        continue;
                    }
                };

                let Some(worker_runner_id) = self.acquire_worker_slot() else {
                    drop(permit);
                    continue;
                };
                let worker_ctx =
                    main_ctx.new_child_with_cls(worker_runner_id.clone(), "RayonWorker");
                let runner = self.clone();
                let lender = lender.clone();
                let lease = SlotLease {
                    slots: Arc::clone(&self.worker_slots),
                    id: worker_runner_id.clone(),
                    registered: Some(RegisteredWorker::new(
                        &self.active_tasks,
                        worker_runner_id.clone(),
                    )),
                    unharmed: false,
                };
                if let Err(e) = self.control_plane.heartbeat(&worker_runner_id, false).await {
                    tracing::warn!(
                        "rayon worker:{} initial heartbeat failed: {}",
                        worker_runner_id,
                        e
                    );
                }

                // The execute_invocation method handles the rayon dispatch internally.
                // We spawn a tokio task to manage the async orchestration around it.
                let worker_span = crate::logging::worker_span(&worker_runner_id);
                handles.spawn(
                    async move {
                        // Dropped after the lease, so who gets the permit finds a slot.
                        let _permit = permit;
                        let mut lease = lease;
                        let result = runner
                            .execute_invocation(&candidate, &worker_ctx, lender.as_ref())
                            .await;
                        if result.is_err() {
                            lease.registered = None;
                            runner.renew(&mut lease, &worker_ctx).await;
                        }
                        lease.unharmed = true;
                        result
                    }
                    .instrument(worker_span),
                );

                while let Some(result) = handles.try_join_next() {
                    match result {
                        Ok(Err(e)) => tracing::error!("Task error: {}", e),
                        Err(e) => tracing::error!("Task panicked: {}", e),
                        Ok(Ok(())) => {}
                    }
                }
            }

            while let Some(result) = handles.join_next().await {
                match result {
                    Ok(Err(e)) => tracing::error!("Task error: {}", e),
                    Err(e) => tracing::error!("Task panicked: {}", e),
                    Ok(Ok(())) => {}
                }
            }

            tracing::info!("RayonRunner shutting down");
            let mut gone = self.worker_slot_ids();
            gone.push(self.runner_id.clone());
            if let Some(lender) = &lender {
                gone.extend(lender.close());
            }
            for worker_runner_id in self.worker_slot_ids() {
                self.emitter
                    .on_worker_lifecycle(&WorkerLifecycleEvent::stopped(
                        WorkerTelemetryContext::from(
                            &main_ctx.new_child_with_cls(worker_runner_id, "RayonWorker"),
                        ),
                    ));
            }
            self.emitter
                .on_worker_lifecycle(&WorkerLifecycleEvent::stopped(
                    WorkerTelemetryContext::from(&main_ctx),
                ));
            // No heartbeat may follow the goodbye.
            drop(heartbeats);
            self.control_plane.leave(&gone).await;
            Ok(())
        }
        .instrument(runner_span)
        .await
    }

    async fn run_one(&self) -> RustvelloResult<bool> {
        let main_ctx = RunnerContext::new_with_runtime(
            self.runner_id.clone(),
            Arc::clone(&self.control_plane.app_id),
            "RayonRunner",
            self.control_plane.runner_language,
            self.control_plane.executor_kind,
        );
        let Some(worker_runner_id) = self.acquire_worker_slot() else {
            return Ok(false);
        };
        let worker_ctx = main_ctx.new_child_with_cls(worker_runner_id.clone(), "RayonWorker");
        self.emitter
            .on_worker_lifecycle(&WorkerLifecycleEvent::started(
                WorkerTelemetryContext::from(&main_ctx),
            ));
        self.emitter
            .on_worker_lifecycle(&WorkerLifecycleEvent::started(
                WorkerTelemetryContext::from(&worker_ctx),
            ));

        let result = async {
            let runner_ctx =
                rustvello_core::state_backend::StoredRunnerContext::from_runtime(&main_ctx);
            if let Err(e) = self
                .control_plane
                .state_backend
                .store_runner_context(&runner_ctx)
                .await
            {
                tracing::warn!("Failed to store runner context: {}", e);
            }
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

            match self.control_plane.claim_next().await? {
                Some(candidate) => {
                    self.control_plane
                        .heartbeat(&worker_runner_id, false)
                        .await?;
                    self.execute_invocation(&candidate, &worker_ctx, None)
                        .await?;
                    Ok(true)
                }
                None => Ok(false),
            }
        }
        .await;
        self.release_worker_slot(worker_runner_id);
        self.emitter
            .on_worker_lifecycle(&WorkerLifecycleEvent::stopped(
                WorkerTelemetryContext::from(&worker_ctx),
            ));
        self.emitter
            .on_worker_lifecycle(&WorkerLifecycleEvent::stopped(
                WorkerTelemetryContext::from(&main_ctx),
            ));
        result
    }

    async fn shutdown(&self) -> RustvelloResult<()> {
        self.control_plane.request_shutdown();
        Ok(())
    }

    async fn heartbeat(&self) -> RustvelloResult<()> {
        self.control_plane.heartbeat(&self.runner_id, true).await?;
        Ok(())
    }
}

#[cfg(all(test, feature = "mem"))]
#[allow(clippy::type_complexity)]
mod tests {
    use super::*;
    use rustvello_core::orchestrator::OrchestratorStatus;
    use rustvello_core::runner::Runner;
    use rustvello_core::task::TaskDefinition;
    use rustvello_proto::call::SerializedArguments;
    use rustvello_proto::config::TaskConfig;
    use rustvello_proto::identifiers::{InvocationId, TaskId};
    use rustvello_proto::invocation::InvocationDTO;
    use rustvello_proto::status::InvocationStatus;

    fn make_runner() -> (
        RayonRunner,
        Arc<dyn InvocationControlBackend>,
        Arc<dyn StateBackend>,
        Arc<dyn Broker>,
    ) {
        let broker: Arc<dyn Broker> = Arc::new(rustvello_mem::broker::MemBroker::new());
        let orchestrator: Arc<dyn InvocationControlBackend> =
            Arc::new(rustvello_mem::orchestrator::MemOrchestrator::new());
        let state_backend: Arc<dyn StateBackend> =
            Arc::new(rustvello_mem::state_backend::MemStateBackend::new());
        let runner = runner_over(
            Arc::clone(&broker),
            Arc::clone(&orchestrator),
            Arc::clone(&state_backend),
        );
        (runner, orchestrator, state_backend, broker)
    }

    fn runner_over(
        broker: Arc<dyn Broker>,
        orchestrator: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
    ) -> RayonRunner {
        let mut registry = TaskRegistry::new();
        registry
            .register(TaskDefinition::new(
                TaskId::new("test", "double"),
                TaskConfig::default(),
                Arc::new(|args_json: String| {
                    let args: std::collections::BTreeMap<String, String> =
                        serde_json::from_str(&args_json).map_err(|e| {
                            RustvelloError::Serialization {
                                message: e.to_string(),
                            }
                        })?;
                    let x: i64 = args.get("x").and_then(|v| v.parse().ok()).unwrap_or(0);
                    serde_json::to_string(&(x * 2)).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })
                }),
            ))
            .unwrap();

        RayonRunner::new(
            "test-app".to_string(),
            AppConfig::default(),
            broker,
            orchestrator,
            state_backend,
            Arc::new(registry),
        )
        .expect("test: failed to build RayonRunner")
    }

    /// A queued run of `double`.
    async fn submit(
        orchestrator: &dyn InvocationControlBackend,
        state_backend: &dyn StateBackend,
        broker: &dyn Broker,
        x: &str,
    ) -> InvocationId {
        let task_id = TaskId::new("test", "double");
        let mut args = SerializedArguments::new();
        args.insert("x", x);
        let call = rustvello_proto::call::CallDTO::new(task_id.clone(), args);
        let id = orchestrator.register_invocation(&call).await.unwrap();
        let run = InvocationDTO::new(id.clone(), task_id.clone(), call.call_id.clone());
        state_backend.upsert_invocation(&run, &call).await.unwrap();
        let routed = broker.route_invocation_for_task(&id, &task_id).await;
        routed.unwrap();
        id
    }

    #[tokio::test]
    async fn test_run_one_no_work() {
        let (runner, _, _, _) = make_runner();
        let did_work = runner.run_one().await.unwrap();
        assert!(!did_work);
    }

    #[tokio::test]
    async fn test_full_invocation_cycle() {
        let (runner, orchestrator, state_backend, broker) = make_runner();
        let inv_id = submit(&*orchestrator, &*state_backend, &*broker, "21").await;

        let did_work = runner.run_one().await.unwrap();
        assert!(did_work);

        let status = orchestrator.get_invocation_status(&inv_id).await.unwrap();
        assert_eq!(status.status, InvocationStatus::Success);

        let result = state_backend.get_result(&inv_id).await.unwrap();
        assert_eq!(
            result,
            Some(rustvello_proto::payload::Payload::inline("42"))
        );
    }

    /// The store is away for a moment. The runner goes on when it is back.
    #[tokio::test]
    async fn a_claim_that_fails_does_not_end_the_runner() {
        let stores = crate::orchestration::test_store::stores(false);
        let (control, state, broker) = (&stores.control, &stores.state, &stores.broker);
        let id = submit(&**control, &**state, &**broker, "4").await;
        broker.is_away.store(true, Ordering::SeqCst);
        let runner = runner_over(
            Arc::clone(broker) as _,
            Arc::clone(control) as _,
            Arc::clone(state) as _,
        );
        let success = async {
            let pause = std::time::Duration::from_millis(5);
            while !stores.calls.take().contains_key("next_delivery") {
                tokio::time::sleep(pause).await;
            }
            broker.is_away.store(false, Ordering::SeqCst);
            while control.mem.get_invocation_status(&id).await.unwrap().status
                != InvocationStatus::Success
            {
                tokio::time::sleep(pause).await;
            }
        };
        tokio::select! {
            ended = runner.run() => panic!("the runner ended: {ended:?}"),
            () = success => {}
        }
    }

    #[test]
    fn test_runner_cls() {
        let (runner, _, _, _) = make_runner();
        assert_eq!(runner.runner_cls(), "RayonRunner");
    }

    #[test]
    fn test_max_parallel_slots() {
        let (runner, _, _, _) = make_runner();
        let runner = runner.with_num_threads(8).expect("test: thread pool");
        assert_eq!(runner.max_parallel_slots(), 8);
    }
}
