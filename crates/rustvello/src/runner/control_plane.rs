use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rustvello_core::broker::{Broker, WorkWants};
use rustvello_core::observability::WorkerState;
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::page::{ActiveRunnerFilter, PageSize};
use rustvello_core::payload::PayloadManager;
use rustvello_core::state_backend::StateBackend;
use rustvello_core::task::TaskRegistry;
use rustvello_core::trigger::TriggerManager;
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{ExecutorKind, InvocationId, RunnerId, TaskLanguage};

use rustvello_core::error::RustvelloResult;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::executor::AbortOnDrop;
use super::failure_log::FailureLog;
use super::stopping::Stopping;
use super::timers::shift;
use crate::orchestration::{served_queues, Candidate, Look, Orchestrator, PurgePass};
use crate::task_catalog::TaskCatalog;

/// How long a worker rests whose store wakes it when there is work.
const WOKEN_WAIT: Duration = Duration::from_secs(10);

/// The workers of a runner that may own work, lent ones included. The runner sends
/// a heartbeat for every one of them.
pub(crate) type WorkerStates = Arc<Mutex<HashMap<RunnerId, WorkerState>>>;

pub(crate) fn lock_workers(
    workers: &WorkerStates,
) -> MutexGuard<'_, HashMap<RunnerId, WorkerState>> {
    workers.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A worker that gets heartbeats until this is dropped, also by a panic: a
/// heartbeat without a worker would keep the run it left behind from recovery.
pub(crate) struct RegisteredWorker {
    workers: WorkerStates,
    id: RunnerId,
}

impl RegisteredWorker {
    pub(crate) fn new(workers: &WorkerStates, id: RunnerId) -> Self {
        lock_workers(workers).insert(id.clone(), WorkerState::new(id.clone()));
        Self {
            workers: Arc::clone(workers),
            id,
        }
    }
}

impl Drop for RegisteredWorker {
    fn drop(&mut self) {
        lock_workers(&self.workers).remove(&self.id);
    }
}

/// Shared runner process dependencies and immutable language identity.
///
/// Executors own local task-code execution. This control plane owns the ports
/// and policy required for dispatch, heartbeat, recovery, and shutdown loops.
#[derive(Clone)]
pub(crate) struct RunnerControlPlane {
    pub(crate) runner_language: TaskLanguage,
    pub(crate) executor_kind: ExecutorKind,
    pub(crate) app_id: Arc<str>,
    pub(crate) config: AppConfig,
    pub(crate) broker: Arc<dyn Broker>,
    pub(crate) orchestrator: Arc<dyn InvocationControlBackend>,
    pub(crate) state_backend: Arc<dyn StateBackend>,
    pub(crate) task_catalog: Arc<TaskCatalog>,
    pub(crate) trigger_manager: Option<Arc<TriggerManager>>,
    /// One for the whole runner: its copies share what they remember between
    /// claims.
    lifecycle: Orchestrator,
    /// When it was told to stop.
    shutdown_tx: Arc<watch::Sender<Option<Instant>>>,
    /// See [`super::PersistentTokioRunner::with_test_beat`].
    test_beat: Option<Duration>,
}

impl RunnerControlPlane {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        language: TaskLanguage,
        app_id: String,
        config: AppConfig,
        broker: Arc<dyn Broker>,
        orchestrator: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        task_registry: Arc<TaskRegistry>,
        trigger_manager: Option<TriggerManager>,
    ) -> Self {
        Self::with_catalog(
            language,
            app_id,
            config,
            broker,
            orchestrator,
            state_backend,
            Arc::new(TaskCatalog::from_registry((*task_registry).clone())),
            trigger_manager,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_catalog(
        language: TaskLanguage,
        app_id: String,
        config: AppConfig,
        broker: Arc<dyn Broker>,
        orchestrator: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        task_catalog: Arc<TaskCatalog>,
        trigger_manager: Option<TriggerManager>,
    ) -> Self {
        let (shutdown_tx, _) = watch::channel(None);
        let lifecycle = Orchestrator::for_runner(
            Arc::clone(&orchestrator),
            Arc::clone(&state_backend),
            Arc::clone(&broker),
            trigger_manager.clone(),
            None,
            config.auto_final_invocation_purge_hours,
        );
        Self {
            runner_language: language,
            executor_kind: default_executor_for(language),
            app_id: Arc::from(app_id),
            config,
            broker,
            orchestrator,
            state_backend,
            task_catalog,
            trigger_manager: trigger_manager.map(Arc::new),
            lifecycle,
            shutdown_tx: Arc::new(shutdown_tx),
            test_beat: None,
        }
    }

    pub(crate) fn set_test_beat(&mut self, beat: Duration) {
        self.test_beat = Some(beat);
    }

    pub(crate) fn heartbeat_interval(&self) -> Duration {
        self.test_beat.unwrap_or_else(|| {
            // Never faster than once a second, also with 0.
            Duration::from_secs(self.config.heartbeat_interval_seconds.max(1))
        })
    }

    pub(crate) fn recovery_interval(&self) -> Duration {
        self.test_beat
            .unwrap_or_else(|| Duration::from_secs(self.config.recovery_check_interval_seconds))
    }

    /// No part of the maintenance comes more often than this.
    pub(crate) fn maintenance_pause(&self) -> Duration {
        self.test_beat.unwrap_or(Duration::from_secs(1))
    }

    /// Use the payload layer of the backends. Without it the runner handles only
    /// values under the inline threshold.
    pub(crate) fn set_payloads(&mut self, payloads: Arc<PayloadManager>) {
        self.lifecycle = Orchestrator::for_runner(
            Arc::clone(&self.orchestrator),
            Arc::clone(&self.state_backend),
            Arc::clone(&self.broker),
            self.trigger_manager.as_deref().cloned(),
            Some(payloads),
            self.config.auto_final_invocation_purge_hours,
        );
    }

    #[cfg(feature = "rayon")]
    pub(crate) fn with_executor_kind(mut self, executor_kind: ExecutorKind) -> Self {
        self.executor_kind = executor_kind;
        self
    }

    pub(crate) fn request_shutdown(&self) {
        // The first word counts: the time to stop begins there.
        self.shutdown_tx
            .send_modify(|told| *told = told.or_else(|| Some(Instant::now())));
    }

    pub(crate) fn is_shutdown(&self) -> bool {
        self.shutdown_tx.borrow().is_some()
    }

    pub(crate) async fn wait_for_shutdown(&self) {
        let mut receiver = self.shutdown_tx.subscribe();
        let _ = receiver.wait_for(Option::is_some).await;
    }

    pub(crate) fn stopping(&self) -> Stopping {
        Stopping::new(self.shutdown_tx.subscribe())
    }

    /// See [`Stopping::unless_stopped`].
    pub(crate) async fn unless_stopped<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        self.stopping().unless_stopped(work).await
    }

    pub(crate) fn cancellation_token(&self) -> CancellationToken {
        let token = CancellationToken::new();
        let cancelled = token.clone();
        let mut receiver = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            let _ = receiver.wait_for(Option::is_some).await;
            cancelled.cancel();
        });
        token
    }

    pub(crate) async fn claim_next(&self) -> RustvelloResult<Option<Candidate>> {
        super::dispatcher::claim_next(self).await
    }

    pub(crate) async fn look_for_run(&self) -> RustvelloResult<Look> {
        super::dispatcher::look_for_run(self).await
    }

    /// Rest after a look that found nothing: until the store tells of work, or for
    /// `pause` when it cannot tell. `false` once `cancel` is cancelled.
    pub(crate) async fn wait_for_work(&self, pause: Duration, cancel: &CancellationToken) -> bool {
        let at_most = if self.broker.tells_of_work() {
            WOKEN_WAIT
        } else {
            pause
        };
        let wants = WorkWants {
            language: self.runner_language,
            queues: served_queues(&self.config),
        };
        tokio::time::timeout(at_most, self.broker.wait_for_work(&wants, cancel))
            .await
            .unwrap_or_else(|_| !cancel.is_cancelled())
    }

    /// Check at start-up that every backend accepts this runner's reads and
    /// writes, then store the runner context and the first heartbeat.
    ///
    /// A backend that refuses the runner's credentials (for example MongoDB
    /// "not authorized on <db>") makes the runner exit with the backend name,
    /// the refused action and the backend's own error, instead of starting
    /// and silently failing every heartbeat. It also refuses to start when
    /// the backends cannot store a retry delay durably, when living workers would
    /// count as dead ([`AppConfig::check_heartbeat`]), or a rate limit is
    /// misspelt or cannot be applied: the task would run without it.
    pub(crate) async fn startup_check(
        &self,
        runner_id: &RunnerId,
        runner_ctx: &rustvello_core::state_backend::StoredRunnerContext,
    ) -> RustvelloResult<()> {
        // Before anything is written.
        if self.test_beat.is_none() {
            self.config.check_heartbeat().map_err(|error| {
                rustvello_core::error::RustvelloError::Configuration {
                    message: error.to_string(),
                }
            })?;
        }
        if let Some((task_id, _)) = self.task_catalog.rate_limits(&self.config)?.first() {
            self.lifecycle.require_rate_limits(task_id)?;
        }
        let refused = |component: &str, name: &str, action: &str, error: &dyn std::fmt::Display| {
            rustvello_core::error::RustvelloError::Configuration {
                message: format!(
                    "{component} ({name}) refused {action} for app '{}': {error}. The runner needs \
                     read and write access to this app's storage; see the \
                     storage-and-permissions documentation page",
                    self.app_id
                ),
            }
        };
        let state_backend = self.state_backend.backend_name();
        self.state_backend
            .store_runner_context(runner_ctx)
            .await
            .map_err(|e| {
                refused(
                    "state backend",
                    state_backend,
                    "the runner context write",
                    &e,
                )
            })?;
        let stored = self
            .state_backend
            .get_runner_context(runner_id.as_ref())
            .await
            .map_err(|e| {
                refused(
                    "state backend",
                    state_backend,
                    "the runner context read",
                    &e,
                )
            })?;
        if stored.is_none() {
            tracing::warn!(
                "state backend ({state_backend}) did not return the runner context just written for runner {runner_id}"
            );
        }
        let orchestrator = self.orchestrator.backend_name();
        self.orchestrator
            .register_heartbeat(runner_id, true)
            .await
            .map_err(|e| refused("orchestrator", orchestrator, "the heartbeat write", &e))?;
        let alive = ActiveRunnerFilter {
            seen_within: Duration::from_secs(self.config.runner_dead_after_seconds),
            can_run_atomic_service: None,
        };
        self.orchestrator
            .list_active_runners(&alive, None, PageSize::new(1))
            .await
            .map_err(|e| refused("orchestrator", orchestrator, "the active runners read", &e))?;
        let broker = self.broker.backend_name();
        self.broker
            .count_invocations_in_queues(served_queues(&self.config), None)
            .await
            .map_err(|e| refused("broker", broker, "the queue depth read", &e))?;
        // Retry backoff is stored in the backend, never slept through in a
        // worker. Refuse to start rather than fail the first delayed retry.
        if !self.lifecycle().supports_durable_retry_delay()? {
            return Err(rustvello_core::error::RustvelloError::Configuration {
                message: format!(
                    "broker ({broker}) has no durable delayed delivery, so retry backoff \
                     delays cannot be stored for app '{}'. Every built-in broker provides it; \
                     a custom broker must implement Broker::supports_delayed_delivery and \
                     Broker::route_invocation_after",
                    self.app_id
                ),
            });
        }
        tracing::info!(
            "backend check passed: broker={broker}, orchestrator={orchestrator}, state_backend={state_backend}"
        );
        Ok(())
    }

    pub(crate) async fn heartbeat(
        &self,
        runner_id: &RunnerId,
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        self.orchestrator
            .register_heartbeat(runner_id, can_run_atomic_service)
            .await
    }

    /// Send the heartbeats of the runner and of all its `workers` until the guard is
    /// dropped: one call for the runner and one for all the workers, however many they
    /// are. They have their own task: if full workers, a slow recovery or a long
    /// drain after a shutdown held them up, another runner would take the running
    /// work for lost.
    pub(crate) fn keep_alive(&self, runner_id: &RunnerId, workers: &WorkerStates) -> AbortOnDrop {
        let every = self.heartbeat_interval();
        let control_plane = self.clone();
        let runner_id = runner_id.clone();
        let workers = Arc::clone(workers);
        let heartbeats = tokio::spawn(async move {
            let failures = FailureLog::new("runner heartbeat");
            let mut pause = shift(&runner_id, every);
            loop {
                tokio::time::sleep(pause).await;
                pause = every;
                // A runner that drains does no maintenance any more.
                let maintains = !control_plane.is_shutdown();
                failures.record(&control_plane.heartbeat(&runner_id, maintains).await);
                let ids: Vec<RunnerId> = lock_workers(&workers).keys().cloned().collect();
                failures.record(&control_plane.heartbeat_of_workers(&ids).await);
            }
        });
        AbortOnDrop(heartbeats.abort_handle())
    }

    /// One heartbeat for all these workers of the runner, in one call.
    pub(crate) async fn heartbeat_of_workers(&self, ids: &[RunnerId]) -> RustvelloResult<()> {
        if ids.is_empty() {
            return Ok(());
        }
        self.orchestrator.register_heartbeats(ids, false).await
    }

    /// Say goodbye for these workers of a runner that is told to stop. Without it the
    /// others would count them as alive until their time is over.
    ///
    /// Returns whether the store answered in time.
    pub(crate) async fn leave(&self, ids: &[RunnerId]) -> bool {
        let left = self.unless_stopped(self.orchestrator.leave(ids)).await;
        if let Some(Err(error)) = &left {
            tracing::warn!(%error, "the store did not hear that this runner stops; it counts as alive for a while");
        }
        left.is_some()
    }

    /// Let another process have the turns of this runner while it drains. It is still
    /// alive, so its next heartbeat follows at once.
    pub(crate) async fn give_up_turns(&self, runner_id: &RunnerId) {
        if !self.leave(std::slice::from_ref(runner_id)).await {
            return;
        }
        let alive = self.unless_stopped(self.heartbeat(runner_id, false)).await;
        if let Some(Err(error)) = alive {
            tracing::debug!(%error, "heartbeat of a draining runner failed; it comes again");
        }
    }

    /// Recover stale invocations. A recovery that fails a workflow's root
    /// ends that run, reported to `emitter`. Then keep the lines of rate limits,
    /// also when the recovery failed.
    pub(crate) async fn recover_stale_invocations(
        &self,
        runner_id: &RunnerId,
        emitter: &Arc<dyn rustvello_core::observability::EventEmitter>,
    ) -> RustvelloResult<u32> {
        let lifecycle = self.lifecycle().with_workflow_emitter(Arc::clone(emitter));
        let recovered = lifecycle
            .recover_stale_invocations(&self.config, &self.task_catalog, runner_id)
            .await;
        lifecycle
            .maintain_rate_limits(&self.config, &self.task_catalog, self.runner_language)
            .await;
        recovered
    }

    /// Take up joins that nobody completed and parked runs that nobody woke. Errors
    /// are logged: the next round tries again.
    pub(crate) async fn sweep_joins_and_parked(
        &self,
        runner_id: &RunnerId,
        emitter: &Arc<dyn rustvello_core::observability::EventEmitter>,
    ) {
        self.lifecycle()
            .with_workflow_emitter(Arc::clone(emitter))
            .sweep_joins_and_parked(&self.config, &self.task_catalog, runner_id)
            .await;
    }

    /// Remove finished invocations past the retention; see
    /// `auto_final_invocation_purge_hours`.
    pub(crate) async fn run_auto_purge(&self) -> RustvelloResult<PurgePass> {
        self.lifecycle().run_auto_purge().await
    }

    pub(crate) async fn evaluate_triggers(
        &self,
        runner_id: &RunnerId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.lifecycle()
            .run_trigger_iteration(&self.config, &self.task_catalog, runner_id)
            .await
    }

    pub(crate) fn lifecycle(&self) -> Orchestrator {
        self.lifecycle.clone()
    }
}

const fn default_executor_for(language: TaskLanguage) -> ExecutorKind {
    match language {
        TaskLanguage::Rust => ExecutorKind::Tokio,
        TaskLanguage::Python => ExecutorKind::Python,
    }
}
