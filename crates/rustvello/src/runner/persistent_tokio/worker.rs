use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rustvello_core::context::RunnerContext;
use rustvello_core::error::RustvelloResult;
use rustvello_core::observability::{WorkerLifecycleEvent, WorkerTelemetryContext};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::identifiers::RunnerId;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::PersistentTokioRunner;
use crate::orchestration::{atomic_service_round, Look, Service};
use crate::runner::control_plane::RegisteredWorker;
use crate::runner::lending::{max_lent_slots, Lender};
use crate::runner::lookout::Turn;
use crate::runner::timers::{after_errors, shift};

/// How often the triggers are looked at, if the settings do not want it more often.
const TRIGGERS_EVERY: Duration = Duration::from_secs(5);
/// What a store suffers from cannot wait for long.
const CARE_EVERY: Duration = Duration::from_secs(15);

/// Work that waits for its next round when it is done.
async fn once(work: impl Future<Output = ()>) -> bool {
    work.await;
    false
}

impl PersistentTokioRunner {
    /// Listens to the signals from its first moment. A runner can wait long for its store
    /// before it begins, and a signal that nobody listens to is lost when it is the first
    /// process of a container, or when another runner of this process listens already.
    pub(super) async fn run_impl(&self) -> RustvelloResult<()> {
        tokio::select! {
            biased;
            never = self.stop_on_signal() => match never {},
            // Boxed: it is large, and each wrapper around it would hold it twice.
            ended = Box::pin(self.run_until_stopped()) => ended,
        }
    }

    async fn run_until_stopped(&self) -> RustvelloResult<()> {
        tracing::info!(
            "PersistentTokioRunner starting with {} workers (app_id={}, pid={})",
            self.num_workers,
            self.control_plane.app_id,
            std::process::id()
        );
        // Store main runner context for monitoring
        let runner_ctx = StoredRunnerContext::current_with_runtime(
            self.runner_id.to_string(),
            "PersistentTokioRunner",
            self.control_plane.runner_language,
            self.control_plane.executor_kind,
        );
        // Fail at once when a backend refuses this runner's reads or writes;
        // this also stores the runner context and the first heartbeat.
        let checked = self
            .control_plane
            .unless_stopped(
                self.control_plane
                    .startup_check(&self.runner_id, &runner_ctx),
            )
            .await;
        let Some(checked) = checked else {
            return Ok(()); // told to stop before anything began
        };
        checked?;
        // Worker processes start now, so a wrong import_path stops the runner here.
        let started = self.control_plane.unless_stopped(self.executor.start());
        let Some(started) = started.await else {
            self.control_plane
                .leave(std::slice::from_ref(&self.runner_id))
                .await;
            return Ok(());
        };
        started?;

        // Create the main runner context for hierarchy
        let main_ctx = RunnerContext::new_with_runtime(
            self.runner_id.clone(),
            Arc::clone(&self.control_plane.app_id),
            "PersistentTokioRunner",
            self.control_plane.runner_language,
            self.control_plane.executor_kind,
        );
        self.report_started(&main_ctx);

        let cancel = self.control_plane.cancellation_token();
        // Until this returns or is dropped, so also while the workers drain.
        let heartbeats = self
            .control_plane
            .keep_alive(&self.runner_id, &self.worker_states);
        let lender = Lender::new(
            &self.control_plane,
            &self.emitter,
            Arc::clone(&self.executor),
            &self.worker_states,
            &main_ctx,
            max_lent_slots(
                &self.control_plane.config,
                self.num_workers,
                self.subprocess.is_some(),
            ),
            &self.lent_slots,
        );

        // N workers, each with a unique id and a child RunnerContext.
        let workers: Vec<(RegisteredWorker, RunnerContext)> = (0..self.num_workers)
            .map(|_| {
                let id = RunnerId::new();
                let ctx = main_ctx.new_child_with_cls(id.clone(), "PersistentTokioWorker");
                (RegisteredWorker::new(&self.worker_states, id), ctx)
            })
            .collect();
        let ids: Vec<RunnerId> = workers
            .iter()
            .map(|(_, ctx)| ctx.runner_id.clone())
            .collect();
        self.first_heartbeat(&ids).await;

        let mut worker_handles = tokio::task::JoinSet::new();
        for (worker_idx, (registered, worker_ctx)) in workers.into_iter().enumerate() {
            if self.is_shutdown() {
                break;
            }
            self.report_started(&worker_ctx);
            let worker = self.clone();
            let w_cancel = cancel.clone();
            let w_lender = lender.clone();
            let worker_span = crate::logging::worker_span(&worker_ctx.runner_id);
            worker_span.record("worker_idx", worker_idx);
            worker_handles.spawn(
                async move {
                    worker
                        .worker_loop(worker_idx, registered, worker_ctx, &w_cancel, w_lender)
                        .await
                }
                .instrument(worker_span),
            );
        }

        // Boxed, as above.
        self.control_plane
            .unless_stopped(Box::pin(self.management_loop()))
            .await;
        self.control_plane.give_up_turns(&self.runner_id).await;

        let mut gone = vec![self.runner_id.clone()];
        while let Some(ended) = worker_handles.join_next().await {
            match ended {
                Ok(worker) => gone.push(worker),
                Err(e) => tracing::error!("Worker task panicked: {}", e),
            }
        }

        tracing::info!("PersistentTokioRunner shutting down");
        if let Some(lender) = &lender {
            gone.extend(lender.close());
        }
        self.report_stopped(&main_ctx);
        // No heartbeat may follow the goodbye.
        drop(heartbeats);
        self.control_plane.leave(&gone).await;
        Ok(())
    }

    fn report_started(&self, ctx: &RunnerContext) {
        self.emitter
            .on_worker_lifecycle(&WorkerLifecycleEvent::started(
                WorkerTelemetryContext::from(ctx),
            ));
    }

    fn report_stopped(&self, ctx: &RunnerContext) {
        self.emitter
            .on_worker_lifecycle(&WorkerLifecycleEvent::stopped(
                WorkerTelemetryContext::from(ctx),
            ));
    }

    /// Before the first claim of these workers, not with the next regular one: another
    /// runner would take a run whose worker has no heartbeat for abandoned. A failure is
    /// only logged, because the regular ones follow.
    async fn first_heartbeat(&self, workers: &[RunnerId]) {
        let control_plane = &self.control_plane;
        let sent = control_plane
            .unless_stopped(control_plane.heartbeat_of_workers(workers))
            .await;
        if let Some(Err(error)) = sent {
            tracing::warn!(workers = workers.len(), %error, "The first heartbeat of the workers failed");
        }
    }

    /// Store who this worker is, for the monitor. A failure is only logged.
    async fn store_context(&self, worker_ctx: &RunnerContext) {
        let context = StoredRunnerContext::from_runtime(worker_ctx);
        let state_backend = &self.control_plane.state_backend;
        let stored = self
            .control_plane
            .unless_stopped(state_backend.store_runner_context(&context))
            .await;
        if let Some(Err(error)) = stored {
            tracing::warn!(worker_id = %worker_ctx.runner_id, %error, "The context of a worker is not stored");
        }
    }

    /// Take runs and execute them until the runner stops. The worker gets heartbeats as
    /// long as `registered` lives. Returns the id it had at the end.
    async fn worker_loop(
        &self,
        worker_idx: usize,
        mut registered: RegisteredWorker,
        mut worker_ctx: RunnerContext,
        cancel: &CancellationToken,
        lender: Option<Arc<Lender>>,
    ) -> RunnerId {
        let control_plane = &self.control_plane;
        let mut failures = 0u32;
        // Set while the next look is one after a wait.
        let mut turn = None;
        tracing::debug!("Worker {} ({}) started", worker_idx, worker_ctx.runner_id);
        self.store_context(&worker_ctx).await;
        while !self.is_shutdown() {
            let look = control_plane
                .unless_stopped(control_plane.look_for_run())
                .await;
            let has_waited = turn.take().is_some();
            let left_a_run = match look.unwrap_or(Ok(Look::Nothing)) {
                Ok(Look::Nothing) => {
                    failures = 0;
                    turn = self.wait_idle(cancel).await;
                    if turn.is_none() {
                        break;
                    }
                    continue;
                }
                Ok(Look::OnlyRefused) => {
                    // There can be thousands of them: the others help.
                    self.lookout.found();
                    continue;
                }
                Ok(Look::Run(candidate)) => {
                    if has_waited {
                        self.lookout.found();
                    }
                    let executed = self
                        .execute_invocation(&candidate, &worker_ctx, lender.as_ref())
                        .await;
                    let Err(error) = executed else {
                        failures = 0;
                        continue;
                    };
                    tracing::warn!(worker_id = %worker_ctx.runner_id, %error, "Worker lost its run half-way; recovery takes the run up, and the worker goes on with a new id");
                    true
                }
                Err(error) => {
                    tracing::warn!(worker_id = %worker_ctx.runner_id, %error, "Worker could not ask for work; it tries again");
                    false
                }
            };
            if left_a_run {
                // The run may still be Running in the store under the old id. Further
                // heartbeats would keep it from recovery for ever.
                self.report_stopped(&worker_ctx);
                worker_ctx.runner_id = RunnerId::new();
                registered =
                    RegisteredWorker::new(&self.worker_states, worker_ctx.runner_id.clone());
                self.report_started(&worker_ctx);
            }
            failures = failures.saturating_add(1);
            tokio::select! {
                () = tokio::time::sleep(after_errors(failures)) => {}
                () = cancel.cancelled() => break,
            }
            if left_a_run {
                self.store_context(&worker_ctx).await;
                self.first_heartbeat(std::slice::from_ref(&worker_ctx.runner_id))
                    .await;
            }
        }
        tracing::debug!("Worker {} ({}) stopped", worker_idx, worker_ctx.runner_id);
        self.report_stopped(&worker_ctx);
        drop(registered);
        worker_ctx.runner_id
    }

    /// Wait after a look that found nothing: until the store wakes this slot, or, if it
    /// cannot, until one of the idle slots has to look. They do it in turns, one every
    /// `idle_sleep_ms`. `None` once the runner is cancelled.
    pub(super) async fn wait_idle(&self, cancel: &CancellationToken) -> Option<Turn<'_>> {
        let pause = Duration::from_millis(self.idle_sleep_ms.max(1));
        let rest = self.control_plane.wait_for_work(pause, cancel);
        if self.control_plane.broker.tells_of_work() {
            return rest.await.then(Turn::own);
        }
        self.lookout.wait(rest).await
    }

    /// Never returns: the drain after the request ends the runner.
    async fn stop_on_signal(&self) -> Infallible {
        let interrupt = async {
            if tokio::signal::ctrl_c().await.is_err() {
                std::future::pending::<()>().await;
            }
        };
        #[cfg(unix)]
        let terminate = {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sigterm =
                signal(SignalKind::terminate()).expect("failed to register SIGTERM handler");
            async move {
                sigterm.recv().await;
            }
        };
        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();
        tokio::select! {
            () = interrupt => tracing::info!("SIGINT received — shutting down gracefully"),
            () = terminate => tracing::info!("SIGTERM received — shutting down gracefully"),
        }
        self.control_plane.request_shutdown();
        std::future::pending().await
    }

    /// What one runner does for all of them. Each service has a pace and a turn of its
    /// own, so a recovery that takes long holds up no trigger. Ends when the runner is
    /// told to stop.
    async fn management_loop(&self) {
        let control_plane = &self.control_plane;
        let lifecycle = control_plane.lifecycle();
        let recovery = control_plane.recovery_interval();
        let round = atomic_service_round(&control_plane.config);
        tokio::join!(
            self.in_turns(Service::Recovery, recovery, || Some(once(self.recover()))),
            self.in_turns(Service::JoinsAndParked, recovery, || {
                Some(once(self.sweep_joins_and_parked()))
            }),
            self.in_turns(Service::Triggers, TRIGGERS_EVERY.min(round), || {
                let has_triggers = control_plane.trigger_manager.is_some();
                has_triggers.then(|| once(self.look_at_triggers()))
            }),
            self.in_turns(Service::Purge, round, || Some(self.purge())),
            self.in_turns(Service::Care, CARE_EVERY, || {
                let wants_care = lifecycle.store_wants_care();
                wants_care.then(|| once(lifecycle.care_for_store(&self.runner_id)))
            }),
            self.in_turns(Service::Gauges, super::gauges::GAUGES_INTERVAL, || {
                let is_wanted = self.emitter.wants_app_gauges();
                is_wanted.then(|| once(self.send_gauges()))
            }),
        );
    }

    /// Do `work` every `every` while this runner has the turn of `service`, until the
    /// runner is told to stop. `None`: there is nothing to do now, so the turn is not
    /// asked for. Each runner begins at another moment.
    ///
    /// Work that answers `true` has more to do and goes on without the pause, as long as
    /// the runner keeps the turn.
    pub(super) async fn in_turns<F: Future<Output = bool>>(
        &self,
        service: Service,
        every: Duration,
        work: impl Fn() -> Option<F>,
    ) {
        let control_plane = &self.control_plane;
        let lifecycle = control_plane.lifecycle();
        let every = every.max(control_plane.maintenance_pause());
        let mut pause = shift(&self.runner_id, every);
        loop {
            tokio::select! {
                biased;
                () = self.wait_for_shutdown() => return,
                () = tokio::time::sleep(pause) => {}
            }
            pause = every;
            let Some(due) = work() else {
                continue;
            };
            let tasks = &control_plane.task_catalog;
            let has_more = lifecycle
                .in_turn(service, tasks, &self.runner_id, every, Box::pin(due))
                .await;
            if has_more == Some(true) {
                pause = Duration::ZERO;
            }
        }
    }

    async fn recover(&self) {
        if let Err(e) = self.recover_stale_invocations().await {
            tracing::error!("Recovery cycle failed: {}", e);
        }
    }

    async fn look_at_triggers(&self) {
        if let Err(e) = self.evaluate_triggers().await {
            tracing::error!("Trigger evaluation cycle failed: {}", e);
        }
    }

    /// Old runs, stored values and workers. This round is the one that the monitor
    /// shows as the atomic service. Returns whether more is due than one round removes.
    async fn purge(&self) -> bool {
        let start = Utc::now();
        let control_plane = &self.control_plane;
        let mut has_more = false;
        match control_plane.run_auto_purge().await {
            Ok(pass) => {
                has_more = pass.has_more;
                if pass.removed > 0 {
                    let removed = pass.removed;
                    tracing::info!("auto-purge: removed {removed} finished invocation(s)");
                }
            }
            Err(e) => tracing::error!("Auto-purge cycle failed: {}", e),
        }
        let dead_after = Duration::from_secs(control_plane.config.runner_dead_after_seconds);
        match control_plane.lifecycle().forget_runners(dead_after).await {
            Ok(0) => {}
            Ok(n) => tracing::debug!("forgot {n} runner(s) that are gone"),
            Err(e) => tracing::warn!("Runners that are gone are not forgotten: {}", e),
        }
        if let Err(e) = control_plane
            .orchestrator
            .record_atomic_service_execution(&self.runner_id, start, Utc::now())
            .await
        {
            tracing::warn!("Failed to record atomic service execution: {}", e);
        }
        has_more
    }

    pub(super) async fn evaluate_triggers(&self) -> RustvelloResult<()> {
        self.control_plane
            .evaluate_triggers(&self.runner_id)
            .await?;
        Ok(())
    }
}
