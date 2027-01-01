//! Shared execution logic for all runner types.
//!
//! Every runner follows the same lifecycle for executing an invocation:
//! claim → running → load data → middleware before → **execute** → middleware after → result handling.
//! The only variation is the actual task execution mechanism (async, spawn_blocking, rayon pool).
//! This module extracts that shared flow into [`execute_invocation_common`]. While the
//! body waits for other runs, it has a slot beside it (see [`super::lending`]).

use std::sync::Arc;
use std::time::{Duration, Instant};

use rustvello_core::broker::DeliveredRun;
use rustvello_core::context::{
    AttemptSignal, InvocationContext, RunnerContext, ATTEMPT_SIGNAL, RUNNER_CTX,
};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::middleware::TaskMiddleware;
use rustvello_core::observability::{
    EventEmitter, LastResult, RateLimitEvent, TaskAttemptContext, TaskLifecycleEvent,
    WorkerTelemetryContext, WorkflowLifecycleEvent,
};
use rustvello_core::rate::RatedClaim;
use rustvello_core::state_backend::StateBackend;
use rustvello_core::steps::Suspended;
use rustvello_core::waiting::WaitHandle;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::{AppConfig, TaskConfig};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::InvocationStatus;
use tokio::sync::watch;
use tracing::Instrument;

use crate::orchestration::workflow_events::is_workflow_root;
use crate::orchestration::{Candidate, Claim, Orchestrator as InvocationOrchestrator};
use crate::runner::attempt::{supervise, AttemptLimits, Interruption};
use crate::runner::control_plane::{lock_workers, WorkerStates};
use crate::runner::executor::TaskExecutor;
use crate::runner::lending::{Lender, LentSlot, WaitingBody};
use crate::runner::retry_policy;
use crate::runner::stopping::{Phase, Stopping};
use crate::task_catalog::TaskCatalog;

/// Extract a human-readable message from a panic payload.
///
/// Panics can carry `&str`, `String`, or an opaque `Box<dyn Any>`.
/// This function tries the first two and falls back to `"unknown panic"`.
pub(crate) fn unwrap_panic(panic: Box<dyn std::any::Any + Send>) -> RustvelloError {
    let msg = match panic.downcast_ref::<&str>() {
        Some(s) => (*s).to_string(),
        None => match panic.downcast_ref::<String>() {
            Some(s) => s.clone(),
            None => "unknown panic".to_string(),
        },
    };
    RustvelloError::Internal {
        message: format!("task panicked: {msg}"),
    }
}

/// Shared dependencies for task execution, built by each runner. A lent slot works
/// with those of the body it is lent to.
pub(crate) struct ExecutionDeps {
    pub lifecycle: InvocationOrchestrator,
    pub state_backend: Arc<dyn StateBackend>,
    pub emitter: Arc<dyn EventEmitter>,
    pub middlewares: Vec<Arc<dyn TaskMiddleware>>,
    pub task_catalog: Arc<TaskCatalog>,
    pub app_config: AppConfig,
    pub worker_states: Option<WorkerStates>,
    /// Lends slots to bodies that wait. `None`: they keep only the one they have.
    pub lender: Option<Arc<Lender>>,
    pub stopping: Stopping,
}

/// Ends the waits of an attempt whose future is dropped half-way, so that a body on
/// a thread, which nobody can stop, does not go on polling for its result.
struct StopWaitsOnDrop(Option<WaitHandle>);

impl StopWaitsOnDrop {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for StopWaitsOnDrop {
    fn drop(&mut self) {
        if let Some(waits) = &self.0 {
            waits.stop();
        }
    }
}

/// Execute an invocation as the worker of `worker_ctx`, using the shared lifecycle.
///
/// The executor runs task code while this function owns the distributed
/// invocation lifecycle around it. `outer` is the body that waits, when this worker
/// is the slot lent to it.
///
/// If the body waited, this returns once its lent slot has finished too. The outcome
/// of the invocation is saved before that.
pub(crate) async fn execute_invocation_common(
    deps: &Arc<ExecutionDeps>,
    candidate: &Candidate,
    runner_label: &str,
    worker_ctx: &RunnerContext,
    executor: &dyn TaskExecutor,
    outer: Option<&Arc<WaitingBody>>,
) -> RustvelloResult<()> {
    let span = crate::logging::invocation_span(&candidate.invocation_id);
    async {
        let mut slot = None;
        let phase = watch::channel(Phase::Begins).0;
        // The orchestrator describes the observing worker in workflow events
        // from the current runner context: make it this worker's.
        let outcome = RUNNER_CTX
            .scope(
                worker_ctx.clone(),
                deps.stopping.limit(
                    &phase,
                    execute_invocation_scoped(
                        deps,
                        candidate,
                        runner_label,
                        worker_ctx,
                        executor,
                        outer,
                        &mut slot,
                        &phase,
                    ),
                ),
            )
            .await;
        if let Some(slot) = slot {
            if outcome.is_err() {
                // The caller retires this worker, but only after the slot is done.
                // Its heartbeats must end now: they would keep an invocation that is
                // still RUNNING from recovery, and the slot may run one that waits
                // for just that.
                if let Some(workers) = &deps.worker_states {
                    lock_workers(workers).remove(&worker_ctx.runner_id);
                }
            }
            slot.finish().await;
        }
        outcome
    }
    .instrument(span)
    .await
}

#[allow(clippy::too_many_arguments)] // called once
async fn execute_invocation_scoped(
    deps: &Arc<ExecutionDeps>,
    candidate: &Candidate,
    runner_label: &str,
    worker_ctx: &RunnerContext,
    executor: &dyn TaskExecutor,
    outer: Option<&Arc<WaitingBody>>,
    slot: &mut Option<LentSlot>,
    phase: &watch::Sender<Phase>,
) -> RustvelloResult<()> {
    let worker_runner_id = &worker_ctx.runner_id;
    // --- 1. Claim ownership ---
    let invocation_id = &candidate.invocation_id;
    let begun = match deps.lifecycle.claim(candidate, worker_runner_id).await {
        Ok(Claim::Begun(attempt)) => Some(attempt),
        Ok(Claim::Taken(claim)) => {
            report_rate_limit(deps, candidate, worker_ctx, &claim);
            if matches!(claim, RatedClaim::Waiting { .. }) {
                tracing::debug!("over its rate limit; it waits for its turn");
                // Nothing to release: it keeps its concurrency place.
                return Ok(());
            }
            None
        }
        Err(RustvelloError::InvalidStatusTransition {
            from_status,
            to_status,
            ..
        }) => {
            tracing::debug!(
                "Already claimed (race): from_status:{} to_status:{} skipped",
                from_status,
                to_status
            );
            // The place belongs to the worker that has the run now, if any.
            if !matches!(
                from_status,
                InvocationStatus::Pending | InvocationStatus::Running
            ) {
                deps.lifecycle
                    .release_nontransactional_concurrency_slot(invocation_id)
                    .await?;
            }
            return Ok(());
        }
        Err(RustvelloError::OwnershipViolation { .. }) => {
            tracing::warn!("Already owned by another runner");
            return Ok(());
        }
        Err(e) => {
            let _ = deps
                .lifecycle
                .release_nontransactional_concurrency_slot(invocation_id)
                .await;
            return Err(e);
        }
    };

    // --- 2. Transition to Running ---
    let delivered = candidate.run.as_deref();
    if begun.is_none() {
        let running = InvocationStatus::Running;
        match delivered {
            Some(run) => {
                let arguments = run.call.serialized_arguments.0.clone();
                deps.lifecycle
                    .set_invocation_status_with_context(
                        invocation_id,
                        running,
                        worker_runner_id,
                        &run.invocation.task_id,
                        arguments,
                    )
                    .await?;
            }
            None => {
                deps.lifecycle
                    .set_invocation_status(invocation_id, running, worker_runner_id)
                    .await?;
            }
        }
    }

    // --- 3. Load invocation data ---
    let loaded;
    let run = match delivered {
        Some(run) => run,
        None => {
            loaded = load_run(deps, invocation_id).await?;
            &loaded
        }
    };
    let (inv_dto, call_dto) = (&run.invocation, &run.call);

    tracing::Span::current().record("task_id", tracing::field::display(&inv_dto.task_id));

    // A task this worker does not know fails permanently with a stored error
    // instead of staying RUNNING until stale recovery: a worker image missing
    // the module, or a name submitted by `send_task` that nothing implements.
    let Some(task) = deps.task_catalog.get(&inv_dto.task_id) else {
        let message = format!(
            "task {} is not registered in this runner: import the module that defines it in the \
             process that runs the worker (with worker processes, the runner process must \
             register it too), or route it to a runner that has it",
            inv_dto.task_id
        );
        tracing::error!("Invocation status:failed permanently: {message}");
        let written = deps
            .lifecycle
            .set_invocation_exception_with_context(
                invocation_id,
                "TaskNotRegistered",
                &message,
                worker_runner_id,
                &inv_dto.task_id,
                call_dto.serialized_arguments.0.clone(),
            )
            .await;
        let discarded = discarded_outcome(deps, invocation_id, worker_runner_id, written).await?;
        if !matches!(
            discarded,
            Some(Discarded::TakenOver {
                holder_running: true
            })
        ) {
            if let Err(e) = deps
                .lifecycle
                .release_nontransactional_concurrency_slot(invocation_id)
                .await
            {
                tracing::warn!("Failed to remove from CC index: {}", e);
            }
        }
        return Ok(());
    };
    let resolved_task_config =
        deps.task_catalog
            .resolve_config(&deps.app_config, &inv_dto.task_id, task.config());

    tracing::debug!(
        runner = runner_label,
        executor = %executor.kind(),
        task_id = %inv_dto.task_id,
        "dispatching task to local executor"
    );

    // --- 4. Build invocation context ---
    let num_retries = run.retries;
    let begun = match begun {
        Some(attempt) => Ok(attempt),
        None => {
            deps.lifecycle
                .begin_execution(
                    invocation_id,
                    worker_runner_id,
                    num_retries,
                    &inv_dto.trace_context,
                )
                .await
        }
    };
    let identity = match begun {
        Ok(identity) => identity,
        Err(error) => {
            // Cancelled or taken over before the body started: do not start it.
            if let Some(reason) =
                discarded_outcome(deps, invocation_id, worker_runner_id, Err(error)).await?
            {
                finish_discarded(
                    deps,
                    invocation_id,
                    worker_runner_id,
                    &inv_dto.task_id,
                    None,
                    Duration::ZERO,
                    reason,
                )
                .await;
            }
            return Ok(());
        }
    };
    let inv_ctx = InvocationContext {
        steps: Default::default(),
        invocation_id: invocation_id.clone(),
        task_id: inv_dto.task_id.clone(),
        workflow: inv_dto.workflow.clone(),
        is_workflow_defining: task.config().is_workflow_task,
        state_backend: Some(Arc::clone(&deps.state_backend)),
        payloads: Some(Arc::clone(deps.lifecycle.payloads())),
        parent_invocation_id: inv_dto.parent_invocation_id.clone(),
        num_retries,
        trace_context: identity.execution_trace_context.clone(),
    };
    let run_ctx = worker_ctx.clone();
    let mut telemetry_context = TaskAttemptContext::new(
        Arc::clone(&worker_ctx.app_id),
        inv_dto.task_id.clone(),
        invocation_id.clone(),
        identity.attempt,
        resolved_task_config.queue.clone(),
        inv_dto.parent_invocation_id.clone(),
        inv_dto.workflow.clone(),
        WorkerTelemetryContext::from(worker_ctx),
        inv_dto.trace_context.clone(),
    );
    telemetry_context.execution_trace_context = identity.execution_trace_context;
    telemetry_context.previous_attempt_trace_context = identity.previous_attempt_trace_context;

    // --- 5. Pre-execution bookkeeping ---
    deps.emitter
        .on_task_lifecycle(&TaskLifecycleEvent::started(telemetry_context.clone()));
    // A workflow run starts with the first attempt of its root; a retry or a
    // recovered attempt (attempt > 0) continues the same run.
    if let Some(workflow) = inv_dto
        .workflow
        .as_ref()
        .filter(|workflow| is_workflow_root(workflow, invocation_id))
        .filter(|_| telemetry_context.attempt == 0)
    {
        deps.emitter
            .on_workflow_lifecycle(&WorkflowLifecycleEvent::started(
                telemetry_context.worker.clone(),
                workflow.clone(),
            ));
    }

    if let Some(ref ws) = deps.worker_states {
        if let Ok(mut ws) = ws.lock() {
            if let Some(state) = ws.get_mut(worker_runner_id) {
                state.current_invocation = Some(invocation_id.clone());
                state.current_task = Some(inv_dto.task_id.clone());
                state.started_at = Some(Instant::now());
            }
        }
    }

    // Open stored arguments right before the run. A value that is gone or
    // corrupt, or a runner without a payload store, fails the invocation;
    // any other error (the store is unreachable) leaves it to recovery.
    let arguments = match deps
        .lifecycle
        .payloads()
        .open_arguments(&call_dto.serialized_arguments)
        .await
    {
        Ok(opened) => SerializedArguments::from_inline(opened),
        Err(error) if is_permanent_payload_error(&error) => {
            let message =
                format!("arguments of invocation {invocation_id} cannot be read: {error}");
            tracing::error!("Invocation status:failed permanently: {message}");
            let written = deps
                .lifecycle
                .set_invocation_exception_with_context(
                    invocation_id,
                    "PayloadUnavailable",
                    &message,
                    worker_runner_id,
                    &inv_dto.task_id,
                    call_dto.serialized_arguments.0.clone(),
                )
                .await;
            let discarded =
                discarded_outcome(deps, invocation_id, worker_runner_id, written).await?;
            if !matches!(
                discarded,
                Some(Discarded::TakenOver {
                    holder_running: true
                })
            ) {
                if let Err(e) = deps
                    .lifecycle
                    .release_nontransactional_concurrency_slot(invocation_id)
                    .await
                {
                    tracing::warn!("Failed to remove from CC index: {}", e);
                }
            }
            return Ok(());
        }
        Err(error) => return Err(error),
    };

    let steps = inv_ctx.steps.clone();
    let exec_start = Instant::now();

    for mw in &deps.middlewares {
        mw.before(invocation_id, &inv_dto.task_id).await?;
    }

    // --- 6. Execute the task (runner-specific) under deadline and cancellation ---
    let limits = AttemptLimits::new(
        resolved_task_config.timeout(),
        resolved_task_config.timeout_grace(),
        deps.app_config.cancellation_check_interval_seconds,
    );
    let attempt_signal = AttemptSignal::with_deadline(limits.deadline_from_now());
    let waits = attempt_signal.waits().clone();
    let stop_waits = StopWaitsOnDrop(Some(waits.clone()));
    phase.send_replace(Phase::Runs);
    let attempt = supervise(
        ATTEMPT_SIGNAL.scope(
            attempt_signal.clone(),
            executor.execute(Arc::clone(&task), arguments, inv_ctx, run_ctx),
        ),
        &limits,
        &attempt_signal,
        &deps.lifecycle,
        invocation_id,
    );
    let (exec_result, interruption) = match &deps.lender {
        None => attempt.await,
        Some(lender) => {
            tokio::pin!(attempt);
            tokio::select! {
                biased;
                ended = &mut attempt => ended,
                () = waits.waiting() => {
                    let body =
                        WaitingBody::new(invocation_id.clone(), waits.clone(), outer.cloned());
                    *slot = Some(LentSlot::start(lender, deps, body));
                    attempt.await
                }
            }
        }
    };
    phase.send_replace(Phase::Saves);
    if let Some(slot) = slot {
        slot.body_ended();
    }
    if waits.has_waited() {
        // Before the outcome is saved: a retry that still counts as waiting would
        // not be offered to those who wait for it.
        deps.lifecycle.clear_waiting(invocation_id).await;
    }
    if interruption.is_none() {
        stop_waits.disarm();
    } else {
        drop(stop_waits);
        // Tell code the runner could not preempt (a Python coroutine on its
        // worker loop, a cooperative sync body) to stop. Hooks may take the GIL,
        // so they run off the async runtime.
        drop(tokio::task::spawn_blocking(move || {
            attempt_signal.abandon()
        }));
    }

    // --- 7. Post-execution middleware ---
    for mw in deps.middlewares.iter().rev() {
        if let Err(e) = mw
            .after(invocation_id, &inv_dto.task_id, &exec_result)
            .await
        {
            tracing::warn!("After-middleware failed: {}", e);
        }
    }

    // --- 8. Handle result ---
    if interruption == Some(Interruption::Cancelled) {
        finish_discarded(
            deps,
            invocation_id,
            worker_runner_id,
            &inv_dto.task_id,
            Some(telemetry_context),
            exec_start.elapsed(),
            Discarded::Cancelled,
        )
        .await;
        return Ok(());
    }
    // A sleep or a signal ended the attempt, whatever the body returned.
    if let Some(suspended) = steps.suspended() {
        return finish_suspended(
            deps,
            worker_runner_id,
            &resolved_task_config,
            telemetry_context,
            suspended,
            exec_start.elapsed(),
        )
        .await;
    }
    match exec_result {
        Ok(result) => {
            let written = deps
                .lifecycle
                .set_invocation_result_with_context(
                    invocation_id,
                    &result,
                    worker_runner_id,
                    &inv_dto.task_id,
                    call_dto.serialized_arguments.0.clone(),
                )
                .await;
            if let Some(reason) =
                discarded_outcome(deps, invocation_id, worker_runner_id, written).await?
            {
                finish_discarded(
                    deps,
                    invocation_id,
                    worker_runner_id,
                    &inv_dto.task_id,
                    Some(telemetry_context),
                    exec_start.elapsed(),
                    reason,
                )
                .await;
                return Ok(());
            }

            // Remove from CC index now that invocation is complete
            if let Err(e) = deps
                .lifecycle
                .release_nontransactional_concurrency_slot(invocation_id)
                .await
            {
                tracing::warn!("Failed to remove from CC index: {}", e);
            }

            tracing::info!("Invocation completed status:success");

            let exec_duration = exec_start.elapsed();
            deps.emitter
                .on_task_lifecycle(&TaskLifecycleEvent::succeeded(
                    telemetry_context,
                    exec_duration,
                ));

            if let Some(ref ws) = deps.worker_states {
                if let Ok(mut ws) = ws.lock() {
                    if let Some(state) = ws.get_mut(worker_runner_id) {
                        state.current_invocation = None;
                        state.current_task = None;
                        state.started_at = None;
                        state.last_result = Some(LastResult::Success {
                            task_id: inv_dto.task_id.clone(),
                            duration: exec_duration,
                        });
                        state.invocations_completed += 1;
                    }
                }
            }
        }
        Err(err) => {
            let retry_count = num_retries;
            let timed_out = matches!(interruption, Some(Interruption::TimedOut(_)));
            let decision = retry_policy::decide(
                &err,
                retry_count,
                &resolved_task_config,
                timed_out,
                rand::random::<f64>(),
            );
            let task_error = decision.error;
            let max_retries = decision.budget;

            let exec_duration = exec_start.elapsed();
            deps.emitter.on_task_lifecycle(&TaskLifecycleEvent::failed(
                telemetry_context.clone(),
                task_error.error_type.clone(),
                exec_duration,
            ));

            if let Some(planned) = decision.retry {
                let next_attempt = telemetry_context.attempt.checked_add(1).ok_or_else(|| {
                    RustvelloError::state_backend("execution attempt counter exhausted")
                })?;
                if planned.carry.is_some() {
                    // The body may have run long after another worker got the run,
                    // whose carry must stay.
                    let owned = deps
                        .lifecycle
                        .require_running(invocation_id, worker_runner_id, InvocationStatus::Retry)
                        .await;
                    if let Some(reason) =
                        discarded_outcome(deps, invocation_id, worker_runner_id, owned).await?
                    {
                        finish_discarded(
                            deps,
                            invocation_id,
                            worker_runner_id,
                            &inv_dto.task_id,
                            None,
                            exec_duration,
                            reason,
                        )
                        .await;
                        return Ok(());
                    }
                }
                deps.lifecycle
                    .release_nontransactional_concurrency_slot(invocation_id)
                    .await?;
                // Saved before the Retry status, so the next attempt (which
                // may start as soon as the retry is queued) always sees it.
                if let Some(carry) = &planned.carry {
                    // Seal and hold, then store: a large carry goes to the
                    // payload store like a result.
                    let payloads = deps.lifecycle.payloads();
                    let sealed = match carry {
                        Some(text) => Some(
                            payloads
                                .seal_for(
                                    invocation_id.as_str(),
                                    &format!("retry carry of task {}", inv_dto.task_id),
                                    text.clone(),
                                )
                                .await?,
                        ),
                        None => None,
                    };
                    deps.state_backend
                        .set_retry_carry(invocation_id, sealed.as_ref())
                        .await?;
                    rustvello_core::failpoints::boundary(
                        "retry.carry_saved",
                        invocation_id.as_str(),
                    )
                    .await?;
                }
                let delay = planned.delay;
                // A body that asks for a retry did not fail, unless it says with what.
                let error = match &err {
                    RustvelloError::Retry(request) => request.failure.clone(),
                    _ => Some(task_error),
                };
                let written = deps
                    .lifecycle
                    .set_invocation_retry_after_with_context(
                        invocation_id,
                        worker_runner_id,
                        &inv_dto.task_id,
                        call_dto.serialized_arguments.0.clone(),
                        &resolved_task_config.queue,
                        resolved_task_config.priority,
                        delay,
                        error,
                    )
                    .await;
                if let Some(reason) =
                    discarded_outcome(deps, invocation_id, worker_runner_id, written).await?
                {
                    finish_discarded(
                        deps,
                        invocation_id,
                        worker_runner_id,
                        &inv_dto.task_id,
                        None,
                        exec_duration,
                        reason,
                    )
                    .await;
                    return Ok(());
                }

                tracing::warn!(
                    delay_ms = delay.as_millis() as u64,
                    "Failed status:retry {}/{}",
                    retry_count + 1,
                    max_retries
                );
                deps.emitter
                    .on_task_lifecycle(&TaskLifecycleEvent::retry_scheduled(
                        telemetry_context,
                        next_attempt,
                    ));
            } else {
                let written = deps
                    .lifecycle
                    .set_invocation_exception_with_context(
                        invocation_id,
                        &task_error.error_type,
                        &task_error.message,
                        worker_runner_id,
                        &inv_dto.task_id,
                        call_dto.serialized_arguments.0.clone(),
                    )
                    .await;
                if let Some(reason) =
                    discarded_outcome(deps, invocation_id, worker_runner_id, written).await?
                {
                    finish_discarded(
                        deps,
                        invocation_id,
                        worker_runner_id,
                        &inv_dto.task_id,
                        None,
                        exec_duration,
                        reason,
                    )
                    .await;
                    return Ok(());
                }

                tracing::error!("Invocation status:failed permanently: {}", task_error);

                // Remove from CC index now that invocation is terminal
                if let Err(e) = deps
                    .lifecycle
                    .release_nontransactional_concurrency_slot(invocation_id)
                    .await
                {
                    tracing::warn!("Failed to remove from CC index: {}", e);
                }

                if let Some(ref ws) = deps.worker_states {
                    if let Ok(mut ws) = ws.lock() {
                        if let Some(state) = ws.get_mut(worker_runner_id) {
                            state.current_invocation = None;
                            state.current_task = None;
                            state.started_at = None;
                            state.last_result = Some(LastResult::Failed {
                                task_id: inv_dto.task_id.clone(),
                                error: task_error.to_string(),
                            });
                            state.invocations_completed += 1;
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

/// What a worker needs of a run that its queue did not hand out with it.
async fn load_run(
    deps: &ExecutionDeps,
    invocation_id: &InvocationId,
) -> RustvelloResult<DeliveredRun> {
    let invocation = deps.state_backend.get_invocation(invocation_id).await?;
    let call = deps.state_backend.get_call(&invocation.call_id).await?;
    // The counter, not the history: a workflow that slept has `Retry` entries
    // that used up no retry.
    let retries = deps.lifecycle.retries_made(invocation_id).await?;
    Ok(DeliveredRun {
        invocation,
        call,
        retries,
    })
}

/// Report a run that its rate limit held back, or that starts after it was.
fn report_rate_limit(
    deps: &ExecutionDeps,
    candidate: &Candidate,
    worker_ctx: &RunnerContext,
    claim: &RatedClaim,
) {
    let Some(rate) = &candidate.rate else {
        return;
    };
    let task_id = rate.key.task_id.clone();
    let worker = WorkerTelemetryContext::from(worker_ctx);
    let event = match claim {
        // Called runs start when they are due, so this is one that just joined.
        RatedClaim::Waiting { .. } => RateLimitEvent::delayed(worker, task_id),
        RatedClaim::Started {
            waited: Some(waited),
            ..
        } => RateLimitEvent::started(worker, task_id, *waited),
        _ => return,
    };
    deps.emitter.on_rate_limit(&event);
}

/// Put a waiting workflow back in its queue and free the worker.
async fn finish_suspended(
    deps: &ExecutionDeps,
    worker_runner_id: &RunnerId,
    config: &TaskConfig,
    context: TaskAttemptContext,
    suspended: Suspended,
    duration: Duration,
) -> RustvelloResult<()> {
    let (invocation_id, task_id) = (context.invocation_id.clone(), context.task_id.clone());
    deps.lifecycle
        .release_nontransactional_concurrency_slot(&invocation_id)
        .await?;
    let name = suspended.name.clone();
    let written = deps
        .lifecycle
        .suspend_invocation(
            &invocation_id,
            worker_runner_id,
            &task_id,
            config,
            suspended,
            context.attempt,
        )
        .await;
    if let Some(reason) = discarded_outcome(deps, &invocation_id, worker_runner_id, written).await?
    {
        finish_discarded(
            deps,
            &invocation_id,
            worker_runner_id,
            &task_id,
            Some(context),
            duration,
            reason,
        )
        .await;
        return Ok(());
    }
    tracing::info!(waiting = %name, "Workflow suspended");
    deps.emitter
        .on_task_lifecycle(&TaskLifecycleEvent::suspended(context, duration));
    if let Some(ref ws) = deps.worker_states {
        if let Ok(mut ws) = ws.lock() {
            if let Some(state) = ws.get_mut(worker_runner_id) {
                state.current_invocation = None;
                state.current_task = None;
                state.started_at = None;
            }
        }
    }
    Ok(())
}

/// Whether a failure to open arguments will never go away by retrying: the
/// value is missing or corrupt, or this runner has no payload store.
fn is_permanent_payload_error(error: &RustvelloError) -> bool {
    matches!(
        error,
        RustvelloError::Infrastructure {
            kind: rustvello_core::error::InfraErrorKind::DataCorruption,
            ..
        } | RustvelloError::Configuration { .. }
    )
}

/// `Ok(true)` when a lifecycle write failed only because a user cancelled the
/// invocation meanwhile: the attempt's outcome is discarded, not an error.
/// Why an attempt's outcome was not written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Discarded {
    /// A user cancelled the invocation while it ran.
    Cancelled,
    /// Recovery rerouted the invocation while this attempt ran (for example a
    /// runner that looked dead). `holder_running` is true when another worker
    /// already runs the rerouted copy and so holds its concurrency slot.
    TakenOver { holder_running: bool },
}

/// Whether a rejected outcome write means "discard this attempt" instead of
/// an error. A rejection by the status machine or ownership fencing is
/// expected after a cancellation or a recovery reroute; anything else is a
/// real error.
async fn discarded_outcome(
    deps: &ExecutionDeps,
    invocation_id: &InvocationId,
    worker_runner_id: &RunnerId,
    written: RustvelloResult<()>,
) -> RustvelloResult<Option<Discarded>> {
    match written {
        Ok(()) => Ok(None),
        Err(
            error @ (RustvelloError::InvalidStatusTransition { .. }
            | RustvelloError::OwnershipViolation { .. }
            | RustvelloError::StatusRaceCondition { .. }),
        ) => {
            if deps.lifecycle.is_cancelled(invocation_id).await {
                tracing::info!(%invocation_id, "invocation was cancelled; late attempt outcome discarded");
                return Ok(Some(Discarded::Cancelled));
            }
            let record = deps.lifecycle.current_status(invocation_id).await;
            let current = record.as_ref().map(|record| record.status);
            let holder_running = matches!(
                current,
                Some(InvocationStatus::Pending | InvocationStatus::Running)
            );
            // Still ours (an ambiguous write, not a take-over): keep the error so
            // the worker is retired and its heartbeat cannot pin the invocation.
            if holder_running
                && record.as_ref().and_then(|record| record.runner_id.as_ref())
                    == Some(worker_runner_id)
            {
                return Err(error);
            }
            tracing::warn!(
                %invocation_id,
                %error,
                current = ?current,
                "attempt outcome rejected: the invocation was taken over (recovered) while it ran; outcome discarded"
            );
            Ok(Some(Discarded::TakenOver { holder_running }))
        }
        Err(error) => Err(error),
    }
}

/// Bookkeeping for an attempt whose outcome was discarded: the invocation was
/// cancelled, or recovery took it over while it ran.
///
/// The concurrency slot is released unless another worker already runs the
/// rerouted copy (it holds the slot and releases it when it ends); a slot
/// kept by a taken-over attempt would block the task for good.
async fn finish_discarded(
    deps: &ExecutionDeps,
    invocation_id: &InvocationId,
    worker_runner_id: &RunnerId,
    task_id: &rustvello_proto::identifiers::TaskId,
    telemetry_context: Option<TaskAttemptContext>,
    duration: std::time::Duration,
    reason: Discarded,
) {
    let release = !matches!(
        reason,
        Discarded::TakenOver {
            holder_running: true
        }
    );
    if release {
        if let Err(e) = deps
            .lifecycle
            .release_nontransactional_concurrency_slot(invocation_id)
            .await
        {
            tracing::warn!("Failed to remove from CC index: {}", e);
        }
    }
    let label = match reason {
        Discarded::Cancelled => "InvocationCancelled",
        Discarded::TakenOver { .. } => "InvocationTakenOver",
    };
    if let Some(context) = telemetry_context {
        deps.emitter
            .on_task_lifecycle(&TaskLifecycleEvent::failed(context, label, duration));
    }
    if let Some(ref ws) = deps.worker_states {
        if let Ok(mut ws) = ws.lock() {
            if let Some(state) = ws.get_mut(worker_runner_id) {
                state.current_invocation = None;
                state.current_task = None;
                state.started_at = None;
                state.last_result = Some(LastResult::Failed {
                    task_id: task_id.clone(),
                    error: match reason {
                        Discarded::Cancelled => "invocation cancelled".to_owned(),
                        Discarded::TakenOver { .. } => {
                            "invocation taken over by recovery".to_owned()
                        }
                    },
                });
                state.invocations_completed += 1;
            }
        }
    }
}
