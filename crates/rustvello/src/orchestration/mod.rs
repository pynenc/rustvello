//! Concrete orchestration service for cross-backend invocation use cases.
//!
//! Mirrors pynenc's `BaseOrchestrator` coordination methods: each method
//! bundles multiple subsystem calls (status transition + history + trigger +
//! waiters + auto-purge) into a single Rust operation, eliminating FFI
//! round-trips when called from language bindings.
//!
//! The orchestrator owns operation ordering across invocation control, state,
//! broker, trigger, and payload ports. It does not execute user task code.

mod backends;
#[cfg(all(test, feature = "mem"))]
mod claim_tests;
mod control;
mod dispatch;
pub(crate) mod joins;
mod maintenance;
mod parking;
mod queueing;
#[cfg(test)]
mod queueing_tests;
mod rate;
mod retention;
mod retrieval;
mod routing;
mod submission;
mod suspension;
mod triggers;
pub(crate) mod workflow_events;

pub use control::CancelOutcome;
pub(crate) use dispatch::{queue_names_for_retrieval, Candidate};
pub use joins::{EARLIER_RUN_FAILED, JOIN_ERROR_KEY};
pub use routing::RouteCallResult;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rustvello_core::broker::Broker;
use rustvello_core::error::{RustvelloResult, TaskError};
use rustvello_core::history_note::HistoryNote;
use rustvello_core::observability::{EventEmitter, NoopEmitter};
use rustvello_core::orchestrator::{require_not_started, InvocationControlBackend};
use rustvello_core::payload::PayloadManager;
use rustvello_core::publication::{PublicationChange, PublicationRoute, RuntimePublication};
use rustvello_core::rate::RatedClaim;
use rustvello_core::state_backend::StateBackend;
use rustvello_core::trigger::{ReportNote, TriggerManager};
use rustvello_proto::call::CallDTO;
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};
use rustvello_proto::trigger::{ConditionContext, ExceptionContext, ResultContext, StatusContext};

use crate::task_catalog::TaskCatalog;

/// Concrete owner of cross-backend invocation use cases.
///
/// Created by [`crate::app::RustvelloApp`] or directly via [`Self::new`]
/// for the `from_backends()` FFI path.  All methods are `&self` — the
/// service is logically immutable once built.
#[derive(Clone)]
pub struct Orchestrator {
    backends: backends::RuntimeBackends,
    stored_runner_cache: Arc<tokio::sync::Mutex<std::collections::HashSet<String>>>,
    waited_look: Arc<dispatch::WaitedLook>,
    rate_upkeep: Arc<rate::Upkeep>,
    auto_purge_delay_secs: u64,
    event_emitter: Arc<dyn EventEmitter>,
    /// Whether `event_emitter` was set, so that an event is worth a read.
    is_observed: bool,
    /// Receives workflow run events only. The app sets it with `event_emitter`;
    /// a runner sets it alone, so its orchestrator sends no task events.
    workflow_emitter: Arc<dyn EventEmitter>,
}

/// Named ports transferred from the application composition root to a runner.
pub(crate) struct RunnerPorts {
    pub(crate) broker: Arc<dyn Broker>,
    pub(crate) payloads: Arc<PayloadManager>,
    pub(crate) invocation_control: Arc<dyn InvocationControlBackend>,
    pub(crate) state_backend: Arc<dyn StateBackend>,
    pub(crate) trigger_manager: Option<TriggerManager>,
    pub(crate) event_emitter: Arc<dyn EventEmitter>,
}

/// Convert a purge duration in fractional hours to whole seconds.
///
/// Silently clamps invalid values (NaN, negative) to 0 (disables auto-purge)
/// and logs a warning so misconfiguration is visible in logs without panicking.
/// Values exceeding ~`u64::MAX` seconds are clamped to `u64::MAX`.
fn hours_to_purge_secs(hours: f64) -> u64 {
    if !hours.is_finite() || hours < 0.0 {
        tracing::warn!(
            auto_purge_hours = hours,
            "auto_final_invocation_purge_hours is not a positive finite number; \
             auto-purge disabled (effective value: 0 hours)"
        );
        return 0;
    }
    let secs = hours * 3600.0;
    if secs >= u64::MAX as f64 {
        tracing::warn!(
            auto_purge_hours = hours,
            "auto_final_invocation_purge_hours is too large; clamping to u64::MAX seconds"
        );
        return u64::MAX;
    }
    secs as u64
}

impl Orchestrator {
    pub(crate) async fn begin_execution(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        retries: u32,
        incoming: &rustvello_proto::invocation::TraceContextCarrier,
    ) -> RustvelloResult<rustvello_proto::invocation::ExecutionAttemptIdentity> {
        if let Some(publication) = self.publication()? {
            publication
                .begin_execution(id, runner, retries, incoming)
                .await
        } else {
            self.require_running(id, runner, InvocationStatus::Running)
                .await?;
            rustvello_core::execution::begin_execution(
                self.backends.state_backend.as_ref(),
                id,
                retries,
                incoming,
            )
            .await
        }
    }

    /// Fail unless `runner` still runs the invocation; `next` is what it wants to do.
    ///
    /// For writes that have no owner check of their own. Check and write are two
    /// steps, so a worker that stalls exactly between them is still too late.
    pub(crate) async fn require_running(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        next: InvocationStatus,
    ) -> RustvelloResult<()> {
        let control = &self.backends.invocation_control;
        let record = control.get_invocation_status(id).await?;
        if record.status == InvocationStatus::Running && record.runner_id.as_ref() == Some(runner) {
            return Ok(());
        }
        Err(rustvello_core::error::RustvelloError::OwnershipViolation {
            invocation_id: id.clone(),
            from_status: record.status,
            to_status: next,
            current_owner: record
                .runner_id
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
            attempted_owner: runner.to_string(),
            reason: "the attempt requires current Running ownership".into(),
        })
    }

    /// The publication to write through. `None`: write one thing after another,
    /// because the backend has none, or because the queue or the state are in
    /// another database and it can do without them.
    fn publication(&self) -> RustvelloResult<Option<Arc<dyn RuntimePublication>>> {
        let Some(publication) = self.backends.invocation_control.runtime_publication() else {
            return Ok(None);
        };
        let domain = publication.domain();
        if self
            .backends
            .broker
            .publication_domain()
            .is_none_or(|d| d != domain)
            || self
                .backends
                .state_backend
                .publication_domain()
                .is_none_or(|d| d != domain)
        {
            if !publication.needs_own_queue() {
                return Ok(None);
            }
            return Err(rustvello_core::error::RustvelloError::Configuration {
                message: "this backend needs its own queue: the queue, the status and the results change in one transaction, so they must be in the same database. Remove the separate broker. RabbitMQ works with the MongoDB and memory backends only".into(),
            });
        }
        Ok(Some(publication))
    }

    /// Fail when the backends cannot work together, before any task is accepted.
    pub(crate) fn check_backends(&self) -> RustvelloResult<()> {
        self.publication().map(|_| ())
    }

    /// Fail closed when a consumer requests the crash-consistent runtime API.
    pub fn require_crash_consistent_publication(&self) -> RustvelloResult<()> {
        self.publication()?.ok_or_else(|| {
            rustvello_core::error::RustvelloError::Configuration {
                message: "backend does not support crash-consistent runtime publication".into(),
            }
        })?;
        Ok(())
    }

    /// Create an orchestrator from shared backend references.
    pub fn new(
        orchestrator: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        broker: Arc<dyn Broker>,
        payloads: Arc<PayloadManager>,
        trigger_manager: Option<TriggerManager>,
        auto_purge_hours: f64,
    ) -> Self {
        Self {
            backends: backends::RuntimeBackends::new(
                orchestrator,
                state_backend,
                broker,
                payloads,
                trigger_manager,
            ),
            stored_runner_cache: Arc::new(
                tokio::sync::Mutex::new(std::collections::HashSet::new()),
            ),
            waited_look: Arc::default(),
            rate_upkeep: Arc::default(),
            auto_purge_delay_secs: hours_to_purge_secs(auto_purge_hours),
            event_emitter: Arc::new(NoopEmitter),
            is_observed: false,
            workflow_emitter: Arc::new(NoopEmitter),
        }
    }

    pub(crate) fn for_runner(
        invocation_control: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        broker: Arc<dyn Broker>,
        trigger_manager: Option<TriggerManager>,
        payloads: Option<Arc<PayloadManager>>,
        auto_purge_hours: f64,
    ) -> Self {
        Self {
            backends: backends::RuntimeBackends::for_runner(
                invocation_control,
                state_backend,
                broker,
                trigger_manager,
                payloads,
            ),
            stored_runner_cache: Arc::new(
                tokio::sync::Mutex::new(std::collections::HashSet::new()),
            ),
            waited_look: Arc::default(),
            rate_upkeep: Arc::default(),
            auto_purge_delay_secs: hours_to_purge_secs(auto_purge_hours),
            event_emitter: Arc::new(NoopEmitter),
            is_observed: false,
            workflow_emitter: Arc::new(NoopEmitter),
        }
    }

    pub(crate) fn broker(&self) -> Arc<dyn Broker> {
        Arc::clone(&self.backends.broker)
    }

    pub(crate) fn invocation_control(&self) -> Arc<dyn InvocationControlBackend> {
        Arc::clone(&self.backends.invocation_control)
    }

    pub(crate) fn state_backend(&self) -> Arc<dyn StateBackend> {
        Arc::clone(&self.backends.state_backend)
    }

    /// The payload layer every stored value goes through.
    pub fn payloads(&self) -> &Arc<PayloadManager> {
        &self.backends.payloads
    }

    pub(crate) fn trigger_manager(&self) -> Option<&TriggerManager> {
        self.backends.trigger_manager.as_ref()
    }

    pub(crate) fn set_trigger_manager(&mut self, manager: TriggerManager) {
        self.backends.trigger_manager = Some(manager);
    }

    pub(crate) fn event_emitter(&self) -> Arc<dyn EventEmitter> {
        Arc::clone(&self.event_emitter)
    }

    pub(crate) fn set_event_emitter(&mut self, emitter: Arc<dyn EventEmitter>) {
        self.workflow_emitter = Arc::clone(&emitter);
        self.event_emitter = emitter;
        self.is_observed = true;
    }

    pub(crate) async fn purge(&self) -> RustvelloResult<()> {
        self.backends.invocation_control.purge().await?;
        self.backends.broker.purge(None).await?;
        self.backends.state_backend.purge().await?;
        self.backends.payloads.purge().await?;
        if let Some(trigger_manager) = &self.backends.trigger_manager {
            trigger_manager.store().purge().await?;
        }
        Ok(())
    }

    pub(crate) fn into_runner_ports(self) -> RunnerPorts {
        RunnerPorts {
            broker: self.backends.broker,
            payloads: self.backends.payloads,
            invocation_control: self.backends.invocation_control,
            state_backend: self.backends.state_backend,
            trigger_manager: self.backends.trigger_manager,
            event_emitter: self.event_emitter,
        }
    }

    pub async fn set_waiting_for(
        &self,
        waiter: &InvocationId,
        waited_on: &InvocationId,
    ) -> RustvelloResult<()> {
        self.backends
            .invocation_control
            .set_waiting_for(waiter, waited_on)
            .await
    }

    /// Record that `waiter` waits for all of `waited_on`.
    pub async fn set_waiting_for_many(
        &self,
        waiter: &InvocationId,
        waited_on: &[InvocationId],
    ) -> RustvelloResult<()> {
        self.backends
            .invocation_control
            .set_waiting_for_many(waiter, waited_on)
            .await
    }

    /// Forget what `waiter` waits for: its attempt has ended. An error is only
    /// logged, because a record left behind does no more than give a run priority.
    pub(crate) async fn clear_waiting(&self, waiter: &InvocationId) {
        if let Err(error) = self.backends.invocation_control.clear_waiting(waiter).await {
            tracing::error!(invocation_id = %waiter, %error, "waiting records not removed");
        }
    }

    /// The status of each run, in any order and without those that do not exist.
    pub async fn get_invocation_statuses(
        &self,
        invocation_ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, InvocationStatus)>> {
        self.backends
            .invocation_control
            .get_invocation_statuses(invocation_ids)
            .await
    }

    /// Release the run's concurrency place and wake the oldest parked run
    /// of its task that can take it.
    pub(crate) async fn release_nontransactional_concurrency_slot(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        // Transactional publication releases slots under the ownership fence.
        // An executor-side delete could remove a replacement owner's slot.
        if self.publication()?.is_none() {
            self.backends
                .invocation_control
                .remove_from_concurrency_index(invocation_id)
                .await?;
        }
        // Publications that wake in their transaction already did; the others
        // (and plain backends) wake right after the release. A failed wake is
        // repaired by the maintenance sweep; it never fails the release.
        if let Err(error) = self.wake_after_release(invocation_id).await {
            tracing::warn!(%invocation_id, "waking parked runs failed (the sweep retries): {error}");
        }
        Ok(())
    }

    pub(crate) async fn retry_invocation(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        let invocation = self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await?;
        let (queue, priority) = task_catalog
            .routing_for(app_config, &invocation.task_id)
            .ok_or_else(
                || rustvello_core::error::RustvelloError::TaskNotRegistered {
                    task_id: invocation.task_id,
                },
            )?;
        self.set_invocation_retry(invocation_id, runner_id, &queue, priority)
            .await
    }

    // -----------------------------------------------------------------------
    // Status transition — mirrors pynenc's BaseOrchestrator.set_invocation_status
    // -----------------------------------------------------------------------

    /// Atomic status transition with all side-effects, auto-resolving trigger context.
    ///
    /// Looks up task_id and arguments from the state backend for trigger
    /// reporting.  Prefer [`Self::set_invocation_status_with_context`] when
    /// the caller already has this data.
    pub async fn set_invocation_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: &RunnerId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let (task_id, arguments) = if self.backends.trigger_manager.is_some() {
            self.get_trigger_context(invocation_id).await
        } else {
            (TaskId::new("_", "_"), BTreeMap::new())
        };
        self.set_invocation_status_with_context(
            invocation_id,
            status,
            runner_id,
            &task_id,
            arguments,
        )
        .await
    }

    /// Atomic status transition with all side-effects and explicit trigger context.
    ///
    /// 1. Note what the triggers must learn, if one watches this status
    /// 2. Atomic status transition (validates state machine)
    /// 3. If terminal: release waiters + schedule auto-purge
    /// 4. Record history in state backend
    /// 5. Report to the trigger system and drop the note
    pub async fn set_invocation_status_with_context(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: &RunnerId,
        task_id: &TaskId,
        arguments: BTreeMap<String, Payload>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        self.write_status(invocation_id, status, runner_id, task_id, arguments, None)
            .await
    }

    /// [`Self::set_invocation_status_with_context`]. `message` goes into the history
    /// entry; a publication writes its own.
    async fn write_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: &RunnerId,
        task_id: &TaskId,
        arguments: BTreeMap<String, Payload>,
        message: Option<String>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let context = ConditionContext::Status(StatusContext {
            invocation_id: invocation_id.clone(),
            task_id: task_id.clone(),
            status,
            arguments,
        });
        let note = self
            .note_change(invocation_id, runner_id, status, task_id, vec![context])
            .await?;
        self.write_noted_status(invocation_id, status, runner_id, note, message)
            .await
    }

    /// Write a status whose reports to the triggers are noted already.
    async fn write_noted_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: &RunnerId,
        note: Option<ReportNote>,
        message: Option<String>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        if let Some(publication) = self.publication()? {
            let written = publication
                .change(
                    invocation_id,
                    runner_id,
                    PublicationChange::Status(status),
                    self.auto_purge_delay_secs > 0,
                )
                .await;
            let record = self
                .after_write(note.as_ref(), written)
                .await?
                .expect("ordinary status publication always returns a record");
            self.report_change(note.as_ref(), &record).await?;
            if status.is_terminal() {
                self.report_join_member_final(invocation_id).await;
                self.report_workflow_finished(invocation_id, status).await;
            }
            return Ok(record);
        }
        // 2. Atomic status transition
        let written = self
            .backends
            .invocation_control
            .set_invocation_status(invocation_id, status, Some(runner_id))
            .await;
        let record = self.after_write(note.as_ref(), written).await?;

        // 3. Terminal side-effects
        if status.is_terminal() {
            self.backends
                .invocation_control
                .release_waiters(invocation_id)
                .await?;
            if self.auto_purge_delay_secs > 0 {
                self.backends
                    .invocation_control
                    .schedule_auto_purge(invocation_id)
                    .await?;
            }
        }

        // 4. Record history
        let history = InvocationHistory::new(invocation_id.clone(), record.clone(), message)
            .with_runner(runner_id.clone());
        self.backends.state_backend.add_history(&history).await?;

        // 5. Triggers, then joins waiting on this invocation and the workflow it ends
        self.report_change(note.as_ref(), &record).await?;
        if status.is_terminal() {
            self.report_join_member_final(invocation_id).await;
            self.report_workflow_finished(invocation_id, status).await;
        }
        Ok(record)
    }

    /// Take an admitted invocation for a worker: set `Pending`, if asked only
    /// while no worker has started it. The error is `InvalidStatusTransition`,
    /// as for any lost race.
    ///
    /// The answer is `Waiting` when its rate limit does not let it start yet. The
    /// worker then has nothing to do or to release: the run stands in the line and
    /// keeps its concurrency place.
    pub(crate) async fn take(
        &self,
        candidate: &Candidate,
        runner_id: &RunnerId,
    ) -> RustvelloResult<RatedClaim> {
        let claim = match candidate.rate.as_deref() {
            Some(rate) => self.start_rated(candidate, runner_id, rate).await,
            None => self
                .set_pending(candidate, runner_id)
                .await
                .map(|record| RatedClaim::started(record, None)),
        };
        if claim.as_ref().err().is_none_or(queueing::is_final_refusal) {
            let id = &candidate.invocation_id;
            rustvello_core::failpoints::boundary("take.pending", id.as_str()).await?;
            self.settle(id, candidate.entry).await;
        }
        let claim = claim?;
        if matches!(claim, RatedClaim::Started { .. }) {
            self.confirm_place(candidate, runner_id).await?;
        }
        Ok(claim)
    }

    /// [`Self::take`] for a task without a rate limit.
    async fn set_pending(
        &self,
        candidate: &Candidate,
        runner_id: &RunnerId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let id = &candidate.invocation_id;
        let status = InvocationStatus::Pending;
        if !candidate.not_started && candidate.entry.is_none() {
            return self.set_invocation_status(id, status, runner_id).await;
        }
        let (task_id, arguments) = if self.backends.trigger_manager.is_some() {
            self.get_trigger_context(id).await
        } else {
            (TaskId::new("_", "_"), BTreeMap::new())
        };
        let control = &self.backends.invocation_control;
        if let Some(publication) = self.publication()? {
            let claimed = match candidate.entry {
                Some(entry) => publication.claim_delivered(id, runner_id, entry).await?,
                None => publication.claim_not_started(id, runner_id).await?,
            };
            if let Some(record) = claimed {
                self.report_published_status(id, runner_id, status, &task_id, arguments)
                    .await?;
                return Ok(record);
            }
            // Not in one transaction: check, then write.
            if candidate.not_started {
                require_not_started(id, control.get_invocation_status(id).await?.status)?;
            }
            return self
                .set_invocation_status_with_context(id, status, runner_id, &task_id, arguments)
                .await;
        }
        if !candidate.not_started {
            return self
                .set_invocation_status_with_context(id, status, runner_id, &task_id, arguments)
                .await;
        }
        let record = control.claim_not_started(id, runner_id).await?;
        self.record_status_change(id, &record, runner_id, &task_id, arguments, None)
            .await?;
        if candidate.skips_queue {
            self.forget_queue_entry(id).await;
        }
        Ok(record)
    }

    /// Drop the queue entry of an invocation just taken without it. A failure
    /// costs at most an early retry, so the invocation still runs.
    async fn forget_queue_entry(&self, invocation_id: &InvocationId) {
        if let Err(error) = self.backends.broker.forget_invocation(invocation_id).await {
            tracing::warn!(%invocation_id, %error, "queue entry not removed");
        }
    }

    /// History and trigger notification of a status that was just written.
    async fn record_status_change(
        &self,
        invocation_id: &InvocationId,
        record: &InvocationStatusRecord,
        runner_id: &RunnerId,
        task_id: &TaskId,
        arguments: BTreeMap<String, Payload>,
        message: Option<String>,
    ) -> RustvelloResult<()> {
        let status = record.status;
        // 3. Record history
        let history = InvocationHistory::new(invocation_id.clone(), record.clone(), message)
            .with_runner(runner_id.clone());
        self.backends.state_backend.add_history(&history).await?;

        // 4. Trigger notification
        if let Some(ref tm) = self.backends.trigger_manager {
            let ctx = rustvello_proto::trigger::StatusContext {
                invocation_id: invocation_id.clone(),
                task_id: task_id.clone(),
                status,
                arguments,
            };
            tm.report_status_change(&ctx).await?;
        }

        // 5. Joins waiting on this invocation, and the workflow run it ends
        if status.is_terminal() {
            self.report_join_member_final(invocation_id).await;
            self.report_workflow_finished(invocation_id, status).await;
        }

        Ok(())
    }

    // -----------------------------------------------------------------------
    // Registration — mirrors pynenc's BaseOrchestrator.register_new_invocations
    // -----------------------------------------------------------------------

    /// Register invocations with all side-effects.
    ///
    /// 1. Upsert each invocation + call in state backend
    /// 2. Register with orchestrator (sets Registered status)
    /// 3. Record history for each
    /// 4. Notify trigger system (if configured)
    /// 5. Route all through broker
    pub async fn register_invocations(
        &self,
        invocations: &[(InvocationDTO, CallDTO)],
        runner_id: &RunnerId,
        routes: &[(String, f64)],
    ) -> RustvelloResult<()> {
        if invocations.len() != routes.len() {
            return Err(rustvello_core::error::RustvelloError::Internal {
                message: "invocation and routing counts differ".to_owned(),
            });
        }
        // Seal every call before anything is written: a too-large argument
        // fails the whole registration.
        let mut sealed = Vec::with_capacity(invocations.len());
        for (invocation, call) in invocations {
            let call = self
                .backends
                .payloads
                .seal_call_for(invocation.invocation_id.as_str(), call.clone())
                .await?;
            sealed.push((invocation.clone(), call));
        }
        let invocations = sealed.as_slice();
        if let Some(publication) = self.publication()? {
            for ((invocation, call), (queue, priority)) in invocations.iter().zip(routes) {
                let created = publication
                    .submit(rustvello_core::publication::SubmissionPublication {
                        invocation: invocation.clone(),
                        call: call.clone(),
                        runner_id: runner_id.clone(),
                        runner_context: None,
                        workflow_root: invocation
                            .workflow
                            .as_ref()
                            .is_some_and(|w| w.workflow_id == invocation.invocation_id),
                        cc_arguments: None,
                        // The task's options are not known here: it joins later.
                        rate: None,
                        route: PublicationRoute {
                            queue: queue.clone(),
                            priority: *priority,
                        },
                    })
                    .await?;
                if created {
                    self.report_published_status(
                        &invocation.invocation_id,
                        runner_id,
                        InvocationStatus::Registered,
                        &call.task_id,
                        call.serialized_arguments.0.clone(),
                    )
                    .await?;
                }
            }
            return Ok(());
        }
        let mut noted = Vec::with_capacity(invocations.len());
        for ((inv_dto, call_dto), (queue, priority)) in invocations.iter().zip(routes) {
            self.backends
                .state_backend
                .upsert_invocation(inv_dto, call_dto)
                .await?;
            noted.push(
                self.note_queueing(
                    &inv_dto.invocation_id,
                    &inv_dto.task_id,
                    queue,
                    *priority,
                    Duration::ZERO,
                )
                .await?,
            );

            let record = self
                .backends
                .invocation_control
                .register_invocation_with_id(&inv_dto.invocation_id, call_dto, Some(runner_id))
                .await?;

            let history = InvocationHistory::new(
                inv_dto.invocation_id.clone(),
                record.clone(),
                queue_note(queue),
            )
            .with_runner(runner_id.clone());
            self.backends.state_backend.add_history(&history).await?;

            if let Some(ref tm) = self.backends.trigger_manager {
                let ctx = rustvello_proto::trigger::StatusContext {
                    invocation_id: inv_dto.invocation_id.clone(),
                    task_id: inv_dto.task_id.clone(),
                    status: record.status,
                    arguments: call_dto.serialized_arguments.0.clone(),
                };
                tm.report_status_change(&ctx).await?;
            }
        }

        for intent in &noted {
            self.queue_noted(intent, Duration::ZERO).await?;
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Result — mirrors pynenc's BaseOrchestrator.set_invocation_result
    // -----------------------------------------------------------------------

    /// Store result and transition to Success, auto-resolving trigger context.
    pub async fn set_invocation_result(
        &self,
        invocation_id: &InvocationId,
        result: &str,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        let (task_id, arguments) = if self.backends.trigger_manager.is_some() {
            self.get_trigger_context(invocation_id).await
        } else {
            (TaskId::new("_", "_"), BTreeMap::new())
        };
        self.set_invocation_result_with_context(
            invocation_id,
            result,
            runner_id,
            &task_id,
            arguments,
        )
        .await
    }

    /// Store a successful result and transition to Success with explicit context.
    ///
    /// 1. Store result in state backend
    /// 2. Set status to Success (includes release_waiters, auto_purge, history), and
    ///    report the status and the result to the trigger system (if configured)
    pub async fn set_invocation_result_with_context(
        &self,
        invocation_id: &InvocationId,
        result: &str,
        runner_id: &RunnerId,
        task_id: &TaskId,
        arguments: BTreeMap<String, Payload>,
    ) -> RustvelloResult<()> {
        // Seal first: a result over the size limit, or a large one where no
        // payload store is configured, fails the invocation.
        let what = result_what(task_id, invocation_id);
        let payload = match self
            .backends
            .payloads
            .seal_for(invocation_id.as_str(), &what, result.to_owned())
            .await
        {
            Ok(payload) => payload,
            Err(
                error @ (rustvello_core::error::RustvelloError::PayloadTooLarge { .. }
                | rustvello_core::error::RustvelloError::Configuration { .. }),
            ) => {
                let error_type = if matches!(
                    error,
                    rustvello_core::error::RustvelloError::PayloadTooLarge { .. }
                ) {
                    "PayloadTooLarge"
                } else {
                    "PayloadStoreMissing"
                };
                return self
                    .set_invocation_exception_with_context(
                        invocation_id,
                        error_type,
                        &error.to_string(),
                        runner_id,
                        task_id,
                        arguments,
                    )
                    .await;
            }
            Err(error) => return Err(error),
        };
        let status = InvocationStatus::Success;
        // The triggers get the payload as stored, never opened.
        let contexts = vec![
            ConditionContext::Status(StatusContext {
                invocation_id: invocation_id.clone(),
                task_id: task_id.clone(),
                status,
                arguments: arguments.clone(),
            }),
            ConditionContext::Result(ResultContext {
                invocation_id: invocation_id.clone(),
                task_id: task_id.clone(),
                result: payload.clone(),
                arguments,
            }),
        ];
        if let Some(publication) = self.publication()? {
            let note = self
                .note_change(invocation_id, runner_id, status, task_id, contexts)
                .await?;
            let written = publication
                .change(
                    invocation_id,
                    runner_id,
                    PublicationChange::Success(payload),
                    self.auto_purge_delay_secs > 0,
                )
                .await;
            let record = self
                .after_write(note.as_ref(), written)
                .await?
                .expect("a published result always returns a record");
            self.report_change(note.as_ref(), &record).await?;
            self.report_join_member_final(invocation_id).await;
            self.report_workflow_finished(invocation_id, status).await;
        } else {
            self.backends
                .state_backend
                .store_result_for_runner(invocation_id, &payload, runner_id)
                .await?;

            let note = self
                .note_change(invocation_id, runner_id, status, task_id, contexts)
                .await?;
            self.write_noted_status(invocation_id, status, runner_id, note, None)
                .await?;
        }

        Ok(())
    }

    // -----------------------------------------------------------------------
    // Exception — mirrors pynenc's BaseOrchestrator.set_invocation_exception
    // -----------------------------------------------------------------------

    /// Store exception and transition to Failed, auto-resolving trigger context.
    pub async fn set_invocation_exception(
        &self,
        invocation_id: &InvocationId,
        error_type: &str,
        error_message: &str,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        let (task_id, arguments) = if self.backends.trigger_manager.is_some() {
            self.get_trigger_context(invocation_id).await
        } else {
            (TaskId::new("_", "_"), BTreeMap::new())
        };
        self.set_invocation_exception_with_context(
            invocation_id,
            error_type,
            error_message,
            runner_id,
            &task_id,
            arguments,
        )
        .await
    }

    /// Store an exception and transition to Failed with explicit context.
    ///
    /// 1. Store error in state backend
    /// 2. Set status to Failed (includes release_waiters, auto_purge, history), and
    ///    report the status and the failure to the trigger system (if configured)
    pub async fn set_invocation_exception_with_context(
        &self,
        invocation_id: &InvocationId,
        error_type: &str,
        error_message: &str,
        runner_id: &RunnerId,
        task_id: &TaskId,
        arguments: BTreeMap<String, Payload>,
    ) -> RustvelloResult<()> {
        let task_error = TaskError {
            error_type: error_type.to_owned(),
            message: error_message.to_owned(),
            traceback: None,
        }
        .bounded(self.backends.payloads.config().inline_threshold);
        let status = InvocationStatus::Failed;
        let contexts = vec![
            ConditionContext::Status(StatusContext {
                invocation_id: invocation_id.clone(),
                task_id: task_id.clone(),
                status,
                arguments: arguments.clone(),
            }),
            ConditionContext::Exception(ExceptionContext {
                invocation_id: invocation_id.clone(),
                task_id: task_id.clone(),
                error_type: task_error.error_type.clone(),
                error_message: task_error.message.clone(),
                arguments,
            }),
        ];
        if let Some(publication) = self.publication()? {
            let note = self
                .note_change(invocation_id, runner_id, status, task_id, contexts)
                .await?;
            let written = publication
                .change(
                    invocation_id,
                    runner_id,
                    PublicationChange::Failure(task_error),
                    self.auto_purge_delay_secs > 0,
                )
                .await;
            let record = self
                .after_write(note.as_ref(), written)
                .await?
                .expect("a published failure always returns a record");
            self.report_change(note.as_ref(), &record).await?;
            self.report_join_member_final(invocation_id).await;
            self.report_workflow_finished(invocation_id, status).await;
        } else {
            self.backends
                .state_backend
                .store_error_for_runner(invocation_id, &task_error, runner_id)
                .await?;

            let note = self
                .note_change(invocation_id, runner_id, status, task_id, contexts)
                .await?;
            self.write_noted_status(invocation_id, status, runner_id, note, None)
                .await?;
        }

        Ok(())
    }

    // -----------------------------------------------------------------------
    // Retry — mirrors pynenc's BaseOrchestrator.set_invocation_retry
    // -----------------------------------------------------------------------

    /// Set an invocation for retry, auto-resolving trigger context.
    pub async fn set_invocation_retry(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        queue_name: &str,
        priority: f64,
    ) -> RustvelloResult<()> {
        let task_id = self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await?
            .task_id;
        let arguments = self.get_invocation_arguments(invocation_id).await;
        self.set_invocation_retry_with_context(
            invocation_id,
            runner_id,
            &task_id,
            arguments,
            queue_name,
            priority,
        )
        .await
    }

    /// Set an invocation for retry at once, with explicit context. The caller names
    /// no error; [`Self::set_invocation_retry_after_with_context`] takes one.
    pub async fn set_invocation_retry_with_context(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        task_id: &TaskId,
        arguments: BTreeMap<String, Payload>,
        queue_name: &str,
        priority: f64,
    ) -> RustvelloResult<()> {
        self.set_invocation_retry_after_with_context(
            invocation_id,
            runner_id,
            task_id,
            arguments,
            queue_name,
            priority,
            Duration::ZERO,
            None,
        )
        .await
    }

    // -----------------------------------------------------------------------
    // Shared helpers (used by composites in submodules)
    // -----------------------------------------------------------------------

    /// Look up serialized arguments for an invocation (for trigger context).
    pub(crate) async fn get_invocation_arguments(
        &self,
        invocation_id: &InvocationId,
    ) -> BTreeMap<String, Payload> {
        let inv_dto = match self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await
        {
            Ok(dto) => dto,
            Err(_) => return BTreeMap::new(),
        };
        match self.backends.state_backend.get_call(&inv_dto.call_id).await {
            Ok(call) => call.serialized_arguments.0,
            Err(_) => BTreeMap::new(),
        }
    }

    /// Look up task_id and arguments for trigger context from state backend.
    pub async fn get_trigger_context(
        &self,
        invocation_id: &InvocationId,
    ) -> (TaskId, BTreeMap<String, Payload>) {
        let inv_dto = match self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await
        {
            Ok(dto) => dto,
            Err(_) => return (TaskId::new("unknown", "unknown"), BTreeMap::new()),
        };
        let args = match self.backends.state_backend.get_call(&inv_dto.call_id).await {
            Ok(call) => call.serialized_arguments.0,
            Err(_) => BTreeMap::new(),
        };
        (inv_dto.task_id, args)
    }

    /// Report a status that was written without a note. A process that dies before
    /// this loses the triggers on it; [`Self::note_change`] prevents that.
    async fn report_published_status(
        &self,
        invocation_id: &InvocationId,
        _runner_id: &RunnerId,
        status: InvocationStatus,
        task_id: &TaskId,
        arguments: BTreeMap<String, Payload>,
    ) -> RustvelloResult<()> {
        if let Some(tm) = &self.backends.trigger_manager {
            tm.report_status_change(&rustvello_proto::trigger::StatusContext {
                invocation_id: invocation_id.clone(),
                task_id: task_id.clone(),
                status,
                arguments,
            })
            .await?;
        }
        Ok(())
    }
}

/// The message of the `Registered` history entry of a run for this queue.
fn queue_note(queue: &str) -> Option<String> {
    HistoryNote::queue(queue).map(|note| note.to_string())
}

/// Names a result in a size error; the task id is a placeholder when the
/// caller did not look it up.
fn result_what(task_id: &TaskId, invocation_id: &InvocationId) -> String {
    if task_id.module() == "_" && task_id.name() == "_" {
        format!("result of invocation {invocation_id}")
    } else {
        format!("result of task {task_id}")
    }
}
