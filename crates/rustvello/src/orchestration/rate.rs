//! Rate limits: which runs have one, their starts, and the upkeep of their lines.
//!
//! The rules are in [`rustvello_core::rate`]. A publication that limits rates takes
//! the starts and keeps the lines with its other writes. Without one the backend's
//! store decides, and what is done here is the rest: queue the runs it calls, set
//! `Pending`, and tell it when a run leaves.
//!
//! A run that was queued without joining the line (a retry, the callback of a join,
//! a run registered by an older version) joins it when a worker first takes it, if
//! it may not start then.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use chrono::Utc;
use rustvello_core::context::RunnerContext;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::observability::{RateLimitEvent, WorkerTelemetryContext};
use rustvello_core::orchestrator::{claim_refused, require_not_started};
use rustvello_core::publication::{PublicationRoute, RuntimePublication};
use rustvello_core::rate::{
    waited_message, RateAnswer, RateCall, RateKey, RateLimitStore, RateRequest, RatedClaim,
    RATE_IDLE, RATE_MAINTENANCE_BATCH,
};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::{AppConfig, ArgumentPrintMode, TaskConfig};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::rate::{RateLimitBy, RatePolicy};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use super::{Candidate, Orchestrator};
use crate::task_catalog::TaskCatalog;

/// Most batches of one line that lost its limit released per round.
const RELEASES_PER_ROUND: usize = 100;

/// Who takes the starts.
enum Limiter {
    Publication(Arc<dyn RuntimePublication>),
    Store(Arc<dyn RateLimitStore>),
}

/// How the label of a key prints the arguments.
#[derive(Clone, Copy)]
pub(super) struct LabelStyle {
    mode: ArgumentPrintMode,
    max_length: usize,
}

impl LabelStyle {
    /// For a caller that does not know the app's settings.
    pub(super) const HIDDEN: Self = Self {
        mode: ArgumentPrintMode::Hidden,
        max_length: 0,
    };
}

impl From<&AppConfig> for LabelStyle {
    fn from(config: &AppConfig) -> Self {
        Self {
            mode: config.argument_print_mode,
            max_length: config.truncate_arguments_length,
        }
    }
}

/// What the upkeep remembers from one maintenance round to the next.
#[derive(Default)]
pub(super) struct Upkeep(Mutex<UpkeepState>);

#[derive(Default)]
struct UpkeepState {
    /// The last key of a full page: the next round goes on after it.
    after: Option<RateKey>,
    /// When there was nothing left to delete.
    clean_at: Option<Instant>,
}

impl Upkeep {
    fn state(&self) -> MutexGuard<'_, UpkeepState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Whether the key of a run is made of its arguments.
pub(super) fn needs_arguments(config: &TaskConfig) -> bool {
    config.rate_limit.is_some() && config.rate_limit_by == RateLimitBy::Keys
}

fn policy_of(task_id: &TaskId, config: &TaskConfig) -> RustvelloResult<Option<RatePolicy>> {
    config
        .rate_policy()
        .map_err(|error| RustvelloError::Configuration {
            message: format!("task {task_id}: {error}"),
        })
}

impl Orchestrator {
    fn limiter(&self, task_id: &TaskId) -> RustvelloResult<Limiter> {
        let control = &self.backends.invocation_control;
        match (self.publication()?, control.rate_limits()) {
            (Some(publication), Some(_)) if publication.limits_rates() => {
                Ok(Limiter::Publication(publication))
            }
            (None, Some(store)) => Ok(Limiter::Store(store)),
            _ => Err(RustvelloError::Configuration {
                message: format!(
                    "task {task_id} has a rate_limit, but the orchestrator backend ({}) has no \
                     rate limits. Every built-in backend has them; a custom one must implement \
                     OrchestratorStatus::rate_limits, and RuntimePublication::claim_rated if it \
                     has a publication",
                    control.backend_name()
                ),
            }),
        }
    }

    /// Fail when these backends cannot apply the rate limit of `task_id`.
    pub(crate) fn require_rate_limits(&self, task_id: &TaskId) -> RustvelloResult<()> {
        self.limiter(task_id).map(drop)
    }

    /// The rate limit of a run, `None` when its task has none. `arguments` are those
    /// of its call; they may be left out unless the limit [needs
    /// them](needs_arguments).
    pub(super) fn rate_request(
        &self,
        task_id: &TaskId,
        config: &TaskConfig,
        style: LabelStyle,
        arguments: &SerializedArguments,
    ) -> RustvelloResult<Option<RateRequest>> {
        let Some(policy) = policy_of(task_id, config)? else {
            return Ok(None);
        };
        // An error, not a run without its limit.
        self.require_rate_limits(task_id)?;
        let (key, label) = if needs_arguments(config) {
            let values = crate::task_config::concurrency_arguments(
                ConcurrencyControlType::Argument,
                &config.key_arguments,
                arguments,
            )
            .unwrap_or_default();
            (
                SerializedArguments::cc_key(Some(&values)),
                values.display(style.mode, style.max_length),
            )
        } else {
            Default::default()
        };
        let route = PublicationRoute {
            queue: config.queue.clone(),
            priority: config.priority,
        };
        let key = RateKey::new(task_id.clone(), key);
        Ok(Some(RateRequest::new(key, label, policy, route)))
    }

    /// [`Self::rate_request`] with the configuration of the catalog.
    pub(super) fn catalog_rate_request(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        task_id: &TaskId,
        arguments: &SerializedArguments,
    ) -> RustvelloResult<Option<RateRequest>> {
        let Some(task) = task_catalog.get(task_id) else {
            return Ok(None);
        };
        let config = task_catalog.resolve_config(app_config, task_id, task.config());
        self.rate_request(task_id, &config, app_config.into(), arguments)
    }

    /// Queue a new run, the last write of a submission without publication. One
    /// with a rate limit joins the line instead.
    pub(super) async fn queue_new(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        route: &PublicationRoute,
        rate: Option<&RateRequest>,
    ) -> RustvelloResult<()> {
        if let Some(rate) = rate {
            if let Limiter::Store(store) = self.limiter(task_id)? {
                let calls = store.join_line(invocation_id, rate).await?;
                self.queue_calls(calls).await;
                return Ok(());
            }
        }
        self.backends
            .broker
            .route_invocation_with_options(
                invocation_id,
                Some(task_id),
                &route.queue,
                route.priority,
            )
            .await
    }

    /// Queue the runs a store called. A failure is only logged: the store has them on
    /// record, and maintenance calls those again that do not start.
    async fn queue_calls(&self, calls: Vec<RateCall>) {
        let broker = &self.backends.broker;
        for call in calls {
            let (id, task_id, route) = (&call.invocation_id, Some(&call.task_id), &call.route);
            let queued = if call.delay.is_zero() {
                broker
                    .route_invocation_with_options(id, task_id, &route.queue, route.priority)
                    .await
            } else {
                broker
                    .route_invocation_after(id, task_id, &route.queue, route.priority, call.delay)
                    .await
            };
            if let Err(error) = queued {
                tracing::warn!(
                    invocation_id = %id,
                    %error,
                    "a run whose turn has come was not queued; maintenance repeats it"
                );
            }
        }
    }

    /// Take a start for an admitted run and set it `Pending`, or leave it in the
    /// line.
    pub(super) async fn start_rated(
        &self,
        candidate: &Candidate,
        runner_id: &RunnerId,
        rate: &RateRequest,
    ) -> RustvelloResult<RatedClaim> {
        let id = &candidate.invocation_id;
        let task_id = &rate.key.task_id;
        let store = match self.limiter(task_id)? {
            Limiter::Store(store) => store,
            Limiter::Publication(publication) => {
                let claim = publication
                    .claim_rated(id, runner_id, candidate.entry, rate)
                    .await?
                    .ok_or_else(|| RustvelloError::NotSupported {
                        backend: "publication".to_owned(),
                        method: "claim_rated".to_owned(),
                    })?;
                if matches!(claim, RatedClaim::Started { .. }) {
                    let pending = InvocationStatus::Pending;
                    self.report_status_with_lookup(id, runner_id, pending, task_id)
                        .await?;
                }
                return Ok(claim);
            }
        };

        let control = &self.backends.invocation_control;
        // Before a start is spent: a second entry of a run that is already going
        // must not cost one, nor put that run in the line.
        let status = control.get_invocation_status(id).await?.status;
        if candidate.not_started {
            require_not_started(id, status)?;
        } else if !status.is_available_for_run() {
            return Err(claim_refused(id, status));
        }
        let waited = match store.take_start(id, rate).await? {
            RateAnswer::Start { waited, calls } => {
                self.queue_calls(calls).await;
                waited
            }
            RateAnswer::Wait { calls } => {
                if candidate.skips_queue {
                    // First, because the calls can queue it again.
                    self.forget_queue_entry(id).await;
                }
                self.queue_calls(calls).await;
                return Ok(RatedClaim::waiting(None));
            }
        };
        let record = if candidate.not_started {
            control.claim_not_started(id, runner_id).await?
        } else {
            control
                .set_invocation_status(id, InvocationStatus::Pending, Some(runner_id))
                .await?
        };
        let message = waited
            .and_then(|waited| chrono::Duration::from_std(waited).ok())
            .map(|waited| waited_message(Utc::now() - waited));
        let arguments = if self.backends.trigger_manager.is_some() {
            self.get_invocation_arguments(id).await
        } else {
            BTreeMap::new()
        };
        self.record_status_change(id, &record, runner_id, task_id, arguments, message)
            .await?;
        if candidate.skips_queue {
            self.forget_queue_entry(id).await;
        }
        Ok(RatedClaim::started(record, waited))
    }

    /// Take a run that ended or was parked without a start out of its line. A
    /// publication did it together with the status.
    pub(crate) async fn leave_line(&self, invocation_id: &InvocationId) {
        if let Err(error) = self.try_leave_line(invocation_id).await {
            tracing::warn!(
                %invocation_id,
                %error,
                "run not taken out of its rate limit's line; maintenance repeats it"
            );
        }
    }

    async fn try_leave_line(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        if self.publication()?.is_some() {
            return Ok(());
        }
        if let Some(store) = self.backends.invocation_control.rate_limits() {
            let calls = store.leave_line(invocation_id).await?;
            self.queue_calls(calls).await;
        }
        Ok(())
    }

    /// Those of `ids` that stand in a line and may not start yet.
    pub(super) async fn waiting_for_rate(
        &self,
        ids: &[InvocationId],
    ) -> RustvelloResult<HashSet<InvocationId>> {
        let Some(store) = self.backends.invocation_control.rate_limits() else {
            return Ok(HashSet::new());
        };
        let now = Utc::now();
        Ok(store
            .rate_waits(ids)
            .await?
            .into_iter()
            .filter(|wait| wait.due.is_none_or(|due| due > now))
            .map(|wait| wait.invocation_id)
            .collect())
    }

    /// Report those of the new `runs` that have to wait. One read, and none when
    /// nobody listens.
    pub(super) async fn report_delayed(
        &self,
        caller: &RunnerContext,
        runs: &[(InvocationId, TaskId)],
    ) {
        if runs.is_empty() || !self.is_observed {
            return;
        }
        let ids: Vec<InvocationId> = runs.iter().map(|(id, _)| id.clone()).collect();
        let waiting = match self.waiting_for_rate(&ids).await {
            Ok(waiting) => waiting,
            Err(error) => {
                tracing::debug!(%error, "delayed runs not reported");
                return;
            }
        };
        for (_, task_id) in runs.iter().filter(|(id, _)| waiting.contains(id)) {
            self.event_emitter.on_rate_limit(&RateLimitEvent::delayed(
                WorkerTelemetryContext::from(caller),
                task_id.clone(),
            ));
        }
    }

    // -----------------------------------------------------------------------
    // Maintenance
    // -----------------------------------------------------------------------

    /// One maintenance round: put the lines right and forget idle keys. Errors are
    /// logged; the next round tries again.
    ///
    /// It also runs when no task has a limit (any more), because the runs in a line
    /// must start then too. Without a line it costs one indexed query, and a delete
    /// once an hour.
    pub(crate) async fn maintain_rate_limits(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        language: TaskLanguage,
    ) {
        let Some(store) = self.backends.invocation_control.rate_limits() else {
            return;
        };
        if let Err(error) = self
            .repair_lines(store.as_ref(), app_config, task_catalog, language)
            .await
        {
            tracing::error!("rate limits: lines not checked: {error}");
        }
        let clean_at = self.rate_upkeep.state().clean_at;
        if clean_at.is_some_and(|at| at.elapsed() < RATE_IDLE) {
            return;
        }
        match store.forget_idle(RATE_IDLE, RATE_MAINTENANCE_BATCH).await {
            Ok(0) => self.rate_upkeep.state().clean_at = Some(Instant::now()),
            // There may be more: the next round goes on.
            Ok(_) => {}
            Err(error) => tracing::warn!("rate limits: idle keys not deleted: {error}"),
        }
    }

    /// Repair one page of lines. Later pages wait for the next rounds: recovery of
    /// dead workers' runs is in the same loop and must not wait long.
    async fn repair_lines(
        &self,
        store: &dyn RateLimitStore,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        language: TaskLanguage,
    ) -> RustvelloResult<()> {
        let after = self.rate_upkeep.state().after.clone();
        let keys = store.lines(after.as_ref(), RATE_MAINTENANCE_BATCH).await?;
        let is_full = keys.len() >= RATE_MAINTENANCE_BATCH;
        self.rate_upkeep.state().after = keys.last().filter(|_| is_full).cloned();
        for key in &keys {
            let task_id = &key.task_id;
            // A task of the other language is only declared here, perhaps without
            // its limit. Its own runners keep its lines.
            if task_id.language() != language {
                continue;
            }
            let Some(task) = task_catalog.get(task_id) else {
                continue;
            };
            let config = task_catalog.resolve_config(app_config, task_id, task.config());
            let repaired = match policy_of(task_id, &config) {
                Ok(Some(policy)) => match store.repair_line(key, Some(policy)).await {
                    Ok(calls) => {
                        self.queue_calls(calls).await;
                        Ok(())
                    }
                    Err(error) => Err(error),
                },
                Ok(None) => self.release_line(store, key).await,
                Err(error) => Err(error),
            };
            if let Err(error) = repaired {
                tracing::warn!(%task_id, rate_key = %key.key, %error, "line of a rate limit not repaired");
            }
        }
        Ok(())
    }

    /// Send every run in the line of a task without a limit back to its queue.
    async fn release_line(&self, store: &dyn RateLimitStore, key: &RateKey) -> RustvelloResult<()> {
        for _ in 0..RELEASES_PER_ROUND {
            let calls = store.repair_line(key, None).await?;
            self.queue_calls(calls).await;
            let left = store.get_rate_limit(key).await?;
            if left.is_none_or(|view| view.waiting == 0) {
                tracing::info!(task_id = %key.task_id, "rate limit removed: the runs that waited for it are queued");
                break;
            }
        }
        Ok(())
    }
}
