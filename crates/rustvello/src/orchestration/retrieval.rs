//! Invocation retrieval — `get_invocations_to_run` and supporting helpers.
//!
//! Extracted from the main orchestration module to keep file sizes under
//! the 500-line limit.

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::require_not_started;
use rustvello_core::rate::{RateRequest, RatedClaim};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use super::dispatch::{Candidate, WAITED_FIRST};
use super::rate::{needs_arguments, LabelStyle};
use super::Orchestrator;

/// Whether the concurrency limit of its task lets a candidate start.
enum Check {
    /// With the rate limit of its task, which has the last word.
    Open(Option<Box<RateRequest>>),
    Refused,
}

impl Orchestrator {
    // -----------------------------------------------------------------------
    // get_invocations_to_run — mirrors pynenc's BaseOrchestrator method
    // -----------------------------------------------------------------------

    /// Retrieve invocations ready to run, handling blocking priority and CC.
    ///
    /// 1. Prioritise blocking invocations (those with waiters), if their task is
    ///    known and belongs to one of `queue_names`
    /// 2. Fill remaining slots from broker queue
    /// 3. For each candidate: check CC, set PENDING or apply the task's
    ///    `on_concurrency_limit` (drop it, or park it until a place frees up)
    ///
    /// `config_for_task` resolves the effective task config for CC decisions.
    /// Returns `None` when the task is unknown (CC is skipped).
    ///
    /// Rate limits hold here too: a run over its limit is not returned but waits in
    /// the line. A retry of a task with a rate limit is left to a runner when the
    /// backend has a publication, which starts it only by its queue entry.
    pub async fn get_invocations_to_run(
        &self,
        max_num_invocations: usize,
        runner_id: &RunnerId,
        queue_names: &[String],
        config_for_task: &dyn Fn(&TaskId) -> Option<TaskConfig>,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let mut result = Vec::new();

        // --- Phase 1: blocking-priority invocations ---
        let control = &self.backends.invocation_control;
        let waited = control
            .get_waited_for(max_num_invocations.max(WAITED_FIRST))
            .await
            .unwrap_or_default();
        if !waited.is_empty() {
            let statuses = control
                .get_invocation_statuses(&waited)
                .await
                .unwrap_or_default();
            for (inv_id, status) in &statuses {
                if result.len() >= max_num_invocations {
                    break;
                }
                if require_not_started(inv_id, *status).is_err()
                    || !self
                        .is_in_queues(inv_id, queue_names, config_for_task)
                        .await
                {
                    continue;
                }
                let Check::Open(rate) = self.check_limits(inv_id, config_for_task).await? else {
                    continue;
                };
                if self
                    .try_transition_to_pending(inv_id, runner_id, true, rate, &mut result)
                    .await?
                {
                    self.forget_queue_entry(inv_id).await;
                    continue;
                }
            }
        }

        // --- Phase 2: broker FIFO with CC ---
        let max_retries = max_num_invocations * 2 + 8;
        let mut attempts = 0;
        while result.len() < max_num_invocations && attempts < max_retries {
            attempts += 1;

            let mut candidate = None;
            for queue_name in queue_names {
                if let Some(invocation_id) = self
                    .backends
                    .broker
                    .retrieve_invocation_from_queue(queue_name, None)
                    .await?
                {
                    candidate = Some(invocation_id);
                    break;
                }
            }
            let Some(inv_id) = candidate else { break };

            if result.contains(&inv_id) {
                continue;
            }

            let status_rec = match self
                .backends
                .invocation_control
                .get_invocation_status(&inv_id)
                .await
            {
                Ok(r) => r,
                Err(_) => continue,
            };
            if !status_rec.status.is_available_for_run() {
                continue;
            }

            // CC check
            let Check::Open(rate) = self.check_limits(&inv_id, config_for_task).await? else {
                self.refuse_candidate(&inv_id, runner_id, config_for_task)
                    .await?;
                continue;
            };

            // An entry seen before the first start may not start a retry.
            let not_started = require_not_started(&inv_id, status_rec.status).is_ok();
            self.try_transition_to_pending(&inv_id, runner_id, not_started, rate, &mut result)
                .await?;
        }

        Ok(result)
    }

    // -----------------------------------------------------------------------
    // Private helpers (used by get_invocations_to_run)
    // -----------------------------------------------------------------------

    /// Whether the task of a run is known and routed to one of `queue_names`.
    async fn is_in_queues(
        &self,
        invocation_id: &InvocationId,
        queue_names: &[String],
        config_for_task: &dyn Fn(&TaskId) -> Option<TaskConfig>,
    ) -> bool {
        self.backends
            .state_backend
            .get_invocation(invocation_id)
            .await
            .ok()
            .and_then(|invocation| config_for_task(&invocation.task_id))
            .is_some_and(|config| queue_names.contains(&config.queue))
    }

    /// Apply `on_concurrency_limit` to a candidate the limit refused.
    async fn refuse_candidate(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        config_for_task: &dyn Fn(&TaskId) -> Option<TaskConfig>,
    ) -> RustvelloResult<()> {
        let Ok(invocation) = self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await
        else {
            return Ok(());
        };
        let Some(config) = config_for_task(&invocation.task_id) else {
            return Ok(());
        };
        let cc_args = match self
            .backends
            .state_backend
            .get_call(&invocation.call_id)
            .await
        {
            Ok(call) => crate::task_config::concurrency_arguments(
                config.concurrency_control,
                &config.key_arguments,
                &call.serialized_arguments,
            ),
            Err(_) => None,
        };
        self.refuse_for_concurrency(
            invocation_id,
            &invocation.task_id,
            &config,
            cc_args.as_ref(),
            Some(runner_id),
        )
        .await
    }

    /// Transition an invocation to PENDING, record history + trigger, push to result.
    ///
    /// Returns `true` on success, `false` on InvalidStatusTransition (race) and for a
    /// run that has to wait for its rate limit.
    async fn try_transition_to_pending(
        &self,
        inv_id: &InvocationId,
        runner_id: &RunnerId,
        not_started: bool,
        rate: Option<Box<RateRequest>>,
        result: &mut Vec<InvocationId>,
    ) -> RustvelloResult<bool> {
        if rate.is_some() {
            let candidate = Candidate {
                invocation_id: inv_id.clone(),
                skips_queue: false,
                entry: None,
                run: None,
                not_started,
                place: None,
                rate,
            };
            return match self.take(&candidate, runner_id).await {
                Ok(RatedClaim::Started { .. }) => {
                    result.push(inv_id.clone());
                    Ok(true)
                }
                Ok(_) | Err(RustvelloError::InvalidStatusTransition { .. }) => Ok(false),
                Err(error) => Err(error),
            };
        }
        let control = &self.backends.invocation_control;
        let taken = if not_started {
            control.claim_not_started(inv_id, runner_id).await
        } else {
            control
                .set_invocation_status(inv_id, InvocationStatus::Pending, Some(runner_id))
                .await
        };
        match taken {
            Ok(record) => {
                let inv_dto = self
                    .backends
                    .state_backend
                    .get_invocation(inv_id)
                    .await
                    .ok();
                let task_id = inv_dto.as_ref().map(|d| &d.task_id);
                let history = InvocationHistory::new(inv_id.clone(), record, None)
                    .with_runner(runner_id.clone());
                let _ = self.backends.state_backend.add_history(&history).await;
                if let (Some(ref tm), Some(tid)) = (&self.backends.trigger_manager, task_id) {
                    let args = self.get_invocation_arguments(inv_id).await;
                    let ctx = rustvello_proto::trigger::StatusContext {
                        invocation_id: inv_id.clone(),
                        task_id: tid.clone(),
                        status: InvocationStatus::Pending,
                        arguments: args,
                    };
                    let _ = tm.report_status_change(&ctx).await;
                }
                result.push(inv_id.clone());
                Ok(true)
            }
            Err(RustvelloError::InvalidStatusTransition { .. }) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Check concurrency control for a single candidate invocation, and look up the
    /// rate limit of its task.
    async fn check_limits(
        &self,
        invocation_id: &InvocationId,
        config_for_task: &dyn Fn(&TaskId) -> Option<TaskConfig>,
    ) -> RustvelloResult<Check> {
        let state = &self.backends.state_backend;
        let Ok(invocation) = state.get_invocation(invocation_id).await else {
            return Ok(Check::Open(None));
        };
        let task_id = &invocation.task_id;
        let Some(config) = config_for_task(task_id) else {
            return Ok(Check::Open(None)); // unknown task → skip CC
        };
        let is_limited = config.concurrency_control != ConcurrencyControlType::Unlimited;
        if !is_limited && config.rate_limit.is_none() {
            return Ok(Check::Open(None));
        }

        let arguments = if is_limited || needs_arguments(&config) {
            match state.get_call(&invocation.call_id).await {
                Ok(call) => call.serialized_arguments,
                Err(error) if config.rate_limit.is_some() => return Err(error),
                Err(_) => return Ok(Check::Open(None)),
            }
        } else {
            SerializedArguments::new()
        };
        let rate = self.rate_request(task_id, &config, LabelStyle::HIDDEN, &arguments)?;
        if is_limited {
            let cc_args = crate::task_config::concurrency_arguments(
                config.concurrency_control,
                &config.key_arguments,
                &arguments,
            );
            let is_open = self
                .backends
                .invocation_control
                .check_running_concurrency(task_id, &config, cc_args.as_ref())
                .await?;
            if !is_open {
                return Ok(Check::Refused);
            }
        }
        Ok(Check::Open(rate.map(Box::new)))
    }
}
