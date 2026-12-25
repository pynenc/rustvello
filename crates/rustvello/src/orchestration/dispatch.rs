//! Invocation dispatch and concurrency admission.

use std::sync::atomic::{AtomicUsize, Ordering};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::require_not_started;
use rustvello_proto::config::{AppConfig, QueueSelectionStrategy};
use rustvello_proto::identifiers::{InvocationId, TaskLanguage};
use rustvello_proto::status::ConcurrencyControlType;

use super::Orchestrator;
use crate::task_catalog::TaskCatalog;

const MAX_BLOCKING_CANDIDATES: usize = 8;
const MAX_CC_RETRIES: usize = 8;
static NEXT_QUEUE_INDEX: AtomicUsize = AtomicUsize::new(0);

/// An invocation admitted for a worker, which still has to take it.
pub(crate) struct Candidate {
    pub invocation_id: InvocationId,
    /// Offered because somebody waits for it, not delivered by its queue.
    pub skips_queue: bool,
    /// The queue entry it was delivered as, on backends that tell.
    pub entry: Option<i64>,
    /// It may only be taken while no worker has started it. Set for one that
    /// skips its queue, and for a queue entry seen before its first start:
    /// neither may start a retry, which has an entry of its own.
    pub not_started: bool,
}

impl Orchestrator {
    /// Claim an invocation eligible for this runner's immutable language.
    ///
    /// The broker lookup, concurrency admission, rejection, and rerouting are
    /// one orchestration use case. The returned invocation is admitted but is
    /// not owned until the worker performs its atomic Pending transition.
    pub(crate) async fn claim_next(
        &self,
        config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_language: TaskLanguage,
    ) -> RustvelloResult<Option<Candidate>> {
        match self
            .backends
            .invocation_control
            .get_blocking_invocations(MAX_BLOCKING_CANDIDATES)
            .await
        {
            Ok(blocking) => {
                for invocation_id in &blocking {
                    if !self
                        .candidate_matches_language(invocation_id, runner_language)
                        .await?
                    {
                        continue;
                    }
                    if !self.is_not_started(invocation_id).await? {
                        continue;
                    }
                    if self
                        .admit_candidate(config, task_catalog, invocation_id)
                        .await?
                    {
                        tracing::debug!(%invocation_id, "prioritizing invocation with waiters");
                        return Ok(Some(Candidate {
                            invocation_id: invocation_id.clone(),
                            skips_queue: true,
                            entry: None,
                            not_started: true,
                        }));
                    }
                }
            }
            Err(error) => {
                tracing::warn!(%error, "blocking invocation query failed; using broker queues");
            }
        }

        for _ in 0..MAX_CC_RETRIES {
            let mut candidate = None;
            for queue_name in queue_names_for_retrieval(config) {
                if let Some(delivery) = self
                    .backends
                    .broker
                    .deliver_for_language_from_queue(runner_language, &queue_name)
                    .await?
                {
                    candidate = Some(delivery);
                    break;
                }
            }

            let Some(delivery) = candidate else {
                return Ok(None);
            };
            let (invocation_id, entry) = (delivery.invocation_id, delivery.entry);
            // With its entry the claim itself refuses a retry that is not due.
            let not_started = entry.is_none() && self.is_not_started(&invocation_id).await?;
            if self
                .admit_candidate(config, task_catalog, &invocation_id)
                .await?
            {
                return Ok(Some(Candidate {
                    invocation_id,
                    skips_queue: false,
                    entry,
                    not_started,
                }));
            }
        }

        Ok(None)
    }

    /// Whether a waited-for invocation may skip its queue. One that a worker has
    /// must not hide the queues from the others, and a retry is delivered only
    /// by its queue entry, once its delay is over.
    pub(super) async fn is_not_started(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        match self
            .backends
            .invocation_control
            .get_invocation_status(invocation_id)
            .await
        {
            Ok(record) => Ok(require_not_started(invocation_id, record.status).is_ok()),
            Err(RustvelloError::InvocationNotFound { .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn candidate_matches_language(
        &self,
        invocation_id: &InvocationId,
        runner_language: TaskLanguage,
    ) -> RustvelloResult<bool> {
        let invocation = match self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await
        {
            Ok(invocation) => invocation,
            Err(_) => return Ok(true),
        };
        Ok(invocation.task_id.language() == runner_language)
    }

    async fn admit_candidate(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        let invocation = match self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await
        {
            Ok(invocation) => invocation,
            Err(_) => return Ok(true),
        };
        let task = match task_catalog.get(&invocation.task_id) {
            Some(task) => task,
            None => return Ok(true),
        };
        // Resolved: TOML and environment overrides apply to admission too.
        let config = task_catalog.resolve_config(app_config, &invocation.task_id, task.config());
        if config.concurrency_control == ConcurrencyControlType::Unlimited {
            return Ok(true);
        }
        // A second entry of a run that is already going (a wake-up by a signal
        // leaves the delayed one behind) must not take or free its place.
        let status = self
            .backends
            .invocation_control
            .get_invocation_status(invocation_id)
            .await?;
        if !status.status.is_available_for_run() {
            return Ok(false);
        }

        let call = match self
            .backends
            .state_backend
            .get_call(&invocation.call_id)
            .await
        {
            Ok(call) => call,
            Err(_) => return Ok(true),
        };
        let cc_arguments = crate::task_config::concurrency_arguments(
            config.concurrency_control,
            &config.key_arguments,
            &call.serialized_arguments,
        );
        if self
            .backends
            .invocation_control
            .try_acquire_concurrency_slot(
                invocation_id,
                &invocation.task_id,
                &config,
                cc_arguments.as_ref(),
            )
            .await?
        {
            return Ok(true);
        }

        self.refuse_for_concurrency(
            invocation_id,
            &invocation.task_id,
            &config,
            cc_arguments.as_ref(),
            None,
        )
        .await?;
        Ok(false)
    }
}

pub(crate) fn queue_names_for_retrieval(config: &AppConfig) -> Vec<String> {
    use rand::seq::SliceRandom;

    let mut queues = if config.runner_queues.is_empty() {
        config.broker_queues.clone()
    } else {
        config.runner_queues.clone()
    };
    match config.queue_selection_strategy {
        QueueSelectionStrategy::Ordered => {}
        QueueSelectionStrategy::RoundRobin if !queues.is_empty() => {
            let start = NEXT_QUEUE_INDEX.fetch_add(1, Ordering::Relaxed) % queues.len();
            queues.rotate_left(start);
        }
        QueueSelectionStrategy::Random => queues.shuffle(&mut rand::rng()),
        _ => {}
    }
    queues
}
