//! Durable retry backoff and user cancellation use cases.
//!
//! A delayed retry is committed as a Retry status plus a queued entry whose
//! not-before time lives in the broker's storage, never as an in-memory
//! sleep: a worker that dies during the backoff loses nothing, and the entry
//! is delivered once when due. Cancellation is a terminal status any client
//! may set; workers still running the attempt notice it cooperatively.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::publication::{PublicationChange, PublicationRoute};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::InvocationStatus;

use super::Orchestrator;

/// How long a cancellation waits for the process that is starting the step.
const STEP_START_PATIENCE: Duration = Duration::from_secs(5);
const STEP_START_PAUSE: Duration = Duration::from_millis(20);

/// Result of a cancellation request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancelOutcome {
    /// The invocation was not finished and is now `Cancelled`.
    Cancelled,
    /// The invocation had already reached this terminal status; nothing changed.
    AlreadyFinal(InvocationStatus),
}

impl CancelOutcome {
    /// Whether this request moved the invocation to `Cancelled`.
    pub fn was_cancelled(self) -> bool {
        matches!(self, Self::Cancelled)
    }
}

impl Orchestrator {
    /// Whether retries with a backoff delay are stored durably by these backends.
    ///
    /// Every built-in backend does. Rustvello's runners check this at
    /// start-up and refuse to start without it (a custom broker that keeps
    /// the default [`Broker::route_invocation_after`]).
    ///
    /// [`Broker::route_invocation_after`]: rustvello_core::broker::Broker::route_invocation_after
    pub fn supports_durable_retry_delay(&self) -> RustvelloResult<bool> {
        Ok(match self.publication()? {
            Some(publication) => publication.supports_delayed_retry(),
            None => self.backends.broker.supports_delayed_delivery(),
        })
    }

    pub(crate) async fn retries_made(&self, invocation_id: &InvocationId) -> RustvelloResult<u32> {
        self.backends
            .invocation_control
            .get_invocation_retries(invocation_id)
            .await
    }

    /// Set an invocation for retry that must not run before `delay` elapses.
    ///
    /// With a zero delay this is exactly [`Self::set_invocation_retry_with_context`].
    /// The not-before time is committed with the Retry status (transactional
    /// publication) or with the queued broker entry. A positive delay on
    /// backends without durable delayed delivery is an error: the retry is
    /// never silently made immediate.
    #[allow(clippy::too_many_arguments)]
    pub async fn set_invocation_retry_after_with_context(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        task_id: &TaskId,
        arguments: BTreeMap<String, Payload>,
        queue_name: &str,
        priority: f64,
        delay: Duration,
    ) -> RustvelloResult<()> {
        if delay.is_zero() {
            return self
                .set_invocation_retry_with_context(
                    invocation_id,
                    runner_id,
                    task_id,
                    arguments,
                    queue_name,
                    priority,
                )
                .await;
        }
        if !self.supports_durable_retry_delay()? {
            return Err(RustvelloError::Configuration {
                message: format!(
                    "invocation {invocation_id}: a retry delay of {} ms needs durable delayed \
                     delivery, which the backends in use (broker {}) do not provide",
                    delay.as_millis(),
                    self.backends.broker.backend_name()
                ),
            });
        }
        if let Some(publication) = self.publication()? {
            publication
                .change(
                    invocation_id,
                    runner_id,
                    PublicationChange::DelayedRetry {
                        route: PublicationRoute {
                            queue: queue_name.into(),
                            priority,
                        },
                        delay,
                    },
                    false,
                )
                .await?;
            return self
                .report_published_status(
                    invocation_id,
                    runner_id,
                    InvocationStatus::Retry,
                    task_id,
                    arguments,
                )
                .await;
        }
        self.set_invocation_status_with_context(
            invocation_id,
            InvocationStatus::Retry,
            runner_id,
            task_id,
            arguments,
        )
        .await?;
        self.backends
            .invocation_control
            .increment_invocation_retries(invocation_id)
            .await?;
        self.backends
            .broker
            .route_invocation_after(invocation_id, Some(task_id), queue_name, priority, delay)
            .await
    }

    /// Cancel an invocation that has not finished yet.
    ///
    /// Semantics:
    /// - already terminal (Success, Failed, Cancelled, ...): nothing changes and
    ///   [`CancelOutcome::AlreadyFinal`] reports the status;
    /// - a step of `then` or `when_all` that has not started: it becomes
    ///   `Cancelled` and never runs, and neither do the steps after it; the runs
    ///   before it are left alone;
    /// - queued, waiting for a retry, or concurrency-controlled: it becomes
    ///   `Cancelled` and will never run (its queued entry is dropped or
    ///   ignored when dequeued);
    /// - running: it becomes `Cancelled` at once; the worker notices within
    ///   `cancellation_check_interval_seconds`, stops awaiting the attempt
    ///   (async bodies are aborted, sync bodies are abandoned) and discards
    ///   any late result. Side effects already performed are not undone.
    ///
    /// Waiters are released and triggers see the `CANCELLED` status.
    pub async fn cancel_invocation(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<CancelOutcome> {
        let deadline = Instant::now() + STEP_START_PATIENCE;
        let current = loop {
            let missing = match self
                .backends
                .invocation_control
                .get_invocation_status(invocation_id)
                .await
            {
                Ok(record) => break record.status,
                Err(error @ RustvelloError::InvocationNotFound { .. }) => error,
                Err(error) => return Err(error),
            };
            if self.cancel_unstarted_step(invocation_id).await? {
                tracing::info!(%invocation_id, "step cancelled before it started");
                return Ok(CancelOutcome::Cancelled);
            }
            // Another process is starting it right now.
            if Instant::now() >= deadline {
                return Err(missing);
            }
            tokio::time::sleep(STEP_START_PAUSE).await;
        };
        if current.is_terminal() {
            return Ok(CancelOutcome::AlreadyFinal(current));
        }
        match self
            .set_invocation_status(invocation_id, InvocationStatus::Cancelled, runner_id)
            .await
        {
            Ok(_) => {}
            // Finished between the read and the write: report what won.
            Err(RustvelloError::InvalidStatusTransition { .. })
            | Err(RustvelloError::StatusRaceCondition { .. }) => {
                let now = self
                    .backends
                    .invocation_control
                    .get_invocation_status(invocation_id)
                    .await?
                    .status;
                return Ok(if now == InvocationStatus::Cancelled {
                    CancelOutcome::Cancelled
                } else {
                    CancelOutcome::AlreadyFinal(now)
                });
            }
            Err(error) => return Err(error),
        }
        if current == InvocationStatus::ConcurrencyControlled {
            // A parked run leaves the parked set (transactional publications
            // already removed it with the status).
            if let Err(error) = self
                .backends
                .invocation_control
                .remove_parked_invocation(invocation_id)
                .await
            {
                tracing::warn!(%invocation_id, "failed to unpark cancelled invocation: {error}");
            }
        }
        if let Err(error) = self
            .release_nontransactional_concurrency_slot(invocation_id)
            .await
        {
            tracing::warn!(%invocation_id, "failed to release concurrency slot after cancel: {error}");
        }
        tracing::info!(%invocation_id, from = %current, "invocation cancelled");
        Ok(CancelOutcome::Cancelled)
    }

    /// Whether the invocation has been cancelled (used by running workers).
    /// The invocation's current status record as the orchestrator stores it.
    pub(crate) async fn current_status(
        &self,
        invocation_id: &InvocationId,
    ) -> Option<rustvello_proto::status::InvocationStatusRecord> {
        self.backends
            .invocation_control
            .get_invocation_status(invocation_id)
            .await
            .ok()
    }

    pub(crate) async fn is_cancelled(&self, invocation_id: &InvocationId) -> bool {
        matches!(
            self.backends
                .invocation_control
                .get_invocation_status(invocation_id)
                .await,
            Ok(record) if record.status == InvocationStatus::Cancelled
        )
    }
}
