//! End the attempt of a waiting workflow, and wake it with a signal.
//!
//! Most backends do each in one transaction. The others write one thing after
//! another, and each side looks again after its last write: the suspend for a signal
//! that arrived meanwhile, the signal for a workflow that began to wait meanwhile. A
//! suspend cut short by a crash is finished by the note of `queueing.rs`; a wake-up
//! lost with the sender of a signal by sending it again, or by [`RECHECK`].

use std::time::Duration;

use chrono::Utc;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::history_note::HistoryNote;
use rustvello_core::publication::{PublicationChange, PublicationRoute, SuspendPublication};
use rustvello_core::steps::{validate_name, Suspended};
use rustvello_core::suspension::{
    get_waiting, signal_key, SignalOutcome, WaitKind, Waiting, RECHECK, WAITING_KEY,
};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::payload::Payload;
use rustvello_proto::status::InvocationStatus;
use serde::{Deserialize, Serialize};

use super::Orchestrator;

/// Longest single delay on a broker that rounds delays up.
const LONGEST_HOP: Duration = Duration::from_secs(8 * 24 * 3600);

/// The queue is stored with the wait, because the process that sends the signal
/// may not know the task.
#[derive(Serialize, Deserialize)]
struct WaitingRoute {
    queue: String,
    priority: f64,
}

#[derive(Serialize)]
struct StoredWaiting<'a> {
    #[serde(flatten)]
    waiting: &'a Waiting,
    #[serde(flatten)]
    route: WaitingRoute,
}

/// How long the queued entry stays hidden.
fn delivery_delay(waiting: &Waiting, rounds_up: bool) -> Duration {
    let left = waiting.until.map_or(RECHECK, |until| {
        (until - Utc::now()).to_std().unwrap_or_default()
    });
    if rounds_up && left > Duration::from_secs(2) {
        // Rounding adds at most 42 %, so 70 % never arrives late; the body
        // then finds that it is early and waits for the rest.
        left.mul_f64(0.7).min(LONGEST_HOP)
    } else {
        left
    }
}

impl Orchestrator {
    /// End `attempt` of a workflow that has to wait. Uses up no retry and
    /// reports no status change to triggers: nothing failed.
    pub(crate) async fn suspend_invocation(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        task_id: &TaskId,
        config: &TaskConfig,
        suspended: Suspended,
        attempt: u32,
    ) -> RustvelloResult<()> {
        let signal_key = (suspended.kind == WaitKind::Signal).then(|| signal_key(&suspended.name));
        let waiting = Waiting {
            kind: suspended.kind,
            name: suspended.name,
            until: suspended.until,
            since: Utc::now(),
            attempt,
        };
        let stored = StoredWaiting {
            waiting: &waiting,
            route: WaitingRoute {
                queue: config.queue.clone(),
                priority: config.priority,
            },
        };
        let stored = Payload::Inline(serde_json::to_string(&stored).map_err(serialization)?);
        let delay = delivery_delay(&waiting, self.backends.broker.rounds_delays_up());

        let publication = self.publication()?;
        if let Some(publication) = &publication {
            if publication.suspends_in_transaction() {
                publication
                    .change(
                        invocation_id,
                        runner_id,
                        PublicationChange::Suspend(SuspendPublication {
                            route: PublicationRoute {
                                queue: config.queue.clone(),
                                priority: config.priority,
                            },
                            delay,
                            waiting: stored,
                            signal_key,
                        }),
                        false,
                    )
                    .await?;
                return Ok(());
            }
        }

        // The status write checks that this attempt still owns the run, so
        // everything else comes after it. A process that dies in between leaves
        // the note, without the delay: the body runs again and waits again.
        let mut noted = None;
        if let Some(publication) = publication {
            publication
                .change(
                    invocation_id,
                    runner_id,
                    PublicationChange::Status(InvocationStatus::Retry),
                    false,
                )
                .await?;
        } else {
            let (queue, priority) = (&config.queue, config.priority);
            noted = Some(
                self.note_queueing(invocation_id, task_id, queue, priority, Duration::ZERO)
                    .await?,
            );
            let record = self
                .backends
                .invocation_control
                .set_invocation_status(invocation_id, InvocationStatus::Retry, Some(runner_id))
                .await?;
            let note = HistoryNote::suspended(&waiting).to_string();
            let history = InvocationHistory::new(invocation_id.clone(), record, Some(note))
                .with_runner(runner_id.clone());
            self.backends.state_backend.add_history(&history).await?;
        }
        self.backends
            .state_backend
            .set_workflow_data(invocation_id, WAITING_KEY, &stored)
            .await?;
        if let Some(intent) = &noted {
            self.queue_noted(intent, delay).await?;
        } else {
            self.queue(
                invocation_id,
                task_id,
                &config.queue,
                config.priority,
                delay,
            )
            .await?;
        }
        if let Some(key) = signal_key {
            if self.has_workflow_data(invocation_id, &key).await? {
                self.queue(
                    invocation_id,
                    task_id,
                    &config.queue,
                    config.priority,
                    Duration::ZERO,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Store the signal `name` of a workflow and wake it if it waits for it.
    /// `value` is JSON.
    pub(crate) async fn send_signal(
        &self,
        workflow_id: &InvocationId,
        name: &str,
        value: String,
    ) -> RustvelloResult<SignalOutcome> {
        validate_name(name)?;
        serde_json::from_str::<serde::de::IgnoredAny>(&value).map_err(serialization)?;
        let state = &self.backends.state_backend;
        let invocation = state.get_invocation(workflow_id).await?;
        if invocation
            .workflow
            .as_ref()
            .is_none_or(|workflow| workflow.workflow_id != *workflow_id)
        {
            return Err(RustvelloError::Configuration {
                message: format!(
                    "invocation {workflow_id} is not a workflow, so it cannot receive the signal {name:?}"
                ),
            });
        }
        let value = self
            .payloads()
            .seal_for(
                workflow_id.as_str(),
                &format!("signal {name:?} of workflow {workflow_id}"),
                value,
            )
            .await?;
        if let Some(publication) = self.publication()? {
            if publication.suspends_in_transaction() {
                return publication.send_signal(workflow_id, name, &value).await;
            }
        }

        let control = &self.backends.invocation_control;
        let status = control.get_invocation_status(workflow_id).await?.status;
        if status.is_terminal() {
            return Ok(SignalOutcome::Finished);
        }
        let key = signal_key(name);
        let outcome = if self.has_workflow_data(workflow_id, &key).await? {
            SignalOutcome::AlreadySent
        } else {
            state.set_workflow_data(workflow_id, &key, &value).await?;
            SignalOutcome::Accepted
        };
        // Also for a repeated signal: the first sender may have died here.
        let status = control.get_invocation_status(workflow_id).await?.status;
        let waits = get_waiting(state.as_ref(), workflow_id, status)
            .await?
            .is_some_and(|waiting| waiting.is_for_signal(name));
        if waits {
            if let Some(Payload::Inline(text)) =
                state.get_workflow_data(workflow_id, WAITING_KEY).await?
            {
                let route: WaitingRoute = serde_json::from_str(&text).map_err(serialization)?;
                self.queue(
                    workflow_id,
                    &invocation.task_id,
                    &route.queue,
                    route.priority,
                    Duration::ZERO,
                )
                .await?;
            }
        }
        Ok(outcome)
    }

    /// Whether the invocation is a workflow that is waiting, or due after a wait.
    pub(crate) async fn is_waking(&self, invocation_id: &InvocationId) -> RustvelloResult<bool> {
        let state = self.backends.state_backend.as_ref();
        Ok(get_waiting(state, invocation_id, InvocationStatus::Retry)
            .await?
            .is_some())
    }

    async fn has_workflow_data(&self, id: &InvocationId, key: &str) -> RustvelloResult<bool> {
        let value = self
            .backends
            .state_backend
            .get_workflow_data(id, key)
            .await?;
        Ok(value.is_some())
    }
}

fn serialization(error: serde_json::Error) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("signal or wait: {error}"),
    }
}
