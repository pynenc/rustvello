//! Runs reach their queue also when a process dies on the way.
//!
//! For backends that do not change the status and the queue in one transaction:
//! note the run, write its status, queue it, drop the note. Maintenance queues what
//! is still noted; see [`rustvello_core::queue_intent`]. Taking a run goes the other
//! way round: its entry stays, hidden, until the run is `Pending`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::failpoints;
use rustvello_core::queue_intent::{QueueIntent, QueueIntents, INTENT_GRACE};
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;

use super::Orchestrator;

/// Notes read at a time.
const PAGE: usize = 500;

impl Orchestrator {
    /// Note that a run is about to be queued. Call it just before the status that
    /// says so is written, and [`Self::queue_noted`] after it. When the status is
    /// refused, leave the note: it may have replaced that of the winner, and
    /// maintenance finds out what became of the run.
    pub(super) async fn note_queueing(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        queue: &str,
        priority: f64,
        delay: Duration,
    ) -> RustvelloResult<QueueIntent> {
        let intent = QueueIntent::new(
            invocation_id.clone(),
            task_id.clone(),
            queue,
            priority,
            delay,
        );
        if let Some(store) = self.backends.invocation_control.queue_intents() {
            store.note(&intent).await?;
        }
        failpoints::boundary("queue.noted", invocation_id.as_str()).await?;
        Ok(intent)
    }

    /// Queue a noted run, hidden for `delay`, and drop the note.
    pub(super) async fn queue_noted(
        &self,
        intent: &QueueIntent,
        delay: Duration,
    ) -> RustvelloResult<()> {
        let id = &intent.invocation_id;
        failpoints::boundary("queue.status", id.as_str()).await?;
        self.queue(id, &intent.task_id, &intent.queue, intent.priority, delay)
            .await?;
        failpoints::boundary("queue.queued", id.as_str()).await?;
        self.drop_note(intent).await;
        Ok(())
    }

    pub(super) async fn queue(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        queue: &str,
        priority: f64,
        delay: Duration,
    ) -> RustvelloResult<()> {
        let broker = &self.backends.broker;
        if delay.is_zero() {
            broker
                .route_invocation_with_options(invocation_id, Some(task_id), queue, priority)
                .await
        } else {
            broker
                .route_invocation_after(invocation_id, Some(task_id), queue, priority, delay)
                .await
        }
    }

    /// The run is queued. A note that stays costs one more queue entry.
    pub(super) async fn drop_note(&self, intent: &QueueIntent) {
        let Some(store) = self.backends.invocation_control.queue_intents() else {
            return;
        };
        let id = &intent.invocation_id;
        if let Err(error) = store.clear(id, intent.token).await {
            tracing::warn!(invocation_id = %id, %error, "note of a queued run not dropped");
        }
    }

    /// Remove the queue entry of a delivery whose run is safe without it. A failure
    /// brings the entry back, and then the run refuses it.
    pub(super) async fn settle(&self, invocation_id: &InvocationId, entry: Option<i64>) {
        let Some(entry) = entry else { return };
        if matches!(self.publication(), Ok(Some(_))) {
            return;
        }
        if let Err(error) = self.backends.broker.settle(invocation_id, entry).await {
            tracing::warn!(%invocation_id, %error, "queue entry of a taken run not removed");
        }
    }

    /// Queue the runs a process noted and, by all signs, did not queue before it
    /// died. Any worker can do it: the note holds the queue.
    ///
    /// Returns the number of runs queued.
    pub(crate) async fn sweep_noted_runs(&self, app_config: &AppConfig) -> RustvelloResult<u32> {
        if self.publication()?.is_some() {
            return Ok(0);
        }
        let Some(store) = self.backends.invocation_control.queue_intents() else {
            return Ok(0);
        };
        let grace = INTENT_GRACE.min(Duration::from_secs(app_config.max_pending_seconds));
        let noted_before = Utc::now() - grace;
        let mut queued = 0;
        let mut after = None;
        loop {
            let page = store.open(noted_before, after, PAGE).await?;
            let Some(last) = page.last() else { break };
            after = Some((last.noted_at, last.invocation_id.clone()));
            let is_last = page.len() < PAGE;
            let ids: Vec<InvocationId> = page.iter().map(|i| i.invocation_id.clone()).collect();
            let statuses: HashMap<InvocationId, InvocationStatus> = self
                .backends
                .invocation_control
                .get_invocation_statuses(&ids)
                .await?
                .into_iter()
                .collect();
            let again = self
                .at_once
                .each(&page, |intent| {
                    let status = statuses.get(&intent.invocation_id).copied();
                    self.queue_again(&store, intent, status)
                })
                .await;
            for (intent, again) in page.iter().zip(again) {
                match again {
                    Ok(true) => queued += 1,
                    Ok(false) => {}
                    Err(error) => {
                        let id = &intent.invocation_id;
                        tracing::warn!(invocation_id = %id, %error, "noted run not queued; the next pass repeats it");
                    }
                }
            }
            if is_last {
                break;
            }
        }
        if queued > 0 {
            tracing::warn!("{queued} run(s) queued again: a process died before it did");
        }
        Ok(queued)
    }

    /// Queue one noted run if its status says that it belongs in a queue.
    async fn queue_again(
        &self,
        store: &Arc<dyn QueueIntents>,
        intent: &QueueIntent,
        status: Option<InvocationStatus>,
    ) -> RustvelloResult<bool> {
        match status {
            Some(
                InvocationStatus::Registered | InvocationStatus::Rerouted | InvocationStatus::Retry,
            ) => {}
            // Never registered, so its submission was never confirmed; or over.
            None => {
                self.drop_note(intent).await;
                return Ok(false);
            }
            Some(status) if status.is_terminal() => {
                self.drop_note(intent).await;
                return Ok(false);
            }
            // A worker has it. If the one that wrote this note died before the
            // status, recovery finds the run and writes a note of its own.
            Some(_) => return Ok(false),
        }
        let mine = intent.renewed();
        if !store.take_over(intent.token, &mine).await? {
            return Ok(false);
        }
        self.queue_noted(&mine, mine.delay()).await?;
        Ok(true)
    }
}

/// Whether the refusal of a claim says that its queue entry is of no use any more.
pub(super) fn is_final_refusal(error: &RustvelloError) -> bool {
    matches!(
        error,
        RustvelloError::InvalidStatusTransition { .. } | RustvelloError::InvocationNotFound { .. }
    )
}
