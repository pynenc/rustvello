use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tracing::instrument;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{require_not_started, OrchestratorStatus};
use rustvello_core::page::RunCursor;
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::intents::MemQueueIntents;
use super::rate::{MemRateLimits, RateLines};
use super::MemOrchestrator;

impl MemOrchestrator {
    /// The checked status change; `not_started` as in `claim_not_started`.
    async fn change_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: Option<&RunnerId>,
        not_started: bool,
    ) -> RustvelloResult<InvocationStatusRecord> {
        use rustvello_proto::status::status_record_transition;

        let mut state = self.state.lock().await;

        let current = state
            .status_records
            .get(invocation_id.as_str())
            .ok_or_else(|| RustvelloError::InvocationNotFound {
                invocation_id: invocation_id.clone(),
            })?;
        if not_started {
            require_not_started(invocation_id, current.status)?;
        }

        let new_record =
            status_record_transition(Some(current), status, runner_id).map_err(|e| {
                rustvello_core::error::status_machine_error_to_rustvello(
                    e,
                    invocation_id,
                    current.status,
                )
            })?;

        state
            .status_records
            .insert(Arc::from(invocation_id.as_str()), new_record.clone());

        // Update the DTO status as well
        if let Some(dto) = state.invocations.get_mut(invocation_id.as_str()) {
            dto.status = status;
            dto.updated_at = chrono::Utc::now();
        }

        // Prune terminal invocations from CC index to avoid O(n) growth
        if status.is_terminal() {
            if let Some(triples) = state.cc_reverse.remove(invocation_id.as_str()) {
                for key in &triples {
                    if let Some(inv_set) = state.cc_index.get_mut(key) {
                        inv_set.remove(invocation_id.as_str());
                        if inv_set.is_empty() {
                            state.cc_index.remove(key);
                        }
                    }
                }
            }
        }
        drop(state);
        if status.is_terminal() {
            self.ended.notify_waiters();
        }

        Ok(new_record)
    }

    /// An unknown run has ended too: nobody will ever change it.
    async fn any_ended(&self, ids: &[InvocationId]) -> bool {
        let state = self.state.lock().await;
        ids.iter().any(|id| {
            state
                .status_records
                .get(id.as_str())
                .is_none_or(|record| record.status.is_terminal())
        })
    }
}

#[async_trait]
impl OrchestratorStatus for MemOrchestrator {
    fn guarantee_profile(&self) -> Option<&'static str> {
        Some("memory")
    }

    fn rate_limits(&self) -> Option<Arc<dyn rustvello_core::rate::RateLimitStore>> {
        Some(Arc::new(MemRateLimits::new(Arc::clone(&self.state))))
    }

    fn queue_intents(&self) -> Option<Arc<dyn rustvello_core::queue_intent::QueueIntents>> {
        Some(Arc::new(MemQueueIntents(Arc::clone(&self.state))))
    }

    #[instrument(skip(self, call))]
    async fn register_invocation(&self, call: &CallDTO) -> RustvelloResult<InvocationId> {
        let invocation_id = InvocationId::new();
        self.register_invocation_with_id(&invocation_id, call, None)
            .await?;
        Ok(invocation_id)
    }

    #[instrument(skip(self, call), fields(%invocation_id))]
    async fn register_invocation_with_id(
        &self,
        invocation_id: &InvocationId,
        call: &CallDTO,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let dto = InvocationDTO::new(
            invocation_id.clone(),
            call.task_id.clone(),
            call.call_id.clone(),
        );
        let status_record =
            InvocationStatusRecord::new(InvocationStatus::Registered, runner_id.cloned());

        let mut state = self.state.lock().await;
        let submitted = RunCursor::new(dto.created_at, invocation_id.clone());
        let before = state
            .invocations
            .insert(Arc::from(invocation_id.as_str()), dto);
        if let Some(before) = before {
            // Registered again: it has one place in the order, the new one.
            let place = RunCursor::new(before.created_at, invocation_id.clone());
            state.by_submit.remove(&place);
        }
        state.by_submit.insert(submitted);
        state
            .status_records
            .insert(Arc::from(invocation_id.as_str()), status_record.clone());
        state
            .task_invocations
            .entry(call.task_id.to_string())
            .or_default()
            .insert(Arc::from(invocation_id.as_str()));
        state
            .call_invocations
            .entry(call.call_id.to_string())
            .or_default()
            .insert(Arc::from(invocation_id.as_str()));

        Ok(status_record)
    }

    async fn increment_invocation_retries(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<u32> {
        let mut state = self.state.lock().await;
        let count = state
            .retries
            .entry(Arc::from(invocation_id.as_str()))
            .or_insert(0);
        *count += 1;
        Ok(*count)
    }

    async fn get_invocation_retries(&self, invocation_id: &InvocationId) -> RustvelloResult<u32> {
        let state = self.state.lock().await;
        Ok(state
            .retries
            .get(invocation_id.as_str())
            .copied()
            .unwrap_or(0))
    }

    async fn remove_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        let inv_key = invocation_id.as_str();
        // PURGE RECORDS (control, in-memory): every per-invocation record below.
        if let Some(dto) = state.invocations.remove(inv_key) {
            let place = RunCursor::new(dto.created_at, invocation_id.clone());
            state.by_submit.remove(&place);
            let task_key = dto.task_id.to_string();
            if let Some(set) = state.task_invocations.get_mut(&task_key) {
                set.remove(inv_key);
                if set.is_empty() {
                    state.task_invocations.remove(&task_key);
                }
            }
            let call_key = dto.call_id.to_string();
            if let Some(set) = state.call_invocations.get_mut(&call_key) {
                set.remove(inv_key);
                if set.is_empty() {
                    state.call_invocations.remove(&call_key);
                }
            }
        }
        state.status_records.remove(inv_key);
        state.retries.remove(inv_key);
        if let Some(triples) = state.cc_reverse.remove(inv_key) {
            for key in &triples {
                if let Some(inv_set) = state.cc_index.get_mut(key) {
                    inv_set.remove(inv_key);
                    if inv_set.is_empty() {
                        state.cc_index.remove(key);
                    }
                }
            }
        }
        // Waiting edges in both directions.
        state.clear_waiting(inv_key);
        state.release_waiters(inv_key);
        state.unpark(inv_key);
        state.rates.remove(inv_key);
        state.intents.remove(inv_key);
        // The schedule entry goes last.
        state.unschedule_purge(inv_key);
        drop(state);
        self.ended.notify_waiters();
        Ok(())
    }

    async fn get_invocation_status(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let state = self.state.lock().await;
        state
            .status_records
            .get(invocation_id.as_str())
            .cloned()
            .ok_or_else(|| RustvelloError::InvocationNotFound {
                invocation_id: invocation_id.clone(),
            })
    }

    #[instrument(skip(self), fields(%invocation_id, ?status))]
    async fn set_invocation_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        self.change_status(invocation_id, status, runner_id, false)
            .await
    }

    async fn claim_not_started(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        self.change_status(
            invocation_id,
            InvocationStatus::Pending,
            Some(runner_id),
            true,
        )
        .await
    }

    async fn wait_for_end(&self, ids: &[InvocationId], at_most: Duration) -> RustvelloResult<()> {
        let wait = async {
            loop {
                // Listen first, then look: no end falls between the two.
                let ended = self.ended.notified();
                if self.any_ended(ids).await {
                    return;
                }
                ended.await;
            }
        };
        // A hint: that the time is over is no error.
        let _ = tokio::time::timeout(at_most, wait).await;
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "In-Memory"
    }

    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        let state = self.state.lock().await;
        let mut by_status: HashMap<String, usize> = HashMap::new();
        let mut oldest: Option<DateTime<Utc>> = None;
        let mut newest: Option<DateTime<Utc>> = None;
        for record in state.status_records.values() {
            *by_status.entry(format!("{:?}", record.status)).or_default() += 1;
            let ts = record.timestamp;
            oldest = Some(oldest.map_or(ts, |o: DateTime<Utc>| o.min(ts)));
            newest = Some(newest.map_or(ts, |n: DateTime<Utc>| n.max(ts)));
        }
        let mut stats = vec![
            ("Total Invocations", state.invocations.len().to_string()),
            ("Active Runners", state.heartbeats.len().to_string()),
            (
                "Atomic Service Executions",
                state.atomic_timeline.len().to_string(),
            ),
            ("Concurrency Indexed", state.cc_reverse.len().to_string()),
            ("Blocking Waiters", state.waiting_for.len().to_string()),
        ];
        if let Some(dt) = oldest {
            stats.push(("Oldest Record", dt.format("%Y-%m-%d %H:%M:%S").to_string()));
        }
        if let Some(dt) = newest {
            stats.push(("Newest Record", dt.format("%Y-%m-%d %H:%M:%S").to_string()));
        }
        let mut status_entries: Vec<_> = by_status.into_iter().collect();
        status_entries.sort_by_key(|(k, _)| k.clone());
        let status_summary: String = status_entries
            .iter()
            .filter(|(_, c)| *c > 0)
            .map(|(s, c)| format!("{s}: {c}"))
            .collect::<Vec<_>>()
            .join(", ");
        if !status_summary.is_empty() {
            stats.push(("Status Breakdown", status_summary));
        }
        stats
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        state.invocations.clear();
        state.by_submit.clear();
        state.status_records.clear();
        state.task_invocations.clear();
        state.call_invocations.clear();
        state.waiting_for.clear();
        state.waiters.clear();
        state.cc_index.clear();
        state.cc_reverse.clear();
        state.parked.clear();
        state.parked_by_id.clear();
        state.rates = RateLines::default();
        state.intents.clear();
        state.retries.clear();
        // Intentionally keep heartbeats and turns — runners are still alive
        // Intentionally keep atomic_timeline — monitoring history, capped at 200 entries
        state.auto_purge_queue.clear();
        state.auto_purge_by_time.clear();
        drop(state);
        self.ended.notify_waiters();
        Ok(())
    }

    async fn schedule_auto_purge(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        state.unschedule_purge(invocation_id.as_str());
        let id: Arc<str> = Arc::from(invocation_id.as_str());
        let now = Utc::now();
        state.auto_purge_queue.insert(Arc::clone(&id), now);
        state.auto_purge_by_time.insert((now, id));
        Ok(())
    }

    async fn due_for_purge(
        &self,
        older_than: DateTime<Utc>,
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let state = self.state.lock().await;
        Ok(state
            .auto_purge_by_time
            .iter()
            .take_while(|(at, _)| *at <= older_than)
            .take(limit)
            .map(|(_, id)| InvocationId::from_string(Arc::clone(id)))
            .collect())
    }
}
