//! Notes of the runs about to be queued, beside the statuses.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::Mutex;

use rustvello_core::error::RustvelloResult;
use rustvello_core::queue_intent::{QueueIntent, QueueIntents};
use rustvello_proto::identifiers::InvocationId;

use super::OrchestratorState;

pub(super) struct MemQueueIntents(pub(super) Arc<Mutex<OrchestratorState>>);

#[async_trait]
impl QueueIntents for MemQueueIntents {
    async fn note(&self, intent: &QueueIntent) -> RustvelloResult<()> {
        let id = Arc::from(intent.invocation_id.as_str());
        self.0.lock().await.intents.insert(id, intent.clone());
        Ok(())
    }

    async fn clear(&self, invocation_id: &InvocationId, token: i64) -> RustvelloResult<()> {
        let mut state = self.0.lock().await;
        let id = invocation_id.as_str();
        if state.intents.get(id).is_some_and(|i| i.token == token) {
            state.intents.remove(id);
        }
        Ok(())
    }

    async fn take_over(&self, token: i64, new: &QueueIntent) -> RustvelloResult<bool> {
        let mut state = self.0.lock().await;
        match state.intents.get_mut(new.invocation_id.as_str()) {
            Some(held) if held.token == token => {
                *held = new.clone();
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn open(
        &self,
        noted_before: DateTime<Utc>,
        after: Option<(DateTime<Utc>, InvocationId)>,
        limit: usize,
    ) -> RustvelloResult<Vec<QueueIntent>> {
        let place = |intent: &QueueIntent| {
            let id = intent.invocation_id.as_str().to_owned();
            (intent.noted_at, id)
        };
        let after = after.map(|(at, id)| (at, id.as_str().to_owned()));
        let state = self.0.lock().await;
        let mut open: Vec<QueueIntent> = state
            .intents
            .values()
            .filter(|intent| intent.noted_at <= noted_before)
            .filter(|intent| after.as_ref().is_none_or(|after| place(intent) > *after))
            .cloned()
            .collect();
        open.sort_by_key(place);
        open.truncate(limit);
        Ok(open)
    }
}
