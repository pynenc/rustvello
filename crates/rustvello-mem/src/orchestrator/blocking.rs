use std::sync::Arc;

use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::OrchestratorBlocking;
use rustvello_core::page::{Order, Page, PageSize};
use rustvello_proto::identifiers::InvocationId;

use super::MemOrchestrator;

#[async_trait]
impl OrchestratorBlocking for MemOrchestrator {
    async fn set_waiting_for(
        &self,
        waiter: &InvocationId,
        waited_on: &InvocationId,
    ) -> RustvelloResult<()> {
        self.set_waiting_for_many(waiter, std::slice::from_ref(waited_on))
            .await
    }

    async fn set_waiting_for_many(
        &self,
        waiter: &InvocationId,
        waited_on: &[InvocationId],
    ) -> RustvelloResult<()> {
        let waiter: Arc<str> = Arc::from(waiter.as_str());
        let mut state = self.state.lock().await;
        for id in waited_on {
            state.add_waiting(&waiter, id);
        }
        Ok(())
    }

    async fn clear_waiting(&self, waiter: &InvocationId) -> RustvelloResult<()> {
        self.state.lock().await.clear_waiting(waiter.as_str());
        Ok(())
    }

    async fn has_waiters(&self, waited_on: &InvocationId) -> RustvelloResult<bool> {
        let state = self.state.lock().await;
        // No set in there is empty.
        Ok(state.waiters.contains_key(waited_on.as_str()))
    }

    async fn list_waiters(
        &self,
        waited_on: &InvocationId,
        after: Option<&InvocationId>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationId, InvocationId>> {
        let state = self.state.lock().await;
        let waiters = state
            .waiters
            .get(waited_on.as_str())
            .into_iter()
            .flatten()
            .map(|id| InvocationId::from_string(Arc::clone(id)));
        let id = InvocationId::clone;
        Ok(Page::pick(waiters, after, size, Order::OldestFirst, id))
    }

    async fn clear_waiters(&self, completed: &InvocationId) -> RustvelloResult<()> {
        self.state.lock().await.release_waiters(completed.as_str());
        Ok(())
    }
}
