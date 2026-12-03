use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustvello_core::broker::Broker;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::payload::{PayloadManager, PayloadStore, StoredPayload};
use rustvello_core::state_backend::StateBackend;
use rustvello_core::trigger::TriggerManager;
use rustvello_proto::config::PayloadConfig;
use rustvello_proto::payload::PayloadRef;

/// Private collection of runtime ports used by orchestration use cases.
///
/// Keeping this bundle private prevents application and runner code from
/// sequencing backend calls by reaching through the orchestration service.
#[derive(Clone)]
pub(super) struct RuntimeBackends {
    pub(super) invocation_control: Arc<dyn InvocationControlBackend>,
    pub(super) state_backend: Arc<dyn StateBackend>,
    pub(super) broker: Arc<dyn Broker>,
    pub(super) payloads: Arc<PayloadManager>,
    pub(super) trigger_manager: Option<TriggerManager>,
}

impl RuntimeBackends {
    pub(super) fn new(
        invocation_control: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        broker: Arc<dyn Broker>,
        payloads: Arc<PayloadManager>,
        trigger_manager: Option<TriggerManager>,
    ) -> Self {
        Self {
            invocation_control,
            state_backend,
            broker,
            payloads,
            trigger_manager,
        }
    }

    pub(super) fn for_runner(
        invocation_control: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        broker: Arc<dyn Broker>,
        trigger_manager: Option<TriggerManager>,
        payloads: Option<Arc<PayloadManager>>,
    ) -> Self {
        let payloads = payloads.unwrap_or_else(inline_only_payloads);
        Self::new(
            invocation_control,
            state_backend,
            broker,
            payloads,
            trigger_manager,
        )
    }
}

/// A payload manager for a runner built without a payload store: values
/// under the inline threshold work, a large value fails with a clear error.
fn inline_only_payloads() -> Arc<PayloadManager> {
    Arc::new(PayloadManager::new(
        Arc::new(InlineOnlyPayloadStore),
        PayloadConfig::default(),
    ))
}

/// Store of a runner that was given no payload store. It holds nothing:
/// storing or reading a large value is a configuration error.
struct InlineOnlyPayloadStore;

fn no_store(action: &str, digest: &str) -> RustvelloError {
    RustvelloError::Configuration {
        message: format!(
            "cannot {action} stored payload {digest}: this runner has no payload store. \
             Build it from the app (into_runner) or give it the backend's payload store \
             with `with_payloads`"
        ),
    }
}

#[async_trait::async_trait]
impl PayloadStore for InlineOnlyPayloadStore {
    async fn put(&self, meta: &PayloadRef, _bytes: &[u8]) -> RustvelloResult<()> {
        Err(no_store("write", &meta.digest))
    }

    async fn get(&self, digest: &str) -> RustvelloResult<StoredPayload> {
        Err(no_store("read", digest))
    }

    async fn meta(&self, _digest: &str) -> RustvelloResult<Option<PayloadRef>> {
        Ok(None)
    }

    async fn hold(&self, _holder: &str, _digests: &[String]) -> RustvelloResult<()> {
        Ok(())
    }

    async fn release(&self, _holder: &str) -> RustvelloResult<()> {
        Ok(())
    }

    async fn sweep(&self, _used_before: DateTime<Utc>) -> RustvelloResult<usize> {
        Ok(0)
    }

    async fn purge(&self) -> RustvelloResult<()> {
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "InlineOnly"
    }
}
