//! Integration tests using testcontainers to run suite tests against real MongoDB.
//!
//! These tests require Docker to be running. Run with:
//!
//! ```bash
//! cargo test -p rustvello-mongo -- --ignored          # only Docker tests
//! cargo test -p rustvello-mongo -- --include-ignored   # all tests
//! ```

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::payload::{PayloadStore, StoredPayload};
use rustvello_mongo::prelude::*;
use rustvello_proto::payload::PayloadRef;
use rustvello_test_suite::lifecycle::BackendTriple;
use rustvello_test_suite::purge::PurgeBackends;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::mongo::Mongo;

/// Start a Mongo container and return a `MongoPool`.
async fn mongo_pool() -> (testcontainers::ContainerAsync<Mongo>, Arc<MongoPool>) {
    let container = Mongo::default().start().await.unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(27017).await.unwrap();
    let uri = format!("mongodb://{host}:{port}/");
    let pool = Arc::new(MongoPool::new(&uri, "rustvello_test", "test"));
    (container, pool)
}

async fn make_broker() -> (testcontainers::ContainerAsync<Mongo>, MongoBroker) {
    let (c, pool) = mongo_pool().await;
    (c, MongoBroker::new(pool))
}

async fn make_orchestrator() -> (testcontainers::ContainerAsync<Mongo>, MongoOrchestrator) {
    let (c, pool) = mongo_pool().await;
    (c, MongoOrchestrator::new(pool))
}

async fn make_state_backend() -> (testcontainers::ContainerAsync<Mongo>, MongoStateBackend) {
    let (c, pool) = mongo_pool().await;
    (c, MongoStateBackend::new(pool))
}

async fn make_trigger_store() -> (testcontainers::ContainerAsync<Mongo>, MongoTriggerStore) {
    let (c, pool) = mongo_pool().await;
    (c, MongoTriggerStore::new(pool))
}

/// A payload store that keeps its container running while a test uses it.
struct ContainerPayloadStore {
    _container: testcontainers::ContainerAsync<Mongo>,
    store: MongoPayloadStore,
}

#[async_trait]
impl PayloadStore for ContainerPayloadStore {
    async fn put(&self, meta: &PayloadRef, bytes: &[u8]) -> RustvelloResult<()> {
        self.store.put(meta, bytes).await
    }

    async fn get(&self, digest: &str) -> RustvelloResult<StoredPayload> {
        self.store.get(digest).await
    }

    async fn meta(&self, digest: &str) -> RustvelloResult<Option<PayloadRef>> {
        self.store.meta(digest).await
    }

    async fn hold(&self, holder: &str, digests: &[String]) -> RustvelloResult<()> {
        self.store.hold(holder, digests).await
    }

    async fn release(&self, holder: &str) -> RustvelloResult<()> {
        self.store.release(holder).await
    }

    async fn sweep(&self, used_before: DateTime<Utc>) -> RustvelloResult<usize> {
        self.store.sweep(used_before).await
    }

    async fn purge(&self) -> RustvelloResult<()> {
        self.store.purge().await
    }

    fn backend_name(&self) -> &'static str {
        self.store.backend_name()
    }

    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        self.store.usage_stats().await
    }
}

async fn make_payload_store() -> ContainerPayloadStore {
    let (container, pool) = mongo_pool().await;
    ContainerPayloadStore {
        _container: container,
        store: MongoPayloadStore::new(pool),
    }
}

async fn make_triple() -> (testcontainers::ContainerAsync<Mongo>, BackendTriple) {
    let (container, pool) = mongo_pool().await;
    let triple = BackendTriple {
        broker: Arc::new(MongoBroker::new(Arc::clone(&pool))),
        orchestrator: Arc::new(MongoOrchestrator::new(Arc::clone(&pool))),
        state_backend: Arc::new(MongoStateBackend::new(pool)),
    };
    (container, triple)
}

async fn make_purge_backends() -> (testcontainers::ContainerAsync<Mongo>, PurgeBackends) {
    let (container, pool) = mongo_pool().await;
    let backends = PurgeBackends {
        orchestrator: Arc::new(MongoOrchestrator::new(Arc::clone(&pool))),
        state_backend: Arc::new(MongoStateBackend::new(Arc::clone(&pool))),
        payload_store: Arc::new(MongoPayloadStore::new(pool)),
    };
    (container, backends)
}

mod purge_suite {
    use super::*;
    rustvello_test_suite::async_purge_suite!(make_purge_backends());
}

mod broker_suite {
    use super::*;
    rustvello_test_suite::async_broker_suite!(make_broker());

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn suite_broker_forget_invocation() {
        let (_c, broker) = make_broker().await;
        rustvello_test_suite::broker::test_forget_invocation(&broker).await;
    }
}

mod orchestrator_suite {
    use super::*;
    rustvello_test_suite::async_orchestrator_suite!(make_orchestrator());
}

mod state_backend_suite {
    use super::*;
    rustvello_test_suite::async_state_backend_suite!(make_state_backend());
}

mod join_suite {
    use super::*;
    rustvello_test_suite::async_join_suite!(make_state_backend());
}

mod trigger_suite {
    use super::*;
    rustvello_test_suite::async_trigger_suite!(make_trigger_store());
}

mod payload_store_suite {
    use super::*;
    rustvello_test_suite::payload_store_suite!(ignored: make_payload_store().await);
}

mod concurrency_suite {
    use super::*;
    rustvello_test_suite::async_concurrency_suite!(make_orchestrator());
}

mod lifecycle_suite {
    use super::*;
    rustvello_test_suite::async_lifecycle_suite!(make_triple());
}

/// Create two full backend sets with different app_ids sharing the same container.
async fn make_isolation_pair() -> (
    testcontainers::ContainerAsync<Mongo>,
    MongoBroker,
    MongoBroker,
    MongoOrchestrator,
    MongoOrchestrator,
    MongoStateBackend,
    MongoStateBackend,
    MongoTriggerStore,
    MongoTriggerStore,
    MongoPayloadStore,
    MongoPayloadStore,
) {
    let container = Mongo::default().start().await.unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(27017).await.unwrap();
    let uri = format!("mongodb://{host}:{port}/");

    let pool_a = Arc::new(MongoPool::new(&uri, "rustvello_test", "app_a"));
    let pool_b = Arc::new(MongoPool::new(&uri, "rustvello_test", "app_b"));

    (
        container,
        MongoBroker::new(Arc::clone(&pool_a)),
        MongoBroker::new(Arc::clone(&pool_b)),
        MongoOrchestrator::new(Arc::clone(&pool_a)),
        MongoOrchestrator::new(Arc::clone(&pool_b)),
        MongoStateBackend::new(Arc::clone(&pool_a)),
        MongoStateBackend::new(Arc::clone(&pool_b)),
        MongoTriggerStore::new(Arc::clone(&pool_a)),
        MongoTriggerStore::new(Arc::clone(&pool_b)),
        MongoPayloadStore::new(Arc::clone(&pool_a)),
        MongoPayloadStore::new(Arc::clone(&pool_b)),
    )
}

mod isolation_suite {
    use super::*;
    rustvello_test_suite::async_isolation_suite!(make_isolation_pair());
}
