//! Integration tests using testcontainers to run suite tests against real MongoDB 3.6.
//!
//! These tests require Docker to be running. Run with:
//!
//! ```bash
//! cargo test -p rustvello-mongo3 -- --ignored          # only Docker tests
//! cargo test -p rustvello-mongo3 -- --include-ignored   # all tests
//! ```
//!
//! Each test starts a server, unless `RUSTVELLO_MONGODB3_URI` names one to share.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::payload::{PayloadStore, StoredPayload};
use rustvello_mongo3::prelude::*;
use rustvello_proto::payload::PayloadRef;
use rustvello_test_suite::lifecycle::BackendTriple;
use rustvello_test_suite::purge::PurgeBackends;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::GenericImage;

use databases::TestDatabase;

#[path = "common/databases.rs"]
mod databases;

fn mongo36_image() -> GenericImage {
    GenericImage::new("mongo", "3.6")
        .with_exposed_port(ContainerPort::Tcp(27017))
        .with_wait_for(WaitFor::message_on_stdout(
            "waiting for connections on port",
        ))
}

/// A started container; `None` when the server is shared.
type Container = Option<testcontainers::ContainerAsync<GenericImage>>;

/// Keeps the databases of a test from other tests, and its container alive.
type Guard = (Vec<TestDatabase>, Container);

/// The server named by `RUSTVELLO_MONGODB3_URI`, or a freshly started container.
async fn mongo_server() -> (Container, String) {
    if let Ok(uri) = std::env::var("RUSTVELLO_MONGODB3_URI") {
        return (None, uri);
    }
    let container = mongo36_image().start().await.unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(27017).await.unwrap();
    (Some(container), format!("mongodb://{host}:{port}/"))
}

/// A database that no other test uses now.
async fn new_pool(uri: &str) -> (TestDatabase, Arc<MongoPool>) {
    let database = TestDatabase::lease(uri).await;
    let pool = MongoPool::with_exact_database(uri, &database.name, None);
    (database, Arc::new(pool))
}

async fn mongo_pool() -> (Guard, Arc<MongoPool>) {
    let (container, uri) = mongo_server().await;
    let (database, pool) = new_pool(&uri).await;
    ((vec![database], container), pool)
}

async fn make_broker() -> (Guard, Mongo3Broker) {
    let (c, pool) = mongo_pool().await;
    (c, Mongo3Broker::new(pool))
}

async fn make_orchestrator() -> (Guard, Mongo3Orchestrator) {
    let (c, pool) = mongo_pool().await;
    (c, Mongo3Orchestrator::new(pool))
}

async fn make_state_backend() -> (Guard, Mongo3StateBackend) {
    let (c, pool) = mongo_pool().await;
    (c, Mongo3StateBackend::new(pool))
}

async fn make_trigger_store() -> (Guard, Mongo3TriggerStore) {
    let (c, pool) = mongo_pool().await;
    (c, Mongo3TriggerStore::new(pool))
}

/// A payload store that keeps its container running while a test uses it.
struct ContainerPayloadStore {
    _container: Guard,
    store: Mongo3PayloadStore,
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
        store: Mongo3PayloadStore::new(pool),
    }
}

async fn make_triple() -> (Guard, BackendTriple) {
    let (container, pool) = mongo_pool().await;
    let triple = BackendTriple {
        broker: Arc::new(Mongo3Broker::new(Arc::clone(&pool))),
        orchestrator: Arc::new(Mongo3Orchestrator::new(Arc::clone(&pool))),
        state_backend: Arc::new(Mongo3StateBackend::new(pool)),
    };
    (container, triple)
}

async fn make_purge_backends() -> (Guard, PurgeBackends) {
    let (container, pool) = mongo_pool().await;
    let backends = PurgeBackends {
        orchestrator: Arc::new(Mongo3Orchestrator::new(Arc::clone(&pool))),
        state_backend: Arc::new(Mongo3StateBackend::new(Arc::clone(&pool))),
        payload_store: Arc::new(Mongo3PayloadStore::new(pool)),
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

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn suite_broker_queued_runs() {
        let (_c, broker) = make_broker().await;
        rustvello_test_suite::broker::test_queued_runs(&broker).await;
    }
}

/// This broker does not pick the next run itself, and says so.
mod next_delivery_suite {
    use super::*;
    rustvello_test_suite::next_delivery_suite!(ignored: make_triple().await);
}

mod orchestrator_suite {
    use super::*;
    rustvello_test_suite::async_orchestrator_suite!(make_orchestrator());
}

mod waited_delivery_suite {
    use super::*;
    rustvello_test_suite::waited_delivery_suite!(ignored: make_broker().await);
}

mod waiting_suite {
    use super::*;
    rustvello_test_suite::waiting_suite!(ignored: make_orchestrator().await);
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

mod rate_suite {
    use super::*;
    rustvello_test_suite::rate_store_suite!(ignored: make_triple().await);
}

mod queue_intent_suite {
    use super::*;
    rustvello_test_suite::queue_intent_suite!(ignored: make_triple().await);
}

mod lifecycle_suite {
    use super::*;
    rustvello_test_suite::async_lifecycle_suite!(make_triple());
}

/// Two full backend sets with a database each on the same server.
async fn make_isolation_pair() -> (
    Guard,
    Mongo3Broker,
    Mongo3Broker,
    Mongo3Orchestrator,
    Mongo3Orchestrator,
    Mongo3StateBackend,
    Mongo3StateBackend,
    Mongo3TriggerStore,
    Mongo3TriggerStore,
    Mongo3PayloadStore,
    Mongo3PayloadStore,
) {
    let (container, uri) = mongo_server().await;
    let (database_a, pool_a) = new_pool(&uri).await;
    let (database_b, pool_b) = new_pool(&uri).await;
    (
        (vec![database_a, database_b], container),
        Mongo3Broker::new(Arc::clone(&pool_a)),
        Mongo3Broker::new(Arc::clone(&pool_b)),
        Mongo3Orchestrator::new(Arc::clone(&pool_a)),
        Mongo3Orchestrator::new(Arc::clone(&pool_b)),
        Mongo3StateBackend::new(Arc::clone(&pool_a)),
        Mongo3StateBackend::new(Arc::clone(&pool_b)),
        Mongo3TriggerStore::new(Arc::clone(&pool_a)),
        Mongo3TriggerStore::new(Arc::clone(&pool_b)),
        Mongo3PayloadStore::new(Arc::clone(&pool_a)),
        Mongo3PayloadStore::new(Arc::clone(&pool_b)),
    )
}

mod isolation_suite {
    use super::*;
    rustvello_test_suite::async_isolation_suite!(make_isolation_pair());
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn declared_guarantees_match_ports() {
    let (_container, pool) = mongo_pool().await;
    rustvello_test_suite::trigger::test_declared_guarantees(
        &Mongo3Orchestrator::new(Arc::clone(&pool)),
        &Mongo3TriggerStore::new(pool),
    );
}
