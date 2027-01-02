//! Integration tests using testcontainers to run suite tests against real MongoDB.
//!
//! These tests require Docker to be running. Run with:
//!
//! ```bash
//! cargo test -p rustvello-mongo -- --ignored          # only Docker tests
//! cargo test -p rustvello-mongo -- --include-ignored   # all tests
//! ```
//!
//! Each test starts a standalone server, unless `RUSTVELLO_MONGODB_URI` names a
//! server to share. `make test-fault-mongo` runs them so on a replica set, where
//! the backend uses transactions, and on a standalone server.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::guarantees::{MONGODB, MONGODB_STANDALONE};
use rustvello_core::orchestrator::OrchestratorStatus as _;
use rustvello_core::payload::{PayloadStore, StoredPayload};
use rustvello_mongo::prelude::*;
use rustvello_proto::payload::PayloadRef;
use rustvello_test_suite::lifecycle::BackendTriple;
use rustvello_test_suite::purge::PurgeBackends;
use testcontainers::{runners::AsyncRunner, ImageExt};
use testcontainers_modules::mongo::Mongo;

use databases::TestDatabase;

#[path = "common/databases.rs"]
mod databases;

/// A started container; `None` when the server is shared.
type Container = Option<testcontainers::ContainerAsync<Mongo>>;

/// Keeps the databases of a test from other tests, and its container alive.
type Guard = (Vec<TestDatabase>, Container);

/// The server named by `RUSTVELLO_MONGODB_URI`, or a freshly started container.
async fn mongo_server() -> (Container, String) {
    if let Ok(uri) = std::env::var("RUSTVELLO_MONGODB_URI") {
        return (None, uri);
    }
    let container = Mongo::default().with_tag("7").start().await.unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(27017).await.unwrap();
    (Some(container), format!("mongodb://{host}:{port}/"))
}

/// A database that no other test uses now. The pool is connected as an application
/// does it, so that transactions are used when the server has them.
async fn connect(uri: &str) -> (TestDatabase, Arc<MongoPool>) {
    let database = TestDatabase::lease(uri).await;
    let pool = MongoPool::with_exact_database(uri, &database.name, None);
    pool.connect().await.unwrap();
    (database, Arc::new(pool))
}

async fn mongo_pool() -> (Guard, Arc<MongoPool>) {
    let (container, uri) = mongo_server().await;
    let (database, pool) = connect(&uri).await;
    ((vec![database], container), pool)
}

async fn make_broker() -> (Guard, MongoBroker) {
    let (c, pool) = mongo_pool().await;
    (c, MongoBroker::new(pool))
}

async fn make_orchestrator() -> (Guard, MongoOrchestrator) {
    let (c, pool) = mongo_pool().await;
    (c, MongoOrchestrator::new(pool))
}

async fn make_state_backend() -> (Guard, MongoStateBackend) {
    let (c, pool) = mongo_pool().await;
    (c, MongoStateBackend::new(pool))
}

async fn make_trigger_store() -> (Guard, MongoTriggerStore) {
    let (c, pool) = mongo_pool().await;
    (c, MongoTriggerStore::new(pool))
}

/// A payload store that keeps its container running while a test uses it.
struct ContainerPayloadStore {
    _container: Guard,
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

async fn make_triple() -> (Guard, BackendTriple) {
    let (container, pool) = mongo_pool().await;
    let triple = BackendTriple {
        broker: Arc::new(MongoBroker::new(Arc::clone(&pool))),
        orchestrator: Arc::new(MongoOrchestrator::new(Arc::clone(&pool))),
        state_backend: Arc::new(MongoStateBackend::new(pool)),
    };
    (container, triple)
}

async fn make_purge_backends() -> (Guard, PurgeBackends) {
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

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn suite_broker_queued_runs() {
        let (_c, broker) = make_broker().await;
        rustvello_test_suite::broker::test_queued_runs(&broker).await;
    }
}

mod waited_delivery_suite {
    use super::*;
    rustvello_test_suite::waited_delivery_suite!(ignored: make_broker().await);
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

/// The store beside another queue. The publication of a replica set runs its suite
/// in `src/acceptance/suites.rs`.
mod rate_suite {
    use super::*;
    rustvello_test_suite::rate_store_suite!(ignored: make_triple().await);
}

/// On a replica set too: the queue may be in another system.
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
    let (container, uri) = mongo_server().await;
    let (database_a, pool_a) = connect(&uri).await;
    let (database_b, pool_b) = connect(&uri).await;
    (
        (vec![database_a, database_b], container),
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

#[tokio::test]
#[ignore = "requires Docker"]
async fn declared_guarantees_match_ports() {
    let (_container, pool) = mongo_pool().await;
    rustvello_test_suite::trigger::test_declared_guarantees(
        &MongoOrchestrator::new(Arc::clone(&pool)),
        &MongoTriggerStore::new(pool),
    );
}

/// The server decides, and the matrix row, the publication and the pool agree.
/// Fails if a standalone server is taken for one with transactions: the driver
/// itself says that it has them.
#[tokio::test]
#[ignore = "requires Docker"]
async fn the_server_decides_what_is_promised() {
    let (_c, uri) = mongo_server().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let hello = client
        .database("admin")
        .run_command(mongodb::bson::doc! { "hello": 1 })
        .await
        .unwrap();
    let replica_set = hello.contains_key("setName");
    let (_database, pool) = connect(&uri).await;
    let orchestrator = MongoOrchestrator::new(Arc::clone(&pool));
    assert_eq!(pool.transactions(), replica_set);
    assert_eq!(orchestrator.runtime_publication().is_some(), replica_set);
    let row = if replica_set {
        MONGODB
    } else {
        MONGODB_STANDALONE
    };
    assert_eq!(orchestrator.guarantee_profile(), Some(row));
}
