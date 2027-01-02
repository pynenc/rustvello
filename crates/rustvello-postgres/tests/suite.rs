//! Integration tests using testcontainers to run suite tests against real PostgreSQL.
//!
//! These tests require Docker to be running. Run with:
//!
//! ```bash
//! cargo test -p rustvello-postgres -- --ignored          # only Docker tests
//! cargo test -p rustvello-postgres -- --include-ignored   # all tests
//! ```

use std::sync::Arc;

use rustvello_core::error::RustvelloResult;
use rustvello_core::payload::{PayloadStore, StoredPayload};
use rustvello_postgres::prelude::*;
use rustvello_proto::payload::PayloadRef;
use rustvello_test_suite::lifecycle::BackendTriple;
use rustvello_test_suite::purge::PurgeBackends;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;

/// Keeps a started container alive; `None` when reusing a server.
type Guard = Option<testcontainers::ContainerAsync<Postgres>>;

/// Connection string of an existing server (`RUSTVELLO_POSTGRES_DSN`), or a
/// freshly started container. Every connection below uses a unique app id, so
/// tests sharing one server stay isolated in separate schemas.
async fn postgres_server() -> (Guard, String) {
    if let Ok(dsn) = std::env::var("RUSTVELLO_POSTGRES_DSN") {
        return (None, dsn);
    }
    // The runtime refuses a server with fsync=off; testcontainers-modules turns it off by default.
    let container = Postgres::default()
        .with_fsync_enabled()
        .start()
        .await
        .unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let conn = format!("host={host} port={port} user=postgres password=postgres dbname=postgres");
    (Some(container), conn)
}

fn unique_app(prefix: &str) -> String {
    format!(
        "{prefix}_{}",
        rustvello_proto::identifiers::RunnerId::new()
            .to_string()
            .replace('-', "")
    )
}

/// Connect to a Postgres server and return a connected `Database`.
async fn postgres_db() -> (Guard, Arc<Database>) {
    let (container, conn) = postgres_server().await;
    let db = Arc::new(Database::connect(&conn, &unique_app("test")).await.unwrap());
    (container, db)
}

async fn make_broker() -> (Guard, PostgresBroker) {
    let (c, db) = postgres_db().await;
    (c, PostgresBroker::new(db))
}

async fn make_orchestrator() -> (Guard, PostgresOrchestrator) {
    let (c, db) = postgres_db().await;
    (c, PostgresOrchestrator::new(db))
}

async fn make_state_backend() -> (Guard, PostgresStateBackend) {
    let (c, db) = postgres_db().await;
    (c, PostgresStateBackend::new(db))
}

async fn make_trigger_store() -> (Guard, PostgresTriggerStore) {
    let (c, db) = postgres_db().await;
    (c, PostgresTriggerStore::new(db))
}

/// A payload store that keeps its container alive while a test uses it.
struct HeldPayloadStore {
    _guard: Guard,
    store: PostgresPayloadStore,
}

#[async_trait::async_trait]
impl PayloadStore for HeldPayloadStore {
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
    async fn sweep(&self, used_before: chrono::DateTime<chrono::Utc>) -> RustvelloResult<usize> {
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

async fn make_payload_store() -> HeldPayloadStore {
    let (guard, db) = postgres_db().await;
    HeldPayloadStore {
        _guard: guard,
        store: PostgresPayloadStore::new(db),
    }
}

async fn make_triple() -> (Guard, BackendTriple) {
    let (container, db) = postgres_db().await;
    let triple = BackendTriple {
        broker: Arc::new(PostgresBroker::new(Arc::clone(&db))),
        orchestrator: Arc::new(PostgresOrchestrator::new(Arc::clone(&db))),
        state_backend: Arc::new(PostgresStateBackend::new(db)),
    };
    (container, triple)
}

async fn make_purge_backends() -> (Guard, PurgeBackends) {
    let (container, db) = postgres_db().await;
    let backends = PurgeBackends {
        orchestrator: Arc::new(PostgresOrchestrator::new(Arc::clone(&db))),
        state_backend: Arc::new(PostgresStateBackend::new(Arc::clone(&db))),
        payload_store: Arc::new(PostgresPayloadStore::new(db)),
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
    async fn suite_broker_queued_runs() {
        let (_c, broker) = make_broker().await;
        rustvello_test_suite::broker::test_queued_runs(&broker).await;
    }
}

mod orchestrator_suite {
    use super::*;
    rustvello_test_suite::async_orchestrator_suite!(make_orchestrator());
}

mod suspension_suite {
    use super::*;
    rustvello_test_suite::suspension_suite!(ignored: make_triple().await);
}

mod waited_delivery_suite {
    use super::*;
    rustvello_test_suite::waited_delivery_suite!(ignored: make_broker().await);
}

mod waiting_suite {
    use super::*;
    rustvello_test_suite::waiting_suite!(ignored: make_orchestrator().await);
}

mod rate_suite {
    use super::*;
    rustvello_test_suite::rate_publication_suite!(ignored: make_triple().await);
}

mod publication_suite {
    use super::*;
    rustvello_test_suite::publication_suite!(ignored: make_triple().await);
}

mod next_delivery_suite {
    use super::*;
    rustvello_test_suite::next_delivery_suite!(ignored: make_triple().await);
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

/// Two sets of backends sharing the same Postgres instance but different app_ids.
async fn make_isolation_pair() -> (
    Guard,
    PostgresBroker,
    PostgresBroker,
    PostgresOrchestrator,
    PostgresOrchestrator,
    PostgresStateBackend,
    PostgresStateBackend,
    PostgresTriggerStore,
    PostgresTriggerStore,
    PostgresPayloadStore,
    PostgresPayloadStore,
) {
    let (container, conn) = postgres_server().await;

    let db_a = Arc::new(
        Database::connect(&conn, &unique_app("app_a"))
            .await
            .unwrap(),
    );
    let db_b = Arc::new(
        Database::connect(&conn, &unique_app("app_b"))
            .await
            .unwrap(),
    );

    (
        container,
        PostgresBroker::new(Arc::clone(&db_a)),
        PostgresBroker::new(Arc::clone(&db_b)),
        PostgresOrchestrator::new(Arc::clone(&db_a)),
        PostgresOrchestrator::new(Arc::clone(&db_b)),
        PostgresStateBackend::new(Arc::clone(&db_a)),
        PostgresStateBackend::new(Arc::clone(&db_b)),
        PostgresTriggerStore::new(Arc::clone(&db_a)),
        PostgresTriggerStore::new(Arc::clone(&db_b)),
        PostgresPayloadStore::new(Arc::clone(&db_a)),
        PostgresPayloadStore::new(Arc::clone(&db_b)),
    )
}

mod isolation_suite {
    use super::*;
    rustvello_test_suite::async_isolation_suite!(make_isolation_pair());
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn declared_guarantees_match_ports() {
    let (_container, db) = postgres_db().await;
    rustvello_test_suite::trigger::test_declared_guarantees(
        &PostgresOrchestrator::new(Arc::clone(&db)),
        &PostgresTriggerStore::new(db),
    );
}
