//! Integration tests using the shared test suite.

use rustvello_sqlite::db::Database;
use std::sync::Arc;

fn make_db() -> Arc<Database> {
    Arc::new(Database::in_memory().unwrap())
}

mod broker_suite {
    use super::*;
    use rustvello_sqlite::broker::SqliteBroker;
    rustvello_test_suite::broker_suite!(SqliteBroker::new(make_db()));

    #[tokio::test]
    async fn suite_broker_queued_runs() {
        rustvello_test_suite::broker::test_queued_runs(&SqliteBroker::new(make_db())).await;
    }
}

mod waited_delivery_suite {
    use super::*;
    use rustvello_sqlite::broker::SqliteBroker;
    rustvello_test_suite::waited_delivery_suite!(((), SqliteBroker::new(make_db())));
}

mod orchestrator_suite {
    use super::*;
    use rustvello_sqlite::orchestrator::SqliteOrchestrator;
    rustvello_test_suite::orchestrator_suite!(SqliteOrchestrator::new(make_db()));
}

mod waiting_suite {
    use super::*;
    use rustvello_sqlite::orchestrator::SqliteOrchestrator;
    rustvello_test_suite::waiting_suite!(((), SqliteOrchestrator::new(make_db())));
}

fn make_triple() -> rustvello_test_suite::lifecycle::BackendTriple {
    use rustvello_sqlite::broker::SqliteBroker;
    use rustvello_sqlite::orchestrator::SqliteOrchestrator;
    use rustvello_sqlite::state_backend::SqliteStateBackend;

    let db = make_db();
    rustvello_test_suite::lifecycle::BackendTriple {
        broker: Arc::new(SqliteBroker::new(Arc::clone(&db))),
        orchestrator: Arc::new(SqliteOrchestrator::new(Arc::clone(&db))),
        state_backend: Arc::new(SqliteStateBackend::new(db)),
    }
}

mod rate_suite {
    use super::*;
    rustvello_test_suite::rate_publication_suite!(((), make_triple()));
}

mod publication_suite {
    use super::*;
    rustvello_test_suite::publication_suite!(((), make_triple()));
}

mod next_delivery_suite {
    use super::*;
    rustvello_test_suite::next_delivery_suite!(((), make_triple()));
}

mod suspension_suite {
    use super::*;
    rustvello_test_suite::suspension_suite!(((), make_triple()));
}

mod state_backend_suite {
    use super::*;
    use rustvello_sqlite::state_backend::SqliteStateBackend;
    rustvello_test_suite::state_backend_suite!(SqliteStateBackend::new(make_db()));
}

mod join_suite {
    use super::*;
    use rustvello_sqlite::state_backend::SqliteStateBackend;
    rustvello_test_suite::join_suite!(SqliteStateBackend::new(make_db()));
}

mod trigger_suite {
    use super::*;
    use rustvello_sqlite::trigger::SqliteTriggerStore;
    rustvello_test_suite::trigger_suite!(SqliteTriggerStore::new(make_db()));
}

mod payload_store_suite {
    use super::*;
    use rustvello_sqlite::payload_store::SqlitePayloadStore;
    rustvello_test_suite::payload_store_suite!(in_process: SqlitePayloadStore::new(make_db()));
}

mod concurrency_suite {
    use super::*;
    use rustvello_sqlite::orchestrator::SqliteOrchestrator;
    rustvello_test_suite::concurrency_suite!(SqliteOrchestrator::new(make_db()));
}

mod lifecycle_suite {
    use super::*;
    rustvello_test_suite::lifecycle_suite!(make_triple());
}

mod purge_suite {
    use super::*;
    use rustvello_sqlite::orchestrator::SqliteOrchestrator;
    use rustvello_sqlite::payload_store::SqlitePayloadStore;
    use rustvello_sqlite::state_backend::SqliteStateBackend;
    use rustvello_test_suite::purge::PurgeBackends;

    rustvello_test_suite::purge_suite!({
        let db = make_db();
        PurgeBackends {
            orchestrator: Arc::new(SqliteOrchestrator::new(Arc::clone(&db))),
            state_backend: Arc::new(SqliteStateBackend::new(Arc::clone(&db))),
            payload_store: Arc::new(SqlitePayloadStore::new(db)),
        }
    });
}

/// SQLite isolation test: two file-based databases with different app_ids
/// sharing the same base path.
mod isolation_suite {
    use super::*;
    use rustvello_sqlite::broker::SqliteBroker;
    use rustvello_sqlite::orchestrator::SqliteOrchestrator;
    use rustvello_sqlite::payload_store::SqlitePayloadStore;
    use rustvello_sqlite::state_backend::SqliteStateBackend;
    use rustvello_sqlite::trigger::SqliteTriggerStore;

    fn make_isolation_pair() -> (
        tempfile::TempDir,
        SqliteBroker,
        SqliteBroker,
        SqliteOrchestrator,
        SqliteOrchestrator,
        SqliteStateBackend,
        SqliteStateBackend,
        SqliteTriggerStore,
        SqliteTriggerStore,
        SqlitePayloadStore,
        SqlitePayloadStore,
    ) {
        // A unique temp dir per test avoids lock contention; it is removed
        // when the test drops it (callers keep it alive as `_dir`).
        let dir = tempfile::Builder::new()
            .prefix("rustvello_iso_")
            .tempdir()
            .unwrap();
        let base = dir.path().join("test.db");

        let db_a = Arc::new(Database::open(&base, "app_a").unwrap());
        let db_b = Arc::new(Database::open(&base, "app_b").unwrap());

        (
            dir,
            SqliteBroker::new(Arc::clone(&db_a)),
            SqliteBroker::new(Arc::clone(&db_b)),
            SqliteOrchestrator::new(Arc::clone(&db_a)),
            SqliteOrchestrator::new(Arc::clone(&db_b)),
            SqliteStateBackend::new(Arc::clone(&db_a)),
            SqliteStateBackend::new(Arc::clone(&db_b)),
            SqliteTriggerStore::new(Arc::clone(&db_a)),
            SqliteTriggerStore::new(Arc::clone(&db_b)),
            SqlitePayloadStore::new(Arc::clone(&db_a)),
            SqlitePayloadStore::new(Arc::clone(&db_b)),
        )
    }

    #[tokio::test]
    async fn suite_isolation_broker() {
        let (_dir, ba, bb, _, _, _, _, _, _, _, _) = make_isolation_pair();
        rustvello_test_suite::isolation::test_broker_isolation(&ba, &bb).await;
    }

    #[tokio::test]
    async fn suite_isolation_orchestrator() {
        let (_dir, _, _, oa, ob, _, _, _, _, _, _) = make_isolation_pair();
        rustvello_test_suite::isolation::test_orchestrator_isolation(&oa, &ob).await;
    }

    #[tokio::test]
    async fn suite_isolation_state_backend() {
        let (_dir, _, _, _, _, sa, sb, _, _, _, _) = make_isolation_pair();
        rustvello_test_suite::isolation::test_state_backend_isolation(&sa, &sb).await;
    }

    #[tokio::test]
    async fn suite_isolation_trigger_store() {
        let (_dir, _, _, _, _, _, _, ta, tb, _, _) = make_isolation_pair();
        rustvello_test_suite::isolation::test_trigger_store_isolation(&ta, &tb).await;
    }

    #[tokio::test]
    async fn suite_isolation_payload_store() {
        let (_dir, _, _, _, _, _, _, _, _, pa, pb) = make_isolation_pair();
        rustvello_test_suite::isolation::test_payload_store_isolation(&pa, &pb).await;
    }
}

#[test]
fn declared_guarantees_match_ports() {
    let db = make_db();
    rustvello_test_suite::trigger::test_declared_guarantees(
        &rustvello_sqlite::orchestrator::SqliteOrchestrator::new(Arc::clone(&db)),
        &rustvello_sqlite::trigger::SqliteTriggerStore::new(db),
    );
}
