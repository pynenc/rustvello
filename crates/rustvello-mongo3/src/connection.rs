use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};

use mongodb::bson::{doc, Document};
use mongodb::options::IndexOptions;
use mongodb::{Client, Database, IndexModel};
use tokio::sync::OnceCell;

use rustvello_core::error::{RustvelloError, RustvelloResult};

use crate::join::JOIN_COL;
use crate::orchestrator::{rate, INTENTS_COL, PLACES_COL};
use crate::payload_store::{CHUNKS_COL, HOLDERS_COL, PAYLOADS_COL};

/// Shared MongoDB connection pool.
///
/// Uses `OnceCell` for lazy, one-time async initialization of the
/// MongoDB `Client`. All backends share the same pool instance via `Arc`.
///
/// Data is isolated by `app_id`: the effective database name is
/// `{db_name}_{app_id}`, so two pools created with different `app_id`
/// values against the same MongoDB instance will not see each other's data.
#[non_exhaustive]
pub struct MongoPool {
    uri: String,
    db_name: String,
    client: OnceCell<Client>,
    /// Whether every index exists, so that a query may name one.
    indexed: AtomicBool,
}

impl MongoPool {
    /// Create a new pool targeting the given MongoDB URI and database name.
    ///
    /// The `app_id` is appended to `db_name` (as `{db_name}_{app_id}`) so
    /// that different applications sharing the same MongoDB cluster are
    /// fully isolated.
    pub fn new(uri: &str, db_name: &str, app_id: &str) -> Self {
        Self::with_options(uri, db_name, app_id, None)
    }

    /// Create a new pool with an explicit maximum pool size.
    ///
    /// When `max_pool_size` is `None`, the MongoDB driver's default (100) is used.
    pub fn with_options(
        uri: &str,
        db_name: &str,
        app_id: &str,
        max_pool_size: Option<u32>,
    ) -> Self {
        Self::build(uri, format!("{db_name}_{app_id}"), max_pool_size)
    }

    /// Create a pool whose database is `db_name` exactly, with no `_{app_id}`
    /// suffix: for operators who provision and grant databases ahead of time.
    ///
    /// Every process of the application (workers, producers, the monitor) must
    /// then use the same `db_name`; nothing else isolates two apps that share it.
    pub fn with_exact_database(uri: &str, db_name: &str, max_pool_size: Option<u32>) -> Self {
        Self::build(uri, db_name.to_owned(), max_pool_size)
    }

    fn build(uri: &str, db_name: String, max_pool_size: Option<u32>) -> Self {
        let mut uri_string = uri.to_string();
        if let Some(size) = max_pool_size {
            // Append maxPoolSize as a connection-string option
            let sep = if uri_string.contains('?') { '&' } else { '?' };
            uri_string = format!("{uri_string}{sep}maxPoolSize={size}");
        }
        Self {
            uri: uri_string,
            db_name,
            client: OnceCell::new(),
            indexed: AtomicBool::new(false),
        }
    }

    /// The database this pool reads and writes (`{db_name}_{app_id}`, or the
    /// exact name given to [`MongoPool::with_exact_database`]). This is the
    /// database the credentials need `readWrite` on.
    pub fn database_name(&self) -> &str {
        &self.db_name
    }

    /// Get (or lazily create) a handle to the configured database.
    ///
    /// On first access this also creates recommended indexes. Missing
    /// indexes only affect performance, so creation failures are logged
    /// but do not prevent startup.
    pub async fn db(&self) -> RustvelloResult<Database> {
        let client = self
            .client
            .get_or_try_init(|| async {
                let c = Client::with_uri_str(&self.uri).await.map_err(|e| {
                    RustvelloError::state_backend(format!("MongoDB connect: {}", e))
                })?;
                // Best-effort index creation on first connect
                match ensure_indexes(&c.database(&self.db_name)).await {
                    Ok(()) => self.indexed.store(true, Ordering::Relaxed),
                    Err(e) => tracing::warn!("MongoDB index creation failed (non-fatal): {e}"),
                }
                Ok::<_, RustvelloError>(c)
            })
            .await?;
        Ok(client.database(&self.db_name))
    }

    pub(crate) fn indexed(&self) -> bool {
        self.indexed.load(Ordering::Relaxed)
    }

    /// Get (or lazily create) a reference to the underlying [`Client`].
    ///
    /// Needed for starting sessions/transactions (the v2 driver's `Database`
    /// does not expose its `Client` publicly).
    pub async fn client(&self) -> RustvelloResult<&Client> {
        // Ensure the client is initialized via db() first
        let _ = self.db().await?;
        Ok(self.client.get().expect("client initialized by db()"))
    }
}

/// The keys of every index, by collection, and which documents it has (`None`: all).
/// A collection may be listed more than once.
fn indexes() -> Vec<(&'static str, Document, Option<Document>)> {
    let all = [
        // Claims sort by priority, then arrival, within one queue. `not_before`
        // comes last so the scan skips delayed entries on the index keys alone,
        // without fetching their documents.
        (
            "broker_queue",
            doc! { "queue_name": 1, "priority": -1, "_id": 1, "not_before": 1 },
        ),
        (
            "broker_queue",
            doc! { "queue_name": 1, "task_id": 1, "priority": -1, "_id": 1, "not_before": 1 },
        ),
        // Removes the entries of one invocation (`forget_invocation`).
        ("broker_queue", doc! { "invocation_id": 1 }),
        ("orch_status", doc! { "task_id": 1 }),
        ("orch_status", doc! { "call_id": 1 }),
        ("orch_status", doc! { "status_name": 1 }),
        // What a run waits for, and the runs somebody waits for.
        ("orch_waiters", doc! { "waiters": 1 }),
        ("orch_atomic_service_timeline", doc! { "start": -1 }),
        ("orch_auto_purge", doc! { "scheduled_at": 1 }),
        // Notes of runs about to be queued, in the order of their pages; places by age.
        (INTENTS_COL, doc! { "noted_at": 1, "_id": 1 }),
        (PLACES_COL, doc! { "at": 1 }),
        ("trg_conditions", doc! { "condition_type": 1 }),
        ("trg_conditions", doc! { "event_code": 1 }),
        ("trg_conditions", doc! { "task_ids": 1 }),
        ("trg_definitions", doc! { "task_id": 1 }),
        ("trg_definitions", doc! { "condition_ids": 1 }),
        (
            "trg_event_records",
            doc! { "event_code": 1, "timestamp": -1 },
        ),
        (
            "trg_event_records",
            doc! { "emitted_by_invocation_id": 1, "timestamp": -1 },
        ),
        ("trg_trigger_run_records", doc! { "claimed_at": -1 }),
        (
            "trg_trigger_run_records",
            doc! { "triggered_invocation_id": 1 },
        ),
        // Conditions still to use, and old used ones; notes of reports by age.
        ("trg_valid_conditions", doc! { "consumed_at": 1 }),
        ("trg_report_notes", doc! { "noted_at": 1, "_id": 1 }),
        // History by runner, by time range and by invocation.
        ("state_history", doc! { "runner_id": 1 }),
        ("state_history", doc! { "timestamp": 1 }),
        ("state_history", doc! { "invocation_id": 1 }),
        ("state_runner_contexts", doc! { "parent_runner_id": 1 }),
        // Retention purge looks up the users of a call and the records owned by an
        // invocation; the longer keys give the pages a stable order without a scan.
        ("state_invocations", doc! { "call_id": 1 }),
        ("state_invocations", doc! { "workflow_id": 1, "_id": 1 }),
        ("state_workflow_data", doc! { "workflow_id": 1 }),
        ("state_workflow_sub_invocations", doc! { "workflow_id": 1 }),
        (
            "state_workflow_sub_invocations",
            doc! { "sub_invocation_id": 1 },
        ),
        (
            "state_workflow_runs",
            doc! { "workflow_type": 1, "_id": -1 },
        ),
        ("state_workflow_runs", doc! { "workflow_type": 1 }),
        // Payloads: last use for the sweep; chunks in order, and by age for orphan
        // cleanup; holders by holder (release) and by payload (sweep).
        (PAYLOADS_COL, doc! { "used_at": 1 }),
        (CHUNKS_COL, doc! { "d": 1, "n": 1 }),
        (CHUNKS_COL, doc! { "at": 1 }),
        (HOLDERS_COL, doc! { "h": 1 }),
        (HOLDERS_COL, doc! { "d": 1 }),
        (JOIN_COL, doc! { "members": 1 }),
        (JOIN_COL, doc! { "state": 1, "created_at": 1 }),
    ];
    all.into_iter()
        .map(|(collection, keys)| (collection, keys, None))
        .chain(rate::indexes())
        .collect()
}

/// [`indexes`] by collection: what one command creates.
fn index_models() -> BTreeMap<&'static str, Vec<IndexModel>> {
    let mut models: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (collection, keys, filter) in indexes() {
        let options = filter.map(|filter| {
            IndexOptions::builder()
                .partial_filter_expression(filter)
                .build()
        });
        let model = IndexModel::builder().keys(keys).options(options).build();
        models.entry(collection).or_default().push(model);
    }
    models
}

/// One command per collection: on a slow disk each command can take a second.
async fn ensure_indexes(db: &Database) -> mongodb::error::Result<()> {
    for (collection, models) in index_models() {
        db.collection::<Document>(collection)
            .create_indexes(models, None)
            .await?;
    }
    Ok(())
}

/// Whether a document with this `_id` exists already.
pub(crate) fn is_duplicate_key(error: &mongodb::error::Error) -> bool {
    error.to_string().contains("E11000")
}

pub(crate) fn mongo_err(e: mongodb::error::Error) -> RustvelloError {
    RustvelloError::state_backend(format!("MongoDB: {}", e))
}

#[cfg(test)]
pub(crate) mod testing {
    use std::sync::Arc;

    use testcontainers::core::{ContainerPort, WaitFor};
    use testcontainers::runners::AsyncRunner;
    use testcontainers::{ContainerAsync, GenericImage};

    use super::MongoPool;

    /// A pool on a new MongoDB 3.6. Keep the first value as long as the pool.
    pub(crate) async fn pool() -> (ContainerAsync<GenericImage>, Arc<MongoPool>) {
        let container = GenericImage::new("mongo", "3.6")
            .with_exposed_port(ContainerPort::Tcp(27017))
            .with_wait_for(WaitFor::message_on_stdout(
                "waiting for connections on port",
            ))
            .start()
            .await
            .unwrap();
        let host = container.get_host().await.unwrap();
        let port = container.get_host_port_ipv4(27017).await.unwrap();
        let uri = format!("mongodb://{host}:{port}/");
        let pool = Arc::new(MongoPool::new(&uri, "unit", "test"));
        (container, pool)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::Arc;

    use mongodb::event::command::{CommandEventHandler, CommandStartedEvent};
    use mongodb::options::ClientOptions;

    use super::*;

    #[test]
    fn pool_stores_uri_and_db_name() {
        let pool = MongoPool::new("mongodb://localhost:27017", "test_db", "my_app");
        assert_eq!(pool.uri, "mongodb://localhost:27017");
        assert_eq!(pool.db_name, "test_db_my_app");
    }

    #[test]
    fn mongo_err_maps_to_storage() {
        use mongodb::error::Error as MongoError;
        let err = MongoError::custom("test error");
        let mapped = mongo_err(err);
        assert!(
            matches!(mapped, RustvelloError::Infrastructure { .. }),
            "expected Infrastructure, got {:?}",
            mapped
        );
    }

    /// Counts the `createIndexes` commands that a client sends.
    #[derive(Default)]
    struct IndexCommands(AtomicUsize);

    impl CommandEventHandler for IndexCommands {
        fn handle_command_started_event(&self, event: CommandStartedEvent) {
            if event.command_name == "createIndexes" {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn one_command_creates_all_indexes_of_a_collection() {
        let (_server, pool) = testing::pool().await;
        let sent = Arc::new(IndexCommands::default());
        let mut options = ClientOptions::parse(&pool.uri).await.unwrap();
        options.command_event_handler = Some(Arc::clone(&sent) as Arc<dyn CommandEventHandler>);
        let db = Client::with_options(options).unwrap().database("counted");

        ensure_indexes(&db).await.unwrap();
        let models = index_models();
        assert!(models["broker_queue"].len() > 1);
        assert_eq!(sent.0.load(Ordering::Relaxed), models.len());
        for (collection, expected) in &models {
            let found = db
                .collection::<Document>(collection)
                .list_index_names()
                .await
                .unwrap();
            // And the one of `_id`.
            assert_eq!(found.len(), expected.len() + 1, "{collection}: {found:?}");
        }
    }
}
