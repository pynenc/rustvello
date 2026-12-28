use std::sync::atomic::{AtomicBool, Ordering};

use mongodb::{Client, Database};
use tokio::sync::OnceCell;

use rustvello_core::error::{RustvelloError, RustvelloResult};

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

/// Create indexes that are important for query performance.
async fn ensure_indexes(db: &Database) -> Result<(), mongodb::error::Error> {
    use mongodb::IndexModel;

    // Claims sort by priority, then arrival, within one queue. `not_before`
    // comes last so the scan skips delayed entries on the index keys alone,
    // without fetching their documents.
    let broker_col = db.collection::<mongodb::bson::Document>("broker_queue");
    broker_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! {
                    "queue_name": 1,
                    "priority": -1,
                    "_id": 1,
                    "not_before": 1,
                })
                .build(),
            None,
        )
        .await?;
    broker_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! {
                    "queue_name": 1,
                    "task_id": 1,
                    "priority": -1,
                    "_id": 1,
                    "not_before": 1,
                })
                .build(),
            None,
        )
        .await?;

    // Removes the entries of one invocation (`forget_invocation`).
    broker_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "invocation_id": 1 })
                .build(),
            None,
        )
        .await?;

    let status_col = db.collection::<mongodb::bson::Document>("orch_status");
    status_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "task_id": 1 })
                .build(),
            None,
        )
        .await?;
    status_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "call_id": 1 })
                .build(),
            None,
        )
        .await?;
    status_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "status_name": 1 })
                .build(),
            None,
        )
        .await?;

    let cond_col = db.collection::<mongodb::bson::Document>("trg_conditions");
    cond_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "condition_type": 1 })
                .build(),
            None,
        )
        .await?;
    cond_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "event_code": 1 })
                .build(),
            None,
        )
        .await?;
    cond_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "task_ids": 1 })
                .build(),
            None,
        )
        .await?;

    let trigger_col = db.collection::<mongodb::bson::Document>("trg_definitions");
    trigger_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "task_id": 1 })
                .build(),
            None,
        )
        .await?;
    trigger_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "condition_ids": 1 })
                .build(),
            None,
        )
        .await?;

    let event_record_col = db.collection::<mongodb::bson::Document>("trg_event_records");
    event_record_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "event_code": 1, "timestamp": -1 })
                .build(),
            None,
        )
        .await?;
    event_record_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "emitted_by_invocation_id": 1, "timestamp": -1 })
                .build(),
            None,
        )
        .await?;
    let trigger_run_record_col =
        db.collection::<mongodb::bson::Document>("trg_trigger_run_records");
    trigger_run_record_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "claimed_at": -1 })
                .build(),
            None,
        )
        .await?;
    trigger_run_record_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "triggered_invocation_id": 1 })
                .build(),
            None,
        )
        .await?;

    // Conditions still to use, and old used ones; notes of reports by age
    for (collection, keys) in [
        (
            "trg_valid_conditions",
            mongodb::bson::doc! { "consumed_at": 1 },
        ),
        (
            "trg_report_notes",
            mongodb::bson::doc! { "noted_at": 1, "_id": 1 },
        ),
    ] {
        db.collection::<mongodb::bson::Document>(collection)
            .create_index(IndexModel::builder().keys(keys).build(), None)
            .await?;
    }

    // What a run waits for, and the runs somebody waits for
    db.collection::<mongodb::bson::Document>("orch_waiters")
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "waiters": 1 })
                .build(),
            None,
        )
        .await?;

    // State backend: history indexes for runner and time-range queries
    let history_col = db.collection::<mongodb::bson::Document>("state_history");
    history_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "runner_id": 1 })
                .build(),
            None,
        )
        .await?;
    history_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "timestamp": 1 })
                .build(),
            None,
        )
        .await?;
    history_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "invocation_id": 1 })
                .build(),
            None,
        )
        .await?;

    // State backend: runner contexts index for parent lookups
    let runner_col = db.collection::<mongodb::bson::Document>("state_runner_contexts");
    runner_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "parent_runner_id": 1 })
                .build(),
            None,
        )
        .await?;

    // Retention purge lookups: call users and records owned by an invocation.
    for (collection, field) in [
        ("state_invocations", "call_id"),
        ("state_workflow_data", "workflow_id"),
        ("state_workflow_sub_invocations", "workflow_id"),
        ("state_workflow_sub_invocations", "sub_invocation_id"),
    ] {
        db.collection::<mongodb::bson::Document>(collection)
            .create_index(
                IndexModel::builder()
                    .keys(mongodb::bson::doc! { field: 1 })
                    .build(),
                None,
            )
            .await?;
    }

    // Payload store: last-used time for the sweep; chunks by payload in
    // order, and by age for orphan cleanup; holders by holder (release) and
    // by payload (sweep).
    for (collection, keys) in [
        (
            crate::payload_store::PAYLOADS_COL,
            mongodb::bson::doc! { "used_at": 1 },
        ),
        (
            crate::payload_store::CHUNKS_COL,
            mongodb::bson::doc! { "d": 1, "n": 1 },
        ),
        (
            crate::payload_store::CHUNKS_COL,
            mongodb::bson::doc! { "at": 1 },
        ),
        (
            crate::payload_store::HOLDERS_COL,
            mongodb::bson::doc! { "h": 1 },
        ),
        (
            crate::payload_store::HOLDERS_COL,
            mongodb::bson::doc! { "d": 1 },
        ),
    ] {
        db.collection::<mongodb::bson::Document>(collection)
            .create_index(IndexModel::builder().keys(keys).build(), None)
            .await?;
    }

    // Cover membership filtering and stable page order without a collection scan.
    db.collection::<mongodb::bson::Document>("state_invocations")
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "workflow_id": 1, "_id": 1 })
                .build(),
            None,
        )
        .await?;
    db.collection::<mongodb::bson::Document>("state_workflow_runs")
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "workflow_type": 1, "_id": -1 })
                .build(),
            None,
        )
        .await?;

    // State backend: workflow runs index
    let wf_runs_col = db.collection::<mongodb::bson::Document>("state_workflow_runs");
    wf_runs_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "workflow_type": 1 })
                .build(),
            None,
        )
        .await?;

    let atomic_timeline_col =
        db.collection::<mongodb::bson::Document>("orch_atomic_service_timeline");
    atomic_timeline_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "start": -1 })
                .build(),
            None,
        )
        .await?;

    let auto_purge_col = db.collection::<mongodb::bson::Document>("orch_auto_purge");
    auto_purge_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "scheduled_at": 1 })
                .build(),
            None,
        )
        .await?;

    // Notes of runs about to be queued, in the order of their pages; places by age.
    for (collection, keys) in [
        (
            crate::orchestrator::INTENTS_COL,
            mongodb::bson::doc! { "noted_at": 1, "_id": 1 },
        ),
        (
            crate::orchestrator::PLACES_COL,
            mongodb::bson::doc! { "at": 1 },
        ),
    ] {
        db.collection::<mongodb::bson::Document>(collection)
            .create_index(IndexModel::builder().keys(keys).build(), None)
            .await?;
    }

    let join_col = db.collection::<mongodb::bson::Document>(crate::join::JOIN_COL);
    join_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "members": 1 })
                .build(),
            None,
        )
        .await?;
    join_col
        .create_index(
            IndexModel::builder()
                .keys(mongodb::bson::doc! { "state": 1, "created_at": 1 })
                .build(),
            None,
        )
        .await?;

    for (collection, keys, filter) in crate::orchestrator::rate::indexes() {
        let options = mongodb::options::IndexOptions::builder()
            .partial_filter_expression(filter)
            .build();
        db.collection::<mongodb::bson::Document>(collection)
            .create_index(
                IndexModel::builder().keys(keys).options(options).build(),
                None,
            )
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
}
