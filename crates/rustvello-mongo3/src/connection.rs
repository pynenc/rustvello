use std::sync::atomic::{AtomicBool, Ordering};

use mongodb::{Client, Database};
use tokio::sync::OnceCell;

use rustvello_core::error::{RustvelloError, RustvelloResult};

use crate::indexes::ensure_indexes;
use crate::orchestrator::upgrade::adopt_listed_runs;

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
                adopt_listed_runs(&c.database(&self.db_name)).await?;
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
    use crate::databases::TestDatabase;

    /// Keeps the database of a test from other tests, and its container alive.
    pub(crate) type Guard = (TestDatabase, Option<ContainerAsync<GenericImage>>);

    /// A pool with a database of its own, on the MongoDB 3.6 that
    /// `RUSTVELLO_MONGODB3_URI` names, or on a new one. Keep the first value as long
    /// as the pool.
    pub(crate) async fn pool() -> (Guard, Arc<MongoPool>) {
        let (container, uri) = if let Ok(uri) = std::env::var("RUSTVELLO_MONGODB3_URI") {
            (None, uri)
        } else {
            let (container, uri) = start().await;
            (Some(container), uri)
        };
        let database = TestDatabase::lease(&uri).await;
        let pool = MongoPool::with_exact_database(&uri, &database.name, None);
        ((database, container), Arc::new(pool))
    }

    async fn start() -> (ContainerAsync<GenericImage>, String) {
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
        (container, format!("mongodb://{host}:{port}/"))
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
