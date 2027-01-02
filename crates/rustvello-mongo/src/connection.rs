use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, Document};
use mongodb::error::{ErrorKind, WriteFailure};
use mongodb::options::{
    Acknowledgment, ClientOptions, DatabaseOptions, ReadPreference, SelectionCriteria, WriteConcern,
};
use mongodb::{Client, Database};
use tokio::sync::OnceCell;

use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use rustvello_core::guarantees::{MONGODB, MONGODB_STANDALONE};
use rustvello_core::publication::PublicationDomain;

use crate::indexes::{ensure_collections, ensure_indexes};
use crate::orchestrator::upgrade::adopt_listed_runs;

/// MongoDB refuses a longer application name.
const MAX_APP_NAME_BYTES: usize = 128;

/// `maxWireVersion` of MongoDB 4.4, the oldest server whose transactions we use.
const OLDEST_WITH_TRANSACTIONS: i32 = 9;

const LOOK_EVERY: Duration = Duration::from_secs(1);

const ORCHESTRATOR: u8 = 1;
const STATE_BACKEND: u8 = 2;

const GUARANTEES_PAGE: &str = "https://rustvello.readthedocs.io/en/latest/guarantees.html";

/// Shared MongoDB connection pool.
///
/// Uses `OnceCell` for one-time async initialization of the MongoDB `Client`. All
/// backends share the same pool instance via `Arc`.
///
/// Data is isolated by `app_id`: the effective database name is
/// `{db_name}_{app_id}`, so two pools created with different `app_id`
/// values against the same MongoDB instance will not see each other's data.
#[non_exhaustive]
pub struct MongoPool {
    uri: String,
    db_name: String,
    /// Used unless the address has an `appName`.
    app_name: String,
    connection: OnceCell<Connection>,
    domain: PublicationDomain,
    /// Which backends were built on this pool, as bits.
    backends: AtomicU8,
    last_look: Mutex<Option<Instant>>,
}

struct Connection {
    client: Client,
    app_name: String,
    /// Fixed for the life of the pool, so that all its backends agree.
    mode: Mode,
    /// Whether all indexes exist, so that a query may name one.
    indexed: bool,
}

/// What the pool found when it connected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// No transactions: a standalone or old server, or a pool that was used
    /// before [`MongoPool::connect`].
    Separate,
    ReplicaSet,
    Sharded,
}

impl Mode {
    /// Read the answer to `hello`. The driver is no help: it says that a
    /// standalone server supports transactions.
    fn of(hello: &Document) -> Self {
        let new_enough = hello
            .get_i32("maxWireVersion")
            .is_ok_and(|version| version >= OLDEST_WITH_TRANSACTIONS);
        if !new_enough {
            Self::Separate
        } else if hello.contains_key("setName") {
            Self::ReplicaSet
        } else if hello.get_str("msg").is_ok_and(|kind| kind == "isdbgrid") {
            Self::Sharded
        } else {
            Self::Separate
        }
    }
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
        Self::build(uri, format!("{db_name}_{app_id}"), app_id, max_pool_size)
    }

    /// Create a pool whose database is `db_name` exactly, with no `_{app_id}`
    /// suffix: for operators who provision and grant databases ahead of time.
    ///
    /// Every process of the application (workers, producers, the monitor) must
    /// then use the same `db_name`; nothing else isolates two apps that share it.
    pub fn with_exact_database(uri: &str, db_name: &str, max_pool_size: Option<u32>) -> Self {
        Self::build(uri, db_name.to_owned(), db_name, max_pool_size)
    }

    fn build(uri: &str, db_name: String, app: &str, max_pool_size: Option<u32>) -> Self {
        let mut uri_string = uri.to_string();
        if let Some(size) = max_pool_size {
            // Append maxPoolSize as a connection-string option
            let sep = if uri_string.contains('?') { '&' } else { '?' };
            uri_string = format!("{uri_string}{sep}maxPoolSize={size}");
        }
        Self {
            uri: uri_string,
            db_name,
            app_name: application_name(app),
            connection: OnceCell::new(),
            domain: Arc::from(ObjectId::new().to_hex()),
            backends: AtomicU8::new(0),
            last_look: Mutex::new(None),
        }
    }

    /// The database this pool reads and writes (`{db_name}_{app_id}`, or the
    /// exact name given to [`MongoPool::with_exact_database`]). This is the
    /// database the credentials need `readWrite` on.
    pub fn database_name(&self) -> &str {
        &self.db_name
    }

    /// Connect, find out whether the server has transactions, and create the
    /// collections and indexes. Call it before the first use of the pool, as
    /// `Rustvello::builder().build()` and Python's `create_backends` do.
    ///
    /// On a replica set the pool then uses transactions, and everything must have
    /// been created, or this fails. A pool used before it is connected stays
    /// without transactions for its whole life.
    pub async fn connect(&self) -> RustvelloResult<()> {
        self.connection
            .get_or_try_init(|| self.open(true))
            .await
            .map(|_| ())
    }

    /// Whether a submission and the end of an attempt are transactions. False
    /// before [`Self::connect`].
    pub fn transactions(&self) -> bool {
        self.connection
            .get()
            .is_some_and(|connection| connection.mode != Mode::Separate)
    }

    /// Shared by the backends of this pool, only with transactions.
    pub fn domain(&self) -> Option<PublicationDomain> {
        self.transactions().then(|| Arc::clone(&self.domain))
    }

    /// The row of the guarantee matrix. No test covers sharded clusters yet, so
    /// they are only promised what a standalone server gives.
    pub(crate) fn guarantee_profile(&self) -> &'static str {
        match self.connection.get().map(|connection| connection.mode) {
            Some(Mode::ReplicaSet) => MONGODB,
            _ => MONGODB_STANDALONE,
        }
    }

    /// Called by the constructor of the orchestrator.
    pub(crate) fn note_orchestrator(&self) {
        self.backends.fetch_or(ORCHESTRATOR, Ordering::Relaxed);
    }

    /// Called by the constructor of the state backend.
    pub(crate) fn note_state_backend(&self) {
        self.backends.fetch_or(STATE_BACKEND, Ordering::Relaxed);
    }

    /// Whether the claim of a run removes its queue entry, however it was handed out:
    /// then every delivery keeps the entry until that claim. Only the publication does
    /// it, and that needs the orchestrator and the state backend on this pool. Without
    /// them an entry is kept only for a caller that settles it
    /// ([`Broker::settle`](rustvello_core::broker::Broker::settle)).
    pub(crate) fn keeps_delivered_entries(&self) -> bool {
        self.transactions() && self.backends.load(Ordering::Relaxed) == ORCHESTRATOR | STATE_BACKEND
    }

    /// Whether every index exists, so that a query may name one.
    pub(crate) fn indexed(&self) -> bool {
        self.connection
            .get()
            .is_some_and(|connection| connection.indexed)
    }

    /// The name the server knows this application by.
    pub(crate) fn app_name(&self) -> &str {
        self.connection
            .get()
            .map_or(&self.app_name, |connection| &connection.app_name)
    }

    /// True at most once per second.
    pub(crate) fn may_look_for_abandoned(&self) -> bool {
        let now = Instant::now();
        let mut last = self
            .last_look
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if last.is_some_and(|last| now.duration_since(last) < LOOK_EVERY) {
            return false;
        }
        *last = Some(now);
        true
    }

    /// The client itself, for sessions. Data goes through [`Self::db`].
    pub(crate) async fn client(&self) -> RustvelloResult<Client> {
        Ok(self.opened().await?.client.clone())
    }

    /// The `admin` database of the primary, where sessions are listed and ended.
    pub(crate) async fn admin(&self) -> RustvelloResult<Database> {
        let options = DatabaseOptions::builder()
            .selection_criteria(primary())
            .build();
        Ok(self
            .opened()
            .await?
            .client
            .database_with_options("admin", options))
    }

    /// Get (or lazily create) a handle to the configured database.
    ///
    /// With transactions, reads go to the primary and writes wait until they are
    /// safe on disk and on most nodes, whatever the address says: the single
    /// updates between two transactions carry the same promises.
    pub async fn db(&self) -> RustvelloResult<Database> {
        let connection = self.opened().await?;
        Ok(if connection.mode == Mode::Separate {
            connection.client.database(&self.db_name)
        } else {
            safe_database(&connection.client, &self.db_name)
        })
    }

    async fn opened(&self) -> RustvelloResult<&Connection> {
        self.connection.get_or_try_init(|| self.open(false)).await
    }

    async fn open(&self, use_transactions: bool) -> RustvelloResult<Connection> {
        let mut options = ClientOptions::parse(&self.uri).await.map_err(connect_err)?;
        let app_name = options
            .app_name
            .get_or_insert_with(|| self.app_name.clone())
            .clone();
        let client = Client::with_options(options).map_err(connect_err)?;
        let found = Mode::of(&hello(&client).await.map_err(connect_err)?);
        let mode = if use_transactions {
            found
        } else {
            Mode::Separate
        };
        if mode == Mode::Separate {
            if found == Mode::Separate {
                tracing::warn!("MongoDB is a standalone server: best effort. Run it as a replica set (one node is enough) for full guarantees: {GUARANTEES_PAGE}");
            } else {
                tracing::warn!("MongoDB is a replica set, but its pool was used before MongoPool::connect: best effort, without transactions: {GUARANTEES_PAGE}");
            }
        }
        let indexed = if mode == Mode::Separate {
            // A missing index only costs time.
            match ensure_indexes(&client.database(&self.db_name)).await {
                Ok(()) => true,
                Err(error) => {
                    tracing::warn!("MongoDB index creation failed (non-fatal): {error}");
                    false
                }
            }
        } else {
            let db = safe_database(&client, &self.db_name);
            ensure_collections(&db).await.map_err(mongo_err)?;
            ensure_indexes(&db).await.map_err(mongo_err)?;
            true
        };
        adopt_listed_runs(&safe_database(&client, &self.db_name)).await?;
        Ok(Connection {
            client,
            app_name,
            mode,
            indexed,
        })
    }
}

/// `rustvello-<app>`, cut to the length that MongoDB accepts.
fn application_name(app: &str) -> String {
    let mut name = format!("rustvello-{app}");
    while name.len() > MAX_APP_NAME_BYTES {
        name.pop();
    }
    name
}

pub(crate) fn primary() -> SelectionCriteria {
    SelectionCriteria::ReadPreference(ReadPreference::Primary)
}

/// Written to the journal of most nodes. The journal is part of `majority` unless
/// an administrator turned that off.
pub(crate) fn safe_writes() -> WriteConcern {
    WriteConcern::builder()
        .w(Acknowledgment::Majority)
        .journal(true)
        .build()
}

fn safe_database(client: &Client, name: &str) -> Database {
    let options = DatabaseOptions::builder()
        .selection_criteria(primary())
        .write_concern(safe_writes())
        .build();
    client.database_with_options(name, options)
}

/// Ask the server what it is; the first servers of 4.4 know only the old name of
/// the command.
async fn hello(client: &Client) -> mongodb::error::Result<Document> {
    const COMMAND_NOT_FOUND: i32 = 59;
    let admin = client.database("admin");
    match admin.run_command(doc! { "hello": 1 }).await {
        Err(error) if command_code(&error) == Some(COMMAND_NOT_FOUND) => {
            admin.run_command(doc! { "isMaster": 1 }).await
        }
        answer => answer,
    }
}

fn connect_err(error: mongodb::error::Error) -> RustvelloError {
    RustvelloError::Infrastructure {
        kind: InfraErrorKind::Connection,
        message: format!("MongoDB connect: {error}"),
        source: None,
    }
}

/// The code of an error of the command itself, not of its write concern.
pub(crate) fn command_code(error: &mongodb::error::Error) -> Option<i32> {
    match error.kind.as_ref() {
        ErrorKind::Command(error) => Some(error.code),
        _ => None,
    }
}

pub(crate) const DUPLICATE_KEY: i32 = 11_000;

/// Whether a document with this `_id` exists already.
pub(crate) fn is_duplicate_key(error: &mongodb::error::Error) -> bool {
    match error.kind.as_ref() {
        ErrorKind::Write(WriteFailure::WriteError(error)) => error.code == DUPLICATE_KEY,
        ErrorKind::InsertMany(error) => error
            .write_errors
            .as_ref()
            .is_some_and(|errors| errors.iter().any(|error| error.code == DUPLICATE_KEY)),
        // `find_one_and_update` with an upsert reports it as an error of the command.
        _ => command_code(error) == Some(DUPLICATE_KEY),
    }
}

pub(crate) fn mongo_err(e: mongodb::error::Error) -> RustvelloError {
    RustvelloError::state_backend(format!("MongoDB: {}", e))
}

/// A server for the tests in this crate that need one (they need Docker).
#[cfg(test)]
pub(crate) mod testing {
    use testcontainers::{runners::AsyncRunner, ContainerAsync, ImageExt};
    use testcontainers_modules::mongo::Mongo;

    use super::*;
    use crate::databases::TestDatabase;

    /// Keeps the database of a test from other tests, and its container alive.
    pub(crate) type Guard = (TestDatabase, Option<ContainerAsync<Mongo>>);

    /// The server named by `RUSTVELLO_MONGODB_URI`, or a new replica set of one node.
    async fn server() -> (Option<ContainerAsync<Mongo>>, String) {
        match std::env::var("RUSTVELLO_MONGODB_URI") {
            Ok(uri) => (None, uri),
            Err(_) => {
                let container = Mongo::repl_set().with_tag("7").start().await.unwrap();
                let host = container.get_host().await.unwrap();
                let port = container.get_host_port_ipv4(27017).await.unwrap();
                let uri = format!("mongodb://{host}:{port}/?directConnection=true");
                (Some(container), uri)
            }
        }
    }

    async fn new_pool() -> (Guard, Arc<MongoPool>) {
        let (container, uri) = server().await;
        let database = TestDatabase::lease(&uri).await;
        let pool = MongoPool::with_exact_database(&uri, &database.name, None);
        ((database, container), Arc::new(pool))
    }

    /// A connected pool with a database of its own. Keep the first value as long as
    /// the pool.
    pub(crate) async fn pool() -> (Guard, Arc<MongoPool>) {
        let (guard, pool) = new_pool().await;
        pool.connect().await.unwrap();
        (guard, pool)
    }

    /// [`pool`], but without transactions, as on a standalone server: it is used
    /// before it is connected.
    pub(crate) async fn separate_pool() -> (Guard, Arc<MongoPool>) {
        let (guard, pool) = new_pool().await;
        pool.db().await.unwrap();
        assert!(!pool.transactions());
        (guard, pool)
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
    fn hello_tells_the_mode() {
        let set = doc! { "maxWireVersion": 21, "setName": "rs0" };
        assert_eq!(Mode::of(&set), Mode::ReplicaSet);
        let sharded = doc! { "maxWireVersion": 21, "msg": "isdbgrid" };
        assert_eq!(Mode::of(&sharded), Mode::Sharded);
        assert_eq!(Mode::of(&doc! { "maxWireVersion": 21 }), Mode::Separate);
        let old = doc! { "maxWireVersion": 8, "setName": "rs0" };
        assert_eq!(Mode::of(&old), Mode::Separate);
    }

    #[test]
    fn a_pool_that_is_not_connected_promises_nothing() {
        let pool = MongoPool::new("mongodb://localhost:27017", "test_db", "my_app");
        pool.note_orchestrator();
        pool.note_state_backend();
        assert!(!pool.transactions());
        assert!(pool.domain().is_none());
        assert!(!pool.keeps_delivered_entries());
        assert_eq!(pool.guarantee_profile(), MONGODB_STANDALONE);
    }

    #[test]
    fn the_application_name_has_the_app_and_fits() {
        assert_eq!(application_name("shop"), "rustvello-shop");
        let long = application_name(&"\u{e9}".repeat(100));
        assert!(long.len() <= MAX_APP_NAME_BYTES);
        assert!(long.starts_with("rustvello-\u{e9}"));
    }

    #[test]
    fn one_look_for_abandoned_transactions_per_second() {
        let pool = MongoPool::new("mongodb://localhost:27017", "test_db", "my_app");
        assert!(pool.may_look_for_abandoned());
        assert!(!pool.may_look_for_abandoned());
        let earlier = Instant::now().checked_sub(LOOK_EVERY).unwrap();
        *pool.last_look.lock().unwrap() = Some(earlier);
        assert!(pool.may_look_for_abandoned());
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
