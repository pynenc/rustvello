use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, Document};
use mongodb::error::{ErrorKind, WriteFailure};
use mongodb::options::{
    Acknowledgment, ClientOptions, DatabaseOptions, IndexOptions, ReadPreference,
    SelectionCriteria, WriteConcern,
};
use mongodb::{Client, Database, IndexModel};
use tokio::sync::OnceCell;

use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use rustvello_core::guarantees::{MONGODB, MONGODB_STANDALONE};
use rustvello_core::publication::PublicationDomain;

use crate::broker::QUEUE_COL;
use crate::orchestrator::rate::{self, Runs, LIMITS_COL, LINE, RUNS_COL, STARTS_COL};
use crate::orchestrator::INTENTS_COL;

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

/// Collections that exist before the first transaction: creating one inside a
/// transaction conflicts with every other transaction that does the same.
const COLLECTIONS: &[&str] = &[
    "broker_queue",
    "orch_admission",
    "orch_atomic_service_timeline",
    "orch_auto_purge",
    "orch_concurrency",
    "orch_heartbeat",
    "orch_parked",
    "orch_queue_intents",
    "orch_retries",
    "orch_status",
    "orch_submissions",
    "orch_waiters",
    "payload_chunks",
    "payload_holders",
    "payloads",
    "rate_limits",
    "rate_runs",
    "rate_starts",
    "state_app_infos",
    "state_calls",
    "state_errors",
    "state_history",
    "state_invocations",
    "state_joins",
    "state_results",
    "state_retry_carries",
    "state_runner_contexts",
    "state_unused_calls",
    "state_workflow_data",
    "state_workflow_runs",
    "state_workflow_sub_invocations",
    "trg_conditions",
    "trg_cron_executions",
    "trg_definitions",
    "trg_event_records",
    "trg_report_notes",
    "trg_runs",
    "trg_trigger_run_records",
    "trg_valid_conditions",
];

async fn ensure_collections(db: &Database) -> mongodb::error::Result<()> {
    const NAMESPACE_EXISTS: i32 = 48;
    let existing = db.list_collection_names().await?;
    for name in COLLECTIONS {
        if existing.iter().any(|known| known == name) {
            continue;
        }
        match db.create_collection(*name).await {
            // Another process starts at the same time.
            Err(error) if command_code(&error) == Some(NAMESPACE_EXISTS) => {}
            result => result?,
        }
    }
    Ok(())
}

/// The keys of every index, by collection. Uniqueness never depends on one of
/// these; it always comes from `_id`.
fn indexes() -> Vec<(&'static str, Vec<Document>)> {
    vec![
        (
            "broker_queue",
            vec![
                // Claims sort by priority, then arrival, within one queue.
                // `not_before` comes last so the scan skips delayed entries on the
                // index keys alone, without fetching their documents.
                doc! { "queue_name": 1, "priority": -1, "_id": 1, "not_before": 1 },
                doc! { "queue_name": 1, "task_id": 1, "priority": -1, "_id": 1, "not_before": 1 },
                // The entries of one invocation.
                doc! { "invocation_id": 1 },
            ],
        ),
        (
            "orch_status",
            vec![
                doc! { "task_id": 1 },
                doc! { "call_id": 1 },
                doc! { "status_name": 1 },
            ],
        ),
        // The place of one run; the runs one waiter waits for; parked runs of one
        // key, oldest first.
        ("orch_admission", vec![doc! { "places.i": 1 }]),
        ("orch_concurrency", vec![doc! { "invocations": 1 }]),
        ("orch_waiters", vec![doc! { "waiters": 1 }]),
        (
            "orch_parked",
            vec![doc! { "task_id": 1, "cc_key": 1, "parked_at_us": 1, "_id": 1 }],
        ),
        // Notes of runs about to be queued, in the order of their pages.
        (INTENTS_COL, vec![doc! { "noted_at": 1, "_id": 1 }]),
        ("orch_atomic_service_timeline", vec![doc! { "start": -1 }]),
        ("orch_auto_purge", vec![doc! { "scheduled_at": 1 }]),
        (
            "trg_conditions",
            vec![
                doc! { "condition_type": 1 },
                doc! { "event_code": 1 },
                doc! { "task_ids": 1 },
            ],
        ),
        (
            "trg_definitions",
            vec![doc! { "task_id": 1 }, doc! { "condition_ids": 1 }],
        ),
        (
            "trg_event_records",
            vec![
                doc! { "event_code": 1, "timestamp": -1 },
                doc! { "emitted_by_invocation_id": 1, "timestamp": -1 },
            ],
        ),
        (
            "trg_trigger_run_records",
            vec![
                doc! { "claimed_at": -1 },
                doc! { "triggered_invocation_id": 1 },
            ],
        ),
        // Conditions still to use, and old used ones; notes of reports by age.
        ("trg_valid_conditions", vec![doc! { "consumed_at": 1 }]),
        ("trg_report_notes", vec![doc! { "noted_at": 1, "_id": 1 }]),
        // History by runner, by time range and by invocation.
        (
            "state_history",
            vec![
                doc! { "runner_id": 1 },
                doc! { "timestamp": 1 },
                doc! { "invocation_id": 1 },
            ],
        ),
        (
            "state_runner_contexts",
            vec![doc! { "parent_runner_id": 1 }],
        ),
        // Retention purge looks up the users of a call and the records owned by an
        // invocation; the longer keys keep the monitor's pages in a stable order.
        (
            "state_invocations",
            vec![doc! { "call_id": 1 }, doc! { "workflow_id": 1, "_id": 1 }],
        ),
        ("state_workflow_data", vec![doc! { "workflow_id": 1 }]),
        (
            "state_workflow_sub_invocations",
            vec![doc! { "workflow_id": 1 }, doc! { "sub_invocation_id": 1 }],
        ),
        (
            "state_workflow_runs",
            vec![
                doc! { "workflow_type": 1, "_id": -1 },
                doc! { "workflow_type": 1 },
            ],
        ),
        // Payloads: last use for the sweep; chunks in order, and by age for orphan
        // cleanup; holders by holder (release) and by payload (sweep).
        (
            crate::payload_store::PAYLOADS_COL,
            vec![doc! { "used_at": 1 }],
        ),
        (
            crate::payload_store::CHUNKS_COL,
            vec![doc! { "d": 1, "n": 1 }, doc! { "at": 1 }],
        ),
        (
            crate::payload_store::HOLDERS_COL,
            vec![doc! { "h": 1 }, doc! { "d": 1 }],
        ),
        (
            crate::join::JOIN_COL,
            vec![doc! { "members": 1 }, doc! { "state": 1, "created_at": 1 }],
        ),
        // Rate limits: pages of the monitor, keys to forget, runs in a line.
        (
            LIMITS_COL,
            vec![
                rate::page_index(false),
                rate::page_index(true),
                rate::idle_index(),
            ],
        ),
        (STARTS_COL, vec![doc! { "expires_at": 1 }]),
        (RUNS_COL, vec![Runs::Own.index()]),
    ]
}

/// Indexes with only the documents that match a filter: a run without a rate limit
/// and a key without a line cost them nothing.
fn partial_indexes() -> Vec<(&'static str, Document, Document)> {
    vec![
        (
            QUEUE_COL,
            Runs::Queue.index(),
            doc! { LINE: { "$exists": true } },
        ),
        (
            LIMITS_COL,
            rate::open_lines_index(),
            doc! { "line": { "$gt": 0 } },
        ),
    ]
}

/// [`indexes`] and [`partial_indexes`] by collection: what one command creates.
fn index_models() -> BTreeMap<&'static str, Vec<IndexModel>> {
    let mut models: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (collection, keys) in indexes() {
        let new = keys
            .into_iter()
            .map(|keys| IndexModel::builder().keys(keys).build());
        models.entry(collection).or_default().extend(new);
    }
    for (collection, keys, filter) in partial_indexes() {
        let options = IndexOptions::builder()
            .partial_filter_expression(filter)
            .build();
        let model = IndexModel::builder().keys(keys).options(options).build();
        models.entry(collection).or_default().push(model);
    }
    models
}

/// One command per collection: on a slow disk each command can take a second.
async fn ensure_indexes(db: &Database) -> mongodb::error::Result<()> {
    for (collection, models) in index_models() {
        db.collection::<Document>(collection)
            .create_indexes(models)
            .await?;
    }
    Ok(())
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

    fn new_pool(uri: &str) -> Arc<MongoPool> {
        let app_id = ObjectId::new().to_hex();
        Arc::new(MongoPool::new(uri, "unit", &app_id))
    }

    /// A connected pool with a database of its own. Keep the first value as long as
    /// the pool.
    pub(crate) async fn pool() -> (Option<ContainerAsync<Mongo>>, Arc<MongoPool>) {
        let (container, uri) = server().await;
        let pool = new_pool(&uri);
        pool.connect().await.unwrap();
        (container, pool)
    }

    /// [`pool`], but without transactions, as on a standalone server: it is used
    /// before it is connected.
    pub(crate) async fn separate_pool() -> (Option<ContainerAsync<Mongo>>, Arc<MongoPool>) {
        let (container, uri) = server().await;
        let pool = new_pool(&uri);
        pool.db().await.unwrap();
        assert!(!pool.transactions());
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
    fn every_indexed_collection_is_created_first() {
        for collection in index_models().into_keys() {
            assert!(COLLECTIONS.contains(&collection), "{collection} is missing");
        }
    }

    /// The partial ones too, so that each collection needs one command.
    #[test]
    fn all_indexes_of_a_collection_are_created_together() {
        let models = index_models();
        for (collection, keys, _) in partial_indexes() {
            let together = &models[collection];
            assert!(together.len() > 1, "{collection}");
            assert!(together.iter().any(|model| model.keys == keys));
        }
        let listed: usize = indexes().iter().map(|(_, keys)| keys.len()).sum();
        let created: usize = models.values().map(Vec::len).sum();
        assert_eq!(created, listed + partial_indexes().len());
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
