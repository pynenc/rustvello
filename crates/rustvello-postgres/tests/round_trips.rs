//! How often a submit or a claim waits for the server, and how many statements
//! it sends, counted on the wire.
//!
//! A proxy between Rustvello and PostgreSQL counts one wait each time the client
//! sends after the server answered. A submit used to wait 33 times; a new
//! statement awaited on its own, or one prepared again per call, fails here.
//!
//! Needs `RUSTVELLO_POSTGRES_DSN` or Docker, as in `suite.rs`.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

use rustvello_core::broker::Broker as _;
use rustvello_core::orchestrator::{
    OrchestratorConcurrency as _, OrchestratorStatus as _, ParkedInvocation,
};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
};
use rustvello_core::rate::{RateKey, RateRequest, RatedClaim};
use rustvello_postgres::prelude::*;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier};
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_postgres::config::Host;

#[derive(Default)]
struct Waits {
    count: AtomicUsize,
    statements: AtomicUsize,
    client_spoke_last: AtomicBool,
}

impl Waits {
    fn reset(&self) {
        self.count.store(0, SeqCst);
        self.statements.store(0, SeqCst);
    }

    /// Waits and statements since the last [`Self::reset`].
    fn seen(&self) -> (usize, usize) {
        (self.count.load(SeqCst), self.statements.load(SeqCst))
    }
}

/// Finds the messages in what a client sends. Each has a type byte and a length
/// that counts itself; only the first one, which opens the session, has no type.
#[derive(Default)]
struct Messages {
    pending: Vec<u8>,
    opened: bool,
}

impl Messages {
    /// Statements in `bytes`: executions of a prepared one (`E`) and simple
    /// queries (`Q`), as `BEGIN` and `COMMIT` are.
    fn statements(&mut self, bytes: &[u8]) -> usize {
        self.pending.extend_from_slice(bytes);
        let mut found = 0;
        loop {
            let kind = usize::from(self.opened);
            let Some(length) = self.pending.get(kind..kind + 4) else {
                return found;
            };
            let length = u32::from_be_bytes(length.try_into().unwrap()) as usize;
            if self.pending.len() < kind + length {
                return found;
            }
            found += usize::from(self.opened && matches!(self.pending[0], b'E' | b'Q'));
            self.pending.drain(..kind + length);
            self.opened = true;
        }
    }
}

/// Forward one local port to `server`, counting the client's waits.
async fn counting_proxy(server: (String, u16), waits: Arc<Waits>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let upstream = TcpStream::connect(server.clone()).await.unwrap();
            let (mut from_client, mut to_client) = client.into_split();
            let (mut from_server, mut to_server) = upstream.into_split();
            let (sent, answered) = (Arc::clone(&waits), Arc::clone(&waits));
            tokio::spawn(async move {
                let mut buffer = vec![0; 1 << 16];
                let mut messages = Messages::default();
                while let Ok(n @ 1..) = from_client.read(&mut buffer).await {
                    if !sent.client_spoke_last.swap(true, SeqCst) {
                        sent.count.fetch_add(1, SeqCst);
                    }
                    let statements = messages.statements(&buffer[..n]);
                    sent.statements.fetch_add(statements, SeqCst);
                    if to_server.write_all(&buffer[..n]).await.is_err() {
                        break;
                    }
                }
            });
            tokio::spawn(async move {
                let mut buffer = vec![0; 1 << 16];
                while let Ok(n @ 1..) = from_server.read(&mut buffer).await {
                    answered.client_spoke_last.store(false, SeqCst);
                    if to_client.write_all(&buffer[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    port
}

fn submission() -> SubmissionPublication {
    let task = TaskId::new("round_trips", "task");
    let call = CallDTO::new(task.clone(), SerializedArguments::default());
    SubmissionPublication {
        invocation: InvocationDTO::new(InvocationId::new(), task, call.call_id.clone()),
        call,
        runner_id: RunnerId::from_string("producer"),
        runner_context: None,
        workflow_root: false,
        cc_arguments: None,
        rate: None,
        route: PublicationRoute {
            queue: "default".into(),
            priority: 0.0,
        },
    }
}

/// The same, for one start an hour on `key`.
fn limited(key: &str) -> SubmissionPublication {
    let mut submission = submission();
    submission.rate = Some(RateRequest::new(
        RateKey::new(submission.call.task_id.clone(), key),
        key,
        RatePolicy::new("1/h".parse().unwrap(), Some(1)).unwrap(),
        submission.route.clone(),
    ));
    submission
}

/// Waits and statements of one block of `size`, once its statements are prepared.
async fn cost_of(
    publication: &dyn RuntimePublication,
    waits: &Waits,
    size: usize,
    item: fn(usize) -> SubmissionPublication,
) -> (usize, usize) {
    let block = || (0..size).map(item).collect();
    publication.submit_block(block()).await.unwrap();
    waits.reset();
    publication.submit_block(block()).await.unwrap();
    waits.seen()
}

async fn waits_of(publication: &dyn RuntimePublication, waits: &Waits, size: usize) -> usize {
    cost_of(publication, waits, size, |_| submission()).await.0
}

/// Submit runs and return their ids.
async fn submit(
    publication: &dyn RuntimePublication,
    block: Vec<SubmissionPublication>,
) -> Vec<InvocationId> {
    let ids = block
        .iter()
        .map(|submission| submission.invocation.invocation_id.clone())
        .collect();
    publication.submit_block(block).await.unwrap();
    ids
}

/// A server behind a counting proxy: what has to live, and the connection string.
async fn counted_server() -> (
    Option<testcontainers::ContainerAsync<Postgres>>,
    Arc<Waits>,
    String,
) {
    let mut container = None;
    let dsn = if let Ok(dsn) = std::env::var("RUSTVELLO_POSTGRES_DSN") {
        dsn
    } else {
        let started = Postgres::default()
            .with_fsync_enabled()
            .start()
            .await
            .unwrap();
        let port = started.get_host_port_ipv4(5432).await.unwrap();
        container = Some(started);
        format!("host=127.0.0.1 port={port} user=postgres password=postgres dbname=postgres")
    };
    let server: tokio_postgres::Config = dsn.parse().unwrap();
    let Host::Tcp(host) = &server.get_hosts()[0] else {
        panic!("needs a TCP server");
    };
    let waits = Arc::new(Waits::default());
    let port = counting_proxy((host.clone(), server.get_ports()[0]), Arc::clone(&waits)).await;
    let credentials = format!(
        "host=127.0.0.1 port={port} user={} password={} dbname={}",
        server.get_user().unwrap(),
        String::from_utf8_lossy(server.get_password().unwrap_or_default()),
        server.get_dbname().unwrap(),
    );
    (container, waits, credentials)
}

fn unique(name: &str) -> String {
    format!("{name}_{}", RunnerId::new())
}

fn publication_of(db: Database) -> Arc<dyn RuntimePublication> {
    PostgresOrchestrator::new(Arc::new(db))
        .runtime_publication()
        .unwrap()
}

/// One connection, so every statement is prepared once.
async fn single(credentials: &str, app: &str) -> Arc<dyn RuntimePublication> {
    let options = PostgresOptions {
        max_pool_size: 1,
        ..Default::default()
    };
    let db = Database::connect_with_options(credentials, &unique(app), options)
        .await
        .unwrap();
    publication_of(db)
}

// One thread: the driver writes only after the block queued all its statements,
// so the count does not depend on timing.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires Docker"]
async fn a_submit_waits_twice_for_the_server_whatever_its_size() {
    let (container, waits, credentials) = counted_server().await;
    let own = single(&credentials, "own").await;
    assert_eq!(waits_of(&*own, &waits, 1).await, 2, "one submit");
    assert_eq!(waits_of(&*own, &waits, 200).await, 2, "a block of 200");

    // Once a second a submit also counts the queue.
    let (_, plain) = cost_of(&*own, &waits, 200, |_| submission()).await;
    assert!((10..=11).contains(&plain), "{plain} statements");
    // Joining a line and calling its next runs are two more, for all keys.
    for size in [1, 200] {
        let (waited, statements) =
            cost_of(&*own, &waits, size, |n| limited(&format!("k{}", n % 7))).await;
        assert_eq!(waited, 2, "{size} with a rate limit");
        assert!((12..=13).contains(&statements), "{statements} statements");
    }

    // A caller's pool: one more, for the session options of each checkout.
    let manager =
        deadpool_postgres::Manager::new(credentials.parse().unwrap(), tokio_postgres::NoTls);
    let pool = deadpool_postgres::Pool::builder(manager)
        .max_size(1)
        .build()
        .unwrap();
    let shared = Database::from_pool(pool, &unique("shared")).await.unwrap();
    let shared = publication_of(shared);
    assert_eq!(waits_of(&*shared, &waits, 1).await, 3, "a shared pool");
    drop(container);
}

/// A run without a rate limit is claimed as before; one with a limit costs the
/// same whether it starts or not, and however long its line is.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires Docker"]
async fn a_claim_has_a_fixed_cost() {
    let (container, waits, credentials) = counted_server().await;
    let own = single(&credentials, "claims").await;
    let runner = RunnerId::from_string("worker");

    // BEGIN, status, clock, two updates, history, queue entry, COMMIT.
    for id in submit(&*own, vec![submission(), submission()]).await {
        waits.reset();
        own.claim_not_started(&id, &runner).await.unwrap().unwrap();
        assert_eq!(waits.seen().1, 8, "a run without a rate limit");
    }

    for (key, length) in [("warm", 3), ("short", 3), ("long", 400)] {
        let block: Vec<_> = (0..length).map(|_| limited(key)).collect();
        let rate = block[0].rate.clone().unwrap();
        let ids = submit(&*own, block).await;
        // Starts; is called, but not due; waits.
        for (id, expected) in ids.iter().zip([(2, 6), (2, 6), (2, 4)]) {
            waits.reset();
            let claim = own.claim_rated(id, &runner, None, &rate).await;
            let cost = waits.seen();
            let started = matches!(claim, Ok(Some(RatedClaim::Started { .. })));
            assert_eq!(started, *id == ids[0]);
            // The first claims also prepare their statements.
            if key != "warm" {
                assert_eq!(cost, expected, "{key} line");
            }
        }
    }
    drop(container);
}

/// A worker waits once for its next run, with all that it needs to start it, twice for
/// the claim and the start, and twice for the end.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires Docker"]
async fn a_worker_waits_five_times_for_a_run() {
    let (container, waits, credentials) = counted_server().await;
    let options = PostgresOptions {
        max_pool_size: 1,
        ..Default::default()
    };
    let db = Database::connect_with_options(&credentials, &unique("taking"), options)
        .await
        .unwrap();
    let db = Arc::new(db);
    let broker = PostgresBroker::new(Arc::clone(&db));
    let own = PostgresOrchestrator::new(db).runtime_publication().unwrap();
    let runner = RunnerId::from_string("worker");
    let queues = ["default".to_owned()];
    submit(&*own, vec![submission(), submission()]).await;
    let mut costs = Vec::new();
    for _ in 0..2 {
        waits.reset();
        let next = broker.next_delivery(TaskLanguage::Rust, &queues).await;
        let next = next.unwrap().unwrap();
        let taking = waits.seen();
        assert!(next.run.is_some());

        waits.reset();
        let trace = TraceContextCarrier::default();
        let entry = next.entry.unwrap();
        own.claim_and_begin(&next.invocation_id, &runner, entry, 0, &trace)
            .await
            .unwrap()
            .unwrap();
        let starting = waits.seen();

        waits.reset();
        let success = PublicationChange::Success("1".into());
        own.change(&next.invocation_id, &runner, success, true)
            .await
            .unwrap()
            .unwrap();
        costs.push([taking, starting, waits.seen()]);
    }
    // The first round also prepares the statements. The next run: what came due, then the
    // lease. A claim: BEGIN, status, entry, clock; then all changes, COMMIT. The end: BEGIN,
    // status, clock; then the record, the result, who waits, the purge, COMMIT.
    assert_eq!(costs[1], [(1, 2), (2, 6), (2, 8)]);
    drop(container);
}

/// The free slots of a process get their next runs for what one run costs.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires Docker"]
async fn eight_slots_wait_once_for_eight_runs() {
    let (container, waits, credentials) = counted_server().await;
    let options = PostgresOptions {
        max_pool_size: 1,
        ..Default::default()
    };
    let db = Database::connect_with_options(&credentials, &unique("many"), options)
        .await
        .unwrap();
    let db = Arc::new(db);
    let broker = PostgresBroker::new(Arc::clone(&db));
    let own = PostgresOrchestrator::new(db).runtime_publication().unwrap();
    let queues = ["default".to_owned()];
    submit(&*own, (0..16).map(|_| submission()).collect()).await;
    let mut costs = Vec::new();
    for _ in 0..2 {
        waits.reset();
        let next = broker.next_deliveries(TaskLanguage::Rust, &queues, 8).await;
        costs.push(waits.seen());
        let next = next.unwrap();
        assert_eq!(next.len(), 8);
        assert!(next.iter().all(|delivery| delivery.run.is_some()));
    }
    // The first round also prepares the statements.
    assert_eq!(costs[1], (1, 2));
    drop(container);
}

/// With a key for each customer the end of a run looks at its own key only, however many
/// there are. The maintenance looks at all of them.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires Docker"]
async fn a_freed_place_looks_at_one_of_many_parked_keys() {
    let (container, waits, credentials) = counted_server().await;
    let db = Database::connect(&credentials, &unique("parked")).await;
    let control = PostgresOrchestrator::new(Arc::new(db.unwrap()));
    let own = control.runtime_publication().unwrap();
    let (runner, task) = (RunnerId::from_string("worker"), submission().call.task_id);
    let parked = |id: &InvocationId, customer: u32| {
        let mut args = SerializedArguments::default();
        args.insert("customer", customer.to_string());
        ParkedInvocation::new(id.clone(), task.clone(), Some(&args), 1, "default", 0.0)
    };
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Argument;
    config.running_concurrency = Some(1);

    let ids = submit(&*own, vec![submission(), submission()]).await;
    let (holder, waiter) = (&ids[0], &ids[1]);
    let customer = parked(holder, 7).cc_args;
    let place = control
        .try_acquire_concurrency_slot(holder, &task, &config, Some(&customer))
        .await;
    assert!(place.unwrap());
    for customer in (0..40).filter(|customer| *customer != 7) {
        let other = parked(&InvocationId::new(), customer);
        control.park_invocation(&other).await.unwrap();
    }
    for (id, change) in [
        (waiter, PublicationChange::Park(parked(waiter, 7))),
        (holder, PublicationChange::Status(InvocationStatus::Pending)),
        (holder, PublicationChange::Status(InvocationStatus::Running)),
    ] {
        own.change(id, &runner, change, false).await.unwrap();
    }

    waits.reset();
    let success = PublicationChange::Success("1".into());
    own.change(holder, &runner, success, false).await.unwrap();
    let (_, statements) = waits.seen();
    assert!(statements < 50, "{statements} statements");
    let status = control.get_invocation_status(waiter).await.unwrap();
    assert_eq!(status.status, InvocationStatus::Rerouted);

    // The others have no record, so the walk over all keys drops them.
    assert!(control.has_parked(&task).await.unwrap());
    let woken = own.wake_parked(&task, &runner).await.unwrap();
    assert!(woken.is_empty());
    assert!(!control.has_parked(&task).await.unwrap());
    drop(container);
}

/// Leaving a line costs two statements more, and only a run that was in one.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires Docker"]
async fn a_cancel_pays_only_for_a_line() {
    let (container, waits, credentials) = counted_server().await;
    let own = single(&credentials, "cancels").await;
    let runner = RunnerId::from_string("worker");
    let mut costs = Vec::new();
    for block in [
        vec![submission(), submission()],
        vec![limited("k"), limited("k")],
    ] {
        for id in submit(&*own, block).await {
            waits.reset();
            let cancel = PublicationChange::Status(InvocationStatus::Cancelled);
            own.change(&id, &runner, cancel, false).await.unwrap();
            costs.push(waits.seen().1);
        }
    }
    let plain = costs[0];
    assert_eq!(costs, [plain, plain, plain + 2, plain + 2]);
    drop(container);
}
