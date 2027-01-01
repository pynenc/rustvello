//! Real network/process tests. The explicit gate supplies an isolated PostgreSQL DSN.
use crate::{
    db::{Database, PostgresOptions},
    prelude::*,
};
use rustvello_core::{
    broker::Broker,
    error::TaskError,
    orchestrator::{OrchestratorConcurrency, OrchestratorRecovery, OrchestratorStatus},
    publication::{PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication},
    state_backend::StateBackendCore,
};
use rustvello_proto::{
    call::{CallDTO, SerializedArguments},
    identifiers::{InvocationId, RunnerId, TaskId},
    invocation::{InvocationDTO, TraceContextCarrier, WorkflowIdentity},
    status::InvocationStatus as Status,
};
use rustvello_test_suite::whole::WholeControl;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

mod claims;
mod limits;
mod pages;
mod rate;
mod suspension;

/// How long a test waits for what must happen.
const DEADLINE: Duration = Duration::from_secs(60);

/// Pause between two looks at what a test waits for.
const POLL: Duration = Duration::from_millis(5);

fn options() -> PostgresOptions {
    PostgresOptions {
        operation_timeout_ms: 10_000,
        delivery_lease_ms: 200,
        ..Default::default()
    }
}
fn dsn() -> String {
    std::env::var("RUSTVELLO_POSTGRES_DSN").expect("use make test-fault-postgres")
}
async fn connect(dsn: &str, app: &str, options: PostgresOptions) -> Arc<Database> {
    #[cfg(feature = "tls")]
    if let Ok(hostname) = std::env::var("RUSTVELLO_POSTGRES_TLS_HOSTNAME") {
        let ca = std::fs::read(
            std::env::var("RUSTVELLO_POSTGRES_TLS_CA")
                .expect("TLS acceptance requires private CA path"),
        )
        .unwrap();
        let tls = crate::db::PostgresTlsOptions::private_ca_pem(hostname, ca).unwrap();
        return Arc::new(
            Database::connect_tls_with_options(dsn, app, options, tls)
                .await
                .unwrap(),
        );
    }
    Arc::new(
        Database::connect_with_options(dsn, app, options)
            .await
            .unwrap(),
    )
}
fn route() -> PublicationRoute {
    PublicationRoute {
        queue: "critical".into(),
        priority: 7.0,
    }
}
/// The attempt failed; the next one comes at once.
fn retry() -> PublicationChange {
    PublicationChange::Retry {
        route: route(),
        error: None,
    }
}
fn runner() -> RunnerId {
    RunnerId::from_string("owner-a")
}
/// Three submissions derived from one ID, for the block tests.
fn block(id: &InvocationId) -> Vec<SubmissionPublication> {
    (0..3)
        .map(|n| submission(&InvocationId::from_string(format!("{id}-{n}"))))
        .collect()
}
fn submission(id: &InvocationId) -> SubmissionPublication {
    let task = TaskId::new("network", "workflow");
    let call = CallDTO::new(task.clone(), SerializedArguments::default());
    let mut inv = InvocationDTO::new(id.clone(), task.clone(), call.call_id.clone());
    inv.workflow = Some(WorkflowIdentity {
        workflow_id: id.clone(),
        workflow_type: task,
        depth: 1,
        parent_id: Some(InvocationId::from_string("outer-workflow")),
    });
    inv.parent_invocation_id = Some(InvocationId::from_string("parent-invocation"));
    inv.trace_context = TraceContextCarrier {
        traceparent: Some("00-11111111111111111111111111111111-2222222222222222-01".into()),
        tracestate: Some("example=qualified".into()),
    };
    SubmissionPublication {
        invocation: inv,
        call,
        runner_id: runner(),
        runner_context: None,
        workflow_root: true,
        cc_arguments: None,
        rate: None,
        route: route(),
    }
}

struct Fixture {
    db: Arc<Database>,
    app: String,
    id: InvocationId,
}
impl Fixture {
    async fn open(app: String, id: InvocationId) -> Self {
        Self {
            db: connect(&dsn(), &app, options()).await,
            app,
            id,
        }
    }
    async fn new() -> Self {
        Self::open(format!("n_{}", RunnerId::new()), InvocationId::new()).await
    }
    fn control(&self) -> PostgresOrchestrator {
        PostgresOrchestrator::new(Arc::clone(&self.db))
    }
    fn publication(&self) -> Arc<dyn RuntimePublication> {
        self.control().runtime_publication().unwrap()
    }
    fn state(&self) -> PostgresStateBackend {
        PostgresStateBackend::new(Arc::clone(&self.db))
    }
    fn broker(&self) -> PostgresBroker {
        PostgresBroker::new(Arc::clone(&self.db))
    }
    async fn status(&self) -> Status {
        self.control()
            .get_invocation_status(&self.id)
            .await
            .unwrap()
            .status
    }
    async fn change(&self, change: PublicationChange) {
        self.publication()
            .change(&self.id, &runner(), change, true)
            .await
            .unwrap();
    }
    #[cfg(feature = "fault-injection")]
    async fn seed_running(&self) {
        self.publication()
            .submit(submission(&self.id))
            .await
            .unwrap();
        self.change(PublicationChange::Status(Status::Pending))
            .await;
        self.change(PublicationChange::Status(Status::Running))
            .await;
    }
    /// What a worker that polls now gets.
    async fn next(&self) -> Option<InvocationId> {
        self.broker()
            .retrieve_invocation_from_queue("critical", None)
            .await
            .unwrap()
    }
    /// Poll until something is due.
    async fn next_due(&self) -> InvocationId {
        let started = Instant::now();
        loop {
            if let Some(id) = self.next().await {
                return id;
            }
            assert!(started.elapsed() < DEADLINE, "nothing got due");
            tokio::time::sleep(POLL).await;
        }
    }
    async fn count(&self, table: &str) -> i64 {
        self.db
            .conn()
            .await
            .unwrap()
            .query_one(&format!("SELECT count(*) FROM {table}"), &[])
            .await
            .unwrap()
            .get(0)
    }
}

#[tokio::test]
async fn rejects_invalid_options_and_remote_plaintext_without_connecting() {
    for name in ["", "MixedCase", "has space", "x\"; DROP SCHEMA public"] {
        assert!(Database::connect("host=127.0.0.1", name).await.is_err());
    }
    for opt in [
        PostgresOptions {
            operation_timeout_ms: 0,
            ..Default::default()
        },
        PostgresOptions {
            max_pool_size: 0,
            ..Default::default()
        },
        PostgresOptions {
            delivery_lease_ms: u64::MAX,
            ..Default::default()
        },
    ] {
        assert!(
            Database::connect_with_options("host=127.0.0.1", "bounds", opt)
                .await
                .is_err()
        );
    }
    assert!(
        Database::connect("host=192.0.2.1 password=NEVER-PRINT-ME", "remote")
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("TLS")
    );
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn publication_replay_lineage_admission_and_tombstone() {
    let f = Fixture::new().await;
    let p = f.publication();
    assert!(p.submit(submission(&f.id)).await.unwrap());
    assert!(!p.submit(submission(&f.id)).await.unwrap());
    assert_eq!(f.count("broker_queue").await, 1);
    assert_eq!(f.count("history").await, 1);
    let stored = f.state().get_invocation(&f.id).await.unwrap();
    assert_eq!(stored.workflow, submission(&f.id).invocation.workflow);
    assert_eq!(
        stored.trace_context,
        submission(&f.id).invocation.trace_context
    );
    let mut changed = submission(&f.id);
    changed.route.priority = 8.0;
    assert!(p.submit(changed).await.is_err());
    f.control().remove_invocation(&f.id).await.unwrap();
    assert!(p.submit(submission(&f.id)).await.is_err());
    assert_eq!(f.count("broker_queue").await, 0);

    let policy = PostgresOptions {
        max_queue_rows: 1,
        max_payload_bytes: 1024,
        ..options()
    };
    let db = connect(&dsn(), &format!("bounded_{}", RunnerId::new()), policy).await;
    let p = PostgresOrchestrator::new(Arc::clone(&db))
        .runtime_publication()
        .unwrap();
    assert!(p.submit(submission(&InvocationId::new())).await.is_ok());
    assert!(p.submit(submission(&InvocationId::new())).await.is_err());
    let c = db.conn().await.unwrap();
    assert_eq!(
        c.query_one("SELECT count(*) FROM invocations", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        1
    );
    let mut large = submission(&InvocationId::new());
    large.route.queue = "secret".repeat(1024);
    assert!(p.submit(large).await.is_err());
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn leases_competing_recovery_completion_fencing_and_identity() {
    let lease = Duration::from_secs(1);
    let with_lease = PostgresOptions {
        delivery_lease_ms: lease.as_millis() as u64,
        ..options()
    };
    // An app keeps the lease it was created with, so this one is made here.
    let app = format!("n_{}", RunnerId::new());
    let f = Fixture {
        db: connect(&dsn(), &app, with_lease).await,
        app,
        id: InvocationId::new(),
    };
    let control = PostgresOrchestrator::new(Arc::clone(&f.db));
    control.register_heartbeat(&runner(), false).await.unwrap();
    let manager = RunnerId::from_string("manager");
    control.register_heartbeat(&manager, true).await.unwrap();
    let eligible = control.get_active_runners(10, Some(true)).await.unwrap();
    assert_eq!(eligible.len(), 1);
    assert_eq!(eligible[0].runner_id, manager);
    assert_eq!(
        control
            .get_active_runners(10, Some(false))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(control.get_active_runner_ids(10).await.unwrap().len(), 2);
    f.publication().submit(submission(&f.id)).await.unwrap();
    let delivered = Instant::now();
    assert_eq!(f.next().await, Some(f.id.clone()));
    // Hidden until its lease is over.
    assert_eq!(f.next_due().await, f.id);
    let hidden = delivered.elapsed() + Duration::from_millis(1);
    assert!(hidden >= lease, "delivered again after {hidden:?}");
    f.change(PublicationChange::Status(Status::Pending)).await;
    assert_eq!(f.count("broker_queue").await, 0);
    f.change(PublicationChange::Status(Status::Running)).await;
    let incoming = submission(&f.id).invocation.trace_context;
    let first = f
        .publication()
        .begin_execution(&f.id, &runner(), 0, &incoming)
        .await
        .unwrap();
    let p1 = f.publication();
    let p2 = f.publication();
    let recovery = PublicationChange::Recover {
        status: Status::RunningRecovery,
        stale_after_seconds: 0,
        route: route(),
    };
    let r1 = RunnerId::from_string("recoverer-1");
    let r2 = RunnerId::from_string("recoverer-2");
    let (a, b) = tokio::join!(
        p1.change(&f.id, &r1, recovery.clone(), false),
        p2.change(&f.id, &r2, recovery, false)
    );
    assert_eq!(
        usize::from(a.unwrap().is_some()) + usize::from(b.unwrap().is_some()),
        1
    );
    assert_eq!(f.status().await, Status::Rerouted);
    assert_eq!(f.count("broker_queue").await, 1);
    let replacement = RunnerId::from_string("replacement");
    let p = f.publication();
    p.change(
        &f.id,
        &replacement,
        PublicationChange::Status(Status::Pending),
        false,
    )
    .await
    .unwrap();
    p.change(
        &f.id,
        &replacement,
        PublicationChange::Status(Status::Running),
        false,
    )
    .await
    .unwrap();
    let second = p
        .begin_execution(&f.id, &replacement, 0, &incoming)
        .await
        .unwrap();
    assert_eq!(
        second.previous_attempt_trace_context,
        first.execution_trace_context
    );
    assert!(p
        .begin_execution(&f.id, &runner(), 0, &incoming)
        .await
        .is_err());
    assert!(p
        .change(
            &f.id,
            &runner(),
            PublicationChange::Success("stale-secret".into()),
            true
        )
        .await
        .is_err());
    assert!(f
        .state()
        .store_result_for_runner(&f.id, &"stale-secret".into(), &runner())
        .await
        .is_err());
    assert!(f
        .state()
        .store_error_for_runner(
            &f.id,
            &TaskError {
                error_type: "stale".into(),
                message: "stale-secret".into(),
                traceback: None
            },
            &runner()
        )
        .await
        .is_err());
    assert!(f.state().get_result(&f.id).await.unwrap().is_none());
    p.change(
        &f.id,
        &replacement,
        PublicationChange::Success("\"current\"".into()),
        true,
    )
    .await
    .unwrap();
    assert_eq!(
        f.state()
            .get_result(&f.id)
            .await
            .unwrap()
            .as_ref()
            .and_then(rustvello_proto::payload::Payload::as_inline),
        Some("\"current\"")
    );
    assert_eq!(f.count("auto_purge_schedule").await, 1);
    assert!(!p.submit(submission(&f.id)).await.unwrap());
    assert_eq!(f.status().await, Status::Success);
}

async fn limited(app: &str, max_queue_rows: u32) -> Fixture {
    let policy = PostgresOptions {
        max_queue_rows,
        ..options()
    };
    Fixture {
        db: connect(&dsn(), app, policy).await,
        app: app.into(),
        id: InvocationId::new(),
    }
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_full_queue_refuses_new_submits_but_never_accepted_work() {
    let f = limited(&format!("full_{}", RunnerId::new()), 2).await;
    let submit = || async {
        f.publication()
            .submit(submission(&InvocationId::new()))
            .await
    };
    f.publication().submit(submission(&f.id)).await.unwrap();
    f.change(PublicationChange::Status(Status::Pending)).await;
    f.change(PublicationChange::Status(Status::Running)).await;
    submit().await.unwrap();
    submit().await.unwrap();
    // Refused as a whole, and nothing of it is written.
    assert!(submit().await.unwrap_err().to_string().contains("capacity"));
    assert_eq!(f.count("invocations").await, 3);
    // An identical replay is not a new submit.
    assert!(!f.publication().submit(submission(&f.id)).await.unwrap());
    // The running task's retry goes above the limit.
    f.change(retry()).await;
    assert_eq!(f.count("broker_queue").await, 3);
    // Room made by another process counts at once: no refusal on an old count.
    let other = limited(&f.app, 2).await;
    other.broker().purge(None).await.unwrap();
    submit().await.unwrap();
    // A block is refused as a whole.
    assert!(f.publication().submit_block(block(&f.id)).await.is_err());
    assert_eq!(f.count("broker_queue").await, 1);
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_block_keeps_order_replays_and_is_all_or_nothing() {
    let f = Fixture::new().await;
    let p = f.publication();
    let items = block(&f.id);
    // One item exists already: the block adds the other two.
    assert!(p.submit(items[1].clone()).await.unwrap());
    assert_eq!(
        p.submit_block(items.clone()).await.unwrap(),
        vec![true, false, true]
    );
    assert_eq!(p.submit_block(items.clone()).await.unwrap(), vec![false; 3]);
    let mut served = Vec::new();
    while let Some(id) = f.next().await {
        served.push(id);
    }
    let id = |n: usize| items[n].invocation.invocation_id.clone();
    assert_eq!(served, vec![id(1), id(0), id(2)]);

    // One changed item refuses the new ones beside it.
    let mut changed = items[0].clone();
    changed.route.priority = 1.0;
    let fresh = submission(&InvocationId::new());
    assert!(p.submit_block(vec![fresh.clone(), changed]).await.is_err());
    assert!(p
        .submit_block(vec![fresh.clone(), fresh.clone()])
        .await
        .is_err());
    assert_eq!(f.count("invocations").await, 3);
    assert_eq!(f.count("submission_publications").await, 3);
    assert_eq!(
        p.submit_block(Vec::new()).await.unwrap(),
        Vec::<bool>::new()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "isolated network gate"]
async fn concurrent_submits_of_one_id_create_it_once() {
    let f = Fixture::new().await;
    // Overlapping blocks in opposite orders must not deadlock.
    let calls: Vec<_> = (0..8)
        .map(|n| {
            let p = f.publication();
            let mut items = block(&f.id);
            if n % 2 == 1 {
                items.reverse();
            }
            tokio::spawn(async move { p.submit_block(items).await.unwrap() })
        })
        .collect();
    let mut created = 0;
    for call in calls {
        created += call.await.unwrap().into_iter().filter(|new| *new).count();
    }
    assert_eq!(created, 3);
    assert_eq!(f.count("broker_queue").await, 3);
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_cancelled_submit_never_leaves_its_transaction_in_the_pool() {
    let f = Fixture::new().await;
    for step in 0..30 {
        let p = f.publication();
        let _ = tokio::time::timeout(
            Duration::from_micros(150 * step),
            p.submit_block(vec![submission(&InvocationId::new())]),
        )
        .await;
        for _ in 0..4 {
            // now() is the start of the transaction: equal twice only inside one.
            let conn = f.db.conn().await.unwrap();
            let mut seen = Vec::new();
            for _ in 0..2 {
                let row = conn.query_one("SELECT now()", &[]).await.unwrap();
                seen.push(row.get::<_, chrono::DateTime<chrono::Utc>>(0));
            }
            let open = seen[0] == seen[1];
            assert!(!open, "a pooled connection is still inside a transaction");
        }
    }
    let saved = f.count("invocations").await;
    assert_eq!(f.count("broker_queue").await, saved);
    assert_eq!(f.count("submission_publications").await, saved);
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn two_apps_on_one_pool_keep_their_own_tables() {
    if std::env::var("RUSTVELLO_POSTGRES_TLS_HOSTNAME").is_ok() {
        return; // a caller's pool brings its own TLS setup
    }
    let manager = deadpool_postgres::Manager::new(dsn().parse().unwrap(), tokio_postgres::NoTls);
    let pool = deadpool_postgres::Pool::builder(manager)
        .max_size(1)
        .build()
        .unwrap();
    let mut apps = Vec::new();
    for name in ["a", "b"] {
        let app = format!("{name}_{}", RunnerId::new());
        let db = Database::from_pool(pool.clone(), &app).await.unwrap();
        apps.push(Fixture {
            db: Arc::new(db),
            app,
            id: InvocationId::new(),
        });
    }
    // The same prepared statements, on the same connection, in turns.
    for turn in 1..4 {
        for f in &apps {
            let new = submission(&InvocationId::new());
            assert!(f.publication().submit(new).await.unwrap());
            assert_eq!(f.count("invocations").await, turn);
            assert_eq!(f.count("broker_queue").await, turn);
        }
    }
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn checkout_query_and_authentication_bounds() {
    let short = PostgresOptions {
        operation_timeout_ms: 1_000,
        ..options()
    };
    let app = format!("n_{}", RunnerId::new());
    let f = Fixture {
        db: connect(&dsn(), &app, short).await,
        app,
        id: InvocationId::new(),
    };
    // Without a limit it would succeed.
    assert!(f
        .db
        .conn()
        .await
        .unwrap()
        .query_one("SELECT pg_sleep(30)", &[])
        .await
        .is_err());
    assert_eq!(
        f.db.conn()
            .await
            .unwrap()
            .query_one("SELECT 1", &[])
            .await
            .unwrap()
            .get::<_, i32>(0),
        1
    );
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(f.db.conn().await.unwrap());
    }
    let refused = tokio::time::timeout(DEADLINE, f.db.conn()).await;
    assert!(refused.expect("the wait for a connection ends").is_err());
    drop(held);
    let invalid = format!("{} password=secret-invalid-credential", dsn());
    #[cfg(feature = "tls")]
    let err = if let Ok(hostname) = std::env::var("RUSTVELLO_POSTGRES_TLS_HOSTNAME") {
        let ca = std::fs::read(std::env::var("RUSTVELLO_POSTGRES_TLS_CA").unwrap()).unwrap();
        Database::connect_tls_with_options(
            &invalid,
            &format!("auth_{}", RunnerId::new()),
            options(),
            crate::db::PostgresTlsOptions::private_ca_pem(hostname, ca).unwrap(),
        )
        .await
        .err()
        .unwrap()
    } else {
        Database::connect_with_options(&invalid, &format!("auth_{}", RunnerId::new()), options())
            .await
            .err()
            .unwrap()
    };
    #[cfg(not(feature = "tls"))]
    let err =
        Database::connect_with_options(&invalid, &format!("auth_{}", RunnerId::new()), options())
            .await
            .err()
            .unwrap();
    assert!(!err.to_string().contains("secret-invalid-credential"));
    let drift = PostgresOptions {
        max_queue_rows: 99,
        ..options()
    };
    #[cfg(feature = "tls")]
    if std::env::var("RUSTVELLO_POSTGRES_TLS_HOSTNAME").is_ok() {
        let hostname = std::env::var("RUSTVELLO_POSTGRES_TLS_HOSTNAME").unwrap();
        let ca = std::fs::read(std::env::var("RUSTVELLO_POSTGRES_TLS_CA").unwrap()).unwrap();
        assert!(Database::connect_tls_with_options(
            &dsn(),
            &f.app,
            drift,
            crate::db::PostgresTlsOptions::private_ca_pem(hostname, ca).unwrap(),
        )
        .await
        .is_err());
    } else {
        assert!(Database::connect_with_options(&dsn(), &f.app, drift)
            .await
            .is_err());
    }
    #[cfg(not(feature = "tls"))]
    assert!(Database::connect_with_options(&dsn(), &f.app, drift)
        .await
        .is_err());
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn concurrent_admission_redelivery_does_not_steal_slot() {
    use rustvello_proto::{config::TaskConfig, status::ConcurrencyControlType};
    let f = Fixture::new().await;
    let task = TaskId::new("network", "limited");
    let mut cfg = TaskConfig::default();
    cfg.concurrency_control = ConcurrencyControlType::Task;
    cfg.running_concurrency = Some(1);
    let a = f.control();
    let b = f.control();
    let id1 = InvocationId::new();
    let id2 = InvocationId::new();
    let (first, second) = tokio::join!(
        a.try_acquire_concurrency_slot(&id1, &task, &cfg, None),
        b.try_acquire_concurrency_slot(&id2, &task, &cfg, None)
    );
    let first = first.unwrap();
    let second = second.unwrap();
    assert_ne!(first, second);
    let winner = if first { id1 } else { id2 };
    assert!(a
        .try_acquire_concurrency_slot(&winner, &task, &cfg, None)
        .await
        .unwrap());
    let mut zero = cfg;
    zero.running_concurrency = Some(0);
    assert!(!a
        .try_acquire_concurrency_slot(&winner, &task, &zero, None)
        .await
        .unwrap());
}

#[cfg(feature = "fault-injection")]
struct Process(std::process::Child);
#[cfg(feature = "fault-injection")]
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
#[cfg(feature = "fault-injection")]
fn publication_child() {
    use rustvello_core::suspension::WaitKind;
    use rustvello_proto::identifiers::TaskLanguage;
    let Ok(role) = std::env::var("NETWORK_CHILD_ROLE") else {
        return;
    };
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let f = Fixture::open(
            std::env::var("NETWORK_CHILD_APP").unwrap(),
            InvocationId::from_string(std::env::var("NETWORK_CHILD_ID").unwrap()),
        )
        .await;
        match role.as_str() {
            "submit" => {
                f.publication().submit(submission(&f.id)).await.unwrap();
            }
            "block" => {
                f.publication().submit_block(block(&f.id)).await.unwrap();
            }
            "delivery" => {
                f.broker()
                    .retrieve_invocation_from_queue("critical", None)
                    .await
                    .unwrap();
            }
            "execution" => {
                f.publication()
                    .begin_execution(
                        &f.id,
                        &runner(),
                        0,
                        &submission(&f.id).invocation.trace_context,
                    )
                    .await
                    .unwrap();
            }
            "claim_and_begin" => {
                let queues = ["critical".to_owned()];
                let next = f.broker().next_delivery(TaskLanguage::Rust, &queues).await;
                let entry = next.unwrap().unwrap().entry.unwrap();
                let trace = TraceContextCarrier::default();
                f.publication()
                    .claim_and_begin(&f.id, &runner(), entry, 0, &trace)
                    .await
                    .unwrap();
            }
            "give_up" => {
                f.change(PublicationChange::GiveUp {
                    status: Status::RunningRecovery,
                    stale_after_seconds: 0,
                    error: TaskError {
                        error_type: "Lost".into(),
                        message: "recovered too often".into(),
                        traceback: None,
                    },
                })
                .await
            }
            "success" => {
                f.change(PublicationChange::Success("\"complete\"".into()))
                    .await
            }
            "failure" => {
                f.change(PublicationChange::Failure(TaskError {
                    error_type: "Failure".into(),
                    message: "exact error".into(),
                    traceback: Some("exact traceback".into()),
                }))
                .await
            }
            "retry" => f.change(retry()).await,
            "suspend" => {
                let wait = suspension::wait_for(WaitKind::Signal, "approval", 0);
                f.change(PublicationChange::Suspend(wait)).await
            }
            "signal" => {
                f.publication()
                    .send_signal(&f.id, "approval", &"1".into())
                    .await
                    .unwrap();
            }
            "recover" => {
                f.change(PublicationChange::Recover {
                    status: Status::RunningRecovery,
                    stale_after_seconds: 0,
                    route: route(),
                })
                .await
            }
            "pending" => f.change(PublicationChange::Status(Status::Pending)).await,
            "running" => f.change(PublicationChange::Status(Status::Running)).await,
            "claim_rated" => {
                f.claim_rated(&f.id).await.unwrap();
            }
            "cancel" => f.change(PublicationChange::Status(Status::Cancelled)).await,
            "submit_rated" => {
                let new = rate::limited(&f.id, rate::KEY);
                f.publication().submit(new).await.unwrap();
            }
            _ => panic!("unknown test role"),
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated process-kill gate"]
#[cfg(feature = "fault-injection")]
async fn process_kills_at_every_publication_boundary() {
    let mut measured = Vec::new();
    for (role, stages) in [
        (
            "submit",
            vec![
                "before_begin",
                "control",
                "call",
                "workflow",
                "history",
                "queue",
                "before_commit",
                "after_commit",
            ],
        ),
        (
            "block",
            vec![
                "before_begin",
                "control",
                "call",
                "workflow",
                "history",
                "queue",
                "before_commit",
                "after_commit",
            ],
        ),
        (
            "success",
            vec![
                "before_begin",
                "status_history",
                "payload",
                "terminal_effects",
                "before_commit",
                "after_commit",
            ],
        ),
        (
            "failure",
            vec![
                "before_begin",
                "status_history",
                "payload",
                "terminal_effects",
                "before_commit",
                "after_commit",
            ],
        ),
        (
            "retry",
            vec![
                "before_begin",
                "status_history",
                "counter",
                "queue",
                "before_commit",
                "after_commit",
            ],
        ),
        (
            "recover",
            vec![
                "before_begin",
                "recovery_status",
                "status_history",
                "queue",
                "before_commit",
                "after_commit",
            ],
        ),
        (
            "pending",
            vec![
                "before_begin",
                "status_history",
                "before_commit",
                "after_commit",
            ],
        ),
        (
            "running",
            vec![
                "before_begin",
                "status_history",
                "before_commit",
                "after_commit",
            ],
        ),
        (
            "give_up",
            vec![
                "before_begin",
                "recovery_status",
                "status_history",
                "before_commit",
                "after_commit",
            ],
        ),
        (
            "claim_and_begin",
            vec!["before_begin", "before_commit", "after_commit"],
        ),
        ("execution", vec!["before_commit", "after_commit"]),
        ("delivery", vec!["after_commit"]),
    ] {
        for stage in stages {
            let started = Instant::now();
            let f = Fixture::new().await;
            if matches!(role, "pending" | "running" | "delivery" | "claim_and_begin") {
                f.publication().submit(submission(&f.id)).await.unwrap();
                if role == "running" {
                    f.change(PublicationChange::Status(Status::Pending)).await;
                }
            } else if !matches!(role, "submit" | "block") {
                f.seed_running().await;
            }
            if matches!(role, "success" | "failure") {
                let conn = f.db.conn().await.unwrap();
                conn.execute(
                    "INSERT INTO waiting_for VALUES ('waiter',$1)",
                    &[&f.id.as_str()],
                )
                .await
                .unwrap();
                conn.execute(
                    "INSERT INTO cc_arg_pairs VALUES ($1,'network','key','value')",
                    &[&f.id.as_str()],
                )
                .await
                .unwrap();
            }
            let temp = tempfile::tempdir().unwrap();
            let marker = temp.path().join("barrier");
            let operation = match role {
                "success" | "failure" => "complete",
                "block" => "submit",
                "pending" => "status.PENDING",
                "running" => "status.RUNNING",
                _ => role,
            };
            let point = format!("{operation}.{stage}");
            let mut child = Process(
                std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "acceptance::publication_child", "--nocapture"])
                    .env("NETWORK_CHILD_ROLE", role)
                    .env("NETWORK_CHILD_APP", &f.app)
                    .env("NETWORK_CHILD_ID", f.id.as_str())
                    .env("RUSTVELLO_POSTGRES_FAILPOINT", &point)
                    .env("RUSTVELLO_POSTGRES_BARRIER_FILE", &marker)
                    .stdout(std::process::Stdio::null())
                    .spawn()
                    .unwrap(),
            );
            while !marker.exists() {
                assert!(
                    child.0.try_wait().unwrap().is_none(),
                    "child exited at {point}"
                );
                assert!(started.elapsed() < DEADLINE, "barrier timeout: {point}");
                tokio::time::sleep(POLL).await;
            }
            child.0.kill().unwrap();
            child.0.wait().unwrap();
            let committed = stage == "after_commit";
            match role {
                "submit" => {
                    assert_eq!(f.count("invocations").await, i64::from(committed));
                    assert_eq!(f.count("history").await, i64::from(committed));
                    assert_eq!(f.count("calls").await, i64::from(committed));
                    assert_eq!(f.count("workflow_runs").await, i64::from(committed));
                    assert_eq!(f.count("broker_queue").await, i64::from(committed));
                    assert_eq!(
                        f.publication().submit(submission(&f.id)).await.unwrap(),
                        !committed
                    );
                    assert_eq!(f.count("broker_queue").await, 1);
                }
                "block" => {
                    for table in ["invocations", "history", "workflow_runs", "broker_queue"] {
                        assert_eq!(f.count(table).await, 3 * i64::from(committed), "{table}");
                    }
                    assert_eq!(
                        f.publication().submit_block(block(&f.id)).await.unwrap(),
                        vec![!committed; 3]
                    );
                    assert_eq!(f.count("broker_queue").await, 3);
                }
                "success" | "failure" => {
                    assert_eq!(
                        f.status().await,
                        if committed {
                            if role == "success" {
                                Status::Success
                            } else {
                                Status::Failed
                            }
                        } else {
                            Status::Running
                        }
                    );
                    assert_eq!(
                        f.count(if role == "success" {
                            "results"
                        } else {
                            "errors"
                        })
                        .await,
                        i64::from(committed)
                    );
                    assert_eq!(f.count("history").await, 3 + i64::from(committed));
                    assert_eq!(f.count("waiting_for").await, i64::from(!committed));
                    assert_eq!(f.count("cc_arg_pairs").await, i64::from(!committed));
                    assert_eq!(f.count("auto_purge_schedule").await, i64::from(committed));
                    if committed && role == "success" {
                        assert_eq!(
                            f.state()
                                .get_result(&f.id)
                                .await
                                .unwrap()
                                .as_ref()
                                .and_then(rustvello_proto::payload::Payload::as_inline),
                            Some("\"complete\"")
                        );
                    }
                    if committed && role == "failure" {
                        assert_eq!(
                            f.state().get_error(&f.id).await.unwrap().unwrap().message,
                            "exact error"
                        );
                    }
                }
                "retry" | "recover" => {
                    assert_eq!(
                        f.status().await,
                        if committed {
                            if role == "retry" {
                                Status::Retry
                            } else {
                                Status::Rerouted
                            }
                        } else {
                            Status::Running
                        }
                    );
                    assert_eq!(f.count("broker_queue").await, i64::from(committed));
                    assert_eq!(
                        f.control().get_invocation_retries(&f.id).await.unwrap(),
                        u32::from(committed && role == "retry")
                    );
                }
                "give_up" => {
                    let status = [Status::Running, Status::Failed][usize::from(committed)];
                    assert_eq!(f.status().await, status);
                    assert_eq!(f.count("history").await, 3 + 2 * i64::from(committed));
                    assert_eq!(f.count("errors").await, i64::from(committed));
                }
                "claim_and_begin" => {
                    let status = [Status::Registered, Status::Running][usize::from(committed)];
                    assert_eq!(f.status().await, status);
                    assert_eq!(f.count("history").await, 1 + 2 * i64::from(committed));
                    assert_eq!(f.count("workflow_data").await, i64::from(committed));
                    assert_eq!(f.count("broker_queue").await, i64::from(!committed));
                }
                "execution" => {
                    assert_eq!(f.count("workflow_data").await, i64::from(committed));
                }
                "delivery" => {
                    assert_eq!(f.next_due().await, f.id);
                }
                "pending" => {
                    assert_eq!(
                        f.status().await,
                        if committed {
                            Status::Pending
                        } else {
                            Status::Registered
                        }
                    );
                    assert_eq!(f.count("broker_queue").await, i64::from(!committed));
                }
                "running" => {
                    assert_eq!(
                        f.status().await,
                        if committed {
                            Status::Running
                        } else {
                            Status::Pending
                        }
                    );
                }
                _ => unreachable!(),
            }
            measured.push(serde_json::json!({"role":role,"boundary":point,"committed":committed,"elapsed_ms":started.elapsed().as_millis()}));
        }
    }
    println!(
        "NETWORK_CRASH_EVIDENCE={}",
        serde_json::to_string(&measured).unwrap()
    );
}
