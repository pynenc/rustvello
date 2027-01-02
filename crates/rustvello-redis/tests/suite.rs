//! Integration tests using testcontainers to run Redis suite tests against real Redis.
//!
//! These tests require Docker to be running. Run with:
//!
//! ```bash
//! cargo test -p rustvello-redis -- --ignored          # only Docker tests
//! cargo test -p rustvello-redis -- --include-ignored   # all tests
//! ```
//!
//! Each test starts a server, unless `RUSTVELLO_REDIS_URI` names one to share. Three
//! tests always start their own: one stops it, one needs TLS, one counts its commands.

#[path = "suite/bounds.rs"]
mod bounds;

use std::sync::Arc;
use std::time::Duration;
use std::{path::Path, process::Command};

use rustvello_core::broker::Broker;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::OrchestratorStatus;
use rustvello_core::payload::{PayloadStore, StoredPayload};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
};
use rustvello_core::rate::{RateKey, RateLimitStore, RateRequest, RatedClaim};
use rustvello_core::state_backend::{StateBackendCore, StateBackendQuery, StoredRunnerContext};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier, WorkflowIdentity};
use rustvello_proto::payload::{Codec, PayloadRef};
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::InvocationStatus;
use rustvello_redis::prelude::*;
use rustvello_test_suite::lifecycle::BackendTriple;
use rustvello_test_suite::purge::PurgeBackends;
use testcontainers::runners::AsyncRunner;
use testcontainers::{
    core::{IntoContainerPort, WaitFor},
    GenericImage, ImageExt,
};
use testcontainers_modules::redis::Redis;
use tokio::time::Instant;

/// Keeps a started container alive; `None` when reusing a server.
type Guard = Option<testcontainers::ContainerAsync<Redis>>;

const HOUR: Duration = Duration::from_secs(3600);

/// How long a test waits for what must happen.
const DEADLINE: Duration = Duration::from_secs(60);

const POLL: Duration = Duration::from_millis(25);

/// The server named by `RUSTVELLO_REDIS_URI`, or a freshly started container.
async fn redis_uri() -> (Guard, String) {
    if let Ok(uri) = std::env::var("RUSTVELLO_REDIS_URI") {
        return (None, uri);
    }
    own_redis().await
}

/// A server that no other test uses.
async fn own_redis() -> (Guard, String) {
    let container = Redis::default().start().await.unwrap();
    let port = container.get_host_port_ipv4(6379).await.unwrap();
    let uri = format!("redis://127.0.0.1:{port}/");
    (Some(container), uri)
}

/// An application of its own for each pool, so tests that share a server share no
/// key.
fn new_app() -> String {
    RunnerId::new().to_string()
}

async fn restartable_redis_uri() -> (testcontainers::ContainerAsync<Redis>, String) {
    let reservation = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = reservation.local_addr().unwrap().port();
    drop(reservation);
    let container = Redis::default()
        .with_mapped_port(port, 6379_u16.tcp())
        .start()
        .await
        .unwrap();
    (container, format!("redis://127.0.0.1:{port}/"))
}

fn openssl(arguments: &[&str], directory: &Path) {
    let status = Command::new("openssl")
        .args(arguments)
        .current_dir(directory)
        .status()
        .expect("openssl is required for the Redis TLS acceptance");
    assert!(status.success(), "openssl command failed: {arguments:?}");
}

/// Throwaway TLS material; removed when the returned directory is dropped.
fn tls_fixture() -> tempfile::TempDir {
    let fixture = tempfile::Builder::new()
        .prefix("rustvello-redis-tls-")
        .tempdir()
        .unwrap();
    let directory = fixture.path();
    openssl(
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "ca.key",
            "-out",
            "ca.crt",
            "-days",
            "1",
            "-subj",
            "/CN=Rustvello Redis test CA",
        ],
        directory,
    );
    openssl(
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "other-ca.key",
            "-out",
            "other-ca.crt",
            "-days",
            "1",
            "-subj",
            "/CN=Untrusted Redis test CA",
        ],
        directory,
    );
    openssl(
        &[
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "server.key",
            "-out",
            "server.csr",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
        ],
        directory,
    );
    std::fs::write(
        directory.join("server.ext"),
        "subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n",
    )
    .unwrap();
    openssl(
        &[
            "x509",
            "-req",
            "-in",
            "server.csr",
            "-CA",
            "ca.crt",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-out",
            "server.crt",
            "-days",
            "1",
            "-extfile",
            "server.ext",
        ],
        directory,
    );
    // The key is copied into the container with its mode and owned by root
    // there, while Redis runs as the unprivileged `redis` user: openssl's
    // 0600 makes it unreadable ("Failed to load private key: Permission
    // denied"). A throwaway test key may be world-readable.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            directory.join("server.key"),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
    }
    fixture
}

fn make_pool(uri: &str) -> Arc<RedisPool> {
    Arc::new(RedisPool::new(uri, &new_app()).unwrap())
}

async fn make_broker() -> (Guard, RedisBroker) {
    let (c, uri) = redis_uri().await;
    (c, RedisBroker::new(make_pool(&uri)))
}

async fn make_orchestrator() -> (Guard, RedisOrchestrator) {
    let (c, uri) = redis_uri().await;
    (c, RedisOrchestrator::new(make_pool(&uri)))
}

async fn make_state_backend() -> (Guard, RedisStateBackend) {
    let (c, uri) = redis_uri().await;
    (c, RedisStateBackend::new(make_pool(&uri)))
}

async fn make_trigger_store() -> (Guard, RedisTriggerStore) {
    let (c, uri) = redis_uri().await;
    (c, RedisTriggerStore::new(make_pool(&uri)))
}

/// A Redis payload store that keeps its container running while it lives.
struct ContainedPayloadStore {
    _container: Guard,
    store: RedisPayloadStore,
}

#[async_trait::async_trait]
impl PayloadStore for ContainedPayloadStore {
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

async fn make_payload_store() -> ContainedPayloadStore {
    let (container, uri) = redis_uri().await;
    // Generous timeouts: the suite moves values of up to 64 MiB.
    let pool = RedisPool::new_with_options(
        &uri,
        &new_app(),
        RedisOptions {
            operation_timeout_ms: 30_000,
            ..RedisOptions::default()
        },
    )
    .unwrap();
    ContainedPayloadStore {
        _container: container,
        store: RedisPayloadStore::new(Arc::new(pool)),
    }
}

async fn make_triple() -> (Guard, BackendTriple) {
    let (container, uri) = redis_uri().await;
    let pool = make_pool(&uri);
    let triple = BackendTriple {
        broker: Arc::new(RedisBroker::new(Arc::clone(&pool))),
        orchestrator: Arc::new(RedisOrchestrator::new(Arc::clone(&pool))),
        state_backend: Arc::new(RedisStateBackend::new(pool)),
    };
    (container, triple)
}

async fn make_purge_backends() -> (Guard, PurgeBackends) {
    let (container, uri) = redis_uri().await;
    let pool = make_pool(&uri);
    let backends = PurgeBackends {
        orchestrator: Arc::new(RedisOrchestrator::new(Arc::clone(&pool))),
        state_backend: Arc::new(RedisStateBackend::new(Arc::clone(&pool))),
        payload_store: Arc::new(RedisPayloadStore::new(pool)),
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

mod rate_suite {
    use super::*;
    rustvello_test_suite::rate_publication_suite!(ignored: make_triple().await);
}

mod suspension_suite {
    use super::*;
    rustvello_test_suite::suspension_suite!(ignored: make_triple().await);
}

mod publication_suite {
    use super::*;
    rustvello_test_suite::publication_suite!(ignored: make_triple().await);
}

mod next_delivery_suite {
    use super::*;
    rustvello_test_suite::next_delivery_suite!(ignored: make_triple().await);
}

mod waited_delivery_suite {
    use super::*;
    rustvello_test_suite::waited_delivery_suite!(ignored: make_broker().await);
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

mod lifecycle_suite {
    use super::*;
    rustvello_test_suite::async_lifecycle_suite!(make_triple());
}

/// Two sets of backends sharing the same Redis instance but different app_ids.
async fn make_isolation_pair() -> (
    Guard,
    RedisBroker,
    RedisBroker,
    RedisOrchestrator,
    RedisOrchestrator,
    RedisStateBackend,
    RedisStateBackend,
    RedisTriggerStore,
    RedisTriggerStore,
    RedisPayloadStore,
    RedisPayloadStore,
) {
    let (container, uri) = redis_uri().await;

    let pool_a = make_pool(&uri);
    let pool_b = make_pool(&uri);

    (
        container,
        RedisBroker::new(Arc::clone(&pool_a)),
        RedisBroker::new(Arc::clone(&pool_b)),
        RedisOrchestrator::new(Arc::clone(&pool_a)),
        RedisOrchestrator::new(Arc::clone(&pool_b)),
        RedisStateBackend::new(Arc::clone(&pool_a)),
        RedisStateBackend::new(Arc::clone(&pool_b)),
        RedisTriggerStore::new(Arc::clone(&pool_a)),
        RedisTriggerStore::new(Arc::clone(&pool_b)),
        RedisPayloadStore::new(Arc::clone(&pool_a)),
        RedisPayloadStore::new(Arc::clone(&pool_b)),
    )
}

mod isolation_suite {
    use super::*;
    rustvello_test_suite::async_isolation_suite!(make_isolation_pair());
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn declared_guarantees_match_ports() {
    let (_container, uri) = redis_uri().await;
    let pool = make_pool(&uri);
    rustvello_test_suite::trigger::test_declared_guarantees(
        &RedisOrchestrator::new(Arc::clone(&pool)),
        &RedisTriggerStore::new(pool),
    );
}

/// Poll the default queue until it hands something out.
async fn next_due(broker: &RedisBroker) -> InvocationId {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Some(id) = broker.retrieve_invocation(None).await.unwrap() {
            return id;
        }
        assert!(Instant::now() < deadline, "nothing got due");
        tokio::time::sleep(POLL).await;
    }
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn crash_consistent_publication_and_delivery_lease() {
    let (container, uri) = restartable_redis_uri().await;
    let pool = Arc::new(
        RedisPool::new_with_options(
            &uri,
            "publication",
            RedisOptions {
                delivery_lease_ms: 100,
                max_queue_rows: 2,
                require_durable_server: true,
                ..RedisOptions::default()
            },
        )
        .unwrap(),
    );
    pool.verify_server_policy().await.unwrap();
    let broker = RedisBroker::new(Arc::clone(&pool));
    let orchestrator = RedisOrchestrator::new(Arc::clone(&pool));
    let state = RedisStateBackend::new(Arc::clone(&pool));
    let publication = orchestrator.runtime_publication().unwrap();
    assert_eq!(publication.domain(), broker.publication_domain().unwrap());
    assert_eq!(publication.domain(), state.publication_domain().unwrap());

    let task_id = TaskId::new("test", "durable");
    let call = CallDTO::new(task_id.clone(), SerializedArguments::new());
    let invocation_id = InvocationId::new();
    let invocation = InvocationDTO::new(invocation_id.clone(), task_id, call.call_id.clone());
    let runner = RunnerId::from_string("submitter");
    let submission = SubmissionPublication {
        invocation,
        call,
        runner_id: runner.clone(),
        runner_context: Some(StoredRunnerContext::current("submitter", "test")),
        workflow_root: false,
        cc_arguments: None,
        rate: None,
        route: PublicationRoute {
            queue: "default".into(),
            priority: 0.0,
        },
    };
    assert!(publication.submit(submission.clone()).await.unwrap());
    assert!(!publication.submit(submission.clone()).await.unwrap());
    let mut conflicting = submission;
    conflicting.route.priority = 1.0;
    assert!(publication.submit(conflicting).await.is_err());

    assert_eq!(
        broker.retrieve_invocation(None).await.unwrap(),
        Some(invocation_id.clone())
    );
    // Again when the lease is over.
    assert_eq!(next_due(&broker).await, invocation_id);

    let worker = RunnerId::from_string("worker-a");
    publication
        .change(
            &invocation_id,
            &worker,
            PublicationChange::Status(InvocationStatus::Pending),
            false,
        )
        .await
        .unwrap();
    publication
        .change(
            &invocation_id,
            &worker,
            PublicationChange::Status(InvocationStatus::Running),
            false,
        )
        .await
        .unwrap();
    let identity = publication
        .begin_execution(&invocation_id, &worker, 0, &TraceContextCarrier::default())
        .await
        .unwrap();
    assert_eq!(identity.attempt, 0);
    assert!(publication
        .change(
            &invocation_id,
            &RunnerId::from_string("stale-worker"),
            PublicationChange::Success("wrong".into()),
            false,
        )
        .await
        .is_err());
    publication
        .change(
            &invocation_id,
            &worker,
            PublicationChange::Success("ok".into()),
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        state
            .get_result(&invocation_id)
            .await
            .unwrap()
            .as_ref()
            .and_then(|result| result.as_inline()),
        Some("ok")
    );
    assert_eq!(
        orchestrator
            .get_invocation_status(&invocation_id)
            .await
            .unwrap()
            .status,
        InvocationStatus::Success
    );
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);

    let recovery_call = CallDTO::new(TaskId::new("test", "recovery"), SerializedArguments::new());
    let recovery_id = InvocationId::new();
    publication
        .submit(SubmissionPublication {
            invocation: InvocationDTO::new(
                recovery_id.clone(),
                recovery_call.task_id.clone(),
                recovery_call.call_id.clone(),
            ),
            call: recovery_call,
            runner_id: runner.clone(),
            runner_context: None,
            workflow_root: false,
            cc_arguments: None,
            rate: None,
            route: PublicationRoute {
                queue: "default".into(),
                priority: 0.0,
            },
        })
        .await
        .unwrap();
    assert_eq!(
        broker.retrieve_invocation(None).await.unwrap(),
        Some(recovery_id.clone())
    );
    publication
        .change(
            &recovery_id,
            &RunnerId::from_string("lost-worker"),
            PublicationChange::Status(InvocationStatus::Pending),
            false,
        )
        .await
        .unwrap();
    let lost_since = Instant::now();
    loop {
        let recover = PublicationChange::Recover {
            status: InvocationStatus::PendingRecovery,
            stale_after_seconds: 1,
            route: PublicationRoute {
                queue: "default".into(),
                priority: 0.0,
            },
        };
        let recovery = RunnerId::from_string("recovery-service");
        let recovered = publication.change(&recovery_id, &recovery, recover, false);
        if recovered.await.unwrap().is_some() {
            break;
        }
        assert!(lost_since.elapsed() < DEADLINE, "not recovered");
        tokio::time::sleep(POLL).await;
    }
    assert_eq!(
        broker.retrieve_invocation(None).await.unwrap(),
        Some(recovery_id.clone())
    );

    container.stop().await.unwrap();
    assert!(state.get_invocation(&recovery_id).await.is_err());
    container.start().await.unwrap();
    let restarted_port = container.get_host_port_ipv4(6379).await.unwrap();
    assert_eq!(uri, format!("redis://127.0.0.1:{restarted_port}/"));
    let reconnect_deadline = Instant::now() + DEADLINE;
    loop {
        match state.get_invocation(&recovery_id).await {
            Ok(value) => {
                assert_eq!(value.status, InvocationStatus::Rerouted);
                break;
            }
            Err(_) if Instant::now() < reconnect_deadline => {
                tokio::time::sleep(POLL).await;
            }
            Err(error) => panic!("Redis did not reconnect after restart: {error}"),
        }
    }

    let reopened = RedisStateBackend::new(Arc::new(RedisPool::new(&uri, "publication").unwrap()));
    assert_eq!(
        reopened.get_invocation(&recovery_id).await.unwrap().status,
        InvocationStatus::Rerouted
    );
}

#[tokio::test]
#[ignore = "requires Docker and openssl"]
async fn tls_authentication_and_transport_rejections() {
    let tls = tls_fixture();
    let image = GenericImage::new("redis", "alpine")
        .with_exposed_port(6379_u16.tcp())
        .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
        .with_copy_to("/tls/ca.crt", tls.path().join("ca.crt"))
        .with_copy_to("/tls/server.crt", tls.path().join("server.crt"))
        .with_copy_to("/tls/server.key", tls.path().join("server.key"))
        .with_cmd([
            "redis-server",
            "--port",
            "0",
            "--tls-port",
            "6379",
            "--tls-cert-file",
            "/tls/server.crt",
            "--tls-key-file",
            "/tls/server.key",
            "--tls-ca-cert-file",
            "/tls/ca.crt",
            "--tls-auth-clients",
            "no",
            "--requirepass",
            "correct-password",
            "--appendonly",
            "yes",
            "--maxmemory-policy",
            "noeviction",
        ]);
    let container = image.start().await.unwrap();
    let port = container.get_host_port_ipv4(6379).await.unwrap();
    let ca = std::fs::read(tls.path().join("ca.crt")).unwrap();
    let options = RedisOptions {
        connection_timeout_ms: 5_000,
        operation_timeout_ms: 5_000,
        require_durable_server: true,
        ..RedisOptions::default()
    };

    let valid = RedisPool::new_tls_with_options(
        &format!("rediss://default:correct-password@127.0.0.1:{port}/"),
        "secure",
        options.clone(),
        RedisTlsOptions::private_ca_pem(ca.clone()).unwrap(),
    )
    .unwrap();
    valid.verify_server_policy().await.unwrap();

    let wrong_host = RedisPool::new_tls_with_options(
        &format!("rediss://default:correct-password@localhost:{port}/"),
        "wrong-host",
        options.clone(),
        RedisTlsOptions::private_ca_pem(ca.clone()).unwrap(),
    )
    .unwrap();
    assert!(wrong_host.conn().await.is_err());

    let wrong_ca = RedisPool::new_tls_with_options(
        &format!("rediss://default:correct-password@127.0.0.1:{port}/"),
        "wrong-ca",
        options.clone(),
        RedisTlsOptions::private_ca_pem(std::fs::read(tls.path().join("other-ca.crt")).unwrap())
            .unwrap(),
    )
    .unwrap();
    assert!(wrong_ca.conn().await.is_err());

    let wrong_credentials = RedisPool::new_tls_with_options(
        &format!("rediss://default:wrong-password@127.0.0.1:{port}/"),
        "wrong-credentials",
        options,
        RedisTlsOptions::private_ca_pem(ca).unwrap(),
    )
    .unwrap();
    assert!(wrong_credentials.conn().await.is_err());

    let plaintext = RedisPool::new(
        &format!("redis://default:correct-password@127.0.0.1:{port}/"),
        "plaintext",
    )
    .unwrap();
    assert!(plaintext.conn().await.is_err());
}

fn limited_pool(uri: &str, max_queue_rows: u32) -> Arc<RedisPool> {
    Arc::new(
        RedisPool::new_with_options(
            uri,
            &new_app(),
            RedisOptions {
                max_queue_rows,
                ..RedisOptions::default()
            },
        )
        .unwrap(),
    )
}

/// What was queued during the delay comes behind the due entries of its priority;
/// queued again, an entry is due at once and only once.
#[tokio::test]
#[ignore = "requires Docker"]
async fn due_entries_keep_the_order_in_which_they_were_queued() {
    let (_container, uri) = redis_uri().await;
    let broker = RedisBroker::new(limited_pool(&uri, 100));
    let task = TaskId::new("test", "delayed");
    let [low, high, immediate, replaced] = [(); 4].map(|()| InvocationId::new());
    let delay = Duration::from_millis(400);

    for (id, priority) in [(&low, 0.0), (&high, 1.0)] {
        broker
            .route_invocation_after(id, Some(&task), "default", priority, delay)
            .await
            .unwrap();
    }
    broker
        .route_invocation_with_options(&immediate, Some(&task), "default", 0.0)
        .await
        .unwrap();
    let deadline = Instant::now() + DEADLINE;
    while broker.count_invocations(Some(&task)).await.unwrap() < 3 {
        assert!(Instant::now() < deadline, "not due");
        tokio::time::sleep(POLL).await;
    }
    for expected in [&high, &low, &immediate] {
        assert_eq!(
            broker
                .retrieve_invocation_from_queue("default", Some(&task))
                .await
                .unwrap()
                .as_ref(),
            Some(expected)
        );
    }
    assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);

    broker
        .route_invocation_after(&replaced, Some(&task), "default", 0.0, HOUR)
        .await
        .unwrap();
    broker
        .route_invocation_with_options(&replaced, Some(&task), "default", 0.0)
        .await
        .unwrap();
    assert_eq!(
        broker.retrieve_invocation(None).await.unwrap(),
        Some(replaced)
    );
    assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
}

/// Delayed entries count for the limit of the queue, until a purge removes them.
#[tokio::test]
#[ignore = "requires Docker"]
async fn delayed_entries_take_places_that_a_purge_frees() {
    let (_container, uri) = redis_uri().await;
    let broker = RedisBroker::new(limited_pool(&uri, 2));
    let [task_a, task_b] = ["a", "b"].map(|name| TaskId::new("test", name));
    let later = async |task: Option<&TaskId>| {
        let id = InvocationId::new();
        broker
            .route_invocation_after(&id, task, "slow", 0.0, HOUR)
            .await
    };
    later(Some(&task_a)).await.unwrap();
    later(Some(&task_b)).await.unwrap();
    assert!(later(None).await.is_err());

    // The entry of the other task keeps its place.
    broker.purge(Some(&task_a)).await.unwrap();
    later(None).await.unwrap();
    assert!(later(None).await.is_err());

    broker.purge(None).await.unwrap();
    for _ in 0..2 {
        broker
            .route_invocation_with_options(&InvocationId::new(), None, "slow", 0.0)
            .await
            .unwrap();
    }
    assert!(later(None).await.is_err());
    assert_eq!(broker.count_invocations(None).await.unwrap(), 2);
}

/// What the shared rate suite does not see, with one start per hour.
struct Limited {
    _container: Guard,
    broker: RedisBroker,
    orchestrator: RedisOrchestrator,
    publication: Arc<dyn RuntimePublication>,
    store: Arc<dyn RateLimitStore>,
    worker: RunnerId,
}

impl Limited {
    async fn start(max_queue_rows: u32) -> Self {
        let (container, uri) = redis_uri().await;
        let pool = limited_pool(&uri, max_queue_rows);
        let orchestrator = RedisOrchestrator::new(Arc::clone(&pool));
        Self {
            _container: container,
            broker: RedisBroker::new(pool),
            publication: orchestrator.runtime_publication().unwrap(),
            store: orchestrator.rate_limits().unwrap(),
            orchestrator,
            worker: RunnerId::from_string("worker-a"),
        }
    }

    async fn submit(&self, request: &RateRequest, in_line: bool) -> RustvelloResult<InvocationId> {
        let call = CallDTO::new(request.key.task_id.clone(), SerializedArguments::new());
        let id = InvocationId::new();
        let submission = SubmissionPublication {
            invocation: InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone()),
            call,
            runner_id: RunnerId::from_string("submitter"),
            runner_context: None,
            workflow_root: false,
            cc_arguments: None,
            rate: in_line.then(|| request.clone()),
            route: request.route.clone(),
        };
        assert!(self.publication.submit(submission).await?);
        Ok(id)
    }

    /// Whether the run started.
    async fn claim(&self, id: &InvocationId, request: &RateRequest) -> RustvelloResult<bool> {
        let claim = self
            .publication
            .claim_rated(id, &self.worker, None, request)
            .await?;
        Ok(matches!(claim, Some(RatedClaim::Started { .. })))
    }

    async fn change(&self, id: &InvocationId, change: PublicationChange) {
        self.publication
            .change(id, &self.worker, change, false)
            .await
            .unwrap()
            .expect("the change was made");
    }

    /// Runs in the line of a known key.
    async fn waiting(&self, request: &RateRequest) -> u64 {
        let view = self.store.get_rate_limit(&request.key).await.unwrap();
        view.expect("the key is known").waiting
    }
}

fn hourly(key: &str) -> RateRequest {
    RateRequest::new(
        RateKey::new(TaskId::new("test", "limited"), key),
        key,
        RatePolicy::new("1/h".parse().unwrap(), Some(1)).unwrap(),
        PublicationRoute {
            queue: "default".into(),
            priority: 0.0,
        },
    )
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_run_with_a_changed_rate_key_moves_to_the_other_line() {
    let limited = Limited::start(100).await;
    let (before, after) = (hourly("before"), hourly("after"));
    let called = limited.submit(&before, true).await.unwrap();
    let waiting = limited.submit(&before, true).await.unwrap();
    assert_eq!(limited.waiting(&before).await, 2);

    assert!(limited.claim(&waiting, &after).await.unwrap());
    assert_eq!(limited.waiting(&before).await, 1);
    assert!(!limited.claim(&called, &after).await.unwrap());
    assert_eq!(limited.waiting(&before).await, 0);
    assert_eq!(limited.store.lines(None, 10).await.unwrap(), [after.key]);
    let waits = limited.store.rate_waits(&[called]).await.unwrap();
    assert!(waits[0].due.is_some());
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_delayed_retry_takes_no_start_before_its_time() {
    let limited = Limited::start(100).await;
    let limit = hourly("");
    let id = limited.submit(&limit, false).await.unwrap();
    assert!(limited.claim(&id, &limit).await.unwrap());
    limited
        .change(&id, PublicationChange::Status(InvocationStatus::Running))
        .await;
    let retry = PublicationChange::DelayedRetry {
        route: limit.route.clone(),
        delay: Duration::from_secs(60),
        error: None,
    };
    limited.change(&id, retry).await;
    let two_hours = Duration::from_secs(7_200);
    limited
        .store
        .age_for_testing(&limit.key, two_hours)
        .await
        .unwrap();

    assert!(matches!(
        limited.claim(&id, &limit).await,
        Err(RustvelloError::InvalidStatusTransition { .. })
    ));
    assert_eq!(limited.waiting(&limit).await, 0);
    assert_eq!(limited.broker.count_invocations(None).await.unwrap(), 0);
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn waiting_runs_count_for_admission_and_are_purged() {
    let limited = Limited::start(2).await;
    let limit = hourly("");
    let first = limited.submit(&limit, true).await.unwrap();
    let second = limited.submit(&limit, true).await.unwrap();
    assert!(limited.submit(&limit, true).await.is_err());
    assert!(limited.claim(&first, &limit).await.unwrap());
    let third = limited.submit(&limit, true).await.unwrap();

    let task = &limit.key.task_id;
    limited.broker.purge(Some(task)).await.unwrap();
    assert_eq!(limited.waiting(&limit).await, 0);
    let waits = limited.store.rate_waits(&[second, third]).await.unwrap();
    assert_eq!(waits, []);
    // Both places are free again, and the purge allows no extra start.
    for _ in 0..2 {
        let id = limited.submit(&limit, true).await.unwrap();
        assert!(!limited.claim(&id, &limit).await.unwrap());
    }
    assert!(limited.submit(&limit, true).await.is_err());

    limited.orchestrator.purge().await.unwrap();
    assert_eq!(limited.store.lines(None, 10).await.unwrap(), []);
    let view = limited.store.get_rate_limit(&limit.key).await.unwrap();
    assert!(view.is_none());
    let again = limited.submit(&limit, true).await.unwrap();
    assert!(limited.claim(&again, &limit).await.unwrap());
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn ended_and_removed_runs_leave_the_line() {
    let limited = Limited::start(100).await;
    let limit = hourly("");
    let mut ids = Vec::new();
    for _ in 0..4 {
        ids.push(limited.submit(&limit, true).await.unwrap());
    }
    // Written without the publication: only the repair can notice it.
    for id in &ids[..2] {
        limited
            .orchestrator
            .set_invocation_status(id, InvocationStatus::Cancelled, Some(&limited.worker))
            .await
            .unwrap();
    }
    assert_eq!(limited.waiting(&limit).await, 4);
    limited
        .store
        .repair_line(&limit.key, Some(limit.policy))
        .await
        .unwrap();
    assert_eq!(limited.waiting(&limit).await, 2);

    limited
        .orchestrator
        .remove_invocation(&ids[2])
        .await
        .unwrap();
    assert_eq!(limited.waiting(&limit).await, 1);
    assert_eq!(
        limited.broker.retrieve_invocation(None).await.unwrap(),
        Some(ids[3].clone())
    );
    assert!(limited.claim(&ids[3], &limit).await.unwrap());
}

/// Its lists are not there: the runs in it would be shown nowhere and never recovered.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_store_of_an_older_version_is_refused() {
    let (_container, uri) = redis_uri().await;
    let app = new_app();
    let mut other = make_pool(&uri).conn().await.unwrap();
    let old_key = format!("rustvello:{app}:broker:sequence");
    redis::cmd("SET")
        .arg(&old_key)
        .arg(7)
        .query_async::<()>(&mut other)
        .await
        .unwrap();

    let pool = RedisPool::new(&uri, &app).unwrap();
    let Err(error) = pool.conn().await else {
        panic!("an old store was opened");
    };
    assert!(error.to_string().contains("older Rustvello"), "{error}");

    redis::cmd("DEL")
        .arg(&old_key)
        .query_async::<()>(&mut other)
        .await
        .unwrap();
    pool.conn().await.unwrap();
}

/// The id of an app is a text, not a pattern.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_purge_spares_an_app_with_a_similar_name() {
    let (_container, uri) = redis_uri().await;
    let app = new_app();
    let [purged, spared] = ["*", "-2"].map(|end| {
        let pool = RedisPool::new(&uri, &format!("{app}{end}")).unwrap();
        RedisStateBackend::new(Arc::new(pool))
    });
    for state in [&purged, &spared] {
        state.store_app_info("shop", "{}").await.unwrap();
    }
    purged.purge().await.unwrap();
    assert_eq!(purged.get_app_info("shop").await.unwrap(), None);
    assert!(spared.get_app_info("shop").await.unwrap().is_some());
}

/// Every key of an app with all that is in it.
async fn dump(pool: &RedisPool) -> Vec<String> {
    const READ_ALL: &str = r"
        local read = {
            string = function(key) return {redis.call('GET', key)} end,
            hash = function(key) return redis.call('HGETALL', key) end,
            set = function(key) return redis.call('SMEMBERS', key) end,
            zset = function(key) return redis.call('ZRANGE', key, 0, -1) end,
            list = function(key) return redis.call('LRANGE', key, 0, -1) end,
        }
        local found = {}
        for _, key in ipairs(redis.call('KEYS', ARGV[1] .. '*')) do
            local kind = redis.call('TYPE', key).ok
            table.insert(found, key .. ': ' .. table.concat(read[kind](key), ' '))
        end
        return found
    ";
    let mut conn = pool.conn().await.unwrap();
    redis::Script::new(READ_ALL)
        .arg(pool.prefix())
        .invoke_async(&mut conn)
        .await
        .unwrap()
}

/// A line that stays behind shows a run that nobody can open, and memory never gets
/// free.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_removed_run_is_in_no_key() {
    let (_container, uri) = redis_uri().await;
    let pool = make_pool(&uri);
    let orchestrator = RedisOrchestrator::new(Arc::clone(&pool));
    let state = RedisStateBackend::new(Arc::clone(&pool));
    let publication = orchestrator.runtime_publication().unwrap();
    let worker = RunnerId::from_string("worker-a");
    let task = TaskId::new("test", "removed");
    let mut arguments = SerializedArguments::new();
    arguments.insert("customer", "7");
    let call = CallDTO::new(task.clone(), arguments.clone());
    let id = InvocationId::new();
    let submission = SubmissionPublication {
        invocation: InvocationDTO::with_workflow(
            id.clone(),
            task.clone(),
            call.call_id.clone(),
            Some(InvocationId::new()),
            WorkflowIdentity::root(id.clone(), task),
        ),
        call,
        runner_id: RunnerId::from_string("submitter"),
        runner_context: None,
        workflow_root: true,
        cc_arguments: Some(arguments),
        rate: None,
        route: PublicationRoute {
            queue: "default".into(),
            priority: 0.0,
        },
    };
    assert!(publication.submit(submission).await.unwrap());
    for status in [InvocationStatus::Pending, InvocationStatus::Running] {
        publication
            .change(&id, &worker, PublicationChange::Status(status), false)
            .await
            .unwrap();
    }
    publication
        .begin_execution(&id, &worker, 0, &TraceContextCarrier::default())
        .await
        .unwrap();
    publication
        .change(&id, &worker, PublicationChange::Success("1".into()), true)
        .await
        .unwrap();

    let naming_it = async || {
        let mut keys = dump(&pool).await;
        keys.retain(|key| key.contains(id.as_str()));
        keys
    };
    assert!(naming_it().await.len() > 10);
    state.purge_invocation(&id).await.unwrap();
    orchestrator.remove_invocation(&id).await.unwrap();
    assert_eq!(naming_it().await, [""; 0]);
}

/// A sweep reads the old payloads in steps of 500. Those that somebody holds stay in
/// front, and must not hide the others.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_sweep_goes_past_what_is_held() {
    let payloads = make_payload_store().await;
    let digests: Vec<String> = (0..501).map(|n| format!("{n:064}")).collect();
    let (free, held) = digests.split_last().unwrap();
    let put = async |digest: &String| {
        let meta = PayloadRef {
            digest: digest.clone(),
            size: 1,
            stored_size: 1,
            codec: Codec::None,
        };
        payloads.put(&meta, b"1").await.unwrap();
    };
    for digest in held {
        put(digest).await;
    }
    payloads.hold("run-1", held).await.unwrap();
    put(free).await;

    let later = chrono::Utc::now() + chrono::Duration::seconds(60);
    assert_eq!(payloads.sweep(later).await.unwrap(), 1);
    assert_eq!(payloads.meta(free).await.unwrap(), None);
}
