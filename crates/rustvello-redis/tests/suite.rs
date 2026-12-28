//! Integration tests using testcontainers to run Redis suite tests against real Redis.
//!
//! These tests require Docker to be running. Run with:
//!
//! ```bash
//! cargo test -p rustvello-redis -- --ignored          # only Docker tests
//! cargo test -p rustvello-redis -- --include-ignored   # all tests
//! ```

use std::sync::Arc;
use std::{path::Path, process::Command};

use rustvello_core::broker::Broker;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::OrchestratorStatus;
use rustvello_core::payload::{PayloadStore, StoredPayload};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
};
use rustvello_core::rate::{RateKey, RateLimitStore, RateRequest, RatedClaim};
use rustvello_core::state_backend::{StateBackendCore, StoredRunnerContext};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier};
use rustvello_proto::payload::PayloadRef;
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

/// Start a Redis container and return the connection URI.
async fn redis_uri() -> (testcontainers::ContainerAsync<Redis>, String) {
    let container = Redis::default().start().await.unwrap();
    let port = container.get_host_port_ipv4(6379).await.unwrap();
    let uri = format!("redis://127.0.0.1:{port}/");
    (container, uri)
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
    Arc::new(RedisPool::new(uri, "test").unwrap())
}

async fn make_broker() -> (testcontainers::ContainerAsync<Redis>, RedisBroker) {
    let (c, uri) = redis_uri().await;
    (c, RedisBroker::new(make_pool(&uri)))
}

async fn make_orchestrator() -> (testcontainers::ContainerAsync<Redis>, RedisOrchestrator) {
    let (c, uri) = redis_uri().await;
    (c, RedisOrchestrator::new(make_pool(&uri)))
}

async fn make_state_backend() -> (testcontainers::ContainerAsync<Redis>, RedisStateBackend) {
    let (c, uri) = redis_uri().await;
    (c, RedisStateBackend::new(make_pool(&uri)))
}

async fn make_trigger_store() -> (testcontainers::ContainerAsync<Redis>, RedisTriggerStore) {
    let (c, uri) = redis_uri().await;
    (c, RedisTriggerStore::new(make_pool(&uri)))
}

/// A Redis payload store that keeps its container running while it lives.
struct ContainedPayloadStore {
    _container: testcontainers::ContainerAsync<Redis>,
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
        "test",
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

async fn make_triple() -> (testcontainers::ContainerAsync<Redis>, BackendTriple) {
    let (container, uri) = redis_uri().await;
    let pool = make_pool(&uri);
    let triple = BackendTriple {
        broker: Arc::new(RedisBroker::new(Arc::clone(&pool))),
        orchestrator: Arc::new(RedisOrchestrator::new(Arc::clone(&pool))),
        state_backend: Arc::new(RedisStateBackend::new(pool)),
    };
    (container, triple)
}

async fn make_purge_backends() -> (testcontainers::ContainerAsync<Redis>, PurgeBackends) {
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
}

mod orchestrator_suite {
    use super::*;
    rustvello_test_suite::async_orchestrator_suite!(make_orchestrator());
}

mod rate_suite {
    use super::*;
    rustvello_test_suite::rate_publication_suite!(ignored: make_triple().await);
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
    testcontainers::ContainerAsync<Redis>,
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

    let pool_a = Arc::new(RedisPool::new(&uri, "app_a").unwrap());
    let pool_b = Arc::new(RedisPool::new(&uri, "app_b").unwrap());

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
    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
    assert_eq!(
        broker.retrieve_invocation(None).await.unwrap(),
        Some(invocation_id.clone())
    );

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
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    assert!(publication
        .change(
            &recovery_id,
            &RunnerId::from_string("recovery-service"),
            PublicationChange::Recover {
                status: InvocationStatus::PendingRecovery,
                stale_after_seconds: 1,
                route: PublicationRoute {
                    queue: "default".into(),
                    priority: 0.0,
                },
            },
            false,
        )
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        broker.retrieve_invocation(None).await.unwrap(),
        Some(recovery_id.clone())
    );

    container.stop().await.unwrap();
    assert!(state.get_invocation(&recovery_id).await.is_err());
    container.start().await.unwrap();
    let restarted_port = container.get_host_port_ipv4(6379).await.unwrap();
    assert_eq!(uri, format!("redis://127.0.0.1:{restarted_port}/"));
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let reconnect_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        match state.get_invocation(&recovery_id).await {
            Ok(value) => {
                assert_eq!(value.status, InvocationStatus::Rerouted);
                break;
            }
            Err(_) if tokio::time::Instant::now() < reconnect_deadline => {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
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

fn delayed_pool(uri: &str, max_queue_rows: u32) -> Arc<RedisPool> {
    Arc::new(
        RedisPool::new_with_options(
            uri,
            "delay_test",
            RedisOptions {
                max_queue_rows,
                ..RedisOptions::default()
            },
        )
        .unwrap(),
    )
}

const SHORT_DELAY: std::time::Duration = std::time::Duration::from_millis(400);
const PAST_SHORT_DELAY: std::time::Duration = std::time::Duration::from_millis(550);

#[tokio::test]
#[ignore = "requires Docker"]
async fn delayed_entry_is_hidden_until_due_then_delivered_once_in_priority_order() {
    let (_container, uri) = redis_uri().await;
    let broker = RedisBroker::new(delayed_pool(&uri, 100));
    assert!(broker.supports_delayed_delivery());
    let task = TaskId::new("test", "delayed");
    let (low, high, immediate) = (
        InvocationId::new(),
        InvocationId::new(),
        InvocationId::new(),
    );

    broker
        .route_invocation_after(&low, Some(&task), "default", 0.0, SHORT_DELAY)
        .await
        .unwrap();
    broker
        .route_invocation_after(&high, Some(&task), "default", 1.0, SHORT_DELAY)
        .await
        .unwrap();
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
    assert_eq!(
        broker
            .count_invocations_in_queues(&["default".to_owned()], Some(&task))
            .await
            .unwrap(),
        0
    );
    assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);

    // Routed during the delay: delivered after the due entries of equal or
    // higher priority, which keep the order they were routed in.
    broker
        .route_invocation_with_options(&immediate, Some(&task), "default", 0.0)
        .await
        .unwrap();
    assert_eq!(broker.count_invocations(None).await.unwrap(), 1);

    tokio::time::sleep(PAST_SHORT_DELAY).await;
    assert_eq!(broker.count_invocations(Some(&task)).await.unwrap(), 3);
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

    // Routing again replaces the delayed entry: delivered now, and only once.
    let replaced = InvocationId::new();
    broker
        .route_invocation_after(
            &replaced,
            Some(&task),
            "default",
            0.0,
            std::time::Duration::from_secs(60),
        )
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

#[tokio::test]
#[ignore = "requires Docker"]
async fn purge_clears_delayed_entries_and_their_admission() {
    let (_container, uri) = redis_uri().await;
    let broker = RedisBroker::new(delayed_pool(&uri, 2));
    let (task_a, task_b) = (TaskId::new("test", "a"), TaskId::new("test", "b"));
    let (a, b) = (InvocationId::new(), InvocationId::new());

    broker
        .route_invocation_after(&a, Some(&task_a), "slow", 0.0, SHORT_DELAY)
        .await
        .unwrap();
    broker
        .route_invocation_after(&b, Some(&task_b), "slow", 0.0, SHORT_DELAY)
        .await
        .unwrap();
    // Delayed entries count towards the queue admission limit.
    assert!(broker
        .route_invocation_after(&InvocationId::new(), None, "slow", 0.0, SHORT_DELAY)
        .await
        .is_err());

    broker.purge(Some(&task_a)).await.unwrap();
    tokio::time::sleep(PAST_SHORT_DELAY).await;
    assert_eq!(
        broker
            .retrieve_invocation_from_queue("slow", None)
            .await
            .unwrap(),
        Some(b)
    );
    assert_eq!(
        broker
            .retrieve_invocation_from_queue("slow", None)
            .await
            .unwrap(),
        None
    );

    broker.purge(None).await.unwrap();
    for _ in 0..2 {
        broker
            .route_invocation_after(&InvocationId::new(), None, "slow", 0.0, SHORT_DELAY)
            .await
            .unwrap();
    }
    broker.purge(None).await.unwrap();
    tokio::time::sleep(PAST_SHORT_DELAY).await;
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
    assert_eq!(
        broker
            .retrieve_invocation_from_queue("slow", None)
            .await
            .unwrap(),
        None
    );
    for _ in 0..2 {
        broker
            .route_invocation_with_options(&InvocationId::new(), None, "slow", 0.0)
            .await
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn publication_delayed_retry_commits_status_counter_and_delayed_entry() {
    let (_container, uri) = redis_uri().await;
    let pool = delayed_pool(&uri, 100);
    let broker = RedisBroker::new(Arc::clone(&pool));
    let orchestrator = RedisOrchestrator::new(Arc::clone(&pool));
    let state = RedisStateBackend::new(Arc::clone(&pool));
    let publication = orchestrator.runtime_publication().unwrap();
    assert!(publication.supports_delayed_retry());

    let call = CallDTO::new(TaskId::new("test", "flaky"), SerializedArguments::new());
    let invocation_id = InvocationId::new();
    let runner = RunnerId::from_string("submitter");
    assert!(publication
        .submit(SubmissionPublication {
            invocation: InvocationDTO::new(
                invocation_id.clone(),
                call.task_id.clone(),
                call.call_id.clone(),
            ),
            call,
            runner_id: runner,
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
        .unwrap());
    assert_eq!(
        broker.retrieve_invocation(None).await.unwrap(),
        Some(invocation_id.clone())
    );
    let worker = RunnerId::from_string("worker-a");
    for status in [InvocationStatus::Pending, InvocationStatus::Running] {
        publication
            .change(
                &invocation_id,
                &worker,
                PublicationChange::Status(status),
                false,
            )
            .await
            .unwrap();
    }

    let record = publication
        .change(
            &invocation_id,
            &worker,
            PublicationChange::DelayedRetry {
                route: PublicationRoute {
                    queue: "default".into(),
                    priority: 0.0,
                },
                delay: SHORT_DELAY,
                error: None,
            },
            false,
        )
        .await
        .unwrap()
        .expect("the delayed retry is committed");
    assert_eq!(record.status, InvocationStatus::Retry);
    assert_eq!(
        orchestrator
            .get_invocation_status(&invocation_id)
            .await
            .unwrap()
            .status,
        InvocationStatus::Retry
    );
    assert_eq!(
        orchestrator
            .get_invocation_retries(&invocation_id)
            .await
            .unwrap(),
        1
    );
    let history = state.get_history(&invocation_id).await.unwrap();
    assert_eq!(
        history.last().map(|entry| entry.status_record.status),
        Some(InvocationStatus::Retry)
    );

    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
    assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
    tokio::time::sleep(PAST_SHORT_DELAY).await;
    assert_eq!(
        broker.retrieve_invocation(None).await.unwrap(),
        Some(invocation_id.clone())
    );
    assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
    publication
        .change(
            &invocation_id,
            &worker,
            PublicationChange::Status(InvocationStatus::Pending),
            false,
        )
        .await
        .unwrap();
}

/// What the shared rate suite does not see, with one start per hour.
struct Limited {
    _container: testcontainers::ContainerAsync<Redis>,
    broker: RedisBroker,
    orchestrator: RedisOrchestrator,
    publication: Arc<dyn RuntimePublication>,
    store: Arc<dyn RateLimitStore>,
    worker: RunnerId,
}

impl Limited {
    async fn start(max_queue_rows: u32) -> Self {
        let (container, uri) = redis_uri().await;
        let pool = delayed_pool(&uri, max_queue_rows);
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
        delay: std::time::Duration::from_secs(60),
        error: None,
    };
    limited.change(&id, retry).await;
    let two_hours = std::time::Duration::from_secs(7_200);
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
