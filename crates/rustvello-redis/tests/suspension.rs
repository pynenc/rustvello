//! Waiting workflows, signals and late workers against a real Redis: what the shared
//! suite does not test.
//!
//! ```bash
//! cargo test -p rustvello-redis --test suspension -- --ignored
//! ```
//!
//! Each test starts a server, unless `RUSTVELLO_REDIS_URI` names one to share.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rustvello_core::broker::Broker;
use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorConcurrency, OrchestratorStatus, ParkedInvocation};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
    SuspendPublication,
};
use rustvello_core::suspension::{signal_key, SignalOutcome, WaitKind, Waiting};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus as Status};
use rustvello_redis::prelude::*;
use rustvello_test_suite::whole::WholeControl;
use testcontainers::runners::AsyncRunner;
use testcontainers::ContainerAsync;
use testcontainers_modules::redis::Redis;

const HOUR: Duration = Duration::from_secs(3600);

fn route() -> PublicationRoute {
    PublicationRoute {
        queue: "default".into(),
        priority: 0.0,
    }
}

fn worker() -> RunnerId {
    RunnerId::from_string("worker")
}

fn task() -> TaskId {
    TaskId::new("test", "waiting")
}

fn wait_for(kind: WaitKind, name: &str, attempt: u32, delay: Duration) -> PublicationChange {
    let waiting = Waiting {
        kind,
        name: name.to_owned(),
        until: None,
        since: Utc::now(),
        attempt,
    };
    PublicationChange::Suspend(SuspendPublication {
        route: route(),
        delay,
        waiting: waiting.encode().unwrap(),
        signal_key: (kind == WaitKind::Signal).then(|| signal_key(name)),
    })
}

fn retry_after(delay: Duration) -> PublicationChange {
    PublicationChange::DelayedRetry {
        route: route(),
        delay,
        error: None,
    }
}

struct Fixture {
    /// `None` when reusing a server.
    _container: Option<ContainerAsync<Redis>>,
    broker: RedisBroker,
    orchestrator: RedisOrchestrator,
    publication: Arc<dyn RuntimePublication>,
}

impl Fixture {
    async fn new(max_queue_rows: u32) -> Self {
        let (container, uri) = if let Ok(uri) = std::env::var("RUSTVELLO_REDIS_URI") {
            (None, uri)
        } else {
            let container = Redis::default().start().await.unwrap();
            let port = container.get_host_port_ipv4(6379).await.unwrap();
            (Some(container), format!("redis://127.0.0.1:{port}/"))
        };
        let options = RedisOptions {
            max_queue_rows,
            operation_timeout_ms: 10_000,
            ..RedisOptions::default()
        };
        // Tests that share a server share no key.
        let app = RunnerId::new().to_string();
        let pool = Arc::new(RedisPool::new_with_options(&uri, &app, options).unwrap());
        let orchestrator = RedisOrchestrator::new(Arc::clone(&pool));
        Self {
            _container: container,
            broker: RedisBroker::new(pool),
            publication: orchestrator.runtime_publication().unwrap(),
            orchestrator,
        }
    }

    async fn submit(&self) -> RustvelloResult<InvocationId> {
        let call = CallDTO::new(task(), SerializedArguments::new());
        let id = InvocationId::new();
        let submission = SubmissionPublication {
            invocation: InvocationDTO::new(id.clone(), task(), call.call_id.clone()),
            call,
            runner_id: RunnerId::from_string("submitter"),
            runner_context: None,
            workflow_root: false,
            cc_arguments: None,
            rate: None,
            route: route(),
        };
        assert!(self.publication.submit(submission).await?);
        Ok(id)
    }

    /// A run in an attempt, and the number of that attempt.
    async fn running(&self) -> (InvocationId, u32) {
        let id = self.submit().await.unwrap();
        let attempt = self.begin(&id).await;
        (id, attempt)
    }

    async fn begin(&self, id: &InvocationId) -> u32 {
        for status in [Status::Pending, Status::Running] {
            self.change(id, PublicationChange::Status(status)).await;
        }
        self.publication
            .begin_execution(id, &worker(), 0, &TraceContextCarrier::default())
            .await
            .unwrap()
            .attempt
    }

    async fn change(&self, id: &InvocationId, change: PublicationChange) {
        self.publication
            .change(id, &worker(), change, false)
            .await
            .unwrap()
            .expect("the change was made");
    }

    async fn status(&self, id: &InvocationId) -> Status {
        self.orchestrator
            .get_invocation_status(id)
            .await
            .unwrap()
            .status
    }

    /// What a worker that polls now gets.
    async fn deliver(&self) -> Option<InvocationId> {
        self.broker.retrieve_invocation(None).await.unwrap()
    }

    /// Ask for the only place of the task.
    async fn acquire(&self, id: &InvocationId) -> bool {
        let mut config = TaskConfig::default();
        config.concurrency_control = ConcurrencyControlType::Task;
        config.running_concurrency = Some(1);
        self.orchestrator
            .try_acquire_concurrency_slot(id, &task(), &config, Some(&SerializedArguments::new()))
            .await
            .unwrap()
    }
}

/// Whichever comes first, every workflow must be due afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn a_signal_racing_a_suspension_is_never_missed() {
    const RUNS: usize = 100;
    let f = Fixture::new(1_000).await;
    let mut racing = Vec::new();
    for _ in 0..RUNS {
        let (id, attempt) = f.running().await;
        let (publication, workflow) = (Arc::clone(&f.publication), id.clone());
        racing.push(tokio::spawn(async move {
            let wait = wait_for(WaitKind::Signal, "go", attempt, HOUR);
            let changed = publication.change(&workflow, &worker(), wait, false).await;
            assert!(changed.unwrap().is_some());
        }));
        let publication = Arc::clone(&f.publication);
        racing.push(tokio::spawn(async move {
            let sent = publication.send_signal(&id, "go", &"1".into()).await;
            assert_eq!(sent.unwrap(), SignalOutcome::Accepted);
        }));
    }
    for side in racing {
        side.await.unwrap();
    }
    let due = f.broker.count_invocations(None).await.unwrap();
    assert_eq!(due, RUNS, "a signal was missed");
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_waiting_workflow_gives_its_place_to_a_parked_run() {
    let f = Fixture::new(100).await;
    let (id, attempt) = f.running().await;
    assert!(f.acquire(&id).await);
    let refused = f.submit().await.unwrap();
    assert_eq!(f.deliver().await, Some(refused.clone()));
    assert!(!f.acquire(&refused).await);

    let args = SerializedArguments::new();
    let parked = ParkedInvocation::new(refused.clone(), task(), Some(&args), 1, "default", 0.0);
    let key = parked.cc_key.clone();
    f.change(&refused, PublicationChange::Park(parked)).await;
    assert_eq!(f.status(&refused).await, Status::ConcurrencyControlled);
    let list = f.orchestrator.get_parked_invocations(&task(), &key).await;
    assert_eq!(list.unwrap()[0].invocation_id, refused);
    // Its worker asks once more: parked runs get no place.
    assert!(!f.acquire(&refused).await);

    f.change(&id, wait_for(WaitKind::Signal, "go", attempt, HOUR))
        .await;
    assert_eq!(f.status(&refused).await, Status::Rerouted);
    assert_eq!(f.deliver().await, Some(refused.clone()));
    assert!(f.acquire(&refused).await);
    let keys = f.orchestrator.get_parked_keys(None).await.unwrap();
    assert!(keys.is_empty());
}

/// Such a place would never be freed, and would block the task for good.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_late_worker_leaves_no_place_behind() {
    let f = Fixture::new(100).await;
    let (ended, _) = f.running().await;
    f.change(&ended, PublicationChange::Success("1".into()))
        .await;
    let (backing_off, _) = f.running().await;
    f.change(&backing_off, retry_after(HOUR)).await;
    // The claims that follow are refused.
    assert!(f.acquire(&ended).await);
    assert!(f.acquire(&backing_off).await);
    let next = f.submit().await.unwrap();
    assert!(f.acquire(&next).await, "nobody holds the place");
    f.change(&next, PublicationChange::Status(Status::Cancelled))
        .await;

    // A place left behind by an earlier release is taken back.
    f.orchestrator
        .index_for_concurrency_control(&ended, &task(), Some(&SerializedArguments::new()))
        .await
        .unwrap();
    let last = f.submit().await.unwrap();
    assert!(f.acquire(&last).await);
    assert!(!f.acquire(&InvocationId::new()).await);
}

/// The limit is for new runs: an accepted one would be stuck in `Running`.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_full_queue_refuses_no_accepted_run() {
    let f = Fixture::new(1).await;
    let (waiting, attempt) = f.running().await;
    f.submit().await.unwrap();
    assert!(f.submit().await.is_err());
    f.change(
        &waiting,
        wait_for(WaitKind::Sleep, "nap", attempt, Duration::ZERO),
    )
    .await;
    assert_eq!(f.broker.count_invocations(None).await.unwrap(), 2);
}

/// A worker that just started is not dead because it sent no heartbeat yet.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_fresh_run_without_a_heartbeat_is_not_recovered() {
    let f = Fixture::new(100).await;
    let (id, _) = f.running().await;
    let recover = async |stale_after_seconds: u64| {
        let change = PublicationChange::Recover {
            status: Status::RunningRecovery,
            stale_after_seconds,
            route: route(),
        };
        let recovery = RunnerId::from_string("recovery");
        f.publication
            .change(&id, &recovery, change, false)
            .await
            .unwrap()
    };
    assert!(recover(60).await.is_none());
    assert_eq!(f.status(&id).await, Status::Running);
    assert!(recover(0).await.is_some());
    assert_eq!(f.deliver().await, Some(id));
}
