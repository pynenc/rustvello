//! Waiting workflows, signals and late workers against a real Redis.
//!
//! ```bash
//! cargo test -p rustvello-redis --test suspension -- --ignored
//! ```

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rustvello_core::broker::Broker;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{OrchestratorConcurrency, OrchestratorStatus, ParkedInvocation};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
    SuspendPublication,
};
use rustvello_core::state_backend::{StateBackendCore, StateBackendQuery};
use rustvello_core::suspension::{get_waiting, signal_key, SignalOutcome, WaitKind, Waiting};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus as Status};
use rustvello_redis::prelude::*;
use testcontainers::runners::AsyncRunner;
use testcontainers::ContainerAsync;
use testcontainers_modules::redis::Redis;

const HOUR: Duration = Duration::from_secs(3600);
const SHORT: Duration = Duration::from_millis(300);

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
    _container: ContainerAsync<Redis>,
    broker: RedisBroker,
    orchestrator: RedisOrchestrator,
    state: RedisStateBackend,
    publication: Arc<dyn RuntimePublication>,
}

impl Fixture {
    async fn new(max_queue_rows: u32) -> Self {
        let container = Redis::default().start().await.unwrap();
        let port = container.get_host_port_ipv4(6379).await.unwrap();
        let options = RedisOptions {
            max_queue_rows,
            operation_timeout_ms: 10_000,
            ..RedisOptions::default()
        };
        let uri = format!("redis://127.0.0.1:{port}/");
        let pool = Arc::new(RedisPool::new_with_options(&uri, "waiting", options).unwrap());
        let orchestrator = RedisOrchestrator::new(Arc::clone(&pool));
        Self {
            _container: container,
            broker: RedisBroker::new(Arc::clone(&pool)),
            publication: orchestrator.runtime_publication().unwrap(),
            state: RedisStateBackend::new(pool),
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

    async fn signal(&self, id: &InvocationId, name: &str, value: &str) -> SignalOutcome {
        self.publication
            .send_signal(id, name, &value.into())
            .await
            .unwrap()
    }

    async fn status(&self, id: &InvocationId) -> Status {
        self.orchestrator
            .get_invocation_status(id)
            .await
            .unwrap()
            .status
    }

    async fn retries(&self, id: &InvocationId) -> u32 {
        self.orchestrator.get_invocation_retries(id).await.unwrap()
    }

    async fn data(&self, id: &InvocationId, key: &str) -> Option<Payload> {
        self.state.get_workflow_data(id, key).await.unwrap()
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

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_suspended_workflow_is_queued_for_later_and_uses_no_retry() {
    let f = Fixture::new(100).await;
    assert!(f.publication.suspends_in_transaction());
    let (id, attempt) = f.running().await;
    f.change(&id, wait_for(WaitKind::Sleep, "nap", attempt, SHORT))
        .await;

    assert_eq!(f.status(&id).await, Status::Retry);
    assert_eq!(f.retries(&id).await, 0);
    let history = f.state.get_history(&id).await.unwrap();
    assert_eq!(history.len(), 4);
    assert_eq!(history.last().unwrap().status_record.status, Status::Retry);
    let waiting = get_waiting(&f.state, &id, Status::Retry)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((waiting.name.as_str(), waiting.attempt), ("nap", attempt));

    assert_eq!(f.deliver().await, None);
    tokio::time::sleep(SHORT + Duration::from_millis(100)).await;
    assert_eq!(f.deliver().await, Some(id));
    assert_eq!(f.deliver().await, None);
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_signal_sent_before_the_wait_makes_it_due_at_once() {
    let f = Fixture::new(100).await;
    let (id, attempt) = f.running().await;
    assert_eq!(f.signal(&id, "go", "1").await, SignalOutcome::Accepted);
    assert_eq!(f.status(&id).await, Status::Running);
    assert_eq!(f.deliver().await, None);
    f.change(&id, wait_for(WaitKind::Signal, "go", attempt, HOUR))
        .await;
    assert_eq!(f.deliver().await, Some(id));
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn the_first_signal_wakes_the_wait_and_keeps_its_value() {
    let f = Fixture::new(100).await;
    let (id, attempt) = f.running().await;
    f.change(&id, wait_for(WaitKind::Signal, "go", attempt, HOUR))
        .await;
    assert_eq!(f.deliver().await, None);
    assert_eq!(f.signal(&id, "go", "1").await, SignalOutcome::Accepted);
    assert_eq!(f.signal(&id, "go", "2").await, SignalOutcome::AlreadySent);
    let stored = f.data(&id, &signal_key("go")).await;
    assert_eq!(stored, Some(Payload::from("1")));
    assert_eq!(f.status(&id).await, Status::Retry);
    assert_eq!(f.deliver().await, Some(id));
    assert_eq!(f.deliver().await, None);
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_signal_wakes_only_the_wait_that_asks_for_it() {
    let f = Fixture::new(100).await;
    for (kind, name) in [
        (WaitKind::Signal, "payment"),
        // A sleep may have the name of a signal.
        (WaitKind::Sleep, "go"),
    ] {
        let (id, attempt) = f.running().await;
        f.change(&id, wait_for(kind, name, attempt, HOUR)).await;
        assert_eq!(f.signal(&id, "go", "1").await, SignalOutcome::Accepted);
        assert_eq!(f.deliver().await, None, "{kind:?} {name}");
    }
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_signal_does_not_shorten_the_backoff_of_a_retry() {
    let f = Fixture::new(100).await;
    let (id, attempt) = f.running().await;
    // The wait of the first attempt stays stored while the second one fails.
    f.change(
        &id,
        wait_for(WaitKind::Signal, "go", attempt, Duration::ZERO),
    )
    .await;
    assert_eq!(f.deliver().await, Some(id.clone()));
    assert!(f.begin(&id).await > attempt);
    f.change(&id, retry_after(HOUR)).await;
    assert_eq!(f.signal(&id, "go", "1").await, SignalOutcome::Accepted);
    assert_eq!(f.deliver().await, None);
    assert_eq!(f.retries(&id).await, 1);
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_signal_to_a_finished_or_unknown_workflow_stores_nothing() {
    let f = Fixture::new(100).await;
    let (id, _) = f.running().await;
    f.change(&id, PublicationChange::Success("1".into())).await;
    assert_eq!(f.signal(&id, "go", "1").await, SignalOutcome::Finished);
    assert_eq!(f.data(&id, &signal_key("go")).await, None);
    let unknown = InvocationId::new();
    assert!(matches!(
        f.publication.send_signal(&unknown, "go", &"1".into()).await,
        Err(RustvelloError::InvocationNotFound { invocation_id }) if invocation_id == unknown
    ));
    assert_eq!(f.data(&unknown, &signal_key("go")).await, None);
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn only_the_owner_of_the_run_suspends_it() {
    let f = Fixture::new(100).await;
    let (id, attempt) = f.running().await;
    let replaced = RunnerId::from_string("replaced");
    let suspend = wait_for(WaitKind::Signal, "go", attempt, HOUR);
    assert!(matches!(
        f.publication.change(&id, &replaced, suspend, false).await,
        Err(RustvelloError::OwnershipViolation { .. })
    ));
    assert_eq!(f.status(&id).await, Status::Running);
    let waiting = f.data(&id, rustvello_core::suspension::WAITING_KEY).await;
    assert_eq!(waiting, None);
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

/// A worker that slept since its delivery finds the retry of its replacement.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_late_worker_does_not_start_a_retry_before_its_time() {
    let f = Fixture::new(100).await;
    let (id, _) = f.running().await;
    let delay = Duration::from_secs(1);
    f.change(&id, retry_after(delay)).await;
    let late = RunnerId::from_string("late");
    let claim = || PublicationChange::Status(Status::Pending);
    assert!(matches!(
        f.publication.change(&id, &late, claim(), false).await,
        Err(RustvelloError::InvalidStatusTransition { .. })
    ));
    assert!(matches!(
        f.publication.claim_not_started(&id, &late).await,
        Err(RustvelloError::InvalidStatusTransition { .. })
    ));
    assert_eq!(f.status(&id).await, Status::Retry);
    tokio::time::sleep(delay + Duration::from_millis(100)).await;
    assert_eq!(f.deliver().await, Some(id.clone()));
    f.change(&id, claim()).await;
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
