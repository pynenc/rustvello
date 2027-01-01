//! What maintenance does with the notes of runs about to be queued.
//!
//! The kill test of real processes is `tests/kills/lost_run_kill.rs`.

use std::sync::Arc;
use std::time::Duration;

use rustvello_core::broker::Broker;
use rustvello_core::orchestrator::OrchestratorStatus;
use rustvello_core::payload::PayloadManager;
use rustvello_core::queue_intent::{QueueIntent, QueueIntents};
use rustvello_mem::broker::MemBroker;
use rustvello_mem::orchestrator::MemOrchestrator;
use rustvello_mem::payload_store::MemPayloadStore;
use rustvello_mem::state_backend::MemStateBackend;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::{AppConfig, PayloadConfig};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::status::InvocationStatus;
use rustvello_test_suite::whole::WholeControl;

use super::Orchestrator;

struct Fixture {
    orchestrator: Orchestrator,
    control: Arc<MemOrchestrator>,
    broker: Arc<MemBroker>,
    notes: Arc<dyn QueueIntents>,
    runner: RunnerId,
}

fn fixture() -> Fixture {
    let control = Arc::new(MemOrchestrator::new());
    let broker = Arc::new(MemBroker::new());
    let payloads = PayloadManager::new(Arc::new(MemPayloadStore::new()), PayloadConfig::default());
    let orchestrator = Orchestrator::new(
        Arc::clone(&control) as _,
        Arc::new(MemStateBackend::new()),
        Arc::clone(&broker) as _,
        Arc::new(payloads),
        None,
        168.0,
    );
    Fixture {
        orchestrator,
        notes: control.queue_intents().unwrap(),
        control,
        broker,
        runner: RunnerId::new(),
    }
}

impl Fixture {
    /// A run a process noted, moved to the last of `statuses`, and did not queue.
    async fn noted(&self, delay: Duration, statuses: &[InvocationStatus]) -> InvocationId {
        let id = InvocationId::new();
        let task_id = TaskId::new("tests", "noted");
        let call = CallDTO::new(task_id.clone(), SerializedArguments::new());
        let intent = QueueIntent::new(id.clone(), task_id, "critical", 0.0, delay);
        self.notes.note(&intent).await.unwrap();
        self.control
            .register_invocation_with_id(&id, &call, None)
            .await
            .unwrap();
        for status in statuses {
            self.control
                .set_invocation_status(&id, *status, Some(&self.runner))
                .await
                .unwrap();
        }
        id
    }

    /// Maintenance, `grace` seconds being the time a note has to be old.
    async fn sweep(&self, grace: u64) -> u32 {
        let mut config = AppConfig::default();
        config.max_pending_seconds = grace;
        self.orchestrator.sweep_noted_runs(&config).await.unwrap()
    }

    async fn queued(&self) -> Option<InvocationId> {
        self.broker
            .retrieve_invocation_from_queue("critical", None)
            .await
            .unwrap()
    }

    async fn has_notes(&self) -> bool {
        let all = self.notes.open(chrono::Utc::now(), None, 10).await.unwrap();
        !all.is_empty()
    }
}

use InvocationStatus::{Pending, Registered, Rerouted, Retry, Running, Success};

#[tokio::test]
async fn a_noted_run_is_queued_once() {
    for statuses in [&[][..], &[Pending, Running, Retry], &[Pending, Rerouted]] {
        let f = fixture();
        let id = f.noted(Duration::ZERO, statuses).await;
        assert_eq!(f.sweep(300).await, 0, "its process may still be at work");
        assert_eq!(f.sweep(0).await, 1, "{statuses:?}");
        assert_eq!(f.sweep(0).await, 0, "the note is gone");
        assert_eq!(f.queued().await, Some(id));
        assert_eq!(f.queued().await, None);
        assert!(!f.has_notes().await);
    }
}

#[tokio::test]
async fn a_delayed_retry_keeps_its_time() {
    let f = fixture();
    let delay = Duration::from_millis(300);
    let id = f.noted(delay, &[Pending, Running, Retry]).await;
    assert_eq!(f.sweep(0).await, 1);
    assert_eq!(f.queued().await, None, "not due");
    tokio::time::sleep(delay).await;
    assert_eq!(f.queued().await, Some(id));
}

#[tokio::test]
async fn a_run_a_worker_has_is_not_queued() {
    let f = fixture();
    let id = f.noted(Duration::ZERO, &[Pending, Running]).await;
    assert_eq!(f.sweep(0).await, 0);
    assert_eq!(f.queued().await, None);
    assert!(f.has_notes().await, "it may still become a retry");

    f.control
        .set_invocation_status(&id, Success, Some(&f.runner))
        .await
        .unwrap();
    assert_eq!(f.sweep(0).await, 0);
    assert!(!f.has_notes().await, "over");
}

/// The submission was never confirmed to its caller.
#[tokio::test]
async fn a_run_that_was_never_registered_is_forgotten() {
    let f = fixture();
    let task_id = TaskId::new("tests", "noted");
    let intent = QueueIntent::new(
        InvocationId::new(),
        task_id,
        "critical",
        0.0,
        Duration::ZERO,
    );
    f.notes.note(&intent).await.unwrap();
    assert_eq!(f.sweep(0).await, 0);
    assert!(!f.has_notes().await);
    assert_eq!(f.queued().await, None);
    let registered = f.control.get_invocations_by_status(Registered, None).await;
    assert!(registered.unwrap().is_empty());
}
