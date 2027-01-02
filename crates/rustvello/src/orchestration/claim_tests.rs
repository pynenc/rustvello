//! Claims for runs that somebody waits for, and a queue beside a publication.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rustvello_core::broker::Broker;
use rustvello_core::context::{AttemptSignal, InvocationContext, ATTEMPT_SIGNAL, INVOCATION_CTX};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::invocation::InvocationHandle;
use rustvello_core::orchestrator::{InvocationControlBackend, PLACE_GRACE};
use rustvello_core::payload::PayloadManager;
use rustvello_core::publication::{
    PublicationChange, PublicationDomain, RuntimePublication, SubmissionPublication,
};
use rustvello_core::state_backend::StateBackend;
use rustvello_mem::broker::MemBroker;
use rustvello_mem::orchestrator::MemOrchestrator;
use rustvello_mem::payload_store::MemPayloadStore;
use rustvello_mem::state_backend::MemStateBackend;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::{AppConfig, OnConcurrencyLimit, PayloadConfig, TaskConfig};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{ExecutionAttemptIdentity, InvocationDTO, TraceContextCarrier};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinState, JoinStep};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus, InvocationStatusRecord};
use rustvello_test_suite::whole::WholeControl;

use super::test_store::{forward, Calls, TestControl};
use super::{Candidate, Orchestrator};
use crate::task_catalog::TaskCatalog;

/// A broker that cannot pick one entry, like RabbitMQ.
#[derive(Default)]
struct PlainBroker {
    mem: MemBroker,
    calls: Calls,
}

forward!(Broker for PlainBroker {
    route_invocation_with_options(id: [&InvocationId], task_id: [Option<&TaskId>], queue: [&str], priority: [f64]) -> [()];
    retrieve_invocation_from_queue(queue: [&str], task_id: [Option<&TaskId>]) -> [Option<InvocationId>];
    retrieve_invocation_for_language_from_queue(language: [TaskLanguage], queue: [&str]) -> [Option<InvocationId>];
    count_invocations_in_queues(queues: [&[String]], task_id: [Option<&TaskId>]) -> [usize];
    route_invocation(id: [&InvocationId]) -> [()];
    route_invocation_for_task(id: [&InvocationId], task_id: [&TaskId]) -> [()];
    retrieve_invocation(task_id: [Option<&TaskId>]) -> [Option<InvocationId>];
    retrieve_invocation_for_language(language: [TaskLanguage]) -> [Option<InvocationId>];
    count_invocations(task_id: [Option<&TaskId>]) -> [usize];
    forget_invocation(id: [&InvocationId]) -> [()];
    purge(task_id: [Option<&TaskId>]) -> [()];
} {});

pub(super) struct Fixture {
    pub(super) orchestrator: Orchestrator,
    pub(super) control: Arc<dyn InvocationControlBackend>,
    pub(super) state: Arc<dyn StateBackend>,
    pub(super) broker: Arc<dyn Broker>,
    pub(super) config: AppConfig,
    pub(super) catalog: TaskCatalog,
    pub(super) runner: RunnerId,
}

pub(super) fn fixture(
    control: Arc<dyn InvocationControlBackend>,
    broker: Arc<dyn Broker>,
) -> Fixture {
    fixture_over(control, Arc::new(MemStateBackend::new()), broker)
}

pub(super) fn fixture_over(
    control: Arc<dyn InvocationControlBackend>,
    state: Arc<dyn StateBackend>,
    broker: Arc<dyn Broker>,
) -> Fixture {
    let orchestrator = Orchestrator::new(
        Arc::clone(&control),
        Arc::clone(&state),
        Arc::clone(&broker),
        payloads(),
        None,
        168.0,
    );
    let mut catalog = TaskCatalog::new();
    let mut gpu = TaskConfig::default();
    gpu.queue = "gpu".to_owned();
    for (task_id, config) in [
        (plain(), TaskConfig::default()),
        (on_gpu(), gpu),
        (limited(), one_at_a_time()),
    ] {
        catalog
            .register_task(task_id, config, Arc::new(|_| Ok("null".to_owned())))
            .unwrap();
    }
    catalog
        .register_foreign_task(python(), TaskConfig::default())
        .unwrap();
    Fixture {
        orchestrator,
        control,
        state,
        broker,
        config: AppConfig::default(),
        catalog,
        runner: RunnerId::new(),
    }
}

/// One whose broker picks the next run itself, one whose broker delivers waited-for
/// runs, and one where these are taken by id.
fn all_brokers() -> [Fixture; 3] {
    let control = MemOrchestrator::new();
    let state = MemStateBackend::new();
    let picks = MemBroker::beside(&control, &state);
    [
        fixture_over(Arc::new(control), Arc::new(state), Arc::new(picks)),
        fixture(Arc::new(MemOrchestrator::new()), Arc::new(MemBroker::new())),
        fixture(
            Arc::new(MemOrchestrator::new()),
            Arc::new(PlainBroker::default()),
        ),
    ]
}

fn payloads() -> Arc<PayloadManager> {
    Arc::new(PayloadManager::new(
        Arc::new(MemPayloadStore::new()),
        PayloadConfig::default(),
    ))
}

pub(super) fn plain() -> TaskId {
    TaskId::new("tests", "plain")
}

fn on_gpu() -> TaskId {
    TaskId::new("tests", "on_gpu")
}

pub(super) fn limited() -> TaskId {
    TaskId::new("tests", "limited")
}

fn python() -> TaskId {
    TaskId::for_language(TaskLanguage::Python, "tests", "foreign")
}

pub(super) fn one_at_a_time() -> TaskConfig {
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);
    config.on_concurrency_limit = OnConcurrencyLimit::Wait;
    config
}

impl Fixture {
    /// A run stored and queued as a submission does.
    pub(super) async fn submit(&self, task_id: &TaskId) -> InvocationId {
        let id = InvocationId::new();
        let call = CallDTO::new(task_id.clone(), SerializedArguments::new());
        self.control
            .register_invocation_with_id(&id, &call, None)
            .await
            .unwrap();
        let invocation = InvocationDTO::new(id.clone(), task_id.clone(), call.call_id.clone());
        self.state
            .upsert_invocation(&invocation, &call)
            .await
            .unwrap();
        let queue = if *task_id == on_gpu() {
            "gpu"
        } else {
            "default"
        };
        self.broker
            .route_invocation_with_options(&id, Some(task_id), queue, 0.0)
            .await
            .unwrap();
        id
    }

    /// The same, with somebody waiting for it.
    async fn submit_waited_for(&self, task_id: &TaskId) -> InvocationId {
        let id = self.submit(task_id).await;
        self.control
            .set_waiting_for(&InvocationId::new(), &id)
            .await
            .unwrap();
        id
    }

    async fn claim_next(&self) -> Option<Candidate> {
        self.orchestrator
            .claim_next(&self.config, &self.catalog, TaskLanguage::Rust, || false)
            .await
            .unwrap()
    }

    async fn claim_waited(&self, own: &[InvocationId], own_only: bool) -> Option<Candidate> {
        self.orchestrator
            .claim_waited(
                &self.config,
                &self.catalog,
                TaskLanguage::Rust,
                own,
                own_only,
            )
            .await
            .unwrap()
    }

    pub(super) async fn status(&self, id: &InvocationId) -> InvocationStatus {
        self.control.get_invocation_status(id).await.unwrap().status
    }

    pub(super) async fn set_status(&self, id: &InvocationId, statuses: &[InvocationStatus]) {
        for status in statuses {
            self.control
                .set_invocation_status(id, *status, Some(&self.runner))
                .await
                .unwrap();
        }
    }
}

fn id_of(candidate: Option<Candidate>) -> Option<InvocationId> {
    candidate.map(|candidate| candidate.invocation_id)
}

#[tokio::test]
async fn a_waited_for_run_is_found_among_many_of_another_language() {
    for f in all_brokers() {
        let new_work = f.submit(&plain()).await;
        for _ in 0..100 {
            f.submit_waited_for(&python()).await;
        }
        let child = f.submit_waited_for(&plain()).await;

        let claimed = f.claim_next().await.unwrap();
        assert_eq!(claimed.invocation_id, child);
        f.orchestrator.take(&claimed, &f.runner).await.unwrap();
        // The others cannot run here, so the queue is next.
        assert_eq!(id_of(f.claim_next().await), Some(new_work));
    }
}

/// The store lists no more of them than asked for.
#[tokio::test]
async fn waited_for_runs_come_in_batches_of_the_asked_size() {
    let [f, ..] = all_brokers();
    for _ in 0..5 {
        f.submit_waited_for(&plain()).await;
    }
    for (asked, given) in [(3, 3), (10, 5)] {
        let runs = f.control.get_blocking_invocations(asked).await.unwrap();
        assert_eq!(runs.len(), given);
    }
}

#[tokio::test]
async fn a_waited_for_run_of_another_queue_is_not_taken() {
    for mut f in all_brokers() {
        let child = f.submit_waited_for(&on_gpu()).await;
        let own = [child.clone()];
        assert!(f.claim_next().await.is_none());
        assert!(f.claim_waited(&own, false).await.is_none());

        f.config.runner_queues = vec!["gpu".to_owned()];
        assert_eq!(id_of(f.claim_waited(&own, true).await), Some(child));
    }
}

#[tokio::test]
async fn a_lent_slot_takes_own_runs_first_and_never_new_work() {
    for f in all_brokers() {
        f.submit(&plain()).await;
        let of_others = f.submit_waited_for(&plain()).await;
        let child = f.submit(&plain()).await;
        let own = [child.clone()];

        let claimed = f.claim_waited(&own, false).await.unwrap();
        assert_eq!(claimed.invocation_id, child);
        f.orchestrator.take(&claimed, &f.runner).await.unwrap();

        assert!(f.claim_waited(&own, true).await.is_none());
        let claimed = f.claim_waited(&own, false).await.unwrap();
        assert_eq!(claimed.invocation_id, of_others);
        f.orchestrator.take(&claimed, &f.runner).await.unwrap();

        assert!(f.claim_waited(&own, false).await.is_none());
    }
}

/// Its delay is known only to its queue entry, which is not there yet.
#[tokio::test]
async fn an_own_run_in_retry_is_not_taken_without_its_entry() {
    for f in all_brokers() {
        let child = f.submit(&plain()).await;
        let first = f.claim_next().await.unwrap();
        f.orchestrator.take(&first, &f.runner).await.unwrap();
        f.set_status(
            &child,
            &[InvocationStatus::Running, InvocationStatus::Retry],
        )
        .await;
        assert!(f.claim_waited(&[child], false).await.is_none());
    }
}

/// A body that waits for a step lends its slot to what holds the step up, through
/// steps that do not exist yet.
#[tokio::test]
async fn the_runs_before_a_step_are_found_through_steps_that_do_not_exist() {
    let [f, ..] = all_brokers();
    let runs = [
        f.submit(&plain()).await,
        f.submit(&plain()).await,
        f.submit(&plain()).await,
    ];
    let step = JoinStep {
        task_id: plain(),
        kwargs: Default::default(),
        arg_name: "results".to_owned(),
        queue: "default".to_owned(),
        priority: 0.0,
        workflow_root: false,
        single_result: false,
    };
    let join = |members: Vec<InvocationId>, more: Vec<JoinStep>| {
        let policy = JoinFailurePolicy::Fail;
        JoinRecord::new(JoinId::new(), members, step.clone(), policy, more)
    };
    let last_of = |join: &JoinRecord| join.steps().last().unwrap().0.clone();
    let inner = join(runs[..2].to_vec(), vec![step.clone()]);
    let outer = join(vec![last_of(&inner), runs[2].clone()], Vec::new());
    f.state.create_join(&inner).await.unwrap();
    f.state.create_join(&outer).await.unwrap();
    f.state
        .record_join_member_final(&inner.join_id, &runs[0])
        .await
        .unwrap();

    let waited = [last_of(&outer)];
    let before = f.orchestrator.runs_before(&waited).await.unwrap();
    assert_eq!(before, [runs[2].clone(), runs[1].clone()]);
    let claimed = f.claim_waited(&before[1..], true).await;
    assert_eq!(id_of(claimed), Some(runs[1].clone()));

    // The outer join is done: only the step itself is left.
    f.state
        .finish_join(&outer.join_id, JoinState::Completed, None)
        .await
        .unwrap();
    let before = f.orchestrator.runs_before(&waited).await.unwrap();
    assert_eq!(before, waited);
}

/// There can be thousands of them, and each costs a call.
#[tokio::test]
async fn a_runner_that_has_to_stop_does_not_go_past_all_runs_at_their_limit_first() {
    for f in all_brokers() {
        f.submit(&limited()).await;
        let first = f.claim_next().await.unwrap();
        f.orchestrator.take(&first, &f.runner).await.unwrap();
        for _ in 0..20 {
            f.submit(&limited()).await;
        }
        for (has_to_stop, left) in [(true, 12), (false, 0)] {
            let claimed =
                f.orchestrator
                    .claim_next(&f.config, &f.catalog, TaskLanguage::Rust, || has_to_stop);
            assert!(claimed.await.unwrap().is_none());
            assert_eq!(f.broker.count_invocations(None).await.unwrap(), left);
        }
    }
}

#[tokio::test]
async fn a_claim_slower_than_the_grace_confirms_its_place() {
    let [f, ..] = all_brokers();
    let slow = f.submit(&limited()).await;
    let mut claimed = f.claim_next().await.unwrap();
    assert_eq!(claimed.invocation_id, slow);
    let place = claimed.place.as_mut().unwrap();
    place.asked_at = place.asked_at.checked_sub(PLACE_GRACE).unwrap();

    // Maintenance gave the place away, and another run has it.
    f.control
        .remove_from_concurrency_index(&slow)
        .await
        .unwrap();
    let other = f.submit(&limited()).await;
    assert!(f
        .control
        .try_acquire_concurrency_slot(
            &other,
            &limited(),
            &one_at_a_time(),
            Some(&SerializedArguments::new()),
        )
        .await
        .unwrap());

    let lost = f.orchestrator.take(&claimed, &f.runner).await;
    assert!(
        matches!(lost, Err(RustvelloError::InvalidStatusTransition { .. })),
        "{lost:?}"
    );
    assert_eq!(f.status(&slow).await, InvocationStatus::Rerouted);
    assert_eq!(f.broker.count_invocations(None).await.unwrap(), 2);

    // With the place free again the same claim goes through.
    f.control
        .remove_from_concurrency_index(&other)
        .await
        .unwrap();
    f.orchestrator.take(&claimed, &f.runner).await.unwrap();
    assert_eq!(f.status(&slow).await, InvocationStatus::Pending);
}

#[tokio::test]
async fn a_worker_that_lost_its_run_begins_no_attempt() {
    let [f, ..] = all_brokers();
    let trace = TraceContextCarrier::default();
    let id = f.submit(&plain()).await;
    f.set_status(&id, &[InvocationStatus::Pending, InvocationStatus::Running])
        .await;
    let first = f
        .orchestrator
        .begin_execution(&id, &f.runner, 0, &trace)
        .await
        .unwrap();
    assert_eq!(first.attempt, 0);

    let new = RunnerId::new();
    for status in [
        InvocationStatus::RunningRecovery,
        InvocationStatus::Rerouted,
        InvocationStatus::Pending,
        InvocationStatus::Running,
    ] {
        f.control
            .set_invocation_status(&id, status, Some(&new))
            .await
            .unwrap();
    }
    let late = f
        .orchestrator
        .begin_execution(&id, &f.runner, 0, &trace)
        .await;
    assert!(
        matches!(late, Err(RustvelloError::OwnershipViolation { .. })),
        "{late:?}"
    );
    // The late worker did not use up a number.
    let second = f
        .orchestrator
        .begin_execution(&id, &new, 0, &trace)
        .await
        .unwrap();
    assert_eq!(second.attempt, 1);
}

/// Says only whether it can do without its own queue.
struct TestPublication {
    needs_own_queue: bool,
}

#[async_trait]
impl RuntimePublication for TestPublication {
    fn domain(&self) -> PublicationDomain {
        Arc::from("one database")
    }

    fn needs_own_queue(&self) -> bool {
        self.needs_own_queue
    }

    async fn begin_execution(
        &self,
        _: &InvocationId,
        _: &RunnerId,
        _: u32,
        _: &TraceContextCarrier,
    ) -> RustvelloResult<ExecutionAttemptIdentity> {
        unreachable!("the queue is elsewhere")
    }

    async fn submit(&self, _: SubmissionPublication) -> RustvelloResult<bool> {
        unreachable!("the queue is elsewhere")
    }

    async fn change(
        &self,
        _: &InvocationId,
        _: &RunnerId,
        _: PublicationChange,
        _: bool,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        unreachable!("the queue is elsewhere")
    }
}

#[tokio::test]
async fn a_queue_elsewhere_is_refused_only_by_a_publication_that_needs_its_own() {
    let with = |needs_own_queue| {
        let control = TestControl {
            publication: Some(Arc::new(TestPublication { needs_own_queue })),
            ..TestControl::default()
        };
        fixture(Arc::new(control), Arc::new(MemBroker::new()))
    };
    let refused = with(true).orchestrator.check_backends();
    assert!(
        matches!(refused, Err(RustvelloError::Configuration { .. })),
        "{refused:?}"
    );

    let f = with(false);
    f.orchestrator.check_backends().unwrap();
    assert!(f.orchestrator.publication().unwrap().is_none());
    assert!(f
        .orchestrator
        .require_crash_consistent_publication()
        .is_err());
    // Work goes through the separate writes.
    let id = f.submit(&plain()).await;
    let claimed = f.claim_next().await.unwrap();
    f.orchestrator.take(&claimed, &f.runner).await.unwrap();
    assert_eq!(f.status(&id).await, InvocationStatus::Pending);
}

/// The context of a body that runs as `id`.
fn body_of(id: &InvocationId) -> InvocationContext {
    InvocationContext {
        invocation_id: id.clone(),
        task_id: plain(),
        workflow: None,
        is_workflow_defining: false,
        state_backend: None,
        payloads: None,
        parent_invocation_id: None,
        num_retries: 0,
        trace_context: TraceContextCarrier::default(),
        steps: Default::default(),
    }
}

fn handle(f: &Fixture, id: &InvocationId) -> InvocationHandle<serde_json::Value> {
    InvocationHandle::new(
        id.clone(),
        Arc::clone(&f.control),
        Arc::clone(&f.state),
        payloads(),
    )
}

#[tokio::test]
async fn a_wait_is_announced_and_stops_with_its_attempt() {
    let [f, ..] = all_brokers();
    let parent = f.submit(&plain()).await;
    let child = f.submit(&plain()).await;
    let signal = AttemptSignal::default();
    let waited_for = handle(&f, &child);
    // An hour between two polls: only the signal can end the wait in time.
    let body = tokio::spawn(INVOCATION_CTX.scope(
        body_of(&parent),
        ATTEMPT_SIGNAL.scope(signal.clone(), async move {
            waited_for.wait(Duration::from_secs(3600)).await
        }),
    ));
    signal.waits().waiting().await;
    assert_eq!(signal.waits().targets(), std::slice::from_ref(&child));

    signal.abandon();
    let error = body.await.unwrap().unwrap_err();
    assert!(error.to_string().contains("abandoned"), "{error}");
    assert!(!signal.waits().is_waiting());
    assert_eq!(f.control.get_waiters(&child).await.unwrap(), [parent]);
}

#[tokio::test]
async fn waiting_for_oneself_fails_and_for_a_finished_run_is_no_wait() {
    let [f, ..] = all_brokers();
    let id = f.submit(&plain()).await;
    let done = f.submit(&plain()).await;
    f.set_status(
        &done,
        &[InvocationStatus::Pending, InvocationStatus::Running],
    )
    .await;
    f.orchestrator
        .set_invocation_result(&done, "7", &f.runner)
        .await
        .unwrap();
    let signal = AttemptSignal::default();
    let (own, finished) = (handle(&f, &id), handle(&f, &done));
    let (own, finished) = INVOCATION_CTX
        .scope(
            body_of(&id),
            ATTEMPT_SIGNAL.scope(signal.clone(), async move {
                let poll = Duration::from_secs(3600);
                (own.wait(poll).await, finished.wait(poll).await)
            }),
        )
        .await;
    assert!(own.unwrap_err().to_string().contains("waits for itself"));
    assert_eq!(finished.unwrap(), 7);
    assert!(!signal.waits().has_waited());
}
