//! Claims for runs that somebody waits for, places lost in a crash, and a queue
//! beside a publication.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::broker::Broker;
use rustvello_core::context::{AttemptSignal, InvocationContext, ATTEMPT_SIGNAL, INVOCATION_CTX};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::invocation::InvocationHandle;
use rustvello_core::orchestrator::{
    ActiveRunnerInfo, AtomicServiceExecution, InvocationControlBackend, OrchestratorBlocking,
    OrchestratorConcurrency, OrchestratorQuery, OrchestratorRecovery, OrchestratorStatus,
    ParkedInvocation, PLACE_GRACE,
};
use rustvello_core::payload::PayloadManager;
use rustvello_core::publication::{
    PublicationChange, PublicationDomain, RuntimePublication, SubmissionPublication,
};
use rustvello_core::state_backend::{StateBackend, StateBackendCore, StateBackendJoin};
use rustvello_core::waiting::WaitTarget;
use rustvello_mem::broker::MemBroker;
use rustvello_mem::orchestrator::MemOrchestrator;
use rustvello_mem::payload_store::MemPayloadStore;
use rustvello_mem::state_backend::MemStateBackend;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::{AppConfig, OnConcurrencyLimit, PayloadConfig, TaskConfig};
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{ExecutionAttemptIdentity, InvocationDTO, TraceContextCarrier};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinState, JoinStep};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus, InvocationStatusRecord};

use super::{Candidate, Orchestrator};
use crate::task_catalog::TaskCatalog;

/// Implement a port by handing the listed methods on to `self.mem`.
macro_rules! forward {
    ($port:ident for $target:ident {
        $($name:ident($($arg:ident: [$($ty:tt)*]),*) -> [$($ret:tt)*];)*
    } { $($own:tt)* }) => {
        #[async_trait]
        impl $port for $target {
            $(async fn $name(&self, $($arg: $($ty)*),*) -> RustvelloResult<$($ret)*> {
                self.mem.$name($($arg),*).await
            })*
            $($own)*
        }
    };
}

/// A broker that cannot pick one entry, like RabbitMQ.
struct PlainBroker {
    mem: MemBroker,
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

/// The memory backend with a publication, and with places that a crash left behind.
#[derive(Default)]
struct TestControl {
    mem: MemOrchestrator,
    publication: Option<Arc<dyn RuntimePublication>>,
    lost_places: Mutex<Vec<(InvocationId, TaskId)>>,
}

forward!(OrchestratorStatus for TestControl {
    register_invocation(call: [&CallDTO]) -> [InvocationId];
    register_invocation_with_id(id: [&InvocationId], call: [&CallDTO], runner: [Option<&RunnerId>]) -> [InvocationStatusRecord];
    increment_invocation_retries(id: [&InvocationId]) -> [u32];
    get_invocation_retries(id: [&InvocationId]) -> [u32];
    remove_invocation(id: [&InvocationId]) -> [()];
    get_invocation_status(id: [&InvocationId]) -> [InvocationStatusRecord];
    set_invocation_status(id: [&InvocationId], status: [InvocationStatus], runner: [Option<&RunnerId>]) -> [InvocationStatusRecord];
    purge() -> [()];
    schedule_auto_purge(id: [&InvocationId]) -> [()];
    due_for_purge(older_than: [DateTime<Utc>], limit: [usize]) -> [Vec<InvocationId>];
} {
    fn runtime_publication(&self) -> Option<Arc<dyn RuntimePublication>> {
        self.publication.clone()
    }
});

forward!(OrchestratorConcurrency for TestControl {
    check_running_concurrency(task_id: [&TaskId], config: [&TaskConfig], args: [Option<&SerializedArguments>]) -> [bool];
    index_for_concurrency_control(id: [&InvocationId], task_id: [&TaskId], args: [Option<&SerializedArguments>]) -> [()];
    remove_from_concurrency_index(id: [&InvocationId]) -> [()];
    try_acquire_concurrency_slot(id: [&InvocationId], task_id: [&TaskId], config: [&TaskConfig], args: [Option<&SerializedArguments>]) -> [bool];
    park_invocation(parked: [&ParkedInvocation]) -> [()];
    wake_next_parked(task_id: [&TaskId], key: [&str]) -> [Option<ParkedInvocation>];
    get_parked_keys(task_id: [Option<&TaskId>]) -> [Vec<(TaskId, String)>];
    get_parked_invocations(task_id: [&TaskId], key: [&str]) -> [Vec<ParkedInvocation>];
    remove_parked_invocation(id: [&InvocationId]) -> [bool];
} {
    async fn release_stale_places(
        &self,
        held_for: Duration,
        _limit: usize,
    ) -> RustvelloResult<Vec<TaskId>> {
        assert_eq!(held_for, PLACE_GRACE);
        let lost = std::mem::take(&mut *self.lost_places.lock().unwrap());
        let mut tasks = Vec::new();
        for (id, task_id) in lost {
            self.mem.remove_from_concurrency_index(&id).await?;
            tasks.push(task_id);
        }
        Ok(tasks)
    }
});

forward!(OrchestratorBlocking for TestControl {
    set_waiting_for(waiter: [&InvocationId], waited_on: [&InvocationId]) -> [()];
    get_waiters(waited_on: [&InvocationId]) -> [Vec<InvocationId>];
    release_waiters(completed: [&InvocationId]) -> [Vec<InvocationId>];
} {});

forward!(OrchestratorQuery for TestControl {
    get_invocations_by_task(task_id: [&TaskId]) -> [Vec<InvocationId>];
    get_invocations_by_call(call_id: [&CallId]) -> [Vec<InvocationId>];
    get_invocations_by_status(status: [InvocationStatus], task_id: [Option<&TaskId>]) -> [Vec<InvocationId>];
    count_invocations(task_id: [Option<&TaskId>], statuses: [Option<&[InvocationStatus]>]) -> [usize];
    get_invocation_ids_paginated(task_id: [Option<&TaskId>], statuses: [Option<&[InvocationStatus]>], limit: [usize], offset: [usize]) -> [Vec<InvocationId>];
    get_blocking_invocations(max_num: [usize]) -> [Vec<InvocationId>];
    get_existing_invocations(task_id: [&TaskId], args: [Option<&SerializedArguments>], statuses: [&[InvocationStatus]]) -> [Vec<InvocationId>];
} {});

forward!(OrchestratorRecovery for TestControl {
    register_heartbeat(runner: [&RunnerId], atomic: [bool]) -> [()];
    get_stale_pending_invocations(seconds: [u64]) -> [Vec<InvocationId>];
    get_stale_running_invocations(seconds: [u64]) -> [Vec<InvocationId>];
    get_active_runner_ids(seconds: [u64]) -> [Vec<RunnerId>];
    get_active_runners(seconds: [u64], atomic: [Option<bool>]) -> [Vec<ActiveRunnerInfo>];
    record_atomic_service_execution(runner: [&RunnerId], start: [DateTime<Utc>], end: [DateTime<Utc>]) -> [()];
    get_atomic_service_timeline() -> [Vec<AtomicServiceExecution>];
} {});

struct Fixture {
    orchestrator: Orchestrator,
    control: Arc<dyn InvocationControlBackend>,
    state: Arc<MemStateBackend>,
    broker: Arc<dyn Broker>,
    config: AppConfig,
    catalog: TaskCatalog,
    runner: RunnerId,
}

fn fixture(control: Arc<dyn InvocationControlBackend>, broker: Arc<dyn Broker>) -> Fixture {
    let state = Arc::new(MemStateBackend::new());
    let orchestrator = Orchestrator::new(
        Arc::clone(&control),
        Arc::clone(&state) as Arc<dyn StateBackend>,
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

/// One with a broker that delivers waited-for runs, one where they are taken by id.
fn both_brokers() -> [Fixture; 2] {
    let plain = PlainBroker {
        mem: MemBroker::new(),
    };
    [
        fixture(Arc::new(MemOrchestrator::new()), Arc::new(MemBroker::new())),
        fixture(Arc::new(MemOrchestrator::new()), Arc::new(plain)),
    ]
}

fn payloads() -> Arc<PayloadManager> {
    Arc::new(PayloadManager::new(
        Arc::new(MemPayloadStore::new()),
        PayloadConfig::default(),
    ))
}

fn plain() -> TaskId {
    TaskId::new("tests", "plain")
}

fn on_gpu() -> TaskId {
    TaskId::new("tests", "on_gpu")
}

fn limited() -> TaskId {
    TaskId::new("tests", "limited")
}

fn python() -> TaskId {
    TaskId::for_language(TaskLanguage::Python, "tests", "foreign")
}

fn one_at_a_time() -> TaskConfig {
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);
    config.on_concurrency_limit = OnConcurrencyLimit::Wait;
    config
}

impl Fixture {
    /// A run stored and queued as a submission does.
    async fn submit(&self, task_id: &TaskId) -> InvocationId {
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
            .claim_next(&self.config, &self.catalog, TaskLanguage::Rust)
            .await
            .unwrap()
    }

    async fn claim_waited(&self, own: &[WaitTarget], own_only: bool) -> Option<Candidate> {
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

    async fn status(&self, id: &InvocationId) -> InvocationStatus {
        self.control.get_invocation_status(id).await.unwrap().status
    }

    async fn set_status(&self, id: &InvocationId, statuses: &[InvocationStatus]) {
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
    for f in both_brokers() {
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

#[tokio::test]
async fn a_waited_for_run_of_another_queue_is_not_taken() {
    for mut f in both_brokers() {
        let child = f.submit_waited_for(&on_gpu()).await;
        let own = [WaitTarget::Invocation(child.clone())];
        assert!(f.claim_next().await.is_none());
        assert!(f.claim_waited(&own, false).await.is_none());

        f.config.runner_queues = vec!["gpu".to_owned()];
        assert_eq!(id_of(f.claim_waited(&own, true).await), Some(child));
    }
}

#[tokio::test]
async fn a_lent_slot_takes_own_runs_first_and_never_new_work() {
    for f in both_brokers() {
        f.submit(&plain()).await;
        let of_others = f.submit_waited_for(&plain()).await;
        let child = f.submit(&plain()).await;
        let own = [WaitTarget::Invocation(child.clone())];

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
    for f in both_brokers() {
        let child = f.submit(&plain()).await;
        let first = f.claim_next().await.unwrap();
        f.orchestrator.take(&first, &f.runner).await.unwrap();
        f.set_status(
            &child,
            &[InvocationStatus::Running, InvocationStatus::Retry],
        )
        .await;
        assert!(f
            .claim_waited(&[WaitTarget::Invocation(child)], false)
            .await
            .is_none());
    }
}

#[tokio::test]
async fn a_join_stands_for_what_holds_up_its_callback() {
    let [f, _] = both_brokers();
    let members = vec![f.submit(&plain()).await, f.submit(&plain()).await];
    let step = JoinStep {
        task_id: plain(),
        kwargs: Default::default(),
        arg_name: "results".to_owned(),
        queue: "default".to_owned(),
        priority: 0.0,
        workflow_root: false,
        single_result: false,
    };
    let join = JoinRecord::new(
        JoinId::new(),
        members.clone(),
        step.clone(),
        JoinFailurePolicy::Fail,
        vec![step.clone()],
    );
    f.state.create_join(&join).await.unwrap();
    f.state
        .record_join_member_final(&join.join_id, &members[0])
        .await
        .unwrap();
    let own = [WaitTarget::Join(join.join_id.clone())];
    let claimed = f.claim_waited(&own, true).await;
    assert_eq!(id_of(claimed), Some(members[1].clone()));

    // The first link is done: the second waits for the callback of the first.
    let callback = join.callback_invocation_id();
    let next = JoinRecord::new(
        join.join_id.next_in_chain(),
        vec![callback.clone()],
        step,
        JoinFailurePolicy::Fail,
        Vec::new(),
    );
    f.state.create_join(&next).await.unwrap();
    f.state
        .finish_join(&join.join_id, JoinState::Completed, None)
        .await
        .unwrap();
    let runs = f.orchestrator.open_join_runs(&join.join_id).await.unwrap();
    assert_eq!(runs, [callback]);

    // All links are done: only the final callback is left.
    f.state
        .finish_join(&next.join_id, JoinState::Completed, None)
        .await
        .unwrap();
    let runs = f.orchestrator.open_join_runs(&join.join_id).await.unwrap();
    assert_eq!(runs, [next.callback_invocation_id()]);
}

#[tokio::test]
async fn a_claim_slower_than_the_grace_confirms_its_place() {
    let [f, _] = both_brokers();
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
async fn maintenance_gives_a_lost_place_to_a_parked_run() {
    // Not in the catalog of this worker, so that only the returned task wakes it.
    let unknown = TaskId::new("elsewhere", "limited");
    let control = Arc::new(TestControl::default());
    let f = fixture(
        Arc::clone(&control) as Arc<dyn InvocationControlBackend>,
        Arc::new(MemBroker::new()),
    );
    let args = SerializedArguments::new();
    let ended = f.submit(&unknown).await;
    f.set_status(
        &ended,
        &[
            InvocationStatus::Pending,
            InvocationStatus::Running,
            InvocationStatus::Success,
        ],
    )
    .await;
    // A place that outlived its run.
    assert!(f
        .control
        .try_acquire_concurrency_slot(&ended, &unknown, &one_at_a_time(), Some(&args))
        .await
        .unwrap());
    let parked = f.submit(&unknown).await;
    f.set_status(&parked, &[InvocationStatus::ConcurrencyControlled])
        .await;
    f.control
        .park_invocation(&ParkedInvocation::new(
            parked.clone(),
            unknown.clone(),
            Some(&args),
            1,
            "default".to_owned(),
            0.0,
        ))
        .await
        .unwrap();
    let maintain = || {
        f.orchestrator
            .recover_stale_invocations(&f.config, &f.catalog, &f.runner)
    };

    maintain().await.unwrap();
    assert_eq!(
        f.status(&parked).await,
        InvocationStatus::ConcurrencyControlled
    );

    control.lost_places.lock().unwrap().push((ended, unknown));
    maintain().await.unwrap();
    assert_eq!(f.status(&parked).await, InvocationStatus::Rerouted);
}

#[tokio::test]
async fn recovery_forgets_what_the_dead_attempt_waited_for() {
    let control = Arc::new(MemOrchestrator::new());
    let f = fixture(
        Arc::clone(&control) as Arc<dyn InvocationControlBackend>,
        Arc::new(MemBroker::new()),
    );
    let parent = f.submit(&plain()).await;
    let child = f.submit(&plain()).await;
    f.set_status(
        &parent,
        &[InvocationStatus::Pending, InvocationStatus::Running],
    )
    .await;
    f.control.set_waiting_for(&parent, &child).await.unwrap();
    control
        .backdate_status_for_testing(&parent, chrono::Duration::hours(1))
        .await;

    let recovered = f
        .orchestrator
        .recover_stale_invocations(&f.config, &f.catalog, &RunnerId::new())
        .await
        .unwrap();
    assert_eq!(recovered, 1);
    assert_eq!(f.status(&parent).await, InvocationStatus::Rerouted);
    assert!(f.control.get_waiters(&child).await.unwrap().is_empty());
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
        Arc::clone(&f.state) as Arc<dyn StateBackend>,
        payloads(),
    )
}

#[tokio::test]
async fn a_wait_is_announced_and_stops_with_its_attempt() {
    let [f, _] = both_brokers();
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
    assert_eq!(
        signal.waits().targets(),
        [WaitTarget::Invocation(child.clone())]
    );

    signal.abandon();
    let error = body.await.unwrap().unwrap_err();
    assert!(error.to_string().contains("abandoned"), "{error}");
    assert!(!signal.waits().is_waiting());
    assert_eq!(f.control.get_waiters(&child).await.unwrap(), [parent]);
}

#[tokio::test]
async fn waiting_for_oneself_fails_and_for_a_finished_run_is_no_wait() {
    let [f, _] = both_brokers();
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
