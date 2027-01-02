//! The memory stores for tests that count the calls to them, or that let something happen
//! between two of them.
//!
//! [`stores`] gives a control, a state and a broker that belong together. With
//! [`OneStep`] the engine asks them as it asks a store with transactions: one call for
//! what happens together. The memory stores have no such publication of their own.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::broker::{Broker, Delivery, WorkWants};
use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::execution::begin_execution;
use rustvello_core::join::JoinProgress;
use rustvello_core::orchestrator::{
    ActiveRunnerInfo, AtomicServiceExecution, OrchestratorBlocking, OrchestratorConcurrency,
    OrchestratorQuery, OrchestratorRecovery, OrchestratorStatus, ParkedInvocation, PLACE_GRACE,
};
use rustvello_core::page::{
    ActiveRunnerFilter, Count, HistoryCursor, Order, Page, PageSize, RunCursor, RunFilter, RunRow,
    RunnerFilter, RunsOf, SinceCursor, StaleRun, TimeRange, TurnCursor, WorkflowRun,
    WorkflowRunCursor,
};
use rustvello_core::publication::{
    PublicationChange, PublicationDomain, RuntimePublication, SubmissionPublication,
};
use rustvello_core::purge::PurgedState;
use rustvello_core::state_backend::{
    StateBackendCore, StateBackendJoin, StateBackendQuery, StateBackendRunner, StoredRunnerContext,
};
use rustvello_mem::broker::MemBroker;
use rustvello_mem::orchestrator::MemOrchestrator;
use rustvello_mem::state_backend::MemStateBackend;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{
    ExecutionAttemptIdentity, InvocationDTO, InvocationHistory, TraceContextCarrier,
    WorkflowIdentity,
};
use rustvello_proto::join::{JoinId, JoinRecord, JoinState};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};
use tokio_util::sync::CancellationToken;

/// How often each method of the stores was called.
#[derive(Default)]
pub(crate) struct Calls {
    counted: Mutex<BTreeMap<&'static str, usize>>,
    /// The stores are [`FAR`] away.
    are_far: AtomicBool,
    /// Each call of this method fails so.
    breaks: Mutex<Option<(&'static str, Breaks)>>,
}

#[derive(Clone, Copy)]
pub(crate) enum Breaks {
    NoAnswer,
    Panic,
    /// The first call hangs for a minute, the others do not.
    FirstHangs,
}

/// How long a call to a store that is far away takes.
const FAR: Duration = Duration::from_secs(1);

/// How long one that hangs takes.
pub(crate) const HANGS: Duration = Duration::from_secs(60);

impl Calls {
    pub(crate) fn count(&self, method: &'static str) {
        *self.counted.lock().unwrap().entry(method).or_default() += 1;
    }

    /// Every call takes [`FAR`] from now on, or no time.
    pub(crate) fn set_far(&self, are_far: bool) {
        self.are_far.store(are_far, Ordering::SeqCst);
    }

    pub(crate) fn set_broken(&self, method: &'static str, so: Breaks) {
        *self.breaks.lock().unwrap() = Some((method, so));
    }

    /// Count the call, and wait as long as it is on its way.
    pub(crate) async fn goes(&self, method: &'static str) -> RustvelloResult<()> {
        self.count(method);
        if self.are_far.load(Ordering::SeqCst) {
            tokio::time::sleep(FAR).await;
        }
        let breaks = *self.breaks.lock().unwrap();
        if let Some((broken, Breaks::FirstHangs)) = breaks {
            if broken == method {
                *self.breaks.lock().unwrap() = None;
                tokio::time::sleep(HANGS).await;
            }
            return Ok(());
        }
        match breaks.filter(|(broken, _)| *broken == method) {
            None => Ok(()),
            Some((_, Breaks::FirstHangs)) => unreachable!(),
            Some((_, Breaks::NoAnswer)) => Err(RustvelloError::connection_err("no answer")),
            Some((_, Breaks::Panic)) => panic!("{method} of the test"),
        }
    }

    /// The calls since the last time this was asked.
    pub(crate) fn take(&self) -> BTreeMap<&'static str, usize> {
        std::mem::take(&mut *self.counted.lock().unwrap())
    }

    /// Fails if this work makes its calls one after the other. For a test whose time
    /// stands still.
    pub(crate) async fn are_made_at_once<T>(&self, work: impl Future<Output = T>) -> T {
        self.take();
        self.set_far(true);
        let began = tokio::time::Instant::now();
        let done = work.await;
        let took = began.elapsed();
        self.set_far(false);
        let calls = self.take();
        let one_by_one = FAR * u32::try_from(calls.values().sum::<usize>()).unwrap();
        assert!(took < one_by_one / 4, "{took:?} for {calls:?}");
        done
    }
}

/// Implement a port by handing the listed methods on to `self.mem`, counted in
/// `self.calls`.
macro_rules! forward {
    ($port:ident for $target:ident {
        $($name:ident($($arg:ident: [$($ty:tt)*]),*) -> [$($ret:tt)*];)*
    } { $($own:tt)* }) => {
        #[async_trait]
        impl $port for $target {
            $(async fn $name(&self, $($arg: $($ty)*),*) -> RustvelloResult<$($ret)*> {
                self.calls.goes(stringify!($name)).await?;
                self.mem.$name($($arg),*).await
            })*
            $($own)*
        }
    };
}
pub(crate) use forward;

/// The three stores of one app. What they hold is in the memory store `mem` of each.
pub(crate) struct Stores {
    pub(crate) calls: Arc<Calls>,
    pub(crate) control: Arc<TestControl>,
    pub(crate) state: Arc<TestState>,
    pub(crate) broker: Arc<TestBroker>,
}

/// With `one_step` they have a publication ([`OneStep`]).
pub(crate) fn stores(one_step: bool) -> Stores {
    let calls = Arc::new(Calls::default());
    let control = Arc::new(MemOrchestrator::new());
    let state = Arc::new(MemStateBackend::new());
    let broker = Arc::new(MemBroker::beside(&control, &state));
    let publication = one_step.then(|| {
        Arc::new(OneStep {
            calls: Arc::clone(&calls),
            control: Arc::clone(&control),
            state: Arc::clone(&state),
            broker: Arc::clone(&broker),
        }) as Arc<dyn RuntimePublication>
    });
    Stores {
        control: Arc::new(TestControl {
            mem: control,
            calls: Arc::clone(&calls),
            publication,
            ..TestControl::default()
        }),
        state: Arc::new(TestState {
            mem: state,
            calls: Arc::clone(&calls),
        }),
        broker: Arc::new(TestBroker {
            mem: broker,
            calls: Arc::clone(&calls),
            entry: one_step.then_some(1),
            is_away: AtomicBool::new(false),
            is_mute: AtomicBool::new(false),
            gives_many: AtomicBool::new(false),
        }),
        calls,
    }
}

/// The memory backend with a publication, and with places that a crash left behind.
#[derive(Default)]
pub(crate) struct TestControl {
    pub(crate) mem: Arc<MemOrchestrator>,
    pub(crate) calls: Arc<Calls>,
    pub(crate) publication: Option<Arc<dyn RuntimePublication>>,
    pub(crate) lost_places: Mutex<Vec<(InvocationId, TaskId)>>,
    /// Ends the next recovery just before the one that is watched does.
    pub(crate) rival: Mutex<Option<RunnerId>>,
    /// The question for the status of one of these fails.
    pub(crate) unreadable: Mutex<HashSet<InvocationId>>,
}

forward!(OrchestratorStatus for TestControl {
    register_invocation(call: [&CallDTO]) -> [InvocationId];
    register_invocation_with_id(invocation_id: [&InvocationId], call: [&CallDTO], runner_id: [Option<&RunnerId>]) -> [InvocationStatusRecord];
    increment_invocation_retries(invocation_id: [&InvocationId]) -> [u32];
    get_invocation_retries(invocation_id: [&InvocationId]) -> [u32];
    remove_invocation(invocation_id: [&InvocationId]) -> [()];
    claim_not_started(invocation_id: [&InvocationId], runner_id: [&RunnerId]) -> [InvocationStatusRecord];
    wait_for_end(ids: [&[InvocationId]], at_most: [Duration]) -> [()];
    purge() -> [()];
    schedule_auto_purge(invocation_id: [&InvocationId]) -> [()];
    due_for_purge(older_than: [DateTime<Utc>], limit: [usize]) -> [Vec<InvocationId>];
} {
    fn runtime_publication(&self) -> Option<Arc<dyn RuntimePublication>> {
        self.publication.clone()
    }

    async fn get_invocation_status(
        &self,
        id: &InvocationId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        self.calls.goes("get_invocation_status").await?;
        if self.unreadable.lock().unwrap().contains(id) {
            return Err(RustvelloError::state_backend("a broken line"));
        }
        self.mem.get_invocation_status(id).await
    }

    async fn set_invocation_status(
        &self,
        id: &InvocationId,
        status: InvocationStatus,
        runner: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        self.calls.goes("set_invocation_status").await?;
        if matches!(status, InvocationStatus::Rerouted | InvocationStatus::Failed) {
            let rival = self.rival.lock().unwrap().take();
            if let Some(rival) = rival {
                self.mem
                    .set_invocation_status(id, status, Some(&rival))
                    .await?;
            }
        }
        self.mem.set_invocation_status(id, status, runner).await
    }
});

forward!(OrchestratorConcurrency for TestControl {
    check_running_concurrency(task_id: [&TaskId], task_config: [&TaskConfig], cc_args: [Option<&SerializedArguments>]) -> [bool];
    index_for_concurrency_control(invocation_id: [&InvocationId], task_id: [&TaskId], cc_args: [Option<&SerializedArguments>]) -> [()];
    remove_from_concurrency_index(invocation_id: [&InvocationId]) -> [()];
    try_acquire_concurrency_slot(invocation_id: [&InvocationId], task_id: [&TaskId], task_config: [&TaskConfig], cc_args: [Option<&SerializedArguments>]) -> [bool];
    park_invocation(parked: [&ParkedInvocation]) -> [()];
    wake_next_parked(task_id: [&TaskId], cc_key: [&str]) -> [Option<ParkedInvocation>];
    has_parked(task_id: [&TaskId]) -> [bool];
    parked_keys(task_id: [Option<&TaskId>], after: [Option<&(TaskId, String)>], size: [PageSize]) -> [Page<(TaskId, String), (TaskId, String)>];
    oldest_parked(task_id: [&TaskId], cc_key: [&str]) -> [Option<ParkedInvocation>];
    list_parked(task_id: [&TaskId], cc_key: [&str], after: [Option<&SinceCursor>], size: [PageSize]) -> [Page<ParkedInvocation, SinceCursor>];
    remove_parked_invocation(invocation_id: [&InvocationId]) -> [bool];
    parked_among(ids: [&[InvocationId]]) -> [Vec<InvocationId>];
    raise_parked_limit(task_id: [&TaskId], cc_key: [&str], limit: [u32], most: [usize]) -> [usize];
} {
    async fn release_stale_places(
        &self,
        held_for: Duration,
        _limit: usize,
    ) -> RustvelloResult<Vec<TaskId>> {
        self.calls.count("release_stale_places");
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
    set_waiting_for_many(waiter: [&InvocationId], waited_on: [&[InvocationId]]) -> [()];
    clear_waiting(waiter: [&InvocationId]) -> [()];
    has_waiters(waited_on: [&InvocationId]) -> [bool];
    list_waiters(waited_on: [&InvocationId], after: [Option<&InvocationId>], size: [PageSize]) -> [Page<InvocationId, InvocationId>];
    clear_waiters(completed: [&InvocationId]) -> [()];
} {});

forward!(OrchestratorQuery for TestControl {
    list_runs(filter: [&RunFilter], after: [Option<&RunCursor>], size: [PageSize]) -> [Page<RunRow, RunCursor>];
    count_running() -> [Option<usize>];
    get_blocking_invocations(max_num: [usize]) -> [Vec<InvocationId>];
    get_waited_for(limit: [usize]) -> [Vec<InvocationId>];
    get_invocation_statuses(invocation_ids: [&[InvocationId]]) -> [Vec<(InvocationId, InvocationStatus)>];
    find_existing(task_id: [&TaskId], cc_args: [Option<&SerializedArguments>], statuses: [&[InvocationStatus]]) -> [Option<InvocationId>];
    count_runs(filter: [&RunFilter], most: [u64]) -> [Count];
    count_by_status(task: [Option<&TaskId>], most: [u64]) -> [Vec<(InvocationStatus, Count)>];
} {});

forward!(OrchestratorRecovery for TestControl {
    register_heartbeat(runner_id: [&RunnerId], can_run_atomic_service: [bool]) -> [()];
    register_heartbeats(runner_ids: [&[RunnerId]], can_run_atomic_service: [bool]) -> [()];
    leave(runner_ids: [&[RunnerId]]) -> [()];
    forget_runners(older: [Duration], most: [usize]) -> [usize];
    take_turn(service: [&str], runner_id: [&RunnerId], hold: [Duration]) -> [bool];
    stale_runs(status: [InvocationStatus], older: [Duration], after: [Option<&SinceCursor>], size: [PageSize]) -> [Page<StaleRun, SinceCursor>];
    list_active_runners(filter: [&ActiveRunnerFilter], after: [Option<&RunnerId>], size: [PageSize]) -> [Page<ActiveRunnerInfo, RunnerId>];
    count_active_runners(timeout_seconds: [u64]) -> [Option<usize>];
    record_atomic_service_execution(runner_id: [&RunnerId], start: [DateTime<Utc>], end: [DateTime<Utc>]) -> [()];
    signs_of_life(runner_ids: [&[RunnerId]]) -> [Vec<ActiveRunnerInfo>];
    service_turns(runner_id: [Option<&RunnerId>], after: [Option<&TurnCursor>], size: [PageSize]) -> [Page<AtomicServiceExecution, TurnCursor>];
} {});

/// A state backend that counts its calls.
pub(crate) struct TestState {
    pub(crate) mem: Arc<MemStateBackend>,
    calls: Arc<Calls>,
}

forward!(StateBackendCore for TestState {
    upsert_invocation(invocation: [&InvocationDTO], call: [&CallDTO]) -> [()];
    get_invocation(invocation_id: [&InvocationId]) -> [InvocationDTO];
    purge_invocation(invocation_id: [&InvocationId]) -> [PurgedState];
    get_call(call_id: [&CallId]) -> [CallDTO];
    get_invocations(ids: [&[InvocationId]]) -> [Vec<InvocationDTO>];
    store_result(invocation_id: [&InvocationId], result: [&Payload]) -> [()];
    store_result_for_runner(invocation_id: [&InvocationId], result: [&Payload], runner_id: [&RunnerId]) -> [()];
    get_result(invocation_id: [&InvocationId]) -> [Option<Payload>];
    store_error(invocation_id: [&InvocationId], error: [&TaskError]) -> [()];
    store_error_for_runner(invocation_id: [&InvocationId], error: [&TaskError], runner_id: [&RunnerId]) -> [()];
    get_error(invocation_id: [&InvocationId]) -> [Option<TaskError>];
    get_errors(ids: [&[InvocationId]]) -> [Vec<(InvocationId, TaskError)>];
    add_history(history: [&InvocationHistory]) -> [()];
    list_history(invocation_id: [&InvocationId], after: [Option<&HistoryCursor>], size: [PageSize], order: [Order]) -> [Page<InvocationHistory, HistoryCursor>];
    get_histories(ids: [&[InvocationId]], most: [PageSize]) -> [Vec<(InvocationId, Vec<InvocationHistory>)>];
    set_retry_carry(invocation_id: [&InvocationId], carry: [Option<&Payload>]) -> [()];
    get_retry_carry(invocation_id: [&InvocationId]) -> [Option<Payload>];
    purge() -> [()];
} {
    fn publication_domain(&self) -> Option<PublicationDomain> {
        Some(one_domain())
    }
});

forward!(StateBackendQuery for TestState {
    store_workflow_run(workflow: [&WorkflowIdentity]) -> [()];
    set_workflow_data(workflow_id: [&InvocationId], key: [&str], value: [&Payload]) -> [()];
    get_workflow_data(workflow_id: [&InvocationId], key: [&str]) -> [Option<Payload>];
    list_workflow_data(workflow_id: [&InvocationId], after: [Option<&str>], size: [PageSize]) -> [Page<String, String>];
    set_workflow_data_if(workflow_id: [&InvocationId], guard: [(&str, &Payload)], key: [&str], value: [&Payload]) -> [bool];
    store_app_info(app_id: [&str], info_json: [&str]) -> [()];
    get_app_info(app_id: [&str]) -> [Option<String>];
    get_all_app_infos() -> [Vec<(String, String)>];
    list_related(of: [&RunsOf], after: [Option<&RunCursor>], size: [PageSize]) -> [Page<InvocationDTO, RunCursor>];
    count_related(of: [&RunsOf], most: [u64]) -> [Count];
    workflow_types(after: [Option<&TaskId>], size: [PageSize]) -> [Page<TaskId, TaskId>];
    list_workflow_runs(workflow_type: [&TaskId], after: [Option<&WorkflowRunCursor>], size: [PageSize]) -> [Page<WorkflowRun, WorkflowRunCursor>];
    count_runs_of_type(workflow_type: [&TaskId], most: [u64]) -> [Count];
} {});

forward!(StateBackendRunner for TestState {
    store_runner_context(context: [&StoredRunnerContext]) -> [()];
    get_runner_context(runner_id: [&str]) -> [Option<StoredRunnerContext>];
    remove_runner_context(runner_id: [&str]) -> [()];
    get_runner_contexts(runner_ids: [&[String]]) -> [Vec<StoredRunnerContext>];
    list_runner_contexts(filter: [&RunnerFilter], after: [Option<&RunnerId>], size: [PageSize]) -> [Page<StoredRunnerContext, RunnerId>];
    runner_is_referenced(runner_id: [&str]) -> [bool];
    list_attempts(runner_id: [&str], after: [Option<&HistoryCursor>], size: [PageSize]) -> [Page<InvocationHistory, HistoryCursor>];
    count_attempts(runner_id: [&str], most: [u64]) -> [Count];
    history_page(range: [TimeRange], after: [Option<&HistoryCursor>], size: [PageSize], order: [Order]) -> [Page<InvocationHistory, HistoryCursor>];
} {});

forward!(StateBackendJoin for TestState {
    create_join(join: [&JoinRecord]) -> [bool];
    get_join(join_id: [&JoinId]) -> [Option<JoinRecord>];
    get_member_joins(member: [&InvocationId]) -> [Vec<JoinId>];
    first_member_joins(member: [&InvocationId], limit: [usize]) -> [Vec<JoinId>];
    cancel_join_step(join_id: [&JoinId], step: [&InvocationId]) -> [bool];
    record_join_member_final(join_id: [&JoinId], member: [&InvocationId]) -> [Option<JoinProgress>];
    claim_join(join_id: [&JoinId], stale_after_seconds: [u64]) -> [Option<JoinRecord>];
    finish_join(join_id: [&JoinId], state: [JoinState], failed_member: [Option<&InvocationId>]) -> [()];
    get_open_joins(limit: [usize]) -> [Vec<JoinId>];
    ready_joins(limit: [usize]) -> [Vec<JoinId>];
    remove_finished_joins_of(member: [&InvocationId]) -> [usize];
} {});

/// A broker that picks the next run and hands it out.
pub(crate) struct TestBroker {
    pub(crate) mem: Arc<MemBroker>,
    calls: Arc<Calls>,
    /// The queue entry it names; the memory store has none.
    entry: Option<i64>,
    /// Every question for the next run fails.
    pub(crate) is_away: AtomicBool,
    /// It cannot tell of new work.
    pub(crate) is_mute: AtomicBool,
    /// One question may be for many runs.
    pub(crate) gives_many: AtomicBool,
}

forward!(Broker for TestBroker {
    route_invocation_with_options(invocation_id: [&InvocationId], task_id: [Option<&TaskId>], queue_name: [&str], priority: [f64]) -> [()];
    route_invocation_after(invocation_id: [&InvocationId], task_id: [Option<&TaskId>], queue_name: [&str], priority: [f64], delay: [Duration]) -> [()];
    retrieve_invocation_from_queue(queue_name: [&str], task_id: [Option<&TaskId>]) -> [Option<InvocationId>];
    retrieve_invocation_for_language_from_queue(language: [TaskLanguage], queue_name: [&str]) -> [Option<InvocationId>];
    deliver_for_language_from_queue(language: [TaskLanguage], queue_name: [&str]) -> [Option<Delivery>];
    settle(invocation_id: [&InvocationId], entry: [i64]) -> [()];
    deliver_waited(ids: [&[InvocationId]], language: [TaskLanguage], queues: [&[String]]) -> [Option<Delivery>];
    count_invocations_in_queues(queue_names: [&[String]], task_id: [Option<&TaskId>]) -> [usize];
    oldest_waiting(queue_name: [&str]) -> [Option<Duration>];
    route_invocation(invocation_id: [&InvocationId]) -> [()];
    route_invocation_for_task(invocation_id: [&InvocationId], task_id: [&TaskId]) -> [()];
    retrieve_invocation(task_id: [Option<&TaskId>]) -> [Option<InvocationId>];
    retrieve_invocation_for_language(language: [TaskLanguage]) -> [Option<InvocationId>];
    count_invocations(task_id: [Option<&TaskId>]) -> [usize];
    forget_invocation(invocation_id: [&InvocationId]) -> [()];
    purge(task_id: [Option<&TaskId>]) -> [()];
} {
    fn publication_domain(&self) -> Option<PublicationDomain> {
        Some(one_domain())
    }

    fn supports_delayed_delivery(&self) -> bool {
        self.mem.supports_delayed_delivery()
    }

    fn delivers_waited(&self) -> bool {
        self.mem.delivers_waited()
    }

    fn picks_next(&self) -> bool {
        self.mem.picks_next()
    }

    async fn next_delivery(
        &self,
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        self.calls.count("next_delivery");
        if self.is_away.load(Ordering::SeqCst) {
            return Err(RustvelloError::connection_err("the queue is away"));
        }
        let mut next = self.mem.next_delivery(language, queues).await?;
        if let Some(delivery) = &mut next {
            delivery.entry = self.entry;
        }
        Ok(next)
    }

    fn delivers_many(&self) -> bool {
        self.gives_many.load(Ordering::SeqCst)
    }

    async fn next_deliveries(
        &self,
        language: TaskLanguage,
        queues: &[String],
        most: usize,
    ) -> RustvelloResult<Vec<Delivery>> {
        self.calls.goes("next_deliveries").await?;
        let mut found = Vec::new();
        while found.len() < most {
            let Some(mut delivery) = self.mem.next_delivery(language, queues).await? else {
                break;
            };
            delivery.entry = self.entry;
            found.push(delivery);
        }
        Ok(found)
    }

    fn tells_of_work(&self) -> bool {
        !self.is_mute.load(Ordering::SeqCst)
    }

    async fn wait_for_work(&self, wants: &WorkWants<'_>, cancel: &CancellationToken) -> bool {
        self.calls.count("wait_for_work");
        if self.is_mute.load(Ordering::SeqCst) {
            cancel.cancelled().await;
            return false;
        }
        self.mem.wait_for_work(wants, cancel).await
    }
});

/// A publication over the memory stores. What it does together is one call for the
/// engine, but not one step: no test may look at it half-way.
struct OneStep {
    calls: Arc<Calls>,
    control: Arc<MemOrchestrator>,
    state: Arc<MemStateBackend>,
    broker: Arc<MemBroker>,
}

fn one_domain() -> PublicationDomain {
    Arc::from("memory")
}

impl OneStep {
    async fn set(
        &self,
        id: &InvocationId,
        status: InvocationStatus,
        runner: &RunnerId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let record = self
            .control
            .set_invocation_status(id, status, Some(runner))
            .await?;
        let entry = InvocationHistory::new(id.clone(), record.clone(), None);
        self.state
            .add_history(&entry.with_runner(runner.clone()))
            .await?;
        Ok(record)
    }
}

#[async_trait]
impl RuntimePublication for OneStep {
    fn domain(&self) -> PublicationDomain {
        one_domain()
    }

    fn supports_delayed_retry(&self) -> bool {
        true
    }

    fn wakes_parked_in_transaction(&self) -> bool {
        true
    }

    /// Gives nobody a place: the memory store has no such step.
    async fn wake_parked(&self, _: &TaskId, _: &RunnerId) -> RustvelloResult<Vec<InvocationId>> {
        self.calls.count("wake_parked");
        Ok(Vec::new())
    }

    async fn begin_execution(
        &self,
        _: &InvocationId,
        _: &RunnerId,
        _: u32,
        _: &TraceContextCarrier,
    ) -> RustvelloResult<ExecutionAttemptIdentity> {
        unreachable!("a run of these tests is begun with its claim")
    }

    async fn claim_and_begin(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        _entry: i64,
        retries: u32,
        incoming: &TraceContextCarrier,
    ) -> RustvelloResult<Option<(InvocationStatusRecord, ExecutionAttemptIdentity)>> {
        self.calls.count("claim_and_begin");
        self.set(id, InvocationStatus::Pending, runner).await?;
        let record = self.set(id, InvocationStatus::Running, runner).await?;
        let attempt = begin_execution(&*self.state, id, retries, incoming).await?;
        Ok(Some((record, attempt)))
    }

    async fn submit(&self, new: SubmissionPublication) -> RustvelloResult<bool> {
        self.calls.goes("submit").await?;
        let (run, call, route) = (&new.invocation, &new.call, &new.route);
        let id = &run.invocation_id;
        let record = self
            .control
            .register_invocation_with_id(id, call, Some(&new.runner_id))
            .await?;
        self.state.upsert_invocation(run, call).await?;
        let entry = InvocationHistory::new(id.clone(), record, new.message());
        self.state
            .add_history(&entry.with_runner(new.runner_id.clone()))
            .await?;
        self.broker
            .route_invocation_with_options(id, Some(&call.task_id), &route.queue, route.priority)
            .await?;
        Ok(true)
    }

    async fn change(
        &self,
        id: &InvocationId,
        runner: &RunnerId,
        change: PublicationChange,
        _auto_purge: bool,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        self.calls.goes("change").await?;
        if let Some((recovery, _)) = change.recovery() {
            let now = self.control.get_invocation_status(id).await?.status;
            if !matches!(now, InvocationStatus::Pending | InvocationStatus::Running) {
                return Ok(None);
            }
            self.set(id, recovery, runner).await?;
        }
        let last = match change {
            PublicationChange::Recover { route, .. } | PublicationChange::Reroute(route) => {
                let task_id = self.state.get_invocation(id).await?.task_id;
                self.control.remove_parked_invocation(id).await?;
                self.broker
                    .route_invocation_with_options(id, Some(&task_id), &route.queue, route.priority)
                    .await?;
                InvocationStatus::Rerouted
            }
            PublicationChange::GiveUp { error, .. } => {
                self.state.store_error(id, &error).await?;
                InvocationStatus::Failed
            }
            PublicationChange::Success(result) => {
                self.state.store_result(id, &result).await?;
                InvocationStatus::Success
            }
            PublicationChange::Status(status) => status,
            _ => unreachable!("no test of these stores needs it"),
        };
        self.set(id, last, runner).await.map(Some)
    }
}
