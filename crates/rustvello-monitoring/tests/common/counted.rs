//! The stores of an app, counting what is read from them.
//!
//! `bounds.rs` uses it to say what a page may cost. [`WithStory`] hands its calls on
//! with the same lists of methods.
//!
//! A method of the traits with a default that is not in a list here still works: its
//! default asks the other methods, and those are counted. So nothing is read unseen.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::broker::Broker;
use rustvello_core::error::{RustvelloResult, TaskError};
use rustvello_core::join::{JoinProgress, StateBackendJoin};
use rustvello_core::orchestrator::{
    ActiveRunnerInfo, AtomicServiceExecution, InvocationControlBackend, OrchestratorBlocking,
    OrchestratorConcurrency, OrchestratorQuery, OrchestratorRecovery, OrchestratorStatus,
    ParkedInvocation,
};
use rustvello_core::page::{
    ActiveRunnerFilter, Count, EventCursor, EventFilter, HistoryCursor, Order, Page, PageSize,
    RunCursor, RunFilter, RunRow, RunnerFilter, RunsOf, SinceCursor, StaleRun, TimeRange,
    TriggerRunCursor, TriggerRunFilter, TurnCursor, WorkflowRun, WorkflowRunCursor,
};
use rustvello_core::publication::PublicationDomain;
use rustvello_core::purge::PurgedState;
use rustvello_core::rate::{
    RateCall, RateKey, RateLimitPage, RateLimitQuery, RateLimitStore, RateLimitView, RateWait,
};
use rustvello_core::state_backend::{
    StateBackend, StateBackendCore, StateBackendQuery, StateBackendRunner, StoredRunnerContext,
};
use rustvello_core::store_story::{CareReport, KeeperPage, StoreStory, StoryQuery};
use rustvello_core::trigger::{ReportNote, TriggerStore};
use rustvello_monitoring::AppInstance;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::join::{JoinId, JoinRecord, JoinState};
use rustvello_proto::payload::Payload;
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};
use rustvello_proto::trigger::{
    ConditionId, EventRecord, TriggerCondition, TriggerDefinitionDTO, TriggerDefinitionId,
    TriggerRunId, TriggerRunRecord, ValidCondition,
};

use super::store::WithStory;

/// Every call to the stores of one app: the method, and the rows of its answer.
#[derive(Default)]
pub struct Counter(Mutex<Vec<(&'static str, usize)>>);

impl Counter {
    fn note(&self, method: &'static str, rows: usize) {
        self.0.lock().unwrap().push((method, rows));
    }

    /// What was read since it was asked last.
    pub fn take(&self) -> Reads {
        Reads(std::mem::take(&mut *self.0.lock().unwrap()))
    }
}

pub struct Reads(Vec<(&'static str, usize)>);

impl Reads {
    pub fn calls(&self) -> usize {
        self.0.len()
    }

    pub fn rows(&self) -> usize {
        self.0.iter().map(|(_, rows)| rows).sum()
    }
}

/// `count_runs 1x 1, get_histories 2x 400`: calls and rows of each method.
impl fmt::Display for Reads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut methods: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
        for (method, rows) in &self.0 {
            let sum = methods.entry(*method).or_default();
            *sum = (sum.0 + 1, sum.1 + rows);
        }
        let methods: Vec<String> = methods
            .into_iter()
            .map(|(method, (calls, rows))| format!("{method} {calls}x {rows}"))
            .collect();
        f.write_str(&methods.join(", "))
    }
}

/// How many rows an answer has. A number is one row, however much was counted for it.
pub trait Rows {
    fn rows(&self) -> usize;
}

macro_rules! one_row {
    ($($kind:ty),* $(,)?) => {
        $(impl Rows for $kind {
            fn rows(&self) -> usize {
                1
            }
        })*
    };
}

one_row!(
    (),
    bool,
    u32,
    u64,
    usize,
    &'static str,
    String,
    Count,
    Duration,
    DateTime<Utc>,
    ActiveRunnerInfo,
    AtomicServiceExecution,
    CallDTO,
    CareReport,
    ConditionId,
    EventRecord,
    InvocationDTO,
    InvocationHistory,
    InvocationId,
    InvocationStatus,
    InvocationStatusRecord,
    JoinId,
    JoinProgress,
    JoinRecord,
    KeeperPage,
    ParkedInvocation,
    Payload,
    PurgedState,
    RateCall,
    RateKey,
    RateLimitView,
    RateWait,
    ReportNote,
    RunRow,
    RunnerId,
    StaleRun,
    StoreStory,
    StoredRunnerContext,
    TaskError,
    TaskId,
    TriggerCondition,
    TriggerDefinitionDTO,
    TriggerRunRecord,
    ValidCondition,
    WorkflowIdentity,
    WorkflowRun,
);

impl<T: Rows> Rows for Vec<T> {
    fn rows(&self) -> usize {
        self.iter().map(Rows::rows).sum()
    }
}

impl<T: Rows> Rows for Option<T> {
    fn rows(&self) -> usize {
        self.as_ref().map_or(0, Rows::rows)
    }
}

impl<T: Rows, E> Rows for Result<T, E> {
    fn rows(&self) -> usize {
        self.as_ref().map_or(0, Rows::rows)
    }
}

impl<T: Rows, C> Rows for Page<T, C> {
    fn rows(&self) -> usize {
        self.items.rows()
    }
}

/// An id with its things is as many rows as the things.
impl<A: Rows, B: Rows> Rows for (A, B) {
    fn rows(&self) -> usize {
        self.0.rows().max(self.1.rows())
    }
}

impl Rows for RateLimitPage {
    fn rows(&self) -> usize {
        self.rate_limits.rows()
    }
}

/// Implements a trait by handing each call of the list on to `inner`. `note` hears of
/// the answer. What follows the list is taken as it is.
macro_rules! forward {
    ($trait:ident for $store:ident {
        $($name:ident($($arg:ident: $kind:ty),*) -> $out:ty;)*
    } $($own:tt)*) => {
        #[async_trait]
        impl $trait for $store {
            $(async fn $name(&self, $($arg: $kind),*) -> RustvelloResult<$out> {
                let answer = self.inner.$name($($arg),*).await;
                self.note(stringify!($name), &answer);
                answer
            })*
            $($own)*
        }
    };
}

pub struct CountedBroker {
    inner: Arc<dyn Broker>,
    counter: Arc<Counter>,
}

pub struct CountedOrchestrator {
    inner: Arc<dyn InvocationControlBackend>,
    counter: Arc<Counter>,
}

pub struct CountedState {
    inner: Arc<dyn StateBackend>,
    counter: Arc<Counter>,
}

pub struct CountedTriggers {
    inner: Arc<dyn TriggerStore>,
    counter: Arc<Counter>,
}

pub struct CountedRateLimits {
    inner: Arc<dyn RateLimitStore>,
    counter: Arc<Counter>,
}

macro_rules! counts {
    ($($store:ident),*) => {
        $(impl $store {
            fn note(&self, method: &'static str, answer: &impl Rows) {
                self.counter.note(method, answer.rows());
            }
        })*
    };
}

counts!(
    CountedBroker,
    CountedOrchestrator,
    CountedState,
    CountedTriggers,
    CountedRateLimits
);

/// The same app, and the counter of what is read from it. Its payload store is not
/// counted: a page reads one payload at most.
pub fn counted(app: &AppInstance) -> (AppInstance, Arc<Counter>) {
    let counter = Arc::new(Counter::default());
    let mut app = app.clone();
    app.broker = Arc::new(CountedBroker {
        inner: app.broker,
        counter: Arc::clone(&counter),
    });
    app.orchestrator = Arc::new(CountedOrchestrator {
        inner: app.orchestrator,
        counter: Arc::clone(&counter),
    });
    app.state_backend = Arc::new(CountedState {
        inner: app.state_backend,
        counter: Arc::clone(&counter),
    });
    app.trigger_store = app.trigger_store.map(|inner| {
        let counter = Arc::clone(&counter);
        Arc::new(CountedTriggers { inner, counter }) as Arc<dyn TriggerStore>
    });
    (app, counter)
}

forward!(Broker for CountedBroker {
    route_invocation_with_options(
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64
    ) -> ();
    retrieve_invocation_from_queue(
        queue_name: &str,
        task_id: Option<&TaskId>
    ) -> Option<InvocationId>;
    retrieve_invocation_for_language_from_queue(
        language: TaskLanguage,
        queue_name: &str
    ) -> Option<InvocationId>;
    count_invocations_in_queues(queue_names: &[String], task_id: Option<&TaskId>) -> usize;
    oldest_waiting(queue_name: &str) -> Option<Duration>;
    route_invocation(invocation_id: &InvocationId) -> ();
    route_invocation_for_task(invocation_id: &InvocationId, task_id: &TaskId) -> ();
    retrieve_invocation(task_id: Option<&TaskId>) -> Option<InvocationId>;
    retrieve_invocation_for_language(language: TaskLanguage) -> Option<InvocationId>;
    ping() -> ();
    count_invocations(task_id: Option<&TaskId>) -> usize;
    purge(task_id: Option<&TaskId>) -> ();
}

    fn backend_name(&self) -> &'static str {
        self.inner.backend_name()
    }
);

forward!(OrchestratorStatus for CountedOrchestrator {
    register_invocation(call: &CallDTO) -> InvocationId;
    register_invocation_with_id(
        invocation_id: &InvocationId,
        call: &CallDTO,
        runner_id: Option<&RunnerId>
    ) -> InvocationStatusRecord;
    increment_invocation_retries(invocation_id: &InvocationId) -> u32;
    get_invocation_retries(invocation_id: &InvocationId) -> u32;
    remove_invocation(invocation_id: &InvocationId) -> ();
    get_invocation_status(invocation_id: &InvocationId) -> InvocationStatusRecord;
    set_invocation_status(
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: Option<&RunnerId>
    ) -> InvocationStatusRecord;
    ping() -> ();
    purge() -> ();
    schedule_auto_purge(invocation_id: &InvocationId) -> ();
    due_for_purge(older_than: DateTime<Utc>, limit: usize) -> Vec<InvocationId>;
}

    fn rate_limits(&self) -> Option<Arc<dyn RateLimitStore>> {
        let inner = self.inner.rate_limits()?;
        let counter = Arc::clone(&self.counter);
        Some(Arc::new(CountedRateLimits { inner, counter }))
    }

    fn backend_name(&self) -> &'static str {
        self.inner.backend_name()
    }

    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        let answer = self.inner.usage_stats().await;
        self.note("usage_stats", &answer);
        answer
    }
);

forward!(OrchestratorConcurrency for CountedOrchestrator {
    check_running_concurrency(
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>
    ) -> bool;
    index_for_concurrency_control(
        invocation_id: &InvocationId,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>
    ) -> ();
    remove_from_concurrency_index(invocation_id: &InvocationId) -> ();
    park_invocation(parked: &ParkedInvocation) -> ();
    wake_next_parked(task_id: &TaskId, cc_key: &str) -> Option<ParkedInvocation>;
    has_parked(task_id: &TaskId) -> bool;
    parked_keys(
        task_id: Option<&TaskId>,
        after: Option<&(TaskId, String)>,
        size: PageSize
    ) -> Page<(TaskId, String), (TaskId, String)>;
    oldest_parked(task_id: &TaskId, cc_key: &str) -> Option<ParkedInvocation>;
    list_parked(
        task_id: &TaskId,
        cc_key: &str,
        after: Option<&SinceCursor>,
        size: PageSize
    ) -> Page<ParkedInvocation, SinceCursor>;
    parked_among(ids: &[InvocationId]) -> Vec<InvocationId>;
    raise_parked_limit(task_id: &TaskId, cc_key: &str, limit: u32, most: usize) -> usize;
    remove_parked_invocation(invocation_id: &InvocationId) -> bool;
});

forward!(OrchestratorBlocking for CountedOrchestrator {
    set_waiting_for(waiter: &InvocationId, waited_on: &InvocationId) -> ();
    has_waiters(waited_on: &InvocationId) -> bool;
    list_waiters(
        waited_on: &InvocationId,
        after: Option<&InvocationId>,
        size: PageSize
    ) -> Page<InvocationId, InvocationId>;
    clear_waiters(completed: &InvocationId) -> ();
});

forward!(OrchestratorQuery for CountedOrchestrator {
    list_runs(
        filter: &RunFilter,
        after: Option<&RunCursor>,
        size: PageSize
    ) -> Page<RunRow, RunCursor>;
    count_runs(filter: &RunFilter, most: u64) -> Count;
    count_by_status(task: Option<&TaskId>, most: u64) -> Vec<(InvocationStatus, Count)>;
    count_running() -> Option<usize>;
    filter_by_status(
        invocation_ids: &[InvocationId],
        statuses: &[InvocationStatus]
    ) -> Vec<InvocationId>;
    get_blocking_invocations(max_num: usize) -> Vec<InvocationId>;
    get_waited_for(limit: usize) -> Vec<InvocationId>;
    get_invocation_statuses(
        invocation_ids: &[InvocationId]
    ) -> Vec<(InvocationId, InvocationStatus)>;
    find_existing(
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
        statuses: &[InvocationStatus]
    ) -> Option<InvocationId>;
});

forward!(OrchestratorRecovery for CountedOrchestrator {
    register_heartbeat(runner_id: &RunnerId, can_run_atomic_service: bool) -> ();
    stale_runs(
        status: InvocationStatus,
        older: Duration,
        after: Option<&SinceCursor>,
        size: PageSize
    ) -> Page<StaleRun, SinceCursor>;
    list_active_runners(
        filter: &ActiveRunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize
    ) -> Page<ActiveRunnerInfo, RunnerId>;
    signs_of_life(runner_ids: &[RunnerId]) -> Vec<ActiveRunnerInfo>;
    count_active_runners(timeout_seconds: u64) -> Option<usize>;
    record_atomic_service_execution(
        runner_id: &RunnerId,
        start: DateTime<Utc>,
        end: DateTime<Utc>
    ) -> ();
    service_turns(
        runner_id: Option<&RunnerId>,
        after: Option<&TurnCursor>,
        size: PageSize
    ) -> Page<AtomicServiceExecution, TurnCursor>;
    take_turn(service: &str, runner_id: &RunnerId, hold: std::time::Duration) -> bool;
});

forward!(TriggerStore for CountedTriggers {
    register_condition(condition: &TriggerCondition) -> ConditionId;
    get_condition(id: &ConditionId) -> Option<TriggerCondition>;
    get_conditions_for_task(task_id: &TaskId) -> Vec<(ConditionId, TriggerCondition)>;
    get_cron_conditions() -> Vec<(ConditionId, TriggerCondition)>;
    get_event_conditions(event_code: &str) -> Vec<(ConditionId, TriggerCondition)>;
    register_trigger(trigger: &TriggerDefinitionDTO) -> ();
    get_trigger(id: &TriggerDefinitionId) -> Option<TriggerDefinitionDTO>;
    get_triggers_for_condition(cond_id: &ConditionId) -> Vec<TriggerDefinitionDTO>;
    remove_triggers_for_task(task_id: &TaskId) -> u32;
    record_valid_condition(vc: &ValidCondition) -> ();
    satisfied_conditions(
        after: Option<&ConditionId>,
        size: PageSize
    ) -> Page<ConditionId, ConditionId>;
    valid_conditions(
        condition: &ConditionId,
        after: Option<&str>,
        size: PageSize
    ) -> Page<ValidCondition, String>;
    clear_valid_conditions(ids: &[String]) -> ();
    open_reports(noted_before: DateTime<Utc>, skip: usize, limit: usize) -> Vec<ReportNote>;
    get_last_cron_execution(cond_id: &ConditionId) -> Option<DateTime<Utc>>;
    store_cron_execution(
        cond_id: &ConditionId,
        time: DateTime<Utc>,
        expected_last: Option<DateTime<Utc>>
    ) -> bool;
    claim_trigger_run(run_id: &TriggerRunId) -> bool;
    forget_events(before: DateTime<Utc>, limit: usize) -> usize;
    store_event(event: &EventRecord) -> ();
    get_event(event_id: &str) -> Option<EventRecord>;
    list_events(
        filter: &EventFilter,
        after: Option<&EventCursor>,
        size: PageSize
    ) -> Page<EventRecord, EventCursor>;
    store_trigger_run(run: &TriggerRunRecord) -> ();
    get_trigger_run(run_id: &TriggerRunId) -> Option<TriggerRunRecord>;
    list_trigger_runs(
        filter: &TriggerRunFilter,
        after: Option<&TriggerRunCursor>,
        size: PageSize
    ) -> Page<TriggerRunRecord, TriggerRunCursor>;
    pending_trigger_runs(
        after: Option<&TriggerRunCursor>,
        size: PageSize
    ) -> Page<TriggerRunRecord, TriggerRunCursor>;
    purge() -> ();
    ping() -> ();
});

forward!(RateLimitStore for CountedRateLimits {
    lines(after: Option<&RateKey>, limit: usize) -> Vec<RateKey>;
    repair_line(key: &RateKey, policy: Option<RatePolicy>) -> Vec<RateCall>;
    forget_idle(idle: Duration, limit: usize) -> usize;
    list_rate_limits(query: &RateLimitQuery) -> RateLimitPage;
    get_rate_limit(key: &RateKey) -> Option<RateLimitView>;
    rate_waits(ids: &[InvocationId]) -> Vec<RateWait>;
    waiting_by_task(limit: usize) -> Vec<(TaskId, u64)>;
});

/// The four traits of a state backend. What follows the name is how it tells its story.
macro_rules! state_backend {
    ($store:ident $($story:tt)*) => {
        forward!(StateBackendCore for $store {
            upsert_invocation(invocation: &InvocationDTO, call: &CallDTO) -> ();
            get_invocation(invocation_id: &InvocationId) -> InvocationDTO;
            get_call(call_id: &CallId) -> CallDTO;
            get_invocations(ids: &[InvocationId]) -> Vec<InvocationDTO>;
            get_calls(ids: &[CallId]) -> Vec<CallDTO>;
            store_result(invocation_id: &InvocationId, result: &Payload) -> ();
            store_result_for_runner(
                invocation_id: &InvocationId,
                result: &Payload,
                runner_id: &RunnerId
            ) -> ();
            get_result(invocation_id: &InvocationId) -> Option<Payload>;
            store_error(invocation_id: &InvocationId, error: &TaskError) -> ();
            store_error_for_runner(
                invocation_id: &InvocationId,
                error: &TaskError,
                runner_id: &RunnerId
            ) -> ();
            get_error(invocation_id: &InvocationId) -> Option<TaskError>;
            get_errors(ids: &[InvocationId]) -> Vec<(InvocationId, TaskError)>;
            add_history(history: &InvocationHistory) -> ();
            list_history(
                invocation_id: &InvocationId,
                after: Option<&HistoryCursor>,
                size: PageSize,
                order: Order
            ) -> Page<InvocationHistory, HistoryCursor>;
            get_histories(
                ids: &[InvocationId],
                most: PageSize
            ) -> Vec<(InvocationId, Vec<InvocationHistory>)>;
            set_retry_carry(invocation_id: &InvocationId, carry: Option<&Payload>) -> ();
            get_retry_carry(invocation_id: &InvocationId) -> Option<Payload>;
            purge() -> ();
            purge_invocation(invocation_id: &InvocationId) -> PurgedState;
            ping() -> ();
        }

            fn publication_domain(&self) -> Option<PublicationDomain> {
                self.inner.publication_domain()
            }

            fn backend_name(&self) -> &'static str {
                self.inner.backend_name()
            }

            async fn usage_stats(&self) -> Vec<(&'static str, String)> {
                let answer = self.inner.usage_stats().await;
                self.note("usage_stats", &answer);
                answer
            }
        );

        forward!(StateBackendQuery for $store {
            list_related(
                of: &RunsOf,
                after: Option<&RunCursor>,
                size: PageSize
            ) -> Page<InvocationDTO, RunCursor>;
            count_related(of: &RunsOf, most: u64) -> Count;
            store_workflow_run(workflow: &WorkflowIdentity) -> ();
            workflow_types(after: Option<&TaskId>, size: PageSize) -> Page<TaskId, TaskId>;
            list_workflow_runs(
                workflow_type: &TaskId,
                after: Option<&WorkflowRunCursor>,
                size: PageSize
            ) -> Page<WorkflowRun, WorkflowRunCursor>;
            count_runs_of_type(workflow_type: &TaskId, most: u64) -> Count;
            set_workflow_data(workflow_id: &InvocationId, key: &str, value: &Payload) -> ();
            get_workflow_data(workflow_id: &InvocationId, key: &str) -> Option<Payload>;
            list_workflow_data(
                workflow_id: &InvocationId,
                after: Option<&str>,
                size: PageSize
            ) -> Page<String, String>;
            set_workflow_data_if(
                workflow_id: &InvocationId,
                guard: (&str, &Payload),
                key: &str,
                value: &Payload
            ) -> bool;
            store_app_info(app_id: &str, info_json: &str) -> ();
            get_app_info(app_id: &str) -> Option<String>;
            get_all_app_infos() -> Vec<(String, String)>;
        });

        forward!(StateBackendRunner for $store {
            store_runner_context(context: &StoredRunnerContext) -> ();
            get_runner_context(runner_id: &str) -> Option<StoredRunnerContext>;
            remove_runner_context(runner_id: &str) -> ();
            get_runner_contexts(runner_ids: &[String]) -> Vec<StoredRunnerContext>;
            list_runner_contexts(
                filter: &RunnerFilter,
                after: Option<&RunnerId>,
                size: PageSize
            ) -> Page<StoredRunnerContext, RunnerId>;
            list_attempts(
                runner_id: &str,
                after: Option<&HistoryCursor>,
                size: PageSize
            ) -> Page<InvocationHistory, HistoryCursor>;
            count_attempts(runner_id: &str, most: u64) -> Count;
            runner_is_referenced(runner_id: &str) -> bool;
            history_page(
                range: TimeRange,
                after: Option<&HistoryCursor>,
                size: PageSize,
                order: Order
            ) -> Page<InvocationHistory, HistoryCursor>;
            care_for_store(by: &str) -> Option<CareReport>;
        } $($story)*);

        forward!(StateBackendJoin for $store {
            create_join(join: &JoinRecord) -> bool;
            get_join(join_id: &JoinId) -> Option<JoinRecord>;
            get_member_joins(member: &InvocationId) -> Vec<JoinId>;
            first_member_joins(member: &InvocationId, limit: usize) -> Vec<JoinId>;
            cancel_join_step(join_id: &JoinId, step: &InvocationId) -> bool;
            record_join_member_final(
                join_id: &JoinId,
                member: &InvocationId
            ) -> Option<JoinProgress>;
            claim_join(join_id: &JoinId, stale_after_seconds: u64) -> Option<JoinRecord>;
            finish_join(
                join_id: &JoinId,
                state: JoinState,
                failed_member: Option<&InvocationId>
            ) -> ();
            get_open_joins(limit: usize) -> Vec<JoinId>;
            ready_joins(limit: usize) -> Vec<JoinId>;
            remove_finished_joins_of(member: &InvocationId) -> usize;
        });
    };
}

state_backend!(CountedState
    async fn store_story(&self, query: &StoryQuery) -> RustvelloResult<Option<StoreStory>> {
        let answer = self.inner.store_story(query).await;
        self.note("store_story", &answer);
        answer
    }

    async fn store_keepers(&self) -> RustvelloResult<Option<Vec<KeeperPage>>> {
        let answer = self.inner.store_keepers().await;
        self.note("store_keepers", &answer);
        answer
    }
);

state_backend!(WithStory
    async fn store_story(&self, query: &StoryQuery) -> RustvelloResult<Option<StoreStory>> {
        Ok(Some(self.tell(query).await))
    }

    async fn store_keepers(&self) -> RustvelloResult<Option<Vec<KeeperPage>>> {
        Ok(self.keepers.clone())
    }
);
