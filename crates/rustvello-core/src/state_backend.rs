use async_trait::async_trait;

use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{
    CallId, ExecutorKind, InvocationId, RunnerId, TaskId, TaskLanguage,
};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::payload::Payload;

use crate::context::RunnerContext;

use crate::error::{InfraErrorKind, RustvelloError, RustvelloResult, TaskError};
use crate::page::{
    Count, HistoryCursor, Order, Page, PageSize, RunCursor, RunnerFilter, RunsOf, TimeRange,
    WorkflowRun, WorkflowRunCursor,
};

/// Runner execution context — metadata about the environment running an invocation.
///
/// Mirrors pynenc's `RunnerContext`: captures runner type, PID, hostname,
/// thread ID, and optional parent context for hierarchical runner relationships
/// (e.g., PersistentTokioRunner -> PersistentTokioWorker).
///
/// Named `StoredRunnerContext` to distinguish from `context::RunnerContext` (the
/// runtime task-local context used during invocation execution).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StoredRunnerContext {
    /// Class/type name of the runner (e.g. "TaskRunner", "PPRWorker").
    pub runner_cls: String,
    /// Runtime language this runner executes.
    #[serde(default = "default_runner_language")]
    pub runner_language: TaskLanguage,
    /// Local executor family used by this runner or worker.
    #[serde(default)]
    pub executor_kind: ExecutorKind,
    /// Unique identifier for this runner instance.
    pub runner_id: String,
    pub pid: u32,
    pub hostname: String,
    pub thread_id: u64,
    pub started_at: chrono::DateTime<chrono::Utc>,
    /// Parent runner ID, if this is a child worker.
    pub parent_runner_id: Option<String>,
    /// Parent runner class name.
    pub parent_runner_cls: Option<String>,
}

impl StoredRunnerContext {
    pub fn current(runner_id: impl Into<String>, runner_cls: impl Into<String>) -> Self {
        let thread_id = format!("{:?}", std::thread::current().id());
        let thread_num: u64 = thread_id
            .trim_start_matches("ThreadId(")
            .trim_end_matches(')')
            .parse()
            .unwrap_or(0);
        Self {
            runner_cls: runner_cls.into(),
            runner_language: TaskLanguage::Rust,
            executor_kind: ExecutorKind::Tokio,
            runner_id: runner_id.into(),
            pid: std::process::id(),
            hostname: hostname::get().map_or_else(
                |_| "unknown".to_string(),
                |h| h.to_string_lossy().into_owned(),
            ),
            thread_id: thread_num,
            started_at: chrono::Utc::now(),
            parent_runner_id: None,
            parent_runner_cls: None,
        }
    }

    /// Create a child runner context with this context as parent.
    pub fn new_child(
        &self,
        child_runner_id: impl Into<String>,
        child_runner_cls: impl Into<String>,
    ) -> Self {
        let mut child = Self::current(child_runner_id, child_runner_cls);
        child.runner_language = self.runner_language;
        child.executor_kind = self.executor_kind;
        child.parent_runner_id = Some(self.runner_id.clone());
        child.parent_runner_cls = Some(self.runner_cls.clone());
        child
    }

    pub fn current_with_language(
        runner_id: impl Into<String>,
        runner_cls: impl Into<String>,
        runner_language: TaskLanguage,
    ) -> Self {
        let mut context = Self::current(runner_id, runner_cls);
        context.runner_language = runner_language;
        context
    }

    pub fn current_with_runtime(
        runner_id: impl Into<String>,
        runner_cls: impl Into<String>,
        runner_language: TaskLanguage,
        executor_kind: ExecutorKind,
    ) -> Self {
        let mut context = Self::current_with_language(runner_id, runner_cls, runner_language);
        context.executor_kind = executor_kind;
        context
    }

    /// Convert a runtime `RunnerContext` into a `StoredRunnerContext`.
    ///
    /// Maps the runtime context (used in task-local/thread-local storage) to
    /// the persistent format stored in the state backend for monitoring.
    pub fn from_runtime(ctx: &RunnerContext) -> Self {
        Self {
            runner_cls: ctx.runner_cls.as_ref().to_string(),
            runner_language: ctx.runner_language,
            executor_kind: ctx.executor_kind,
            runner_id: ctx.runner_id.to_string(),
            pid: ctx.pid,
            hostname: ctx.hostname.clone(),
            thread_id: ctx.thread_id,
            started_at: chrono::Utc::now(),
            parent_runner_id: ctx.parent_ctx.as_ref().map(|p| p.runner_id.to_string()),
            parent_runner_cls: ctx
                .parent_ctx
                .as_ref()
                .map(|p| p.runner_cls.as_ref().to_string()),
        }
    }
}

const fn default_runner_language() -> TaskLanguage {
    TaskLanguage::Rust
}

/// State backend interface — persistence of invocations and results.
///
/// Mirrors pynenc's `BaseStateBackend`. This is a composite trait combining four sub-traits:
/// - [`StateBackendCore`] — invocation/result/history storage, cleanup, introspection
/// - [`StateBackendQuery`] — workflow queries, workflow discovery, workflow data
/// - [`StateBackendRunner`] — runner context, runner analytics, time-range queries
/// - [`StateBackendJoin`] — stored joins (`then` and `when_all`)
///
/// Implementations should implement the sub-traits directly.
/// This supertrait is auto-implemented via a blanket impl.
pub trait StateBackend:
    StateBackendCore + StateBackendQuery + StateBackendRunner + StateBackendJoin
{
}

impl<T: StateBackendCore + StateBackendQuery + StateBackendRunner + StateBackendJoin> StateBackend
    for T
{
}

pub use crate::join::StateBackendJoin;

// ===========================================================================
// Sub-trait: StateBackendCore
// ===========================================================================

/// Core state persistence — invocation storage, results, history, and cleanup.
///
/// Batch reads and pages have defaults made of the single reads; a store that can answer
/// them in one statement overrides them.
#[async_trait]
pub trait StateBackendCore: Send + Sync {
    fn publication_domain(&self) -> Option<crate::publication::PublicationDomain> {
        None
    }

    // --- Invocation storage ---

    /// Store or update an invocation and its associated call.
    async fn upsert_invocation(
        &self,
        invocation: &InvocationDTO,
        call: &CallDTO,
    ) -> RustvelloResult<()>;

    /// Retrieve an invocation by ID.
    async fn get_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<InvocationDTO>;

    /// Retrieve a call by ID.
    async fn get_call(&self, call_id: &CallId) -> RustvelloResult<CallDTO>;

    /// Those of `ids` that exist, in any order: one statement, for the lines of a page.
    /// At most [`MAX_BATCH_IDS`](crate::page::MAX_BATCH_IDS) ids.
    async fn get_invocations(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<InvocationDTO>> {
        let mut found = Vec::with_capacity(ids.len());
        for id in ids {
            match self.get_invocation(id).await {
                Ok(invocation) => found.push(invocation),
                Err(RustvelloError::InvocationNotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(found)
    }

    /// The same for calls.
    async fn get_calls(&self, ids: &[CallId]) -> RustvelloResult<Vec<CallDTO>> {
        let mut found = Vec::with_capacity(ids.len());
        for id in ids {
            match self.get_call(id).await {
                Ok(call) => found.push(call),
                // What `get_call` says of a call that is gone.
                Err(RustvelloError::Infrastructure {
                    kind: InfraErrorKind::Query,
                    ..
                }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(found)
    }

    // --- Result storage ---

    /// Store the result of a successful invocation.
    ///
    /// The payload layer has already sealed `result`: a large one is a
    /// reference to the payload store.
    async fn store_result(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
    ) -> RustvelloResult<()>;

    /// Store runner completion data, with backend-specific ownership fencing.
    ///
    /// The default preserves legacy storage behavior. The SQLite preset
    /// overrides this to check Running ownership in the same write transaction.
    async fn store_result_for_runner(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
        _runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        self.store_result(invocation_id, result).await
    }

    /// Retrieve the result of a completed invocation.
    /// Open it with the payload layer when it is stored.
    async fn get_result(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<Payload>>;

    /// Store error information for a failed invocation.
    async fn store_error(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
    ) -> RustvelloResult<()>;

    /// Failure equivalent of `store_result_for_runner`; defaults to legacy storage.
    async fn store_error_for_runner(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
        _runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        self.store_error(invocation_id, error).await
    }

    /// Retrieve error information for a failed invocation.
    async fn get_error(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<TaskError>>;

    /// The errors of those of `ids` that have one, in any order: one statement. At most
    /// [`MAX_BATCH_IDS`](crate::page::MAX_BATCH_IDS) ids.
    async fn get_errors(
        &self,
        ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, TaskError)>> {
        let mut found = Vec::new();
        for id in ids {
            if let Some(error) = self.get_error(id).await? {
                found.push((id.clone(), error));
            }
        }
        Ok(found)
    }

    // --- History ---

    /// Record a status change in the audit log.
    async fn add_history(&self, history: &InvocationHistory) -> RustvelloResult<()>;

    /// One page of the history of a run, from either end. The order is that of writing.
    async fn list_history(
        &self,
        invocation_id: &InvocationId,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>>;

    /// The last `most` entries of each of `ids`, oldest first, for the lines of a page:
    /// one statement. At most [`MAX_BATCH_IDS`](crate::page::MAX_BATCH_IDS) ids and a
    /// page per run. A run without a history is left out.
    async fn get_histories(
        &self,
        ids: &[InvocationId],
        most: PageSize,
    ) -> RustvelloResult<Vec<(InvocationId, Vec<InvocationHistory>)>> {
        let mut found = Vec::with_capacity(ids.len());
        for id in ids {
            let page = self
                .list_history(id, None, most, Order::NewestFirst)
                .await?;
            if !page.items.is_empty() {
                found.push((id.clone(), page.items.into_iter().rev().collect()));
            }
        }
        Ok(found)
    }

    // --- Retry carry ---

    /// Store the value a task hands to its next attempt when it raises
    /// `Retry` with a carry (sealed JSON text). `None` removes it. Each call
    /// replaces the previous value. [`Self::purge`] removes every carry.
    async fn set_retry_carry(
        &self,
        invocation_id: &InvocationId,
        carry: Option<&Payload>,
    ) -> RustvelloResult<()>;

    /// The carry stored by [`Self::set_retry_carry`], if any.
    async fn get_retry_carry(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<Payload>>;

    // --- Cleanup ---

    /// Purge all stored data.
    async fn purge(&self) -> RustvelloResult<()>;

    /// Remove every state record of one finished invocation: the invocation,
    /// its history, result and error, its submission record, the workflow
    /// records it owns (runs, data) and its entries in
    /// runner and workflow indexes. Its call (arguments) is removed only when
    /// no other invocation shares it. Idempotent; transactional where the
    /// backend has transactions.
    ///
    /// The caller releases the invocation's payload holds. See
    /// [`crate::purge`].
    async fn purge_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<crate::purge::PurgedState>;

    /// Whether the store answers: one read by key, for health probes.
    async fn ping(&self) -> RustvelloResult<()> {
        let nobody = InvocationId::from_string("health-check");
        self.get_error(&nobody).await.map(drop)
    }

    /// Human-readable name of this backend implementation.
    fn backend_name(&self) -> &'static str {
        "Unknown"
    }

    /// Key-value statistics about this backend's current state.
    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        Vec::new()
    }
}

/// One page of the whole history of a run, as it was written, for a store that has it
/// at hand. The cursor names an entry by its place in it.
pub fn page_of_history(
    history: Vec<InvocationHistory>,
    after: Option<&HistoryCursor>,
    size: PageSize,
    order: Order,
) -> Page<InvocationHistory, HistoryCursor> {
    let after = after.and_then(|cursor| cursor.entry.parse::<usize>().ok());
    let lines = history.into_iter().enumerate();
    let page = Page::pick(lines, after.as_ref(), size, order, |(place, _)| *place);
    let next = page.items.last().map(|(place, entry)| {
        let at = entry
            .history_timestamp
            .unwrap_or(entry.status_record.timestamp);
        HistoryCursor::new(at, place.to_string())
    });
    Page {
        next: page.next.and(next),
        items: page.items.into_iter().map(|(_, entry)| entry).collect(),
    }
}

// ===========================================================================
// Sub-trait: StateBackendQuery
// ===========================================================================

/// Workflow queries, discovery, and data.
#[async_trait]
pub trait StateBackendQuery: Send + Sync {
    // --- Workflow queries ---

    /// One page of the runs that belong to another one, the last submitted first. Runs
    /// of the same moment: the larger id first. The status in the lines may be old: ask
    /// [`get_invocation_statuses`](crate::orchestrator::OrchestratorQuery::get_invocation_statuses).
    async fn list_related(
        &self,
        of: &RunsOf,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationDTO, RunCursor>>;

    /// How many runs belong to another one, counted no further than `most`.
    async fn count_related(&self, of: &RunsOf, most: u64) -> RustvelloResult<Count>;

    // --- Workflow discovery ---

    /// Store a workflow run for tracking and monitoring.
    async fn store_workflow_run(
        &self,
        workflow: &rustvello_proto::invocation::WorkflowIdentity,
    ) -> RustvelloResult<()>;

    /// One page of the tasks that have started workflows, by the task id as text. The
    /// last line is the cursor.
    async fn workflow_types(
        &self,
        after: Option<&TaskId>,
        size: PageSize,
    ) -> RustvelloResult<Page<TaskId, TaskId>>;

    /// One page of the runs of a workflow type, the last started first.
    async fn list_workflow_runs(
        &self,
        workflow_type: &TaskId,
        after: Option<&WorkflowRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<WorkflowRun, WorkflowRunCursor>>;

    /// How many runs a workflow type has, counted no further than `most`.
    async fn count_runs_of_type(&self, workflow_type: &TaskId, most: u64)
        -> RustvelloResult<Count>;

    // --- Workflow data (key-value store scoped to a workflow) ---

    /// Set a value in the workflow's key-value data store.
    async fn set_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<()>;

    /// Get a value from the workflow's key-value data store.
    async fn get_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
    ) -> RustvelloResult<Option<Payload>>;

    /// The keys of a workflow's data, in the order of their bytes. For a tool that
    /// copies a store: the engine asks for what it saved by its key.
    async fn list_workflow_data(
        &self,
        workflow_id: &InvocationId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<String, String>>;

    /// [`Self::set_workflow_data`], only while the workflow's `guard` key still
    /// holds the given value. Returns whether it was written.
    ///
    /// The default reads, then writes: a change of the guard in between goes
    /// unseen. Backends that can do both in one transaction override it.
    async fn set_workflow_data_if(
        &self,
        workflow_id: &InvocationId,
        guard: (&str, &Payload),
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<bool> {
        let held = self.get_workflow_data(workflow_id, guard.0).await?;
        if held.as_ref() != Some(guard.1) {
            return Ok(false);
        }
        self.set_workflow_data(workflow_id, key, value).await?;
        Ok(true)
    }

    // --- App info storage ---

    /// Store application info as opaque JSON.
    async fn store_app_info(&self, app_id: &str, info_json: &str) -> RustvelloResult<()>;

    /// Get application info by ID.
    async fn get_app_info(&self, app_id: &str) -> RustvelloResult<Option<String>>;

    /// Get all stored application infos as (app_id, info_json) pairs.
    async fn get_all_app_infos(&self) -> RustvelloResult<Vec<(String, String)>>;
}

// ===========================================================================
// Sub-trait: StateBackendRunner
// ===========================================================================

/// Runner context storage, analytics, and time-range queries.
#[async_trait]
pub trait StateBackendRunner: Send + Sync {
    // --- Runner context ---

    /// Store a runner's execution context for monitoring.
    async fn store_runner_context(&self, context: &StoredRunnerContext) -> RustvelloResult<()>;

    /// Retrieve a runner's execution context.
    async fn get_runner_context(
        &self,
        runner_id: &str,
    ) -> RustvelloResult<Option<StoredRunnerContext>>;

    /// Remove a runner's stored context. The retention purge calls it once no
    /// invocation refers to the runner any more.
    async fn remove_runner_context(&self, runner_id: &str) -> RustvelloResult<()>;

    /// The contexts of those of `runner_ids` that have one, in any order: one statement.
    /// At most [`MAX_BATCH_IDS`](crate::page::MAX_BATCH_IDS) ids.
    async fn get_runner_contexts(
        &self,
        runner_ids: &[String],
    ) -> RustvelloResult<Vec<StoredRunnerContext>> {
        let mut found = Vec::with_capacity(runner_ids.len());
        for runner_id in runner_ids {
            found.extend(self.get_runner_context(runner_id).await?);
        }
        Ok(found)
    }

    /// One page of the stored contexts, by the runner id. The last id is the cursor.
    async fn list_runner_contexts(
        &self,
        filter: &RunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<StoredRunnerContext, RunnerId>>;

    /// One page of what this runner started, the last start first: the `Running` entries
    /// of the histories, one per attempt.
    async fn list_attempts(
        &self,
        runner_id: &str,
        after: Option<&HistoryCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>>;

    /// How many attempts this runner started, counted no further than `most`.
    async fn count_attempts(&self, runner_id: &str, most: u64) -> RustvelloResult<Count>;

    /// Whether any stored invocation still refers to this runner.
    ///
    /// Backends should override it with an indexed existence check.
    async fn runner_is_referenced(&self, runner_id: &str) -> RustvelloResult<bool>;

    // --- Time-range queries ---

    /// One page of the history of all runs in a stretch of time, from either end.
    async fn history_page(
        &self,
        range: TimeRange,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>>;

    // --- Matching runner contexts ---

    // --- A store that looks after itself ---

    /// The diary of the store, if it keeps one: a database server does not.
    async fn store_story(
        &self,
        query: &crate::store_story::StoryQuery,
    ) -> RustvelloResult<Option<crate::store_story::StoreStory>> {
        let _ = query;
        Ok(None)
    }

    /// What every keeper says of itself, asked directly and all at once: it also works
    /// without a writer, when [`Self::store_story`] does not. One that does not answer
    /// within a second is `Away`. `None`: this store has no keepers.
    async fn store_keepers(&self) -> RustvelloResult<Option<Vec<crate::store_story::KeeperPage>>> {
        Ok(None)
    }

    /// One turn of the atomic service for the store: look at its health and
    /// help where it can. `by` is the runner whose turn it is. `None`: this
    /// store has nobody to look after.
    async fn care_for_store(
        &self,
        by: &str,
    ) -> RustvelloResult<Option<crate::store_story::CareReport>> {
        let _ = by;
        Ok(None)
    }
}
