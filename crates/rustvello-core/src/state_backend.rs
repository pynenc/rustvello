use async_trait::async_trait;

use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{CallId, ExecutorKind, InvocationId, RunnerId, TaskLanguage};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::payload::Payload;

use crate::context::RunnerContext;

use crate::error::{RustvelloResult, TaskError};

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
/// All methods in this sub-trait are required (no defaults).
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

    // --- History ---

    /// Record a status change in the audit log.
    async fn add_history(&self, history: &InvocationHistory) -> RustvelloResult<()>;

    /// Get the full status history for an invocation.
    async fn get_history(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationHistory>>;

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
    /// records it owns (runs, data, sub-invocation links) and its entries in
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

    /// Human-readable name of this backend implementation.
    fn backend_name(&self) -> &'static str {
        "Unknown"
    }

    /// Key-value statistics about this backend's current state.
    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        Vec::new()
    }
}

// ===========================================================================
// Sub-trait: StateBackendQuery
// ===========================================================================

/// Workflow queries, discovery, and data.
#[async_trait]
pub trait StateBackendQuery: Send + Sync {
    // --- Workflow queries ---

    /// Get all invocation IDs that belong to a workflow.
    async fn get_workflow_invocations(
        &self,
        workflow_id: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationId>>;

    /// Read a bounded page of workflow members and their total count.
    /// Backends should override this compatibility implementation to page in storage.
    async fn get_workflow_invocations_page(
        &self,
        workflow_id: &InvocationId,
        limit: usize,
        offset: usize,
    ) -> RustvelloResult<(Vec<InvocationId>, usize)> {
        let mut ids = self.get_workflow_invocations(workflow_id).await?;
        ids.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        let total = ids.len();
        Ok((ids.into_iter().skip(offset).take(limit).collect(), total))
    }

    /// Get direct child invocations of a parent invocation.
    async fn get_child_invocations(
        &self,
        parent_invocation_id: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationId>>;

    // --- Workflow discovery ---

    /// Store a workflow run for tracking and monitoring.
    async fn store_workflow_run(
        &self,
        workflow: &rustvello_proto::invocation::WorkflowIdentity,
    ) -> RustvelloResult<()>;

    /// Retrieve all distinct workflow types (task IDs that have started workflows).
    async fn get_all_workflow_types(
        &self,
    ) -> RustvelloResult<Vec<rustvello_proto::identifiers::TaskId>>;

    /// Retrieve workflow run identities for a specific workflow type.
    async fn get_workflow_runs(
        &self,
        workflow_type: &rustvello_proto::identifiers::TaskId,
    ) -> RustvelloResult<Vec<rustvello_proto::invocation::WorkflowIdentity>>;

    /// Count workflow runs for a type without materializing their members.
    async fn count_workflow_runs(
        &self,
        workflow_type: &rustvello_proto::identifiers::TaskId,
    ) -> RustvelloResult<usize> {
        Ok(self.get_workflow_runs(workflow_type).await?.len())
    }

    /// Retrieve one stable page of workflow runs.
    ///
    /// Backends should override this compatibility implementation and apply
    /// ordering, limit, and offset in storage.
    async fn get_workflow_runs_paginated(
        &self,
        workflow_type: &rustvello_proto::identifiers::TaskId,
        limit: usize,
        offset: usize,
    ) -> RustvelloResult<Vec<rustvello_proto::invocation::WorkflowIdentity>> {
        let mut runs = self.get_workflow_runs(workflow_type).await?;
        runs.sort_by(|left, right| right.workflow_id.as_str().cmp(left.workflow_id.as_str()));
        Ok(runs.into_iter().skip(offset).take(limit).collect())
    }

    /// Offset of a run in the stable descending-ID run order, for deep links.
    async fn get_workflow_run_offset(
        &self,
        workflow_type: &rustvello_proto::identifiers::TaskId,
        workflow_id: &InvocationId,
    ) -> RustvelloResult<Option<usize>> {
        let runs = self.get_workflow_runs(workflow_type).await?;
        if !runs.iter().any(|run| run.workflow_id == *workflow_id) {
            return Ok(None);
        }
        Ok(Some(
            runs.iter()
                .filter(|run| run.workflow_id.as_str() > workflow_id.as_str())
                .count(),
        ))
    }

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

    // --- Workflow sub-invocations ---

    /// Record a sub-invocation belonging to a workflow.
    async fn store_workflow_sub_invocation(
        &self,
        workflow_id: &InvocationId,
        sub_inv_id: &InvocationId,
    ) -> RustvelloResult<()>;

    /// Get all sub-invocations for a workflow.
    async fn get_workflow_sub_invocations(
        &self,
        workflow_id: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationId>>;

    // --- Aggregated workflow queries ---

    /// Get all workflow runs across all types.
    ///
    /// Default implementation calls `get_all_workflow_types()` then
    /// `get_workflow_runs()` for each. Backends can override for efficiency.
    async fn get_all_workflow_runs(
        &self,
    ) -> RustvelloResult<Vec<rustvello_proto::invocation::WorkflowIdentity>> {
        let types = self.get_all_workflow_types().await?;
        let mut all = Vec::new();
        for t in &types {
            let runs = self.get_workflow_runs(t).await?;
            all.extend(runs);
        }
        Ok(all)
    }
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

    /// Get all runner contexts whose `parent_runner_id` matches the given runner.
    async fn get_runner_contexts_by_parent(
        &self,
        parent_runner_id: &str,
    ) -> RustvelloResult<Vec<StoredRunnerContext>>;

    /// Get invocation IDs that were processed by a specific runner (by runner_id in history).
    ///
    /// Returns paginated results. `limit` of 0 means no limit.
    async fn get_invocation_ids_by_runner(
        &self,
        runner_id: &str,
        limit: usize,
        offset: usize,
    ) -> RustvelloResult<Vec<InvocationId>>;

    /// Count invocations that were processed by a specific runner.
    async fn count_invocations_by_runner(&self, runner_id: &str) -> RustvelloResult<usize>;

    /// Whether any stored invocation still refers to this runner.
    ///
    /// Backends should override it with an indexed existence check.
    async fn runner_is_referenced(&self, runner_id: &str) -> RustvelloResult<bool> {
        Ok(!self
            .get_invocation_ids_by_runner(runner_id, 1, 0)
            .await?
            .is_empty())
    }

    // --- Time-range queries ---

    /// Get history entries within a time range, for monitoring log explorers.
    async fn get_history_in_timerange(
        &self,
        start: chrono::DateTime<chrono::Utc>,
        end: chrono::DateTime<chrono::Utc>,
        limit: usize,
        offset: usize,
    ) -> RustvelloResult<Vec<InvocationHistory>>;

    // --- Matching runner contexts ---

    /// Get runner contexts whose runner_id contains the given partial string.
    ///
    /// Used for prefix/partial matching on runner IDs.
    async fn get_matching_runner_contexts(
        &self,
        partial_id: &str,
    ) -> RustvelloResult<Vec<StoredRunnerContext>>;
}
