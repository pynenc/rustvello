use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;
use std::sync::Arc;
use tokio::sync::Mutex;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tracing::instrument;

use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::page::{
    Count, HistoryCursor, Order, Page, PageSize, RunCursor, RunnerFilter, RunsOf, TimeRange,
    WorkflowRun, WorkflowRunCursor,
};
use rustvello_core::purge::PurgedState;
use rustvello_core::state_backend::{
    page_of_history, StateBackendCore, StateBackendQuery, StateBackendRunner, StoredRunnerContext,
};
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::InvocationStatus;

/// An entry of a history with its number in the order of writing, over all runs.
struct Written {
    number: u64,
    entry: InvocationHistory,
}

impl Written {
    fn at(&self) -> DateTime<Utc> {
        let recorded = self.entry.status_record.timestamp;
        self.entry.history_timestamp.unwrap_or(recorded)
    }

    fn cursor(&self) -> HistoryCursor {
        HistoryCursor::new(self.at(), self.number.to_string())
    }

    fn runner(&self) -> Option<&str> {
        let recorded = self.entry.status_record.runner_id.as_ref();
        let runner = self.entry.runner_id.as_ref().or(recorded);
        runner.map(RunnerId::as_str)
    }

    fn is_attempt_of(&self, runner_id: &str) -> bool {
        self.entry.status_record.status == InvocationStatus::Running
            && self.runner() == Some(runner_id)
    }
}

/// Every time there is.
const ALWAYS: TimeRange = TimeRange {
    start: DateTime::<Utc>::MIN_UTC,
    end: DateTime::<Utc>::MAX_UTC,
};

pub(crate) struct BackendState {
    invocations: HashMap<Arc<str>, InvocationDTO>,
    calls: HashMap<String, CallDTO>,
    /// call_id → invocations using that call (a call is removed with its last user)
    call_users: HashMap<String, HashSet<Arc<str>>>,
    results: HashMap<Arc<str>, Payload>,
    errors: HashMap<Arc<str>, TaskError>,
    /// invocation_id → retry carry
    retry_carries: HashMap<Arc<str>, Payload>,
    histories: HashMap<Arc<str>, Vec<Written>>,
    /// Time and number of each entry -> its run and its place in that history.
    history_by_time: BTreeMap<(DateTime<Utc>, u64), (Arc<str>, usize)>,
    /// Number of the next entry.
    next_entry: u64,
    /// workflow_id → member invocation IDs
    workflow_members: HashMap<Arc<str>, Vec<InvocationId>>,
    /// parent_invocation_id → child invocation IDs
    children: HashMap<Arc<str>, Vec<InvocationId>>,
    /// runner_id → StoredRunnerContext
    runner_contexts: HashMap<String, StoredRunnerContext>,
    /// runner_id → invocation IDs processed by that runner
    runner_invocations: HashMap<String, Vec<InvocationId>>,
    workflow_types: Vec<TaskId>,
    /// workflow_type (TaskId key) → its runs
    workflow_runs: HashMap<String, Vec<WorkflowRun>>,
    /// workflow_id → { key → value }
    workflow_data: HashMap<Arc<str>, HashMap<String, Payload>>,
    /// app_id → info_json
    app_infos: HashMap<String, String>,
}

impl BackendState {
    /// What a worker needs to start this run.
    pub(crate) fn run_with_call(&self, id: &InvocationId) -> Option<(InvocationDTO, CallDTO)> {
        let run = self.invocations.get(id.as_str())?;
        let call = self.calls.get(&run.call_id.to_string())?;
        Some((run.clone(), call.clone()))
    }

    fn related(&self, of: &RunsOf) -> &[InvocationId] {
        let runs = match of {
            RunsOf::Parent(id) => self.children.get(id.as_str()),
            RunsOf::Workflow(id) => self.workflow_members.get(id.as_str()),
        };
        runs.map(Vec::as_slice).unwrap_or_default()
    }

    /// The entries of all histories in a stretch of time and behind `after`, from
    /// either end.
    fn written(
        &self,
        range: TimeRange,
        after: Option<&HistoryCursor>,
        order: Order,
    ) -> Box<dyn Iterator<Item = &Written> + '_> {
        let (first, last) = ((range.start, 0), (range.end, u64::MAX));
        // A number that is none stands before all entries of its time.
        let after = after.map(|cursor| (cursor.at, cursor.entry.parse().unwrap_or(0)));
        let (from, to) = match (order, after) {
            (Order::OldestFirst, Some(after)) if after >= first => {
                (Bound::Excluded(after), Bound::Included(last))
            }
            (Order::NewestFirst, Some(after)) if after <= last => {
                (Bound::Included(first), Bound::Excluded(after))
            }
            _ => (Bound::Included(first), Bound::Included(last)),
        };
        // A range that ends before it begins is a panic in the standard library.
        let is_empty = first > last
            || after.is_some_and(|after| match order {
                Order::OldestFirst => after > last,
                Order::NewestFirst => after < first,
            });
        if is_empty {
            return Box::new(std::iter::empty());
        }
        let entries = self
            .history_by_time
            .range((from, to))
            .filter_map(move |(_, (run, place))| self.histories.get(run)?.get(*place));
        match order {
            Order::OldestFirst => Box::new(entries),
            Order::NewestFirst => Box::new(entries.rev()),
        }
    }

    /// A run that was purged, or that never had a status, has not ended for a join.
    fn has_ended(&self, id: &InvocationId) -> bool {
        self.histories
            .get(id.as_str())
            .and_then(|history| history.last())
            .is_some_and(|last| last.entry.status_record.status.is_terminal())
    }
}

/// In-memory state backend.
///
/// Stores invocations, calls, results, and history in process memory.
/// Suitable for testing and development only.
pub struct MemStateBackend {
    /// Shared with the broker, which delivers runs with their call.
    pub(crate) state: Arc<Mutex<BackendState>>,
    joins: Mutex<rustvello_core::join::InMemoryJoins>,
}

impl MemStateBackend {
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(BackendState {
                invocations: HashMap::with_capacity(64),
                calls: HashMap::with_capacity(64),
                call_users: HashMap::with_capacity(64),
                results: HashMap::with_capacity(32),
                errors: HashMap::new(),
                retry_carries: HashMap::new(),
                histories: HashMap::with_capacity(64),
                history_by_time: BTreeMap::new(),
                next_entry: 0,
                workflow_members: HashMap::new(),
                children: HashMap::new(),
                runner_contexts: HashMap::new(),
                runner_invocations: HashMap::new(),
                workflow_types: Vec::new(),
                workflow_runs: HashMap::new(),
                workflow_data: HashMap::new(),
                app_infos: HashMap::new(),
            })),
            joins: Mutex::new(rustvello_core::join::InMemoryJoins::new()),
        }
    }
}

impl Default for MemStateBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl StateBackendCore for MemStateBackend {
    #[instrument(skip(self, invocation, call), fields(%invocation.invocation_id))]
    async fn upsert_invocation(
        &self,
        invocation: &InvocationDTO,
        call: &CallDTO,
    ) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;

        let is_new = !state
            .invocations
            .contains_key(invocation.invocation_id.as_str());

        // Only index on first insert to avoid duplicate entries on upsert
        if is_new {
            // Index workflow membership
            if let Some(ref wf) = invocation.workflow {
                state
                    .workflow_members
                    .entry(Arc::from(wf.workflow_id.as_str()))
                    .or_default()
                    .push(invocation.invocation_id.clone());
            }

            // Index parent-child relationship
            if let Some(ref parent_id) = invocation.parent_invocation_id {
                state
                    .children
                    .entry(Arc::from(parent_id.as_str()))
                    .or_default()
                    .push(invocation.invocation_id.clone());
            }
        }

        state.invocations.insert(
            Arc::from(invocation.invocation_id.as_str()),
            invocation.clone(),
        );
        state
            .call_users
            .entry(call.call_id.to_string())
            .or_default()
            .insert(Arc::from(invocation.invocation_id.as_str()));
        state.calls.insert(call.call_id.to_string(), call.clone());
        Ok(())
    }

    #[instrument(skip(self), fields(%invocation_id))]
    async fn get_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<InvocationDTO> {
        let state = self.state.lock().await;
        state
            .invocations
            .get(invocation_id.as_str())
            .cloned()
            .ok_or_else(|| RustvelloError::InvocationNotFound {
                invocation_id: invocation_id.clone(),
            })
    }

    async fn get_call(&self, call_id: &CallId) -> RustvelloResult<CallDTO> {
        let state = self.state.lock().await;
        state
            .calls
            .get(&call_id.to_string())
            .cloned()
            .ok_or_else(|| RustvelloError::state_backend(format!("call not found: {}", call_id)))
    }

    #[instrument(skip(self, result), fields(%invocation_id))]
    async fn store_result(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
    ) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        state
            .results
            .insert(Arc::from(invocation_id.as_str()), result.clone());
        Ok(())
    }

    #[instrument(skip(self), fields(%invocation_id))]
    async fn get_result(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<Payload>> {
        let state = self.state.lock().await;
        Ok(state.results.get(invocation_id.as_str()).cloned())
    }

    async fn store_error(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
    ) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        state
            .errors
            .insert(Arc::from(invocation_id.as_str()), error.clone());
        Ok(())
    }

    async fn get_error(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<TaskError>> {
        let state = self.state.lock().await;
        Ok(state.errors.get(invocation_id.as_str()).cloned())
    }

    async fn add_history(&self, history: &InvocationHistory) -> RustvelloResult<()> {
        let mut guard = self.state.lock().await;
        let state = &mut *guard;
        let written = Written {
            number: state.next_entry,
            entry: history.clone(),
        };
        state.next_entry += 1;
        // Update runner → invocation reverse index
        if let Some(runner) = written.runner() {
            let inv_id = history.invocation_id.clone();
            let entries = state
                .runner_invocations
                .entry(runner.to_owned())
                .or_default();
            if !entries.contains(&inv_id) {
                entries.push(inv_id);
            }
        }
        let run: Arc<str> = Arc::from(history.invocation_id.as_str());
        let entries = state.histories.entry(Arc::clone(&run)).or_default();
        state
            .history_by_time
            .insert((written.at(), written.number), (run, entries.len()));
        entries.push(written);
        Ok(())
    }

    async fn list_history(
        &self,
        invocation_id: &InvocationId,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let state = self.state.lock().await;
        let history = state.histories.get(invocation_id.as_str());
        let entries = history.into_iter().flatten();
        let entries = entries.map(|written| written.entry.clone()).collect();
        Ok(page_of_history(entries, after, size, order))
    }

    async fn set_retry_carry(
        &self,
        invocation_id: &InvocationId,
        carry: Option<&Payload>,
    ) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        match carry {
            Some(c) => {
                state
                    .retry_carries
                    .insert(Arc::from(invocation_id.as_str()), c.clone());
            }
            None => {
                state.retry_carries.remove(invocation_id.as_str());
            }
        }
        Ok(())
    }

    async fn get_retry_carry(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<Payload>> {
        let state = self.state.lock().await;
        Ok(state.retry_carries.get(invocation_id.as_str()).cloned())
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        state.invocations.clear();
        state.calls.clear();
        state.call_users.clear();
        state.results.clear();
        state.errors.clear();
        state.retry_carries.clear();
        state.histories.clear();
        state.history_by_time.clear();
        state.workflow_members.clear();
        state.children.clear();
        state.runner_contexts.clear();
        state.runner_invocations.clear();
        state.workflow_types.clear();
        state.workflow_runs.clear();
        state.workflow_data.clear();
        state.app_infos.clear();
        drop(state);
        self.joins.lock().await.clear();
        Ok(())
    }

    async fn purge_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<PurgedState> {
        let mut guard = self.state.lock().await;
        let state = &mut *guard;
        let id = invocation_id.as_str();
        // PURGE RECORDS (state, in-memory): every per-invocation record below.
        // Stored payloads are released by holder, not here.
        let Some(invocation) = state.invocations.remove(id) else {
            return Ok(PurgedState::default());
        };
        let call_key = invocation.call_id.to_string();
        let call_unused = state.call_users.get_mut(&call_key).is_none_or(|users| {
            users.remove(id);
            users.is_empty()
        });
        if call_unused {
            state.call_users.remove(&call_key);
            state.calls.remove(&call_key);
        }
        state.results.remove(id);
        state.errors.remove(id);
        state.retry_carries.remove(id);
        if let Some(history) = state.histories.remove(id) {
            for written in history {
                state
                    .history_by_time
                    .remove(&(written.at(), written.number));
                if let Some(runner) = written.runner() {
                    if let Some(ids) = state.runner_invocations.get_mut(runner) {
                        ids.retain(|other| other != invocation_id);
                        if ids.is_empty() {
                            state.runner_invocations.remove(runner);
                        }
                    }
                }
            }
        }
        if let Some(workflow) = &invocation.workflow {
            if let Some(members) = state
                .workflow_members
                .get_mut(workflow.workflow_id.as_str())
            {
                members.retain(|other| other != invocation_id);
            }
            if workflow.workflow_id == *invocation_id {
                let type_key = workflow.workflow_type.to_string();
                if let Some(runs) = state.workflow_runs.get_mut(&type_key) {
                    runs.retain(|run| run.workflow.workflow_id != *invocation_id);
                }
            }
        }
        if let Some(parent) = &invocation.parent_invocation_id {
            if let Some(children) = state.children.get_mut(parent.as_str()) {
                children.retain(|other| other != invocation_id);
            }
        }
        // Records this invocation owns as a workflow root or parent.
        state.workflow_members.remove(id);
        state.workflow_data.remove(id);
        state.children.remove(id);
        Ok(PurgedState::default())
    }

    fn backend_name(&self) -> &'static str {
        "In-Memory"
    }

    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        let state = self.state.lock().await;
        let history_entries: usize = state.histories.values().map(std::vec::Vec::len).sum();
        let mut oldest: Option<DateTime<Utc>> = None;
        let mut newest: Option<DateTime<Utc>> = None;
        for entries in state.histories.values() {
            for h in entries {
                let ts = h.entry.status_record.timestamp;
                oldest = Some(oldest.map_or(ts, |o| o.min(ts)));
                newest = Some(newest.map_or(ts, |n| n.max(ts)));
            }
        }
        let mut stats = vec![
            ("Invocations", state.invocations.len().to_string()),
            ("Calls", state.calls.len().to_string()),
            ("Results", state.results.len().to_string()),
            ("Errors", state.errors.len().to_string()),
            ("History Entries", history_entries.to_string()),
            ("Workflows", state.workflow_members.len().to_string()),
            ("Runner Contexts", state.runner_contexts.len().to_string()),
        ];
        if let Some(dt) = oldest {
            stats.push(("Oldest Record", dt.format("%Y-%m-%d %H:%M:%S").to_string()));
        }
        if let Some(dt) = newest {
            stats.push(("Newest Record", dt.format("%Y-%m-%d %H:%M:%S").to_string()));
        }
        stats
    }
}

#[async_trait]
impl StateBackendQuery for MemStateBackend {
    async fn store_workflow_run(&self, workflow: &WorkflowIdentity) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        let type_key = workflow.workflow_type.to_string();
        if !state
            .workflow_types
            .iter()
            .any(|t| t.to_string() == type_key)
        {
            state.workflow_types.push(workflow.workflow_type.clone());
        }
        let runs = state.workflow_runs.entry(type_key).or_default();
        if !runs
            .iter()
            .any(|run| run.workflow.workflow_id == workflow.workflow_id)
        {
            runs.push(WorkflowRun {
                workflow: workflow.clone(),
                started: Utc::now(),
            });
        }
        Ok(())
    }

    async fn list_related(
        &self,
        of: &RunsOf,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationDTO, RunCursor>> {
        let state = self.state.lock().await;
        let runs = state
            .related(of)
            .iter()
            .filter_map(|id| state.invocations.get(id.as_str()));
        let place =
            |run: &&InvocationDTO| RunCursor::new(run.created_at, run.invocation_id.clone());
        let page = Page::pick(runs, after, size, Order::NewestFirst, place);
        Ok(page.map(InvocationDTO::clone))
    }

    async fn count_related(&self, of: &RunsOf, most: u64) -> RustvelloResult<Count> {
        let state = self.state.lock().await;
        Ok(Count::up_to(state.related(of).len() as u64, most))
    }

    async fn workflow_types(
        &self,
        after: Option<&TaskId>,
        size: PageSize,
    ) -> RustvelloResult<Page<TaskId, TaskId>> {
        let state = self.state.lock().await;
        let mut types = state.workflow_types.clone();
        types.sort_by_cached_key(TaskId::to_string);
        if let Some(after) = after.map(TaskId::to_string) {
            types.retain(|task| task.to_string() > after);
        }
        Ok(Page::of(types, size, TaskId::clone))
    }

    async fn count_runs_of_type(
        &self,
        workflow_type: &TaskId,
        most: u64,
    ) -> RustvelloResult<Count> {
        let state = self.state.lock().await;
        let runs = state.workflow_runs.get(&workflow_type.to_string());
        Ok(Count::up_to(runs.map_or(0, Vec::len) as u64, most))
    }

    async fn list_workflow_runs(
        &self,
        workflow_type: &TaskId,
        after: Option<&WorkflowRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<WorkflowRun, WorkflowRunCursor>> {
        let state = self.state.lock().await;
        let runs = state.workflow_runs.get(&workflow_type.to_string());
        let place = |run: &&WorkflowRun| run.cursor();
        let runs = runs.into_iter().flatten();
        let page = Page::pick(runs, after, size, Order::NewestFirst, place);
        Ok(page.map(WorkflowRun::clone))
    }

    async fn set_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        state
            .workflow_data
            .entry(Arc::from(workflow_id.as_str()))
            .or_default()
            .insert(key.to_string(), value.clone());
        Ok(())
    }

    async fn set_workflow_data_if(
        &self,
        workflow_id: &InvocationId,
        guard: (&str, &Payload),
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<bool> {
        let mut state = self.state.lock().await;
        let Some(data) = state.workflow_data.get_mut(workflow_id.as_str()) else {
            return Ok(false);
        };
        if data.get(guard.0) != Some(guard.1) {
            return Ok(false);
        }
        data.insert(key.to_string(), value.clone());
        Ok(true)
    }

    async fn get_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
    ) -> RustvelloResult<Option<Payload>> {
        let state = self.state.lock().await;
        Ok(state
            .workflow_data
            .get(workflow_id.as_str())
            .and_then(|m| m.get(key).cloned()))
    }

    async fn list_workflow_data(
        &self,
        workflow_id: &InvocationId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<String, String>> {
        let state = self.state.lock().await;
        let data = state.workflow_data.get(workflow_id.as_str());
        let keys = data.into_iter().flatten().map(|(key, _)| key.clone());
        let after = after.map(str::to_owned);
        Ok(Page::pick(
            keys,
            after.as_ref(),
            size,
            Order::OldestFirst,
            String::clone,
        ))
    }

    async fn store_app_info(&self, app_id: &str, info_json: &str) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        state
            .app_infos
            .insert(app_id.to_string(), info_json.to_string());
        Ok(())
    }

    async fn get_app_info(&self, app_id: &str) -> RustvelloResult<Option<String>> {
        let state = self.state.lock().await;
        Ok(state.app_infos.get(app_id).cloned())
    }

    async fn get_all_app_infos(&self) -> RustvelloResult<Vec<(String, String)>> {
        let state = self.state.lock().await;
        Ok(state
            .app_infos
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

fn page_of<'a>(
    entries: impl Iterator<Item = &'a Written>,
    size: PageSize,
) -> Page<InvocationHistory, HistoryCursor> {
    let lines: Vec<&Written> = entries.take(size.and_one()).collect();
    Page::of(lines, size, |written| written.cursor()).map(|written| written.entry.clone())
}

#[async_trait]
impl StateBackendRunner for MemStateBackend {
    async fn store_runner_context(&self, context: &StoredRunnerContext) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        state
            .runner_contexts
            .insert(context.runner_id.clone(), context.clone());
        Ok(())
    }

    async fn get_runner_context(
        &self,
        runner_id: &str,
    ) -> RustvelloResult<Option<StoredRunnerContext>> {
        let state = self.state.lock().await;
        Ok(state.runner_contexts.get(runner_id).cloned())
    }

    async fn remove_runner_context(&self, runner_id: &str) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        state.runner_contexts.remove(runner_id);
        state.runner_invocations.remove(runner_id);
        Ok(())
    }

    async fn list_runner_contexts(
        &self,
        filter: &RunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<StoredRunnerContext, RunnerId>> {
        let state = self.state.lock().await;
        let prefix = filter.id_prefix.as_deref().unwrap_or_default();
        let parent = filter.parent.as_deref();
        let fits = state.runner_contexts.values().filter(|context| {
            context.runner_id.starts_with(prefix)
                && parent.is_none_or(|id| context.parent_runner_id.as_deref() == Some(id))
        });
        let id = |context: &&StoredRunnerContext| RunnerId::from(context.runner_id.as_str());
        let page = Page::pick(fits, after, size, Order::OldestFirst, id);
        Ok(page.map(StoredRunnerContext::clone))
    }

    async fn runner_is_referenced(&self, runner_id: &str) -> RustvelloResult<bool> {
        let state = self.state.lock().await;
        let mut entries = state.written(ALWAYS, None, Order::NewestFirst);
        Ok(entries.any(|written| written.runner() == Some(runner_id)))
    }

    async fn list_attempts(
        &self,
        runner_id: &str,
        after: Option<&HistoryCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let state = self.state.lock().await;
        let attempts = state
            .written(ALWAYS, after, Order::NewestFirst)
            .filter(|written| written.is_attempt_of(runner_id));
        Ok(page_of(attempts, size))
    }

    async fn count_attempts(&self, runner_id: &str, most: u64) -> RustvelloResult<Count> {
        let state = self.state.lock().await;
        let enough = usize::try_from(most)
            .unwrap_or(usize::MAX)
            .saturating_add(1);
        let found = state
            .written(ALWAYS, None, Order::NewestFirst)
            .filter(|written| written.is_attempt_of(runner_id))
            .take(enough)
            .count();
        Ok(Count::up_to(found as u64, most))
    }

    async fn history_page(
        &self,
        range: TimeRange,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let state = self.state.lock().await;
        Ok(page_of(state.written(range, after, order), size))
    }
}

#[async_trait]
impl rustvello_core::join::StateBackendJoin for MemStateBackend {
    async fn create_join(&self, join: &rustvello_proto::join::JoinRecord) -> RustvelloResult<bool> {
        Ok(self.joins.lock().await.create(join))
    }

    async fn get_join(
        &self,
        join_id: &rustvello_proto::join::JoinId,
    ) -> RustvelloResult<Option<rustvello_proto::join::JoinRecord>> {
        Ok(self.joins.lock().await.get(join_id))
    }

    async fn get_member_joins(
        &self,
        member: &InvocationId,
    ) -> RustvelloResult<Vec<rustvello_proto::join::JoinId>> {
        Ok(self.joins.lock().await.member_joins(member))
    }

    async fn first_member_joins(
        &self,
        member: &InvocationId,
        limit: usize,
    ) -> RustvelloResult<Vec<rustvello_proto::join::JoinId>> {
        let mut joins = self.joins.lock().await.member_joins(member);
        joins.truncate(limit);
        Ok(joins)
    }

    async fn cancel_join_step(
        &self,
        join_id: &rustvello_proto::join::JoinId,
        step: &InvocationId,
    ) -> RustvelloResult<bool> {
        Ok(self.joins.lock().await.cancel_step(join_id, step))
    }

    async fn record_join_member_final(
        &self,
        join_id: &rustvello_proto::join::JoinId,
        member: &InvocationId,
    ) -> RustvelloResult<Option<rustvello_core::join::JoinProgress>> {
        Ok(self.joins.lock().await.record_final(join_id, member))
    }

    async fn ready_joins(
        &self,
        limit: usize,
    ) -> RustvelloResult<Vec<rustvello_proto::join::JoinId>> {
        let state = self.state.lock().await;
        let joins = self.joins.lock().await;
        Ok(joins.ready(limit, |member| state.has_ended(member)))
    }

    async fn claim_join(
        &self,
        join_id: &rustvello_proto::join::JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<Option<rustvello_proto::join::JoinRecord>> {
        Ok(self.joins.lock().await.claim(join_id, stale_after_seconds))
    }

    async fn finish_join(
        &self,
        join_id: &rustvello_proto::join::JoinId,
        state: rustvello_proto::join::JoinState,
        failed_member: Option<&InvocationId>,
    ) -> RustvelloResult<()> {
        self.joins
            .lock()
            .await
            .finish(join_id, state, failed_member);
        Ok(())
    }

    async fn get_open_joins(
        &self,
        limit: usize,
    ) -> RustvelloResult<Vec<rustvello_proto::join::JoinId>> {
        Ok(self.joins.lock().await.open(limit))
    }

    async fn remove_finished_joins_of(&self, member: &InvocationId) -> RustvelloResult<usize> {
        Ok(self.joins.lock().await.remove_finished_of(member))
    }
}
