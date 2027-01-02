//! Whole lists for tests, which have few rows: one page after the other, by the same
//! calls as the product. The stores themselves have no call without a limit.

use std::time::Duration;

use async_trait::async_trait;
use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{
    ActiveRunnerInfo, AtomicServiceExecution, InvocationControlBackend, ParkedInvocation,
};
use rustvello_core::page::{
    ActiveRunnerFilter, Order, PageSize, RunFilter, RunnerFilter, RunsOf, TimeRange,
    TriggerRunFilter,
};
use rustvello_core::state_backend::{StateBackend, StoredRunnerContext};
use rustvello_core::trigger::TriggerStore;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationHistory, WorkflowIdentity};
use rustvello_proto::status::InvocationStatus;
use rustvello_proto::trigger::{TriggerRunRecord, ValidCondition};

/// Small, so that every test with more than a few rows reads several pages.
const SIZE: usize = 7;

/// All lines of a list whose page after `$after` is `$page`.
macro_rules! whole {
    ($after:ident => $page:expr) => {{
        let mut all = Vec::new();
        let mut $after = None;
        loop {
            let page = $page.await?;
            all.extend(page.items);
            $after = page.next;
            if $after.is_none() {
                break all;
            }
        }
    }};
}

fn size() -> PageSize {
    PageSize::new(SIZE)
}

/// The lists of a state backend, whole.
#[async_trait]
pub trait WholeState: StateBackend {
    /// The oldest entry first.
    async fn get_history(&self, run: &InvocationId) -> RustvelloResult<Vec<InvocationHistory>> {
        Ok(whole!(after => self.list_history(run, after.as_ref(), size(), Order::OldestFirst)))
    }

    async fn get_child_invocations(
        &self,
        parent: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.runs_of(&RunsOf::Parent(parent.clone())).await
    }

    async fn get_workflow_invocations(
        &self,
        workflow: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.runs_of(&RunsOf::Workflow(workflow.clone())).await
    }

    /// The newest first.
    async fn runs_of(&self, of: &RunsOf) -> RustvelloResult<Vec<InvocationId>> {
        let runs = whole!(after => self.list_related(of, after.as_ref(), size()));
        Ok(runs.into_iter().map(|run| run.invocation_id).collect())
    }

    async fn get_all_workflow_types(&self) -> RustvelloResult<Vec<TaskId>> {
        Ok(whole!(after => self.workflow_types(after.as_ref(), size())))
    }

    async fn get_workflow_runs(&self, of: &TaskId) -> RustvelloResult<Vec<WorkflowIdentity>> {
        let runs = whole!(after => self.list_workflow_runs(of, after.as_ref(), size()));
        Ok(runs.into_iter().map(|run| run.workflow).collect())
    }

    async fn get_runner_contexts_by_parent(
        &self,
        parent: &str,
    ) -> RustvelloResult<Vec<StoredRunnerContext>> {
        let filter = RunnerFilter {
            parent: Some(parent.to_owned()),
            ..RunnerFilter::default()
        };
        self.runners(&filter).await
    }

    /// In the order of their ids.
    async fn runners(&self, filter: &RunnerFilter) -> RustvelloResult<Vec<StoredRunnerContext>> {
        Ok(whole!(after => self.list_runner_contexts(filter, after.as_ref(), size())))
    }

    /// What a worker began, the newest first.
    async fn attempts(&self, runner: &str) -> RustvelloResult<Vec<InvocationHistory>> {
        Ok(whole!(after => self.list_attempts(runner, after.as_ref(), size())))
    }

    /// The entries of all runs in a stretch of time.
    async fn history_in(
        &self,
        range: TimeRange,
        order: Order,
    ) -> RustvelloResult<Vec<InvocationHistory>> {
        Ok(whole!(after => self.history_page(range, after.as_ref(), size(), order)))
    }
}

impl<T: StateBackend + ?Sized> WholeState for T {}

/// The lists of the control backend, whole.
#[async_trait]
pub trait WholeControl: InvocationControlBackend {
    async fn get_parked_keys(
        &self,
        task: Option<&TaskId>,
    ) -> RustvelloResult<Vec<(TaskId, String)>> {
        Ok(whole!(after => self.parked_keys(task, after.as_ref(), size())))
    }

    async fn get_parked_invocations(
        &self,
        task: &TaskId,
        key: &str,
    ) -> RustvelloResult<Vec<ParkedInvocation>> {
        Ok(whole!(after => self.list_parked(task, key, after.as_ref(), size())))
    }

    async fn get_waiters(&self, on: &InvocationId) -> RustvelloResult<Vec<InvocationId>> {
        Ok(whole!(after => self.list_waiters(on, after.as_ref(), size())))
    }

    /// Who waited until now.
    async fn release_waiters(&self, on: &InvocationId) -> RustvelloResult<Vec<InvocationId>> {
        let waiters = self.get_waiters(on).await?;
        self.clear_waiters(on).await?;
        Ok(waiters)
    }

    /// The newest first.
    async fn runs(&self, filter: &RunFilter) -> RustvelloResult<Vec<InvocationId>> {
        let runs = whole!(after => self.list_runs(filter, after.as_ref(), size()));
        Ok(runs.into_iter().map(|run| run.invocation_id).collect())
    }

    async fn get_invocations_by_task(&self, task: &TaskId) -> RustvelloResult<Vec<InvocationId>> {
        self.runs(&RunFilter::of_task(task.clone())).await
    }

    async fn get_invocations_by_call(&self, call: &CallId) -> RustvelloResult<Vec<InvocationId>> {
        self.runs(&RunFilter::of_call(call.clone())).await
    }

    async fn get_invocations_by_status(
        &self,
        status: InvocationStatus,
        task: Option<&TaskId>,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.runs(&filter(task, &[status])).await
    }

    async fn count_invocations(
        &self,
        task: Option<&TaskId>,
        statuses: Option<&[InvocationStatus]>,
    ) -> RustvelloResult<usize> {
        let filter = filter(task, statuses.unwrap_or_default());
        let found = self.count_runs(&filter, 1_000_000).await?;
        Ok(usize::try_from(found.number()).unwrap_or(usize::MAX))
    }

    /// The runs of a task in one of these states, or with these arguments the first of
    /// them: the stores answer no more than that.
    async fn get_existing_invocations(
        &self,
        task: &TaskId,
        arguments: Option<&SerializedArguments>,
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Vec<InvocationId>> {
        if arguments.is_some() {
            let first = self.find_existing(task, arguments, statuses).await?;
            return Ok(first.into_iter().collect());
        }
        self.runs(&filter(Some(task), statuses)).await
    }

    async fn get_stale_pending_invocations(
        &self,
        seconds: u64,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.stale(InvocationStatus::Pending, seconds).await
    }

    async fn get_stale_running_invocations(
        &self,
        seconds: u64,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.stale(InvocationStatus::Running, seconds).await
    }

    async fn stale(
        &self,
        status: InvocationStatus,
        seconds: u64,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let older = Duration::from_secs(seconds);
        let runs = whole!(after => self.stale_runs(status, older, after.as_ref(), size()));
        Ok(runs.into_iter().map(|run| run.invocation_id).collect())
    }

    async fn get_active_runner_ids(&self, seconds: u64) -> RustvelloResult<Vec<RunnerId>> {
        let runners = self.get_active_runners(seconds, None).await?;
        Ok(runners.into_iter().map(|runner| runner.runner_id).collect())
    }

    async fn get_active_runners(
        &self,
        seconds: u64,
        can_run_atomic_service: Option<bool>,
    ) -> RustvelloResult<Vec<ActiveRunnerInfo>> {
        let filter = ActiveRunnerFilter {
            seen_within: Duration::from_secs(seconds),
            can_run_atomic_service,
        };
        Ok(whole!(after => self.list_active_runners(&filter, after.as_ref(), size())))
    }

    /// The last turn first.
    async fn get_atomic_service_timeline(&self) -> RustvelloResult<Vec<AtomicServiceExecution>> {
        Ok(whole!(after => self.service_turns(None, after.as_ref(), size())))
    }
}

impl<T: InvocationControlBackend + ?Sized> WholeControl for T {}

fn filter(task: Option<&TaskId>, statuses: &[InvocationStatus]) -> RunFilter {
    let of = task
        .cloned()
        .map_or_else(RunFilter::default, RunFilter::of_task);
    of.with_statuses(statuses)
}

/// The lists of a trigger store, whole.
#[async_trait]
pub trait WholeTriggers: TriggerStore {
    /// Those that are pending.
    async fn get_valid_conditions(&self) -> RustvelloResult<Vec<ValidCondition>> {
        let ids = whole!(after => self.satisfied_conditions(after.as_ref(), size()));
        let mut all = Vec::new();
        for id in &ids {
            all.extend(whole!(after => self.valid_conditions(id, after.as_deref(), size())));
        }
        Ok(all)
    }

    /// The last claimed first.
    async fn get_trigger_runs(&self) -> RustvelloResult<Vec<TriggerRunRecord>> {
        let every = TriggerRunFilter::default();
        Ok(whole!(after => self.list_trigger_runs(&every, after.as_ref(), size())))
    }

    /// The first claimed first.
    async fn get_pending_trigger_runs(&self) -> RustvelloResult<Vec<TriggerRunRecord>> {
        Ok(whole!(after => self.pending_trigger_runs(after.as_ref(), size())))
    }
}

impl<T: TriggerStore + ?Sized> WholeTriggers for T {}
