use std::collections::HashSet;
use std::ops::Bound;
use std::sync::Arc;

use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::OrchestratorQuery;
use rustvello_core::page::{Count, Page, PageSize, RunCursor, RunFilter, RunRow};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use super::{MemOrchestrator, OrchestratorState, NOT_STARTED};

impl OrchestratorState {
    /// The line of a list for one run, if it fits.
    fn row(&self, place: &RunCursor, filter: &RunFilter) -> Option<RunRow> {
        let run = self.invocations.get(place.id.as_str())?;
        let record = self.status_records.get(place.id.as_str())?;
        let fits = filter.task.as_ref().is_none_or(|task| *task == run.task_id)
            && filter.call.as_ref().is_none_or(|call| *call == run.call_id)
            && filter.takes(record.status);
        fits.then(|| RunRow {
            invocation_id: place.id.clone(),
            task_id: run.task_id.clone(),
            call_id: run.call_id.clone(),
            status: record.status,
            since: record.timestamp,
            runner_id: record.runner_id.clone(),
            submitted: place.submitted,
        })
    }

    /// The runs of a task, or those of them that were indexed with these arguments.
    fn candidates(
        &self,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
    ) -> HashSet<&Arc<str>> {
        let task_key = task_id.to_string();
        let Some(args) = cc_args else {
            // Task-level CC: all invocations for this task
            return self
                .task_invocations
                .get(&task_key)
                .map(|ids| ids.iter().collect())
                .unwrap_or_default();
        };
        // Arg-level CC: per-pair index of digests (sentinel for empty args)
        let mut pairs = args.cc_arg_pairs().into_iter().map(|(key, value)| {
            let pair = (task_key.clone(), key, value);
            self.cc_index.get(&pair)
        });
        let Some(Some(first)) = pairs.next() else {
            return HashSet::new();
        };
        let mut found: HashSet<&Arc<str>> = first.iter().collect();
        for ids in pairs {
            found.retain(|id| ids.is_some_and(|ids| ids.contains(*id)));
        }
        found
    }
}

impl MemOrchestrator {
    /// Runs somebody waits for with one of `statuses`, ordered by id, without
    /// those that wait themselves or are in the line of a rate limit.
    async fn waited_for(&self, statuses: &[InvocationStatus], limit: usize) -> Vec<InvocationId> {
        let state = self.state.lock().await;
        let mut ids: Vec<&Arc<str>> = state
            .waiters
            .keys()
            .filter(|id| state.is_waited_for(id, statuses))
            .collect();
        ids.sort_unstable();
        ids.into_iter()
            .take(limit)
            .map(|id| InvocationId::from_string(Arc::clone(id)))
            .collect()
    }
}

#[async_trait]
impl OrchestratorQuery for MemOrchestrator {
    async fn list_runs(
        &self,
        filter: &RunFilter,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<RunRow, RunCursor>> {
        let state = self.state.lock().await;
        let end = after.map_or(Bound::Unbounded, Bound::Excluded);
        let rows = state
            .by_submit
            .range::<RunCursor, _>((Bound::<&RunCursor>::Unbounded, end))
            .rev()
            .filter_map(|place| state.row(place, filter))
            .take(size.and_one())
            .collect();
        Ok(Page::of(rows, size, RunRow::cursor))
    }

    async fn count_runs(&self, filter: &RunFilter, most: u64) -> RustvelloResult<Count> {
        let state = self.state.lock().await;
        let enough = usize::try_from(most)
            .unwrap_or(usize::MAX)
            .saturating_add(1);
        let found = state
            .by_submit
            .iter()
            .filter_map(|place| state.row(place, filter))
            .take(enough)
            .count();
        Ok(Count::up_to(found as u64, most))
    }

    async fn count_by_status(
        &self,
        task: Option<&TaskId>,
        most: u64,
    ) -> RustvelloResult<Vec<(InvocationStatus, Count)>> {
        let filter = RunFilter {
            task: task.cloned(),
            ..RunFilter::default()
        };
        let state = self.state.lock().await;
        let mut found = vec![0; ALL_STATUSES.len()];
        for row in state
            .by_submit
            .iter()
            .filter_map(|at| state.row(at, &filter))
        {
            if let Some(at) = ALL_STATUSES.iter().position(|status| *status == row.status) {
                found[at] += 1;
            }
        }
        Ok(ALL_STATUSES
            .iter()
            .zip(found)
            .filter(|(_, found)| *found > 0)
            .map(|(status, found)| (*status, Count::up_to(found, most)))
            .collect())
    }

    async fn find_existing(
        &self,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Option<InvocationId>> {
        let filter = RunFilter::of_task(task_id.clone()).with_statuses(statuses);
        let state = self.state.lock().await;
        let first = state
            .candidates(task_id, cc_args)
            .into_iter()
            .filter_map(|id| {
                let run = state.invocations.get(id)?;
                let place = RunCursor::new(run.created_at, run.invocation_id.clone());
                state.row(&place, &filter)
            })
            .min_by_key(RunRow::cursor);
        Ok(first.map(|row| row.invocation_id))
    }

    async fn filter_by_status(
        &self,
        invocation_ids: &[InvocationId],
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Vec<InvocationId>> {
        let state = self.state.lock().await;
        let result: Vec<InvocationId> = invocation_ids
            .iter()
            .filter(|inv_id| {
                state
                    .status_records
                    .get(inv_id.as_str())
                    .is_some_and(|r| statuses.contains(&r.status))
            })
            .cloned()
            .collect();
        Ok(result)
    }

    async fn get_blocking_invocations(&self, max_num: usize) -> RustvelloResult<Vec<InvocationId>> {
        let statuses = [InvocationStatus::Registered, InvocationStatus::Rerouted];
        Ok(self.waited_for(&statuses, max_num).await)
    }

    async fn get_waited_for(&self, limit: usize) -> RustvelloResult<Vec<InvocationId>> {
        Ok(self.waited_for(&NOT_STARTED, limit).await)
    }

    async fn get_invocation_statuses(
        &self,
        invocation_ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, InvocationStatus)>> {
        let state = self.state.lock().await;
        Ok(invocation_ids
            .iter()
            .filter_map(|id| {
                let record = state.status_records.get(id.as_str())?;
                Some((id.clone(), record.status))
            })
            .collect())
    }
}
