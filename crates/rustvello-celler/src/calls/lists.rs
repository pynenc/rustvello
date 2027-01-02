//! Questions about many runs: their statuses, waits and places. The lists by task,
//! status and call are in `pages.rs`.
//!
//! A list of any length comes in slices, each a call of its own. A run that changes
//! between two slices can be missing, as in any list of a store that is at work.

use std::collections::HashMap;
use std::ops::Bound;

use async_trait::async_trait;
use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::OrchestratorQuery;
use rustvello_core::page::{Count, PageSize, RunCursor, RunFilter, RunRow};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;

use crate::call;
use crate::call::{Entry as Listed, Reply};
use crate::calls::broker::SLICE;
use crate::calls::cold;
use crate::calls::status::CellerOrchestrator;
use crate::id::Id;
use crate::rows::Stat;
use crate::tx::Tx;

pub(crate) const CALLS: &[Listed] = &[Listed::of::<StatusesOf>(), Listed::of::<WaitedFor>()];

/// Most ids of one question for statuses.
pub(crate) const STATUS_BLOCK: usize = 500;

/// Most index entries that one call steps over.
const STEPS: usize = 10_000;

/// A slice of a list, and the key to go on after.
pub(crate) type Page<K> = (Vec<InvocationId>, Option<K>);

// ---------------------------------------------------------------------------
// The calls
// ---------------------------------------------------------------------------

/// Where a walk by id begins.
fn after<K>(first: K, after: Option<&InvocationId>, key: impl FnOnce(Id) -> K) -> Bound<K> {
    after.map_or(Bound::Included(first), |id| {
        Bound::Excluded(key(Id::from(id)))
    })
}

call! {
    /// The statuses of these runs; unknown ones are left out.
    Read StatusesOf { runs: Vec<InvocationId> } -> Statuses = statuses_of
}

type Statuses = Vec<(InvocationId, InvocationStatus)>;

fn statuses_of(call: &StatusesOf, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Statuses>> {
    let mut known = Vec::with_capacity(call.runs.len());
    let mut missing = Vec::new();
    for run in &call.runs {
        let id = Id::from(run);
        match tx.get::<Stat>(&id) {
            Some(stat) => known.push((run.clone(), stat.status.status())),
            None => missing.push(id),
        }
    }
    if missing.is_empty() {
        return Ok(Reply::Now(known));
    }
    Ok(cold::stats(tx, missing, move |found| {
        known.extend(
            found
                .iter()
                .map(|stat| (stat.id.run(), stat.status.status())),
        );
        Ok(known)
    }))
}

call! {
    /// Runs somebody waits for and a worker could take, ordered by id, without
    /// those that wait themselves or are in the line of a rate limit. Every idle
    /// worker asks: runs that a limit holds back are not even stepped over.
    Read WaitedFor {
        /// Those in `Retry` too.
        retries: bool,
        after: Option<InvocationId>,
        limit: usize,
    } -> Page<InvocationId> = waited_for
}

fn waited_for(call: &WaitedFor, tx: &mut Tx<'_>) -> RustvelloResult<Page<InvocationId>> {
    let app = tx.app();
    let work = &app.index().work;
    let mut runs = Vec::new();
    let from = after(Id::first(), call.after.as_ref(), |id| id);
    let all = work.wanted.range((from, Bound::Unbounded));
    for (step, run) in all.enumerate() {
        let could_run = |stat: &Stat| match stat.status.status() {
            InvocationStatus::Registered | InvocationStatus::Rerouted => true,
            InvocationStatus::Retry => call.retries,
            _ => false,
        };
        let waits = || {
            let mut on = work.waits_of.range((run.clone(), Id::first())..);
            on.next().is_some_and(|(waiter, _)| waiter == run)
        };
        if app.get::<Stat>(run).as_ref().is_some_and(could_run) && !waits() {
            runs.push(run.run());
        }
        if runs.len() == call.limit.min(SLICE) || step + 1 == STEPS {
            return Ok((runs, Some(run.run())));
        }
    }
    Ok((runs, None))
}

// ---------------------------------------------------------------------------
// The adapter
// ---------------------------------------------------------------------------

impl CellerOrchestrator {
    async fn waited(&self, retries: bool, limit: usize) -> RustvelloResult<Vec<InvocationId>> {
        let (mut runs, mut after) = (Vec::new(), None);
        while runs.len() < limit {
            let limit = limit - runs.len();
            let call = WaitedFor {
                retries,
                after,
                limit,
            };
            let (more, next) = self.link.call(call).await?;
            runs.extend(more);
            after = next;
            if after.is_none() {
                break;
            }
        }
        Ok(runs)
    }
}

#[async_trait]
impl OrchestratorQuery for CellerOrchestrator {
    async fn list_runs(
        &self,
        filter: &RunFilter,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<rustvello_core::page::Page<RunRow, RunCursor>> {
        self.page_of_runs(filter, after, size).await
    }

    async fn count_runs(&self, filter: &RunFilter, most: u64) -> RustvelloResult<Count> {
        self.how_many_runs(filter, most).await
    }

    async fn count_by_status(
        &self,
        task: Option<&TaskId>,
        most: u64,
    ) -> RustvelloResult<Vec<(InvocationStatus, Count)>> {
        self.how_many_by_status(task, most).await
    }

    async fn find_existing(
        &self,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Option<InvocationId>> {
        self.first_existing(task_id, cc_args, statuses).await
    }

    async fn filter_by_status(
        &self,
        invocation_ids: &[InvocationId],
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Vec<InvocationId>> {
        let known = self.get_invocation_statuses(invocation_ids).await?;
        let known: HashMap<InvocationId, InvocationStatus> = known.into_iter().collect();
        let is_wanted = |run: &&InvocationId| {
            let status = known.get(*run);
            status.is_some_and(|status| statuses.contains(status))
        };
        Ok(invocation_ids.iter().filter(is_wanted).cloned().collect())
    }

    async fn get_blocking_invocations(&self, max_num: usize) -> RustvelloResult<Vec<InvocationId>> {
        self.waited(false, max_num).await
    }

    async fn get_waited_for(&self, limit: usize) -> RustvelloResult<Vec<InvocationId>> {
        self.waited(true, limit).await
    }

    async fn get_invocation_statuses(
        &self,
        invocation_ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, InvocationStatus)>> {
        let mut statuses = Vec::with_capacity(invocation_ids.len());
        for block in invocation_ids.chunks(STATUS_BLOCK) {
            let runs = block.to_vec();
            statuses.extend(self.link.call(StatusesOf { runs }).await?);
        }
        Ok(statuses)
    }
}
