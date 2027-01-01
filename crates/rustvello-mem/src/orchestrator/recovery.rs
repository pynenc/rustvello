use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{
    page_of_turns, ActiveRunnerInfo, AtomicServiceExecution, OrchestratorRecovery,
};
use rustvello_core::page::{
    ActiveRunnerFilter, Order, Page, PageSize, SinceCursor, StaleRun, TurnCursor,
};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::{MemOrchestrator, OrchestratorState};

/// The time that was `ago` before now.
fn before(ago: Duration) -> DateTime<Utc> {
    chrono::Duration::from_std(ago)
        .ok()
        .and_then(|ago| Utc::now().checked_sub_signed(ago))
        .unwrap_or(DateTime::<Utc>::MIN_UTC)
}

/// The older methods count whole seconds: `0` still takes what is half a second old.
fn whole_seconds(timeout_seconds: u64) -> Duration {
    Duration::from_secs(timeout_seconds.saturating_add(1))
}

impl OrchestratorState {
    fn sign_of_life(&mut self, runner_id: &RunnerId, can_run_atomic_service: bool) {
        let id: Arc<str> = Arc::from(runner_id.as_str());
        let now = Utc::now();
        self.heartbeats.insert(Arc::clone(&id), now);
        self.runner_created.entry(Arc::clone(&id)).or_insert(now);
        self.runner_atomic_eligible
            .insert(id, can_run_atomic_service);
    }

    /// Whether nobody works on a run any more: see `stale_runs` for the rules.
    fn is_stale(&self, record: &InvocationStatusRecord, before: DateTime<Utc>) -> bool {
        let seen = match (record.status, &record.runner_id) {
            (InvocationStatus::Running, Some(runner)) => self.heartbeats.get(runner.as_str()),
            _ => None,
        };
        *seen.unwrap_or(&record.timestamp) < before
    }

    fn is_atomic(&self, runner_id: &str) -> bool {
        self.runner_atomic_eligible
            .get(runner_id)
            .copied()
            .unwrap_or(false)
    }

    /// The runners with a sign of life since `since`, in any order.
    fn active(
        &self,
        since: DateTime<Utc>,
        can_run_atomic_service: Option<bool>,
    ) -> impl Iterator<Item = ActiveRunnerInfo> + '_ {
        self.heartbeats
            .iter()
            .filter(move |(id, seen)| {
                **seen >= since
                    && can_run_atomic_service.is_none_or(|wanted| self.is_atomic(id) == wanted)
            })
            .map(move |(id, seen)| self.worker(id, *seen))
    }

    fn worker(&self, id: &Arc<str>, seen: DateTime<Utc>) -> ActiveRunnerInfo {
        ActiveRunnerInfo {
            runner_id: RunnerId::from_string(Arc::clone(id)),
            creation_time: self.runner_created.get(id).copied().unwrap_or(seen),
            last_heartbeat: seen,
            can_run_atomic_service: self.is_atomic(id),
            last_service_start: self.runner_last_service_start.get(id).copied(),
            last_service_end: self.runner_last_service_end.get(id).copied(),
        }
    }
}

#[async_trait]
impl OrchestratorRecovery for MemOrchestrator {
    async fn register_heartbeat(
        &self,
        runner_id: &RunnerId,
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        self.register_heartbeats(std::slice::from_ref(runner_id), can_run_atomic_service)
            .await
    }

    async fn register_heartbeats(
        &self,
        runner_ids: &[RunnerId],
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        for runner_id in runner_ids {
            state.sign_of_life(runner_id, can_run_atomic_service);
        }
        Ok(())
    }

    async fn leave(&self, runner_ids: &[RunnerId]) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        for runner_id in runner_ids {
            state.forget_runner(runner_id.as_str());
        }
        Ok(())
    }

    /// The contexts are in the state backend, which this store does not know: they
    /// stay until the process ends.
    async fn forget_runners(&self, older: Duration, most: usize) -> RustvelloResult<usize> {
        let before = before(older);
        let mut state = self.state.lock().await;
        let named: HashSet<&str> = state
            .status_records
            .values()
            .filter_map(|record| record.runner_id.as_ref().map(RunnerId::as_str))
            .collect();
        let mut gone: Vec<(DateTime<Utc>, Arc<str>)> = state
            .heartbeats
            .iter()
            .filter(|(id, seen)| **seen < before && !named.contains::<str>(id))
            .map(|(id, seen)| (*seen, Arc::clone(id)))
            .collect();
        gone.sort_unstable();
        gone.truncate(most);
        for (_, id) in &gone {
            state.forget_runner(id);
        }
        Ok(gone.len())
    }

    async fn take_turn(
        &self,
        service: &str,
        runner_id: &RunnerId,
        hold: Duration,
    ) -> RustvelloResult<bool> {
        let mut state = self.state.lock().await;
        let now = tokio::time::Instant::now();
        let held = state.turns.get(service);
        if held.is_some_and(|(holder, until)| **holder != *runner_id.as_str() && *until > now) {
            return Ok(false);
        }
        let turn = (Arc::from(runner_id.as_str()), now + hold);
        state.turns.insert(service.to_owned(), turn);
        Ok(true)
    }

    async fn stale_runs(
        &self,
        status: InvocationStatus,
        older: Duration,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<StaleRun, SinceCursor>> {
        let before = before(older);
        let state = self.state.lock().await;
        let stale = state
            .status_records
            .iter()
            .filter(|(_, record)| record.status == status && state.is_stale(record, before))
            .map(|(id, record)| StaleRun {
                invocation_id: InvocationId::from_string(Arc::clone(id)),
                since: record.timestamp,
            });
        let place = StaleRun::cursor;
        Ok(Page::pick(stale, after, size, Order::OldestFirst, place))
    }

    async fn list_active_runners(
        &self,
        filter: &ActiveRunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ActiveRunnerInfo, RunnerId>> {
        let since = before(filter.seen_within);
        let state = self.state.lock().await;
        let runners = state.active(since, filter.can_run_atomic_service);
        let id = |runner: &ActiveRunnerInfo| runner.runner_id.clone();
        Ok(Page::pick(runners, after, size, Order::OldestFirst, id))
    }

    async fn signs_of_life(
        &self,
        runner_ids: &[RunnerId],
    ) -> RustvelloResult<Vec<ActiveRunnerInfo>> {
        let state = self.state.lock().await;
        let records = runner_ids
            .iter()
            .filter_map(|id| state.heartbeats.get_key_value(id.as_str()))
            .map(|(id, seen)| state.worker(id, *seen));
        Ok(records.collect())
    }

    async fn count_active_runners(&self, timeout_seconds: u64) -> RustvelloResult<Option<usize>> {
        let since = before(whole_seconds(timeout_seconds));
        let state = self.state.lock().await;
        let active = state.active(since, Some(true)).count();
        Ok(Some(active))
    }

    async fn record_atomic_service_execution(
        &self,
        runner_id: &RunnerId,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        let id: Arc<str> = Arc::from(runner_id.as_str());
        state
            .runner_last_service_start
            .insert(Arc::clone(&id), start);
        state.runner_last_service_end.insert(Arc::clone(&id), end);
        state.atomic_timeline.push(AtomicServiceExecution {
            runner_id: id.to_string(),
            start,
            end,
        });
        // Keep only the 200 most recent entries
        let len = state.atomic_timeline.len();
        if len > 200 {
            state.atomic_timeline.drain(0..len - 200);
        }
        Ok(())
    }

    async fn service_turns(
        &self,
        runner_id: Option<&RunnerId>,
        after: Option<&TurnCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<AtomicServiceExecution, TurnCursor>> {
        let state = self.state.lock().await;
        let turns = state.atomic_timeline.iter().cloned();
        Ok(page_of_turns(turns, runner_id, after, size))
    }
}
