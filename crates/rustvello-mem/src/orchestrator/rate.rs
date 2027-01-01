//! Rate limits in memory; the rules are in [`rustvello_core::rate`].
//!
//! The queue is another component, so the store takes the starts itself and
//! returns the runs to queue. The lines live beside the statuses, under one lock.

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::Mutex;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::claim_refused;
use rustvello_core::publication::PublicationRoute;
use rustvello_core::rate::{
    window_start_us, RateAnswer, RateCall, RateDecision, RateKey, RateLimitPage, RateLimitQuery,
    RateLimitStore, RateLimitView, RateRequest, RateRow, RateState, RateWait, RATE_CALL_LOST_AFTER,
    RATE_MAINTENANCE_BATCH, RATE_WINDOWS,
};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::rate::RatePolicy;

use super::OrchestratorState;

fn now_us() -> i64 {
    Utc::now().timestamp_micros()
}

fn time(us: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(us).unwrap_or(DateTime::<Utc>::MAX_UTC)
}

fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

/// Nothing when `us` is negative.
fn duration(us: i64) -> Duration {
    Duration::from_micros(u64::try_from(us).unwrap_or(0))
}

/// Task id as text, then the key: the order the contract asks for.
type KeyText = (String, String);

fn text(key: &RateKey) -> KeyText {
    (key.task_id.to_string(), key.key.clone())
}

/// The order in a line: higher priority first, then who joined first.
#[derive(Debug, Clone, Copy)]
struct Place {
    priority: f64,
    entry: u64,
}

impl Ord for Place {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .priority
            .total_cmp(&self.priority)
            .then(self.entry.cmp(&other.entry))
    }
}

impl PartialOrd for Place {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Place {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Place {}

struct Run {
    id: InvocationId,
    route: PublicationRoute,
    since: i64,
    /// Its not-before time; `None` while it waits.
    due: Option<i64>,
}

impl Run {
    fn call(&self, task_id: &TaskId, due: i64, now: i64) -> RateCall {
        RateCall::new(
            self.id.clone(),
            task_id.clone(),
            self.route.clone(),
            duration(due.saturating_sub(now)),
        )
    }
}

/// One key with its line.
struct Line {
    key: RateKey,
    label: String,
    policy: RatePolicy,
    next_at: i64,
    called: BTreeMap<Place, Run>,
    waiting: BTreeMap<Place, Run>,
}

impl Line {
    fn state(&self) -> RateState {
        RateState {
            next_at: self.next_at,
            called: u32::try_from(self.called.len()).unwrap_or(u32::MAX),
            waiting: self.waiting.len() as u64,
        }
    }

    fn set_policy(&mut self, policy: RatePolicy, now: i64) {
        self.policy = policy;
        self.next_at = self.state().cut(policy, now);
    }

    fn call_next(&mut self, now: i64) -> Vec<RateCall> {
        let mut calls = Vec::new();
        for due in self.state().next_calls(self.policy, now) {
            let Some((place, mut run)) = self.waiting.pop_first() else {
                break;
            };
            run.due = Some(due);
            calls.push(run.call(&self.key.task_id, due, now));
            self.called.insert(place, run);
        }
        calls
    }
}

/// Starts of one period.
struct Counted {
    starts: u64,
    expires_at: i64,
}

/// All limits of the app.
#[derive(Default)]
pub(crate) struct RateLines {
    keys: BTreeMap<KeyText, Line>,
    /// Where each run in a line stands.
    runs: HashMap<Arc<str>, (KeyText, Place)>,
    /// By start of the period. They outlive a forgotten key, for the chart.
    starts: HashMap<KeyText, BTreeMap<i64, Counted>>,
    next_entry: u64,
}

impl RateLines {
    pub(crate) fn has(&self, invocation_id: &str) -> bool {
        self.runs.contains_key(invocation_id)
    }

    /// Take a run out of its line without calling the next one, which a
    /// maintenance pass then does.
    pub(crate) fn remove(&mut self, invocation_id: &str) {
        self.take_out(invocation_id);
    }

    fn take_out(&mut self, invocation_id: &str) -> Option<&mut Line> {
        let (key, place) = self.runs.remove(invocation_id)?;
        let line = self.keys.get_mut(&key)?;
        if line.called.remove(&place).is_none() {
            line.waiting.remove(&place);
        }
        Some(line)
    }

    fn leave(&mut self, invocation_id: &InvocationId, now: i64) -> Vec<RateCall> {
        self.take_out(invocation_id.as_str())
            .map_or_else(Vec::new, |line| line.call_next(now))
    }

    /// The line of the request's key, with the limit the worker uses.
    fn line(&mut self, request: &RateRequest, now: i64) -> &mut Line {
        let line = self.keys.entry(text(&request.key)).or_insert_with(|| Line {
            key: request.key.clone(),
            label: request.label.clone(),
            policy: request.policy,
            next_at: 0,
            called: BTreeMap::new(),
            waiting: BTreeMap::new(),
        });
        line.set_policy(request.policy, now);
        line
    }

    fn join(
        &mut self,
        invocation_id: &InvocationId,
        request: &RateRequest,
        now: i64,
    ) -> Vec<RateCall> {
        let place = Place {
            // Adding zero makes -0.0 the same priority as 0.0.
            priority: request.route.priority + 0.0,
            entry: self.next_entry,
        };
        self.next_entry += 1;
        self.runs.insert(
            Arc::from(invocation_id.as_str()),
            (text(&request.key), place),
        );
        let line = self.line(request, now);
        line.waiting.insert(
            place,
            Run {
                id: invocation_id.clone(),
                route: request.route.clone(),
                since: now,
                due: None,
            },
        );
        line.call_next(now)
    }

    fn take_start(
        &mut self,
        invocation_id: &InvocationId,
        request: &RateRequest,
        now: i64,
    ) -> RateAnswer {
        let key = text(&request.key);
        let mut calls = Vec::new();
        let own = match self.runs.get(invocation_id.as_str()).cloned() {
            // The task's key changed since it joined: out of the old line.
            Some((other, _)) if other != key => {
                calls = self.leave(invocation_id, now);
                None
            }
            Some((_, place)) => Some(place),
            None => None,
        };
        let line = self.line(request, now);
        if own.is_some_and(|place| line.waiting.contains_key(&place)) {
            return RateAnswer::Wait { calls };
        }
        match line.state().decide(request.policy, now, own.is_some()) {
            RateDecision::Start { next_at } => {
                line.next_at = next_at;
                let waited = own
                    .and_then(|place| line.called.remove(&place))
                    .map(|run| duration(now.saturating_sub(run.since)));
                calls.extend(line.call_next(now));
                self.runs.remove(invocation_id.as_str());
                self.count_start(key, request.policy, now);
                RateAnswer::Start { waited, calls }
            }
            RateDecision::Wait { next_at, due } => {
                line.next_at = next_at;
                let Some(place) = own else {
                    calls.extend(self.join(invocation_id, request, now));
                    return RateAnswer::Wait { calls };
                };
                // Its queue entry is gone: it is called again, for its new time.
                if let Some(run) = line.called.get_mut(&place) {
                    run.due = Some(due);
                    calls.push(run.call(&line.key.task_id, due, now));
                }
                calls.extend(line.call_next(now));
                RateAnswer::Wait { calls }
            }
        }
    }

    fn count_start(&mut self, key: KeyText, policy: RatePolicy, now: i64) {
        let window = window_start_us(policy, now);
        let periods = self.starts.entry(key).or_default();
        if !periods.contains_key(&window) {
            periods.retain(|_, counted| counted.expires_at > now);
        }
        let kept = (RATE_WINDOWS as i64 + 1) * policy.window_us();
        periods
            .entry(window)
            .or_insert(Counted {
                starts: 0,
                expires_at: window + kept,
            })
            .starts += 1;
    }

    fn repair(
        &mut self,
        key: &RateKey,
        policy: Option<RatePolicy>,
        now: i64,
        can_start: impl Fn(&str) -> bool,
    ) -> Vec<RateCall> {
        let mut calls = Vec::new();
        let Some(line) = self.keys.get_mut(&text(key)) else {
            return calls;
        };
        let Some(policy) = policy else {
            for _ in 0..RATE_MAINTENANCE_BATCH {
                let next = line.called.pop_first();
                let Some((_, run)) = next.or_else(|| line.waiting.pop_first()) else {
                    break;
                };
                self.runs.remove(run.id.as_str());
                calls.push(run.call(&line.key.task_id, now, now));
            }
            return calls;
        };

        // Only the front of a long line, the part that is called next.
        let front = line.waiting.iter().take(RATE_MAINTENANCE_BATCH);
        let ended: Vec<Place> = line
            .called
            .iter()
            .chain(front)
            .filter(|(_, run)| !can_start(run.id.as_str()))
            .map(|(place, _)| *place)
            .collect();
        for place in ended {
            let called = line.called.remove(&place);
            if let Some(run) = called.or_else(|| line.waiting.remove(&place)) {
                self.runs.remove(run.id.as_str());
            }
        }

        line.set_policy(policy, now);
        let state = line.state();
        let mut called: Vec<&mut Run> = line.called.values_mut().collect();
        called.sort_by_key(|run| run.due);
        for (ahead, run) in (0..).zip(called) {
            let due = state.due(policy, now, ahead);
            // Later than its place in the line, or its queue entry got lost.
            let again = run.due.is_none_or(|at| {
                at > due || at.saturating_add(micros(RATE_CALL_LOST_AFTER)) <= now
            });
            if again {
                run.due = Some(due);
                calls.push(run.call(&line.key.task_id, due, now));
            }
        }
        calls.extend(line.call_next(now));
        calls
    }

    fn forget_idle(&mut self, before: i64, limit: usize, now: i64) -> usize {
        let idle: Vec<KeyText> = self
            .keys
            .iter()
            .filter(|(_, line)| line.state().line() == 0 && line.next_at <= before)
            .take(limit)
            .map(|(key, _)| key.clone())
            .collect();
        for key in &idle {
            self.keys.remove(key);
        }
        let mut expired = 0;
        self.starts.retain(|_, periods| {
            periods.retain(|_, counted| {
                let keep = counted.expires_at > now || expired >= limit;
                expired += usize::from(!keep);
                keep
            });
            !periods.is_empty()
        });
        idle.len() + expired
    }

    fn view(&self, key: &KeyText, line: &Line, now: i64, with_starts: bool) -> RateLimitView {
        let counted = self.starts.get(key).map_or_else(Vec::new, |periods| {
            periods
                .iter()
                .map(|(window, counted)| (*window, counted.starts))
                .collect()
        });
        let row = RateRow {
            key: line.key.clone(),
            label: line.label.clone(),
            policy: line.policy,
            state: line.state(),
            counted,
        };
        RateLimitView::new(row, now, with_starts)
    }

    fn wait(&self, invocation_id: &InvocationId) -> Option<RateWait> {
        let (key, place) = self.runs.get(invocation_id.as_str())?;
        let line = self.keys.get(key)?;
        let run = line.called.get(place).or_else(|| line.waiting.get(place))?;
        let wait = RateWait::new(
            invocation_id.clone(),
            line.key.clone(),
            line.policy,
            time(run.since),
            run.due.map(time),
        );
        Some(wait.with_label(line.label.as_str()))
    }
}

/// The store of a [`MemOrchestrator`](super::MemOrchestrator), on its state.
pub(super) struct MemRateLimits {
    state: Arc<Mutex<OrchestratorState>>,
}

impl MemRateLimits {
    pub(super) fn new(state: Arc<Mutex<OrchestratorState>>) -> Self {
        Self { state }
    }
}

#[async_trait]
impl RateLimitStore for MemRateLimits {
    async fn join_line(
        &self,
        invocation_id: &InvocationId,
        request: &RateRequest,
    ) -> RustvelloResult<Vec<RateCall>> {
        let mut state = self.state.lock().await;
        if state.rates.has(invocation_id.as_str()) {
            return Ok(Vec::new());
        }
        Ok(state.rates.join(invocation_id, request, now_us()))
    }

    /// Refuses a run that another worker has or that ended, so a second queue
    /// entry wastes no start.
    async fn take_start(
        &self,
        invocation_id: &InvocationId,
        request: &RateRequest,
    ) -> RustvelloResult<RateAnswer> {
        let mut state = self.state.lock().await;
        if let Some(record) = state.status_records.get(invocation_id.as_str()) {
            if !record.status.is_available_for_run() {
                return Err(claim_refused(invocation_id, record.status));
            }
        }
        Ok(state.rates.take_start(invocation_id, request, now_us()))
    }

    async fn leave_line(&self, invocation_id: &InvocationId) -> RustvelloResult<Vec<RateCall>> {
        let mut state = self.state.lock().await;
        Ok(state.rates.leave(invocation_id, now_us()))
    }

    async fn lines(&self, after: Option<&RateKey>, limit: usize) -> RustvelloResult<Vec<RateKey>> {
        let after = after.map(text);
        let state = self.state.lock().await;
        Ok(state
            .rates
            .keys
            .iter()
            .filter(|(key, line)| {
                line.state().line() > 0 && after.as_ref().is_none_or(|after| *key > after)
            })
            .take(limit)
            .map(|(_, line)| line.key.clone())
            .collect())
    }

    async fn repair_line(
        &self,
        key: &RateKey,
        policy: Option<RatePolicy>,
    ) -> RustvelloResult<Vec<RateCall>> {
        let mut state = self.state.lock().await;
        let OrchestratorState {
            rates,
            status_records,
            ..
        } = &mut *state;
        let can_start = |id: &str| {
            status_records
                .get(id)
                .is_some_and(|record| record.status.is_available_for_run())
        };
        Ok(rates.repair(key, policy, now_us(), can_start))
    }

    async fn forget_idle(&self, idle: Duration, limit: usize) -> RustvelloResult<usize> {
        let mut state = self.state.lock().await;
        let now = now_us();
        let before = now.saturating_sub(micros(idle));
        Ok(state.rates.forget_idle(before, limit, now))
    }

    async fn list_rate_limits(&self, query: &RateLimitQuery) -> RustvelloResult<RateLimitPage> {
        let task = query.task_id.as_ref().map(ToString::to_string);
        let size = query.page_size();
        let state = self.state.lock().await;
        let rates = &state.rates;
        let mut keys: Vec<(&KeyText, &Line)> = rates
            .keys
            .iter()
            .filter(|((of, _), _)| task.as_ref().is_none_or(|task| task == of))
            .collect();
        // Stable, so equal lines stay in the order of their keys.
        keys.sort_by_key(|(_, line)| Reverse(line.state().line()));
        let now = now_us();
        let views = keys
            .into_iter()
            .skip(query.offset)
            .take(size + 1)
            .map(|(key, line)| rates.view(key, line, now, false))
            .collect();
        Ok(RateLimitPage::new(views, size))
    }

    async fn get_rate_limit(&self, key: &RateKey) -> RustvelloResult<Option<RateLimitView>> {
        let key = text(key);
        let state = self.state.lock().await;
        let rates = &state.rates;
        Ok(rates
            .keys
            .get(&key)
            .map(|line| rates.view(&key, line, now_us(), true)))
    }

    async fn rate_waits(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<RateWait>> {
        let state = self.state.lock().await;
        Ok(ids.iter().filter_map(|id| state.rates.wait(id)).collect())
    }

    async fn waiting_by_task(&self, limit: usize) -> RustvelloResult<Vec<(TaskId, u64)>> {
        let state = self.state.lock().await;
        let mut tasks: BTreeMap<&str, (TaskId, u64)> = BTreeMap::new();
        for ((task, _), line) in &state.rates.keys {
            let runs = line.state().line();
            if runs > 0 {
                tasks
                    .entry(task)
                    .or_insert_with(|| (line.key.task_id.clone(), 0))
                    .1 += runs;
            }
        }
        let mut tasks: Vec<_> = tasks.into_values().collect();
        tasks.sort_by_key(|(_, runs)| Reverse(*runs));
        tasks.truncate(limit);
        Ok(tasks)
    }

    async fn age_for_testing(&self, key: &RateKey, by: Duration) -> RustvelloResult<()> {
        let by = micros(by);
        let mut state = self.state.lock().await;
        if let Some(line) = state.rates.keys.get_mut(&text(key)) {
            line.next_at -= by;
            for run in line.called.values_mut().chain(line.waiting.values_mut()) {
                run.since -= by;
                run.due = run.due.map(|due| due - by);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rustvello_core::error::RustvelloError;
    use rustvello_core::orchestrator::OrchestratorStatus;
    use rustvello_core::rate::RATE_IDLE;
    use rustvello_proto::call::{CallDTO, SerializedArguments};
    use rustvello_proto::identifiers::RunnerId;
    use rustvello_proto::status::InvocationStatus;

    use super::*;
    use crate::orchestrator::MemOrchestrator;

    /// One an hour, so nothing gets due during a test.
    fn hourly(key: &str) -> RateRequest {
        RateRequest::new(
            RateKey::new(TaskId::new("test", "limited"), key),
            "",
            RatePolicy::new("1/h".parse().unwrap(), Some(1)).unwrap(),
            PublicationRoute {
                queue: "default".into(),
                priority: 0.0,
            },
        )
    }

    /// Runs in the line of `request`.
    async fn submit(
        orchestrator: &MemOrchestrator,
        request: &RateRequest,
        count: usize,
    ) -> Vec<InvocationId> {
        let store = orchestrator.rate_limits().unwrap();
        let call = CallDTO::new(request.key.task_id.clone(), SerializedArguments::new());
        let mut ids = Vec::new();
        for _ in 0..count {
            let id = orchestrator.register_invocation(&call).await.unwrap();
            store.join_line(&id, request).await.unwrap();
            ids.push(id);
        }
        ids
    }

    fn called(calls: &[RateCall]) -> Vec<&InvocationId> {
        calls.iter().map(|call| &call.invocation_id).collect()
    }

    /// Runs whose task got other key arguments leave the old line, which goes on.
    #[tokio::test]
    async fn a_changed_key_moves_the_run_to_its_new_line() {
        let orchestrator = MemOrchestrator::new();
        let store = orchestrator.rate_limits().unwrap();
        let (old, new) = (hourly("old"), hourly("new"));
        let ids = submit(&orchestrator, &old, 2).await;
        match store.take_start(&ids[0], &new).await.unwrap() {
            RateAnswer::Start { waited, calls } => {
                assert_eq!(waited, None, "it did not wait in the new line");
                assert_eq!(called(&calls), [&ids[1]], "next in the old line");
            }
            answer => panic!("the new key is free: {answer:?}"),
        }
        match store.take_start(&ids[1], &new).await.unwrap() {
            RateAnswer::Wait { calls } => assert_eq!(called(&calls), [&ids[1]]),
            answer => panic!("the new key has no start left: {answer:?}"),
        }
        assert_eq!(store.lines(None, 10).await.unwrap(), [new.key]);
    }

    /// A second queue entry of a run that started spends nothing.
    #[tokio::test]
    async fn a_run_that_started_takes_no_other_start() {
        let orchestrator = MemOrchestrator::new();
        let store = orchestrator.rate_limits().unwrap();
        let request = hourly("");
        let id = submit(&orchestrator, &request, 1).await.remove(0);
        store.take_start(&id, &request).await.unwrap();
        orchestrator
            .set_invocation_status(&id, InvocationStatus::Pending, Some(&RunnerId::new()))
            .await
            .unwrap();
        assert!(matches!(
            store.take_start(&id, &request).await,
            Err(RustvelloError::InvalidStatusTransition { .. })
        ));
        assert!(store.lines(None, 10).await.unwrap().is_empty());
    }

    /// The chart shows 60 periods; a key is forgotten after one quiet hour.
    #[tokio::test]
    async fn counted_starts_outlive_a_forgotten_key() {
        let orchestrator = MemOrchestrator::new();
        let store = orchestrator.rate_limits().unwrap();
        let request = hourly("");
        for _ in 0..2 {
            let id = submit(&orchestrator, &request, 1).await.remove(0);
            store.take_start(&id, &request).await.unwrap();
            store
                .age_for_testing(&request.key, 3 * RATE_IDLE)
                .await
                .unwrap();
            assert_eq!(store.forget_idle(RATE_IDLE, 10).await.unwrap(), 1);
            assert!(store.get_rate_limit(&request.key).await.unwrap().is_none());
        }
        submit(&orchestrator, &request, 1).await;
        let view = store.get_rate_limit(&request.key).await.unwrap().unwrap();
        let starts: u64 = view.starts.iter().map(|window| window.starts).sum();
        assert_eq!(starts, 2);
    }

    /// A worker that runs for months must not keep the count of every second.
    #[test]
    fn counted_starts_do_not_pile_up() {
        let policy = RatePolicy::new("10/s".parse().unwrap(), None).unwrap();
        let mut rates = RateLines::default();
        for second in 0..1_000 {
            rates.count_start(
                (String::new(), String::new()),
                policy,
                second * policy.window_us(),
            );
        }
        let kept = rates.starts.values().next().unwrap().len();
        assert!((RATE_WINDOWS..=RATE_WINDOWS + 2).contains(&kept), "{kept}");
    }

    #[tokio::test]
    async fn a_purge_leaves_no_line() {
        let orchestrator = MemOrchestrator::new();
        let store = orchestrator.rate_limits().unwrap();
        let request = hourly("");
        let ids = submit(&orchestrator, &request, 3).await;
        orchestrator.remove_invocation(&ids[0]).await.unwrap();
        let waits = store.rate_waits(&ids).await.unwrap();
        assert_eq!(waits.len(), 2);
        let calls = store
            .repair_line(&request.key, Some(request.policy))
            .await
            .unwrap();
        assert_eq!(called(&calls), [&ids[1]], "maintenance calls the next");

        orchestrator.purge().await.unwrap();
        assert!(store.rate_waits(&ids).await.unwrap().is_empty());
        assert!(store.get_rate_limit(&request.key).await.unwrap().is_none());
    }
}
