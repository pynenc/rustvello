//! In-memory trigger store implementation.

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use tokio::sync::Mutex;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{
    EventCursor, EventFilter, Order, Page, PageSize, TriggerRunCursor, TriggerRunFilter,
};
use rustvello_core::trigger::{ReportNote, TriggerStore};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::trigger::{
    ConditionId, EventRecord, TriggerCondition, TriggerDefinitionDTO, TriggerDefinitionId,
    TriggerRunId, TriggerRunRecord, ValidCondition,
};

struct TriggerState {
    conditions: HashMap<String, TriggerCondition>,
    /// source_task_id -> list of condition IDs
    source_task_conditions: HashMap<String, Vec<ConditionId>>,
    /// event_code -> list of condition IDs
    event_conditions: HashMap<String, Vec<ConditionId>>,
    /// condition IDs of cron conditions
    cron_condition_ids: Vec<ConditionId>,
    triggers: HashMap<String, TriggerDefinitionDTO>,
    /// condition_id -> list of trigger IDs
    condition_triggers: HashMap<String, Vec<TriggerDefinitionId>>,
    /// By condition, then id. No map in here is empty.
    valid_conditions: BTreeMap<ConditionId, BTreeMap<String, ValidCondition>>,
    /// Id of each pending valid condition -> the condition it is of.
    condition_of: HashMap<String, ConditionId>,
    /// Ids of consumed conditions: recording one again changes nothing.
    consumed_conditions: HashMap<String, DateTime<Utc>>,
    report_notes: HashMap<String, ReportNote>,
    cron_executions: HashMap<String, DateTime<Utc>>,
    trigger_run_claims: HashMap<String, DateTime<Utc>>,
    events: HashMap<String, EventRecord>,
    trigger_runs: HashMap<String, TriggerRunRecord>,
}

impl TriggerState {
    fn consume(&mut self, ids: &[String]) {
        let now = Utc::now();
        for id in ids {
            let Some(condition) = self.condition_of.remove(id) else {
                continue;
            };
            if let Some(pending) = self.valid_conditions.get_mut(&condition) {
                pending.remove(id);
                if pending.is_empty() {
                    self.valid_conditions.remove(&condition);
                }
            }
            self.consumed_conditions.insert(id.clone(), now);
        }
    }
}

/// The ids of the oldest ones, at most `limit`.
fn oldest<'a>(all: impl Iterator<Item = (DateTime<Utc>, &'a String)>, limit: usize) -> Vec<String> {
    let mut all: Vec<_> = all.collect();
    all.sort_unstable();
    let ids = all.into_iter().take(limit);
    ids.map(|(_, id)| id.clone()).collect()
}

fn event_fits(filter: &EventFilter, event: &EventRecord) -> bool {
    let is = |wanted: Option<bool>, found: bool| wanted.is_none_or(|wanted| wanted == found);
    let code = filter.event_code.as_ref();
    let by = filter.emitted_by.as_ref();
    code.is_none_or(|code| *code == event.event_code)
        && by.is_none_or(|id| event.emitted_by_invocation_id.as_ref() == Some(id))
        && filter.start.is_none_or(|start| event.timestamp >= start)
        && filter.end.is_none_or(|end| event.timestamp <= end)
        && is(filter.matched, event.is_matched())
        && is(filter.triggered, event.is_triggered())
}

fn run_fits(filter: &TriggerRunFilter, run: &TriggerRunRecord) -> bool {
    let event = filter.event_id.as_deref();
    let source = filter.source.as_ref();
    let started = filter.started.as_ref();
    event.is_none_or(|id| run.event_ids().contains(&id))
        && source.is_none_or(|id| run.source_invocation_ids().contains(&id))
        && started.is_none_or(|id| run.triggered_invocation_id.as_ref() == Some(id))
        && filter.start.is_none_or(|start| run.claimed_at >= start)
        && filter.end.is_none_or(|end| run.claimed_at <= end)
}

fn place_of_run(run: &&TriggerRunRecord) -> TriggerRunCursor {
    TriggerRunCursor::new(run.claimed_at, run.trigger_run_id.clone())
}

/// In-memory trigger store for testing and development. Lists, counts and the search for
/// old lines look at all that is stored: it is not meant for many of them.
pub struct MemTriggerStore {
    state: Mutex<TriggerState>,
}

impl MemTriggerStore {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(TriggerState {
                conditions: HashMap::new(),
                source_task_conditions: HashMap::new(),
                event_conditions: HashMap::new(),
                cron_condition_ids: Vec::new(),
                triggers: HashMap::new(),
                condition_triggers: HashMap::new(),
                valid_conditions: BTreeMap::new(),
                condition_of: HashMap::new(),
                consumed_conditions: HashMap::new(),
                report_notes: HashMap::new(),
                cron_executions: HashMap::new(),
                trigger_run_claims: HashMap::new(),
                events: HashMap::new(),
                trigger_runs: HashMap::new(),
            }),
        }
    }
}

impl Default for MemTriggerStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl TriggerStore for MemTriggerStore {
    async fn register_condition(
        &self,
        condition: &TriggerCondition,
    ) -> RustvelloResult<ConditionId> {
        let cond_id = condition.condition_id();
        let mut state = self.state.lock().await;

        state
            .conditions
            .insert(cond_id.as_str().to_owned(), condition.clone());

        // Index by source task IDs
        for task_id in condition.source_task_ids() {
            let vec = state
                .source_task_conditions
                .entry(task_id.to_string())
                .or_default();
            if !vec.contains(&cond_id) {
                vec.push(cond_id.clone());
            }
        }

        // Index by event code
        if let TriggerCondition::Event(evt) = condition {
            let vec = state
                .event_conditions
                .entry(evt.event_code.clone())
                .or_default();
            if !vec.contains(&cond_id) {
                vec.push(cond_id.clone());
            }
        }

        // Track cron conditions
        if matches!(condition, TriggerCondition::Cron(_))
            && !state.cron_condition_ids.contains(&cond_id)
        {
            state.cron_condition_ids.push(cond_id.clone());
        }

        Ok(cond_id)
    }

    async fn get_condition(&self, id: &ConditionId) -> RustvelloResult<Option<TriggerCondition>> {
        let state = self.state.lock().await;
        Ok(state.conditions.get(id.as_str()).cloned())
    }

    async fn get_conditions_for_task(
        &self,
        task_id: &TaskId,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let state = self.state.lock().await;
        let key = task_id.to_string();
        let cond_ids = state.source_task_conditions.get(&key);

        let mut result = Vec::new();
        if let Some(ids) = cond_ids {
            for cid in ids {
                if let Some(cond) = state.conditions.get(cid.as_str()) {
                    result.push((cid.clone(), cond.clone()));
                }
            }
        }
        Ok(result)
    }

    async fn get_cron_conditions(&self) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let state = self.state.lock().await;
        let mut result = Vec::new();
        for cid in &state.cron_condition_ids {
            if let Some(cond) = state.conditions.get(cid.as_str()) {
                result.push((cid.clone(), cond.clone()));
            }
        }
        Ok(result)
    }

    async fn get_event_conditions(
        &self,
        event_code: &str,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let state = self.state.lock().await;
        let cond_ids = state.event_conditions.get(event_code);

        let mut result = Vec::new();
        if let Some(ids) = cond_ids {
            for cid in ids {
                if let Some(cond) = state.conditions.get(cid.as_str()) {
                    result.push((cid.clone(), cond.clone()));
                }
            }
        }
        Ok(result)
    }

    async fn register_trigger(&self, trigger: &TriggerDefinitionDTO) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;

        state
            .triggers
            .insert(trigger.trigger_id.as_str().to_owned(), trigger.clone());

        // Index condition -> trigger; registering the same trigger again is a no-op.
        for cid in &trigger.condition_ids {
            let ids = state
                .condition_triggers
                .entry(cid.as_str().to_owned())
                .or_default();
            if !ids.contains(&trigger.trigger_id) {
                ids.push(trigger.trigger_id.clone());
            }
        }

        Ok(())
    }

    async fn get_trigger(
        &self,
        id: &TriggerDefinitionId,
    ) -> RustvelloResult<Option<TriggerDefinitionDTO>> {
        let state = self.state.lock().await;
        Ok(state.triggers.get(id.as_str()).cloned())
    }

    async fn get_triggers_for_condition(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Vec<TriggerDefinitionDTO>> {
        let state = self.state.lock().await;
        let trigger_ids = state.condition_triggers.get(cond_id.as_str());

        let mut result = Vec::new();
        if let Some(ids) = trigger_ids {
            for tid in ids {
                if let Some(trigger) = state.triggers.get(tid.as_str()) {
                    result.push(trigger.clone());
                }
            }
        }
        Ok(result)
    }

    async fn remove_triggers_for_task(&self, task_id: &TaskId) -> RustvelloResult<u32> {
        let mut state = self.state.lock().await;
        let task_str = task_id.to_string();

        let ids_to_remove: Vec<String> = state
            .triggers
            .iter()
            .filter(|(_, t)| t.task_id.to_string() == task_str)
            .map(|(id, _)| id.clone())
            .collect();

        let count = u32::try_from(ids_to_remove.len()).unwrap_or(u32::MAX);
        for id in &ids_to_remove {
            if let Some(trigger) = state.triggers.remove(id) {
                // Remove from condition_triggers index
                for cid in &trigger.condition_ids {
                    if let Some(tids) = state.condition_triggers.get_mut(cid.as_str()) {
                        tids.retain(|tid| tid.as_str() != *id);
                    }
                }
            }
        }

        Ok(count)
    }

    async fn record_valid_condition(&self, vc: &ValidCondition) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        let id = &vc.valid_condition_id;
        if state.consumed_conditions.contains_key(id) || state.condition_of.contains_key(id) {
            return Ok(());
        }
        state
            .condition_of
            .insert(id.clone(), vc.condition_id.clone());
        state
            .valid_conditions
            .entry(vc.condition_id.clone())
            .or_default()
            .insert(id.clone(), vc.clone());
        Ok(())
    }

    async fn satisfied_conditions(
        &self,
        after: Option<&ConditionId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ConditionId, ConditionId>> {
        let state = self.state.lock().await;
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        let ids = state
            .valid_conditions
            .range::<ConditionId, _>((from, Bound::<&ConditionId>::Unbounded))
            .map(|(id, _)| id.clone())
            .take(size.and_one())
            .collect();
        Ok(Page::of(ids, size, ConditionId::clone))
    }

    async fn valid_conditions(
        &self,
        condition: &ConditionId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<ValidCondition, String>> {
        let state = self.state.lock().await;
        let Some(pending) = state.valid_conditions.get(condition) else {
            return Ok(Page::empty());
        };
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        let valid = pending
            .range::<str, _>((from, Bound::<&str>::Unbounded))
            .map(|(_, valid)| valid.clone())
            .take(size.and_one())
            .collect();
        let id = |valid: &ValidCondition| valid.valid_condition_id.clone();
        Ok(Page::of(valid, size, id))
    }

    async fn clear_valid_conditions(&self, ids: &[String]) -> RustvelloResult<()> {
        self.state.lock().await.consume(ids);
        Ok(())
    }

    async fn forget_consumed_conditions(
        &self,
        consumed_before: DateTime<Utc>,
    ) -> RustvelloResult<u64> {
        let mut state = self.state.lock().await;
        let before = state.consumed_conditions.len();
        state
            .consumed_conditions
            .retain(|_, consumed_at| *consumed_at >= consumed_before);
        Ok((before - state.consumed_conditions.len()) as u64)
    }

    async fn forget_events(&self, before: DateTime<Utc>, limit: usize) -> RustvelloResult<usize> {
        let mut state = self.state.lock().await;
        let events = state.events.values();
        let events = events.filter(|event| event.timestamp < before);
        let events = oldest(
            events.map(|event| (event.timestamp, &event.event_id)),
            limit,
        );
        let runs = state.trigger_runs.iter();
        let runs = runs.filter(|(_, run)| run.claimed_at < before && !run.is_pending());
        let left = limit - events.len();
        let runs = oldest(runs.map(|(id, run)| (run.claimed_at, id)), left);
        for id in &events {
            state.events.remove(id);
        }
        for id in &runs {
            state.trigger_runs.remove(id);
            state.trigger_run_claims.remove(id);
        }
        Ok(events.len() + runs.len())
    }

    async fn note_report(&self, note: &ReportNote) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        state
            .report_notes
            .insert(note.note_id.clone(), note.clone());
        Ok(())
    }

    async fn clear_report(&self, note_id: &str) -> RustvelloResult<()> {
        self.state.lock().await.report_notes.remove(note_id);
        Ok(())
    }

    async fn open_reports(
        &self,
        noted_before: DateTime<Utc>,
        skip: usize,
        limit: usize,
    ) -> RustvelloResult<Vec<ReportNote>> {
        let state = self.state.lock().await;
        let mut notes: Vec<ReportNote> = state
            .report_notes
            .values()
            .filter(|note| note.noted_at <= noted_before)
            .cloned()
            .collect();
        notes.sort_by(|a, b| (a.noted_at, &a.note_id).cmp(&(b.noted_at, &b.note_id)));
        Ok(notes.into_iter().skip(skip).take(limit).collect())
    }

    async fn get_last_cron_execution(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Option<DateTime<Utc>>> {
        let state = self.state.lock().await;
        Ok(state.cron_executions.get(cond_id.as_str()).copied())
    }

    async fn store_cron_execution(
        &self,
        cond_id: &ConditionId,
        time: DateTime<Utc>,
        expected_last: Option<DateTime<Utc>>,
    ) -> RustvelloResult<bool> {
        let mut state = self.state.lock().await;
        let current = state.cron_executions.get(cond_id.as_str()).copied();

        // Optimistic locking: only update if current matches expected
        if current == expected_last {
            state
                .cron_executions
                .insert(cond_id.as_str().to_owned(), time);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    async fn claim_trigger_run(&self, run_id: &TriggerRunId) -> RustvelloResult<bool> {
        let mut state = self.state.lock().await;
        if state.trigger_run_claims.contains_key(run_id.as_str()) {
            Ok(false)
        } else {
            state
                .trigger_run_claims
                .insert(run_id.as_str().to_owned(), Utc::now());
            Ok(true)
        }
    }

    async fn store_event(&self, event: &EventRecord) -> RustvelloResult<()> {
        self.state
            .lock()
            .await
            .events
            .insert(event.event_id.clone(), event.clone());
        Ok(())
    }

    async fn get_event(&self, event_id: &str) -> RustvelloResult<Option<EventRecord>> {
        Ok(self.state.lock().await.events.get(event_id).cloned())
    }

    async fn list_events(
        &self,
        filter: &EventFilter,
        after: Option<&EventCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<EventRecord, EventCursor>> {
        let state = self.state.lock().await;
        let events = state.events.values();
        let events = events.filter(|event| event_fits(filter, event));
        let place =
            |event: &&EventRecord| EventCursor::new(event.timestamp, event.event_id.clone());
        let page = Page::pick(events, after, size, Order::NewestFirst, place);
        Ok(page.map(EventRecord::clone))
    }

    async fn store_trigger_run(&self, run: &TriggerRunRecord) -> RustvelloResult<()> {
        self.state
            .lock()
            .await
            .trigger_runs
            .insert(run.trigger_run_id.to_string(), run.clone());
        Ok(())
    }

    async fn get_trigger_run(
        &self,
        run_id: &TriggerRunId,
    ) -> RustvelloResult<Option<TriggerRunRecord>> {
        Ok(self
            .state
            .lock()
            .await
            .trigger_runs
            .get(run_id.as_str())
            .cloned())
    }

    async fn pending_trigger_runs(
        &self,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        let state = self.state.lock().await;
        let runs = state.trigger_runs.values();
        let runs = runs.filter(|run| run.is_pending());
        let page = Page::pick(runs, after, size, Order::OldestFirst, place_of_run);
        Ok(page.map(TriggerRunRecord::clone))
    }

    async fn list_trigger_runs(
        &self,
        filter: &TriggerRunFilter,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        let state = self.state.lock().await;
        let runs = state.trigger_runs.values();
        let runs = runs.filter(|run| run_fits(filter, run));
        let page = Page::pick(runs, after, size, Order::NewestFirst, place_of_run);
        Ok(page.map(TriggerRunRecord::clone))
    }

    async fn claim_trigger_runs_with_records(
        &self,
        records: &[TriggerRunRecord],
        consumed: &[String],
    ) -> RustvelloResult<Vec<bool>> {
        let mut state = self.state.lock().await;
        let mut claimed = Vec::with_capacity(records.len());
        for record in records {
            let key = record.trigger_run_id.as_str().to_owned();
            let first = !state.trigger_run_claims.contains_key(&key);
            if first {
                state.trigger_run_claims.insert(key.clone(), Utc::now());
            }
            if first || !state.trigger_runs.contains_key(&key) {
                state.trigger_runs.insert(key, record.clone());
            }
            claimed.push(first);
        }
        state.consume(consumed);
        Ok(claimed)
    }

    fn atomic_trigger_claims(&self) -> bool {
        true
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        state.conditions.clear();
        state.source_task_conditions.clear();
        state.event_conditions.clear();
        state.cron_condition_ids.clear();
        state.triggers.clear();
        state.condition_triggers.clear();
        state.valid_conditions.clear();
        state.condition_of.clear();
        state.consumed_conditions.clear();
        state.report_notes.clear();
        state.cron_executions.clear();
        state.trigger_run_claims.clear();
        state.events.clear();
        state.trigger_runs.clear();
        Ok(())
    }
}
