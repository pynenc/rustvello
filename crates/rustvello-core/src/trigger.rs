//! Trigger system — backend trait and evaluation logic.
//!
//! Provides [`TriggerStore`] (async trait for persistence) and
//! [`TriggerManager`] (business logic for condition evaluation and
//! trigger firing).

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use croner::Cron;
use serde::{Deserialize, Serialize};

use crate::context::{get_invocation_context, get_or_create_runner_context};
use crate::error::RustvelloResult;
use crate::page::{EventCursor, EventFilter, Page, PageSize, TriggerRunCursor, TriggerRunFilter};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::identifiers::RunnerId;
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::status::InvocationStatus;
use rustvello_proto::trigger::{
    ConditionContext, ConditionId, EventRecord, TriggerCondition, TriggerDefinitionDTO,
    TriggerDefinitionId, TriggerLogic, TriggerRunId, TriggerRunParticipant, TriggerRunRecord,
    ValidCondition,
};

/// How late an evaluation may fire a cron slot. Covers the evaluation period
/// and the gaps between atomic-service slots of several runners; a slot missed
/// for longer (no runner alive) is skipped rather than replayed.
pub const CRON_MISSED_SLOT_GRACE_SECONDS: i64 = 120;

/// How old a [`ReportNote`] must be before maintenance acts on it. A status change
/// and its report take milliseconds.
pub const REPORT_GRACE_SECONDS: i64 = 60;

/// How long a store remembers the ids of consumed conditions, at least. A repeated
/// condition comes minutes later, or as soon as maintenance runs again.
pub const CONSUMED_KEPT_SECONDS: i64 = 7 * 24 * 3600;

/// Valid ones of one condition that are claimed in one step.
const VALID_CONDITIONS_PAGE: usize = 500;

/// Pages of each condition in one evaluation. It ends also when events come faster than
/// they are claimed, so that the claimed runs get published.
const MAX_EVALUATION_ROUNDS: usize = 100;

/// The slot of a cron schedule that is due at `now`, if any.
///
/// The due slot is the latest scheduled time at or before `now`. It fires when
/// it is at most [`CRON_MISSED_SLOT_GRACE_SECONDS`] old and later than
/// `last_execution` (the time of the previous firing), so each slot fires once.
///
/// # Errors
/// Returns the `croner` error when no previous occurrence can be computed.
pub fn cron_slot_due(
    schedule: &Cron,
    now: DateTime<Utc>,
    last_execution: Option<DateTime<Utc>>,
) -> Result<Option<DateTime<Utc>>, croner::errors::CronError> {
    let slot = schedule.find_previous_occurrence(&now, true)?;
    let is_due = (now - slot).num_seconds() <= CRON_MISSED_SLOT_GRACE_SECONDS
        && last_execution.is_none_or(|last| slot > last);
    Ok(is_due.then_some(slot))
}

// ---------------------------------------------------------------------------
// Notes of status changes to report
// ---------------------------------------------------------------------------

/// What a status change that is about to be written has to report to the triggers.
///
/// The status and the triggers are separate writes, and a process can die between
/// them. So the orchestrator
///
/// 1. notes what it will report ([`TriggerManager::note_change`]),
/// 2. writes the status,
/// 3. records the conditions ([`TriggerManager::record_change`]),
/// 4. drops the note.
///
/// Maintenance reads the notes that are still there after
/// [`REPORT_GRACE_SECONDS`], looks whether the status was written, and then does 3
/// and 4. The recorded ids come from the written change, so a report that was
/// already made changes nothing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportNote {
    /// New for each attempt to write a status.
    pub note_id: String,
    pub invocation_id: InvocationId,
    /// Who writes the status.
    pub runner_id: RunnerId,
    pub status: InvocationStatus,
    pub reports: Vec<NotedReport>,
    pub noted_at: DateTime<Utc>,
}

/// One context of a [`ReportNote`] and the conditions it satisfies. Payloads are
/// sealed, as in the state backend.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NotedReport {
    pub context: ConditionContext,
    pub condition_ids: Vec<ConditionId>,
}

// ---------------------------------------------------------------------------
// TriggerStore — backend trait
// ---------------------------------------------------------------------------

/// Async persistence interface for the trigger subsystem.
///
/// Mirrors pynenc's `BaseTrigger` storage methods. Implementations must
/// be thread-safe (`Send + Sync`).
#[async_trait]
pub trait TriggerStore: Send + Sync {
    // -- Condition CRUD --

    /// Register a condition and return its deterministic ID.
    async fn register_condition(
        &self,
        condition: &TriggerCondition,
    ) -> RustvelloResult<ConditionId>;

    /// Get a condition by ID.
    async fn get_condition(&self, id: &ConditionId) -> RustvelloResult<Option<TriggerCondition>>;

    /// Get all conditions that watch a specific task.
    async fn get_conditions_for_task(
        &self,
        task_id: &TaskId,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>>;

    /// Get all cron conditions.
    async fn get_cron_conditions(&self) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>>;

    /// Get all event conditions matching an event code.
    async fn get_event_conditions(
        &self,
        event_code: &str,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>>;

    // -- Trigger definition CRUD --

    /// Register a trigger definition.
    async fn register_trigger(&self, trigger: &TriggerDefinitionDTO) -> RustvelloResult<()>;

    /// Get a trigger definition by ID.
    async fn get_trigger(
        &self,
        id: &TriggerDefinitionId,
    ) -> RustvelloResult<Option<TriggerDefinitionDTO>>;

    /// Get all trigger definitions that reference a given condition.
    async fn get_triggers_for_condition(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Vec<TriggerDefinitionDTO>>;

    /// Remove all trigger definitions for a task.
    async fn remove_triggers_for_task(&self, task_id: &TaskId) -> RustvelloResult<u32>;

    // -- Valid condition management --

    /// Record a condition that has been evaluated and found satisfied.
    ///
    /// The same id again changes nothing, also after the condition was consumed
    /// ([`Self::clear_valid_conditions`]): a report repeated after a crash must not
    /// fire again, alone or together with a newer condition of an `And` trigger.
    async fn record_valid_condition(&self, vc: &ValidCondition) -> RustvelloResult<()>;

    /// One page of the conditions that have a pending valid one, by id, each once. The
    /// last line is the cursor.
    async fn satisfied_conditions(
        &self,
        after: Option<&ConditionId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ConditionId, ConditionId>>;

    /// One page of the pending valid ones of one condition, by
    /// [`ValidCondition::valid_condition_id`]. The last id is the cursor.
    ///
    /// Per condition: in one list of all, the old halves of an `And` trigger that never
    /// fires would fill the first page for ever, and no trigger would fire again.
    async fn valid_conditions(
        &self,
        condition: &ConditionId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<ValidCondition, String>>;

    /// Consume valid conditions by their IDs (after processing). The store remembers
    /// the ids for [`CONSUMED_KEPT_SECONDS`] or longer, in the same atomic step.
    async fn clear_valid_conditions(&self, ids: &[String]) -> RustvelloResult<()>;

    /// Forget the ids of the conditions consumed before this time. Returns how many.
    /// The default is for stores that remember none, or forget them on their own.
    async fn forget_consumed_conditions(
        &self,
        consumed_before: DateTime<Utc>,
    ) -> RustvelloResult<u64> {
        let _ = consumed_before;
        Ok(0)
    }

    // -- Notes of status changes to report --
    //
    // The defaults keep no notes: a process that dies between a status change and
    // its report then loses the triggers on it.

    /// Store a note.
    async fn note_report(&self, note: &ReportNote) -> RustvelloResult<()> {
        let _ = note;
        Ok(())
    }

    /// Drop a note. One that is gone is no error.
    async fn clear_report(&self, note_id: &str) -> RustvelloResult<()> {
        let _ = note_id;
        Ok(())
    }

    /// The notes written at or before `noted_before`, oldest first, without the
    /// first `skip`, at most `limit`.
    async fn open_reports(
        &self,
        noted_before: DateTime<Utc>,
        skip: usize,
        limit: usize,
    ) -> RustvelloResult<Vec<ReportNote>> {
        let _ = (noted_before, skip, limit);
        Ok(Vec::new())
    }

    // -- Cron state --

    /// Get the last cron execution time for a condition.
    async fn get_last_cron_execution(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Option<DateTime<Utc>>>;

    /// Store a cron execution time with optimistic locking.
    /// Returns `true` if the store succeeded (expected_last matched).
    async fn store_cron_execution(
        &self,
        cond_id: &ConditionId,
        time: DateTime<Utc>,
        expected_last: Option<DateTime<Utc>>,
    ) -> RustvelloResult<bool>;

    // -- Execution claims (distributed dedup) --

    /// Attempt to claim a trigger run. Returns `true` if this is first claim.
    async fn claim_trigger_run(&self, run_id: &TriggerRunId) -> RustvelloResult<bool>;

    // -- Monitoring records --

    /// Persist an emitted event, including events that matched no condition.
    async fn store_event(&self, event: &EventRecord) -> RustvelloResult<()>;

    /// Look up one persisted event by ID.
    async fn get_event(&self, event_id: &str) -> RustvelloResult<Option<EventRecord>>;

    /// One page of events, the newest first. Events of the same moment: the larger id
    /// first.
    async fn list_events(
        &self,
        filter: &EventFilter,
        after: Option<&EventCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<EventRecord, EventCursor>>;

    /// Persist one claimed trigger run and its participants.
    async fn store_trigger_run(&self, run: &TriggerRunRecord) -> RustvelloResult<()>;

    /// Look up one persisted trigger run by ID.
    async fn get_trigger_run(
        &self,
        run_id: &TriggerRunId,
    ) -> RustvelloResult<Option<TriggerRunRecord>>;

    /// One page of trigger runs, the last claimed first. Those of the same moment: the
    /// larger id first.
    async fn list_trigger_runs(
        &self,
        filter: &TriggerRunFilter,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>>;

    /// Remove events and trigger runs from before `before`, at most `limit` in all, with
    /// the claims of these runs. Returns how many; fewer than `limit`: no more are left.
    ///
    /// A run that is pending stays: its invocation has still to be submitted.
    async fn forget_events(&self, before: DateTime<Utc>, limit: usize) -> RustvelloResult<usize>;

    // -- Trigger outbox --

    /// Claim runs, persist their outbox records, then consume valid conditions.
    ///
    /// Returns, per record, whether this call made the claim. The consumed
    /// conditions are removed even for runs that were already claimed, so an
    /// evaluation interrupted after its claims converges on the next pass.
    /// Conditions are consumed only after every run of the batch is claimed:
    /// a condition shared by two triggers is never lost between their claims.
    ///
    /// Transactional stores override this so the whole batch commits at once
    /// (see [`Self::atomic_trigger_claims`]). The default is an ordered
    /// sequence that the next evaluator repairs: a claim left without its
    /// record is recorded again, and the record's deterministic invocation id
    /// keeps re-publication idempotent.
    async fn claim_trigger_runs_with_records(
        &self,
        records: &[TriggerRunRecord],
        consumed: &[String],
    ) -> RustvelloResult<Vec<bool>> {
        let mut claimed = Vec::with_capacity(records.len());
        for record in records {
            let run_id = record.trigger_run_id.as_str();
            // A store may forget an old claim, never the record of its run.
            let known = self
                .get_trigger_run(&record.trigger_run_id)
                .await?
                .is_some();
            let first = self.claim_trigger_run(&record.trigger_run_id).await? && !known;
            crate::failpoints::boundary("trigger.claim.claimed", run_id).await?;
            if first
                || (!known
                    && self
                        .get_trigger_run(&record.trigger_run_id)
                        .await?
                        .is_none())
            {
                self.store_trigger_run(record).await?;
            }
            crate::failpoints::boundary("trigger.claim.recorded", run_id).await?;
            claimed.push(first);
        }
        self.clear_valid_conditions(consumed).await?;
        Ok(claimed)
    }

    /// One page of the trigger runs that are pending ([`TriggerRunRecord::is_pending`]),
    /// the first claimed first. Runs of the same moment: the smaller id first.
    ///
    /// This is the trigger outbox the atomic service drains, so the cost does not depend
    /// on how many runs there are.
    async fn pending_trigger_runs(
        &self,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>>;

    /// Whether [`Self::claim_trigger_runs_with_records`] commits as one atomic write.
    fn atomic_trigger_claims(&self) -> bool {
        false
    }

    /// Purge all trigger data.
    async fn purge(&self) -> RustvelloResult<()>;

    /// Whether the store answers: one read by key, for health probes.
    async fn ping(&self) -> RustvelloResult<()> {
        let nobody = ConditionId::from("health-check");
        self.get_condition(&nobody).await.map(drop)
    }
}

// ---------------------------------------------------------------------------
// TriggerManager — evaluation logic
// ---------------------------------------------------------------------------

/// Business logic layer for the trigger system.
///
/// Wraps a `dyn TriggerStore` and implements condition evaluation,
/// trigger firing, and execution dedup. Modelled after pynenc's
/// `BaseTrigger` evaluation methods.
#[derive(Clone)]
pub struct TriggerManager {
    store: Arc<dyn TriggerStore>,
    /// Held while the record of an event is read, changed and written, so that two of its
    /// runs that are submitted together are both in it. Some events share a lock.
    event_locks: Arc<[tokio::sync::Mutex<()>; 16]>,
}

/// A claimed trigger execution ready for invocation creation.
#[derive(Debug, Clone)]
pub struct TriggerExecution {
    pub run_id: TriggerRunId,
    pub trigger: TriggerDefinitionDTO,
    pub arguments: serde_json::Value,
    /// Deterministic invocation id for this run; see [`trigger_run_invocation_id`].
    pub invocation_id: InvocationId,
}

/// Conditions that runs used already, each with the trigger of its run.
type UsedConditions = HashSet<(TriggerDefinitionId, String)>;

/// Whether the trigger fires with something pending for each of `satisfied`.
fn can_fire(trigger: &TriggerDefinitionDTO, satisfied: &HashSet<ConditionId>) -> bool {
    let has = |id: &ConditionId| satisfied.contains(id);
    trigger.logic != TriggerLogic::And || trigger.condition_ids.iter().all(has)
}

/// Namespace for invocation ids derived from trigger run ids (UUID v5).
const TRIGGER_RUN_NAMESPACE: uuid::Uuid = uuid::Uuid::from_bytes([
    0x5c, 0x0e, 0x7a, 0x61, 0x2b, 0x4d, 0x4f, 0x0a, 0x9e, 0x1d, 0x8b, 0x62, 0x3f, 0x70, 0xc4, 0x19,
]);

/// The invocation id a trigger run publishes.
///
/// Derived from the run id, so every attempt to publish one firing, including
/// recovery after a crash, targets the same invocation and publication stays
/// idempotent.
pub fn trigger_run_invocation_id(run_id: &TriggerRunId) -> InvocationId {
    InvocationId::from_string(
        uuid::Uuid::new_v5(&TRIGGER_RUN_NAMESPACE, run_id.as_str().as_bytes()).to_string(),
    )
}

impl TriggerManager {
    pub fn new(store: Arc<dyn TriggerStore>) -> Self {
        Self {
            store,
            event_locks: Arc::default(),
        }
    }

    /// Access the underlying store (for registration passthrough).
    pub fn store(&self) -> &Arc<dyn TriggerStore> {
        &self.store
    }

    // -- Event reporting (called by runner after task completion) --

    /// Match conditions for a task against a context, record valid ones, and return them.
    async fn evaluate_task_conditions(
        &self,
        task_id: &rustvello_proto::identifiers::TaskId,
        condition_ctx: ConditionContext,
    ) -> RustvelloResult<Vec<ValidCondition>> {
        let conditions = self.store.get_conditions_for_task(task_id).await?;
        let mut valid = Vec::new();

        for (cond_id, cond) in &conditions {
            if cond.is_satisfied_by(&condition_ctx) {
                let vc = ValidCondition::new(cond_id.clone(), condition_ctx.clone());
                self.store.record_valid_condition(&vc).await?;
                valid.push(vc);
            }
        }

        Ok(valid)
    }

    /// Report a status change — finds and records matching StatusConditions.
    pub async fn report_status_change(
        &self,
        ctx: &rustvello_proto::trigger::StatusContext,
    ) -> RustvelloResult<Vec<ValidCondition>> {
        self.evaluate_task_conditions(&ctx.task_id, ConditionContext::Status(ctx.clone()))
            .await
    }

    /// Report a successful task result — finds and records matching ResultConditions.
    pub async fn report_result(
        &self,
        ctx: &rustvello_proto::trigger::ResultContext,
    ) -> RustvelloResult<Vec<ValidCondition>> {
        self.evaluate_task_conditions(&ctx.task_id, ConditionContext::Result(ctx.clone()))
            .await
    }

    /// Report a task failure — finds and records matching ExceptionConditions.
    pub async fn report_failure(
        &self,
        ctx: &rustvello_proto::trigger::ExceptionContext,
    ) -> RustvelloResult<Vec<ValidCondition>> {
        self.evaluate_task_conditions(&ctx.task_id, ConditionContext::Exception(ctx.clone()))
            .await
    }

    /// Note what a status change will report, before it is written: the conditions
    /// of the task that these contexts satisfy. `None` when there are none; then
    /// nothing was written and there is nothing to report.
    pub async fn note_change(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        status: InvocationStatus,
        task_id: &TaskId,
        contexts: Vec<ConditionContext>,
    ) -> RustvelloResult<Option<ReportNote>> {
        let conditions = self.store.get_conditions_for_task(task_id).await?;
        let mut reports = Vec::new();
        for context in contexts {
            let condition_ids: Vec<ConditionId> = conditions
                .iter()
                .filter(|(_, condition)| condition.is_satisfied_by(&context))
                .map(|(id, _)| id.clone())
                .collect();
            if !condition_ids.is_empty() {
                reports.push(NotedReport {
                    context,
                    condition_ids,
                });
            }
        }
        if reports.is_empty() {
            return Ok(None);
        }
        let note = ReportNote {
            note_id: format!("{invocation_id}:{status}:{}", uuid::Uuid::new_v4()),
            invocation_id: invocation_id.clone(),
            runner_id: runner_id.clone(),
            status,
            reports,
            noted_at: Utc::now(),
        };
        self.store.note_report(&note).await?;
        crate::failpoints::boundary("trigger.report.noted", &note.note_id).await?;
        Ok(Some(note))
    }

    /// Record the conditions of a noted change that was written at `changed_at`, the
    /// time in its status record. That time tells the attempts of a run apart, and
    /// repeating this records the same ids.
    pub async fn record_change(
        &self,
        note: &ReportNote,
        changed_at: DateTime<Utc>,
    ) -> RustvelloResult<()> {
        for report in &note.reports {
            // Milliseconds: a database need not keep more.
            let key = format!(
                "{}_{}",
                report.context.context_id(),
                changed_at.timestamp_millis()
            );
            for condition_id in &report.condition_ids {
                let valid =
                    ValidCondition::with_key(condition_id.clone(), report.context.clone(), &key);
                self.store.record_valid_condition(&valid).await?;
            }
        }
        crate::failpoints::boundary("trigger.report.reported", &note.note_id).await
    }

    /// Emit a custom event — finds and records matching EventConditions.
    /// Returns the generated event ID, once every matching condition is recorded.
    pub async fn emit_event(
        &self,
        event_code: &str,
        payload: serde_json::Value,
    ) -> RustvelloResult<String> {
        let event_id = uuid::Uuid::new_v4().to_string();
        let event_ctx = rustvello_proto::trigger::EventContext {
            event_id: event_id.clone(),
            event_code: event_code.to_string(),
            payload: payload.clone(),
        };
        let condition_ctx = ConditionContext::Event(event_ctx);

        let invocation_ctx = get_invocation_context();
        let runner_ctx = get_or_create_runner_context();
        let mut event_record = EventRecord {
            event_id: event_id.clone(),
            event_code: event_code.to_string(),
            payload,
            timestamp: Utc::now(),
            matched_condition_ids: Vec::new(),
            valid_condition_ids: Vec::new(),
            triggered_invocation_ids: Vec::new(),
            emitted_by_invocation_id: invocation_ctx
                .as_ref()
                .map(|context| context.invocation_id.clone()),
            emitted_by_task_id: invocation_ctx.map(|context| context.task_id),
            emitted_by_runner_id: Some(runner_ctx.runner_id),
        };
        self.store_event_for_monitoring(&event_record).await;

        let conditions = self.store.get_event_conditions(event_code).await?;
        for (cond_id, cond) in &conditions {
            if cond.is_satisfied_by(&condition_ctx) {
                let vc = ValidCondition::new(cond_id.clone(), condition_ctx.clone());
                self.store.record_valid_condition(&vc).await?;
                event_record.matched_condition_ids.push(cond_id.clone());
                event_record.valid_condition_ids.push(vc.valid_condition_id);
            }
        }

        if event_record.is_matched() {
            self.store_event_for_monitoring(&event_record).await;
        }

        Ok(event_id)
    }

    async fn store_event_for_monitoring(&self, event: &EventRecord) {
        if let Err(error) = self.store.store_event(event).await {
            tracing::debug!(%error, event_id = %event.event_id, "event monitoring record unavailable");
        }
    }

    // -- Cron evaluation --

    /// Evaluate all cron conditions against the current time.
    ///
    /// For each cron condition:
    /// 1. Parse the `cron_expression` with the `croner` crate; log and skip on syntax error.
    /// 2. Find the latest scheduled slot at or before now ([`cron_slot_due`]): it fires
    ///    when it is newer than the last execution and at most
    ///    [`CRON_MISSED_SLOT_GRACE_SECONDS`] old, so an evaluation a few seconds
    ///    after the slot still fires it (evaluations run every few seconds, not on
    ///    the slot's exact second), and older missed slots are skipped, not replayed.
    /// 3. Also enforce `min_interval_seconds` between two firings.
    /// 4. Record the condition under an id made from the slot, so that all runners
    ///    record the same one, whatever their clocks say.
    /// 5. Mark the slot (`store_cron_execution`, with optimistic locking). A process
    ///    that dies before this step loses nothing: the next evaluation records the
    ///    same id, which changes nothing, and marks the slot.
    ///
    /// A slot that was recorded but never marked does not count for the minimum
    /// interval of the next one.
    pub async fn evaluate_cron_conditions(&self) -> RustvelloResult<Vec<ValidCondition>> {
        let cron_conditions = self.store.get_cron_conditions().await?;
        let now = Utc::now();
        let mut valid = Vec::new();

        for (cond_id, cond) in &cron_conditions {
            if let rustvello_proto::trigger::TriggerCondition::Cron(cron) = cond {
                // Parse and validate the cron expression.
                let schedule = match Cron::from_str(&cron.cron_expression) {
                    Ok(s) => s,
                    Err(e) => {
                        tracing::error!(
                            "Cron condition {} has invalid expression {:?}: {}",
                            cond_id,
                            cron.cron_expression,
                            e
                        );
                        continue;
                    }
                };

                // Check minimum interval (prevents double-firing within the same schedule slot).
                let last_exec = self.store.get_last_cron_execution(cond_id).await?;
                let interval_ok = match last_exec {
                    Some(last) => {
                        (now - last).num_seconds()
                            >= i64::try_from(cron.min_interval_seconds).unwrap_or(i64::MAX)
                    }
                    None => true,
                };
                if !interval_ok {
                    continue;
                }

                // Fire the latest slot at or before now, once.
                let slot = match cron_slot_due(&schedule, now, last_exec) {
                    Ok(Some(slot)) => slot,
                    Ok(None) => continue,
                    Err(e) => {
                        tracing::warn!(
                            "Cron match check failed for condition {} (expr {:?}): {}",
                            cond_id,
                            cron.cron_expression,
                            e
                        );
                        continue;
                    }
                };

                let ctx = ConditionContext::Cron(rustvello_proto::trigger::CronContext {
                    timestamp: now,
                    last_execution: last_exec,
                });
                let vc = ValidCondition::with_key(
                    cond_id.clone(),
                    ctx,
                    &format!("slot_{}", slot.timestamp()),
                );
                self.store.record_valid_condition(&vc).await?;
                crate::failpoints::boundary("trigger.cron.recorded", &vc.valid_condition_id)
                    .await?;

                // Only one runner marks the slot; the others recorded the same id.
                let marked = self
                    .store
                    .store_cron_execution(cond_id, now, last_exec)
                    .await?;
                crate::failpoints::boundary("trigger.cron.marked", &vc.valid_condition_id).await?;
                if marked {
                    valid.push(vc);
                }
            }
        }

        Ok(valid)
    }

    // -- Trigger evaluation pipeline --

    /// Process all pending valid conditions and claim the triggers that fire.
    ///
    /// Each firing is claimed into the trigger outbox: the claim, its run
    /// record (with the planned invocation id) and the consumed valid
    /// conditions are written together. Returns the runs claimed by this call.
    /// A claimed run stays pending until [`Self::complete_trigger_run`]
    /// attaches its invocation; the orchestrator's trigger loop publishes
    /// every pending run, including runs left behind by a crashed process.
    ///
    /// Of each condition it looks at one page after the other, so a flood of one
    /// event neither fills the memory nor holds up the other triggers. What is left
    /// after many pages comes at the next turn.
    pub async fn evaluate_trigger_runs(&self) -> RustvelloResult<Vec<TriggerExecution>> {
        let mut executions = Vec::new();
        let mut fired = HashSet::new();
        let mut used = None;
        for _ in 0..MAX_EVALUATION_ROUNDS {
            let more = self
                .evaluate_round(&mut fired, &mut used, &mut executions)
                .await?;
            if !more {
                break;
            }
        }
        Ok(executions)
    }

    /// Of the conditions that wait for the other half of an `And` trigger, or for a
    /// trigger at all, keep a page of each and consume the rest: one half that comes
    /// often and another that never comes would fill the store.
    ///
    /// No run is lost: an `And` trigger that fires takes the first one of each half and
    /// consumes all of them. It reads a page of each half that waits, so it belongs to
    /// the maintenance and not to each evaluation.
    pub async fn trim_waiting_conditions(&self) -> RustvelloResult<()> {
        let satisfied = self.all_satisfied_conditions().await?;
        for condition in &satisfied {
            let triggers = self.store.get_triggers_for_condition(condition).await?;
            if triggers.iter().any(|trigger| can_fire(trigger, &satisfied)) {
                continue;
            }
            let size = PageSize::new(VALID_CONDITIONS_PAGE);
            let page = self.store.valid_conditions(condition, None, size).await?;
            if let Some(last) = page.next {
                self.clear_valid_after(condition, last).await?;
            }
        }
        Ok(())
    }

    /// The conditions that have a pending valid one. There are no more of them than
    /// the program defines, so all their ids fit into memory.
    async fn all_satisfied_conditions(&self) -> RustvelloResult<HashSet<ConditionId>> {
        let mut all = HashSet::new();
        let mut after = None;
        loop {
            let page = self
                .store
                .satisfied_conditions(after.as_ref(), PageSize::MAX)
                .await?;
            all.extend(page.items);
            after = page.next;
            if after.is_none() {
                return Ok(all);
            }
        }
    }

    /// One page of the pending valid ones of each condition. `fired` has the `And`
    /// triggers of this evaluation: they fire once in it, however much is pending.
    /// `used` is read by the first round that needs it: what a dead process left does
    /// not change during an evaluation. Returns whether another round has something to do.
    async fn evaluate_round(
        &self,
        fired: &mut HashSet<TriggerDefinitionId>,
        used: &mut Option<UsedConditions>,
        executions: &mut Vec<TriggerExecution>,
    ) -> RustvelloResult<bool> {
        let satisfied = self.all_satisfied_conditions().await?;

        // Find all trigger definitions affected by these conditions
        let mut trigger_map: HashMap<TriggerDefinitionId, TriggerDefinitionDTO> = HashMap::new();
        let mut by_condition: HashMap<ConditionId, Page<ValidCondition, String>> = HashMap::new();
        for cond_id in &satisfied {
            let triggers = self.store.get_triggers_for_condition(cond_id).await?;
            // One half of an `And` trigger can wait for ever: do not read it each time.
            // Without atomic claims it may be a used one, which has to go now.
            let wanted = triggers.iter().any(|trigger| can_fire(trigger, &satisfied))
                || !(triggers.is_empty() || self.store.atomic_trigger_claims());
            if !wanted {
                continue;
            }
            // In the order of the ids: `And` takes the first one, every evaluator the same.
            let page = self
                .store
                .valid_conditions(cond_id, None, PageSize::new(VALID_CONDITIONS_PAGE))
                .await?;
            by_condition.insert(cond_id.clone(), page);
            for t in triggers {
                trigger_map.entry(t.trigger_id.clone()).or_insert(t);
            }
        }
        // Here every valid one is a run of its own, also those of the pages to come.
        let each_fires: HashSet<&ConditionId> = trigger_map
            .values()
            .filter(|trigger| trigger.logic != TriggerLogic::And)
            .flat_map(|trigger| &trigger.condition_ids)
            .collect();

        let mut candidates: Vec<(TriggerRunRecord, TriggerExecution)> = Vec::new();
        let mut consumed: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        // Conditions whose later pages are consumed too, with the end of their first page.
        let mut more_consumed: HashMap<ConditionId, String> = HashMap::new();
        // `And` last: of the runs of a batch they are then the last ones claimed, where
        // `used_by_claimed_runs` finds them.
        let (of_all, of_any): (Vec<_>, Vec<_>) = trigger_map
            .values()
            .partition(|trigger| trigger.logic == TriggerLogic::And);
        if used.is_none() && !of_all.is_empty() {
            *used = Some(self.used_by_claimed_runs().await?);
        }
        let used = used.as_ref();

        for trigger in of_any.into_iter().chain(of_all) {
            match trigger.logic {
                TriggerLogic::And => {
                    // Used by a run of this trigger that was cut short: consume them.
                    let is_used = |vc: &ValidCondition| {
                        let key = (trigger.trigger_id.clone(), vc.valid_condition_id.clone());
                        used.is_some_and(|used| used.contains(&key))
                    };
                    let first_unused = |cid: &ConditionId| {
                        by_condition
                            .get(cid)
                            .and_then(|page| page.items.iter().find(|vc| !is_used(vc)))
                    };
                    consumed.extend(
                        trigger
                            .condition_ids
                            .iter()
                            .filter_map(|cid| by_condition.get(cid))
                            .flat_map(|page| &page.items)
                            .filter(|vc| is_used(vc))
                            .map(|vc| vc.valid_condition_id.clone()),
                    );
                    // All conditions must be satisfied
                    let all_satisfied = trigger
                        .condition_ids
                        .iter()
                        .all(|cid| first_unused(cid).is_some());

                    if all_satisfied && fired.insert(trigger.trigger_id.clone()) {
                        // Build a run ID from all valid condition IDs (deterministic)
                        let mut vc_ids: Vec<String> = trigger
                            .condition_ids
                            .iter()
                            .filter_map(|cid| {
                                first_unused(cid).map(|vc| vc.valid_condition_id.clone())
                            })
                            .collect();
                        vc_ids.sort();
                        let run_id = TriggerRunId::from(format!(
                            "run_{}_{}",
                            trigger.trigger_id.as_str(),
                            vc_ids.join("_")
                        ));
                        let selected: Vec<ValidCondition> = trigger
                            .condition_ids
                            .iter()
                            .filter_map(|cid| first_unused(cid).cloned())
                            .collect();
                        candidates.push(Self::planned_run(run_id, trigger, &selected));
                        // Every valid condition of the participating conditions is consumed.
                        for cid in &trigger.condition_ids {
                            let Some(page) = by_condition.get(cid) else {
                                continue;
                            };
                            consumed
                                .extend(page.items.iter().map(|vc| vc.valid_condition_id.clone()));
                            if let Some(last) = &page.next {
                                if !each_fires.contains(cid) {
                                    more_consumed.insert(cid.clone(), last.clone());
                                }
                            }
                        }
                    }
                }
                logic => {
                    if logic != TriggerLogic::Or {
                        tracing::warn!(
                            trigger_id = %trigger.trigger_id,
                            logic = ?trigger.logic,
                            "Unknown TriggerLogic variant; falling back to Or semantics"
                        );
                    }
                    // Any condition is sufficient — one invocation per valid condition
                    for cid in &trigger.condition_ids {
                        if let Some(page) = by_condition.get(cid) {
                            for vc in &page.items {
                                let run_id = TriggerRunId::from(format!(
                                    "run_{}_{}",
                                    trigger.trigger_id.as_str(),
                                    vc.valid_condition_id
                                ));
                                let only = std::slice::from_ref(vc);
                                candidates.push(Self::planned_run(run_id, trigger, only));
                                consumed.insert(vc.valid_condition_id.clone());
                            }
                        }
                    }
                }
            }
        }

        let another_round = by_condition.values().any(|page| {
            let is_consumed = |vc: &ValidCondition| consumed.contains(&vc.valid_condition_id);
            page.next.is_some() && page.items.iter().any(is_consumed)
        });
        let consumed: Vec<String> = consumed.into_iter().collect();
        if candidates.is_empty() {
            if !consumed.is_empty() {
                self.store.clear_valid_conditions(&consumed).await?;
            }
            return Ok(another_round);
        }
        // Before the claim: after a crash here the trigger still fires with its first
        // page. After the claim, what is left over could fire it a second time.
        for (condition, last) in &more_consumed {
            self.clear_valid_after(condition, last.clone()).await?;
        }
        // One claim batch: every run is claimed and recorded before any
        // condition is consumed, so a crash cannot consume a condition that a
        // not-yet-claimed trigger still needs.
        let records: Vec<TriggerRunRecord> = candidates
            .iter()
            .map(|(record, _)| record.clone())
            .collect();
        let claimed = self
            .store
            .claim_trigger_runs_with_records(&records, &consumed)
            .await?;
        executions.extend(
            candidates
                .into_iter()
                .zip(claimed)
                .filter_map(|((_, execution), claimed)| claimed.then_some(execution)),
        );
        Ok(another_round)
    }

    /// Consume the pending valid ones of `condition` whose id is larger than `last`.
    async fn clear_valid_after(
        &self,
        condition: &ConditionId,
        last: String,
    ) -> RustvelloResult<()> {
        let mut after = Some(last);
        while let Some(last) = after {
            let page = self
                .store
                .valid_conditions(condition, Some(&last), PageSize::MAX)
                .await?;
            let ids: Vec<String> = page
                .items
                .into_iter()
                .map(|valid| valid.valid_condition_id)
                .collect();
            if !ids.is_empty() {
                self.store.clear_valid_conditions(&ids).await?;
            }
            after = page.next;
        }
        Ok(())
    }

    /// The conditions that each claimed run used, where a claim and the end of its
    /// conditions are separate writes. A process can die between the two, and a
    /// condition used once must not fire an `And` trigger again with a newer one.
    async fn used_by_claimed_runs(&self) -> RustvelloResult<UsedConditions> {
        if self.store.atomic_trigger_claims() {
            return Ok(HashSet::new());
        }
        let mut runs = self.store.pending_trigger_runs(None, PageSize::MAX).await?;
        if runs.next.is_some() {
            // Many wait, for example for a task that no worker has: they are older. The
            // dead process claimed last, and nobody claimed since: every evaluation
            // begins here.
            let all = TriggerRunFilter::default();
            runs = self
                .store
                .list_trigger_runs(&all, None, PageSize::MAX)
                .await?;
        }
        Ok(runs
            .items
            .into_iter()
            .flat_map(|run| {
                let trigger_id = run.trigger_id;
                run.participants
                    .into_iter()
                    .map(move |used| (trigger_id.clone(), used.valid_condition_id))
            })
            .collect())
    }

    /// Compatibility projection for callers that do not need run attribution.
    pub async fn evaluate_triggers(
        &self,
    ) -> RustvelloResult<Vec<(TriggerDefinitionDTO, serde_json::Value)>> {
        Ok(self
            .evaluate_trigger_runs()
            .await?
            .into_iter()
            .map(|execution| (execution.trigger, execution.arguments))
            .collect())
    }

    /// The outbox record and execution for one firing.
    fn planned_run(
        run_id: TriggerRunId,
        trigger: &TriggerDefinitionDTO,
        valid_conditions: &[ValidCondition],
    ) -> (TriggerRunRecord, TriggerExecution) {
        let arguments = trigger
            .argument_template
            .clone()
            .unwrap_or(serde_json::Value::Object(Default::default()));
        let invocation_id = trigger_run_invocation_id(&run_id);
        let record = TriggerRunRecord {
            trigger_run_id: run_id.clone(),
            trigger_id: trigger.trigger_id.clone(),
            task_id: trigger.task_id.clone(),
            logic: trigger.logic,
            arguments: arguments.clone(),
            participants: valid_conditions
                .iter()
                .map(participant_from_valid_condition)
                .collect(),
            claimed_at: Utc::now(),
            executed_at: None,
            planned_invocation_id: Some(invocation_id.clone()),
            triggered_invocation_id: None,
            atomic_service_run_id: None,
            atomic_service_runner_id: None,
            skipped_reason: None,
        };
        let execution = TriggerExecution {
            run_id,
            trigger: trigger.clone(),
            arguments,
            invocation_id,
        };
        (record, execution)
    }

    /// Claimed runs whose invocation is not published yet, oldest first.
    ///
    /// Includes runs claimed by a process that crashed before publishing.
    pub async fn pending_trigger_runs(
        &self,
        limit: usize,
    ) -> RustvelloResult<Vec<TriggerRunRecord>> {
        let mut runs = Vec::new();
        let mut after = None;
        while runs.len() < limit {
            let size = PageSize::new(limit - runs.len());
            let page = self
                .store
                .pending_trigger_runs(after.as_ref(), size)
                .await?;
            runs.extend(page.items);
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        Ok(runs)
    }

    /// Record that a claimed trigger run published nothing (`reason`), for
    /// example because `skip_if_running` found the task busy. The run leaves
    /// the outbox: it is executed, has no planned invocation and keeps the
    /// reason for monitoring.
    pub async fn skip_trigger_run(
        &self,
        run_id: &TriggerRunId,
        reason: &str,
    ) -> RustvelloResult<()> {
        let Some(mut run) = self.store.get_trigger_run(run_id).await? else {
            return Ok(());
        };
        run.planned_invocation_id = None;
        run.executed_at = Some(Utc::now());
        run.skipped_reason = Some(reason.to_owned());
        self.store.store_trigger_run(&run).await
    }

    /// Attach the invocation created for a previously claimed trigger run.
    pub async fn complete_trigger_run(
        &self,
        run_id: &TriggerRunId,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        let Some(mut run) = self.store.get_trigger_run(run_id).await? else {
            return Ok(());
        };
        run.triggered_invocation_id = Some(invocation_id.clone());
        run.executed_at = Some(Utc::now());
        self.store.store_trigger_run(&run).await?;

        for event_id in run.event_ids() {
            let mut hasher = std::hash::DefaultHasher::new();
            event_id.hash(&mut hasher);
            let lock = hasher.finish() % self.event_locks.len() as u64;
            let _alone = self.event_locks[lock as usize].lock().await;
            if let Some(mut event) = self.store.get_event(event_id).await? {
                if !event.triggered_invocation_ids.contains(invocation_id) {
                    event.triggered_invocation_ids.push(invocation_id.clone());
                    self.store.store_event(&event).await?;
                }
            }
        }
        Ok(())
    }
}

fn participant_from_valid_condition(vc: &ValidCondition) -> TriggerRunParticipant {
    let (context_type, event_id, source_invocation_id, context_summary) = match &vc.context {
        ConditionContext::Event(context) => (
            "event",
            Some(context.event_id.clone()),
            None,
            context.event_code.clone(),
        ),
        ConditionContext::Status(context) => (
            "status",
            None,
            Some(context.invocation_id.clone()),
            format!("{} {:?}", context.task_id, context.status),
        ),
        ConditionContext::Result(context) => (
            "result",
            None,
            Some(context.invocation_id.clone()),
            context.task_id.to_string(),
        ),
        ConditionContext::Exception(context) => (
            "exception",
            None,
            Some(context.invocation_id.clone()),
            format!("{} {}", context.task_id, context.error_type),
        ),
        ConditionContext::Cron(context) => ("cron", None, None, context.timestamp.to_rfc3339()),
        _ => ("unknown", None, None, String::new()),
    };
    TriggerRunParticipant {
        context_type: context_type.into(),
        condition_id: vc.condition_id.clone(),
        valid_condition_id: vc.valid_condition_id.clone(),
        event_id,
        source_invocation_id,
        context_summary,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // TriggerManager tests require a backend — see rustvello-mem tests
    // and integration tests. Here we just verify construction.

    fn at(h: u32, m: u32, sec: u32) -> DateTime<Utc> {
        use chrono::TimeZone;
        Utc.with_ymd_and_hms(2026, 9, 25, h, m, sec).unwrap()
    }

    fn cron(expression: &str) -> Cron {
        Cron::from_str(expression).unwrap()
    }

    #[test]
    fn minute_cron_fires_when_evaluated_after_second_zero() {
        // Evaluations run every few seconds; the slot's exact second is rarely hit.
        let every_minute = cron("* * * * *");
        assert!(cron_slot_due(&every_minute, at(12, 0, 17), None)
            .unwrap()
            .is_some());
        assert!(
            cron_slot_due(&every_minute, at(12, 0, 17), Some(at(11, 59, 3)))
                .unwrap()
                .is_some()
        );
        let every_5 = cron("*/5 * * * *");
        assert!(cron_slot_due(&every_5, at(12, 5, 4), Some(at(12, 0, 6)))
            .unwrap()
            .is_some());
    }

    #[test]
    fn a_slot_fires_once() {
        let every_minute = cron("* * * * *");
        assert!(
            cron_slot_due(&every_minute, at(12, 0, 17), Some(at(12, 0, 5)))
                .unwrap()
                .is_none()
        );
        let every_5 = cron("*/5 * * * *");
        assert!(cron_slot_due(&every_5, at(12, 3, 0), Some(at(12, 0, 6)))
            .unwrap()
            .is_none());
        let every_2s = cron("*/2 * * * * *");
        assert!(cron_slot_due(&every_2s, at(12, 0, 5), Some(at(12, 0, 4)))
            .unwrap()
            .is_none());
        assert!(cron_slot_due(&every_2s, at(12, 0, 6), Some(at(12, 0, 4)))
            .unwrap()
            .is_some());
    }

    #[test]
    fn runners_with_different_clocks_see_the_same_slot() {
        let every_minute = cron("* * * * *");
        let nanos = chrono::Duration::nanoseconds(123_456_789);
        for now in [at(12, 0, 0), at(12, 0, 0) + nanos, at(12, 0, 59) + nanos] {
            let slot = cron_slot_due(&every_minute, now, None).unwrap().unwrap();
            assert_eq!(slot.timestamp(), at(12, 0, 0).timestamp());
        }
    }

    #[test]
    fn missed_slots_older_than_the_grace_are_skipped() {
        let daily = cron("0 3 * * *");
        assert!(cron_slot_due(&daily, at(12, 0, 0), None).unwrap().is_none());
        assert!(cron_slot_due(&daily, at(12, 0, 0), Some(at(0, 0, 0)))
            .unwrap()
            .is_none());
        assert!(cron_slot_due(&daily, at(3, 1, 30), Some(at(0, 0, 0)))
            .unwrap()
            .is_some());
        assert!(cron_slot_due(&daily, at(3, 2, 1), Some(at(0, 0, 0)))
            .unwrap()
            .is_none());
    }

    #[test]
    fn trigger_logic_display() {
        assert_eq!(TriggerLogic::And.to_string(), "AND");
        assert_eq!(TriggerLogic::Or.to_string(), "OR");
    }
}
