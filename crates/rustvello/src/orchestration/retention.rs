//! Retention purge of finished invocations (`auto_final_invocation_purge_hours`).
//!
//! One pass reads the oldest finished invocations from the purge schedule,
//! a bounded number per batch, and removes every stored record of each one:
//! the finished joins it was a member of, then its state, then its holds
//! on stored payloads, then control records (the schedule entry last). Then go the
//! runner contexts nothing refers to any more. Events and trigger runs of the
//! same age go too. Without a retention all of these stay. Each pass also sweeps stored
//! payloads that nobody holds (see [`rustvello_core::payload`]). See
//! [`rustvello_core::purge`] for the rules and the per-backend record lists.
//!
//! An invocation is kept, and checked again one retention period later, when
//! it is not final, when another invocation waits on it, when an open join needs
//! its result, or when its parent or workflow root is not final. One invocation's error
//! is logged and the pass continues with the next.

use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use futures_util::FutureExt;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{Order, PageSize, RunnerFilter};
use rustvello_core::purge::{purge_cutoff, PURGE_BATCH_SIZE, PURGE_MAX_BATCHES_PER_PASS};
use rustvello_core::trigger::CONSUMED_KEPT_SECONDS;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::InvocationDTO;

use super::Orchestrator;

/// How long a worker that is dead can still be seen, for whoever looks why it died.
const DEAD_RUNNERS_KEPT: Duration = Duration::from_secs(3600);

/// Dead workers, or events and trigger runs, forgotten with one call.
const FORGET_BATCH: usize = 1000;

/// What the purge did with one scheduled invocation.
enum PurgeOutcome {
    /// With the runners that its history names.
    Purged(BTreeSet<String>),
    /// Still needed, or not removed because of an error; rescheduled.
    Kept,
}

/// What one pass did.
#[derive(Debug, Default)]
pub(crate) struct PurgePass {
    /// How many invocations it removed.
    pub(crate) removed: usize,
    /// It ended because it did the most that one pass does.
    pub(crate) has_more: bool,
    runners: BTreeSet<String>,
}

impl PurgePass {
    fn add(&mut self, outcome: PurgeOutcome) {
        if let PurgeOutcome::Purged(runners) = outcome {
            self.removed += 1;
            self.runners.extend(runners);
        }
    }
}

impl Orchestrator {
    /// Remove the finished invocations older than the retention
    /// (`auto_final_invocation_purge_hours`); does nothing when it is 0.
    pub(crate) async fn run_auto_purge(&self) -> RustvelloResult<PurgePass> {
        // Payloads left by a crash between their write and their hold are
        // removed even when retention is off.
        match self.backends.payloads.sweep().await {
            Ok(0) => {}
            Ok(n) => tracing::info!("payload sweep: removed {n} unused stored value(s)"),
            Err(error) => tracing::warn!(%error, "payload sweep failed; retried next pass"),
        }
        if self.auto_purge_delay_secs == 0 {
            return Ok(PurgePass::default());
        }
        let Some(cutoff) = purge_cutoff(self.auto_purge_delay_secs) else {
            return Ok(PurgePass::default());
        };
        let mut more_events = false;
        match self.forget_events_before(cutoff).await {
            Ok(0) => {}
            Ok(n) => {
                more_events = n >= PURGE_MAX_BATCHES_PER_PASS * FORGET_BATCH;
                tracing::info!("retention: removed {n} old event(s) and trigger run(s)");
            }
            Err(error) => tracing::warn!(%error, "old events were not removed; retried next pass"),
        }
        let mut pass = self.purge_pass(cutoff).await?;
        pass.has_more |= more_events;
        Ok(pass)
    }

    /// Remove events and trigger runs from before `cutoff`, in bounded batches. Returns
    /// how many.
    async fn forget_events_before(&self, cutoff: DateTime<Utc>) -> RustvelloResult<usize> {
        let Some(triggers) = self.trigger_manager() else {
            return Ok(0);
        };
        // A condition that may still be reported again must find the claim of its run.
        let used = Utc::now() - TimeDelta::seconds(CONSUMED_KEPT_SECONDS);
        let cutoff = cutoff.min(used);
        let mut removed = 0;
        for _ in 0..PURGE_MAX_BATCHES_PER_PASS {
            let gone = triggers.store().forget_events(cutoff, FORGET_BATCH).await?;
            removed += gone;
            if gone < FORGET_BATCH {
                break;
            }
        }
        Ok(removed)
    }

    /// Forget the workers that are dead for long and that no stored run names. They pile
    /// up, one for each slot of each process that was killed, also without a retention.
    /// Returns how many.
    pub(crate) async fn forget_runners(&self, dead_after: Duration) -> RustvelloResult<usize> {
        let older = dead_after.saturating_add(DEAD_RUNNERS_KEPT);
        let mut forgotten = 0;
        for _ in 0..PURGE_MAX_BATCHES_PER_PASS {
            let gone = self
                .backends
                .invocation_control
                .forget_runners(older, FORGET_BATCH)
                .await?;
            forgotten += gone;
            if gone < FORGET_BATCH {
                break;
            }
        }
        Ok(forgotten)
    }

    /// Purge finished invocations scheduled at or before `cutoff`, in bounded
    /// batches. Returns how many were removed.
    pub async fn purge_finished_before(&self, cutoff: DateTime<Utc>) -> RustvelloResult<usize> {
        Ok(self.purge_pass(cutoff).await?.removed)
    }

    async fn purge_pass(&self, cutoff: DateTime<Utc>) -> RustvelloResult<PurgePass> {
        let control = &self.backends.invocation_control;
        let mut pass = PurgePass::default();
        let mut are_full = true;
        for _ in 0..PURGE_MAX_BATCHES_PER_PASS {
            let due = control.due_for_purge(cutoff, PURGE_BATCH_SIZE).await?;
            are_full = due.len() >= PURGE_BATCH_SIZE;
            for outcome in self
                .at_once
                .each(&due, |id| self.purge_or_postpone(id))
                .await
            {
                pass.add(outcome);
            }
            if !are_full {
                break;
            }
        }
        // Not when every one fails: that would go on without a pause for ever.
        pass.has_more = are_full && pass.removed > 0;
        let runners = std::mem::take(&mut pass.runners);
        if let Err(error) = self.remove_unused_runner_contexts(runners, cutoff).await {
            tracing::warn!(%error, "purge of unused runner contexts failed");
        }
        Ok(pass)
    }

    async fn purge_or_postpone(&self, invocation_id: &InvocationId) -> PurgeOutcome {
        // A panic over one run must not end the upkeep of this worker, and then that of
        // the next one that meets the run.
        let purged = AssertUnwindSafe(self.purge_one(invocation_id)).catch_unwind();
        let purged = purged
            .await
            .unwrap_or_else(|_| Err(RustvelloError::runner_err("the purge of the run panicked")));
        match purged {
            Ok(outcome) => outcome,
            Err(error) => {
                tracing::warn!(%invocation_id, %error, "purge of a finished invocation failed; retried later");
                // To the back, so that it cannot block the next batches.
                if let Err(error) = self.keep(invocation_id).await {
                    tracing::warn!(%invocation_id, %error, "could not reschedule the purge");
                }
                PurgeOutcome::Kept
            }
        }
    }

    async fn purge_one(&self, invocation_id: &InvocationId) -> RustvelloResult<PurgeOutcome> {
        let control = &self.backends.invocation_control;
        let state = &self.backends.state_backend;
        match control.get_invocation_status(invocation_id).await {
            Ok(record) if !record.status.is_terminal() => return self.keep(invocation_id).await,
            // Not found: a previous purge removed the control part already.
            Ok(_) | Err(RustvelloError::InvocationNotFound { .. }) => {}
            Err(error) => return Err(error),
        }
        if control.has_waiters(invocation_id).await? {
            return self.keep(invocation_id).await;
        }
        // Finished joins it belonged to go first. One that is left is open, and reads the
        // results of its members when the last one has ended.
        state.remove_finished_joins_of(invocation_id).await?;
        if !state.first_member_joins(invocation_id, 1).await?.is_empty() {
            return self.keep(invocation_id).await;
        }
        let mut runners = BTreeSet::new();
        let invocation = match state.get_invocation(invocation_id).await {
            Ok(invocation) => Some(invocation),
            Err(RustvelloError::InvocationNotFound { .. }) => None,
            Err(error) => return Err(error),
        };
        if let Some(invocation) = &invocation {
            if self.needed_by_parent(invocation).await? {
                return self.keep(invocation_id).await;
            }
            let history = state
                .list_history(invocation_id, None, PageSize::MAX, Order::NewestFirst)
                .await?;
            for entry in history.items {
                if let Some(runner) = entry.runner_id.or(entry.status_record.runner_id) {
                    runners.insert(runner.as_str().to_owned());
                }
            }
        }
        let _removed = state.purge_invocation(invocation_id).await?;
        // Its stored values go at a later sweep, unless another invocation
        // holds the same content.
        self.backends
            .payloads
            .release(invocation_id.as_str())
            .await?;
        control.remove_invocation(invocation_id).await?;
        Ok(PurgeOutcome::Purged(runners))
    }

    async fn keep(&self, invocation_id: &InvocationId) -> RustvelloResult<PurgeOutcome> {
        self.backends
            .invocation_control
            .schedule_auto_purge(invocation_id)
            .await?;
        Ok(PurgeOutcome::Kept)
    }

    /// Whether the invocation's parent or workflow root is still not final.
    async fn needed_by_parent(&self, invocation: &InvocationDTO) -> RustvelloResult<bool> {
        let workflow_root = invocation
            .workflow
            .as_ref()
            .map(|workflow| &workflow.workflow_id)
            .filter(|root| **root != invocation.invocation_id);
        for owner in invocation.parent_invocation_id.iter().chain(workflow_root) {
            match self
                .backends
                .invocation_control
                .get_invocation_status(owner)
                .await
            {
                Ok(record) if !record.status.is_terminal() => return Ok(true),
                Ok(_) | Err(RustvelloError::InvocationNotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(false)
    }

    /// Remove the contexts of runners that started before `cutoff`, that no
    /// stored invocation refers to and that have no child runner left; then
    /// check their parents the same way.
    async fn remove_unused_runner_contexts(
        &self,
        mut candidates: BTreeSet<String>,
        cutoff: DateTime<Utc>,
    ) -> RustvelloResult<()> {
        let state = &self.backends.state_backend;
        let mut checked = BTreeSet::new();
        while let Some(runner_id) = candidates.pop_first() {
            if !checked.insert(runner_id.clone()) {
                continue;
            }
            let Some(context) = state.get_runner_context(&runner_id).await? else {
                continue;
            };
            if context.started_at >= cutoff || state.runner_is_referenced(&runner_id).await? {
                continue;
            }
            let slots = RunnerFilter {
                parent: Some(runner_id.clone()),
                ..RunnerFilter::default()
            };
            let any_slot = state
                .list_runner_contexts(&slots, None, PageSize::new(1))
                .await?;
            if !any_slot.items.is_empty() {
                continue;
            }
            state.remove_runner_context(&runner_id).await?;
            if let Some(parent) = context.parent_runner_id {
                // Its last child may just have gone: check the parent again.
                checked.remove(&parent);
                candidates.insert(parent);
            }
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "mem"))]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use rustvello_core::orchestrator::{InvocationControlBackend, OrchestratorStatus};
    use rustvello_core::page::{EventFilter, PageSize};
    use rustvello_core::payload::PayloadManager;
    use rustvello_core::purge::{PURGE_BATCH_SIZE, PURGE_MAX_BATCHES_PER_PASS};
    use rustvello_core::state_backend::{StateBackend, StateBackendCore};
    use rustvello_core::trigger::{TriggerManager, TriggerStore};
    use rustvello_mem::broker::MemBroker;
    use rustvello_mem::orchestrator::MemOrchestrator;
    use rustvello_mem::payload_store::MemPayloadStore;
    use rustvello_mem::state_backend::MemStateBackend;
    use rustvello_mem::trigger::MemTriggerStore;
    use rustvello_proto::call::{CallDTO, SerializedArguments};
    use rustvello_proto::config::PayloadConfig;
    use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
    use rustvello_proto::invocation::InvocationDTO;
    use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinStep};
    use rustvello_proto::payload::Payload;
    use rustvello_proto::status::InvocationStatus;
    use rustvello_proto::trigger::EventRecord;

    use super::super::test_store::{stores, Breaks};
    use super::Orchestrator;

    struct Fixture {
        orchestrator: Orchestrator,
        control: Arc<MemOrchestrator>,
        state: Arc<MemStateBackend>,
        runner: RunnerId,
    }

    fn fixture() -> Fixture {
        fixture_with(PayloadConfig::default())
    }

    fn fixture_with(config: PayloadConfig) -> Fixture {
        let control = Arc::new(MemOrchestrator::new());
        let state = Arc::new(MemStateBackend::new());
        let payloads = Arc::new(PayloadManager::new(
            Arc::new(MemPayloadStore::new()),
            config,
        ));
        let orchestrator = Orchestrator::new(
            Arc::clone(&control) as Arc<dyn InvocationControlBackend>,
            Arc::clone(&state) as Arc<dyn StateBackend>,
            Arc::new(MemBroker::new()),
            payloads,
            None,
            168.0,
        );
        Fixture {
            orchestrator,
            control,
            state,
            runner: RunnerId::new(),
        }
    }

    async fn add(f: &Fixture, parent: Option<&InvocationId>, finished: bool) -> InvocationId {
        let id = InvocationId::new();
        let call = CallDTO::new(TaskId::new("tests", "work"), SerializedArguments::new());
        f.control
            .register_invocation_with_id(&id, &call, None)
            .await
            .unwrap();
        let mut invocation =
            InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone());
        invocation.parent_invocation_id = parent.cloned();
        f.state.upsert_invocation(&invocation, &call).await.unwrap();
        f.control
            .set_invocation_status(&id, InvocationStatus::Pending, Some(&f.runner))
            .await
            .unwrap();
        f.control
            .set_invocation_status(&id, InvocationStatus::Running, Some(&f.runner))
            .await
            .unwrap();
        if finished {
            finish(f, &id).await;
        }
        id
    }

    async fn finish(f: &Fixture, id: &InvocationId) {
        f.control
            .set_invocation_status(id, InvocationStatus::Success, Some(&f.runner))
            .await
            .unwrap();
        f.control.schedule_auto_purge(id).await.unwrap();
    }

    #[tokio::test]
    async fn a_running_parent_keeps_its_finished_children() {
        let f = fixture();
        let alone = add(&f, None, true).await;
        let parent = add(&f, None, false).await;
        let child = add(&f, Some(&parent), true).await;

        let purged = f
            .orchestrator
            .purge_finished_before(chrono::Utc::now())
            .await
            .unwrap();
        assert_eq!(purged, 1);
        assert!(f.state.get_invocation(&alone).await.is_err());
        assert!(f.control.get_invocation_status(&alone).await.is_err());
        assert!(f.state.get_invocation(&child).await.is_ok());
        assert!(f.control.get_invocation_status(&child).await.is_ok());

        finish(&f, &parent).await;
        let purged = f
            .orchestrator
            .purge_finished_before(chrono::Utc::now())
            .await
            .unwrap();
        assert_eq!(purged, 2);
        for id in [&parent, &child] {
            assert!(f.state.get_invocation(id).await.is_err());
            assert!(f.control.get_invocation_status(id).await.is_err());
        }
    }

    /// Fails if a run goes while a join waits for another one: the step after them would
    /// get no result of the first.
    #[tokio::test]
    async fn a_member_of_an_open_join_is_kept_until_its_step_has_the_results() {
        let f = fixture();
        let first = add(&f, None, true).await;
        let last = add(&f, None, false).await;
        for (id, result) in [(&first, "1"), (&last, "2")] {
            let result = Payload::from(result);
            f.state.store_result(id, &result).await.unwrap();
        }
        let step = JoinStep {
            task_id: TaskId::new("tests", "add"),
            kwargs: BTreeMap::new(),
            arg_name: "numbers".to_owned(),
            queue: "default".to_owned(),
            priority: 0.0,
            workflow_root: false,
            single_result: false,
        };
        let members = vec![first, last.clone()];
        let policy = JoinFailurePolicy::Fail;
        let join = JoinRecord::new(JoinId::new(), members, step, policy, Vec::new());
        f.orchestrator.register_join(&join).await.unwrap();
        let purge = || f.orchestrator.purge_finished_before(chrono::Utc::now());
        assert_eq!(purge().await.unwrap(), 0, "the join is open");

        f.orchestrator
            .set_invocation_status(&last, InvocationStatus::Success, &f.runner)
            .await
            .unwrap();
        assert_eq!(purge().await.unwrap(), 2, "the join has ended");
        let step = f.state.get_invocation(&join.callback_invocation_id()).await;
        let call = f.state.get_call(&step.unwrap().call_id).await.unwrap();
        let numbers = call.serialized_arguments.inline("numbers");
        assert_eq!(numbers, Some("[1,2]"));
    }

    /// Fails if a pass that did the most it may looks like one that is done: the next one
    /// would begin only after a pause, and a busy store would grow for ever.
    #[tokio::test]
    async fn a_full_pass_says_that_there_is_more() {
        const MOST: usize = PURGE_BATCH_SIZE * PURGE_MAX_BATCHES_PER_PASS;
        let f = fixture();
        // Their records are gone; only the schedule still names them.
        for _ in 0..=MOST {
            let id = InvocationId::new();
            f.control.schedule_auto_purge(&id).await.unwrap();
        }
        let now = chrono::Utc::now();
        for (removed, has_more) in [(MOST, true), (1, false)] {
            let pass = f.orchestrator.purge_pass(now).await.unwrap();
            assert_eq!((pass.removed, pass.has_more), (removed, has_more));
        }
    }

    /// Fails if the purge waits for the store with one invocation at a time.
    #[tokio::test(start_paused = true)]
    async fn several_invocations_are_purged_at_once() {
        let stores = stores(false);
        let orchestrator = Orchestrator::for_runner(
            Arc::clone(&stores.control) as _,
            Arc::clone(&stores.state) as _,
            Arc::clone(&stores.broker) as _,
            None,
            None,
            0.0,
        );
        for _ in 0..40 {
            let id = InvocationId::new();
            stores.control.mem.schedule_auto_purge(&id).await.unwrap();
        }
        let now = chrono::Utc::now();
        // A panic over each of them ends nothing else.
        stores.calls.set_broken("has_waiters", Breaks::Panic);
        assert_eq!(orchestrator.purge_finished_before(now).await.unwrap(), 0);
        stores.calls.set_broken("", Breaks::Panic);
        let purge = orchestrator.purge_finished_before(now + chrono::TimeDelta::days(1));
        let purged = stores.calls.are_made_at_once(purge).await.unwrap();
        assert_eq!(purged, 40);
    }

    #[tokio::test]
    async fn purge_releases_stored_arguments_for_the_sweep() {
        let f = fixture_with(PayloadConfig::default().with_inline_threshold(16));
        let payloads = Arc::clone(f.orchestrator.payloads());
        let mut args = SerializedArguments::new();
        args.insert("rows", format!("\"{}\"", "r".repeat(100)));
        let call = payloads
            .seal_call(CallDTO::new(TaskId::new("tests", "work"), args))
            .await
            .unwrap();
        assert!(call.serialized_arguments.has_stored());

        let id = InvocationId::new();
        f.control
            .register_invocation_with_id(&id, &call, None)
            .await
            .unwrap();
        let invocation = InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone());
        f.state.upsert_invocation(&invocation, &call).await.unwrap();
        payloads.hold_call(id.as_str(), &call).await.unwrap();
        for status in [InvocationStatus::Pending, InvocationStatus::Running] {
            f.control
                .set_invocation_status(&id, status, Some(&f.runner))
                .await
                .unwrap();
        }
        finish(&f, &id).await;

        // A cutoff in the future: only the holder protects the value.
        let later = chrono::Utc::now() + chrono::TimeDelta::minutes(1);
        assert_eq!(payloads.store().sweep(later).await.unwrap(), 0);
        let purged = f
            .orchestrator
            .purge_finished_before(chrono::Utc::now())
            .await
            .unwrap();
        assert_eq!(purged, 1);
        assert_eq!(payloads.store().sweep(later).await.unwrap(), 1);
    }

    /// An event from so many days ago.
    async fn event(triggers: &MemTriggerStore, days: i64) {
        let event = EventRecord {
            event_id: format!("event-{days}"),
            event_code: "paid".into(),
            payload: serde_json::json!({}),
            timestamp: chrono::Utc::now() - chrono::TimeDelta::days(days),
            matched_condition_ids: Vec::new(),
            valid_condition_ids: Vec::new(),
            triggered_invocation_ids: Vec::new(),
            emitted_by_invocation_id: None,
            emitted_by_task_id: None,
            emitted_by_runner_id: None,
        };
        triggers.store_event(&event).await.unwrap();
    }

    #[tokio::test]
    async fn events_go_with_the_retention_of_the_runs_and_never_within_a_week() {
        // Hours of retention, and the events of 6, 8 and 20 days ago that it leaves.
        for (hours, left) in [
            (1.0, vec!["event-6"]),
            (168.0, vec!["event-6"]),
            (24.0 * 14.0, vec!["event-6", "event-8"]),
            (0.0, vec!["event-6", "event-8", "event-20"]),
        ] {
            let f = fixture();
            let triggers = Arc::new(MemTriggerStore::new());
            for days in [6, 8, 20] {
                event(&triggers, days).await;
            }
            let manager = TriggerManager::new(Arc::clone(&triggers) as Arc<dyn TriggerStore>);
            let orchestrator = Orchestrator::new(
                Arc::clone(&f.control) as Arc<dyn InvocationControlBackend>,
                Arc::clone(&f.state) as Arc<dyn StateBackend>,
                Arc::new(MemBroker::new()),
                Arc::new(PayloadManager::new(
                    Arc::new(MemPayloadStore::new()),
                    PayloadConfig::default(),
                )),
                Some(manager),
                hours,
            );
            orchestrator.run_auto_purge().await.unwrap();
            let all = EventFilter::default();
            let events = triggers.list_events(&all, None, PageSize::MAX).await;
            let events = events.unwrap().items;
            let ids: Vec<_> = events.iter().map(|event| event.event_id.as_str()).collect();
            assert_eq!(ids, left, "{hours} hours");
        }
    }

    #[tokio::test]
    async fn retention_zero_purges_nothing() {
        let f = fixture();
        let id = add(&f, None, true).await;
        let keep = Orchestrator::new(
            Arc::clone(&f.control) as Arc<dyn InvocationControlBackend>,
            Arc::clone(&f.state) as Arc<dyn StateBackend>,
            Arc::new(MemBroker::new()),
            Arc::new(PayloadManager::new(
                Arc::new(MemPayloadStore::new()),
                PayloadConfig::default(),
            )),
            None,
            0.0,
        );
        assert_eq!(keep.run_auto_purge().await.unwrap().removed, 0);
        assert!(f.state.get_invocation(&id).await.is_ok());
    }
}
