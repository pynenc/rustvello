//! Weeks of work, every day with new workers, keys, events and joins: what the store keeps
//! depends on the retention and not on its age.

use chrono::{DateTime, TimeDelta};
use rustvello_core::join::StateBackendJoin;
use rustvello_core::payload::{PayloadManager, PayloadStore};
use rustvello_core::state_backend::{
    StateBackendCore, StateBackendQuery, StateBackendRunner, StoredRunnerContext,
};
use rustvello_core::trigger::{ReportNote, TriggerStore};
use rustvello_proto::config::PayloadConfig;
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinState, JoinStep};
use rustvello_proto::trigger::{
    ConditionContext, EventContext, EventRecord, TriggerDefinitionId, TriggerLogic, TriggerRunId,
    TriggerRunParticipant, TriggerRunRecord, ValidCondition,
};

use super::*;
use crate::calls::joins::CreateJoin;
use crate::calls::payloads::CellerPayloadStore;
use crate::calls::runs::CellerStateBackend;
use crate::calls::triggers::CellerTriggerStore;

const DAY: i64 = 24 * 3600;
/// Days that a run stays after its end. The ids of removed runs stay a week longer.
const KEPT: i64 = 3;
const RUNS: usize = 8;

struct Weeks {
    shop: Shop,
    state: CellerStateBackend,
    triggers: CellerTriggerStore,
    payloads: PayloadManager,
}

impl Weeks {
    fn now(&self) -> DateTime<Utc> {
        let wall = self.shop.store.wall.load(Ordering::Relaxed);
        DateTime::from_timestamp_micros(wall).unwrap()
    }

    /// All kinds of work that a store does for its apps, under names of this day.
    async fn work(&self, day: usize) {
        let first = day * RUNS;
        let by = worker(day);
        let mut worker = StoredRunnerContext::current(by.to_string(), "Worker");
        worker.parent_runner_id = Some(format!("machine-{day}"));
        let machine = StoredRunnerContext::current(format!("machine-{day}"), "Machine");
        for context in [machine, worker] {
            self.state.store_runner_context(&context).await.unwrap();
        }
        let control = &self.shop.control;
        control.register_heartbeat(&by, true).await.unwrap();
        let hold = Duration::from_secs(60);
        assert!(control.take_turn("sweep", &by, hold).await.unwrap());
        let now = self.now();
        // The store keeps the last 200 of these.
        for _ in 0..20 {
            let recorded = control.record_atomic_service_execution(&by, now, now).await;
            recorded.unwrap();
        }

        for n in first..first + RUNS {
            let mut run = submission(n, ["plain", "rated", "limited", "flow"][n % 4]);
            run.runner_id = by.clone();
            if n % 4 == 1 {
                run.rate = Some(rate(n, "1/s"));
            }
            if n % 8 == 6 {
                // The child of a workflow.
                let flow = run_id(first + 3);
                run.invocation.parent_invocation_id = Some(flow.clone());
                run.invocation.workflow = Some(WorkflowIdentity::root(flow, task("flow")));
                run.workflow_root = false;
            }
            self.shop.submit(run).await;
        }
        let ids: Vec<InvocationId> = (first..first + RUNS).map(run_id).collect();
        let join = JoinId::from_string(format!("join-{day}"));
        let made = self.join(&join, &ids[..2]);
        assert!(self.state.create_join(&made).await.unwrap());
        let text = format!("{day} ").repeat(20);
        let value = self.payloads.seal("result", text).await.unwrap();
        for id in &ids {
            self.run(id, &by, &value).await;
        }
        for name in ["a", "b"] {
            let value = "1".into();
            let saved = self.state.set_workflow_data(&ids[3], name, &value).await;
            saved.unwrap();
        }
        for member in &ids[..2] {
            let recorded = self.state.record_join_member_final(&join, member).await;
            recorded.unwrap();
        }
        self.end(&join).await;
        self.leave_over(day).await;
        self.fire(day, &ids).await;
        control.leave(&[by]).await.unwrap();
    }

    async fn end(&self, join: &JoinId) {
        assert!(self.state.claim_join(join, 60).await.unwrap().is_some());
        let done = self.state.finish_join(join, JoinState::Completed, None);
        done.await.unwrap();
    }

    /// What no retention of a run takes away: a join over runs of another store, one whose
    /// maker died, and a claim without a record.
    async fn leave_over(&self, day: usize) {
        let member = [InvocationId::from_string(format!("elsewhere-{day}"))];
        let other = JoinId::from_string(format!("other-{day}"));
        let made = self.join(&other, &member);
        assert!(self.state.create_join(&made).await.unwrap());
        self.end(&other).await;
        let half = CreateJoin {
            join: self.join(&JoinId::from_string(format!("half-{day}")), &member),
            ended: vec![0],
            more: true,
        };
        self.shop.link.call(half).await.unwrap();
        let bare = TriggerRunId::from(format!("bare-{day}"));
        assert!(self.triggers.claim_trigger_run(&bare).await.unwrap());
    }

    fn join(&self, id: &JoinId, members: &[InvocationId]) -> JoinRecord {
        let step = JoinStep {
            task_id: task("total"),
            kwargs: BTreeMap::new(),
            arg_name: "results".into(),
            queue: "main".into(),
            priority: 0.0,
            workflow_root: false,
            single_result: false,
        };
        let (id, members, after) = (id.clone(), members.to_vec(), vec![step.clone()]);
        let mut join = JoinRecord::new(id, members, step, JoinFailurePolicy::Call, after);
        join.created_at = self.now();
        join
    }

    /// One run from its start to its end, each with another detour.
    async fn run(
        &self,
        id: &InvocationId,
        by: &RunnerId,
        value: &rustvello_proto::payload::Payload,
    ) {
        let error = TaskError {
            error_type: "Refused".to_owned(),
            message: "not today".to_owned(),
            traceback: None,
        };
        let detour = match number(id) % 8 {
            0 => Some(PublicationChange::Retry {
                route: route(0.0),
                error: Some(error.clone()),
            }),
            3 => Some(PublicationChange::Suspend(SuspendPublication {
                route: route(0.0),
                delay: Duration::from_secs(40),
                waiting: Waiting {
                    kind: WaitKind::Signal,
                    name: "paid".to_owned(),
                    until: None,
                    since: self.now(),
                    attempt: 0,
                }
                .encode()
                .unwrap(),
                signal_key: Some(signal_key("paid")),
            })),
            _ => None,
        };
        if let Some(detour) = detour {
            self.shop.start(id, by).await;
            let carry = "{}".into();
            let carried = self.state.set_retry_carry(id, Some(&carry)).await;
            carried.unwrap();
            self.shop.change(id, by, detour).await.unwrap();
            let paid = "1".into();
            let sent = self.shop.publication.send_signal(id, "paid", &paid).await;
            sent.unwrap();
        }
        for status in [InvocationStatus::Pending, InvocationStatus::Running] {
            let change = PublicationChange::Status(status);
            self.shop.change(id, by, change).await.unwrap();
        }
        let end = if number(id) % 8 == 5 {
            PublicationChange::Failure(error)
        } else {
            let holder = id.as_str();
            self.payloads.hold(holder, [value]).await.unwrap();
            PublicationChange::Success(value.clone())
        };
        self.shop.change(id, by, end).await.unwrap();
        self.shop.control.schedule_auto_purge(id).await.unwrap();
    }

    /// An event that starts a run, one that does nothing, and a note of a change.
    async fn fire(&self, day: usize, ids: &[InvocationId]) {
        let now = self.now();
        let context = ConditionContext::Event(EventContext {
            event_id: format!("event-{day}"),
            event_code: "paid".into(),
            payload: serde_json::json!({}),
        });
        let valid = ValidCondition {
            valid_condition_id: format!("valid-{day}"),
            condition_id: "paid".into(),
            context,
        };
        for (name, started) in [("event", true), ("nothing", false)] {
            let event = EventRecord {
                event_id: format!("{name}-{day}"),
                event_code: "paid".into(),
                payload: serde_json::json!({}),
                timestamp: now,
                matched_condition_ids: vec!["paid".into(); usize::from(started)],
                valid_condition_ids: Vec::new(),
                triggered_invocation_ids: ids[..usize::from(started)].to_vec(),
                emitted_by_invocation_id: Some(ids[1].clone()),
                emitted_by_task_id: None,
                emitted_by_runner_id: None,
            };
            self.triggers.store_event(&event).await.unwrap();
        }
        self.triggers.record_valid_condition(&valid).await.unwrap();
        let run = TriggerRunRecord {
            trigger_run_id: format!("firing-{day}").into(),
            trigger_id: TriggerDefinitionId::from("trigger"),
            task_id: task("plain"),
            logic: TriggerLogic::Or,
            arguments: serde_json::json!({}),
            participants: vec![TriggerRunParticipant {
                context_type: "event".into(),
                condition_id: "paid".into(),
                valid_condition_id: valid.valid_condition_id.clone(),
                event_id: Some(format!("event-{day}")),
                source_invocation_id: Some(ids[1].clone()),
                context_summary: String::new(),
            }],
            claimed_at: now,
            executed_at: Some(now),
            planned_invocation_id: Some(ids[0].clone()),
            triggered_invocation_id: Some(ids[0].clone()),
            atomic_service_run_id: None,
            atomic_service_runner_id: None,
            skipped_reason: None,
        };
        let claimed = self
            .triggers
            .claim_trigger_runs_with_records(&[run], &[valid.valid_condition_id])
            .await;
        assert_eq!(claimed.unwrap(), [true]);
        let note = ReportNote {
            note_id: format!("note-{day}"),
            invocation_id: ids[0].clone(),
            runner_id: worker(day),
            status: InvocationStatus::Success,
            reports: Vec::new(),
            noted_at: now,
        };
        self.triggers.note_report(&note).await.unwrap();
        self.triggers.clear_report(&note.note_id).await.unwrap();
    }

    /// What the workers do in every maintenance pass.
    async fn forget(&self) {
        let cutoff = self.now() - TimeDelta::days(KEPT);
        let control = &self.shop.control;
        for id in control.due_for_purge(cutoff, 500).await.unwrap() {
            self.state.purge_invocation(&id).await.unwrap();
            self.payloads.release(id.as_str()).await.unwrap();
            self.state.remove_finished_joins_of(&id).await.unwrap();
            control.remove_invocation(&id).await.unwrap();
        }
        self.triggers.forget_events(cutoff, 500).await.unwrap();
        let used = self.triggers.forget_consumed_conditions(cutoff).await;
        used.unwrap();
        let hour = Duration::from_secs(3600);
        control.forget_runners(hour, 500).await.unwrap();
        self.shop.rates.forget_idle(hour, 500).await.unwrap();
        // By its own clock: the store holds the time of each value.
        self.payloads.store().sweep(cutoff).await.unwrap();
        self.shop.store.tick();
    }

    fn sizes(&self) -> BTreeMap<&'static str, usize> {
        self.shop.store.look(App::sizes).into_iter().collect()
    }
}

#[tokio::test]
async fn a_store_does_not_grow_with_its_age() {
    let shop = shop();
    shop.store.audits.store(false, Ordering::Relaxed);
    let payloads = CellerPayloadStore::new(shop.link.clone());
    let payloads: Arc<dyn PayloadStore> = Arc::new(payloads);
    let weeks = Weeks {
        state: CellerStateBackend::new(shop.link.clone()),
        triggers: CellerTriggerStore::new(shop.link.clone()),
        payloads: PayloadManager::new(payloads, PayloadConfig::default().with_inline_threshold(16)),
        shop,
    };
    let mut sizes = Vec::new();
    for day in 0..24 {
        weeks.work(day).await;
        weeks.shop.store.pass(DAY);
        weeks.forget().await;
        check(&weeks.shop.store.engine().state);
        sizes.push(weeks.sizes());
    }
    assert_eq!(sizes[15], sizes[23], "rows per table after 16 and 24 days");
}
