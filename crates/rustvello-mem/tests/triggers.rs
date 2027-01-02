//! The evaluation of triggers with more events than it reads at once.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use rustvello_core::page::PageSize;
use rustvello_core::trigger::{TriggerExecution, TriggerManager, TriggerStore};
use rustvello_mem::trigger::MemTriggerStore;
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::trigger::{
    ConditionContext, ConditionId, EventCondition, EventContext, TriggerCondition,
    TriggerDefinitionDTO, TriggerLogic, ValidCondition,
};

/// More than two pages of an evaluation.
const MANY: usize = 1_200;

struct Triggers {
    store: Arc<MemTriggerStore>,
    manager: TriggerManager,
}

impl Triggers {
    fn new() -> Self {
        let store = Arc::new(MemTriggerStore::new());
        let manager = TriggerManager::new(Arc::clone(&store) as Arc<dyn TriggerStore>);
        Self { store, manager }
    }

    fn condition(event: &str) -> TriggerCondition {
        TriggerCondition::Event(EventCondition {
            event_code: event.to_owned(),
            payload_filter: None,
        })
    }

    /// Start `task` when one of `events` comes, or all of them.
    async fn start(&self, task: &str, logic: TriggerLogic, events: &[&str]) {
        let task_id = TaskId::new("shop", task);
        let mut condition_ids: Vec<ConditionId> = Vec::new();
        for event in events {
            let condition = Self::condition(event);
            let id = self.store.register_condition(&condition).await.unwrap();
            condition_ids.push(id);
        }
        let trigger = TriggerDefinitionDTO {
            trigger_id: TriggerDefinitionDTO::compute_trigger_id(&task_id, &condition_ids, logic),
            task_id,
            condition_ids,
            logic,
            argument_template: None,
            skip_if_running: false,
        };
        self.store.register_trigger(&trigger).await.unwrap();
    }

    /// `event` comes once for each of `numbers`.
    async fn emit(&self, event: &str, numbers: Range<usize>) {
        for number in numbers {
            let context = ConditionContext::Event(EventContext {
                event_id: format!("{event}-{number:05}"),
                event_code: event.to_owned(),
                payload: Default::default(),
            });
            let valid = ValidCondition::new(Self::condition(event).condition_id(), context);
            self.store.record_valid_condition(&valid).await.unwrap();
        }
    }

    /// How often one evaluation starts each of `tasks`.
    async fn started<const N: usize>(&self, tasks: [&str; N]) -> [usize; N] {
        let started = self.manager.evaluate_trigger_runs().await.unwrap();
        let runs: HashSet<_> = started.iter().map(|run| run.run_id.as_str()).collect();
        assert_eq!(runs.len(), started.len(), "each run once");
        let of = |task: &str| {
            let is_task = |run: &&TriggerExecution| run.trigger.task_id.name() == task;
            started.iter().filter(is_task).count()
        };
        tasks.map(of)
    }

    async fn nothing_is_pending(&self) -> bool {
        let page = self.store.satisfied_conditions(None, PageSize::MAX).await;
        page.unwrap().items.is_empty()
    }

    /// How many of `event` wait, up to a page, and whether there are more.
    async fn waiting(&self, event: &str) -> (usize, bool) {
        let id = Self::condition(event).condition_id();
        let page = self.store.valid_conditions(&id, None, PageSize::MAX).await;
        let page = page.unwrap();
        (page.items.len(), page.next.is_some())
    }
}

/// The first event of a pair comes all the time and the second one never: the other
/// triggers go on. When the second one comes, the pair starts one run and is done.
#[tokio::test]
async fn old_halves_do_not_hold_up_other_triggers() {
    let triggers = Triggers::new();
    let both = ["paid", "packed"];
    triggers.start("ship", TriggerLogic::And, &both).await;
    triggers
        .start("thank", TriggerLogic::Or, &["reviewed"])
        .await;
    triggers.emit("paid", 0..MANY).await;
    triggers.emit("reviewed", 0..1).await;
    assert_eq!(triggers.started(["ship", "thank"]).await, [0, 1]);

    triggers.emit("packed", 0..1).await;
    assert_eq!(triggers.started(["ship", "thank"]).await, [1, 0]);
    assert!(triggers.nothing_is_pending().await);
    triggers.emit("packed", 1..2).await;
    assert_eq!(triggers.started(["ship", "thank"]).await, [0, 0]);
}

/// Every event of a flood starts its run in one evaluation, also when it is one half of
/// a pair as well.
#[tokio::test]
async fn a_flood_starts_every_run() {
    let triggers = Triggers::new();
    triggers.start("invoice", TriggerLogic::Or, &["paid"]).await;
    let both = ["paid", "packed"];
    triggers.start("ship", TriggerLogic::And, &both).await;
    triggers.emit("paid", 0..MANY).await;
    triggers.emit("packed", 0..1).await;
    assert_eq!(triggers.started(["invoice", "ship"]).await, [MANY, 1]);
    assert!(triggers.nothing_is_pending().await);
    assert_eq!(triggers.started(["invoice", "ship"]).await, [0, 0]);
}

/// Fails if the half of a pair that comes all the time fills the store, or if the events of
/// a trigger that can fire go with it.
#[tokio::test]
async fn of_a_half_that_waits_for_ever_a_page_stays() {
    let triggers = Triggers::new();
    let both = ["paid", "packed"];
    triggers.start("ship", TriggerLogic::And, &both).await;
    triggers
        .start("thank", TriggerLogic::Or, &["reviewed"])
        .await;
    triggers.emit("paid", 0..MANY).await;
    triggers.emit("reviewed", 0..MANY).await;
    triggers.manager.trim_waiting_conditions().await.unwrap();
    assert_eq!(triggers.waiting("paid").await, (500, false));
    assert_eq!(triggers.started(["ship", "thank"]).await, [0, MANY]);

    triggers.emit("packed", 0..1).await;
    assert_eq!(triggers.started(["ship", "thank"]).await, [1, 0]);
    assert!(triggers.nothing_is_pending().await);
}
