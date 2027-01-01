//! What a store remembers of work that is over keeps to its share of the memory, and an
//! app without rows costs nothing.

use chrono::DateTime;
use rustvello_core::join::StateBackendJoin;
use rustvello_core::page::PageSize;
use rustvello_core::state_backend::StateBackendCore;
use rustvello_core::trigger::TriggerStore;
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinState, JoinStep};
use rustvello_proto::trigger::{EventRecord, TriggerDefinitionId, TriggerLogic, TriggerRunRecord};

use super::*;
use crate::calls::joins::{self, CreateJoin};
use crate::calls::removed::{is_removed, note};
use crate::calls::runs::CellerStateBackend;
use crate::calls::shares::LEAST;
use crate::calls::triggers::{self, CellerTriggerStore};
use crate::id::Id;
use crate::rows::state::JoinHead;
use crate::rows::work::Removed;
use crate::state::STORE_APP;

const DAY: i64 = 86_400;

fn join(id: &str, members: Vec<InvocationId>) -> JoinRecord {
    let step = JoinStep {
        task_id: task("total"),
        kwargs: BTreeMap::new(),
        arg_name: "results".into(),
        queue: "main".into(),
        priority: 0.0,
        workflow_root: false,
        single_result: false,
    };
    let id = JoinId::from_string(id.to_owned());
    JoinRecord::new(id, members, step, JoinFailurePolicy::Call, Vec::new())
}

async fn end(state: &CellerStateBackend, id: &JoinId) {
    assert!(state.claim_join(id, 60).await.unwrap().is_some());
    let done = state.finish_join(id, JoinState::Completed, None);
    done.await.unwrap();
}

/// Fails if the limit holds for each app alone, or if more goes than has to.
#[tokio::test]
async fn ids_of_removed_runs_keep_to_their_share() {
    let shop = shop();
    shop.submit(submission(0, "pay")).await;
    let fill = |app: &str, ids: usize| {
        let mut engine = shop.store.engine();
        engine.begin(None, shop.store.times());
        let done = engine.upkeep(|tx| {
            tx.enter(app)?;
            (1..=ids).try_for_each(|n| note(tx, &Id::from(&run_id(n))))
        });
        engine.end();
        done.unwrap();
    };
    fill("app", 2_500);
    fill("other", 400);
    shop.store.engine().rows_budget = 0;
    shop.store.tick();
    let ids = |engine: &Engine| -> Vec<usize> {
        let apps = engine.state.apps();
        let ids = apps.map(App::len::<Removed>);
        ids.filter(|ids| *ids > 0).collect()
    };
    assert_eq!(ids(&shop.store.engine()), [1_500, 400], "a slice per frame");
    for _ in 0..3 {
        shop.store.tick();
    }
    assert_eq!(ids(&shop.store.engine())[1], 400, "the larger app gives");
    let memory = |engine: &Engine| -> u64 {
        let apps = engine.state.apps();
        apps.map(App::memory_of::<Removed>).sum()
    };
    let memory = memory(&shop.store.engine());
    assert!((LEAST - 1_000..=LEAST).contains(&memory), "{memory}");
    let last = |app: &App| is_removed(app, &Id::from(&run_id(2_500)));
    assert!(shop.store.look(last), "the oldest go first");
    check(&shop.store.engine().state);
}

/// Fails if a join goes that is still needed: one that is open, one that does not have all
/// its members yet, or the one that whoever completes an open join may make again.
#[tokio::test]
async fn joins_that_are_over_keep_to_their_share_and_go_after_a_day() {
    let shop = shop();
    shop.store.audits.store(false, Ordering::Relaxed);
    let state = CellerStateBackend::new(shop.link.clone());
    let first = join("first", vec![run_id(1)]);
    let next = JoinRecord {
        join_id: first.join_id.next_in_chain(),
        members: vec![first.callback_invocation_id()],
        ..first.clone()
    };
    for join in [&first, &next] {
        assert!(state.create_join(join).await.unwrap());
    }
    end(&state, &next.join_id).await;
    let half = CreateJoin {
        join: join("half", vec![run_id(2)]),
        ended: vec![0],
        more: true,
    };
    shop.link.call(half).await.unwrap();
    let many: Vec<InvocationId> = (0..400).map(run_id).collect();
    for n in 0..60 {
        let join = join(&format!("join-{n:02}"), many.clone());
        assert!(state.create_join(&join).await.unwrap());
        end(&state, &join.join_id).await;
        shop.store.pass(1);
    }
    let ticks = || (0..20).for_each(|_| shop.store.tick());
    let there = |id: &str| {
        let id = Id::new(id);
        shop.store.look(|app| app.has::<JoinHead>(&id))
    };
    let needed = ["first", next.join_id.as_str(), "half"];

    shop.store.engine().rows_budget = 0;
    ticks();
    let memory = shop.store.look(joins::memory);
    assert!((LEAST - 20_000..=LEAST).contains(&memory), "{memory}");
    assert_eq!(needed.map(there), [true; 3]);
    assert_eq!(["join-00", "join-59"].map(there), [false, true]);
    check(&shop.store.engine().state);

    shop.store.engine().rows_budget = u64::MAX;
    shop.store.pass(DAY + 1);
    ticks();
    assert_eq!(needed.map(there), [true, true, false]);
    assert!(!there("join-59"));
    end(&state, &first.join_id).await;
    ticks();
    assert_eq!(needed.map(there), [true, false, false]);
    check(&shop.store.engine().state);
}

/// Fails if a trigger run goes whose run is not queued yet.
#[tokio::test]
async fn events_and_trigger_runs_keep_to_their_share() {
    let shop = shop();
    shop.store.audits.store(false, Ordering::Relaxed);
    let store = CellerTriggerStore::new(shop.link.clone());
    let at = |n: usize| DateTime::from_timestamp(1_000_000 + n as i64, 0).unwrap();
    let text = serde_json::json!({ "text": "x".repeat(1_000) });
    for n in 0..100 {
        let run = TriggerRunRecord {
            trigger_run_id: format!("firing-{n}").into(),
            trigger_id: TriggerDefinitionId::from("trigger"),
            task_id: task("plain"),
            logic: TriggerLogic::Or,
            arguments: text.clone(),
            participants: Vec::new(),
            claimed_at: at(n),
            executed_at: None,
            planned_invocation_id: Some(run_id(n)),
            // The oldest of all waits for its run.
            triggered_invocation_id: (n > 0).then(|| run_id(n)),
            atomic_service_run_id: None,
            atomic_service_runner_id: None,
            skipped_reason: None,
        };
        store.store_trigger_run(&run).await.unwrap();
        let event = EventRecord {
            event_id: format!("event-{n}"),
            event_code: "paid".into(),
            payload: text.clone(),
            timestamp: at(n),
            matched_condition_ids: vec!["paid".into(); n % 2],
            valid_condition_ids: Vec::new(),
            triggered_invocation_ids: Vec::new(),
            emitted_by_invocation_id: None,
            emitted_by_task_id: None,
            emitted_by_runner_id: None,
        };
        store.store_event(&event).await.unwrap();
    }
    shop.store.engine().rows_budget = 0;
    shop.store.tick();
    let memory = shop.store.look(triggers::memory);
    assert!((LEAST - 5_000..=LEAST).contains(&memory), "{memory}");
    let pending = store.pending_trigger_runs(None, PageSize::new(9)).await;
    assert_eq!(pending.unwrap().items.len(), 1);
    for (n, is_there) in [(1, false), (2, false), (99, true)] {
        let event = store.get_event(&format!("event-{n}")).await.unwrap();
        let run = store.get_trigger_run(&format!("firing-{n}").into()).await;
        let found = (event.is_some(), run.unwrap().is_some());
        assert_eq!(found, (is_there, is_there), "{n}");
    }
    check(&shop.store.engine().state);
}

/// Names stay for ever, so a store collects apps that nobody uses any more. Fails if each
/// frame looks at them.
#[tokio::test]
async fn an_app_whose_rows_are_gone_is_not_looked_at() {
    let shop = shop();
    let busy = |engine: &Engine| -> Vec<u32> {
        let apps = engine.state.busy_apps();
        apps.map(|app| app.no).collect()
    };
    let id = shop.submit(submission(1, "pay")).await;
    assert_eq!(busy(&shop.store.engine()), [STORE_APP, 1]);
    let state = CellerStateBackend::new(shop.link.clone());
    state.purge_invocation(&id).await.unwrap();
    shop.control.remove_invocation(&id).await.unwrap();
    // Its id is known for a week.
    shop.store.pass(7 * DAY + 1);
    shop.store.tick();
    let left = shop.store.look(App::sizes);
    let left: Vec<_> = left.into_iter().filter(|(_, rows)| *rows > 0).collect();
    assert_eq!(busy(&shop.store.engine()), [STORE_APP], "{left:?}");
    shop.submit(submission(2, "pay")).await;
    assert_eq!(busy(&shop.store.engine()), [STORE_APP, 1]);
}

/// Fails if the store guesses its memory from a few rows of each table.
#[tokio::test]
async fn a_large_row_counts_with_its_own_size() {
    let shop = shop();
    let state = CellerStateBackend::new(shop.link.clone());
    let memory = || shop.store.look(|app| app.memory);
    for n in 0..50 {
        let small = join(&format!("small-{n}"), vec![run_id(n)]);
        assert!(state.create_join(&small).await.unwrap());
    }
    let before = memory();
    let large = join("0", (1_000..1_400).map(run_id).collect());
    assert!(state.create_join(&large).await.unwrap());
    assert!(memory() - before > 2 * 400 * 10, "its members count");
    end(&state, &large.join_id).await;
    let removed = state.remove_finished_joins_of(&run_id(1_000)).await;
    assert_eq!(removed.unwrap(), 1);
    assert_eq!(memory(), before);
}
