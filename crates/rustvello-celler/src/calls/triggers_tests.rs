use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::trigger::{
    ConditionContext, CronCondition, EventCondition, EventContext, TriggerRunParticipant,
};
use rustvello_test_suite::whole::WholeTriggers;

use super::*;
use crate::memory::MemoryStore;

fn store() -> (Arc<MemoryStore>, CellerTriggerStore) {
    let store = Arc::new(MemoryStore::new());
    let link = Link::here(Arc::<MemoryStore>::clone(&store), "app");
    (store, CellerTriggerStore::new(link))
}

fn check(store: &MemoryStore) {
    let engine = store.engine();
    engine.state.audit().unwrap();
    assert_eq!(engine.state.recount(), engine.state.hash());
}

/// Numbers that look random and are the same in every run.
struct Dice(u64);
impl Dice {
    fn next(&mut self, below: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(0x5851_f42d_4c95_7f2d)
            .wrapping_add(0x1405_7b7e_f767_814f);
        (self.0 >> 33) as usize % below
    }
    fn maybe<T>(&mut self, value: impl FnOnce(&mut Self) -> T) -> Option<T> {
        (self.next(3) == 0).then(|| value(self))
    }
}

fn run_id(n: usize) -> InvocationId {
    InvocationId::from_string(format!("run-{n}"))
}

fn valid(condition: &str, n: usize) -> ValidCondition {
    ValidCondition::with_key(
        ConditionId::from(condition),
        ConditionContext::Event(EventContext {
            event_id: format!("event-{n}"),
            event_code: "paid".to_owned(),
            payload: serde_json::json!({ "n": n }),
        }),
        &format!("{n:06}"),
    )
}

fn event(n: usize, dice: &mut Dice) -> EventRecord {
    let matched = dice.next(2) == 0;
    let started = matched && dice.next(2) == 0;
    EventRecord {
        event_id: format!("event-{n}"),
        event_code: format!("code-{}", dice.next(3)),
        payload: serde_json::json!({ "n": n }),
        // Some at the same time.
        timestamp: time(1_000_000 + n as i64 / 3),
        matched_condition_ids: matched
            .then(|| ConditionId::from("c"))
            .into_iter()
            .collect(),
        valid_condition_ids: Vec::new(),
        triggered_invocation_ids: started.then(|| run_id(n)).into_iter().collect(),
        emitted_by_invocation_id: dice.maybe(|dice| run_id(dice.next(4))),
        emitted_by_task_id: None,
        emitted_by_runner_id: None,
    }
}

fn firing(n: usize, dice: &mut Dice) -> TriggerRunRecord {
    let participants = (0..dice.next(3))
        .map(|_| TriggerRunParticipant {
            context_type: "status".to_owned(),
            condition_id: ConditionId::from("c"),
            valid_condition_id: "v".to_owned(),
            event_id: dice.maybe(|dice| format!("event-{}", dice.next(4))),
            source_invocation_id: dice.maybe(|dice| run_id(dice.next(4))),
            context_summary: String::new(),
        })
        .collect();
    TriggerRunRecord {
        trigger_run_id: TriggerRunId::from(format!("firing-{n}")),
        trigger_id: TriggerDefinitionId::from("trigger"),
        task_id: TaskId::new("shop", "ship"),
        logic: rustvello_proto::trigger::TriggerLogic::Or,
        arguments: serde_json::json!({ "n": n }),
        participants,
        claimed_at: time(1_000_000 + n as i64 / 3),
        executed_at: None,
        planned_invocation_id: (dice.next(2) == 0).then(|| run_id(n)),
        triggered_invocation_id: dice.maybe(|dice| run_id(dice.next(4))),
        atomic_service_run_id: None,
        atomic_service_runner_id: None,
        skipped_reason: None,
    }
}

fn range(dice: &mut Dice, rows: usize) -> (Option<DateTime<Utc>>, Option<DateTime<Utc>>) {
    let at = |dice: &mut Dice| time(1_000_000 + dice.next(rows) as i64 / 3);
    (dice.maybe(at), dice.maybe(at))
}

/// All events that fit, one page after the other.
async fn events_of(
    store: &CellerTriggerStore,
    filter: &EventFilter,
    size: PageSize,
) -> Vec<EventRecord> {
    let (mut all, mut after) = (Vec::new(), None);
    loop {
        let page = store.list_events(filter, after.as_ref(), size).await;
        let page = page.unwrap();
        assert!(page.items.len() <= size.get());
        all.extend(page.items);
        after = page.next;
        if after.is_none() {
            return all;
        }
    }
}

/// All firings that fit, one page after the other.
async fn firings_of(
    store: &CellerTriggerStore,
    filter: &TriggerRunFilter,
    size: PageSize,
) -> Vec<TriggerRunRecord> {
    let (mut all, mut after) = (Vec::new(), None);
    loop {
        let page = store.list_trigger_runs(filter, after.as_ref(), size).await;
        let page = page.unwrap();
        assert!(page.items.len() <= size.get());
        all.extend(page.items);
        after = page.next;
        if after.is_none() {
            return all;
        }
    }
}

/// All firings that are pending, one page after the other.
async fn pending_of(store: &CellerTriggerStore, size: usize) -> Vec<TriggerRunRecord> {
    let (mut all, mut after) = (Vec::new(), None);
    loop {
        let page = store.pending_trigger_runs(after.as_ref(), PageSize::new(size));
        let page = page.await.unwrap();
        assert!(page.items.len() <= size);
        all.extend(page.items);
        after = page.next;
        if after.is_none() {
            return all;
        }
    }
}

#[tokio::test]
async fn a_query_of_events_gives_what_a_look_at_all_of_them_gives() {
    let (door, store) = store();
    let mut dice = Dice(5);
    let mut all = Vec::new();
    for n in 0..400 {
        let mut event = event(n, &mut dice);
        store.store_event(&event).await.unwrap();
        if dice.next(4) == 0 {
            // It matched after it was stored first.
            event.matched_condition_ids = vec![ConditionId::from("c")];
            store.store_event(&event).await.unwrap();
        }
        all.push(event);
    }
    check(&door);
    for _ in 0..300 {
        let (start, end) = range(&mut dice, 400);
        let filter = EventFilter {
            event_code: dice.maybe(|dice| format!("code-{}", dice.next(4))),
            emitted_by: dice.maybe(|dice| run_id(dice.next(5))),
            start,
            end,
            matched: dice.maybe(|dice| dice.next(2) == 0),
            triggered: dice.maybe(|dice| dice.next(2) == 0),
        };
        let fits = |event: &EventRecord| {
            filter
                .event_code
                .as_ref()
                .is_none_or(|code| *code == event.event_code)
                && (filter.emitted_by.is_none()
                    || filter.emitted_by == event.emitted_by_invocation_id)
                && filter.start.is_none_or(|start| event.timestamp >= start)
                && filter.end.is_none_or(|end| event.timestamp <= end)
                && filter.matched.is_none_or(|yes| event.is_matched() == yes)
                && filter
                    .triggered
                    .is_none_or(|yes| event.is_triggered() == yes)
        };
        let mut expected: Vec<&EventRecord> = all.iter().filter(|event| fits(event)).collect();
        let place = |event: &EventRecord| (event.timestamp, event.event_id.clone());
        expected.sort_by_key(|event| std::cmp::Reverse(place(event)));
        let size = PageSize::new(1 + dice.next(60));
        let found = events_of(&store, &filter, size).await;
        assert_eq!(found.iter().collect::<Vec<_>>(), expected, "{filter:?}");
    }
}

#[tokio::test]
async fn a_query_of_firings_gives_what_a_look_at_all_of_them_gives() {
    let (door, store) = store();
    let mut dice = Dice(6);
    let mut all = Vec::new();
    for n in 0..400 {
        let mut run = firing(n, &mut dice);
        store.store_trigger_run(&run).await.unwrap();
        if dice.next(4) == 0 {
            run.triggered_invocation_id = Some(run_id(dice.next(4)));
            store.store_trigger_run(&run).await.unwrap();
        }
        all.push(run);
        // A claim without a record is in no list.
        let bare = TriggerRunId::from(format!("bare-{n}"));
        store.claim_trigger_run(&bare).await.unwrap();
    }
    check(&door);
    for _ in 0..300 {
        let (start, end) = range(&mut dice, 400);
        let filter = TriggerRunFilter {
            event_id: dice.maybe(|dice| format!("event-{}", dice.next(5))),
            source: dice.maybe(|dice| run_id(dice.next(5))),
            started: dice.maybe(|dice| run_id(dice.next(5))),
            start,
            end,
        };
        let fits = |run: &TriggerRunRecord| {
            let (event, source) = (filter.event_id.as_deref(), filter.source.as_ref());
            event.is_none_or(|id| run.event_ids().contains(&id))
                && source.is_none_or(|id| run.source_invocation_ids().contains(&id))
                && (filter.started.is_none() || filter.started == run.triggered_invocation_id)
                && filter.start.is_none_or(|start| run.claimed_at >= start)
                && filter.end.is_none_or(|end| run.claimed_at <= end)
        };
        let mut expected: Vec<&TriggerRunRecord> = all.iter().filter(|run| fits(run)).collect();
        let place = |run: &TriggerRunRecord| (run.claimed_at, run.trigger_run_id.clone());
        expected.sort_by_key(|run| std::cmp::Reverse(place(run)));
        let size = PageSize::new(1 + dice.next(60));
        let found = firings_of(&store, &filter, size).await;
        assert_eq!(found.iter().collect::<Vec<_>>(), expected, "{filter:?}");
    }
    let mut waiting: Vec<_> = all.iter().filter(|run| run.is_pending()).collect();
    waiting.sort_by_key(|run| (run.claimed_at, run.trigger_run_id.clone()));
    for size in [1, 2, 7, 1_000] {
        let pending = pending_of(&store, size).await;
        assert_eq!(pending.iter().collect::<Vec<_>>(), waiting, "{size}");
    }
}

/// Fails if a claim that never got its record stays for ever, or if the store looks at all
/// that are pending to find the others.
#[tokio::test]
async fn old_firings_go_but_not_those_that_are_pending() {
    let (door, store) = store();
    let mut dice = Dice(8);
    for n in 0..60 {
        let mut run = firing(n, &mut dice);
        run.planned_invocation_id = Some(run_id(n));
        run.triggered_invocation_id = (n % 3 > 0).then(|| run_id(n));
        store.store_trigger_run(&run).await.unwrap();
        let bare = TriggerRunId::from(format!("bare-{n}"));
        assert!(store.claim_trigger_run(&bare).await.unwrap());
    }
    let pending = pending_of(&store, 1_000).await;
    let hour = chrono::Duration::hours(1);
    let forget = |limit| store.forget_events(Utc::now() + hour, limit);
    assert_eq!(forget(30).await.unwrap(), 30);
    assert_eq!(forget(1_000).await.unwrap(), 40 + 60 - 30);
    assert_eq!(forget(1_000).await.unwrap(), 0);
    assert_eq!(pending.len(), 20);
    assert_eq!(pending_of(&store, 1_000).await, pending);
    assert_eq!(door.engine().state.app(1).unwrap().len::<Firing>(), 20);
    check(&door);
}

#[tokio::test]
async fn a_list_longer_than_one_answer_comes_whole() {
    let (door, store) = store();
    let mut dice = Dice(7);
    let rows = 2 * SLICE + 7;
    for n in 0..rows {
        let mut run = firing(n, &mut dice);
        run.planned_invocation_id = Some(run_id(n));
        run.triggered_invocation_id = None;
        store.store_trigger_run(&run).await.unwrap();
        store.store_event(&event(n, &mut dice)).await.unwrap();
    }
    let (all_runs, all_events) = (TriggerRunFilter::default(), EventFilter::default());
    let most = PageSize::new(1_000);
    assert_eq!(firings_of(&store, &all_runs, most).await.len(), rows);
    assert_eq!(events_of(&store, &all_events, most).await.len(), rows);
    assert_eq!(pending_of(&store, 1_000).await.len(), rows);
    store.purge().await.unwrap();
    assert!(events_of(&store, &all_events, most).await.is_empty());
    assert!(pending_of(&store, 1).await.is_empty());
    check(&door);
}

#[tokio::test]
async fn a_used_condition_is_remembered_until_it_is_forgotten() {
    let (door, store) = store();
    let used: Vec<ValidCondition> = (0..SLICE + 3).map(|n| valid("c", n)).collect();
    for vc in &used {
        store.record_valid_condition(vc).await.unwrap();
    }
    let ids: Vec<String> = used
        .iter()
        .map(|vc| vc.valid_condition_id.clone())
        .collect();
    store.clear_valid_conditions(&ids).await.unwrap();
    store.record_valid_condition(&used[0]).await.unwrap();
    assert!(store.get_valid_conditions().await.unwrap().is_empty());
    let hour = chrono::Duration::hours(1);
    let forgotten = store.forget_consumed_conditions(Utc::now() - hour).await;
    assert_eq!(forgotten.unwrap(), 0);
    let forgotten = store.forget_consumed_conditions(Utc::now() + hour).await;
    assert_eq!(forgotten.unwrap(), used.len() as u64);
    store.record_valid_condition(&used[0]).await.unwrap();
    assert_eq!(store.get_valid_conditions().await.unwrap().len(), 1);
    check(&door);
}

/// A page of one condition shows nothing of the others, and ends early when its texts
/// are large (rule 27).
#[tokio::test]
async fn conditions_that_came_true_come_in_pages_of_their_own() {
    let (door, store) = store();
    // An id can be the start of another one.
    let counts = [("a", 5), ("a1", SLICE + 9), ("b", 1)];
    for (condition, count) in counts {
        for n in 0..count {
            let vc = valid(condition, n);
            store.record_valid_condition(&vc).await.unwrap();
        }
    }
    let first = store.satisfied_conditions(None, PageSize::new(2)).await;
    let first = first.unwrap();
    assert_eq!(first.items, ["a", "a1"].map(ConditionId::from));
    let rest = store.satisfied_conditions(first.next.as_ref(), PageSize::new(2));
    let rest = rest.await.unwrap();
    assert_eq!(
        (rest.items, rest.next),
        (vec![ConditionId::from("b")], None)
    );
    for (condition, count) in counts {
        let condition = ConditionId::from(condition);
        let (mut ids, mut after): (Vec<String>, Option<String>) = (Vec::new(), None);
        loop {
            let page = store
                .valid_conditions(&condition, after.as_deref(), PageSize::new(400))
                .await
                .unwrap();
            assert!(page.items.iter().all(|vc| vc.condition_id == condition));
            ids.extend(page.items.into_iter().map(|vc| vc.valid_condition_id));
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert!(ids.is_sorted_by(|a, b| a < b));
        assert_eq!(ids.len(), count);
    }
    let all: usize = counts.iter().map(|(_, count)| count).sum();
    assert_eq!(store.get_valid_conditions().await.unwrap().len(), all);

    let mut large = valid("large", 0);
    for n in 0..3 {
        large.valid_condition_id = format!("large-{n}");
        large.context = ConditionContext::Event(EventContext {
            event_id: "event".to_owned(),
            event_code: "paid".to_owned(),
            payload: serde_json::json!("x".repeat(MUCH / 2)),
        });
        store.record_valid_condition(&large).await.unwrap();
    }
    let page = store
        .valid_conditions(&large.condition_id, None, PageSize::MAX)
        .await
        .unwrap();
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.next.as_deref(), Some("large-1"));
    check(&door);
}

#[tokio::test]
async fn a_claim_records_and_uses_up_in_one_step() {
    let (door, store) = store();
    let vc = valid("c", 1);
    store.record_valid_condition(&vc).await.unwrap();
    let mut run = firing(1, &mut Dice(1));
    run.planned_invocation_id = Some(run_id(1));
    run.triggered_invocation_id = None;
    let runs = [run.clone()];
    let consumed = [vc.valid_condition_id.clone()];
    let tries = (0..8).map(|_| {
        let (store, runs, consumed) = (store.clone(), runs.clone(), consumed.clone());
        tokio::spawn(async move {
            store
                .claim_trigger_runs_with_records(&runs, &consumed)
                .await
                .unwrap()
        })
    });
    let mut won = 0;
    for tried in tries.collect::<Vec<_>>() {
        won += usize::from(tried.await.unwrap()[0]);
    }
    assert_eq!(won, 1);
    assert!(store.get_valid_conditions().await.unwrap().is_empty());
    assert_eq!(pending_of(&store, 9).await, runs);

    // A claim that lost its record gets it from the next evaluation.
    let mut other = run.clone();
    other.trigger_run_id = TriggerRunId::from("claimed-only");
    let claim = store.claim_trigger_run(&other.trigger_run_id).await;
    assert!(claim.unwrap());
    let claimed = store
        .claim_trigger_runs_with_records(std::slice::from_ref(&other), &[])
        .await;
    assert_eq!(claimed.unwrap(), [false]);
    let found = store.get_trigger_run(&other.trigger_run_id).await.unwrap();
    assert_eq!(found, Some(other));
    check(&door);
}

#[tokio::test]
async fn conditions_are_found_by_what_they_watch() {
    let (door, store) = store();
    let mut ids = Vec::new();
    for n in 0..SLICE + 2 {
        let cron = TriggerCondition::Cron(CronCondition {
            cron_expression: format!("{n} * * * *"),
            min_interval_seconds: 50,
        });
        ids.push(store.register_condition(&cron).await.unwrap());
    }
    for code in ["paid", "paid-late"] {
        let event = TriggerCondition::Event(EventCondition {
            event_code: code.to_owned(),
            payload_filter: None,
        });
        store.register_condition(&event).await.unwrap();
    }
    assert_eq!(store.get_cron_conditions().await.unwrap().len(), ids.len());
    for id in &ids {
        assert!(store.get_condition(id).await.unwrap().is_some());
    }
    let paid = store.get_event_conditions("paid").await.unwrap();
    assert_eq!(paid.len(), 1);
    assert_eq!(paid[0].1.condition_id(), paid[0].0);
    check(&door);
}

/// Page after page gives what a look at all of them gives, also when many are of one
/// moment, of which the index knows only the hash of their ids.
#[tokio::test]
async fn pages_of_events_and_firings_have_each_once_in_order() {
    let (door, store) = store();
    let mut dice = Dice(8);
    let (mut events, mut firings) = (Vec::new(), Vec::new());
    for n in 0..60 {
        let (mut event, mut run) = (event(n, &mut dice), firing(n, &mut dice));
        // Up to 20 at the same time.
        (event.timestamp, run.claimed_at) = (time(n as i64 / 20), time(n as i64 / 20));
        store.store_event(&event).await.unwrap();
        store.store_trigger_run(&run).await.unwrap();
        events.push((event.timestamp, event.event_id));
        firings.push((run.claimed_at, run.trigger_run_id));
    }
    events.sort_by(|a, b| b.cmp(a));
    firings.sort_by(|a, b| b.cmp(a));
    for size in [1, 7, 20, 60].map(PageSize::new) {
        let (filter, mut after, mut found) = (EventFilter::default(), None, Vec::new());
        loop {
            let page = store.list_events(&filter, after.as_ref(), size).await;
            let page = page.unwrap();
            assert!(page.items.len() <= size.get());
            let lines = page.items.into_iter();
            found.extend(lines.map(|event| (event.timestamp, event.event_id)));
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(found, events, "{size:?}");

        let (filter, mut after, mut found) = (TriggerRunFilter::default(), None, Vec::new());
        loop {
            let page = store.list_trigger_runs(&filter, after.as_ref(), size).await;
            let page = page.unwrap();
            assert!(page.items.len() <= size.get());
            let lines = page.items.into_iter();
            found.extend(lines.map(|run| (run.claimed_at, run.trigger_run_id)));
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(found, firings, "{size:?}");
    }
    // A place behind the end of the asked time does not make the list longer.
    let early = EventFilter {
        end: Some(time(0)),
        ..EventFilter::default()
    };
    let late = EventCursor::new(time(2), String::new());
    let page = store.list_events(&early, Some(&late), PageSize::MAX).await;
    assert_eq!(page.unwrap().items.len(), 20);
    check(&door);
}

/// Rule 27, and a process that dies in the middle: the next one claims the rest.
#[tokio::test]
async fn many_firings_are_claimed_in_slices_and_none_twice() {
    let (door, store) = store();
    let count = 2 * SLICE + 5;
    let mut consumed = Vec::new();
    let mut runs = Vec::new();
    for n in 0..count {
        let vc = valid("c", n);
        store.record_valid_condition(&vc).await.unwrap();
        let mut run = firing(n, &mut Dice(1));
        run.planned_invocation_id = Some(run_id(n));
        run.triggered_invocation_id = None;
        run.participants = vec![TriggerRunParticipant {
            context_type: "event".to_owned(),
            condition_id: ConditionId::from("c"),
            valid_condition_id: vc.valid_condition_id.clone(),
            event_id: None,
            source_invocation_id: None,
            context_summary: String::new(),
        }];
        consumed.push(vc.valid_condition_id);
        runs.push(run);
    }
    assert!(fires_for_each(&runs, &consumed));
    // The first slice of a process that died after it.
    let first = ClaimFirings {
        runs: runs[..SLICE]
            .iter()
            .map(|run| NewFiring::new(run).unwrap())
            .collect(),
        consumed: Vec::new(),
    };
    store.link.call(first).await.unwrap();
    let left = || door.engine().state.app(1).unwrap().len::<Valid>();
    assert_eq!(left(), count);
    let claimed = store
        .claim_trigger_runs_with_records(&runs, &consumed)
        .await
        .unwrap();
    assert!(claimed[..SLICE].iter().all(|first| !first));
    assert!(claimed[SLICE..].iter().all(|first| *first));
    assert_eq!(claimed.len(), count);
    assert_eq!(left(), 0);
    assert_eq!(pending_of(&store, 1_000).await.len(), count);
    // One that needs all its conditions uses up more than its firing names.
    assert!(!fires_for_each(&runs[1..], &consumed));
    check(&door);
}

/// Rule 27: an offset is passed over in slices.
#[tokio::test]
async fn notes_far_behind_are_the_right_ones() {
    let (door, store) = store();
    let count = 700;
    {
        let mut engine = door.engine();
        engine
            .upkeep(|tx| {
                tx.enter("app")?;
                for n in 0..STEPS + count {
                    let json = tx.put_body(b"{}")?;
                    let id = Arc::from(format!("note-{n:06}"));
                    tx.put(Note {
                        id,
                        at: n as i64 / 3,
                        json,
                    })?;
                }
                Ok(())
            })
            .unwrap();
        let _ = engine.end();
    }
    for skip in [
        0,
        5,
        STEPS - 1,
        STEPS,
        STEPS + 1,
        STEPS + 500,
        STEPS + count,
        usize::MAX,
    ] {
        let (mut left, mut after, mut places, mut found) = (skip as u64, None, 0, 0);
        loop {
            let (before, limit) = (i64::MAX, 9 - found as u64);
            let call = OpenReports {
                before,
                after,
                skip: left,
                limit,
            };
            let (texts, skipped, next) = store.link.call(call).await.unwrap();
            left -= skipped;
            places += skipped as usize;
            found += texts.len();
            after = next;
            if after.is_none() || found == 9 {
                break;
            }
        }
        let rows = STEPS + count;
        assert_eq!(
            (places, found),
            (skip.min(rows), rows.saturating_sub(skip).min(9))
        );
    }
    check(&door);
}
