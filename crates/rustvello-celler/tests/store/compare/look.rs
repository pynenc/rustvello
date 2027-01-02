//! Everything a monitor, a worker or a caller can ask, in one answer.
//!
//! Long lists are read page after page, with pages so small that most lists have several.
//! Lines in the order of a time that the caller gave (events, parked runs, entries of a
//! history) are compared in that order. Lines in the order of the backend's own clock are
//! not: runs of one block have the same time in one backend and different ones in the
//! other. There each backend is looked at alone ([`in_order`]), and the lines are compared
//! in any order.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{
    ActiveRunnerFilter, EventCursor, EventFilter, HistoryCursor, Order, Page, PageSize, RunCursor,
    RunFilter, RunRow, RunnerFilter, RunsOf, SinceCursor, StaleRun, TimeRange, TriggerRunCursor,
    TriggerRunFilter, TurnCursor, WorkflowRun, WorkflowRunCursor,
};
use rustvello_core::rate::{RateLimitQuery, RateWait};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};
use rustvello_proto::trigger::ConditionId;
use serde_json::{json, Map, Value};

use super::names::{self, HOUR, RUNS};
use super::say::Say;
use crate::common::Backends;

/// Reaches back before the times that the caller gives.
pub const EVER: Duration = Duration::from_secs(1_700_000_000);

/// More than there is of anything.
const MANY: u64 = 1_000_000;

const QUEUED: [InvocationStatus; 3] = [
    InvocationStatus::Registered,
    InvocationStatus::Rerouted,
    InvocationStatus::Retry,
];

/// All lines of a list, in pages of `size`.
async fn walk<T, C, F>(
    size: usize,
    page: impl Fn(Option<C>, PageSize) -> F,
) -> RustvelloResult<Vec<T>>
where
    F: Future<Output = RustvelloResult<Page<T, C>>>,
{
    const MOST_PAGES: usize = 1_000;
    let (mut lines, mut after) = (Vec::new(), None);
    for _ in 0..MOST_PAGES {
        let found = page(after, PageSize::new(size)).await?;
        if found.items.len() > size {
            return Err(RustvelloError::state_backend("a page is too large"));
        }
        lines.extend(found.items);
        after = found.next;
        if after.is_none() {
            return Ok(lines);
        }
    }
    Err(RustvelloError::state_backend("the pages do not end"))
}

/// Whether each line is there once, and in the order of the list.
fn in_order<T, C: Ord>(
    lines: &RustvelloResult<Vec<T>>,
    order: Order,
    place: impl Fn(&T) -> C,
) -> bool {
    let follows = |one: &T, next: &T| match order {
        Order::OldestFirst => place(one) < place(next),
        Order::NewestFirst => place(one) > place(next),
    };
    let lines = lines.as_ref();
    lines.is_ok_and(|lines| lines.is_sorted_by(follows))
}

pub async fn everything(on: &Backends, say: &Say) -> Value {
    let runs: Vec<InvocationId> = (0..=RUNS).map(names::run).collect();
    let mut all = Map::new();
    for (n, id) in runs.iter().enumerate() {
        all.insert(format!("run {n}"), run(on, say, id).await);
    }
    for n in 0..names::TASKS {
        all.insert(format!("task {n}"), task(on, say, n).await);
    }
    for n in 0..names::RUNNERS {
        all.insert(format!("worker {n}"), worker(on, say, n).await);
    }
    all.insert("runs".into(), lists(on, say, &runs).await);
    all.insert("at once".into(), at_once(on, say, &runs).await);
    all.insert("history".into(), history(on, say).await);
    all.insert("workers".into(), workers(on, say).await);
    all.insert("queues".into(), queues(on, say).await);
    all.insert("rates".into(), rates(on, say, &runs).await);
    all.insert("joins".into(), joins(on, say).await);
    all.insert("triggers".into(), triggers(on, say).await);
    all.insert("events".into(), events(on, say).await);
    all.insert("payloads".into(), payloads(on, say).await);
    all.into()
}

async fn run(on: &Backends, say: &Say, id: &InvocationId) -> Value {
    let (state, control) = (&on.state, &on.control);
    let mut data = Map::new();
    let keys = names::DATA_KEYS
        .into_iter()
        .chain(["signal:paid", rustvello_core::suspension::WAITING_KEY]);
    for key in keys {
        let value = state.get_workflow_data(id, key).await;
        data.insert(key.to_owned(), say.answer(value));
    }
    let invocation = state.get_invocation(id).await;
    let (call, same_call) = match &invocation {
        Ok(invocation) => (
            say.answer(state.get_call(&invocation.call_id).await),
            runs_of(on, say, RunFilter::of_call(invocation.call_id.clone())).await,
        ),
        Err(_) => (Value::Null, Value::Null),
    };
    let entries = |order| async move {
        let entries = walk(4, |after: Option<HistoryCursor>, size| async move {
            state.list_history(id, after.as_ref(), size, order).await
        });
        say.answer(entries.await)
    };
    let waiters = walk(2, |after: Option<InvocationId>, size| async move {
        control.list_waiters(id, after.as_ref(), size).await
    });
    json!({
        "status": say.answer(control.get_invocation_status(id).await),
        "retries": say.answer(control.get_invocation_retries(id).await),
        "invocation": say.answer(invocation),
        "call": call,
        "same call": same_call,
        "result": say.answer(state.get_result(id).await),
        "error": say.answer(state.get_error(id).await),
        "history": entries(Order::OldestFirst).await,
        "history from its end": entries(Order::NewestFirst).await,
        "carry": say.answer(state.get_retry_carry(id).await),
        "data": data,
        "waiters": say.answer(waiters.await),
        "has waiters": say.answer(control.has_waiters(id).await),
        "joins": say.answer(state.get_member_joins(id).await),
        "members": related(on, say, RunsOf::Workflow(id.clone())).await,
        "children": related(on, say, RunsOf::Parent(id.clone())).await,
    })
}

/// The runs that fit, and how many. When they were submitted is left out: a run that came
/// in by three calls has the time of the first one here and that of the last one there.
async fn runs_of(on: &Backends, say: &Say, filter: RunFilter) -> Value {
    let filter = &filter;
    let rows = walk(5, |after: Option<RunCursor>, size| async move {
        on.control.list_runs(filter, after.as_ref(), size).await
    });
    let rows = rows.await;
    let in_order = in_order(&rows, Order::NewestFirst, RunRow::cursor);
    let without_time = |row: RunRow| RunRow {
        submitted: names::day(0),
        ..row
    };
    let rows = rows.map(|rows| rows.into_iter().map(without_time).collect());
    json!({
        "in order": in_order,
        "all": say.set::<RunRow>(rows),
        "count": say.answer(on.control.count_runs(filter, MANY).await),
        "count to 2": say.answer(on.control.count_runs(filter, 2).await),
    })
}

async fn related(on: &Backends, say: &Say, of: RunsOf) -> Value {
    let of = &of;
    let runs = walk(2, |after: Option<RunCursor>, size| async move {
        on.state.list_related(of, after.as_ref(), size).await
    });
    let runs = runs.await;
    let in_order = in_order(&runs, Order::NewestFirst, |run| {
        RunCursor::new(run.created_at, run.invocation_id.clone())
    });
    json!({
        "in order": in_order,
        "all": say.set(runs),
        "count": say.answer(on.state.count_related(of, MANY).await),
        "count to 1": say.answer(on.state.count_related(of, 1).await),
    })
}

async fn by_status(on: &Backends, say: &Say, task: Option<&TaskId>, most: u64) -> Value {
    let counts = on.control.count_by_status(task, most).await;
    // A status without runs may be left out.
    say.set(counts.map(|mut counts| {
        counts.retain(|(_, count)| count.number() > 0);
        counts
    }))
}

/// The run that a submit finds in place of its own. Of several, two backends may name
/// different ones (runs of one block), so it is only said whether it fits.
async fn existing(
    on: &Backends,
    say: &Say,
    task: usize,
    by: Option<&SerializedArguments>,
) -> Value {
    let of = names::task(task);
    let id = match on.control.find_existing(&of, by, &QUEUED).await {
        Ok(Some(id)) => id,
        other => return say.answer(other),
    };
    let status = on.control.get_invocation_status(&id).await;
    let is_queued = status.is_ok_and(|now| QUEUED.contains(&now.status));
    let fits = names::run_no(&id).is_some_and(|run| {
        let is_limited_so = by.is_none() || names::limited_by(run).as_ref() == by;
        names::task_of(run) == task && is_limited_so
    });
    json!({ "one that fits": is_queued && fits })
}

async fn parked_keys(on: &Backends, say: &Say, task: Option<&TaskId>) -> Value {
    let keys = walk(2, |after: Option<(TaskId, String)>, size| async move {
        on.control.parked_keys(task, after.as_ref(), size).await
    });
    say.answer(keys.await)
}

async fn task(on: &Backends, say: &Say, n: usize) -> Value {
    let id = &names::task(n);
    let (state, control, broker) = (&on.state, &on.control, &on.broker);
    let mut keys = BTreeMap::new();
    for run in (0..RUNS).filter(|run| names::task_of(*run) == n) {
        let parked = names::parked(run, 1, 0);
        keys.insert(parked.cc_key, names::limited_by(run));
    }
    let mut limits = Map::new();
    for (key, by) in &keys {
        let mut free = Vec::new();
        for limit in [1, 2] {
            let config = super::step::limit(limit);
            let answer = control.check_running_concurrency(id, &config, by.as_ref());
            free.push(say.answer(answer.await));
        }
        let parked = walk(2, |after: Option<SinceCursor>, size| async move {
            control.list_parked(id, key, after.as_ref(), size).await
        });
        let one = json!({
            "free": free,
            "queued": existing(on, say, n, by.as_ref()).await,
            "parked": say.answer(parked.await),
            "parked first": say.answer(control.oldest_parked(id, key).await),
        });
        limits.insert(key.clone(), one);
    }
    let running = [InvocationStatus::Running];
    let of_task = || RunFilter::of_task(id.clone());
    let flows = walk(2, |after: Option<WorkflowRunCursor>, size| async move {
        state.list_workflow_runs(id, after.as_ref(), size).await
    });
    let flows = flows.await;
    json!({
        "runs": runs_of(on, say, of_task()).await,
        "running": runs_of(on, say, of_task().with_statuses(&running)).await,
        "waiting": runs_of(on, say, of_task().with_statuses(&QUEUED)).await,
        "by status": by_status(on, say, Some(id), 2).await,
        "in queues": say.answer(broker.count_invocations(Some(id)).await),
        "limits": limits,
        "has parked": say.answer(control.has_parked(id).await),
        "parked keys": parked_keys(on, say, Some(id)).await,
        "flows in order": in_order(&flows, Order::NewestFirst, WorkflowRun::cursor),
        "flows": say.set(flows),
        "count of flows": say.answer(state.count_runs_of_type(id, MANY).await),
        "count of flows to 1": say.answer(state.count_runs_of_type(id, 1).await),
        "conditions": say.set(on.triggers.get_conditions_for_task(id).await),
    })
}

async fn contexts(on: &Backends, say: &Say, parent: Option<&str>, prefix: Option<&str>) -> Value {
    let filter = &RunnerFilter {
        parent: parent.map(str::to_owned),
        id_prefix: prefix.map(str::to_owned),
    };
    let found = walk(1, |after: Option<RunnerId>, size| async move {
        let after = after.as_ref();
        on.state.list_runner_contexts(filter, after, size).await
    });
    say.answer(found.await)
}

async fn turns(on: &Backends, say: &Say, runner: Option<&RunnerId>) -> Value {
    let turns = walk(3, |after: Option<TurnCursor>, size| async move {
        on.control.service_turns(runner, after.as_ref(), size).await
    });
    say.answer(turns.await)
}

async fn worker(on: &Backends, say: &Say, n: usize) -> Value {
    let runner = names::runner(n);
    let id = runner.as_str();
    let state = &on.state;
    let attempts = walk(3, |after: Option<HistoryCursor>, size| async move {
        state.list_attempts(id, after.as_ref(), size).await
    });
    json!({
        "context": say.answer(state.get_runner_context(id).await),
        "slots": contexts(on, say, Some(id), None).await,
        "attempts": say.answer(attempts.await),
        "count": say.answer(state.count_attempts(id, MANY).await),
        "count to 2": say.answer(state.count_attempts(id, 2).await),
        "referenced": say.answer(state.runner_is_referenced(id).await),
        "turns": turns(on, say, Some(&runner)).await,
    })
}

async fn lists(on: &Backends, say: &Say, runs: &[InvocationId]) -> Value {
    let (state, control) = (&on.state, &on.control);
    let mut each_status = Map::new();
    for status in ALL_STATUSES {
        let filter = RunFilter::default().with_statuses(&[*status]);
        each_status.insert(status.to_string(), runs_of(on, say, filter).await);
    }
    let ends = InvocationStatus::final_statuses();
    let ended = RunFilter::default().with_statuses(ends);
    let (from, now) = (names::day(0), Utc::now() + TimeDelta::hours(1));
    let types = walk(1, |after: Option<TaskId>, size| async move {
        state.workflow_types(after.as_ref(), size).await
    });
    json!({
        "all": runs_of(on, say, RunFilter::default()).await,
        "of a status": each_status,
        "ended": runs_of(on, say, ended).await,
        "by status": by_status(on, say, None, MANY).await,
        "statuses": say.set(control.get_invocation_statuses(runs).await),
        "ended of these": say.set(control.filter_by_status(runs, ends).await),
        "blocking": say.set(control.get_blocking_invocations(1000).await),
        "waited for": say.answer(control.get_waited_for(1000).await),
        "first waited for": say.answer(control.get_waited_for(2).await),
        "due for purge": say.answer(control.due_for_purge(now, 1000).await),
        "first due": say.answer(control.due_for_purge(now, 2).await),
        "not due": say.answer(control.due_for_purge(from, 1000).await),
        "types of flows": say.answer(types.await),
        "apps": say.set(state.get_all_app_infos().await),
        "app 0": say.answer(state.get_app_info("app-0").await),
        "parked keys": parked_keys(on, say, None).await,
    })
}

/// Many lines in one question, as a page of the monitor asks them.
async fn at_once(on: &Backends, say: &Say, ids: &[InvocationId]) -> Value {
    let state = &on.state;
    let runs = state.get_invocations(ids).await;
    let calls = runs.iter().flatten().map(|run| &run.call_id);
    let calls: BTreeMap<String, CallId> =
        calls.map(|call| (call.to_string(), call.clone())).collect();
    let calls: Vec<CallId> = calls.into_values().collect();
    let workers: Vec<String> = (0..=names::RUNNERS)
        .map(|n| names::runner(n).as_str().to_owned())
        .collect();
    json!({
        "runs": say.set(runs),
        "calls": say.set(state.get_calls(&calls).await),
        "errors": say.set(state.get_errors(ids).await),
        "last of the histories": say.set(state.get_histories(ids, PageSize::new(2)).await),
        "workers": say.set(state.get_runner_contexts(&workers).await),
    })
}

async fn history(on: &Backends, say: &Say) -> Value {
    let entries = |to: DateTime<Utc>, size, order| async move {
        let range = TimeRange::new(names::day(1), to);
        let entries = walk(size, |after: Option<HistoryCursor>, size| async move {
            let after = after.as_ref();
            on.state.history_page(range, after, size, order).await
        });
        say.answer(entries.await)
    };
    let now = Utc::now() + TimeDelta::hours(1);
    json!({
        "all": entries(now, 40, Order::OldestFirst).await,
        "all from its end": entries(now, 40, Order::NewestFirst).await,
        "old": entries(names::day(9), 2, Order::OldestFirst).await,
        "old from its end": entries(names::day(9), 2, Order::NewestFirst).await,
    })
}

async fn alive(on: &Backends, say: &Say, seen_within: Duration, services: Option<bool>) -> Value {
    let filter = &ActiveRunnerFilter {
        seen_within,
        can_run_atomic_service: services,
    };
    let workers = walk(2, |after: Option<RunnerId>, size| async move {
        let after = after.as_ref();
        on.control.list_active_runners(filter, after, size).await
    });
    say.answer(workers.await)
}

async fn stale(on: &Backends, say: &Say, status: InvocationStatus, older: Duration) -> Value {
    let runs = walk(2, |after: Option<SinceCursor>, size| async move {
        let after = after.as_ref();
        on.control.stale_runs(status, older, after, size).await
    });
    let runs = runs.await;
    json!({
        "in order": in_order(&runs, Order::OldestFirst, StaleRun::cursor),
        "all": say.set(runs),
    })
}

async fn workers(on: &Backends, say: &Say) -> Value {
    use InvocationStatus::{Pending, PendingRecovery, Running, RunningRecovery};

    let mut lost = Map::new();
    for status in [Pending, PendingRecovery, Running, RunningRecovery] {
        let long = stale(on, say, status, HOUR).await;
        let any = stale(on, say, status, Duration::ZERO).await;
        lost.insert(status.to_string(), json!({ "long": long, "any": any }));
    }
    json!({
        "alive": alive(on, say, HOUR, None).await,
        "with services": alive(on, say, HOUR, Some(true)).await,
        "ever, without": alive(on, say, EVER, Some(false)).await,
        "count": say.answer(on.control.count_active_runners(3600).await),
        "turns": turns(on, say, None).await,
        "contexts": contexts(on, say, None, None).await,
        "named worker": contexts(on, say, None, Some("worker")).await,
        "named er-1": contexts(on, say, None, Some("er-1")).await,
        "slots named worker-1": contexts(on, say, Some("worker-0"), Some("worker-1")).await,
        "lost": lost,
    })
}

async fn queues(on: &Backends, say: &Say) -> Value {
    let named =
        |names: &[&str]| -> Vec<String> { names.iter().map(|name| (*name).to_owned()).collect() };
    let broker = &on.broker;
    let two = named(&["critical", "slow"]);
    let task = names::task(0);
    let mut each = Map::new();
    for queue in names::QUEUES {
        let count = broker
            .count_invocations_in_queues(&named(&[queue]), None)
            .await;
        each.insert(queue.to_owned(), say.answer(count));
    }
    json!({
        "all": say.answer(broker.count_invocations(None).await),
        "each": each,
        "of two": say.answer(broker.count_invocations_in_queues(&two, None).await),
        "of a task": say.answer(broker.count_invocations_in_queues(&two, Some(&task)).await),
    })
}

/// SQLite says of a run that a worker was handed when the worker's minute ends,
/// not when the run was due. Such a run was due already.
fn due_or_handed_out(mut waits: Vec<RateWait>) -> Vec<RateWait> {
    let lease = Utc::now() + TimeDelta::seconds(60);
    for wait in &mut waits {
        wait.due = wait.due.map(|due| due.max(lease));
    }
    waits
}

async fn rates(on: &Backends, say: &Say, runs: &[InvocationId]) -> Value {
    let rates = &on.rates;
    let of = |n: usize| RateLimitQuery {
        task_id: Some(names::task(n)),
        ..RateLimitQuery::default()
    };
    let second = RateLimitQuery {
        task_id: None,
        limit: 1,
        offset: 1,
    };
    let after = names::rate_key(0);
    json!({
        "lines": say.answer(rates.lines(None, 100).await),
        "first line": say.answer(rates.lines(None, 1).await),
        "next line": say.answer(rates.lines(Some(&after), 100).await),
        "limits": say.answer(rates.list_rate_limits(&RateLimitQuery::default()).await),
        "of the task": say.answer(rates.list_rate_limits(&of(names::RATED)).await),
        "of another": say.answer(rates.list_rate_limits(&of(0)).await),
        "second": say.answer(rates.list_rate_limits(&second).await),
        "key 0": say.answer(rates.get_rate_limit(&names::rate_key(0)).await),
        "key 1": say.answer(rates.get_rate_limit(&names::rate_key(1)).await),
        "waits": say.set(rates.rate_waits(runs).await.map(due_or_handed_out)),
        "by task": say.answer(rates.waiting_by_task(10).await),
    })
}

async fn joins(on: &Backends, say: &Say) -> Value {
    let mut each = Vec::new();
    for n in 0..names::JOINS {
        let join = on.state.get_join(&names::join_id(n)).await;
        let step = names::join(n).callback_invocation_id();
        let step = rustvello_proto::join::JoinRecord::step_key(&step);
        let starts = on.state.get_member_joins(&step).await;
        each.push(json!([say.answer(join), say.answer(starts)]));
    }
    json!({
        "each": each,
        "open": say.set(on.state.get_open_joins(1000).await),
        "how many of 2": say.count(on.state.get_open_joins(2).await),
        "ready": say.set(on.state.ready_joins(1000).await),
        "how many of 1": say.count(on.state.ready_joins(1).await),
    })
}

async fn triggers(on: &Backends, say: &Say) -> Value {
    let store = &on.triggers;
    let mut each = Vec::new();
    for n in 0..names::CONDITIONS {
        let id = &names::condition(n).condition_id();
        let valid = walk(1, |after: Option<String>, size| async move {
            store.valid_conditions(id, after.as_deref(), size).await
        });
        each.push(json!({
            "condition": say.answer(store.get_condition(id).await),
            "triggers": say.set(store.get_triggers_for_condition(id).await),
            "last": say.answer(store.get_last_cron_execution(id).await),
            "valid": say.answer(valid.await),
        }));
    }
    let mut definitions = Vec::new();
    for n in 0..names::TRIGGERS {
        let id = names::trigger(n).trigger_id;
        definitions.push(say.answer(store.get_trigger(&id).await));
    }
    let satisfied = walk(1, |after: Option<ConditionId>, size| async move {
        store.satisfied_conditions(after.as_ref(), size).await
    });
    let now = Utc::now();
    json!({
        "each": each,
        "cron": say.set(store.get_cron_conditions().await),
        "paid": say.set(store.get_event_conditions("paid").await),
        "sent": say.set(store.get_event_conditions("sent").await),
        "definitions": definitions,
        "satisfied": say.answer(satisfied.await),
        "notes": say.answer(store.open_reports(now, 0, 1000).await),
        "notes 2 to 3": say.answer(store.open_reports(now, 1, 2).await),
        "old notes": say.answer(store.open_reports(names::day(1), 0, 1000).await),
    })
}

fn event_questions() -> Vec<(&'static str, EventFilter)> {
    let any = EventFilter::default;
    vec![
        ("all", any()),
        (
            "paid",
            EventFilter {
                event_code: Some("paid".to_owned()),
                ..any()
            },
        ),
        (
            "of a run",
            EventFilter {
                emitted_by: Some(names::run(2)),
                ..any()
            },
        ),
        (
            "of a time",
            EventFilter {
                start: Some(names::day(1)),
                end: Some(names::day(3)),
                ..any()
            },
        ),
        (
            "matched",
            EventFilter {
                matched: Some(true),
                ..any()
            },
        ),
        (
            "without effect",
            EventFilter {
                triggered: Some(false),
                ..any()
            },
        ),
    ]
}

fn trigger_run_questions() -> Vec<(&'static str, TriggerRunFilter)> {
    let any = TriggerRunFilter::default;
    vec![
        ("all", any()),
        (
            "of an event",
            TriggerRunFilter {
                event_id: Some("event-0".to_owned()),
                ..any()
            },
        ),
        (
            "of a run",
            TriggerRunFilter {
                source: Some(names::run(1)),
                ..any()
            },
        ),
        (
            "that started",
            TriggerRunFilter {
                started: Some(names::run(51)),
                ..any()
            },
        ),
        (
            "of a time",
            TriggerRunFilter {
                start: Some(names::day(1)),
                end: Some(names::day(4)),
                ..any()
            },
        ),
    ]
}

async fn events(on: &Backends, say: &Say) -> Value {
    let store = &on.triggers;
    let mut events = Map::new();
    for (name, filter) in &event_questions() {
        let found = walk(2, |after: Option<EventCursor>, size| async move {
            store.list_events(filter, after.as_ref(), size).await
        });
        events.insert((*name).to_owned(), say.answer(found.await));
    }
    let mut runs = Map::new();
    for (name, filter) in &trigger_run_questions() {
        let found = walk(2, |after: Option<TriggerRunCursor>, size| async move {
            store.list_trigger_runs(filter, after.as_ref(), size).await
        });
        runs.insert((*name).to_owned(), say.answer(found.await));
    }
    let pending = walk(2, |after: Option<TriggerRunCursor>, size| async move {
        store.pending_trigger_runs(after.as_ref(), size).await
    });
    json!({
        "events": events,
        "event 1": say.answer(store.get_event("event-1").await),
        "runs": runs,
        "run 1": say.answer(store.get_trigger_run(&names::trigger_run_id(1)).await),
        "pending": say.answer(pending.await),
    })
}

async fn payloads(on: &Backends, say: &Say) -> Value {
    let mut all = Vec::new();
    for n in 0..names::PAYLOADS {
        let digest = names::stored(n).0.digest;
        let whole = on.payloads.get(&digest).await.map(|stored| {
            json!({
                "meta": stored.meta,
                "bytes": rustvello_proto::payload::digest_of(&stored.bytes),
            })
        });
        all.push(json!([
            say.answer(on.payloads.meta(&digest).await),
            say.answer(whole)
        ]));
    }
    all.into()
}
