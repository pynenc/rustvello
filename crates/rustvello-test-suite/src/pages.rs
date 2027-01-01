//! Lists in pages ([`rustvello_core::page`]): every line once, in one order, also
//! while others come and go.
//!
//! The tests run as part of the suites of the orchestrator, its concurrency and its
//! waiting, the state backend and the trigger store.

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rustvello_core::error::{RustvelloResult, TaskError};
use rustvello_core::orchestrator::{InvocationControlBackend, ParkedInvocation};
use rustvello_core::page::{
    Count, EventCursor, EventFilter, HistoryCursor, Order, Page, PageSize, RunCursor, RunFilter,
    RunRow, RunnerFilter, RunsOf, SinceCursor, TimeRange, TriggerRunCursor, TriggerRunFilter,
    WorkflowRunCursor,
};
use rustvello_core::state_backend::{StateBackend, StoredRunnerContext};
use rustvello_core::trigger::TriggerStore;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};
use rustvello_proto::trigger::{
    ConditionContext, ConditionId, EventContext, EventRecord, TriggerDefinitionId, TriggerLogic,
    TriggerRunId, TriggerRunParticipant, TriggerRunRecord, ValidCondition,
};

use crate::helpers::test_task_id;

/// More pages than any list here has.
const MOST_PAGES: usize = 100;

/// Longer than the times of two runs may be rounded.
const MOMENT: Duration = Duration::from_millis(5);

/// All lines of a list, read page after page.
async fn walk<T, C, F>(size: usize, page: impl Fn(Option<C>, PageSize) -> F) -> Vec<T>
where
    F: Future<Output = RustvelloResult<Page<T, C>>>,
{
    let mut lines = Vec::new();
    let mut after = None;
    for _ in 0..MOST_PAGES {
        let found = page(after, PageSize::new(size)).await.unwrap();
        assert!(found.items.len() <= size, "more than {size} on a page");
        lines.extend(found.items);
        after = found.next;
        if after.is_none() {
            return lines;
        }
    }
    panic!("the pages do not end");
}

/// A fixed moment and `ms` milliseconds. Every backend keeps whole milliseconds.
fn at(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(1_700_000_000_000 + ms).unwrap()
}

fn run_id(name: &str) -> InvocationId {
    InvocationId::from_string(name)
}

/// What a store counts of `there` lines: all with room for them, else where it stops.
async fn check_count<F>(there: u64, count: impl Fn(u64) -> F)
where
    F: Future<Output = RustvelloResult<Count>>,
{
    for most in [there + 1, there] {
        assert_eq!(count(most).await.unwrap(), Count::Exact(there));
    }
    if there > 1 {
        let most = there - 1;
        assert_eq!(count(most).await.unwrap(), Count::AtLeast(most));
    }
}

// ── Runs ────────────────────────────────────────────────────────────

fn call_of(task: &str) -> CallDTO {
    CallDTO::new(test_task_id(task), SerializedArguments::default())
}

async fn register(
    orch: &dyn InvocationControlBackend,
    call: &CallDTO,
    runs: usize,
) -> Vec<InvocationId> {
    let mut ids = Vec::new();
    for _ in 0..runs {
        ids.push(orch.register_invocation(call).await.unwrap());
    }
    ids
}

async fn set(
    orch: &dyn InvocationControlBackend,
    id: &InvocationId,
    worker: &str,
    statuses: &[InvocationStatus],
) {
    let worker = RunnerId::from_string(worker);
    for status in statuses {
        orch.set_invocation_status(id, *status, Some(&worker))
            .await
            .unwrap();
    }
}

async fn all_runs(
    orch: &dyn InvocationControlBackend,
    filter: &RunFilter,
    after: Option<RunCursor>,
) -> Vec<RunRow> {
    let after = &after;
    walk(3, |place: Option<RunCursor>, size| async move {
        let after = place.as_ref().or(after.as_ref());
        orch.list_runs(filter, after, size).await
    })
    .await
}

fn ids_of(rows: &[RunRow]) -> BTreeSet<InvocationId> {
    rows.iter().map(|row| row.invocation_id.clone()).collect()
}

fn set_of(ids: &[InvocationId]) -> BTreeSet<InvocationId> {
    ids.iter().cloned().collect()
}

/// Page after page gives each run once, the last submitted first.
pub async fn test_run_pages(orch: &dyn InvocationControlBackend) {
    let call = call_of("paged");
    let mut ids = register(orch, &call, 3).await;
    tokio::time::sleep(MOMENT).await;
    let later = register(orch, &call, 4).await;
    ids.extend_from_slice(&later);

    let every = RunFilter::default();
    let rows = all_runs(orch, &every, None).await;
    assert_eq!(rows.len(), 7, "each once");
    assert_eq!(ids_of(&rows), set_of(&ids));
    assert_eq!(ids_of(&rows[..4]), set_of(&later));
    let mut in_order = rows.clone();
    in_order.sort_by_key(|row| Reverse(row.cursor()));
    assert_eq!(rows, in_order, "of the same moment: the larger id first");
    for row in &rows {
        assert_eq!((&row.task_id, &row.call_id), (&call.task_id, &call.call_id));
        assert_eq!(row.status, InvocationStatus::Registered);
    }

    // A page with room for all of them is the last one.
    for size in [7, 1_000_000] {
        let page = orch.list_runs(&every, None, PageSize::new(size)).await;
        let page = page.unwrap();
        assert_eq!((page.items.len(), page.next), (7, None), "{size}");
    }
}

/// Runs that come, or change their status, between two pages: no line twice, and none
/// of the runs that were there is missed.
pub async fn test_runs_change_between_pages(orch: &dyn InvocationControlBackend) {
    let call = call_of("moving");
    let ids = register(orch, &call, 6).await;
    let filter = RunFilter::of_task(call.task_id.clone());
    let first = orch.list_runs(&filter, None, PageSize::new(2)).await;
    let first = first.unwrap();
    let read = ids_of(&first.items);
    let unread = ids.iter().find(|id| !read.contains(*id)).unwrap();
    for id in [&first.items[1].invocation_id, unread] {
        set(orch, id, "worker", &[InvocationStatus::Pending]).await;
    }
    register(orch, &call, 2).await;

    let rest = all_runs(orch, &filter, first.next).await;
    let mut seen = read;
    for row in &rest {
        assert!(seen.insert(row.invocation_id.clone()), "{row:?} came twice");
    }
    assert!(set_of(&ids).is_subset(&seen), "{seen:?}");
}

/// Each filter, alone and with another one, goes with pages and with counts.
pub async fn test_run_filters(orch: &dyn InvocationControlBackend) {
    use InvocationStatus::{Pending, Registered, Running};

    let paid = call_of("paid");
    let paid_ids = register(orch, &paid, 5).await;
    let mut args = SerializedArguments::new();
    args.insert("n", "1");
    let other = CallDTO::new(paid.task_id.clone(), args);
    register(orch, &other, 1).await;
    let mails = call_of("mails");
    let mail_ids = register(orch, &mails, 4).await;
    set(orch, &paid_ids[0], "worker", &[Pending]).await;
    set(orch, &paid_ids[1], "worker", &[Pending, Running]).await;
    set(orch, &mail_ids[0], "worker", &[Pending]).await;

    let of_task = RunFilter::of_task(paid.task_id.clone());
    let of_call = RunFilter::of_call(paid.call_id.clone());
    let of_other = RunFilter::of_call(other.call_id.clone());
    for (filter, there) in [
        (RunFilter::default(), 10),
        (of_task.clone(), 6),
        (of_task.with_statuses(&[Pending, Running]), 2),
        (of_call.clone(), 5),
        (of_call.with_statuses(&[Registered]), 3),
        (of_other.with_statuses(&[Pending]), 0),
        (RunFilter::default().with_statuses(&[Pending]), 2),
    ] {
        let rows = all_runs(orch, &filter, None).await;
        assert_eq!((rows.len(), ids_of(&rows).len()), (there, there));
        for row in &rows {
            let task = filter.task.as_ref();
            let call = filter.call.as_ref();
            let fits = task.is_none_or(|task| *task == row.task_id)
                && call.is_none_or(|call| *call == row.call_id)
                && filter.takes(row.status);
            assert!(fits, "{row:?} for {filter:?}");
            if row.status == Pending {
                assert_eq!(row.runner_id, Some(RunnerId::from_string("worker")));
            }
        }
        let filter = &filter;
        check_count(there as u64, |most| async move {
            orch.count_runs(filter, most).await
        })
        .await;
    }

    let of = |found: &[(InvocationStatus, Count)], status: InvocationStatus| {
        let line = found.iter().find(|(found, _)| *found == status);
        line.map_or(Count::Exact(0), |(_, count)| *count)
    };
    let task = Some(&paid.task_id);
    let found = orch.count_by_status(task, 3).await.unwrap();
    let counts = [Registered, Pending, Running].map(|status| of(&found, status));
    let one = Count::Exact(1);
    assert_eq!(counts, [Count::AtLeast(3), one, one]);
    let found = orch.count_by_status(None, 100).await.unwrap();
    let counts = [Registered, Pending, Running].map(|status| of(&found, status));
    assert_eq!(counts, [Count::Exact(7), Count::Exact(2), one]);
}

/// The place where the next page begins stays, also when the run there is gone.
pub async fn test_page_after_a_removed_run(orch: &dyn InvocationControlBackend) {
    let ids = register(orch, &call_of("removed"), 5).await;
    let every = RunFilter::default();
    let first = orch.list_runs(&every, None, PageSize::new(2)).await;
    let first = first.unwrap();
    let removed = &first.items[1].invocation_id;
    orch.remove_invocation(removed).await.unwrap();

    let rest = all_runs(orch, &every, first.next).await;
    let mut seen = ids_of(&first.items);
    seen.extend(ids_of(&rest));
    assert_eq!((rest.len(), seen), (3, set_of(&ids)));
}

/// Asked at each submit of a task with registration control: the run submitted first
/// that fits, by the task or by its arguments.
pub async fn test_find_existing(orch: &dyn InvocationControlBackend) {
    use InvocationStatus::{Pending, Registered, Running};

    let shop = |number: &str| {
        let mut args = SerializedArguments::new();
        args.insert("shop", number);
        args
    };
    let call = CallDTO::new(test_task_id("one_per_shop"), shop("7"));
    let task = &call.task_id;
    let mut ids = Vec::new();
    for _ in 0..3 {
        let id = register(orch, &call, 1).await.remove(0);
        orch.index_for_concurrency_control(&id, task, Some(&shop("7")))
            .await
            .unwrap();
        ids.push(id);
        tokio::time::sleep(MOMENT).await;
    }
    set(orch, &ids[0], "worker", &[Pending]).await;

    let unknown = test_task_id("unknown");
    for (task, args, statuses, expected) in [
        (task, Some(shop("7")), vec![Registered], Some(&ids[1])),
        (task, Some(shop("7")), vec![], Some(&ids[0])),
        (task, None, vec![Registered, Pending], Some(&ids[0])),
        (task, Some(shop("7")), vec![Running], None),
        (task, Some(shop("8")), vec![], None),
        (&unknown, None, vec![], None),
    ] {
        let found = orch.find_existing(task, args.as_ref(), &statuses).await;
        assert_eq!(found.unwrap().as_ref(), expected, "{args:?} {statuses:?}");
    }
}

// ── Parked runs and waiting ─────────────────────────────────────────

/// Parked runs of a key come oldest first, and the keys that have some come in pages.
pub async fn test_parked_pages(orch: &dyn InvocationControlBackend) {
    let task = &test_task_id("parked");
    let key_of = |shop: u32| {
        let mut args = SerializedArguments::new();
        args.insert("shop", shop.to_string());
        args
    };
    assert!(!orch.has_parked(task).await.unwrap());
    // Runs 1 to 3 of shop 0 are parked at the same moment; one for each other shop.
    for (shop, name, ms) in [
        (0, "run-4", 20),
        (0, "run-2", 10),
        (0, "run-0", 0),
        (0, "run-3", 10),
        (0, "run-1", 10),
        (1, "run-5", 5),
        (2, "run-6", 5),
    ] {
        let id = run_id(name);
        let call = CallDTO::new(task.clone(), key_of(shop));
        orch.register_invocation_with_id(&id, &call, None)
            .await
            .unwrap();
        let refused = [InvocationStatus::ConcurrencyControlled];
        set(orch, &id, "worker", &refused).await;
        let args = key_of(shop);
        let mut parked = ParkedInvocation::new(id, task.clone(), Some(&args), 1, "default", 0.0);
        parked.parked_at = at(ms);
        orch.park_invocation(&parked).await.unwrap();
    }

    let key = &SerializedArguments::cc_key(Some(&key_of(0)));
    let runs = walk(2, |after: Option<SinceCursor>, size| async move {
        orch.list_parked(task, key, after.as_ref(), size).await
    })
    .await;
    let runs: Vec<_> = runs.iter().map(|run| run.invocation_id.as_str()).collect();
    assert_eq!(runs, ["run-0", "run-1", "run-2", "run-3", "run-4"]);
    let oldest = orch.oldest_parked(task, key).await.unwrap();
    assert_eq!(oldest.unwrap().invocation_id, run_id("run-0"));
    assert_eq!(orch.oldest_parked(task, "unknown").await.unwrap(), None);

    assert!(orch.has_parked(task).await.unwrap());
    let unknown = test_task_id("unknown");
    assert!(!orch.has_parked(&unknown).await.unwrap());
    let mut expected: Vec<_> = (0..3)
        .map(|shop| SerializedArguments::cc_key(Some(&key_of(shop))))
        .map(|key| (task.clone(), key))
        .collect();
    expected.sort_by(|left, right| left.1.cmp(&right.1));
    for of in [Some(task), None] {
        let keys = walk(2, |after: Option<(TaskId, String)>, size| async move {
            orch.parked_keys(of, after.as_ref(), size).await
        })
        .await;
        assert_eq!(keys, expected);
    }
}

/// Who waits for a run, in pages, until it ended.
pub async fn test_waiter_pages(orch: &dyn InvocationControlBackend) {
    let waited_on = &register(orch, &call_of("waited_on"), 1).await[0];
    assert!(!orch.has_waiters(waited_on).await.unwrap());
    let mut waiters = register(orch, &call_of("waits"), 5).await;
    for waiter in &waiters {
        orch.set_waiting_for(waiter, waited_on).await.unwrap();
    }

    assert!(orch.has_waiters(waited_on).await.unwrap());
    let all = || {
        walk(2, move |after: Option<InvocationId>, size| async move {
            orch.list_waiters(waited_on, after.as_ref(), size).await
        })
    };
    waiters.sort();
    assert_eq!(all().await, waiters);
    for _ in 0..2 {
        orch.clear_waiters(waited_on).await.unwrap();
        assert!(!orch.has_waiters(waited_on).await.unwrap());
    }
    assert!(all().await.is_empty());
}

// ── The state backend ───────────────────────────────────────────────

/// Children of a run and members of a workflow, the last submitted first; five of
/// them are of the same moment.
pub async fn test_related_run_pages(sb: &dyn StateBackend) {
    let call = call_of("related");
    let root = run_id("root");
    let workflow = WorkflowIdentity::root(root.clone(), call.task_id.clone());
    let others = WorkflowIdentity::root(run_id("other"), call.task_id.clone());
    for (name, parent, workflow, ms) in [
        ("run-3", "root", &workflow, 10),
        ("run-6", "root", &workflow, 20),
        ("run-1", "root", &workflow, 10),
        ("run-0", "root", &workflow, 0),
        ("run-5", "root", &workflow, 10),
        ("run-2", "root", &workflow, 10),
        ("run-4", "root", &workflow, 10),
        ("run-7", "run-1", &workflow, 15),
        ("run-8", "other", &others, 10),
    ] {
        let mut run = InvocationDTO::with_workflow(
            run_id(name),
            call.task_id.clone(),
            call.call_id.clone(),
            Some(run_id(parent)),
            workflow.clone(),
        );
        run.created_at = at(ms);
        sb.upsert_invocation(&run, &call).await.unwrap();
    }

    let children = [
        "run-6", "run-5", "run-4", "run-3", "run-2", "run-1", "run-0",
    ];
    let mut members = children.to_vec();
    members.insert(1, "run-7");
    for (of, expected) in [
        (RunsOf::Parent(root.clone()), children.to_vec()),
        (RunsOf::Workflow(root), members),
        (RunsOf::Parent(run_id("run-1")), vec!["run-7"]),
        (RunsOf::Parent(run_id("unknown")), vec![]),
    ] {
        let of = &of;
        let runs = walk(2, |after: Option<RunCursor>, size| async move {
            sb.list_related(of, after.as_ref(), size).await
        })
        .await;
        let names: Vec<_> = runs.iter().map(|run| run.invocation_id.as_str()).collect();
        assert_eq!(names, expected, "{of:?}");
        check_count(expected.len() as u64, |most| async move {
            sb.count_related(of, most).await
        })
        .await;
    }
}

/// Workflow types by name, and the runs of one, the last started first: by time, not
/// by their ids, which are random.
pub async fn test_workflow_run_lists(sb: &dyn StateBackend) {
    let orders = &test_task_id("orders");
    for name in ["run-b", "run-d", "run-a", "run-c", "run-e", "run-b"] {
        let run = WorkflowIdentity::root(run_id(name), orders.clone());
        sb.store_workflow_run(&run).await.unwrap();
        tokio::time::sleep(MOMENT).await;
    }
    for (task, name) in [("mails", "run-f"), ("Returns", "run-g")] {
        let run = WorkflowIdentity::root(run_id(name), test_task_id(task));
        sb.store_workflow_run(&run).await.unwrap();
    }

    let runs = walk(2, |after: Option<WorkflowRunCursor>, size| async move {
        sb.list_workflow_runs(orders, after.as_ref(), size).await
    })
    .await;
    let names: Vec<_> = runs
        .iter()
        .map(|run| run.workflow.workflow_id.as_str())
        .collect();
    assert_eq!(names, ["run-e", "run-c", "run-a", "run-d", "run-b"]);
    check_count(5, |most| async move {
        sb.count_runs_of_type(orders, most).await
    })
    .await;

    let types = walk(2, |after: Option<TaskId>, size| async move {
        sb.workflow_types(after.as_ref(), size).await
    })
    .await;
    let expected = ["Returns", "mails", "orders"].map(test_task_id);
    assert_eq!(types, expected, "capital letters come first");
}

fn noted(run: &str, status: InvocationStatus, runner: &str, ms: i64) -> InvocationHistory {
    let record = InvocationStatusRecord {
        status,
        runner_id: Some(RunnerId::from_string(runner)),
        timestamp: at(ms),
    };
    InvocationHistory::new(run_id(run), record, Some(format!("{run} at {ms}")))
}

/// A history from either end, for one run, for some and for a stretch of time. Entries
/// of the same moment keep one order.
pub async fn test_history_pages(sb: &dyn StateBackend) {
    use InvocationStatus::{Pending, Registered, Retry, Running};

    for (status, ms) in [
        (Registered, 0),
        (Pending, 10),
        (Running, 10),
        (Retry, 10),
        (Pending, 20),
    ] {
        sb.add_history(&noted("run-1", status, "worker", ms))
            .await
            .unwrap();
        sb.add_history(&noted("run-2", status, "worker", ms + 1))
            .await
            .unwrap();
    }
    let status = |entries: &[InvocationHistory]| -> Vec<InvocationStatus> {
        let records = entries.iter().map(|entry| &entry.status_record);
        records.map(|record| record.status).collect()
    };

    let run = &run_id("run-1");
    let mut written = vec![Registered, Pending, Running, Retry, Pending];
    for order in [Order::OldestFirst, Order::NewestFirst] {
        let entries = walk(2, |after: Option<HistoryCursor>, size| async move {
            sb.list_history(run, after.as_ref(), size, order).await
        })
        .await;
        assert_eq!(status(&entries), written, "{order:?}");
        assert!(entries.iter().all(|entry| entry.invocation_id == *run));
        written.reverse();
    }

    let asked = [run_id("run-2"), run_id("missing"), run.clone()];
    let mut found = sb.get_histories(&asked, PageSize::new(2)).await.unwrap();
    found.sort_by(|left, right| left.0.cmp(&right.0));
    let ends: Vec<_> = found
        .iter()
        .map(|(id, entries)| (id.as_str(), status(entries)))
        .collect();
    let last = vec![Retry, Pending];
    assert_eq!(ends, [("run-1", last.clone()), ("run-2", last)]);
    assert!(sb
        .get_histories(&[], PageSize::new(2))
        .await
        .unwrap()
        .is_empty());

    let range = TimeRange::new(at(1), at(20));
    let all = |order| async move {
        let entries = walk(2, |after: Option<HistoryCursor>, size| async move {
            sb.history_page(range, after.as_ref(), size, order).await
        })
        .await;
        let line = |entry: &InvocationHistory| {
            let record = &entry.status_record;
            (entry.invocation_id.clone(), record.status, record.timestamp)
        };
        entries.iter().map(line).collect::<Vec<_>>()
    };
    let mut oldest = all(Order::OldestFirst).await;
    let times: Vec<_> = oldest.iter().map(|line| line.2).collect();
    let expected = [1, 10, 10, 10, 11, 11, 11, 20].map(at);
    assert_eq!(times, expected, "both ends count");
    oldest.reverse();
    assert_eq!(all(Order::NewestFirst).await, oldest);
}

/// What a worker started: one line per attempt, the last one first.
pub async fn test_attempt_pages(sb: &dyn StateBackend) {
    use InvocationStatus::{Pending, Running};

    for (run, status, runner, ms) in [
        ("run-1", Pending, "worker-a", 0),
        ("run-1", Running, "worker-a", 1),
        ("run-2", Running, "worker-a", 5),
        ("run-1", Running, "worker-a", 7),
        ("run-3", Running, "worker-b", 8),
    ] {
        sb.add_history(&noted(run, status, runner, ms))
            .await
            .unwrap();
    }
    for (runner, expected) in [
        ("worker-a", vec![("run-1", 7), ("run-2", 5), ("run-1", 1)]),
        ("worker-b", vec![("run-3", 8)]),
        ("worker", vec![]),
    ] {
        let entries = walk(2, |after: Option<HistoryCursor>, size| async move {
            sb.list_attempts(runner, after.as_ref(), size).await
        })
        .await;
        let found: Vec<_> = entries
            .iter()
            .map(|entry| (entry.invocation_id.as_str(), entry.status_record.timestamp))
            .collect();
        let count = expected.len() as u64;
        let expected: Vec<_> = expected.into_iter().map(|(id, ms)| (id, at(ms))).collect();
        assert_eq!(found, expected, "{runner}");
        check_count(count, |most| async move {
            sb.count_attempts(runner, most).await
        })
        .await;
    }
}

/// Workers are found by the start of their id. The text comes from an address: what
/// means something in the pattern language of a database is a plain letter here.
pub async fn test_runner_search(sb: &dyn StateBackend) {
    let parent = StoredRunnerContext::current("host", "ProcessRunner");
    sb.store_runner_context(&parent).await.unwrap();
    for id in ["web-1", "web%3", "web*4", "web.5", "web_6", "Web-7", "aweb"] {
        let context = StoredRunnerContext::current(id, "ProcessRunner");
        sb.store_runner_context(&context).await.unwrap();
    }
    for id in ["web-2", "slot"] {
        let context = parent.new_child(id, "Worker");
        sb.store_runner_context(&context).await.unwrap();
    }

    let web = ["web%3", "web*4", "web-1", "web-2", "web.5", "web_6"];
    let mut all = vec!["Web-7", "aweb", "host", "slot"];
    all.extend(web);
    for (parent, prefix, expected) in [
        (None, Some("web"), web.to_vec()),
        (None, Some("web-"), vec!["web-1", "web-2"]),
        (None, Some("web%"), vec!["web%3"]),
        (None, Some("web*"), vec!["web*4"]),
        (None, Some("web."), vec!["web.5"]),
        (None, Some("web_"), vec!["web_6"]),
        (None, Some("web["), vec![]),
        (None, Some("web\\"), vec![]),
        (None, None, all),
        (Some("host"), None, vec!["slot", "web-2"]),
        (Some("host"), Some("web"), vec!["web-2"]),
        (Some("web-1"), None, vec![]),
    ] {
        let filter = &RunnerFilter {
            parent: parent.map(str::to_owned),
            id_prefix: prefix.map(str::to_owned),
        };
        let found = walk(2, |after: Option<RunnerId>, size| async move {
            sb.list_runner_contexts(filter, after.as_ref(), size).await
        })
        .await;
        let ids: Vec<_> = found.iter().map(|found| found.runner_id.as_str()).collect();
        assert_eq!(ids, expected, "{filter:?}");
    }
}

/// Many lines in one question: those that exist, and nothing for no ids.
pub async fn test_batch_reads(sb: &dyn StateBackend) {
    let call = call_of("batch");
    let mut args = SerializedArguments::new();
    args.insert("n", "1");
    let other = CallDTO::new(call.task_id.clone(), args);
    for (name, call) in [("run-1", &call), ("run-2", &other), ("run-3", &call)] {
        let run = InvocationDTO::new(run_id(name), call.task_id.clone(), call.call_id.clone());
        sb.upsert_invocation(&run, call).await.unwrap();
    }
    let error = TaskError {
        error_type: "ValueError".to_owned(),
        message: "no".to_owned(),
        traceback: None,
    };
    sb.store_error(&run_id("run-2"), &error).await.unwrap();
    let context = StoredRunnerContext::current("worker", "ProcessRunner");
    sb.store_runner_context(&context).await.unwrap();

    let asked = ["run-2", "missing", "run-1"].map(run_id);
    let mut runs = sb.get_invocations(&asked).await.unwrap();
    runs.sort_by(|left, right| left.invocation_id.cmp(&right.invocation_id));
    let runs: Vec<_> = runs.iter().map(|run| run.invocation_id.as_str()).collect();
    assert_eq!(runs, ["run-1", "run-2"]);

    let missing = call_of("missing").call_id;
    let asked_calls = [call.call_id.clone(), missing, other.call_id.clone()];
    let calls = sb.get_calls(&asked_calls).await.unwrap();
    let found: BTreeSet<_> = calls.iter().map(|call| call.call_id.to_string()).collect();
    let expected = [&call, &other].map(|call| call.call_id.to_string());
    assert_eq!((calls.len(), found), (2, BTreeSet::from(expected)));

    let errors = sb.get_errors(&asked).await.unwrap();
    assert_eq!(errors.len(), 1, "only one of them failed");
    assert_eq!(errors[0].0, run_id("run-2"));
    assert_eq!(errors[0].1.error_type, "ValueError");

    let asked = ["missing", "worker"].map(str::to_owned);
    let workers = sb.get_runner_contexts(&asked).await.unwrap();
    let workers: Vec<_> = workers.iter().map(|found| &found.runner_id).collect();
    assert_eq!(workers, ["worker"]);

    let (no_runs, no_calls): ([InvocationId; 0], [CallId; 0]) = ([], []);
    assert!(sb.get_invocations(&no_runs).await.unwrap().is_empty());
    assert!(sb.get_calls(&no_calls).await.unwrap().is_empty());
    assert!(sb.get_errors(&no_runs).await.unwrap().is_empty());
    assert!(sb.get_runner_contexts(&[]).await.unwrap().is_empty());
}

// ── Events and triggers ─────────────────────────────────────────────

/// Six events or trigger runs, by their number: 1 to 4 are of the same moment.
fn moment_of(number: usize) -> DateTime<Utc> {
    at([0, 10, 10, 10, 10, 20][number])
}

/// Events, the newest first, with each filter. A store that ignores one shows wrong
/// lines, not fewer.
pub async fn test_event_pages(store: &dyn TriggerStore) {
    for number in [3, 0, 5, 1, 4, 2] {
        let paid = number < 4;
        let matched = number % 2 == 0;
        let started = number == 0 || number == 4;
        let event = EventRecord {
            event_id: format!("event-{number}"),
            event_code: if paid { "paid" } else { "sent" }.to_owned(),
            payload: serde_json::json!({}),
            timestamp: moment_of(number),
            matched_condition_ids: matched
                .then(|| ConditionId::from("condition"))
                .into_iter()
                .collect(),
            valid_condition_ids: Vec::new(),
            triggered_invocation_ids: started.then(|| run_id("run")).into_iter().collect(),
            emitted_by_invocation_id: paid.then(|| run_id("source")),
            emitted_by_task_id: None,
            emitted_by_runner_id: None,
        };
        store.store_event(&event).await.unwrap();
    }

    let filter = EventFilter::default;
    for (filter, expected) in [
        (filter(), vec![5, 4, 3, 2, 1, 0]),
        (
            EventFilter {
                event_code: Some("paid".to_owned()),
                ..filter()
            },
            vec![3, 2, 1, 0],
        ),
        (
            EventFilter {
                emitted_by: Some(run_id("source")),
                start: Some(at(10)),
                ..filter()
            },
            vec![3, 2, 1],
        ),
        (
            EventFilter {
                start: Some(at(10)),
                end: Some(at(10)),
                ..filter()
            },
            vec![4, 3, 2, 1],
        ),
        (
            EventFilter {
                matched: Some(true),
                ..filter()
            },
            vec![4, 2, 0],
        ),
        (
            EventFilter {
                matched: Some(false),
                ..filter()
            },
            vec![5, 3, 1],
        ),
        (
            EventFilter {
                triggered: Some(true),
                ..filter()
            },
            vec![4, 0],
        ),
        (
            EventFilter {
                matched: Some(true),
                triggered: Some(false),
                ..filter()
            },
            vec![2],
        ),
    ] {
        let filter = &filter;
        let events = walk(2, |after: Option<EventCursor>, size| async move {
            store.list_events(filter, after.as_ref(), size).await
        })
        .await;
        let found: Vec<_> = events.into_iter().map(|event| event.event_id).collect();
        let expected: Vec<_> = expected.iter().map(|n| format!("event-{n}")).collect();
        assert_eq!(found, expected, "{filter:?}");
    }
}

/// Trigger runs, the last claimed first, with each filter.
pub async fn test_trigger_run_pages(store: &dyn TriggerStore) {
    for number in [3, 0, 5, 1, 4, 2] {
        let by_event = number % 2 == 0;
        let participant = TriggerRunParticipant {
            context_type: if by_event { "event" } else { "status" }.to_owned(),
            condition_id: ConditionId::from("condition"),
            valid_condition_id: format!("valid-{number}"),
            event_id: by_event.then(|| "event".to_owned()),
            source_invocation_id: (!by_event).then(|| run_id("source")),
            context_summary: String::new(),
        };
        let started = Some(run_id(&format!("started-{number}")));
        let run = TriggerRunRecord {
            trigger_run_id: TriggerRunId::from(format!("run-{number}")),
            trigger_id: TriggerDefinitionId::from("trigger"),
            task_id: test_task_id("target"),
            logic: TriggerLogic::Or,
            arguments: serde_json::json!({}),
            participants: vec![participant],
            claimed_at: moment_of(number),
            executed_at: None,
            planned_invocation_id: started.clone(),
            triggered_invocation_id: started,
            atomic_service_run_id: None,
            atomic_service_runner_id: None,
            skipped_reason: None,
        };
        store.store_trigger_run(&run).await.unwrap();
    }

    let filter = TriggerRunFilter::default;
    for (filter, expected) in [
        (filter(), vec![5, 4, 3, 2, 1, 0]),
        (
            TriggerRunFilter {
                event_id: Some("event".to_owned()),
                ..filter()
            },
            vec![4, 2, 0],
        ),
        (
            TriggerRunFilter {
                source: Some(run_id("source")),
                end: Some(at(10)),
                ..filter()
            },
            vec![3, 1],
        ),
        (
            TriggerRunFilter {
                started: Some(run_id("started-2")),
                ..filter()
            },
            vec![2],
        ),
        (
            TriggerRunFilter {
                start: Some(at(10)),
                end: Some(at(10)),
                ..filter()
            },
            vec![4, 3, 2, 1],
        ),
    ] {
        let filter = &filter;
        let runs = walk(2, |after: Option<TriggerRunCursor>, size| async move {
            store.list_trigger_runs(filter, after.as_ref(), size).await
        })
        .await;
        let found: Vec<_> = runs.iter().map(|run| run.trigger_run_id.as_str()).collect();
        let expected: Vec<_> = expected.iter().map(|n| format!("run-{n}")).collect();
        assert_eq!(found, expected, "{filter:?}");
    }
}

/// Claimed runs that are not submitted yet, the first claimed first. The others are not
/// among them.
pub async fn test_pending_run_pages(store: &dyn TriggerStore) {
    let claimed = |name: &str, ms: i64| TriggerRunRecord {
        trigger_run_id: TriggerRunId::from(name),
        trigger_id: TriggerDefinitionId::from("trigger"),
        task_id: test_task_id("target"),
        logic: TriggerLogic::Or,
        arguments: serde_json::json!({}),
        participants: Vec::new(),
        claimed_at: at(ms),
        executed_at: None,
        planned_invocation_id: Some(run_id(&format!("planned-{name}"))),
        triggered_invocation_id: None,
        atomic_service_run_id: None,
        atomic_service_runner_id: None,
        skipped_reason: None,
    };
    let submitted = |mut run: TriggerRunRecord| {
        run.triggered_invocation_id
            .clone_from(&run.planned_invocation_id);
        run
    };
    let mut skipped = claimed("skipped", 10);
    skipped.planned_invocation_id = None;
    skipped.skipped_reason = Some("still running".to_owned());
    for run in [
        claimed("run-4", 10),
        claimed("run-1", 30),
        submitted(claimed("run-0", 0)),
        claimed("run-2", 10),
        claimed("run-5", 0),
        skipped,
        claimed("run-3", 10),
    ] {
        store.store_trigger_run(&run).await.unwrap();
    }
    let names = |runs: &[TriggerRunRecord]| -> Vec<String> {
        let names = runs.iter().map(|run| run.trigger_run_id.to_string());
        names.collect()
    };
    for size in [1, 2, 3, 9] {
        let runs = walk(size, |after: Option<TriggerRunCursor>, size| async move {
            store.pending_trigger_runs(after.as_ref(), size).await
        })
        .await;
        assert_eq!(names(&runs), ["run-5", "run-2", "run-3", "run-4", "run-1"]);
    }

    // The run that the page ended with is submitted before the next page is read.
    let size = PageSize::new(2);
    let first = store.pending_trigger_runs(None, size).await.unwrap();
    let last = submitted(first.items[1].clone());
    store.store_trigger_run(&last).await.unwrap();
    let next = store.pending_trigger_runs(first.next.as_ref(), size).await;
    assert_eq!(names(&next.unwrap().items), ["run-3", "run-4"]);
}

/// Old halves of a trigger that waits for two conditions pile up. They hide neither the
/// other conditions nor what is pending for them.
pub async fn test_valid_condition_pages(store: &dyn TriggerStore) {
    const HALVES: usize = 30;
    let valid = |condition: &str, id: String| ValidCondition {
        valid_condition_id: id.clone(),
        condition_id: ConditionId::from(condition),
        context: ConditionContext::Event(EventContext {
            event_id: id,
            event_code: condition.to_owned(),
            payload: serde_json::json!({}),
        }),
    };
    for number in 0..HALVES {
        let half = valid("half", format!("half-{number:02}"));
        store.record_valid_condition(&half).await.unwrap();
    }
    let whole = valid("whole", "whole-1".to_owned());
    store.record_valid_condition(&whole).await.unwrap();

    let conditions = || {
        walk(1, move |after: Option<ConditionId>, size| async move {
            store.satisfied_conditions(after.as_ref(), size).await
        })
    };
    let pending = |condition: &'static str| async move {
        let condition = &ConditionId::from(condition);
        let found = walk(7, |after: Option<String>, size| async move {
            store
                .valid_conditions(condition, after.as_deref(), size)
                .await
        })
        .await;
        let ids = found.into_iter().map(|valid| valid.valid_condition_id);
        ids.collect::<Vec<_>>()
    };
    let both = ["half", "whole"].map(ConditionId::from);
    assert_eq!(conditions().await, both, "each once");
    assert_eq!(pending("whole").await, ["whole-1"]);
    let halves: Vec<_> = (0..HALVES).map(|n| format!("half-{n:02}")).collect();
    assert_eq!(pending("half").await, halves);

    let done = [whole.valid_condition_id];
    store.clear_valid_conditions(&done).await.unwrap();
    assert_eq!(conditions().await, both[..1]);
    assert!(pending("whole").await.is_empty());
}
