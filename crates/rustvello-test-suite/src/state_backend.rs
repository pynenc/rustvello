//! Shared state backend test definitions.
//!
//! Each function tests a specific behavior of the [`StateBackend`] trait.

use chrono::{DateTime, Utc};
use rustvello_core::error::TaskError;
use rustvello_core::page::{Count, PageSize};
use rustvello_core::state_backend::{StateBackend, StoredRunnerContext};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{
    InvocationDTO, InvocationHistory, TraceContextCarrier, WorkflowIdentity,
};
use rustvello_proto::payload::{Codec, Payload, PayloadRef};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use crate::helpers::test_task_id;
use crate::whole::WholeState;

fn make_test_data() -> (InvocationDTO, CallDTO) {
    let task_id = test_task_id("test_task");
    let call = CallDTO::new(task_id.clone(), SerializedArguments::default());
    let inv_id = InvocationId::new();
    let inv = InvocationDTO::new(inv_id, task_id, call.call_id.clone());
    (inv, call)
}

/// A fixed moment and `ms` milliseconds. Every backend keeps whole milliseconds.
fn at(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(1_700_000_000_000 + ms).unwrap()
}

/// The ids in order, for answers that promise none.
fn sorted(ids: &[InvocationId]) -> Vec<&str> {
    let mut ids: Vec<_> = ids.iter().map(InvocationId::as_str).collect();
    ids.sort_unstable();
    ids
}

/// Upsert and retrieve an invocation.
pub async fn test_upsert_and_get(sb: &dyn StateBackend) {
    let (inv, call) = make_test_data();
    sb.upsert_invocation(&inv, &call).await.unwrap();

    let got = sb.get_invocation(&inv.invocation_id).await.unwrap();
    assert_eq!(got.invocation_id, inv.invocation_id);
    assert_eq!(got.task_id, inv.task_id);
    assert_eq!(got.call_id, inv.call_id);
    assert!(sb.get_invocation(&InvocationId::new()).await.is_err());
}

/// An invocation keeps its parent, its workflow and its trace context.
pub async fn test_invocation_lineage(sb: &dyn StateBackend) {
    let task_id = test_task_id("lineage_task");
    let call = CallDTO::new(task_id.clone(), SerializedArguments::default());
    let inv = InvocationDTO::with_workflow(
        InvocationId::new(),
        task_id,
        call.call_id.clone(),
        Some(InvocationId::new()),
        WorkflowIdentity::child(
            InvocationId::new(),
            test_task_id("lineage_root"),
            InvocationId::new(),
            2,
        ),
    )
    .with_trace_context(TraceContextCarrier {
        traceparent: Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned()),
        tracestate: Some("example=1".to_owned()),
    });
    sb.upsert_invocation(&inv, &call).await.unwrap();

    let got = sb.get_invocation(&inv.invocation_id).await.unwrap();
    assert_eq!(got.parent_invocation_id, inv.parent_invocation_id);
    assert_eq!(got.workflow, inv.workflow);
    assert_eq!(got.trace_context, inv.trace_context);
}

/// Retrieve a call by ID.
pub async fn test_get_call(sb: &dyn StateBackend) {
    let (inv, call) = make_test_data();
    sb.upsert_invocation(&inv, &call).await.unwrap();

    let got = sb.get_call(&call.call_id).await.unwrap();
    assert_eq!(got.call_id, call.call_id);
    assert_eq!(got.task_id, call.task_id);
}

/// Store and retrieve a result.
pub async fn test_store_and_get_result(sb: &dyn StateBackend) {
    let (inv, call) = make_test_data();
    sb.upsert_invocation(&inv, &call).await.unwrap();

    sb.store_result(&inv.invocation_id, &Payload::inline(r#""hello""#))
        .await
        .unwrap();
    let result = sb.get_result(&inv.invocation_id).await.unwrap();
    assert_eq!(result, Some(Payload::inline(r#""hello""#)));
}

/// A reference to a stored value, as the payload layer would write it.
fn stored_ref(seed: &str) -> Payload {
    Payload::Stored(PayloadRef {
        digest: rustvello_proto::payload::digest_of(seed.as_bytes()),
        size: 14_000_000,
        stored_size: 1_200_000,
        codec: Codec::Zstd,
    })
}

/// A result, a retry carry, workflow data and call arguments that are
/// references to stored values come back as the same references; a backend
/// never confuses them with inline text.
pub async fn test_stored_payload_references_round_trip(sb: &dyn StateBackend) {
    let task_id = test_task_id("stored_refs_task");
    let mut args = SerializedArguments::new();
    args.insert("rows", stored_ref("rows"));
    args.insert("small", "1");
    // An inline value that looks like a reference stays inline text.
    args.insert(
        "lookalike",
        r#"{"digest":"x","size":1,"stored_size":1,"codec":"none"}"#,
    );
    let call = CallDTO::new(task_id.clone(), args.clone());
    let inv = InvocationDTO::new(InvocationId::new(), task_id, call.call_id.clone());
    sb.upsert_invocation(&inv, &call).await.unwrap();

    let got = sb.get_call(&call.call_id).await.unwrap();
    assert_eq!(got.serialized_arguments, args);
    assert!(got.serialized_arguments.0["rows"].is_stored());
    assert!(!got.serialized_arguments.0["lookalike"].is_stored());

    let id = &inv.invocation_id;
    let result = stored_ref("result");
    sb.store_result(id, &result).await.unwrap();
    assert_eq!(sb.get_result(id).await.unwrap(), Some(result));

    let carry = stored_ref("carry");
    sb.set_retry_carry(id, Some(&carry)).await.unwrap();
    assert_eq!(sb.get_retry_carry(id).await.unwrap(), Some(carry));

    let data = stored_ref("data");
    sb.set_workflow_data(id, "rows", &data).await.unwrap();
    assert_eq!(sb.get_workflow_data(id, "rows").await.unwrap(), Some(data));
    // A guarded write needs the guard's current value, and leaves no trace without it.
    let (old, new) = (Payload::inline("attempt 1"), Payload::inline("attempt 2"));
    let value = Payload::inline("result");
    let guarded = |guard, value| sb.set_workflow_data_if(id, ("guard", guard), "guarded", value);
    assert!(
        !guarded(&old, &value).await.unwrap(),
        "the guard is not set"
    );
    sb.set_workflow_data(id, "guard", &old).await.unwrap();
    assert!(guarded(&old, &value).await.unwrap());
    sb.set_workflow_data(id, "guard", &new).await.unwrap();
    assert!(!guarded(&old, &new).await.unwrap(), "the guard changed");
    assert_eq!(
        sb.get_workflow_data(id, "guarded").await.unwrap(),
        Some(value)
    );
}

/// Get result returns None when not stored.
pub async fn test_get_result_none(sb: &dyn StateBackend) {
    let (inv, call) = make_test_data();
    sb.upsert_invocation(&inv, &call).await.unwrap();

    let result = sb.get_result(&inv.invocation_id).await.unwrap();
    assert_eq!(result, None);
    assert_eq!(sb.get_result(&InvocationId::new()).await.unwrap(), None);
}

/// Store and retrieve an error; an invocation without one has none.
pub async fn test_store_and_get_error(sb: &dyn StateBackend) {
    let (inv, call) = make_test_data();
    sb.upsert_invocation(&inv, &call).await.unwrap();
    assert!(sb.get_error(&inv.invocation_id).await.unwrap().is_none());

    let err = TaskError {
        error_type: "ValueError".to_string(),
        message: "invalid input".to_string(),
        traceback: Some("line 1\nline 2".to_string()),
    };
    sb.store_error(&inv.invocation_id, &err).await.unwrap();

    let got = sb.get_error(&inv.invocation_id).await.unwrap().unwrap();
    assert_eq!(got.error_type, "ValueError");
    assert_eq!(got.message, "invalid input");
    assert_eq!(got.traceback, err.traceback);
    assert!(sb.get_error(&InvocationId::new()).await.unwrap().is_none());
}

/// A history entry of `id`, `ms` after a fixed moment.
fn entry(
    id: &InvocationId,
    status: InvocationStatus,
    runner: Option<&str>,
    ms: i64,
) -> InvocationHistory {
    let record = InvocationStatusRecord {
        status,
        runner_id: runner.map(RunnerId::from_string),
        timestamp: at(ms),
    };
    InvocationHistory::new(id.clone(), record, None)
}

/// History entries come back whole and in the order in which they were added.
pub async fn test_history(sb: &dyn StateBackend) {
    let (inv, call) = make_test_data();
    sb.upsert_invocation(&inv, &call).await.unwrap();
    let id = &inv.invocation_id;
    let mut created = entry(id, InvocationStatus::Registered, None, 0);
    created.message = Some("created".to_owned());
    let added = [
        created,
        entry(id, InvocationStatus::Pending, Some("worker"), 1),
        entry(id, InvocationStatus::Running, Some("worker"), 2),
    ];
    for entry in &added {
        sb.add_history(entry).await.unwrap();
    }
    // Of another run, so not in the answer.
    let other = entry(&InvocationId::new(), InvocationStatus::Registered, None, 1);
    sb.add_history(&other).await.unwrap();

    let said = |history: &[InvocationHistory]| -> Vec<_> {
        let said = |entry: &InvocationHistory| {
            let InvocationHistory {
                invocation_id,
                status_record,
                message,
                ..
            } = entry.clone();
            (invocation_id, status_record, message)
        };
        history.iter().map(said).collect()
    };
    let got = sb.get_history(id).await.unwrap();
    assert_eq!(said(&got), said(&added));
}

/// Purge removes all data.
pub async fn test_purge(sb: &dyn StateBackend) {
    let (inv, call) = make_test_data();
    let id = &inv.invocation_id;
    sb.upsert_invocation(&inv, &call).await.unwrap();
    sb.store_result(id, &Payload::inline(r#""done""#))
        .await
        .unwrap();
    let error = TaskError {
        error_type: "ValueError".to_owned(),
        message: "invalid input".to_owned(),
        traceback: None,
    };
    sb.store_error(id, &error).await.unwrap();
    sb.add_history(&entry(id, InvocationStatus::Registered, None, 0))
        .await
        .unwrap();
    let task = &inv.task_id;
    sb.store_workflow_run(&WorkflowIdentity::root(id.clone(), task.clone()))
        .await
        .unwrap();
    sb.set_workflow_data(id, "key", &Payload::inline("1"))
        .await
        .unwrap();
    sb.store_app_info("shop", "{}").await.unwrap();
    sb.store_runner_context(&StoredRunnerContext::current("worker", "Runner"))
        .await
        .unwrap();

    sb.purge().await.unwrap();

    assert!(sb.get_invocation(id).await.is_err());
    assert!(sb.get_call(&call.call_id).await.is_err());
    assert_eq!(sb.get_result(id).await.unwrap(), None);
    assert!(sb.get_error(id).await.unwrap().is_none());
    assert!(sb.get_history(id).await.unwrap().is_empty());
    assert!(sb.get_all_workflow_types().await.unwrap().is_empty());
    assert!(sb.get_workflow_runs(task).await.unwrap().is_empty());
    assert_eq!(sb.get_workflow_data(id, "key").await.unwrap(), None);
    assert!(sb.get_all_app_infos().await.unwrap().is_empty());
    assert!(sb.get_runner_context("worker").await.unwrap().is_none());
}

/// A retry carry is stored, replaced, removed and purged.
pub async fn test_retry_carry(sb: &dyn StateBackend) {
    let id = InvocationId::new();
    assert_eq!(sb.get_retry_carry(&id).await.unwrap(), None);

    sb.set_retry_carry(&id, Some(&Payload::inline(r#"{"page":2}"#)))
        .await
        .unwrap();
    assert_eq!(
        sb.get_retry_carry(&id).await.unwrap(),
        Some(Payload::inline(r#"{"page":2}"#))
    );

    sb.set_retry_carry(&id, Some(&Payload::inline("[1,2]")))
        .await
        .unwrap();
    assert_eq!(
        sb.get_retry_carry(&id).await.unwrap(),
        Some(Payload::inline("[1,2]"))
    );

    sb.set_retry_carry(&id, None).await.unwrap();
    assert_eq!(sb.get_retry_carry(&id).await.unwrap(), None);

    sb.set_retry_carry(&id, Some(&Payload::inline("3")))
        .await
        .unwrap();
    sb.purge().await.unwrap();
    assert!(matches!(sb.get_retry_carry(&id).await, Ok(None)));
}

// ── Workflows ───────────────────────────────────────────────────────

/// Workflow data is replaced by key, and two workflows do not share it.
pub async fn test_workflow_data(sb: &dyn StateBackend) {
    let (first, second) = (InvocationId::new(), InvocationId::new());
    let read = |id, key| async move { sb.get_workflow_data(id, key).await.unwrap() };
    assert_eq!(read(&first, "page").await, None);
    for (id, value) in [(&first, "1"), (&second, "7"), (&first, "2")] {
        sb.set_workflow_data(id, "page", &Payload::inline(value))
            .await
            .unwrap();
    }
    assert_eq!(read(&first, "page").await, Some(Payload::inline("2")));
    assert_eq!(read(&second, "page").await, Some(Payload::inline("7")));
    assert_eq!(read(&first, "missing").await, None);
}

/// The keys of one workflow come in pages, in the order of their bytes.
pub async fn test_workflow_data_keys(sb: &dyn StateBackend) {
    let flow = InvocationId::new();
    // One whose id begins like this one.
    let longer = InvocationId::from_string(format!("{flow}:step"));
    for (id, key) in [
        (&flow, "step:2"),
        (&flow, "signal:Zebra"),
        (&longer, "1"),
        (&flow, "step:10"),
        (&flow, "signal:apple"),
        (&flow, "é"),
    ] {
        sb.set_workflow_data(id, key, &Payload::inline("1"))
            .await
            .unwrap();
    }
    let mut pages = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let size = PageSize::new(2);
        let page = sb.list_workflow_data(&flow, after.as_deref(), size).await;
        let page = page.unwrap();
        pages.push(page.items);
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    let expected = [
        vec!["signal:Zebra", "signal:apple"],
        vec!["step:10", "step:2"],
        vec!["é"],
    ];
    assert_eq!(pages, expected);
    let none = sb
        .list_workflow_data(&InvocationId::new(), None, PageSize::MAX)
        .await;
    assert!(none.unwrap().items.is_empty());
}

fn run_id(name: &str) -> InvocationId {
    InvocationId::from_string(name)
}

/// Runs are found by the task that started them, each once and whole.
pub async fn test_workflow_runs_by_type(sb: &dyn StateBackend) {
    let (orders, mails) = (test_task_id("orders"), test_task_id("mails"));
    assert!(sb.get_all_workflow_types().await.unwrap().is_empty());
    let root = WorkflowIdentity::root(run_id("run-1"), orders.clone());
    let nested = WorkflowIdentity::child(run_id("run-2"), orders.clone(), run_id("run-1"), 3);
    let mail = WorkflowIdentity::sub_workflow(run_id("run-3"), mails.clone(), run_id("run-1"));
    // The first is stored twice and stays one run.
    for run in [&root, &nested, &mail, &root] {
        sb.store_workflow_run(run).await.unwrap();
    }

    let in_order = |mut runs: Vec<WorkflowIdentity>| {
        runs.sort_by(|a, b| a.workflow_id.as_str().cmp(b.workflow_id.as_str()));
        runs
    };
    let types = sb.get_all_workflow_types().await.unwrap();
    assert_eq!(types.len(), 2, "{types:?}");
    assert!(types.contains(&orders) && types.contains(&mails));
    let runs = sb.get_workflow_runs(&orders).await.unwrap();
    assert_eq!(in_order(runs), [root.clone(), nested.clone()]);
    let runs = sb.get_workflow_runs(&mails).await.unwrap();
    assert_eq!(runs, std::slice::from_ref(&mail));
    let count = |task: TaskId| async move { sb.count_runs_of_type(&task, 10).await.unwrap() };
    assert_eq!(count(orders).await, Count::Exact(2));

    let unknown = test_task_id("unknown");
    assert!(sb.get_workflow_runs(&unknown).await.unwrap().is_empty());
    assert_eq!(count(unknown).await, Count::Exact(0));
}

/// The members of a workflow, and the children of one of them.
pub async fn test_workflow_members(sb: &dyn StateBackend) {
    let task = test_task_id("member_task");
    let root = run_id("run-3");
    let workflow = WorkflowIdentity::root(root.clone(), task.clone());
    let other = WorkflowIdentity::root(run_id("run-9"), task.clone());
    let call = CallDTO::new(task.clone(), SerializedArguments::default());
    for (name, parent, workflow) in [
        ("run-3", None, &workflow),
        ("run-1", Some("run-3"), &workflow),
        ("run-2", Some("run-1"), &workflow),
        ("run-9", None, &other),
    ] {
        let inv = InvocationDTO::with_workflow(
            run_id(name),
            task.clone(),
            call.call_id.clone(),
            parent.map(run_id),
            workflow.clone(),
        );
        sb.upsert_invocation(&inv, &call).await.unwrap();
        // Written again, it is still one member.
        sb.upsert_invocation(&inv, &call).await.unwrap();
    }

    let members = sb.get_workflow_invocations(&root).await.unwrap();
    assert_eq!(sorted(&members), ["run-1", "run-2", "run-3"]);
    let children = sb.get_child_invocations(&root).await.unwrap();
    assert_eq!(sorted(&children), ["run-1"]);
    let unknown = run_id("missing");
    assert!(sb.get_child_invocations(&unknown).await.unwrap().is_empty());
    assert!(sb
        .get_workflow_invocations(&unknown)
        .await
        .unwrap()
        .is_empty());
}

/// The information of an app is replaced, not added.
pub async fn test_app_infos(sb: &dyn StateBackend) {
    assert_eq!(sb.get_app_info("shop").await.unwrap(), None);
    for (app, info) in [
        ("shop", r#"{"n":1}"#),
        ("mail", "{}"),
        ("shop", r#"{"n":2}"#),
    ] {
        sb.store_app_info(app, info).await.unwrap();
    }
    let info = sb.get_app_info("shop").await.unwrap();
    assert_eq!(info.as_deref(), Some(r#"{"n":2}"#));
    let mut infos = sb.get_all_app_infos().await.unwrap();
    infos.sort();
    let expected = [("mail", "{}"), ("shop", r#"{"n":2}"#)];
    assert_eq!(
        infos,
        expected.map(|(app, info)| (app.to_owned(), info.to_owned()))
    );
}

// ── Runners and time ────────────────────────────────────────────────

/// What is known about a runner comes back whole, by its id or its parent, until it is
/// removed.
pub async fn test_runner_contexts(sb: &dyn StateBackend) {
    let mut parent = StoredRunnerContext::current("runner-a", "ProcessRunner");
    parent.started_at = at(0);
    let mut child = parent.new_child("worker-a1", "Worker");
    child.started_at = at(1);
    let mut other = StoredRunnerContext::current("runner-b", "ProcessRunner");
    other.started_at = at(2);
    for context in [&parent, &child, &other] {
        sb.store_runner_context(context).await.unwrap();
    }
    // A context has no equality: compare what is written of it.
    let said = |context: &StoredRunnerContext| serde_json::to_value(context).unwrap();
    let ids = |found: Vec<StoredRunnerContext>| {
        let mut ids: Vec<_> = found.into_iter().map(|found| found.runner_id).collect();
        ids.sort_unstable();
        ids
    };

    for context in [&parent, &child] {
        let got = sb.get_runner_context(&context.runner_id).await.unwrap();
        assert_eq!(said(&got.unwrap()), said(context));
    }
    assert!(sb.get_runner_context("missing").await.unwrap().is_none());

    let children = sb.get_runner_contexts_by_parent("runner-a").await.unwrap();
    assert_eq!(ids(children), ["worker-a1"]);
    let children = sb.get_runner_contexts_by_parent("runner-b").await.unwrap();
    assert!(children.is_empty());

    sb.remove_runner_context("worker-a1").await.unwrap();
    assert!(sb.get_runner_context("worker-a1").await.unwrap().is_none());
    let children = sb.get_runner_contexts_by_parent("runner-a").await.unwrap();
    assert!(children.is_empty());
}

/// Whether a runner worked on a run: then what is known about it stays.
pub async fn test_invocations_by_runner(sb: &dyn StateBackend) {
    for (name, runner) in [
        ("run-1", "worker-a"),
        ("run-2", "worker-a"),
        ("run-3", "worker-a"),
        ("run-4", "worker-b"),
    ] {
        for (status, ms) in [
            (InvocationStatus::Pending, 0),
            (InvocationStatus::Running, 1),
        ] {
            sb.add_history(&entry(&run_id(name), status, Some(runner), ms))
                .await
                .unwrap();
        }
    }
    for (runner, attempts) in [("worker-a", 3), ("worker-b", 1), ("worker-c", 0)] {
        let count = sb.count_attempts(runner, 10).await.unwrap();
        assert_eq!(count, Count::Exact(attempts), "{runner}");
        let referenced = sb.runner_is_referenced(runner).await.unwrap();
        assert_eq!(referenced, attempts > 0, "{runner}");
    }
}

/// Macro to generate all state backend suite tests.
#[macro_export]
macro_rules! state_backend_suite {
    ($setup:expr) => {
        $crate::__state_backend_tests!([]((), $setup));
    };
}

/// Async-setup variant of [`state_backend_suite!`] for testcontainers backends.
///
/// `$setup` is an async expression returning `(_guard, state_backend)`.
/// Tests are `#[ignore = "requires Docker"]`.
#[macro_export]
macro_rules! async_state_backend_suite {
    ($setup:expr) => {
        $crate::__state_backend_tests!([ignore = "requires Docker"] $setup.await);
    };
}

/// The tests of [`state_backend_suite!`] and [`async_state_backend_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __state_backend_tests {
    ($attr:tt $setup:expr) => {
        $crate::__suite_tests!($attr $setup, sb {
            suite_sb_upsert_and_get: $crate::state_backend::test_upsert_and_get(&sb),
            suite_sb_invocation_lineage: $crate::state_backend::test_invocation_lineage(&sb),
            suite_sb_get_call: $crate::state_backend::test_get_call(&sb),
            suite_sb_store_and_get_result: $crate::state_backend::test_store_and_get_result(&sb),
            suite_sb_get_result_none: $crate::state_backend::test_get_result_none(&sb),
            suite_sb_store_and_get_error: $crate::state_backend::test_store_and_get_error(&sb),
            suite_sb_history: $crate::state_backend::test_history(&sb),
            suite_sb_purge: $crate::state_backend::test_purge(&sb),
            suite_sb_retry_carry: $crate::state_backend::test_retry_carry(&sb),
            suite_sb_stored_payload_references_round_trip: $crate::state_backend::test_stored_payload_references_round_trip(&sb),
            suite_sb_workflow_data: $crate::state_backend::test_workflow_data(&sb),
            suite_sb_workflow_data_keys: $crate::state_backend::test_workflow_data_keys(&sb),
            suite_sb_workflow_runs_by_type: $crate::state_backend::test_workflow_runs_by_type(&sb),
            suite_sb_workflow_members: $crate::state_backend::test_workflow_members(&sb),
            suite_sb_app_infos: $crate::state_backend::test_app_infos(&sb),
            suite_sb_runner_contexts: $crate::state_backend::test_runner_contexts(&sb),
            suite_sb_invocations_by_runner: $crate::state_backend::test_invocations_by_runner(&sb),
            suite_sb_related_run_pages: $crate::pages::test_related_run_pages(&sb),
            suite_sb_workflow_run_lists: $crate::pages::test_workflow_run_lists(&sb),
            suite_sb_history_pages: $crate::pages::test_history_pages(&sb),
            suite_sb_attempt_pages: $crate::pages::test_attempt_pages(&sb),
            suite_sb_runner_search: $crate::pages::test_runner_search(&sb),
            suite_sb_batch_reads: $crate::pages::test_batch_reads(&sb),
        });
    };
}
