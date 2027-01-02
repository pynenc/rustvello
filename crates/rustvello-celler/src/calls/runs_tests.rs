//! Tests of [`super`].

use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustvello_core::page::{Count, RunnerFilter, RunsOf, TimeRange};
use rustvello_core::state_backend::{
    StateBackendJoin, StateBackendQuery, StateBackendRunner, StoredRunnerContext,
};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::invocation::WorkflowIdentity;
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinState, JoinStep};
use rustvello_proto::status::InvocationStatusRecord;
use rustvello_test_suite::whole::WholeState;

use super::*;
use crate::call::Call as _;
use crate::memory::MemoryStore;

fn store() -> (Arc<MemoryStore>, CellerStateBackend) {
    let store = Arc::new(MemoryStore::new());
    let door: Arc<dyn crate::link::Door> = Arc::<MemoryStore>::clone(&store);
    (store, CellerStateBackend::new(Link::here(door, "app")))
}

/// Work on the rows of the app without a call; the bytes it would log.
fn inside<T>(
    store: &MemoryStore,
    work: impl FnOnce(&mut Tx<'_>) -> RustvelloResult<T>,
) -> (T, usize) {
    let mut engine = store.engine();
    let done = engine
        .upkeep(|tx| {
            tx.enter("app")?;
            work(tx)
        })
        .unwrap();
    let size = engine.size();
    let _ = engine.end();
    (done, size)
}

fn sound(store: &MemoryStore) {
    let engine = store.engine();
    engine.state.audit().unwrap();
    assert_eq!(engine.state.recount(), engine.state.hash());
}

fn task() -> TaskId {
    TaskId::new("shop", "pay")
}

fn call(n: u32) -> CallDTO {
    let mut arguments = SerializedArguments::new();
    arguments.insert("n", n.to_string());
    CallDTO::new(task(), arguments)
}

async fn run(backend: &CellerStateBackend, id: &str, call: &CallDTO) -> InvocationId {
    let id = InvocationId::from_string(id);
    let run = InvocationDTO::new(id.clone(), task(), call.call_id.clone());
    backend.upsert_invocation(&run, call).await.unwrap();
    id
}

fn at(micros: i64) -> DateTime<Utc> {
    time(1_700_000_000_000_000 + micros)
}

fn entry(run: &InvocationId, micros: i64, worker: &str) -> InvocationHistory {
    let record = InvocationStatusRecord {
        status: InvocationStatus::Running,
        runner_id: Some(RunnerId::from_string(worker)),
        timestamp: at(micros),
    };
    InvocationHistory::new(run.clone(), record, None)
}

#[tokio::test]
async fn only_the_worker_that_runs_a_run_stores_its_end() {
    let (store, backend) = store();
    let id = run(&backend, "run-1", &call(1)).await;
    let (me, other) = (RunnerId::from_string("me"), RunnerId::from_string("other"));
    let result = Payload::inline("1");
    let error = backend
        .store_result_for_runner(&id, &result, &me)
        .await
        .unwrap_err();
    assert!(matches!(error, RustvelloError::InvocationNotFound { .. }));

    let running = |status: InvocationStatus| {
        inside(&store, |tx| {
            let task = tx.task(&task())?;
            tx.put(Stat {
                id: Id::new("run-1"),
                status: status.into(),
                since: 0,
                runner: Some(Id::new("me")),
                task,
                call: 0,
                retries: 0,
                purge_at: None,
                held: 0,
                start: 0,
                created: 0,
                args: None,
            })
        });
    };
    running(InvocationStatus::Running);
    let error = backend
        .store_result_for_runner(&id, &result, &other)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        RustvelloError::OwnershipViolation { current_owner, attempted_owner, .. }
            if current_owner == "me" && attempted_owner == "other"
    ));
    assert_eq!(backend.get_result(&id).await.unwrap(), None);
    backend
        .store_result_for_runner(&id, &result, &me)
        .await
        .unwrap();
    assert_eq!(backend.get_result(&id).await.unwrap(), Some(result));

    running(InvocationStatus::Success);
    let failure = TaskError {
        error_type: "E".into(),
        message: "late".into(),
        traceback: None,
    };
    assert!(backend
        .store_error_for_runner(&id, &failure, &me)
        .await
        .is_err());
    assert!(backend.get_error(&id).await.unwrap().is_none());
    sound(&store);
}

#[tokio::test]
async fn a_call_goes_with_the_last_run_that_uses_it() {
    let (store, backend) = store();
    let (shared, own) = (call(1), call(2));
    let a = run(&backend, "a", &shared).await;
    let b = run(&backend, "b", &shared).await;
    let c = run(&backend, "c", &own).await;
    backend.purge_invocation(&a).await.unwrap();
    backend.purge_invocation(&c).await.unwrap();
    assert!(backend.get_call(&shared.call_id).await.is_ok());
    assert!(backend.get_call(&own.call_id).await.is_err());
    backend.purge_invocation(&b).await.unwrap();
    backend.purge_invocation(&b).await.unwrap();
    assert!(backend.get_call(&shared.call_id).await.is_err());
    sound(&store);
}

/// Rule 27: a purge deletes at most a slice of rows in one frame.
#[tokio::test]
async fn a_purge_goes_in_slices_and_leaves_nothing() {
    let (store, backend) = store();
    let id = run(&backend, "flow", &call(1)).await;
    let rows = DELETES + 10;
    inside(&store, |tx| {
        for n in 0..rows {
            tx.put(FlowData {
                flow: Id::new("flow"),
                name: format!("step-{n:05}").into(),
                value: Body::Here(Arc::from(&b"1"[..])),
            })?;
        }
        Ok(())
    });
    let purge = PurgeRun {
        run: Id::new("flow"),
    };
    assert!(backend.link.call(purge.clone()).await.unwrap());
    assert!(
        backend.get_invocation(&id).await.is_ok(),
        "the run goes last, so that a purge can go on"
    );
    assert!(!backend.link.call(purge).await.unwrap());
    assert!(backend.get_invocation(&id).await.is_err());
    assert_eq!(store.engine().state.app(1).unwrap().len::<FlowData>(), 0);

    inside(&store, |tx| {
        for n in 0..rows {
            tx.put(FlowData {
                flow: Id::new("flow"),
                name: format!("step-{n:05}").into(),
                value: Body::Here(Arc::from(&b"1"[..])),
            })?;
        }
        Ok(())
    });
    run(&backend, "other", &call(1)).await;
    backend.store_app_info("app", "{}").await.unwrap();
    backend.purge().await.unwrap();
    let left: Vec<_> = {
        let engine = store.engine();
        let sizes = engine.state.app(1).unwrap().sizes();
        sizes.into_iter().filter(|(_, n)| *n > 0).collect()
    };
    // The ids of the removed runs stay known for a while.
    assert_eq!(left, [("counters", 1), ("names", 1), ("removed", 2)]);
    sound(&store);
}

#[tokio::test]
async fn a_list_longer_than_a_slice_comes_whole_and_in_order() {
    let (store, backend) = store();
    let run = InvocationId::from_string("run-1");
    let entries = 2 * ROWS as i64 + 10;
    for n in 0..entries {
        // Written in the opposite order of their times.
        let entry = entry(&run, entries - n, if n % 2 == 0 { "even" } else { "odd" });
        backend.add_history(&entry).await.unwrap();
    }
    let history = backend.get_history(&run).await.unwrap();
    assert_eq!(history.len() as i64, entries);
    assert_eq!(history[0].status_record.timestamp, at(entries));
    let times = |list: Vec<InvocationHistory>| -> Vec<i64> {
        list.iter()
            .map(|entry| {
                (entry.status_record.timestamp - at(0))
                    .num_microseconds()
                    .unwrap()
            })
            .collect()
    };
    let range = TimeRange::new(at(2), at(entries - 1));
    let up = backend.history_in(range, Order::OldestFirst).await.unwrap();
    assert_eq!(times(up), (2..entries).collect::<Vec<_>>());
    let down = backend.history_in(range, Order::NewestFirst).await.unwrap();
    assert_eq!(times(down), (2..entries).rev().collect::<Vec<_>>());

    for n in 0..ROWS + 5 {
        let flow = WorkflowIdentity::root(InvocationId::from_string(format!("w-{n:05}")), task());
        backend.store_workflow_run(&flow).await.unwrap();
    }
    let ids = |flows: Vec<WorkflowIdentity>| -> Vec<String> {
        flows
            .iter()
            .map(|flow| flow.workflow_id.to_string())
            .collect()
    };
    let flows = ids(backend.get_workflow_runs(&task()).await.unwrap());
    assert_eq!(flows.len(), ROWS + 5);
    assert!(flows.is_sorted_by(|a, b| a > b), "the newest first");
    sound(&store);
}

/// The first run of a workflow stands at its place among the members, also
/// when a page begins behind it.
#[tokio::test]
async fn the_first_run_of_a_workflow_is_a_member() {
    let (store, backend) = store();
    let flow = WorkflowIdentity::root(InvocationId::from_string("m"), task());
    let call = call(1);
    for id in ["a", "m", "z", "q"] {
        let run = InvocationDTO::with_workflow(
            InvocationId::from_string(id),
            task(),
            call.call_id.clone(),
            (id != "m").then(|| InvocationId::from_string("m")),
            flow.clone(),
        );
        backend.upsert_invocation(&run, &call).await.unwrap();
    }
    let of = RunsOf::Workflow(flow.workflow_id.clone());
    for size in [1, 2, 3, 10] {
        let (mut ids, mut after) = (Vec::new(), None);
        loop {
            let page = backend.list_related(&of, after.as_ref(), PageSize::new(size));
            let page = page.await.unwrap();
            ids.extend(page.items.iter().map(|run| run.invocation_id.to_string()));
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(ids, ["q", "z", "m", "a"], "the newest first, {size} a page");
    }
    assert_eq!(
        backend.count_related(&of, 10).await.unwrap(),
        Count::Exact(4)
    );
    let children = backend
        .get_child_invocations(&flow.workflow_id)
        .await
        .unwrap();
    assert_eq!(children.len(), 3);
    sound(&store);
}

#[tokio::test]
async fn workers_are_found_by_parent_part_and_use() {
    let (store, backend) = store();
    let parent = StoredRunnerContext::current("Host-1", "Runner");
    backend.store_runner_context(&parent).await.unwrap();
    for n in 0..3 {
        let worker = parent.new_child(format!("worker-{n}"), "Worker");
        backend.store_runner_context(&worker).await.unwrap();
    }
    let children = backend
        .get_runner_contexts_by_parent("Host-1")
        .await
        .unwrap();
    assert_eq!(children.len(), 3);
    let begins = RunnerFilter {
        id_prefix: Some("Host".to_owned()),
        ..RunnerFilter::default()
    };
    let found = backend.runners(&begins).await.unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].runner_id, "Host-1");

    let run = InvocationId::from_string("run-1");
    for n in 0..3 {
        backend
            .add_history(&entry(&run, n, "worker-1"))
            .await
            .unwrap();
    }
    let attempts = backend.attempts("worker-1").await.unwrap();
    assert_eq!(attempts.len(), 3);
    assert!(attempts.iter().all(|entry| entry.invocation_id == run));
    let count = backend.count_attempts("worker-1", 10).await.unwrap();
    assert_eq!(count, Count::Exact(3));
    assert!(backend.runner_is_referenced("worker-1").await.unwrap());
    assert!(!backend.runner_is_referenced("worker-2").await.unwrap());
    backend.purge_invocation(&run).await.unwrap();
    assert!(!backend.runner_is_referenced("worker-1").await.unwrap());
    backend.remove_runner_context("worker-1").await.unwrap();
    assert!(backend
        .get_runner_context("worker-1")
        .await
        .unwrap()
        .is_none());
    sound(&store);
}

#[tokio::test]
async fn a_member_that_ends_does_not_write_the_whole_join_again() {
    let (store, backend) = store();
    let members: Vec<InvocationId> = (0..2_000)
        .map(|n| InvocationId::from_string(format!("member-{n:05}")))
        .collect();
    let step = JoinStep {
        task_id: task(),
        kwargs: std::collections::BTreeMap::new(),
        arg_name: "results".into(),
        queue: "default".into(),
        priority: 0.5,
        workflow_root: false,
        single_result: false,
    };
    let mut join = JoinRecord::new(
        JoinId::new(),
        members.clone(),
        step,
        JoinFailurePolicy::Fail,
        Vec::new(),
    );
    // A run can stand in a join twice.
    join.members.push(members[1_999].clone());
    backend.create_join(&join).await.unwrap();
    let key = Id::new(join.join_id.as_str());
    let (_, size) = inside(&store, |tx| {
        super::super::joins::EndJoinMember {
            join: key,
            member: members[1_999].clone(),
        }
        .run(tx)
    });
    assert!(size < 400, "{size} bytes for one member that ended");
    let read = backend.get_join(&join.join_id).await.unwrap().unwrap();
    assert_eq!(read.members, join.members);
    assert_eq!(read.finished, [members[1_999].clone()]);
    assert_eq!(read.created_at, join.created_at);
    assert!(!read.all_finished());

    backend
        .finish_join(&join.join_id, JoinState::Failed, Some(&members[0]))
        .await
        .unwrap();
    assert_eq!(
        backend.remove_finished_joins_of(&members[7]).await.unwrap(),
        1
    );
    assert!(store
        .engine()
        .state
        .app(1)
        .unwrap()
        .index()
        .state
        .joins_by_key
        .is_empty());
    sound(&store);
}
