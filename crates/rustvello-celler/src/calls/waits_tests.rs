//! For which frames the answer of a read waits.
//!
//! A frame that is on its way to the other keepers can still be lost, so an answer that
//! shows its changes waits until it is accepted. An answer about something else must not:
//! workers ask these for each run, and with a slow disk each such wait is one of its
//! writes.

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::Utc;
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_core::page::{Order, PageSize, RunFilter};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinStep};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::joins::{CreateJoin, JoinsOf};
use super::limits::{Park, ParkedKeys, ReleaseWaiters, WaitFor, Waiters};
use super::pages::ListRuns;
use super::runs::{
    AddHistory, GetCall, GetCalls, GetCarry, GetError, GetHistory, GetResult, GetRun, GetRuns,
    LastHistory, SaveRun,
};
use super::triggers::{
    ListConditions, RecordValid, Satisfied, SaveCondition, TriggersOf, ValidConditions, Which,
};
use crate::call::{Call, Local};
use crate::engine::Engine;
use crate::id::Id;
use crate::memory::MemoryStore;
use crate::tx::Times;

fn run(engine: &mut Engine, call: impl Call) -> u64 {
    let (mut job, _answer) = Local::new(Some(Arc::from("app")), call);
    engine.run(&mut *job).unwrap();
    assert!(crate::call::Job::error(&*job).is_none());
    engine.waits_for()
}

/// Decide this in the frame at `position` and send the frame off.
fn frame(engine: &mut Engine, position: u64, call: impl Call) {
    engine.begin(Some(position), Times::default());
    run(engine, call);
    let drafted = engine.end().0.expect("it changes something");
    engine.sent(position, drafted.rows);
}

fn id(name: &str) -> InvocationId {
    InvocationId::from_string(name)
}

fn new_run(name: &str, call: &CallDTO) -> SaveRun {
    SaveRun {
        run: InvocationDTO::new(id(name), call.task_id.clone(), call.call_id.clone()),
        call: call.clone(),
    }
}

#[test]
fn an_answer_waits_only_for_changes_of_what_it_shows() {
    let store = MemoryStore::new();
    let mut engine = store.engine();
    let task = TaskId::new("shop", "pay");
    let call = CallDTO::new(task.clone(), SerializedArguments::new());
    let mut arguments = SerializedArguments::new();
    arguments.insert("n", "2");
    let other = CallDTO::new(task.clone(), arguments);

    // The run that the reads ask for is accepted. Each later frame is on its way.
    frame(&mut engine, 1, new_run("run", &call));
    engine.accepted(1);
    frame(&mut engine, 2, new_run("other", &other));
    let parked = ParkedInvocation::new(id("parked"), task.clone(), None, 1, "default", 0.0);
    frame(&mut engine, 3, Park { parked });
    let (waiter, runs) = (id("waiter"), vec![id("other")]);
    frame(&mut engine, 4, WaitFor { waiter, runs });
    let condition = SaveCondition {
        id: "paid".to_owned(),
        json: "{}".to_owned(),
        tasks: vec![task.clone()],
        code: None,
        cron: false,
    };
    frame(&mut engine, 5, condition);
    let valid = RecordValid {
        id: "paid-1".to_owned(),
        condition: "paid".to_owned(),
        context: "{}".to_owned(),
    };
    frame(&mut engine, 6, valid);
    let step = JoinStep {
        task_id: task.clone(),
        kwargs: BTreeMap::new(),
        arg_name: "results".into(),
        queue: "default".into(),
        priority: 0.5,
        workflow_root: false,
        single_result: false,
    };
    let policy = JoinFailurePolicy::Fail;
    let join = JoinRecord::new(JoinId::new(), vec![id("other")], step, policy, Vec::new());
    let join = CreateJoin {
        join,
        ended: vec![0],
        more: false,
    };
    frame(&mut engine, 7, join);
    let status = InvocationStatusRecord {
        status: InvocationStatus::Running,
        runner_id: None,
        timestamp: Utc::now(),
    };
    let entry = InvocationHistory::new(id("other"), status, None);
    frame(&mut engine, 8, AddHistory { entry });

    engine.begin(Some(9), Times::default());
    let engine = &mut *engine;
    let (one, two) = (Id::new("run"), Id::new("other"));
    let size = PageSize::new(10);

    // What a worker asks for the run that it takes, runs and ends.
    assert_eq!(run(engine, GetRun { id: one.clone() }), 0);
    let call_id = call.call_id.clone();
    assert_eq!(run(engine, GetCall { id: call_id }), 0);
    assert_eq!(run(engine, GetResult { run: one.clone() }), 0);
    assert_eq!(run(engine, GetError { run: one.clone() }), 0);
    assert_eq!(run(engine, GetCarry { run: one.clone() }), 0);
    let ids = vec![one.clone()];
    assert_eq!(run(engine, GetRuns { ids }), 0);

    // The same for the run that is on its way, and what else shows a change.
    assert_eq!(run(engine, GetRun { id: two.clone() }), 2);
    let ids = vec![call.call_id.clone(), other.call_id.clone()];
    assert_eq!(run(engine, GetCalls { ids }), 2);
    let ids = vec![one.clone(), two.clone()];
    assert_eq!(run(engine, GetRuns { ids }), 2);

    // Lists that nearly always say "none": they wait for changes of their own kind.
    let keys = ParkedKeys {
        task: Some(task.clone()),
        after: None,
        size,
    };
    assert_eq!(run(engine, keys), 3);
    let waiters = Waiters {
        run: id("run"),
        after: None,
        size,
    };
    assert_eq!(run(engine, waiters), 4);
    assert_eq!(run(engine, ReleaseWaiters { run: id("run") }), 4);
    let which = Which::Task(task);
    assert_eq!(run(engine, ListConditions { which, after: None }), 5);
    let triggers = TriggersOf {
        condition: "paid".to_owned(),
        after: None,
    };
    assert_eq!(run(engine, triggers), 0, "there is no trigger yet");
    assert_eq!(run(engine, Satisfied { after: None, size }), 6);
    let pending = ValidConditions {
        condition: "paid".to_owned(),
        after: None,
        size,
    };
    assert_eq!(run(engine, pending), 6);
    let key = one.clone();
    assert_eq!(run(engine, JoinsOf { key, after: None }), 7);
    let history = GetHistory {
        run: one.clone(),
        after: None,
        size,
        order: Order::OldestFirst,
    };
    assert_eq!(run(engine, history), 8);
    let (runs, most) = (vec![one], size);
    assert_eq!(run(engine, LastHistory { runs, most }), 8);

    // A list of runs shows everything.
    let list = ListRuns {
        filter: RunFilter::default(),
        after: None,
        size,
    };
    assert_eq!(run(engine, list), 8);
}
