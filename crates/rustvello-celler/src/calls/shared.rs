//! Reading and writing runs: what more than one subject needs.

use std::sync::Arc;

use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::{
    InvocationDTO, InvocationHistory, TraceContextCarrier, WorkflowIdentity,
};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::InvocationStatusRecord;

use crate::body::{encode_arguments, encode_payload, Files};
use crate::id::{micros, time, Id, Sym};
use crate::rows::{
    known, Call, CallKey, Fault, Flow, FlowData, FlowRun, Hist, Outcome, Run, RunnerInfo, Stat,
};
use crate::state::App;
use crate::tx::Tx;

pub(crate) fn not_found(id: &Id) -> RustvelloError {
    RustvelloError::InvocationNotFound {
        invocation_id: id.run(),
    }
}

pub(crate) fn stat(tx: &Tx<'_>, id: &Id) -> RustvelloResult<Stat> {
    tx.get::<Stat>(id).ok_or_else(|| not_found(id))
}

pub(crate) fn record(stat: &Stat) -> InvocationStatusRecord {
    InvocationStatusRecord {
        status: stat.status.status(),
        runner_id: stat.runner.as_ref().map(Id::runner),
        timestamp: time(stat.since),
    }
}

/// Store the arguments of a call unless they are there.
pub(crate) fn save_call(tx: &mut Tx<'_>, call: &CallDTO) -> RustvelloResult<CallKey> {
    let task = tx.task(&call.task_id)?;
    let key = CallKey::new(task, &call.call_id);
    if !tx.has::<Call>(&key) {
        let arguments = tx.put_body(&encode_arguments(&call.serialized_arguments))?;
        tx.put(Call {
            key: key.clone(),
            arguments,
        })?;
    }
    Ok(key)
}

pub(crate) fn flow(tx: &mut Tx<'_>, workflow: &WorkflowIdentity) -> RustvelloResult<Flow> {
    Ok(Flow {
        id: Id::from(&workflow.workflow_id),
        kind: tx.task(&workflow.workflow_type)?,
        parent: workflow.parent_id.as_ref().map(Id::from),
        depth: workflow.depth,
    })
}

pub(crate) fn workflow(app: &App, flow: &Flow) -> RustvelloResult<WorkflowIdentity> {
    Ok(WorkflowIdentity {
        workflow_id: flow.id.run(),
        workflow_type: app.task(flow.kind)?,
        parent_id: flow.parent.as_ref().map(Id::run),
        depth: flow.depth,
    })
}

/// Store the run as the state backend knows it. Its call is stored before.
pub(crate) fn save_run(
    tx: &mut Tx<'_>,
    run: &InvocationDTO,
    call: CallKey,
    submission: Option<u128>,
) -> RustvelloResult<()> {
    let status = run.status.into();
    known(status)?;
    let flow = run
        .workflow
        .as_ref()
        .map(|workflow| flow(tx, workflow))
        .transpose()?;
    let task = tx.task(&run.task_id)?;
    tx.put(Run {
        id: Id::from(&run.invocation_id),
        task,
        call,
        status,
        created: micros(run.created_at),
        updated: micros(run.updated_at),
        parent: run.parent_invocation_id.as_ref().map(Id::from),
        flow,
        traceparent: run.trace_context.traceparent.as_deref().map(Box::from),
        tracestate: run.trace_context.tracestate.as_deref().map(Box::from),
        submission,
    })
}

/// The run as the engine knows it. Its status is the one the orchestrator part
/// holds, when this store has both.
pub(crate) fn run_dto(app: &App, run: &Run) -> RustvelloResult<InvocationDTO> {
    run_dto_of(run, app.get::<Stat>(&run.id).as_ref(), |task| {
        app.task(task)
    })
}

/// The same for a run whose rows are not in memory.
pub(crate) fn run_dto_of(
    run: &Run,
    stat: Option<&Stat>,
    task: impl Fn(Sym) -> RustvelloResult<TaskId>,
) -> RustvelloResult<InvocationDTO> {
    let task_id = task(run.task)?;
    let call_id = run.call.call_id(task(run.call.task)?);
    // A status that says nothing new does not count as an update.
    let (status, updated) = stat
        .filter(|stat| stat.status != run.status)
        .map_or((run.status, run.updated), |stat| (stat.status, stat.since));
    let mut dto = InvocationDTO::new(run.id.run(), task_id, call_id).with_trace_context(
        TraceContextCarrier {
            traceparent: run.traceparent.as_deref().map(str::to_owned),
            tracestate: run.tracestate.as_deref().map(str::to_owned),
        },
    );
    dto.status = status.status();
    dto.created_at = time(run.created);
    dto.updated_at = time(updated);
    dto.parent_invocation_id = run.parent.as_ref().map(Id::run);
    dto.workflow = run
        .flow
        .as_ref()
        .map(|flow| {
            Ok::<_, RustvelloError>(WorkflowIdentity {
                workflow_id: flow.id.run(),
                workflow_type: task(flow.kind)?,
                parent_id: flow.parent.as_ref().map(Id::run),
                depth: flow.depth,
            })
        })
        .transpose()?;
    Ok(dto)
}

/// Write a history entry.
pub(crate) fn add_history(tx: &mut Tx<'_>, entry: &InvocationHistory) -> RustvelloResult<()> {
    let record = &entry.status_record;
    known(record.status.into())?;
    let owner = record.runner_id.as_ref().map(Id::from);
    let writer = entry.runner_id.as_ref().map(Id::from);
    let seq = tx.next_seq()?;
    tx.put(Hist {
        run: Id::from(&entry.invocation_id),
        seq,
        status: record.status.into(),
        writer: writer.filter(|writer| Some(writer) != owner.as_ref()),
        owner,
        at: micros(record.timestamp),
        registered_by: entry.registered_by_inv_id.as_ref().map(Id::from),
        seen: entry.history_timestamp.map(micros),
        note: entry.message.as_deref().map(Box::from),
    })
}

pub(crate) fn history_dto(entry: &Hist) -> InvocationHistory {
    let mut dto = InvocationHistory::new(
        entry.run.run(),
        InvocationStatusRecord {
            status: entry.status.status(),
            runner_id: entry.owner.as_ref().map(Id::runner),
            timestamp: time(entry.at),
        },
        entry.note.as_deref().map(str::to_owned),
    );
    dto.runner_id = entry.worker().map(Id::runner);
    dto.registered_by_inv_id = entry.registered_by.as_ref().map(Id::run);
    dto.history_timestamp = entry.seen.map(time);
    dto
}

pub(crate) fn save_result(tx: &mut Tx<'_>, run: Id, result: &Payload) -> RustvelloResult<()> {
    let result = tx.put_body(&encode_payload(result))?;
    tx.put(Outcome { run, result })
}

pub(crate) fn save_error(tx: &mut Tx<'_>, run: Id, error: &TaskError) -> RustvelloResult<()> {
    let json = serde_json::to_vec(error).map_err(|error| RustvelloError::Serialization {
        message: error.to_string(),
    })?;
    let error = tx.put_body(&json)?;
    tx.put(Fault { run, error })
}

pub(crate) fn save_flow_run(tx: &mut Tx<'_>, workflow: &WorkflowIdentity) -> RustvelloResult<()> {
    let flow = flow(tx, workflow)?;
    // It keeps its place in the lists when it is stored again.
    let before = tx.get::<FlowRun>(&flow.id);
    tx.put(FlowRun {
        id: flow.id,
        kind: flow.kind,
        parent: flow.parent,
        depth: flow.depth,
        started: before.map_or(tx.now(), |flow| flow.started),
    })
}

pub(crate) fn save_flow_data(
    tx: &mut Tx<'_>,
    flow: Id,
    name: &str,
    value: &Payload,
) -> RustvelloResult<()> {
    let value = tx.put_body(&encode_payload(value))?;
    tx.put(FlowData {
        flow,
        name: Arc::from(name),
        value,
    })
}

/// A saved value of a workflow that the decision needs. May read a file.
pub(crate) fn flow_data(tx: &Tx<'_>, flow: &Id, name: &str) -> RustvelloResult<Option<Payload>> {
    tx.get::<FlowData>(&(flow.clone(), Arc::from(name)))
        .map(|data| crate::body::decode_payload(&tx.read_body(&data.value)?))
        .transpose()
}

pub(crate) fn save_runner(tx: &mut Tx<'_>, runner: &StoredRunnerContext) -> RustvelloResult<()> {
    let json = serde_json::to_string(runner).map_err(|error| RustvelloError::Serialization {
        message: error.to_string(),
    })?;
    tx.put(RunnerInfo {
        id: Id::new(&runner.runner_id),
        parent: runner.parent_runner_id.as_deref().map(Id::new),
        json: json.into_boxed_str(),
    })
}

/// Read a call's arguments after the door has opened.
pub(crate) fn call_dto(
    app: &App,
    call: &Call,
) -> RustvelloResult<impl FnOnce(&dyn Files) -> RustvelloResult<CallDTO> + Send + 'static> {
    let task_id = app.task(call.key.task)?;
    let call = call.clone();
    Ok(move |files: &dyn Files| call_dto_of(&call, task_id, files))
}

pub(crate) fn call_dto_of(
    call: &Call,
    task_id: TaskId,
    files: &dyn Files,
) -> RustvelloResult<CallDTO> {
    Ok(CallDTO {
        call_id: call.key.call_id(task_id.clone()),
        task_id,
        serialized_arguments: files.arguments(&call.arguments)?,
    })
}

pub(crate) fn ids<'a>(ids: impl IntoIterator<Item = &'a Id>) -> Vec<InvocationId> {
    ids.into_iter().map(Id::run).collect()
}
