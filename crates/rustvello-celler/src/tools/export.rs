//! Copy what a store knows about the runs of one app into another state backend:
//! into the SQLite one, for questions in SQL.

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::payload::PayloadStore;
use rustvello_core::state_backend::StateBackend;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::payload::{self, PayloadRef};
use rustvello_proto::status::InvocationStatusRecord;

use super::show::app_of;
use super::stopped::Stopped;
use crate::body::Files;
use crate::calls::shared::{call_dto, history_dto, record, run_dto};
use crate::cold::ColdView;
use crate::id::time;
use crate::keeper::load::Loaded;
use crate::rows::state::AppInfo;
use crate::rows::store::{hex, Codec, Hold, Stored};
use crate::rows::{
    Call, Carry, Fault, Flow, FlowData, FlowRun, Hist, Outcome, Run, RunnerInfo, Stat,
};
use crate::state::App;

/// The status of a run as it was, which no backend lets a caller set.
#[derive(Debug, Clone, PartialEq)]
pub struct Status {
    pub run: InvocationId,
    pub record: InvocationStatusRecord,
    pub retries: u32,
}

/// Everything of one run, from memory or from a file of finished runs.
struct OneRun {
    run: Run,
    stat: Option<Stat>,
    call: Option<Call>,
    history: Vec<Hist>,
    result: Option<Outcome>,
    error: Option<Fault>,
    carry: Option<Carry>,
}

/// Copy runs with their arguments, history, results and errors, workflows with
/// their saved values, runners, app infos and large payloads. Queues, limits,
/// joins and triggers are not copied. The caller stores the statuses.
pub async fn export(
    stopped: &Stopped,
    loaded: &Loaded,
    app: &str,
    states: &dyn StateBackend,
    payloads: &dyn PayloadStore,
) -> RustvelloResult<Vec<Status>> {
    let app = app_of(&loaded.state, app)?;
    let files: &dyn Files = &**stopped.files();
    for row in app.all::<Stored>() {
        let digest = row.digest.text();
        let bytes = files.blob(&hex(&row.file))?.ok_or_else(|| {
            RustvelloError::payload_corrupt(format!("the file of the payload {digest} is missing"))
        })?;
        let meta = PayloadRef {
            digest,
            size: row.size,
            stored_size: row.stored_size,
            codec: match row.codec {
                Codec::None => payload::Codec::None,
                Codec::Zstd => payload::Codec::Zstd,
            },
        };
        payloads.put(&meta, &bytes).await?;
    }
    for hold in app.all::<Hold>() {
        let holder = hold.holder.to_string();
        payloads.hold(&holder, &[hold.digest.text()]).await?;
    }
    for info in app.all::<AppInfo>() {
        states.store_app_info(&info.app, &info.json).await?;
    }
    for runner in app.all::<RunnerInfo>() {
        let context = serde_json::from_str(&runner.json).map_err(|error| unreadable(&error))?;
        states.store_runner_context(&context).await?;
    }
    for flow in app.all::<FlowRun>() {
        copy_flow(app, flow, states).await?;
    }
    for data in app.all::<FlowData>() {
        copy_data(files, &data, states).await?;
    }
    let mut statuses = Vec::new();
    for run in app.all::<Run>() {
        let id = run.id.clone();
        let one = OneRun {
            stat: app.get(&id),
            call: app.get(&run.call),
            history: app
                .range::<Hist>((id.clone(), 0)..=(id.clone(), u64::MAX))
                .collect(),
            result: app.get(&id),
            error: app.get(&id),
            carry: app.get(&id),
            run,
        };
        statuses.push(copy_run(app, files, one, states).await?);
    }
    // First their ids, then one run at a time: a walk cannot wait for a database.
    let cold = ColdView::of(app);
    let mut finished = Vec::new();
    cold.each_run(files, &mut |run| {
        finished.extend(run.get::<Run>().map(|run| run.id));
        Ok(())
    })?;
    for id in finished {
        let Some(cold) = cold.run(files, &id)? else {
            continue;
        };
        for flow in cold.all::<FlowRun>() {
            copy_flow(app, flow, states).await?;
        }
        for data in cold.all::<FlowData>() {
            copy_data(files, &data, states).await?;
        }
        if let Some(run) = cold.get::<Run>() {
            let one = OneRun {
                run,
                stat: cold.get(),
                call: cold.get(),
                history: cold.all(),
                result: cold.get(),
                error: cold.get(),
                carry: cold.get(),
            };
            statuses.push(copy_run(app, files, one, states).await?);
        }
    }
    Ok(statuses)
}

fn unreadable(error: &serde_json::Error) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("a stored text cannot be read: {error}"),
    }
}

async fn copy_flow(app: &App, flow: FlowRun, states: &dyn StateBackend) -> RustvelloResult<()> {
    let flow = Flow {
        id: flow.id,
        kind: flow.kind,
        parent: flow.parent,
        depth: flow.depth,
    };
    let workflow = crate::calls::shared::workflow(app, &flow)?;
    states.store_workflow_run(&workflow).await
}

async fn copy_data(
    files: &dyn Files,
    data: &FlowData,
    states: &dyn StateBackend,
) -> RustvelloResult<()> {
    let value = files.payload(&data.value)?;
    states
        .set_workflow_data(&data.flow.run(), &data.name, &value)
        .await
}

async fn copy_run(
    app: &App,
    files: &dyn Files,
    one: OneRun,
    states: &dyn StateBackend,
) -> RustvelloResult<Status> {
    let mut run = run_dto(app, &one.run)?;
    if let Some(stat) = &one.stat {
        run.status = stat.status.status();
        run.updated_at = time(stat.since);
    }
    let call = match &one.call {
        Some(call) => call_dto(app, call)?(files)?,
        None => CallDTO {
            call_id: run.call_id.clone(),
            task_id: run.task_id.clone(),
            serialized_arguments: SerializedArguments::new(),
        },
    };
    states.upsert_invocation(&run, &call).await?;
    let id = &run.invocation_id;
    for entry in &one.history {
        states.add_history(&history_dto(entry)).await?;
    }
    if let Some(row) = &one.result {
        states
            .store_result(id, &files.payload(&row.result)?)
            .await?;
    }
    if let Some(row) = &one.error {
        let error = serde_json::from_slice(&files.body(&row.error)?);
        let error = error.map_err(|error| unreadable(&error))?;
        states.store_error(id, &error).await?;
    }
    if let Some(row) = &one.carry {
        let carry = files.payload(&row.carry)?;
        states.set_retry_carry(id, Some(&carry)).await?;
    }
    Ok(Status {
        record: one.stat.as_ref().map_or_else(
            || InvocationStatusRecord {
                status: run.status,
                runner_id: None,
                timestamp: run.updated_at,
            },
            record,
        ),
        retries: one.stat.map_or(0, |stat| stat.retries),
        run: run.invocation_id,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustvello_core::state_backend::StateBackendCore;
    use rustvello_proto::status::InvocationStatus;
    use rustvello_sqlite::db::Database;
    use rustvello_sqlite::payload_store::SqlitePayloadStore;
    use rustvello_sqlite::state_backend::SqliteStateBackend;

    use super::*;
    use crate::tools::made::{Made, RESULT};

    #[tokio::test]
    async fn the_sqlite_backend_reads_an_exported_store() {
        let mut made = Made::with_runs(3);
        made.payload(b"large");
        let place = tempfile::TempDir::new().unwrap();
        let db = Arc::new(Database::open(place.path().join("copy.db"), "shop").unwrap());
        let states = SqliteStateBackend::new(Arc::clone(&db));
        let payloads = SqlitePayloadStore::new(db);

        let stopped = Stopped::open(made.path()).unwrap();
        let loaded = stopped.load(None).unwrap();
        let statuses = export(&stopped, &loaded, "shop", &states, &payloads)
            .await
            .unwrap();
        assert_eq!(statuses.len(), 3);
        assert_eq!(statuses[0].record.status, InvocationStatus::Success);

        let id = InvocationId::from_string("run-2".to_owned());
        let run = states.get_invocation(&id).await.unwrap();
        assert_eq!(run.status, InvocationStatus::Success);
        let call = states.get_call(&run.call_id).await.unwrap();
        assert_eq!(call.serialized_arguments.inline("order"), Some("2"));
        let result = states.get_result(&id).await.unwrap().unwrap();
        assert_eq!(result.as_inline(), Some(RESULT));
        assert_eq!(payloads.get("large").await.unwrap().bytes, b"large");
    }
}
