use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::future::try_join_all;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::{ReplaceOptions, UpdateOptions};

use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::page::{
    Count, HistoryCursor, Order, Page, PageSize, RunCursor, RunnerFilter, RunsOf, TimeRange,
    WorkflowRun, WorkflowRunCursor, MAX_BATCH_IDS,
};
use rustvello_core::state_backend::{
    StateBackendCore, StateBackendQuery, StateBackendRunner, StoredRunnerContext,
};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use crate::connection::{mongo_err, MongoPool};
use crate::fence;
use crate::indexes;
use crate::orchestrator::{deserialize_record, STATUS_COL};
use crate::page::{self, date, from_data, Lines};

pub(crate) const INV_COL: &str = "state_invocations";
const CALL_COL: &str = "state_calls";
pub(crate) const RESULT_COL: &str = "state_results";
const ERROR_COL: &str = "state_errors";
const RETRY_CARRY_COL: &str = "state_retry_carries";
pub(crate) const HISTORY_COL: &str = "state_history";
pub(crate) const WF_RUNS_COL: &str = "state_workflow_runs";
pub(crate) const WF_DATA_COL: &str = "state_workflow_data";
const APP_INFOS_COL: &str = "state_app_infos";
pub(crate) const RUNNER_CTX_COL: &str = "state_runner_contexts";

/// PURGE RECORDS (state, MongoDB 3.6): `(collection, field holding the invocation
/// id)`, deleted in order; the invocation document is last. The call is handled
/// apart: it is removed only when no other invocation uses it.
const STATE_RECORDS: &[(&str, &str)] = &[
    (RESULT_COL, "_id"),
    (ERROR_COL, "_id"),
    (RETRY_CARRY_COL, "_id"),
    (HISTORY_COL, "invocation_id"),
    (WF_RUNS_COL, "_id"),
    (WF_DATA_COL, "workflow_id"),
    (INV_COL, "_id"),
];

fn serialization(e: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Serialization {
        message: e.to_string(),
    }
}

/// A payload as BSON: a string when inline, a reference document when stored.
fn payload_bson(payload: &Payload) -> RustvelloResult<Bson> {
    mongodb::bson::to_bson(payload).map_err(serialization)
}

/// The payload in `field` of `document`, if any.
fn payload_field(document: &Document, field: &str) -> RustvelloResult<Option<Payload>> {
    document
        .get(field)
        .map(|value| mongodb::bson::from_bson(value.clone()).map_err(serialization))
        .transpose()
}

/// A call as a native document: `{_id, task_id, arguments: [{n, v}, ..]}`.
///
/// Arguments are a list in name order, not a sub-document keyed by name, so
/// any name works (MongoDB 3.6 refuses field names with `.` or a leading `$`).
fn call_document(call: &CallDTO) -> RustvelloResult<Document> {
    let mut arguments = Vec::with_capacity(call.serialized_arguments.0.len());
    for (name, value) in &call.serialized_arguments.0 {
        let value = payload_bson(value)?;
        arguments.push(Bson::Document(doc! { "n": name, "v": value }));
    }
    Ok(doc! {
        "_id": call.call_id.to_string(),
        "task_id": call.task_id.to_string(),
        "arguments": arguments,
    })
}

// What is stored of each record beside its `_id`.

fn invocation_fields(invocation: &InvocationDTO, call_id: &CallId) -> RustvelloResult<Document> {
    Ok(doc! {
        "data": serde_json::to_string(invocation).map_err(serialization)?,
        "call_id": call_id.to_string(),
        "workflow_id": invocation.workflow.as_ref().map(|w| w.workflow_id.to_string()),
        "parent_invocation_id": invocation.parent_invocation_id.as_ref().map(ToString::to_string),
        "created_at": date(invocation.created_at),
    })
}

pub(crate) fn result_fields(result: &Payload) -> RustvelloResult<Document> {
    Ok(doc! { "result": payload_bson(result)? })
}

fn error_fields(error: &TaskError) -> RustvelloResult<Document> {
    Ok(doc! { "error": serde_json::to_string(error).map_err(serialization)? })
}

/// A history document but its `_id` and `written`: that is the server's time and puts the
/// history of a run in order.
fn history_document(history: &InvocationHistory) -> RustvelloResult<Document> {
    let runner_id = history
        .runner_id
        .as_ref()
        .or(history.status_record.runner_id.as_ref())
        .map(|r| r.as_str().to_string());
    let ts = history
        .history_timestamp
        .unwrap_or(history.status_record.timestamp);
    Ok(doc! {
        "invocation_id": history.invocation_id.to_string(),
        "runner_id": runner_id,
        "status": history.status_record.status.to_string(),
        "timestamp": date(ts),
        "data": serde_json::to_string(history).map_err(serialization)?,
    })
}

fn workflow_run_fields(workflow: &WorkflowIdentity) -> Document {
    doc! {
        "workflow_type": workflow.workflow_type.to_string(),
        "parent_workflow_id": workflow.parent_id.as_ref().map(|id| id.as_str().to_string()),
        "depth": workflow.depth as i32,
    }
}

fn runner_context_fields(context: &StoredRunnerContext) -> RustvelloResult<Document> {
    Ok(doc! {
        "data": serde_json::to_string(context).map_err(serialization)?,
        "parent_runner_id": &context.parent_runner_id,
        "started_at": date(context.started_at),
    })
}

pub(crate) fn workflow_data_id(workflow_id: &InvocationId, key: &str) -> String {
    format!("{}:{}", workflow_id.as_str(), key)
}

fn workflow_data_fields(
    workflow_id: &InvocationId,
    key: &str,
    value: &Payload,
) -> RustvelloResult<Document> {
    Ok(doc! {
        "workflow_id": workflow_id.as_str(),
        "key": key,
        "value": payload_bson(value)?,
    })
}

/// The call stored by [`call_document`].
fn call_from_document(document: &Document) -> RustvelloResult<CallDTO> {
    let call_id: CallId = document
        .get_str("_id")
        .map_err(serialization)?
        .parse()
        .map_err(serialization)?;
    let mut serialized_arguments = SerializedArguments::default();
    if let Ok(arguments) = document.get_array("arguments") {
        for argument in arguments {
            let argument = argument
                .as_document()
                .ok_or_else(|| serialization("call argument is not a document"))?;
            let name = argument.get_str("n").map_err(serialization)?;
            let value = payload_field(argument, "v")?
                .ok_or_else(|| serialization(format!("call argument {name:?} has no value")))?;
            serialized_arguments.0.insert(name.to_owned(), value);
        }
    }
    Ok(CallDTO {
        task_id: call_id.task_id.clone(),
        call_id,
        serialized_arguments,
    })
}

fn upsert() -> UpdateOptions {
    UpdateOptions::builder().upsert(true).build()
}

fn id_of(document: &Document) -> &str {
    document.get_str("_id").unwrap_or_default()
}

fn run_id(document: &Document) -> InvocationId {
    InvocationId::from_string(id_of(document))
}

fn task_id(text: &str) -> RustvelloResult<TaskId> {
    text.parse::<TaskId>()
        .map_err(|e| RustvelloError::state_backend(format!("invalid task_id in database: {e}")))
}

/// The run stored by [`workflow_run_fields`].
fn workflow_run(document: &Document) -> RustvelloResult<WorkflowIdentity> {
    let parent = document.get_str("parent_workflow_id").ok();
    Ok(WorkflowIdentity {
        workflow_id: run_id(document),
        workflow_type: task_id(document.get_str("workflow_type").map_err(serialization)?)?,
        parent_id: parent
            .filter(|parent| !parent.is_empty())
            .map(|parent| InvocationId::from_string(parent.to_owned())),
        depth: u32::try_from(document.get_i32("depth").unwrap_or(0)).unwrap_or(0),
    })
}

/// The runs of a type, the last started first; the caller says how many.
fn workflow_runs(workflow_type: &TaskId) -> Lines {
    Lines {
        collection: WF_RUNS_COL,
        filter: doc! { "workflow_type": workflow_type.to_string() },
        index: indexes::workflow_runs(),
        sort: page::sorted_by("started_at", Order::NewestFirst),
        ..Lines::default()
    }
}

/// The ids of the runs that belong to another one, the oldest first; the caller says
/// how many.
fn related_runs(of: &RunsOf) -> Lines {
    let (field, id) = match of {
        RunsOf::Parent(id) => ("parent_invocation_id", id),
        RunsOf::Workflow(id) => ("workflow_id", id),
    };
    Lines {
        collection: INV_COL,
        filter: doc! { field: id.as_str() },
        index: indexes::related_runs(field),
        sort: page::sorted_by("created_at", Order::OldestFirst),
        fields: doc! { "_id": 1 },
        ..Lines::default()
    }
}

/// What the JSON in `data` has when an attempt began. In an entry of an older version
/// nothing else says so.
const BEGAN: &str = r#""status_record":\{"status":"Running""#;

/// What this runner started.
fn attempts(runner_id: &str) -> Document {
    let running = InvocationStatus::Running.to_string();
    doc! {
        "runner_id": runner_id,
        "status": { "$in": [running, Bson::Null] },
        "data": { "$regex": BEGAN },
    }
}

/// MongoDB-backed state backend.
///
/// Uses separate collections for invocations, calls, results, errors,
/// and history entries. Calls, results, carries and workflow data are
/// native BSON; the other records are JSON strings keyed by their IDs.
#[non_exhaustive]
pub struct Mongo3StateBackend {
    pub(crate) pool: Arc<MongoPool>,
}

impl Mongo3StateBackend {
    pub fn new(pool: Arc<MongoPool>) -> Self {
        Self { pool }
    }

    /// Set fields of the document `id`, or create it, whoever wrote it before.
    async fn store(&self, collection: &str, id: &str, fields: Document) -> RustvelloResult<()> {
        self.pool
            .db()
            .await?
            .collection::<Document>(collection)
            .update_one(
                doc! { "_id": id },
                doc! { "$set": fence::marked(fields) },
                upsert(),
            )
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    /// Those of `ids` that exist.
    async fn by_ids(
        &self,
        collection: &'static str,
        ids: Vec<String>,
    ) -> RustvelloResult<Vec<Document>> {
        let mut found = Vec::with_capacity(ids.len());
        for block in ids.chunks(MAX_BATCH_IDS) {
            let block = Lines {
                collection,
                filter: doc! { "_id": { "$in": block } },
                index: indexes::by_id(),
                most: block.len(),
                ..Lines::default()
            };
            found.extend(block.read(&self.pool).await?);
        }
        Ok(found)
    }

    /// The tasks that have started workflows, by their id as text. The server reads one
    /// index line per task.
    async fn types_after(&self, after: Option<&TaskId>) -> RustvelloResult<Vec<TaskId>> {
        let filter = after.map_or_else(Document::new, |after| {
            doc! { "workflow_type": { "$gt": after.to_string() } }
        });
        let db = self.pool.db().await?;
        let types = db
            .collection::<Document>(WF_RUNS_COL)
            .distinct("workflow_type", filter, None)
            .await
            .map_err(mongo_err)?;
        let mut types: Vec<&str> = types.iter().filter_map(Bson::as_str).collect();
        types.sort_unstable();
        types.into_iter().map(task_id).collect()
    }

    /// One page of the history entries that fit `filter`, by their time in `field`. The
    /// entry in the cursor is the `_id`.
    async fn history_lines(
        &self,
        (mut filter, index): (Document, Document),
        field: &str,
        range: (Option<DateTime<Utc>>, Option<DateTime<Utc>>),
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let after = match after {
            Some(after) => {
                let id = ObjectId::parse_str(&after.entry).map_err(|_| {
                    RustvelloError::Configuration {
                        message: format!(
                            "{:?} names no entry of this history; start again at its first page",
                            after.entry
                        ),
                    }
                })?;
                Some((after.at, Bson::from(id)))
            }
            None => None,
        };
        filter.extend(page::part(field, range, after, order));
        let entries = Lines {
            collection: HISTORY_COL,
            filter,
            index,
            sort: page::sorted_by(field, order),
            most: size.and_one(),
            ..Lines::default()
        }
        .read(&self.pool)
        .await?;
        let page = Page::of(entries, size, |entry| {
            let id = entry.get_object_id("_id").map(ObjectId::to_hex);
            HistoryCursor::new(page::time(entry, field), id.unwrap_or_default())
        });
        let items = page.items.iter().map(from_data);
        Ok(Page {
            items: items.collect::<RustvelloResult<_>>()?,
            next: page.next,
        })
    }

    /// Store the end of an attempt only while `runner_id` runs it.
    async fn store_for_runner(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        end: InvocationStatus,
        fields: Document,
    ) -> RustvelloResult<()> {
        match self
            .store_fenced(invocation_id, runner_id, end, &fields)
            .await
        {
            // The statuses are in another database: nothing here tells who runs it.
            Err(RustvelloError::InvocationNotFound { .. }) => {
                self.store(end_collection(end), invocation_id.as_str(), fields)
                    .await
            }
            stored => stored,
        }
    }

    /// Two documents without a transaction; see [`fence`].
    async fn store_fenced(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        end: InvocationStatus,
        fields: &Document,
    ) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let statuses = db.collection::<Document>(STATUS_COL);
        let payloads = db.collection::<Document>(end_collection(end));
        let id = invocation_id.as_str();
        let mut seen = None;
        for _ in 0..fence::MAX_TRIES {
            let status = statuses
                .find_one(doc! { "_id": id }, None)
                .await
                .map_err(mongo_err)?
                .ok_or_else(|| RustvelloError::InvocationNotFound {
                    invocation_id: invocation_id.clone(),
                })?;
            let record = status
                .get_str("record")
                .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
            require_runner(invocation_id, &deserialize_record(record)?, runner_id, end)?;
            if fence::write(&payloads, id, seen, fields.clone()).await? {
                return Ok(());
            }
            seen = fence::mark_of(&payloads, id).await?;
        }
        Err(fence::too_many_writers())
    }
}

/// Where the payload of an attempt that ends with this status is stored.
fn end_collection(end: InvocationStatus) -> &'static str {
    if end == InvocationStatus::Success {
        RESULT_COL
    } else {
        ERROR_COL
    }
}

/// Fail unless `runner` runs the invocation.
fn require_runner(
    id: &InvocationId,
    record: &InvocationStatusRecord,
    runner: &RunnerId,
    end: InvocationStatus,
) -> RustvelloResult<()> {
    if record.status == InvocationStatus::Running && record.runner_id.as_ref() == Some(runner) {
        return Ok(());
    }
    Err(RustvelloError::OwnershipViolation {
        invocation_id: id.clone(),
        from_status: record.status,
        to_status: end,
        current_owner: record
            .runner_id
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default(),
        attempted_owner: runner.to_string(),
        reason: "completion payload requires current Running ownership".into(),
    })
}

#[async_trait]
impl StateBackendCore for Mongo3StateBackend {
    fn backend_name(&self) -> &'static str {
        "MongoDB 3.6"
    }

    async fn upsert_invocation(
        &self,
        invocation: &InvocationDTO,
        call: &CallDTO,
    ) -> RustvelloResult<()> {
        let db = self.pool.db().await?;

        // Upsert invocation
        let inv_col = db.collection::<mongodb::bson::Document>(INV_COL);
        let filter = doc! { "_id": invocation.invocation_id.to_string() };
        let update = doc! { "$set": invocation_fields(invocation, &call.call_id)? };
        inv_col
            .update_one(filter, update, upsert())
            .await
            .map_err(mongo_err)?;

        // Upsert call (same id, same arguments)
        let call_col = db.collection::<mongodb::bson::Document>(CALL_COL);
        let filter = doc! { "_id": call.call_id.to_string() };
        call_col
            .replace_one(
                filter,
                call_document(call)?,
                ReplaceOptions::builder().upsert(true).build(),
            )
            .await
            .map_err(mongo_err)?;

        Ok(())
    }

    async fn get_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<InvocationDTO> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(INV_COL);
        let filter = doc! { "_id": invocation_id.to_string() };
        let result = col.find_one(filter, None).await.map_err(mongo_err)?;
        match result {
            Some(d) => {
                let s = d
                    .get_str("data")
                    .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
                serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })
            }
            None => Err(RustvelloError::InvocationNotFound {
                invocation_id: invocation_id.clone(),
            }),
        }
    }

    async fn get_call(&self, call_id: &CallId) -> RustvelloResult<CallDTO> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(CALL_COL);
        let filter = doc! { "_id": call_id.to_string() };
        let result = col.find_one(filter, None).await.map_err(mongo_err)?;
        match result {
            Some(d) => call_from_document(&d),
            None => Err(RustvelloError::state_backend(format!(
                "call not found: {}",
                call_id
            ))),
        }
    }

    async fn store_result(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
    ) -> RustvelloResult<()> {
        self.store(RESULT_COL, invocation_id.as_str(), result_fields(result)?)
            .await
    }

    async fn store_result_for_runner(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        let (end, fields) = (InvocationStatus::Success, result_fields(result)?);
        self.store_for_runner(invocation_id, runner_id, end, fields)
            .await
    }

    async fn store_error_for_runner(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        let (end, fields) = (InvocationStatus::Failed, error_fields(error)?);
        self.store_for_runner(invocation_id, runner_id, end, fields)
            .await
    }

    async fn get_result(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<Payload>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(RESULT_COL);
        let filter = doc! { "_id": invocation_id.to_string() };
        let result = col.find_one(filter, None).await.map_err(mongo_err)?;
        match result {
            Some(d) => payload_field(&d, "result"),
            None => Ok(None),
        }
    }

    async fn store_error(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
    ) -> RustvelloResult<()> {
        self.store(ERROR_COL, invocation_id.as_str(), error_fields(error)?)
            .await
    }

    async fn get_error(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<TaskError>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(ERROR_COL);
        let filter = doc! { "_id": invocation_id.to_string() };
        let result = col.find_one(filter, None).await.map_err(mongo_err)?;
        match result {
            Some(d) => match d.get_str("error") {
                Ok(s) => {
                    let err: TaskError =
                        serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
                            message: e.to_string(),
                        })?;
                    Ok(Some(err))
                }
                Err(_) => Ok(None),
            },
            None => Ok(None),
        }
    }

    async fn add_history(&self, history: &InvocationHistory) -> RustvelloResult<()> {
        let entry = history_document(history)?;
        let now = doc! { "written": true };
        // Only an update can ask for the server's time.
        self.pool
            .db()
            .await?
            .collection::<Document>(HISTORY_COL)
            .update_one(
                doc! { "_id": ObjectId::new() },
                doc! { "$set": entry, "$currentDate": now },
                upsert(),
            )
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn list_history(
        &self,
        invocation_id: &InvocationId,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let of_run = doc! { "invocation_id": invocation_id.as_str() };
        let which = (of_run, indexes::history_of_run());
        self.history_lines(which, "written", (None, None), after, size, order)
            .await
    }

    /// One read from the end of the index per run, some at once: a single statement
    /// would load the whole history of each run.
    async fn get_histories(
        &self,
        ids: &[InvocationId],
        most: PageSize,
    ) -> RustvelloResult<Vec<(InvocationId, Vec<InvocationHistory>)>> {
        const AT_ONCE: usize = 16;
        let mut found = Vec::with_capacity(ids.len());
        for block in ids.chunks(AT_ONCE) {
            let pages = block
                .iter()
                .map(|id| self.list_history(id, None, most, Order::NewestFirst));
            let pages = try_join_all(pages).await?;
            for (id, page) in block.iter().zip(pages) {
                if !page.items.is_empty() {
                    found.push((id.clone(), page.items.into_iter().rev().collect()));
                }
            }
        }
        Ok(found)
    }

    async fn get_invocations(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<InvocationDTO>> {
        let ids = ids.iter().map(ToString::to_string).collect();
        let found = self.by_ids(INV_COL, ids).await?;
        found.iter().map(from_data).collect()
    }

    async fn get_calls(&self, ids: &[CallId]) -> RustvelloResult<Vec<CallDTO>> {
        let ids = ids.iter().map(ToString::to_string).collect();
        let found = self.by_ids(CALL_COL, ids).await?;
        found.iter().map(call_from_document).collect()
    }

    async fn get_errors(
        &self,
        ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, TaskError)>> {
        let ids = ids.iter().map(ToString::to_string).collect();
        let found = self.by_ids(ERROR_COL, ids).await?;
        found
            .iter()
            .filter_map(|document| Some((run_id(document), document.get_str("error").ok()?)))
            .map(|(id, error)| Ok((id, serde_json::from_str(error).map_err(serialization)?)))
            .collect()
    }

    async fn set_retry_carry(
        &self,
        invocation_id: &InvocationId,
        carry: Option<&Payload>,
    ) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(RETRY_CARRY_COL);
        let filter = doc! { "_id": invocation_id.to_string() };
        match carry {
            Some(carry) => {
                let update = doc! { "$set": { "carry": payload_bson(carry)? } };
                col.update_one(filter, update, upsert())
                    .await
                    .map_err(mongo_err)?;
            }
            None => {
                col.delete_one(filter, None).await.map_err(mongo_err)?;
            }
        }
        Ok(())
    }

    async fn get_retry_carry(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<Payload>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(RETRY_CARRY_COL);
        let filter = doc! { "_id": invocation_id.to_string() };
        let result = col.find_one(filter, None).await.map_err(mongo_err)?;
        match result {
            Some(d) => payload_field(&d, "carry"),
            None => Ok(None),
        }
    }

    async fn purge_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<rustvello_core::purge::PurgedState> {
        let db = self.pool.db().await?;
        let id = invocation_id.to_string();
        let inv_col = db.collection::<mongodb::bson::Document>(INV_COL);
        let call_id = inv_col
            .find_one(doc! { "_id": &id }, None)
            .await
            .map_err(mongo_err)?
            .and_then(|d| d.get_str("call_id").ok().map(ToString::to_string));
        if let Some(call_id) = &call_id {
            let shared = inv_col
                .find_one(doc! { "call_id": call_id, "_id": { "$ne": &id } }, None)
                .await
                .map_err(mongo_err)?
                .is_some();
            if !shared {
                db.collection::<mongodb::bson::Document>(CALL_COL)
                    .delete_one(doc! { "_id": call_id }, None)
                    .await
                    .map_err(mongo_err)?;
            }
        }
        for &(col_name, field) in STATE_RECORDS {
            db.collection::<mongodb::bson::Document>(col_name)
                .delete_many(doc! { field: &id }, None)
                .await
                .map_err(mongo_err)?;
        }
        // Another run with this call can have gone at the same moment: each saw the other.
        if let Some(call_id) = &call_id {
            let used = inv_col
                .find_one(doc! { "call_id": call_id }, None)
                .await
                .map_err(mongo_err)?;
            if used.is_none() {
                db.collection::<mongodb::bson::Document>(CALL_COL)
                    .delete_one(doc! { "_id": call_id }, None)
                    .await
                    .map_err(mongo_err)?;
            }
        }
        Ok(rustvello_core::purge::PurgedState::default())
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        for col_name in [
            INV_COL,
            CALL_COL,
            RESULT_COL,
            ERROR_COL,
            RETRY_CARRY_COL,
            HISTORY_COL,
            WF_RUNS_COL,
            WF_DATA_COL,
            APP_INFOS_COL,
            RUNNER_CTX_COL,
        ] {
            let col = db.collection::<mongodb::bson::Document>(col_name);
            col.delete_many(doc! {}, None).await.map_err(mongo_err)?;
        }
        self.purge_joins().await?;
        Ok(())
    }
}

#[async_trait]
impl StateBackendQuery for Mongo3StateBackend {
    async fn list_related(
        &self,
        of: &RunsOf,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationDTO, RunCursor>> {
        let order = Order::NewestFirst;
        let after = after.map(|after| (after.submitted, after.id.as_str().into()));
        let mut lines = related_runs(of);
        let part = page::part("created_at", (None, None), after, order);
        lines.filter.extend(part);
        lines.sort = page::sorted_by("created_at", order);
        lines.fields = Document::new();
        lines.most = size.and_one();
        let runs = lines.read(&self.pool).await?;
        let page = Page::of(runs, size, |run| {
            RunCursor::new(page::time(run, "created_at"), run_id(run))
        });
        let items = page.items.iter().map(from_data);
        Ok(Page {
            items: items.collect::<RustvelloResult<_>>()?,
            next: page.next,
        })
    }

    async fn count_related(&self, of: &RunsOf, most: u64) -> RustvelloResult<Count> {
        let Lines { filter, index, .. } = related_runs(of);
        page::count(&self.pool, INV_COL, filter, index, most).await
    }

    async fn store_workflow_run(&self, workflow: &WorkflowIdentity) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(WF_RUNS_COL);
        let filter = doc! { "_id": workflow.workflow_id.as_str() };
        let update = doc! {
            "$set": workflow_run_fields(workflow),
            "$setOnInsert": { "started_at": date(Utc::now()) },
        };
        col.update_one(filter, update, upsert())
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn workflow_types(
        &self,
        after: Option<&TaskId>,
        size: PageSize,
    ) -> RustvelloResult<Page<TaskId, TaskId>> {
        let types = self.types_after(after).await?;
        Ok(Page::of(types, size, TaskId::clone))
    }

    async fn list_workflow_runs(
        &self,
        workflow_type: &TaskId,
        after: Option<&WorkflowRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<WorkflowRun, WorkflowRunCursor>> {
        let order = Order::NewestFirst;
        let after = after.map(|after| (after.started, after.id.as_str().into()));
        let mut lines = workflow_runs(workflow_type);
        let part = page::part("started_at", (None, None), after, order);
        lines.filter.extend(part);
        lines.most = size.and_one();
        let runs = lines.read(&self.pool).await?;
        let runs = runs.iter().map(|run| {
            Ok(WorkflowRun {
                workflow: workflow_run(run)?,
                started: page::time(run, "started_at"),
            })
        });
        let runs = runs.collect::<RustvelloResult<Vec<_>>>()?;
        Ok(Page::of(runs, size, WorkflowRun::cursor))
    }

    async fn count_runs_of_type(
        &self,
        workflow_type: &TaskId,
        most: u64,
    ) -> RustvelloResult<Count> {
        let Lines { filter, index, .. } = workflow_runs(workflow_type);
        page::count(&self.pool, WF_RUNS_COL, filter, index, most).await
    }

    async fn set_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<()> {
        let id = workflow_data_id(workflow_id, key);
        let fields = workflow_data_fields(workflow_id, key, value)?;
        self.store(WF_DATA_COL, &id, fields).await
    }

    /// The guard and the value are two documents; see [`fence`].
    async fn set_workflow_data_if(
        &self,
        workflow_id: &InvocationId,
        guard: (&str, &Payload),
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<bool> {
        let db = self.pool.db().await?;
        let id = workflow_data_id(workflow_id, key);
        let fields = workflow_data_fields(workflow_id, key, value)?;
        let data = db.collection::<Document>(WF_DATA_COL);
        let mut seen = None;
        for _ in 0..fence::MAX_TRIES {
            let held = self.get_workflow_data(workflow_id, guard.0).await?;
            if held.as_ref() != Some(guard.1) {
                return Ok(false);
            }
            if fence::write(&data, &id, seen, fields.clone()).await? {
                return Ok(true);
            }
            seen = fence::mark_of(&data, &id).await?;
        }
        Err(fence::too_many_writers())
    }

    async fn get_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
    ) -> RustvelloResult<Option<Payload>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(WF_DATA_COL);
        let filter = doc! { "_id": workflow_data_id(workflow_id, key) };
        let result = col.find_one(filter, None).await.map_err(mongo_err)?;
        match result {
            Some(d) => payload_field(&d, "value"),
            None => Ok(None),
        }
    }

    async fn list_workflow_data(
        &self,
        workflow_id: &InvocationId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<String, String>> {
        // The `_id` begins with the workflow, and `;` is the character behind `:`. So does
        // the one of a workflow whose id goes on with a `:`.
        let whole = |key: &str| workflow_data_id(workflow_id, key);
        let end = format!("{};", workflow_id.as_str());
        let keys = Lines {
            collection: WF_DATA_COL,
            filter: doc! {
                "_id": { "$gt": whole(after.unwrap_or_default()), "$lt": end },
                "workflow_id": workflow_id.as_str(),
            },
            index: indexes::by_id(),
            sort: indexes::by_id(),
            fields: indexes::by_id(),
            most: size.and_one(),
            ..Lines::default()
        };
        let keys = keys.read(&self.pool).await?;
        let prefix = whole("").len();
        let keys = keys
            .iter()
            .filter_map(|data| Some(data.get_str("_id").ok()?.get(prefix..)?.to_owned()))
            .collect();
        Ok(Page::of(keys, size, String::clone))
    }

    async fn store_app_info(&self, app_id: &str, info_json: &str) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(APP_INFOS_COL);
        let filter = doc! { "_id": app_id };
        let update = doc! { "$set": { "info_json": info_json } };
        col.update_one(filter, update, upsert())
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn get_app_info(&self, app_id: &str) -> RustvelloResult<Option<String>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(APP_INFOS_COL);
        let filter = doc! { "_id": app_id };
        let result = col.find_one(filter, None).await.map_err(mongo_err)?;
        Ok(result.and_then(|d| d.get_str("info_json").ok().map(ToString::to_string)))
    }

    async fn get_all_app_infos(&self) -> RustvelloResult<Vec<(String, String)>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(APP_INFOS_COL);
        let mut cursor = col.find(doc! {}, None).await.map_err(mongo_err)?;
        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let (Ok(app_id), Ok(info)) = (d.get_str("_id"), d.get_str("info_json")) {
                result.push((app_id.to_string(), info.to_string()));
            }
        }
        Ok(result)
    }
}

#[async_trait]
impl StateBackendRunner for Mongo3StateBackend {
    async fn store_runner_context(&self, context: &StoredRunnerContext) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(RUNNER_CTX_COL);
        let filter = doc! { "_id": &context.runner_id };
        let update = doc! { "$set": runner_context_fields(context)? };
        col.update_one(filter, update, upsert())
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn get_runner_context(
        &self,
        runner_id: &str,
    ) -> RustvelloResult<Option<StoredRunnerContext>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(RUNNER_CTX_COL);
        let filter = doc! { "_id": runner_id };
        let context = col.find_one(filter, None).await.map_err(mongo_err)?;
        context.as_ref().map(from_data).transpose()
    }

    async fn get_runner_contexts(
        &self,
        runner_ids: &[String],
    ) -> RustvelloResult<Vec<StoredRunnerContext>> {
        let found = self.by_ids(RUNNER_CTX_COL, runner_ids.to_vec()).await?;
        found.iter().map(from_data).collect()
    }

    async fn list_runner_contexts(
        &self,
        filter: &RunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<StoredRunnerContext, RunnerId>> {
        let mut ids = Document::new();
        if let Some(prefix) = &filter.id_prefix {
            // The last letter there is, and no id has it.
            let end = format!("{prefix}\u{10FFFF}");
            ids.insert("$gte", prefix.as_str());
            ids.insert("$lt", end);
        }
        if let Some(after) = after {
            ids.insert("$gt", after.as_str());
        }
        let mut wanted = Document::new();
        if !ids.is_empty() {
            wanted.insert("_id", ids);
        }
        let mut index = indexes::by_id();
        if let Some(parent) = &filter.parent {
            wanted.insert("parent_runner_id", parent.as_str());
            index = indexes::contexts_of_parent();
        }
        let contexts = Lines {
            collection: RUNNER_CTX_COL,
            filter: wanted,
            index,
            sort: indexes::by_id(),
            most: size.and_one(),
            ..Lines::default()
        }
        .read(&self.pool)
        .await?;
        let page = Page::of(contexts, size, |last| RunnerId::from_string(id_of(last)));
        let items = page.items.iter().map(from_data);
        Ok(Page {
            items: items.collect::<RustvelloResult<_>>()?,
            next: page.next,
        })
    }

    async fn list_attempts(
        &self,
        runner_id: &str,
        after: Option<&HistoryCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let which = (attempts(runner_id), indexes::history_of_runner());
        let order = Order::NewestFirst;
        self.history_lines(which, "timestamp", (None, None), after, size, order)
            .await
    }

    /// The index alone answers for the entries that have their status.
    async fn count_attempts(&self, runner_id: &str, most: u64) -> RustvelloResult<Count> {
        let mut began = attempts(runner_id);
        began.remove("data");
        began.insert("status", InvocationStatus::Running.to_string());
        let mut older = attempts(runner_id);
        older.insert("status", Bson::Null);
        let mut found = 0;
        for filter in [began, older] {
            let index = indexes::history_of_runner();
            let more = page::count(&self.pool, HISTORY_COL, filter, index, most - found).await?;
            found += more.number();
            if let Count::AtLeast(_) = more {
                return Ok(Count::AtLeast(most));
            }
        }
        Ok(Count::Exact(found))
    }

    async fn history_page(
        &self,
        range: TimeRange,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let which = (Document::new(), indexes::history_by_time());
        let range = (Some(range.start), Some(range.end));
        self.history_lines(which, "timestamp", range, after, size, order)
            .await
    }

    async fn remove_runner_context(&self, runner_id: &str) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        db.collection::<mongodb::bson::Document>(RUNNER_CTX_COL)
            .delete_one(doc! { "_id": runner_id }, None)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn runner_is_referenced(&self, runner_id: &str) -> RustvelloResult<bool> {
        let db = self.pool.db().await?;
        Ok(db
            .collection::<mongodb::bson::Document>(HISTORY_COL)
            .find_one(doc! { "runner_id": runner_id }, None)
            .await
            .map_err(mongo_err)?
            .is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_proto::payload::{Codec, PayloadRef};

    #[test]
    fn call_document_round_trips_any_argument_name() {
        let mut args = SerializedArguments::default();
        args.insert("a.b", "1");
        args.insert("$c", "\"text\"");
        args.insert(
            "rows",
            PayloadRef {
                digest: "ab".repeat(32),
                size: 14_000_000,
                stored_size: 2_000_000,
                codec: Codec::Zstd,
            },
        );
        let call = CallDTO::new(TaskId::new("module", "task"), args);
        let document = call_document(&call).unwrap();
        assert!(document.get_array("arguments").is_ok());
        let back = call_from_document(&document).unwrap();
        assert_eq!(back.call_id, call.call_id);
        assert_eq!(back.task_id, call.task_id);
        assert_eq!(back.serialized_arguments, call.serialized_arguments);
    }

    /// The only sign of an attempt in the history of an older version.
    #[test]
    fn the_beginning_of_an_attempt_shows_in_the_stored_text() {
        let entry = |status| {
            let runner = Some(RunnerId::from_string("runner"));
            let record = InvocationStatusRecord::new(status, runner);
            let entry = InvocationHistory::new(InvocationId::new(), record, None);
            history_document(&entry).unwrap()
        };
        let began = BEGAN.replace('\\', "");
        let running = entry(InvocationStatus::Running);
        assert!(running.get_str("data").unwrap().contains(&began));
        assert_eq!(running.get_str("status").unwrap(), "RUNNING");
        let success = entry(InvocationStatus::Success);
        assert!(!success.get_str("data").unwrap().contains(&began));
    }

    #[test]
    fn payload_field_reads_inline_and_stored() {
        let stored = Payload::Stored(PayloadRef {
            digest: "cd".repeat(32),
            size: 10,
            stored_size: 5,
            codec: Codec::None,
        });
        let document = doc! {
            "inline": payload_bson(&Payload::inline("42")).unwrap(),
            "stored": payload_bson(&stored).unwrap(),
        };
        assert_eq!(
            payload_field(&document, "inline").unwrap(),
            Some(Payload::inline("42"))
        );
        assert_eq!(payload_field(&document, "stored").unwrap(), Some(stored));
        assert_eq!(payload_field(&document, "missing").unwrap(), None);
    }
}
