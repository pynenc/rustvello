use std::sync::Arc;

use async_trait::async_trait;
use mongodb::bson::{doc, Bson, Document};
use mongodb::{ClientSession, Database};

use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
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
use crate::orchestrator::{deserialize_record, STATUS_COL};
use crate::publication::{lock, upsert};
use crate::submission::{forget_submissions, SUBMISSIONS_COL};
use crate::transaction::{self, TxError};

pub(crate) const INV_COL: &str = "state_invocations";
pub(crate) const CALL_COL: &str = "state_calls";
pub(crate) const RESULT_COL: &str = "state_results";
pub(crate) const ERROR_COL: &str = "state_errors";
const RETRY_CARRY_COL: &str = "state_retry_carries";
pub(crate) const HISTORY_COL: &str = "state_history";
pub(crate) const WF_RUNS_COL: &str = "state_workflow_runs";
pub(crate) const WF_DATA_COL: &str = "state_workflow_data";
const APP_INFOS_COL: &str = "state_app_infos";
const WF_SUB_COL: &str = "state_workflow_sub_invocations";
pub(crate) const RUNNER_CTX_COL: &str = "state_runner_contexts";

/// PURGE RECORDS (state, MongoDB): `(collection, field holding the invocation
/// id)`, deleted in order; the invocation document is last. The call is handled
/// apart: it is removed only when no other invocation uses it.
const STATE_RECORDS: &[(&str, &str)] = &[
    (RESULT_COL, "_id"),
    (ERROR_COL, "_id"),
    (RETRY_CARRY_COL, "_id"),
    (HISTORY_COL, "invocation_id"),
    (WF_RUNS_COL, "_id"),
    (WF_DATA_COL, "workflow_id"),
    (WF_SUB_COL, "workflow_id"),
    (WF_SUB_COL, "sub_invocation_id"),
    (INV_COL, "_id"),
];

fn serialization(e: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Serialization {
        message: e.to_string(),
    }
}

/// A payload as BSON: a string when inline, a reference document when stored.
pub(crate) fn payload_bson(payload: &Payload) -> RustvelloResult<Bson> {
    mongodb::bson::to_bson(payload).map_err(serialization)
}

/// The payload in `field` of `document`, if any.
pub(crate) fn payload_field(document: &Document, field: &str) -> RustvelloResult<Option<Payload>> {
    document
        .get(field)
        .map(|value| mongodb::bson::from_bson(value.clone()).map_err(serialization))
        .transpose()
}

/// A call as a native document: `{_id, task_id, arguments: [{n, v}, ..]}`.
///
/// Arguments are a list in name order, not a sub-document keyed by name, so
/// any name works (MongoDB 3.6 refuses field names with `.` or a leading `$`).
pub(crate) fn call_document(call: &CallDTO) -> RustvelloResult<Document> {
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

// What is stored of each record beside its `_id`. Shared by the plain writes here
// and the transactions, so both write the same documents.

pub(crate) fn invocation_fields(
    invocation: &InvocationDTO,
    call_id: &CallId,
) -> RustvelloResult<Document> {
    Ok(doc! {
        "data": serde_json::to_string(invocation).map_err(serialization)?,
        "call_id": call_id.to_string(),
        "workflow_id": invocation.workflow.as_ref().map(|w| w.workflow_id.to_string()),
        "parent_invocation_id": invocation.parent_invocation_id.as_ref().map(ToString::to_string),
    })
}

pub(crate) fn result_fields(result: &Payload) -> RustvelloResult<Document> {
    Ok(doc! { "result": payload_bson(result)? })
}

pub(crate) fn error_fields(error: &TaskError) -> RustvelloResult<Document> {
    Ok(doc! { "error": serde_json::to_string(error).map_err(serialization)? })
}

/// A whole history document; the server or the caller adds the `_id`.
pub(crate) fn history_document(history: &InvocationHistory) -> RustvelloResult<Document> {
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
        "timestamp": mongodb::bson::DateTime::from_millis(ts.timestamp_millis()),
        "data": serde_json::to_string(history).map_err(serialization)?,
    })
}

pub(crate) fn workflow_run_fields(workflow: &WorkflowIdentity) -> Document {
    doc! {
        "workflow_type": workflow.workflow_type.to_string(),
        "parent_workflow_id": workflow.parent_id.as_ref().map(|id| id.as_str().to_string()),
        "depth": workflow.depth as i32,
    }
}

pub(crate) fn runner_context_fields(context: &StoredRunnerContext) -> RustvelloResult<Document> {
    Ok(doc! {
        "data": serde_json::to_string(context).map_err(serialization)?,
        "parent_runner_id": &context.parent_runner_id,
    })
}

pub(crate) fn workflow_data_id(workflow_id: &InvocationId, key: &str) -> String {
    format!("{}:{}", workflow_id.as_str(), key)
}

pub(crate) fn workflow_data_fields(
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
pub(crate) fn call_from_document(document: &Document) -> RustvelloResult<CallDTO> {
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

/// MongoDB-backed state backend.
///
/// Uses separate collections for invocations, calls, results, errors,
/// and history entries. Calls, results, carries and workflow data are
/// native BSON; the other records are JSON strings keyed by their IDs.
#[non_exhaustive]
pub struct MongoStateBackend {
    pub(crate) pool: Arc<MongoPool>,
}

impl MongoStateBackend {
    pub fn new(pool: Arc<MongoPool>) -> Self {
        pool.note_state_backend();
        Self { pool }
    }

    /// Set fields of the document `id`, or create it, whoever wrote it before.
    async fn store(&self, collection: &str, id: &str, fields: Document) -> RustvelloResult<()> {
        self.pool
            .db()
            .await?
            .collection::<Document>(collection)
            .update_one(doc! { "_id": id }, doc! { "$set": fence::marked(fields) })
            .upsert(true)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    /// Store the end of an attempt only while `runner_id` runs it.
    async fn store_for_runner(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        end: InvocationStatus,
        fields: Document,
    ) -> RustvelloResult<()> {
        let stored = if self.pool.transactions() {
            let db = self.pool.db().await?;
            let (id, runner) = (invocation_id.clone(), runner_id.clone());
            let fields = fields.clone();
            transaction::run(&self.pool, async move |session| {
                store_owned(&db, session, &id, &runner, end, &fields).await
            })
            .await
        } else {
            self.store_fenced(invocation_id, runner_id, end, &fields)
                .await
        };
        match stored {
            // The statuses are in another database: nothing here tells who runs it.
            Err(RustvelloError::InvocationNotFound { .. }) => {
                self.store(end_collection(end), invocation_id.as_str(), fields)
                    .await
            }
            stored => stored,
        }
    }

    /// [`Self::store_for_runner`] without a transaction; see [`fence`].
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
                .find_one(doc! { "_id": id })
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

    /// Delete a call that no invocation uses. A submission writes or refreshes
    /// the call before its transaction, so one used a moment ago may belong to a
    /// submission that is not visible yet: it is left to the payload sweep.
    async fn purge_call(&self, db: &Database, call_id: &str) -> RustvelloResult<()> {
        if !delete_unused_call(db, call_id).await? {
            db.collection::<Document>(UNUSED_CALLS_COL)
                .update_one(
                    doc! { "_id": call_id },
                    doc! { "$setOnInsert": { "at": mongodb::bson::DateTime::now() } },
                )
                .upsert(true)
                .await
                .map_err(mongo_err)?;
        }
        Ok(())
    }
}

/// Calls whose last known user was purged while they were still young.
const UNUSED_CALLS_COL: &str = "state_unused_calls";

/// How long a call is kept after a submission used it. Longer than
/// [`CALL_FRESH_MS`](crate::submission::CALL_FRESH_MS) and a transaction together, so a
/// submission that found the call fresh commits before anybody may delete it.
const CALL_GRACE_MS: i64 = 5 * 60 * 1000;

/// Delete the call if no invocation uses it and none used it lately. Returns
/// whether it is settled: deleted, gone, or used by an invocation, whose own purge
/// then deals with it.
async fn delete_unused_call(db: &Database, call_id: &str) -> RustvelloResult<bool> {
    let used = db
        .collection::<Document>(INV_COL)
        .find_one(doc! { "call_id": call_id })
        .projection(doc! { "_id": 1 })
        .await
        .map_err(mongo_err)?
        .is_some();
    if used {
        return Ok(true);
    }
    let cutoff = mongodb::bson::DateTime::from_millis(
        mongodb::bson::DateTime::now().timestamp_millis() - CALL_GRACE_MS,
    );
    let calls = db.collection::<Document>(CALL_COL);
    // A call without the field was not written by a transaction's submission.
    let deleted = calls
        .delete_one(doc! { "_id": call_id, "$or": [
            { "used_at": { "$lt": cutoff } },
            { "used_at": { "$exists": false } },
        ] })
        .await
        .map_err(mongo_err)?;
    if deleted.deleted_count > 0 {
        return Ok(true);
    }
    Ok(calls
        .find_one(doc! { "_id": call_id })
        .projection(doc! { "_id": 1 })
        .await
        .map_err(mongo_err)?
        .is_none())
}

/// Delete the calls that [`MongoStateBackend::purge_call`] had to leave. Part of
/// the payload sweep; the collection is nearly always empty.
pub(crate) async fn sweep_unused_calls(db: &Database) -> RustvelloResult<()> {
    use futures_util::StreamExt;
    let unused = db.collection::<Document>(UNUSED_CALLS_COL);
    let mut cursor = unused.find(doc! {}).await.map_err(mongo_err)?;
    while let Some(item) = StreamExt::next(&mut cursor).await {
        let item = item.map_err(mongo_err)?;
        let Ok(call_id) = item.get_str("_id") else {
            continue;
        };
        if delete_unused_call(db, call_id).await? {
            unused
                .delete_one(doc! { "_id": call_id })
                .await
                .map_err(mongo_err)?;
        }
    }
    Ok(())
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

async fn store_owned(
    db: &Database,
    session: &mut ClientSession,
    id: &InvocationId,
    runner: &RunnerId,
    end: InvocationStatus,
    fields: &Document,
) -> Result<(), TxError> {
    require_runner(id, &lock(db, session, id).await?.record, runner, end)?;
    upsert(
        db,
        session,
        end_collection(end),
        id.as_str(),
        fields.clone(),
    )
    .await
}

/// Write a workflow value while the guard document still holds `guard`. The guard
/// is written too, because a transaction that only read it would not notice an
/// attempt that replaces it at the same time.
async fn write_guarded(
    db: &Database,
    session: &mut ClientSession,
    guard: &(String, Bson),
    id: &str,
    fields: &Document,
) -> Result<bool, TxError> {
    let held = db
        .collection::<Document>(WF_DATA_COL)
        .update_one(
            doc! { "_id": &guard.0, "value": guard.1.clone() },
            doc! { "$inc": { "n": 1 } },
        )
        .session(&mut *session)
        .await?;
    if held.matched_count == 0 {
        return Ok(false);
    }
    upsert(db, session, WF_DATA_COL, id, fields.clone()).await?;
    Ok(true)
}

/// Delete every state record of one invocation; returns the id of its call.
async fn delete_records(
    db: &Database,
    session: &mut ClientSession,
    id: &str,
) -> Result<Option<String>, TxError> {
    let call_id = db
        .collection::<Document>(INV_COL)
        .find_one(doc! { "_id": id })
        .session(&mut *session)
        .await?
        .and_then(|d| d.get_str("call_id").ok().map(ToString::to_string));
    for &(collection, field) in STATE_RECORDS.iter().chain(&[(SUBMISSIONS_COL, "_id")]) {
        db.collection::<Document>(collection)
            .delete_many(doc! { field: id })
            .session(&mut *session)
            .await?;
    }
    Ok(call_id)
}

#[async_trait]
impl StateBackendCore for MongoStateBackend {
    fn backend_name(&self) -> &'static str {
        "MongoDB"
    }

    fn publication_domain(&self) -> Option<rustvello_core::publication::PublicationDomain> {
        self.pool.domain()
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
            .update_one(filter, update)
            .upsert(true)
            .await
            .map_err(mongo_err)?;

        // Upsert call (same id, same arguments)
        let call_col = db.collection::<mongodb::bson::Document>(CALL_COL);
        let filter = doc! { "_id": call.call_id.to_string() };
        let mut document = call_document(call)?;
        if self.pool.transactions() {
            // Keep the time a submission used it: it protects a shared call.
            document.remove("_id");
            call_col
                .update_one(filter, doc! { "$set": document })
                .upsert(true)
                .await
                .map_err(mongo_err)?;
        } else {
            call_col
                .replace_one(filter, document)
                .upsert(true)
                .await
                .map_err(mongo_err)?;
        }

        Ok(())
    }

    async fn get_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<InvocationDTO> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(INV_COL);
        let filter = doc! { "_id": invocation_id.to_string() };
        let result = col.find_one(filter).await.map_err(mongo_err)?;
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
        let result = col.find_one(filter).await.map_err(mongo_err)?;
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
        let result = col.find_one(filter).await.map_err(mongo_err)?;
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
        let result = col.find_one(filter).await.map_err(mongo_err)?;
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
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(HISTORY_COL);
        col.insert_one(history_document(history)?)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn get_history(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationHistory>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(HISTORY_COL);
        let filter = doc! { "invocation_id": invocation_id.to_string() };
        let mut cursor = col.find(filter).await.map_err(mongo_err)?;

        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(s) = d.get_str("data") {
                let h: InvocationHistory =
                    serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push(h);
            }
        }
        Ok(result)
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
                col.update_one(filter, doc! { "$set": { "carry": payload_bson(carry)? } })
                    .upsert(true)
                    .await
                    .map_err(mongo_err)?;
            }
            None => {
                col.delete_one(filter).await.map_err(mongo_err)?;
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
        let result = col.find_one(filter).await.map_err(mongo_err)?;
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
        if self.pool.transactions() {
            let (tx_db, tx_id) = (db.clone(), id.clone());
            let call_id = transaction::run(&self.pool, async move |session| {
                delete_records(&tx_db, session, &tx_id).await
            })
            .await?;
            if let Some(call_id) = call_id {
                self.purge_call(&db, &call_id).await?;
            }
            return Ok(rustvello_core::purge::PurgedState::default());
        }
        let inv_col = db.collection::<mongodb::bson::Document>(INV_COL);
        let call_id = inv_col
            .find_one(doc! { "_id": &id })
            .await
            .map_err(mongo_err)?
            .and_then(|d| d.get_str("call_id").ok().map(ToString::to_string));
        if let Some(call_id) = call_id {
            let shared = inv_col
                .find_one(doc! { "call_id": &call_id, "_id": { "$ne": &id } })
                .await
                .map_err(mongo_err)?
                .is_some();
            if !shared {
                db.collection::<mongodb::bson::Document>(CALL_COL)
                    .delete_one(doc! { "_id": &call_id })
                    .await
                    .map_err(mongo_err)?;
            }
        }
        for &(col_name, field) in STATE_RECORDS {
            db.collection::<mongodb::bson::Document>(col_name)
                .delete_many(doc! { field: &id })
                .await
                .map_err(mongo_err)?;
        }
        Ok(rustvello_core::purge::PurgedState::default())
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        if self.pool.transactions() {
            forget_submissions(&db).await?;
        }
        for col_name in [
            INV_COL,
            CALL_COL,
            UNUSED_CALLS_COL,
            RESULT_COL,
            ERROR_COL,
            RETRY_CARRY_COL,
            HISTORY_COL,
            WF_RUNS_COL,
            WF_DATA_COL,
            APP_INFOS_COL,
            WF_SUB_COL,
            RUNNER_CTX_COL,
        ] {
            let col = db.collection::<mongodb::bson::Document>(col_name);
            col.delete_many(doc! {}).await.map_err(mongo_err)?;
        }
        self.purge_joins().await?;
        Ok(())
    }
}

#[async_trait]
impl StateBackendQuery for MongoStateBackend {
    async fn get_workflow_invocations(
        &self,
        workflow_id: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(INV_COL);
        let filter = doc! { "workflow_id": workflow_id.to_string() };
        let mut cursor = col.find(filter).await.map_err(mongo_err)?;

        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(id) = d.get_str("_id") {
                result.push(InvocationId::from_string(id.to_string()));
            }
        }
        Ok(result)
    }

    async fn get_workflow_invocations_page(
        &self,
        workflow_id: &InvocationId,
        limit: usize,
        offset: usize,
    ) -> RustvelloResult<(Vec<InvocationId>, usize)> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(INV_COL);
        let filter = doc! { "workflow_id": workflow_id.to_string() };
        let total = col
            .count_documents(filter.clone())
            .await
            .map_err(mongo_err)?;
        if limit == 0 {
            return Ok((Vec::new(), total as usize));
        }
        let mut cursor = col
            .find(filter)
            .sort(doc! { "_id": 1 })
            .projection(doc! { "_id": 1 })
            .skip(offset as u64)
            .limit(i64::try_from(limit).unwrap_or(i64::MAX))
            .await
            .map_err(mongo_err)?;
        let mut ids = Vec::new();
        use futures_util::StreamExt;
        while let Some(item) = StreamExt::next(&mut cursor).await {
            let item = item.map_err(mongo_err)?;
            if let Ok(id) = item.get_str("_id") {
                ids.push(InvocationId::from_string(id.to_owned()));
            }
        }
        Ok((ids, total as usize))
    }

    async fn get_child_invocations(
        &self,
        parent_invocation_id: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(INV_COL);
        let filter = doc! { "parent_invocation_id": parent_invocation_id.to_string() };
        let mut cursor = col.find(filter).await.map_err(mongo_err)?;

        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(id) = d.get_str("_id") {
                result.push(InvocationId::from_string(id.to_string()));
            }
        }
        Ok(result)
    }

    async fn store_workflow_run(&self, workflow: &WorkflowIdentity) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(WF_RUNS_COL);
        let filter = doc! { "_id": workflow.workflow_id.as_str() };
        let update = doc! { "$set": workflow_run_fields(workflow) };
        col.update_one(filter, update)
            .upsert(true)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn get_all_workflow_types(&self) -> RustvelloResult<Vec<TaskId>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(WF_RUNS_COL);
        let mut cursor = col.find(doc! {}).await.map_err(mongo_err)?;
        let mut types = std::collections::HashSet::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(t) = d.get_str("workflow_type") {
                types.insert(t.to_string());
            }
        }
        types
            .into_iter()
            .map(|s| {
                s.parse::<TaskId>().map_err(|e| {
                    RustvelloError::state_backend(format!("invalid task_id in database: {e}"))
                })
            })
            .collect()
    }

    async fn get_workflow_runs(
        &self,
        workflow_type: &TaskId,
    ) -> RustvelloResult<Vec<WorkflowIdentity>> {
        self.get_workflow_runs_paginated(workflow_type, usize::MAX, 0)
            .await
    }

    async fn get_workflow_run_offset(
        &self,
        workflow_type: &TaskId,
        workflow_id: &InvocationId,
    ) -> RustvelloResult<Option<usize>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(WF_RUNS_COL);
        let filter =
            doc! { "workflow_type": workflow_type.to_string(), "_id": workflow_id.to_string() };
        if col.count_documents(filter).await.map_err(mongo_err)? == 0 {
            return Ok(None);
        }
        let filter = doc! { "workflow_type": workflow_type.to_string(), "_id": { "$gt": workflow_id.to_string() } };
        Ok(Some(
            col.count_documents(filter).await.map_err(mongo_err)? as usize
        ))
    }

    async fn count_workflow_runs(&self, workflow_type: &TaskId) -> RustvelloResult<usize> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(WF_RUNS_COL);
        let filter = doc! { "workflow_type": workflow_type.to_string() };
        Ok(col.count_documents(filter).await.map_err(mongo_err)? as usize)
    }

    async fn get_workflow_runs_paginated(
        &self,
        workflow_type: &TaskId,
        limit: usize,
        offset: usize,
    ) -> RustvelloResult<Vec<WorkflowIdentity>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(WF_RUNS_COL);
        let filter = doc! { "workflow_type": workflow_type.to_string() };
        let mut cursor = col
            .find(filter)
            .sort(doc! { "_id": -1 })
            .skip(offset as u64)
            .limit(i64::try_from(limit).unwrap_or(i64::MAX))
            .await
            .map_err(mongo_err)?;
        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            let wf_id = d
                .get_str("_id")
                .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
            let wf_type = d
                .get_str("workflow_type")
                .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
            let parent_id = d
                .get_str("parent_workflow_id")
                .ok()
                .map(std::string::ToString::to_string);
            let depth = d.get_i32("depth").unwrap_or(0);
            let task_id = wf_type.parse::<TaskId>().map_err(|e| {
                RustvelloError::state_backend(format!("invalid workflow task_id in database: {e}"))
            })?;
            result.push(WorkflowIdentity {
                workflow_id: InvocationId::from_string(wf_id.to_string()),
                workflow_type: task_id,
                parent_id: parent_id.map(InvocationId::from_string),
                depth: u32::try_from(depth).unwrap_or(0),
            });
        }
        Ok(result)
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
        if !self.pool.transactions() {
            // The guard and the value are two documents; see `fence`.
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
            return Err(fence::too_many_writers());
        }
        let guard = (
            workflow_data_id(workflow_id, guard.0),
            payload_bson(guard.1)?,
        );
        transaction::run(&self.pool, async move |session| {
            write_guarded(&db, session, &guard, &id, &fields).await
        })
        .await
    }

    async fn get_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
    ) -> RustvelloResult<Option<Payload>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(WF_DATA_COL);
        let filter = doc! { "_id": workflow_data_id(workflow_id, key) };
        let result = col.find_one(filter).await.map_err(mongo_err)?;
        match result {
            Some(d) => payload_field(&d, "value"),
            None => Ok(None),
        }
    }

    async fn store_app_info(&self, app_id: &str, info_json: &str) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(APP_INFOS_COL);
        let filter = doc! { "_id": app_id };
        let update = doc! { "$set": { "info_json": info_json } };
        col.update_one(filter, update)
            .upsert(true)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn get_app_info(&self, app_id: &str) -> RustvelloResult<Option<String>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(APP_INFOS_COL);
        let filter = doc! { "_id": app_id };
        let result = col.find_one(filter).await.map_err(mongo_err)?;
        Ok(result.and_then(|d| d.get_str("info_json").ok().map(ToString::to_string)))
    }

    async fn get_all_app_infos(&self) -> RustvelloResult<Vec<(String, String)>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(APP_INFOS_COL);
        let mut cursor = col.find(doc! {}).await.map_err(mongo_err)?;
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

    async fn store_workflow_sub_invocation(
        &self,
        workflow_id: &InvocationId,
        sub_inv_id: &InvocationId,
    ) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(WF_SUB_COL);
        let doc_id = format!("{}:{}", workflow_id.as_str(), sub_inv_id.as_str());
        let filter = doc! { "_id": &doc_id };
        let update = doc! { "$set": {
            "workflow_id": workflow_id.as_str(),
            "sub_invocation_id": sub_inv_id.as_str(),
        }};
        col.update_one(filter, update)
            .upsert(true)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn get_workflow_sub_invocations(
        &self,
        workflow_id: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(WF_SUB_COL);
        let filter = doc! { "workflow_id": workflow_id.as_str() };
        let mut cursor = col.find(filter).await.map_err(mongo_err)?;
        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(id) = d.get_str("sub_invocation_id") {
                result.push(InvocationId::from_string(id.to_string()));
            }
        }
        Ok(result)
    }

    async fn get_all_workflow_runs(&self) -> RustvelloResult<Vec<WorkflowIdentity>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(WF_RUNS_COL);
        let mut cursor = col.find(doc! {}).await.map_err(mongo_err)?;
        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            let wf_id = d.get_str("_id").unwrap_or_default().to_string();
            let wf_type_str = d.get_str("workflow_type").unwrap_or_default();
            let task_id = wf_type_str.parse::<TaskId>().map_err(|e| {
                RustvelloError::state_backend(format!("invalid workflow task_id in database: {e}"))
            })?;
            let parent_id = d
                .get_str("parent_workflow_id")
                .ok()
                .filter(|s| !s.is_empty())
                .map(|s| InvocationId::from_string(s.to_string()));
            let depth = u32::try_from(d.get_i32("depth").unwrap_or(0)).unwrap_or(0);
            result.push(WorkflowIdentity {
                workflow_id: InvocationId::from_string(wf_id),
                workflow_type: task_id,
                parent_id,
                depth,
            });
        }
        Ok(result)
    }
}

#[async_trait]
impl StateBackendRunner for MongoStateBackend {
    async fn store_runner_context(&self, context: &StoredRunnerContext) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(RUNNER_CTX_COL);
        let filter = doc! { "_id": &context.runner_id };
        let update = doc! { "$set": runner_context_fields(context)? };
        col.update_one(filter, update)
            .upsert(true)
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
        let result = col.find_one(filter).await.map_err(mongo_err)?;
        match result {
            Some(d) => {
                let s = d
                    .get_str("data")
                    .map_err(|e| RustvelloError::state_backend(e.to_string()))?;
                let ctx: StoredRunnerContext =
                    serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                Ok(Some(ctx))
            }
            None => Ok(None),
        }
    }

    async fn get_runner_contexts_by_parent(
        &self,
        parent_runner_id: &str,
    ) -> RustvelloResult<Vec<StoredRunnerContext>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(RUNNER_CTX_COL);
        let filter = doc! { "parent_runner_id": parent_runner_id };
        let mut cursor = col.find(filter).await.map_err(mongo_err)?;
        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(s) = d.get_str("data") {
                let ctx: StoredRunnerContext =
                    serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push(ctx);
            }
        }
        Ok(result)
    }

    async fn get_invocation_ids_by_runner(
        &self,
        runner_id: &str,
        limit: usize,
        offset: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(HISTORY_COL);
        let filter = doc! { "runner_id": runner_id };
        let mut cursor = col.find(filter).await.map_err(mongo_err)?;
        let mut seen = std::collections::HashSet::new();
        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(inv_id) = d.get_str("invocation_id") {
                if seen.insert(inv_id.to_string()) {
                    result.push(InvocationId::from_string(inv_id.to_string()));
                }
            }
        }
        let iter = result.into_iter().skip(offset);
        let ids: Vec<InvocationId> = if limit > 0 {
            iter.take(limit).collect()
        } else {
            iter.collect()
        };
        Ok(ids)
    }

    async fn remove_runner_context(&self, runner_id: &str) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        db.collection::<mongodb::bson::Document>(RUNNER_CTX_COL)
            .delete_one(doc! { "_id": runner_id })
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn runner_is_referenced(&self, runner_id: &str) -> RustvelloResult<bool> {
        let db = self.pool.db().await?;
        Ok(db
            .collection::<mongodb::bson::Document>(HISTORY_COL)
            .find_one(doc! { "runner_id": runner_id })
            .await
            .map_err(mongo_err)?
            .is_some())
    }

    async fn count_invocations_by_runner(&self, runner_id: &str) -> RustvelloResult<usize> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(HISTORY_COL);
        let filter = doc! { "runner_id": runner_id };
        let mut cursor = col.find(filter).await.map_err(mongo_err)?;
        let mut seen = std::collections::HashSet::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(inv_id) = d.get_str("invocation_id") {
                seen.insert(inv_id.to_string());
            }
        }
        Ok(seen.len())
    }

    async fn get_history_in_timerange(
        &self,
        start: chrono::DateTime<chrono::Utc>,
        end: chrono::DateTime<chrono::Utc>,
        limit: usize,
        offset: usize,
    ) -> RustvelloResult<Vec<InvocationHistory>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(HISTORY_COL);
        let start_bson = mongodb::bson::DateTime::from_millis(start.timestamp_millis());
        let end_bson = mongodb::bson::DateTime::from_millis(end.timestamp_millis());
        let filter = doc! {
            "timestamp": { "$gte": start_bson, "$lte": end_bson }
        };
        let opts = mongodb::options::FindOptions::builder()
            .sort(doc! { "timestamp": 1 })
            .skip(Some(offset as u64))
            .limit(if limit > 0 { Some(limit as i64) } else { None })
            .build();
        let mut cursor = col
            .find(filter)
            .with_options(opts)
            .await
            .map_err(mongo_err)?;
        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(s) = d.get_str("data") {
                let h: InvocationHistory =
                    serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push(h);
            }
        }
        Ok(result)
    }

    async fn get_matching_runner_contexts(
        &self,
        partial_id: &str,
    ) -> RustvelloResult<Vec<StoredRunnerContext>> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(RUNNER_CTX_COL);
        let filter = doc! { "_id": { "$regex": partial_id } };
        let mut cursor = col.find(filter).await.map_err(mongo_err)?;
        let mut result = Vec::new();
        use futures_util::StreamExt;
        while let Some(doc_result) = StreamExt::next(&mut cursor).await {
            let d = doc_result.map_err(mongo_err)?;
            if let Ok(s) = d.get_str("data") {
                let ctx: StoredRunnerContext =
                    serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push(ctx);
            }
        }
        Ok(result)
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
