//! PostgreSQL-backed [`StateBackend`] implementation.

pub(crate) mod runner;

use std::sync::Arc;

use async_trait::async_trait;
use tokio_postgres::Row;

use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::page::{
    Count, HistoryCursor, Order, Page, PageSize, RunCursor, RunsOf, WorkflowRun, WorkflowRunCursor,
};
use rustvello_core::state_backend::{StateBackendCore, StateBackendQuery};
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::payload::Payload;

use crate::db::{parse_task, pg_err, Database};
use crate::page::{distinct, limit, value, Place, Query};
use crate::{history, runs};

/// As in the index `idx_workflow_runs_started`.
const OF_TYPE: &str = "workflow_type COLLATE \"C\" = ?";
const STARTED: Place = Place {
    time: "started_at",
    id: "workflow_id COLLATE \"C\"",
};

/// PURGE RECORDS (state, PostgreSQL): every table holding one invocation's
/// state records, as `(table, invocation column)`, deleted in one transaction.
/// The call is handled apart: it is removed only when no other invocation uses it.
const STATE_RECORDS: &[(&str, &str)] = &[
    ("results", "invocation_id"),
    ("errors", "invocation_id"),
    ("retry_carries", "invocation_id"),
    ("history", "invocation_id"),
    ("submission_publications", "invocation_id"),
    ("workflow_runs", "workflow_id"),
    ("workflow_data", "workflow_id"),
    ("invocations", "invocation_id"),
];

/// Read a payload stored with [`Payload::encode_text`].
pub(crate) fn decode_payload(text: &str) -> RustvelloResult<Payload> {
    Payload::decode_text(text).map_err(|e| RustvelloError::Serialization {
        message: e.to_string(),
    })
}

/// PostgreSQL-backed state backend implementation.
pub struct PostgresStateBackend {
    pub(crate) db: Arc<Database>,
}

impl PostgresStateBackend {
    pub fn new(db: Arc<Database>) -> Self {
        Self { db }
    }
}

#[async_trait]
impl StateBackendCore for PostgresStateBackend {
    fn backend_name(&self) -> &'static str {
        "PostgreSQL"
    }

    fn publication_domain(&self) -> Option<rustvello_core::publication::PublicationDomain> {
        Some(Arc::clone(&self.db.domain))
    }
    async fn upsert_invocation(
        &self,
        invocation: &InvocationDTO,
        call: &CallDTO,
    ) -> RustvelloResult<()> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await.map_err(pg_err)?;

        let args_json = serde_json::to_string(&call.serialized_arguments.0).map_err(|e| {
            RustvelloError::Serialization {
                message: e.to_string(),
            }
        })?;

        let (parent_inv_id, wf_id, wf_type, wf_depth) = match &invocation.workflow {
            Some(wf) => (
                invocation
                    .parent_invocation_id
                    .as_ref()
                    .map(|id| id.as_str().to_string()),
                Some(wf.workflow_id.as_str().to_string()),
                Some(wf.workflow_type.to_string()),
                Some(wf.depth as i32),
            ),
            None => (
                invocation
                    .parent_invocation_id
                    .as_ref()
                    .map(|id| id.as_str().to_string()),
                None,
                None,
                None,
            ),
        };

        // Lists look for the status here: it is that of the status record.
        tx
            .execute(
                "INSERT INTO invocations (invocation_id, task_id, call_id, status, created_at, updated_at,
                    parent_invocation_id, workflow_id, workflow_type, workflow_depth, traceparent, tracestate, workflow_parent_id)
                 VALUES ($1, $2, $3, COALESCE((SELECT status FROM status_records WHERE invocation_id = $1), $4),
                         $5, $6, $7, $8, $9, $10, $11, $12, $13)
                 ON CONFLICT (invocation_id) DO UPDATE SET
                    task_id = $2, call_id = $3, status = EXCLUDED.status, updated_at = $6,
                    parent_invocation_id = $7, workflow_id = $8, workflow_type = $9, workflow_depth = $10,
                    traceparent = $11, tracestate = $12, workflow_parent_id = $13",
                &[
                    &invocation.invocation_id.as_str(),
                    &invocation.task_id.to_string(),
                    &invocation.call_id.to_string(),
                    &invocation.status.to_string(),
                    &invocation.created_at,
                    &invocation.updated_at,
                    &parent_inv_id as &(dyn tokio_postgres::types::ToSql + Sync),
                    &wf_id as &(dyn tokio_postgres::types::ToSql + Sync),
                    &wf_type as &(dyn tokio_postgres::types::ToSql + Sync),
                    &wf_depth as &(dyn tokio_postgres::types::ToSql + Sync),
                    &invocation.trace_context.traceparent as &(dyn tokio_postgres::types::ToSql + Sync),
                    &invocation.trace_context.tracestate as &(dyn tokio_postgres::types::ToSql + Sync),
                    &invocation.workflow.as_ref().and_then(|w| w.parent_id.as_ref()).map(InvocationId::as_str),
                ],
            )
            .await
            .map_err(pg_err)?;

        tx.execute(
            "INSERT INTO calls (call_id, task_id, serialized_arguments) VALUES ($1, $2, $3)
                 ON CONFLICT (call_id) DO UPDATE SET task_id = $2, serialized_arguments = $3",
            &[
                &call.call_id.to_string(),
                &call.task_id.to_string(),
                &args_json,
            ],
        )
        .await
        .map_err(pg_err)?;

        tx.commit().await.map_err(pg_err)?;

        Ok(())
    }

    async fn get_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<InvocationDTO> {
        let found = self
            .get_invocations(std::slice::from_ref(invocation_id))
            .await?;
        found
            .into_iter()
            .next()
            .ok_or_else(|| RustvelloError::InvocationNotFound {
                invocation_id: invocation_id.clone(),
            })
    }

    async fn get_invocations(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<InvocationDTO>> {
        runs::invocations(&self.db, ids).await
    }

    async fn get_call(&self, call_id: &CallId) -> RustvelloResult<CallDTO> {
        let found = self.get_calls(std::slice::from_ref(call_id)).await?;
        found
            .into_iter()
            .next()
            .ok_or_else(|| RustvelloError::state_backend(format!("call not found: {call_id}")))
    }

    async fn get_calls(&self, ids: &[CallId]) -> RustvelloResult<Vec<CallDTO>> {
        runs::calls(&self.db, ids).await
    }

    async fn store_result(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
    ) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        let result = result.encode_text();
        client
            .execute(
                "INSERT INTO results (invocation_id, result) VALUES ($1, $2)
                 ON CONFLICT (invocation_id) DO UPDATE SET result = $2",
                &[&invocation_id.as_str(), &result],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn store_result_for_runner(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        let result = result.encode_text();
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        assert_owned(&tx, invocation_id, runner_id).await?;
        if result.len() > self.db.options.max_payload_bytes as usize {
            return Err(RustvelloError::state_backend(
                "result exceeds payload limit",
            ));
        }
        tx.execute("INSERT INTO results (invocation_id,result) VALUES ($1,$2) ON CONFLICT (invocation_id) DO UPDATE SET result=$2", &[&invocation_id.as_str(),&result]).await?;
        tx.commit().await
    }

    async fn store_error_for_runner(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        assert_owned(&tx, invocation_id, runner_id).await?;
        if error.message.len()
            + error.error_type.len()
            + error.traceback.as_ref().map_or(0, String::len)
            > self.db.options.max_payload_bytes as usize
        {
            return Err(RustvelloError::state_backend("error exceeds payload limit"));
        }
        tx.execute("INSERT INTO errors (invocation_id,error_type,message,traceback) VALUES ($1,$2,$3,$4) ON CONFLICT (invocation_id) DO UPDATE SET error_type=$2,message=$3,traceback=$4", &[&invocation_id.as_str(),&error.error_type,&error.message,&error.traceback]).await?;
        tx.commit().await
    }

    async fn get_result(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<Payload>> {
        let client = self.db.conn().await?;
        let row = client
            .query_opt(
                "SELECT result FROM results WHERE invocation_id = $1",
                &[&invocation_id.as_str()],
            )
            .await
            .map_err(pg_err)?;
        row.map(|r| decode_payload(r.get(0))).transpose()
    }

    async fn store_error(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
    ) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        client
            .execute(
                "INSERT INTO errors (invocation_id, error_type, message, traceback) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (invocation_id) DO UPDATE SET error_type = $2, message = $3, traceback = $4",
                &[
                    &invocation_id.as_str(),
                    &error.error_type,
                    &error.message,
                    &error.traceback as &(dyn tokio_postgres::types::ToSql + Sync),
                ],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn get_error(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<TaskError>> {
        let found = self.get_errors(std::slice::from_ref(invocation_id)).await?;
        Ok(found.into_iter().next().map(|(_, error)| error))
    }

    async fn get_errors(
        &self,
        ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, TaskError)>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
        let client = self.db.conn().await?;
        let rows = client
            .query(
                "SELECT invocation_id, error_type, message, traceback FROM errors
                 WHERE invocation_id = ANY($1::text[])",
                &[&ids],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|row| {
                let error = TaskError {
                    error_type: row.get(1),
                    message: row.get(2),
                    traceback: row.get(3),
                };
                (InvocationId::from_string(row.get::<_, String>(0)), error)
            })
            .collect())
    }

    async fn add_history(&self, history: &InvocationHistory) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        let runner_id_str = history
            .status_record
            .runner_id
            .as_ref()
            .map(|r| r.as_str().to_string());

        client
            .execute(
                "INSERT INTO history (invocation_id, status, runner_id, timestamp, message, history_timestamp)
                 VALUES ($1, $2, $3, $4, $5, $6)",
                &[
                    &history.invocation_id.as_str(),
                    &history.status_record.status.to_string(),
                    &runner_id_str as &(dyn tokio_postgres::types::ToSql + Sync),
                    &history.status_record.timestamp,
                    &history.message as &(dyn tokio_postgres::types::ToSql + Sync),
                    &history.history_timestamp as &(dyn tokio_postgres::types::ToSql + Sync),
                ],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn list_history(
        &self,
        invocation_id: &InvocationId,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        history::list_of_run(&self.db, invocation_id, after, size, order).await
    }

    async fn get_histories(
        &self,
        ids: &[InvocationId],
        most: PageSize,
    ) -> RustvelloResult<Vec<(InvocationId, Vec<InvocationHistory>)>> {
        history::list_of_runs(&self.db, ids, most).await
    }

    async fn ping(&self) -> RustvelloResult<()> {
        self.db.ping().await
    }

    async fn set_retry_carry(
        &self,
        invocation_id: &InvocationId,
        carry: Option<&Payload>,
    ) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        match carry.map(Payload::encode_text) {
            Some(carry) => client
                .execute(
                    "INSERT INTO retry_carries (invocation_id, carry) VALUES ($1, $2)
                     ON CONFLICT (invocation_id) DO UPDATE SET carry = $2",
                    &[&invocation_id.as_str(), &carry],
                )
                .await
                .map_err(pg_err)?,
            None => client
                .execute(
                    "DELETE FROM retry_carries WHERE invocation_id = $1",
                    &[&invocation_id.as_str()],
                )
                .await
                .map_err(pg_err)?,
        };
        Ok(())
    }

    async fn get_retry_carry(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<Payload>> {
        let client = self.db.conn().await?;
        let row = client
            .query_opt(
                "SELECT carry FROM retry_carries WHERE invocation_id = $1",
                &[&invocation_id.as_str()],
            )
            .await
            .map_err(pg_err)?;
        row.map(|r| decode_payload(r.get(0))).transpose()
    }

    async fn purge_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<rustvello_core::purge::PurgedState> {
        let id = invocation_id.as_str();
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await.map_err(pg_err)?;
        // Same fence as submission: a replay cannot interleave with the purge.
        tx.query_one("SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':submission:' || $1, 0))", &[&id]).await?;
        let call_id: Option<String> = tx
            .query_opt(
                "SELECT call_id FROM invocations WHERE invocation_id = $1",
                &[&id],
            )
            .await
            .map_err(pg_err)?
            .map(|row| row.get(0));
        if let Some(call_id) = call_id {
            // Lock the call row so a concurrent registration of the same call waits.
            tx.query_opt(
                "SELECT 1 FROM calls WHERE call_id = $1 FOR UPDATE",
                &[&call_id],
            )
            .await
            .map_err(pg_err)?;
            let shared: bool = tx
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM invocations
                     WHERE call_id = $1 AND invocation_id <> $2)",
                    &[&call_id, &id],
                )
                .await
                .map_err(pg_err)?
                .get(0);
            if !shared {
                tx.execute("DELETE FROM calls WHERE call_id = $1", &[&call_id])
                    .await
                    .map_err(pg_err)?;
            }
        }
        for (table, column) in STATE_RECORDS {
            tx.execute(
                format!("DELETE FROM {table} WHERE {column} = $1").as_str(),
                &[&id],
            )
            .await
            .map_err(pg_err)?;
        }
        tx.commit().await.map_err(pg_err)?;
        // Payload holds are released by the caller (by holder).
        Ok(rustvello_core::purge::PurgedState::default())
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        client
            .batch_execute(
                "UPDATE submission_publications SET identity_json='';
                 DELETE FROM invocations;
                 DELETE FROM calls;
                 DELETE FROM results;
                 DELETE FROM errors;
                 DELETE FROM retry_carries;
                 DELETE FROM history;
                 DELETE FROM status_records;
                 DELETE FROM waiting_for;
                 DELETE FROM broker_queue;
                 UPDATE rate_limits SET called = 0, waiting = 0
                 WHERE called + waiting > 0;
                 DELETE FROM rate_starts;
                 DELETE FROM workflow_runs;
                 DELETE FROM workflow_data;
                 DELETE FROM app_infos;
                 DELETE FROM runner_contexts;",
            )
            .await
            .map_err(pg_err)?;
        client
            .batch_execute(crate::join::JOIN_PURGE)
            .await
            .map_err(pg_err)?;
        Ok(())
    }
}

#[async_trait]
impl StateBackendQuery for PostgresStateBackend {
    async fn list_related(
        &self,
        of: &RunsOf,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationDTO, RunCursor>> {
        runs::related(&self.db, of, after, size).await
    }

    async fn count_related(&self, of: &RunsOf, most: u64) -> RustvelloResult<Count> {
        runs::count_related(&self.db, of, most).await
    }

    async fn workflow_types(
        &self,
        after: Option<&TaskId>,
        size: PageSize,
    ) -> RustvelloResult<Page<TaskId, TaskId>> {
        let after = after.map(ToString::to_string).unwrap_or_default();
        let types = distinct("workflow_runs", "workflow_type", "", &after, size.and_one());
        let types = types
            .rows(&self.db)
            .await?
            .iter()
            .map(|row| parse_task(row.get(0)))
            .collect::<RustvelloResult<Vec<_>>>()?;
        Ok(Page::of(types, size, TaskId::clone))
    }

    async fn list_workflow_runs(
        &self,
        workflow_type: &TaskId,
        after: Option<&WorkflowRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<WorkflowRun, WorkflowRunCursor>> {
        let rows = workflow_runs(workflow_type, after, size)
            .rows(&self.db)
            .await?
            .iter()
            .map(|row| {
                Ok(WorkflowRun {
                    workflow: read_workflow(row)?,
                    started: row.get(4),
                })
            })
            .collect::<RustvelloResult<Vec<_>>>()?;
        Ok(Page::of(rows, size, WorkflowRun::cursor))
    }

    async fn count_runs_of_type(
        &self,
        workflow_type: &TaskId,
        most: u64,
    ) -> RustvelloResult<Count> {
        let mut query = Query::new("SELECT 1 FROM workflow_runs");
        query.filter(OF_TYPE, [value(workflow_type.to_string())]);
        query.count(&self.db, most).await
    }

    async fn store_workflow_run(&self, workflow: &WorkflowIdentity) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        let parent_id = workflow
            .parent_id
            .as_ref()
            .map(|id| id.as_str().to_string());
        client
            .execute(
                "INSERT INTO workflow_runs (workflow_id, workflow_type, parent_workflow_id, depth)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (workflow_id) DO UPDATE SET
                    workflow_type = $2, parent_workflow_id = $3, depth = $4",
                &[
                    &workflow.workflow_id.as_str(),
                    &workflow.workflow_type.to_string(),
                    &parent_id as &(dyn tokio_postgres::types::ToSql + Sync),
                    &(workflow.depth as i32),
                ],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn set_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        let key_s = key.to_string();
        let value_s = value.encode_text();
        client
            .execute(
                "INSERT INTO workflow_data (workflow_id, data_key, data_value)
                 VALUES ($1, $2, $3)
                 ON CONFLICT (workflow_id, data_key) DO UPDATE SET data_value = $3",
                &[&workflow_id.as_str(), &key_s, &value_s],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn set_workflow_data_if(
        &self,
        workflow_id: &InvocationId,
        guard: (&str, &Payload),
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<bool> {
        let client = self.db.conn().await?;
        // One statement, one round trip. `FOR UPDATE` waits for a transaction
        // that is changing the guard and then compares its new value.
        let written = client
            .execute(
                "WITH guard AS (
                     SELECT 1 FROM workflow_data
                     WHERE workflow_id = $1 AND data_key = $2 AND data_value = $3 FOR UPDATE
                 )
                 INSERT INTO workflow_data (workflow_id, data_key, data_value)
                 SELECT $1, $4, $5 FROM guard
                 ON CONFLICT (workflow_id, data_key) DO UPDATE SET data_value = EXCLUDED.data_value",
                &[
                    &workflow_id.as_str(),
                    &guard.0,
                    &guard.1.encode_text(),
                    &key,
                    &value.encode_text(),
                ],
            )
            .await
            .map_err(pg_err)?;
        Ok(written == 1)
    }

    async fn get_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
    ) -> RustvelloResult<Option<Payload>> {
        let client = self.db.conn().await?;
        let key_s = key.to_string();
        let row = client
            .query_opt(
                "SELECT data_value FROM workflow_data WHERE workflow_id = $1 AND data_key = $2",
                &[&workflow_id.as_str(), &key_s],
            )
            .await
            .map_err(pg_err)?;
        row.map(|r| decode_payload(r.get(0))).transpose()
    }

    async fn list_workflow_data(
        &self,
        workflow_id: &InvocationId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<String, String>> {
        let client = self.db.conn().await?;
        let rows = client
            .query(
                "SELECT data_key FROM workflow_data \
                 WHERE workflow_id=$1 AND ($2::text IS NULL OR data_key COLLATE \"C\" > $2::text) \
                 ORDER BY data_key COLLATE \"C\" LIMIT $3",
                &[&workflow_id.as_str(), &after, &limit(size.and_one())],
            )
            .await
            .map_err(pg_err)?;
        let keys = rows.iter().map(|row| row.get(0)).collect();
        Ok(Page::of(keys, size, String::clone))
    }

    async fn store_app_info(&self, app_id: &str, info_json: &str) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        let app_id_s = app_id.to_string();
        let info_s = info_json.to_string();
        client
            .execute(
                "INSERT INTO app_infos (app_id, info_json) VALUES ($1, $2)
                 ON CONFLICT (app_id) DO UPDATE SET info_json = $2",
                &[&app_id_s, &info_s],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn get_app_info(&self, app_id: &str) -> RustvelloResult<Option<String>> {
        let client = self.db.conn().await?;
        let app_id_s = app_id.to_string();
        let row = client
            .query_opt(
                "SELECT info_json FROM app_infos WHERE app_id = $1",
                &[&app_id_s],
            )
            .await
            .map_err(pg_err)?;
        Ok(row.map(|r| r.get(0)))
    }

    async fn get_all_app_infos(&self) -> RustvelloResult<Vec<(String, String)>> {
        let client = self.db.conn().await?;
        let rows = client
            .query("SELECT app_id, info_json FROM app_infos", &[])
            .await
            .map_err(pg_err)?;
        Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
    }
}

/// The columns of [`read_workflow`] come first.
pub(crate) fn workflow_runs(
    of: &TaskId,
    after: Option<&WorkflowRunCursor>,
    size: PageSize,
) -> Query {
    let order = Order::NewestFirst;
    let after = after.map(|after| (after.started, value(after.id.to_string())));
    let mut query = Query::new(
        "SELECT workflow_id, workflow_type, parent_workflow_id, depth, started_at
         FROM workflow_runs",
    );
    query.filter(OF_TYPE, [value(of.to_string())]);
    query.between(STARTED, order, [None, None], after);
    query.page(STARTED, order, size);
    query
}

fn read_workflow(row: &Row) -> RustvelloResult<WorkflowIdentity> {
    Ok(WorkflowIdentity {
        workflow_id: InvocationId::from_string(row.get::<_, String>(0)),
        workflow_type: parse_task(row.get(1))?,
        parent_id: row
            .get::<_, Option<String>>(2)
            .map(InvocationId::from_string),
        depth: runs::read_depth(Some(row.get(3))),
    })
}

async fn assert_owned(
    tx: &crate::bounded::Transaction<'_>,
    id: &InvocationId,
    runner: &RunnerId,
) -> RustvelloResult<()> {
    let current = crate::publication::current(tx, id).await?;
    if current.status != rustvello_proto::status::InvocationStatus::Running
        || current.runner_id.as_ref() != Some(runner)
    {
        return Err(RustvelloError::state_backend(
            "payload write requires current Running ownership",
        ));
    }
    Ok(())
}
