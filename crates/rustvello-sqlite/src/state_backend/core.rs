use std::sync::Arc;

use async_trait::async_trait;
use rusqlite::OptionalExtension;

use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::page::{HistoryCursor, Order, Page, PageSize};
use rustvello_core::state_backend::StateBackendCore;

use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{CallId, InvocationId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::payload::Payload;

use crate::db::{blocking, id_list, lock_err, sql_err};
use crate::page::{get, Query};
use crate::{history, runs};

use super::{decode_payload, SqliteStateBackend};

/// PURGE RECORDS (state, SQLite): every table holding one invocation's state
/// records, as `(table, invocation column)`, deleted in one transaction. The
/// call is handled apart: it is removed only when no other invocation uses it.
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

#[async_trait]
impl StateBackendCore for SqliteStateBackend {
    fn backend_name(&self) -> &'static str {
        "SQLite"
    }

    fn publication_domain(&self) -> Option<rustvello_core::publication::PublicationDomain> {
        Some(Arc::clone(&self.db.domain))
    }

    async fn upsert_invocation(
        &self,
        invocation: &InvocationDTO,
        call: &CallDTO,
    ) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let invocation = invocation.clone();
        let call = call.clone();
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;

            let tx = conn.unchecked_transaction().map_err(sql_err)?;

            let args_json = serde_json::to_string(&call.serialized_arguments.0)
                .map_err(|e| RustvelloError::Serialization { message: e.to_string() })?;

            let (parent_inv_id, wf_id, wf_type, wf_depth) = match &invocation.workflow {
                Some(wf) => (
                    invocation
                        .parent_invocation_id
                        .as_ref()
                        .map(|id| id.as_str().to_owned()),
                    Some(wf.workflow_id.as_str().to_owned()),
                    Some(wf.workflow_type.to_string()),
                    Some(wf.depth as i64),
                ),
                None => (
                    invocation
                        .parent_invocation_id
                        .as_ref()
                        .map(|id| id.as_str().to_owned()),
                    None,
                    None,
                    None,
                ),
            };

            tx.execute(
                // Lists look for the status here: it is that of the status record.
                "INSERT OR REPLACE INTO invocations (invocation_id, task_id, call_id, status, created_at, updated_at, parent_invocation_id, workflow_id, workflow_type, workflow_depth, traceparent, tracestate)
                 VALUES (?1, ?2, ?3, COALESCE((SELECT status FROM status_records WHERE invocation_id = ?1), ?4),
                         ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                rusqlite::params![
                    &invocation.invocation_id.as_str(),
                    &invocation.task_id.to_string(),
                    &invocation.call_id.to_string(),
                    &invocation.status.to_string(),
                    &invocation.created_at.to_rfc3339(),
                    &invocation.updated_at.to_rfc3339(),
                    &parent_inv_id,
                    &wf_id,
                    &wf_type,
                    &wf_depth,
                    &invocation.trace_context.traceparent,
                    &invocation.trace_context.tracestate,
                ],
            )
            .map_err(sql_err)?;

            tx.execute(
                "INSERT OR REPLACE INTO calls (call_id, task_id, serialized_arguments) VALUES (?1, ?2, ?3)",
                rusqlite::params![
                    &call.call_id.to_string(),
                    &call.task_id.to_string(),
                    &args_json,
                ],
            )
            .map_err(sql_err)?;

            tx.execute("UPDATE invocations SET workflow_parent_id=?1 WHERE invocation_id=?2", rusqlite::params![invocation.workflow.as_ref().and_then(|w| w.parent_id.as_ref()).map(InvocationId::as_str), invocation.invocation_id.as_str()]).map_err(sql_err)?;

            tx.commit().map_err(sql_err)?;

            Ok(())

        })
        .await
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
        let ids = ids.to_vec();
        self.db
            .read(move |conn| runs::invocations(conn, &ids))
            .await
    }

    async fn get_call(&self, call_id: &CallId) -> RustvelloResult<CallDTO> {
        let found = self.get_calls(std::slice::from_ref(call_id)).await?;
        found
            .into_iter()
            .next()
            .ok_or_else(|| RustvelloError::state_backend(format!("call not found: {call_id}")))
    }

    async fn get_calls(&self, ids: &[CallId]) -> RustvelloResult<Vec<CallDTO>> {
        let ids = ids.to_vec();
        self.db.read(move |conn| runs::calls(conn, &ids)).await
    }

    async fn store_result(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
    ) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        let result = result.encode_text();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "INSERT OR REPLACE INTO results (invocation_id, result) VALUES (?1, ?2)",
                rusqlite::params![invocation_id.as_str(), result],
            )
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn store_result_for_runner(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
        runner_id: &rustvello_proto::identifiers::RunnerId,
    ) -> RustvelloResult<()> {
        let id = invocation_id.clone();
        let result = result.encode_text();
        crate::completion::write_owned(
            Arc::clone(&self.db),
            invocation_id.clone(),
            runner_id.clone(),
            rustvello_proto::status::InvocationStatus::Success,
            move |tx| {
                tx.execute(
                    "INSERT OR REPLACE INTO results (invocation_id, result) VALUES (?1, ?2)",
                    rusqlite::params![id.as_str(), result],
                )
            },
        )
        .await
    }

    async fn get_result(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<Payload>> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let result: Option<String> = conn
                .query_row(
                    "SELECT result FROM results WHERE invocation_id = ?1",
                    [invocation_id.as_str()],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_err)?;
            result.as_deref().map(decode_payload).transpose()
        })
        .await
    }

    async fn store_error(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
    ) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        let error = error.clone();
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "INSERT OR REPLACE INTO errors (invocation_id, error_type, message, traceback) VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![
                    invocation_id.as_str(),
                    &error.error_type,
                    &error.message,
                    &error.traceback,
                ],
            )
            .map_err(sql_err)?;
            Ok(())

        })
        .await
    }

    async fn store_error_for_runner(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
        runner_id: &rustvello_proto::identifiers::RunnerId,
    ) -> RustvelloResult<()> {
        let id = invocation_id.clone();
        let error = error.clone();
        crate::completion::write_owned(
            Arc::clone(&self.db), invocation_id.clone(), runner_id.clone(),
            rustvello_proto::status::InvocationStatus::Failed,
            move |tx| tx.execute(
                "INSERT OR REPLACE INTO errors (invocation_id, error_type, message, traceback) VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![id.as_str(), error.error_type, error.message, error.traceback],
            ),
        ).await
    }

    async fn get_error(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<TaskError>> {
        let found = self.get_errors(std::slice::from_ref(invocation_id)).await?;
        Ok(found.into_iter().next().map(|(_, error)| error))
    }

    async fn get_errors(
        &self,
        ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, TaskError)>> {
        let ids = id_list(ids)?;
        self.db
            .read(move |conn| {
                let mut query =
                    Query::new("SELECT invocation_id, error_type, message, traceback FROM errors");
                query.filter(
                    "invocation_id IN (SELECT value FROM json_each(?))",
                    [ids.into()],
                );
                query.rows(conn, |row| {
                    let error = TaskError {
                        error_type: get(row, 1)?,
                        message: get(row, 2)?,
                        traceback: get(row, 3)?,
                    };
                    Ok((InvocationId::from_string(get::<String>(row, 0)?), error))
                })
            })
            .await
    }

    async fn add_history(&self, history: &InvocationHistory) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let history = history.clone();
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;
            let hist_ts = history.history_timestamp.map(|ts| ts.to_rfc3339());
            conn.execute(
                "INSERT INTO history (invocation_id, status, runner_id, timestamp, message, history_timestamp) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                rusqlite::params![
                    &history.invocation_id.as_str(),
                    &history.status_record.status.to_string(),
                    &history.status_record.runner_id.as_ref().map(|r| r.as_str().to_string()),
                    &history.status_record.timestamp.to_rfc3339(),
                    &history.message,
                    &hist_ts,
                ],
            )
            .map_err(sql_err)?;
            Ok(())

        })
        .await
    }

    async fn list_history(
        &self,
        invocation_id: &InvocationId,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let (id, after) = (invocation_id.clone(), after.cloned());
        self.db
            .read(move |conn| history::of_run(conn, &id, after.as_ref(), size, order))
            .await
    }

    async fn get_histories(
        &self,
        ids: &[InvocationId],
        most: PageSize,
    ) -> RustvelloResult<Vec<(InvocationId, Vec<InvocationHistory>)>> {
        let ids = ids.to_vec();
        self.db
            .read(move |conn| history::of_runs(conn, &ids, most))
            .await
    }

    async fn ping(&self) -> RustvelloResult<()> {
        self.db.ping().await
    }

    async fn set_retry_carry(
        &self,
        invocation_id: &InvocationId,
        carry: Option<&Payload>,
    ) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        let carry = carry.map(Payload::encode_text);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            match carry {
                Some(carry) => conn.execute(
                    "INSERT INTO retry_carries (invocation_id, carry) VALUES (?1, ?2) \
                     ON CONFLICT(invocation_id) DO UPDATE SET carry = excluded.carry",
                    rusqlite::params![invocation_id.as_str(), carry],
                ),
                None => conn.execute(
                    "DELETE FROM retry_carries WHERE invocation_id = ?1",
                    [invocation_id.as_str()],
                ),
            }
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn get_retry_carry(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<Payload>> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let carry: Option<String> = conn
                .query_row(
                    "SELECT carry FROM retry_carries WHERE invocation_id = ?1",
                    [invocation_id.as_str()],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_err)?;
            carry.as_deref().map(decode_payload).transpose()
        })
        .await
    }

    async fn purge_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<rustvello_core::purge::PurgedState> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = rusqlite::Transaction::new_unchecked(
                &conn,
                rusqlite::TransactionBehavior::Immediate,
            )
            .map_err(sql_err)?;
            let id = invocation_id.as_str();
            let call_id: Option<String> = tx
                .query_row(
                    "SELECT call_id FROM invocations WHERE invocation_id = ?1",
                    [id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_err)?;
            if let Some(call_id) = call_id {
                let shared: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM invocations
                         WHERE call_id = ?1 AND invocation_id <> ?2)",
                        [call_id.as_str(), id],
                        |row| row.get(0),
                    )
                    .map_err(sql_err)?;
                if !shared {
                    tx.execute("DELETE FROM calls WHERE call_id = ?1", [call_id.as_str()])
                        .map_err(sql_err)?;
                }
            }
            for (table, column) in STATE_RECORDS {
                tx.execute(&format!("DELETE FROM {table} WHERE {column} = ?1"), [id])
                    .map_err(sql_err)?;
            }
            tx.commit().map_err(sql_err)?;
            // Payload holds are released by the caller (by holder).
            Ok(rustvello_core::purge::PurgedState::default())
        })
        .await
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = conn.unchecked_transaction().map_err(sql_err)?;
            tx.execute_batch(
                "INSERT OR IGNORE INTO submission_publications (invocation_id, identity_json)
                 SELECT invocation_id, '' FROM invocations;
                 UPDATE submission_publications SET identity_json = '';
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
            .map_err(sql_err)?;
            tx.execute_batch(super::JOIN_PURGE).map_err(sql_err)?;
            tx.commit().map_err(sql_err)?;
            Ok(())
        })
        .await
    }
}
