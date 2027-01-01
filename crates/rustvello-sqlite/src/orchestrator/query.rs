use std::sync::Arc;

use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::OrchestratorQuery;
use rustvello_core::page::{Count, Page, PageSize, RunCursor, RunFilter, RunRow};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;

use crate::db::{blocking, id_list, lock_err, parse_status, sql_err};
use crate::runs;

use super::SqliteOrchestrator;

/// Most ids of one status query.
const STATUS_BLOCK: usize = 500;

impl SqliteOrchestrator {
    /// Runs somebody waits for with one of `statuses` (SQL text), ordered by id,
    /// without those that wait themselves or are in the line of a rate limit.
    async fn waited_for(
        &self,
        statuses: &'static str,
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut statement = conn
                .prepare_cached(&format!(
                    "SELECT DISTINCT wf.waited_on_id FROM waiting_for wf
                     JOIN status_records sr ON wf.waited_on_id = sr.invocation_id
                     WHERE sr.status IN ({statuses})
                       AND NOT EXISTS (
                           SELECT 1 FROM waiting_for wf2
                           WHERE wf2.waiter_id = wf.waited_on_id
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM broker_queue q
                           WHERE q.invocation_id = wf.waited_on_id AND q.rate_key IS NOT NULL
                       )
                     ORDER BY wf.waited_on_id LIMIT ?1"
                ))
                .map_err(sql_err)?;
            let ids = statement
                .query_map([i64::try_from(limit).unwrap_or(i64::MAX)], |row| {
                    let id: String = row.get(0)?;
                    Ok(InvocationId::from_string(id))
                })
                .map_err(sql_err)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(sql_err)?;
            Ok(ids)
        })
        .await
    }
}

#[async_trait]
impl OrchestratorQuery for SqliteOrchestrator {
    async fn list_runs(
        &self,
        filter: &RunFilter,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<RunRow, RunCursor>> {
        let (filter, after) = (filter.clone(), after.cloned());
        self.db
            .read(move |conn| runs::list(conn, &filter, after.as_ref(), size))
            .await
    }

    async fn count_runs(&self, filter: &RunFilter, most: u64) -> RustvelloResult<Count> {
        let filter = filter.clone();
        self.db
            .read(move |conn| runs::count(conn, &filter, most))
            .await
    }

    async fn count_by_status(
        &self,
        task: Option<&TaskId>,
        most: u64,
    ) -> RustvelloResult<Vec<(InvocationStatus, Count)>> {
        let task = task.cloned();
        self.db
            .read(move |conn| runs::count_by_status(conn, task.as_ref(), most))
            .await
    }

    async fn find_existing(
        &self,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Option<InvocationId>> {
        let (task_id, cc_args) = (task_id.clone(), cc_args.cloned());
        let statuses = statuses.to_vec();
        self.db
            .read(move |conn| runs::find_existing(conn, &task_id, cc_args.as_ref(), &statuses))
            .await
    }

    /// From `invocations`: `status_records` has no index on the status.
    async fn count_running(&self) -> RustvelloResult<Option<usize>> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let running: usize = conn
                .query_row(
                    "SELECT COUNT(*) FROM invocations WHERE status = ?1",
                    [InvocationStatus::Running.to_string()],
                    |row| row.get(0),
                )
                .map_err(sql_err)?;
            Ok(Some(running))
        })
        .await
    }

    async fn get_blocking_invocations(&self, max_num: usize) -> RustvelloResult<Vec<InvocationId>> {
        self.waited_for("'REGISTERED', 'REROUTED'", max_num).await
    }

    async fn get_waited_for(&self, limit: usize) -> RustvelloResult<Vec<InvocationId>> {
        self.waited_for("'REGISTERED', 'REROUTED', 'RETRY'", limit)
            .await
    }

    async fn get_invocation_statuses(
        &self,
        invocation_ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, InvocationStatus)>> {
        if invocation_ids.is_empty() {
            return Ok(Vec::new());
        }
        let db = Arc::clone(&self.db);
        let blocks = invocation_ids
            .chunks(STATUS_BLOCK)
            .map(id_list)
            .collect::<RustvelloResult<Vec<_>>>()?;
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut statement = conn
                .prepare_cached(
                    "SELECT invocation_id, status FROM status_records
                     WHERE invocation_id IN (SELECT value FROM json_each(?1))",
                )
                .map_err(sql_err)?;
            let mut statuses = Vec::new();
            for block in &blocks {
                let mut rows = statement.query([block]).map_err(sql_err)?;
                while let Some(row) = rows.next().map_err(sql_err)? {
                    let id: String = row.get(0).map_err(sql_err)?;
                    let status: String = row.get(1).map_err(sql_err)?;
                    statuses.push((InvocationId::from_string(id), parse_status(&status)?));
                }
            }
            Ok(statuses)
        })
        .await
    }
}
