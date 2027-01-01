use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::OrchestratorQuery;
use rustvello_core::page::{Count, Page, PageSize, RunCursor, RunFilter, RunRow};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;

use super::PostgresOrchestrator;
use crate::db::{parse_status, pg_err};
use crate::runs;

/// Runs somebody waits for, in one of the statuses `$1`, that wait for nobody and
/// stand in no line of a rate limit.
///
/// The recursion steps through the index from one waited-for id to the next, and
/// `LIMIT` stops it: no `ORDER BY` here, which would need all of them (they come in
/// order anyway). `OFFSET 0` keeps each check a lookup of its own. Whether a run
/// waits itself is asked as "the first waiter from this id on": with a plain `=`,
/// the server scans the table when one run waits for all the others.
pub(crate) const WAITED_FOR: &str = "WITH RECURSIVE w(id) AS (\
       (SELECT waited_on_id FROM waiting_for ORDER BY waited_on_id LIMIT 1) \
       UNION ALL \
       SELECT (SELECT n.waited_on_id FROM waiting_for n WHERE n.waited_on_id > w.id \
         ORDER BY n.waited_on_id LIMIT 1) FROM w WHERE w.id IS NOT NULL\
     ) SELECT w.id FROM w WHERE w.id IS NOT NULL \
       AND EXISTS (SELECT 1 FROM status_records s \
         WHERE s.invocation_id=w.id AND s.status = ANY($1::text[]) OFFSET 0) \
       AND (SELECT b.waiter_id FROM waiting_for b WHERE b.waiter_id >= w.id \
         ORDER BY b.waiter_id LIMIT 1) IS DISTINCT FROM w.id \
       AND NOT EXISTS (SELECT 1 FROM broker_queue q \
         WHERE q.invocation_id=w.id AND q.rate_key IS NOT NULL OFFSET 0) \
     LIMIT $2";

/// Ids per statement of `get_invocation_statuses`.
const STATUS_BLOCK: usize = 500;

impl PostgresOrchestrator {
    async fn waited_for(
        &self,
        statuses: &[InvocationStatus],
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let statuses: Vec<String> = statuses.iter().map(ToString::to_string).collect();
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let client = self.db.conn().await?;
        let rows = client
            .query(WAITED_FOR, &[&statuses, &limit])
            .await
            .map_err(pg_err)?;
        Ok(rows
            .iter()
            .map(|r| InvocationId::from_string(r.get::<_, String>(0)))
            .collect())
    }
}

#[async_trait]
impl OrchestratorQuery for PostgresOrchestrator {
    async fn list_runs(
        &self,
        filter: &RunFilter,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<RunRow, RunCursor>> {
        runs::list(&self.db, filter, after, size).await
    }

    async fn count_runs(&self, filter: &RunFilter, most: u64) -> RustvelloResult<Count> {
        runs::count(&self.db, filter, most).await
    }

    async fn count_by_status(
        &self,
        task: Option<&TaskId>,
        most: u64,
    ) -> RustvelloResult<Vec<(InvocationStatus, Count)>> {
        runs::count_by_status(&self.db, task, most).await
    }

    async fn find_existing(
        &self,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Option<InvocationId>> {
        runs::find_existing(&self.db, task_id, cc_args, statuses).await
    }

    async fn get_blocking_invocations(&self, max_num: usize) -> RustvelloResult<Vec<InvocationId>> {
        let statuses = [InvocationStatus::Registered, InvocationStatus::Rerouted];
        self.waited_for(&statuses, max_num).await
    }

    async fn get_waited_for(&self, limit: usize) -> RustvelloResult<Vec<InvocationId>> {
        let statuses = [
            InvocationStatus::Registered,
            InvocationStatus::Rerouted,
            InvocationStatus::Retry,
        ];
        self.waited_for(&statuses, limit).await
    }

    async fn get_invocation_statuses(
        &self,
        invocation_ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, InvocationStatus)>> {
        let mut statuses = Vec::with_capacity(invocation_ids.len());
        if invocation_ids.is_empty() {
            return Ok(statuses);
        }
        let client = self.db.conn().await?;
        for block in invocation_ids.chunks(STATUS_BLOCK) {
            let ids: Vec<&str> = block.iter().map(InvocationId::as_str).collect();
            let rows = client
                .query(
                    "SELECT invocation_id, status FROM status_records
                     WHERE invocation_id = ANY($1::text[])",
                    &[&ids],
                )
                .await
                .map_err(pg_err)?;
            for row in &rows {
                statuses.push((
                    InvocationId::from_string(row.get::<_, String>(0)),
                    parse_status(row.get(1))?,
                ));
            }
        }
        Ok(statuses)
    }
}
