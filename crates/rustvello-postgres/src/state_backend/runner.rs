//! What the state backend knows of runners, and the histories by runner and by time.

use async_trait::async_trait;
use tokio_postgres::types::ToSql;
use tokio_postgres::Row;

use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{Count, HistoryCursor, Order, Page, PageSize, RunnerFilter, TimeRange};
use rustvello_core::state_backend::{StateBackendRunner, StoredRunnerContext};
use rustvello_proto::identifiers::{ExecutorKind, RunnerId, TaskLanguage};
use rustvello_proto::invocation::InvocationHistory;

use crate::db::pg_err;
use crate::history;
use crate::page::{limit as lines, value, Query};

use super::PostgresStateBackend;

/// The columns of [`read_context`].
const CONTEXT: &str = "SELECT runner_id, runner_cls, runner_language, executor_kind, pid,
        hostname, thread_id, started_at, parent_runner_id, parent_runner_cls
    FROM runner_contexts";

/// The id as the lists sort it.
const ID: &str = "runner_id COLLATE \"C\"";

pub(crate) fn list(filter: &RunnerFilter, after: Option<&RunnerId>, size: PageSize) -> Query {
    let mut query = Query::new(CONTEXT);
    if let Some(parent) = &filter.parent {
        query.filter("parent_runner_id = ?", [value(parent.clone())]);
    }
    let prefix = filter.id_prefix.as_deref().unwrap_or_default();
    // Two limits on the same side: only the one that is farther on.
    match after.map(RunnerId::as_str) {
        Some(after) if after >= prefix => {
            query.filter(&format!("{ID} > ?"), [value(after.to_owned())]);
        }
        _ => query.filter(&format!("{ID} >= ?"), [value(prefix.to_owned())]),
    }
    if !prefix.is_empty() {
        // The last character there is: every id with this prefix sorts before it.
        query.filter(&format!("{ID} < ?"), [value(format!("{prefix}\u{10FFFF}"))]);
    }
    query.add(
        &format!(" ORDER BY {ID} LIMIT ?"),
        [value(lines(size.and_one()))],
    );
    query
}

impl PostgresStateBackend {
    async fn contexts(
        &self,
        condition: &str,
        wanted: impl ToSql + Sync + Send + 'static,
    ) -> RustvelloResult<Vec<StoredRunnerContext>> {
        let mut query = Query::new(CONTEXT);
        query.filter(condition, [value(wanted)]);
        let rows = query.rows(&self.db).await?;
        Ok(rows.iter().map(read_context).collect())
    }
}

#[async_trait]
impl StateBackendRunner for PostgresStateBackend {
    async fn get_runner_contexts(
        &self,
        runner_ids: &[String],
    ) -> RustvelloResult<Vec<StoredRunnerContext>> {
        if runner_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.contexts("runner_id = ANY(?)", runner_ids.to_vec())
            .await
    }

    async fn list_runner_contexts(
        &self,
        filter: &RunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<StoredRunnerContext, RunnerId>> {
        let rows = list(filter, after, size).rows(&self.db).await?;
        let contexts: Vec<StoredRunnerContext> = rows.iter().map(read_context).collect();
        Ok(Page::of(contexts, size, |context| {
            RunnerId::from(context.runner_id.as_str())
        }))
    }

    async fn list_attempts(
        &self,
        runner_id: &str,
        after: Option<&HistoryCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        history::list_attempts(&self.db, runner_id, after, size).await
    }

    async fn count_attempts(&self, runner_id: &str, most: u64) -> RustvelloResult<Count> {
        history::count_attempts(&self.db, runner_id, most).await
    }

    async fn history_page(
        &self,
        range: TimeRange,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        history::list_between(&self.db, range, after, size, order).await
    }

    async fn remove_runner_context(&self, runner_id: &str) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        client
            .execute(
                "DELETE FROM runner_contexts WHERE runner_id = $1",
                &[&runner_id],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn runner_is_referenced(&self, runner_id: &str) -> RustvelloResult<bool> {
        let client = self.db.conn().await?;
        let row = client
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM history WHERE runner_id = $1)",
                &[&runner_id],
            )
            .await
            .map_err(pg_err)?;
        Ok(row.get(0))
    }

    async fn store_runner_context(&self, context: &StoredRunnerContext) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        client
            .execute(
                "INSERT INTO runner_contexts
                 (runner_id, runner_cls, runner_language, executor_kind, pid, hostname, thread_id, started_at,
                  parent_runner_id, parent_runner_cls)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                 ON CONFLICT (runner_id) DO UPDATE SET
                    runner_cls = $2, runner_language = $3, executor_kind = $4, pid = $5, hostname = $6,
                    thread_id = $7, started_at = $8, parent_runner_id = $9,
                    parent_runner_cls = $10",
                &[
                    &context.runner_id,
                    &context.runner_cls,
                    &context.runner_language.as_str(),
                    &context.executor_kind.as_str(),
                    &i32::try_from(context.pid).unwrap_or(0),
                    &context.hostname,
                    &(context.thread_id as i64),
                    &context.started_at,
                    &context.parent_runner_id as &(dyn ToSql + Sync),
                    &context.parent_runner_cls as &(dyn ToSql + Sync),
                ],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn get_runner_context(
        &self,
        runner_id: &str,
    ) -> RustvelloResult<Option<StoredRunnerContext>> {
        let found = self.contexts("runner_id = ?", runner_id.to_owned()).await?;
        Ok(found.into_iter().next())
    }
}

fn read_context(row: &Row) -> StoredRunnerContext {
    StoredRunnerContext {
        runner_id: row.get(0),
        runner_cls: row.get(1),
        runner_language: row
            .get::<_, String>(2)
            .parse()
            .unwrap_or(TaskLanguage::Rust),
        executor_kind: row
            .get::<_, String>(3)
            .parse()
            .unwrap_or(ExecutorKind::Tokio),
        pid: u32::try_from(row.get::<_, i32>(4)).unwrap_or(0),
        hostname: row.get(5),
        thread_id: u64::try_from(row.get::<_, i64>(6)).unwrap_or(0),
        started_at: row.get(7),
        parent_runner_id: row.get(8),
        parent_runner_cls: row.get(9),
    }
}
