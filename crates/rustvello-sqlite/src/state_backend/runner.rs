use std::sync::Arc;

use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{Count, HistoryCursor, Order, Page, PageSize, RunnerFilter, TimeRange};
use rustvello_core::state_backend::{StateBackendRunner, StoredRunnerContext};

use rustvello_proto::identifiers::{ExecutorKind, RunnerId, TaskLanguage};
use rustvello_proto::invocation::InvocationHistory;

use crate::db::{blocking, id_list, lock_err, sql_err};
use crate::history;
use crate::page::Query;

use super::SqliteStateBackend;

/// The columns of [`parse_runner_context`].
const CONTEXT: &str = "SELECT runner_id, runner_cls, runner_language, executor_kind, pid,
        hostname, thread_id, started_at, parent_runner_id, parent_runner_cls
    FROM runner_contexts";

#[async_trait]
impl StateBackendRunner for SqliteStateBackend {
    async fn get_runner_contexts(
        &self,
        runner_ids: &[String],
    ) -> RustvelloResult<Vec<StoredRunnerContext>> {
        let mut query = Query::new(CONTEXT);
        query.filter(
            "runner_id IN (SELECT value FROM json_each(?))",
            [id_list(runner_ids)?.into()],
        );
        self.db.read(move |conn| contexts(conn, &query)).await
    }

    async fn list_runner_contexts(
        &self,
        filter: &RunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<StoredRunnerContext, RunnerId>> {
        let mut query = Query::new(CONTEXT);
        if let Some(parent) = &filter.parent {
            query.filter("parent_runner_id = ?", [parent.clone().into()]);
        }
        let prefix = filter.id_prefix.as_deref().unwrap_or_default();
        // Two limits on the same side: only the one that is farther on.
        match after.map(RunnerId::as_str) {
            Some(after) if after >= prefix => {
                query.filter("runner_id > ?", [after.to_owned().into()]);
            }
            _ => query.filter("runner_id >= ?", [prefix.to_owned().into()]),
        }
        if !prefix.is_empty() {
            // The last character there is: every id with this prefix sorts before it.
            query.filter("runner_id < ?", [format!("{prefix}\u{10FFFF}").into()]);
        }
        query.add(&format!(" ORDER BY runner_id LIMIT {}", size.and_one()));
        self.db
            .read(move |conn| {
                let id = |context: &StoredRunnerContext| RunnerId::from(context.runner_id.as_str());
                Ok(Page::of(contexts(conn, &query)?, size, id))
            })
            .await
    }

    async fn list_attempts(
        &self,
        runner_id: &str,
        after: Option<&HistoryCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let (runner_id, after) = (runner_id.to_owned(), after.cloned());
        self.db
            .read(move |conn| history::attempts(conn, &runner_id, after.as_ref(), size))
            .await
    }

    async fn count_attempts(&self, runner_id: &str, most: u64) -> RustvelloResult<Count> {
        let runner_id = runner_id.to_owned();
        self.db
            .read(move |conn| history::count_attempts(conn, &runner_id, most))
            .await
    }

    async fn history_page(
        &self,
        range: TimeRange,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let after = after.cloned();
        self.db
            .read(move |conn| history::between(conn, range, after.as_ref(), size, order))
            .await
    }

    async fn remove_runner_context(&self, runner_id: &str) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let runner_id = runner_id.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "DELETE FROM runner_contexts WHERE runner_id = ?1",
                [&runner_id],
            )
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn runner_is_referenced(&self, runner_id: &str) -> RustvelloResult<bool> {
        let db = Arc::clone(&self.db);
        let runner_id = runner_id.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM history WHERE runner_id = ?1)",
                [&runner_id],
                |row| row.get(0),
            )
            .map_err(sql_err)
        })
        .await
    }

    async fn store_runner_context(&self, context: &StoredRunnerContext) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let context = context.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "INSERT OR REPLACE INTO runner_contexts
                 (runner_id, runner_cls, runner_language, executor_kind, pid, hostname, thread_id, started_at,
                  parent_runner_id, parent_runner_cls)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                rusqlite::params![
                    &context.runner_id,
                    &context.runner_cls,
                    context.runner_language.as_str(),
                    context.executor_kind.as_str(),
                    context.pid as i64,
                    &context.hostname,
                    context.thread_id as i64,
                    context.started_at.to_rfc3339(),
                    &context.parent_runner_id,
                    &context.parent_runner_cls,
                ],
            )
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn get_runner_context(
        &self,
        runner_id: &str,
    ) -> RustvelloResult<Option<StoredRunnerContext>> {
        let db = Arc::clone(&self.db);
        let runner_id = runner_id.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let result = conn
                .query_row(
                    "SELECT runner_id, runner_cls, runner_language, executor_kind, pid, hostname, thread_id, started_at,
                            parent_runner_id, parent_runner_cls
                     FROM runner_contexts WHERE runner_id = ?1",
                    rusqlite::params![runner_id],
                    parse_runner_context,
                )
                .ok();
            Ok(result)
        })
        .await
    }
}

fn contexts(
    conn: &rusqlite::Connection,
    query: &Query,
) -> RustvelloResult<Vec<StoredRunnerContext>> {
    query.rows(conn, |row| parse_runner_context(row).map_err(sql_err))
}

/// Parse a `runner_contexts` row into a `StoredRunnerContext`.
fn parse_runner_context(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredRunnerContext> {
    let runner_id: String = row.get(0)?;
    let runner_cls: String = row.get(1)?;
    let runner_language = parse_runner_language(&row.get::<_, String>(2)?);
    let executor_kind = row
        .get::<_, String>(3)?
        .parse()
        .unwrap_or(ExecutorKind::Tokio);
    let pid: i64 = row.get(4)?;
    let hostname: String = row.get(5)?;
    let thread_id: i64 = row.get(6)?;
    let started_at_str: String = row.get(7)?;
    let parent_runner_id: Option<String> = row.get(8)?;
    let parent_runner_cls: Option<String> = row.get(9)?;

    let started_at = chrono::DateTime::parse_from_rfc3339(&started_at_str)
        .map_or_else(|_| chrono::Utc::now(), |dt| dt.with_timezone(&chrono::Utc));

    Ok(StoredRunnerContext {
        runner_id,
        runner_cls,
        runner_language,
        executor_kind,
        pid: u32::try_from(pid).unwrap_or(0),
        hostname,
        thread_id: u64::try_from(thread_id).unwrap_or(0),
        started_at,
        parent_runner_id,
        parent_runner_cls,
    })
}

fn parse_runner_language(value: &str) -> TaskLanguage {
    value.parse().unwrap_or(TaskLanguage::Rust)
}
