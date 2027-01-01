use std::sync::Arc;

use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorBlocking, MAX_WAITING_BLOCK};
use rustvello_core::page::{Page, PageSize};
use rustvello_proto::identifiers::InvocationId;

use crate::db::{blocking, id_list, lock_err, sql_err};
use crate::page::{get, Query};

use super::SqliteOrchestrator;

#[async_trait]
impl OrchestratorBlocking for SqliteOrchestrator {
    async fn set_waiting_for(
        &self,
        waiter: &InvocationId,
        waited_on: &InvocationId,
    ) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let waiter = waiter.clone();
        let waited_on = waited_on.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "INSERT OR REPLACE INTO waiting_for (waiter_id, waited_on_id) VALUES (?1, ?2)",
                rusqlite::params![waiter.as_str(), waited_on.as_str()],
            )
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn set_waiting_for_many(
        &self,
        waiter: &InvocationId,
        waited_on: &[InvocationId],
    ) -> RustvelloResult<()> {
        if waited_on.is_empty() {
            return Ok(());
        }
        let db = Arc::clone(&self.db);
        let waiter = waiter.clone();
        let blocks = waited_on
            .chunks(MAX_WAITING_BLOCK)
            .map(id_list)
            .collect::<RustvelloResult<Vec<_>>>()?;
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut statement = conn
                .prepare_cached(
                    "INSERT OR IGNORE INTO waiting_for (waiter_id, waited_on_id)
                     SELECT ?1, value FROM json_each(?2)",
                )
                .map_err(sql_err)?;
            for block in &blocks {
                statement
                    .execute([waiter.as_str(), block])
                    .map_err(sql_err)?;
            }
            Ok(())
        })
        .await
    }

    async fn clear_waiting(&self, waiter: &InvocationId) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let waiter = waiter.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "DELETE FROM waiting_for WHERE waiter_id = ?1",
                [waiter.as_str()],
            )
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn has_waiters(&self, waited_on: &InvocationId) -> RustvelloResult<bool> {
        let waited_on = waited_on.clone();
        self.db
            .read(move |conn| {
                conn.prepare_cached(
                    "SELECT EXISTS (SELECT 1 FROM waiting_for WHERE waited_on_id = ?1)",
                )
                .map_err(sql_err)?
                .query_row([waited_on.as_str()], |row| row.get(0))
                .map_err(sql_err)
            })
            .await
    }

    async fn list_waiters(
        &self,
        waited_on: &InvocationId,
        after: Option<&InvocationId>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationId, InvocationId>> {
        let mut query = Query::new("SELECT waiter_id FROM waiting_for");
        query.filter("waited_on_id = ?", [waited_on.to_string().into()]);
        if let Some(after) = after {
            query.filter("waiter_id > ?", [after.to_string().into()]);
        }
        query.add(&format!(" ORDER BY waiter_id LIMIT {}", size.and_one()));
        let waiters = self.db.read(move |conn| {
            query.rows(conn, |row| {
                get::<String>(row, 0).map(InvocationId::from_string)
            })
        });
        Ok(Page::of(waiters.await?, size, InvocationId::clone))
    }

    async fn clear_waiters(&self, completed: &InvocationId) -> RustvelloResult<()> {
        let completed = completed.clone();
        self.db
            .write(move |tx| {
                tx.prepare_cached("DELETE FROM waiting_for WHERE waited_on_id = ?1")
                    .map_err(sql_err)?
                    .execute([completed.as_str()])
                    .map_err(sql_err)?;
                Ok(())
            })
            .await
    }
}
