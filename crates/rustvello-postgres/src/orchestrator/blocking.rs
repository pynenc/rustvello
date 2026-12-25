use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorBlocking, MAX_WAITING_BLOCK};
use rustvello_proto::identifiers::InvocationId;

use super::PostgresOrchestrator;
use crate::db::pg_err;

#[async_trait]
impl OrchestratorBlocking for PostgresOrchestrator {
    async fn set_waiting_for(
        &self,
        waiter: &InvocationId,
        waited_on: &InvocationId,
    ) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        client
            .execute(
                "INSERT INTO waiting_for (waiter_id, waited_on_id) VALUES ($1, $2)
                 ON CONFLICT DO NOTHING",
                &[&waiter.as_str(), &waited_on.as_str()],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn set_waiting_for_many(
        &self,
        waiter: &InvocationId,
        waited_on: &[InvocationId],
    ) -> RustvelloResult<()> {
        if waited_on.is_empty() {
            return Ok(());
        }
        // One order for every caller: two that record the same pairs cannot deadlock.
        let mut ids: Vec<&str> = waited_on.iter().map(InvocationId::as_str).collect();
        ids.sort_unstable();
        ids.dedup();
        let client = self.db.conn().await?;
        for block in ids.chunks(MAX_WAITING_BLOCK) {
            client
                .execute(
                    "INSERT INTO waiting_for (waiter_id, waited_on_id)
                     SELECT $1::text, id FROM unnest($2::text[]) AS w(id)
                     ON CONFLICT DO NOTHING",
                    &[&waiter.as_str(), &block],
                )
                .await
                .map_err(pg_err)?;
        }
        Ok(())
    }

    async fn clear_waiting(&self, waiter: &InvocationId) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        // A locked row is being deleted by the end of the run waited for.
        client
            .execute(
                "WITH mine AS (
                     SELECT waited_on_id FROM waiting_for WHERE waiter_id = $1
                     FOR UPDATE SKIP LOCKED
                 ) DELETE FROM waiting_for w USING mine m
                 WHERE w.waiter_id = $1 AND w.waited_on_id = m.waited_on_id",
                &[&waiter.as_str()],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn get_waiters(&self, waited_on: &InvocationId) -> RustvelloResult<Vec<InvocationId>> {
        let client = self.db.conn().await?;

        let rows = client
            .query(
                "SELECT waiter_id FROM waiting_for WHERE waited_on_id = $1",
                &[&waited_on.as_str()],
            )
            .await
            .map_err(pg_err)?;

        Ok(rows
            .iter()
            .map(|r| InvocationId::from_string(r.get::<_, String>(0)))
            .collect())
    }

    async fn release_waiters(
        &self,
        completed: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let client = self.db.conn().await?;

        // Atomically select and delete using a CTE.
        let rows = client
            .query(
                "DELETE FROM waiting_for WHERE waited_on_id = $1 RETURNING waiter_id",
                &[&completed.as_str()],
            )
            .await
            .map_err(pg_err)?;

        Ok(rows
            .iter()
            .map(|r| InvocationId::from_string(r.get::<_, String>(0)))
            .collect())
    }
}
