use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorBlocking, MAX_WAITING_BLOCK};
use rustvello_core::page::{Page, PageSize};
use rustvello_proto::identifiers::InvocationId;

use super::PostgresOrchestrator;
use crate::db::pg_err;
use crate::page::{limit, value, Query};

/// Note that run `$1` waits for the runs `$2`, and mark their queue entries: the next
/// free worker takes a marked one first. One that is locked is being taken already.
const WAIT_FOR: &str = "WITH noted AS (
         INSERT INTO waiting_for (waiter_id, waited_on_id)
         SELECT $1::text, id FROM unnest($2::text[]) AS w(id)
         ON CONFLICT DO NOTHING
     ), queued AS (
         SELECT q.id FROM broker_queue q
         WHERE q.invocation_id = ANY($2::text[]) AND q.waited IS NULL AND q.rate_key IS NULL
         FOR UPDATE SKIP LOCKED
     ) UPDATE broker_queue q SET waited = COALESCE(split_part(q.task_id, '::', 1), 'rust')
     FROM queued WHERE q.id = queued.id";

/// Forget what run `$1` waits for. The entry of a run that nobody else waits for goes
/// back to its place in the queue.
const STOP_WAITING: &str = "WITH mine AS (
         SELECT waited_on_id FROM waiting_for WHERE waiter_id = $1
         FOR UPDATE SKIP LOCKED
     ), gone AS (
         DELETE FROM waiting_for w USING mine m
         WHERE w.waiter_id = $1 AND w.waited_on_id = m.waited_on_id
     ), queued AS (
         SELECT q.id FROM mine m JOIN broker_queue q ON q.invocation_id = m.waited_on_id
         WHERE q.waited IS NOT NULL AND NOT EXISTS (
             SELECT 1 FROM waiting_for o
             WHERE o.waited_on_id = q.invocation_id AND o.waiter_id <> $1)
         FOR UPDATE OF q SKIP LOCKED
     ) UPDATE broker_queue q SET waited = NULL FROM queued WHERE q.id = queued.id";

#[async_trait]
impl OrchestratorBlocking for PostgresOrchestrator {
    async fn set_waiting_for(
        &self,
        waiter: &InvocationId,
        waited_on: &InvocationId,
    ) -> RustvelloResult<()> {
        self.set_waiting_for_many(waiter, std::slice::from_ref(waited_on))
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
        // One order for every caller: two that record the same pairs cannot deadlock.
        let mut ids: Vec<&str> = waited_on.iter().map(InvocationId::as_str).collect();
        ids.sort_unstable();
        ids.dedup();
        let client = self.db.conn().await?;
        for block in ids.chunks(MAX_WAITING_BLOCK) {
            client
                .execute(WAIT_FOR, &[&waiter.as_str(), &block])
                .await
                .map_err(pg_err)?;
        }
        Ok(())
    }

    async fn clear_waiting(&self, waiter: &InvocationId) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        // A locked row is being deleted by the end of the run waited for.
        client
            .execute(STOP_WAITING, &[&waiter.as_str()])
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn has_waiters(&self, waited_on: &InvocationId) -> RustvelloResult<bool> {
        let client = self.db.conn().await?;
        let row = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM waiting_for WHERE waited_on_id = $1)",
                &[&waited_on.as_str()],
            )
            .await?;
        Ok(row.get(0))
    }

    async fn list_waiters(
        &self,
        waited_on: &InvocationId,
        after: Option<&InvocationId>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationId, InvocationId>> {
        let rows = waiters(waited_on, after, size).rows(&self.db).await?;
        let ids: Vec<InvocationId> = rows
            .iter()
            .map(|row| InvocationId::from_string(row.get::<_, String>(0)))
            .collect();
        Ok(Page::of(ids, size, InvocationId::clone))
    }

    async fn clear_waiters(&self, completed: &InvocationId) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        client
            .execute(
                "DELETE FROM waiting_for WHERE waited_on_id = $1",
                &[&completed.as_str()],
            )
            .await?;
        Ok(())
    }
}

pub(crate) fn waiters(
    waited_on: &InvocationId,
    after: Option<&InvocationId>,
    size: PageSize,
) -> Query {
    let mut query = Query::new("SELECT waiter_id FROM waiting_for");
    query.filter("waited_on_id = ?", [value(waited_on.to_string())]);
    if let Some(after) = after {
        query.filter("waiter_id COLLATE \"C\" > ?", [value(after.to_string())]);
    }
    query.add(
        " ORDER BY waiter_id COLLATE \"C\" LIMIT ?",
        [value(limit(size.and_one()))],
    );
    query
}
