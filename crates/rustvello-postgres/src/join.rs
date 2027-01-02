//! Stored joins on PostgreSQL: one row per join (the record as JSON plus its
//! state column) and one per member. Changes lock the join row
//! (`SELECT ... FOR UPDATE`) inside one transaction.
//!
//! Which members have ended is in their own rows, and how many have not is in that of
//! the join: the report of a member writes these two, however long the join is.

use std::collections::HashSet;

use async_trait::async_trait;
use tokio_postgres::Row;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::join::{JoinProgress, StateBackendJoin};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::{JoinId, JoinRecord, JoinState};

use crate::db::ended;
use crate::page::limit as lines;
use crate::state_backend::PostgresStateBackend;

/// The tables, created with the rest of the schema (see `Database::apply_schema_ddl`);
/// their later columns and their indexes are in [`crate::schema`].
pub(crate) const JOIN_DDL: &str = "
    CREATE TABLE IF NOT EXISTS joins (
        join_id TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        record_json TEXT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL
    );
    CREATE TABLE IF NOT EXISTS join_members (
        member_id TEXT NOT NULL,
        join_id TEXT NOT NULL,
        PRIMARY KEY (member_id, join_id)
    );
";

/// Statements that empty the join tables (part of `purge`).
pub(crate) const JOIN_PURGE: &str = "DELETE FROM joins; DELETE FROM join_members;";

fn to_json(join: &JoinRecord) -> RustvelloResult<String> {
    serde_json::to_string(join).map_err(|e| RustvelloError::Serialization {
        message: e.to_string(),
    })
}

fn from_json(json: &str) -> RustvelloResult<JoinRecord> {
    serde_json::from_str(json).map_err(|e| RustvelloError::Serialization {
        message: e.to_string(),
    })
}

/// The record and the members of join `$1` that have ended. What the record says of them
/// is as old as its last change.
const READ: &str = "SELECT record_json, ARRAY(\
         SELECT m.member_id FROM join_members m WHERE m.join_id = $1 AND m.finished) \
     FROM joins WHERE join_id = $1";

/// Joins that somebody has to look at, the oldest first: all members have ended (`$1`), or
/// a worker took it and may be gone. `OFFSET 0` keeps the look at the members a search of
/// its own for each join, which ends at the first one that runs.
pub(crate) const READY_JOINS: &str = "SELECT j.join_id FROM joins j \
     WHERE j.state IN ('waiting', 'claimed') AND (j.state = 'claimed' OR NOT EXISTS (\
         SELECT 1 FROM join_members m \
         LEFT JOIN status_records s ON s.invocation_id = m.member_id \
         WHERE m.join_id = j.join_id AND NOT m.finished \
           AND (s.status IS NULL OR s.status <> ALL($1::text[])) OFFSET 0)) \
     ORDER BY j.created_at, j.join_id COLLATE \"C\" LIMIT $2";

fn read(row: &Row) -> RustvelloResult<JoinRecord> {
    let mut join = from_json(row.get(0))?;
    let finished: Vec<String> = row.get(1);
    join.set_finished(finished.into_iter().map(InvocationId::from_string));
    Ok(join)
}

impl PostgresStateBackend {
    /// Read-modify-write one join under a row lock. `change` returns whether it changed
    /// the record, which is stored and returned only then.
    async fn update_join<F>(
        &self,
        join_id: &JoinId,
        change: F,
    ) -> RustvelloResult<Option<JoinRecord>>
    where
        F: FnOnce(&mut JoinRecord) -> bool + Send,
    {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        // Read after the lock, in a statement of its own: one that waits for the lock sees
        // the members as they were before.
        tx.query_opt(
            "SELECT 1 FROM joins WHERE join_id = $1 FOR UPDATE",
            &[&join_id.as_str()],
        )
        .await?;
        let Some(row) = tx.query_opt(READ, &[&join_id.as_str()]).await? else {
            tx.commit().await?;
            return Ok(None);
        };
        let mut join = read(&row)?;
        let changed = change(&mut join);
        if changed {
            tx.execute(
                "UPDATE joins SET state = $1, record_json = $2 WHERE join_id = $3",
                &[&join.state.as_str(), &to_json(&join)?, &join_id.as_str()],
            )
            .await?;
        }
        tx.commit().await?;
        Ok(changed.then_some(join))
    }
}

#[async_trait]
impl StateBackendJoin for PostgresStateBackend {
    async fn create_join(&self, join: &JoinRecord) -> RustvelloResult<bool> {
        let json = to_json(join)?;
        let finished: HashSet<&InvocationId> = join.finished.iter().collect();
        let members: HashSet<&InvocationId> = join.members.iter().collect();
        let unfinished = members.difference(&finished).count();
        let unfinished = i32::try_from(unfinished).unwrap_or(i32::MAX);
        // `NULL` for a step, which is no member.
        let (keys, ended): (Vec<String>, Vec<Option<bool>>) = join
            .index_keys()
            .into_iter()
            .map(|key| {
                let ended = members.contains(&key).then(|| finished.contains(&key));
                (key.to_string(), ended)
            })
            .unzip();
        let client = self.db.conn().await?;
        // One statement, so one transaction. The members of a join that was there already
        // stay as they are.
        let row = client
            .query_one(
                "WITH new AS (
                     INSERT INTO joins (join_id, state, record_json, created_at, unfinished)
                     VALUES ($1, $2, $3, $4, $5) ON CONFLICT (join_id) DO NOTHING
                     RETURNING join_id
                 ), members AS (
                     INSERT INTO join_members (member_id, join_id, finished)
                     SELECT m.id, new.join_id, m.finished
                     FROM new CROSS JOIN unnest($6::text[], $7::boolean[]) AS m(id, finished)
                     ON CONFLICT DO NOTHING
                 )
                 SELECT EXISTS (SELECT 1 FROM new)",
                &[
                    &join.join_id.as_str(),
                    &join.state.as_str(),
                    &json,
                    &join.created_at,
                    &unfinished,
                    &keys,
                    &ended,
                ],
            )
            .await?;
        Ok(row.get(0))
    }

    async fn get_join(&self, join_id: &JoinId) -> RustvelloResult<Option<JoinRecord>> {
        let client = self.db.conn().await?;
        let row = client.query_opt(READ, &[&join_id.as_str()]).await?;
        row.as_ref().map(read).transpose()
    }

    async fn get_member_joins(&self, member: &InvocationId) -> RustvelloResult<Vec<JoinId>> {
        self.first_member_joins(member, usize::MAX).await
    }

    async fn first_member_joins(
        &self,
        member: &InvocationId,
        limit: usize,
    ) -> RustvelloResult<Vec<JoinId>> {
        let client = self.db.conn().await?;
        let rows = client
            .query(
                "SELECT m.join_id FROM join_members m JOIN joins j ON j.join_id = m.join_id
                 WHERE m.member_id = $1 ORDER BY j.created_at, j.join_id COLLATE \"C\" LIMIT $2",
                &[&member.as_str(), &lines(limit)],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|row| JoinId::from_string(row.get::<_, String>(0)))
            .collect())
    }

    async fn cancel_join_step(
        &self,
        join_id: &JoinId,
        step: &InvocationId,
    ) -> RustvelloResult<bool> {
        let cancelled = self
            .update_join(join_id, |join| join.cancel_step(step))
            .await?;
        Ok(cancelled.is_some())
    }

    async fn record_join_member_final(
        &self,
        join_id: &JoinId,
        member: &InvocationId,
    ) -> RustvelloResult<Option<JoinProgress>> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        // Not for a repeat, nor for a run that is no member. Two members that end at the
        // same time wait for each other at the row of the join, and the second one counts
        // on what the first one wrote.
        let first = tx
            .execute(
                "UPDATE join_members SET finished = TRUE
                 WHERE member_id = $1 AND join_id = $2 AND NOT finished",
                &[&member.as_str(), &join_id.as_str()],
            )
            .await?;
        let progress = if first > 0 {
            "UPDATE joins SET unfinished = unfinished - 1 WHERE join_id = $1
             RETURNING state IN ('waiting', 'claimed'), unfinished = 0"
        } else {
            "SELECT state IN ('waiting', 'claimed'), unfinished = 0 FROM joins WHERE join_id = $1"
        };
        let row = tx.query_opt(progress, &[&join_id.as_str()]).await?;
        tx.commit().await?;
        Ok(row.map(|row| JoinProgress {
            open: row.get(0),
            all_finished: row.get(1),
        }))
    }

    /// Of a waiting join it looks for one member that still runs, and stops at the first.
    async fn ready_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        let client = self.db.conn().await?;
        let rows = client
            .query(READY_JOINS, &[&ended(), &lines(limit)])
            .await?;
        Ok(rows
            .iter()
            .map(|row| JoinId::from_string(row.get::<_, String>(0)))
            .collect())
    }

    async fn claim_join(
        &self,
        join_id: &JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<Option<JoinRecord>> {
        self.update_join(join_id, |join| {
            let now = chrono::Utc::now();
            if !join.is_claimable(now, stale_after_seconds) {
                return false;
            }
            join.claim(now);
            true
        })
        .await
    }

    async fn finish_join(
        &self,
        join_id: &JoinId,
        state: JoinState,
        failed_member: Option<&InvocationId>,
    ) -> RustvelloResult<()> {
        self.update_join(join_id, |join| join.finish(state, failed_member.cloned()))
            .await?;
        Ok(())
    }

    async fn get_open_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        let client = self.db.conn().await?;
        let rows = client
            .query(
                "SELECT join_id FROM joins WHERE state IN ('waiting', 'claimed')
                 ORDER BY created_at, join_id COLLATE \"C\" LIMIT $1",
                &[&lines(limit)],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|row| JoinId::from_string(row.get::<_, String>(0)))
            .collect())
    }

    async fn remove_finished_joins_of(&self, member: &InvocationId) -> RustvelloResult<usize> {
        // One statement, so one transaction: the joins and their member rows
        // go together, and a join still open is never touched.
        let client = self.db.conn().await?;
        let row = client
            .query_one(
                "WITH gone AS (
                     DELETE FROM joins j USING join_members m
                     WHERE m.member_id = $1 AND m.join_id = j.join_id
                       AND j.state IN ('completed', 'failed')
                     RETURNING j.join_id
                 ), members AS (
                     DELETE FROM join_members WHERE join_id IN (SELECT join_id FROM gone)
                 )
                 SELECT COUNT(*) FROM gone",
                &[&member.as_str()],
            )
            .await?;
        let removed: i64 = row.get(0);
        Ok(usize::try_from(removed).unwrap_or(0))
    }
}
