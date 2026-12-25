//! Stored joins on PostgreSQL: one row per join (the record as JSON plus its
//! state column) and a member index. Changes lock the join row
//! (`SELECT ... FOR UPDATE`) inside one transaction.

use async_trait::async_trait;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::join::StateBackendJoin;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::{JoinId, JoinRecord, JoinState};

use crate::state_backend::PostgresStateBackend;

/// DDL appended to the schema batch (see `Database::apply_schema_ddl`).
pub(crate) const JOIN_DDL: &str = "
    CREATE TABLE IF NOT EXISTS joins (
        join_id TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        record_json TEXT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_joins_state ON joins(state, created_at);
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

impl PostgresStateBackend {
    /// Read-modify-write one join under a row lock. `change` returns whether
    /// to store the modified record; the record is returned only when
    /// `change` accepted it, or always with `return_unchanged`.
    async fn update_join<F>(
        &self,
        join_id: &JoinId,
        return_unchanged: bool,
        change: F,
    ) -> RustvelloResult<Option<JoinRecord>>
    where
        F: FnOnce(&mut JoinRecord) -> bool + Send,
    {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let Some(row) = tx
            .query_opt(
                "SELECT record_json FROM joins WHERE join_id = $1 FOR UPDATE",
                &[&join_id.as_str()],
            )
            .await?
        else {
            tx.commit().await?;
            return Ok(None);
        };
        let json: String = row.get(0);
        let mut join = from_json(&json)?;
        let changed = change(&mut join);
        if changed {
            tx.execute(
                "UPDATE joins SET state = $1, record_json = $2 WHERE join_id = $3",
                &[&join.state.as_str(), &to_json(&join)?, &join_id.as_str()],
            )
            .await?;
        }
        tx.commit().await?;
        Ok((changed || return_unchanged).then_some(join))
    }
}

#[async_trait]
impl StateBackendJoin for PostgresStateBackend {
    async fn create_join(&self, join: &JoinRecord) -> RustvelloResult<bool> {
        let json = to_json(join)?;
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let inserted = tx
            .execute(
                "INSERT INTO joins (join_id, state, record_json, created_at)
                 VALUES ($1, $2, $3, $4) ON CONFLICT (join_id) DO NOTHING",
                &[
                    &join.join_id.as_str(),
                    &join.state.as_str(),
                    &json,
                    &join.created_at,
                ],
            )
            .await?;
        if inserted == 1 {
            for key in join.index_keys() {
                tx.execute(
                    "INSERT INTO join_members (member_id, join_id) VALUES ($1, $2)
                     ON CONFLICT DO NOTHING",
                    &[&key.as_str(), &join.join_id.as_str()],
                )
                .await?;
            }
        }
        tx.commit().await?;
        Ok(inserted == 1)
    }

    async fn get_join(&self, join_id: &JoinId) -> RustvelloResult<Option<JoinRecord>> {
        let client = self.db.conn().await?;
        let row = client
            .query_opt(
                "SELECT record_json FROM joins WHERE join_id = $1",
                &[&join_id.as_str()],
            )
            .await?;
        row.map(|row| from_json(&row.get::<_, String>(0)))
            .transpose()
    }

    async fn get_member_joins(&self, member: &InvocationId) -> RustvelloResult<Vec<JoinId>> {
        let client = self.db.conn().await?;
        let rows = client
            .query(
                "SELECT m.join_id FROM join_members m JOIN joins j ON j.join_id = m.join_id
                 WHERE m.member_id = $1 ORDER BY j.created_at, j.join_id",
                &[&member.as_str()],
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
            .update_join(join_id, false, |join| join.cancel_step(step))
            .await?;
        Ok(cancelled.is_some())
    }

    async fn record_join_member_final(
        &self,
        join_id: &JoinId,
        member: &InvocationId,
    ) -> RustvelloResult<Option<JoinRecord>> {
        self.update_join(join_id, true, |join| join.mark_finished(member))
            .await
    }

    async fn claim_join(
        &self,
        join_id: &JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<Option<JoinRecord>> {
        self.update_join(join_id, false, |join| {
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
        self.update_join(join_id, false, |join| {
            join.finish(state, failed_member.cloned())
        })
        .await?;
        Ok(())
    }

    async fn get_open_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        let client = self.db.conn().await?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = client
            .query(
                "SELECT join_id FROM joins WHERE state IN ('waiting', 'claimed')
                 ORDER BY created_at, join_id LIMIT $1",
                &[&limit],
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
