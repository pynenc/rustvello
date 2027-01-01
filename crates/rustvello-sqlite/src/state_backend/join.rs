//! Stored joins on SQLite: one row per join (the record as JSON plus its
//! state column) and one per member. Every change is one IMMEDIATE
//! transaction, so processes sharing the database file never interleave.
//!
//! Which members have ended is in their own rows, and how many have not is in that of
//! the join: the report of a member writes these two, however long the join is.

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use rusqlite::{params, Connection, OptionalExtension, Transaction};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::join::{JoinProgress, StateBackendJoin};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::{JoinId, JoinRecord, JoinState};

use crate::db::{blocking, ended, lock_err, sql_err};
use crate::page::limit;

use super::SqliteStateBackend;

/// Tables created with the rest of the schema (see `Database::initialize_schema`); their
/// indexes are in [`crate::schema`].
pub(crate) const JOIN_SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS joins (
        join_id TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        record_json TEXT NOT NULL,
        -- fixed-width RFC 3339 (microseconds, Z) so text order is time order
        created_at TEXT NOT NULL,
        -- members that were not reported yet
        unfinished INTEGER
    );
    CREATE TABLE IF NOT EXISTS join_members (
        member_id TEXT NOT NULL,
        join_id TEXT NOT NULL,
        -- 1 for a member that has ended, NULL for a step
        finished INTEGER,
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

fn read(tx: &Connection, join_id: &str) -> RustvelloResult<Option<JoinRecord>> {
    tx.query_row(
        "SELECT record_json FROM joins WHERE join_id = ?1",
        [join_id],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sql_err)?
    .map(|json| {
        let mut join = from_json(&json)?;
        join.set_finished(finished(tx, join_id)?);
        Ok(join)
    })
    .transpose()
}

/// The members that have ended. What the record says of them is as old as its last
/// change.
fn finished(tx: &Connection, join_id: &str) -> RustvelloResult<Vec<InvocationId>> {
    let mut members = tx
        .prepare_cached("SELECT member_id FROM join_members WHERE join_id = ?1 AND finished = 1")
        .map_err(sql_err)?;
    let ids = members
        .query_map([join_id], |row| {
            row.get::<_, String>(0).map(InvocationId::from_string)
        })
        .map_err(sql_err)?
        .collect::<Result<_, _>>()
        .map_err(sql_err)?;
    Ok(ids)
}

fn write(tx: &Transaction<'_>, join: &JoinRecord) -> RustvelloResult<()> {
    tx.execute(
        "UPDATE joins SET state = ?1, record_json = ?2 WHERE join_id = ?3",
        params![join.state.as_str(), to_json(join)?, join.join_id.as_str()],
    )
    .map_err(sql_err)?;
    Ok(())
}

impl SqliteStateBackend {
    /// Read-modify-write one join in an IMMEDIATE transaction. `change` returns whether
    /// it changed the record, which is stored and returned only then.
    async fn update_join<F>(
        &self,
        join_id: &JoinId,
        change: F,
    ) -> RustvelloResult<Option<JoinRecord>>
    where
        F: FnOnce(&mut JoinRecord) -> bool + Send + 'static,
    {
        let join_id = join_id.clone();
        self.db
            .write(move |tx| {
                let Some(mut join) = read(tx, join_id.as_str())? else {
                    return Ok(None);
                };
                if !change(&mut join) {
                    return Ok(None);
                }
                write(tx, &join)?;
                Ok(Some(join))
            })
            .await
    }
}

#[async_trait]
impl StateBackendJoin for SqliteStateBackend {
    async fn create_join(&self, join: &JoinRecord) -> RustvelloResult<bool> {
        let db = Arc::clone(&self.db);
        let join = join.clone();
        blocking(move || {
            let json = to_json(&join)?;
            let finished: HashSet<&InvocationId> = join.finished.iter().collect();
            let members: HashSet<&InvocationId> = join.members.iter().collect();
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            let inserted = tx
                .execute(
                    "INSERT OR IGNORE INTO joins
                         (join_id, state, record_json, created_at, unfinished)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        join.join_id.as_str(),
                        join.state.as_str(),
                        json,
                        join.created_at
                            .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                        limit(members.difference(&finished).count())
                    ],
                )
                .map_err(sql_err)?;
            if inserted == 1 {
                let mut insert = tx
                    .prepare_cached(
                        "INSERT OR IGNORE INTO join_members (member_id, join_id, finished)
                         VALUES (?1, ?2, ?3)",
                    )
                    .map_err(sql_err)?;
                for key in join.index_keys() {
                    let ended = members.contains(&key).then(|| finished.contains(&key));
                    insert
                        .execute(params![key.as_str(), join.join_id.as_str(), ended])
                        .map_err(sql_err)?;
                }
            }
            tx.commit().map_err(sql_err)?;
            Ok(inserted == 1)
        })
        .await
    }

    async fn get_join(&self, join_id: &JoinId) -> RustvelloResult<Option<JoinRecord>> {
        let db = Arc::clone(&self.db);
        let join_id = join_id.as_str().to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            read(&conn, &join_id)
        })
        .await
    }

    async fn get_member_joins(&self, member: &InvocationId) -> RustvelloResult<Vec<JoinId>> {
        self.first_member_joins(member, usize::MAX).await
    }

    async fn first_member_joins(
        &self,
        member: &InvocationId,
        limit: usize,
    ) -> RustvelloResult<Vec<JoinId>> {
        let (member, limit) = (member.as_str().to_owned(), crate::page::limit(limit));
        self.db
            .read(move |conn| {
                let mut joins = conn
                    .prepare_cached(
                        "SELECT m.join_id FROM join_members m JOIN joins j ON j.join_id = m.join_id
                         WHERE m.member_id = ?1 ORDER BY j.created_at, j.join_id LIMIT ?2",
                    )
                    .map_err(sql_err)?;
                let ids = joins
                    .query_map(rusqlite::params![member, limit], |row| {
                        row.get::<_, String>(0).map(JoinId::from_string)
                    })
                    .map_err(sql_err)?
                    .collect::<Result<_, _>>()
                    .map_err(sql_err)?;
                Ok(ids)
            })
            .await
    }

    async fn cancel_join_step(
        &self,
        join_id: &JoinId,
        step: &InvocationId,
    ) -> RustvelloResult<bool> {
        let step = step.clone();
        let cancelled = self
            .update_join(join_id, move |join| join.cancel_step(&step))
            .await?;
        Ok(cancelled.is_some())
    }

    async fn record_join_member_final(
        &self,
        join_id: &JoinId,
        member: &InvocationId,
    ) -> RustvelloResult<Option<JoinProgress>> {
        let (join_id, member) = (join_id.clone(), member.clone());
        self.db
            .write(move |tx| {
                // Not for a repeat, nor for a run that is no member.
                let first = tx
                    .prepare_cached(
                        "UPDATE join_members SET finished = 1
                         WHERE member_id = ?1 AND join_id = ?2 AND finished = 0",
                    )
                    .map_err(sql_err)?
                    .execute([member.as_str(), join_id.as_str()])
                    .map_err(sql_err)?;
                if first > 0 {
                    tx.prepare_cached(
                        "UPDATE joins SET unfinished = unfinished - 1 WHERE join_id = ?1",
                    )
                    .map_err(sql_err)?
                    .execute([join_id.as_str()])
                    .map_err(sql_err)?;
                }
                tx.prepare_cached(
                    "SELECT state IN ('waiting', 'claimed'), unfinished = 0
                     FROM joins WHERE join_id = ?1",
                )
                .map_err(sql_err)?
                .query_row([join_id.as_str()], |row| {
                    Ok(JoinProgress {
                        open: row.get(0)?,
                        all_finished: row.get(1)?,
                    })
                })
                .optional()
                .map_err(sql_err)
            })
            .await
    }

    /// Of a waiting join it looks for one member that still runs, and stops at the first.
    async fn ready_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        let limit = crate::page::limit(limit);
        self.db
            .read(move |conn| {
                let mut ready = conn
                    .prepare_cached(&format!(
                        "SELECT j.join_id FROM joins j
                         WHERE j.state IN ('waiting', 'claimed')
                           AND (j.state = 'claimed' OR NOT EXISTS (
                               SELECT 1 FROM join_members m
                               LEFT JOIN status_records s ON s.invocation_id = m.member_id
                               WHERE m.join_id = j.join_id AND m.finished = 0
                                 AND (s.status IS NULL OR s.status NOT IN ({}))))
                         ORDER BY j.created_at, j.join_id LIMIT ?1",
                        ended()
                    ))
                    .map_err(sql_err)?;
                let ids = ready
                    .query_map([limit], |row| {
                        row.get::<_, String>(0).map(JoinId::from_string)
                    })
                    .map_err(sql_err)?
                    .collect::<Result<_, _>>()
                    .map_err(sql_err)?;
                Ok(ids)
            })
            .await
    }

    async fn claim_join(
        &self,
        join_id: &JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<Option<JoinRecord>> {
        self.update_join(join_id, move |join| {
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
        let failed_member = failed_member.cloned();
        self.update_join(join_id, move |join| join.finish(state, failed_member))
            .await?;
        Ok(())
    }

    async fn get_open_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        let db = Arc::clone(&self.db);
        let limit = crate::page::limit(limit);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut stmt = conn
                .prepare_cached(
                    "SELECT join_id FROM joins WHERE state IN ('waiting', 'claimed')
                     ORDER BY created_at, join_id LIMIT ?1",
                )
                .map_err(sql_err)?;
            let rows = stmt
                .query_map([limit], |row| row.get::<_, String>(0))
                .map_err(sql_err)?;
            let ids: RustvelloResult<Vec<JoinId>> = rows
                .map(|row| row.map(JoinId::from_string).map_err(sql_err))
                .collect();
            ids
        })
        .await
    }

    async fn remove_finished_joins_of(&self, member: &InvocationId) -> RustvelloResult<usize> {
        let db = Arc::clone(&self.db);
        let member = member.as_str().to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            let finished: Vec<String> = {
                let mut stmt = tx
                    .prepare_cached(
                        "SELECT j.join_id FROM join_members m JOIN joins j ON j.join_id = m.join_id
                         WHERE m.member_id = ?1 AND j.state IN ('completed', 'failed')",
                    )
                    .map_err(sql_err)?;
                let rows = stmt
                    .query_map([&member], |row| row.get::<_, String>(0))
                    .map_err(sql_err)?;
                let ids: Result<Vec<String>, _> = rows.collect();
                ids.map_err(sql_err)?
            };
            for join_id in &finished {
                tx.execute("DELETE FROM join_members WHERE join_id = ?1", [join_id])
                    .map_err(sql_err)?;
                tx.execute("DELETE FROM joins WHERE join_id = ?1", [join_id])
                    .map_err(sql_err)?;
            }
            tx.commit().map_err(sql_err)?;
            Ok(finished.len())
        })
        .await
    }
}
