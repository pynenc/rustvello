use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, Row, Transaction};

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{
    ActiveRunnerInfo, AtomicServiceExecution, OrchestratorRecovery,
};
use rustvello_core::page::{
    ActiveRunnerFilter, Order, Page, PageSize, SinceCursor, StaleRun, TurnCursor,
};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::InvocationStatus;

use crate::db::{ago, held, id_list, parse_timestamp, sql_err};
use crate::page::{get, get_time, limit, Place, Query};

use super::SqliteOrchestrator;

const SINCE: Place = Place {
    time: "s.timestamp",
    id: "i.invocation_id",
};

const TURN: Place = Place {
    time: "start_time",
    id: "runner_id",
};

/// Turns of the atomic service that are kept.
const KEPT_TURNS: i64 = 200;

/// Runs that need a recovery, without an order. They are found by the index on the
/// status of `invocations`: few runs have one of these statuses at a time.
fn stale(status: InvocationStatus, older: Duration) -> Query {
    let running = status == InvocationStatus::Running;
    let mut query = Query::new(
        "SELECT s.timestamp, i.invocation_id FROM invocations i
         CROSS JOIN status_records s ON s.invocation_id = i.invocation_id",
    );
    if running {
        query.add(" LEFT JOIN runner_heartbeats h ON h.runner_id = s.runner_id");
    }
    let seen = if running {
        "COALESCE(h.last_heartbeat, s.timestamp) < ?"
    } else {
        "s.timestamp < ?"
    };
    query.filter("i.status = ?", [status.to_string().into()]);
    query.filter(seen, [ago(older).to_rfc3339().into()]);
    query
}

fn read_stale(row: &Row<'_>) -> RustvelloResult<StaleRun> {
    Ok(StaleRun {
        since: get_time(row, 0)?,
        invocation_id: InvocationId::from_string(get::<String>(row, 1)?),
    })
}

/// Runners with a sign of life within `seen_within`, without an order.
const WORKERS: &str = "SELECT runner_id, creation_time, last_heartbeat, can_run_atomic_service,
     last_service_start, last_service_end
     FROM runner_heartbeats";

fn active(seen_within: Duration, can_run_atomic_service: Option<bool>) -> Query {
    let mut query = Query::new(WORKERS);
    // The `+` leaves the index on the id in charge: a page needs no sort then.
    query.filter(
        "+last_heartbeat >= ?",
        [ago(seen_within).to_rfc3339().into()],
    );
    if let Some(can_run) = can_run_atomic_service {
        query.filter("can_run_atomic_service = ?", [can_run.into()]);
    }
    query
}

fn read_active(row: &Row<'_>) -> RustvelloResult<ActiveRunnerInfo> {
    let service = |column| -> RustvelloResult<Option<DateTime<Utc>>> {
        let at: Option<String> = get(row, column)?;
        at.as_deref().map(parse_timestamp).transpose()
    };
    Ok(ActiveRunnerInfo {
        runner_id: RunnerId::from_string(get::<String>(row, 0)?),
        creation_time: get_time(row, 1)?,
        last_heartbeat: get_time(row, 2)?,
        can_run_atomic_service: get(row, 3)?,
        last_service_start: service(4)?,
        last_service_end: service(5)?,
    })
}

fn turns(
    conn: &Connection,
    runner_id: Option<&RunnerId>,
    after: Option<&TurnCursor>,
    size: Option<PageSize>,
) -> RustvelloResult<Vec<AtomicServiceExecution>> {
    let order = Order::NewestFirst;
    let mut query =
        Query::new("SELECT start_time, runner_id, end_time FROM atomic_service_timeline");
    if let Some(runner_id) = runner_id {
        query.filter("runner_id = ?", [runner_id.to_string().into()]);
    }
    let after = after.map(|turn| (turn.started, turn.runner.to_string().into()));
    query.between(TURN, order, [None, None], after);
    match size {
        Some(size) => query.page(TURN, order, size),
        None => query.add(" ORDER BY start_time DESC, runner_id DESC"),
    }
    query.rows(conn, |row| {
        Ok(AtomicServiceExecution {
            start: get_time(row, 0)?,
            runner_id: get(row, 1)?,
            end: get_time(row, 2)?,
        })
    })
}

/// Forgets the runners that `candidates` finds: ?1 is the time, ?2 how many.
fn forget(tx: &Transaction<'_>, candidates: &str, older: &str, most: i64) -> RustvelloResult<i64> {
    let gone = tx
        .prepare_cached(candidates)
        .map_err(sql_err)?
        .query_map(params![older, most], |row| row.get(0))
        .map_err(sql_err)?
        .collect::<Result<Vec<String>, _>>()
        .map_err(sql_err)?;
    if !gone.is_empty() {
        let ids = id_list(&gone)?;
        for table in ["runner_heartbeats", "runner_contexts"] {
            tx.execute(
                &format!(
                    "DELETE FROM {table} WHERE runner_id IN (SELECT value FROM json_each(?1))"
                ),
                [&ids],
            )
            .map_err(sql_err)?;
        }
    }
    Ok(limit(gone.len()))
}

/// Runners (`r`) that no stored run names, neither in its history nor as the one that has
/// it now. A worker is kept as long as one of its slots.
fn unnamed() -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM history n WHERE n.runner_id = r.runner_id)
         AND NOT EXISTS (SELECT 1 FROM runner_contexts c WHERE c.parent_runner_id = r.runner_id)
         AND r.runner_id NOT IN (
             SELECT s.runner_id FROM invocations i
             CROSS JOIN status_records s ON s.invocation_id = i.invocation_id
             WHERE i.status IN ({}) AND s.runner_id IS NOT NULL)",
        held()
    )
}

#[async_trait]
impl OrchestratorRecovery for SqliteOrchestrator {
    async fn register_heartbeat(
        &self,
        runner_id: &RunnerId,
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        self.register_heartbeats(std::slice::from_ref(runner_id), can_run_atomic_service)
            .await
    }

    async fn register_heartbeats(
        &self,
        runner_ids: &[RunnerId],
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        let ids = id_list(runner_ids)?;
        self.db
            .write(move |tx| {
                // `WHERE true`: else SQLite reads `ON CONFLICT` as part of the join.
                tx.prepare_cached(
                    "INSERT INTO runner_heartbeats
                         (runner_id, creation_time, last_heartbeat, can_run_atomic_service)
                     SELECT value, ?2, ?2, ?3 FROM json_each(?1) WHERE true
                     ON CONFLICT(runner_id) DO UPDATE SET
                         last_heartbeat = excluded.last_heartbeat,
                         can_run_atomic_service = excluded.can_run_atomic_service",
                )
                .map_err(sql_err)?
                .execute(params![
                    ids,
                    Utc::now().to_rfc3339(),
                    can_run_atomic_service
                ])
                .map_err(sql_err)?;
                Ok(())
            })
            .await
    }

    async fn leave(&self, runner_ids: &[RunnerId]) -> RustvelloResult<()> {
        let ids = id_list(runner_ids)?;
        self.db
            .write(move |tx| {
                for table in ["runner_heartbeats", "service_turns"] {
                    tx.execute(
                        &format!(
                            "DELETE FROM {table}
                             WHERE runner_id IN (SELECT value FROM json_each(?1))"
                        ),
                        [&ids],
                    )
                    .map_err(sql_err)?;
                }
                Ok(())
            })
            .await
    }

    /// First those whose signs of life are old, then those that said goodbye or never
    /// gave one, of which only the context is left.
    async fn forget_runners(&self, older: Duration, most: usize) -> RustvelloResult<usize> {
        let older = ago(older).to_rfc3339();
        let (most, unnamed) = (limit(most), unnamed());
        let forgotten = self
            .db
            .write(move |tx| {
                let silent = forget(
                    tx,
                    &format!(
                        "SELECT r.runner_id FROM runner_heartbeats r
                         WHERE r.last_heartbeat < ?1 AND {unnamed}
                         ORDER BY r.last_heartbeat LIMIT ?2"
                    ),
                    &older,
                    most,
                )?;
                let left = forget(
                    tx,
                    &format!(
                        "SELECT r.runner_id FROM runner_contexts r
                         WHERE r.started_at < ?1 AND {unnamed} AND NOT EXISTS (
                             SELECT 1 FROM runner_heartbeats h WHERE h.runner_id = r.runner_id)
                         ORDER BY r.started_at LIMIT ?2"
                    ),
                    &older,
                    most - silent,
                )?;
                Ok(silent + left)
            })
            .await?;
        Ok(usize::try_from(forgotten).unwrap_or(0))
    }

    async fn take_turn(
        &self,
        service: &str,
        runner_id: &RunnerId,
        hold: Duration,
    ) -> RustvelloResult<bool> {
        let (service, runner_id) = (service.to_owned(), runner_id.clone());
        let hold = i64::try_from(hold.as_micros()).unwrap_or(i64::MAX);
        self.db
            .write(move |tx| {
                let now = Utc::now().timestamp_micros();
                let written = tx
                    .prepare_cached(
                        "INSERT INTO service_turns (service, runner_id, until_us)
                         VALUES (?1, ?2, ?3)
                         ON CONFLICT(service) DO UPDATE SET
                             runner_id = excluded.runner_id, until_us = excluded.until_us
                         WHERE service_turns.runner_id = excluded.runner_id
                            OR service_turns.until_us <= ?4",
                    )
                    .map_err(sql_err)?
                    .execute(params![
                        service,
                        runner_id.as_str(),
                        now.saturating_add(hold),
                        now
                    ])
                    .map_err(sql_err)?;
                Ok(written == 1)
            })
            .await
    }

    async fn stale_runs(
        &self,
        status: InvocationStatus,
        older: Duration,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<StaleRun, SinceCursor>> {
        let order = Order::OldestFirst;
        let mut query = stale(status, older);
        let after = after.map(|run| (run.since, run.id.to_string().into()));
        query.between(SINCE, order, [None, None], after);
        query.page(SINCE, order, size);
        let rows = self.db.read(move |conn| query.rows(conn, read_stale));
        Ok(Page::of(rows.await?, size, StaleRun::cursor))
    }

    async fn list_active_runners(
        &self,
        filter: &ActiveRunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ActiveRunnerInfo, RunnerId>> {
        let mut query = active(filter.seen_within, filter.can_run_atomic_service);
        if let Some(after) = after {
            query.filter("runner_id > ?", [after.to_string().into()]);
        }
        query.add(&format!(" ORDER BY runner_id LIMIT {}", size.and_one()));
        let rows = self.db.read(move |conn| query.rows(conn, read_active));
        Ok(Page::of(rows.await?, size, |runner| {
            runner.runner_id.clone()
        }))
    }

    async fn signs_of_life(
        &self,
        runner_ids: &[RunnerId],
    ) -> RustvelloResult<Vec<ActiveRunnerInfo>> {
        let mut query = Query::new(WORKERS);
        query.filter(
            "runner_id IN (SELECT value FROM json_each(?))",
            [id_list(runner_ids)?.into()],
        );
        self.db
            .read(move |conn| query.rows(conn, read_active))
            .await
    }

    async fn count_active_runners(&self, timeout_seconds: u64) -> RustvelloResult<Option<usize>> {
        let since = ago(Duration::from_secs(timeout_seconds)).to_rfc3339();
        self.db
            .read(move |conn| {
                conn.prepare_cached(
                    "SELECT COUNT(*) FROM runner_heartbeats
                     WHERE last_heartbeat >= ?1 AND can_run_atomic_service = 1",
                )
                .map_err(sql_err)?
                .query_row([since], |row| row.get(0))
                .map(Some)
                .map_err(sql_err)
            })
            .await
    }

    async fn record_atomic_service_execution(
        &self,
        runner_id: &RunnerId,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> RustvelloResult<()> {
        let runner_id = runner_id.clone();
        let (start, end) = (start.to_rfc3339(), end.to_rfc3339());
        self.db
            .write(move |tx| {
                let turn = [start.as_str(), runner_id.as_str(), end.as_str()];
                tx.execute(
                    "INSERT OR REPLACE INTO atomic_service_timeline
                         (start_time, runner_id, end_time) VALUES (?1, ?2, ?3)",
                    turn,
                )
                .map_err(sql_err)?;
                tx.execute(
                    "UPDATE runner_heartbeats
                     SET last_service_start = ?1, last_service_end = ?3 WHERE runner_id = ?2",
                    turn,
                )
                .map_err(sql_err)?;
                tx.execute(
                    "DELETE FROM atomic_service_timeline WHERE (start_time, runner_id) <= (
                         SELECT start_time, runner_id FROM atomic_service_timeline
                         ORDER BY start_time DESC, runner_id DESC LIMIT 1 OFFSET ?1)",
                    [KEPT_TURNS],
                )
                .map_err(sql_err)?;
                Ok(())
            })
            .await
    }

    async fn service_turns(
        &self,
        runner_id: Option<&RunnerId>,
        after: Option<&TurnCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<AtomicServiceExecution, TurnCursor>> {
        let (runner_id, after) = (runner_id.cloned(), after.cloned());
        let rows = self
            .db
            .read(move |conn| turns(conn, runner_id.as_ref(), after.as_ref(), Some(size)))
            .await?;
        Ok(Page::of(rows, size, |turn| {
            TurnCursor::new(turn.start, RunnerId::from(turn.runner_id.as_str()))
        }))
    }
}

impl SqliteOrchestrator {}
