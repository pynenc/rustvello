use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio_postgres::Row;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{
    ActiveRunnerInfo, AtomicServiceExecution, OrchestratorRecovery,
};
use rustvello_core::page::{
    ActiveRunnerFilter, Order, Page, PageSize, SinceCursor, StaleRun, TurnCursor,
};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::InvocationStatus;

use super::PostgresOrchestrator;
use crate::bounded::Transaction;
use crate::db::held;
use crate::page::{limit, value, Place, Query, Value};

const SINCE: Place = Place {
    time: "s.timestamp",
    id: "i.invocation_id COLLATE \"C\"",
};

const TURN: Place = Place {
    time: "start_time",
    id: "runner_id COLLATE \"C\"",
};

/// The id of a runner as the lists sort it.
const ID: &str = "runner_id COLLATE \"C\"";

/// Turns of the atomic service that are kept.
const KEPT_TURNS: i64 = 200;

/// A length of time as the server takes it. A year is as good as for ever, and no time
/// can be too far back for the server.
pub(crate) fn seconds(time: Duration) -> f64 {
    time.as_secs_f64().min(31_536_000.0)
}

/// Runs that need a recovery, without an order, by the clock of the server. They are found
/// by the index on the status of `invocations`: few runs have one of these at a time.
pub(crate) fn stale(status: InvocationStatus, older: Duration) -> Query {
    let running = status == InvocationStatus::Running;
    let mut query = Query::new(
        "SELECT s.timestamp, i.invocation_id FROM invocations i \
         JOIN status_records s ON s.invocation_id = i.invocation_id",
    );
    if running {
        query.add(
            " LEFT JOIN runner_heartbeats h ON h.runner_id = s.runner_id",
            [],
        );
    }
    let seen = if running {
        "COALESCE(h.last_heartbeat, s.timestamp)"
    } else {
        "s.timestamp"
    };
    query.filter("i.status = ?", [value(status.to_string())]);
    query.filter(
        &format!("{seen} < clock_timestamp() - ? * interval '1 second'"),
        [value(seconds(older))],
    );
    query
}

pub(crate) fn stale_page(
    status: InvocationStatus,
    older: Duration,
    after: Option<&SinceCursor>,
    size: PageSize,
) -> Query {
    let order = Order::OldestFirst;
    let mut query = stale(status, older);
    let after = after.map(|run| (run.since, value(run.id.to_string())));
    query.between(SINCE, order, [None, None], after);
    query.page(SINCE, order, size);
    query
}

fn read_stale(row: &Row) -> StaleRun {
    StaleRun {
        since: row.get(0),
        invocation_id: InvocationId::from_string(row.get::<_, String>(1)),
    }
}

/// Runners with a sign of life within `seen_within`, without an order.
const WORKERS: &str = "SELECT runner_id, creation_time, last_heartbeat, can_run_atomic_service, \
     last_service_start, last_service_end FROM runner_heartbeats";

fn active(seen_within: Duration, can_run_atomic_service: Option<bool>) -> Query {
    let mut query = Query::new(WORKERS);
    query.filter(
        "last_heartbeat >= clock_timestamp() - ? * interval '1 second'",
        [value(seconds(seen_within))],
    );
    if let Some(can_run) = can_run_atomic_service {
        query.filter("can_run_atomic_service = ?", [value(can_run)]);
    }
    query
}

fn read_active(row: &Row) -> ActiveRunnerInfo {
    ActiveRunnerInfo {
        runner_id: RunnerId::from_string(row.get::<_, String>(0)),
        creation_time: row.get(1),
        last_heartbeat: row.get(2),
        can_run_atomic_service: row.get(3),
        last_service_start: row.get(4),
        last_service_end: row.get(5),
    }
}

fn read_turn(row: &Row) -> AtomicServiceExecution {
    AtomicServiceExecution {
        start: row.get(0),
        runner_id: row.get(1),
        end: row.get(2),
    }
}

/// Runners (`r`) that no stored run names, neither in its history nor as the one that has
/// it now. A worker is kept as long as one of its slots. `?`: [`held`].
///
/// The history is asked for "the first entry from this id on": with a plain `=` the server
/// reads the whole table when it thinks that one runner made most of it.
const UNNAMED: &str = "(SELECT n.runner_id FROM history n WHERE n.runner_id >= r.runner_id \
         ORDER BY n.runner_id LIMIT 1) IS DISTINCT FROM r.runner_id \
     AND NOT EXISTS (SELECT 1 FROM runner_contexts c WHERE c.parent_runner_id = r.runner_id) \
     AND r.runner_id <> ALL (ARRAY(\
         SELECT s.runner_id FROM invocations i \
         JOIN status_records s ON s.invocation_id = i.invocation_id \
         WHERE i.status = ANY(?) AND s.runner_id IS NOT NULL))";

/// The runners in `table` whose `time` is older, the oldest first.
pub(crate) fn forgettable(table: &str, time: &str, older: Duration, most: i64) -> Query {
    let mut query = Query::new(&format!("SELECT r.runner_id FROM {table} r"));
    query.filter(
        &format!("r.{time} < clock_timestamp() - ? * interval '1 second'"),
        [value(seconds(older))],
    );
    query.filter(UNNAMED, [value(held())]);
    if table != "runner_heartbeats" {
        query.filter(
            "NOT EXISTS (SELECT 1 FROM runner_heartbeats h WHERE h.runner_id = r.runner_id)",
            [],
        );
    }
    query.add(&format!(" ORDER BY r.{time} LIMIT ?"), [value(most)]);
    query
}

async fn forget(tx: &Transaction<'_>, candidates: &Query) -> RustvelloResult<usize> {
    let rows = tx.query(candidates.sql(), &candidates.params()).await?;
    if rows.is_empty() {
        return Ok(0);
    }
    let gone: Vec<&str> = rows.iter().map(|row| row.get(0)).collect();
    for table in ["runner_heartbeats", "runner_contexts"] {
        tx.execute(
            &format!("DELETE FROM {table} WHERE runner_id = ANY($1::text[])"),
            &[&gone],
        )
        .await?;
    }
    Ok(gone.len())
}

impl PostgresOrchestrator {}

#[async_trait]
impl OrchestratorRecovery for PostgresOrchestrator {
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
        if runner_ids.is_empty() {
            return Ok(());
        }
        // Each id once, and in one order for every caller: two that report the same
        // runners cannot deadlock.
        let mut ids: Vec<&str> = runner_ids.iter().map(RunnerId::as_str).collect();
        ids.sort_unstable();
        ids.dedup();
        let client = self.db.conn().await?;
        client
            .execute(
                "INSERT INTO runner_heartbeats
                     (runner_id, creation_time, last_heartbeat, can_run_atomic_service)
                 SELECT id, clock_timestamp(), clock_timestamp(), $2::boolean
                 FROM unnest($1::text[]) AS w(id)
                 ON CONFLICT (runner_id) DO UPDATE SET
                     last_heartbeat = EXCLUDED.last_heartbeat,
                     can_run_atomic_service = EXCLUDED.can_run_atomic_service",
                &[&ids, &can_run_atomic_service],
            )
            .await?;
        Ok(())
    }

    async fn leave(&self, runner_ids: &[RunnerId]) -> RustvelloResult<()> {
        if runner_ids.is_empty() {
            return Ok(());
        }
        let ids: Vec<&str> = runner_ids.iter().map(RunnerId::as_str).collect();
        let client = self.db.conn().await?;
        client
            .execute(
                "WITH gone AS (
                     DELETE FROM runner_heartbeats WHERE runner_id = ANY($1::text[])
                 ) DELETE FROM service_turns WHERE runner_id = ANY($1::text[])",
                &[&ids],
            )
            .await?;
        Ok(())
    }

    /// First those whose signs of life are old, then those that said goodbye or never
    /// gave one, of which only the context is left.
    async fn forget_runners(&self, older: Duration, most: usize) -> RustvelloResult<usize> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let silent = forgettable("runner_heartbeats", "last_heartbeat", older, limit(most));
        let silent = forget(&tx, &silent).await?;
        let left = limit(most.saturating_sub(silent));
        let left = forgettable("runner_contexts", "started_at", older, left);
        let left = forget(&tx, &left).await?;
        tx.commit().await?;
        Ok(silent + left)
    }

    async fn take_turn(
        &self,
        service: &str,
        runner_id: &RunnerId,
        hold: Duration,
    ) -> RustvelloResult<bool> {
        let client = self.db.conn().await?;
        let written = client
            .execute(
                "INSERT INTO service_turns (service, runner_id, held_until)
                 VALUES ($1, $2, clock_timestamp() + $3 * interval '1 second')
                 ON CONFLICT (service) DO UPDATE SET
                     runner_id = EXCLUDED.runner_id, held_until = EXCLUDED.held_until
                 WHERE service_turns.runner_id = EXCLUDED.runner_id
                    OR service_turns.held_until <= clock_timestamp()",
                &[&service, &runner_id.as_str(), &seconds(hold)],
            )
            .await?;
        Ok(written == 1)
    }

    async fn stale_runs(
        &self,
        status: InvocationStatus,
        older: Duration,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<StaleRun, SinceCursor>> {
        let rows = stale_page(status, older, after, size)
            .rows(&self.db)
            .await?;
        let runs: Vec<StaleRun> = rows.iter().map(read_stale).collect();
        Ok(Page::of(runs, size, StaleRun::cursor))
    }

    async fn list_active_runners(
        &self,
        filter: &ActiveRunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ActiveRunnerInfo, RunnerId>> {
        let mut query = active(filter.seen_within, filter.can_run_atomic_service);
        if let Some(after) = after {
            query.filter(&format!("{ID} > ?"), [value(after.to_string())]);
        }
        query.add(
            &format!(" ORDER BY {ID} LIMIT ?"),
            [value(limit(size.and_one()))],
        );
        let rows = query.rows(&self.db).await?;
        let runners: Vec<ActiveRunnerInfo> = rows.iter().map(read_active).collect();
        Ok(Page::of(runners, size, |runner| runner.runner_id.clone()))
    }

    async fn signs_of_life(
        &self,
        runner_ids: &[RunnerId],
    ) -> RustvelloResult<Vec<ActiveRunnerInfo>> {
        let ids: Vec<String> = runner_ids.iter().map(ToString::to_string).collect();
        let mut query = Query::new(WORKERS);
        query.filter("runner_id = ANY(?)", [value(ids)]);
        let rows = query.rows(&self.db).await?;
        Ok(rows.iter().map(read_active).collect())
    }

    async fn count_active_runners(&self, timeout_seconds: u64) -> RustvelloResult<Option<usize>> {
        let client = self.db.conn().await?;
        let row = client
            .query_one(
                "SELECT COUNT(*) FROM runner_heartbeats
                 WHERE last_heartbeat >= clock_timestamp() - $1 * interval '1 second'
                   AND can_run_atomic_service",
                &[&seconds(Duration::from_secs(timeout_seconds))],
            )
            .await?;
        Ok(usize::try_from(row.get::<_, i64>(0)).ok())
    }

    async fn record_atomic_service_execution(
        &self,
        runner_id: &RunnerId,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> RustvelloResult<()> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        tx.execute(
            "WITH seen AS (
                 UPDATE runner_heartbeats SET last_service_start = $2, last_service_end = $3
                 WHERE runner_id = $1
             ) INSERT INTO atomic_service_timeline (runner_id, start_time, end_time)
             VALUES ($1, $2, $3)
             ON CONFLICT (start_time, runner_id) DO UPDATE SET end_time = EXCLUDED.end_time",
            &[&runner_id.as_str(), &start, &end],
        )
        .await?;
        tx.execute(
            "DELETE FROM atomic_service_timeline WHERE id IN (
                 SELECT id FROM atomic_service_timeline
                 ORDER BY start_time DESC, runner_id COLLATE \"C\" DESC OFFSET $1)",
            &[&KEPT_TURNS],
        )
        .await?;
        tx.commit().await
    }

    async fn service_turns(
        &self,
        runner_id: Option<&RunnerId>,
        after: Option<&TurnCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<AtomicServiceExecution, TurnCursor>> {
        let mut query = turns(runner_id, after);
        query.page(TURN, Order::NewestFirst, size);
        let rows = query.rows(&self.db).await?;
        let turns: Vec<AtomicServiceExecution> = rows.iter().map(read_turn).collect();
        Ok(Page::of(turns, size, |turn| {
            TurnCursor::new(turn.start, RunnerId::from(turn.runner_id.as_str()))
        }))
    }
}

/// The turns that are kept, without an order.
fn turns(runner_id: Option<&RunnerId>, after: Option<&TurnCursor>) -> Query {
    let mut query =
        Query::new("SELECT start_time, runner_id, end_time FROM atomic_service_timeline");
    if let Some(runner_id) = runner_id {
        query.filter("runner_id = ?", [value(runner_id.to_string())]);
    }
    let after: Option<(DateTime<Utc>, Value)> =
        after.map(|turn| (turn.started, value(turn.runner.to_string())));
    query.between(TURN, Order::NewestFirst, [None, None], after);
    query
}
