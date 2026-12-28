//! Rate limits in SQLite; the rules are in [`rustvello_core::rate`].
//!
//! Plain functions over a connection, so the publication, the broker and the
//! store share one implementation. All that write run inside a transaction that
//! holds SQLite's one write lock, so a clock read in it is read after the key is
//! locked.
//!
//! A run in the line keeps its `broker_queue` row, with `rate_key` set. Waiting
//! ones have the queue `~rate`; every queue a user can name sorts before it, so
//! `queue_name < '~rate'` finds the called ones. The not-before time of a called
//! run is its row in `broker_reservations`, as for any delayed entry: whole
//! milliseconds, rounded up, so that no run is offered before it may start.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension, Params, Row, Transaction};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::publication::PublicationRoute;
use rustvello_core::rate::{
    oldest_window_us, window_start_us, RateCall, RateKey, RateLimitPage, RateLimitQuery,
    RateLimitStore, RateLimitView, RateRequest, RateRow, RateState, RateWait,
    RATE_MAINTENANCE_BATCH, RATE_WINDOWS,
};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::rate::{RateLimit, RatePolicy};

use crate::db::{blocking, id_list, lock_err, sql_err, Database};

pub(crate) fn now_us() -> i64 {
    Utc::now().timestamp_micros()
}

fn time(us: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(us).unwrap_or(DateTime::<Utc>::MAX_UTC)
}

fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

/// The reservation that offers an entry from `due` on: at once, or rounded up.
fn due_ms(due: i64, now: i64) -> i64 {
    if due <= now {
        now.div_euclid(1000)
    } else {
        due.div_euclid(1000) + i64::from(due.rem_euclid(1000) != 0)
    }
}

/// The highest `next_at` that [`RateState::cut`] leaves alone.
fn latest(policy: RatePolicy, now: i64) -> i64 {
    RateState {
        next_at: i64::MAX,
        ..RateState::default()
    }
    .cut(policy, now)
}

/// `next_at, called, waiting`, from column `first` on.
fn read_state(row: &Row<'_>, first: usize) -> rusqlite::Result<RateState> {
    Ok(RateState {
        next_at: row.get(first)?,
        called: row.get(first + 1)?,
        waiting: row.get(first + 2)?,
    })
}

fn read_policy(limit: &str, burst: u32) -> RustvelloResult<RatePolicy> {
    limit
        .parse::<RateLimit>()
        .and_then(|limit| RatePolicy::new(limit, Some(burst)))
        .map_err(|error| RustvelloError::Serialization {
            message: format!("stored rate limit: {error}"),
        })
}

fn read_key(task: &str, key: String) -> RustvelloResult<RateKey> {
    let task = task
        .parse::<TaskId>()
        .map_err(|error| RustvelloError::Serialization {
            message: format!("task id {task} of a rate limit: {error}"),
        })?;
    Ok(RateKey::new(task, key))
}

fn json<T: serde::Serialize>(value: &T) -> RustvelloResult<String> {
    serde_json::to_string(value).map_err(|error| RustvelloError::Serialization {
        message: error.to_string(),
    })
}

// ---------------------------------------------------------------------------
// The key's row
// ---------------------------------------------------------------------------

/// [`RateState::decide`] and the start in one statement; `None` is a refusal,
/// which changes nothing.
pub(super) fn spend(
    conn: &Connection,
    task: &str,
    request: &RateRequest,
    called: bool,
    now: i64,
) -> RustvelloResult<Option<RateState>> {
    let policy = request.policy;
    conn.prepare_cached(
        "INSERT INTO rate_limits AS r
             (task_id, rate_key, label, rate_limit, burst, next_at, called, waiting)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6 + ?7, 0, 0)
         ON CONFLICT (task_id, rate_key) DO UPDATE SET
             rate_limit = excluded.rate_limit,
             burst = excluded.burst,
             next_at = MAX(MIN(r.next_at, ?8), ?6) + ?7,
             called = MAX(r.called - ?9, 0)
         WHERE ?6 >= MIN(r.next_at, ?8) - (?5 - 1) * ?7
           AND (?9 = 1 OR r.called + r.waiting = 0)
         RETURNING next_at, called, waiting",
    )
    .map_err(sql_err)?
    .query_row(
        params![
            task,
            request.key.key,
            request.label,
            policy.limit().to_string(),
            policy.burst(),
            now,
            policy.gap_us(),
            latest(policy, now),
            i64::from(called),
        ],
        |row| read_state(row, 0),
    )
    .optional()
    .map_err(sql_err)
}

enum Counters {
    /// This many runs join, as waiting ones.
    Join(u64),
    /// Counted again.
    Set { called: u32, waiting: u64 },
}

/// Write the limit, the cut `next_at` and the counters; returns what is stored.
fn store(
    conn: &Connection,
    task: &str,
    key: &str,
    label: &str,
    policy: RatePolicy,
    counters: Counters,
    now: i64,
) -> RustvelloResult<RateState> {
    let (change, called, waiting) = match counters {
        Counters::Join(joined) => ("waiting = r.waiting + excluded.waiting", 0, joined),
        Counters::Set { called, waiting } => (
            "called = excluded.called, waiting = excluded.waiting",
            called,
            waiting,
        ),
    };
    conn.prepare_cached(&format!(
        "INSERT INTO rate_limits AS r
             (task_id, rate_key, label, rate_limit, burst, next_at, called, waiting)
         VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6, ?7)
         ON CONFLICT (task_id, rate_key) DO UPDATE SET
             rate_limit = excluded.rate_limit,
             burst = excluded.burst,
             next_at = MIN(r.next_at, ?8),
             {change}
         RETURNING next_at, called, waiting"
    ))
    .map_err(sql_err)?
    .query_row(
        params![
            task,
            key,
            label,
            policy.limit().to_string(),
            policy.burst(),
            called,
            waiting,
            latest(policy, now),
        ],
        |row| read_state(row, 0),
    )
    .map_err(sql_err)
}

/// Count a start in its period, for the monitor.
pub(crate) fn count_start(
    conn: &Connection,
    task: &str,
    request: &RateRequest,
    now: i64,
) -> RustvelloResult<()> {
    let window = window_start_us(request.policy, now);
    let kept = (RATE_WINDOWS as i64 + 1) * request.policy.window_us();
    conn.prepare_cached(
        "INSERT INTO rate_starts (task_id, rate_key, window_at, starts, expires_at)
         VALUES (?1, ?2, ?3, 1, ?4)
         ON CONFLICT (task_id, rate_key, window_at) DO UPDATE SET starts = starts + 1",
    )
    .map_err(sql_err)?
    .execute(params![task, request.key.key, window, window + kept])
    .map_err(sql_err)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// The line
// ---------------------------------------------------------------------------

/// Set the not-before times `(queue entry, due)` of called runs.
fn set_due(conn: &Connection, calls: &[(i64, i64)], now: i64) -> RustvelloResult<()> {
    let rows: Vec<(i64, i64)> = calls
        .iter()
        .map(|(entry, due)| (*entry, due_ms(*due, now)))
        .collect();
    // `WHERE true` tells the parser that `ON CONFLICT` is no join condition.
    conn.prepare_cached(
        "INSERT INTO broker_reservations (queue_id, expires_at_ms)
         SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]')
         FROM json_each(?1) WHERE true
         ON CONFLICT (queue_id) DO UPDATE SET expires_at_ms = excluded.expires_at_ms",
    )
    .map_err(sql_err)?
    .execute([json(&rows)?])
    .map_err(sql_err)?;
    Ok(())
}

/// Call the next waiting runs of a key whose row holds `state`. Returns them as
/// `(queue entry, due)`. Three statements, or none when nothing is to be called.
pub(crate) fn call_next(
    conn: &Connection,
    task: &str,
    key: &str,
    policy: RatePolicy,
    state: RateState,
    now: i64,
) -> RustvelloResult<Vec<(i64, i64)>> {
    let due = state.next_calls(policy, now);
    if due.is_empty() {
        return Ok(Vec::new());
    }
    let mut called = conn
        .prepare_cached(
            "UPDATE broker_queue SET queue_name = rate_queue WHERE id IN (
                 SELECT id FROM broker_queue INDEXED BY idx_broker_queue_rate
                 WHERE task_id = ?1 AND rate_key = ?2 AND queue_name = '~rate'
                 ORDER BY priority DESC, id LIMIT ?3)
             RETURNING id, priority",
        )
        .map_err(sql_err)?
        .query_map(params![task, key, due.len()], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?))
        })
        .map_err(sql_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql_err)?;
    // RETURNING has no order.
    called.sort_by(|(left_id, left), (right_id, right)| {
        right
            .partial_cmp(left)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(left_id.cmp(right_id))
    });
    let calls: Vec<(i64, i64)> = called
        .iter()
        .map(|(entry, _)| *entry)
        .zip(due.iter().copied())
        .collect();
    set_due(conn, &calls, now)?;
    // Fewer than counted: the rest left without this version noticing.
    conn.prepare_cached(
        "UPDATE rate_limits SET called = called + ?3,
             waiting = CASE WHEN ?4 THEN waiting - ?3 ELSE 0 END
         WHERE task_id = ?1 AND rate_key = ?2",
    )
    .map_err(sql_err)?
    .execute(params![task, key, calls.len(), calls.len() == due.len()])
    .map_err(sql_err)?;
    Ok(calls)
}

/// Queue a run as waiting; [`join`] then counts it.
pub(crate) fn enqueue(
    conn: &Connection,
    invocation_id: &str,
    task: &str,
    key: &str,
    route: &PublicationRoute,
    now: i64,
) -> RustvelloResult<i64> {
    conn.prepare_cached(
        "INSERT INTO broker_queue
             (invocation_id, task_id, queue_name, priority, rate_key, rate_queue, rate_since)
         VALUES (?1, ?2, '~rate', ?3, ?4, ?5, ?6)",
    )
    .map_err(sql_err)?
    .execute(params![
        invocation_id,
        task,
        route.priority,
        key,
        route.queue,
        now
    ])
    .map_err(sql_err)?;
    Ok(conn.last_insert_rowid())
}

/// Count `joined` runs, already queued as waiting, and call the next ones.
/// Returns the new state and the calls.
pub(crate) fn join(
    conn: &Connection,
    task: &str,
    request: &RateRequest,
    joined: u64,
    now: i64,
) -> RustvelloResult<(RateState, Vec<(i64, i64)>)> {
    let (key, policy) = (&request.key.key, request.policy);
    let counters = Counters::Join(joined);
    let state = store(conn, task, key, &request.label, policy, counters, now)?;
    let calls = call_next(conn, task, key, policy, state, now)?;
    Ok((state, calls))
}

/// Delete the queue entries that match `filter`. Those that were in a line leave
/// it, and the next runs are called. The deleted rows tell, so work without a
/// rate limit costs only the `DELETE`.
pub(crate) fn remove_entries(
    conn: &Connection,
    filter: &str,
    values: impl Params,
) -> RustvelloResult<()> {
    let mut left: BTreeMap<(String, String), (u32, u64)> = BTreeMap::new();
    {
        let mut statement = conn
            .prepare_cached(&format!(
                "DELETE FROM broker_queue WHERE {filter}
                 RETURNING rate_key, task_id, queue_name = '~rate'"
            ))
            .map_err(sql_err)?;
        let mut rows = statement.query(values).map_err(sql_err)?;
        while let Some(row) = rows.next().map_err(sql_err)? {
            let Some(key) = row.get::<_, Option<String>>(0).map_err(sql_err)? else {
                continue;
            };
            let task = row.get(1).map_err(sql_err)?;
            let (called, waiting) = left.entry((task, key)).or_default();
            if row.get::<_, bool>(2).map_err(sql_err)? {
                *waiting += 1;
            } else {
                *called += 1;
            }
        }
    }
    for ((task, key), (called, waiting)) in left {
        leave(conn, &task, &key, called, waiting)?;
    }
    Ok(())
}

/// Lower the counters of a key by runs that left, and call the next ones.
fn leave(
    conn: &Connection,
    task: &str,
    key: &str,
    called: u32,
    waiting: u64,
) -> RustvelloResult<()> {
    let row = conn
        .prepare_cached(
            "UPDATE rate_limits SET called = MAX(called - ?3, 0), waiting = MAX(waiting - ?4, 0)
             WHERE task_id = ?1 AND rate_key = ?2
             RETURNING next_at, called, waiting, rate_limit, burst",
        )
        .map_err(sql_err)?
        .query_row(params![task, key, called, waiting], |row| {
            Ok((
                read_state(row, 0)?,
                row.get::<_, String>(3)?,
                row.get::<_, u32>(4)?,
            ))
        })
        .optional()
        .map_err(sql_err)?;
    if let Some((state, limit, burst)) = row {
        call_next(
            conn,
            task,
            key,
            read_policy(&limit, burst)?,
            state,
            now_us(),
        )?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// A claim
// ---------------------------------------------------------------------------

/// A queue entry of the run that is being claimed.
pub(crate) struct Entry {
    pub id: i64,
    line: Option<Place>,
}

struct Place {
    key: String,
    waiting: bool,
    since: i64,
}

/// The queue entries of a run: one, unless something queued it twice.
pub(crate) fn entries(conn: &Connection, invocation_id: &str) -> RustvelloResult<Vec<Entry>> {
    conn.prepare_cached(
        "SELECT id, rate_key, queue_name = '~rate', rate_since
         FROM broker_queue WHERE invocation_id = ?1",
    )
    .map_err(sql_err)?
    .query_map([invocation_id], |row| {
        let line = match row.get::<_, Option<String>>(1)? {
            Some(key) => Some(Place {
                key,
                waiting: row.get(2)?,
                since: row.get(3)?,
            }),
            None => None,
        };
        Ok(Entry {
            id: row.get(0)?,
            line,
        })
    })
    .map_err(sql_err)?
    .collect::<Result<_, _>>()
    .map_err(sql_err)
}

pub(crate) enum Attempt {
    /// The start is spent. The caller deletes the entry, counts the start, and
    /// calls the next runs from `state`.
    Start {
        state: RateState,
        /// When the run joined the line, if it was in it.
        since: Option<DateTime<Utc>>,
    },
    /// The run is in the line, and the next runs are called.
    Wait { due: Option<DateTime<Utc>> },
}

/// Spend a start for a run with these queue `entries`, or put it in the line.
pub(crate) fn attempt(
    conn: &Connection,
    invocation_id: &str,
    entries: Vec<Entry>,
    request: &RateRequest,
    now: i64,
) -> RustvelloResult<Attempt> {
    let task = request.key.task_id.to_string();
    let twice = entries.len() > 1;
    let own = entries
        .into_iter()
        .reduce(|kept, next| match (&kept.line, &next.line) {
            (None, Some(_)) => next,
            _ => kept,
        });
    if let (true, Some(own)) = (twice, &own) {
        remove_entries(
            conn,
            "invocation_id = ?1 AND id <> ?2",
            params![invocation_id, own.id],
        )?;
    }
    let (mut own, line) = match own {
        Some(Entry { id, line }) => (Some(id), line),
        None => (None, None),
    };
    let since = match line {
        Some(line) if line.key == request.key.key => {
            if line.waiting {
                return Ok(Attempt::Wait { due: None });
            }
            Some(time(line.since))
        }
        // The task's key changed since it joined: out of the old line.
        Some(_) => {
            own = Some(requeue(conn, invocation_id)?);
            None
        }
        None => None,
    };
    let called = since.is_some();
    if let Some(state) = spend(conn, &task, request, called, now)? {
        return Ok(Attempt::Start { state, since });
    }
    let entry = match own {
        Some(entry) if called => entry,
        Some(entry) => {
            conn.prepare_cached(
                "UPDATE broker_queue SET rate_queue = queue_name, queue_name = '~rate',
                     rate_key = ?2, rate_since = ?3
                 WHERE id = ?1",
            )
            .map_err(sql_err)?
            .execute(params![entry, request.key.key, now])
            .map_err(sql_err)?;
            entry
        }
        None => enqueue(
            conn,
            invocation_id,
            &task,
            &request.key.key,
            &request.route,
            now,
        )?,
    };
    let (state, calls) = join(conn, &task, request, u64::from(!called), now)?;
    let due = if called {
        let due = state.due(request.policy, now, 0);
        set_due(conn, &[(entry, due)], now)?;
        Some(due)
    } else {
        calls
            .iter()
            .find(|(called, _)| *called == entry)
            .map(|(_, due)| *due)
    };
    Ok(Attempt::Wait { due: due.map(time) })
}

/// Replace the entry of a run by one outside every line.
fn requeue(conn: &Connection, invocation_id: &str) -> RustvelloResult<i64> {
    let copied = conn
        .prepare_cached(
            "INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority)
             SELECT invocation_id, task_id, rate_queue, priority
             FROM broker_queue WHERE invocation_id = ?1
             RETURNING id",
        )
        .map_err(sql_err)?
        .query_row([invocation_id], |row| row.get(0))
        .map_err(sql_err)?;
    remove_entries(
        conn,
        "invocation_id = ?1 AND id <> ?2",
        params![invocation_id, copied],
    )?;
    Ok(copied)
}

// ---------------------------------------------------------------------------
// The store
// ---------------------------------------------------------------------------

/// Everything outside the claim. The publication takes the starts and keeps the
/// line, so the first three methods of the port stay unsupported.
pub(crate) struct SqliteRateLimits {
    db: Arc<Database>,
}

/// Columns of a [`RateRow`], in the order of [`read_row`].
const ROW: &str = "task_id, rate_key, label, rate_limit, burst, next_at, called, waiting";

struct StoredRow {
    task: String,
    key: String,
    label: String,
    limit: String,
    burst: u32,
    state: RateState,
}

fn read_row(row: &Row<'_>) -> rusqlite::Result<StoredRow> {
    Ok(StoredRow {
        task: row.get(0)?,
        key: row.get(1)?,
        label: row.get(2)?,
        limit: row.get(3)?,
        burst: row.get(4)?,
        state: read_state(row, 5)?,
    })
}

impl StoredRow {
    fn decode(self) -> RustvelloResult<RateRow> {
        Ok(RateRow {
            key: read_key(&self.task, self.key)?,
            label: self.label,
            policy: read_policy(&self.limit, self.burst)?,
            state: self.state,
            counted: Vec::new(),
        })
    }
}

fn sql_limit(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

impl SqliteRateLimits {
    pub(crate) fn new(db: Arc<Database>) -> Self {
        Self { db }
    }

    /// One write transaction; `work` gets the time read inside it.
    async fn write<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Transaction<'_>, i64) -> RustvelloResult<T> + Send + 'static,
    ) -> RustvelloResult<T> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Immediate)
                .map_err(sql_err)?;
            let done = work(&tx, now_us())?;
            tx.commit().map_err(sql_err)?;
            Ok(done)
        })
        .await
    }

    async fn read<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Connection) -> RustvelloResult<T> + Send + 'static,
    ) -> RustvelloResult<T> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            work(&conn)
        })
        .await
    }
}

/// Drop runs that ended from the front of a line, the part that is called next.
/// The rest of a long line is not read; a later repair gets to it.
fn drop_ended(conn: &Connection, task: &str, key: &str) -> RustvelloResult<()> {
    conn.prepare_cached(
        "DELETE FROM broker_queue WHERE id IN (
             SELECT q.id FROM (
                 SELECT id, invocation_id FROM (
                     SELECT id, invocation_id FROM broker_queue INDEXED BY idx_broker_queue_rate
                     WHERE task_id = ?1 AND rate_key = ?2 AND queue_name = '~rate'
                     ORDER BY priority DESC, id LIMIT ?3)
                 UNION ALL
                 SELECT id, invocation_id FROM broker_queue INDEXED BY idx_broker_queue_rate
                 WHERE task_id = ?1 AND rate_key = ?2 AND queue_name < '~rate') q
             LEFT JOIN status_records s ON s.invocation_id = q.invocation_id
             WHERE s.status IS NULL OR s.status NOT IN ('REGISTERED', 'RETRY', 'REROUTED'))",
    )
    .map_err(sql_err)?
    .execute(params![task, key, sql_limit(RATE_MAINTENANCE_BATCH)])
    .map_err(sql_err)?;
    Ok(())
}

/// The called and the waiting runs of a key, from its queue entries.
fn count_line(conn: &Connection, task: &str, key: &str) -> RustvelloResult<(u32, u64)> {
    conn.prepare_cached(
        "SELECT COUNT(*) FILTER (WHERE queue_name <> '~rate'),
                COUNT(*) FILTER (WHERE queue_name = '~rate')
         FROM broker_queue INDEXED BY idx_broker_queue_rate
         WHERE task_id = ?1 AND rate_key = ?2",
    )
    .map_err(sql_err)?
    .query_row([task, key], |row| Ok((row.get(0)?, row.get(1)?)))
    .map_err(sql_err)
}

/// Bring forward called runs that are due later than their place in the line. A
/// run a worker was just offered, and has not claimed yet, looks the same and
/// can be offered twice; its status lets only one claim win.
fn bring_forward(
    conn: &Connection,
    task: &str,
    key: &str,
    policy: RatePolicy,
    state: RateState,
    now: i64,
) -> RustvelloResult<()> {
    let called = conn
        .prepare_cached(
            "SELECT q.id, r.expires_at_ms
             FROM broker_queue q INDEXED BY idx_broker_queue_rate
             LEFT JOIN broker_reservations r ON r.queue_id = q.id
             WHERE q.task_id = ?1 AND q.rate_key = ?2 AND q.queue_name < '~rate'
             ORDER BY q.priority DESC, q.id",
        )
        .map_err(sql_err)?
        .query_map([task, key], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?))
        })
        .map_err(sql_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql_err)?;
    let late: Vec<(i64, i64)> = (0..)
        .zip(called)
        .filter_map(|(ahead, (entry, expires))| {
            let due = state.due(policy, now, ahead);
            (expires? > due_ms(due, now)).then_some((entry, due))
        })
        .collect();
    if late.is_empty() {
        return Ok(());
    }
    set_due(conn, &late, now)
}

/// Send runs of a task that has no limit any more back to their queues, due now.
fn dissolve(conn: &Connection, task: &str, key: &str) -> RustvelloResult<()> {
    let freed = conn
        .prepare_cached(
            "UPDATE broker_queue
             SET queue_name = rate_queue, rate_key = NULL, rate_queue = NULL, rate_since = NULL
             WHERE id IN (
                 SELECT id FROM broker_queue INDEXED BY idx_broker_queue_rate
                 WHERE task_id = ?1 AND rate_key = ?2
                 ORDER BY queue_name, priority DESC, id LIMIT ?3)
             RETURNING id",
        )
        .map_err(sql_err)?
        .query_map(
            params![task, key, sql_limit(RATE_MAINTENANCE_BATCH)],
            |row| row.get(0),
        )
        .map_err(sql_err)?
        .collect::<Result<Vec<i64>, _>>()
        .map_err(sql_err)?;
    conn.prepare_cached(
        "DELETE FROM broker_reservations WHERE queue_id IN (SELECT value FROM json_each(?1))",
    )
    .map_err(sql_err)?
    .execute([json(&freed)?])
    .map_err(sql_err)?;
    let (called, waiting) = count_line(conn, task, key)?;
    conn.prepare_cached(
        "UPDATE rate_limits SET called = ?3, waiting = ?4 WHERE task_id = ?1 AND rate_key = ?2",
    )
    .map_err(sql_err)?
    .execute(params![task, key, called, waiting])
    .map_err(sql_err)?;
    Ok(())
}

#[async_trait]
impl RateLimitStore for SqliteRateLimits {
    async fn lines(&self, after: Option<&RateKey>, limit: usize) -> RustvelloResult<Vec<RateKey>> {
        // No task id is empty, so this pair comes before every key.
        let (task, key) = after.map_or_else(Default::default, |after| {
            (after.task_id.to_string(), after.key.clone())
        });
        self.read(move |conn| {
            conn.prepare_cached(
                "SELECT task_id, rate_key FROM rate_limits INDEXED BY idx_rate_limits_line
                 WHERE called + waiting > 0 AND (task_id, rate_key) > (?1, ?2)
                 ORDER BY task_id, rate_key LIMIT ?3",
            )
            .map_err(sql_err)?
            .query_map(params![task, key, sql_limit(limit)], |row| {
                Ok((row.get::<_, String>(0)?, row.get(1)?))
            })
            .map_err(sql_err)?
            .map(|row| {
                let (task, key) = row.map_err(sql_err)?;
                read_key(&task, key)
            })
            .collect()
        })
        .await
    }

    async fn repair_line(
        &self,
        key: &RateKey,
        policy: Option<RatePolicy>,
    ) -> RustvelloResult<Vec<RateCall>> {
        let (task, key) = (key.task_id.to_string(), key.key.clone());
        self.write(move |tx, now| {
            let Some(policy) = policy else {
                dissolve(tx, &task, &key)?;
                return Ok(Vec::new());
            };
            drop_ended(tx, &task, &key)?;
            let (called, waiting) = count_line(tx, &task, &key)?;
            let counters = Counters::Set { called, waiting };
            let state = store(tx, &task, &key, "", policy, counters, now)?;
            if state.called > 0 {
                bring_forward(tx, &task, &key, policy, state, now)?;
            }
            call_next(tx, &task, &key, policy, state, now)?;
            Ok(Vec::new())
        })
        .await
    }

    async fn forget_idle(&self, idle: Duration, limit: usize) -> RustvelloResult<usize> {
        self.write(move |tx, now| {
            let limit = sql_limit(limit);
            let keys = tx
                .execute(
                    "DELETE FROM rate_limits WHERE (task_id, rate_key) IN (
                         SELECT task_id, rate_key
                         FROM rate_limits INDEXED BY idx_rate_limits_idle
                         WHERE called + waiting = 0 AND next_at <= ?1 LIMIT ?2)",
                    params![now.saturating_sub(micros(idle)), limit],
                )
                .map_err(sql_err)?;
            let starts = tx
                .execute(
                    "DELETE FROM rate_starts WHERE (task_id, rate_key, window_at) IN (
                         SELECT task_id, rate_key, window_at FROM rate_starts
                         WHERE expires_at <= ?1 LIMIT ?2)",
                    params![now, limit],
                )
                .map_err(sql_err)?;
            Ok(keys + starts)
        })
        .await
    }

    async fn list_rate_limits(&self, query: &RateLimitQuery) -> RustvelloResult<RateLimitPage> {
        let query = query.clone();
        self.read(move |conn| {
            let size = query.page_size();
            let task = query.task_id.as_ref().map(ToString::to_string);
            let filter = if task.is_some() {
                "task_id = ?1"
            } else {
                "?1 IS NULL"
            };
            let mut rows = conn
                .prepare_cached(&format!(
                    "SELECT {ROW} FROM rate_limits WHERE {filter}
                     ORDER BY called + waiting DESC, task_id, rate_key LIMIT ?2 OFFSET ?3"
                ))
                .map_err(sql_err)?
                .query_map(
                    params![task, sql_limit(size + 1), sql_limit(query.offset)],
                    read_row,
                )
                .map_err(sql_err)?
                .map(|row| row.map_err(sql_err)?.decode())
                .collect::<RustvelloResult<Vec<_>>>()?;
            let now = now_us();
            count_current(conn, &mut rows, now)?;
            let views = rows
                .into_iter()
                .map(|row| RateLimitView::new(row, now, false))
                .collect();
            Ok(RateLimitPage::new(views, size))
        })
        .await
    }

    async fn get_rate_limit(&self, key: &RateKey) -> RustvelloResult<Option<RateLimitView>> {
        let (task, key) = (key.task_id.to_string(), key.key.clone());
        self.read(move |conn| {
            let row = conn
                .prepare_cached(&format!(
                    "SELECT {ROW} FROM rate_limits WHERE task_id = ?1 AND rate_key = ?2"
                ))
                .map_err(sql_err)?
                .query_row([&task, &key], read_row)
                .optional()
                .map_err(sql_err)?;
            let Some(row) = row else {
                return Ok(None);
            };
            let mut row = row.decode()?;
            let now = now_us();
            row.counted = conn
                .prepare_cached(
                    "SELECT window_at, starts FROM rate_starts
                     WHERE task_id = ?1 AND rate_key = ?2 AND window_at >= ?3",
                )
                .map_err(sql_err)?
                .query_map(
                    params![task, key, oldest_window_us(row.policy, now)],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(sql_err)?
                .collect::<Result<_, _>>()
                .map_err(sql_err)?;
            Ok(Some(RateLimitView::new(row, now, true)))
        })
        .await
    }

    async fn rate_waits(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<RateWait>> {
        let ids = id_list(ids)?;
        self.read(move |conn| {
            let mut statement = conn
                .prepare_cached(
                    // CROSS JOIN fixes the order: the ids first.
                    "SELECT q.invocation_id, q.task_id, q.rate_key, q.rate_since,
                            q.queue_name = '~rate', r.expires_at_ms, l.rate_limit, l.burst,
                            l.label
                     FROM json_each(?1) w
                     CROSS JOIN broker_queue q ON q.invocation_id = w.value
                     JOIN rate_limits l ON l.task_id = q.task_id AND l.rate_key = q.rate_key
                     LEFT JOIN broker_reservations r ON r.queue_id = q.id",
                )
                .map_err(sql_err)?;
            let mut rows = statement.query([ids]).map_err(sql_err)?;
            let mut waits = Vec::new();
            while let Some(row) = rows.next().map_err(sql_err)? {
                waits.push(read_wait(row)?);
            }
            Ok(waits)
        })
        .await
    }

    async fn waiting_by_task(&self, limit: usize) -> RustvelloResult<Vec<(TaskId, u64)>> {
        self.read(move |conn| {
            conn.prepare_cached(
                "SELECT task_id, SUM(called + waiting) AS line
                 FROM rate_limits INDEXED BY idx_rate_limits_line
                 WHERE called + waiting > 0
                 GROUP BY task_id ORDER BY line DESC, task_id LIMIT ?1",
            )
            .map_err(sql_err)?
            .query_map([sql_limit(limit)], |row| {
                Ok((row.get::<_, String>(0)?, row.get(1)?))
            })
            .map_err(sql_err)?
            .map(|row| {
                let (task, line) = row.map_err(sql_err)?;
                Ok((read_key(&task, String::new())?.task_id, line))
            })
            .collect()
        })
        .await
    }

    async fn age_for_testing(&self, key: &RateKey, by: Duration) -> RustvelloResult<()> {
        let (task, key) = (key.task_id.to_string(), key.key.clone());
        let by = micros(by);
        self.write(move |tx, _| {
            tx.execute(
                "UPDATE rate_limits SET next_at = next_at - ?3
                 WHERE task_id = ?1 AND rate_key = ?2",
                params![task, key, by],
            )
            .map_err(sql_err)?;
            tx.execute(
                "UPDATE broker_reservations SET expires_at_ms = expires_at_ms - ?3
                 WHERE queue_id IN (
                     SELECT id FROM broker_queue WHERE task_id = ?1 AND rate_key = ?2)",
                // One more undoes the rounding up: aged by its gap, a run is due.
                params![task, key, by / 1000 + 1],
            )
            .map_err(sql_err)?;
            tx.execute(
                "UPDATE broker_queue SET rate_since = rate_since - ?3
                 WHERE task_id = ?1 AND rate_key = ?2",
                params![task, key, by],
            )
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }
}

/// Fill in the starts of the current period of each row, with one statement.
fn count_current(conn: &Connection, rows: &mut [RateRow], now: i64) -> RustvelloResult<()> {
    let windows: Vec<(String, &str, i64)> = rows
        .iter()
        .map(|row| {
            let window = window_start_us(row.policy, now);
            (row.key.task_id.to_string(), row.key.key.as_str(), window)
        })
        .collect();
    let counted = conn
        .prepare_cached(
            "SELECT w.key, SUM(s.starts) FROM json_each(?1) w
             CROSS JOIN rate_starts s
                 ON s.task_id = json_extract(w.value, '$[0]')
                AND s.rate_key = json_extract(w.value, '$[1]')
                AND s.window_at >= json_extract(w.value, '$[2]')
             GROUP BY w.key",
        )
        .map_err(sql_err)?
        .query_map([json(&windows)?], |row| {
            Ok((row.get::<_, usize>(0)?, row.get(1)?))
        })
        .map_err(sql_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql_err)?;
    for (index, starts) in counted {
        let row = &mut rows[index];
        row.counted = vec![(window_start_us(row.policy, now), starts)];
    }
    Ok(())
}

fn read_wait(row: &Row<'_>) -> RustvelloResult<RateWait> {
    let task: String = row.get(1).map_err(sql_err)?;
    let limit: String = row.get(6).map_err(sql_err)?;
    let waiting: bool = row.get(4).map_err(sql_err)?;
    let due: Option<i64> = row.get(5).map_err(sql_err)?;
    let id: String = row.get(0).map_err(sql_err)?;
    Ok(RateWait::new(
        InvocationId::from_string(id),
        read_key(&task, row.get(2).map_err(sql_err)?)?,
        read_policy(&limit, row.get(7).map_err(sql_err)?)?,
        time(row.get(3).map_err(sql_err)?),
        due.filter(|_| !waiting)
            .map(|ms| time(ms.saturating_mul(1000))),
    )
    .with_label(row.get::<_, String>(8).map_err(sql_err)?))
}
