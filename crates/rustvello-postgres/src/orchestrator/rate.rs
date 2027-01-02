//! Rate limits in PostgreSQL; the rules are in [`rustvello_core::rate`].
//!
//! Plain functions over a connection or a transaction, so the publication, the
//! submission, the broker and the store share one implementation.
//!
//! A run in the line keeps its `broker_queue` row, with `rate_key` set. A waiting
//! one has the queue `~rate`; a called one is in its real queue, and
//! `reserved_until` is its not-before time, NULL when a claim found it due.
//!
//! # Lock order
//!
//! Every transaction that touches a line takes its locks in this order, so that
//! submitting, claiming, cancelling and finishing the runs of one key wait for
//! each other but never deadlock:
//!
//! 1. advisory locks of a submission ID or a route;
//! 2. status rows, and what else the change needs (admission, parked runs);
//! 3. the run's own queue entry;
//! 4. rows of `rate_limits`, the last locks that can block: each once, several in
//!    the byte order of `(task_id, rate_key)`;
//! 5. queue entries of other runs, only with `SKIP LOCKED`: who holds one is
//!    leaving the line, and calls the next run itself. So nobody may lock a
//!    waiting entry and leave it in the line.
//!
//! That is why a change collects the lines it leaves in [`Leaving`] and settles
//! them right before its commit.
//!
//! # Time
//!
//! Integers in microseconds on the server's clock. Writes read the clock after
//! the key is locked: `clock_timestamp()` inside `SET`, or in a later statement.
//! A statement sees what was committed when it began, so the next runs are always
//! looked up in a statement after the one that locked the key.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::error::{status_machine_error_to_rustvello, RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{claim_refused, require_not_started};
use rustvello_core::rate::{
    RateCall, RateKey, RateLimitPage, RateLimitQuery, RateLimitStore, RateLimitView, RateRequest,
    RateRow, RateState, RateWait, RatedClaim, RATE_MAINTENANCE_BATCH, RATE_WINDOWS,
};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::rate::{RateLimit, RatePolicy};
use rustvello_proto::status::{status_record_transition, InvocationStatus, InvocationStatusRecord};
use tokio_postgres::{types::ToSql, Row};

use crate::bounded::{Client, Step, Transaction};
use crate::db::Database;
use crate::failpoints::boundary;
use crate::publication::{read_record, CURRENT};
use crate::submission::{finish, roll_back};

type Param<'a> = &'a (dyn ToSql + Sync);

/// The clock when the expression runs. Selected `FROM (SELECT ..) c` it is read
/// once, because the planner never merges a subquery with a volatile function.
macro_rules! clock_us {
    () => {
        "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint"
    };
}

/// The start of the statement: for reads, and for conditions on an index.
macro_rules! now_us {
    () => {
        "(EXTRACT(EPOCH FROM now()) * 1000000)::bigint"
    };
}

/// Microseconds as a timestamp.
macro_rules! timestamp {
    ($us:literal) => {
        concat!("(to_timestamp(0) + (", $us, ") * interval '1 microsecond')")
    };
}

fn time(us: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(us).unwrap_or(DateTime::<Utc>::MAX_UTC)
}

fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

fn sql_limit(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

fn invalid_row(error: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("stored rate limit: {error}"),
    }
}

fn read_policy(limit: &str, burst: i32) -> RustvelloResult<RatePolicy> {
    let limit: RateLimit = limit.parse().map_err(invalid_row)?;
    RatePolicy::new(limit, u32::try_from(burst).ok()).map_err(invalid_row)
}

fn read_task(task: &str) -> RustvelloResult<TaskId> {
    task.parse().map_err(invalid_row)
}

// ---------------------------------------------------------------------------
// The line
// ---------------------------------------------------------------------------

/// Count runs that join, already queued as waiting, and store the limit and the
/// cut `next_at`. Locks the keys in the order of the arrays.
pub(crate) const JOIN: &str = concat!(
    "INSERT INTO rate_limits AS r \
       (task_id,rate_key,label,rate_limit,burst,gap_us,window_us,next_at,called,waiting) \
     SELECT t,k,l,p,b,g,w,0,0,n FROM unnest($1::text[],$2::text[],$3::text[],$4::text[],\
       $5::int[],$6::bigint[],$7::bigint[],$8::bigint[]) WITH ORDINALITY AS j(t,k,l,p,b,g,w,n,o) \
     ORDER BY o \
     ON CONFLICT (task_id,rate_key) DO UPDATE SET \
       rate_limit=EXCLUDED.rate_limit, burst=EXCLUDED.burst, \
       gap_us=EXCLUDED.gap_us, window_us=EXCLUDED.window_us, \
       next_at=LEAST(r.next_at, ",
    clock_us!(),
    " + EXCLUDED.burst*EXCLUDED.gap_us), waiting=r.waiting+EXCLUDED.waiting"
);

/// Lower the counters of keys by the runs that left. Locks the keys in order.
const LEAVE: &str = "WITH mine AS (\
       SELECT r.task_id, r.rate_key, l.called, l.waiting FROM rate_limits r \
       JOIN unnest($1::text[],$2::text[],$3::bigint[],$4::bigint[]) AS l(task_id,rate_key,called,waiting) \
         ON r.task_id=l.task_id AND r.rate_key=l.rate_key \
       ORDER BY r.task_id COLLATE \"C\", r.rate_key COLLATE \"C\" FOR UPDATE OF r\
     ) UPDATE rate_limits r SET called=GREATEST(r.called-m.called,0), waiting=GREATEST(r.waiting-m.waiting,0) \
     FROM mine m WHERE r.task_id=m.task_id AND r.rate_key=m.rate_key";

/// Call the next waiting runs of keys that this transaction has locked, and
/// return them with their not-before times: `RateState::next_calls` in SQL.
///
/// `(..) IS TRUE` keeps the planner on the index of the line: as a plain
/// condition on the queue it could start from the index by queue, which has the
/// waiting runs of every key. `= ANY(ARRAY(..))` keeps it on the primary key: how
/// many runs a `LIMIT` from a column gives is a guess, a tenth of the line.
pub(crate) const CALL_NEXT: &str = concat!(
    "WITH line AS (\
       SELECT r.task_id, r.rate_key, r.burst, r.gap_us, r.called, c.now_us, \
         LEAST(r.next_at, c.now_us+r.burst*r.gap_us) AS next_at, \
         LEAST(r.burst-r.called, r.waiting) AS free \
       FROM unnest($1::text[],$2::text[]) AS k(task_id,rate_key) \
       JOIN rate_limits r ON r.task_id=k.task_id AND r.rate_key=k.rate_key \
       CROSS JOIN (SELECT ",
    clock_us!(),
    " AS now_us) c WHERE r.waiting>0 AND r.called<r.burst\
     ), chosen AS (\
       SELECT l.task_id, l.rate_key, e.id, GREATEST(GREATEST(l.next_at,l.now_us) + \
         (l.called - l.burst + row_number() OVER (PARTITION BY l.task_id,l.rate_key \
           ORDER BY e.priority DESC,e.id)) * l.gap_us, l.now_us) AS due \
       FROM line l CROSS JOIN LATERAL (\
         SELECT q.id, q.priority FROM broker_queue q \
         WHERE q.task_id=l.task_id AND q.rate_key=l.rate_key AND (q.queue_name='~rate') IS TRUE \
         ORDER BY q.priority DESC, q.id LIMIT l.free FOR UPDATE SKIP LOCKED) e\
     ), moved AS (\
       UPDATE broker_queue q SET queue_name=q.rate_queue, reserved_until=",
    timestamp!("c.due"),
    " FROM chosen c WHERE q.id=c.id AND q.id = ANY(ARRAY(SELECT id FROM chosen)) \
       RETURNING q.invocation_id, c.task_id, c.rate_key, c.due\
     ), counted AS (\
       UPDATE rate_limits r SET next_at=l.next_at, called=r.called+m.n, waiting=r.waiting-m.n \
       FROM line l JOIN (SELECT task_id, rate_key, count(*) AS n FROM moved GROUP BY task_id, rate_key) m \
         ON m.task_id=l.task_id AND m.rate_key=l.rate_key \
       WHERE r.task_id=l.task_id AND r.rate_key=l.rate_key\
     ) SELECT invocation_id, due FROM moved"
);

/// Columns for [`JOIN`], one row per key, in the order of the locks.
#[derive(Default)]
pub(crate) struct Joining {
    tasks: Vec<String>,
    keys: Vec<String>,
    labels: Vec<String>,
    limits: Vec<String>,
    bursts: Vec<i32>,
    gaps: Vec<i64>,
    windows: Vec<i64>,
    counts: Vec<i64>,
}

impl Joining {
    /// One waiting run for each of `requests`.
    pub(crate) fn new<'a>(requests: impl IntoIterator<Item = &'a RateRequest>) -> Self {
        let mut lines: BTreeMap<(String, &str), (&RateRequest, i64)> = BTreeMap::new();
        for request in requests {
            let key = (request.key.task_id.to_string(), request.key.key.as_str());
            lines
                .entry(key)
                .and_modify(|(last, count)| {
                    *last = request;
                    *count += 1;
                })
                .or_insert((request, 1));
        }
        let mut joining = Self::default();
        for ((task, key), (request, count)) in lines {
            joining.push(task, key, &request.label, request.policy, count);
        }
        joining
    }

    fn push(&mut self, task: String, key: &str, label: &str, policy: RatePolicy, count: i64) {
        self.tasks.push(task);
        self.keys.push(key.to_owned());
        self.labels.push(label.to_owned());
        self.limits.push(policy.limit().to_string());
        self.bursts.push(policy.burst() as i32);
        self.gaps.push(policy.gap_us());
        self.windows.push(policy.window_us());
        self.counts.push(count);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Parameters of [`JOIN`].
    pub(crate) fn rows(&self) -> [Param<'_>; 8] {
        [
            &self.tasks,
            &self.keys,
            &self.labels,
            &self.limits,
            &self.bursts,
            &self.gaps,
            &self.windows,
            &self.counts,
        ]
    }

    /// Parameters of [`CALL_NEXT`].
    pub(crate) fn keys(&self) -> [Param<'_>; 2] {
        [&self.tasks, &self.keys]
    }
}

/// Runs whose queue entries a transaction deleted, by the line they were in.
/// Must be settled before the commit.
#[derive(Default)]
#[must_use]
pub(crate) struct Leaving(BTreeMap<(String, String), (i64, i64)>);

impl Leaving {
    fn add(&mut self, task: String, key: String, called: i64, waiting: i64) {
        let left = self.0.entry((task, key)).or_default();
        left.0 += called;
        left.1 += waiting;
    }

    /// Delete the queue entry of a run. The deleted row tells if it was in a
    /// line, so a run without a rate limit costs no extra statement.
    pub(crate) async fn unqueue(&mut self, tx: &Transaction<'_>, id: &str) -> RustvelloResult<()> {
        let rows = tx
            .query(
                "DELETE FROM broker_queue WHERE invocation_id=$1 \
                 RETURNING task_id, rate_key, queue_name='~rate'",
                &[&id],
            )
            .await?;
        for row in &rows {
            if let (Some(task), Some(key)) = (row.get(0), row.get(1)) {
                let waiting = i64::from(row.get::<_, bool>(2));
                self.add(task, key, 1 - waiting, waiting);
            }
        }
        Ok(())
    }

    /// Delete all queue entries, or those of one task.
    pub(crate) async fn unqueue_all(
        &mut self,
        tx: &Transaction<'_>,
        task: Option<&str>,
    ) -> RustvelloResult<()> {
        let rows = tx
            .query(
                "WITH gone AS (\
                   DELETE FROM broker_queue WHERE $1::text IS NULL OR task_id=$1 \
                   RETURNING task_id, rate_key, queue_name='~rate' AS waiting\
                 ) SELECT task_id, rate_key, count(*) FILTER (WHERE NOT waiting), \
                   count(*) FILTER (WHERE waiting) \
                 FROM gone WHERE rate_key IS NOT NULL AND task_id IS NOT NULL GROUP BY task_id, rate_key",
                &[&task],
            )
            .await?;
        for row in &rows {
            self.add(row.get(0), row.get(1), row.get(2), row.get(3));
        }
        Ok(())
    }

    /// Lower the counters and call the next runs. The last step before the
    /// commit, see "Lock order"; nothing when no line was left.
    pub(crate) async fn settle(self, tx: &Transaction<'_>, id: &str) -> RustvelloResult<()> {
        if self.0.is_empty() {
            return Ok(());
        }
        let (mut tasks, mut keys) = (Vec::new(), Vec::new());
        let (mut called, mut waiting) = (Vec::new(), Vec::new());
        for ((task, key), left) in self.0 {
            tasks.push(task);
            keys.push(key);
            called.push(left.0);
            waiting.push(left.1);
        }
        tx.execute(LEAVE, &[&tasks, &keys, &called, &waiting])
            .await?;
        boundary("rate.left", id).await?;
        tx.query(CALL_NEXT, &[&tasks, &keys]).await?;
        boundary("rate.called", id).await
    }
}

/// Forget every key and counted start; for a purge of everything. The last step
/// before the commit, as [`Leaving::settle`].
pub(super) async fn purge(tx: &Transaction<'_>) -> RustvelloResult<()> {
    tx.execute(
        "WITH mine AS (\
           SELECT task_id, rate_key FROM rate_limits \
           ORDER BY task_id COLLATE \"C\", rate_key COLLATE \"C\" FOR UPDATE\
         ) DELETE FROM rate_limits r USING mine m WHERE r.task_id=m.task_id AND r.rate_key=m.rate_key",
        &[],
    )
    .await?;
    tx.execute("DELETE FROM rate_starts", &[]).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// A claim: two trips to the server, whatever the length of the line
// ---------------------------------------------------------------------------

/// The run's own queue entry. A waiting one is read without a lock, see "Lock
/// order": the claim leaves it where it is.
pub(crate) const OWN_ENTRY: &str = "WITH own AS (\
       SELECT id, rate_key, rate_since FROM broker_queue \
       WHERE invocation_id=$1 AND queue_name<>'~rate' FOR UPDATE\
     ) SELECT id, rate_key, rate_since, FALSE FROM own \
     UNION ALL SELECT id, rate_key, rate_since, TRUE FROM broker_queue \
     WHERE invocation_id=$1 AND (queue_name='~rate') IS TRUE";

/// Lock the key, decide ([`RateState::decide`]) and spend the start in the first
/// part; the other parts write what follows from the answer. Returns the answer,
/// its time, and the stored `next_at`.
///
/// The sub-select in `SET` runs after the row is locked, on its newest values.
/// Whether the run was called ($9) cannot change meanwhile: its entry is locked.
pub(crate) const CLAIM: &str = concat!(
    "WITH line AS (\
       INSERT INTO rate_limits AS r (task_id,rate_key,label,rate_limit,burst,gap_us,window_us,\
         next_at,called,waiting,started,decided_at) \
       SELECT $2::text,$3::text,$4::text,$5::text,$6::int,$7::bigint,$8::bigint,\
         c.now_us+$7::bigint,0,0,TRUE,c.now_us FROM (SELECT ",
    clock_us!(),
    " AS now_us) c \
       ON CONFLICT (task_id,rate_key) DO UPDATE SET \
         (rate_limit,burst,gap_us,window_us,next_at,called,waiting,started,decided_at) = (\
         SELECT $5::text, $6::int, $7::bigint, $8::bigint, \
           CASE WHEN d.yes THEN GREATEST(d.cut,d.now_us)+$7::bigint ELSE d.cut END, \
           CASE WHEN d.yes AND $9::boolean THEN GREATEST(r.called-1,0) ELSE r.called END, \
           CASE WHEN d.yes OR $9::boolean THEN r.waiting ELSE r.waiting+1 END, \
           d.yes, d.now_us \
         FROM (SELECT t.now_us, t.cut, t.now_us >= t.cut-($6::int-1)*$7::bigint \
             AND ($9::boolean OR r.called+r.waiting=0) AS yes \
           FROM (SELECT c.now_us, LEAST(r.next_at, c.now_us+$6::int*$7::bigint) AS cut \
             FROM (SELECT ",
    clock_us!(),
    " AS now_us) c) t) d) \
       RETURNING started, decided_at, next_at\
     ), pending AS (\
       UPDATE status_records s SET status='PENDING', runner_id=$11::text, timestamp=",
    timestamp!("line.decided_at"),
    " FROM line WHERE line.started AND s.invocation_id=$1::text\
     ), invocation AS (\
       UPDATE invocations i SET status='PENDING', updated_at=",
    timestamp!("line.decided_at"),
    " FROM line WHERE line.started AND i.invocation_id=$1::text\
     ), written AS (\
       INSERT INTO history (invocation_id,status,runner_id,timestamp,history_timestamp,message) \
       SELECT $1::text, 'PENDING', $11::text, ",
    timestamp!("line.decided_at"),
    ", ",
    timestamp!("line.decided_at"),
    ", $12::text FROM line WHERE line.started\
     ), taken AS (\
       DELETE FROM broker_queue q USING line WHERE line.started AND q.invocation_id=$1::text\
     ), counted AS (\
       INSERT INTO rate_starts AS s (task_id,rate_key,window_at,starts,expires_at) \
       SELECT $2::text, $3::text, w.at, 1, w.at+$15::bigint*$8::bigint \
       FROM (SELECT decided_at - decided_at % $8::bigint AS at FROM line WHERE started) w \
       ON CONFLICT (task_id,rate_key,window_at) DO UPDATE SET starts=s.starts+1\
     ), later AS (\
       UPDATE broker_queue q SET reserved_until=",
    timestamp!("GREATEST(line.next_at-($6::int-1)*$7::bigint, line.decided_at)"),
    " FROM line WHERE $9::boolean AND NOT line.started AND q.invocation_id=$1::text\
     ), joined AS (\
       UPDATE broker_queue q SET queue_name='~rate', task_id=$2::text, rate_key=$3::text, \
         rate_queue=q.queue_name, rate_since=line.decided_at, reserved_until=NULL \
       FROM line WHERE $10::boolean AND NOT $9::boolean AND NOT line.started AND q.invocation_id=$1::text\
     ), queued AS (\
       INSERT INTO broker_queue (invocation_id,task_id,queue_name,priority,rate_key,rate_queue,rate_since) \
       SELECT $1::text, $2::text, '~rate', $14::float8, $3::text, $13::text, line.decided_at \
       FROM line WHERE NOT $10::boolean AND NOT line.started\
     ) SELECT started, decided_at, next_at FROM line"
);

/// A queue entry of the run that is being claimed.
struct Entry {
    id: i64,
    /// Line it is in.
    key: Option<String>,
    since: Option<i64>,
    waiting: bool,
}

/// What a claim may do after its first trip; `None`: the run waits in its line.
fn check(
    id: &InvocationId,
    runner: &RunnerId,
    entry: Option<i64>,
    answers: &[Vec<Row>],
) -> RustvelloResult<Option<(InvocationStatusRecord, Option<Entry>)>> {
    let old = answers[0]
        .first()
        .map(read_record)
        .transpose()?
        .ok_or_else(|| RustvelloError::InvocationNotFound {
            invocation_id: id.clone(),
        })?;
    let entries: Vec<Entry> = answers[1]
        .iter()
        .map(|row| Entry {
            id: row.get(0),
            key: row.get(1),
            since: row.get(2),
            waiting: row.get(3),
        })
        .collect();
    match entry {
        None => require_not_started(id, old.status)?,
        // Another worker ran it since; the new retry has its own entry.
        Some(entry)
            if old.status == InvocationStatus::Retry
                && entries.iter().all(|own| own.id != entry) =>
        {
            return Err(claim_refused(id, old.status));
        }
        Some(_) => {}
    }
    let record = status_record_transition(Some(&old), InvocationStatus::Pending, Some(runner))
        .map_err(|e| status_machine_error_to_rustvello(e, id, old.status))?;
    if entries.iter().any(|own| own.waiting) {
        return Ok(None);
    }
    let own = entries.into_iter().max_by_key(|own| own.key.is_some());
    Ok(Some((record, own)))
}

/// [`claim_rated`](rustvello_core::publication::RuntimePublication::claim_rated).
pub(crate) async fn claim(
    db: &Database,
    id: &InvocationId,
    runner: &RunnerId,
    entry: Option<i64>,
    request: &RateRequest,
) -> RustvelloResult<RatedClaim> {
    let (run, worker) = (id.as_str(), runner.as_str());
    boundary("claim_rated.before_begin", run).await?;
    let client = db.conn().await?;
    client.hold_open_transaction();
    let own: [Param<'_>; 1] = [&run];
    let steps = [
        Step {
            sql: CURRENT,
            params: &own,
        },
        Step {
            sql: OWN_ENTRY,
            params: &own,
        },
    ];
    let answers = client.send_together(Some("BEGIN"), &steps, None).await?;
    let checked = check(id, runner, entry, &answers);
    let (mut record, own) = match checked {
        Ok(Some(ready)) => ready,
        Ok(None) => {
            roll_back(&client).await?;
            return Ok(RatedClaim::waiting(None));
        }
        Err(refused) => {
            roll_back(&client).await?;
            return Err(refused);
        }
    };

    let queued = own.is_some();
    let (line, since) = own.map_or((None, None), |own| (own.key, own.since));
    let key = request.key.key.as_str();
    let called = line.as_deref() == Some(key);
    // Called in another line, because the task's key arguments changed: it leaves
    // that one, and is a newcomer here.
    let old_line = line.filter(|_| !called);
    let since = since.filter(|_| called);

    let policy = request.policy;
    let task = request.key.task_id.to_string();
    let (limit, burst) = (policy.limit().to_string(), policy.burst() as i32);
    let (gap, window) = (policy.gap_us(), policy.window_us());
    let message = since.map(|since| request.waited_message(time(since)));
    let kept = RATE_WINDOWS as i64 + 1;
    let claim: [Param<'_>; 15] = [
        &run,
        &task,
        &key,
        &request.label,
        &limit,
        &burst,
        &gap,
        &window,
        &called,
        &queued,
        &worker,
        &message,
        &request.route.queue,
        &request.route.priority,
        &kept,
    ];
    let mut keys = vec![key];
    keys.extend(old_line.as_deref());
    let tasks = vec![task.as_str(); keys.len()];
    let (one, none) = (vec![1_i64], vec![0_i64]);
    let (left_tasks, left_keys) = (&tasks[1..], &keys[1..]);
    let leave: [Param<'_>; 4] = [&left_tasks, &left_keys, &one, &none];
    let next: [Param<'_>; 2] = [&tasks, &keys];

    let mut steps = vec![Step {
        sql: CLAIM,
        params: &claim,
    }];
    let mut decision = 0;
    if let Some(old_line) = &old_line {
        // Two keys: locked in order.
        decision = usize::from(old_line.as_str() < key);
        steps.insert(
            1 - decision,
            Step {
                sql: LEAVE,
                params: &leave,
            },
        );
    }
    let decided = steps.len();
    steps.push(Step {
        sql: CALL_NEXT,
        params: &next,
    });
    let stops = [
        ("claim_rated.checked", 0),
        ("claim_rated.decided", decided),
        ("claim_rated.before_commit", steps.len()),
    ];
    let answers = finish(&client, &steps, &stops, run).await?;
    client.transaction_closed();
    boundary("claim_rated.after_commit", run).await?;

    let answer = &answers[decision][0];
    let (started, at, next_at): (bool, i64, i64) = (answer.get(0), answer.get(1), answer.get(2));
    if started {
        record.timestamp = time(at);
        let waited =
            since.map(|since| Duration::from_micros(u64::try_from(at - since).unwrap_or(0)));
        return Ok(RatedClaim::started(record, waited));
    }
    let due = if called {
        let state = RateState {
            next_at,
            ..RateState::default()
        };
        Some(state.due(policy, at, 0))
    } else {
        answers[decided]
            .iter()
            .find(|call| call.get::<_, &str>(0) == run)
            .map(|call| call.get(1))
    };
    Ok(RatedClaim::waiting(due.map(time)))
}

// ---------------------------------------------------------------------------
// The store
// ---------------------------------------------------------------------------

/// Everything outside the claim. The publication takes the starts and keeps the
/// line, so the first three methods of the port stay unsupported.
pub(crate) struct PostgresRateLimits {
    pub(crate) db: Arc<Database>,
}

/// Runs at the front of a line that ended without leaving it. Before the key is
/// locked, as every queue entry; the counters are then counted again.
pub(crate) const DROP_ENDED: &str = "DELETE FROM broker_queue WHERE id = ANY(ARRAY(\
       SELECT q.id FROM (\
         SELECT id, invocation_id FROM broker_queue WHERE task_id=$1 AND rate_key=$2 \
         ORDER BY priority DESC, id LIMIT $3) front \
       CROSS JOIN LATERAL (\
         SELECT id FROM broker_queue WHERE id=front.id FOR UPDATE SKIP LOCKED) q \
       WHERE COALESCE((SELECT s.status FROM status_records s WHERE s.invocation_id=front.invocation_id),'') \
         NOT IN ('REGISTERED','REROUTED','RETRY')))";

const RECOUNT: &str = "UPDATE rate_limits r SET called=c.called, waiting=c.waiting FROM (\
       SELECT count(*) FILTER (WHERE queue_name<>'~rate') AS called, \
         count(*) FILTER (WHERE queue_name='~rate') AS waiting \
       FROM broker_queue WHERE task_id=$1 AND rate_key=$2\
     ) c WHERE r.task_id=$1 AND r.rate_key=$2";

/// Called runs that are due later than their place in the line, after the limit
/// was raised or the clock went back. One that is due and hidden for no longer
/// than a delivery lease ($3, in milliseconds) may be with a worker right now. Without
/// a time it is due, and shown already (`broker::SHOW_DUE`).
pub(crate) const BRING_FORWARD: &str = concat!(
    "WITH called AS (\
       SELECT q.id, q.reserved_until, l.now_us, GREATEST(GREATEST(l.next_at,l.now_us) + \
         (row_number() OVER (ORDER BY q.reserved_until NULLS FIRST, q.id) - l.burst) * l.gap_us, l.now_us) AS due \
       FROM (SELECT r.burst, r.gap_us, r.next_at, c.now_us FROM rate_limits r CROSS JOIN (SELECT ",
    clock_us!(),
    " AS now_us) c WHERE r.task_id=$1 AND r.rate_key=$2) l \
       CROSS JOIN broker_queue q \
       WHERE q.task_id=$1 AND q.rate_key=$2 AND q.queue_name<>'~rate'\
     ), late AS (\
       SELECT q.id, c.due FROM called c CROSS JOIN LATERAL (\
         SELECT id FROM broker_queue WHERE id=c.id FOR UPDATE SKIP LOCKED) q \
       WHERE c.reserved_until > ",
    timestamp!("c.due"),
    " AND NOT (c.due <= c.now_us AND c.reserved_until <= ",
    timestamp!("c.now_us+$3::bigint*1000"),
    ")) UPDATE broker_queue q SET reserved_until=",
    timestamp!("late.due"),
    " FROM late WHERE q.id=late.id AND q.id = ANY(ARRAY(SELECT id FROM late))"
);

/// Send runs of a task that has no limit any more back to their queues, due now.
/// Fewer than the most it takes ($3): the line is empty.
pub(crate) const RELEASE: &str = "WITH freed AS (\
       SELECT id, queue_name='~rate' AS waiting FROM broker_queue WHERE task_id=$1 AND rate_key=$2 \
       ORDER BY priority DESC, id LIMIT $3 FOR UPDATE SKIP LOCKED\
     ), queued AS (\
       UPDATE broker_queue q SET queue_name=q.rate_queue, rate_key=NULL, rate_queue=NULL, \
         rate_since=NULL, reserved_until=NULL WHERE q.id = ANY(ARRAY(SELECT id FROM freed))\
     ) UPDATE rate_limits r SET \
         called=CASE WHEN f.n<$3 THEN 0 ELSE GREATEST(r.called-(f.n-f.waiting),0) END, \
         waiting=CASE WHEN f.n<$3 THEN 0 ELSE GREATEST(r.waiting-f.waiting,1) END \
       FROM (SELECT count(*) AS n, count(*) FILTER (WHERE waiting) AS waiting FROM freed) f \
       WHERE r.task_id=$1 AND r.rate_key=$2";

pub(crate) const LINES: &str = "SELECT task_id, rate_key FROM rate_limits \
     WHERE called+waiting > 0 AND (task_id,rate_key) > ($1,$2) ORDER BY task_id, rate_key LIMIT $3";

pub(crate) const FORGET_IDLE: &str = concat!(
    "WITH idle AS (\
       DELETE FROM rate_limits WHERE ctid = ANY(ARRAY(\
         SELECT ctid FROM rate_limits \
         WHERE called+waiting = 0 AND next_at <= ",
    now_us!(),
    " - $1::bigint LIMIT $2 FOR UPDATE SKIP LOCKED)) RETURNING 1\
     ), expired AS (\
       DELETE FROM rate_starts WHERE ctid = ANY(ARRAY(\
         SELECT ctid FROM rate_starts WHERE expires_at <= ",
    now_us!(),
    " LIMIT $2 FOR UPDATE SKIP LOCKED)) RETURNING 1\
     ) SELECT (SELECT count(*) FROM idle) + (SELECT count(*) FROM expired)"
);

/// Keys with the starts of their last periods, for [`read_row`]. `$rows` picks
/// the keys; `$periods` is how many periods before the current one are read.
macro_rules! rows {
    ($rows:literal, $periods:literal) => {
        concat!(
            "SELECT r.task_id, r.rate_key, r.label, r.rate_limit, r.burst, r.next_at, r.called, r.waiting, \
               n.now_us, s.windows, s.starts \
             FROM (SELECT * FROM rate_limits ",
            $rows,
            ") r CROSS JOIN (SELECT ",
            now_us!(),
            " AS now_us) n CROSS JOIN LATERAL (\
               SELECT COALESCE(array_agg(c.window_at), '{}') AS windows, \
                 COALESCE(array_agg(c.starts), '{}') AS starts \
               FROM rate_starts c WHERE c.task_id=r.task_id AND c.rate_key=r.rate_key \
                 AND c.window_at >= n.now_us - n.now_us % r.window_us - ",
            $periods,
            " * r.window_us) s ORDER BY r.called+r.waiting DESC, r.task_id, r.rate_key"
        )
    };
}

pub(crate) const LIST: &str = rows!(
    "WHERE $1::text IS NULL OR task_id=$1 \
     ORDER BY called+waiting DESC, task_id, rate_key LIMIT $2 OFFSET $3",
    "0"
);
const ONE: &str = rows!("WHERE task_id=$1 AND rate_key=$2", "59");

// `+ 0`: the primary key must not serve the order, or the server reads along it.
pub(crate) const WAITS: &str = "SELECT q.invocation_id, q.task_id, q.rate_key, r.rate_limit, r.burst, q.rate_since, \
       CASE WHEN q.queue_name<>'~rate' \
         THEN (EXTRACT(EPOCH FROM COALESCE(q.reserved_until,now())) * 1000000)::bigint END, r.label \
     FROM unnest($1::text[]) AS w(id) CROSS JOIN LATERAL (\
       SELECT * FROM broker_queue b WHERE b.invocation_id=w.id AND b.rate_key IS NOT NULL ORDER BY b.id + 0 LIMIT 1) q \
     JOIN rate_limits r ON r.task_id=q.task_id AND r.rate_key=q.rate_key";

/// The view of a row of [`rows!`].
fn read_row(row: &Row, with_starts: bool) -> RustvelloResult<RateLimitView> {
    let windows: Vec<i64> = row.get(9);
    let starts: Vec<i64> = row.get(10);
    let stored = RateRow {
        key: RateKey::new(read_task(row.get(0))?, row.get::<_, String>(1)),
        label: row.get(2),
        policy: read_policy(row.get(3), row.get(4))?,
        state: RateState {
            next_at: row.get(5),
            called: u32::try_from(row.get::<_, i64>(6)).unwrap_or(0),
            waiting: u64::try_from(row.get::<_, i64>(7)).unwrap_or(0),
        },
        counted: windows
            .into_iter()
            .zip(starts.into_iter().map(|n| u64::try_from(n).unwrap_or(0)))
            .collect(),
    };
    Ok(RateLimitView::new(stored, row.get(8), with_starts))
}

impl PostgresRateLimits {
    /// Run `steps` in one transaction, with one wait.
    async fn write(client: &Client, steps: &[Step<'_>]) -> RustvelloResult<()> {
        client.hold_open_transaction();
        client
            .send_together(Some("BEGIN"), steps, Some("COMMIT"))
            .await?;
        client.transaction_closed();
        Ok(())
    }
}

#[async_trait]
impl RateLimitStore for PostgresRateLimits {
    async fn lines(&self, after: Option<&RateKey>, limit: usize) -> RustvelloResult<Vec<RateKey>> {
        // No task id is empty, so this pair comes before every key.
        let (task, key) = after.map_or_else(Default::default, |after| {
            (after.task_id.to_string(), after.key.clone())
        });
        let client = self.db.conn().await?;
        client
            .query(LINES, &[&task, &key, &sql_limit(limit)])
            .await?
            .iter()
            .map(|row| {
                Ok(RateKey::new(
                    read_task(row.get(0))?,
                    row.get::<_, String>(1),
                ))
            })
            .collect()
    }

    async fn repair_line(
        &self,
        key: &RateKey,
        policy: Option<RatePolicy>,
    ) -> RustvelloResult<Vec<RateCall>> {
        let client = self.db.conn().await?;
        let (task, most) = (key.task_id.to_string(), sql_limit(RATE_MAINTENANCE_BATCH));
        let line: [Param<'_>; 2] = [&task, &key.key];
        let front: [Param<'_>; 3] = [&task, &key.key, &most];
        let Some(policy) = policy else {
            // Locks the key first, as `RELEASE` must see what was committed before.
            let lock = Step {
                sql: "SELECT 1 FROM rate_limits WHERE task_id=$1 AND rate_key=$2 FOR UPDATE",
                params: &line,
            };
            let release = Step {
                sql: RELEASE,
                params: &front,
            };
            Self::write(&client, &[lock, release]).await?;
            return Ok(Vec::new());
        };
        let mut joining = Joining::default();
        joining.push(task.clone(), &key.key, "", policy, 0);
        let (join, next) = (joining.rows(), joining.keys());
        let lease = self.db.options.delivery_lease_ms as i64;
        let called: [Param<'_>; 3] = [&task, &key.key, &lease];
        let steps = [
            Step {
                sql: DROP_ENDED,
                params: &front,
            },
            Step {
                sql: JOIN,
                params: &join,
            },
            Step {
                sql: RECOUNT,
                params: &line,
            },
            Step {
                sql: BRING_FORWARD,
                params: &called,
            },
            Step {
                sql: CALL_NEXT,
                params: &next,
            },
        ];
        Self::write(&client, &steps).await?;
        Ok(Vec::new())
    }

    async fn forget_idle(&self, idle: Duration, limit: usize) -> RustvelloResult<usize> {
        let client = self.db.conn().await?;
        let forgotten: i64 = client
            .query_one(FORGET_IDLE, &[&micros(idle), &sql_limit(limit)])
            .await?
            .get(0);
        Ok(usize::try_from(forgotten).unwrap_or(0))
    }

    async fn list_rate_limits(&self, query: &RateLimitQuery) -> RustvelloResult<RateLimitPage> {
        let size = query.page_size();
        let task = query.task_id.as_ref().map(ToString::to_string);
        let client = self.db.conn().await?;
        let rows = client
            .query(
                LIST,
                &[&task, &sql_limit(size + 1), &sql_limit(query.offset)],
            )
            .await?
            .iter()
            .map(|row| read_row(row, false))
            .collect::<RustvelloResult<Vec<_>>>()?;
        Ok(RateLimitPage::new(rows, size))
    }

    async fn get_rate_limit(&self, key: &RateKey) -> RustvelloResult<Option<RateLimitView>> {
        let client = self.db.conn().await?;
        client
            .query_opt(ONE, &[&key.task_id.to_string(), &key.key])
            .await?
            .map(|row| read_row(&row, true))
            .transpose()
    }

    async fn rate_waits(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<RateWait>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
        let client = self.db.conn().await?;
        client
            .query(WAITS, &[&ids])
            .await?
            .iter()
            .map(|row| {
                Ok(RateWait::new(
                    InvocationId::from_string(row.get::<_, String>(0)),
                    RateKey::new(read_task(row.get(1))?, row.get::<_, String>(2)),
                    read_policy(row.get(3), row.get(4))?,
                    time(row.get(5)),
                    row.get::<_, Option<i64>>(6).map(time),
                )
                .with_label(row.get::<_, String>(7)))
            })
            .collect()
    }

    async fn waiting_by_task(&self, limit: usize) -> RustvelloResult<Vec<(TaskId, u64)>> {
        let client = self.db.conn().await?;
        client
            .query(
                "SELECT task_id, SUM(called+waiting)::bigint AS line FROM rate_limits \
                 WHERE called+waiting > 0 GROUP BY task_id ORDER BY line DESC, task_id LIMIT $1",
                &[&sql_limit(limit)],
            )
            .await?
            .iter()
            .map(|row| {
                let line = u64::try_from(row.get::<_, i64>(1)).unwrap_or(0);
                Ok((read_task(row.get(0))?, line))
            })
            .collect()
    }

    async fn age_for_testing(&self, key: &RateKey, by: Duration) -> RustvelloResult<()> {
        let (task, by) = (key.task_id.to_string(), micros(by));
        let params: [Param<'_>; 3] = [&task, &key.key, &by];
        let entries = Step {
            sql: "UPDATE broker_queue SET rate_since=rate_since-$3::bigint, \
                  reserved_until=reserved_until-$3::bigint*interval '1 microsecond' \
                  WHERE task_id=$1 AND rate_key=$2",
            params: &params,
        };
        let line = Step {
            sql:
                "UPDATE rate_limits SET next_at=next_at-$3::bigint WHERE task_id=$1 AND rate_key=$2",
            params: &params,
        };
        let client = self.db.conn().await?;
        Self::write(&client, &[entries, line]).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_core::rate::RATE_QUEUE;

    /// The SQL above has the values written out.
    #[test]
    fn the_sql_uses_the_shared_values() {
        for sql in [CALL_NEXT, OWN_ENTRY, CLAIM, RECOUNT, BRING_FORWARD, RELEASE] {
            assert!(sql.contains(&format!("'{RATE_QUEUE}'")), "{sql}");
        }
        assert!(ONE.contains(&format!("- {} * r.window_us", RATE_WINDOWS - 1)));
    }

    /// Submissions of several keys lock them in one order, whatever theirs is.
    #[test]
    fn keys_join_in_the_order_of_their_bytes() {
        let request = |task: &str, key: &str, limit: &str| {
            RateRequest::new(
                RateKey::new(TaskId::new("shop", task), key),
                key,
                RatePolicy::new(limit.parse().unwrap(), Some(1)).unwrap(),
                rustvello_core::publication::PublicationRoute {
                    queue: "default".into(),
                    priority: 0.0,
                },
            )
        };
        let requests = [
            request("send", "b", "1/m"),
            request("send", "B", "1/m"),
            request("pay", "z", "1/m"),
            request("send", "b", "2/m"),
        ];
        let joining = Joining::new(&requests);
        assert_eq!(joining.keys, ["z", "B", "b"]);
        assert_eq!(joining.counts, [1, 1, 2]);
        assert_eq!(joining.limits, ["1/m", "1/m", "2/m"], "the last one holds");
    }
}
