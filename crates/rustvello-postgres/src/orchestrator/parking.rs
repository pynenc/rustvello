//! Parked runs (`on_concurrency_limit = wait`).
//!
//! Functions over a transaction, so the orchestrator and the publication
//! transaction share one implementation.

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_core::page::{Order, PageSize, SinceCursor};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::status::InvocationStatus;

use super::places::{self, Pair};
use crate::bounded::Transaction;
use crate::db::{parse_task, Database};
use crate::page::{limit as page_limit, value, Place, Query, Value};

/// The runs of one key, as in the index `idx_parked_line`.
const OF_KEY: &str = "task_id COLLATE \"C\" = ? AND cc_key COLLATE \"C\" = ?";
const PARKED: Place = Place {
    time: "parked_at",
    id: "invocation_id COLLATE \"C\"",
};

fn failed(error: serde_json::Error) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("parked invocation: {error}"),
    }
}

fn decode(json: &str) -> RustvelloResult<ParkedInvocation> {
    serde_json::from_str(json).map_err(failed)
}

/// Serialize reservations of one task (same lock as slot admission).
pub(crate) async fn lock_admission(tx: &Transaction<'_>, task: &str) -> RustvelloResult<()> {
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':admission:' || $1, 0))",
        &[&task],
    )
    .await?;
    Ok(())
}

/// Park a run; a run already parked keeps its place.
pub(crate) async fn park(tx: &Transaction<'_>, parked: &ParkedInvocation) -> RustvelloResult<()> {
    let json = serde_json::to_string(parked).map_err(failed)?;
    tx.execute(
        "INSERT INTO parked_invocations (invocation_id, task_id, cc_key, parked_at, record_json)
         VALUES ($1, $2, $3, $4, $5) ON CONFLICT (invocation_id) DO NOTHING",
        &[
            &parked.invocation_id.as_str(),
            &parked.task_id.to_string(),
            &parked.cc_key,
            &parked.parked_at,
            &json,
        ],
    )
    .await?;
    Ok(())
}

/// Remove a run from the parked set; returns whether it was parked.
pub(crate) async fn unpark(tx: &Transaction<'_>, invocation_id: &str) -> RustvelloResult<bool> {
    Ok(tx
        .execute(
            "DELETE FROM parked_invocations WHERE invocation_id = $1",
            &[&invocation_id],
        )
        .await?
        > 0)
}

/// Give `limit` to the runs of a key that have a smaller one, among the `most` oldest.
pub(crate) async fn raise_limit(
    tx: &Transaction<'_>,
    task: &str,
    cc_key: &str,
    limit: u32,
    most: usize,
) -> RustvelloResult<usize> {
    // Two that raise it at once must not write the smaller one last.
    lock_admission(tx, task).await?;
    let mut oldest = Query::new("SELECT record_json FROM parked_invocations");
    oldest.filter(OF_KEY, [value(task.to_owned()), value(cc_key.to_owned())]);
    oldest.first(PARKED, Order::OldestFirst, most);
    let rows = tx.query(oldest.sql(), &oldest.params()).await?;
    let (mut ids, mut records) = (Vec::new(), Vec::new());
    for row in &rows {
        let mut parked = decode(row.get(0))?;
        if parked.limit < limit {
            parked.limit = limit;
            records.push(serde_json::to_string(&parked).map_err(failed)?);
            ids.push(parked.invocation_id.to_string());
        }
    }
    if ids.is_empty() {
        return Ok(0);
    }
    let raised = tx
        .execute(
            "UPDATE parked_invocations p SET record_json = n.record
             FROM unnest($1::text[], $2::text[]) AS n(id, record) WHERE p.invocation_id = n.id",
            &[&ids, &records],
        )
        .await?;
    Ok(usize::try_from(raised).unwrap_or(usize::MAX))
}

/// A task with more keys than this wakes only the key of the place that was given back:
/// there can be one for each customer. The maintenance looks at all of them.
const FEW_KEYS: usize = 16;

/// The keys of `task` with runs that may go on when a run with the arguments `freed`
/// gives its place back.
pub(crate) async fn keys_to_wake(
    tx: &Transaction<'_>,
    task: &str,
    freed: &[Pair],
) -> RustvelloResult<Vec<String>> {
    let keys = keys_of_task(tx, task, None, FEW_KEYS + 1).await?;
    if keys.len() <= FEW_KEYS {
        return Ok(keys);
    }
    // A run can be indexed with more arguments than its limit counts. Those of a parked
    // run tell which ones count.
    let one = line(task, &keys[0], None, PageSize::new(1));
    let rows = tx.query(one.sql(), &one.params()).await?;
    let mut counted = freed.to_vec();
    if let Some(row) = rows.first() {
        let parked = decode(row.get(0))?;
        counted.retain(|(name, _)| parked.cc_args.0.contains_key(name));
    }
    let mut keys = vec![places::key_of(freed), places::key_of(&counted)];
    keys.dedup();
    Ok(keys)
}

/// The first `most` keys of `task` with parked runs after the key `after`.
pub(crate) async fn keys_of_task(
    tx: &Transaction<'_>,
    task: &str,
    after: Option<&str>,
    most: usize,
) -> RustvelloResult<Vec<String>> {
    let query = lines(Some(task), after.map(|key| (task, key)), most);
    let rows = tx.query(query.sql(), &query.params()).await?;
    Ok(rows.iter().map(|row| row.get(1)).collect())
}

/// The first `most` pairs `(task, key)` with parked runs after `after`, by both texts.
/// Each is one search in the index of the line, however many runs share a key.
pub(crate) fn lines(task: Option<&str>, after: Option<(&str, &str)>, most: usize) -> Query {
    const LINE: &str = "task_id COLLATE \"C\", cc_key COLLATE \"C\"";
    // The key of a whole task is the empty text, so the first line is not after it.
    let first = if after.is_some() { ">" } else { ">=" };
    let (after_task, after_key) = after.unwrap_or_default();
    let mut query = Query::new("WITH RECURSIVE line(task_id, cc_key) AS ((");
    query.add("SELECT task_id, cc_key FROM parked_invocations", []);
    if let Some(task) = task {
        query.filter(
            &format!("task_id COLLATE \"C\" = ? AND cc_key COLLATE \"C\" {first} ?"),
            [value(task.to_owned()), value(after_key.to_owned())],
        );
    } else {
        query.filter(
            &format!("({LINE}) {first} (?, ?)"),
            [value(after_task.to_owned()), value(after_key.to_owned())],
        );
    }
    query.add(&format!(" ORDER BY {LINE} LIMIT 1"), []);
    query.add(
        ") UNION ALL SELECT n.task_id, n.cc_key FROM line CROSS JOIN LATERAL (\
         SELECT p.task_id, p.cc_key FROM parked_invocations p",
        [],
    );
    // Within one task the column is fixed: the search then begins at its keys.
    query.filter(
        if task.is_some() {
            "p.task_id COLLATE \"C\" = line.task_id COLLATE \"C\" \
             AND p.cc_key COLLATE \"C\" > line.cc_key COLLATE \"C\""
        } else {
            "(p.task_id COLLATE \"C\", p.cc_key COLLATE \"C\") \
             > (line.task_id COLLATE \"C\", line.cc_key COLLATE \"C\")"
        },
        [],
    );
    query.add(
        " ORDER BY p.task_id COLLATE \"C\", p.cc_key COLLATE \"C\" LIMIT 1) n) \
         SELECT task_id, cc_key FROM line LIMIT ?",
        [value(page_limit(most))],
    );
    query
}

/// All `(task, key)` pairs with parked runs, optionally for one task.
pub(crate) async fn keys(
    db: &Database,
    task: Option<&TaskId>,
    after: Option<&(TaskId, String)>,
    most: usize,
) -> RustvelloResult<Vec<(TaskId, String)>> {
    let task = task.map(ToString::to_string);
    let after = after.map(|(task, key)| (task.to_string(), key.as_str()));
    let after = after.as_ref().map(|(task, key)| (task.as_str(), *key));
    let rows = lines(task.as_deref(), after, most).rows(db).await?;
    rows.iter()
        .map(|row| Ok((parse_task(row.get(0))?, row.get(1))))
        .collect()
}

pub(crate) async fn has_any(db: &Database, task: &str) -> RustvelloResult<bool> {
    let client = db.conn().await?;
    let row = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM parked_invocations WHERE task_id COLLATE \"C\" = $1)",
            &[&task],
        )
        .await?;
    Ok(row.get(0))
}

/// Parked runs of one key, oldest first.
pub(crate) fn line(task: &str, cc_key: &str, after: Option<&SinceCursor>, size: PageSize) -> Query {
    let order = Order::OldestFirst;
    let mut query = Query::new("SELECT record_json FROM parked_invocations");
    query.filter(OF_KEY, [value(task.to_owned()), value(cc_key.to_owned())]);
    let after: Option<(_, Value)> = after.map(|run| (run.since, value(run.id.to_string())));
    query.between(PARKED, order, [None, None], after);
    query.page(PARKED, order, size);
    query
}

pub(crate) async fn list(db: &Database, query: Query) -> RustvelloResult<Vec<ParkedInvocation>> {
    let rows = query.rows(db).await?;
    rows.iter().map(|row| decode(row.get(0))).collect()
}

/// Reserve a free place of `(task, cc_key)` for its oldest parked run and
/// remove that run from the parked set. Entries whose run is no longer
/// `ConcurrencyControlled` are dropped on the way.
pub(crate) async fn reserve_next(
    tx: &Transaction<'_>,
    task: &str,
    cc_key: &str,
) -> RustvelloResult<Option<ParkedInvocation>> {
    lock_admission(tx, task).await?;
    loop {
        let Some(row) = tx
            .query_opt(
                "SELECT record_json FROM parked_invocations
                 WHERE task_id COLLATE \"C\" = $1 AND cc_key COLLATE \"C\" = $2
                 ORDER BY parked_at, invocation_id COLLATE \"C\" LIMIT 1",
                &[&task, &cc_key],
            )
            .await?
        else {
            return Ok(None);
        };
        let candidate = decode(row.get::<_, &str>(0))?;
        let id = candidate.invocation_id.as_str();
        let status: Option<String> = tx
            .query_opt(
                "SELECT status FROM status_records WHERE invocation_id = $1",
                &[&id],
            )
            .await?
            .map(|row| row.get(0));
        if status.as_deref() != Some(InvocationStatus::ConcurrencyControlled.to_string().as_str()) {
            unpark(tx, id).await?;
            continue;
        }
        let pairs = candidate.cc_args.cc_arg_pairs();
        if !places::reserve(tx, task, &pairs, id, Some(candidate.limit)).await? {
            return Ok(None);
        }
        unpark(tx, id).await?;
        return Ok(Some(candidate));
    }
}
