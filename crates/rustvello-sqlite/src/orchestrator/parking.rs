//! Parked runs (`on_concurrency_limit = wait`).
//!
//! Plain functions over a connection, so the orchestrator and the
//! publication transaction share one implementation.

use rusqlite::{params, Connection, OptionalExtension};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_core::page::{Page, PageSize, SinceCursor};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::status::InvocationStatus;

use crate::db::{parse_task, sql_err};
use crate::page::{get, limit as page_limit, Query};

use super::places::{self, Pair};

fn decode(json: &str) -> RustvelloResult<ParkedInvocation> {
    serde_json::from_str(json).map_err(|error| RustvelloError::Serialization {
        message: format!("parked invocation: {error}"),
    })
}

/// Park a run; a run already parked keeps its place.
pub(crate) fn park(conn: &Connection, parked: &ParkedInvocation) -> RustvelloResult<()> {
    let json = serde_json::to_string(parked).map_err(|error| RustvelloError::Serialization {
        message: format!("parked invocation: {error}"),
    })?;
    conn.execute(
        "INSERT OR IGNORE INTO parked_invocations
         (invocation_id, task_id, cc_key, parked_at_us, record_json)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            parked.invocation_id.as_str(),
            parked.task_id.to_string(),
            parked.cc_key,
            parked.parked_at.timestamp_micros(),
            json
        ],
    )
    .map_err(sql_err)?;
    Ok(())
}

/// Remove a run from the parked set; returns whether it was parked.
pub(crate) fn unpark(conn: &Connection, invocation_id: &str) -> RustvelloResult<bool> {
    Ok(conn
        .execute(
            "DELETE FROM parked_invocations WHERE invocation_id = ?1",
            [invocation_id],
        )
        .map_err(sql_err)?
        > 0)
}

/// Give `limit` to the runs of a key that have a smaller one, among the `most` oldest.
pub(crate) fn raise_limit(
    conn: &Connection,
    task: &str,
    cc_key: &str,
    limit: u32,
    most: usize,
) -> RustvelloResult<usize> {
    conn.prepare_cached(
        "UPDATE parked_invocations SET record_json = json_set(record_json, '$.limit', ?3)
         WHERE seq IN (SELECT seq FROM parked_invocations
                 WHERE task_id = ?1 AND cc_key = ?2
                 ORDER BY parked_at_us, invocation_id LIMIT ?4)
           AND json_extract(record_json, '$.limit') < ?3",
    )
    .map_err(sql_err)?
    .execute(params![task, cc_key, limit, page_limit(most)])
    .map_err(sql_err)
}

/// A task with more keys than this wakes only the key of the place that was given back:
/// there can be one for each customer. The maintenance looks at all of them.
const FEW_KEYS: usize = 16;

/// The keys of `task` with runs that may go on when a run with the arguments `freed`
/// gives its place back.
pub(crate) fn keys_to_wake(
    conn: &Connection,
    task: &str,
    freed: &[Pair],
) -> RustvelloResult<Vec<String>> {
    let keys = keys_of_task(conn, task, None, FEW_KEYS + 1)?;
    if keys.len() <= FEW_KEYS {
        return Ok(keys);
    }
    // A run can be indexed with more arguments than its limit counts. Those of a parked
    // run tell which ones count.
    let one = Some(PageSize::new(1));
    let mut counted = freed.to_vec();
    if let Some(parked) = list(conn, task, &keys[0], None, one)?.first() {
        counted.retain(|(name, _)| parked.cc_args.0.contains_key(name));
    }
    let mut keys = vec![places::key_of(freed), places::key_of(&counted)];
    keys.dedup();
    Ok(keys)
}

/// The first `most` keys of `task` with parked runs after the key `after`.
pub(crate) fn keys_of_task(
    conn: &Connection,
    task: &str,
    after: Option<&str>,
    most: usize,
) -> RustvelloResult<Vec<String>> {
    let after = after.map(|key| (task, key));
    let keys = lines_after(conn, Some(task), after, page_limit(most))?;
    Ok(keys.into_iter().map(|(_, key)| key).collect())
}

/// The first `most` pairs `(task, key)` with parked runs after `after`, by both texts.
/// Each is one search in the index of the line, however many runs share a key.
fn lines_after(
    conn: &Connection,
    task: Option<&str>,
    after: Option<(&str, &str)>,
    most: i64,
) -> RustvelloResult<Vec<(String, String)>> {
    // A subquery gives one column, so each step finds a line by its row.
    let next = |sign: &str, after_task: &str, after_key: &str| {
        let place = match task {
            Some(_) => format!("task_id = ?1 AND cc_key {sign} {after_key}"),
            None => format!("(task_id, cc_key) {sign} ({after_task}, {after_key})"),
        };
        format!(
            "(SELECT seq FROM parked_invocations WHERE {place}
              ORDER BY task_id, cc_key LIMIT 1)"
        )
    };
    // The key of a whole task is the empty text, so the first line is not after it.
    let first = if after.is_some() { ">" } else { ">=" };
    let sql = format!(
        "WITH RECURSIVE line(task_id, cc_key) AS (
             SELECT task_id, cc_key FROM parked_invocations WHERE seq = {}
             UNION ALL
             SELECT p.task_id, p.cc_key FROM line
             CROSS JOIN parked_invocations p ON p.seq = {}
             LIMIT ?4)
         SELECT task_id, cc_key FROM line",
        next(first, "?2", "?3"),
        next(">", "line.task_id", "line.cc_key")
    );
    let (after_task, after_key) = after.unwrap_or_default();
    let mut statement = conn.prepare_cached(&sql).map_err(sql_err)?;
    let lines = statement
        .query_map(params![task, after_task, after_key, most], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .map_err(sql_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql_err)?;
    Ok(lines)
}

/// All `(task, key)` pairs with parked runs, optionally for one task.
pub(crate) fn keys(
    conn: &Connection,
    task: Option<&TaskId>,
    after: Option<&(TaskId, String)>,
    most: i64,
) -> RustvelloResult<Vec<(TaskId, String)>> {
    let task = task.map(ToString::to_string);
    let after = after.map(|(task, key)| (task.to_string(), key.as_str()));
    let after = after.as_ref().map(|(task, key)| (task.as_str(), *key));
    lines_after(conn, task.as_deref(), after, most)?
        .into_iter()
        .map(|(task, key)| Ok((parse_task(&task)?, key)))
        .collect()
}

pub(crate) fn keys_page(
    conn: &Connection,
    task: Option<&TaskId>,
    after: Option<&(TaskId, String)>,
    size: PageSize,
) -> RustvelloResult<Page<(TaskId, String), (TaskId, String)>> {
    let keys = keys(conn, task, after, page_limit(size.and_one()))?;
    Ok(Page::of(keys, size, Clone::clone))
}

pub(crate) fn has_any(conn: &Connection, task: &str) -> RustvelloResult<bool> {
    conn.prepare_cached("SELECT EXISTS (SELECT 1 FROM parked_invocations WHERE task_id = ?1)")
        .map_err(sql_err)?
        .query_row([task], |row| row.get(0))
        .map_err(sql_err)
}

/// Parked runs of one key, oldest first. Without a size: all of them.
pub(crate) fn list(
    conn: &Connection,
    task: &str,
    cc_key: &str,
    after: Option<&SinceCursor>,
    size: Option<PageSize>,
) -> RustvelloResult<Vec<ParkedInvocation>> {
    let mut query = Query::new("SELECT record_json FROM parked_invocations");
    query.filter("task_id = ?", [task.to_owned().into()]);
    query.filter("cc_key = ?", [cc_key.to_owned().into()]);
    if let Some(after) = after {
        query.filter(
            "(parked_at_us, invocation_id) > (?, ?)",
            [
                after.since.timestamp_micros().into(),
                after.id.to_string().into(),
            ],
        );
    }
    query.add(" ORDER BY parked_at_us, invocation_id");
    if let Some(size) = size {
        query.add(&format!(" LIMIT {}", size.and_one()));
    }
    query.rows(conn, |row| decode(&get::<String>(row, 0)?))
}

pub(crate) fn page(
    conn: &Connection,
    task: &str,
    cc_key: &str,
    after: Option<&SinceCursor>,
    size: PageSize,
) -> RustvelloResult<Page<ParkedInvocation, SinceCursor>> {
    let parked = list(conn, task, cc_key, after, Some(size))?;
    Ok(Page::of(parked, size, ParkedInvocation::cursor))
}

/// Reserve a free place of `(task, cc_key)` for its oldest parked run and
/// remove that run from the parked set. Entries whose run is no longer
/// `ConcurrencyControlled` are dropped on the way. Run inside a transaction.
pub(crate) fn reserve_next(
    conn: &Connection,
    task: &str,
    cc_key: &str,
) -> RustvelloResult<Option<ParkedInvocation>> {
    loop {
        let row: Option<String> = conn
            .query_row(
                "SELECT record_json FROM parked_invocations WHERE task_id = ?1 AND cc_key = ?2
                 ORDER BY parked_at_us, invocation_id LIMIT 1",
                [task, cc_key],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_err)?;
        let Some(json) = row else {
            return Ok(None);
        };
        let candidate = decode(&json)?;
        let id = candidate.invocation_id.as_str();
        let status: Option<String> = conn
            .query_row(
                "SELECT status FROM status_records WHERE invocation_id = ?1",
                [id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_err)?;
        let waiting =
            status.as_deref() == Some(InvocationStatus::ConcurrencyControlled.to_string().as_str());
        if !waiting {
            unpark(conn, id)?;
            continue;
        }
        let pairs = candidate.cc_args.cc_arg_pairs();
        if places::is_full(conn, task, &pairs, id, candidate.limit)? {
            return Ok(None);
        }
        places::reserve(conn, task, &pairs, id)?;
        unpark(conn, id)?;
        return Ok(Some(candidate));
    }
}
