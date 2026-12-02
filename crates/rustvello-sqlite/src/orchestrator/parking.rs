//! Parked runs (`on_concurrency_limit = wait`) and concurrency reservations.
//!
//! Plain functions over a connection, so the orchestrator and the
//! publication transaction share one implementation.

use rusqlite::{params, Connection, OptionalExtension};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::status::InvocationStatus;

use crate::db::sql_err;

fn decode(json: &str) -> RustvelloResult<ParkedInvocation> {
    serde_json::from_str(json).map_err(|error| RustvelloError::Serialization {
        message: format!("parked invocation: {error}"),
    })
}

/// Reservations of `(task, pairs)` held by runs other than `invocation_id`.
pub(crate) fn reserved_by_others(
    conn: &Connection,
    task: &str,
    pairs: &[(String, String)],
    invocation_id: &str,
) -> RustvelloResult<i64> {
    let conditions: Vec<String> = (0..pairs.len())
        .map(|index| {
            format!(
                "(cp.arg_key = ?{} AND cp.arg_value = ?{})",
                index * 2 + 3,
                index * 2 + 4
            )
        })
        .collect();
    let sql = format!(
        "SELECT COUNT(*) FROM (
             SELECT cp.invocation_id FROM cc_arg_pairs cp
             WHERE cp.task_id = ?1 AND cp.invocation_id <> ?2 AND ({})
             GROUP BY cp.invocation_id
             HAVING COUNT(*) = {}
         )",
        conditions.join(" OR "),
        pairs.len()
    );
    let mut values = vec![task.to_owned(), invocation_id.to_owned()];
    for (key, value) in pairs {
        values.push(key.clone());
        values.push(value.clone());
    }
    conn.query_row(&sql, rusqlite::params_from_iter(values.iter()), |row| {
        row.get(0)
    })
    .map_err(sql_err)
}

/// Index `invocation_id` under every pair (reserve its place).
pub(crate) fn reserve(
    conn: &Connection,
    task: &str,
    pairs: &[(String, String)],
    invocation_id: &str,
) -> RustvelloResult<()> {
    for (key, value) in pairs {
        conn.execute(
            "INSERT OR REPLACE INTO cc_arg_pairs (invocation_id, task_id, arg_key, arg_value)
             VALUES (?1, ?2, ?3, ?4)",
            params![invocation_id, task, key, value],
        )
        .map_err(sql_err)?;
    }
    Ok(())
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

/// Distinct concurrency keys with parked runs of `task`.
pub(crate) fn keys_of_task(conn: &Connection, task: &str) -> RustvelloResult<Vec<String>> {
    let mut statement = conn
        .prepare_cached("SELECT DISTINCT cc_key FROM parked_invocations WHERE task_id = ?1")
        .map_err(sql_err)?;
    let rows = statement
        .query_map([task], |row| row.get::<_, String>(0))
        .map_err(sql_err)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(sql_err)
}

/// All `(task, key)` pairs with parked runs, optionally for one task.
pub(crate) fn keys(
    conn: &Connection,
    task: Option<&TaskId>,
) -> RustvelloResult<Vec<(TaskId, String)>> {
    let mut statement = conn
        .prepare_cached(
            "SELECT DISTINCT task_id, cc_key FROM parked_invocations
             WHERE ?1 IS NULL OR task_id = ?1",
        )
        .map_err(sql_err)?;
    let rows = statement
        .query_map([task.map(ToString::to_string)], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql_err)?;
    let mut found = Vec::new();
    for row in rows {
        let (task, key) = row.map_err(sql_err)?;
        let task = task
            .parse::<TaskId>()
            .map_err(|error| RustvelloError::Serialization {
                message: format!("parked task id {task}: {error}"),
            })?;
        found.push((task, key));
    }
    Ok(found)
}

/// Parked runs of one key, oldest first.
pub(crate) fn list(
    conn: &Connection,
    task: &str,
    cc_key: &str,
) -> RustvelloResult<Vec<ParkedInvocation>> {
    let mut statement = conn
        .prepare_cached(
            "SELECT record_json FROM parked_invocations WHERE task_id = ?1 AND cc_key = ?2
             ORDER BY parked_at_us, seq",
        )
        .map_err(sql_err)?;
    let rows = statement
        .query_map([task, cc_key], |row| row.get::<_, String>(0))
        .map_err(sql_err)?;
    let mut found = Vec::new();
    for row in rows {
        found.push(decode(&row.map_err(sql_err)?)?);
    }
    Ok(found)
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
                 ORDER BY parked_at_us, seq LIMIT 1",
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
        if reserved_by_others(conn, task, &pairs, id)? >= i64::from(candidate.limit) {
            return Ok(None);
        }
        reserve(conn, task, &pairs, id)?;
        unpark(conn, id)?;
        return Ok(Some(candidate));
    }
}
