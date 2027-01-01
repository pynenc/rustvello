//! Runs by the arguments that a limit counts (`cc_arg_pairs`, one row per argument).
//!
//! A question names some arguments and means every run that has all of them, also one
//! that has more. `place` says in each row how many arguments the run has, and the key
//! of all of them. So the runs with just the asked ones are one piece of the index and
//! those with more are another one: it costs nothing that many runs share one argument.
//! `submitted` is when the run was submitted, so the oldest one is the first of its piece.

use std::collections::BTreeSet;

use rusqlite::types::Value;
use rusqlite::{params, Connection, OptionalExtension};
use rustvello_core::error::RustvelloResult;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::payload::{Codec, PayloadRef};
use rustvello_proto::status::InvocationStatus;

use crate::db::{sql_err, status_list};
use crate::page::{get, Query};

/// An argument and the digest of its value, as `SerializedArguments::cc_arg_pairs` has it.
pub(crate) type Pair = (String, String);

/// The place of a run that has no record (yet), or that a worker of an older version
/// wrote. It sorts after every number, so these are looked through with the runs that
/// have more arguments. The default of the column.
const UNKNOWN: &str = "~";

/// Whether `run` has one more argument: its name and digest are the two values.
fn has_pair(run: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM cc_arg_pairs o
             WHERE o.invocation_id = {run} AND o.arg_key = ? AND o.arg_value = ?)"
    )
}

/// `SerializedArguments::cc_key` of the arguments with these pairs: parked runs have it.
pub(crate) fn key_of(pairs: &[Pair]) -> String {
    let mut args = SerializedArguments::new();
    // The pair of two empty texts stands for "no arguments".
    let named = |(name, digest): &&Pair| !(name.is_empty() && digest.is_empty());
    for (name, digest) in pairs.iter().filter(named) {
        let value = PayloadRef {
            digest: digest.clone(),
            size: 0,
            stored_size: 0,
            codec: Codec::None,
        };
        args.0.insert(name.clone(), value.into());
    }
    SerializedArguments::cc_key(Some(&args))
}

fn place_of(pairs: &[Pair]) -> String {
    format!("{:04}:{}", pairs.len(), key_of(pairs))
}

/// One row (`p`) of each run of `task` that has all of `pairs`: with `more`, of those
/// that have others too, else of those that have just these.
fn having(query: &mut Query, task: &str, pairs: &[Pair], more: bool) {
    for (n, (name, digest)) in pairs.iter().enumerate() {
        let pair: [Value; 2] = [name.clone().into(), digest.clone().into()];
        if n == 0 {
            query.filter("p.task_id = ?", [task.to_owned().into()]);
            query.filter("p.arg_key = ? AND p.arg_value = ?", pair);
        } else if more {
            query.filter(&has_pair("p.invocation_id"), pair);
        }
    }
    if more {
        let least = format!("{:04}", pairs.len() + 1);
        query.filter("p.place >= ?", [least.into()]);
    } else {
        query.filter("p.place = ?", [place_of(pairs).into()]);
    }
}

/// Whether `limit` runs other than `id` have a place with all of `pairs`.
pub(crate) fn is_full(
    conn: &Connection,
    task: &str,
    pairs: &[Pair],
    id: &str,
    limit: u32,
) -> RustvelloResult<bool> {
    let mut query = Query::new("");
    for (select, more) in [("SELECT 1", false), (" UNION ALL SELECT 1", true)] {
        query.add(&format!("{select} FROM cc_arg_pairs p"));
        having(&mut query, task, pairs, more);
        query.filter("p.invocation_id <> ?", [id.to_owned().into()]);
    }
    let limit = u64::from(limit);
    Ok(query.count(conn, limit)?.number() >= limit)
}

/// Whether `limit` runs of the task that have all of `pairs` are claimed or running. It
/// begins with the runs that workers have, as runs that wait can be in the index too.
pub(crate) fn is_busy(
    conn: &Connection,
    task: &str,
    pairs: &[Pair],
    limit: u32,
) -> RustvelloResult<bool> {
    let mut query = Query::new("SELECT 1 FROM invocations i");
    query.filter("i.task_id = ?", [task.to_owned().into()]);
    let with_worker = status_list(&[InvocationStatus::Pending, InvocationStatus::Running]);
    query.filter(&format!("i.status IN ({with_worker})"), []);
    for (name, digest) in pairs {
        let pair = [name.clone().into(), digest.clone().into()];
        query.filter(&has_pair("i.invocation_id"), pair);
    }
    let limit = u64::from(limit);
    Ok(query.count(conn, limit)?.number() >= limit)
}

/// The run submitted first of those that have all of `pairs` and one of `statuses` (any
/// when empty).
pub(crate) fn first(
    conn: &Connection,
    task: &str,
    pairs: &[Pair],
    statuses: &[InvocationStatus],
) -> RustvelloResult<Option<InvocationId>> {
    let mut first: Option<(String, String)> = None;
    for (more, order) in [
        (false, "p.submitted, p.invocation_id"),
        (true, "i.created_at, i.invocation_id"),
    ] {
        let mut query = Query::new(
            "SELECT i.created_at, i.invocation_id FROM cc_arg_pairs p
             CROSS JOIN invocations i ON i.invocation_id = p.invocation_id",
        );
        having(&mut query, task, pairs, more);
        if !statuses.is_empty() {
            query.filter(&format!("i.status IN ({})", status_list(statuses)), []);
        }
        query.add(&format!(" ORDER BY {order} LIMIT 1"));
        let found = query.rows(conn, |row| Ok((get(row, 0)?, get(row, 1)?)))?;
        first = first.into_iter().chain(found).min();
    }
    Ok(first.map(|(_, id)| InvocationId::from_string(id)))
}

/// Put `id` under each of `pairs`, besides those it has already.
pub(crate) fn reserve(
    conn: &Connection,
    task: &str,
    pairs: &[Pair],
    id: &str,
) -> RustvelloResult<()> {
    let mut all: BTreeSet<Pair> = read_pairs(
        conn,
        "SELECT arg_key, arg_value FROM cc_arg_pairs WHERE invocation_id = ?1",
        id,
    )?
    .into_iter()
    .collect();
    all.extend(pairs.iter().cloned());
    let submitted: Option<String> = conn
        .prepare_cached("SELECT created_at FROM invocations WHERE invocation_id = ?1")
        .map_err(sql_err)?
        .query_row([id], |row| row.get(0))
        .optional()
        .map_err(sql_err)?;
    let all: Vec<Pair> = all.into_iter().collect();
    write(conn, task, &all, id, submitted.as_deref())
}

/// Write `pairs`, all that the run has.
pub(crate) fn write(
    conn: &Connection,
    task: &str,
    pairs: &[Pair],
    id: &str,
    submitted: Option<&str>,
) -> RustvelloResult<()> {
    let place = match submitted {
        Some(_) => place_of(pairs),
        None => UNKNOWN.to_owned(),
    };
    let mut statement = conn
        .prepare_cached(
            "INSERT INTO cc_arg_pairs
                 (invocation_id, task_id, arg_key, arg_value, place, submitted)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT (invocation_id, arg_key, arg_value) DO UPDATE SET
                 task_id = excluded.task_id, place = excluded.place,
                 submitted = excluded.submitted",
        )
        .map_err(sql_err)?;
    for (name, digest) in pairs {
        statement
            .execute(params![id, task, name, digest, place, submitted])
            .map_err(sql_err)?;
    }
    Ok(())
}

/// Give back the place of a run. Returns the arguments it had, none when it had no place.
pub(crate) fn release(conn: &Connection, id: &str) -> RustvelloResult<Vec<Pair>> {
    read_pairs(
        conn,
        "DELETE FROM cc_arg_pairs WHERE invocation_id = ?1 RETURNING arg_key, arg_value",
        id,
    )
}

fn read_pairs(conn: &Connection, sql: &str, id: &str) -> RustvelloResult<Vec<Pair>> {
    let pairs = conn
        .prepare_cached(sql)
        .map_err(sql_err)?
        .query_map([id], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(sql_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql_err)?;
    Ok(pairs)
}

/// The places of runs that came from an older version.
pub(crate) fn name_all(conn: &Connection) -> RustvelloResult<()> {
    let query = Query::new(&format!(
        "SELECT DISTINCT invocation_id, task_id FROM cc_arg_pairs WHERE place = '{UNKNOWN}'"
    ));
    let runs: Vec<(String, String)> = query.rows(conn, |row| Ok((get(row, 0)?, get(row, 1)?)))?;
    for (id, task) in runs {
        reserve(conn, &task, &[], &id)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Database;

    #[test]
    fn a_key_is_the_same_from_arguments_and_from_their_pairs() {
        let mut args = SerializedArguments::new();
        for (name, value) in [("region", "\"eu\""), ("shop", "7")] {
            args.0.insert(name.to_owned(), value.into());
            assert_eq!(
                key_of(&args.cc_arg_pairs()),
                SerializedArguments::cc_key(Some(&args))
            );
        }
        assert_eq!(key_of(&SerializedArguments::new().cc_arg_pairs()), "");
    }

    /// A question means the runs with just its arguments and those with more. It means
    /// too the one that an older version put here, before and after its upgrade.
    #[test]
    fn a_question_means_every_run_that_has_its_arguments() {
        const TASK: &str = "rust::shop.pay";
        let pair = |name: &str, digest: &str| (name.to_owned(), digest.to_owned());
        let (day, shop) = (pair("day", "monday"), pair("shop", "7"));
        let asked = [day.clone(), shop.clone()];
        let db = Database::in_memory().unwrap();
        let conn = db.conn.lock().unwrap();
        for (second, id, pairs) in [
            (1, "half", vec![day.clone()]),
            (2, "other", vec![day.clone(), pair("shop", "8")]),
            (3, "older", vec![]),
            (4, "more", vec![day, pair("region", "eu"), shop]),
            (5, "same", asked.to_vec()),
        ] {
            conn.execute(
                "INSERT INTO invocations (invocation_id, task_id, call_id, status, created_at,
                                          updated_at)
                 VALUES (?1, ?2, '', 'REGISTERED', ?3, ?3)",
                params![id, TASK, format!("2026-01-02T03:04:0{second}+00:00")],
            )
            .unwrap();
            reserve(&conn, TASK, &pairs, id).unwrap();
        }
        for (name, digest) in &asked {
            conn.execute(
                "INSERT INTO cc_arg_pairs (invocation_id, task_id, arg_key, arg_value)
                 VALUES ('older', ?1, ?2, ?3)",
                params![TASK, name, digest],
            )
            .unwrap();
        }
        let oldest = || {
            let id = first(&conn, TASK, &asked, &[InvocationStatus::Registered]).unwrap();
            id.map(|id| id.to_string())
        };
        for _ in 0..2 {
            for (id, limit, full) in [
                ("new", 3, true),
                ("new", 4, false),
                ("same", 2, true),
                ("same", 3, false),
                ("new", 0, true),
            ] {
                let found = is_full(&conn, TASK, &asked, id, limit).unwrap();
                assert_eq!(found, full, "{id} {limit}");
            }
            assert_eq!(oldest().as_deref(), Some("older"));
            name_all(&conn).unwrap();
        }
        let unknown = "SELECT COUNT(*) FROM cc_arg_pairs WHERE place = '~'";
        let unknown: i64 = conn.query_row(unknown, [], |row| row.get(0)).unwrap();
        assert_eq!(unknown, 0);

        assert!(!is_busy(&conn, TASK, &asked, 1).unwrap());
        conn.execute("UPDATE invocations SET status = 'RUNNING'", [])
            .unwrap();
        assert!(is_busy(&conn, TASK, &asked, 3).unwrap());
        assert!(!is_busy(&conn, TASK, &asked, 4).unwrap());

        assert_eq!(release(&conn, "same").unwrap(), asked);
        assert!(release(&conn, "same").unwrap().is_empty());
        assert!(!is_full(&conn, TASK, &asked, "new", 3).unwrap());
    }
}
