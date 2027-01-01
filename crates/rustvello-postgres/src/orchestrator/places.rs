//! Runs by the arguments that a limit counts (`cc_arg_pairs`, one row per argument).
//!
//! A question names some arguments and means every run that has all of them, also one
//! that has more. `place` says in each row how many arguments the run has, and the key
//! of all of them. So the runs with just the asked ones are one piece of the index and
//! those with more are another one: it costs nothing that many runs share one argument.
//! `submitted` is when the run was submitted, so the oldest one is the first of its piece.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::payload::{Codec, PayloadRef};
use rustvello_proto::status::InvocationStatus;

use crate::bounded::Transaction;
use crate::db::{names, Database};
use crate::page::{value, Query, Value};

/// An argument and the digest of its value, as `SerializedArguments::cc_arg_pairs` has it.
pub(crate) type Pair = (String, String);

/// The place of a run that has no record (yet), or that a worker of an older version
/// wrote. It sorts after every number, so these are looked through with the runs that
/// have more arguments. The default of the column.
const UNKNOWN: &str = "~";

/// Whether `run` has one more argument: its name and digest are the two values.
fn has_pair(run: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM cc_arg_pairs o \
             WHERE o.invocation_id = {run} AND o.arg_key = ? AND o.arg_value = ?)"
    )
}

fn values((name, digest): &Pair) -> [Value; 2] {
    [value(name.clone()), value(digest.clone())]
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

/// The place of a run that has just `pairs`.
pub(crate) fn place_of(pairs: &[Pair]) -> String {
    format!("{:04}:{}", pairs.len(), key_of(pairs))
}

/// One row (`p`) of each run of `task` that has all of `pairs`: with `more`, of those
/// that have others too, else of those that have just these.
fn having(query: &mut Query, task: &str, pairs: &[Pair], more: bool) {
    for (n, pair) in pairs.iter().enumerate() {
        if n == 0 {
            query.filter("p.task_id = ?", [value(task.to_owned())]);
            query.filter("p.arg_key = ? AND p.arg_value = ?", values(pair));
        } else if more {
            query.filter(&has_pair("p.invocation_id"), values(pair));
        }
    }
    if more {
        let least = format!("{:04}", pairs.len() + 1);
        query.filter("p.place COLLATE \"C\" >= ?", [value(least)]);
    } else {
        query.filter("p.place COLLATE \"C\" = ?", [value(place_of(pairs))]);
    }
}

/// The runs of the task that have all of `pairs` and are claimed or running. It begins
/// with the runs that workers have, as runs that wait can be in the index too.
pub(crate) fn busy(task: &str, pairs: &[Pair]) -> Query {
    let mut query = Query::new("SELECT 1 FROM invocations i");
    query.filter("i.task_id = ?", [value(task.to_owned())]);
    let with_worker = names(&[InvocationStatus::Pending, InvocationStatus::Running]);
    query.filter("i.status = ANY(?)", [value(with_worker)]);
    for pair in pairs {
        query.filter(&has_pair("i.invocation_id"), values(pair));
    }
    query
}

/// Whether `limit` runs of the task that have all of `pairs` are claimed or running.
pub(crate) async fn is_busy(
    db: &Database,
    task: &str,
    pairs: &[Pair],
    limit: u32,
) -> RustvelloResult<bool> {
    let limit = u64::from(limit);
    Ok(busy(task, pairs).count(db, limit).await?.number() >= limit)
}

/// The run submitted first of those that have all of `pairs` and one of `statuses` (any
/// when empty).
pub(crate) fn first(task: &str, pairs: &[Pair], statuses: &[InvocationStatus]) -> Query {
    let mut query = Query::new("SELECT f.invocation_id FROM (");
    for (more, order) in [
        (false, "p.submitted, p.invocation_id COLLATE \"C\""),
        (true, "i.created_at, i.invocation_id COLLATE \"C\""),
    ] {
        query.add(if more { ") UNION ALL (" } else { "(" }, []);
        query.add(
            "SELECT i.created_at, i.invocation_id, i.invocation_id COLLATE \"C\" AS line \
             FROM cc_arg_pairs p JOIN invocations i ON i.invocation_id = p.invocation_id",
            [],
        );
        having(&mut query, task, pairs, more);
        if !statuses.is_empty() {
            query.filter("i.status = ANY(?)", [value(names(statuses))]);
        }
        query.add(&format!(" ORDER BY {order} LIMIT 1"), []);
    }
    query.add(")) f ORDER BY f.created_at, f.line LIMIT 1", []);
    query
}

/// How many runs other than `id` have a place with all of `pairs`, counted up to `limit`
/// (not at all without one), when `id` was submitted, and the pairs that it has already:
/// one row for each, or one without a pair.
pub(crate) fn taken(task: &str, pairs: &[Pair], id: &str, limit: Option<u32>) -> Query {
    let mut query = Query::new("SELECT f.n, i.created_at, o.arg_key, o.arg_value FROM (");
    if let Some(limit) = limit {
        for (select, more) in [
            ("SELECT COUNT(*) FROM (SELECT 1", false),
            (" UNION ALL SELECT 1", true),
        ] {
            query.add(&format!("{select} FROM cc_arg_pairs p"), []);
            having(&mut query, task, pairs, more);
            query.filter("p.invocation_id <> ?", [value(id.to_owned())]);
        }
        query.add(" LIMIT ?) found", [value(i64::from(limit))]);
    } else {
        query.add("SELECT 0::bigint", []);
    }
    query.add(
        ") AS f(n) LEFT JOIN invocations i ON i.invocation_id = ? \
         LEFT JOIN cc_arg_pairs o ON o.invocation_id = ?",
        [value(id.to_owned()), value(id.to_owned())],
    );
    query
}

/// Put `id` under each of `pairs`, besides those it has already. Not when `limit` other
/// runs have a place with all of them: then the answer is `false`. With a limit, the
/// caller holds the lock of `parking::lock_admission`.
pub(crate) async fn reserve(
    tx: &Transaction<'_>,
    task: &str,
    pairs: &[Pair],
    id: &str,
    limit: Option<u32>,
) -> RustvelloResult<bool> {
    let query = taken(task, pairs, id, limit);
    let rows = tx.query(query.sql(), &query.params()).await?;
    let others = rows.first().map_or(0, |row| row.get::<_, i64>(0));
    if limit.is_some_and(|limit| others >= i64::from(limit)) {
        return Ok(false);
    }
    let submitted: Option<DateTime<Utc>> = rows.first().and_then(|row| row.get(1));
    let own = rows.iter().filter_map(|row| {
        let (name, digest): (Option<String>, Option<String>) = (row.get(2), row.get(3));
        name.zip(digest)
    });
    let all: BTreeSet<Pair> = own.chain(pairs.iter().cloned()).collect();
    let all: Vec<Pair> = all.into_iter().collect();
    let place = submitted.map_or_else(|| UNKNOWN.to_owned(), |_| place_of(&all));
    let (names, digests): (Vec<String>, Vec<String>) = all.into_iter().unzip();
    tx.execute(
        "INSERT INTO cc_arg_pairs (invocation_id, task_id, arg_key, arg_value, place, submitted)
         SELECT $1::text, $2::text, n.name, n.digest, $5::text, $6::timestamptz
         FROM unnest($3::text[], $4::text[]) AS n(name, digest)
         ON CONFLICT (invocation_id, arg_key, arg_value) DO UPDATE SET
             place = EXCLUDED.place, submitted = EXCLUDED.submitted
         WHERE cc_arg_pairs.place <> EXCLUDED.place",
        &[&id, &task, &names, &digests, &place, &submitted],
    )
    .await?;
    Ok(true)
}

/// Give back the place of a run. Returns the arguments it had, none when it had no place.
pub(crate) async fn release(tx: &Transaction<'_>, id: &str) -> RustvelloResult<Vec<Pair>> {
    let rows = tx
        .query(
            "DELETE FROM cc_arg_pairs WHERE invocation_id = $1 RETURNING arg_key, arg_value",
            &[&id],
        )
        .await?;
    Ok(rows.iter().map(|row| (row.get(0), row.get(1))).collect())
}

/// Runs that one statement of [`name_all`] writes.
const NAMED_AT_ONCE: usize = 1_000;

/// The places of runs that came from an older version.
pub(crate) async fn name_all(tx: &Transaction<'_>) -> RustvelloResult<()> {
    let rows = tx
        .query(
            "SELECT p.invocation_id, i.created_at,
                 array_agg(p.arg_key ORDER BY p.arg_key COLLATE \"C\", p.arg_value COLLATE \"C\"),
                 array_agg(p.arg_value ORDER BY p.arg_key COLLATE \"C\", p.arg_value COLLATE \"C\")
             FROM cc_arg_pairs p JOIN invocations i ON i.invocation_id = p.invocation_id
             WHERE p.place = $1 GROUP BY p.invocation_id, i.created_at",
            &[&UNKNOWN],
        )
        .await?;
    for block in rows.chunks(NAMED_AT_ONCE) {
        let ids: Vec<&str> = block.iter().map(|row| row.get(0)).collect();
        let submitted: Vec<DateTime<Utc>> = block.iter().map(|row| row.get(1)).collect();
        let places: Vec<String> = block
            .iter()
            .map(|row| {
                let (names, digests): (Vec<String>, Vec<String>) = (row.get(2), row.get(3));
                place_of(&names.into_iter().zip(digests).collect::<Vec<Pair>>())
            })
            .collect();
        tx.execute(
            "UPDATE cc_arg_pairs p SET place = n.place, submitted = n.submitted
             FROM unnest($1::text[], $2::text[], $3::timestamptz[]) AS n(id, place, submitted)
             WHERE p.invocation_id = n.id",
            &[&ids, &places, &submitted],
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_the_same_from_arguments_and_from_their_pairs() {
        let mut args = SerializedArguments::new();
        for (name, value) in [("region", "\"eu\""), ("shop", "7")] {
            args.insert(name, value);
            assert_eq!(
                key_of(&args.cc_arg_pairs()),
                SerializedArguments::cc_key(Some(&args))
            );
        }
        assert_eq!(key_of(&SerializedArguments::new().cc_arg_pairs()), "");
    }
}
