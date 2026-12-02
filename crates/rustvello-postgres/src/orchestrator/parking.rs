//! Parked runs (`on_concurrency_limit = wait`) and concurrency reservations.
//!
//! Functions over a transaction, so the orchestrator and the publication
//! transaction share one implementation.

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::status::InvocationStatus;
use tokio_postgres::types::ToSql;

use crate::bounded::Transaction;

fn decode(json: &str) -> RustvelloResult<ParkedInvocation> {
    serde_json::from_str(json).map_err(|error| RustvelloError::Serialization {
        message: format!("parked invocation: {error}"),
    })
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

/// Reservations of `(task, pairs)` held by runs other than `invocation_id`.
pub(crate) async fn reserved_by_others(
    tx: &Transaction<'_>,
    task: &str,
    pairs: &[(String, String)],
    invocation_id: &str,
) -> RustvelloResult<i64> {
    let mut params: Vec<Box<dyn ToSql + Sync + Send>> = vec![
        Box::new(task.to_owned()),
        Box::new(invocation_id.to_owned()),
    ];
    let mut conditions = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        let k = params.len() + 1;
        params.push(Box::new(key.clone()));
        params.push(Box::new(value.clone()));
        conditions.push(format!("(cp.arg_key = ${k} AND cp.arg_value = ${})", k + 1));
    }
    let sql = format!(
        "SELECT COUNT(*) FROM (
             SELECT cp.invocation_id FROM cc_arg_pairs cp
             WHERE cp.task_id = $1 AND cp.invocation_id <> $2 AND ({})
             GROUP BY cp.invocation_id
             HAVING COUNT(*) = {}
         ) sub",
        conditions.join(" OR "),
        pairs.len()
    );
    let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| &**p as _).collect();
    Ok(tx.query_one(&sql, &refs).await?.get(0))
}

/// Park a run; a run already parked keeps its place.
pub(crate) async fn park(tx: &Transaction<'_>, parked: &ParkedInvocation) -> RustvelloResult<()> {
    let json = serde_json::to_string(parked).map_err(|error| RustvelloError::Serialization {
        message: format!("parked invocation: {error}"),
    })?;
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

/// Distinct concurrency keys with parked runs of `task`.
pub(crate) async fn keys_of_task(tx: &Transaction<'_>, task: &str) -> RustvelloResult<Vec<String>> {
    Ok(tx
        .query(
            "SELECT DISTINCT cc_key FROM parked_invocations WHERE task_id = $1",
            &[&task],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect())
}

/// All `(task, key)` pairs with parked runs, optionally for one task.
pub(crate) async fn keys(
    tx: &Transaction<'_>,
    task: Option<&TaskId>,
) -> RustvelloResult<Vec<(TaskId, String)>> {
    let task = task.map(ToString::to_string);
    let rows = tx
        .query(
            "SELECT DISTINCT task_id, cc_key FROM parked_invocations
             WHERE $1::TEXT IS NULL OR task_id = $1",
            &[&task],
        )
        .await?;
    let mut found = Vec::with_capacity(rows.len());
    for row in rows {
        let task: String = row.get(0);
        let task_id = task
            .parse::<TaskId>()
            .map_err(|error| RustvelloError::Serialization {
                message: format!("parked task id {task}: {error}"),
            })?;
        found.push((task_id, row.get(1)));
    }
    Ok(found)
}

/// Parked runs of one key, oldest first.
pub(crate) async fn list(
    tx: &Transaction<'_>,
    task: &str,
    cc_key: &str,
) -> RustvelloResult<Vec<ParkedInvocation>> {
    tx.query(
        "SELECT record_json FROM parked_invocations WHERE task_id = $1 AND cc_key = $2
         ORDER BY parked_at, seq",
        &[&task, &cc_key],
    )
    .await?
    .iter()
    .map(|row| decode(row.get::<_, &str>(0)))
    .collect()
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
                "SELECT record_json FROM parked_invocations WHERE task_id = $1 AND cc_key = $2
                 ORDER BY parked_at, seq LIMIT 1",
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
        if reserved_by_others(tx, task, &pairs, id).await? >= i64::from(candidate.limit) {
            return Ok(None);
        }
        for (key, value) in &pairs {
            tx.execute(
                "INSERT INTO cc_arg_pairs (invocation_id, task_id, arg_key, arg_value)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (invocation_id, arg_key, arg_value) DO NOTHING",
                &[&id, &task, key, value],
            )
            .await?;
        }
        unpark(tx, id).await?;
        return Ok(Some(candidate));
    }
}
