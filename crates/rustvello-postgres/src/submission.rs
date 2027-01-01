//! Submissions in two trips to the server, one transaction per block.
//!
//! 1. Open the transaction, claim every submission ID and check them.
//! 2. Insert every record, join the lines of rate limits, and commit.
//!
//! One submission is a block of one, so both paths have the same guarantees.

use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::publication::{SubmissionPublication, MAX_SUBMIT_BLOCK};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::identifiers::InvocationId;
use tokio_postgres::{types::ToSql, Row};

use crate::{
    bounded::{Client, Step},
    db::Database,
    failpoints::{armed, boundary},
    orchestrator::{
        places,
        rate::{Joining, CALL_NEXT, JOIN},
    },
    publication::{invalid, validate_route, QUEUE_DEPTH, QUEUE_FULL},
};

/// One block travels as one message per column; keep it far from the server's
/// 1 GiB limit and from this process's memory.
const MAX_BLOCK_BYTES: usize = 64 * 1024 * 1024;

/// Claims the IDs. The unique key makes a concurrent submission of the same ID
/// wait for this transaction; sorted input keeps two blocks from deadlocking.
const CLAIM: &str = "INSERT INTO submission_publications (invocation_id,identity_json) \
    SELECT * FROM unnest($1::text[],$2::text[]) ON CONFLICT (invocation_id) DO NOTHING \
    RETURNING invocation_id";

/// The server's time, and the IDs that an older release already used. Scalar
/// subqueries with LIMIT stay index lookups whatever the table statistics say.
const CHECK: &str = "SELECT clock_timestamp(), ARRAY(SELECT i FROM unnest($1::text[]) AS i WHERE \
    COALESCE((SELECT 1 FROM invocations WHERE invocation_id=i LIMIT 1),\
    (SELECT 1 FROM history WHERE invocation_id=i LIMIT 1),\
    (SELECT 1 FROM results WHERE invocation_id=i LIMIT 1),\
    (SELECT 1 FROM errors WHERE invocation_id=i LIMIT 1),\
    (SELECT 1 FROM workflow_data WHERE workflow_id=i LIMIT 1),\
    (SELECT 1 FROM workflow_runs WHERE workflow_id=i LIMIT 1)) IS NOT NULL)";

const INVOCATIONS: &str = "INSERT INTO invocations (invocation_id,task_id,call_id,status,created_at,updated_at,\
    parent_invocation_id,workflow_id,workflow_type,workflow_depth,traceparent,tracestate,workflow_parent_id) \
    SELECT i,t,c,'REGISTERED',$4,$4,p,w,wt,wd,tp,ts,wp FROM unnest($1::text[],$2::text[],$3::text[],$5::text[],\
    $6::text[],$7::text[],$8::int[],$9::text[],$10::text[],$11::text[]) AS n(i,t,c,p,w,wt,wd,tp,ts,wp)";
const STATUS_RECORDS: &str =
    "INSERT INTO status_records (invocation_id,status,runner_id,timestamp) \
    SELECT i,'REGISTERED',r,$3 FROM unnest($1::text[],$2::text[]) AS n(i,r)";
/// Ordered by key: concurrent blocks with equal arguments take the same order.
const CALLS: &str = "INSERT INTO calls (call_id,task_id,serialized_arguments) \
    SELECT * FROM unnest($1::text[],$2::text[],$3::text[]) AS n(c,t,a) ORDER BY c \
    ON CONFLICT (call_id) DO NOTHING";
const WORKFLOW_RUNS: &str =
    "INSERT INTO workflow_runs (workflow_id,workflow_type,parent_workflow_id,depth,started_at) \
    SELECT w,t,p,d,$5 FROM unnest($1::text[],$2::text[],$3::text[],$4::int[]) AS n(w,t,p,d)";
const RUNNER_CONTEXT: &str =
    "INSERT INTO runner_contexts (runner_id,runner_cls,runner_language,executor_kind,pid,\
    hostname,thread_id,started_at,parent_runner_id,parent_runner_cls) \
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT (runner_id) DO NOTHING";
const HISTORY: &str = "INSERT INTO history (invocation_id,status,runner_id,timestamp,history_timestamp,message) \
    SELECT i,'REGISTERED',r,$3,$3,m FROM unnest($1::text[],$2::text[],$4::text[]) WITH ORDINALITY AS n(i,r,m,o) \
    ORDER BY o";
/// Who has which arguments, see [`places`].
const CC_PAIRS: &str =
    "INSERT INTO cc_arg_pairs (invocation_id,task_id,arg_key,arg_value,place,submitted) \
    SELECT i,t,k,v,p,$6 FROM unnest($1::text[],$2::text[],$3::text[],$4::text[],$5::text[]) AS n(i,t,k,v,p)";
const UNQUEUE: &str = "DELETE FROM broker_queue WHERE invocation_id = ANY($1::text[])";
/// Queue IDs follow the order of the block: first submitted, first served.
const QUEUE: &str = "INSERT INTO broker_queue (invocation_id,task_id,queue_name,priority) \
    SELECT i,t,q,p FROM unnest($1::text[],$2::text[],$3::text[],$4::float8[]) WITH ORDINALITY AS n(i,t,q,p,o) \
    ORDER BY o";
/// [`QUEUE`] for a block with runs that have a rate limit: those are queued as
/// waiting, and [`CALL_NEXT`] then moves the first ones to their queues.
const QUEUE_RATED: &str = "INSERT INTO broker_queue (invocation_id,task_id,queue_name,priority,rate_key,rate_queue,rate_since) \
    SELECT i,t,CASE WHEN k IS NULL THEN q ELSE '~rate' END,p,k,CASE WHEN k IS NULL THEN NULL ELSE q END,\
    CASE WHEN k IS NULL THEN NULL ELSE $6::bigint END \
    FROM unnest($1::text[],$2::text[],$3::text[],$4::float8[],$5::text[]) WITH ORDINALITY AS n(i,t,q,p,k,o) \
    ORDER BY o";

fn identity(s: &SubmissionPublication) -> RustvelloResult<String> {
    let inv = &s.invocation;
    if inv.task_id != s.call.task_id || inv.call_id != s.call.call_id {
        return Err(invalid("invocation and call identities differ"));
    }
    if s.rate
        .as_ref()
        .is_some_and(|rate| rate.key.task_id != inv.task_id)
    {
        return Err(invalid("the rate limit belongs to another task"));
    }
    validate_route(&s.route)?;
    serde_json::to_string(&serde_json::json!({
        "call": s.call, "parent": inv.parent_invocation_id, "workflow": inv.workflow,
        "trace": inv.trace_context, "queue": s.route.queue, "priority": s.route.priority,
        "workflow_root": s.workflow_root, "cc": s.cc_arguments,
    }))
    .map_err(|_| invalid("invalid submission"))
}

/// Submit every item or none; `false` marks an identical replay.
pub(crate) async fn submit_block(
    db: &Database,
    items: &[SubmissionPublication],
) -> RustvelloResult<Vec<bool>> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    if items.len() > MAX_SUBMIT_BLOCK {
        return Err(invalid("too many submissions in one block"));
    }
    // Sorted by ID, see CLAIM.
    let mut identities = BTreeMap::new();
    let mut bytes = 0;
    for item in items {
        let identity = identity(item)?;
        if identity.len() > db.options.max_payload_bytes as usize {
            return Err(invalid("submission exceeds payload limit"));
        }
        bytes += identity.len();
        if identities
            .insert(item.invocation.invocation_id.as_str(), identity)
            .is_some()
        {
            return Err(invalid("the same submission ID appears twice in one block"));
        }
    }
    if bytes > MAX_BLOCK_BYTES {
        return Err(invalid(
            "submissions exceed 64 MiB in one block; submit fewer at once",
        ));
    }
    let first = items[0].invocation.invocation_id.as_str();
    boundary("submit.before_begin", first).await?;

    let client = db.conn().await?;
    client.hold_open_transaction();
    let (new, timestamp) = claim(db, &client, &identities).await?;
    if new.is_empty() {
        // Every item is an identical replay: nothing to write.
        roll_back(&client).await?;
        return Ok(vec![false; items.len()]);
    }
    let created: Vec<bool> = items
        .iter()
        .map(|item| new.contains(item.invocation.invocation_id.as_str()))
        .collect();
    let fresh: Vec<&SubmissionPublication> = items
        .iter()
        .zip(&created)
        .filter_map(|(item, created)| created.then_some(item))
        .collect();
    write(&client, &fresh, timestamp).await?;
    client.transaction_closed();
    db.admission.added(fresh.len());
    boundary("submit.after_commit", first).await?;
    Ok(created)
}

/// End a transaction that wrote nothing, and keep its connection.
pub(crate) async fn roll_back(client: &Client) -> RustvelloResult<()> {
    client.batch_execute("ROLLBACK").await?;
    client.transaction_closed();
    Ok(())
}

/// Last trip of a transaction: `steps`, then the commit. `stops` names where a
/// process-kill test may stop, each after that many steps; the trip is then cut
/// there.
pub(crate) async fn finish(
    client: &Client,
    steps: &[Step<'_>],
    stops: &[(&str, usize)],
    id: &str,
) -> RustvelloResult<Vec<Vec<Row>>> {
    let mut answers = Vec::new();
    let mut rest = steps;
    if let Some((name, at)) = stops.iter().find(|(name, _)| armed(name)) {
        answers = client.send_together(None, &steps[..*at], None).await?;
        boundary(name, id).await?;
        rest = &steps[*at..];
    }
    answers.extend(client.send_together(None, rest, Some("COMMIT")).await?);
    Ok(answers)
}

/// First trip. Leaves the transaction open; an error drops the connection,
/// which rolls it back.
async fn claim(
    db: &Database,
    client: &Client,
    identities: &BTreeMap<&str, String>,
) -> RustvelloResult<(HashSet<String>, DateTime<Utc>)> {
    let ids: Vec<&str> = identities.keys().copied().collect();
    let texts: Vec<&str> = identities.values().map(String::as_str).collect();
    let max = db.options.max_queue_rows;
    let limit = i64::from(max) + 1;
    let counting = db.admission.must_count(ids.len(), max);
    let claim: [&(dyn ToSql + Sync); 2] = [&ids, &texts];
    let check: [&(dyn ToSql + Sync); 1] = [&ids];
    let depth: [&(dyn ToSql + Sync); 1] = [&limit];
    let mut steps = vec![
        Step {
            sql: CLAIM,
            params: &claim,
        },
        Step {
            sql: CHECK,
            params: &check,
        },
    ];
    if counting {
        steps.push(Step {
            sql: QUEUE_DEPTH,
            params: &depth,
        });
    }
    let answers = client.send_together(Some("BEGIN"), &steps, None).await?;

    let new: HashSet<String> = answers[0].iter().map(|row| row.get(0)).collect();
    let replayed: Vec<&str> = ids
        .iter()
        .copied()
        .filter(|id| !new.contains(*id))
        .collect();
    if !replayed.is_empty() {
        let rows = client
            .query(
                "SELECT invocation_id,identity_json FROM submission_publications WHERE invocation_id = ANY($1::text[])",
                &[&replayed],
            )
            .await?;
        if rows.len() != replayed.len() {
            return Err(invalid(
                "submission ID changed during submission; submit again",
            ));
        }
        for row in &rows {
            let existing: &str = row.get(1);
            if existing.is_empty() {
                return Err(invalid("submission ID was removed; use a fresh ID"));
            }
            if identities.get(row.get::<_, &str>(0)).map(String::as_str) != Some(existing) {
                return Err(invalid(
                    "submission ID already accepted with different content or lineage",
                ));
            }
        }
    }
    let occupied: Vec<&str> = answers[1][0].get(1);
    if occupied.iter().any(|id| new.contains(*id)) {
        return Err(invalid(
            "submission ID belongs to a legacy invocation; use a fresh ID",
        ));
    }
    if counting {
        let depth: i64 = answers[2][0].get(0);
        db.admission.counted(depth);
        if !new.is_empty() && depth + new.len() as i64 > i64::from(max) {
            return Err(invalid(QUEUE_FULL));
        }
    }
    Ok((new, answers[1][0].get(0)))
}

/// Second trip: every record, then the commit.
async fn write(
    client: &Client,
    items: &[&SubmissionPublication],
    timestamp: DateTime<Utc>,
) -> RustvelloResult<()> {
    let column = |f: &dyn Fn(&SubmissionPublication) -> String| -> Vec<String> {
        items.iter().map(|s| f(s)).collect()
    };
    let optional = |f: &dyn Fn(&SubmissionPublication) -> Option<String>| -> Vec<Option<String>> {
        items.iter().map(|s| f(s)).collect()
    };
    let workflow = |s: &SubmissionPublication| s.invocation.workflow.clone();
    let ids = column(&|s| s.invocation.invocation_id.to_string());
    let tasks = column(&|s| s.invocation.task_id.to_string());
    let calls = column(&|s| s.invocation.call_id.to_string());
    let parents = optional(&|s| {
        s.invocation
            .parent_invocation_id
            .as_ref()
            .map(ToString::to_string)
    });
    let workflows = optional(&|s| workflow(s).map(|w| w.workflow_id.to_string()));
    let workflow_types = optional(&|s| workflow(s).map(|w| w.workflow_type.to_string()));
    let workflow_parents = optional(&|s| workflow(s)?.parent_id.map(|id| id.to_string()));
    let depths: Vec<Option<i32>> = items
        .iter()
        .map(|s| s.invocation.workflow.as_ref().map(|w| w.depth as i32))
        .collect();
    let traceparents = optional(&|s| s.invocation.trace_context.traceparent.clone());
    let tracestates = optional(&|s| s.invocation.trace_context.tracestate.clone());
    let runners = column(&|s| s.runner_id.to_string());
    let messages = optional(&SubmissionPublication::message);
    let arguments = items
        .iter()
        .map(|s| serde_json::to_string(&s.call.serialized_arguments.0))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid("invalid arguments"))?;
    let queues = column(&|s| s.route.queue.clone());
    let priorities: Vec<f64> = items.iter().map(|s| s.route.priority).collect();

    let roots: Vec<_> = items
        .iter()
        .filter(|s| s.workflow_root)
        .filter_map(|s| s.invocation.workflow.as_ref())
        .collect();
    let root_ids: Vec<&str> = roots.iter().map(|w| w.workflow_id.as_str()).collect();
    let root_types: Vec<String> = roots.iter().map(|w| w.workflow_type.to_string()).collect();
    let root_parents: Vec<Option<&str>> = roots
        .iter()
        .map(|w| w.parent_id.as_ref().map(InvocationId::as_str))
        .collect();
    let root_depths: Vec<i32> = roots.iter().map(|w| w.depth as i32).collect();

    // One process submits a block: one context, or a few in ID order.
    let contexts: BTreeMap<&str, &StoredRunnerContext> = items
        .iter()
        .filter_map(|s| s.runner_context.as_ref())
        .map(|c| (c.runner_id.as_str(), c))
        .collect();
    let contexts: Vec<_> = contexts
        .into_values()
        .map(|c| {
            (
                c,
                c.runner_language.to_string(),
                c.executor_kind.to_string(),
                c.pid as i32,
                c.thread_id as i64,
            )
        })
        .collect();
    let context_params: Vec<[&(dyn ToSql + Sync); 10]> = contexts
        .iter()
        .map(|(c, language, executor, pid, thread)| {
            [
                &c.runner_id as &(dyn ToSql + Sync),
                &c.runner_cls,
                language,
                executor,
                pid,
                &c.hostname,
                thread,
                &c.started_at,
                &c.parent_runner_id,
                &c.parent_runner_cls,
            ]
        })
        .collect();

    let mut cc: [Vec<String>; 5] = Default::default();
    for s in items {
        let Some(arguments) = &s.cc_arguments else {
            continue;
        };
        let pairs = arguments.cc_arg_pairs();
        let place = places::place_of(&pairs);
        for (key, value) in pairs {
            cc[0].push(s.invocation.invocation_id.to_string());
            cc[1].push(s.invocation.task_id.to_string());
            cc[2].push(key);
            cc[3].push(value);
            cc[4].push(place.clone());
        }
    }

    let invocations: [&(dyn ToSql + Sync); 11] = [
        &ids,
        &tasks,
        &calls,
        &timestamp,
        &parents,
        &workflows,
        &workflow_types,
        &depths,
        &traceparents,
        &tracestates,
        &workflow_parents,
    ];
    let records: [&(dyn ToSql + Sync); 3] = [&ids, &runners, &timestamp];
    let history: [&(dyn ToSql + Sync); 4] = [&ids, &runners, &timestamp, &messages];
    let call_rows: [&(dyn ToSql + Sync); 3] = [&calls, &tasks, &arguments];
    let runs: [&(dyn ToSql + Sync); 5] = [
        &root_ids,
        &root_types,
        &root_parents,
        &root_depths,
        &timestamp,
    ];
    let cc_rows: [&(dyn ToSql + Sync); 6] = [&cc[0], &cc[1], &cc[2], &cc[3], &cc[4], &timestamp];
    let unqueue: [&(dyn ToSql + Sync); 1] = [&ids];
    let queue: [&(dyn ToSql + Sync); 4] = [&ids, &tasks, &queues, &priorities];

    let joining = Joining::new(items.iter().filter_map(|s| s.rate.as_ref()));
    let rate_keys: Vec<Option<&str>> = items
        .iter()
        .map(|s| s.rate.as_ref().map(|rate| rate.key.key.as_str()))
        .collect();
    let since = timestamp.timestamp_micros();
    let queue_rated: [&(dyn ToSql + Sync); 6] =
        [&ids, &tasks, &queues, &priorities, &rate_keys, &since];
    let (join, next) = (joining.rows(), joining.keys());

    let mut steps = vec![
        Step {
            sql: INVOCATIONS,
            params: &invocations,
        },
        Step {
            sql: STATUS_RECORDS,
            params: &records,
        },
    ];
    // Where a process-kill test may stop: after this many steps.
    let mut stops = vec![("submit.control", steps.len())];
    steps.push(Step {
        sql: CALLS,
        params: &call_rows,
    });
    stops.push(("submit.call", steps.len()));
    if !roots.is_empty() {
        steps.push(Step {
            sql: WORKFLOW_RUNS,
            params: &runs,
        });
    }
    stops.push(("submit.workflow", steps.len()));
    for params in &context_params {
        steps.push(Step {
            sql: RUNNER_CONTEXT,
            params,
        });
    }
    steps.push(Step {
        sql: HISTORY,
        params: &history,
    });
    stops.push(("submit.history", steps.len()));
    if !cc[0].is_empty() {
        steps.push(Step {
            sql: CC_PAIRS,
            params: &cc_rows,
        });
    }
    steps.push(Step {
        sql: UNQUEUE,
        params: &unqueue,
    });
    if joining.is_empty() {
        steps.push(Step {
            sql: QUEUE,
            params: &queue,
        });
        stops.push(("submit.queue", steps.len()));
    } else {
        steps.push(Step {
            sql: QUEUE_RATED,
            params: &queue_rated,
        });
        stops.push(("submit.queue", steps.len()));
        steps.push(Step {
            sql: JOIN,
            params: &join,
        });
        stops.push(("submit.rate", steps.len()));
        steps.push(Step {
            sql: CALL_NEXT,
            params: &next,
        });
    }
    stops.push(("submit.before_commit", steps.len()));
    finish(client, &steps, &stops, &ids[0]).await?;
    Ok(())
}
