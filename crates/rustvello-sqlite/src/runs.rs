//! Questions about runs, for the orchestrator and the state backend: lists, counts, and
//! many at once.

use chrono::{DateTime, Utc};
use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension, Row};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{Count, Order, Page, PageSize, RunCursor, RunFilter, RunRow, RunsOf};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier, WorkflowIdentity};
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use crate::db::{id_list, parse_status, parse_task, sql_err, status_list};
use crate::orchestrator::places;
use crate::page::{get, get_time, one_more, Line, Place, Query};

const SUBMITTED: Place = Place {
    time: "i.created_at",
    id: "i.invocation_id",
};

/// The same two as the first columns of the answer: a statement of several `SELECT`s
/// can only be ordered by those.
const FIRST_COLUMNS: Place = Place { time: "1", id: "2" };

fn cursor(after: &RunCursor) -> (DateTime<Utc>, Value) {
    (after.submitted, after.id.to_string().into())
}

/// A [`RunRow`]. A run without a status record came in through the state backend alone.
const ROW: &str = "SELECT i.created_at, i.invocation_id, i.task_id, i.call_id, i.status,
        COALESCE(s.timestamp, i.updated_at), s.runner_id
    FROM invocations i LEFT JOIN status_records s ON s.invocation_id = i.invocation_id";

fn read_row(row: &Row<'_>) -> RustvelloResult<RunRow> {
    let task_id = parse_task(&get::<String>(row, 2)?)?;
    Ok(RunRow {
        submitted: get_time(row, 0)?,
        invocation_id: InvocationId::from_string(get::<String>(row, 1)?),
        call_id: read_call_id(&task_id, &get::<String>(row, 3)?),
        task_id,
        status: parse_status(&get::<String>(row, 4)?)?,
        since: get_time(row, 5)?,
        runner_id: get::<Option<String>>(row, 6)?.map(RunnerId::from_string),
    })
}

/// The stored text ends with the hash of the arguments.
fn read_call_id(task: &TaskId, text: &str) -> CallId {
    let args = text.rsplit_once(':').map_or(text, |(_, args)| args);
    CallId::new(task.clone(), args)
}

/// The statuses that a list looks up one by one. `None`: one search finds the lines in
/// their order, whatever their status.
fn searches(task: Option<&TaskId>, statuses: &[InvocationStatus]) -> Vec<Option<InvocationStatus>> {
    if statuses.is_empty() && task.is_none() {
        return vec![None];
    }
    let asked = |status: &&InvocationStatus| statuses.is_empty() || statuses.contains(status);
    ALL_STATUSES
        .iter()
        .filter(asked)
        .copied()
        .map(Some)
        .collect()
}

/// `columns` of the runs that fit, those after `after` first. One `SELECT` per status:
/// each reads its part of an index in the order of the answer, and SQLite merges them.
fn select(columns: &str, filter: &RunFilter, order: Order, after: Option<&RunCursor>) -> Query {
    let after = || after.map(cursor);
    let task = filter.task.as_ref();
    let mut query = Query::new(columns);
    if let Some(call) = &filter.call {
        // A call has few runs. The `+` keeps the search on the index by call.
        query.filter("i.call_id = ?", [call.to_string().into()]);
        if let Some(task) = task {
            query.filter("+i.task_id = ?", [task.to_string().into()]);
        }
        if !filter.statuses.is_empty() {
            let statuses = status_list(&filter.statuses);
            query.filter(&format!("+i.status IN ({statuses})"), []);
        }
        query.between(SUBMITTED, order, [None, None], after());
        return query;
    }
    for (n, status) in searches(task, &filter.statuses).into_iter().enumerate() {
        if n > 0 {
            query.add(" UNION ALL ");
            query.add(columns);
        }
        if let Some(task) = task {
            query.filter("i.task_id = ?", [task.to_string().into()]);
        }
        if let Some(status) = status {
            query.filter("i.status = ?", [status.to_string().into()]);
        }
        query.between(SUBMITTED, order, [None, None], after());
    }
    query
}

/// Where a look at the runs of a call stops. A task without arguments has one call for
/// all its runs, and no index knows their status too.
fn last_look(
    conn: &Connection,
    filter: &RunFilter,
    after: Option<&RunCursor>,
) -> RustvelloResult<Option<Line>> {
    let Some(call) = &filter.call else {
        return Ok(None);
    };
    if filter.task.is_none() && filter.statuses.is_empty() {
        return Ok(None);
    }
    let of_call = RunFilter::of_call(call.clone());
    let columns = "SELECT i.created_at, i.invocation_id FROM invocations i";
    select(columns, &of_call, Order::NewestFirst, after).last_look(conn, SUBMITTED)
}

pub(crate) fn list(
    conn: &Connection,
    filter: &RunFilter,
    after: Option<&RunCursor>,
    size: PageSize,
) -> RustvelloResult<Page<RunRow, RunCursor>> {
    let order = Order::NewestFirst;
    let last = last_look(conn, filter, after)?;
    let mut query = select(ROW, filter, order, after);
    if let Some(last) = &last {
        query.down_to(SUBMITTED, last);
    }
    query.page(FIRST_COLUMNS, order, size);
    let rows = query.rows(conn, read_row)?;
    let mut page = Page::of(rows, size, RunRow::cursor);
    if page.next.is_none() {
        page.next = last.map(|(at, id)| RunCursor::new(at, InvocationId::from_string(id)));
    }
    Ok(page)
}

pub(crate) fn count(conn: &Connection, filter: &RunFilter, most: u64) -> RustvelloResult<Count> {
    let columns = "SELECT 1 FROM invocations i";
    if filter.call.is_some() {
        let mut query = select(columns, filter, Order::NewestFirst, None);
        let Some(last) = last_look(conn, filter, None)? else {
            return query.count(conn, most);
        };
        query.down_to(SUBMITTED, &last);
        return Ok(Count::AtLeast(query.count(conn, most)?.number()));
    }
    let mut query = Query::new(columns);
    if let Some(task) = &filter.task {
        query.filter("i.task_id = ?", [task.to_string().into()]);
    }
    if !filter.statuses.is_empty() {
        let statuses = status_list(&filter.statuses);
        query.filter(&format!("i.status IN ({statuses})"), []);
    }
    query.count(conn, most)
}

pub(crate) fn count_by_status(
    conn: &Connection,
    task: Option<&TaskId>,
    most: u64,
) -> RustvelloResult<Vec<(InvocationStatus, Count)>> {
    let mut query = Query::new("");
    for (n, status) in ALL_STATUSES.iter().enumerate() {
        let next = if n > 0 { " UNION ALL " } else { "" };
        query.add(&format!(
            "{next}SELECT '{status}', (SELECT COUNT(*) FROM (SELECT 1 FROM invocations i"
        ));
        if let Some(task) = task {
            query.filter("i.task_id = ?", [task.to_string().into()]);
        }
        query.filter(&format!("i.status = '{status}'"), []);
        query.add(&format!(" LIMIT {}))", one_more(most)));
    }
    let mut counts = query.rows(conn, |row| {
        let found: i64 = get(row, 1)?;
        let status = parse_status(&get::<String>(row, 0)?)?;
        Ok((status, Count::up_to(found.unsigned_abs(), most)))
    })?;
    counts.retain(|(_, count)| count.number() > 0);
    Ok(counts)
}

/// The run submitted first. With arguments it looks at the runs that have them now.
pub(crate) fn find_existing(
    conn: &Connection,
    task: &TaskId,
    cc_args: Option<&SerializedArguments>,
    statuses: &[InvocationStatus],
) -> RustvelloResult<Option<InvocationId>> {
    if let Some(args) = cc_args {
        return places::first(conn, &task.to_string(), &args.cc_arg_pairs(), statuses);
    }
    let order = Order::OldestFirst;
    let filter = RunFilter::of_task(task.clone()).with_statuses(statuses);
    let columns = "SELECT i.created_at, i.invocation_id FROM invocations i";
    let mut query = select(columns, &filter, order, None);
    // One line more than needed, as for any page.
    query.page(FIRST_COLUMNS, order, PageSize::new(1));
    let found = query.rows(conn, |row| get::<String>(row, 1))?;
    Ok(found.into_iter().next().map(InvocationId::from_string))
}

/// Whether one of these runs has ended, or is unknown.
pub(crate) fn any_ended(conn: &Connection, ids: &str) -> RustvelloResult<bool> {
    conn.prepare_cached(&format!(
        "SELECT EXISTS (SELECT 1 FROM json_each(?1) w
             LEFT JOIN status_records s ON s.invocation_id = w.value
             WHERE s.status IS NULL OR s.status IN ({}))",
        crate::db::ended()
    ))
    .map_err(sql_err)?
    .query_row([ids], |row| row.get(0))
    .map_err(sql_err)
}

// ---------------------------------------------------------------------------
// The whole run and its call
// ---------------------------------------------------------------------------

const INVOCATION: &str = "SELECT i.invocation_id, i.task_id, i.call_id, i.status, i.created_at,
        i.updated_at, i.parent_invocation_id, i.workflow_id, i.workflow_type, i.workflow_depth,
        i.workflow_parent_id, i.traceparent, i.tracestate
    FROM invocations i";

fn read_invocation(row: &Row<'_>) -> RustvelloResult<InvocationDTO> {
    let run = |column| -> RustvelloResult<Option<InvocationId>> {
        Ok(get::<Option<String>>(row, column)?.map(InvocationId::from_string))
    };
    let task_id = parse_task(&get::<String>(row, 1)?)?;
    let workflow = match (run(7)?, get::<Option<String>>(row, 8)?) {
        (Some(workflow_id), Some(workflow_type)) => Some(WorkflowIdentity {
            workflow_id,
            workflow_type: parse_task(&workflow_type)?,
            parent_id: run(10)?,
            depth: read_depth(get(row, 9)?),
        }),
        _ => None,
    };
    Ok(InvocationDTO {
        invocation_id: InvocationId::from_string(get::<String>(row, 0)?),
        call_id: read_call_id(&task_id, &get::<String>(row, 2)?),
        task_id,
        status: parse_status(&get::<String>(row, 3)?)?,
        created_at: get_time(row, 4)?,
        updated_at: get_time(row, 5)?,
        parent_invocation_id: run(6)?,
        workflow,
        trace_context: TraceContextCarrier {
            traceparent: get(row, 11)?,
            tracestate: get(row, 12)?,
        },
    })
}

pub(crate) fn read_depth(depth: Option<i64>) -> u32 {
    u32::try_from(depth.unwrap_or(0)).unwrap_or(0)
}

pub(crate) fn invocations(
    conn: &Connection,
    ids: &[InvocationId],
) -> RustvelloResult<Vec<InvocationDTO>> {
    let mut query = Query::new(INVOCATION);
    query.filter(
        "i.invocation_id IN (SELECT value FROM json_each(?))",
        [id_list(ids)?.into()],
    );
    query.rows(conn, read_invocation)
}

fn of(of: &RunsOf) -> (&'static str, Value) {
    match of {
        RunsOf::Parent(id) => ("i.parent_invocation_id = ?", id.to_string().into()),
        RunsOf::Workflow(id) => ("i.workflow_id = ?", id.to_string().into()),
    }
}

pub(crate) fn related(
    conn: &Connection,
    runs: &RunsOf,
    after: Option<&RunCursor>,
    size: PageSize,
) -> RustvelloResult<Page<InvocationDTO, RunCursor>> {
    let order = Order::NewestFirst;
    let (condition, id) = of(runs);
    let mut query = Query::new(INVOCATION);
    query.filter(condition, [id]);
    query.between(SUBMITTED, order, [None, None], after.map(cursor));
    query.page(SUBMITTED, order, size);
    let rows = query.rows(conn, read_invocation)?;
    Ok(Page::of(rows, size, |run| {
        RunCursor::new(run.created_at, run.invocation_id.clone())
    }))
}

pub(crate) fn count_related(conn: &Connection, runs: &RunsOf, most: u64) -> RustvelloResult<Count> {
    let (condition, id) = of(runs);
    let mut query = Query::new("SELECT 1 FROM invocations i");
    query.filter(condition, [id]);
    query.count(conn, most)
}

pub(crate) fn calls(conn: &Connection, ids: &[CallId]) -> RustvelloResult<Vec<CallDTO>> {
    let texts: Vec<String> = ids.iter().map(ToString::to_string).collect();
    let mut query = Query::new("SELECT call_id, task_id, serialized_arguments FROM calls");
    query.filter(
        "call_id IN (SELECT value FROM json_each(?))",
        [id_list(&texts)?.into()],
    );
    query.rows(conn, |row| {
        let task_id = parse_task(&get::<String>(row, 1)?)?;
        let arguments = serde_json::from_str(&get::<String>(row, 2)?).map_err(|error| {
            RustvelloError::Serialization {
                message: error.to_string(),
            }
        })?;
        Ok(CallDTO {
            call_id: read_call_id(&task_id, &get::<String>(row, 0)?),
            task_id,
            serialized_arguments: SerializedArguments(arguments),
        })
    })
}

pub(crate) fn retries(conn: &Connection, id: &str) -> RustvelloResult<u32> {
    let retries = conn
        .prepare_cached("SELECT retry_count FROM retries WHERE invocation_id = ?1")
        .map_err(sql_err)?
        .query_row([id], |row| row.get(0))
        .optional()
        .map_err(sql_err)?;
    Ok(retries.unwrap_or(0))
}
