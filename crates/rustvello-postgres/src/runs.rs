//! Questions about runs, for the orchestrator and the state backend: lists, counts, and
//! many at once.

use chrono::{DateTime, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{Count, Order, Page, PageSize, RunCursor, RunFilter, RunRow, RunsOf};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier, WorkflowIdentity};
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};
use tokio_postgres::Row;

use crate::db::{ended, names, parse_status, parse_task, Database};
use crate::orchestrator::places;
use crate::page::{one_more, read_count, value, Line, Place, Query, Value};

const SUBMITTED: Place = Place {
    time: "i.created_at",
    id: "i.invocation_id COLLATE \"C\"",
};

/// The same two in the answer of [`runs`].
const FOUND: Place = Place {
    time: "r.created_at",
    id: "r.line",
};

/// `line` is the id as the lists sort it. The other one finds rows of other tables: their
/// indexes have the order of the database.
const RUN: &str = "SELECT i.created_at, i.invocation_id, i.invocation_id COLLATE \"C\" AS line, \
        i.task_id, i.call_id, i.status, i.updated_at \
    FROM invocations i";

fn cursor(after: &RunCursor) -> (DateTime<Utc>, Value) {
    (after.submitted, value(after.id.to_string()))
}

fn read_run(row: &Row) -> RustvelloResult<RunRow> {
    Ok(RunRow {
        submitted: row.get(0),
        invocation_id: InvocationId::from_string(row.get::<_, String>(1)),
        task_id: parse_task(row.get(2))?,
        call_id: parse_call(row.get(3))?,
        status: parse_status(row.get(4))?,
        since: row.get(5),
        runner_id: row.get::<_, Option<String>>(6).map(RunnerId::from_string),
    })
}

fn parse_call(text: &str) -> RustvelloResult<CallId> {
    text.parse()
        .map_err(|e| RustvelloError::state_backend(format!("invalid call_id in database: {e}")))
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

/// Adds the first `lines` runs that fit, those after `after` first, as `r`. One search per
/// status: each reads its part of an index in the order of the answer, and no more of it
/// than the answer can need. Those of a call end at `last`, where the page stops to look.
fn runs(
    query: &mut Query,
    filter: &RunFilter,
    order: Order,
    after: Option<&RunCursor>,
    last: Option<&Line>,
    lines: usize,
) {
    let after = || after.map(cursor);
    let task = filter.task.as_ref().map(|task| ("i.task_id = ?", task));
    if let Some(call) = &filter.call {
        query.add("(", []);
        query.add(RUN, []);
        query.filter("i.call_id = ?", [value(call.to_string())]);
        if let Some((is_of, task)) = task {
            query.filter(is_of, [value(task.to_string())]);
        }
        if !filter.statuses.is_empty() {
            query.filter("i.status = ANY(?)", [value(names(&filter.statuses))]);
        }
        query.between(SUBMITTED, order, [None, None], after());
        if let Some(last) = last {
            query.down_to(SUBMITTED, last);
        }
        query.first(SUBMITTED, order, lines);
        query.add(") r", []);
        return;
    }
    query.add("(SELECT * FROM (", []);
    for (n, status) in searches(filter.task.as_ref(), &filter.statuses)
        .into_iter()
        .enumerate()
    {
        query.add(if n > 0 { " UNION ALL (" } else { "(" }, []);
        query.add(RUN, []);
        if let Some((is_of, task)) = task {
            query.filter(is_of, [value(task.to_string())]);
        }
        if let Some(status) = status {
            query.filter("i.status = ?", [value(status.to_string())]);
        }
        query.between(SUBMITTED, order, [None, None], after());
        query.first(SUBMITTED, order, lines);
        query.add(")", []);
    }
    query.add(") r", []);
    query.first(FOUND, order, lines);
    query.add(") r", []);
}

/// Where a look at the runs of a call stops. A task without arguments has one call for
/// all its runs, and no index knows their status too. `None`: every run that it reads
/// fits.
pub(crate) fn last_look(filter: &RunFilter, after: Option<&RunCursor>) -> Option<Query> {
    let call = filter.call.as_ref()?;
    if filter.task.is_none() && filter.statuses.is_empty() {
        return None;
    }
    let mut query = Query::new("SELECT i.created_at, i.invocation_id FROM invocations i");
    query.filter("i.call_id = ?", [value(call.to_string())]);
    let after = after.map(cursor);
    query.between(SUBMITTED, Order::NewestFirst, [None, None], after);
    query.last_look(SUBMITTED);
    Some(query)
}

async fn find_last_look(
    db: &Database,
    filter: &RunFilter,
    after: Option<&RunCursor>,
) -> RustvelloResult<Option<Line>> {
    match last_look(filter, after) {
        Some(look) => look.line(db).await,
        None => Ok(None),
    }
}

/// The status is that of `invocations`, which the search went by. A run without a status
/// record came in through the state backend alone.
pub(crate) fn page_of_runs(
    filter: &RunFilter,
    after: Option<&RunCursor>,
    last: Option<&Line>,
    size: PageSize,
) -> Query {
    let order = Order::NewestFirst;
    let mut query = Query::new(
        "SELECT r.created_at, r.invocation_id, r.task_id, r.call_id, r.status, \
             COALESCE(s.timestamp, r.updated_at), s.runner_id FROM ",
    );
    runs(&mut query, filter, order, after, last, size.and_one());
    query.add(
        " LEFT JOIN status_records s ON s.invocation_id = r.invocation_id",
        [],
    );
    query.order_by(FOUND, order);
    query
}

pub(crate) async fn list(
    db: &Database,
    filter: &RunFilter,
    after: Option<&RunCursor>,
    size: PageSize,
) -> RustvelloResult<Page<RunRow, RunCursor>> {
    let last = find_last_look(db, filter, after).await?;
    let rows = page_of_runs(filter, after, last.as_ref(), size)
        .rows(db)
        .await?;
    let rows = rows
        .iter()
        .map(read_run)
        .collect::<RustvelloResult<Vec<_>>>()?;
    let mut page = Page::of(rows, size, RunRow::cursor);
    if page.next.is_none() {
        page.next = last.map(|(at, id)| RunCursor::new(at, InvocationId::from_string(id)));
    }
    Ok(page)
}

pub(crate) async fn count(db: &Database, filter: &RunFilter, most: u64) -> RustvelloResult<Count> {
    let mut query = matching(filter);
    let Some(last) = find_last_look(db, filter, None).await? else {
        return query.count(db, most).await;
    };
    query.down_to(SUBMITTED, &last);
    Ok(Count::AtLeast(query.count(db, most).await?.number()))
}

pub(crate) fn matching(filter: &RunFilter) -> Query {
    let mut query = Query::new("SELECT 1 FROM invocations i");
    if let Some(call) = &filter.call {
        query.filter("i.call_id = ?", [value(call.to_string())]);
    }
    if let Some(task) = &filter.task {
        query.filter("i.task_id = ?", [value(task.to_string())]);
    }
    if !filter.statuses.is_empty() {
        query.filter("i.status = ANY(?)", [value(names(&filter.statuses))]);
    }
    query
}

/// One count per status, each planned for its status: as one question for all of them the
/// server would read the whole table for each status that no run has.
pub(crate) fn by_status(task: Option<&TaskId>, most: u64) -> Query {
    let mut query = Query::new("");
    for (n, status) in ALL_STATUSES.iter().enumerate() {
        query.add(if n > 0 { " UNION ALL " } else { "" }, []);
        query.add(
            "SELECT ?::text, (SELECT COUNT(*) FROM (SELECT 1 FROM invocations i",
            [value(status.to_string())],
        );
        if let Some(task) = task {
            query.filter("i.task_id = ?", [value(task.to_string())]);
        }
        query.filter("i.status = ?", [value(status.to_string())]);
        query.add(" LIMIT ?) found)", [value(one_more(most))]);
    }
    query
}

pub(crate) async fn count_by_status(
    db: &Database,
    task: Option<&TaskId>,
    most: u64,
) -> RustvelloResult<Vec<(InvocationStatus, Count)>> {
    let rows = by_status(task, most).rows(db).await?;
    let mut counts = rows
        .iter()
        .map(|row| Ok((parse_status(row.get(0))?, read_count(row, 1, most))))
        .collect::<RustvelloResult<Vec<_>>>()?;
    counts.retain(|(_, count)| count.number() > 0);
    Ok(counts)
}

/// The run submitted first. With arguments it looks at the runs that have them now.
pub(crate) fn existing(
    task: &TaskId,
    cc_args: Option<&SerializedArguments>,
    statuses: &[InvocationStatus],
) -> Query {
    if let Some(args) = cc_args {
        return places::first(&task.to_string(), &args.cc_arg_pairs(), statuses);
    }
    let filter = RunFilter::of_task(task.clone()).with_statuses(statuses);
    let mut query = Query::new("SELECT r.invocation_id FROM ");
    runs(&mut query, &filter, Order::OldestFirst, None, None, 1);
    query
}

pub(crate) async fn find_existing(
    db: &Database,
    task: &TaskId,
    cc_args: Option<&SerializedArguments>,
    statuses: &[InvocationStatus],
) -> RustvelloResult<Option<InvocationId>> {
    let found = existing(task, cc_args, statuses).rows(db).await?;
    Ok(found
        .first()
        .map(|row| InvocationId::from_string(row.get::<_, String>(0))))
}

/// Whether one of these runs has ended, or is unknown.
pub(crate) async fn any_ended(db: &Database, ids: &[String]) -> RustvelloResult<bool> {
    let client = db.conn().await?;
    let row = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM unnest($1::text[]) AS w(id) WHERE COALESCE((\
                 SELECT s.status = ANY($2::text[]) FROM status_records s \
                 WHERE s.invocation_id = w.id), TRUE))",
            &[&ids, &ended()],
        )
        .await?;
    Ok(row.get(0))
}

// ---------------------------------------------------------------------------
// The whole run and its call
// ---------------------------------------------------------------------------

/// The columns of [`read_invocation`], of the table `invocations i`.
pub(crate) const INVOCATION: &str = "i.invocation_id, i.task_id, i.call_id, i.status, \
    i.created_at, i.updated_at, i.parent_invocation_id, i.workflow_id, i.workflow_type, \
    i.workflow_depth, i.workflow_parent_id, i.traceparent, i.tracestate";

/// How many columns [`INVOCATION`] has.
pub(crate) const INVOCATION_COLUMNS: usize = 13;

/// The columns of [`read_call`], of the table `calls c`.
pub(crate) const CALL: &str = "c.call_id, c.task_id, c.serialized_arguments";

fn run_at(row: &Row, column: usize) -> Option<InvocationId> {
    row.get::<_, Option<String>>(column)
        .map(InvocationId::from_string)
}

pub(crate) fn read_invocation(row: &Row) -> RustvelloResult<InvocationDTO> {
    let workflow = match (run_at(row, 7), row.get::<_, Option<&str>>(8)) {
        (Some(workflow_id), Some(workflow_type)) => Some(WorkflowIdentity {
            workflow_id,
            workflow_type: parse_task(workflow_type)?,
            parent_id: run_at(row, 10),
            depth: read_depth(row.get(9)),
        }),
        _ => None,
    };
    Ok(InvocationDTO {
        invocation_id: InvocationId::from_string(row.get::<_, String>(0)),
        task_id: parse_task(row.get(1))?,
        call_id: parse_call(row.get(2))?,
        status: parse_status(row.get(3))?,
        created_at: row.get(4),
        updated_at: row.get(5),
        parent_invocation_id: run_at(row, 6),
        workflow,
        trace_context: TraceContextCarrier {
            traceparent: row.get(11),
            tracestate: row.get(12),
        },
    })
}

pub(crate) fn read_depth(depth: Option<i32>) -> u32 {
    u32::try_from(depth.unwrap_or(0)).unwrap_or(0)
}

/// The call that begins at column `first`.
pub(crate) fn read_call(row: &Row, first: usize) -> RustvelloResult<CallDTO> {
    let arguments = serde_json::from_str(row.get(first + 2)).map_err(|error| {
        RustvelloError::Serialization {
            message: error.to_string(),
        }
    })?;
    Ok(CallDTO {
        call_id: parse_call(row.get(first))?,
        task_id: parse_task(row.get(first + 1))?,
        serialized_arguments: SerializedArguments(arguments),
    })
}

pub(crate) async fn invocations(
    db: &Database,
    ids: &[InvocationId],
) -> RustvelloResult<Vec<InvocationDTO>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
    let mut query = Query::new(&format!("SELECT {INVOCATION} FROM invocations i"));
    query.filter("i.invocation_id = ANY(?)", [value(ids)]);
    query.rows(db).await?.iter().map(read_invocation).collect()
}

pub(crate) async fn calls(db: &Database, ids: &[CallId]) -> RustvelloResult<Vec<CallDTO>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
    let mut query = Query::new(&format!("SELECT {CALL} FROM calls c"));
    query.filter("c.call_id = ANY(?)", [value(ids)]);
    let rows = query.rows(db).await?;
    rows.iter().map(|row| read_call(row, 0)).collect()
}

fn of(runs: &RunsOf) -> (&'static str, Value) {
    match runs {
        RunsOf::Parent(id) => ("i.parent_invocation_id = ?", value(id.to_string())),
        RunsOf::Workflow(id) => ("i.workflow_id = ?", value(id.to_string())),
    }
}

pub(crate) fn page_related(runs: &RunsOf, after: Option<&RunCursor>, size: PageSize) -> Query {
    let order = Order::NewestFirst;
    let (condition, id) = of(runs);
    let mut query = Query::new(&format!("SELECT {INVOCATION} FROM invocations i"));
    query.filter(condition, [id]);
    query.between(SUBMITTED, order, [None, None], after.map(cursor));
    query.page(SUBMITTED, order, size);
    query
}

pub(crate) async fn related(
    db: &Database,
    runs: &RunsOf,
    after: Option<&RunCursor>,
    size: PageSize,
) -> RustvelloResult<Page<InvocationDTO, RunCursor>> {
    let rows = page_related(runs, after, size).rows(db).await?;
    let rows = rows
        .iter()
        .map(read_invocation)
        .collect::<RustvelloResult<Vec<_>>>()?;
    Ok(Page::of(rows, size, |run| {
        RunCursor::new(run.created_at, run.invocation_id.clone())
    }))
}

pub(crate) async fn count_related(
    db: &Database,
    runs: &RunsOf,
    most: u64,
) -> RustvelloResult<Count> {
    let (condition, id) = of(runs);
    let mut query = Query::new("SELECT 1 FROM invocations i");
    query.filter(condition, [id]);
    query.count(db, most).await
}
