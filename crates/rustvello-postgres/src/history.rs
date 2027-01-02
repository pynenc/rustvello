//! Histories in pages. An entry is known by its row id, which grows with every entry
//! written.

use chrono::{DateTime, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{Count, HistoryCursor, Order, Page, PageSize, TimeRange};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatusRecord;
use tokio_postgres::Row;

use crate::db::{parse_status, Database};
use crate::page::{limit, value, Place, Query, Value};

const COLUMNS: &str = "h.id, h.invocation_id, h.status, h.runner_id, h.timestamp, h.message, \
    h.history_timestamp";

/// As in the indexes `idx_history_by_time` and `idx_history_attempts`.
const WRITTEN: Place = Place {
    time: "COALESCE(h.history_timestamp, h.timestamp)",
    id: "h.id",
};

/// What every attempt of a runner has once. The status is part of the text: a list of a
/// runner always reads the index of these entries only.
const ATTEMPTS: &str = "h.status = 'RUNNING' AND h.runner_id = ?";

type Entry = (i64, InvocationHistory);

fn read(row: &Row) -> RustvelloResult<Entry> {
    let runner_id = row.get::<_, Option<String>>(3).map(RunnerId::from_string);
    let entry = InvocationHistory {
        invocation_id: InvocationId::from_string(row.get::<_, String>(1)),
        status_record: InvocationStatusRecord {
            status: parse_status(row.get(2))?,
            runner_id: runner_id.clone(),
            timestamp: row.get(4),
        },
        message: row.get(5),
        runner_id,
        registered_by_inv_id: None,
        history_timestamp: row.get(6),
    };
    Ok((row.get(0), entry))
}

fn cursor((id, entry): &Entry) -> HistoryCursor {
    let at = entry
        .history_timestamp
        .unwrap_or(entry.status_record.timestamp);
    HistoryCursor::new(at, id.to_string())
}

fn row_id(cursor: &HistoryCursor) -> RustvelloResult<i64> {
    let no_entry = |_| RustvelloError::Configuration {
        message: format!(
            "{:?} names no entry of a history; start again at the first page",
            cursor.entry
        ),
    };
    cursor.entry.parse().map_err(no_entry)
}

fn place(after: Option<&HistoryCursor>) -> RustvelloResult<Option<(DateTime<Utc>, Value)>> {
    after
        .map(|after| Ok((after.at, value(row_id(after)?))))
        .transpose()
}

async fn entries(db: &Database, query: &Query) -> RustvelloResult<Vec<Entry>> {
    query.rows(db).await?.iter().map(read).collect()
}

async fn page(
    db: &Database,
    query: &Query,
    size: PageSize,
) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
    let rows = entries(db, query).await?;
    Ok(Page::of(rows, size, cursor).map(|(_, entry)| entry))
}

pub(crate) fn of_run(
    id: &InvocationId,
    after: Option<&HistoryCursor>,
    size: PageSize,
    order: Order,
) -> RustvelloResult<Query> {
    let (sign, direction) = match order {
        Order::OldestFirst => (">", "ASC"),
        Order::NewestFirst => ("<", "DESC"),
    };
    let mut query = Query::new(&format!("SELECT {COLUMNS} FROM history h"));
    query.filter("h.invocation_id = ?", [value(id.to_string())]);
    if let Some(after) = after {
        query.filter(&format!("h.id {sign} ?"), [value(row_id(after)?)]);
    }
    query.add(
        &format!(" ORDER BY h.id {direction} LIMIT ?"),
        [value(limit(size.and_one()))],
    );
    Ok(query)
}

pub(crate) async fn list_of_run(
    db: &Database,
    id: &InvocationId,
    after: Option<&HistoryCursor>,
    size: PageSize,
    order: Order,
) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
    page(db, &of_run(id, after, size, order)?, size).await
}

/// The last entries of each run: one search per run in the index by run.
pub(crate) fn of_runs(ids: &[InvocationId], most: PageSize) -> Query {
    let mut ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
    ids.sort_unstable();
    ids.dedup();
    let mut query = Query::new(&format!("SELECT {COLUMNS} FROM "));
    query.add(
        "unnest(?::text[]) AS w(id) CROSS JOIN LATERAL (
             SELECT * FROM history l WHERE l.invocation_id = w.id
             ORDER BY l.id DESC LIMIT ?) h",
        [value(ids), value(limit(most.get()))],
    );
    query
}

pub(crate) async fn list_of_runs(
    db: &Database,
    ids: &[InvocationId],
    most: PageSize,
) -> RustvelloResult<Vec<(InvocationId, Vec<InvocationHistory>)>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut rows = entries(db, &of_runs(ids, most)).await?;
    rows.sort_unstable_by(|(left_id, left), (right_id, right)| {
        (&left.invocation_id, left_id).cmp(&(&right.invocation_id, right_id))
    });
    let mut found: Vec<(InvocationId, Vec<InvocationHistory>)> = Vec::new();
    for (_, entry) in rows {
        match found.last_mut() {
            Some((id, entries)) if *id == entry.invocation_id => entries.push(entry),
            _ => found.push((entry.invocation_id.clone(), vec![entry])),
        }
    }
    Ok(found)
}

/// The starts of this runner, the last one first.
pub(crate) fn attempts(
    runner_id: &str,
    after: Option<&HistoryCursor>,
    size: PageSize,
) -> RustvelloResult<Query> {
    let order = Order::NewestFirst;
    let mut query = Query::new(&format!("SELECT {COLUMNS} FROM history h"));
    query.filter(ATTEMPTS, [value(runner_id.to_owned())]);
    query.between(WRITTEN, order, [None, None], place(after)?);
    query.page(WRITTEN, order, size);
    Ok(query)
}

pub(crate) async fn list_attempts(
    db: &Database,
    runner_id: &str,
    after: Option<&HistoryCursor>,
    size: PageSize,
) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
    page(db, &attempts(runner_id, after, size)?, size).await
}

pub(crate) async fn count_attempts(
    db: &Database,
    runner_id: &str,
    most: u64,
) -> RustvelloResult<Count> {
    let mut query = Query::new("SELECT 1 FROM history h");
    query.filter(ATTEMPTS, [value(runner_id.to_owned())]);
    query.count(db, most).await
}

pub(crate) fn between(
    range: TimeRange,
    after: Option<&HistoryCursor>,
    size: PageSize,
    order: Order,
) -> RustvelloResult<Query> {
    let mut query = Query::new(&format!("SELECT {COLUMNS} FROM history h"));
    let range = [Some(range.start), Some(range.end)];
    query.between(WRITTEN, order, range, place(after)?);
    query.page(WRITTEN, order, size);
    Ok(query)
}

pub(crate) async fn list_between(
    db: &Database,
    range: TimeRange,
    after: Option<&HistoryCursor>,
    size: PageSize,
    order: Order,
) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
    page(db, &between(range, after, size, order)?, size).await
}
