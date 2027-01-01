//! Histories in pages. An entry is known by its row id, which grows with every entry
//! written.

use rusqlite::types::Value;
use rusqlite::{Connection, Row};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{Count, HistoryCursor, Order, Page, PageSize, TimeRange};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatusRecord;

use crate::db::{id_list, parse_status, parse_timestamp};
use crate::page::{get, get_time, limit, Place, Query};

const COLUMNS: &str = "h.id, h.invocation_id, h.status, h.runner_id, h.timestamp, h.message,
    h.history_timestamp";

/// As in the indexes `idx_history_timestamp` and `idx_history_attempts`.
const WRITTEN: Place = Place {
    time: "COALESCE(h.history_timestamp, h.timestamp)",
    id: "h.id",
};

/// What every attempt of a runner has once. The status is part of the text, or SQLite
/// would not use the index of these entries only.
const ATTEMPTS: &str = "h.status = 'RUNNING' AND h.runner_id = ?";

const ATTEMPTS_INDEX: &str = "INDEXED BY idx_history_attempts";

type Entry = (i64, InvocationHistory);

fn read(row: &Row<'_>) -> RustvelloResult<Entry> {
    let runner_id = get::<Option<String>>(row, 3)?.map(RunnerId::from_string);
    let entry = InvocationHistory {
        invocation_id: InvocationId::from_string(get::<String>(row, 1)?),
        status_record: InvocationStatusRecord {
            status: parse_status(&get::<String>(row, 2)?)?,
            runner_id: runner_id.clone(),
            timestamp: get_time(row, 4)?,
        },
        message: get(row, 5)?,
        runner_id,
        registered_by_inv_id: None,
        history_timestamp: get::<Option<String>>(row, 6)?
            .as_deref()
            .map(parse_timestamp)
            .transpose()?,
    };
    Ok((get(row, 0)?, entry))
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

fn page(rows: Vec<Entry>, size: PageSize) -> Page<InvocationHistory, HistoryCursor> {
    Page::of(rows, size, cursor).map(|(_, entry)| entry)
}

pub(crate) fn of_run(
    conn: &Connection,
    id: &InvocationId,
    after: Option<&HistoryCursor>,
    size: PageSize,
    order: Order,
) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
    let (sign, direction) = match order {
        Order::OldestFirst => (">", "ASC"),
        Order::NewestFirst => ("<", "DESC"),
    };
    let mut query = Query::new(&format!("SELECT {COLUMNS} FROM history h"));
    query.filter("h.invocation_id = ?", [id.to_string().into()]);
    if let Some(after) = after {
        query.filter(&format!("h.id {sign} ?"), [row_id(after)?.into()]);
    }
    query.add(&format!(
        " ORDER BY h.id {direction} LIMIT {}",
        size.and_one()
    ));
    Ok(page(query.rows(conn, read)?, size))
}

/// The last entries of each run: one search per run in the index by run.
pub(crate) fn of_runs(
    conn: &Connection,
    ids: &[InvocationId],
    most: PageSize,
) -> RustvelloResult<Vec<(InvocationId, Vec<InvocationHistory>)>> {
    let mut query = Query::new(&format!(
        "SELECT {COLUMNS} FROM json_each(?) w CROSS JOIN history h ON h.id IN (
             SELECT l.id FROM history l WHERE l.invocation_id = w.value
             ORDER BY l.id DESC LIMIT {})",
        limit(most.get())
    ));
    query.values([id_list(ids)?.into()]);
    let mut rows = query.rows(conn, read)?;
    rows.sort_unstable_by(|(left_id, left), (right_id, right)| {
        (&left.invocation_id, left_id).cmp(&(&right.invocation_id, right_id))
    });
    // A run that was asked for twice.
    rows.dedup_by_key(|(id, _)| *id);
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
    conn: &Connection,
    runner_id: &str,
    after: Option<&HistoryCursor>,
    size: PageSize,
) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
    let order = Order::NewestFirst;
    let mut query = Query::new(&format!("SELECT {COLUMNS} FROM history h {ATTEMPTS_INDEX}"));
    query.filter(ATTEMPTS, [runner_id.to_owned().into()]);
    query.between(WRITTEN, order, [None, None], place(after)?);
    query.page(WRITTEN, order, size);
    Ok(page(query.rows(conn, read)?, size))
}

pub(crate) fn count_attempts(
    conn: &Connection,
    runner_id: &str,
    most: u64,
) -> RustvelloResult<Count> {
    let mut query = Query::new(&format!("SELECT 1 FROM history h {ATTEMPTS_INDEX}"));
    query.filter(ATTEMPTS, [runner_id.to_owned().into()]);
    query.count(conn, most)
}

pub(crate) fn between(
    conn: &Connection,
    range: TimeRange,
    after: Option<&HistoryCursor>,
    size: PageSize,
    order: Order,
) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
    let mut query = Query::new(&format!("SELECT {COLUMNS} FROM history h"));
    let range = [Some(range.start), Some(range.end)];
    query.between(WRITTEN, order, range, place(after)?);
    query.page(WRITTEN, order, size);
    Ok(page(query.rows(conn, read)?, size))
}

fn place(
    after: Option<&HistoryCursor>,
) -> RustvelloResult<Option<(chrono::DateTime<chrono::Utc>, Value)>> {
    after
        .map(|after| Ok((after.at, row_id(after)?.into())))
        .transpose()
}
