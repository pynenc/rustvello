//! The lists of the trigger store, in pages.

use chrono::{DateTime, Utc};
use rusqlite::types::Value;
use rusqlite::{Connection, Row};
use serde::de::DeserializeOwned;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{
    EventCursor, EventFilter, Order, Page, PageSize, TriggerRunCursor, TriggerRunFilter,
};
use rustvello_proto::trigger::{ConditionId, EventRecord, TriggerRunRecord, ValidCondition};

use crate::page::{distinct, get, next_values, Place, Query};

const EVENT: Place = Place {
    time: "event_timestamp",
    id: "event_id",
};

const RUN: Place = Place {
    time: "r.claimed_at",
    id: "r.trigger_run_id",
};

fn json<T: DeserializeOwned>(row: &Row<'_>, column: usize) -> RustvelloResult<T> {
    serde_json::from_str(&get::<String>(row, column)?).map_err(|error| {
        RustvelloError::Serialization {
            message: error.to_string(),
        }
    })
}

pub(super) fn satisfied(
    conn: &Connection,
    after: Option<&ConditionId>,
    size: PageSize,
) -> RustvelloResult<Page<ConditionId, ConditionId>> {
    let pending = " AND consumed_at IS NULL";
    let sql = distinct("trg_valid_conditions", "condition_id", pending);
    let ids = next_values(conn, &sql, after.map_or("", ConditionId::as_str), size)?;
    let ids = ids.into_iter().map(ConditionId::from).collect();
    Ok(Page::of(ids, size, ConditionId::clone))
}

pub(super) fn valid(
    conn: &Connection,
    condition: &ConditionId,
    after: Option<&str>,
    size: PageSize,
) -> RustvelloResult<Page<ValidCondition, String>> {
    let mut query = Query::new("SELECT valid_condition_id, context_json FROM trg_valid_conditions");
    query.filter("condition_id = ?", [condition.to_string().into()]);
    query.filter("consumed_at IS NULL", []);
    if let Some(after) = after {
        query.filter("valid_condition_id > ?", [after.to_owned().into()]);
    }
    query.add(&format!(
        " ORDER BY valid_condition_id LIMIT {}",
        size.and_one()
    ));
    let rows = query.rows(conn, |row| {
        Ok(ValidCondition {
            valid_condition_id: get(row, 0)?,
            condition_id: condition.clone(),
            context: json(row, 1)?,
        })
    })?;
    Ok(Page::of(rows, size, |valid| {
        valid.valid_condition_id.clone()
    }))
}

pub(super) fn events(
    conn: &Connection,
    filter: &EventFilter,
    after: Option<&EventCursor>,
    size: PageSize,
) -> RustvelloResult<Page<EventRecord, EventCursor>> {
    let order = Order::NewestFirst;
    // Those with an index come first: the list is read along the index of the first one.
    let mut conditions: Vec<(String, Vec<Value>)> = Vec::new();
    if let Some(emitter) = &filter.emitted_by {
        let emitter = emitter.to_string().into();
        conditions.push(("emitted_by_invocation_id = ?".to_owned(), vec![emitter]));
    }
    if let Some(code) = &filter.event_code {
        conditions.push(("event_code = ?".to_owned(), vec![code.clone().into()]));
    }
    // As text, not as a value: SQLite uses the index of the triggered ones only then.
    if filter.triggered == Some(true) {
        conditions.push(("triggered = 1".to_owned(), Vec::new()));
    }
    let others = conditions.split_off(conditions.len().min(1));
    let mut others: Vec<(String, Vec<Value>)> = others
        .into_iter()
        // The `+` keeps the search on the index of the first one.
        .map(|(condition, values)| (format!("+{condition}"), values))
        .collect();
    if filter.triggered == Some(false) {
        others.push(("triggered = 0".to_owned(), Vec::new()));
    }
    if let Some(matched) = filter.matched {
        others.push((format!("matched = {}", u8::from(matched)), Vec::new()));
    }

    let along_index = |columns: &str, start: Option<DateTime<Utc>>| {
        let mut query = Query::new(&format!("SELECT {columns} FROM trg_events"));
        for (condition, values) in &conditions {
            query.filter(condition, values.clone());
        }
        let after = after.map(|event| (event.at, event.id.clone().into()));
        query.between(EVENT, order, [start, filter.end], after);
        query
    };
    let last = if others.is_empty() {
        None
    } else {
        along_index("event_timestamp, event_id", filter.start).last_look(conn, EVENT)?
    };
    let mut query = along_index("event_json", filter.start.filter(|_| last.is_none()));
    if let Some(last) = &last {
        query.down_to(EVENT, last);
    }
    for (condition, values) in others {
        query.filter(&condition, values);
    }
    query.page(EVENT, order, size);
    let rows = query.rows(conn, |row| json::<EventRecord>(row, 0))?;
    let mut page = Page::of(rows, size, |event| {
        EventCursor::new(event.timestamp, event.event_id.clone())
    });
    if page.next.is_none() {
        page.next = last.map(|(at, id)| EventCursor::new(at, id));
    }
    Ok(page)
}

/// An event or a run took part in few trigger runs: those are found first, and sorted.
pub(super) fn trigger_runs(
    conn: &Connection,
    filter: &TriggerRunFilter,
    after: Option<&TriggerRunCursor>,
    size: PageSize,
) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
    let order = Order::NewestFirst;
    let event = filter.event_id.clone();
    let source = filter.source.as_ref().map(ToString::to_string);
    let mut lookups = [
        ("trg_trigger_run_events", "event_id", event),
        ("trg_trigger_run_sources", "invocation_id", source),
    ]
    .into_iter()
    .filter_map(|(table, column, id)| Some((table, column, id?)));
    let mut query = Query::new("SELECT r.run_json FROM ");
    if let Some((table, column, id)) = lookups.next() {
        query.add(&format!(
            "{table} l CROSS JOIN trg_trigger_runs r ON r.trigger_run_id = l.trigger_run_id"
        ));
        query.filter(&format!("l.{column} = ?"), [id.into()]);
    } else {
        query.add("trg_trigger_runs r");
    }
    for (table, column, id) in lookups {
        query.filter(
            &format!(
                "EXISTS (SELECT 1 FROM {table} o
                     WHERE o.trigger_run_id = r.trigger_run_id AND o.{column} = ?)"
            ),
            [id.into()],
        );
    }
    if let Some(started) = &filter.started {
        query.filter(
            "r.triggered_invocation_id = ?",
            [started.to_string().into()],
        );
    }
    runs_between(conn, query, order, [filter.start, filter.end], after, size)
}

/// Those whose invocation is not submitted yet, from an index that has no others. SQLite
/// would rather search them by `triggered_invocation_id IS NULL`, and sort them all.
pub(super) fn pending_runs(
    conn: &Connection,
    after: Option<&TriggerRunCursor>,
    size: PageSize,
) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
    let mut query =
        Query::new("SELECT r.run_json FROM trg_trigger_runs r INDEXED BY idx_trg_runs_open");
    query.filter("r.triggered_invocation_id IS NULL", []);
    query.filter("r.planned_invocation_id IS NOT NULL", []);
    runs_between(conn, query, Order::OldestFirst, [None, None], after, size)
}

fn runs_between(
    conn: &Connection,
    mut query: Query,
    order: Order,
    range: [Option<DateTime<Utc>>; 2],
    after: Option<&TriggerRunCursor>,
    size: PageSize,
) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
    let after = after.map(|run| (run.claimed, run.id.to_string().into()));
    query.between(RUN, order, range, after);
    query.page(RUN, order, size);
    let rows = query.rows(conn, |row| json::<TriggerRunRecord>(row, 0))?;
    Ok(Page::of(rows, size, |run| {
        TriggerRunCursor::new(run.claimed_at, run.trigger_run_id.clone())
    }))
}
