//! The lists of the trigger store, in pages.

use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use tokio_postgres::Row;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{
    EventCursor, EventFilter, Order, Page, PageSize, TriggerRunCursor, TriggerRunFilter,
};
use rustvello_proto::trigger::{ConditionId, EventRecord, TriggerRunRecord, ValidCondition};

use crate::db::Database;
use crate::page::{self, limit, value, Line, Place, Query};

const EVENT: Place = Place {
    time: "event_timestamp",
    id: "event_id COLLATE \"C\"",
};

const RUN: Place = Place {
    time: "r.claimed_at",
    id: "r.trigger_run_id COLLATE \"C\"",
};

fn json<T: DeserializeOwned>(row: &Row, column: usize) -> RustvelloResult<T> {
    serde_json::from_str(row.get(column)).map_err(|error| RustvelloError::Serialization {
        message: error.to_string(),
    })
}

/// The conditions that have a pending valid one, each once.
pub(crate) fn satisfied(after: Option<&ConditionId>, size: PageSize) -> Query {
    page::distinct(
        "trg_valid_conditions",
        "condition_id",
        " AND consumed_at IS NULL",
        after.map_or("", ConditionId::as_str),
        size.and_one(),
    )
}

pub(super) async fn list_satisfied(
    db: &Database,
    after: Option<&ConditionId>,
    size: PageSize,
) -> RustvelloResult<Page<ConditionId, ConditionId>> {
    let rows = satisfied(after, size).rows(db).await?;
    let ids = rows
        .iter()
        .map(|row| ConditionId::from(row.get::<_, String>(0)))
        .collect();
    Ok(Page::of(ids, size, ConditionId::clone))
}

/// The pending valid ones of one condition.
pub(crate) fn valid(condition: &ConditionId, after: Option<&str>, size: PageSize) -> Query {
    let mut query = Query::new("SELECT valid_condition_id, context_json FROM trg_valid_conditions");
    query.filter(
        "condition_id COLLATE \"C\" = ?",
        [value(condition.to_string())],
    );
    query.filter("consumed_at IS NULL", []);
    if let Some(after) = after {
        query.filter(
            "valid_condition_id COLLATE \"C\" > ?",
            [value(after.to_owned())],
        );
    }
    query.add(
        " ORDER BY valid_condition_id COLLATE \"C\" LIMIT ?",
        [value(limit(size.and_one()))],
    );
    query
}

pub(super) async fn list_valid(
    db: &Database,
    condition: &ConditionId,
    after: Option<&str>,
    size: PageSize,
) -> RustvelloResult<Page<ValidCondition, String>> {
    let rows = valid(condition, after, size).rows(db).await?;
    let rows = rows
        .iter()
        .map(|row| {
            Ok(ValidCondition {
                valid_condition_id: row.get(0),
                condition_id: condition.clone(),
                context: json(row, 1)?,
            })
        })
        .collect::<RustvelloResult<Vec<_>>>()?;
    Ok(Page::of(rows, size, |valid| {
        valid.valid_condition_id.clone()
    }))
}

/// A condition of a list, with its value if it has one.
type Condition = (&'static str, Option<String>);

/// The condition along whose index the events are read, if one has an index, and the
/// others.
fn conditions(filter: &EventFilter) -> (Option<Condition>, Vec<Condition>) {
    let emitter = filter.emitted_by.as_ref().map(ToString::to_string);
    let with_index = [
        emitter.map(|id| ("emitted_by_invocation_id = ?", Some(id))),
        filter
            .event_code
            .clone()
            .map(|code| ("event_code = ?", Some(code))),
        // As text, not as a value: only then can the index of the triggered ones serve.
        (filter.triggered == Some(true)).then_some(("triggered", None)),
    ];
    let without = [
        (filter.triggered == Some(false)).then_some(("NOT triggered", None)),
        filter
            .matched
            .map(|matched| (if matched { "matched" } else { "NOT matched" }, None)),
    ];
    let mut with_index = with_index.into_iter().flatten();
    let first = with_index.next();
    let others = with_index.chain(without.into_iter().flatten()).collect();
    (first, others)
}

fn along_index(
    columns: &str,
    condition: Option<Condition>,
    range: [Option<DateTime<Utc>>; 2],
    after: Option<&EventCursor>,
) -> Query {
    let mut query = Query::new(&format!("SELECT {columns} FROM trg_events"));
    if let Some((condition, text)) = condition {
        query.filter(condition, text.map(value));
    }
    let after = after.map(|event| (event.at, value(event.id.clone())));
    query.between(EVENT, Order::NewestFirst, range, after);
    query
}

/// Where a page of events stops to look. `None`: every event that it reads fits.
pub(crate) fn last_look(filter: &EventFilter, after: Option<&EventCursor>) -> Option<Query> {
    let (along, others) = conditions(filter);
    if others.is_empty() {
        return None;
    }
    let range = [filter.start, filter.end];
    let mut query = along_index("event_timestamp, event_id", along, range, after);
    query.last_look(EVENT);
    Some(query)
}

/// The events down to `last`, where the page stops to look.
pub(crate) fn events(
    filter: &EventFilter,
    last: Option<&Line>,
    after: Option<&EventCursor>,
    size: PageSize,
) -> Query {
    let (along, others) = conditions(filter);
    // Of two limits on one side only the closer one, as in `between`.
    let start = filter.start.filter(|_| last.is_none());
    let mut query = along_index("event_json", along, [start, filter.end], after);
    if let Some(last) = last {
        query.down_to(EVENT, last);
    }
    for (condition, text) in others {
        query.filter(condition, text.map(value));
    }
    query.page(EVENT, Order::NewestFirst, size);
    query
}

pub(super) async fn list_events(
    db: &Database,
    filter: &EventFilter,
    after: Option<&EventCursor>,
    size: PageSize,
) -> RustvelloResult<Page<EventRecord, EventCursor>> {
    let last = match last_look(filter, after) {
        Some(look) => look.line(db).await?,
        None => None,
    };
    let rows = events(filter, last.as_ref(), after, size).rows(db).await?;
    let events = rows
        .iter()
        .map(|row| json::<EventRecord>(row, 0))
        .collect::<RustvelloResult<Vec<_>>>()?;
    let mut page = Page::of(events, size, |event| {
        EventCursor::new(event.timestamp, event.event_id.clone())
    });
    if page.next.is_none() {
        page.next = last.map(|(at, id)| EventCursor::new(at, id));
    }
    Ok(page)
}

/// An event or a run took part in few trigger runs: those are found first, and sorted.
pub(crate) fn trigger_runs(
    filter: &TriggerRunFilter,
    after: Option<&TriggerRunCursor>,
    size: PageSize,
) -> Query {
    let event = filter.event_id.clone();
    let source = filter.source.as_ref().map(ToString::to_string);
    let lookups = [
        ("trg_trigger_run_events", "event_id", event),
        ("trg_trigger_run_sources", "invocation_id", source),
    ];
    let mut query = Query::new("SELECT r.run_json FROM trg_trigger_runs r");
    for (table, column, id) in lookups {
        if let Some(id) = id {
            query.filter(
                &format!(
                    "r.trigger_run_id = ANY (ARRAY(\
                         SELECT o.trigger_run_id FROM {table} o WHERE o.{column} = ?))"
                ),
                [value(id)],
            );
        }
    }
    if let Some(started) = &filter.started {
        query.filter(
            "r.triggered_invocation_id = ?",
            [value(started.to_string())],
        );
    }
    let range = [filter.start, filter.end];
    runs_between(query, Order::NewestFirst, range, after, size)
}

/// Those whose invocation is not submitted yet, from an index that has no others.
pub(crate) fn pending_runs(after: Option<&TriggerRunCursor>, size: PageSize) -> Query {
    let mut query = Query::new("SELECT r.run_json FROM trg_trigger_runs r");
    query.filter("r.triggered_invocation_id IS NULL", []);
    query.filter("r.planned_invocation_id IS NOT NULL", []);
    runs_between(query, Order::OldestFirst, [None, None], after, size)
}

fn runs_between(
    mut query: Query,
    order: Order,
    range: [Option<DateTime<Utc>>; 2],
    after: Option<&TriggerRunCursor>,
    size: PageSize,
) -> Query {
    let after = after.map(|run| (run.claimed, value(run.id.to_string())));
    query.between(RUN, order, range, after);
    query.page(RUN, order, size);
    query
}

/// The page of runs that `query` asks for.
pub(super) async fn read_runs(
    db: &Database,
    query: Query,
    size: PageSize,
) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
    let rows = query.rows(db).await?;
    let runs = rows
        .iter()
        .map(|row| json::<TriggerRunRecord>(row, 0))
        .collect::<RustvelloResult<Vec<_>>>()?;
    Ok(Page::of(runs, size, |run| {
        TriggerRunCursor::new(run.claimed_at, run.trigger_run_id.clone())
    }))
}
