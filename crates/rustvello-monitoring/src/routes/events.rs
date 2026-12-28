//! Event monitoring list and detail views.

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::response::{IntoResponse, Json};
use axum::Router;
use chrono::Utc;

use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::trigger::{EventQuery, EventRecord, TriggerRunQuery, TriggerRunRecord};

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::query::{PageRequest, TotalCount, PAGE_SIZES};
use crate::routes::calls::{full_time, path_part, run_lines, RunLine};
use crate::runs::words;
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::view::{FilterSummaryItem, PaginationView, TemporalExtent};

#[derive(serde::Deserialize, Default)]
pub struct EventsQuery {
    event_code: Option<String>,
    triggered: Option<String>,
    matched: Option<String>,
    page: Option<usize>,
    limit: Option<usize>,
}

struct EventRow {
    event_id: String,
    short_id: String,
    url: String,
    event_code: String,
    time: String,
    time_full: String,
    /// Its place between the first and the last event of the page, in percent.
    left: String,
    matched_count: usize,
    matched_title: String,
    started_count: usize,
    started_title: String,
    /// The run that it started, or the list of them.
    started_url: Option<String>,
    sender: Sender,
    timeline_url: String,
}

/// Who sent an event, as far as it is stored.
struct Sender {
    words: String,
    title: String,
    /// The run that sent it.
    run_url: Option<String>,
}

impl Sender {
    fn of(event: &EventRecord) -> Self {
        let worker = event.emitted_by_runner_id.as_ref().map(ToString::to_string);
        if let Some(run) = &event.emitted_by_invocation_id {
            let task = event.emitted_by_task_id.as_ref().map(ToString::to_string);
            return Self {
                words: task.as_deref().map_or_else(
                    || words::id(run.as_str()),
                    |task| words::task(task).to_owned(),
                ),
                title: match task {
                    Some(task) => format!("Sent by the run {run} of {task}"),
                    None => format!("Sent by the run {run}"),
                },
                run_url: Some(format!("/invocations/{run}")),
            };
        }
        Self {
            title: worker.as_deref().map_or_else(
                || "Sent from outside a run".to_owned(),
                |worker| format!("Sent from outside a run, by {worker}"),
            ),
            words: worker.unwrap_or_else(|| "outside a run".to_owned()),
            run_url: None,
        }
    }
}

struct TriggerRunRow {
    trigger_run_id: String,
    short_id: String,
    url: String,
    task: String,
    task_id: String,
    claimed: String,
    claimed_full: String,
    executed: String,
    executed_full: String,
    /// Id and short id of the run that it started.
    started: Option<(String, String)>,
    /// The whole id of that run, or why there is none.
    started_title: String,
    participant_count: usize,
    timeline_url: String,
}

impl TriggerRunRow {
    /// `seen_at` is the time of the event, for the link to the timeline.
    fn new(run: TriggerRunRecord, seen_at: Option<chrono::DateTime<Utc>>) -> Self {
        let now = Utc::now();
        let id = run.trigger_run_id.to_string();
        let task_id = run.task_id.to_string();
        Self {
            timeline_url: timeline_url_for_event_context(
                seen_at.unwrap_or(run.claimed_at),
                run.triggered_invocation_id
                    .as_ref()
                    .into_iter()
                    .chain(run.source_invocation_ids())
                    .map(ToString::to_string)
                    .collect(),
            ),
            short_id: words::id(&id),
            url: format!("/trigger-runs/{}", path_part(&id)),
            trigger_run_id: id,
            task: words::task(&task_id).to_owned(),
            task_id,
            claimed: words::clock(run.claimed_at, now),
            claimed_full: full_time(run.claimed_at),
            executed: run
                .executed_at
                .map_or_else(|| "not yet".to_owned(), |at| words::clock(at, now)),
            executed_full: run.executed_at.map_or_else(String::new, full_time),
            participant_count: run.participants.len(),
            started_title: match (&run.triggered_invocation_id, run.skipped_reason) {
                (Some(id), _) => id.to_string(),
                (None, Some(reason)) => format!("skipped: {reason}"),
                (None, None) => "not yet".to_owned(),
            },
            started: run.triggered_invocation_id.map(|id| {
                let id = id.to_string();
                let short = words::id(&id);
                (id, short)
            }),
        }
    }
}

#[derive(Template)]
#[template(path = "events/list.html")]
struct EventsListTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    fact: String,
    /// What the events of this page did.
    page_words: String,
    events: Vec<EventRow>,
    /// The codes on this page, as proposals for the filter.
    codes: Vec<String>,
    /// Time of the first and the last event of the page.
    first: String,
    last: String,
    event_code: String,
    triggered_only: bool,
    matched_only: bool,
    page_sizes: [usize; 4],
    filter_summary: Vec<FilterSummaryItem>,
    /// The same page without a filter.
    all_url: String,
    has_filter: bool,
    /// The first page follows what happens; an older one stands still.
    live: bool,
    monitoring_available: bool,
    pagination: PaginationView,
    pagination_path: &'static str,
    pagination_query: String,
}

#[derive(Template)]
#[template(path = "events/detail.html")]
struct EventDetailTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    event_id: String,
    event: Option<EventView>,
    lines: Vec<RunLine>,
    trigger_runs: Vec<TriggerRunRow>,
    timeline_url: String,
    api_url: String,
    trace_url: String,
}

/// The stored event as the page shows it.
struct EventView {
    code: String,
    time: String,
    time_full: String,
    payload: String,
    matched_condition_ids: Vec<String>,
    valid_condition_ids: Vec<String>,
    run_id: Option<String>,
    task_id: Option<String>,
    worker_id: Option<String>,
}

impl EventView {
    fn new(event: &EventRecord) -> Self {
        Self {
            code: event.event_code.clone(),
            time: words::clock(event.timestamp, Utc::now()),
            time_full: full_time(event.timestamp),
            payload: serde_json::to_string_pretty(&event.payload).unwrap_or_default(),
            matched_condition_ids: event
                .matched_condition_ids
                .iter()
                .map(ToString::to_string)
                .collect(),
            valid_condition_ids: event.valid_condition_ids.clone(),
            run_id: event
                .emitted_by_invocation_id
                .as_ref()
                .map(ToString::to_string),
            task_id: event.emitted_by_task_id.as_ref().map(ToString::to_string),
            worker_id: event.emitted_by_runner_id.as_ref().map(ToString::to_string),
        }
    }
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(list))
        .route("/{event_id}/api", axum::routing::get(detail_api))
        .route(
            "/{event_id}/trigger-runs",
            axum::routing::get(trigger_runs_api),
        )
        .route("/{event_id}/trace", axum::routing::get(trace_api))
        .route("/{event_id}/panel", axum::routing::get(event_panel))
        .route("/{event_id}", axum::routing::get(detail))
}

async fn list(
    State(state): State<AppState>,
    Query(query): Query<EventsQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let event_code = query.event_code.unwrap_or_default();
    let triggered_only = query
        .triggered
        .as_deref()
        .is_none_or(|value| value == "only");
    let matched_only = query.matched.as_deref() == Some("only");
    let page_request = PageRequest::new(query.page, query.limit);
    let mut monitoring_available = false;
    let mut events: Vec<EventRow> = Vec::new();
    let (mut first, mut last) = (String::new(), String::new());
    let mut has_next = false;
    let mut observed_total = TotalCount::Exact(0);
    let fetch_limit = page_request
        .offset()
        .saturating_add(page_request.limit)
        .saturating_add(1);
    if let Some(store) = &app.trigger_store {
        let result = store
            .get_events(&EventQuery {
                event_code: (!event_code.is_empty()).then_some(event_code.clone()),
                matched: matched_only.then_some(true),
                triggered: triggered_only.then_some(true),
                offset: Some(page_request.offset()),
                limit: Some(fetch_limit),
                ..EventQuery::default()
            })
            .await;
        if let Ok(records) = result {
            monitoring_available = true;
            let filtered_records = records.into_iter().collect::<Vec<_>>();
            let mut page_records = filtered_records
                .into_iter()
                .take(page_request.limit.saturating_add(1))
                .collect::<Vec<_>>();
            has_next = page_records.len() > page_request.limit;
            observed_total = if has_next {
                TotalCount::AtLeast(page_request.offset() + page_request.limit + 1)
            } else {
                TotalCount::Exact(page_request.offset() + page_records.len())
            };
            page_records.truncate(page_request.limit);
            let page_range = crate::view::page_time_range(
                page_records
                    .iter()
                    .map(|event| TemporalExtent::new(event.timestamp, event.timestamp)),
            );
            let now = Utc::now();
            if let Some(range) = page_range {
                first = words::clock(range.actual_start, now);
                last = words::clock(range.actual_end, now);
            }
            events = page_records
                .iter()
                .map(|event| {
                    let left = page_range.map_or(0.0, |range| {
                        words::position(event.timestamp, range.actual_start, range.actual_end)
                    });
                    event_row(event, left, now)
                })
                .collect();
        }
    }

    let mut pagination_query = url::form_urlencoded::Serializer::new(String::new());
    if !event_code.is_empty() {
        pagination_query.append_pair("event_code", &event_code);
    }
    pagination_query.append_pair("triggered", if triggered_only { "only" } else { "all" });
    pagination_query.append_pair("matched", if matched_only { "only" } else { "all" });
    pagination_query.append_pair("limit", &page_request.limit.to_string());

    let mut filter_summary = Vec::new();
    if !event_code.is_empty() {
        filter_summary.push(FilterSummaryItem {
            label: "Code".to_owned(),
            value: event_code.clone(),
            remove_url: event_filter_url("", triggered_only, matched_only, page_request.limit),
            removable: true,
        });
    }
    if triggered_only {
        filter_summary.push(FilterSummaryItem {
            label: "Only".to_owned(),
            value: "started a run".to_owned(),
            remove_url: event_filter_url(&event_code, false, matched_only, page_request.limit),
            removable: true,
        });
    }
    if matched_only {
        filter_summary.push(FilterSummaryItem {
            label: "Only".to_owned(),
            value: "met a condition".to_owned(),
            remove_url: event_filter_url(&event_code, triggered_only, false, page_request.limit),
            removable: true,
        });
    }
    let mut codes: Vec<String> = events
        .iter()
        .map(|event| event.event_code.clone())
        .collect();
    codes.sort();
    codes.dedup();
    let pagination = PaginationView::new(page_request, observed_total, has_next);

    Ok(HtmlTemplate(EventsListTemplate {
        app_id: app.app_id,
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "events",
        fact: list_fact(&pagination, triggered_only),
        page_words: page_words(&events),
        live: page_request.page == 1 && monitoring_available,
        events,
        codes,
        first,
        last,
        all_url: event_filter_url("", false, false, page_request.limit),
        has_filter: !filter_summary.is_empty(),
        event_code,
        triggered_only,
        matched_only,
        page_sizes: PAGE_SIZES,
        filter_summary,
        monitoring_available,
        pagination,
        pagination_path: "/events",
        pagination_query: pagination_query.finish(),
    }))
}

fn event_row(event: &EventRecord, left: f64, now: chrono::DateTime<Utc>) -> EventRow {
    let started = &event.triggered_invocation_ids;
    let started_url = match started.as_slice() {
        [] => None,
        [only] => Some(format!("/invocations/{only}")),
        many => Some(
            MonitoringLink::new(MonitoringDestination::InvocationList)
                .with_scope(MonitoringScope {
                    invocation_ids: many.iter().map(ToString::to_string).collect(),
                    ..MonitoringScope::default()
                })
                .href(),
        ),
    };
    EventRow {
        short_id: words::id(&event.event_id),
        url: format!("/events/{}", path_part(&event.event_id)),
        event_id: event.event_id.clone(),
        event_code: event.event_code.clone(),
        time: words::clock(event.timestamp, now),
        time_full: full_time(event.timestamp),
        left: format!("{left:.2}"),
        matched_count: event.matched_condition_ids.len(),
        matched_title: format!(
            "{} met",
            words::count(event.matched_condition_ids.len(), "condition", "conditions")
        ),
        started_count: started.len(),
        started_title: format!("{} started", words::count(started.len(), "run", "runs")),
        started_url,
        sender: Sender::of(event),
        timeline_url: timeline_url_for_event_context(
            event.timestamp,
            event
                .emitted_by_invocation_id
                .as_ref()
                .into_iter()
                .chain(started.iter())
                .map(ToString::to_string)
                .collect(),
        ),
    }
}

/// `132 that started a run, newest first`.
fn list_fact(pagination: &PaginationView, triggered_only: bool) -> String {
    if pagination.total_count == Some(0) {
        return "none to show".to_owned();
    }
    let counted = pagination.total_count.map_or_else(
        || format!("more than {}", pagination.page * pagination.limit),
        |count| count.to_string(),
    );
    if triggered_only {
        format!("{counted} that started a run, newest first")
    } else {
        format!("{counted}, newest first")
    }
}

/// `50 on this page: 50 met a condition, 48 started a run, 12 sent by a run`.
fn page_words(events: &[EventRow]) -> String {
    let count = |wanted: fn(&EventRow) -> bool| events.iter().filter(|event| wanted(event)).count();
    format!(
        "{} on this page: {} met a condition, {} started a run, {} sent by a run, {} from outside",
        events.len(),
        count(|event| event.matched_count > 0),
        count(|event| event.started_count > 0),
        count(|event| event.sender.run_url.is_some()),
        count(|event| event.sender.run_url.is_none()),
    )
}

fn event_filter_url(
    event_code: &str,
    triggered_only: bool,
    matched_only: bool,
    limit: usize,
) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    if !event_code.is_empty() {
        serializer.append_pair("event_code", event_code);
    }
    serializer.append_pair("triggered", if triggered_only { "only" } else { "all" });
    serializer.append_pair("matched", if matched_only { "only" } else { "all" });
    serializer.append_pair("limit", &limit.to_string());
    format!("/events?{}", serializer.finish())
}

async fn detail_api(
    State(state): State<AppState>,
    Path(event_id): Path<String>,
) -> AppResult<Json<serde_json::Value>> {
    let app = get_active_app(&state)?;
    let Some(store) = &app.trigger_store else {
        return Ok(Json(serde_json::json!({
            "event": null,
            "trigger_runs": [],
            "links": {},
        })));
    };
    let event = store.get_event(&event_id).await.ok().flatten();
    let runs = store
        .get_trigger_runs(&TriggerRunQuery {
            event_id: Some(event_id.clone()),
            ..TriggerRunQuery::default()
        })
        .await
        .unwrap_or_default();
    let timeline = event.as_ref().map(|event| {
        timeline_url_for_event_context(
            event.timestamp,
            event
                .emitted_by_invocation_id
                .as_ref()
                .into_iter()
                .chain(event.triggered_invocation_ids.iter())
                .chain(
                    runs.iter()
                        .filter_map(|run| run.triggered_invocation_id.as_ref()),
                )
                .chain(
                    runs.iter()
                        .flat_map(|run| run.source_invocation_ids().into_iter()),
                )
                .map(ToString::to_string)
                .collect(),
        )
    });
    Ok(Json(serde_json::json!({
        "event": event,
        "trigger_runs": runs,
        "links": {
            "detail": format!("/events/{event_id}"),
            "timeline": timeline,
            "trigger_runs": format!("/events/{event_id}/trigger-runs"),
            "trace": format!("/events/{event_id}/trace"),
        },
    })))
}

async fn trigger_runs_api(
    State(state): State<AppState>,
    Path(event_id): Path<String>,
) -> AppResult<Json<serde_json::Value>> {
    let app = get_active_app(&state)?;
    let runs = if let Some(store) = &app.trigger_store {
        store
            .get_trigger_runs(&TriggerRunQuery {
                event_id: Some(event_id.clone()),
                ..TriggerRunQuery::default()
            })
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    Ok(Json(serde_json::json!({ "trigger_runs": runs })))
}

async fn trace_api(
    State(state): State<AppState>,
    Path(event_id): Path<String>,
) -> AppResult<Json<serde_json::Value>> {
    let app = get_active_app(&state)?;
    let event = if let Some(store) = &app.trigger_store {
        store.get_event(&event_id).await.ok().flatten()
    } else {
        None
    };
    let runs = if let Some(store) = &app.trigger_store {
        store
            .get_trigger_runs(&TriggerRunQuery {
                event_id: Some(event_id.clone()),
                ..TriggerRunQuery::default()
            })
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let mut source_invocation_ids = Vec::new();
    let mut generated_invocation_ids = Vec::new();
    if let Some(event) = &event {
        if let Some(id) = &event.emitted_by_invocation_id {
            source_invocation_ids.push(id.to_string());
        }
        generated_invocation_ids.extend(
            event
                .triggered_invocation_ids
                .iter()
                .map(ToString::to_string),
        );
    }
    for run in &runs {
        for source_id in run.source_invocation_ids() {
            push_unique(&mut source_invocation_ids, source_id.to_string());
        }
        if let Some(invocation_id) = &run.triggered_invocation_id {
            push_unique(&mut generated_invocation_ids, invocation_id.to_string());
        }
    }
    Ok(Json(serde_json::json!({
        "focus_kind": "event",
        "focus_id": event_id,
        "event": event,
        "trigger_runs": runs,
        "source_invocation_ids": source_invocation_ids,
        "generated_invocation_ids": generated_invocation_ids,
    })))
}

async fn detail(
    State(state): State<AppState>,
    Path(event_id): Path<String>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let event = if let Some(store) = &app.trigger_store {
        store.get_event(&event_id).await.ok().flatten()
    } else {
        None
    };
    let runs = if let Some(store) = &app.trigger_store {
        store
            .get_trigger_runs(&TriggerRunQuery {
                event_id: Some(event_id.clone()),
                ..TriggerRunQuery::default()
            })
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    // The runs that it started: as the event says, then what the trigger runs add.
    let mut started: Vec<InvocationId> = event
        .as_ref()
        .map(|event| event.triggered_invocation_ids.clone())
        .unwrap_or_default();
    for id in runs
        .iter()
        .filter_map(|run| run.triggered_invocation_id.as_ref())
    {
        if !started.contains(id) {
            started.push(id.clone());
        }
    }
    let lines = run_lines(&state, &app, started).await;
    let seen_at = event.as_ref().map(|event| event.timestamp);
    let trigger_runs = runs
        .into_iter()
        .map(|run| TriggerRunRow::new(run, seen_at))
        .collect();
    let timeline_url = event.as_ref().map_or_else(
        || MonitoringLink::new(MonitoringDestination::Timeline).href(),
        |event| {
            timeline_url_for_event_context(
                event.timestamp,
                event
                    .emitted_by_invocation_id
                    .as_ref()
                    .into_iter()
                    .chain(event.triggered_invocation_ids.iter())
                    .map(ToString::to_string)
                    .collect(),
            )
        },
    );

    let address = format!("/events/{}", path_part(&event_id));
    Ok(HtmlTemplate(EventDetailTemplate {
        app_id: app.app_id,
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "events",
        event: event.as_ref().map(EventView::new),
        event_id,
        lines,
        trigger_runs,
        timeline_url,
        api_url: format!("{address}/api"),
        trace_url: format!("{address}/trace"),
    }))
}

fn timeline_url_for_event_context(
    timestamp: chrono::DateTime<chrono::Utc>,
    invocation_ids: Vec<String>,
) -> String {
    let mut unique_invocation_ids = Vec::new();
    for invocation_id in invocation_ids {
        push_unique(&mut unique_invocation_ids, invocation_id);
    }

    let mut scope = MonitoringScope::default();
    if unique_invocation_ids.is_empty() {
        scope = scope.with_time(TimeWindow::fit_default(timestamp, timestamp));
    } else {
        scope.invocation_ids = unique_invocation_ids.clone();
    }

    let mut link = MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(scope)
        .with_limit(500);
    if let Some(selected) = unique_invocation_ids.first() {
        link = link.with_selected_invocation(selected.clone());
    }
    link.href()
}

fn push_unique(values: &mut Vec<String>, value: String) {
    if !values.iter().any(|existing| existing == &value) {
        values.push(value);
    }
}

// ---------------------------------------------------------------------------
// One event in the panel of the timeline and of the runs list
// ---------------------------------------------------------------------------

#[derive(Template)]
#[template(path = "invocations/partials/event_panel.html")]
struct EventPanelTemplate {
    event_id: String,
    short_id: String,
    /// The page of the event.
    url: String,
    event: Option<EventPanel>,
    /// Why there is no event to show.
    problem: String,
}

struct EventPanel {
    code: String,
    time: String,
    time_full: String,
    sender: Sender,
    worker: Option<(String, String)>,
    payload: String,
    /// The conditions that it met, each with its words when it is still stored.
    conditions: Vec<(String, String)>,
    triggers: Vec<TriggerRunRow>,
    started: Vec<RunLine>,
    timeline_url: String,
}

/// The panel alone, for the script that opens an event without a new page.
async fn event_panel(
    State(state): State<AppState>,
    Path(event_id): Path<String>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let (event, problem) = match &app.trigger_store {
        None => (None, "This app stores no events.".to_owned()),
        Some(store) => match store.get_event(&event_id).await {
            Ok(Some(event)) => (Some(event), String::new()),
            Ok(None) => (None, "There is no event with this id.".to_owned()),
            Err(error) => (None, format!("The event could not be read: {error}")),
        },
    };
    let event = match event {
        Some(event) => Some(read_event_panel(&state, &app, event).await),
        None => None,
    };
    let status = if event.is_some() {
        axum::http::StatusCode::OK
    } else {
        axum::http::StatusCode::NOT_FOUND
    };
    let panel = EventPanelTemplate {
        short_id: words::id(&event_id),
        url: format!("/events/{}", path_part(&event_id)),
        event_id,
        event,
        problem,
    };
    Ok((status, HtmlTemplate(panel)))
}

async fn read_event_panel(
    state: &AppState,
    app: &crate::AppInstance,
    event: EventRecord,
) -> EventPanel {
    let mut runs = Vec::new();
    let mut conditions = Vec::new();
    if let Some(store) = &app.trigger_store {
        let query = TriggerRunQuery {
            event_id: Some(event.event_id.clone()),
            ..TriggerRunQuery::default()
        };
        runs = store.get_trigger_runs(&query).await.unwrap_or_default();
        for id in &event.matched_condition_ids {
            let condition = store.get_condition(id).await.ok().flatten();
            let words = condition.map_or_else(String::new, |condition| condition.to_string());
            conditions.push((id.to_string(), words));
        }
    }
    let mut started = event.triggered_invocation_ids.clone();
    for run in &runs {
        if let Some(id) = &run.triggered_invocation_id {
            if !started.contains(id) {
                started.push(id.clone());
            }
        }
    }
    let sources = event.emitted_by_invocation_id.iter();
    let timeline_url = timeline_url_for_event_context(
        event.timestamp,
        sources
            .chain(started.iter())
            .map(ToString::to_string)
            .collect(),
    );
    EventPanel {
        code: event.event_code.clone(),
        time: words::clock_ms(event.timestamp, Utc::now()),
        time_full: full_time(event.timestamp),
        sender: Sender::of(&event),
        worker: event.emitted_by_runner_id.as_ref().map(|id| {
            let id = id.to_string();
            (words::id(&id), id)
        }),
        payload: serde_json::to_string_pretty(&event.payload).unwrap_or_default(),
        conditions,
        triggers: runs
            .into_iter()
            .map(|run| TriggerRunRow::new(run, Some(event.timestamp)))
            .collect(),
        started: run_lines(state, app, started).await,
        timeline_url,
    }
}
