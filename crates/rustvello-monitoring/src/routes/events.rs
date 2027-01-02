//! Event monitoring list and detail views.

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json};
use axum::Router;
use chrono::Utc;

use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{EventCursor, EventFilter, Page, TriggerRunCursor, TriggerRunFilter};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::trigger::{EventRecord, TriggerRunRecord};

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::query::{CursorRequest, PAGE_SIZES};
use crate::routes::api::{json_error, store_error};
use crate::routes::calls::{full_time, path_part, run_lines, RunLine};
use crate::routes::runners::unread;
use crate::runs::words;
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::view::{stopped_early, FilterSummaryItem, PaginationView, TemporalExtent};
use crate::AppInstance;

/// Runs that one event started, with a line of their own.
const STARTED_LINES: usize = 50;
/// Conditions of which the panel reads the words, one by one.
const CONDITIONS_IN_WORDS: usize = 20;

#[derive(serde::Deserialize, Default)]
pub struct EventsQuery {
    event_code: Option<String>,
    triggered: Option<String>,
    matched: Option<String>,
    after: Option<String>,
    limit: Option<usize>,
}

/// Which page of the trigger runs of one event.
#[derive(serde::Deserialize, Default)]
struct TriggerRunsQuery {
    after: Option<String>,
    limit: Option<usize>,
}

type TriggerRuns = Page<TriggerRunRecord, TriggerRunCursor>;

async fn stored_event(app: &AppInstance, event_id: &str) -> RustvelloResult<Option<EventRecord>> {
    match &app.trigger_store {
        Some(store) => store.get_event(event_id).await,
        None => Ok(None),
    }
}

/// One page of what triggers did with an event, the newest first.
async fn trigger_runs_of(
    app: &AppInstance,
    event_id: &str,
    request: &CursorRequest<TriggerRunCursor>,
) -> RustvelloResult<TriggerRuns> {
    let Some(store) = &app.trigger_store else {
        return Ok(Page::empty());
    };
    let filter = TriggerRunFilter {
        event_id: Some(event_id.to_owned()),
        ..TriggerRunFilter::default()
    };
    store
        .list_trigger_runs(&filter, request.after.as_ref(), request.size)
        .await
}

/// The runs that an event started: as the event says, then what its trigger runs add.
fn started_runs(event: Option<&EventRecord>, runs: &TriggerRuns) -> Vec<InvocationId> {
    let mut started: Vec<InvocationId> =
        event.map_or_else(Vec::new, |event| event.triggered_invocation_ids.clone());
    for run in &runs.items {
        if let Some(id) = &run.triggered_invocation_id {
            if !started.contains(id) {
                started.push(id.clone());
            }
        }
    }
    started
}

/// `12`, or `50+` when there are more.
fn number(count: usize, more: bool) -> String {
    format!("{count}{}", if more { "+" } else { "" })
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
    /// The store stopped before the page was full: how far back it looked.
    stopped: Option<String>,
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
    /// How many runs it started; `lines` has the first of them.
    started_number: String,
    trigger_runs: Vec<TriggerRunRow>,
    pagination: PaginationView,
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
    let request = CursorRequest::<EventCursor>::read(query.after.as_deref(), query.limit)?;
    let limit = request.size.get();
    let filter = EventFilter {
        event_code: (!event_code.is_empty()).then(|| event_code.clone()),
        matched: matched_only.then_some(true),
        triggered: triggered_only.then_some(true),
        ..EventFilter::default()
    };
    let page = match &app.trigger_store {
        Some(store) => store
            .list_events(&filter, request.after.as_ref(), request.size)
            .await
            .map_err(|error| tracing::warn!(%error, "cannot read the events"))
            .ok(),
        None => None,
    };
    let monitoring_available = page.is_some();
    let page = page.unwrap_or_else(Page::empty);
    let page_range = crate::view::page_time_range(
        page.items
            .iter()
            .map(|event| TemporalExtent::new(event.timestamp, event.timestamp)),
    );
    let now = Utc::now();
    let next = page.next.as_ref();
    let stopped = next
        .filter(|_| stopped_early(&page, request.size))
        .map(|next| stopped_words(&words::clock(next.at, now)));
    let (first, last) = page_range.map_or_else(Default::default, |range| {
        (
            words::clock(range.actual_start, now),
            words::clock(range.actual_end, now),
        )
    });
    let events: Vec<EventRow> = page
        .items
        .iter()
        .map(|event| {
            let left = page_range.map_or(0.0, |range| {
                words::position(event.timestamp, range.actual_start, range.actual_end)
            });
            event_row(event, left, now)
        })
        .collect();

    let mut filter_summary = Vec::new();
    if !event_code.is_empty() {
        filter_summary.push(FilterSummaryItem {
            label: "Code".to_owned(),
            value: event_code.clone(),
            remove_url: event_filter_url("", triggered_only, matched_only, limit),
            removable: true,
        });
    }
    if triggered_only {
        filter_summary.push(FilterSummaryItem {
            label: "Only".to_owned(),
            value: "started a run".to_owned(),
            remove_url: event_filter_url(&event_code, false, matched_only, limit),
            removable: true,
        });
    }
    if matched_only {
        filter_summary.push(FilterSummaryItem {
            label: "Only".to_owned(),
            value: "met a condition".to_owned(),
            remove_url: event_filter_url(&event_code, triggered_only, false, limit),
            removable: true,
        });
    }
    let mut codes: Vec<String> = events
        .iter()
        .map(|event| event.event_code.clone())
        .collect();
    codes.sort();
    codes.dedup();
    let address = event_filter_url(&event_code, triggered_only, matched_only, limit);
    let pagination = PaginationView::new(&address, &request, page.next.as_ref());

    Ok(HtmlTemplate(EventsListTemplate {
        app_id: app.app_id,
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "events",
        fact: list_fact(events.is_empty(), triggered_only),
        page_words: page_words(&events),
        stopped,
        live: request.after.is_none() && monitoring_available,
        events,
        codes,
        first,
        last,
        all_url: event_filter_url("", false, false, limit),
        has_filter: !filter_summary.is_empty(),
        event_code,
        triggered_only,
        matched_only,
        page_sizes: PAGE_SIZES,
        filter_summary,
        monitoring_available,
        pagination,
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

fn list_fact(none: bool, triggered_only: bool) -> String {
    let fact = match (none, triggered_only) {
        (true, _) => "none to show",
        (false, true) => "those that started a run, newest first",
        (false, false) => "newest first",
    };
    fact.to_owned()
}

fn stopped_words(back_to: &str) -> String {
    format!(
        "The store looked through many events that do not fit the filters, back to {back_to} UTC, and stopped there. The link Older goes on."
    )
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

/// An event and one page of its trigger runs, for the routes that answer with JSON.
async fn read_for_json(
    app: &AppInstance,
    event_id: &str,
    query: &TriggerRunsQuery,
) -> AppResult<(Option<EventRecord>, TriggerRuns)> {
    let request = CursorRequest::<TriggerRunCursor>::parse(query.after.as_deref(), query.limit)
        .map_err(|error| json_error(StatusCode::BAD_REQUEST, &error.to_string()))?;
    tokio::try_join!(
        stored_event(app, event_id),
        trigger_runs_of(app, event_id, &request),
    )
    .map_err(|error| store_error(&error))
}

/// The `after` of the next page.
fn next_of(runs: &TriggerRuns) -> Option<String> {
    runs.next.as_ref().map(ToString::to_string)
}

async fn detail_api(
    State(state): State<AppState>,
    Path(event_id): Path<String>,
    Query(query): Query<TriggerRunsQuery>,
) -> AppResult<Json<serde_json::Value>> {
    let app = get_active_app(&state)?;
    let (event, page) = read_for_json(&app, &event_id, &query).await?;
    let (next, runs) = (next_of(&page), page.items);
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
        "next": next,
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
    Query(query): Query<TriggerRunsQuery>,
) -> AppResult<Json<serde_json::Value>> {
    let app = get_active_app(&state)?;
    let (_, page) = read_for_json(&app, &event_id, &query).await?;
    Ok(Json(serde_json::json!({
        "next": next_of(&page),
        "trigger_runs": page.items,
    })))
}

async fn trace_api(
    State(state): State<AppState>,
    Path(event_id): Path<String>,
    Query(query): Query<TriggerRunsQuery>,
) -> AppResult<Json<serde_json::Value>> {
    let app = get_active_app(&state)?;
    let (event, page) = read_for_json(&app, &event_id, &query).await?;
    let (next, runs) = (next_of(&page), page.items);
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
        "next": next,
        "source_invocation_ids": source_invocation_ids,
        "generated_invocation_ids": generated_invocation_ids,
    })))
}

async fn detail(
    State(state): State<AppState>,
    Path(event_id): Path<String>,
    Query(query): Query<TriggerRunsQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let request = CursorRequest::<TriggerRunCursor>::read(query.after.as_deref(), query.limit)?;
    let (event, runs) = tokio::try_join!(
        stored_event(&app, &event_id),
        trigger_runs_of(&app, &event_id, &request),
    )
    .map_err(|error| unread("The event", &error))?;
    let mut started = started_runs(event.as_ref(), &runs);
    let mut started_number = number(started.len(), runs.next.is_some());
    if started.len() > STARTED_LINES {
        started_number.push_str(&format!(", the first {STARTED_LINES} are here"));
    }
    started.truncate(STARTED_LINES);
    let lines = run_lines(&state, &app, started).await;
    let seen_at = event.as_ref().map(|event| event.timestamp);
    let address = format!("/events/{}", path_part(&event_id));
    let pages = format!("{address}?limit={}", request.size.get());
    let pagination = PaginationView::new(&pages, &request, runs.next.as_ref());
    let trigger_runs = runs
        .items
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

    Ok(HtmlTemplate(EventDetailTemplate {
        app_id: app.app_id,
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "events",
        event: event.as_ref().map(EventView::new),
        event_id,
        lines,
        started_number,
        trigger_runs,
        pagination,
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
    /// The newest trigger runs, and how many there are.
    triggers: Vec<TriggerRunRow>,
    triggers_number: String,
    started: Vec<RunLine>,
    started_number: String,
    timeline_url: String,
}

/// The panel alone, for the script that opens an event without a new page.
async fn event_panel(
    State(state): State<AppState>,
    Path(event_id): Path<String>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let event = match stored_event(&app, &event_id).await {
        Ok(Some(event)) => read_event_panel(&state, &app, event).await.map(Some),
        other => other.map(|_| None),
    };
    let (status, event, problem) = match event {
        Ok(Some(event)) => (StatusCode::OK, Some(event), String::new()),
        Ok(None) if app.trigger_store.is_none() => {
            let problem = "This app stores no events.".to_owned();
            (StatusCode::NOT_FOUND, None, problem)
        }
        Ok(None) => {
            let problem = "There is no event with this id.".to_owned();
            (StatusCode::NOT_FOUND, None, problem)
        }
        Err(error) => {
            let problem = format!("The event could not be read: {error}");
            (StatusCode::SERVICE_UNAVAILABLE, None, problem)
        }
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
    app: &AppInstance,
    event: EventRecord,
) -> RustvelloResult<EventPanel> {
    let first_page = CursorRequest {
        after: None,
        size: STARTED_LINES.into(),
    };
    let runs = trigger_runs_of(app, &event.event_id, &first_page).await?;
    let mut conditions = Vec::with_capacity(event.matched_condition_ids.len());
    for (place, id) in event.matched_condition_ids.iter().enumerate() {
        let condition = match &app.trigger_store {
            Some(store) if place < CONDITIONS_IN_WORDS => store.get_condition(id).await?,
            _ => None,
        };
        let words = condition.map_or_else(String::new, |condition| condition.to_string());
        conditions.push((id.to_string(), words));
    }
    let more = runs.next.is_some();
    let mut started = started_runs(Some(&event), &runs);
    let started_number = number(started.len(), more);
    started.truncate(STARTED_LINES);
    let sources = event.emitted_by_invocation_id.iter();
    let timeline_url = timeline_url_for_event_context(
        event.timestamp,
        sources
            .chain(started.iter())
            .map(ToString::to_string)
            .collect(),
    );
    Ok(EventPanel {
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
        triggers_number: number(runs.items.len(), more),
        triggers: runs
            .items
            .into_iter()
            .map(|run| TriggerRunRow::new(run, Some(event.timestamp)))
            .collect(),
        started: run_lines(state, app, started).await,
        started_number,
        timeline_url,
    })
}
