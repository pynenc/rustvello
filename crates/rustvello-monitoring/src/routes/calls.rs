//! The page of one call: its arguments and the runs made with them.
//!
//! The small table of runs that this page shows is also the one of the event and the
//! trigger run pages, see [`run_lines`].

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::response::IntoResponse;
use axum::Router;
use chrono::{DateTime, Utc};
use rustvello_proto::identifiers::{CallId, InvocationId};

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope};
use crate::query::{PageRequest, TotalCount};
use crate::runs::overview::{self, Arguments};
use crate::runs::{self, words, Run, RunWindow};
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::view::PaginationView;
use crate::AppInstance;

const NOTHING: &str = "–";

// ---------------------------------------------------------------------------
// A small table of runs: `components/run_lines.html`
// ---------------------------------------------------------------------------

/// One run of a call, of an event or of a trigger run.
pub(crate) struct RunLine {
    pub id: String,
    pub short: String,
    pub task: String,
    pub task_id: String,
    pub state: &'static str,
    pub class: &'static str,
    pub submitted: String,
    pub submitted_full: String,
    /// From the submission to its end, or to now.
    pub took: String,
    pub tries: String,
    /// It is the first run of a workflow.
    pub root: bool,
    pub timeline_url: String,
}

impl RunLine {
    fn of(run: &Run, window: &RunWindow) -> Self {
        Self {
            id: run.id.clone(),
            short: words::id(&run.id),
            task: run.task().to_owned(),
            task_id: run.task_id().to_owned(),
            state: run.state.word(),
            class: run.state.class(),
            submitted: words::clock(run.submitted, Utc::now()),
            submitted_full: full_time(run.submitted),
            took: words::duration(lasted(run, window)),
            tries: run.attempts.to_string(),
            root: run
                .identity
                .workflow
                .as_ref()
                .is_some_and(|(workflow, _)| *workflow == run.id),
            timeline_url: timeline_of(&run.id),
        }
    }

    /// A run without a stored history: only its status, if even that is stored.
    async fn without_history(app: &AppInstance, id: &InvocationId) -> Self {
        let status = app
            .orchestrator
            .get_invocation_status(id)
            .await
            .ok()
            .map(|record| record.status);
        let stored = app.state_backend.get_invocation(id).await.ok();
        let task_id = stored
            .as_ref()
            .map_or_else(String::new, |run| run.task_id.to_string());
        Self {
            id: id.to_string(),
            short: words::id(id.as_str()),
            task: if task_id.is_empty() {
                NOTHING.to_owned()
            } else {
                words::task(&task_id).to_owned()
            },
            task_id,
            state: status.map_or("Not stored", words::status),
            class: status.map_or("s-off", words::status_class),
            submitted: stored.as_ref().map_or_else(
                || NOTHING.to_owned(),
                |run| words::clock(run.created_at, Utc::now()),
            ),
            submitted_full: stored
                .as_ref()
                .map_or_else(String::new, |run| full_time(run.created_at)),
            took: NOTHING.to_owned(),
            tries: NOTHING.to_owned(),
            root: false,
            timeline_url: timeline_of(id.as_str()),
        }
    }
}

/// These runs, in this order, whether or not they are still stored.
pub(crate) async fn run_lines(
    state: &AppState,
    app: &AppInstance,
    ids: Vec<InvocationId>,
) -> Vec<RunLine> {
    if ids.is_empty() {
        return Vec::new();
    }
    let window = load_window(state, app, ids.clone()).await;
    let mut lines = Vec::with_capacity(ids.len());
    for id in ids {
        let found = window
            .as_ref()
            .and_then(|window| Some(RunLine::of(window.run(id.as_str())?, window)));
        lines.push(match found {
            Some(line) => line,
            None => RunLine::without_history(app, &id).await,
        });
    }
    lines
}

/// The whole lives of these runs; `None` when nothing is stored about them.
pub(crate) async fn load_window(
    state: &AppState,
    app: &AppInstance,
    ids: Vec<InvocationId>,
) -> Option<RunWindow> {
    match runs::load_ids(state, app, ids, None).await {
        Ok(window) => window,
        Err(error) => {
            tracing::warn!(%error, "cannot read the histories of the runs of a page");
            None
        }
    }
}

/// Seconds from the submission to the end, or to now while the run is open.
pub(crate) fn lasted(run: &Run, window: &RunWindow) -> f64 {
    let end = run.ended().unwrap_or_else(|| window.as_of());
    words::seconds_between(run.submitted, end)
}

/// `2026-12-27 08:26:28.884 UTC`, for the title of a short time.
pub(crate) fn full_time(at: DateTime<Utc>) -> String {
    at.format("%Y-%m-%d %H:%M:%S%.3f UTC").to_string()
}

/// `text` as one part of a path. Ids of trigger runs have a `#` in them.
pub(crate) fn path_part(text: &str) -> String {
    url::form_urlencoded::byte_serialize(text.as_bytes())
        .collect::<String>()
        .replace('+', "%20")
}

fn timeline_of(id: &str) -> String {
    MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(MonitoringScope::default().with_invocation(id))
        .with_selected_invocation(id)
        .href()
}

// ---------------------------------------------------------------------------
// The page
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize, Default)]
pub struct CallQuery {
    pub call_id_key: Option<String>,
    pub page: Option<usize>,
    pub limit: Option<usize>,
}

#[derive(Template)]
#[template(path = "calls/detail.html")]
#[allow(dead_code)]
struct CallDetailTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    call_id: String,
    task: String,
    task_id: String,
    arguments: Option<Arguments>,
    lines: Vec<RunLine>,
    run_count: usize,
    fact: String,
    timeline_url: String,
    pagination: PaginationView,
    pagination_path: &'static str,
    pagination_query: String,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(detail_by_query))
        .route("/{call_id_key}", axum::routing::get(detail_by_path))
}

async fn detail_by_query(
    State(state): State<AppState>,
    Query(query): Query<CallQuery>,
) -> AppResult<impl IntoResponse> {
    let call_id_key = query.call_id_key.unwrap_or_default();
    render_call_detail(state, &call_id_key, query.page, query.limit).await
}

async fn detail_by_path(
    State(state): State<AppState>,
    Path(call_id_key): Path<String>,
    Query(query): Query<CallQuery>,
) -> AppResult<impl IntoResponse> {
    render_call_detail(state, &call_id_key, query.page, query.limit).await
}

/// The call with this id, or the first one with `key` in its id, and its runs.
async fn find_call(app: &AppInstance, key: &str) -> Option<(CallId, Vec<InvocationId>)> {
    const MAX_SCAN: usize = 5000;
    if key.is_empty() {
        return None;
    }
    // Fast path: an exact id is looked up directly.
    if let Ok(call_id) = key.parse::<CallId>() {
        if let Ok(ids) = app.orchestrator.get_invocations_by_call(&call_id).await {
            if !ids.is_empty() {
                return Some((call_id, ids));
            }
        }
    }
    // Slow path: a part of an id.
    let mut scanned = 0usize;
    for task_id in &app.task_ids {
        let ids = app
            .orchestrator
            .get_invocations_by_task(task_id)
            .await
            .unwrap_or_default();
        for id in &ids {
            scanned += 1;
            if scanned > MAX_SCAN {
                return None;
            }
            let Ok(run) = app.state_backend.get_invocation(id).await else {
                continue;
            };
            if run.call_id.to_string().contains(key) {
                let ids = app
                    .orchestrator
                    .get_invocations_by_call(&run.call_id)
                    .await
                    .unwrap_or_default();
                return Some((run.call_id, ids));
            }
        }
    }
    None
}

async fn read_arguments(app: &AppInstance, call_id: &CallId) -> Option<Arguments> {
    let call = app.state_backend.get_call(call_id).await.ok()?;
    Some(overview::arguments(
        &call.serialized_arguments,
        app.config.argument_print_mode,
        app.config.truncate_arguments_length,
    ))
}

async fn render_call_detail(
    state: AppState,
    call_id_key: &str,
    page: Option<usize>,
    limit: Option<usize>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let page_request = PageRequest::new(page, limit);

    let found = find_call(&app, call_id_key).await;
    let (call_id, task_id, arguments, ids) = match found {
        Some((call_id, ids)) => {
            let arguments = read_arguments(&app, &call_id).await;
            let task_id = call_id.task_id.to_string();
            (call_id.to_string(), task_id, arguments, ids)
        }
        None => (call_id_key.to_owned(), String::new(), None, Vec::new()),
    };

    let run_count = ids.len();
    let page_ids = ids
        .into_iter()
        .skip(page_request.offset())
        .take(page_request.limit)
        .collect::<Vec<_>>();
    let scope = MonitoringScope {
        task_id: (!task_id.is_empty()).then(|| task_id.clone()),
        invocation_ids: page_ids.iter().map(ToString::to_string).collect(),
        ..MonitoringScope::default()
    };
    let timeline_url = MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(scope)
        .href();
    let lines = run_lines(&state, &app, page_ids).await;
    let mut pagination_query = url::form_urlencoded::Serializer::new(String::new());
    pagination_query.append_pair("call_id_key", &call_id);
    pagination_query.append_pair("limit", &page_request.limit.to_string());
    Ok(HtmlTemplate(CallDetailTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "invocations",
        call_id,
        task: words::task(&task_id).to_owned(),
        task_id,
        arguments,
        lines,
        run_count,
        fact: format!(
            "{} with the same arguments",
            words::count(run_count, "run", "runs")
        ),
        timeline_url,
        pagination: PaginationView::new(
            page_request,
            TotalCount::Exact(run_count),
            page_request.offset() + page_request.limit < run_count,
        ),
        pagination_path: "/calls",
        pagination_query: pagination_query.finish(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_with_a_hash_stays_whole_in_a_path() {
        assert_eq!(
            path_part("run_a#order.paid b+c"),
            "run_a%23order.paid%20b%2Bc"
        );
        assert_eq!(path_part("trigger-run-1"), "trigger-run-1");
    }
}
