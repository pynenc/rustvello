//! The page of one call: its arguments and the runs made with them.
//!
//! The small table of runs that this page shows is also the one of the event and the
//! trigger run pages, see [`run_lines`].

use std::collections::HashMap;

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::response::IntoResponse;
use axum::Router;
use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{Count, PageSize, RunCursor, RunFilter, COUNT_MOST, MAX_BATCH_IDS};
use rustvello_proto::identifiers::{CallId, InvocationId};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::InvocationStatus;

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope};
use crate::query::CursorRequest;
use crate::routes::run_list::unreadable;
use crate::runs::overview::{self, Arguments};
use crate::runs::{self, table, words, Run, RunWindow};
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::view::{at_least, count_words, PaginationView};
use crate::AppInstance;

const NOTHING: &str = "–";
/// Pages of stored runs, 1,000 each, that are searched for a part of the id of a call.
const PAGES_SEARCHED: usize = 5;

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
            tries: table::tries(run),
            root: run
                .identity
                .workflow
                .as_ref()
                .is_some_and(|(workflow, _)| *workflow == run.id),
            timeline_url: timeline_of(&run.id),
        }
    }

    /// A run without a stored history: only its status, if even that is stored.
    fn without_history(
        id: &InvocationId,
        status: Option<InvocationStatus>,
        stored: Option<&InvocationDTO>,
    ) -> Self {
        let task_id = stored.map_or_else(String::new, |run| run.task_id.to_string());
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
            submitted: stored.map_or_else(
                || NOTHING.to_owned(),
                |run| words::clock(run.created_at, Utc::now()),
            ),
            submitted_full: stored.map_or_else(String::new, |run| full_time(run.created_at)),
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
    let line_of = |id: &InvocationId| {
        let window = window.as_ref()?;
        Some(RunLine::of(window.run(id.as_str())?, window))
    };
    let lines: Vec<Option<RunLine>> = ids.iter().map(line_of).collect();
    let missing: Vec<InvocationId> = ids
        .iter()
        .zip(&lines)
        .filter(|(_, line)| line.is_none())
        .map(|(id, _)| id.clone())
        .collect();
    let (statuses, stored) = read_missing(app, &missing).await;
    ids.iter()
        .zip(lines)
        .map(|(id, line)| {
            line.unwrap_or_else(|| {
                RunLine::without_history(id, statuses.get(id).copied(), stored.get(id))
            })
        })
        .collect()
}

/// The statuses and the records of runs without a history, as far as they are stored.
async fn read_missing(
    app: &AppInstance,
    ids: &[InvocationId],
) -> (
    HashMap<InvocationId, InvocationStatus>,
    HashMap<InvocationId, InvocationDTO>,
) {
    let mut statuses = HashMap::new();
    let mut stored = HashMap::new();
    for ids in ids.chunks(MAX_BATCH_IDS) {
        let read = tokio::try_join!(
            app.orchestrator.get_invocation_statuses(ids),
            app.state_backend.get_invocations(ids),
        );
        match read {
            Ok((found, runs)) => {
                statuses.extend(found);
                stored.extend(runs.into_iter().map(|run| (run.invocation_id.clone(), run)));
            }
            Err(error) => {
                tracing::warn!(%error, "cannot read the runs of a page that have no history");
            }
        }
    }
    (statuses, stored)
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
    /// The place in the runs of the call after which the page begins.
    pub after: Option<String>,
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
    fact: String,
    timeline_url: String,
    pagination: PaginationView,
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
    let call_id_key = query.call_id_key.clone().unwrap_or_default();
    render_call_detail(state, call_id_key, query).await
}

async fn detail_by_path(
    State(state): State<AppState>,
    Path(call_id_key): Path<String>,
    Query(query): Query<CallQuery>,
) -> AppResult<impl IntoResponse> {
    render_call_detail(state, call_id_key, query).await
}

/// A call and one page of its runs, the last submitted first.
struct CallRuns {
    call_id: CallId,
    count: Count,
    ids: Vec<InvocationId>,
    next: Option<RunCursor>,
}

/// The call with this id, or the last used one with `key` in its id.
async fn find_call(
    app: &AppInstance,
    key: &str,
    request: &CursorRequest<RunCursor>,
) -> RustvelloResult<Option<CallRuns>> {
    if key.is_empty() {
        return Ok(None);
    }
    if let Ok(call_id) = key.parse::<CallId>() {
        let found = read_call(app, call_id, request).await?;
        // A count that stopped has not looked at all runs.
        if found.count != Count::Exact(0) {
            return Ok(Some(found));
        }
    }
    match call_with(app, key).await? {
        Some(call_id) => read_call(app, call_id, request).await.map(Some),
        None => Ok(None),
    }
}

async fn read_call(
    app: &AppInstance,
    call_id: CallId,
    request: &CursorRequest<RunCursor>,
) -> RustvelloResult<CallRuns> {
    let filter = RunFilter::of_call(call_id.clone());
    let (page, count) = tokio::try_join!(
        app.orchestrator
            .list_runs(&filter, request.after.as_ref(), request.size),
        app.orchestrator.count_runs(&filter, COUNT_MOST),
    )?;
    Ok(CallRuns {
        call_id,
        count: at_least(count, page.items.len()),
        ids: page
            .items
            .into_iter()
            .map(|run| run.invocation_id)
            .collect(),
        next: page.next,
    })
}

/// The call of the last submitted run with `key` in the id of its call.
async fn call_with(app: &AppInstance, key: &str) -> RustvelloResult<Option<CallId>> {
    let all = RunFilter::default();
    let mut after = None;
    for _ in 0..PAGES_SEARCHED {
        let page = app
            .orchestrator
            .list_runs(&all, after.as_ref(), PageSize::MAX)
            .await?;
        let mut calls = page.items.into_iter().map(|run| run.call_id);
        if let Some(found) = calls.find(|call| call.to_string().contains(key)) {
            return Ok(Some(found));
        }
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    Ok(None)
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
    call_id_key: String,
    query: CallQuery,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let request = CursorRequest::<RunCursor>::read(query.after.as_deref(), query.limit)?;

    let found = find_call(&app, &call_id_key, &request)
        .await
        .map_err(|error| unreadable(&error))?;
    let (call_id, task_id, arguments, count, ids, next) = match found {
        Some(found) => (
            found.call_id.to_string(),
            found.call_id.task_id.to_string(),
            read_arguments(&app, &found.call_id).await,
            found.count,
            found.ids,
            found.next,
        ),
        None => (
            call_id_key,
            String::new(),
            None,
            Count::Exact(0),
            Vec::new(),
            None,
        ),
    };

    let scope = MonitoringScope {
        task_id: (!task_id.is_empty()).then(|| task_id.clone()),
        invocation_ids: ids.iter().map(ToString::to_string).collect(),
        ..MonitoringScope::default()
    };
    let timeline_url = MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(scope)
        .href();
    let lines = run_lines(&state, &app, ids).await;
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("call_id_key", &call_id)
        .append_pair("limit", &request.size.get().to_string())
        .finish();
    let address = format!("/calls?{query}");
    Ok(HtmlTemplate(CallDetailTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "invocations",
        call_id,
        task: words::task(&task_id).to_owned(),
        task_id,
        arguments,
        lines,
        fact: format!(
            "{} {} with the same arguments",
            count_words(count),
            if count == Count::Exact(1) {
                "run"
            } else {
                "runs"
            }
        ),
        timeline_url,
        pagination: PaginationView::new(&address, &request, next.as_ref()).with_total(count),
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
