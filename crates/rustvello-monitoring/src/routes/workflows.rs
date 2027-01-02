//! Workflow monitoring views.

use std::collections::{BTreeSet, HashMap};

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Redirect};
use axum::Router;
use chrono::{DateTime, Utc};
use futures_util::{stream, StreamExt, TryStreamExt};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{
    Count, Page, PageSize, RunsOf, WorkflowRun, WorkflowRunCursor, COUNT_MOST, MAX_BATCH_IDS,
};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use crate::histogram::{
    build_histogram, parse_categories, serialize_categories, HistogramCategory, HistogramData,
    HistogramEntry, HistogramPanel, HistogramPanelOptions,
};
use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope};
use crate::query::{CursorRequest, DEFAULT_PAGE_SIZE, PAGE_SIZES};
use crate::routes::calls::{full_time, lasted, load_window, path_part};
use crate::routes::orchestrator::sum;
use crate::routes::runners::unread;
use crate::runs::table::{bars, Bar, Remark};
use crate::runs::task_stats::duration_or_nothing;
use crate::runs::{words, RunState, RunWindow};
use crate::state::{AppState, WorkflowHistorySnapshot};
use crate::util::escape::xml_escape;
use crate::util::view_helpers::{get_active_app, render_error, AppResult, HtmlTemplate};
use crate::util::waiting::{load_waiting, waiting_text};
use crate::view::{count_words, PaginationView};
use crate::AppInstance;

const MAX_COMPARISON_RUNS: usize = 10;
/// Last states of each run in a comparison. Most runs have four.
const MEMBER_STATES: usize = 20;
/// The newest runs of each workflow that its line in the list tells about.
const RECENT_RUNS: usize = 20;
/// Where the count of the runs of one line stops.
const LINE_COUNT_MOST: u64 = 1_000;
/// Children of a run in one answer.
const CHILDREN: usize = 50;
/// Units of a comparison chart. Two of them stand side by side on a usual screen, and
/// close to its real width a chart keeps the size of its text.
const COMPARISON_CHART_WIDTH: f64 = 720.0;
/// Reads at the same time.
const PARALLEL: usize = 16;
/// A run that lasted longer than this many times the middle one ends the shared time
/// scale of the list, so that one stuck run does not flatten all others.
const LONG_RUN: f64 = 4.0;

#[derive(Template)]
#[template(path = "workflows/list.html")]
struct WorkflowListTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    fact: String,
    workflow_types: Vec<WorkflowTypeRow>,
    pagination: PaginationView,
}

/// How many runs of a workflow have a status.
struct StatusCount {
    word: &'static str,
    class: &'static str,
    count: usize,
    url: String,
}

struct WorkflowTypeRow {
    workflow_type: String,
    name: String,
    runs: Count,
    run_count: String,
    /// Of its newest runs.
    statuses: Vec<StatusCount>,
    /// The same in words, and of how many runs when it has more.
    statuses_title: String,
    /// Of the ended ones among its newest runs.
    middle: String,
    longest: String,
    last: String,
    last_full: String,
}

/// One run of a workflow.
struct WorkflowRunInfo {
    invocation_id: String,
    short_id: String,
    /// The page of its first run.
    url: String,
    status: &'static str,
    status_class: &'static str,
    recovered: bool,
    members: Count,
    member_count: String,
    started: String,
    started_full: String,
    /// `None` without a stored history.
    seconds: Option<f64>,
    duration: String,
    bars: Vec<Bar>,
    /// It lasted longer than the time scale.
    cut: bool,
    /// Its error, or what it waits for.
    remark: Remark,
    invocations_url: String,
    timeline_url: String,
    /// It is compared below the list.
    selected: bool,
}

#[derive(serde::Deserialize, Default)]
struct WorkflowListQuery {
    after: Option<String>,
    limit: Option<usize>,
}

#[derive(Template)]
#[template(path = "workflows/detail.html")]
struct WorkflowDetailTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    workflow_type: String,
    name: String,
    fact: String,
    runs_url: String,
    timeline_url: String,
    runs: Vec<WorkflowRunInfo>,
    /// End of the shared time scale of the runs.
    scale: String,
    pagination: PaginationView,
    selected_workflow_ids: String,
    workflow_histograms: Vec<WorkflowHistogramView>,
    histogram_selection_capped: bool,
    histogram_status: String,
    limit: usize,
}

struct WorkflowHistogramView {
    workflow_id: String,
    short_id: String,
    histogram: HistogramPanel,
    duration: String,
    /// `12 runs`.
    members: String,
    timeline_url: String,
    truncated: bool,
}

#[derive(serde::Deserialize, Default)]
struct WorkflowDetailQuery {
    histogram_workflow: Option<String>,
    histogram_status: Option<String>,
    after: Option<String>,
    limit: Option<usize>,
}

/// `1 run`, `1,000+ runs`.
fn runs_words(count: Count) -> String {
    let word = if count == Count::Exact(1) {
        "run"
    } else {
        "runs"
    };
    format!("{} {word}", count_words(count))
}

/// The list of its runs, and those on the timeline.
fn workflow_run_urls(workflow_type: &str, workflow_id: &str, limit: usize) -> (String, String) {
    let invocations_url = MonitoringLink::new(MonitoringDestination::InvocationList)
        .with_scope(MonitoringScope::default().with_workflow(workflow_type, workflow_id))
        .with_limit(limit)
        .href();
    let timeline_url = MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(MonitoringScope::default().with_workflow(workflow_type, workflow_id))
        .href();
    (invocations_url, timeline_url)
}

/// The page of a workflow with these runs compared, without the place in its list.
fn comparison_url(
    workflow_type: &str,
    selected: &BTreeSet<String>,
    histogram_status: &str,
    limit: usize,
) -> String {
    let selected: Vec<&str> = selected.iter().map(String::as_str).collect();
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("histogram_workflow", &selected.join(","))
        // Also when it is empty: that says that no status is counted.
        .append_pair("histogram_status", histogram_status)
        .append_pair("limit", &limit.to_string())
        .finish();
    format!("/workflows/{workflow_type}?{query}")
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(list))
        // An older address of the same list.
        .route("/runs", axum::routing::get(list))
        .route("/children/{invocation_id}", axum::routing::get(children))
        .route("/{workflow_type}", axum::routing::get(detail))
        .route(
            "/{workflow_type}/{workflow_id}",
            axum::routing::get(workflow_run_detail),
        )
}

async fn list(
    State(state): State<AppState>,
    Query(query): Query<WorkflowListQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let after = query.after.filter(|after| !after.is_empty());
    let after = after
        .map(|after| after.parse::<TaskId>())
        .transpose()
        .map_err(|error| render_error(StatusCode::BAD_REQUEST, &error.to_string()))?;
    let [.., most] = PAGE_SIZES;
    let request = CursorRequest {
        after,
        size: PageSize::new(query.limit.unwrap_or(DEFAULT_PAGE_SIZE).min(most)),
    };
    let page = read_types(&app, &request)
        .await
        .map_err(|error| unread("The workflows", &error))?;
    let address = format!("/workflows?limit={}", request.size.get());
    let pagination = PaginationView::new(&address, &request, page.next.as_ref())
        .with_words("First workflows", "Next workflows");
    let is_all = request.after.is_none() && page.next.is_none();
    Ok(HtmlTemplate(WorkflowListTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "workflows",
        fact: list_fact(&page.items, is_all),
        workflow_types: page.items,
        pagination,
    }))
}

fn list_fact(types: &[WorkflowTypeRow], is_all: bool) -> String {
    let words = format!(
        "{} of {}",
        runs_words(sum(types.iter().map(|row| row.runs))),
        words::count(types.len(), "workflow", "workflows")
    );
    match (types.is_empty(), is_all) {
        (true, true) => "none has run yet".to_owned(),
        (_, true) => words,
        (_, false) => format!("on this page {words}"),
    }
}

/// One page of the workflows by name, each with what its newest runs say.
async fn read_types(
    app: &AppInstance,
    request: &CursorRequest<TaskId>,
) -> RustvelloResult<Page<WorkflowTypeRow, TaskId>> {
    let store = &app.state_backend;
    let page = store
        .workflow_types(request.after.as_ref(), request.size)
        .await?;
    let read: Vec<(TaskId, Vec<WorkflowRun>, Count)> = stream::iter(page.items)
        .map(|task| async move {
            let (recent, count) = tokio::try_join!(
                store.list_workflow_runs(&task, None, PageSize::new(RECENT_RUNS)),
                store.count_runs_of_type(&task, LINE_COUNT_MOST),
            )?;
            Ok::<_, RustvelloError>((task, recent.items, count))
        })
        .buffered(PARALLEL)
        .try_collect()
        .await?;
    let ids: Vec<InvocationId> = read
        .iter()
        .flat_map(|(_, recent, _)| recent)
        .map(|run| run.workflow.workflow_id.clone())
        .collect();
    let mut last_states: HashMap<InvocationId, InvocationHistory> = HashMap::new();
    for some in ids.chunks(MAX_BATCH_IDS) {
        for (id, mut history) in store.get_histories(some, PageSize::new(1)).await? {
            last_states.extend(history.pop().map(|entry| (id, entry)));
        }
    }
    let now = Utc::now();
    let rows = read
        .into_iter()
        .map(|(task, recent, count)| type_row(&task, &recent, count, &last_states, now))
        .collect();
    Ok(Page {
        items: rows,
        next: page.next,
    })
}

fn type_row(
    task: &TaskId,
    recent: &[WorkflowRun],
    runs: Count,
    last_states: &HashMap<InvocationId, InvocationHistory>,
    now: DateTime<Utc>,
) -> WorkflowTypeRow {
    let workflow_type = task.to_string();
    // Start, last status and its time.
    let known: Vec<(DateTime<Utc>, InvocationStatus, DateTime<Utc>)> = recent
        .iter()
        .filter_map(|run| {
            let last = &last_states.get(&run.workflow.workflow_id)?.status_record;
            Some((run.started, last.status, last.timestamp))
        })
        .collect();
    let statuses: Vec<StatusCount> = ALL_STATUSES
        .iter()
        .filter_map(|status| {
            let count = known.iter().filter(|(_, last, _)| last == status).count();
            (count > 0).then(|| StatusCount {
                word: words::status(*status),
                class: words::status_class(*status),
                count,
                url: status_url(&workflow_type, *status),
            })
        })
        .collect();
    let mut title = statuses
        .iter()
        .map(|status| format!("{} {}", status.word, status.count))
        .collect::<Vec<_>>()
        .join(", ");
    if (recent.len() as u64) < runs.number() {
        title.push_str(&format!(" (of its newest {} runs)", recent.len()));
    }
    let mut seconds: Vec<f64> = known
        .iter()
        .filter(|(_, status, _)| status.is_terminal())
        .map(|(started, _, ended)| words::seconds_between(*started, *ended).max(0.0))
        .collect();
    seconds.sort_by(f64::total_cmp);
    let last = recent.first().map(|run| run.started);
    WorkflowTypeRow {
        name: words::task(&workflow_type).to_owned(),
        workflow_type,
        runs,
        run_count: count_words(runs),
        statuses,
        statuses_title: title,
        middle: duration_or_nothing(words::quantile(&seconds, 0.5)),
        longest: duration_or_nothing(seconds.last().copied()),
        last: last.map_or_else(|| duration_or_nothing(None), |last| words::clock(last, now)),
        last_full: last.map_or_else(String::new, full_time),
    }
}

/// The first runs of this workflow with a status. The list of runs shows only a time
/// range, so the link asks for the longest one.
fn status_url(workflow_type: &str, status: InvocationStatus) -> String {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("task_id", workflow_type)
        .append_pair("workflow_type", workflow_type)
        .append_pair("status", &format!("{status:?}"))
        .append_pair("time_range", "1w")
        .finish();
    format!("/invocations?{query}")
}

/// These runs of a workflow, in this order. One of another workflow is left out, and so
/// is one of which nothing is stored, unless it is among the first `listed`.
async fn read_runs(
    state: &AppState,
    app: &AppInstance,
    workflow_type: &str,
    ids: Vec<InvocationId>,
    listed: usize,
    limit: usize,
) -> Vec<WorkflowRunInfo> {
    if ids.is_empty() {
        return Vec::new();
    }
    let window = load_window(state, app, ids.clone()).await;
    let run_of = |id: &InvocationId| window.as_ref().and_then(|window| window.run(id.as_str()));
    let ids: Vec<InvocationId> = ids
        .into_iter()
        .enumerate()
        .filter(|(place, id)| {
            run_of(id).map_or(*place < listed, |run| run.task_id() == workflow_type)
        })
        .map(|(_, id)| id)
        .collect();
    let failed: Vec<InvocationId> = ids
        .iter()
        .filter(|id| run_of(id).is_some_and(|run| run.state == RunState::Failed))
        .cloned()
        .collect();
    let without_history: Vec<InvocationId> = ids
        .iter()
        .filter(|id| run_of(id).is_none())
        .cloned()
        .collect();
    let last_status = |id: &InvocationId| Some(run_of(id)?.history.last()?.status_record.status);
    let suspended: Vec<InvocationId> = ids
        .iter()
        .filter(|id| last_status(id) == Some(InvocationStatus::Retry))
        .cloned()
        .collect();
    let (errors, waiting, statuses, members) = tokio::join!(
        read_errors(app, &failed),
        read_waiting(app, suspended),
        read_statuses(app, &without_history),
        count_members(app, ids.clone()),
    );
    ids.iter()
        .zip(members)
        .map(|(id, members)| {
            let extras = RunExtras {
                members,
                error: errors.get(id).map(String::as_str),
                waiting: waiting.get(id).map(String::as_str),
                status: statuses.get(id).copied(),
            };
            run_info(app, window.as_ref(), workflow_type, id, &extras, limit)
        })
        .collect()
}

/// The status of these runs. One that the store does not know is left out.
async fn read_statuses(
    app: &AppInstance,
    ids: &[InvocationId],
) -> HashMap<InvocationId, InvocationStatus> {
    if ids.is_empty() {
        return HashMap::new();
    }
    let statuses = app.orchestrator.get_invocation_statuses(ids).await;
    statuses.unwrap_or_default().into_iter().collect()
}

/// The errors of these runs, or for each of them why it could not be read.
async fn read_errors(app: &AppInstance, failed: &[InvocationId]) -> HashMap<InvocationId, String> {
    if failed.is_empty() {
        return HashMap::new();
    }
    match app.state_backend.get_errors(failed).await {
        Ok(errors) => errors
            .into_iter()
            .map(|(id, error)| (id, error.to_string()))
            .collect(),
        Err(error) => {
            let why = format!("The error could not be read: {error}");
            failed.iter().map(|id| (id.clone(), why.clone())).collect()
        }
    }
}

/// What these runs wait for, by their own record. One that only waits for its next
/// attempt has none.
async fn read_waiting(
    app: &AppInstance,
    suspended: Vec<InvocationId>,
) -> HashMap<InvocationId, String> {
    stream::iter(suspended)
        .map(|id| async move {
            let waiting = load_waiting(app, &id, InvocationStatus::Retry).await?;
            Some((id, waiting_text(&waiting, Utc::now())))
        })
        .buffered(PARALLEL)
        .filter_map(std::future::ready)
        .collect()
        .await
}

/// How many runs belong to each of these workflows, itself included.
async fn count_members(app: &AppInstance, ids: Vec<InvocationId>) -> Vec<Count> {
    let store = &app.state_backend;
    stream::iter(ids)
        .map(|id| async move {
            let members = RunsOf::Workflow(id);
            match store.count_related(&members, LINE_COUNT_MOST).await {
                Ok(Count::Exact(0)) | Err(_) => Count::Exact(1),
                Ok(count) => count,
            }
        })
        .buffered(PARALLEL)
        .collect()
        .await
}

/// What a line needs of a run besides its history.
struct RunExtras<'a> {
    members: Count,
    error: Option<&'a str>,
    waiting: Option<&'a str>,
    /// Asked only for a run without a stored history.
    status: Option<InvocationStatus>,
}

fn run_info(
    app: &AppInstance,
    window: Option<&RunWindow>,
    workflow_type: &str,
    id: &InvocationId,
    extras: &RunExtras<'_>,
    limit: usize,
) -> WorkflowRunInfo {
    let id = id.to_string();
    let (invocations_url, timeline_url) = workflow_run_urls(workflow_type, &id, limit);
    let mut row = WorkflowRunInfo {
        short_id: words::id(&id),
        url: MonitoringLink::new(MonitoringDestination::InvocationDetail(id.clone())).href(),
        status: extras.status.map_or("Not stored", words::status),
        status_class: extras.status.map_or("s-off", words::status_class),
        recovered: false,
        members: extras.members,
        member_count: count_words(extras.members),
        started: "–".to_owned(),
        started_full: String::new(),
        seconds: None,
        duration: duration_or_nothing(None),
        bars: Vec::new(),
        cut: false,
        remark: Remark::default(),
        invocations_url,
        timeline_url,
        selected: false,
        invocation_id: id,
    };
    let Some((window, run)) =
        window.and_then(|window| Some((window, window.run(&row.invocation_id)?)))
    else {
        return row;
    };
    let seconds = lasted(run, window);
    row.status = run.state.word();
    row.status_class = run.state.class();
    row.recovered = run.recovered > 0;
    row.started = words::clock(run.submitted, Utc::now());
    row.started_full = full_time(run.submitted);
    row.seconds = Some(seconds);
    row.duration = words::duration(seconds);
    row.remark = match extras.waiting {
        Some(waiting) => Remark {
            text: waiting.to_owned(),
            full: waiting.to_owned(),
            bad: false,
        },
        None => Remark::of(run, window, app.task_config(run.task_id()), extras.error),
    };
    // Each life begins at the left, so that their lengths compare. The scale of the
    // page is known only when all runs are read.
    row.bars = bars(
        &run.segments,
        run.submitted,
        run.submitted + chrono::Duration::milliseconds((seconds * 1_000.0).ceil().max(1.0) as i64),
    );
    row
}

/// Sets the lives, drawn from 0 to 100 % of their own length, on one time scale.
/// Returns its end in seconds.
fn put_on_scale(runs: &mut [WorkflowRunInfo]) -> Option<f64> {
    let mut seconds: Vec<f64> = runs.iter().filter_map(|run| run.seconds).collect();
    seconds.sort_by(f64::total_cmp);
    let longest = seconds.last().copied()?;
    let middle = words::quantile(&seconds, 0.5)?;
    let end = longest.min(middle * LONG_RUN).max(0.001);
    for run in runs {
        let Some(own) = run.seconds else { continue };
        let factor = own / end;
        run.cut = factor > 1.0001;
        for bar in &mut run.bars {
            let read = |text: &str| text.parse::<f64>().unwrap_or(0.0) * factor;
            let left = read(&bar.left);
            let right = (left + read(&bar.width)).min(100.0);
            bar.left = format!("{:.2}", left.min(100.0));
            bar.width = format!("{:.2}", (right - left).max(0.0));
        }
        // What begins after the end of the scale is not drawn.
        run.bars.retain(|bar| bar.left != "100.00");
    }
    Some(end)
}

async fn detail(
    State(state): State<AppState>,
    Path(workflow_type): Path<String>,
    Query(query): Query<WorkflowDetailQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let limit = query.limit.unwrap_or(25).clamp(10, 100);
    let request = CursorRequest::<WorkflowRunCursor>::read(query.after.as_deref(), Some(limit))?;
    let categories = parse_categories(query.histogram_status.as_deref());
    let histogram_status = serialize_categories(&categories);
    let task_id = workflow_type
        .parse::<TaskId>()
        .unwrap_or_else(|_| TaskId::new(&workflow_type, ""));
    let store = &app.state_backend;
    let (page, total) = tokio::try_join!(
        store.list_workflow_runs(&task_id, request.after.as_ref(), request.size),
        store.count_runs_of_type(&task_id, COUNT_MOST),
    )
    .map_err(|error| unread("The runs of this workflow", &error))?;

    let mut ids: Vec<InvocationId> = page
        .items
        .iter()
        .map(|run| run.workflow.workflow_id.clone())
        .collect();
    let listed = ids.len();
    let mut requested: Vec<InvocationId> = Vec::new();
    for id in query
        .histogram_workflow
        .iter()
        .flat_map(|ids| ids.split(','))
    {
        let id = InvocationId::from_string(id.trim());
        if !id.as_str().is_empty() && !requested.contains(&id) {
            requested.push(id);
        }
    }
    let histogram_selection_capped = requested.len() > MAX_COMPARISON_RUNS;
    requested.truncate(MAX_COMPARISON_RUNS);
    for id in &requested {
        if !ids.contains(id) {
            ids.push(id.clone());
        }
    }
    let listed_ids: BTreeSet<String> = ids[..listed].iter().map(ToString::to_string).collect();
    let mut runs = read_runs(&state, &app, &workflow_type, ids, listed, limit).await;

    let requested = query.histogram_workflow.is_some().then_some(requested);
    let selected = selected_runs(&runs, requested.as_deref());
    for run in &mut runs {
        run.selected = selected.contains(&run.invocation_id);
    }
    let workflow_histograms = build_workflow_histograms(&state, &app, &runs, &categories).await;
    runs.retain(|run| listed_ids.contains(&run.invocation_id));
    let scale = put_on_scale(&mut runs);

    let of_type = MonitoringScope {
        workflow_type: Some(workflow_type.clone()),
        ..MonitoringScope::default()
    };
    let runs_url = MonitoringLink::new(MonitoringDestination::InvocationList)
        .with_scope(of_type.clone())
        .href();
    let timeline_url = MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(of_type)
        .href();
    let address = comparison_url(&workflow_type, &selected, &histogram_status, limit);
    Ok(HtmlTemplate(WorkflowDetailTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "workflows",
        name: words::task(&workflow_type).to_owned(),
        fact: format!(
            "{}, {} compared below",
            runs_words(total),
            workflow_histograms.len()
        ),
        runs_url,
        timeline_url,
        runs,
        scale: scale.map(words::duration).unwrap_or_default(),
        pagination: PaginationView::new(&address, &request, page.next.as_ref()).with_total(total),
        workflow_type,
        selected_workflow_ids: selected.into_iter().collect::<Vec<_>>().join(","),
        workflow_histograms,
        histogram_selection_capped,
        histogram_status,
        limit,
    }))
}

/// The runs to compare: those that were asked for, or else the three longest.
fn selected_runs(runs: &[WorkflowRunInfo], requested: Option<&[InvocationId]>) -> BTreeSet<String> {
    let mut wanted: Vec<&WorkflowRunInfo> = runs.iter().collect();
    if let Some(requested) = requested {
        wanted.retain(|run| requested.iter().any(|id| id.as_str() == run.invocation_id));
    } else {
        wanted.sort_by(|left, right| {
            let seconds = |run: &WorkflowRunInfo| run.seconds.unwrap_or(-1.0);
            seconds(right)
                .total_cmp(&seconds(left))
                .then_with(|| right.members.number().cmp(&left.members.number()))
        });
        wanted.truncate(3);
    }
    let ids = wanted.into_iter().map(|run| run.invocation_id.clone());
    ids.collect()
}

async fn load_workflow_history(app: &AppInstance, id: &str) -> WorkflowHistorySnapshot {
    read_workflow_history(app, InvocationId::from_string(id))
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%error, workflow_id = id, "cannot read the runs of a workflow");
            WorkflowHistorySnapshot {
                entries: Vec::new(),
                truncated: true,
            }
        })
}

/// The last states of the newest runs of a workflow, one page of them, and of the run
/// that began it: without that one a chart would not know where to begin.
async fn read_workflow_history(
    app: &AppInstance,
    root: InvocationId,
) -> RustvelloResult<WorkflowHistorySnapshot> {
    let store = &app.state_backend;
    let page = store
        .list_related(&RunsOf::Workflow(root.clone()), None, PageSize::MAX)
        .await?;
    let mut truncated = page.next.is_some();
    let mut members = page.items;
    if !members.iter().any(|run| run.invocation_id == root) {
        members.extend(store.get_invocations(std::slice::from_ref(&root)).await?);
    }
    let tasks: HashMap<InvocationId, String> = members
        .into_iter()
        .map(|run| (run.invocation_id, run.task_id.to_string()))
        .collect();
    let ids: Vec<InvocationId> = tasks.keys().cloned().collect();
    let mut entries = Vec::new();
    for some in ids.chunks(MAX_BATCH_IDS) {
        let histories = store
            .get_histories(some, PageSize::new(MEMBER_STATES))
            .await?;
        for (id, history) in histories {
            truncated |= history.len() == MEMBER_STATES
                && history[0].status_record.status != InvocationStatus::Registered;
            let Some(task) = tasks.get(&id) else { continue };
            let entry = |item| HistogramEntry::from_history(item, task);
            entries.extend(history.iter().map(entry));
        }
    }
    Ok(WorkflowHistorySnapshot { entries, truncated })
}

/// A run on its way to a chart: all of them are drawn on the scale of the longest.
struct Compared<'a> {
    run: &'a WorkflowRunInfo,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    entries: Vec<HistogramEntry>,
    truncated: bool,
}

async fn build_workflow_histograms(
    state: &AppState,
    app: &AppInstance,
    runs: &[WorkflowRunInfo],
    categories: &BTreeSet<HistogramCategory>,
) -> Vec<WorkflowHistogramView> {
    let mut models: Vec<Compared<'_>> = Vec::new();
    for run in runs.iter().filter(|run| run.selected) {
        let id = &run.invocation_id;
        let snapshot = if let Some(snapshot) = state.workflow_history(&app.app_id, id) {
            snapshot
        } else {
            let snapshot = std::sync::Arc::new(load_workflow_history(app, id).await);
            state.cache_workflow_history(&app.app_id, id, std::sync::Arc::clone(&snapshot));
            snapshot
        };
        let entries = snapshot.entries.clone();
        let mut latest = HashMap::new();
        for entry in &entries {
            let item = latest
                .entry(entry.invocation_id.clone())
                .or_insert((entry.timestamp, entry.status));
            if entry.timestamp >= item.0 {
                *item = (entry.timestamp, entry.status);
            }
        }
        let times = || entries.iter().map(|entry| entry.timestamp);
        let start = times().min().unwrap_or_else(Utc::now);
        let has_active = latest.values().any(|(_, status)| !status.is_terminal());
        let mut end = if has_active {
            Utc::now()
        } else {
            times().max().unwrap_or(start)
        };
        if end <= start {
            end = start + chrono::Duration::seconds(1);
        }
        models.push(Compared {
            run,
            start,
            end,
            entries,
            truncated: snapshot.truncated,
        });
    }
    let shared_duration = models
        .iter()
        .map(|model| (model.end - model.start).num_milliseconds())
        .max()
        .unwrap_or(1)
        .max(1);
    let comparison_start =
        DateTime::from_timestamp(0, 0).expect("the Unix epoch is representable as a UTC timestamp");
    let comparison_end = comparison_start + chrono::Duration::milliseconds(shared_duration);
    let charts: Vec<_> = models
        .iter_mut()
        .map(|model| {
            for entry in &mut model.entries {
                entry.timestamp = comparison_start + (entry.timestamp - model.start);
            }
            build_histogram(
                &model.entries,
                comparison_start,
                comparison_end,
                categories.clone(),
                None,
            )
        })
        .collect();
    let shared_max = charts
        .iter()
        .map(|data| data.max_count)
        .max()
        .unwrap_or_default();
    let shared_workers = charts
        .iter()
        .map(HistogramData::peak_worker_count)
        .max()
        .unwrap_or(1);
    let known_tasks: Vec<String> = app.task_ids.iter().map(ToString::to_string).collect();
    models
        .into_iter()
        .zip(charts)
        .map(|(model, data)| WorkflowHistogramView {
            workflow_id: model.run.invocation_id.clone(),
            short_id: model.run.short_id.clone(),
            histogram: HistogramPanel::from_data_with_options(
                &data,
                &[],
                "",
                false,
                HistogramPanelOptions {
                    width: Some(COMPARISON_CHART_WIDTH),
                    y_axis_max: Some(shared_max),
                    worker_axis_max: Some(shared_workers),
                    relative_time: true,
                    known_tasks: known_tasks.clone(),
                    ..Default::default()
                },
            )
            .with_form_id("workflow-selection-form"),
            duration: words::duration(words::seconds_between(model.start, model.end)),
            members: runs_words(model.run.members),
            timeline_url: model.run.timeline_url.clone(),
            truncated: model.truncated,
        })
        .collect()
}

/// Redirect a workflow run to the page of its workflow, compared there with itself
/// alone: also a run that is not on the first page of the list.
async fn workflow_run_detail(
    Path((workflow_type, workflow_id)): Path<(String, String)>,
) -> Redirect {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("histogram_workflow", &workflow_id)
        .finish();
    Redirect::to(&format!("/workflows/{workflow_type}?{query}"))
}

/// The runs that a run started, as rows of a table: run, task and state. The last row
/// says how many are left out.
async fn children(
    State(state): State<AppState>,
    Path(invocation_id): Path<String>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let of = RunsOf::Parent(InvocationId::from_string(invocation_id.as_str()));
    let not_read = |error| unread("The runs that it started", &error);
    let page = app
        .state_backend
        .list_related(&of, None, PageSize::new(CHILDREN))
        .await
        .map_err(not_read)?;
    if page.items.is_empty() {
        return Ok(axum::response::Html(
            "<tr><td colspan=\"3\" class=\"q\">It started no other run.</td></tr>".to_owned(),
        ));
    }
    let ids: Vec<InvocationId> = page
        .items
        .iter()
        .map(|run| run.invocation_id.clone())
        .collect();
    let statuses = app
        .orchestrator
        .get_invocation_statuses(&ids)
        .await
        .map_err(not_read)?;

    let mut html = String::new();
    for run in &page.items {
        let status = statuses
            .iter()
            .find(|(id, _)| *id == run.invocation_id)
            .map(|(_, status)| *status);
        let id = xml_escape(run.invocation_id.as_str());
        let short = xml_escape(&words::id(run.invocation_id.as_str()));
        let task_id = run.task_id.to_string();
        let name = xml_escape(words::task(&task_id));
        let task_id = xml_escape(&task_id);
        let word = status.map_or("Not stored", words::status);
        let class = status.map_or("s-off", words::status_class);
        html.push_str(&format!(
            "<tr data-href=\"/invocations/{id}\">\
             <td title=\"{id}\"><a class=\"m\" href=\"/invocations/{id}\">{short}</a></td>\
             <td title=\"{task_id}\"><a href=\"/tasks/{task_id}\">{name}</a></td>\
             <td><span class=\"st {class}\"><i></i>{word}</span></td></tr>",
        ));
    }
    if page.next.is_some() {
        let all = app
            .state_backend
            .count_related(&of, COUNT_MOST)
            .await
            .map_err(not_read)?;
        html.push_str(&format!(
            "<tr><td colspan=\"3\" class=\"q\">These are the newest {} of {}. \
             <a href=\"/invocations?parent={}\">See all</a></td></tr>",
            page.items.len(),
            runs_words(all),
            path_part(&invocation_id)
        ));
    }

    Ok(axum::response::Html(html))
}
