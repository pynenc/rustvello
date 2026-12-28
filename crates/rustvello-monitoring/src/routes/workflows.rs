//! Workflow monitoring views.

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::response::{IntoResponse, Redirect};
use axum::Router;
use chrono::{DateTime, Utc};
use futures_util::{stream, StreamExt};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use crate::histogram::{
    build_histogram, parse_categories, serialize_categories, HistogramCategory, HistogramEntry,
    HistogramPanel, HistogramPanelOptions,
};
use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope};
use crate::query::{PageRequest, TotalCount};
use crate::routes::calls::{full_time, lasted, load_window};
use crate::runs::table::{bars, Bar, Remark};
use crate::runs::task_stats::duration_or_nothing;
use crate::runs::{words, RunState, RunWindow};
use crate::state::AppState;
use crate::util::escape::xml_escape;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::util::waiting::{load_waiting, waiting_text};
use crate::view::PaginationView;

const MAX_COMPARISON_RUNS: usize = 10;
const MAX_COMPARISON_MEMBERS: usize = 2_000;
/// Units of a comparison chart. Two of them stand side by side on a usual screen, and
/// close to its real width a chart keeps the size of its text.
const COMPARISON_CHART_WIDTH: f64 = 720.0;
/// Most runs of one workflow whose status is counted for its line.
const MAX_COUNTED_RUNS: usize = 1_000;
/// Reads at the same time.
const PARALLEL: usize = 16;
/// A run that lasted longer than this many times the middle one ends the shared time
/// scale of the list, so that one stuck run does not flatten all others.
const LONG_RUN: f64 = 4.0;

#[derive(Template)]
#[template(path = "workflows/list.html")]
#[allow(dead_code)]
struct WorkflowListTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    fact: String,
    workflow_types: Vec<WorkflowTypeRow>,
    workflow_runs: Vec<WorkflowRunInfo>,
    total_workflow_runs: usize,
    order_words: &'static str,
    scale: String,
    pagination: PaginationView,
    pagination_path: &'static str,
    pagination_query: String,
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
    run_count: usize,
    statuses: Vec<StatusCount>,
    /// The same in words, and of how many runs when not all were counted.
    statuses_title: String,
    /// Of its finished runs in the list below.
    middle: String,
    longest: String,
    last: String,
    last_full: String,
}

/// One run of a workflow in the list of all of them.
struct WorkflowRunInfo {
    invocation_id: String,
    short_id: String,
    url: String,
    task: String,
    task_id: String,
    status: &'static str,
    status_class: &'static str,
    recovered: bool,
    member_count: usize,
    submitted: Option<DateTime<Utc>>,
    started: String,
    started_full: String,
    /// `None` without a stored history.
    seconds: Option<f64>,
    ended: bool,
    duration: String,
    bars: Vec<Bar>,
    /// It lasted longer than the time scale.
    cut: bool,
    /// Its error, or what it waits for.
    remark: Remark,
    invocations_url: String,
    timeline_url: String,
}

#[derive(serde::Deserialize, Default)]
struct WorkflowListQuery {
    page: Option<usize>,
    limit: Option<usize>,
}

#[derive(Template)]
#[template(path = "workflows/detail.html")]
#[allow(dead_code)]
struct WorkflowDetailTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    workflow_type: String,
    name: String,
    fact: String,
    runs_url: String,
    timeline_url: String,
    runs: Vec<WorkflowRunRow>,
    total_runs: usize,
    pagination: PaginationView,
    pagination_path: String,
    pagination_query: String,
    selected_workflow_ids: String,
    workflow_histograms: Vec<WorkflowHistogramView>,
    histogram_selection_capped: bool,
    histogram_status: String,
    limit: usize,
}

#[derive(Clone)]
struct WorkflowRunRow {
    workflow_id: String,
    short_id: String,
    status: &'static str,
    status_class: &'static str,
    waiting: Option<String>,
    member_count: usize,
    worker_count: usize,
    duration_ms: i64,
    duration: String,
    /// Of the longest run of the page.
    percent: i64,
    histogram_selected: bool,
    selection_url: String,
    invocations_url: String,
    timeline_url: String,
    root_invocation_url: String,
    started: String,
    started_full: String,
}

struct WorkflowHistogramView {
    workflow_id: String,
    short_id: String,
    histogram: HistogramPanel,
    duration: String,
    member_count: usize,
    timeline_url: String,
    truncated: bool,
}

#[derive(serde::Deserialize, Default)]
struct WorkflowDetailQuery {
    histogram_workflow: Option<String>,
    histogram_status: Option<String>,
    page: Option<usize>,
    limit: Option<usize>,
}

fn workflow_run_urls(
    workflow_type: &str,
    workflow_id: &str,
    limit: usize,
) -> (String, String, String) {
    let invocations_url = MonitoringLink::new(MonitoringDestination::InvocationList)
        .with_scope(MonitoringScope::default().with_workflow(workflow_type, workflow_id))
        .with_limit(limit)
        .href();
    let timeline_url = MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(MonitoringScope::default().with_workflow(workflow_type, workflow_id))
        .href();
    let root_invocation_url = MonitoringLink::new(MonitoringDestination::InvocationDetail(
        workflow_id.to_owned(),
    ))
    .href();
    (invocations_url, timeline_url, root_invocation_url)
}

fn workflow_selection_url(
    workflow_type: &str,
    selected: &std::collections::BTreeSet<String>,
    toggled_workflow_id: &str,
    histogram_status: &str,
    limit: usize,
    page: usize,
) -> String {
    let mut next = selected.clone();
    if !next.remove(toggled_workflow_id) {
        next.insert(toggled_workflow_id.to_owned());
    }
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    serializer.append_pair(
        "histogram_workflow",
        &next.into_iter().collect::<Vec<_>>().join(","),
    );
    if !histogram_status.is_empty() {
        serializer.append_pair("histogram_status", histogram_status);
    }
    serializer.append_pair("limit", &limit.to_string());
    serializer.append_pair("page", &page.to_string());
    format!("/workflows/{workflow_type}?{}", serializer.finish())
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(list))
        .route("/refresh", axum::routing::get(list_refresh))
        // An older address of the same list.
        .route("/runs", axum::routing::get(list))
        .route("/children/{invocation_id}", axum::routing::get(children))
        .route("/{workflow_type}", axum::routing::get(detail))
        .route(
            "/{workflow_type}/{workflow_id}",
            axum::routing::get(workflow_run_detail),
        )
}

/// The two tables of the list page.
struct WorkflowLists {
    types: Vec<WorkflowTypeRow>,
    runs: Vec<WorkflowRunInfo>,
    total_runs: usize,
    /// End of the shared time scale of the runs.
    scale: String,
}

impl WorkflowLists {
    fn fact(&self) -> String {
        if self.types.is_empty() {
            return "none has run yet".to_owned();
        }
        format!(
            "{} of {}",
            words::count(self.total_runs, "run", "runs"),
            words::count(self.types.len(), "workflow", "workflows")
        )
    }

    /// The stores give the pages in the order of the ids; a page puts its newest first.
    fn order_words(&self) -> &'static str {
        if self.runs.len() == self.total_runs {
            "newest first"
        } else {
            "the newest of this page first"
        }
    }
}

fn list_pagination(page_request: PageRequest, total_runs: usize) -> PaginationView {
    PaginationView::new(
        page_request,
        TotalCount::Exact(total_runs),
        page_request.offset() + page_request.limit < total_runs,
    )
}

async fn list(
    State(state): State<AppState>,
    Query(query): Query<WorkflowListQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let page_request = PageRequest::new(query.page, query.limit);
    let lists = collect_workflow_data(&state, &app, page_request).await;

    Ok(HtmlTemplate(WorkflowListTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "workflows",
        fact: lists.fact(),
        order_words: lists.order_words(),
        pagination: list_pagination(page_request, lists.total_runs),
        pagination_path: "/workflows",
        pagination_query: format!("limit={}", page_request.limit),
        workflow_types: lists.types,
        workflow_runs: lists.runs,
        total_workflow_runs: lists.total_runs,
        scale: lists.scale,
    }))
}

#[derive(Template)]
#[template(path = "workflows/partials/list_content.html")]
struct WorkflowListContentPartial {
    workflow_types: Vec<WorkflowTypeRow>,
    workflow_runs: Vec<WorkflowRunInfo>,
    total_workflow_runs: usize,
    order_words: &'static str,
    scale: String,
    pagination: PaginationView,
    pagination_path: &'static str,
    pagination_query: String,
}

/// Only the tables, as a part of a page.
async fn list_refresh(
    State(state): State<AppState>,
    Query(query): Query<WorkflowListQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let page_request = PageRequest::new(query.page, query.limit);
    let lists = collect_workflow_data(&state, &app, page_request).await;
    Ok(HtmlTemplate(WorkflowListContentPartial {
        order_words: lists.order_words(),
        pagination: list_pagination(page_request, lists.total_runs),
        pagination_path: "/workflows",
        pagination_query: format!("limit={}", page_request.limit),
        workflow_types: lists.types,
        workflow_runs: lists.runs,
        total_workflow_runs: lists.total_runs,
        scale: lists.scale,
    }))
}

/// The workflows with their counts, and one page of the runs of all of them.
async fn collect_workflow_data(
    state: &AppState,
    app: &crate::AppInstance,
    page_request: PageRequest,
) -> WorkflowLists {
    let mut types = Vec::new();
    let mut on_page: Vec<(TaskId, InvocationId)> = Vec::new();
    let mut total_runs = 0usize;
    let mut skip = page_request.offset();
    let mut remaining = page_request.limit;
    let workflow_task_ids = app
        .state_backend
        .get_all_workflow_types()
        .await
        .unwrap_or_default();
    for task_id in workflow_task_ids {
        let run_count = app
            .state_backend
            .count_workflow_runs(&task_id)
            .await
            .unwrap_or(0);
        total_runs = total_runs.saturating_add(run_count);
        types.push(workflow_type_row(app, &task_id, run_count).await);
        if remaining == 0 || skip >= run_count {
            skip = skip.saturating_sub(run_count);
            continue;
        }
        let identities = app
            .state_backend
            .get_workflow_runs_paginated(&task_id, remaining, skip)
            .await
            .unwrap_or_default();
        skip = 0;
        remaining = remaining.saturating_sub(identities.len());
        on_page.extend(
            identities
                .into_iter()
                .map(|identity| (task_id.clone(), identity.workflow_id)),
        );
    }

    let mut runs = read_runs(state, app, on_page, page_request.limit).await;
    let scale = put_on_scale(&mut runs);
    for row in &mut types {
        row.add_times(&runs);
    }
    WorkflowLists {
        types,
        runs,
        total_runs,
        scale: scale.map(words::duration).unwrap_or_default(),
    }
}

async fn workflow_type_row(
    app: &crate::AppInstance,
    task_id: &TaskId,
    run_count: usize,
) -> WorkflowTypeRow {
    let workflow_type = task_id.to_string();
    let ids: Vec<InvocationId> = app
        .state_backend
        .get_workflow_runs_paginated(task_id, MAX_COUNTED_RUNS, 0)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|identity| identity.workflow_id)
        .collect();
    let stored = app
        .orchestrator
        .get_invocation_statuses(&ids)
        .await
        .unwrap_or_default();
    let statuses: Vec<StatusCount> = ALL_STATUSES
        .iter()
        .filter_map(|status| {
            let count = stored.iter().filter(|(_, stored)| stored == status).count();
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
    if stored.len() < run_count {
        title.push_str(&format!(" (of {} of its runs)", stored.len()));
    }
    WorkflowTypeRow {
        name: words::task(&workflow_type).to_owned(),
        workflow_type,
        run_count,
        statuses,
        statuses_title: title,
        middle: duration_or_nothing(None),
        longest: duration_or_nothing(None),
        last: duration_or_nothing(None),
        last_full: String::new(),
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

impl WorkflowTypeRow {
    /// Times of its runs among `runs`, which are the ones of the page.
    fn add_times(&mut self, runs: &[WorkflowRunInfo]) {
        let own: Vec<&WorkflowRunInfo> = runs
            .iter()
            .filter(|run| run.task_id == self.workflow_type)
            .collect();
        let mut seconds: Vec<f64> = own
            .iter()
            .filter(|run| run.ended)
            .filter_map(|run| run.seconds)
            .collect();
        seconds.sort_by(f64::total_cmp);
        let last = own.iter().filter_map(|run| run.submitted).max();
        self.middle = duration_or_nothing(words::quantile(&seconds, 0.5));
        self.longest = duration_or_nothing(seconds.last().copied());
        if let Some(last) = last {
            self.last = words::clock(last, Utc::now());
            self.last_full = full_time(last);
        }
    }
}

/// What the list needs of a run besides its history.
struct RunExtras {
    member_count: usize,
    error: Option<String>,
    /// Asked only for a run without a stored history.
    status: Option<InvocationStatus>,
}

async fn read_extras(
    app: &crate::AppInstance,
    id: InvocationId,
    failed: bool,
    has_history: bool,
) -> RunExtras {
    let (members, error, status) = tokio::join!(
        app.state_backend.get_workflow_invocations_page(&id, 0, 0),
        async {
            if !failed {
                return None;
            }
            match app.state_backend.get_error(&id).await {
                Ok(error) => error.as_ref().map(ToString::to_string),
                Err(error) => Some(format!("The error could not be read: {error}")),
            }
        },
        async {
            if has_history {
                return None;
            }
            let record = app.orchestrator.get_invocation_status(&id).await;
            record.ok().map(|record| record.status)
        }
    );
    let (_, member_count) = members.unwrap_or_default();
    RunExtras {
        member_count: member_count.max(1),
        error,
        status,
    }
}

/// These runs, the newest first.
async fn read_runs(
    state: &AppState,
    app: &crate::AppInstance,
    on_page: Vec<(TaskId, InvocationId)>,
    limit: usize,
) -> Vec<WorkflowRunInfo> {
    if on_page.is_empty() {
        return Vec::new();
    }
    let ids = on_page.iter().map(|(_, id)| id.clone()).collect();
    let window = load_window(state, app, ids).await;
    let wanted: Vec<(InvocationId, bool, bool)> = on_page
        .iter()
        .map(|(_, id)| {
            let run = window.as_ref().and_then(|window| window.run(id.as_str()));
            let failed = run.is_some_and(|run| run.state == RunState::Failed);
            (id.clone(), failed, run.is_some())
        })
        .collect();
    let extras: Vec<RunExtras> = stream::iter(
        wanted
            .into_iter()
            .map(|(id, failed, has_history)| read_extras(app, id, failed, has_history)),
    )
    .buffered(PARALLEL)
    .collect()
    .await;
    let mut runs: Vec<WorkflowRunInfo> = on_page
        .into_iter()
        .zip(extras)
        .map(|((task_id, id), extras)| {
            run_info(app, window.as_ref(), &task_id, &id, &extras, limit)
        })
        .collect();
    runs.sort_by(|left, right| {
        right
            .submitted
            .cmp(&left.submitted)
            .then_with(|| right.invocation_id.cmp(&left.invocation_id))
    });
    runs
}

fn run_info(
    app: &crate::AppInstance,
    window: Option<&RunWindow>,
    task_id: &TaskId,
    id: &InvocationId,
    extras: &RunExtras,
    limit: usize,
) -> WorkflowRunInfo {
    let task_id = task_id.to_string();
    let id = id.to_string();
    let (invocations_url, timeline_url, _) = workflow_run_urls(&task_id, &id, limit);
    let mut row = WorkflowRunInfo {
        short_id: words::id(&id),
        url: format!("/workflows/{task_id}/{id}"),
        task: words::task(&task_id).to_owned(),
        status: extras.status.map_or("Not stored", words::status),
        status_class: extras.status.map_or("s-off", words::status_class),
        recovered: false,
        member_count: extras.member_count,
        submitted: None,
        started: "–".to_owned(),
        started_full: String::new(),
        seconds: None,
        ended: false,
        duration: duration_or_nothing(None),
        bars: Vec::new(),
        cut: false,
        remark: Remark::default(),
        invocations_url,
        timeline_url,
        invocation_id: id,
        task_id,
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
    row.submitted = Some(run.submitted);
    row.started = words::clock(run.submitted, Utc::now());
    row.started_full = full_time(run.submitted);
    row.seconds = Some(seconds);
    row.ended = run.state.is_final();
    row.duration = words::duration(seconds);
    row.remark = Remark::of(
        run,
        window,
        app.task_config(run.task_id()),
        extras.error.as_deref(),
    );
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
    let page = query.page.unwrap_or(1).max(1);
    let limit = query.limit.unwrap_or(25).clamp(10, 100);
    let categories = parse_categories(query.histogram_status.as_deref());
    let histogram_status = serialize_categories(&categories);
    let workflow_task_id = workflow_type
        .parse::<rustvello_proto::identifiers::TaskId>()
        .unwrap_or_else(|_| rustvello_proto::identifiers::TaskId::new(&workflow_type, ""));
    let total_runs = app
        .state_backend
        .count_workflow_runs(&workflow_task_id)
        .await
        .unwrap_or(0);
    let total_pages = total_runs.div_ceil(limit).max(1);
    let current_page = page.min(total_pages);
    let page_identities = app
        .state_backend
        .get_workflow_runs_paginated(
            &workflow_task_id,
            limit,
            (current_page - 1).saturating_mul(limit),
        )
        .await
        .unwrap_or_default();
    let page_ids = page_identities
        .into_iter()
        .map(|identity| identity.workflow_id.to_string())
        .collect::<std::collections::BTreeSet<_>>();
    let requested_ids = query
        .histogram_workflow
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .take(MAX_COMPARISON_RUNS)
        .map(str::to_owned)
        .collect::<std::collections::BTreeSet<_>>();
    let mut roots = page_ids.clone();
    roots.extend(requested_ids.iter().cloned());
    let mut all_runs = collect_workflow_runs(&app, &workflow_type, roots, limit).await;
    let selected = select_workflow_histograms(&all_runs, query.histogram_workflow.as_deref());
    for run in &mut all_runs {
        run.histogram_selected = selected.contains(&run.workflow_id);
    }
    let selected_runs = all_runs
        .iter()
        .filter(|run| run.histogram_selected)
        .cloned()
        .collect::<Vec<_>>();
    for run in &mut all_runs {
        run.selection_url = workflow_selection_url(
            &workflow_type,
            &selected,
            &run.workflow_id,
            &histogram_status,
            limit,
            current_page,
        );
    }
    let workflow_histograms =
        build_workflow_histograms(&state, &app, &selected_runs, &selected, &categories).await;
    let mut runs = all_runs
        .into_iter()
        .filter(|run| page_ids.contains(&run.workflow_id))
        .collect::<Vec<_>>();
    set_shares(&mut runs);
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
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    serializer.append_pair(
        "histogram_workflow",
        &selected.iter().cloned().collect::<Vec<_>>().join(","),
    );
    serializer.append_pair("histogram_status", &histogram_status);
    serializer.append_pair("limit", &limit.to_string());
    let pagination_query = serializer.finish();
    Ok(HtmlTemplate(WorkflowDetailTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "workflows",
        name: words::task(&workflow_type).to_owned(),
        fact: format!(
            "{}, {} compared below",
            words::count(total_runs, "run", "runs"),
            workflow_histograms.len()
        ),
        runs_url,
        timeline_url,
        runs,
        total_runs,
        pagination: PaginationView::new(
            PageRequest::new(Some(current_page), Some(limit)),
            TotalCount::Exact(total_runs),
            current_page < total_pages,
        ),
        pagination_path: format!("/workflows/{workflow_type}"),
        workflow_type,
        pagination_query,
        selected_workflow_ids: selected.iter().cloned().collect::<Vec<_>>().join(","),
        workflow_histograms,
        histogram_selection_capped: query
            .histogram_workflow
            .as_deref()
            .unwrap_or_default()
            .split(',')
            .filter(|id| !id.trim().is_empty())
            .count()
            > MAX_COMPARISON_RUNS,
        histogram_status,
        limit,
    }))
}

/// Collect individual workflow runs for a given workflow/task type.
async fn collect_workflow_runs(
    app: &crate::AppInstance,
    workflow_type: &str,
    root_ids: std::collections::BTreeSet<String>,
    limit: usize,
) -> Vec<WorkflowRunRow> {
    let root_ids = root_ids
        .into_iter()
        .map(rustvello_proto::identifiers::InvocationId::from_string)
        .collect::<Vec<_>>();

    let mut dated_runs = Vec::new();
    for inv_id in root_ids {
        let Ok(root) = app.state_backend.get_invocation(&inv_id).await else {
            continue;
        };
        if root.task_id.to_string() != workflow_type {
            continue;
        }
        let (_, member_count) = app
            .state_backend
            .get_workflow_invocations_page(&inv_id, 0, 0)
            .await
            .unwrap_or_default();
        let created_at = root.created_at;
        // DTO updated_at is not a status-transition clock on every backend.
        // Read only the root history; unselected member histories remain untouched.
        let root_history = app
            .state_backend
            .get_history(&inv_id)
            .await
            .unwrap_or_default();
        let latest = root_history
            .iter()
            .max_by_key(|entry| entry.status_record.timestamp);
        let status = latest.map_or(root.status, |entry| entry.status_record.status);
        let waiting = load_waiting(app, &inv_id, status)
            .await
            .map(|waiting| waiting_text(&waiting, Utc::now()));
        let completed_at = latest.map_or(root.updated_at, |entry| {
            if entry.status_record.status.is_terminal() {
                entry.status_record.timestamp
            } else {
                Utc::now()
            }
        });
        let duration_ms = (completed_at - created_at).num_milliseconds().max(0);
        let full_id = inv_id.to_string();
        let (invocations_url, timeline_url, root_invocation_url) =
            workflow_run_urls(workflow_type, &full_id, limit);
        dated_runs.push((
            created_at,
            WorkflowRunRow {
                short_id: words::id(&full_id),
                workflow_id: full_id,
                // The stored status of a run that waits is Retry, although nothing failed.
                status: if waiting.is_some() {
                    "Waiting"
                } else {
                    words::status(status)
                },
                status_class: if waiting.is_some() {
                    "s-wait"
                } else {
                    words::status_class(status)
                },
                waiting,
                member_count: member_count.max(1),
                worker_count: 0,
                duration_ms,
                duration: words::duration(duration_ms as f64 / 1_000.0),
                percent: 0,
                histogram_selected: false,
                selection_url: String::new(),
                invocations_url,
                timeline_url,
                root_invocation_url,
                started: words::clock(created_at, Utc::now()),
                started_full: full_time(created_at),
            },
        ));
    }
    dated_runs.sort_by_key(|(created_at, _)| std::cmp::Reverse(*created_at));
    dated_runs.into_iter().map(|(_, run)| run).collect()
}

/// How long each run lasted compared with the longest one of the page.
fn set_shares(runs: &mut [WorkflowRunRow]) {
    let longest = runs.iter().map(|run| run.duration_ms).max().unwrap_or(0);
    for run in runs {
        run.percent = run.duration_ms.saturating_mul(100) / longest.max(1);
    }
}

fn select_workflow_histograms(
    runs: &[WorkflowRunRow],
    requested: Option<&str>,
) -> std::collections::BTreeSet<String> {
    let available: std::collections::BTreeSet<&str> =
        runs.iter().map(|run| run.workflow_id.as_str()).collect();
    requested.map_or_else(
        || {
            let mut candidates = runs.iter().collect::<Vec<_>>();
            candidates.sort_by(|left, right| {
                right
                    .duration_ms
                    .cmp(&left.duration_ms)
                    .then_with(|| right.worker_count.cmp(&left.worker_count))
                    .then_with(|| right.member_count.cmp(&left.member_count))
            });
            candidates
                .into_iter()
                .take(3)
                .map(|run| run.workflow_id.clone())
                .collect()
        },
        |value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|id| available.contains(id))
                .take(MAX_COMPARISON_RUNS)
                .map(str::to_owned)
                .collect()
        },
    )
}

async fn load_workflow_history(
    app: &crate::AppInstance,
    id: &str,
) -> crate::state::WorkflowHistorySnapshot {
    let workflow_id = rustvello_proto::identifiers::InvocationId::from_string(id);
    let Ok((mut ids, total)) = app
        .state_backend
        .get_workflow_invocations_page(&workflow_id, MAX_COMPARISON_MEMBERS, 0)
        .await
    else {
        return crate::state::WorkflowHistorySnapshot {
            entries: Vec::new(),
            truncated: true,
        };
    };
    if !ids.contains(&workflow_id) {
        ids.insert(0, workflow_id);
    }
    let mut entries = Vec::new();
    let mut truncated = total > MAX_COMPARISON_MEMBERS;
    for id in ids {
        let Ok(invocation) = app.state_backend.get_invocation(&id).await else {
            truncated = true;
            continue;
        };
        let Ok(history) = app.state_backend.get_history(&id).await else {
            truncated = true;
            continue;
        };
        // Stop at an invocation boundary so a missing terminal event cannot
        // turn a completed invocation into an apparently active one.
        if entries.len() + history.len() > 20_000 {
            truncated = true;
            break;
        }
        entries.extend(
            history
                .iter()
                .map(|item| HistogramEntry::from_history(item, &invocation.task_id.to_string())),
        );
    }
    crate::state::WorkflowHistorySnapshot { entries, truncated }
}

async fn build_workflow_histograms(
    state: &AppState,
    app: &crate::AppInstance,
    runs: &[WorkflowRunRow],
    selected: &std::collections::BTreeSet<String>,
    categories: &std::collections::BTreeSet<HistogramCategory>,
) -> Vec<WorkflowHistogramView> {
    let mut models = Vec::new();
    for run in runs
        .iter()
        .filter(|run| selected.contains(&run.workflow_id))
        .take(MAX_COMPARISON_RUNS)
    {
        let snapshot = if let Some(snapshot) = state.workflow_history(&app.app_id, &run.workflow_id)
        {
            snapshot
        } else {
            let snapshot = std::sync::Arc::new(load_workflow_history(app, &run.workflow_id).await);
            state.cache_workflow_history(
                &app.app_id,
                &run.workflow_id,
                std::sync::Arc::clone(&snapshot),
            );
            snapshot
        };
        let entries = snapshot.entries.clone();
        let mut latest = std::collections::HashMap::new();
        for entry in &entries {
            let item = latest
                .entry(entry.invocation_id.clone())
                .or_insert((entry.timestamp, entry.status));
            if entry.timestamp >= item.0 {
                *item = (entry.timestamp, entry.status);
            }
        }
        let start = entries
            .iter()
            .map(|entry| entry.timestamp)
            .min()
            .unwrap_or_else(chrono::Utc::now);
        let has_active = latest.values().any(|(_, status)| !status.is_terminal());
        let mut end = if has_active {
            chrono::Utc::now()
        } else {
            entries
                .iter()
                .map(|entry| entry.timestamp)
                .max()
                .unwrap_or(start)
        };
        if end <= start {
            end = start + chrono::Duration::seconds(1);
        }
        let mut summary = run.clone();
        summary.duration = words::duration(words::seconds_between(start, end));
        models.push((
            run.workflow_id.clone(),
            run.short_id.clone(),
            start,
            end,
            entries,
            snapshot.truncated,
            summary,
        ));
    }
    let shared_duration = models
        .iter()
        .map(|(_, _, start, end, _, _, _)| (*end - *start).num_milliseconds())
        .max()
        .unwrap_or(1)
        .max(1);
    let comparison_start = chrono::DateTime::from_timestamp(0, 0)
        .expect("the Unix epoch is representable as a UTC timestamp");
    let comparison_end = comparison_start + chrono::Duration::milliseconds(shared_duration);
    let models = models
        .into_iter()
        .map(
            |(workflow_id, short_id, start, _end, mut entries, truncated, run)| {
                for entry in &mut entries {
                    entry.timestamp = comparison_start + (entry.timestamp - start);
                }
                (
                    workflow_id,
                    short_id,
                    build_histogram(
                        &entries,
                        comparison_start,
                        comparison_end,
                        categories.clone(),
                        None,
                    ),
                    truncated,
                    run,
                )
            },
        )
        .collect::<Vec<_>>();
    let shared_max = models
        .iter()
        .map(|(_, _, data, _, _)| data.max_count)
        .max()
        .unwrap_or_default();
    let shared_workers = models
        .iter()
        .map(|(_, _, data, _, _)| data.peak_worker_count())
        .max()
        .unwrap_or(1);
    let known_tasks: Vec<String> = app.task_ids.iter().map(ToString::to_string).collect();
    models
        .into_iter()
        .map(
            |(workflow_id, short_id, data, truncated, run)| WorkflowHistogramView {
                workflow_id,
                short_id,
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
                duration: run.duration,
                member_count: run.member_count,
                timeline_url: run.timeline_url,
                truncated,
            },
        )
        .collect()
}

/// Redirect a workflow run to the workflow detail page with that run selected.
async fn workflow_run_detail(
    State(state): State<AppState>,
    Path((workflow_type, workflow_id)): Path<(String, String)>,
) -> impl IntoResponse {
    let mut page = 1;
    if let (Ok(app), Ok(task_id)) = (state.active_app(), workflow_type.parse()) {
        let id = rustvello_proto::identifiers::InvocationId::from_string(workflow_id.clone());
        if let Ok(Some(offset)) = app
            .state_backend
            .get_workflow_run_offset(&task_id, &id)
            .await
        {
            page = offset / 25 + 1;
        }
    }
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    serializer.append_pair("histogram_workflow", &workflow_id);
    serializer.append_pair("page", &page.to_string());
    Redirect::to(&format!(
        "/workflows/{workflow_type}?{}",
        serializer.finish()
    ))
}

/// The runs that a run started, as rows of a table: run, task, state and how many runs
/// each of them started.
async fn children(
    State(state): State<AppState>,
    Path(invocation_id): Path<String>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let child_ids = app
        .state_backend
        .get_child_invocations(&InvocationId::from_string(invocation_id))
        .await
        .unwrap_or_default();
    if child_ids.is_empty() {
        return Ok(axum::response::Html(
            "<tr><td colspan=\"4\" class=\"q\">It started no other run.</td></tr>".to_owned(),
        ));
    }

    let mut html = String::new();
    for child_id in &child_ids {
        let status = app
            .orchestrator
            .get_invocation_status(child_id)
            .await
            .ok()
            .map(|record| record.status);
        let task_id = app
            .state_backend
            .get_invocation(child_id)
            .await
            .map_or_else(|_| String::new(), |stored| stored.task_id.to_string());
        let started = app
            .state_backend
            .get_child_invocations(child_id)
            .await
            .map_or(0, |ids| ids.len());
        let id = xml_escape(child_id.as_str());
        let short = xml_escape(&words::id(child_id.as_str()));
        let name = xml_escape(words::task(&task_id));
        let task_id = xml_escape(&task_id);
        let word = status.map_or("Not stored", words::status);
        let class = status.map_or("s-off", words::status_class);
        html.push_str(&format!(
            "<tr data-href=\"/invocations/{id}\">\
             <td title=\"{id}\"><a class=\"m\" href=\"/invocations/{id}\">{short}</a></td>\
             <td title=\"{task_id}\"><a href=\"/tasks/{task_id}\">{name}</a></td>\
             <td><span class=\"st {class}\"><i></i>{word}</span></td>\
             <td class=\"r n\">{started}</td></tr>",
        ));
    }

    Ok(axum::response::Html(html))
}
