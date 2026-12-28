//! The list of tasks with what they did in a time range, and one task.

use std::collections::{BTreeSet, HashMap};

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::response::IntoResponse;
use axum::Router;
use chrono::Utc;
use futures_util::{stream, StreamExt};
use rustvello_core::error::RustvelloResult;
use rustvello_proto::identifiers::{InvocationId, TaskId};

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::query::PageRequest;
use crate::routes::run_list::{larger_ranges, range_words, unreadable, window_notes, Choice};
use crate::runs::table::{PageOf, RunRow, Tab, MAX_LINES};
use crate::runs::task_stats::{self, duration_or_nothing, option_list, TaskRow};
use crate::runs::{self, words, RangeParams, Run, RunState, RunWindow, TimeRange};
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::AppInstance;

/// Reads at the same time.
const PARALLEL: usize = 16;

#[derive(serde::Deserialize, Default)]
struct TaskQuery {
    #[serde(flatten)]
    range: RangeParams,
    page: Option<usize>,
    limit: Option<usize>,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(list))
        .route("/{task_id}", axum::routing::get(detail))
}

/// The address of a page about the runs of one task in the same time range.
fn runs_url(path: &str, task_id: &str, tab: Tab, range: &TimeRange) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    if tab != Tab::All {
        query.append_pair("state", tab.value());
    }
    query.append_pair("task_id", task_id);
    format!("{path}?{}&{}", query.finish(), range.query())
}

// ---------------------------------------------------------------------------
// The list
// ---------------------------------------------------------------------------

/// A count that opens its runs. Zero opens nothing.
struct CountLink {
    count: usize,
    url: String,
    /// What the count means, in a word.
    word: &'static str,
}

struct TaskLine {
    /// The words above the first task without a run.
    heading: Option<String>,
    row: TaskRow,
    url: String,
    counts: Vec<CountLink>,
    idle: bool,
}

#[derive(Template)]
#[template(path = "tasks/list.html")]
#[allow(dead_code)]
struct TaskListTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    range: TimeRange,
    live: bool,
    fact: String,
    notes: Vec<String>,
    /// Only an app with tasks in more than one language needs the badges.
    show_language: bool,
    lines: Vec<TaskLine>,
    ticks: Vec<(String, String)>,
    /// The lines of the ticks behind every row, as a CSS background.
    grid: String,
    /// The last start of some task was on another day, so the column needs room for it.
    dated: bool,
    /// Set when no task had a run.
    no_runs: String,
    larger: Vec<Choice>,
    page_words: String,
    previous_url: Option<String>,
    next_url: Option<String>,
}

fn count_links(row: &TaskRow, range: &TimeRange) -> Vec<CountLink> {
    let stats = &row.stats;
    [
        (Tab::All, stats.runs, "all"),
        (Tab::Failed, stats.failed, "failed"),
        (Tab::Waiting, stats.waiting, "waiting"),
        (Tab::Running, stats.running, "running"),
        (Tab::Done, stats.done, "done"),
    ]
    .into_iter()
    .map(|(tab, count, word)| CountLink {
        count,
        url: runs_url("/invocations", &row.task_id, tab, range),
        word,
    })
    .collect()
}

fn grid_lines(ticks: &[(String, String)]) -> String {
    let lines: Vec<String> = ticks
        .iter()
        .map(|(left, _)| {
            format!("linear-gradient(var(--line),var(--line)) {left}% 0/1px 100% no-repeat")
        })
        .collect();
    if lines.is_empty() {
        "none".to_owned()
    } else {
        lines.join(",")
    }
}

async fn list(
    State(state): State<AppState>,
    Query(query): Query<TaskQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let range = TimeRange::parse(&query.range, Utc::now());
    let window = runs::load(&state, &app, &range)
        .await
        .map_err(|error| unreadable(&error))?;

    let registered = app
        .task_ids
        .iter()
        .map(|task| (task.to_string(), app.task_configs.get(task)));
    let (rows, axis) = task_stats::rows(registered, &window);
    let languages: BTreeSet<&str> = rows
        .iter()
        .map(|row| row.language.as_str())
        .filter(|language| !language.is_empty())
        .collect();
    let show_language = languages.len() > 1;
    let limit = query.limit.unwrap_or(MAX_LINES).clamp(1, MAX_LINES);
    let page = PageOf::new(rows.len(), query.page.unwrap_or(1), limit);
    let page_url = |number: usize| format!("/tasks?{}&limit={limit}&page={number}", range.query());
    let ticks = axis.map(|axis| axis.ticks()).unwrap_or_default();
    let is_idle = |row: &TaskRow| row.stats.runs == 0;
    // They stand last. Without other tasks they need no words above them.
    let first_idle = rows.iter().position(is_idle).filter(|first| *first > 0);
    let idle_words = format!(
        "{} without a run in this time range",
        words::count(
            rows.iter().filter(|row| is_idle(row)).count(),
            "task",
            "tasks"
        )
    );

    Ok(HtmlTemplate(TaskListTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "tasks",
        live: range.is_live(),
        fact: format!(
            "{}, {} in this time range",
            words::count(rows.len(), "task", "tasks"),
            words::count(window.runs.len(), "run", "runs")
        ),
        notes: window_notes(&window),
        show_language,
        grid: grid_lines(&ticks),
        ticks,
        dated: rows.iter().any(|row| row.last.len() > "08:26:28".len()),
        no_runs: if window.runs.is_empty() {
            format!("No run {}.", range_words(&range))
        } else {
            String::new()
        },
        larger: larger_ranges(&range, |value| format!("/tasks?time_range={value}")),
        page_words: page.text(),
        previous_url: (page.page > 1).then(|| page_url(page.page - 1)),
        next_url: (page.page < page.pages).then(|| page_url(page.page + 1)),
        lines: rows
            .into_iter()
            .enumerate()
            .skip(page.start)
            .take(page.end - page.start)
            .map(|(index, row)| TaskLine {
                heading: (first_idle == Some(index)).then(|| idle_words.clone()),
                url: format!("/tasks/{}?{}", row.task_id, range.query()),
                counts: count_links(&row, &range),
                idle: row.stats.runs == 0,
                row,
            })
            .collect(),
        range,
    }))
}

// ---------------------------------------------------------------------------
// One task
// ---------------------------------------------------------------------------

/// What the task did in the time range.
struct TaskNumbers {
    runs: usize,
    states: String,
    failed: usize,
    failed_url: String,
    p50: String,
    attempts: String,
    wait_p95: String,
    last: String,
}

#[derive(Template)]
#[template(path = "tasks/detail.html")]
#[allow(dead_code)]
struct TaskDetailTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    range: TimeRange,
    task_id: String,
    name: String,
    /// The three parts of the id; `None` for an id that is not well formed.
    parts: Option<TaskParts>,
    /// Whether the app of the monitor registers this task.
    registered: bool,
    notes: Vec<String>,
    numbers: Option<TaskNumbers>,
    options: Option<Vec<(&'static str, String)>>,
    stored: Vec<StoredRun>,
    stored_count: usize,
    list_url: String,
    timeline_url: String,
    invocations_url: String,
    page: usize,
    previous_url: Option<String>,
    next_url: Option<String>,
}

/// A stored run, whenever it ran.
struct StoredRun {
    row: RunRow,
    short: String,
    timeline_url: String,
}

struct TaskParts {
    language: String,
    module: String,
    function: String,
}

fn numbers(window: &RunWindow, task_id: &str, range: &TimeRange) -> TaskNumbers {
    let stats = task_stats::by_task(window)
        .remove(task_id)
        .unwrap_or_default();
    let mut states = vec![
        format!("{} waiting", stats.waiting),
        format!("{} running", stats.running),
        format!("{} done", stats.done),
    ];
    if stats.stopped > 0 {
        states.push(format!("{} cancelled or refused", stats.stopped));
    }
    TaskNumbers {
        runs: stats.runs,
        states: states.join(", "),
        failed: stats.failed,
        failed_url: runs_url("/invocations", task_id, Tab::Failed, range),
        p50: duration_or_nothing(stats.p50()),
        attempts: if stats.attempts.is_empty() {
            "no attempt ended in this time range".to_owned()
        } else {
            format!(
                "p95 {}, longest {}, {}",
                duration_or_nothing(stats.p95()),
                duration_or_nothing(stats.longest()),
                words::count(stats.attempts.len(), "attempt", "attempts")
            )
        },
        wait_p95: duration_or_nothing(stats.wait_p95()),
        last: stats
            .last_start
            .map_or_else(|| "–".to_owned(), |at| words::clock(at, window.as_of())),
    }
}

/// One page of the stored runs of a task, how many there are in all, and what could
/// not be read.
#[derive(Default)]
struct Stored {
    runs: Vec<StoredRun>,
    count: usize,
    problem: Option<String>,
}

async fn stored_runs(
    state: &AppState,
    app: &AppInstance,
    task: &TaskId,
    page: PageRequest,
) -> Stored {
    let (ids, count) = tokio::join!(
        app.orchestrator
            .get_invocation_ids_paginated(Some(task), None, page.limit, page.offset()),
        app.orchestrator.count_invocations(Some(task), None),
    );
    let read = match (ids, count) {
        (Ok(ids), Ok(count)) => read_stored(state, app, task, &ids)
            .await
            .map(|runs| (runs, ids.len(), count)),
        (Err(error), _) | (_, Err(error)) => Err(error),
    };
    match read {
        Ok((runs, asked, count)) => {
            let missing = asked - runs.len();
            Stored {
                problem: (missing > 0).then(|| {
                    format!(
                        "{} of this page left no history, so the table does not show them.",
                        words::count(missing, "run", "runs")
                    )
                }),
                runs,
                count,
            }
        }
        Err(error) => Stored {
            problem: Some(format!("The stored runs could not be read: {error}")),
            ..Stored::default()
        },
    }
}

/// The rows of `ids`, in the same order.
async fn read_stored(
    state: &AppState,
    app: &AppInstance,
    task: &TaskId,
    ids: &[InvocationId],
) -> RustvelloResult<Vec<StoredRun>> {
    let Some(mut window) = runs::load_ids(state, app, ids.to_vec(), None).await? else {
        return Ok(Vec::new());
    };
    // Seen from now, a time of another day has its date.
    let now = Utc::now();
    window.range.end = now;
    let failed: Vec<String> = window
        .runs
        .iter()
        .filter(|run| run.state == RunState::Failed)
        .map(|run| run.id.clone())
        .collect();
    let errors = read_errors(app, failed).await;
    let options = app.task_configs.get(task);
    let by_id: HashMap<&str, &Run> = window
        .runs
        .iter()
        .map(|run| (run.id.as_str(), run))
        .collect();
    Ok(ids
        .iter()
        .filter_map(|id| by_id.get(id.as_str()).copied())
        .map(|run| {
            let error = errors.get(&run.id).map(String::as_str);
            let scope = MonitoringScope {
                task_id: Some(run.task_id().to_owned()),
                ..MonitoringScope::default()
            };
            let life = TimeWindow::fit_default(run.submitted, run.ended().unwrap_or(now));
            StoredRun {
                row: RunRow::new(run, &window, options, error),
                short: words::id(&run.id),
                timeline_url: MonitoringLink::new(MonitoringDestination::Timeline)
                    .with_scope(scope.with_invocation(run.id.clone()).with_time(life))
                    .with_selected_invocation(run.id.clone())
                    .href(),
            }
        })
        .collect())
}

/// The stored errors of failed runs by id, or why one could not be read.
async fn read_errors(app: &AppInstance, ids: Vec<String>) -> HashMap<String, String> {
    let read: Vec<_> = stream::iter(ids.into_iter().map(|id| async move {
        let error = app
            .state_backend
            .get_error(&InvocationId::from(id.as_str()))
            .await;
        (id, error)
    }))
    .buffer_unordered(PARALLEL)
    .collect()
    .await;
    read.into_iter()
        .filter_map(|(id, error)| match error {
            Ok(error) => Some((id, error?.to_string())),
            Err(error) => Some((id, format!("The error could not be read: {error}"))),
        })
        .collect()
}

async fn detail(
    State(state): State<AppState>,
    Path(task_id): Path<String>,
    Query(query): Query<TaskQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let range = TimeRange::parse(&query.range, Utc::now());
    let page = PageRequest::new(query.page, query.limit.map(|limit| limit.min(MAX_LINES)));
    let task = task_id.parse::<TaskId>().ok();
    let (window, stored) = tokio::join!(runs::load(&state, &app, &range), async {
        match &task {
            Some(task) => stored_runs(&state, &app, task, page).await,
            None => Stored::default(),
        }
    });

    let mut notes = Vec::new();
    let registered = task
        .as_ref()
        .is_some_and(|task| app.task_ids.contains(task));
    if !registered {
        notes.push(
            "The app of this monitor does not register this task. Only its stored runs are known."
                .to_owned(),
        );
    }
    notes.extend(stored.problem);
    let numbers = match window {
        Ok(window) => {
            notes.extend(window_notes(&window));
            Some(numbers(&window, &task_id, &range))
        }
        Err(error) => {
            tracing::warn!(%error, "cannot read the runs of a task");
            notes.push(format!(
                "The runs of this time range could not be read: {error}"
            ));
            None
        }
    };

    let page_url = |number: usize| {
        format!(
            "/tasks/{task_id}?{}&limit={}&page={number}",
            range.query(),
            page.limit
        )
    };
    Ok(HtmlTemplate(TaskDetailTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "tasks",
        name: words::task(&task_id).to_owned(),
        parts: task.as_ref().map(|task| TaskParts {
            language: task.language().to_string(),
            module: task.module().to_owned(),
            function: task.name().to_owned(),
        }),
        registered,
        notes,
        numbers,
        options: task
            .as_ref()
            .and_then(|task| app.task_configs.get(task))
            .map(|options| option_list(options, &app.config)),
        page: page.page,
        previous_url: (page.page > 1).then(|| page_url(page.page - 1)),
        next_url: (page.offset() + page.limit < stored.count).then(|| page_url(page.page + 1)),
        stored: stored.runs,
        stored_count: stored.count,
        list_url: format!("/tasks?{}", range.query()),
        timeline_url: runs_url("/invocations/timeline", &task_id, Tab::All, &range),
        invocations_url: runs_url("/invocations", &task_id, Tab::All, &range),
        range,
        task_id,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ticks_have_a_line_behind_every_row() {
        let ticks = [("25.00".to_owned(), "1 s".to_owned())];
        assert_eq!(
            grid_lines(&ticks),
            "linear-gradient(var(--line),var(--line)) 25.00% 0/1px 100% no-repeat"
        );
        assert_eq!(grid_lines(&[]), "none");
    }

    #[test]
    fn a_link_to_failed_runs_keeps_the_task_and_the_time_range() {
        let params = RangeParams {
            time_range: Some("1h".to_owned()),
            ..RangeParams::default()
        };
        let range = TimeRange::parse(&params, Utc::now());
        assert_eq!(
            runs_url("/invocations", "python::shop.pay", Tab::Failed, &range),
            "/invocations?state=failed&task_id=python%3A%3Ashop.pay&time_range=1h"
        );
        assert_eq!(
            runs_url(
                "/invocations/timeline",
                "python::shop.pay",
                Tab::All,
                &range
            ),
            "/invocations/timeline?task_id=python%3A%3Ashop.pay&time_range=1h"
        );
    }
}
