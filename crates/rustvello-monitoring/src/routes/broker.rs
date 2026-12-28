//! The queues: how many runs wait in each, and those that wait for a rate limit.

use std::collections::HashMap;

use askama::Template;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::Router;
use chrono::Utc;
use rustvello_proto::config::QueueSelectionStrategy;

use crate::routes::calls::full_time;
use crate::routes::rate_limits::{load_waiting_tasks, WaitingTasks};
use crate::runs::{self, words, RangeParams, Run, RunWindow, TimeRange, WaitReason, WorkerState};
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::AppInstance;

/// Tasks named in the line of a queue; the others are only counted.
const SHOWN_TASKS: usize = 4;

#[derive(Template)]
#[template(path = "broker/overview.html")]
#[allow(dead_code)]
struct BrokerOverviewTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    read_only: bool,
    fact: String,
    view: QueuesView,
    rate_waiting: Option<WaitingTasks>,
}

/// The run that waits longest in a queue.
struct OldestRun {
    id: String,
    task: String,
    task_id: String,
    since_full: String,
    lasts: String,
}

struct TaskLink {
    name: String,
    task_id: String,
}

struct QueueRow {
    name: String,
    /// The count, or a dash when the broker did not answer.
    waiting: String,
    /// Of the fullest queue.
    percent: usize,
    consumed: bool,
    /// Runs wait in it and no worker takes them.
    stuck: bool,
    oldest: Option<OldestRun>,
    tasks: Vec<TaskLink>,
    more_tasks: usize,
    all_tasks: String,
}

/// The line of a task in front of its rate limit.
struct RateRow {
    task: String,
    task_id: String,
    url: String,
    count: String,
    /// Of the longest line.
    percent: u64,
}

struct QueuesView {
    queues: Vec<QueueRow>,
    /// `11 runs wait`.
    head: String,
    /// `3 workers answer`; nothing when that could not be read.
    workers: Option<String>,
    no_worker: bool,
    notes: Vec<String>,
    /// How a worker chooses between the queues, as a sentence.
    between: &'static str,
    backend: &'static str,
    rate_rows: Vec<RateRow>,
}

#[derive(Template)]
#[template(path = "broker/partials/queue_content.html")]
struct QueueContentPartial {
    view: QueuesView,
    rate_waiting: Option<WaitingTasks>,
}

#[derive(Template)]
#[template(path = "broker/partials/info.html")]
struct BrokerInfoPartial {
    fact: String,
    rate_waiting: Option<WaitingTasks>,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(overview))
        .route("/refresh", axum::routing::get(refresh))
        .route("/queue", axum::routing::get(queue_preview))
        .route("/purge", axum::routing::post(purge))
}

async fn overview(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let rate_waiting = load_waiting_tasks(&app).await;
    let (fact, view) = tokio::join!(
        count_all(&app),
        read_queues(&state, &app, rate_waiting.as_ref())
    );
    Ok(HtmlTemplate(BrokerOverviewTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "broker",
        read_only: state.read_only(),
        fact,
        view,
        rate_waiting,
    }))
}

/// Only the counts, as a part of a page.
async fn refresh(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let (fact, rate_waiting) = tokio::join!(count_all(&app), load_waiting_tasks(&app));
    Ok(HtmlTemplate(BrokerInfoPartial { fact, rate_waiting }))
}

/// Only the tables, as a part of a page.
async fn queue_preview(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let rate_waiting = load_waiting_tasks(&app).await;
    let view = read_queues(&state, &app, rate_waiting.as_ref()).await;
    Ok(HtmlTemplate(QueueContentPartial { view, rate_waiting }))
}

fn wait_words(count: usize) -> String {
    match count {
        0 => "no run waits".to_owned(),
        1 => "1 run waits".to_owned(),
        _ => format!("{count} runs wait"),
    }
}

async fn count_all(app: &AppInstance) -> String {
    match app.broker.count_invocations(None).await {
        Ok(count) => format!("{} in the queues", wait_words(count)),
        Err(error) => {
            tracing::warn!(%error, "cannot count the runs in the queues");
            "the queues could not be read".to_owned()
        }
    }
}

/// Counts the runs in the configured queues. It takes none and changes no order.
async fn read_queues(
    state: &AppState,
    app: &AppInstance,
    rate_waiting: Option<&WaitingTasks>,
) -> QueuesView {
    let mut counts: Vec<Option<usize>> = Vec::with_capacity(app.config.broker_queues.len());
    let mut notes = Vec::new();
    for name in &app.config.broker_queues {
        let count = app
            .broker
            .count_invocations_in_queues(std::slice::from_ref(name), None)
            .await;
        counts.push(match count {
            Ok(count) => Some(count),
            Err(error) => {
                notes.push(format!("The queue {name} could not be read: {error}"));
                None
            }
        });
    }
    let fullest = counts.iter().flatten().copied().max().unwrap_or(0);
    let total = counts.iter().flatten().sum::<usize>();

    // The same runs as on the overview: also the open ones that are older.
    let range = TimeRange::parse(&RangeParams::default(), Utc::now());
    let window = match runs::load(state, app, &range).await {
        Ok(window) => Some(window),
        Err(error) => {
            notes.push(format!(
                "Which run waits longest could not be read: {error}"
            ));
            None
        }
    };
    let mut oldest = window.as_ref().map(oldest_by_queue).unwrap_or_default();
    let workers = window.as_ref().map(workers_that_answer);

    let taken = if app.config.runner_queues.is_empty() {
        &app.config.broker_queues
    } else {
        &app.config.runner_queues
    };
    let queues = app
        .config
        .broker_queues
        .iter()
        .zip(counts)
        .map(|(name, count)| {
            let consumed = taken.contains(name);
            let some_wait = count.is_some_and(|count| count > 0);
            let (tasks, more_tasks, all_tasks) = tasks_of(app, name);
            QueueRow {
                name: name.clone(),
                waiting: count.map_or_else(|| "–".to_owned(), |count| count.to_string()),
                percent: share(count.unwrap_or(0), fullest),
                consumed,
                stuck: some_wait && !consumed,
                oldest: oldest.remove(name).filter(|_| some_wait),
                tasks,
                more_tasks,
                all_tasks,
            }
        })
        .collect();

    QueuesView {
        queues,
        head: wait_words(total),
        no_worker: workers == Some(0),
        workers: workers.map(|count| match count {
            0 => "no worker answers".to_owned(),
            1 => "1 worker answers".to_owned(),
            _ => format!("{count} workers answer"),
        }),
        notes,
        between: match app.config.queue_selection_strategy {
            QueueSelectionStrategy::RoundRobin => "Workers visit the queues in turn.",
            QueueSelectionStrategy::Ordered => {
                "Workers visit the queues in the order of this table."
            }
            QueueSelectionStrategy::Random => "Workers visit the queues in a random order.",
            _ => "",
        },
        backend: app.broker.backend_name(),
        rate_rows: rate_waiting.map(rate_rows).unwrap_or_default(),
    }
}

/// The run that waits longest in each queue, by the name of the queue.
fn oldest_by_queue(window: &RunWindow) -> HashMap<String, OldestRun> {
    let mut oldest: HashMap<&str, &Run> = HashMap::new();
    for (run, reason) in window.waiting() {
        if let WaitReason::Queue(queue) = reason {
            let first = oldest.entry(queue.as_str()).or_insert(run);
            if run.since < first.since {
                *first = run;
            }
        }
    }
    oldest
        .into_iter()
        .map(|(queue, run)| {
            let row = OldestRun {
                id: run.id.clone(),
                task: run.task().to_owned(),
                task_id: run.task_id().to_owned(),
                since_full: full_time(run.since),
                lasts: words::duration(words::seconds_between(run.since, window.as_of())),
            };
            (queue.to_owned(), row)
        })
        .collect()
}

fn workers_that_answer(window: &RunWindow) -> usize {
    window
        .workers
        .iter()
        .filter(|worker| worker.state == WorkerState::Answers)
        .count()
}

/// The tasks with this queue in their options: the first ones, how many more, and
/// all of them for the title.
fn tasks_of(app: &AppInstance, queue: &str) -> (Vec<TaskLink>, usize, String) {
    let mut ids: Vec<String> = app
        .task_configs
        .iter()
        .filter(|(_, options)| options.queue == queue)
        .map(|(task, _)| task.to_string())
        .collect();
    ids.sort();
    let links = ids
        .iter()
        .take(SHOWN_TASKS)
        .map(|id| TaskLink {
            name: words::task(id).to_owned(),
            task_id: id.clone(),
        })
        .collect();
    (links, ids.len().saturating_sub(SHOWN_TASKS), ids.join(", "))
}

fn rate_rows(waiting: &WaitingTasks) -> Vec<RateRow> {
    let longest = waiting.tasks.iter().map(|task| task.waiting).max();
    waiting
        .tasks
        .iter()
        .map(|task| RateRow {
            task: words::task(&task.task_id).to_owned(),
            task_id: task.task_id.clone(),
            url: task.url.clone(),
            count: task.count(),
            percent: task.waiting.saturating_mul(100) / longest.unwrap_or(1).max(1),
        })
        .collect()
}

fn share(part: usize, whole: usize) -> usize {
    part.saturating_mul(100) / whole.max(1)
}

async fn purge(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    if let Err(e) = app.broker.purge(None).await {
        tracing::error!(error = %e, "broker purge failed");
    }
    Ok(axum::response::Redirect::to("/broker"))
}
