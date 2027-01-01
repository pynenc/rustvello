//! The queues: how many runs wait in each, and those that wait for a rate limit.

use std::collections::HashMap;
use std::time::Duration;

use askama::Template;
use axum::extract::State;
use axum::response::{IntoResponse, Redirect};
use axum::Router;
use chrono::{DateTime, Utc};
use futures_util::future::join_all;
use rustvello_core::page::Count;
use rustvello_proto::config::QueueSelectionStrategy;

use crate::health::within;
use crate::routes::calls::full_time;
use crate::routes::rate_limits::{load_waiting_tasks, WaitingTasks};
use crate::runs::{self, words, RangeParams, Run, RunWindow, TimeRange, WaitReason, WorkerState};
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, not_done, AppResult, HtmlTemplate};
use crate::view::count_words;
use crate::AppInstance;

/// Tasks named in the line of a queue; the others are only counted.
const SHOWN_TASKS: usize = 4;
/// How long the page waits for a broker: many count the entries of a queue one by one.
const COUNT_PATIENCE: Duration = Duration::from_secs(2);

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
    since: DateTime<Utc>,
}

struct TaskLink {
    name: String,
    task_id: String,
}

struct QueueRow {
    name: String,
    /// The count, `500+` when it did not come to its end, or a dash when nothing is known.
    waiting: String,
    /// Of the fullest queue.
    percent: u64,
    consumed: bool,
    /// Runs wait in it and no worker takes them.
    stuck: bool,
    oldest: Option<OldestRun>,
    /// How long the first in line waits; also when only the broker knows it.
    lasts: Option<String>,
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
    let view = read_queues(&state, &app, rate_waiting.as_ref()).await;
    Ok(HtmlTemplate(BrokerOverviewTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "broker",
        read_only: state.read_only(),
        fact: format!("{} in the queues", view.head),
        view,
        rate_waiting,
    }))
}

/// Only the counts, as a part of a page.
async fn refresh(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let (counts, rate_waiting) = tokio::join!(count_queues(&app), load_waiting_tasks(&app));
    let counts: Vec<Option<Count>> = counts.into_iter().map(Result::ok).collect();
    let fact = format!("{} in the queues", wait_words(all_of(&counts)));
    Ok(HtmlTemplate(BrokerInfoPartial { fact, rate_waiting }))
}

/// Only the tables, as a part of a page.
async fn queue_preview(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let rate_waiting = load_waiting_tasks(&app).await;
    let view = read_queues(&state, &app, rate_waiting.as_ref()).await;
    Ok(HtmlTemplate(QueueContentPartial { view, rate_waiting }))
}

/// `11 runs wait`; with a number that is not whole, `500+ runs wait`.
fn wait_words(count: Option<Count>) -> String {
    match count {
        None => "an unknown number of runs waits".to_owned(),
        Some(Count::Exact(0)) => "no run waits".to_owned(),
        Some(Count::Exact(1)) => "1 run waits".to_owned(),
        Some(count) => format!("{} runs wait", count_words(count)),
    }
}

/// The runs in all queues. `None` when nobody knows of any, and not every queue was counted.
fn all_of(counts: &[Option<Count>]) -> Option<Count> {
    let known: u64 = counts.iter().flatten().map(|count| count.number()).sum();
    let is_whole = counts
        .iter()
        .all(|count| matches!(count, Some(Count::Exact(_))));
    match known {
        _ if is_whole => Some(Count::Exact(known)),
        0 => None,
        _ => Some(Count::AtLeast(known)),
    }
}

/// How many runs each of the configured queues has, or why that is not known. It takes none
/// and changes no order.
async fn count_queues(app: &AppInstance) -> Vec<Result<Count, String>> {
    let counts = app.config.broker_queues.iter().map(|name| async move {
        let names = std::slice::from_ref(name);
        let count = app.broker.count_invocations_in_queues(names, None);
        let count = within(COUNT_PATIENCE, count).await;
        count.map(|count| Count::Exact(count as u64))
    });
    join_all(counts).await
}

/// The configured queues with what is known about them.
async fn read_queues(
    state: &AppState,
    app: &AppInstance,
    rate_waiting: Option<&WaitingTasks>,
) -> QueuesView {
    // The same runs as on the overview: also the open ones that are older.
    let range = TimeRange::parse(&RangeParams::default(), Utc::now());
    let (counted, window) = tokio::join!(count_queues(app), runs::load(state, app, &range));
    let mut notes = Vec::new();
    let window = match window {
        Ok(window) => Some(window),
        Err(error) => {
            notes.push(format!(
                "Which run waits longest could not be read: {error}"
            ));
            None
        }
    };
    let waiting = window.as_ref().map(waiting_by_queue).unwrap_or_default();
    let mut counts: Vec<Option<Count>> = Vec::with_capacity(counted.len());
    for (name, count) in app.config.broker_queues.iter().zip(counted) {
        counts.push(match count {
            Ok(count) => Some(count),
            // So many wait for sure: the page has read them.
            Err(why) => {
                notes.push(format!(
                    "The runs in the queue {name} were not counted: {why}."
                ));
                let known = waiting.get(name.as_str()).map(|runs| runs.len() as u64);
                known.map(Count::AtLeast)
            }
        });
    }
    let number = |count: Option<Count>| count.map_or(0, Count::number);
    let fullest = counts.iter().copied().map(number).max().unwrap_or(0);

    // With too many open runs the window has the newest ones: then only the broker knows.
    let whole = window.as_ref().filter(|window| window.more_open == 0);
    let mut oldest = whole.map(|_| oldest_by_queue(&waiting)).unwrap_or_default();
    let mut ages: HashMap<String, String> = HashMap::new();
    for (name, count) in app.config.broker_queues.iter().zip(&counts) {
        if number(*count) == 0 {
            continue;
        }
        let seconds = match (oldest.get(name), &whole) {
            (Some(run), Some(window)) => words::seconds_between(run.since, window.as_of()),
            (_, Some(_)) => continue,
            (_, None) => match within(COUNT_PATIENCE, app.broker.oldest_waiting(name)).await {
                Ok(Some(age)) if !age.is_zero() => age.as_secs_f64(),
                Ok(_) => continue,
                Err(error) => {
                    tracing::warn!(%error, queue = %name, "cannot read how long runs wait");
                    break;
                }
            },
        };
        ages.insert(name.clone(), words::duration(seconds));
    }
    let workers = window.as_ref().map(workers_that_answer);

    let taken = if app.config.runner_queues.is_empty() {
        &app.config.broker_queues
    } else {
        &app.config.runner_queues
    };
    let head = wait_words(all_of(&counts));
    let queues = app
        .config
        .broker_queues
        .iter()
        .zip(counts)
        .map(|(name, count)| {
            let consumed = taken.contains(name);
            let some_wait = number(count) > 0;
            let (tasks, more_tasks, all_tasks) = tasks_of(app, name);
            QueueRow {
                name: name.clone(),
                waiting: count.map_or_else(|| "–".to_owned(), count_words),
                percent: share(number(count), fullest),
                consumed,
                stuck: some_wait && !consumed,
                oldest: oldest.remove(name).filter(|_| some_wait),
                lasts: ages.remove(name),
                tasks,
                more_tasks,
                all_tasks,
            }
        })
        .collect();

    QueuesView {
        queues,
        head,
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

/// The runs of the window that wait in a queue, by the name of the queue.
fn waiting_by_queue(window: &RunWindow) -> HashMap<&str, Vec<&Run>> {
    let mut waiting: HashMap<&str, Vec<&Run>> = HashMap::new();
    for (run, reason) in window.waiting() {
        if let WaitReason::Queue(queue) = reason {
            waiting.entry(queue.as_str()).or_default().push(run);
        }
    }
    waiting
}

/// The run that waits longest in each queue.
fn oldest_by_queue(waiting: &HashMap<&str, Vec<&Run>>) -> HashMap<String, OldestRun> {
    waiting
        .iter()
        .filter_map(|(queue, runs)| {
            let run = runs.iter().min_by_key(|run| run.since)?;
            let row = OldestRun {
                id: run.id.clone(),
                task: run.task().to_owned(),
                task_id: run.task_id().to_owned(),
                since_full: full_time(run.since),
                since: run.since,
            };
            Some(((*queue).to_owned(), row))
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

fn share(part: u64, whole: u64) -> u64 {
    part.saturating_mul(100) / whole.max(1)
}

async fn purge(State(state): State<AppState>) -> AppResult<Redirect> {
    let app = get_active_app(&state)?;
    let purged = app.broker.purge(None).await;
    purged.map_err(|error| not_done("Not all queues were purged", &error))?;
    Ok(Redirect::to("/broker"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_queue_that_was_not_counted_leaves_the_sum_open() {
        use Count::{AtLeast, Exact};
        for (counts, words) in [
            (vec![], "no run waits"),
            (vec![Some(Exact(0)), Some(Exact(1))], "1 run waits"),
            (vec![Some(Exact(1_000)), Some(Exact(1))], "1,001 runs wait"),
            (vec![Some(Exact(2)), None], "2+ runs wait"),
            (vec![Some(Exact(2)), Some(AtLeast(3))], "5+ runs wait"),
            (
                vec![Some(Exact(0)), None],
                "an unknown number of runs waits",
            ),
        ] {
            assert_eq!(wait_words(all_of(&counts)), words, "{counts:?}");
        }
    }
}
