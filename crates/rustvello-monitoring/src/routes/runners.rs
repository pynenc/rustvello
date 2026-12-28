//! The pages of the workers: every process with its slots, and one of them alone.

use std::collections::{BTreeMap, HashMap, HashSet};

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::response::IntoResponse;
use axum::Router;
use chrono::{DateTime, Utc};
use futures_util::{stream, StreamExt};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::status::InvocationStatus;

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::query::{PageRequest, TotalCount};
use crate::routes::atomic_service::{rounds, Round};
use crate::runs::overview::length;
use crate::runs::{
    self, words, Activity, Outcome, RangeParams, Run, RunState, RunWindow, TimeRange, Worker,
    WorkerState,
};
use crate::state::AppState;
use crate::util::formatting::{thousands, truncate_id};
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::view::PaginationView;
use crate::AppInstance;

/// Class of the workers that run in a slot lent to a waiting task body.
const LENT_WORKER_CLS: &str = "LentWorker";
/// A worker without a sign of life for longer than this has no record worth asking for.
const RECORDS_SECONDS: u64 = 30 * 24 * 3600;
/// Little squares in one row, then a number.
const SQUARES: usize = 16;
/// Silent workers in the table, then a number.
const SILENT_ROWS: usize = 20;
/// With more workers than this the slots are folded until somebody opens them.
const OPEN_WORKERS: usize = 4;
/// Rounds of the atomic service on the page of one worker.
const ROUNDS: usize = 6;
/// Reads at the same time.
const PARALLEL: usize = 16;

/// Name, value and the option it comes from.
pub(crate) type Setting = (&'static str, String, &'static str);

#[derive(serde::Deserialize, Default)]
pub struct RunnerDetailQuery {
    pub page: Option<usize>,
    pub limit: Option<usize>,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(overview))
        .route("/refresh", axum::routing::get(refresh))
        .route("/{runner_id}", axum::routing::get(detail))
}

#[allow(dead_code)]
#[derive(serde::Serialize)]
pub(crate) struct RunnerRow {
    runner_id: String,
    short_id: String,
    runner_cls: String,
    runner_language: String,
    executor_kind: String,
    hostname: String,
    pid: String,
    started_at: String,
    last_heartbeat_secs_ago: u64,
    is_active: bool,
    is_atomic_eligible: bool,
    has_execution_history: bool,
    last_service_start: String,
    last_service_duration_secs: String,
    parent_runner_id: Option<String>,
    parent_runner_cls: Option<String>,
    /// Active lent slots below this runner, at any depth.
    lent_slots: usize,
    // The same times once more, for the page.
    #[serde(skip)]
    started: Option<DateTime<Utc>>,
    #[serde(skip)]
    last_heartbeat: DateTime<Utc>,
    #[serde(skip)]
    last_round: Option<(DateTime<Utc>, Option<DateTime<Utc>>)>,
}

impl RunnerRow {
    fn is_lent_slot(&self) -> bool {
        self.is_active && self.runner_cls == LENT_WORKER_CLS
    }
}

/// The parent of each runner that has one.
fn parents_of(rows: &[RunnerRow]) -> HashMap<String, String> {
    rows.iter()
        .filter_map(|row| Some((row.runner_id.clone(), row.parent_runner_id.clone()?)))
        .collect()
}

/// Count each active lent slot at every runner above it: a lent slot can hang from
/// a worker, whose runner is the one an operator looks at.
fn count_lent_slots(rows: &mut [RunnerRow]) {
    let parents = parents_of(rows);
    let mut counts: HashMap<String, usize> = HashMap::new();
    for row in rows.iter().filter(|row| row.is_lent_slot()) {
        // Bounded, should stored contexts ever name each other as parents.
        let mut above = parents.get(&row.runner_id);
        for _ in 0..rows.len() {
            let Some(parent) = above else { break };
            *counts.entry(parent.clone()).or_default() += 1;
            above = parents.get(parent);
        }
    }
    for row in rows {
        row.lent_slots = counts.get(&row.runner_id).copied().unwrap_or(0);
    }
}

pub(crate) async fn collect_runner_rows(app: &AppInstance) -> Vec<RunnerRow> {
    let timeout = app.config.runner_dead_after_seconds;
    let active_runners = app
        .orchestrator
        .get_active_runners(timeout, None)
        .await
        .unwrap_or_default();

    let mut rows = Vec::new();
    for runner in &active_runners {
        let ctx = app
            .state_backend
            .get_runner_context(runner.runner_id.as_ref())
            .await
            .ok()
            .flatten();

        let hb_secs_ago = (Utc::now() - runner.last_heartbeat).num_seconds().max(0) as u64;
        let is_active = hb_secs_ago <= timeout;

        let has_execution_history = runner.last_service_start.is_some();

        let last_service_start = runner
            .last_service_start
            .map_or_else(|| "—".to_owned(), |t| t.format("%H:%M:%S UTC").to_string());

        let last_service_duration_secs = match (runner.last_service_start, runner.last_service_end)
        {
            (Some(s), Some(e)) => {
                let d = (e - s).num_milliseconds() as f64 / 1000.0;
                format!("{d:.2}s")
            }
            _ => "—".to_owned(),
        };

        let short_id = truncate_id(runner.runner_id.as_ref());
        rows.push(RunnerRow {
            runner_id: runner.runner_id.to_string(),
            short_id,
            runner_cls: ctx
                .as_ref()
                .map_or_else(|| "Unknown".to_owned(), |c| c.runner_cls.clone()),
            runner_language: ctx
                .as_ref()
                .map_or_else(|| "unknown".to_owned(), |c| c.runner_language.to_string()),
            executor_kind: ctx
                .as_ref()
                .map_or_else(|| "unknown".to_owned(), |c| c.executor_kind.to_string()),
            hostname: ctx
                .as_ref()
                .map_or_else(|| "—".to_owned(), |c| c.hostname.clone()),
            pid: ctx
                .as_ref()
                .map_or_else(|| "—".to_owned(), |c| c.pid.to_string()),
            started_at: ctx.as_ref().map_or_else(
                || "—".to_owned(),
                |c| c.started_at.format("%Y-%m-%d %H:%M:%S").to_string(),
            ),
            last_heartbeat_secs_ago: hb_secs_ago,
            is_active,
            is_atomic_eligible: runner.can_run_atomic_service,
            has_execution_history,
            last_service_start,
            last_service_duration_secs,
            parent_runner_id: ctx.as_ref().and_then(|c| c.parent_runner_id.clone()),
            parent_runner_cls: ctx.as_ref().and_then(|c| c.parent_runner_cls.clone()),
            lent_slots: 0,
            started: ctx.as_ref().map(|c| c.started_at),
            last_heartbeat: runner.last_heartbeat,
            last_round: runner
                .last_service_start
                .map(|start| (start, runner.last_service_end)),
        });
    }
    count_lent_slots(&mut rows);
    rows.sort_by(|a, b| a.runner_id.cmp(&b.runner_id));
    rows
}

/// How many worker processes have a recent heartbeat, and how many slots they have.
pub(crate) fn process_count(rows: &[RunnerRow]) -> (usize, usize) {
    let processes = rows.iter().filter(|row| row.parent_runner_id.is_none());
    let slots = rows
        .iter()
        .filter(|row| row.parent_runner_id.is_some() && !row.is_lent_slot());
    (processes.count(), slots.count())
}

// ---------------------------------------------------------------------------
// Words
// ---------------------------------------------------------------------------

/// `2 s ago`, `7 min 13 s ago`.
fn ago(seen: DateTime<Utc>, now: DateTime<Utc>) -> String {
    let seconds = words::seconds_between(seen, now).floor();
    if seconds < 1.0 {
        "now".to_owned()
    } else {
        format!("{} ago", length(seconds))
    }
}

/// The whole time, for a title.
pub(crate) fn stamp(at: DateTime<Utc>) -> String {
    format!("{} UTC", at.format("%Y-%m-%d %H:%M:%S%.3f"))
}

/// A time with its whole form for the title, or a dash.
fn time_words(at: Option<DateTime<Utc>>, now: DateTime<Utc>) -> (String, String) {
    at.map_or_else(
        || ("–".to_owned(), "not known".to_owned()),
        |at| (words::clock(at, now), stamp(at)),
    )
}

/// `web-1 · 3838`, or the cut id when nothing is stored about the process.
pub(crate) fn process_name(context: Option<&StoredRunnerContext>, id: &str) -> String {
    match context {
        Some(context) if context.pid != 0 => format!("{} · {}", context.hostname, context.pid),
        _ => words::cut_middle(id, 8),
    }
}

/// What is stored about these workers. One that cannot be read is left out.
pub(crate) async fn read_contexts(
    app: &AppInstance,
    ids: Vec<String>,
) -> HashMap<String, StoredRunnerContext> {
    let store = &app.state_backend;
    stream::iter(ids.into_iter().map(|id| async move {
        let context = store.get_runner_context(&id).await.ok().flatten()?;
        Some((id, context))
    }))
    .buffer_unordered(PARALLEL)
    .filter_map(|found| async move { found })
    .collect()
    .await
}

/// Minutes from the settings as `6 s` or `1 min`.
pub(crate) fn minutes(value: f64) -> String {
    // Whole milliseconds: 0.1 min is 6 s and not 6.000000000000001 s.
    length((value * 60_000.0).round() / 1000.0)
}

fn settings(config: &AppConfig) -> Vec<Setting> {
    vec![
        (
            "Sign of life every",
            length(config.heartbeat_interval_seconds as f64),
            "heartbeat_interval_seconds",
        ),
        (
            "Counts as dead after",
            format!(
                "{} of silence",
                length(config.runner_dead_after_seconds as f64)
            ),
            "runner_dead_after_seconds",
        ),
        (
            "Looks for lost runs every",
            length(config.recovery_check_interval_seconds as f64),
            "recovery_check_interval_seconds",
        ),
        (
            "Recoveries of one run",
            if config.max_invocation_recoveries == 0 {
                "no limit".to_owned()
            } else {
                format!("at most {}", config.max_invocation_recoveries)
            },
            "max_invocation_recoveries",
        ),
        (
            "Asks for its turn every",
            minutes(config.atomic_service_check_interval_minutes),
            "atomic_service_check_interval_minutes: the turn at the atomic service",
        ),
        (
            "Extra slots it may lend",
            match config.max_lent_slots {
                None => "256, or 4 per process".to_owned(),
                Some(0) => "none".to_owned(),
                Some(most) => format!("at most {most}"),
            },
            "max_lent_slots: 256 with threads, 4 per worker process unless it is set",
        ),
    ]
}

// ---------------------------------------------------------------------------
// All workers
// ---------------------------------------------------------------------------

/// The run a slot has now.
struct Work {
    id: String,
    task: String,
    title: String,
}

/// One slot under its worker.
struct SlotView {
    id: String,
    short: String,
    kind: String,
    executor: String,
    lent: bool,
    /// `busy`, `free` or `gone`: also the class of its square.
    square: &'static str,
    class: &'static str,
    word: &'static str,
    work: Option<Work>,
    runs: usize,
    seen: String,
    seen_title: String,
    started: String,
    started_title: String,
}

/// One worker process.
struct WorkerView {
    id: String,
    name: String,
    class: &'static str,
    word: &'static str,
    died: bool,
    language: String,
    executor: String,
    kind: String,
    squares: Vec<&'static str>,
    more_squares: usize,
    slots_words: String,
    runs: usize,
    seen: String,
    seen_title: String,
    started: String,
    started_title: String,
    service: String,
    service_title: String,
    timeline_url: String,
    slots: Vec<SlotView>,
    /// Its slots are shown before anybody asks.
    open: bool,
    /// The line above it: the first of the silent workers has one.
    heading: Option<String>,
}

struct WorkerList {
    workers: Vec<WorkerView>,
    /// `3 workers, 12 slots, 7 busy`.
    fact: String,
    more_silent: usize,
    /// The runs could be read, so the busy slots are known.
    runs_known: bool,
}

/// What the runs of the last minutes say about the slots.
struct Known<'a> {
    window: Option<&'a RunWindow>,
    busy: HashMap<&'a str, &'a Run>,
    runs: HashMap<&'a str, usize>,
}

impl<'a> Known<'a> {
    fn new(window: Option<&'a RunWindow>) -> Self {
        let runs = window
            .into_iter()
            .flat_map(|window| &window.workers)
            .flat_map(|worker| &worker.slots)
            .map(|slot| (slot.id.as_str(), slot.runs))
            .collect();
        Self {
            window,
            busy: window.map(running_by_slot).unwrap_or_default(),
            runs,
        }
    }

    fn work(&self, slot: &str) -> Option<Work> {
        self.busy.get(slot).map(|run| Work {
            id: run.id.clone(),
            task: run.task().to_owned(),
            title: format!("{}, {}", run.task_id(), run.id),
        })
    }
}

/// The run that each busy slot has.
fn running_by_slot(window: &RunWindow) -> HashMap<&str, &Run> {
    window
        .runs
        .iter()
        .filter(|run| run.state == RunState::Running)
        .filter_map(|run| {
            let last = run.segments.last()?;
            let has_it = matches!(
                last.activity,
                Activity::Taken | Activity::Runs(Outcome::StillRuns)
            );
            let slot = last.slot.as_deref()?;
            has_it.then_some((slot, run))
        })
        .collect()
}

fn timeline_of(id: &str, time: Option<TimeWindow>) -> String {
    MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(scope_of(id, time))
        .href()
}

fn scope_of(id: &str, time: Option<TimeWindow>) -> MonitoringScope {
    MonitoringScope {
        runner_ids: vec![id.to_owned()],
        time,
        ..MonitoringScope::default()
    }
}

/// The last quarter of an hour of a silent worker: the range of now shows nothing of it.
fn last_minutes(seen: DateTime<Utc>) -> TimeWindow {
    TimeWindow::new(seen - chrono::Duration::minutes(15), seen)
}

async fn worker_list(state: &AppState, app: &AppInstance) -> WorkerList {
    let now = Utc::now();
    let range = TimeRange::parse(&RangeParams::default(), now);
    let (rows, window) = tokio::join!(collect_runner_rows(app), runs::load(state, app, &range));
    let window = match window {
        Ok(window) => Some(window),
        Err(error) => {
            tracing::warn!(%error, "cannot read the runs of the workers");
            None
        }
    };
    let silent_ids: Vec<String> = silent_workers(&rows, window.as_ref())
        .iter()
        .take(SILENT_ROWS)
        .map(|worker| worker.id.clone())
        .collect();
    let contexts = read_contexts(app, silent_ids).await;
    build_list(rows, window.as_ref(), &contexts, now)
}

/// Runners by the process at the top of their line of parents.
fn by_process(rows: Vec<RunnerRow>) -> BTreeMap<String, Vec<RunnerRow>> {
    let parents = parents_of(&rows);
    let mut processes: BTreeMap<String, Vec<RunnerRow>> = BTreeMap::new();
    for row in rows {
        let mut top = row.runner_id.as_str();
        // Bounded, should stored contexts ever name each other as parents.
        for _ in 0..parents.len() {
            let Some(parent) = parents.get(top) else {
                break;
            };
            top = parent;
        }
        let top = top.to_owned();
        processes.entry(top).or_default().push(row);
    }
    processes
}

/// Workers that had runs or a sign of life in the last minutes and have no recent
/// heartbeat. Those that died first, then the last one seen first.
fn silent_workers<'a>(rows: &[RunnerRow], window: Option<&'a RunWindow>) -> Vec<&'a Worker> {
    let Some(window) = window else {
        return Vec::new();
    };
    let alive: HashSet<&str> = rows
        .iter()
        .flat_map(|row| {
            [
                Some(row.runner_id.as_str()),
                row.parent_runner_id.as_deref(),
            ]
        })
        .flatten()
        .collect();
    let slots: HashSet<&str> = window
        .workers
        .iter()
        .flat_map(|worker| {
            worker
                .slots
                .iter()
                .map(|slot| slot.id.as_str())
                .filter(move |slot| *slot != worker.id)
        })
        .collect();
    let mut silent: Vec<&Worker> = window
        .workers
        .iter()
        .filter(|worker| {
            let id = worker.id.as_str();
            !alive.contains(id) && !slots.contains(id)
        })
        .collect();
    silent.sort_by_key(|worker| {
        (
            worker.state != WorkerState::Died,
            std::cmp::Reverse(worker.last_seen),
        )
    });
    silent
}

fn build_list(
    rows: Vec<RunnerRow>,
    window: Option<&RunWindow>,
    contexts: &HashMap<String, StoredRunnerContext>,
    now: DateTime<Utc>,
) -> WorkerList {
    let known = Known::new(window);
    let silent = silent_workers(&rows, window);
    let mut workers: Vec<WorkerView> = by_process(rows)
        .into_iter()
        .map(|(id, members)| answering_worker(id, members, &known, now))
        .collect();
    workers.sort_by(|a, b| (&a.name, &a.id).cmp(&(&b.name, &b.id)));

    let fact = list_fact(&workers, silent.len(), window.is_some());
    let open = workers.len() <= OPEN_WORKERS;
    for worker in &mut workers {
        worker.open = open;
    }
    let shown = silent.len().min(SILENT_ROWS);
    for (index, worker) in silent.iter().take(SILENT_ROWS).enumerate() {
        let mut view = silent_worker(worker, contexts.get(&worker.id), now);
        if index == 0 {
            view.heading = Some(format!(
                "{} without a recent sign of life, seen in the last 15 min",
                words::count(silent.len(), "worker", "workers")
            ));
        }
        workers.push(view);
    }
    WorkerList {
        workers,
        fact,
        more_silent: silent.len() - shown,
        runs_known: window.is_some(),
    }
}

fn list_fact(workers: &[WorkerView], silent: usize, runs_known: bool) -> String {
    let slots = || workers.iter().flat_map(|worker| &worker.slots);
    let own = slots().filter(|slot| !slot.lent).count();
    let busy = slots()
        .filter(|slot| !slot.lent && slot.square == "busy")
        .count();
    let lent = slots().filter(|slot| slot.lent).count();
    let mut parts = vec![
        words::count(workers.len(), "worker", "workers"),
        words::count(own, "slot", "slots"),
    ];
    if runs_known && own > 0 {
        parts.push(format!("{busy} busy"));
    }
    if lent > 0 {
        parts.push(format!("{lent} lent"));
    }
    if silent > 0 {
        parts.push(format!("{silent} silent"));
    }
    parts.join(", ")
}

fn slot_view(row: &RunnerRow, known: &Known<'_>, now: DateTime<Utc>) -> SlotView {
    let work = known.work(&row.runner_id);
    let (square, class, word) = match (&work, known.window) {
        (Some(_), _) => ("busy", "s-run", "Busy"),
        (None, Some(_)) => ("free", "s-off", "Free"),
        (None, None) => ("free", "s-off", "Answers"),
    };
    let (started, started_title) = time_words(row.started, now);
    SlotView {
        id: row.runner_id.clone(),
        short: row.short_id.clone(),
        kind: row.runner_cls.clone(),
        executor: row.executor_kind.clone(),
        lent: row.is_lent_slot(),
        square,
        class,
        word,
        work,
        runs: known.runs.get(row.runner_id.as_str()).copied().unwrap_or(0),
        seen: ago(row.last_heartbeat, now),
        seen_title: stamp(row.last_heartbeat),
        started,
        started_title,
    }
}

/// The squares of its own slots, how many are left out, and the same in words.
fn slots_summary(slots: &[SlotView], runs_known: bool) -> (Vec<&'static str>, usize, String) {
    let own: Vec<&'static str> = slots
        .iter()
        .filter(|slot| !slot.lent)
        .map(|slot| slot.square)
        .collect();
    let lent = slots.len() - own.len();
    let count = |square: &str| own.iter().filter(|found| **found == square).count();
    let (busy, gone) = (count("busy"), count("gone"));
    let mut text = if slots.is_empty() {
        "no slot".to_owned()
    } else if gone > 0 {
        format!("{gone} gone")
    } else if runs_known {
        format!("{busy} of {} busy", own.len())
    } else {
        words::count(own.len(), "slot", "slots")
    };
    if lent > 0 {
        text.push_str(&format!(", {lent} lent"));
    }
    let more = own.len().saturating_sub(SQUARES);
    (own.into_iter().take(SQUARES).collect(), more, text)
}

/// Whether it takes part in the atomic service, and its last round.
fn service_words(process: Option<&RunnerRow>, now: DateTime<Utc>) -> (String, String) {
    let Some(process) = process.filter(|row| row.is_atomic_eligible) else {
        return (
            "no".to_owned(),
            "It does not take part in the atomic service".to_owned(),
        );
    };
    match process.last_round {
        None => (
            "yes, no round yet".to_owned(),
            "It takes part in the atomic service and had no round yet".to_owned(),
        ),
        Some((start, end)) => {
            let took = end.map_or_else(String::new, |end| {
                format!(
                    ", took {}",
                    words::duration(words::seconds_between(start, end))
                )
            });
            (
                format!("yes, last {}", words::clock(start, now)),
                format!(
                    "It takes part in the atomic service. Its last round: {}{took}",
                    stamp(start)
                ),
            )
        }
    }
}

fn answering_worker(
    id: String,
    mut members: Vec<RunnerRow>,
    known: &Known<'_>,
    now: DateTime<Utc>,
) -> WorkerView {
    let place = members.iter().position(|row| row.runner_id == id);
    let process = place.map(|place| members.remove(place));
    members.sort_by(|a, b| {
        (a.is_lent_slot(), a.started, &a.runner_id).cmp(&(
            b.is_lent_slot(),
            b.started,
            &b.runner_id,
        ))
    });
    // A process with work of its own is a slot too.
    let own_work = process
        .as_ref()
        .filter(|row| known.runs.contains_key(row.runner_id.as_str()));
    let slots: Vec<SlotView> = own_work
        .into_iter()
        .chain(&members)
        .map(|row| slot_view(row, known, now))
        .collect();
    let (squares, more_squares, slots_words) = slots_summary(&slots, known.window.is_some());
    let lead = process.as_ref().or_else(|| members.first());
    let text = |of: fn(&RunnerRow) -> &String| lead.map_or_else(String::new, |row| of(row).clone());
    let name = match lead {
        Some(row) if row.pid != "—" => format!("{} · {}", row.hostname, row.pid),
        _ => words::cut_middle(&id, 8),
    };
    let seen = process
        .iter()
        .chain(&members)
        .map(|row| row.last_heartbeat)
        .max();
    let (started, started_title) = time_words(lead.and_then(|row| row.started), now);
    let (service, service_title) = service_words(process.as_ref(), now);
    WorkerView {
        name,
        class: "s-done",
        word: "Answers",
        died: false,
        language: text(|row| &row.runner_language),
        executor: text(|row| &row.executor_kind),
        kind: text(|row| &row.runner_cls),
        squares,
        more_squares,
        slots_words,
        runs: slots.iter().map(|slot| slot.runs).sum(),
        seen: seen.map_or_else(|| "–".to_owned(), |seen| ago(seen, now)),
        seen_title: seen.map_or_else(String::new, stamp),
        started,
        started_title,
        service,
        service_title,
        timeline_url: timeline_of(&id, None),
        slots,
        open: false,
        heading: None,
        id,
    }
}

fn silent_worker(
    worker: &Worker,
    context: Option<&StoredRunnerContext>,
    now: DateTime<Utc>,
) -> WorkerView {
    let slots: Vec<SlotView> = worker
        .slots
        .iter()
        .map(|slot| SlotView {
            id: slot.id.clone(),
            short: truncate_id(&slot.id),
            kind: "–".to_owned(),
            executor: "–".to_owned(),
            lent: slot.lent,
            square: "gone",
            class: "s-off",
            word: "Gone",
            work: None,
            runs: slot.runs,
            seen: "–".to_owned(),
            seen_title: "not known".to_owned(),
            started: "–".to_owned(),
            started_title: "not known".to_owned(),
        })
        .collect();
    let (squares, more_squares, slots_words) = slots_summary(&slots, true);
    let (class, word) = match worker.state {
        WorkerState::Died => ("s-fail", "Died"),
        WorkerState::Silent => ("s-off", "Silent"),
        WorkerState::Unknown => ("s-off", "No record"),
        WorkerState::Answers => ("s-done", "Answers"),
    };
    let (started, started_title) = time_words(context.map(|context| context.started_at), now);
    WorkerView {
        id: worker.id.clone(),
        name: worker.name(),
        class,
        word,
        died: worker.state == WorkerState::Died,
        language: worker.language.clone(),
        executor: context.map_or_else(String::new, |context| context.executor_kind.to_string()),
        kind: context.map_or_else(|| "–".to_owned(), |context| context.runner_cls.clone()),
        squares,
        more_squares,
        slots_words,
        runs: worker.runs,
        seen: worker
            .last_seen
            .map_or_else(|| "–".to_owned(), |seen| ago(seen, now)),
        seen_title: worker
            .last_seen
            .map_or_else(|| "not known".to_owned(), stamp),
        started,
        started_title,
        service: "–".to_owned(),
        service_title: "It has no turn while it is silent".to_owned(),
        timeline_url: timeline_of(&worker.id, worker.last_seen.map(last_minutes)),
        slots,
        open: false,
        heading: None,
    }
}

#[derive(Template)]
#[template(path = "runners/overview.html")]
struct RunnersOverviewTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    list: WorkerList,
    facts: Vec<Setting>,
}

async fn overview(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    Ok(HtmlTemplate(RunnersOverviewTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "runners",
        list: worker_list(&state, &app).await,
        facts: settings(&app.config),
    }))
}

#[derive(Template)]
#[template(path = "runners/partials/runners_table.html")]
struct RunnersTablePartial {
    list: WorkerList,
}

async fn refresh(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let list = worker_list(&state, &app).await;
    Ok(HtmlTemplate(RunnersTablePartial { list }))
}

// ---------------------------------------------------------------------------
// One worker, or one of its slots
// ---------------------------------------------------------------------------

/// The process a slot belongs to.
struct ParentView {
    id: String,
    name: String,
    kind: String,
    thread: Option<String>,
}

/// A slot on the page of its worker.
struct ChildView {
    id: String,
    short: String,
    kind: String,
    executor: String,
    process: String,
    lent: bool,
    class: &'static str,
    word: &'static str,
    seen: String,
    seen_title: String,
}

/// A run that this worker had.
struct RunLine {
    id: String,
    short: String,
    task: String,
    task_id: String,
    is_workflow: bool,
    call_id: String,
    call_short: String,
    class: &'static str,
    word: &'static str,
    submitted: String,
    submitted_title: String,
    waited: String,
    ran: String,
    attempts: usize,
    slot: String,
    slot_id: String,
    timeline_url: String,
}

#[derive(Template)]
#[template(path = "runners/detail.html")]
struct RunnerDetailTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    runner_id: String,
    name: String,
    /// Something is stored about it.
    known: bool,
    class: &'static str,
    word: &'static str,
    kind: String,
    language: String,
    executor: String,
    hostname: String,
    pid: String,
    thread: String,
    started: String,
    started_title: String,
    seen: String,
    seen_title: String,
    parent: Option<ParentView>,
    takes_part: bool,
    rounds: Vec<Round>,
    slots: Vec<ChildView>,
    slots_words: String,
    runs: Vec<RunLine>,
    run_total: String,
    /// Runs in the index of this worker whose history cannot be shown any more.
    runs_missing: usize,
    pages: PaginationView,
    pages_path: String,
    timeline_url: String,
    runs_url: String,
    logs_url: String,
}

/// State class and word of a worker that was last seen at `seen`.
fn state_of(
    seen: Option<DateTime<Utc>>,
    dead_after: u64,
    now: DateTime<Utc>,
) -> (&'static str, &'static str) {
    match seen {
        Some(seen) if words::seconds_between(seen, now).floor() <= dead_after as f64 => {
            ("s-done", "Answers")
        }
        Some(_) => ("s-off", "Silent"),
        None => ("s-off", "No sign of life"),
    }
}

/// One page of the runs that these workers had, worker after worker, and how many
/// there are in all.
async fn read_run_ids(
    app: &AppInstance,
    workers: &[String],
    page: PageRequest,
) -> (Vec<InvocationId>, usize) {
    let mut ids = Vec::new();
    let mut seen = HashSet::new();
    let mut total = 0;
    let mut skip = page.offset();
    for worker in workers {
        let count = app
            .state_backend
            .count_invocations_by_runner(worker)
            .await
            .unwrap_or(0);
        total += count;
        let wanted = page.limit.saturating_sub(ids.len());
        if wanted == 0 {
            continue;
        }
        if skip >= count {
            skip -= count;
            continue;
        }
        let found = app
            .state_backend
            .get_invocation_ids_by_runner(worker, wanted, skip)
            .await
            .unwrap_or_default();
        skip = 0;
        for id in found {
            if seen.insert(id.to_string()) {
                ids.push(id);
            }
        }
    }
    (ids, total)
}

/// The lines of these runs in the same order, and how many have no history any more.
async fn read_runs(
    state: &AppState,
    app: &AppInstance,
    ids: Vec<InvocationId>,
    now: DateTime<Utc>,
) -> (Vec<RunLine>, usize) {
    if ids.is_empty() {
        return (Vec::new(), 0);
    }
    let places: HashMap<String, usize> = ids
        .iter()
        .enumerate()
        .map(|(place, id)| (id.to_string(), place))
        .collect();
    let mut runs = match runs::load_ids(state, app, ids, None).await {
        Ok(window) => window.map_or_else(Vec::new, |window| window.runs),
        Err(error) => {
            tracing::warn!(%error, "cannot read the runs of a worker");
            Vec::new()
        }
    };
    runs.sort_by_key(|run| places.get(&run.id).copied().unwrap_or(usize::MAX));
    let missing = places.len().saturating_sub(runs.len());
    (runs.iter().map(|run| run_line(run, now)).collect(), missing)
}

fn run_line(run: &Run, now: DateTime<Utc>) -> RunLine {
    let status = run
        .history
        .last()
        .map_or(InvocationStatus::Registered, |entry| {
            entry.status_record.status
        });
    let ran = run.ran();
    let slot = run.last_slot().unwrap_or_default();
    let time = TimeWindow::fit_default(run.submitted, run.ended().unwrap_or(now));
    RunLine {
        short: truncate_id(&run.id),
        task: run.task().to_owned(),
        task_id: run.task_id().to_owned(),
        is_workflow: run
            .identity
            .workflow
            .as_ref()
            .is_some_and(|(id, _)| *id == run.id),
        call_short: words::id(&run.identity.call_id),
        call_id: run.identity.call_id.clone(),
        class: words::status_class(status),
        word: words::status(status),
        submitted: words::clock(run.submitted, now),
        submitted_title: stamp(run.submitted),
        waited: run
            .waited_to_start()
            .map_or_else(|| "–".to_owned(), words::duration),
        ran: if ran > 0.0 {
            words::duration(ran)
        } else {
            "–".to_owned()
        },
        attempts: run.attempts,
        slot: truncate_id(slot),
        slot_id: slot.to_owned(),
        timeline_url: MonitoringLink::new(MonitoringDestination::Timeline)
            .with_scope(
                MonitoringScope::default()
                    .with_invocation(run.id.clone())
                    .with_time(time),
            )
            .with_selected_invocation(run.id.clone())
            .href(),
        id: run.id.clone(),
    }
}

fn child_view(
    context: &StoredRunnerContext,
    seen: Option<DateTime<Utc>>,
    dead_after: u64,
    now: DateTime<Utc>,
) -> ChildView {
    let (class, word) = state_of(seen, dead_after, now);
    ChildView {
        short: truncate_id(&context.runner_id),
        id: context.runner_id.clone(),
        kind: context.runner_cls.clone(),
        executor: context.executor_kind.to_string(),
        process: process_name(Some(context), &context.runner_id),
        lent: context.runner_cls == LENT_WORKER_CLS,
        class,
        word,
        seen: seen.map_or_else(|| "–".to_owned(), |seen| ago(seen, now)),
        seen_title: seen.map_or_else(|| "not known".to_owned(), stamp),
    }
}

/// `4 of 6 answer, 1 lent`: only what hangs from this worker directly.
fn children_words(slots: &[ChildView]) -> String {
    let answers = |slot: &&ChildView| slot.word == "Answers";
    let alive = slots.iter().filter(answers).count();
    let lent = slots
        .iter()
        .filter(answers)
        .filter(|slot| slot.lent)
        .count();
    let mut text = format!("{alive} of {} answer", slots.len());
    if lent > 0 {
        text.push_str(&format!(", {lent} lent"));
    }
    text
}

async fn detail(
    State(state): State<AppState>,
    Path(runner_id): Path<String>,
    Query(query): Query<RunnerDetailQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let now = Utc::now();
    let dead_after = app.config.runner_dead_after_seconds;
    let page = PageRequest::new(query.page, query.limit);

    let (context, children, records, all_rounds) = tokio::join!(
        app.state_backend.get_runner_context(&runner_id),
        app.state_backend.get_runner_contexts_by_parent(&runner_id),
        app.orchestrator.get_active_runners(RECORDS_SECONDS, None),
        app.orchestrator.get_atomic_service_timeline(),
    );
    let context = context.ok().flatten();
    let mut children = children.unwrap_or_default();
    children.sort_by(|a, b| a.runner_id.cmp(&b.runner_id));
    let records = records.unwrap_or_default();
    let last_seen: HashMap<String, DateTime<Utc>> = records
        .iter()
        .map(|record| (record.runner_id.to_string(), record.last_heartbeat))
        .collect();
    let record = records
        .iter()
        .find(|record| record.runner_id.to_string() == runner_id);

    let parent = match context.as_ref().and_then(|c| c.parent_runner_id.clone()) {
        Some(id) => {
            let stored = app
                .state_backend
                .get_runner_context(&id)
                .await
                .ok()
                .flatten();
            let kind = stored
                .as_ref()
                .map(|c| c.runner_cls.clone())
                .or_else(|| context.as_ref()?.parent_runner_cls.clone());
            Some(ParentView {
                name: process_name(stored.as_ref(), &id),
                kind: kind.unwrap_or_else(|| "–".to_owned()),
                thread: stored.map(|c| c.thread_id.to_string()),
                id,
            })
        }
        None => None,
    };

    let mut slots: Vec<ChildView> = children
        .iter()
        .map(|child| {
            let seen = last_seen.get(&child.runner_id).copied();
            child_view(child, seen, dead_after, now)
        })
        .collect();
    // Those that answer first, lent ones after the others.
    slots.sort_by_key(|slot| (slot.word != "Answers", slot.lent));

    let mut workers = vec![runner_id.clone()];
    workers.extend(children.iter().map(|child| child.runner_id.clone()));
    let (ids, total) = read_run_ids(&app, &workers, page).await;
    let (runs, runs_missing) = read_runs(&state, &app, ids, now).await;

    let own_rounds: Vec<_> = all_rounds
        .unwrap_or_default()
        .into_iter()
        .filter(|round| round.runner_id == runner_id)
        .take(ROUNDS)
        .collect();
    let seen = record.map(|record| record.last_heartbeat);
    let (class, word) = state_of(seen, dead_after, now);
    let time = seen.filter(|_| word != "Answers").map(last_minutes);
    let started = context.as_ref().map(|c| c.started_at);
    let (started, started_title) = time_words(started, now);
    let text = |of: fn(&StoredRunnerContext) -> String| {
        context.as_ref().map_or_else(|| "–".to_owned(), of)
    };
    let logs = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("log", &format!("runner:{runner_id}"))
        .finish();

    Ok(HtmlTemplate(RunnerDetailTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "runners",
        name: process_name(context.as_ref(), &runner_id),
        known: context.is_some() || record.is_some(),
        class,
        word,
        kind: text(|c| c.runner_cls.clone()),
        language: context
            .as_ref()
            .map_or_else(String::new, |c| c.runner_language.to_string()),
        executor: text(|c| c.executor_kind.to_string()),
        hostname: text(|c| c.hostname.clone()),
        pid: text(|c| c.pid.to_string()),
        thread: text(|c| c.thread_id.to_string()),
        started,
        started_title,
        seen: seen.map_or_else(|| "–".to_owned(), |seen| ago(seen, now)),
        seen_title: seen.map_or_else(|| "not known".to_owned(), stamp),
        parent,
        takes_part: record.is_some_and(|record| record.can_run_atomic_service),
        rounds: rounds(&own_rounds, &HashMap::new(), now),
        slots_words: children_words(&slots),
        slots,
        runs,
        run_total: thousands(total),
        runs_missing,
        pages: PaginationView::new(
            page,
            TotalCount::Exact(total),
            page.offset().saturating_add(page.limit) < total,
        ),
        pages_path: format!("/runners/{runner_id}"),
        timeline_url: timeline_of(&runner_id, time),
        runs_url: MonitoringLink::new(MonitoringDestination::InvocationList)
            .with_scope(scope_of(&runner_id, time))
            .href(),
        logs_url: format!("/log-explorer?{logs}"),
        runner_id,
    }))
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone};

    use super::*;
    use crate::runs::Slot;

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap()
    }

    fn row(id: &str, class: &str, parent: Option<&str>) -> RunnerRow {
        RunnerRow {
            runner_id: id.to_owned(),
            short_id: truncate_id(id),
            runner_cls: class.to_owned(),
            runner_language: "rust".to_owned(),
            executor_kind: "tokio".to_owned(),
            hostname: "web-1".to_owned(),
            pid: "3838".to_owned(),
            started_at: String::new(),
            last_heartbeat_secs_ago: 2,
            is_active: true,
            is_atomic_eligible: parent.is_none(),
            has_execution_history: false,
            last_service_start: String::new(),
            last_service_duration_secs: String::new(),
            parent_runner_id: parent.map(str::to_owned),
            parent_runner_cls: None,
            lent_slots: 0,
            started: Some(now() - Duration::minutes(5)),
            last_heartbeat: now() - Duration::seconds(2),
            last_round: None,
        }
    }

    fn silent(id: &str, state: WorkerState) -> Worker {
        Worker {
            id: id.to_owned(),
            host: "web-2".to_owned(),
            pid: 3840,
            language: "python".to_owned(),
            slots: vec![Slot {
                id: format!("{id}-slot"),
                lent: false,
                runs: 3,
            }],
            runs: 3,
            last_seen: Some(now() - Duration::seconds(433)),
            state,
            cut_off: 0,
        }
    }

    #[test]
    fn slots_stand_under_the_process_at_the_top() {
        let rows = vec![
            row("runner-1", "PersistentTokioRunner", None),
            row("worker-1", "PersistentTokioWorker", Some("runner-1")),
            row("lent-1", LENT_WORKER_CLS, Some("worker-1")),
            // Its process has no heartbeat of its own.
            row("worker-9", "PersistentTokioWorker", Some("runner-9")),
        ];
        let list = build_list(rows, None, &HashMap::new(), now());
        let slots: Vec<(&str, Vec<&str>)> = list
            .workers
            .iter()
            .map(|worker| {
                let slots = worker.slots.iter().map(|slot| slot.id.as_str());
                (worker.id.as_str(), slots.collect())
            })
            .collect();
        assert_eq!(
            slots,
            [
                ("runner-1", vec!["worker-1", "lent-1"]),
                ("runner-9", vec!["worker-9"]),
            ]
        );
        assert_eq!(list.workers[0].name, "web-1 · 3838");
        assert_eq!(list.workers[0].slots_words, "1 slot, 1 lent");
        assert_eq!(list.workers[0].seen, "2 s ago");
        assert_eq!(list.workers[0].service, "yes, no round yet");
        assert_eq!(list.fact, "2 workers, 2 slots, 1 lent");
    }

    #[test]
    fn silent_workers_come_last_and_one_that_answers_is_not_among_them() {
        let window = RunWindow {
            range: TimeRange::fixed(now() - Duration::minutes(15), now()),
            runs: Vec::new(),
            workers: vec![
                silent("quiet", WorkerState::Silent),
                silent("dead", WorkerState::Died),
                silent("runner-1", WorkerState::Answers),
            ],
            cut_at: None,
            more_open: 0,
            slot_worker: HashMap::new(),
        };
        let rows = vec![row("runner-1", "PersistentTokioRunner", None)];
        let list = build_list(rows, Some(&window), &HashMap::new(), now());
        let words: Vec<(&str, &str)> = list
            .workers
            .iter()
            .map(|worker| (worker.id.as_str(), worker.word))
            .collect();
        assert_eq!(
            words,
            [
                ("runner-1", "Answers"),
                ("dead", "Died"),
                ("quiet", "Silent")
            ]
        );
        assert_eq!(list.workers[1].slots_words, "1 gone");
        assert_eq!(list.workers[1].seen, "7 min 13 s ago");
        assert!(list.workers[1].heading.is_some() && list.workers[2].heading.is_none());
        assert_eq!(list.fact, "1 worker, 0 slots, 2 silent");
    }

    #[test]
    fn settings_have_readable_units() {
        assert_eq!(minutes(0.1), "6 s");
        assert_eq!(minutes(1.0 / 6.0), "10 s");
        assert_eq!(minutes(1.0), "1 min");
        assert_eq!(minutes(0.0), "0 s");
    }
}
