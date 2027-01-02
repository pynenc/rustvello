//! The pages of the workers: every process with its slots, and one of them alone.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Router;
use chrono::{DateTime, Utc};
use futures_util::{stream, StreamExt, TryStreamExt};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::ActiveRunnerInfo;
use rustvello_core::page::{
    ActiveRunnerFilter, Count, HistoryCursor, Page, PageSize, RunnerFilter, COUNT_MOST,
    MAX_BATCH_IDS,
};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatus;

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::query::{CursorRequest, DEFAULT_PAGE_SIZE, PAGE_SIZES};
use crate::routes::atomic_service::{rounds, Round};
use crate::runs::overview::length;
use crate::runs::{
    self, words, Activity, Outcome, RangeParams, Run, RunState, RunWindow, Slot, TimeRange, Worker,
    WorkerState,
};
use crate::state::AppState;
use crate::util::formatting::{thousands, truncate_id};
use crate::util::view_helpers::{get_active_app, render_error, AppResult, HtmlTemplate};
use crate::view::{count_words, PaginationView};
use crate::AppInstance;

/// Class of the workers that run in a slot lent to a waiting task body.
const LENT_WORKER_CLS: &str = "LentWorker";
/// Little squares in one row, then a number.
const SQUARES: usize = 16;
/// Slots of one worker in the list, then a number.
const SLOTS: usize = 32;
/// Slots on the page of their worker.
const SLOTS_OF_ONE: usize = 200;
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
pub struct RunnersQuery {
    /// Where the page begins: after this worker in the list, after this start on the
    /// page of one worker.
    pub after: Option<String>,
    pub limit: Option<usize>,
}

/// The page of a list by worker id that an address asks for.
pub(crate) fn page_by_id(
    after: Option<String>,
    limit: Option<usize>,
    most: usize,
) -> CursorRequest<RunnerId> {
    CursorRequest {
        after: after.filter(|id| !id.is_empty()).map(RunnerId::from),
        size: PageSize::new(limit.unwrap_or(DEFAULT_PAGE_SIZE).min(most)),
    }
}

/// The answer when a page cannot be made without what the store does not tell.
pub(crate) fn unread(what: &str, error: &RustvelloError) -> Response {
    tracing::warn!(%error, "{what} could not be read");
    render_error(
        StatusCode::SERVICE_UNAVAILABLE,
        &format!("{what} could not be read: {error}"),
    )
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(overview))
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
    // The same times once more, for the page.
    #[serde(skip)]
    started: Option<DateTime<Utc>>,
    #[serde(skip)]
    last_heartbeat: DateTime<Utc>,
    #[serde(skip)]
    last_round: Option<(DateTime<Utc>, Option<DateTime<Utc>>)>,
}

impl RunnerRow {
    fn new(
        runner: ActiveRunnerInfo,
        context: Option<StoredRunnerContext>,
        now: DateTime<Utc>,
        dead_after: u64,
    ) -> Self {
        let silence = (now - runner.last_heartbeat).num_seconds().max(0) as u64;
        let took = |(start, end): (DateTime<Utc>, DateTime<Utc>)| {
            format!("{:.2}s", (end - start).num_milliseconds() as f64 / 1000.0)
        };
        let round = runner.last_service_start.zip(runner.last_service_end);
        let id = runner.runner_id.to_string();
        let mut row = Self {
            short_id: truncate_id(&id),
            runner_id: id,
            runner_cls: "Unknown".to_owned(),
            runner_language: "unknown".to_owned(),
            executor_kind: "unknown".to_owned(),
            hostname: "—".to_owned(),
            pid: "—".to_owned(),
            started_at: "—".to_owned(),
            last_heartbeat_secs_ago: silence,
            is_active: silence <= dead_after,
            is_atomic_eligible: runner.can_run_atomic_service,
            has_execution_history: runner.last_service_start.is_some(),
            last_service_start: runner
                .last_service_start
                .map_or_else(|| "—".to_owned(), |t| t.format("%H:%M:%S UTC").to_string()),
            last_service_duration_secs: round.map_or_else(|| "—".to_owned(), took),
            parent_runner_id: None,
            parent_runner_cls: None,
            started: None,
            last_heartbeat: runner.last_heartbeat,
            last_round: runner
                .last_service_start
                .map(|start| (start, runner.last_service_end)),
        };
        if let Some(context) = context {
            row.runner_language = context.runner_language.to_string();
            row.executor_kind = context.executor_kind.to_string();
            row.pid = context.pid.to_string();
            row.started_at = context.started_at.format("%Y-%m-%d %H:%M:%S").to_string();
            row.started = Some(context.started_at);
            row.runner_cls = context.runner_cls;
            row.hostname = context.hostname;
            row.parent_runner_id = context.parent_runner_id;
            row.parent_runner_cls = context.parent_runner_cls;
        }
        row
    }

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

/// Whole workers, or the slots inside them, that gave a sign of life lately.
pub(crate) fn answering(app: &AppInstance, whole: Option<bool>) -> ActiveRunnerFilter {
    ActiveRunnerFilter {
        seen_within: Duration::from_secs(app.config.runner_dead_after_seconds),
        can_run_atomic_service: whole,
    }
}

/// These runners, in the same order, with what is stored about them.
pub(crate) async fn runner_rows(
    app: &AppInstance,
    runners: Vec<ActiveRunnerInfo>,
) -> Vec<RunnerRow> {
    let ids = runners.iter().map(|runner| runner.runner_id.to_string());
    let mut contexts = read_contexts(app, ids.collect()).await;
    let now = Utc::now();
    let dead_after = app.config.runner_dead_after_seconds;
    runners
        .into_iter()
        .map(|runner| {
            let context = contexts.remove(runner.runner_id.as_str());
            RunnerRow::new(runner, context, now, dead_after)
        })
        .collect()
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

/// What is stored about these workers. One without a record is left out, and all of
/// them when they cannot be read: the pages then show their ids.
pub(crate) async fn read_contexts(
    app: &AppInstance,
    ids: Vec<String>,
) -> HashMap<String, StoredRunnerContext> {
    let mut contexts = HashMap::with_capacity(ids.len());
    for some in ids.chunks(MAX_BATCH_IDS) {
        match app.state_backend.get_runner_contexts(some).await {
            Ok(found) => contexts.extend(
                found
                    .into_iter()
                    .map(|context| (context.runner_id.clone(), context)),
            ),
            Err(error) => tracing::warn!(%error, "cannot read the records of the workers"),
        }
    }
    contexts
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
    /// Slots that are left out of `slots`.
    more_slots: usize,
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
    /// All slots that answer were read, not only those that had runs.
    slots_known: bool,
    pagination: PaginationView,
}

/// One page of the workers that answer, with their slots.
struct Answering {
    rows: Vec<RunnerRow>,
    request: CursorRequest<RunnerId>,
    next: Option<RunnerId>,
    /// Every worker that answers. `None`: the store does not count them.
    total: Option<usize>,
    /// Whether `rows` has the slots too. With more than one page of them it has none.
    slots_known: bool,
}

impl Answering {
    /// There is no other page.
    fn is_all(&self) -> bool {
        self.request.after.is_none() && self.next.is_none()
    }
}

async fn read_answering(
    app: &AppInstance,
    request: CursorRequest<RunnerId>,
) -> RustvelloResult<Answering> {
    let store = &app.orchestrator;
    let (workers, slots) = (answering(app, Some(true)), answering(app, Some(false)));
    let (workers, slots, total) = tokio::try_join!(
        store.list_active_runners(&workers, request.after.as_ref(), request.size),
        store.list_active_runners(&slots, None, PageSize::MAX),
        store.count_active_runners(app.config.runner_dead_after_seconds),
    )?;
    let slots_known = slots.next.is_none();
    let mut runners = workers.items;
    if slots_known {
        runners.extend(slots.items);
    }
    Ok(Answering {
        rows: runner_rows(app, runners).await,
        request,
        next: workers.next,
        total,
        slots_known,
    })
}

/// What the runs of the last minutes say about the slots.
struct Known<'a> {
    window: Option<&'a RunWindow>,
    busy: HashMap<&'a str, &'a Run>,
    runs: HashMap<&'a str, usize>,
    /// The slots that answer are known too.
    slots: bool,
}

impl<'a> Known<'a> {
    fn new(window: Option<&'a RunWindow>, slots: bool) -> Self {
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
            slots,
        }
    }

    /// The slots of this worker that had runs in the last minutes.
    fn slots_with_runs(&self, worker: &str) -> &'a [Slot] {
        self.window
            .and_then(|window| window.workers.iter().find(|found| found.id == worker))
            .map_or(&[], |worker| worker.slots.as_slice())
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

async fn worker_list(
    state: &AppState,
    app: &AppInstance,
    request: CursorRequest<RunnerId>,
) -> AppResult<WorkerList> {
    let now = Utc::now();
    let range = TimeRange::parse(&RangeParams::default(), now);
    let (answering, window) =
        tokio::join!(read_answering(app, request), runs::load(state, app, &range));
    let answering = answering.map_err(|error| unread("The workers", &error))?;
    let window = match window {
        Ok(window) => Some(window),
        Err(error) => {
            tracing::warn!(%error, "cannot read the runs of the workers");
            None
        }
    };
    let silent_ids: Vec<String> = silent_workers(&answering, window.as_ref())
        .iter()
        .take(SILENT_ROWS)
        .map(|worker| worker.id.clone())
        .collect();
    let contexts = read_contexts(app, silent_ids).await;
    Ok(build_list(answering, window.as_ref(), &contexts, now))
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
/// heartbeat. Those that died first, then the last one seen first. Only the first page
/// has them.
fn silent_workers<'a>(answering: &Answering, window: Option<&'a RunWindow>) -> Vec<&'a Worker> {
    let Some(window) = window.filter(|_| answering.request.after.is_none()) else {
        return Vec::new();
    };
    let alive: HashSet<&str> = answering
        .rows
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
            worker.state != WorkerState::Answers && !alive.contains(id) && !slots.contains(id)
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
    answering: Answering,
    window: Option<&RunWindow>,
    contexts: &HashMap<String, StoredRunnerContext>,
    now: DateTime<Utc>,
) -> WorkerList {
    let known = Known::new(window, answering.slots_known);
    let silent = silent_workers(&answering, window);
    let address = format!("/runners?limit={}", answering.request.size.get());
    let mut pagination = PaginationView::new(&address, &answering.request, answering.next.as_ref())
        .with_words("First workers", "Next workers");
    if let Some(total) = answering.total {
        pagination = pagination.with_total(Count::Exact(total as u64));
    }
    let is_all = answering.is_all();
    // The slots of all workers were read; those of the other pages do not belong here.
    let here: HashSet<String> = answering
        .rows
        .iter()
        .filter(|row| row.is_atomic_eligible)
        .map(|row| row.runner_id.clone())
        .collect();
    let mut workers: Vec<WorkerView> = by_process(answering.rows)
        .into_iter()
        .filter(|(id, _)| is_all || here.contains(id))
        .map(|(id, members)| answering_worker(id, members, &known, now))
        .collect();
    workers.sort_by(|a, b| (&a.name, &a.id).cmp(&(&b.name, &b.id)));

    let mut fact = list_fact(&workers, silent.len(), &known);
    if !is_all {
        let all = answering.total.map_or_else(|| "more".to_owned(), thousands);
        fact = format!("{all} workers answer; on this page {fact}");
    }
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
    for worker in &mut workers {
        worker.more_slots = worker.slots.len().saturating_sub(SLOTS);
        worker.slots.truncate(SLOTS);
    }
    WorkerList {
        workers,
        fact,
        more_silent: silent.len() - shown,
        runs_known: window.is_some(),
        slots_known: answering.slots_known,
        pagination,
    }
}

fn list_fact(workers: &[WorkerView], silent: usize, known: &Known<'_>) -> String {
    let slots = || workers.iter().flat_map(|worker| &worker.slots);
    let own = slots().filter(|slot| !slot.lent).count();
    let busy = slots()
        .filter(|slot| !slot.lent && slot.square == "busy")
        .count();
    let lent = slots().filter(|slot| slot.lent).count();
    let mut parts = vec![words::count(workers.len(), "worker", "workers")];
    if known.slots {
        parts.push(words::count(own, "slot", "slots"));
    }
    if known.window.is_some() && own > 0 {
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

/// A slot of which only its runs are known.
fn slot_by_runs(
    slot: &Slot,
    (square, class, word): (&'static str, &'static str, &'static str),
    work: Option<Work>,
) -> SlotView {
    SlotView {
        id: slot.id.clone(),
        short: truncate_id(&slot.id),
        kind: "–".to_owned(),
        executor: "–".to_owned(),
        lent: slot.lent,
        square,
        class,
        word,
        work,
        runs: slot.runs,
        seen: "–".to_owned(),
        seen_title: "not known".to_owned(),
        started: "–".to_owned(),
        started_title: "not known".to_owned(),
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
    let slots: Vec<SlotView> = if known.slots {
        own_work
            .into_iter()
            .chain(&members)
            .map(|row| slot_view(row, known, now))
            .collect()
    } else {
        let seen = |slot: &Slot| match known.work(&slot.id) {
            Some(work) => slot_by_runs(slot, ("busy", "s-run", "Busy"), Some(work)),
            None => slot_by_runs(slot, ("free", "s-off", "Free"), None),
        };
        known.slots_with_runs(&id).iter().map(seen).collect()
    };
    let (squares, more_squares, mut slots_words) = slots_summary(&slots, known.window.is_some());
    if !known.slots {
        let busy = slots.iter().filter(|slot| slot.work.is_some()).count();
        slots_words = format!("{busy} busy");
    }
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
        more_slots: 0,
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
        .map(|slot| slot_by_runs(slot, ("gone", "s-off", "Gone"), None))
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
        more_slots: 0,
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
    pagination: PaginationView,
    facts: Vec<Setting>,
}

async fn overview(
    State(state): State<AppState>,
    Query(query): Query<RunnersQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let [.., most] = PAGE_SIZES;
    let request = page_by_id(query.after, query.limit, most);
    let list = worker_list(&state, &app, request).await?;
    Ok(HtmlTemplate(RunnersOverviewTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "runners",
        pagination: list.pagination.clone(),
        list,
        facts: settings(&app.config),
    }))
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
    /// Which runs these are, or why there are none.
    runs_words: String,
    runs_failed: bool,
    /// Runs in the index of this worker whose history cannot be shown any more.
    runs_missing: usize,
    pagination: PaginationView,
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

/// What a worker started, the last start first.
struct Attempts {
    page: Page<InvocationHistory, HistoryCursor>,
    /// `1,240 attempts that it started`.
    words: String,
}

/// One page of the attempts of a worker. One with slots has the newest ones of all of
/// them instead, without older pages: each slot has a list of its own.
async fn read_attempts(
    app: &AppInstance,
    runner_id: &str,
    slots: &[ChildView],
    request: &CursorRequest<HistoryCursor>,
) -> RustvelloResult<Attempts> {
    let store = &app.state_backend;
    if slots.is_empty() {
        let (page, count) = tokio::try_join!(
            store.list_attempts(runner_id, request.after.as_ref(), request.size),
            store.count_attempts(runner_id, COUNT_MOST),
        )?;
        let words = format!("{} attempts that it started", count_words(count));
        return Ok(Attempts { page, words });
    }
    let size = request.size;
    let asked: Vec<String> = std::iter::once(runner_id.to_owned())
        .chain(slots.iter().take(SLOTS).map(|slot| slot.id.clone()))
        .collect();
    let pages: Vec<Page<InvocationHistory, HistoryCursor>> = stream::iter(asked)
        .map(|id| async move { store.list_attempts(&id, None, size).await })
        .buffered(PARALLEL)
        .try_collect()
        .await?;
    let mut items: Vec<InvocationHistory> = pages.into_iter().flat_map(|page| page.items).collect();
    items.sort_by_key(|entry| {
        let at = entry.history_timestamp;
        std::cmp::Reverse(at.unwrap_or(entry.status_record.timestamp))
    });
    items.truncate(size.get());
    let which = if slots.len() > SLOTS {
        format!("its first {SLOTS} slots")
    } else {
        "its slots".to_owned()
    };
    Ok(Attempts {
        words: format!("the newest that it or {which} started; the page of a slot has older ones"),
        page: Page { items, next: None },
    })
}

/// The last sign of life of one worker or slot.
async fn sign_of_life(app: &AppInstance, id: &str) -> RustvelloResult<Option<ActiveRunnerInfo>> {
    let id = [RunnerId::from(id)];
    Ok(app.orchestrator.signs_of_life(&id).await?.pop())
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

fn is_lent(context: &StoredRunnerContext) -> bool {
    context.runner_cls == LENT_WORKER_CLS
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
        lent: is_lent(context),
        class,
        word,
        seen: seen.map_or_else(|| "–".to_owned(), |seen| ago(seen, now)),
        seen_title: seen.map_or_else(|| "not known".to_owned(), stamp),
    }
}

/// `4 of 6 answer, 1 lent`: only what hangs from this worker directly.
fn children_words(slots: &[ChildView], more: bool) -> String {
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
    if more {
        text.push_str(&format!(
            "; it has more, these are the first {}",
            slots.len()
        ));
    }
    text
}

async fn detail(
    State(state): State<AppState>,
    Path(runner_id): Path<String>,
    Query(query): Query<RunnersQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let request = CursorRequest::<HistoryCursor>::read(query.after.as_deref(), query.limit)?;
    let now = Utc::now();
    let dead_after = app.config.runner_dead_after_seconds;

    let its_slots = RunnerFilter {
        parent: Some(runner_id.clone()),
        id_prefix: None,
    };
    let answering_slots = answering(&app, Some(false));
    let runner = RunnerId::from(runner_id.as_str());
    let (context, children, alive, record, turns) = tokio::try_join!(
        app.state_backend.get_runner_context(&runner_id),
        app.state_backend
            .list_runner_contexts(&its_slots, None, PageSize::new(SLOTS_OF_ONE)),
        app.orchestrator
            .list_active_runners(&answering_slots, None, PageSize::MAX),
        sign_of_life(&app, &runner_id),
        app.orchestrator
            .service_turns(Some(&runner), None, PageSize::new(ROUNDS)),
    )
    .map_err(|error| unread("This worker", &error))?;
    let seen = record.as_ref().map(|record| record.last_heartbeat);
    let last_seen: HashMap<&str, DateTime<Utc>> = alive
        .items
        .iter()
        .map(|slot| (slot.runner_id.as_str(), slot.last_heartbeat))
        .collect();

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
        .items
        .iter()
        .map(|child| {
            let own = last_seen.get(child.runner_id.as_str()).copied();
            // Too many slots to read them all: a process gives one sign of life for
            // itself and its own slots, not for one that it has lent and got back.
            let shared = seen.filter(|_| alive.next.is_some() && !is_lent(child));
            child_view(child, own.or(shared), dead_after, now)
        })
        .collect();
    // Those that answer first, lent ones after the others.
    slots.sort_by_key(|slot| (slot.word != "Answers", slot.lent));

    let attempts = read_attempts(&app, &runner_id, &slots, &request).await;
    let runs_failed = attempts.is_err();
    let Attempts {
        page,
        words: runs_words,
    } = attempts.unwrap_or_else(|error| {
        tracing::warn!(%error, "cannot read the attempts of a worker");
        Attempts {
            page: Page::empty(),
            words: format!("could not be read: {error}"),
        }
    });
    // A run that this worker had twice has one line.
    let mut listed = HashSet::new();
    let ids: Vec<InvocationId> = page
        .items
        .into_iter()
        .map(|entry| entry.invocation_id)
        .filter(|id| listed.insert(id.clone()))
        .collect();
    let (runs, runs_missing) = read_runs(&state, &app, ids, now).await;
    let address = format!("/runners/{runner_id}?limit={}", request.size.get());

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
        rounds: rounds(&turns.items, &HashMap::new(), now),
        slots_words: children_words(&slots, children.next.is_some()),
        slots,
        runs,
        runs_words,
        runs_failed,
        runs_missing,
        pagination: PaginationView::new(&address, &request, page.next.as_ref()),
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
            started: Some(now() - Duration::minutes(5)),
            last_heartbeat: now() - Duration::seconds(2),
            last_round: None,
        }
    }

    /// All that answer, on one page.
    fn all(rows: Vec<RunnerRow>) -> Answering {
        Answering {
            rows,
            request: page_by_id(None, None, 200),
            next: None,
            total: None,
            slots_known: true,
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

    fn window(workers: Vec<Worker>) -> RunWindow {
        RunWindow {
            range: TimeRange::fixed(now() - Duration::minutes(15), now()),
            runs: Vec::new(),
            workers,
            cut_at: None,
            more_open: 0,
            slot_worker: HashMap::new(),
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
        let list = build_list(all(rows), None, &HashMap::new(), now());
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
        let window = window(vec![
            silent("quiet", WorkerState::Silent),
            silent("dead", WorkerState::Died),
            silent("runner-1", WorkerState::Answers),
        ]);
        let rows = vec![row("runner-1", "PersistentTokioRunner", None)];
        let list = build_list(all(rows), Some(&window), &HashMap::new(), now());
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

    /// The slots of all workers are read once, for whichever page.
    #[test]
    fn a_page_has_only_its_own_workers_and_no_silent_ones_after_the_first() {
        let many = 2 * SLOTS;
        let mut rows = vec![row("runner-2", "PersistentTokioRunner", None)];
        rows.extend((0..many).map(|slot| {
            let id = format!("worker-{slot}");
            row(&id, "PersistentTokioWorker", Some("runner-2"))
        }));
        rows.push(row("worker-x", "PersistentTokioWorker", Some("runner-3")));
        let window = window(vec![silent("dead", WorkerState::Died)]);
        let answering = Answering {
            request: page_by_id(Some("runner-1".to_owned()), Some(1), 200),
            next: Some(RunnerId::from("runner-2")),
            total: Some(1_240),
            ..all(rows)
        };
        let list = build_list(answering, Some(&window), &HashMap::new(), now());
        let ids: Vec<&str> = list
            .workers
            .iter()
            .map(|worker| worker.id.as_str())
            .collect();
        assert_eq!(ids, ["runner-2"]);
        assert_eq!(
            list.fact,
            "1,240 workers answer; on this page 1 worker, 64 slots, 0 busy"
        );
        assert_eq!(list.workers[0].slots.len(), SLOTS);
        assert_eq!(list.workers[0].more_slots, many - SLOTS);
        assert_eq!(
            list.pagination.next.as_deref(),
            Some("/runners?limit=1&after=runner-2")
        );
        assert!(list.pagination.first.is_some());
    }

    /// With too many slots to read them all, the runs still tell which are at work.
    #[test]
    fn slots_that_were_not_read_come_from_the_runs() {
        let window = window(vec![silent("runner-1", WorkerState::Answers)]);
        let answering = Answering {
            slots_known: false,
            ..all(vec![row("runner-1", "PersistentTokioRunner", None)])
        };
        let list = build_list(answering, Some(&window), &HashMap::new(), now());
        assert_eq!(list.workers[0].slots[0].id, "runner-1-slot");
        assert_eq!(list.workers[0].slots_words, "0 busy");
        assert_eq!(list.fact, "1 worker, 0 busy");
    }

    #[test]
    fn settings_have_readable_units() {
        assert_eq!(minutes(0.1), "6 s");
        assert_eq!(minutes(1.0 / 6.0), "10 s");
        assert_eq!(minutes(1.0), "1 min");
        assert_eq!(minutes(0.0), "0 s");
    }
}
