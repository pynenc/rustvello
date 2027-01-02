//! What the first page says about a [`RunWindow`]: what is wrong, what waits and
//! why, what runs, how much gets done.
//!
//! Pure functions. What the window does not hold (errors, arguments, the lines of
//! rate limits) is read by the page before and handed in as [`Facts`]. A thing that
//! was not read is named as such, never left out in silence.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use rustvello_core::history_note::HistoryNote;
use rustvello_core::page::Count;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::{ArgumentPrintMode, TaskConfig};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use super::table::{cut, next_attempt, percent, tries};
use super::task_stats::by_task;
use super::words::{self, seconds_between};
use super::{
    Activity, Outcome, Run, RunState, RunWindow, Strip, TimeRange, WaitReason, Worker, WorkerState,
    PRESETS,
};
use crate::util::time_range::parse_time_range;
use crate::view::count_words;

/// Failed runs whose error is read, the newest first.
pub const READ_FAILURES: usize = 100;
/// Rows of the waiting table.
pub const WAIT_ROWS: usize = 12;
/// Rows of the running table.
pub const RUNNING_ROWS: usize = 10;
const FAILED_ROWS: usize = 12;
const WORKER_ROWS: usize = 20;
const SLOT_SQUARES: usize = 16;
/// Most run ids written into one link.
const LINKED_RUNS: usize = 100;
/// Finished attempts a task needs before its p95 means something.
const MIN_ATTEMPTS: usize = 5;
/// Where the p95 mark stands on the bar of a running run, in percent.
const MARK_AT: f64 = 66.0;
/// Most bars of the throughput.
const MOST_BARS: i64 = 40;
/// Longest argument value or error message in a row; the title has more.
const SHOWN_CHARS: usize = 60;
const TITLE_CHARS: usize = 1_000;

/// The statuses of a run that waits, for counts and links.
pub const WAITING_STATUSES: &[InvocationStatus] = &[
    InvocationStatus::Registered,
    InvocationStatus::Rerouted,
    InvocationStatus::Retry,
    InvocationStatus::ConcurrencyControlled,
    InvocationStatus::PendingRecovery,
    InvocationStatus::RunningRecovery,
    InvocationStatus::Paused,
];
pub const RUNNING_STATUSES: &[InvocationStatus] =
    &[InvocationStatus::Running, InvocationStatus::Pending];

/// The runs in one of `wanted`, from the counts of each status.
pub fn count_of(counts: &[(InvocationStatus, Count)], wanted: &[InvocationStatus]) -> Count {
    let found: Vec<Count> = counts
        .iter()
        .filter(|(status, _)| wanted.contains(status))
        .map(|(_, count)| *count)
        .collect();
    let sum: u64 = found.iter().copied().map(Count::number).sum();
    if found.iter().any(|count| matches!(count, Count::AtLeast(_))) {
        Count::AtLeast(sum)
    } else {
        Count::Exact(sum)
    }
}

// ---------------------------------------------------------------------------
// What the page reads besides the window
// ---------------------------------------------------------------------------

/// The stored error of a failed run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredError {
    Is {
        kind: String,
        message: String,
    },
    /// The store has none.
    Missing,
    Unreadable,
}

/// The arguments of a run as the app wants them shown (`argument_print_mode`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Arguments {
    /// `2202, 14.0`.
    pub short: String,
    /// With the names, for the title.
    pub full: String,
    /// Name and value; empty when the app hides the values.
    pub values: Vec<(String, String)>,
}

/// The line of one rate limit key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLine {
    /// `60/m`.
    pub limit: String,
    pub next: Option<DateTime<Utc>>,
    pub last: Option<DateTime<Utc>>,
}

/// Parts of the storage that refuse a read, with the same error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedStore {
    /// `broker, orchestrator`.
    pub parts: String,
    /// `PostgreSQL`.
    pub implementation: String,
    pub error: String,
}

#[derive(Debug, Clone, Default)]
pub struct Facts {
    pub refused: Vec<RefusedStore>,
    /// By run id, for the runs of [`failures_to_read`].
    pub errors: HashMap<String, StoredError>,
    /// By run id, for the same runs and the shown running ones.
    pub arguments: HashMap<String, Arguments>,
    /// By task id and key, for the shown waits.
    pub rates: HashMap<(String, String), RateLine>,
    /// By task id, for tasks whose runs wait for a place.
    pub configs: HashMap<String, TaskConfig>,
    /// Counted by the store, no further than 10,000, when the window does not hold all
    /// open runs.
    pub waiting_total: Option<Count>,
    pub running_total: Option<Count>,
}

/// The arguments in the way the app wants them printed.
pub fn arguments(args: &SerializedArguments, mode: ArgumentPrintMode, length: usize) -> Arguments {
    if args.0.is_empty() {
        return Arguments {
            short: "–".to_owned(),
            full: "no arguments".to_owned(),
            values: Vec::new(),
        };
    }
    let full = cut(&args.display(mode, length), TITLE_CHARS);
    let most = match mode {
        ArgumentPrintMode::Full => SHOWN_CHARS,
        ArgumentPrintMode::Truncated => length.min(SHOWN_CHARS),
        // Hidden values, or only the names.
        _ => {
            return Arguments {
                short: full.clone(),
                full,
                values: Vec::new(),
            }
        }
    };
    let values: Vec<(String, String)> = args
        .0
        .iter()
        .map(|(name, value)| {
            let text = match value {
                // `"north"` reads better without its quotes.
                Payload::Inline(text) => cut(
                    &serde_json::from_str::<String>(text).unwrap_or_else(|_| text.clone()),
                    most,
                ),
                Payload::Stored(_) => value.preview(0),
            };
            (name.clone(), text)
        })
        .collect();
    let short: Vec<&str> = values.iter().map(|(_, value)| value.as_str()).collect();
    Arguments {
        short: cut(&short.join(", "), TITLE_CHARS),
        full,
        values,
    }
}

// ---------------------------------------------------------------------------
// The page
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tile {
    pub label: String,
    pub value: String,
    /// Something a person has to look at.
    pub bad: bool,
    pub detail: String,
    pub href: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrongRow {
    pub what: String,
    pub place: String,
    pub place_title: String,
    /// Since when, and what follows from it.
    pub follows: String,
    pub last: String,
    pub href: String,
    pub link: String,
}

/// The first card.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Wrong {
    pub rows: Vec<WrongRow>,
    /// Failed runs in groups that got no row.
    pub more_failed: usize,
    /// In place of the table when it is empty.
    pub calm: String,
}

/// A piece of a heat strip, ready for a `style`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Piece {
    pub left: String,
    pub width: String,
    pub level: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitRow {
    pub why: &'static str,
    pub what: String,
    pub what_title: String,
    pub runs: usize,
    pub longest: String,
    pub strip: Vec<Piece>,
    pub strip_title: String,
    /// When they go on, or what it depends on.
    pub goes_on: String,
    /// Nothing will start them.
    pub stuck: bool,
    pub href: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Waits {
    pub head: String,
    pub rows: Vec<WaitRow>,
    /// `and 5 more reasons, 9 runs`.
    pub more: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningRow {
    pub id: String,
    pub task: String,
    pub task_id: String,
    pub arguments: String,
    pub arguments_title: String,
    pub worker: String,
    pub worker_title: String,
    pub runs_for: String,
    /// Width of the bar in percent; `None` without a time to compare it with.
    pub bar: Option<String>,
    pub usual: String,
    pub usual_title: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Running {
    pub head: String,
    pub rows: Vec<RunningRow>,
    pub more: usize,
}

/// One bar in a picture of 100 by 100, with zero at the bottom.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bar {
    pub x: String,
    pub width: String,
    pub y: String,
    pub height: String,
    /// The failed part, from the bottom.
    pub failed_y: String,
    pub failed_height: String,
    pub failed: usize,
    pub title: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Bars {
    pub bars: Vec<Bar>,
    pub most: usize,
    /// Percent from the left or the right edge, to write `most` beside its bar.
    pub most_at: String,
    pub most_from_right: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Throughput {
    pub head: String,
    /// `30 s`.
    pub step: String,
    pub submitted: Bars,
    pub finished: Bars,
    /// Percent and label.
    pub ticks: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRow {
    pub id: String,
    pub name: String,
    /// The CSS class of its mark.
    pub class: &'static str,
    /// `busy`, `free` or `gone`, one per slot.
    pub slots: Vec<&'static str>,
    pub more_slots: usize,
    pub slots_title: String,
    pub runs: usize,
    pub says: String,
    pub died: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Workers {
    pub head: String,
    pub rows: Vec<WorkerRow>,
    pub more: usize,
}

/// Everything the first page shows about the runs of a range.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Overview {
    /// What was not counted.
    pub notes: Vec<String>,
    pub tiles: Vec<Tile>,
    pub wrong: Wrong,
    pub waits: Waits,
    pub running: Running,
    pub throughput: Throughput,
    pub workers: Workers,
    /// No run in the range at all.
    pub empty: bool,
}

pub fn overview(window: &RunWindow, facts: &Facts) -> Overview {
    Overview {
        notes: notes(window, facts),
        tiles: tiles(window, facts),
        wrong: wrong(window, facts),
        waits: waits(window, facts),
        running: running(window, facts),
        throughput: throughput(window),
        workers: workers(window),
        empty: window.runs.is_empty(),
    }
}

/// `in the last 15 min`, or `in this time range` for fixed dates.
pub fn in_range(range: &TimeRange) -> String {
    if range.is_live() {
        format!("in the {}", range.label())
    } else {
        "in this time range".to_owned()
    }
}

/// Value and words of three larger ranges, for a page without a run.
pub fn larger_ranges(range: &TimeRange) -> Vec<(&'static str, &'static str)> {
    let larger = |value: &str| {
        parse_time_range(value).is_some_and(|length| length.num_seconds() as f64 > range.seconds())
    };
    PRESETS
        .iter()
        .filter(|(value, _)| ["1h", "1d", "1w"].contains(value) && larger(value))
        .copied()
        .collect()
}

/// As [`in_range`], but true also when only a part of the range was counted.
fn in_counted(window: &RunWindow) -> String {
    window.cut_at.map_or_else(
        || in_range(&window.range),
        |at| format!("since {}", words::clock(at, window.as_of())),
    )
}

fn counted_seconds(window: &RunWindow) -> f64 {
    seconds_between(window.counted_from(), window.as_of())
}

fn notes(window: &RunWindow, facts: &Facts) -> Vec<String> {
    let mut notes = Vec::new();
    if let Some(at) = window.cut_at {
        notes.push(format!(
            "This time range has too many entries for one page. The numbers are complete from {}; there is more before.",
            words::clock(at, window.as_of())
        ));
    }
    if window.more_open > 0 {
        let totals = if facts.waiting_total.is_some() && facts.running_total.is_some() {
            "The numbers of waiting and running runs count all of them; the tables show those that were read."
        } else {
            "The numbers of waiting and running runs count only those that were read."
        };
        notes.push(format!(
            "At least {} open now and not read for this page. {totals}",
            words::count(window.more_open, "more run is", "more runs are"),
        ));
    }
    notes
}

// ---------------------------------------------------------------------------
// Numbers
// ---------------------------------------------------------------------------

/// The runs that ended in the counted part of the range, with the time.
fn finished(window: &RunWindow) -> Vec<(&Run, DateTime<Utc>)> {
    let from = window.counted_from();
    window
        .runs
        .iter()
        .filter_map(|run| Some((run, run.ended()?)))
        .filter(|(_, at)| *at >= from)
        .collect()
}

/// Seconds from the submission to the first start, sorted, of the runs that
/// started for the first time in the counted part of the range.
pub fn waits_before_start(window: &RunWindow) -> Vec<f64> {
    let from = window.counted_from();
    let started_in = |run: &Run| {
        run.history
            .iter()
            .find(|entry| entry.status_record.status == InvocationStatus::Running)
            .is_some_and(|entry| entry.status_record.timestamp >= from)
    };
    let mut waits: Vec<f64> = window
        .runs
        .iter()
        .filter(|run| started_in(run))
        .filter_map(Run::waited_to_start)
        .collect();
    waits.sort_by(f64::total_cmp);
    waits
}

/// As [`words::duration`], but `30 s` for a length that somebody chose, not `30.0 s`.
pub fn length(seconds: f64) -> String {
    if seconds < 60.0 && seconds.fract() == 0.0 {
        format!("{seconds:.0} s")
    } else {
        words::duration(seconds)
    }
}

/// `10.4 /s`, `3.20 /min`, `0.50 /h`: the unit that needs no zeros.
fn rate(count: usize, seconds: f64) -> String {
    if count == 0 || seconds <= 0.0 {
        return "0 /s".to_owned();
    }
    let per_second = count as f64 / seconds;
    if per_second >= 0.1 {
        format!("{} /s", words::number(per_second))
    } else if per_second * 60.0 >= 0.1 {
        format!("{} /min", words::number(per_second * 60.0))
    } else {
        format!("{} /h", words::number(per_second * 3600.0))
    }
}

fn answering(window: &RunWindow) -> usize {
    window
        .workers
        .iter()
        .filter(|worker| worker.state == WorkerState::Answers)
        .count()
}

/// Ids of the slots that have a run at the end of the window.
fn busy_slots(window: &RunWindow) -> HashSet<&str> {
    window
        .runs
        .iter()
        .filter(|run| run.state == RunState::Running)
        .filter_map(|run| run.segments.last())
        .filter(|segment| {
            matches!(
                segment.activity,
                Activity::Taken | Activity::Runs(Outcome::StillRuns)
            )
        })
        .filter_map(|segment| segment.slot.as_deref())
        .collect()
}

/// Busy and all own slots of the workers that answer.
fn slots(window: &RunWindow) -> (usize, usize) {
    let busy = busy_slots(window);
    let used = window
        .workers
        .iter()
        .filter(|worker| worker.state == WorkerState::Answers)
        .flat_map(|worker| &worker.slots)
        .filter(|slot| !slot.lent && busy.contains(slot.id.as_str()))
        .count();
    (used, window.slots_alive())
}

/// `answers`, `silent for 54 s`.
fn says(worker: &Worker, now: DateTime<Utc>) -> String {
    match (worker.state, worker.last_seen) {
        (WorkerState::Answers, _) => "answers".to_owned(),
        (_, Some(seen)) => format!("silent for {}", words::duration(seconds_between(seen, now))),
        (_, None) => "no record any more".to_owned(),
    }
}

/// Seconds since a run is in its state.
fn state_seconds(run: &Run, window: &RunWindow) -> f64 {
    seconds_between(run.since, window.as_of()).max(0.0)
}

fn longest(runs: &[&Run], window: &RunWindow) -> String {
    let seconds = runs
        .iter()
        .map(|run| state_seconds(run, window))
        .fold(0.0, f64::max);
    words::duration(seconds)
}

fn status_list(statuses: &[InvocationStatus]) -> String {
    let names: Vec<String> = statuses
        .iter()
        .map(|status| format!("{status:?}"))
        .collect();
    names.join(",")
}

/// The list with exactly these runs, or the run itself when it is one. With more
/// than fit into an address: the runs with these statuses, of their task.
fn runs_link(runs: &[&Run], statuses: &[InvocationStatus], range: &TimeRange) -> String {
    if let [run] = runs {
        return format!("/invocations/{}", run.id);
    }
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    if runs.len() <= LINKED_RUNS {
        let ids: Vec<&str> = runs.iter().map(|run| run.id.as_str()).collect();
        query.append_pair("inv_ids", &ids.join(","));
    } else {
        query.append_pair("status", &status_list(statuses));
        let tasks: BTreeSet<&str> = runs.iter().map(|run| run.task_id()).collect();
        if let (1, Some(task)) = (tasks.len(), tasks.first()) {
            query.append_pair("task_id", task);
        }
    }
    format!("/invocations?{}&{}", query.finish(), range.query())
}

fn tiles(window: &RunWindow, facts: &Facts) -> Vec<Tile> {
    let range = window.range.query();
    vec![
        failed_tile(window, &range),
        workers_tile(window),
        slots_tile(window),
        waiting_tile(window, facts, &range),
        finished_tile(window, &range),
        start_tile(window, &range),
    ]
}

fn failed_tile(window: &RunWindow, range: &str) -> Tile {
    let finished = finished(window);
    let failed = finished
        .iter()
        .filter(|(run, _)| run.state == RunState::Failed)
        .count();
    let counted = in_counted(window);
    Tile {
        label: "Failed runs".to_owned(),
        value: failed.to_string(),
        bad: failed > 0,
        detail: if finished.is_empty() {
            format!("no run finished {counted}")
        } else {
            format!(
                "{} of {} finished {counted}",
                words::percent(failed, finished.len()),
                finished.len()
            )
        },
        href: format!("/invocations?status=Failed&{range}"),
    }
}

fn workers_tile(window: &RunWindow) -> Tile {
    let (alive, all) = (answering(window), window.workers.len());
    let mut silent: Vec<&Worker> = window
        .workers
        .iter()
        .filter(|worker| worker.state != WorkerState::Answers)
        .collect();
    silent.sort_by_key(|worker| worker.state != WorkerState::Died);
    let died = silent
        .first()
        .is_some_and(|worker| worker.state == WorkerState::Died);
    let detail = match silent.as_slice() {
        [] if all == 0 => format!("no worker seen {}", in_range(&window.range)),
        [] => "all answer".to_owned(),
        [first, others @ ..] => {
            let more = if others.is_empty() {
                String::new()
            } else {
                format!(", and {} more", others.len())
            };
            format!("{} {}{more}", first.name(), says(first, window.as_of()))
        }
    };
    Tile {
        label: "Workers that answer".to_owned(),
        value: if all == 0 {
            "0".to_owned()
        } else {
            format!("{alive} of {all}")
        },
        bad: died || (alive == 0 && (all > 0 || window.waiting().next().is_some())),
        detail,
        href: "/runners".to_owned(),
    }
}

fn slots_tile(window: &RunWindow) -> Tile {
    let (used, all) = slots(window);
    let mut detail = if all == 0 && answering(window) == 0 {
        "no worker answers".to_owned()
    } else if all == 0 {
        "no slot had a run yet".to_owned()
    } else if used >= all {
        "all full".to_owned()
    } else {
        format!("{} free", all - used)
    };
    let died = || {
        window
            .workers
            .iter()
            .filter(|worker| worker.state == WorkerState::Died)
    };
    let gone: usize = died().map(Worker::own_slots).sum();
    if gone > 0 {
        detail.push_str(&format!(", {gone} gone"));
        if let Some(since) = died().filter_map(|worker| worker.last_seen).min() {
            detail.push_str(&format!(" since {}", words::clock(since, window.as_of())));
        }
    }
    Tile {
        label: "Slots busy".to_owned(),
        value: if all == 0 {
            "0".to_owned()
        } else {
            format!("{used} of {all}")
        },
        bad: false,
        detail,
        href: "/runners".to_owned(),
    }
}

fn waiting_tile(window: &RunWindow, facts: &Facts, range: &str) -> Tile {
    let waiting: Vec<&Run> = window.waiting().map(|(run, _)| run).collect();
    let read = waiting.len();
    let (value, complete) = open_total(window, facts.waiting_total, read);
    let detail = if read == 0 {
        "none waits".to_owned()
    } else if complete {
        format!("the longest for {}", longest(&waiting, window))
    } else {
        format!("the longest of {read} read: {}", longest(&waiting, window))
    };
    Tile {
        label: "Runs waiting".to_owned(),
        value,
        bad: false,
        detail,
        href: format!(
            "/invocations?status={}&{range}",
            status_list(WAITING_STATUSES)
        ),
    }
}

/// How many are waiting or running, and whether the window holds all of them.
fn open_total(window: &RunWindow, counted: Option<Count>, read: usize) -> (String, bool) {
    if window.more_open == 0 {
        return (read.to_string(), true);
    }
    match counted {
        Some(Count::Exact(all)) if all <= read as u64 => (read.to_string(), true),
        Some(all) => (count_words(all), false),
        None => (format!("at least {read}"), false),
    }
}

fn finished_tile(window: &RunWindow, range: &str) -> Tile {
    let finished = finished(window);
    let counted = counted_seconds(window);
    let tenth = (window.range.seconds() / 10.0).min(counted);
    let from = window.as_of() - Duration::milliseconds((tenth * 1000.0) as i64);
    let lately = finished.iter().filter(|(_, at)| *at >= from).count();
    Tile {
        label: format!("Finished, last {}", length(tenth)),
        value: rate(lately, tenth),
        bad: false,
        detail: format!("{} over {}", rate(finished.len(), counted), length(counted)),
        href: format!("/invocations/timeline?{range}"),
    }
}

fn start_tile(window: &RunWindow, range: &str) -> Tile {
    let waits = waits_before_start(window);
    let quantile = |share| words::quantile(&waits, share).map(words::duration);
    Tile {
        label: "Wait before a start, p50".to_owned(),
        value: quantile(0.5).unwrap_or_else(|| "–".to_owned()),
        bad: false,
        detail: quantile(0.95).map_or_else(
            || format!("no run started {}", in_counted(window)),
            |p95| {
                format!(
                    "p95 {p95}, {}",
                    words::count(waits.len(), "start", "starts")
                )
            },
        ),
        href: format!("/invocations/timeline?{range}"),
    }
}

// ---------------------------------------------------------------------------
// Wrong now
// ---------------------------------------------------------------------------

/// The rows about storage. The only ones when the runs could not be read.
pub fn refused_rows(refused: &[RefusedStore], now: DateTime<Utc>) -> Vec<WrongRow> {
    refused
        .iter()
        .map(|store| WrongRow {
            what: "Database refuses reads".to_owned(),
            place: format!("{}: {}", store.implementation, store.parts),
            place_title: store.parts.clone(),
            follows: store.error.clone(),
            last: words::clock(now, now),
            href: "/settings".to_owned(),
            link: "Open settings".to_owned(),
        })
        .collect()
}

fn wrong(window: &RunWindow, facts: &Facts) -> Wrong {
    let mut rows = refused_rows(&facts.refused, window.as_of());
    rows.extend(died_rows(window));
    rows.extend(stuck_rows(window));
    let (failed, more_failed) = failed_rows(window, facts);
    rows.extend(failed);
    let calm = if rows.is_empty() {
        calm(window)
    } else {
        String::new()
    };
    Wrong {
        rows,
        more_failed,
        calm,
    }
}

/// The line in place of the table. It claims only what was seen.
fn calm(window: &RunWindow) -> String {
    let counted = in_counted(window);
    let all = window.workers.len();
    if all == 0 {
        return format!(
            "No worker was seen {}, so nothing runs until one starts. 0 runs failed {counted}",
            in_range(&window.range)
        );
    }
    let alive = answering(window);
    let idle = if alive < all {
        // It had no run when it went silent, for example after a deployment.
        format!(" ({} silent, without a run)", all - alive)
    } else {
        String::new()
    };
    format!("Nothing wrong: {alive} of {all} workers answer{idle}, 0 failed {counted}")
}

fn died_rows(window: &RunWindow) -> Vec<WrongRow> {
    let now = window.as_of();
    window
        .workers
        .iter()
        .filter(|worker| worker.state == WorkerState::Died)
        .map(|worker| {
            let since = worker.last_seen.map(|seen| words::clock(seen, now));
            let silent = since.as_ref().map_or_else(
                || "silent, and its record is gone".to_owned(),
                |since| format!("silent since {since}"),
            );
            WrongRow {
                what: "Worker died".to_owned(),
                place: worker.name(),
                place_title: worker.id.clone(),
                follows: format!(
                    "{silent}: {} less. {}",
                    words::count(worker.own_slots(), "slot", "slots"),
                    fate(window, worker)
                ),
                last: since.unwrap_or_else(|| "–".to_owned()),
                href: format!("/runners/{}", worker.id),
                link: "Open worker".to_owned(),
            }
        })
        .collect()
}

/// What became of the runs a dead worker had.
fn fate(window: &RunWindow, worker: &Worker) -> String {
    let own: HashSet<&str> = std::iter::once(worker.id.as_str())
        .chain(worker.slots.iter().map(|slot| slot.id.as_str()))
        .collect();
    let on_it = |slot: &Option<String>| slot.as_deref().is_some_and(|slot| own.contains(slot));
    let (mut left, mut recovered): (Vec<&Run>, Vec<&Run>) = (Vec::new(), Vec::new());
    for run in &window.runs {
        let cut_off = run.segments.iter().any(|segment| {
            segment.activity == Activity::Runs(Outcome::CutOff) && on_it(&segment.slot)
        });
        let still = run
            .segments
            .last()
            .is_some_and(|segment| segment.activity == Activity::Silent && on_it(&segment.slot));
        if still {
            left.push(run);
        } else if cut_off {
            recovered.push(run);
        }
    }
    let mut parts = Vec::new();
    if !recovered.is_empty() {
        let at = recovered
            .iter()
            .flat_map(|run| &run.history)
            .filter(|entry| {
                matches!(
                    entry.status_record.status,
                    InvocationStatus::RunningRecovery | InvocationStatus::PendingRecovery
                )
            })
            .map(|entry| entry.status_record.timestamp)
            .max()
            .map_or_else(String::new, |at| {
                format!(" at {}", words::clock(at, window.as_of()))
            });
        let now: Vec<String> = [
            ("Success", "done"),
            ("Running", "running"),
            ("Waiting", "waiting"),
            ("Failed", "failed"),
            ("Cancelled", "cancelled"),
            ("Refused", "refused"),
        ]
        .iter()
        .filter_map(|(word, text)| {
            let count = recovered
                .iter()
                .filter(|run| run.state.word() == *word)
                .count();
            (count > 0).then(|| format!("{count} {text}"))
        })
        .collect();
        parts.push(format!(
            "{} recovered{at}, now {}",
            words::count(recovered.len(), "run of it was", "runs of it were"),
            now.join(", ")
        ));
    }
    if !left.is_empty() {
        parts.push(format!(
            "{} there until another worker recovers {}",
            words::count(
                left.len(),
                "run still stands as running",
                "runs still stand as running"
            ),
            if left.len() == 1 { "it" } else { "them" }
        ));
    }
    parts.join("; ")
}

/// Waits that nothing ends by itself: runs in a queue and no worker that answers.
fn stuck_rows(window: &RunWindow) -> Vec<WrongRow> {
    if answering(window) > 0 {
        return Vec::new();
    }
    let now = window.as_of();
    let reason = if window.workers.is_empty() {
        format!("no worker was seen {}", in_range(&window.range))
    } else {
        "no worker answers".to_owned()
    };
    let mut rows: Vec<WrongRow> = wait_groups(window)
        .iter()
        .filter_map(|group| {
            let WaitReason::Queue(queue) = group.reason else {
                return None;
            };
            let since = group.runs.iter().map(|run| run.since);
            let first = since.clone().min().unwrap_or(now);
            let last = since.max().unwrap_or(now);
            Some(WrongRow {
                what: words::count(group.runs.len(), "run is stuck", "runs are stuck"),
                place: format!("queue {queue}"),
                place_title: queue.clone(),
                follows: format!(
                    "waiting since {}: {reason}, so nothing starts them until one does",
                    words::clock(first, now)
                ),
                last: words::clock(last, now),
                href: runs_link(&group.runs, WAITING_STATUSES, &window.range),
                link: open_words(group.runs.len(), "Open waiting runs"),
            })
        })
        .collect();
    let died = window
        .workers
        .iter()
        .any(|worker| worker.state == WorkerState::Died);
    if rows.is_empty() && !window.workers.is_empty() && !died {
        let last = window
            .workers
            .iter()
            .filter_map(|worker| worker.last_seen)
            .max()
            .map_or_else(|| "–".to_owned(), |seen| words::clock(seen, now));
        rows.push(WrongRow {
            what: "No worker answers".to_owned(),
            place: words::count(window.workers.len(), "process", "processes"),
            place_title: String::new(),
            follows: "a new run will wait until a worker starts".to_owned(),
            last,
            href: "/runners".to_owned(),
            link: "Open workers".to_owned(),
        });
    }
    rows
}

fn open_words(runs: usize, many: &str) -> String {
    match runs {
        1 => "Open run".to_owned(),
        n if n <= LINKED_RUNS => format!("Open {n} runs"),
        _ => many.to_owned(),
    }
}

/// The failed runs whose error and arguments the page reads, the newest first.
pub fn failures_to_read(window: &RunWindow) -> Vec<&Run> {
    let mut failed = finished(window);
    failed.retain(|(run, _)| run.state == RunState::Failed);
    failed.sort_by_key(|(_, at)| std::cmp::Reverse(*at));
    failed
        .into_iter()
        .take(READ_FAILURES)
        .map(|(run, _)| run)
        .collect()
}

/// Runs with the same task and the same of these stand in one row.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum FailureKind {
    Error(String),
    NoError,
    Killed,
    Unreadable,
    /// Too many failed: it was not asked for.
    NotRead,
}

/// Type and first line of the error, from the store or from the last retry.
fn error_of(run: &Run, facts: &Facts) -> Option<(String, String)> {
    match facts.errors.get(&run.id)? {
        StoredError::Is { kind, message } => {
            let line = message.lines().next().unwrap_or_default().trim();
            Some((kind.clone(), line.to_owned()))
        }
        StoredError::Missing => {
            let text = run.last_retry_error()?;
            let (kind, message) = text.split_once(": ").unwrap_or((text.as_str(), ""));
            Some((kind.to_owned(), message.to_owned()))
        }
        StoredError::Unreadable => None,
    }
}

fn failure_kind(run: &Run, facts: &Facts) -> FailureKind {
    if let Some((kind, _)) = error_of(run, facts) {
        return FailureKind::Error(kind);
    }
    let killed = run
        .history
        .last()
        .is_some_and(|entry| entry.status_record.status == InvocationStatus::Killed);
    match facts.errors.get(&run.id) {
        None => FailureKind::NotRead,
        Some(StoredError::Unreadable) => FailureKind::Unreadable,
        Some(_) if killed => FailureKind::Killed,
        Some(_) => FailureKind::NoError,
    }
}

/// One row per task and error type, the newest first, and the runs without a row.
fn failed_rows(window: &RunWindow, facts: &Facts) -> (Vec<WrongRow>, usize) {
    let now = window.as_of();
    let mut groups: BTreeMap<(&str, FailureKind), Vec<&Run>> = BTreeMap::new();
    for (run, _) in finished(window) {
        if run.state == RunState::Failed {
            groups
                .entry((run.task_id(), failure_kind(run, facts)))
                .or_default()
                .push(run);
        }
    }
    let mut groups: Vec<_> = groups
        .into_iter()
        .map(|((task_id, kind), mut runs)| {
            runs.sort_by_key(|run| run.since);
            let last = runs.last().map_or(now, |run| run.since);
            (task_id, kind, runs, last)
        })
        .collect();
    groups.sort_by_key(|(_, _, _, last)| std::cmp::Reverse(*last));
    let more = groups
        .iter()
        .skip(FAILED_ROWS)
        .map(|(_, _, runs, _)| runs.len())
        .sum();
    let rows = groups
        .into_iter()
        .take(FAILED_ROWS)
        .map(|(task_id, kind, runs, last)| {
            let task = words::task(task_id);
            let place = match runs.as_slice() {
                [run] => facts
                    .arguments
                    .get(&run.id)
                    .map(|arguments| format!("{task} {}", arguments.short)),
                _ => None,
            };
            WrongRow {
                what: words::count(runs.len(), "run failed", "runs failed"),
                place: place.unwrap_or_else(|| task.to_owned()),
                place_title: task_id.to_owned(),
                follows: failure_words(&kind, &runs, facts),
                last: words::clock(last, now),
                href: runs_link(&runs, &[InvocationStatus::Failed], &window.range),
                link: open_words(runs.len(), "Open failed runs"),
            }
        })
        .collect();
    (rows, more)
}

fn failure_words(kind: &FailureKind, runs: &[&Run], facts: &Facts) -> String {
    let kind = match kind {
        FailureKind::Error(kind) => kind,
        FailureKind::NoError => return "no error is stored".to_owned(),
        FailureKind::Killed => return "killed".to_owned(),
        FailureKind::Unreadable => return "the stored error could not be read".to_owned(),
        FailureKind::NotRead => {
            return format!(
                "older ones: only the newest {READ_FAILURES} errors are read for this page"
            )
        }
    };
    let messages: Vec<String> = runs
        .iter()
        .filter_map(|run| error_of(run, facts))
        .map(|(_, message)| message)
        .collect();
    if let [run] = runs {
        let message = messages.first().map_or("", String::as_str);
        let message = if message.is_empty() {
            String::new()
        } else {
            format!(": {message}")
        };
        return format!("{kind}{message}{}", attempts_words(run, kind));
    }
    let texts: Vec<&str> = messages.iter().map(String::as_str).collect();
    let common = match common_text(&texts) {
        Some(text) if text.is_empty() => String::new(),
        Some(text) => format!(", {text}"),
        None => format!(
            ", with different messages, the last: {}",
            texts.last().copied().unwrap_or_default()
        ),
    };
    let arguments = common_arguments(runs, facts);
    let arguments = if arguments.is_empty() {
        String::new()
    } else {
        format!(", with {}", arguments.join(", "))
    };
    format!("all {}: {kind}{common}{arguments}", runs.len())
}

/// `, in all 4 attempts` when every attempt failed in the same way.
fn attempts_words(run: &Run, kind: &str) -> String {
    if run.attempts < 2 {
        return String::new();
    }
    let same = run
        .history
        .iter()
        .filter_map(|entry| match super::history_note(entry)? {
            HistoryNote::NextAttempt { error, .. } => error,
            _ => None,
        })
        .filter(|error| {
            error
                .strip_prefix(kind)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(": "))
        })
        .count();
    let which = if same + 1 == run.attempts && run.gap.is_none() {
        "in all"
    } else {
        "after"
    };
    format!(", {which} {} attempts", tries(run))
}

/// What several messages have in common: the whole text, or its first and last
/// words around a `…`. `None` when they share neither.
fn common_text(messages: &[&str]) -> Option<String> {
    let first: Vec<&str> = messages.first()?.split_whitespace().collect();
    let (mut head, mut tail, mut shortest) = (first.len(), first.len(), first.len());
    let mut equal = true;
    for message in &messages[1..] {
        let other: Vec<&str> = message.split_whitespace().collect();
        equal = equal && other == first;
        shortest = shortest.min(other.len());
        let same_head = first.iter().zip(&other).take_while(|(a, b)| a == b);
        head = head.min(same_head.count());
        let same_tail = first
            .iter()
            .rev()
            .zip(other.iter().rev())
            .take_while(|(a, b)| a == b);
        tail = tail.min(same_tail.count());
    }
    if equal {
        return Some(first.join(" "));
    }
    // A word in the middle does not count from both ends.
    let tail = tail.min(shortest - head);
    if head + tail == 0 {
        return None;
    }
    let mut parts = vec![
        first[..head].join(" "),
        first[first.len() - tail..].join(" "),
    ];
    parts.retain(|part| !part.is_empty());
    Some(match (head, parts.as_slice()) {
        (0, [end]) => format!("… {end}"),
        (_, [start]) => format!("{start} …"),
        _ => parts.join(" … "),
    })
}

/// Arguments that are the same in all of these runs, or one of two values in four
/// runs or more: `file prices-12.csv or prices-13.csv`. At most two of them.
fn common_arguments(runs: &[&Run], facts: &Facts) -> Vec<String> {
    let all: Option<Vec<&Arguments>> = runs
        .iter()
        .map(|run| facts.arguments.get(&run.id))
        .collect();
    let Some(all) = all else {
        return Vec::new();
    };
    let Some(first) = all.first() else {
        return Vec::new();
    };
    let value_of = |arguments: &&Arguments, name: &str| {
        arguments
            .values
            .iter()
            .find(|(other, _)| other == name)
            .map(|(_, value)| value.clone())
    };
    first
        .values
        .iter()
        .filter_map(|(name, _)| {
            let values: BTreeSet<String> = all
                .iter()
                .map(|arguments| value_of(arguments, name))
                .collect::<Option<_>>()?;
            let few = values.len() == 1 || (values.len() == 2 && runs.len() >= 4);
            few.then(|| {
                let values: Vec<String> = values.into_iter().collect();
                format!("{name} {}", values.join(" or "))
            })
        })
        .take(2)
        .collect()
}

// ---------------------------------------------------------------------------
// Waiting, and why
// ---------------------------------------------------------------------------

/// Runs that wait for the same thing.
#[derive(Debug, Clone)]
pub struct WaitGroup<'a> {
    pub kind: &'static str,
    pub what: String,
    pub reason: &'a WaitReason,
    pub runs: Vec<&'a Run>,
}

/// The reasons why runs wait at the end of the window, most runs first.
pub fn wait_groups(window: &RunWindow) -> Vec<WaitGroup<'_>> {
    let mut groups: BTreeMap<(&'static str, String), WaitGroup<'_>> = BTreeMap::new();
    for (run, reason) in window.waiting() {
        let (kind, what) = (reason.kind(), reason.what(run.task_id()));
        groups
            .entry((kind, what.clone()))
            .or_insert_with(|| WaitGroup {
                kind,
                what,
                reason,
                runs: Vec::new(),
            })
            .runs
            .push(run);
    }
    let mut groups: Vec<WaitGroup<'_>> = groups.into_values().collect();
    groups.sort_by_key(|group| std::cmp::Reverse(group.runs.len()));
    groups
}

fn waits(window: &RunWindow, facts: &Facts) -> Waits {
    let groups = wait_groups(window);
    let read: usize = groups.iter().map(|group| group.runs.len()).sum();
    let (total, complete) = open_total(window, facts.waiting_total, read);
    let reasons = words::count(groups.len(), "reason", "reasons");
    let head = if complete {
        format!("{}, {reasons}", words::count(read, "run", "runs"))
    } else {
        format!("{total} runs, {read} of them read here, {reasons}")
    };
    let spans: HashMap<_, _> = window
        .waits()
        .into_iter()
        .map(|((_, kind, what), spans)| ((kind, what), spans))
        .collect();
    let rows = groups
        .iter()
        .take(WAIT_ROWS)
        .map(|group| {
            let spans = spans.get(&(group.kind, group.what.clone()));
            wait_row(
                window,
                facts,
                group,
                spans.map_or(&[] as &[_], Vec::as_slice),
            )
        })
        .collect();
    let rest = &groups[groups.len().min(WAIT_ROWS)..];
    let more = (!rest.is_empty()).then(|| {
        let runs: usize = rest.iter().map(|group| group.runs.len()).sum();
        format!(
            "and {}, {}",
            words::count(rest.len(), "more reason", "more reasons"),
            words::count(runs, "run", "runs")
        )
    });
    Waits { head, rows, more }
}

fn wait_row(
    window: &RunWindow,
    facts: &Facts,
    group: &WaitGroup<'_>,
    spans: &[(DateTime<Utc>, DateTime<Utc>)],
) -> WaitRow {
    let strip = Strip::new(spans, &window.range);
    let (goes_on, stuck) = goes_on(window, facts, group);
    let tasks: BTreeSet<&str> = group.runs.iter().map(|run| run.task_id()).collect();
    let mut what = group.what.clone();
    match group.reason {
        WaitReason::Queue(_) => match (tasks.len(), tasks.first()) {
            (1, Some(task)) => what = format!("{what}, {}", words::task(task)),
            (count, _) => what = format!("{what}, {count} tasks"),
        },
        WaitReason::Place => {
            if let Some(places) = tasks
                .first()
                .and_then(|task| facts.configs.get(*task))
                .and_then(places_words)
            {
                what = format!("{what}, {places}");
            }
        }
        _ => {}
    }
    WaitRow {
        why: group.kind,
        what,
        what_title: tasks.into_iter().collect::<Vec<_>>().join(", "),
        runs: group.runs.len(),
        longest: longest(&group.runs, window),
        strip: strip
            .pieces()
            .into_iter()
            .map(|piece| Piece {
                left: percent(piece.left),
                width: percent(piece.width),
                level: piece.level,
            })
            .collect(),
        strip_title: format!(
            "at most {} at the same time, at {}",
            strip.peak,
            words::clock(strip.peak_at, window.as_of())
        ),
        goes_on,
        stuck,
        href: runs_link(&group.runs, WAITING_STATUSES, &window.range),
    }
}

/// `2 at once`; `None` without a limit.
fn places_words(config: &TaskConfig) -> Option<String> {
    if config.concurrency_control == ConcurrencyControlType::Unlimited {
        return None;
    }
    let per_key = if has_keys(config) { " per key" } else { "" };
    Some(format!(
        "{} at once{per_key}",
        config.running_concurrency.unwrap_or(1)
    ))
}

/// Whether the task has one limit per value of its arguments.
fn has_keys(config: &TaskConfig) -> bool {
    config.concurrency_control == ConcurrencyControlType::Argument
        || !config.key_arguments.is_empty()
}

/// When the runs of a group go on, or what it depends on, and whether nothing will
/// start them as far as the data shows.
fn goes_on(window: &RunWindow, facts: &Facts, group: &WaitGroup<'_>) -> (String, bool) {
    let now = window.as_of();
    let text = match group.reason {
        WaitReason::Queue(_) => {
            let (used, all) = slots(window);
            if answering(window) == 0 {
                return ("nothing starts them: no worker answers".to_owned(), true);
            } else if all == 0 {
                "when a worker that reads this queue takes them".to_owned()
            } else if used >= all {
                format!("when a slot is free: {used} of {all} are busy")
            } else {
                format!(
                    "when a worker that reads this queue takes them: {} of {all} slots are free",
                    all - used
                )
            }
        }
        WaitReason::RateLimit(_) => rate_words(facts, group, now),
        WaitReason::Place => place_words(window, facts, group),
        WaitReason::Sleep(_) => {
            let ends = notes_of(group, |note| match note {
                HistoryNote::Sleep { until, .. } => Some(until),
                _ => None,
            });
            moments(&ends, now).unwrap_or_else(|| "when its sleep ends".to_owned())
        }
        WaitReason::Signal(_) => {
            let ends = notes_of(group, |note| match note {
                HistoryNote::Signal { until, .. } => until,
                _ => None,
            });
            match (ends.iter().min(), group.runs.len()) {
                (None, _) => "when somebody sends it, no deadline is known".to_owned(),
                (Some(end), 1) => format!(
                    "when somebody sends it, at the latest {}",
                    words::clock(*end, now)
                ),
                (Some(end), _) => format!(
                    "when somebody sends it, the first deadline is {}",
                    words::clock(*end, now)
                ),
            }
        }
        WaitReason::NextAttempt => {
            let starts = notes_of(group, |note| match note {
                HistoryNote::NextAttempt { at, .. } => at,
                _ => None,
            });
            match (group.runs.as_slice(), moments(&starts, now)) {
                ([run], Some(when)) => format!("{} {when}", next_attempt(run)),
                ([run], None) => {
                    format!("{} when a worker takes it", next_attempt(run))
                }
                (_, Some(when)) => when,
                (_, None) => "when a worker takes them".to_owned(),
            }
        }
    };
    (text, false)
}

/// What the last entries of the runs say about a time to come.
fn notes_of(
    group: &WaitGroup<'_>,
    time: impl Fn(HistoryNote) -> Option<DateTime<Utc>>,
) -> Vec<DateTime<Utc>> {
    group
        .runs
        .iter()
        .filter_map(|run| time(super::history_note(run.history.last()?)?))
        .collect()
}

/// `at 08:27:31`, or `the next at …, the last at …`.
fn moments(times: &[DateTime<Utc>], now: DateTime<Utc>) -> Option<String> {
    let (first, last) = (times.iter().min()?, times.iter().max()?);
    let clock = |at: &DateTime<Utc>| words::clock(*at, now);
    Some(if times.len() == 1 {
        format!("at {}", clock(first))
    } else {
        format!("the next at {}, the last at {}", clock(first), clock(last))
    })
}

fn rate_words(facts: &Facts, group: &WaitGroup<'_>, now: DateTime<Utc>) -> String {
    let Some(wait) = group.runs.iter().find_map(|run| run.rate_wait.as_ref()) else {
        return "when their rate limit lets them start".to_owned();
    };
    let key = (wait.key.task_id.to_string(), wait.key.key.clone());
    let Some(line) = facts.rates.get(&key) else {
        return format!(
            "{}: the state of its line could not be read",
            wait.policy.limit()
        );
    };
    let clock = |at| words::clock(at, now);
    let limit = &line.limit;
    match (line.next, line.last) {
        (Some(_), Some(last)) if last <= now => {
            format!("{limit} lets them start now: when a slot is free")
        }
        (Some(next), Some(last)) if next <= now => {
            format!("{limit}: the next now, the last at about {}", clock(last))
        }
        (Some(next), Some(last)) if last > next => format!(
            "{limit}: next at {}, the last at about {}",
            clock(next),
            clock(last)
        ),
        (Some(next), _) => format!("{limit}: next at {}", clock(next)),
        (None, _) => format!("when {limit} lets them start"),
    }
}

fn place_words(window: &RunWindow, facts: &Facts, group: &WaitGroup<'_>) -> String {
    let tasks: HashSet<&str> = group.runs.iter().map(|run| run.task_id()).collect();
    let running = window
        .runs
        .iter()
        .filter(|run| run.state == RunState::Running && tasks.contains(run.task_id()))
        .count();
    let keyed = tasks
        .iter()
        .filter_map(|task| facts.configs.get(*task))
        .any(has_keys);
    match running {
        // Between two reads, or its places are taken by runs that were not read.
        0 => "when a run of this task gives its place back".to_owned(),
        _ if keyed => format!(
            "when a run with the same key ends: {running} of this task {}",
            if running == 1 { "runs" } else { "run" }
        ),
        1 => "when the running one ends".to_owned(),
        n => format!("when one of the {n} running ones ends"),
    }
}

// ---------------------------------------------------------------------------
// Running
// ---------------------------------------------------------------------------

/// The runs that run at the end of the window, the longest first.
pub fn running_runs(window: &RunWindow) -> Vec<&Run> {
    let mut runs: Vec<&Run> = window
        .runs
        .iter()
        .filter(|run| run.state == RunState::Running)
        .collect();
    runs.sort_by_key(|run| run.since);
    runs
}

fn running(window: &RunWindow, facts: &Facts) -> Running {
    let runs = running_runs(window);
    let (total, complete) = open_total(window, facts.running_total, runs.len());
    // The same p95 as in the list of tasks.
    let tasks = by_task(window);
    let rows: Vec<RunningRow> = runs
        .iter()
        .take(RUNNING_ROWS)
        .map(|run| {
            let attempts = tasks
                .get(run.task_id())
                .map_or(&[] as &[f64], |stats| stats.attempts.as_slice());
            running_row(window, facts, run, attempts)
        })
        .collect();
    Running {
        head: if complete {
            format!("{}, longest first", words::count(runs.len(), "run", "runs"))
        } else {
            format!(
                "{total} runs, {} of them read here, longest first",
                runs.len()
            )
        },
        more: runs.len() - rows.len(),
        rows,
    }
}

/// `attempts`: sorted seconds of the finished attempts of its task.
fn running_row(window: &RunWindow, facts: &Facts, run: &Run, attempts: &[f64]) -> RunningRow {
    let seconds = state_seconds(run, window);
    let activity = run.segments.last().map(|segment| &segment.activity);
    let slot = run.last_slot();
    let mut worker = slot.map_or_else(|| "–".to_owned(), |slot| window.slot_name(slot));
    let silent = activity == Some(&Activity::Silent);
    if silent {
        worker.push_str(", silent");
    }
    let usual = (attempts.len() >= MIN_ATTEMPTS)
        .then(|| words::quantile(attempts, 0.95))
        .flatten()
        .filter(|usual| *usual > 0.0);
    let arguments = facts.arguments.get(&run.id);
    RunningRow {
        id: run.id.clone(),
        task: run.task().to_owned(),
        task_id: run.task_id().to_owned(),
        arguments: arguments.map_or_else(
            || "could not be read".to_owned(),
            |arguments| arguments.short.clone(),
        ),
        arguments_title: arguments.map_or_else(String::new, |arguments| arguments.full.clone()),
        worker,
        worker_title: slot
            .and_then(|slot| window.worker_of_slot(slot))
            .map_or_else(String::new, |worker| {
                format!("{}, {}", worker.name(), says(worker, window.as_of()))
            }),
        runs_for: if activity == Some(&Activity::Taken) {
            "starts".to_owned()
        } else {
            words::duration(seconds)
        },
        bar: usual
            .filter(|_| !silent)
            .map(|usual| percent((seconds / usual * MARK_AT).min(100.0))),
        usual: usual.map_or_else(|| "–".to_owned(), words::duration),
        usual_title: if usual.is_some() {
            format!("95 of 100 of its {} attempts took less", attempts.len())
        } else {
            format!(
                "too few to say: {} finished {}",
                words::count(attempts.len(), "attempt", "attempts"),
                in_counted(window)
            )
        },
    }
}

// ---------------------------------------------------------------------------
// Throughput
// ---------------------------------------------------------------------------

/// A round length for the bars of `seconds`, so that there are at most
/// [`MOST_BARS`] whole ones.
fn bar_seconds(seconds: i64) -> i64 {
    const STEPS: &[i64] = &[
        1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1_800, 3_600, 7_200, 10_800, 21_600, 43_200,
        86_400, 604_800,
    ];
    STEPS
        .iter()
        .copied()
        .find(|step| seconds <= step * MOST_BARS)
        .unwrap_or(seconds / MOST_BARS + 1)
}

fn throughput(window: &RunWindow) -> Throughput {
    let (from, end) = (window.counted_from(), window.as_of());
    let submitted: Vec<(DateTime<Utc>, bool)> = window
        .runs
        .iter()
        .filter(|run| run.submitted >= from && run.submitted <= end)
        .map(|run| (run.submitted, false))
        .collect();
    let finished: Vec<(DateTime<Utc>, bool)> = finished(window)
        .into_iter()
        .map(|(run, at)| (at, run.state == RunState::Failed))
        .collect();
    let span = end - window.range.start;
    let step = bar_seconds(span.num_seconds());
    Throughput {
        head: format!(
            "{} submitted, {} finished {}",
            submitted.len(),
            finished.len(),
            in_counted(window)
        ),
        step: length(step as f64),
        submitted: bars(&window.range, step, &submitted, "submitted"),
        finished: bars(&window.range, step, &finished, "finished"),
        ticks: words::ticks(window.range.start, end, 4)
            .into_iter()
            .map(|at| {
                (
                    percent(words::position(at, window.range.start, end)),
                    words::tick_label(at, span),
                )
            })
            .collect(),
    }
}

/// `events`: a time, and whether it was a failure. The bars stand on round times,
/// so that they do not move when the page is read again.
fn bars(range: &TimeRange, step: i64, events: &[(DateTime<Utc>, bool)], word: &str) -> Bars {
    let mut counts: BTreeMap<i64, (usize, usize)> = BTreeMap::new();
    for (at, failed) in events {
        let count = counts.entry(at.timestamp().div_euclid(step)).or_default();
        count.0 += 1;
        count.1 += usize::from(*failed);
    }
    let Some((most_index, most)) = counts
        .iter()
        .map(|(index, (all, _))| (*index, *all))
        // The first of two equals.
        .max_by_key(|(index, all)| (*all, std::cmp::Reverse(*index)))
    else {
        return Bars::default();
    };
    let edges = |index: i64| {
        let place = |index: i64| {
            let at = DateTime::from_timestamp(index.saturating_mul(step), 0).unwrap_or(range.end);
            words::position(at, range.start, range.end)
        };
        (place(index), place(index + 1))
    };
    let height = |count: usize| count as f64 * 100.0 / most as f64;
    let bars = counts
        .iter()
        .map(|(index, (all, failed))| {
            let (left, right) = edges(*index);
            let from = DateTime::from_timestamp(index.saturating_mul(step), 0)
                .unwrap_or(range.start)
                .max(range.start);
            let failures = if *failed > 0 {
                format!(", {failed} failed")
            } else {
                String::new()
            };
            Bar {
                x: percent(left),
                width: percent((right - left) * 0.86),
                y: percent(100.0 - height(*all)),
                height: percent(height(*all)),
                failed_y: percent(100.0 - height(*failed)),
                failed_height: percent(height(*failed)),
                failed: *failed,
                title: format!(
                    "from {}: {all} {word}{failures}",
                    words::clock(from, range.end)
                ),
            }
        })
        .collect();
    let (left, right) = edges(most_index);
    let most_from_right = left > 50.0;
    Bars {
        bars,
        most,
        most_at: percent(if most_from_right { 100.0 - left } else { right }),
        most_from_right,
    }
}

// ---------------------------------------------------------------------------
// Workers
// ---------------------------------------------------------------------------

fn workers(window: &RunWindow) -> Workers {
    let busy = busy_slots(window);
    let mut sorted: Vec<&Worker> = window.workers.iter().collect();
    sorted.sort_by_key(|worker| match worker.state {
        WorkerState::Died => 0,
        WorkerState::Answers => 1,
        WorkerState::Silent => 2,
        WorkerState::Unknown => 3,
    });
    let rows: Vec<WorkerRow> = sorted
        .iter()
        .take(WORKER_ROWS)
        .map(|worker| worker_row(worker, &busy, window.as_of()))
        .collect();
    Workers {
        head: if sorted.is_empty() {
            String::new()
        } else {
            format!(
                "{} of {} answer",
                answering(window),
                words::count(sorted.len(), "process", "processes")
            )
        },
        more: sorted.len() - rows.len(),
        rows,
    }
}

fn worker_row(worker: &Worker, busy: &HashSet<&str>, now: DateTime<Utc>) -> WorkerRow {
    let answers = worker.state == WorkerState::Answers;
    let is_busy = |id: &str| answers && busy.contains(id);
    let mut slots: Vec<&'static str> = worker
        .slots
        .iter()
        .filter(|slot| !slot.lent)
        .map(|slot| match (answers, is_busy(&slot.id)) {
            (false, _) => "gone",
            (true, true) => "busy",
            (true, false) => "free",
        })
        .collect();
    let all = slots.len();
    let used = slots.iter().filter(|slot| **slot == "busy").count();
    let lent = worker
        .slots
        .iter()
        .filter(|slot| slot.lent && is_busy(&slot.id))
        .count();
    slots.truncate(SLOT_SQUARES);
    let mut slots_title = if answers {
        format!("{used} of {} busy", words::count(all, "slot", "slots"))
    } else {
        format!("{} gone", words::count(all, "slot", "slots"))
    };
    if lent > 0 {
        slots_title.push_str(&format!(", and {lent} lent to runs that others wait for"));
    }
    WorkerRow {
        id: worker.id.clone(),
        name: worker.name(),
        class: match worker.state {
            WorkerState::Answers => "s-done",
            WorkerState::Died => "s-fail",
            WorkerState::Silent | WorkerState::Unknown => "s-off",
        },
        more_slots: all - slots.len(),
        slots,
        slots_title,
        runs: worker.runs,
        says: says(worker, now),
        died: worker.state == WorkerState::Died,
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use rustvello_core::rate::{RateKey, RateWait};
    use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
    use rustvello_proto::invocation::InvocationHistory;
    use rustvello_proto::rate::RatePolicy;
    use rustvello_proto::status::{InvocationStatus as S, InvocationStatusRecord};

    use super::super::load::finish_run;
    use super::super::model::{build_segments, LifeContext};
    use super::super::{RunIdentity, Slot};
    use super::*;

    #[test]
    fn a_sum_with_an_open_end_has_one_too() {
        let counts = [
            (S::Running, Count::Exact(3)),
            (S::Pending, Count::Exact(4)),
            (S::Success, Count::AtLeast(10_000)),
        ];
        assert_eq!(count_of(&counts, RUNNING_STATUSES), Count::Exact(7));
        assert_eq!(count_of(&counts, &[S::Failed]), Count::Exact(0));
        let some = [S::Success, S::Running];
        assert_eq!(count_of(&counts, &some), Count::AtLeast(10_003));
    }

    /// The end of the window: 12:15:00.
    const NOW: i64 = 900_000;

    fn at(ms: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap() + Duration::milliseconds(ms)
    }

    type Entry = (S, i64, &'static str, Option<HistoryNote>);

    /// `web-1-a` was last seen after 5 s; every other slot is alive.
    fn run_with(id: &str, task: &str, entries: &[Entry], rate_wait: Option<RateWait>) -> Run {
        let history: Vec<InvocationHistory> = entries
            .iter()
            .map(|(status, ms, slot, note)| {
                let slot = (!slot.is_empty()).then(|| RunnerId::from(*slot));
                let mut record = InvocationStatusRecord::new(*status, slot);
                record.timestamp = at(*ms);
                InvocationHistory::new(
                    InvocationId::from(id),
                    record,
                    note.as_ref().map(ToString::to_string),
                )
            })
            .collect();
        let last_seen = HashMap::from([("web-1-a".to_owned(), at(5_000))]);
        let segments = build_segments(
            &history,
            &LifeContext {
                now: at(NOW),
                queue: None,
                rate_wait: rate_wait.as_ref(),
                last_seen: &last_seen,
                dead_after: 16,
                gap: None,
            },
        );
        let identity = RunIdentity {
            task_id: format!("python::shop.{task}"),
            call_id: format!("python::shop.{task}:{id}"),
            parent: None,
            workflow: None,
        };
        finish_run(
            id.to_owned(),
            std::sync::Arc::new(identity),
            history,
            None,
            segments,
            rate_wait,
        )
    }

    fn run(id: &str, task: &str, entries: &[Entry]) -> Run {
        run_with(id, task, entries, None)
    }

    /// Submitted at `ms`, started 100 ms later, over after `took` ms.
    fn ended(id: &str, task: &str, ms: i64, took: i64, end: S) -> Run {
        run(
            id,
            task,
            &[
                (S::Registered, ms, "", None),
                (S::Running, ms + 100, "web-2-a", None),
                (end, ms + 100 + took, "", None),
            ],
        )
    }

    fn worker(name: &str, pid: u32, slots: &[&str], state: WorkerState, seen: i64) -> Worker {
        Worker {
            id: name.to_owned(),
            host: name.to_owned(),
            pid,
            language: "python".to_owned(),
            slots: slots
                .iter()
                .map(|id| Slot {
                    id: (*id).to_owned(),
                    lent: false,
                    runs: 1,
                })
                .collect(),
            runs: slots.len(),
            last_seen: Some(at(seen)),
            state,
            cut_off: usize::from(state == WorkerState::Died),
        }
    }

    fn alive() -> Worker {
        worker(
            "web-2",
            22,
            &["web-2-a", "web-2-b"],
            WorkerState::Answers,
            NOW,
        )
    }

    fn window(runs: Vec<Run>, workers: Vec<Worker>) -> RunWindow {
        let slot_worker = workers
            .iter()
            .enumerate()
            .flat_map(|(index, worker)| {
                worker
                    .slots
                    .iter()
                    .map(move |slot| (slot.id.clone(), index))
            })
            .collect();
        RunWindow {
            range: TimeRange {
                start: at(0),
                end: at(NOW),
                preset: Some("15m".to_owned()),
            },
            runs,
            workers,
            cut_at: None,
            more_open: 0,
            slot_worker,
        }
    }

    fn args(values: &[(&str, &str)]) -> Arguments {
        let args = SerializedArguments::from_inline(
            values
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned())),
        );
        arguments(&args, ArgumentPrintMode::Truncated, 32)
    }

    #[test]
    fn failed_runs_are_grouped_by_task_and_error_with_what_they_share() {
        let mut runs = Vec::new();
        let mut facts = Facts::default();
        for (index, (line, file)) in [
            (4, "prices-12.csv"),
            (13, "prices-12.csv"),
            (22, "prices-13.csv"),
            (31, "prices-13.csv"),
            (40, "prices-13.csv"),
        ]
        .iter()
        .enumerate()
        {
            let id = format!("f{index}");
            let ms = i64::try_from(index).unwrap() * 1_000;
            runs.push(ended(&id, "import_row", ms, 200, S::Failed));
            facts.errors.insert(
                id.clone(),
                StoredError::Is {
                    kind: "ValueError".into(),
                    message: format!("row {line}: price is empty\nmore"),
                },
            );
            facts.arguments.insert(
                id,
                args(&[
                    ("file", format!("\"{file}\"").as_str()),
                    ("line", line.to_string().as_str()),
                ]),
            );
        }
        let retry = || {
            Some(HistoryNote::NextAttempt {
                at: None,
                error: Some("ConnectionError: reset".into()),
            })
        };
        runs.push(run(
            "x",
            "fetch_rates",
            &[
                (S::Registered, 60_000, "", None),
                (S::Running, 60_000, "web-2-a", None),
                (S::Retry, 61_000, "", retry()),
                (S::Running, 62_000, "web-2-a", None),
                (S::Retry, 63_000, "", retry()),
                (S::Running, 64_000, "web-2-a", None),
                (S::Failed, 65_000, "", None),
            ],
        ));
        facts.errors.insert(
            "x".into(),
            StoredError::Is {
                kind: "ConnectionError".into(),
                message: "reset".into(),
            },
        );
        facts
            .arguments
            .insert("x".into(), args(&[("currency", "\"XAU\"")]));
        for index in 0..4 {
            runs.push(ended(&format!("d{index}"), "price", 0, 10, S::Success));
        }
        let page = overview(&window(runs, vec![alive()]), &facts);
        let rows = &page.wrong.rows;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].place, "fetch_rates XAU");
        assert_eq!(rows[0].what, "1 run failed");
        assert_eq!(rows[0].follows, "ConnectionError: reset, in all 3 attempts");
        assert_eq!(
            (rows[0].href.as_str(), rows[0].last.as_str()),
            ("/invocations/x", "12:01:05")
        );
        assert_eq!(rows[1].what, "5 runs failed");
        assert_eq!(
            rows[1].follows,
            "all 5: ValueError, row … price is empty, with file prices-12.csv or prices-13.csv"
        );
        assert_eq!(rows[1].link, "Open 5 runs");
        assert_eq!(
            rows[1].href,
            "/invocations?inv_ids=f0%2Cf1%2Cf2%2Cf3%2Cf4&time_range=15m"
        );
        assert_eq!(page.wrong.calm, "");
        assert_eq!(
            (page.tiles[0].value.as_str(), page.tiles[0].bad),
            ("6", true)
        );
        assert_eq!(
            page.tiles[0].detail,
            "60.0 % of 10 finished in the last 15 min"
        );
    }

    #[test]
    fn an_error_that_was_not_read_is_not_called_missing() {
        let failed = |id: &str| ended(id, "import_row", 0, 10, S::Failed);
        let window = window(vec![failed("a"), failed("b"), failed("c")], vec![alive()]);
        let mut facts = Facts::default();
        facts.errors.insert("a".into(), StoredError::Missing);
        facts.errors.insert("b".into(), StoredError::Unreadable);
        let mut follows: Vec<String> = overview(&window, &facts)
            .wrong
            .rows
            .into_iter()
            .map(|row| row.follows)
            .collect();
        follows.sort();
        assert_eq!(
            follows,
            [
                "no error is stored",
                "older ones: only the newest 100 errors are read for this page",
                "the stored error could not be read"
            ]
        );
        assert_eq!(failures_to_read(&window).len(), 3);
    }

    #[test]
    fn messages_share_words_at_both_ends() {
        let check = |messages: &[&str], common: Option<&str>| {
            assert_eq!(common_text(messages).as_deref(), common, "{messages:?}");
        };
        check(
            &["price is empty", "price is empty"],
            Some("price is empty"),
        );
        check(&["", ""], Some(""));
        check(
            &["row 4: no price", "row 40: no price"],
            Some("row … no price"),
        );
        check(
            &["no route to web-1", "no route to web-2"],
            Some("no route to …"),
        );
        check(&["a timed out", "b timed out"], Some("… timed out"));
        check(&["same same", "same same same"], Some("same same …"));
        check(&["one", "two"], None);
    }

    #[test]
    fn a_dead_worker_says_what_became_of_its_runs() {
        let runs = vec![
            run(
                "a",
                "export",
                &[
                    (S::Registered, 0, "", None),
                    (S::Running, 1_000, "web-1-a", None),
                    (S::RunningRecovery, 21_000, "", None),
                    (S::Rerouted, 21_000, "", None),
                    (S::Running, 21_500, "web-2-a", None),
                    (S::Success, 22_000, "", None),
                ],
            ),
            run(
                "b",
                "export",
                &[
                    (S::Registered, 0, "", None),
                    (S::Running, 1_000, "web-1-a", None),
                ],
            ),
        ];
        let dead = worker("web-1", 11, &["web-1-a"], WorkerState::Died, 5_000);
        let page = overview(&window(runs, vec![dead, alive()]), &Facts::default());
        let row = &page.wrong.rows[0];
        assert_eq!(
            (row.what.as_str(), row.place.as_str()),
            ("Worker died", "web-1 · 11")
        );
        assert_eq!(
            row.follows,
            "silent since 12:00:05: 1 slot less. 1 run of it was recovered at 12:00:21, now 1 done; \
             1 run still stands as running there until another worker recovers it"
        );
        let workers = &page.tiles[1];
        assert_eq!((workers.value.as_str(), workers.bad), ("1 of 2", true));
        assert_eq!(workers.detail, "web-1 · 11 silent for 14 min 55 s");
        // The run on the dead worker keeps no slot busy.
        assert_eq!(page.tiles[2].value, "0 of 2");
        assert_eq!(page.tiles[2].detail, "2 free, 1 gone since 12:00:05");
        assert_eq!(page.workers.rows[0].slots, ["gone"]);
        assert_eq!(page.running.rows[0].worker, "11, silent");
        assert_eq!(page.running.rows[0].bar, None);
    }

    #[test]
    fn nothing_wrong_is_only_said_of_what_was_seen() {
        let done = || vec![ended("a", "price", 0, 10, S::Success)];
        let calm = |window: &RunWindow| overview(window, &Facts::default()).wrong.calm;
        assert_eq!(
            calm(&window(done(), vec![alive()])),
            "Nothing wrong: 1 of 1 workers answer, 0 failed in the last 15 min"
        );
        let idle = worker("web-1", 11, &["web-1-a"], WorkerState::Silent, 5_000);
        assert_eq!(
            calm(&window(done(), vec![idle.clone(), alive()])),
            "Nothing wrong: 1 of 2 workers answer (1 silent, without a run), \
             0 failed in the last 15 min"
        );
        assert!(calm(&window(Vec::new(), Vec::new()))
            .starts_with("No worker was seen in the last 15 min"));
        // Nobody answers.
        let page = overview(&window(done(), vec![idle]), &Facts::default());
        assert_eq!(page.wrong.rows[0].what, "No worker answers");
        // The database does not answer.
        let facts = Facts {
            refused: vec![RefusedStore {
                parts: "broker".into(),
                implementation: "PostgreSQL".into(),
                error: "permission denied".into(),
            }],
            ..Facts::default()
        };
        let page = overview(&window(done(), vec![alive()]), &facts);
        assert_eq!(page.wrong.calm, "");
        assert_eq!(page.wrong.rows[0].place, "PostgreSQL: broker");
        assert_eq!(page.wrong.rows[0].follows, "permission denied");
    }

    #[test]
    fn a_queue_without_a_worker_is_wrong() {
        let media = || Some(HistoryNote::Queue("media".into()));
        let waiting = vec![
            run("a", "resize", &[(S::Registered, 0, "", media())]),
            run("b", "resize", &[(S::Registered, 60_000, "", media())]),
        ];
        let page = overview(&window(waiting.clone(), Vec::new()), &Facts::default());
        let row = &page.wrong.rows[0];
        assert_eq!(
            (row.what.as_str(), row.place.as_str()),
            ("2 runs are stuck", "queue media")
        );
        assert!(
            row.follows
                .contains("no worker was seen in the last 15 min"),
            "{}",
            row.follows
        );
        assert!(page.waits.rows[0].stuck);

        // With a worker it is an ordinary wait.
        let page = overview(&window(waiting, vec![alive()]), &Facts::default());
        assert_eq!(page.wrong.rows, []);
        let row = &page.waits.rows[0];
        assert_eq!(
            (row.why, row.what.as_str(), row.runs),
            ("Queue", "media, resize", 2)
        );
        assert_eq!(row.longest, "15 min");
        assert!(!row.stuck && !row.strip.is_empty());
        assert_eq!(
            row.goes_on,
            "when a worker that reads this queue takes them: 2 of 2 slots are free"
        );
        assert_eq!(page.waits.head, "2 runs, 1 reason");
        assert_eq!(page.tiles[3].detail, "the longest for 15 min");
    }

    #[test]
    fn every_wait_says_when_it_goes_on() {
        let started = |id: &str, slot: &'static str| {
            run(
                id,
                "charge",
                &[
                    (S::Registered, 890_000, "", None),
                    (S::Running, 895_000, slot, None),
                ],
            )
        };
        let retry = |id: &str, task: &str, note: HistoryNote| {
            run(
                id,
                task,
                &[
                    (S::Registered, 890_000, "", None),
                    (S::Running, 891_000, "web-2-a", None),
                    (S::Retry, 892_000, "", Some(note)),
                ],
            )
        };
        let limited = {
            let key = RateKey::new(TaskId::new("shop", "sync"), "");
            let policy = RatePolicy::new("60/m".parse().unwrap(), None).unwrap();
            let wait = RateWait::new(InvocationId::from("r"), key, policy, at(890_000), None);
            run_with(
                "r",
                "sync",
                &[(S::Registered, 890_000, "", None)],
                Some(wait),
            )
        };
        let mut facts = Facts::default();
        facts.rates.insert(
            (TaskId::new("shop", "sync").to_string(), String::new()),
            RateLine {
                limit: "60/m".into(),
                next: Some(at(901_000)),
                last: Some(at(913_000)),
            },
        );
        let mut config = TaskConfig::default();
        config.concurrency_control = ConcurrencyControlType::Task;
        config.running_concurrency = Some(2);
        facts.configs.insert("python::shop.charge".into(), config);
        let until = at(960_000);
        let window = window(
            vec![
                started("c1", "web-2-a"),
                started("c2", "web-2-b"),
                run(
                    "p",
                    "charge",
                    &[
                        (S::Registered, 896_000, "", None),
                        (S::ConcurrencyControlled, 897_000, "", None),
                    ],
                ),
                run("q", "resize", &[(S::Registered, 890_000, "", None)]),
                limited,
                retry(
                    "s",
                    "report",
                    HistoryNote::Signal {
                        name: "approval".into(),
                        until: Some(until),
                    },
                ),
                retry(
                    "t",
                    "report",
                    HistoryNote::Sleep {
                        name: "pause".into(),
                        until,
                    },
                ),
                retry(
                    "n",
                    "fetch",
                    HistoryNote::NextAttempt {
                        at: Some(until),
                        error: None,
                    },
                ),
            ],
            vec![alive()],
        );
        let page = overview(&window, &facts);
        let mut rows: Vec<(&str, &str, &str)> = page
            .waits
            .rows
            .iter()
            .map(|row| (row.why, row.what.as_str(), row.goes_on.as_str()))
            .collect();
        rows.sort_unstable();
        assert_eq!(
            rows,
            [
                ("Next attempt", "fetch", "attempt 2 at 12:16:00"),
                (
                    "Place",
                    "charge, 2 at once",
                    "when one of the 2 running ones ends"
                ),
                (
                    "Queue",
                    "default, resize",
                    "when a slot is free: 2 of 2 are busy"
                ),
                (
                    "Rate limit",
                    "sync",
                    "60/m: next at 12:15:01, the last at about 12:15:13"
                ),
                (
                    "Signal",
                    "report, approval",
                    "when somebody sends it, at the latest 12:16:00"
                ),
                ("Sleep", "report, pause", "at 12:16:00"),
            ]
        );
        assert_eq!(page.tiles[2].detail, "all full");
        // The state of the line was not read: no time is made up.
        facts.rates.clear();
        let page = overview(&window, &facts);
        let limited = page.waits.rows.iter().find(|row| row.why == "Rate limit");
        assert_eq!(
            limited.unwrap().goes_on,
            "60/m: the state of its line could not be read"
        );
    }

    #[test]
    fn a_running_run_is_compared_only_with_enough_attempts() {
        let page = |finished: usize| {
            let mut runs: Vec<Run> = (0..finished)
                .map(|index| ended(&format!("d{index}"), "charge", 0, 1_000, S::Success))
                .collect();
            for index in 0..12 {
                runs.push(run(
                    &format!("r{index}"),
                    "charge",
                    &[
                        (S::Registered, 0, "", None),
                        (S::Running, NOW - 500 + index, "web-2-a", None),
                    ],
                ));
            }
            overview(&window(runs, vec![alive()]), &Facts::default())
        };
        let few = page(4).running;
        assert_eq!(
            (few.rows[0].bar.as_deref(), few.rows[0].usual.as_str()),
            (None, "–")
        );
        assert_eq!((few.rows.len(), few.more), (10, 2));
        let enough = page(5).running;
        assert_eq!(enough.rows[0].id, "r0");
        assert_eq!(enough.rows[0].runs_for, "500 ms");
        assert_eq!(enough.rows[0].bar.as_deref(), Some("33.00"));
        assert_eq!(enough.rows[0].usual, "1.00 s");
        assert_eq!(enough.head, "12 runs, longest first");
    }

    #[test]
    fn throughput_counts_per_round_step() {
        let runs = vec![
            ended("a", "price", 1_000, 100, S::Success),
            ended("b", "price", 2_000, 100, S::Failed),
            ended("c", "price", 880_000, 100, S::Success),
        ];
        let page = overview(&window(runs, vec![alive()]), &Facts::default());
        let throughput = &page.throughput;
        assert_eq!(throughput.step, "30 s");
        assert_eq!(
            (throughput.submitted.most, throughput.submitted.bars.len()),
            (2, 2)
        );
        let first = &throughput.finished.bars[0];
        assert_eq!((first.failed, first.failed_height.as_str()), (1, "50.00"));
        assert_eq!(first.title, "from 12:00:00: 2 finished, 1 failed");
        assert!(!throughput.finished.most_from_right);
        assert_eq!(
            throughput.head,
            "3 submitted, 3 finished in the last 15 min"
        );
        assert_eq!(page.tiles[4].label, "Finished, last 1 min 30 s");
        assert_eq!(page.tiles[4].value, "0.67 /min");
        assert_eq!(page.tiles[4].detail, "0.20 /min over 15 min");
        assert_eq!(
            (page.tiles[5].value.as_str(), page.tiles[5].detail.as_str()),
            ("100 ms", "p95 100 ms, 3 starts")
        );
        assert_eq!(rate(104, 10.0), "10.4 /s");
        assert_eq!(rate(1, 900.0), "4.00 /h");
        assert_eq!(rate(0, 900.0), "0 /s");
        assert_eq!(bar_seconds(72), 2);
        assert_eq!(bar_seconds(7 * 86_400), 21_600);
    }

    #[test]
    fn a_window_that_does_not_hold_all_open_runs_says_so() {
        let mut window = window(
            vec![run("a", "resize", &[(S::Registered, 0, "", None)])],
            vec![alive()],
        );
        window.more_open = 500;
        let page = overview(&window, &Facts::default());
        assert_eq!(page.tiles[3].value, "at least 1");
        let facts = Facts {
            waiting_total: Some(Count::Exact(501)),
            running_total: Some(Count::Exact(0)),
            ..Facts::default()
        };
        let page = overview(&window, &facts);
        assert_eq!(page.tiles[3].value, "501");
        assert_eq!(page.waits.head, "501 runs, 1 of them read here, 1 reason");
        assert!(
            page.notes[0].starts_with("At least 500 more runs are open now"),
            "{}",
            page.notes[0]
        );
    }

    #[test]
    fn arguments_follow_the_print_mode_of_the_app() {
        let shown = args(&[("region", "\"north\""), ("size", "320")]);
        assert_eq!(shown.short, "north, 320");
        assert_eq!(shown.values.len(), 2);
        let values = SerializedArguments::from_inline([("token".to_owned(), "\"x1\"".to_owned())]);
        for mode in [ArgumentPrintMode::Hidden, ArgumentPrintMode::Keys] {
            let hidden = arguments(&values, mode, 32);
            assert!(!hidden.short.contains("x1") && !hidden.full.contains("x1"));
            assert!(hidden.values.is_empty());
        }
        assert_eq!(args(&[]).short, "–");
    }

    #[test]
    fn an_empty_range_offers_larger_ones() {
        let empty = window(Vec::new(), vec![alive()]);
        let page = overview(&empty, &Facts::default());
        assert!(page.empty);
        assert_eq!(page.tiles.len(), 6);
        assert_eq!(page.tiles[0].detail, "no run finished in the last 15 min");
        assert_eq!(page.tiles[5].value, "–");
        let values: Vec<&str> = larger_ranges(&empty.range)
            .into_iter()
            .map(|(value, _)| value)
            .collect();
        assert_eq!(values, ["1h", "1d", "1w"]);
        assert_eq!(length(16.0), "16 s");
        assert_eq!(length(90.0), "1 min 30 s");
    }
}
