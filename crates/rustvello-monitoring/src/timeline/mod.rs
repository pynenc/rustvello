//! The layout of the timeline page: what runs where, and why the rest waits.
//!
//! All rows share one time axis and every place on it is a percentage, so the page
//! fits any width without a new layout. This module only decides what is drawn
//! where; `templates/invocations/timeline.html` draws it and `routes::timeline`
//! reads the data.

mod bars;
mod events;
mod path;
#[cfg(test)]
mod tests;
mod waits;

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use rustvello_core::orchestrator::AtomicServiceExecution;
use rustvello_proto::trigger::{EventRecord, TriggerRunRecord};

pub use bars::Bar;
pub use events::Mark;
pub use path::{Paths, Used};
pub use waits::{waits, Number, Piece as StripPart, StripRow, Waits, MAX_REASONS};

use self::bars::{place, px, Look, Piece};
use self::path::Places;
use crate::navigation::{MonitoringDestination, MonitoringLink};
use crate::runs::{
    words, Activity, Outcome, Run, RunState, RunWindow, Slot, TimeRange, Worker, WorkerState,
    PRESETS,
};

/// Rows for runs of a filtered page that no worker had.
const MAX_RUN_ROWS: usize = 12;
/// Processes with more slots than this get as many rows as were in use at once,
/// not one per slot: some runners open a slot per run.
const MAX_SLOT_ROWS: usize = 32;
/// Stretches of one run on its own row.
const MAX_STRETCHES: usize = 400;

/// What the page was asked for, besides the runs themselves.
pub struct Scope<'a> {
    pub selected: Option<&'a str>,
    /// Only some runs of the range are shown.
    pub filtered: bool,
    /// The Tab key stops at every bar: for a short list of runs.
    pub all_reachable: bool,
    /// The query of the page without its time range.
    pub query: &'a str,
    /// Silence after which a worker counts as dead, in seconds.
    pub dead_after: u64,
    pub service: &'a [AtomicServiceExecution],
    /// Events that the app emitted, and what triggers started, in the range.
    pub events: &'a [EventRecord],
    pub trigger_runs: &'a [TriggerRunRecord],
}

impl Scope<'_> {
    /// This page for another time.
    pub fn link(&self, range: &TimeRange) -> String {
        let and = if self.query.is_empty() { "" } else { "&" };
        format!("/invocations/timeline?{}{and}{}", self.query, range.query())
    }
}

/// A line of the time axis with its label.
#[derive(Debug, Clone, PartialEq)]
pub struct Tick {
    pub left: f64,
    pub label: String,
    /// `first` and `last` keep their label inside the track.
    pub class: &'static str,
}

/// A run with a row of its own, waits included.
#[derive(Debug, Clone)]
pub struct RunRow {
    /// The number of the row, for the points on it.
    pub row: usize,
    pub id: String,
    pub short: String,
    pub task: String,
    pub task_id: String,
    pub selected: bool,
    pub state: &'static str,
    pub state_class: &'static str,
    pub bars: Vec<Bar>,
}

#[derive(Debug, Clone)]
pub struct SlotRow {
    pub row: usize,
    /// Empty for a row that is not one slot.
    pub id: String,
    pub short: String,
    /// Words instead of the id.
    pub words: String,
    pub bars: Vec<Bar>,
    /// Where its worker died, in percent.
    pub cross: Option<f64>,
}

/// Rounds of the atomic service, as a thin mark.
#[derive(Debug, Clone, PartialEq)]
pub struct ServiceMark {
    pub left: f64,
    pub width: f64,
    pub href: String,
    pub title: String,
}

impl ServiceMark {
    pub fn style(&self) -> String {
        place(self.left, self.width)
    }
}

/// What became of a worker, written on its track beside the moment it went silent.
#[derive(Debug, Clone, PartialEq)]
pub struct Story {
    pub text: String,
    /// Percent from the left, or from the right with `turn`.
    pub at: f64,
    pub turn: bool,
}

impl Story {
    /// Its place, and the room up to the other end of the track.
    pub fn style(&self) -> String {
        let side = if self.turn { "right" } else { "left" };
        format!("{side}:{:.3}%;max-width:{:.3}%", self.at, 100.0 - self.at)
    }
}

#[derive(Debug, Clone)]
pub struct Group {
    pub row: usize,
    pub id: String,
    pub name: String,
    pub state: &'static str,
    pub state_class: &'static str,
    /// Empty when nobody recorded it.
    pub language: String,
    /// `4 slots`.
    pub slots: String,
    /// `231 runs`.
    pub runs: String,
    /// `python, 4 slots, 231 runs`.
    pub about: String,
    pub story: Option<Story>,
    /// From here on it gave no sign of life, in percent.
    pub hatched_from: Option<f64>,
    pub service: Vec<ServiceMark>,
    pub rows: Vec<SlotRow>,
}

pub struct Timeline {
    pub ticks: Vec<Tick>,
    pub marks: Vec<Mark>,
    /// The events that the app emitted.
    pub emitted: Vec<Mark>,
    /// The points and lines over the rows.
    pub paths: Paths,
    /// The statuses that occur, with their runs, and the two kinds of bar that are
    /// no status.
    pub legend: Vec<Used>,
    /// Runs that were submitted from outside the shown workers.
    pub callers: usize,
    /// The selected run first, then runs of a filtered page that no worker had.
    pub runs: Vec<RunRow>,
    /// Such runs without a row.
    pub more_runs: usize,
    pub groups: Vec<Group>,
    /// Rounds of the atomic service of processes that are not in `groups`.
    pub other_service: Vec<ServiceMark>,
}

pub fn layout(window: &RunWindow, scope: &Scope<'_>) -> Timeline {
    let selected = scope.selected.and_then(|id| window.run(id));
    let look = Look {
        window,
        scope,
        parent: selected.and_then(|run| run.identity.parent.as_deref()),
    };
    let mut by_slot: HashMap<&str, Vec<Piece<'_>>> = HashMap::new();
    for run in &window.runs {
        for (index, segment) in run.segments.iter().enumerate() {
            if let Some(slot) = segment.slot.as_deref() {
                if let Some(piece) = Piece::new(run, index, &window.range) {
                    by_slot.entry(slot).or_default().push(piece);
                }
            }
        }
    }
    let mut service: HashMap<Option<&str>, Vec<&AtomicServiceExecution>> = HashMap::new();
    for round in scope.service {
        if round.end >= window.range.start && round.start <= window.range.end {
            let worker = window.worker_of_slot(&round.runner_id);
            service
                .entry(worker.map(|worker| worker.id.as_str()))
                .or_default()
                .push(round);
        }
    }

    let mut on_a_worker: HashSet<&str> = HashSet::new();
    let mut died = Vec::new();
    let mut groups = Vec::new();
    let mut places = Places::new();
    for worker in &window.workers {
        let silent_since = silent_since(window, worker);
        let mut pieces: HashMap<&str, Vec<Piece<'_>>> = HashMap::new();
        for slot in &worker.slots {
            let mut of_slot = by_slot.remove(slot.id.as_str()).unwrap_or_default();
            if silent_since.is_some() {
                // The hatched part of the row says it.
                of_slot.retain(|piece| piece.segment.activity != Activity::Silent);
            }
            of_slot.sort_by_key(|a| a.segment.start);
            on_a_worker.extend(of_slot.iter().map(|piece| piece.run.id.as_str()));
            pieces.insert(&slot.id, of_slot);
        }
        if scope.filtered && pieces.values().all(Vec::is_empty) {
            continue;
        }
        if let Some(at) = silent_since {
            if worker.state == WorkerState::Died && at >= window.range.start {
                died.push((worker, at));
            }
        }
        let rounds = service.remove(&Some(worker.id.as_str()));
        groups.push(group(
            &look,
            worker,
            silent_since,
            pieces,
            rounds,
            &mut places,
        ));
    }

    let mut runs: Vec<RunRow> = selected
        .map(|run| run_row(&look, run, places.row()))
        .into_iter()
        .collect();
    let mut more_runs = 0;
    if scope.filtered {
        let waiting = window
            .runs
            .iter()
            .filter(|run| !on_a_worker.contains(run.id.as_str()))
            .filter(|run| scope.selected != Some(run.id.as_str()));
        for run in waiting {
            if runs.len() < MAX_RUN_ROWS {
                let row = places.row();
                places.run(&run.id, row);
                runs.push(run_row(&look, run, row));
            } else {
                more_runs += 1;
            }
        }
    }
    let other_service = if scope.filtered {
        Vec::new()
    } else {
        service_marks(window, service.into_values().flatten().collect())
    };
    let paths = path::paths(window, scope, &places);
    Timeline {
        ticks: ticks(&window.range),
        marks: events::marks(window, &died),
        emitted: events::emitted(window, scope),
        callers: paths.callers(window),
        legend: legend(window, &paths),
        paths,
        runs,
        more_runs,
        groups,
        other_service,
    }
}

/// What the page lets you hide: the statuses, and bars that have a look of their own.
fn legend(window: &RunWindow, paths: &Paths) -> Vec<Used> {
    let range = &window.range;
    let bars = [
        (Outcome::CutOff, "Cut off", "s-cut"),
        (Outcome::Suspended, "Goes on later", "s-paus"),
    ];
    let bars = bars.into_iter().filter_map(|(outcome, word, class)| {
        let has_one = |run: &&Run| {
            run.segments.iter().any(|segment| {
                segment.activity == Activity::Runs(outcome)
                    && segment.place(range.start, range.end).is_some()
            })
        };
        let runs = window.runs.iter().filter(has_one).count();
        (runs > 0).then_some(Used { word, class, runs })
    });
    paths.used.iter().cloned().chain(bars).collect()
}

/// When a worker that does not answer was last seen, if that is known.
fn silent_since(window: &RunWindow, worker: &Worker) -> Option<DateTime<Utc>> {
    let at = match worker.state {
        WorkerState::Died => worker.last_seen.or_else(|| {
            // Its record is gone, but its runs say when they were cut off.
            cut_off(window, worker)
                .filter_map(|(run, index)| Some(run.segments.get(index)?.end))
                .max()
        }),
        WorkerState::Silent => worker.last_seen,
        WorkerState::Answers | WorkerState::Unknown => None,
    }?;
    (at < window.range.end).then_some(at)
}

/// The runs a dead worker had, with the place of the stretch that was cut off.
fn cut_off<'a>(
    window: &'a RunWindow,
    worker: &'a Worker,
) -> impl Iterator<Item = (&'a Run, usize)> + 'a {
    window.runs.iter().filter_map(move |run| {
        let index = run.segments.iter().rposition(|segment| {
            segment.activity == Activity::Runs(Outcome::CutOff)
                && segment
                    .slot
                    .as_deref()
                    .is_some_and(|slot| worker.slots.iter().any(|own| own.id == slot))
        })?;
        Some((run, index))
    })
}

fn group<'a>(
    look: &Look<'_>,
    worker: &'a Worker,
    silent_since: Option<DateTime<Utc>>,
    mut pieces: HashMap<&str, Vec<Piece<'a>>>,
    rounds: Option<Vec<&AtomicServiceExecution>>,
    places: &mut Places<'a>,
) -> Group {
    let window = look.window;
    let range = &window.range;
    let started = pieces
        .values()
        .flatten()
        .filter(|piece| matches!(piece.segment.activity, Activity::Runs(_)))
        .count();
    let position = silent_since.map(|at| words::position(at, range.start, range.end));
    let cross = position.filter(|_| {
        worker.state == WorkerState::Died && silent_since.is_some_and(|at| at >= range.start)
    });

    let (own, lent): (Vec<&Slot>, Vec<&Slot>) = worker.slots.iter().partition(|slot| !slot.lent);
    let head = places.row();
    places.worker(&worker.id, head);
    let mut rows = Vec::new();
    if own.len() <= MAX_SLOT_ROWS {
        for slot in &own {
            let row = places.row();
            places.slot(&slot.id, row);
            rows.push(SlotRow {
                row,
                id: slot.id.clone(),
                short: words::id(&slot.id),
                words: String::new(),
                bars: look.bars(&take(&mut pieces, &[*slot])),
                cross,
            });
        }
    } else {
        let lanes = pack(take(&mut pieces, &own));
        let count = lanes.len();
        rows.extend(lanes.iter().enumerate().map(|(index, lane)| SlotRow {
            row: lane_row(places, lane),
            id: String::new(),
            short: String::new(),
            words: if index == 0 {
                format!("{} slots, at most {count} at once", own.len())
            } else {
                "slot".to_owned()
            },
            bars: look.bars(lane),
            cross,
        }));
    }
    // Which of the lent slots it was says nothing, so they share rows.
    for (index, lane) in pack(take(&mut pieces, &lent)).iter().enumerate() {
        let words = if index == 0 {
            "lent slots"
        } else {
            "lent slot"
        };
        rows.push(SlotRow {
            row: lane_row(places, lane),
            id: String::new(),
            short: String::new(),
            words: words.to_owned(),
            bars: look.bars(lane),
            cross: None,
        });
    }

    let slots = words::count(worker.own_slots(), "slot", "slots");
    let runs = words::count(started, "run", "runs");
    let about = if worker.language.is_empty() {
        format!("{slots}, {runs}")
    } else {
        format!("{}, {slots}, {runs}", worker.language)
    };
    let (state, state_class) = match worker.state {
        WorkerState::Answers => ("answers", "s-done"),
        WorkerState::Died => ("no sign of life", "s-fail"),
        WorkerState::Silent => ("no sign of life", "s-off"),
        WorkerState::Unknown => ("its record is gone", "s-off"),
    };
    Group {
        row: head,
        id: worker.id.clone(),
        name: worker.name(),
        state,
        state_class,
        language: worker.language.clone(),
        slots,
        runs,
        about,
        story: silent_since
            .zip(position)
            .map(|(at, left)| story(look, worker, at, left)),
        hatched_from: position,
        service: rounds.map_or_else(Vec::new, |rounds| service_marks(window, rounds)),
        rows,
    }
}

fn take<'a>(pieces: &mut HashMap<&str, Vec<Piece<'a>>>, slots: &[&Slot]) -> Vec<Piece<'a>> {
    slots
        .iter()
        .filter_map(|slot| pieces.remove(slot.id.as_str()))
        .flatten()
        .collect()
}

/// The number of a row that several slots share.
fn lane_row<'a>(places: &mut Places<'a>, lane: &[Piece<'a>]) -> usize {
    let row = places.row();
    for piece in lane {
        if let Some(slot) = &piece.segment.slot {
            places.stretch(slot, piece.segment.start, piece.segment.end, row);
        }
    }
    row
}

/// Stretches that may overlap, on as few rows as they need.
fn pack(mut pieces: Vec<Piece<'_>>) -> Vec<Vec<Piece<'_>>> {
    pieces.sort_by_key(|a| a.segment.start);
    let mut lanes: Vec<Vec<Piece<'_>>> = Vec::new();
    for piece in pieces {
        let free = lanes.iter_mut().find(|lane| {
            lane.last()
                .is_none_or(|last| last.segment.end <= piece.segment.start)
        });
        match free {
            Some(lane) => lane.push(piece),
            None => lanes.push(vec![piece]),
        }
    }
    lanes
}

fn story(look: &Look<'_>, worker: &Worker, at: DateTime<Utc>, left: f64) -> Story {
    let window = look.window;
    let mut text = format!(
        "last sign of life {} UTC",
        words::clock_ms(at, window.as_of())
    );
    if worker.state == WorkerState::Died {
        text = format!(
            "{text}, counted as dead after {}",
            words::duration(look.scope.dead_after as f64)
        );
        // With a filter, the runs that are not shown are not known here.
        if !look.scope.filtered {
            text.push_str(&fate(window, worker));
        }
    } else {
        text.push_str(", it had nothing to do");
    }
    let turn = left > 50.0;
    Story {
        text,
        at: if turn { 100.0 - left } else { left },
        turn,
    }
}

/// `; its 4 runs went on at other workers`.
fn fate(window: &RunWindow, worker: &Worker) -> String {
    let (mut went_on, mut waits, mut ended, mut unnoticed) = (0, 0, 0, 0);
    for (run, index) in cut_off(window, worker) {
        let mut later = run.segments.iter().skip(index + 1);
        if later.any(|segment| matches!(segment.activity, Activity::Runs(_) | Activity::Taken)) {
            went_on += 1;
        } else {
            match run.state {
                RunState::Waiting(_) => waits += 1,
                RunState::Running => unnoticed += 1,
                RunState::Failed | RunState::Done | RunState::Cancelled | RunState::Refused => {
                    ended += 1;
                }
            }
        }
    }
    let all = went_on + waits + ended + unnoticed;
    let whole = match (all, went_on, waits, ended, unnoticed) {
        (0, ..) => return String::new(),
        (1, 1, ..) => "its run went on at another worker",
        (1, _, 1, ..) => "its run waits to start again",
        (1, _, _, 1, _) => "its run ended without another try",
        (1, ..) => "its run is not taken back yet",
        _ => "",
    };
    if !whole.is_empty() {
        return format!("; {whole}");
    }
    let parts: Vec<String> = [
        (went_on, "went on at other workers"),
        (waits, "wait to start again"),
        (ended, "ended without another try"),
        (unnoticed, "are not taken back yet"),
    ]
    .into_iter()
    .filter(|(count, _)| *count > 0)
    .map(|(count, words)| {
        if count == all {
            words.to_owned()
        } else {
            format!("{count} {words}")
        }
    })
    .collect();
    if parts.len() == 1 {
        format!("; its {all} runs {}", parts.join(""))
    } else {
        format!("; of its {all} runs {}", parts.join(", "))
    }
}

fn run_row(look: &Look<'_>, run: &Run, row: usize) -> RunRow {
    let bars = (0..run.segments.len())
        .filter_map(|index| Piece::new(run, index, &look.window.range))
        .take(MAX_STRETCHES)
        .map(|piece| look.one(&piece))
        .collect();
    RunRow {
        row,
        id: run.id.clone(),
        short: words::id(&run.id),
        task: run.task().to_owned(),
        task_id: run.task_id().to_owned(),
        selected: look.scope.selected == Some(run.id.as_str()),
        state: run.state.word(),
        state_class: run.state.class(),
        bars,
    }
}

/// Rounds as marks; the ones that would touch become one.
fn service_marks(window: &RunWindow, mut rounds: Vec<&AtomicServiceExecution>) -> Vec<ServiceMark> {
    let range = &window.range;
    let now = window.as_of();
    rounds.sort_by_key(|a| a.start);
    let mut clusters: Vec<(f64, f64, Vec<&AtomicServiceExecution>)> = Vec::new();
    for round in rounds {
        let left = words::position(round.start, range.start, range.end);
        let right = words::position(round.end, range.start, range.end).max(left + px(3.0));
        match clusters.last_mut() {
            Some((_, end, rounds)) if left - *end < px(3.0) => {
                *end = end.max(right);
                rounds.push(round);
            }
            _ => clusters.push((left, right, vec![round])),
        }
    }
    clusters
        .into_iter()
        .filter_map(|(left, right, rounds)| {
            let first = rounds.first()?;
            let end = rounds.iter().map(|round| round.end).max()?;
            let (href, what) = if rounds.len() == 1 {
                let link = MonitoringLink::new(MonitoringDestination::AtomicExecution {
                    runner_id: first.runner_id.clone(),
                    start: first.start,
                    end: first.end,
                });
                let took = words::duration(first.duration_secs());
                (link.href(), format!("Atomic service, {took}"))
            } else {
                let what = format!("{} rounds of the atomic service", rounds.len());
                ("/atomic-service".to_owned(), what)
            };
            let width = right - left;
            Some(ServiceMark {
                left: left.min(100.0 - width).max(0.0),
                width,
                href,
                title: format!(
                    "{what}\n{} to {} UTC",
                    words::clock_ms(first.start, now),
                    words::clock_ms(end, now)
                ),
            })
        })
        .collect()
}

pub(crate) fn ticks(range: &TimeRange) -> Vec<Tick> {
    let span = range.end - range.start;
    let mut at: Vec<(DateTime<Utc>, String)> = words::ticks(range.start, range.end, 8)
        .into_iter()
        .map(|at| (at, words::tick_label(at, span)))
        .collect();
    if at.len() < 3 {
        // Too short for whole seconds.
        at = (1..=5)
            .map(|index| range.start + span * index / 6)
            .map(|at| (at, at.format("%H:%M:%S%.3f").to_string()))
            .collect();
    }
    at.into_iter()
        .map(|(at, label)| {
            let left = words::position(at, range.start, range.end);
            Tick {
                left,
                label,
                class: if left < 4.0 {
                    "first"
                } else if left > 96.0 {
                    "last"
                } else {
                    ""
                },
            }
        })
        .collect()
}

/// The range one step closer or wider; `None` when there is no such step. A range
/// that ends now goes on ending now.
pub fn zoom(range: &TimeRange, wider: bool, now: DateTime<Utc>) -> Option<TimeRange> {
    let preset = range.preset.as_deref();
    if let Some(index) = PRESETS.iter().position(|(value, _)| Some(*value) == preset) {
        let next = if wider {
            Some(index + 1)
        } else {
            index.checked_sub(1)
        };
        return match next.and_then(|next| PRESETS.get(next)) {
            Some((value, _)) => Some(TimeRange {
                preset: Some((*value).to_owned()),
                ..range.clone()
            }),
            None if wider => None,
            None => Some(TimeRange::fixed(
                range.end - (range.end - range.start) / 2,
                range.end,
            )),
        };
    }
    let span = range.end - range.start;
    if wider {
        let end = (range.end + span / 2).min(now).max(range.end);
        Some(TimeRange::fixed(range.start - span / 2, end))
    } else if span > Duration::milliseconds(20) {
        Some(TimeRange::fixed(
            range.start + span / 4,
            range.end - span / 4,
        ))
    } else {
        None
    }
}
