//! The status changes of the runs as points, and the lines that join them.
//!
//! The server says in which row and at which moment a point lies. The browser draws
//! them over the rows (`static/js/timeline.js`), because only it knows how high and
//! wide the rows are.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatus as S;
use serde::Serialize;

use super::Scope;
use crate::runs::{words, Run, RunWindow};

/// The rows that every page has; the others are numbered after them.
pub(super) const EVENTS_ROW: usize = 0;
pub(super) const CALLERS_ROW: usize = 1;
pub(super) const FIRST_ROW: usize = 2;

/// Runs with points on one page. The newest are kept.
const MAX_RUNS: usize = 2_000;

/// Every status, in the order of the legend. A point names one by its place here.
const STATUSES: [S; 14] = [
    S::Registered,
    S::Pending,
    S::Running,
    S::Success,
    S::Failed,
    S::Retry,
    S::Rerouted,
    S::ConcurrencyControlled,
    S::ConcurrencyControlledFinal,
    S::Paused,
    S::PendingRecovery,
    S::RunningRecovery,
    S::Killed,
    S::Cancelled,
];

/// Row, milliseconds since 1970, and the place of the status in `statuses`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Point(pub usize, pub i64, pub usize);

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RunPath {
    pub id: String,
    /// The place of its task in `tasks`.
    pub task: usize,
    /// The place of its parent in `runs`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<usize>,
    pub points: Vec<Point>,
}

/// One end of a line that is not between two points of the same run.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct End {
    pub row: usize,
    pub at: i64,
    /// The place of the run in `runs`; an event has none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run: Option<usize>,
}

/// What led to what: a run emitted an event, an event or a run triggered a run.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Link {
    /// The id of the event at one of its ends.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    /// `emits`, `event` or `trigger`.
    pub kind: &'static str,
    pub from: End,
    pub to: End,
}

/// One entry of the legend: a status that occurs in the range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Used {
    pub word: &'static str,
    pub class: &'static str,
    /// How many runs had it.
    pub runs: usize,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Paths {
    /// Word and class of each status.
    pub statuses: Vec<(&'static str, &'static str)>,
    pub tasks: Vec<String>,
    pub runs: Vec<RunPath>,
    pub links: Vec<Link>,
    /// The statuses that occur, for the legend.
    #[serde(skip)]
    pub used: Vec<Used>,
    /// Older runs without points.
    #[serde(skip)]
    pub left_out: usize,
}

impl Paths {
    /// The text of a `<script type="application/json">`. A name in it must not end it.
    pub fn json(&self) -> String {
        serde_json::to_string(self)
            .unwrap_or_else(|_| "{}".to_owned())
            .replace('<', "\\u003c")
    }

    /// How many runs came from outside the rows of the workers.
    pub fn callers(&self, window: &RunWindow) -> usize {
        let start = window.range.start.timestamp_millis();
        let from_outside = |point: &Point| point.0 == CALLERS_ROW && point.1 >= start;
        self.runs
            .iter()
            .filter(|run| run.points.iter().any(from_outside))
            .count()
    }

    /// Whether there is a line of this kind.
    pub fn has(&self, kind: &str) -> bool {
        self.links.iter().any(|link| link.kind == kind)
    }
}

/// From, to, and the row it has in between.
type Stretch = (DateTime<Utc>, DateTime<Utc>, usize);

/// Which row stands for a slot at a moment.
#[derive(Default)]
pub(super) struct Places<'a> {
    slots: HashMap<&'a str, Vec<Stretch>>,
    /// The rows of the worker processes themselves.
    workers: HashMap<&'a str, usize>,
    /// Runs with a row of their own that no worker had.
    runs: HashMap<&'a str, usize>,
    next: usize,
}

impl<'a> Places<'a> {
    pub fn new() -> Self {
        Self {
            next: FIRST_ROW,
            ..Self::default()
        }
    }

    /// The number of a new row.
    pub fn row(&mut self) -> usize {
        self.next += 1;
        self.next - 1
    }

    pub fn slot(&mut self, slot: &'a str, row: usize) {
        self.stretch(
            slot,
            DateTime::<Utc>::MIN_UTC,
            DateTime::<Utc>::MAX_UTC,
            row,
        );
    }

    /// Rows that several slots share: the slot has this row for one stretch.
    pub fn stretch(&mut self, slot: &'a str, start: DateTime<Utc>, end: DateTime<Utc>, row: usize) {
        self.slots.entry(slot).or_default().push((start, end, row));
    }

    pub fn worker(&mut self, worker: &'a str, row: usize) {
        self.workers.insert(worker, row);
    }

    pub fn run(&mut self, run: &'a str, row: usize) {
        self.runs.insert(run, row);
    }

    /// The row of a slot or of a worker process.
    fn of(&self, runner: &str, at: DateTime<Utc>) -> Option<usize> {
        let nearest = self.slots.get(runner).and_then(|stretches| {
            stretches
                .iter()
                .min_by_key(|(start, end, _)| {
                    if at < *start {
                        *start - at
                    } else if at > *end {
                        at - *end
                    } else {
                        chrono::Duration::zero()
                    }
                })
                .map(|(_, _, row)| *row)
        });
        nearest.or_else(|| self.workers.get(runner).copied())
    }

    /// The row of the slot that ran `run` at that moment.
    fn while_running(&self, run: &Run, at: DateTime<Utc>) -> Option<usize> {
        let segment = run
            .segments
            .iter()
            .rfind(|segment| segment.slot.is_some() && segment.start <= at)?;
        self.of(segment.slot.as_deref()?, at)
    }

    /// Where a status change happened. `before` is the row of the one before it.
    fn of_entry(
        &self,
        entry: &InvocationHistory,
        parent: Option<&Run>,
        before: Option<usize>,
    ) -> usize {
        let record = &entry.status_record;
        let at = record.timestamp;
        if record.status == S::Registered {
            // A child begins on the bar of its parent.
            if let Some(row) = parent.and_then(|parent| self.while_running(parent, at)) {
                return row;
            }
        }
        [&record.runner_id, &entry.runner_id]
            .into_iter()
            .flatten()
            .find_map(|runner| self.of(runner.as_str(), at))
            .or(before)
            .unwrap_or(CALLERS_ROW)
    }
}

fn point(run: &RunPath, index: usize, at: Option<i64>) -> Option<End> {
    let point = match at {
        // The last thing it did until then.
        Some(at) => run.points.iter().rev().find(|point| point.1 <= at),
        None => None,
    }
    .or_else(|| run.points.first())?;
    Some(End {
        row: point.0,
        at: point.1,
        run: Some(index),
    })
}

pub(super) fn paths(window: &RunWindow, scope: &Scope<'_>, places: &Places<'_>) -> Paths {
    let left_out = window.runs.len().saturating_sub(MAX_RUNS);
    let shown: Vec<&Run> = window
        .runs
        .iter()
        .enumerate()
        .filter(|(index, run)| *index >= left_out || scope.selected == Some(run.id.as_str()))
        .map(|(_, run)| run)
        .collect();
    let at: HashMap<&str, usize> = shown
        .iter()
        .enumerate()
        .map(|(index, run)| (run.id.as_str(), index))
        .collect();
    let mut tasks: Vec<String> = Vec::new();
    let mut task_at: HashMap<&str, usize> = HashMap::new();
    let mut counts = [0_usize; STATUSES.len()];
    let runs: Vec<RunPath> = shown
        .iter()
        .map(|run| {
            let task = *task_at.entry(run.task()).or_insert_with(|| {
                tasks.push(run.task().to_owned());
                tasks.len() - 1
            });
            let parent = run.identity.parent.as_deref();
            let parent_run = parent.and_then(|parent| window.run(parent));
            let own_row = places.runs.get(run.id.as_str()).copied();
            let mut before = None;
            let mut had = [false; STATUSES.len()];
            let points = run
                .history
                .iter()
                .filter_map(|entry| {
                    let status = STATUSES
                        .iter()
                        .position(|status| *status == entry.status_record.status)?;
                    let time = entry.status_record.timestamp;
                    if time >= window.range.start && time <= window.range.end {
                        if let Some(had) = had.get_mut(status) {
                            *had = true;
                        }
                    }
                    let row = own_row.unwrap_or_else(|| places.of_entry(entry, parent_run, before));
                    before = Some(row);
                    Some(Point(row, time.timestamp_millis(), status))
                })
                .collect();
            for (count, had) in counts.iter_mut().zip(had) {
                *count += usize::from(had);
            }
            RunPath {
                id: run.id.clone(),
                task,
                parent: parent.and_then(|parent| at.get(parent)).copied(),
                points,
            }
        })
        .collect();

    let end_of = |id: &str, moment: Option<DateTime<Utc>>| {
        let index = *at.get(id)?;
        point(
            runs.get(index)?,
            index,
            moment.map(|moment| moment.timestamp_millis()),
        )
    };
    let mut links = Vec::new();
    let mut events: HashMap<&str, End> = HashMap::new();
    for event in scope.events {
        if event.timestamp < window.range.start || event.timestamp > window.range.end {
            continue;
        }
        let mark = End {
            row: EVENTS_ROW,
            at: event.timestamp.timestamp_millis(),
            run: None,
        };
        events.insert(&event.event_id, mark);
        let emitter = event.emitted_by_invocation_id.as_ref();
        if let Some(from) = emitter.and_then(|id| end_of(id.as_str(), Some(event.timestamp))) {
            // It leaves the bar of the run at the moment of the event.
            let from = End {
                at: mark.at,
                ..from
            };
            links.push(Link {
                event: Some(event.event_id.clone()),
                kind: "emits",
                from,
                to: mark,
            });
        }
    }
    for fired in scope.trigger_runs {
        let run = fired
            .triggered_invocation_id
            .as_ref()
            .or(fired.planned_invocation_id.as_ref());
        let Some(to) = run.and_then(|run| end_of(run.as_str(), None)) else {
            continue;
        };
        for cause in &fired.participants {
            let source = cause.source_invocation_id.as_ref();
            let event = cause
                .event_id
                .as_deref()
                .and_then(|id| Some((id, *events.get(id)?)));
            if let Some((id, from)) = event {
                links.push(Link {
                    event: Some(id.to_owned()),
                    kind: "event",
                    from,
                    to,
                });
            } else if let Some(from) =
                source.and_then(|id| end_of(id.as_str(), Some(fired.claimed_at)))
            {
                links.push(Link {
                    event: None,
                    kind: "trigger",
                    from,
                    to,
                });
            }
        }
    }
    let statuses = STATUSES.map(|status| (words::status(status), words::status_class(status)));
    Paths {
        used: statuses
            .iter()
            .zip(counts)
            .filter(|(_, runs)| *runs > 0)
            .map(|(&(word, class), runs)| Used { word, class, runs })
            .collect(),
        statuses: statuses.to_vec(),
        tasks,
        left_out: window.runs.len() - runs.len(),
        runs,
        links,
    }
}
