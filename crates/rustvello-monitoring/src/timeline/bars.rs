//! Stretches of runs as bars on one track.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use rustvello_core::history_note::HistoryNote;
use rustvello_proto::status::InvocationStatus;

use super::Scope;
use crate::runs::{history_note, words, Activity, Outcome, Run, RunWindow, Segment, TimeRange};

/// Width the layout assumes for a track. The browser may make it wider or
/// narrower: the bars are placed in percent, only "too close to tell apart" and
/// "wide enough for a name" are decided with it. `static/js/timeline.js` decides the
/// names again for the real width, and writes a name beside its bar where it can.
const TRACK_PX: f64 = 1_100.0;
/// A bar is never drawn narrower.
const MIN_PX: f64 = 2.0;
/// Bars narrower than this may join their neighbours.
const SMALL_PX: f64 = 3.0;
/// Small bars closer than this join.
const GAP_PX: f64 = 1.5;
/// Width of a character of a name, and of the room around it. The room at the left
/// is for the point where the run starts.
const CHAR_PX: f64 = 6.3;
const ROOM_PX: f64 = 16.0;
/// Characters of an error in the tip.
const MAX_ERROR: usize = 160;

/// Pixels of the assumed track as percent.
pub(super) fn px(pixels: f64) -> f64 {
    pixels * 100.0 / TRACK_PX
}

/// Whether a name fits in a bar of this width, in percent of the assumed track.
pub(super) fn holds(width: f64, name: &str) -> bool {
    width >= px(name.chars().count() as f64 * CHAR_PX + ROOM_PX)
}

/// A place on a track as CSS, in percent.
pub(super) fn place(left: f64, width: f64) -> String {
    format!("left:{left:.3}%;width:{width:.3}%")
}

/// One bar: one stretch of a run, or many short ones together.
#[derive(Debug, Clone)]
pub struct Bar {
    pub left: f64,
    pub width: f64,
    pub class: String,
    pub href: String,
    /// The tip, one fact per line.
    pub title: String,
    /// The name in the bar; empty when it does not fit.
    pub text: String,
    /// Run and task; empty for many runs together.
    pub run: String,
    pub task: String,
    pub state: &'static str,
    /// Whether the Tab key stops at it.
    pub reachable: bool,
}

impl Bar {
    pub fn style(&self) -> String {
        place(self.left, self.width)
    }
}

/// A stretch that lies in the range, with its place in percent.
#[derive(Clone, Copy)]
pub(super) struct Piece<'a> {
    pub run: &'a Run,
    pub segment: &'a Segment,
    pub left: f64,
    pub width: f64,
}

impl<'a> Piece<'a> {
    /// `None` outside the range, and for the moment between "taken" and "started"
    /// when nobody could see it.
    pub fn new(run: &'a Run, index: usize, range: &TimeRange) -> Option<Self> {
        let segment = run.segments.get(index)?;
        let (left, width) = segment.place(range.start, range.end)?;
        let starts_next = run
            .segments
            .get(index + 1)
            .is_some_and(|next| matches!(next.activity, Activity::Runs(_)));
        if segment.activity == Activity::Taken && starts_next && width < px(SMALL_PX) {
            return None;
        }
        Some(Self {
            run,
            segment,
            left,
            width,
        })
    }
}

/// What the bars of one page share.
pub(super) struct Look<'a> {
    pub window: &'a RunWindow,
    pub scope: &'a Scope<'a>,
    /// The parent of the selected run.
    pub parent: Option<&'a str>,
}

impl Look<'_> {
    fn is_marked(&self, run: &Run) -> bool {
        let id = Some(run.id.as_str());
        id == self.scope.selected || id == self.parent
    }

    /// The bars of one row. `pieces` are in the order of their start.
    pub fn bars(&self, pieces: &[Piece<'_>]) -> Vec<Bar> {
        let mut bars = Vec::new();
        let mut together: Vec<Piece<'_>> = Vec::new();
        let mut right = f64::NEG_INFINITY;
        for piece in pieces {
            let small = piece.width < px(SMALL_PX) && !self.is_marked(piece.run);
            if !small || piece.left - right >= px(GAP_PX) {
                self.close(&mut together, &mut bars);
            }
            if small {
                together.push(*piece);
                right = piece.left + piece.width.max(px(MIN_PX));
            } else {
                bars.push(self.one(piece));
                right = f64::NEG_INFINITY;
            }
        }
        self.close(&mut together, &mut bars);
        bars
    }

    fn close(&self, together: &mut Vec<Piece<'_>>, bars: &mut Vec<Bar>) {
        match together.as_slice() {
            [] => return,
            [piece] => bars.push(self.one(piece)),
            pieces => bars.push(self.many(pieces)),
        }
        together.clear();
    }

    /// The bar of one stretch.
    pub fn one(&self, piece: &Piece<'_>) -> Bar {
        let (run, segment) = (piece.run, piece.segment);
        let mut class = segment.class().to_owned();
        match &segment.activity {
            Activity::Runs(Outcome::WillRetry) => class.push_str(" again"),
            Activity::Runs(Outcome::Suspended) => class.push_str(" goes-on"),
            _ => {}
        }
        let id = Some(run.id.as_str());
        if id == self.scope.selected {
            class.push_str(" sel");
        } else if id == self.parent {
            class.push_str(" par");
        }
        let width = piece.width.max(px(MIN_PX));
        Bar {
            left: piece.left.min(100.0 - width),
            width,
            class,
            href: format!("/invocations/{}", run.id),
            title: self.tip(run, segment),
            text: if holds(piece.width, run.task()) {
                run.task().to_owned()
            } else {
                String::new()
            },
            run: run.id.clone(),
            task: run.task_id().to_owned(),
            state: word(&segment.activity),
            reachable: self.scope.all_reachable || self.is_marked(run),
        }
    }

    /// Many short ones as one bar that zooms in. It has the colour of most of them;
    /// a failure among them is marked, never hidden.
    fn many(&self, pieces: &[Piece<'_>]) -> Bar {
        let mut classes: HashMap<&'static str, usize> = HashMap::new();
        let mut tasks: HashMap<&str, usize> = HashMap::new();
        let mut runs: HashSet<&str> = HashSet::new();
        let mut failed: HashSet<&str> = HashSet::new();
        let (mut left, mut right) = (f64::MAX, f64::MIN);
        let mut start = DateTime::<Utc>::MAX_UTC;
        let mut end = DateTime::<Utc>::MIN_UTC;
        for piece in pieces {
            *classes.entry(piece.segment.class()).or_default() += 1;
            if runs.insert(&piece.run.id) {
                *tasks.entry(piece.run.task()).or_default() += 1;
            }
            if piece.segment.activity == Activity::Runs(Outcome::Failed) {
                failed.insert(&piece.run.id);
            }
            left = left.min(piece.left);
            right = right.max(piece.left + piece.width);
            start = start.min(piece.segment.start);
            end = end.max(piece.segment.end);
        }
        let class = classes
            .into_iter()
            .max_by(|a, b| a.1.cmp(&b.1).then(b.0.cmp(a.0)))
            .map_or("b-off", |(class, _)| class);
        let mut tasks: Vec<(&str, usize)> = tasks.into_iter().collect();
        tasks.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        let more = tasks.len().saturating_sub(3);
        let mut names: Vec<String> = tasks
            .iter()
            .take(3)
            .map(|(task, count)| format!("{task} {count}"))
            .collect();
        if more > 0 {
            names.push(words::count(more, "more task", "more tasks"));
        }
        let mut head = words::count(runs.len(), "short run", "short runs");
        if !failed.is_empty() {
            head = format!("{head}, {} failed", failed.len());
        }
        let now = self.window.as_of();
        let width = (right - left).max(px(MIN_PX));
        Bar {
            left: left.min(100.0 - width),
            width,
            class: if failed.is_empty() || class == "b-fail" {
                format!("{class} many")
            } else {
                format!("{class} many has-fail")
            },
            href: self.scope.link(&zoom_to(start, end)),
            title: format!(
                "{head}\n{}\n{} to {} UTC\nClick to zoom in",
                names.join(", "),
                words::clock_ms(start, now),
                words::clock_ms(end, now),
            ),
            text: String::new(),
            run: String::new(),
            task: String::new(),
            state: "Many",
            reachable: self.scope.all_reachable,
        }
    }

    fn tip(&self, run: &Run, segment: &Segment) -> String {
        let now = self.window.as_of();
        let what = match &segment.activity {
            Activity::Waits(reason) => {
                format!("Waiting: {}, {}", reason.kind(), reason.what(run.task_id()))
            }
            activity => word(activity).to_owned(),
        };
        // An open stretch ends at the end of the window, which is no end.
        let open = segment.end >= now && !run.state.is_final();
        let mut lines = vec![
            run.task().to_owned(),
            format!(
                "{what}, {}{}",
                words::duration(segment.seconds()),
                if open { " so far" } else { "" }
            ),
        ];
        let start = words::clock_ms(segment.start, now);
        lines.push(if open {
            format!("since {start} UTC")
        } else {
            format!("{start} to {} UTC", words::clock_ms(segment.end, now))
        });
        if let Some(slot) = &segment.slot {
            let worker = self
                .window
                .worker_of_slot(slot)
                .map_or_else(|| words::id(slot), crate::runs::Worker::name);
            lines.push(format!("worker {worker}"));
        }
        lines.extend(error_of(run, segment));
        lines.join("\n")
    }
}

/// The first line of the error that ended a stretch, when its history tells it. The
/// whole error is in the panel of the run.
fn error_of(run: &Run, segment: &Segment) -> Option<String> {
    if !matches!(
        segment.activity,
        Activity::Runs(Outcome::Failed | Outcome::WillRetry)
    ) {
        return None;
    }
    let entry = run.history.iter().rev().find(|entry| {
        let record = &entry.status_record;
        record.timestamp == segment.end
            && matches!(
                record.status,
                InvocationStatus::Failed | InvocationStatus::Retry
            )
    })?;
    let error = match history_note(entry) {
        Some(HistoryNote::NextAttempt { error, .. }) => error?,
        Some(_) => return None,
        None => entry.message.clone()?,
    };
    let line = error.lines().map(str::trim).find(|line| !line.is_empty())?;
    if line.chars().count() <= MAX_ERROR {
        return Some(line.to_owned());
    }
    let cut: String = line.chars().take(MAX_ERROR).collect();
    Some(format!("{cut}…"))
}

/// `start..end` with a little room around it.
pub(super) fn zoom_to(start: DateTime<Utc>, end: DateTime<Utc>) -> TimeRange {
    let window = crate::navigation::TimeWindow::fit_default(start, end);
    TimeRange::fixed(window.start, window.end)
}

fn word(activity: &Activity) -> &'static str {
    match activity {
        Activity::Waits(_) => "Waiting",
        Activity::Taken => "Pending",
        Activity::Silent => "No sign of life",
        Activity::Runs(outcome) => match outcome {
            Outcome::StillRuns => "Running",
            Outcome::Done => "Success",
            Outcome::Failed => "Failed",
            Outcome::WillRetry => "Failed, retry follows",
            Outcome::Suspended => "Sleeps or waits, goes on later",
            Outcome::CutOff => "Cut off, its worker died",
            Outcome::Cancelled => "Cancelled",
        },
    }
}
