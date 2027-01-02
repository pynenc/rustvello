//! A run as its life: segments of waiting and running, with the reason.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustvello_core::history_note::HistoryNote;
use rustvello_core::rate::RateWait;
use rustvello_proto::config::DEFAULT_QUEUE;
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::status::InvocationStatus;

use super::range::TimeRange;
use super::words::{self, seconds_between};

/// What never changes about a run.
#[derive(Debug, Clone)]
pub struct RunIdentity {
    pub task_id: String,
    pub call_id: String,
    pub parent: Option<String>,
    /// Id and task of the workflow it belongs to.
    pub workflow: Option<(String, String)>,
}

impl RunIdentity {
    pub fn of(stored: &InvocationDTO) -> Self {
        Self {
            task_id: stored.task_id.to_string(),
            call_id: stored.call_id.to_string(),
            parent: stored
                .parent_invocation_id
                .as_ref()
                .map(ToString::to_string),
            workflow: stored.workflow.as_ref().map(|workflow| {
                (
                    workflow.workflow_id.to_string(),
                    workflow.workflow_type.to_string(),
                )
            }),
        }
    }
}

/// Why a run does not run.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WaitReason {
    /// In a queue: no slot was free, or no worker reads the queue.
    Queue(String),
    /// In the line of its rate limit. The key is empty when the limit is for the
    /// whole task, `None` when the history does not say.
    RateLimit(Option<String>),
    /// For a place under its concurrency limit.
    Place,
    Sleep(String),
    Signal(String),
    /// The pause before the next attempt.
    NextAttempt,
}

impl WaitReason {
    /// The word for the kind of reason: a row of the timeline and of the overview.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Queue(_) => "Queue",
            Self::RateLimit(_) => "Rate limit",
            Self::Place => "Place",
            Self::Sleep(_) => "Sleep",
            Self::Signal(_) => "Signal",
            Self::NextAttempt => "Next attempt",
        }
    }

    /// What it waits for, for a run of `task_id`: `media`, `sync_orders, customer 42`.
    pub fn what(&self, task_id: &str) -> String {
        let task = words::task(task_id);
        match self {
            Self::Queue(queue) => queue.clone(),
            Self::RateLimit(Some(key)) if !key.is_empty() => format!("{task}, {key}"),
            Self::RateLimit(_) | Self::Place | Self::NextAttempt => task.to_owned(),
            Self::Sleep(name) | Self::Signal(name) => format!("{task}, {name}"),
        }
    }
}

/// How an attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    StillRuns,
    Done,
    Failed,
    /// It failed and another attempt follows.
    WillRetry,
    /// A workflow gave its slot back to sleep or to wait for a signal.
    Suspended,
    /// Its worker died.
    CutOff,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Activity {
    Waits(WaitReason),
    /// A worker has it and starts it in a moment.
    Taken,
    Runs(Outcome),
    /// Its worker was dead and nobody had noticed yet.
    Silent,
}

/// One stretch of a run's life.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    pub activity: Activity,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    /// The slot (runner id) that had the run; `None` while it waited.
    pub slot: Option<String>,
}

impl Segment {
    pub fn seconds(&self) -> f64 {
        seconds_between(self.start, self.end)
    }

    /// The CSS class of its bar: `b-wait`, `b-taken`, `b-run`, `b-done`, `b-part`,
    /// `b-fail`, `b-cut`, `b-silent`, `b-off`. A finished stretch of a run that will go on is
    /// light, the last one has the colour of the result.
    pub fn class(&self) -> &'static str {
        match &self.activity {
            Activity::Waits(_) => "b-wait",
            Activity::Taken => "b-taken",
            Activity::Silent => "b-silent",
            Activity::Runs(outcome) => match outcome {
                Outcome::StillRuns => "b-run",
                Outcome::Done => "b-done",
                Outcome::Suspended => "b-part",
                Outcome::Failed | Outcome::WillRetry => "b-fail",
                Outcome::CutOff => "b-cut",
                Outcome::Cancelled => "b-off",
            },
        }
    }

    /// `(left, width)` in percent of `start..end`; `None` when it lies outside.
    pub fn place(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> Option<(f64, f64)> {
        if self.end < start || self.start > end {
            return None;
        }
        let left = words::position(self.start, start, end);
        Some((left, words::position(self.end, start, end) - left))
    }
}

/// The state of a run at the end of the window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunState {
    Failed,
    Running,
    Waiting(WaitReason),
    Done,
    Cancelled,
    /// Refused by its concurrency limit for good.
    Refused,
}

impl RunState {
    pub fn word(&self) -> &'static str {
        match self {
            Self::Failed => "Failed",
            Self::Running => "Running",
            Self::Waiting(_) => "Waiting",
            Self::Done => "Success",
            Self::Cancelled => "Cancelled",
            Self::Refused => "Refused",
        }
    }

    /// The CSS class of its mark, as [`words::status_class`].
    pub fn class(&self) -> &'static str {
        match self {
            Self::Failed => "s-fail",
            Self::Running => "s-run",
            Self::Waiting(_) => "s-wait",
            Self::Done => "s-done",
            Self::Cancelled | Self::Refused => "s-off",
        }
    }

    pub fn is_final(&self) -> bool {
        !matches!(self, Self::Running | Self::Waiting(_))
    }
}

#[derive(Debug, Clone)]
pub struct Run {
    pub id: String,
    pub identity: Arc<RunIdentity>,
    /// Oldest first, up to the end of the window.
    pub history: Vec<InvocationHistory>,
    /// Index in `history` of the first state after those that were not read: a run can
    /// have a million. 0: its beginning is missing. `attempts`, `recovered` and the sums
    /// of times then say at least how much.
    pub gap: Option<usize>,
    pub segments: Vec<Segment>,
    pub state: RunState,
    /// Since when it is in this state.
    pub since: DateTime<Utc>,
    pub submitted: DateTime<Utc>,
    /// Times it was tried; going on after a sleep or a signal is no new attempt.
    pub attempts: usize,
    /// Times it was taken from a dead worker.
    pub recovered: usize,
    /// While it waits in the line of its rate limit now.
    pub rate_wait: Option<RateWait>,
}

impl Run {
    pub fn task_id(&self) -> &str {
        &self.identity.task_id
    }

    pub fn task(&self) -> &str {
        words::task(&self.identity.task_id)
    }

    /// Seconds a body ran, over all attempts.
    pub fn ran(&self) -> f64 {
        self.sum(|activity| matches!(activity, Activity::Runs(_)))
    }

    /// Seconds it waited, over its whole life.
    pub fn waited(&self) -> f64 {
        self.sum(|activity| matches!(activity, Activity::Waits(_)))
    }

    /// Seconds from the submission to the first start; `None` before it, and when the
    /// first start was not read.
    pub fn waited_to_start(&self) -> Option<f64> {
        let read = self.gap.unwrap_or(self.history.len());
        self.history[..read]
            .iter()
            .find(|entry| entry.status_record.status == InvocationStatus::Running)
            .map(|entry| seconds_between(self.submitted, entry.status_record.timestamp))
    }

    fn sum(&self, wanted: impl Fn(&Activity) -> bool) -> f64 {
        self.segments
            .iter()
            .filter(|segment| wanted(&segment.activity))
            .map(Segment::seconds)
            .sum()
    }

    /// The end of a finished run.
    pub fn ended(&self) -> Option<DateTime<Utc>> {
        self.state.is_final().then_some(self.since)
    }

    /// Whether a person should look at it: it failed, or a worker died under it.
    pub fn needs_a_look(&self) -> bool {
        self.state == RunState::Failed || self.recovered > 0
    }

    /// The last slot that had it.
    pub fn last_slot(&self) -> Option<&str> {
        self.segments
            .iter()
            .rev()
            .find_map(|segment| segment.slot.as_deref())
    }

    /// The error of the last failed attempt that another one followed.
    pub fn last_retry_error(&self) -> Option<String> {
        self.history
            .iter()
            .rev()
            .find_map(|entry| match super::history_note(entry)? {
                HistoryNote::NextAttempt { error, .. } => error,
                _ => None,
            })
    }
}

/// One slot of a worker: it runs one body at a time.
#[derive(Debug, Clone)]
pub struct Slot {
    pub id: String,
    /// Extra slot, open while a body waits for its children.
    pub lent: bool,
    /// Runs it started in the window.
    pub runs: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerState {
    /// Its last sign of life is recent enough.
    Answers,
    /// No sign of life, and it had runs that did not end: it died.
    Died,
    /// No sign of life, and it had nothing to do.
    Silent,
    /// Its record is gone, so nothing is known about it now.
    Unknown,
}

/// A worker process with its slots.
#[derive(Debug, Clone)]
pub struct Worker {
    /// Runner id of the process.
    pub id: String,
    pub host: String,
    pub pid: u32,
    pub language: String,
    /// Own slots first, then lent ones, each in the order of their first run.
    pub slots: Vec<Slot>,
    pub runs: usize,
    pub last_seen: Option<DateTime<Utc>>,
    pub state: WorkerState,
    /// Runs that were taken from it after it died.
    pub cut_off: usize,
}

impl Worker {
    /// `web-1 · 3826`.
    pub fn name(&self) -> String {
        if self.pid == 0 {
            words::id(&self.id)
        } else {
            format!("{} · {}", self.host, self.pid)
        }
    }

    pub fn own_slots(&self) -> usize {
        self.slots.iter().filter(|slot| !slot.lent).count()
    }
}

/// Everything the pages show about one time range.
#[derive(Debug, Clone)]
pub struct RunWindow {
    pub range: TimeRange,
    /// Oldest submission first.
    pub runs: Vec<Run>,
    /// In the order of their names.
    pub workers: Vec<Worker>,
    /// The history had too many entries: the window is complete from here on, and there
    /// is more before.
    pub cut_at: Option<DateTime<Utc>>,
    /// At least so many runs that wait or run now were left out: there are too many.
    pub more_open: usize,
    /// Slot id to the index of its worker in `workers`.
    pub(crate) slot_worker: HashMap<String, usize>,
}

impl RunWindow {
    /// The moment the states are true for.
    pub fn as_of(&self) -> DateTime<Utc> {
        self.range.end
    }

    /// Where the counted part of the range begins.
    pub fn counted_from(&self) -> DateTime<Utc> {
        self.cut_at.unwrap_or(self.range.start)
    }

    pub fn run(&self, id: &str) -> Option<&Run> {
        self.runs.iter().find(|run| run.id == id)
    }

    pub fn worker_of_slot(&self, slot: &str) -> Option<&Worker> {
        self.workers.get(*self.slot_worker.get(slot)?)
    }

    /// Process number of the worker behind a slot, or the short id.
    pub fn slot_name(&self, slot: &str) -> String {
        match self.worker_of_slot(slot) {
            Some(worker) if worker.pid != 0 => worker.pid.to_string(),
            _ => words::id(slot),
        }
    }

    pub fn waiting(&self) -> impl Iterator<Item = (&Run, &WaitReason)> {
        self.runs.iter().filter_map(|run| match &run.state {
            RunState::Waiting(reason) => Some((run, reason)),
            _ => None,
        })
    }

    /// Every reason to wait in the window: `(kind, what)` with the waits as
    /// `(start, end)`. In the order of [`WaitReason`], then by name.
    pub fn waits(&self) -> BTreeMap<(usize, &'static str, String), WaitTimes> {
        let mut waits: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for run in &self.runs {
            for segment in &run.segments {
                if let Activity::Waits(reason) = &segment.activity {
                    if segment.end < self.range.start || segment.start > self.range.end {
                        continue;
                    }
                    let kind = reason.kind();
                    let order = [
                        "Rate limit",
                        "Queue",
                        "Place",
                        "Sleep",
                        "Signal",
                        "Next attempt",
                    ]
                    .iter()
                    .position(|known| *known == kind)
                    .unwrap_or(usize::MAX);
                    waits
                        .entry((order, kind, reason.what(run.task_id())))
                        .or_default()
                        .push((segment.start, segment.end));
                }
            }
        }
        waits
    }

    /// When a body ran, for the strip of busy slots.
    pub fn busy(&self) -> Vec<(DateTime<Utc>, DateTime<Utc>)> {
        self.runs
            .iter()
            .flat_map(|run| &run.segments)
            .filter(|segment| matches!(segment.activity, Activity::Runs(_)))
            .map(|segment| (segment.start, segment.end))
            .collect()
    }

    /// Own slots of the workers that answer.
    pub fn slots_alive(&self) -> usize {
        self.workers
            .iter()
            .filter(|worker| worker.state == WorkerState::Answers)
            .map(Worker::own_slots)
            .sum()
    }
}

/// How many attempts began in a history (oldest first), as far as it was read.
pub fn attempts(history: &[InvocationHistory], gap: Option<usize>) -> usize {
    let mut goes_on = false;
    let mut attempts = 0;
    for (index, entry) in history.iter().enumerate() {
        // The first start after the gap may only go on after a sleep.
        goes_on |= gap == Some(index);
        match entry.status_record.status {
            InvocationStatus::Running => {
                attempts += usize::from(!goes_on);
                goes_on = false;
            }
            InvocationStatus::Retry => {
                goes_on = matches!(
                    super::history_note(entry),
                    Some(HistoryNote::Sleep { .. } | HistoryNote::Signal { .. })
                );
            }
            _ => {}
        }
    }
    let started =
        |entry: &InvocationHistory| entry.status_record.status == InvocationStatus::Running;
    attempts.max(usize::from(history.iter().any(started)))
}

/// Whether an attempt begins with the segment at `index`: a body ran, and not to go
/// on after a sleep or a signal.
pub fn begins_attempt(segments: &[Segment], index: usize) -> bool {
    let runs = |segment: &Segment| match segment.activity {
        Activity::Runs(outcome) => Some(outcome),
        _ => None,
    };
    segments
        .get(index)
        .is_some_and(|segment| runs(segment).is_some())
        && segments[..index].iter().rev().find_map(runs) != Some(Outcome::Suspended)
}

/// Times of one reason to wait, as `(start, end)`.
pub type WaitTimes = Vec<(DateTime<Utc>, DateTime<Utc>)>;

/// What the segments need besides the history.
pub struct LifeContext<'a> {
    /// The moment to look from: the end of an open segment.
    pub now: DateTime<Utc>,
    /// Queue from the options of the task, if known.
    pub queue: Option<&'a str>,
    pub rate_wait: Option<&'a RateWait>,
    /// Last sign of life of each slot, if its record is there.
    pub last_seen: &'a HashMap<String, DateTime<Utc>>,
    /// Silence after which a worker counts as dead, in seconds.
    pub dead_after: u64,
    /// As [`Run::gap`].
    pub gap: Option<usize>,
}

/// Turn a history (oldest first) into segments.
pub fn build_segments(history: &[InvocationHistory], context: &LifeContext<'_>) -> Vec<Segment> {
    let queue = history
        .iter()
        .find_map(|entry| match super::history_note(entry)? {
            HistoryNote::Queue(queue) => Some(queue),
            _ => None,
        })
        .or_else(|| context.queue.map(str::to_owned))
        .unwrap_or_else(|| DEFAULT_QUEUE.to_owned());
    let mut segments: Vec<Segment> = Vec::new();
    for (index, entry) in history.iter().enumerate() {
        // Nobody read what came next: an empty place, no guess.
        if context.gap == Some(index + 1) {
            continue;
        }
        let start = entry.status_record.timestamp;
        let next = history.get(index + 1);
        let end = next.map_or(context.now, |next| next.status_record.timestamp);
        let end = end.max(start);
        let slot = entry
            .status_record
            .runner_id
            .as_ref()
            .or(entry.runner_id.as_ref())
            .map(ToString::to_string);
        let mut push = |activity, start, end, slot: Option<String>| {
            segments.push(Segment {
                activity,
                start,
                end,
                slot,
            });
        };
        use InvocationStatus as S;
        match entry.status_record.status {
            S::Registered | S::Rerouted | S::PendingRecovery | S::RunningRecovery | S::Paused => {
                queue_waits(&queue, next, context, start, end, &mut push);
            }
            S::ConcurrencyControlled => push(Activity::Waits(WaitReason::Place), start, end, None),
            S::Pending => push(Activity::Taken, start, end, slot),
            S::Running => running(next, context, start, end, slot, &mut push),
            S::Retry => {
                let (reason, until) = match super::history_note(entry) {
                    Some(HistoryNote::Sleep { name, until }) => {
                        (WaitReason::Sleep(name), Some(until))
                    }
                    // A signal can come at any time, so its deadline ends nothing.
                    Some(HistoryNote::Signal { name, .. }) => (WaitReason::Signal(name), None),
                    Some(HistoryNote::NextAttempt { at, .. }) => (WaitReason::NextAttempt, at),
                    _ => (WaitReason::NextAttempt, None),
                };
                let ready = until.unwrap_or(end).clamp(start, end);
                push(Activity::Waits(reason), start, ready, None);
                if ready < end {
                    queue_waits(&queue, next, context, ready, end, &mut push);
                }
            }
            // The end of the run.
            _ => {}
        }
    }
    segments
}

/// In a queue, the last part of it perhaps in the line of a rate limit.
fn queue_waits(
    queue: &str,
    next: Option<&InvocationHistory>,
    context: &LifeContext<'_>,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    push: &mut impl FnMut(Activity, DateTime<Utc>, DateTime<Utc>, Option<String>),
) {
    let rated = match next {
        Some(next) => match super::history_note(next) {
            Some(HistoryNote::Rated { since, key }) => Some((since, key)),
            _ => None,
        },
        None => context.rate_wait.map(|wait| (wait.since, wait.key_words())),
    };
    let since = rated
        .as_ref()
        .map_or(end, |(since, _)| (*since).clamp(start, end));
    if since > start || rated.is_none() {
        push(
            Activity::Waits(WaitReason::Queue(queue.to_owned())),
            start,
            since,
            None,
        );
    }
    if let Some((_, key)) = rated {
        push(
            Activity::Waits(WaitReason::RateLimit(key)),
            since,
            end,
            None,
        );
    }
}

fn running(
    next: Option<&InvocationHistory>,
    context: &LifeContext<'_>,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    slot: Option<String>,
    push: &mut impl FnMut(Activity, DateTime<Utc>, DateTime<Utc>, Option<String>),
) {
    use InvocationStatus as S;
    let seen = slot
        .as_ref()
        .and_then(|slot| context.last_seen.get(slot))
        .copied();
    let dead_after =
        chrono::Duration::seconds(i64::try_from(context.dead_after).unwrap_or(i64::MAX / 1000));
    let outcome = match next.map(|next| (next, next.status_record.status)) {
        None => {
            // A silent worker does not run it any more, whatever the status says.
            match seen.filter(|seen| *seen + dead_after < context.now) {
                Some(seen) => {
                    let last = seen.clamp(start, end);
                    push(Activity::Runs(Outcome::CutOff), start, last, slot.clone());
                    push(Activity::Silent, last, end, slot);
                    return;
                }
                None => Outcome::StillRuns,
            }
        }
        Some((_, S::RunningRecovery | S::PendingRecovery)) => {
            let last = seen.unwrap_or(end - dead_after).clamp(start, end);
            push(Activity::Runs(Outcome::CutOff), start, last, slot.clone());
            push(Activity::Silent, last, end, slot);
            return;
        }
        Some((_, S::Success)) => Outcome::Done,
        Some((_, S::Failed)) => Outcome::Failed,
        Some((_, S::Cancelled | S::Killed)) => Outcome::Cancelled,
        Some((next, S::Retry)) => match super::history_note(next) {
            Some(HistoryNote::Sleep { .. } | HistoryNote::Signal { .. }) => Outcome::Suspended,
            _ => Outcome::WillRetry,
        },
        Some(_) => Outcome::Suspended,
    };
    push(Activity::Runs(outcome), start, end, slot);
}

/// The state after the last entry, and since when.
pub(super) fn state_of(history: &[InvocationHistory], segments: &[Segment]) -> RunState {
    use InvocationStatus as S;
    match history.last().map(|entry| entry.status_record.status) {
        Some(S::Failed | S::Killed) => RunState::Failed,
        Some(S::Success) => RunState::Done,
        Some(S::Cancelled) => RunState::Cancelled,
        Some(S::ConcurrencyControlledFinal) => RunState::Refused,
        Some(S::Running | S::Pending) => RunState::Running,
        _ => match segments.last().map(|segment| &segment.activity) {
            Some(Activity::Waits(reason)) => RunState::Waiting(reason.clone()),
            _ => RunState::Waiting(WaitReason::Queue(DEFAULT_QUEUE.to_owned())),
        },
    }
}
