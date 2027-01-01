//! The list of runs: which runs, in which order, in how many lines, in which words.
//!
//! Everything here is computed from a [`RunWindow`]. It reads nothing, so the page
//! knows its lines before it asks for the arguments of the ones it shows.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use rustvello_core::history_note::HistoryNote;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use super::overview::{RUNNING_STATUSES, WAITING_STATUSES};
use super::why::{self, Facts};
use super::words::{self, position};
use super::{
    history_note, Activity, Outcome, Run, RunState, RunWindow, Segment, TimeRange, WaitReason,
    WorkerState,
};

/// Most lines on one page.
pub const MAX_LINES: usize = 100;
/// Most pieces of one life bar: a workflow that slept 10,000 times stays readable.
const MAX_BARS: usize = 200;
/// Characters of an error in its line, and in its title.
const SHORT_ERROR: usize = 200;
const LONG_ERROR: usize = 600;

/// `text` with at most `most` characters and a mark when something is missing.
pub fn cut(text: &str, most: usize) -> String {
    match text.char_indices().nth(most) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

/// A status by its stored name in any writing: `Failed`, `FAILED`, `PENDING_RECOVERY`.
pub fn status_named(name: &str) -> Option<InvocationStatus> {
    let plain = |name: &str| {
        name.chars()
            .filter(char::is_ascii_alphanumeric)
            .collect::<String>()
            .to_ascii_lowercase()
    };
    let wanted = plain(name);
    ALL_STATUSES
        .iter()
        .copied()
        .find(|status| plain(&format!("{status:?}")) == wanted)
}

// ---------------------------------------------------------------------------
// Which runs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tab {
    All,
    Failed,
    /// Taken from a dead worker, whatever came after it.
    Recovered,
    Waiting,
    Running,
    Done,
    Cancelled,
    Refused,
}

impl Tab {
    pub const EVERY: [Self; 8] = [
        Self::All,
        Self::Failed,
        Self::Recovered,
        Self::Waiting,
        Self::Running,
        Self::Done,
        Self::Cancelled,
        Self::Refused,
    ];

    /// Its value in the address.
    pub fn value(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Failed => "failed",
            Self::Recovered => "recovered",
            Self::Waiting => "waiting",
            Self::Running => "running",
            Self::Done => "done",
            Self::Cancelled => "cancelled",
            Self::Refused => "refused",
        }
    }

    pub fn from_value(value: &str) -> Option<Self> {
        Self::EVERY
            .into_iter()
            .find(|tab| tab.value().eq_ignore_ascii_case(value))
    }

    /// The tab for the stored status names of older links. `None` when they are
    /// finer than a tab, for example `Pending`: then they stay a filter.
    pub fn of_statuses(statuses: &[InvocationStatus]) -> Option<Self> {
        use InvocationStatus as S;
        let are = |all: &[InvocationStatus]| {
            all.iter().all(|status| statuses.contains(status))
                && statuses.iter().all(|status| all.contains(status))
        };
        if are(WAITING_STATUSES) {
            return Some(Self::Waiting);
        }
        if are(RUNNING_STATUSES) {
            return Some(Self::Running);
        }
        match statuses {
            [S::Failed] => Some(Self::Failed),
            [S::Success] => Some(Self::Done),
            [S::Running] => Some(Self::Running),
            [S::Cancelled] => Some(Self::Cancelled),
            [S::ConcurrencyControlledFinal] => Some(Self::Refused),
            _ => None,
        }
    }

    pub fn word(self) -> &'static str {
        match self {
            Self::All => "All",
            Self::Failed => "Failed",
            Self::Recovered => "Recovered",
            Self::Waiting => "Waiting",
            Self::Running => "Running",
            Self::Done => "Success",
            Self::Cancelled => "Cancelled",
            Self::Refused => "Refused",
        }
    }

    /// The class of its colour mark. `Recovered` is no state, so it has none.
    pub fn class(self) -> Option<&'static str> {
        match self {
            Self::All | Self::Recovered => None,
            Self::Failed => Some("s-fail"),
            Self::Waiting => Some("s-wait"),
            Self::Running => Some("s-run"),
            Self::Done => Some("s-done"),
            Self::Cancelled | Self::Refused => Some("s-off"),
        }
    }

    /// The stored statuses of its runs. A recovered run can have any.
    pub fn statuses(self) -> Option<&'static [InvocationStatus]> {
        use InvocationStatus as S;
        Some(match self {
            Self::All => ALL_STATUSES,
            Self::Recovered => return None,
            Self::Failed => &[S::Failed, S::Killed],
            Self::Waiting => WAITING_STATUSES,
            Self::Running => RUNNING_STATUSES,
            Self::Done => &[S::Success],
            Self::Cancelled => &[S::Cancelled],
            Self::Refused => &[S::ConcurrencyControlledFinal],
        })
    }

    /// Whether the page shows it without any run in it.
    pub fn always(self) -> bool {
        !matches!(self, Self::Cancelled | Self::Refused)
    }

    pub fn has(self, run: &Run) -> bool {
        match self {
            Self::All => true,
            Self::Recovered => run.recovered > 0,
            Self::Failed => run.state == RunState::Failed,
            Self::Waiting => matches!(run.state, RunState::Waiting(_)),
            Self::Running => run.state == RunState::Running,
            Self::Done => run.state == RunState::Done,
            Self::Cancelled => run.state == RunState::Cancelled,
            Self::Refused => run.state == RunState::Refused,
        }
    }
}

/// What the address asks for besides the time and the tab.
#[derive(Debug, Clone, Default)]
pub struct RunFilter {
    pub task_id: Option<String>,
    pub workflow_type: Option<String>,
    /// The whole id or a part of it.
    pub workflow_id: Option<String>,
    /// The run that submitted it.
    pub parent: Option<String>,
    pub call_id: Option<String>,
    /// Workers or slots; empty means all.
    pub runner_ids: Vec<String>,
    /// Stored statuses. An empty list keeps nothing: the names were not known.
    pub statuses: Option<Vec<InvocationStatus>>,
    /// `statuses` counts at any time of the life, not only at its end.
    pub at_any_time: bool,
}

impl RunFilter {
    pub fn keeps(&self, run: &Run, window: &RunWindow) -> bool {
        let same = |wanted: &Option<String>, value: &str| {
            wanted.as_deref().is_none_or(|wanted| wanted == value)
        };
        let workflow = run.identity.workflow.as_ref();
        let in_type = self
            .workflow_type
            .as_ref()
            .is_none_or(|wanted| workflow.is_some_and(|(_, task)| task == wanted));
        let in_workflow = self
            .workflow_id
            .as_ref()
            .is_none_or(|wanted| workflow.is_some_and(|(id, _)| id.contains(wanted.as_str())));
        let had_status = |wanted: &Vec<InvocationStatus>| {
            let is = |entry: &InvocationHistory| wanted.contains(&entry.status_record.status);
            if self.at_any_time {
                run.history.iter().any(is)
            } else {
                run.history.last().is_some_and(is)
            }
        };
        let parent = run.identity.parent.as_deref().unwrap_or_default();
        same(&self.task_id, run.task_id())
            && same(&self.parent, parent)
            && same(&self.call_id, &run.identity.call_id)
            && in_type
            && in_workflow
            && self.statuses.as_ref().is_none_or(had_status)
            && (self.runner_ids.is_empty()
                || self.runner_ids.iter().any(|id| was_on(run, window, id)))
    }
}

/// Whether the slot or the worker `id` ever had the run.
fn was_on(run: &Run, window: &RunWindow, id: &str) -> bool {
    run.segments
        .iter()
        .filter_map(|segment| segment.slot.as_deref())
        .any(|slot| {
            slot == id
                || window
                    .worker_of_slot(slot)
                    .is_some_and(|worker| worker.id == id)
        })
}

// ---------------------------------------------------------------------------
// In which lines
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Order {
    #[default]
    LookFirst,
    /// By the time of submission, without groups.
    Newest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Section {
    Look,
    Running,
    Waiting,
    Done,
}

impl Section {
    fn of(run: &Run) -> Self {
        if run.needs_a_look() {
            return Self::Look;
        }
        match run.state {
            RunState::Running => Self::Running,
            RunState::Waiting(_) => Self::Waiting,
            _ => Self::Done,
        }
    }

    /// The line above the section, for all runs of the tab, not only of the page.
    pub fn heading(self, runs: &[&Run]) -> String {
        let here = |tab: Tab| {
            runs.iter()
                .filter(|run| Self::of(run) == self && tab.has(run))
                .count()
        };
        // Some runs of the same state stand higher up, so this is not all of them.
        let more = |tab: Tab| {
            let above = runs
                .iter()
                .any(|run| Self::of(run) == Self::Look && tab.has(run));
            if above {
                " more"
            } else {
                ""
            }
        };
        match self {
            Self::Look => {
                let failed = here(Tab::Failed);
                let recovered = here(Tab::All) - failed;
                let mut parts = Vec::new();
                if failed > 0 {
                    parts.push(format!("{failed} failed"));
                }
                if recovered > 0 {
                    parts.push(format!("{recovered} recovered from a dead worker"));
                }
                format!("Needs a look: {}, newest first", parts.join(", "))
            }
            Self::Running => format!(
                "Running: {}{}, longest first",
                here(Tab::Running),
                more(Tab::Running)
            ),
            Self::Waiting => format!(
                "Waiting: {}{}, runs with the same task and reason stand in one line",
                here(Tab::Waiting),
                more(Tab::Waiting)
            ),
            Self::Done => {
                let done = here(Tab::Done);
                let mut parts = Vec::new();
                if done > 0 {
                    parts.push(format!("{done}{}", more(Tab::Done)));
                }
                for (tab, word) in [(Tab::Cancelled, "cancelled"), (Tab::Refused, "refused")] {
                    let count = here(tab);
                    if count > 0 {
                        parts.push(format!("{count} {word}"));
                    }
                }
                let title = if done > 0 { "Success" } else { "Ended" };
                format!("{title}: {}, newest first", parts.join(", "))
            }
        }
    }
}

/// Runs of one task that wait for the same thing.
#[derive(Debug, Clone)]
pub struct WaitGroup<'a> {
    /// Its name in the address.
    pub key: String,
    /// Longest waiting first; two or more.
    pub runs: Vec<&'a Run>,
    /// Its runs follow in lines of their own.
    pub open: bool,
}

#[derive(Debug, Clone)]
pub enum LineKind<'a> {
    Run(&'a Run),
    /// A run of the open group above it.
    Member(&'a Run),
    Group(WaitGroup<'a>),
}

#[derive(Debug, Clone)]
pub struct Line<'a> {
    pub section: Option<Section>,
    pub kind: LineKind<'a>,
}

fn wait_key(run: &Run, reason: &WaitReason) -> String {
    let task = run.task_id();
    format!("{task}|{}|{}", reason.kind(), reason.what(task))
}

/// The lines of all pages. `open_group` is the key of the group that shows its runs.
pub fn lines<'a>(runs: &[&'a Run], order: Order, open_group: Option<&str>) -> Vec<Line<'a>> {
    if order == Order::Newest {
        let mut runs = runs.to_vec();
        runs.sort_by(|a, b| (b.submitted, &b.id).cmp(&(a.submitted, &a.id)));
        return runs
            .into_iter()
            .map(|run| Line {
                section: None,
                kind: LineKind::Run(run),
            })
            .collect();
    }
    let part = |section: Section| -> Vec<&'a Run> {
        let of_section = runs.iter().copied();
        of_section
            .filter(|run| Section::of(run) == section)
            .collect()
    };
    let line = |section: Section, kind: LineKind<'a>| Line {
        section: Some(section),
        kind,
    };
    let mut lines = Vec::new();

    let mut look = part(Section::Look);
    look.sort_by(|a, b| {
        let recovered = |run: &Run| run.state != RunState::Failed;
        (recovered(a), b.since, &b.id).cmp(&(recovered(b), a.since, &a.id))
    });
    lines.extend(
        look.into_iter()
            .map(|run| line(Section::Look, LineKind::Run(run))),
    );

    let mut running = part(Section::Running);
    running.sort_by(|a, b| (a.since, &a.id).cmp(&(b.since, &b.id)));
    lines.extend(
        running
            .into_iter()
            .map(|run| line(Section::Running, LineKind::Run(run))),
    );

    let mut groups: BTreeMap<String, Vec<&'a Run>> = BTreeMap::new();
    for run in part(Section::Waiting) {
        if let RunState::Waiting(reason) = &run.state {
            groups.entry(wait_key(run, reason)).or_default().push(run);
        }
    }
    let mut groups: Vec<_> = groups.into_iter().collect();
    for (_, runs) in &mut groups {
        runs.sort_by(|a, b| (a.since, &a.id).cmp(&(b.since, &b.id)));
    }
    // The longest line first; equal ones keep the order of their names.
    groups.sort_by_key(|(_, runs)| std::cmp::Reverse(runs.len()));
    for (key, runs) in groups {
        if let [run] = runs[..] {
            lines.push(line(Section::Waiting, LineKind::Run(run)));
            continue;
        }
        let open = open_group == Some(key.as_str());
        let members = if open { runs.clone() } else { Vec::new() };
        lines.push(line(
            Section::Waiting,
            LineKind::Group(WaitGroup { key, runs, open }),
        ));
        lines.extend(
            members
                .into_iter()
                .map(|run| line(Section::Waiting, LineKind::Member(run))),
        );
    }

    let mut done = part(Section::Done);
    done.sort_by(|a, b| (b.since, &b.id).cmp(&(a.since, &a.id)));
    lines.extend(
        done.into_iter()
            .map(|run| line(Section::Done, LineKind::Run(run))),
    );
    lines
}

/// One page of a list. A page after the last one is the last one: a list that
/// refreshes can become shorter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageOf {
    pub page: usize,
    pub pages: usize,
    pub all: usize,
    /// Index of its first line, and of the first one after it.
    pub start: usize,
    pub end: usize,
}

impl PageOf {
    pub fn new(all: usize, page: usize, limit: usize) -> Self {
        let limit = limit.max(1);
        let pages = all.div_ceil(limit).max(1);
        let page = page.clamp(1, pages);
        let start = (page - 1) * limit;
        Self {
            page,
            pages,
            all,
            start,
            end: (start + limit).min(all),
        }
    }

    /// `Lines 101 to 200 of 512`.
    pub fn text(&self) -> String {
        format!("Lines {} to {} of {}", self.start + 1, self.end, self.all)
    }
}

// ---------------------------------------------------------------------------
// In which words
// ---------------------------------------------------------------------------

/// One piece of a track, in percent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bar {
    pub class: &'static str,
    pub left: String,
    pub width: String,
    pub title: String,
}

pub fn percent(value: f64) -> String {
    format!("{value:.2}")
}

/// The part of a life that lies in `start..end`.
pub fn bars(segments: &[Segment], start: DateTime<Utc>, end: DateTime<Utc>) -> Vec<Bar> {
    let inside: Vec<(&Segment, (f64, f64))> = segments
        .iter()
        .filter_map(|segment| Some((segment, segment.place(start, end)?)))
        .collect();
    inside
        .iter()
        .skip(inside.len().saturating_sub(MAX_BARS))
        .map(|(segment, (left, width))| Bar {
            class: segment.class(),
            left: percent(*left),
            width: percent(*width),
            title: format!(
                "{}, {}, from {}",
                activity_words(&segment.activity),
                words::duration(segment.seconds()),
                words::clock_ms(segment.start, end)
            ),
        })
        .collect()
}

fn activity_words(activity: &Activity) -> String {
    match activity {
        Activity::Waits(reason) => format!("waited: {}", reason_words(reason)),
        Activity::Taken => "taken by a worker".to_owned(),
        Activity::Silent => "its worker did not answer".to_owned(),
        Activity::Runs(outcome) => {
            let words = match outcome {
                Outcome::StillRuns => "runs",
                Outcome::Done => "ran, done",
                Outcome::Failed => "ran, failed",
                Outcome::WillRetry => "ran, failed, another attempt follows",
                Outcome::Suspended => "ran, then waited",
                Outcome::CutOff => "ran until its worker died",
                Outcome::Cancelled => "ran, cancelled",
            };
            words.to_owned()
        }
    }
}

/// The reason without times and limits: true for every run of a group.
fn reason_words(reason: &WaitReason) -> String {
    match reason {
        WaitReason::Queue(queue) => format!("queue {queue}"),
        WaitReason::RateLimit(Some(key)) if !key.is_empty() => format!("rate limit, {key}"),
        WaitReason::RateLimit(_) => "rate limit".to_owned(),
        WaitReason::Place => "a place".to_owned(),
        WaitReason::Sleep(name) => format!("sleep {name}"),
        WaitReason::Signal(name) => format!("signal {name}"),
        WaitReason::NextAttempt => "next attempt".to_owned(),
    }
}

/// The last column: the error, or why it waits, or what is worth knowing.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Remark {
    pub text: String,
    /// The title: more of the text.
    pub full: String,
    /// It is an error or a dead worker.
    pub bad: bool,
}

impl Remark {
    fn plain(text: String) -> Self {
        Self {
            full: text.clone(),
            text,
            bad: false,
        }
    }

    /// `error` is the stored error of a failed run, if the page read one.
    pub fn of(
        run: &Run,
        window: &RunWindow,
        options: Option<&TaskConfig>,
        error: Option<&str>,
    ) -> Self {
        let waited = || {
            let seconds = run.waited();
            Self::plain(if seconds < 0.001 {
                String::new()
            } else {
                format!("waited {}", words::duration(seconds))
            })
        };
        match &run.state {
            RunState::Failed => error.map_or_else(
                || Self::plain("no error is stored".to_owned()),
                |error| Self {
                    text: cut(error.lines().next().unwrap_or_default(), SHORT_ERROR),
                    full: cut(error, LONG_ERROR),
                    bad: true,
                },
            ),
            RunState::Waiting(reason) => Self::plain(wait_words(run, reason, window, options)),
            RunState::Refused => Self::plain("refused by its concurrency limit".to_owned()),
            RunState::Running | RunState::Done | RunState::Cancelled => {
                let last = run.segments.last();
                if let (RunState::Running, Some(segment)) = (&run.state, last) {
                    if segment.activity == Activity::Silent {
                        let worker = segment.slot.as_deref().map_or_else(
                            || "its worker".to_owned(),
                            |slot| format!("worker {}", window.slot_name(slot)),
                        );
                        let since = words::clock(segment.start, window.as_of());
                        return Self {
                            bad: true,
                            ..Self::plain(format!("{worker} does not answer since {since}"))
                        };
                    }
                }
                if run.recovered > 0 {
                    Self::plain(recovered_words(run, window))
                } else {
                    waited()
                }
            }
        }
    }
}

fn recovered_words(run: &Run, window: &RunWindow) -> String {
    let died = run.segments.iter().rev().find_map(|segment| {
        (segment.activity == Activity::Runs(Outcome::CutOff))
            .then_some(segment.slot.as_deref())
            .flatten()
    });
    let what = died.map_or_else(
        || "a worker took it and did not start it".to_owned(),
        |slot| format!("worker {} died", window.slot_name(slot)),
    );
    let now = run.last_slot().map(|slot| window.slot_name(slot));
    match (&run.state, now) {
        (RunState::Done, Some(worker)) => format!("{what}, finished by {worker}"),
        (RunState::Running, Some(worker)) => format!("{what}, now on {worker}"),
        _ => what,
    }
}

/// Why one run waits, with what is known about its limit and its time.
fn wait_words(
    run: &Run,
    reason: &WaitReason,
    window: &RunWindow,
    options: Option<&TaskConfig>,
) -> String {
    let clock = |at: DateTime<Utc>| words::clock(at, window.as_of());
    let note = run.history.last().and_then(history_note);
    match (reason, note) {
        (WaitReason::Queue(_), _) => queue_words(reason, window),
        (WaitReason::RateLimit(_) | WaitReason::Place, _) => limit_words(run, reason, options),
        (WaitReason::Sleep(_), Some(HistoryNote::Sleep { until, .. })) => {
            format!("{}, until {}", reason_words(reason), clock(until))
        }
        (
            WaitReason::Signal(_),
            Some(HistoryNote::Signal {
                until: Some(until), ..
            }),
        ) => {
            format!("{}, until {}", reason_words(reason), clock(until))
        }
        (WaitReason::NextAttempt, Some(HistoryNote::NextAttempt { at, error })) => {
            let at = at.map_or_else(String::new, |at| format!(" at {}", clock(at)));
            let error = error.map_or_else(String::new, |error| format!(", after {error}"));
            format!("{}{at}{error}", next_attempt(run))
        }
        _ => reason_words(reason),
    }
}

/// `attempt 3`, or `the next attempt` when some of them were not read.
pub(super) fn next_attempt(run: &Run) -> String {
    if run.gap.is_some() {
        "the next attempt".to_owned()
    } else {
        format!("attempt {}", run.attempts + 1)
    }
}

/// How often it was tried: `4`, or `4+` when some states were not read.
pub fn tries(run: &Run) -> String {
    let more = if run.gap.is_some() { "+" } else { "" };
    format!("{}{more}", run.attempts)
}

fn queue_words(reason: &WaitReason, window: &RunWindow) -> String {
    let answers = |worker: &super::Worker| worker.state == WorkerState::Answers;
    let nobody = window.range.is_live() && !window.workers.iter().any(answers);
    let queue = reason_words(reason);
    if nobody {
        format!("{queue}, no worker answers")
    } else {
        queue
    }
}

fn limit_words(run: &Run, reason: &WaitReason, options: Option<&TaskConfig>) -> String {
    match reason {
        WaitReason::RateLimit(key) => {
            let limit = run
                .rate_wait
                .as_ref()
                .map(|wait| wait.policy.limit())
                .or_else(|| options?.rate_limit);
            let limit = limit.map_or_else(String::new, |limit| format!(" {limit}"));
            match key.as_deref().filter(|key| !key.is_empty()) {
                Some(key) => format!("rate limit{limit}, {key}"),
                None => format!("rate limit{limit}"),
            }
        }
        _ => match options {
            Some(options) => format!(
                "a place, {} at once",
                options.running_concurrency.unwrap_or(1)
            ),
            None => "a place under its concurrency limit".to_owned(),
        },
    }
}

/// Why a run got its state at `index`, for the panel and the run page.
///
/// Both count an attempt that a dead worker cut off. [`why::why`] counts the used
/// retries, so beside "attempt 5" it says "attempt 4 of 4": here the number of the
/// attempt stands alone and the retries are named as retries.
pub fn state_reason(run: &Run, index: usize, facts: &Facts<'_>) -> String {
    retries_used(run, index, facts).unwrap_or_else(|| why::why(run, index, facts))
}

fn retries_used(run: &Run, index: usize, facts: &Facts<'_>) -> Option<String> {
    use InvocationStatus as S;
    if why::is_after_gap(run, index) {
        return None;
    }
    let entry = run.history.get(index)?;
    let before = run.history.get(index.checked_sub(1)?)?;
    let most = facts.config?.max_retries as usize;
    let failed =
        entry.status_record.status == S::Failed && before.status_record.status == S::Running;
    if !failed || run.recovered == 0 || most == 0 || entry.message.is_some() {
        return None;
    }
    let used = run.history[..index]
        .iter()
        .filter(|entry| matches!(history_note(entry), Some(HistoryNote::NextAttempt { .. })))
        .count();
    if used < most {
        return None;
    }
    let number = why::attempt(run, index);
    Some(if most == 1 {
        format!("attempt {number} failed, its one retry is used")
    } else {
        format!("attempt {number} failed, all {most} retries are used")
    })
}

/// One run as the list shows it. The arguments come from the page.
#[derive(Debug, Clone)]
pub struct RunRow {
    pub id: String,
    pub state: &'static str,
    pub class: &'static str,
    pub recovered: bool,
    pub task: String,
    pub task_id: String,
    pub submitted: String,
    pub submitted_full: String,
    pub bars: Vec<Bar>,
    pub ran: String,
    pub tries: String,
    pub worker: String,
    pub worker_full: String,
    pub remark: Remark,
}

const NOTHING: &str = "–";

impl RunRow {
    pub fn new(
        run: &Run,
        window: &RunWindow,
        options: Option<&TaskConfig>,
        error: Option<&str>,
    ) -> Self {
        let now = window.as_of();
        // Nobody has a run that waits.
        let slot = run
            .last_slot()
            .filter(|_| !matches!(run.state, RunState::Waiting(_)));
        let worker = slot.map(|slot| {
            window
                .worker_of_slot(slot)
                .map_or_else(|| words::id(slot), super::Worker::name)
        });
        let or_nothing = |value: String| {
            if run.attempts == 0 {
                NOTHING.to_owned()
            } else {
                value
            }
        };
        Self {
            id: run.id.clone(),
            state: run.state.word(),
            class: run.state.class(),
            recovered: run.recovered > 0,
            task: run.task().to_owned(),
            task_id: run.task_id().to_owned(),
            submitted: words::clock(run.submitted, now),
            submitted_full: words::clock_ms(run.submitted, now),
            bars: bars(&run.segments, window.range.start, window.range.end),
            ran: or_nothing(words::duration(run.ran())),
            tries: or_nothing(tries(run)),
            worker_full: match (slot, &worker) {
                (Some(slot), Some(name)) => format!("{name}, slot {slot}"),
                _ => String::new(),
            },
            worker: worker.unwrap_or_else(|| NOTHING.to_owned()),
            remark: Remark::of(run, window, options, error),
        }
    }
}

/// The one line of runs that wait for the same thing: times of the longest waiting.
#[derive(Debug, Clone)]
pub struct GroupRow {
    pub key: String,
    pub open: bool,
    pub count: usize,
    pub task: String,
    pub task_id: String,
    pub submitted: String,
    pub submitted_full: String,
    pub bars: Vec<Bar>,
    pub remark: String,
}

impl GroupRow {
    /// `None` for a group without runs.
    pub fn new(
        group: &WaitGroup<'_>,
        window: &RunWindow,
        options: Option<&TaskConfig>,
    ) -> Option<Self> {
        let first = *group.runs.first()?;
        let RunState::Waiting(reason) = &first.state else {
            return None;
        };
        let now = window.as_of();
        Some(Self {
            key: group.key.clone(),
            open: group.open,
            count: group.runs.len(),
            task: first.task().to_owned(),
            task_id: first.task_id().to_owned(),
            submitted: words::clock(first.submitted, now),
            submitted_full: format!(
                "the one that waits longest: {}",
                words::clock_ms(first.submitted, now)
            ),
            bars: bars(&first.segments, window.range.start, window.range.end),
            remark: match reason {
                WaitReason::Queue(_) => queue_words(reason, window),
                WaitReason::RateLimit(_) | WaitReason::Place => limit_words(first, reason, options),
                WaitReason::Sleep(_) | WaitReason::Signal(_) | WaitReason::NextAttempt => {
                    reason_words(reason)
                }
            },
        })
    }
}

// ---------------------------------------------------------------------------
// The graph above the list
// ---------------------------------------------------------------------------

/// Bars over the whole range, at most.
const MAX_BUCKETS: f64 = 90.0;
/// Seconds of one bar.
const STEPS: &[i64] = &[
    1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1_800, 3_600, 7_200, 10_800, 21_600, 43_200,
    86_400, 604_800,
];
/// Height of the highest bar: the number beside it needs some room.
const HIGHEST: f64 = 94.0;
/// A single failure must be seen beside a bar of 1,000 runs.
const LOWEST_FAILED: f64 = 9.0;

/// All values in percent of the graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphBar {
    pub left: String,
    pub width: String,
    pub height: String,
    /// Height of the red part, if a run failed in this time.
    pub failed: Option<String>,
    pub title: String,
}

/// Runs submitted over the time, and when runs failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Graph {
    /// The time of one bar: `second`, `10 s`, `minute`.
    pub per: String,
    pub bars: Vec<GraphBar>,
    /// `82 in one second`, beside the highest bar.
    pub peak: Option<String>,
    /// Where it stands, from the left or, near the end, from the right.
    pub peak_left: Option<String>,
    pub peak_right: Option<String>,
    /// Place and time of the labels below.
    pub ticks: Vec<(String, String)>,
}

impl Graph {
    pub fn new(runs: &[&Run], range: &TimeRange) -> Self {
        let span = range.seconds();
        let step = STEPS
            .iter()
            .copied()
            .find(|step| span / *step as f64 <= MAX_BUCKETS)
            .unwrap_or(604_800);
        let index = |at: DateTime<Utc>| at.timestamp().div_euclid(step);
        let inside = |at: DateTime<Utc>| at >= range.start && at <= range.end;
        // Submitted and failed by the number of the bar since 1970.
        let mut counts: BTreeMap<i64, (usize, usize)> = BTreeMap::new();
        for run in runs {
            if inside(run.submitted) {
                counts.entry(index(run.submitted)).or_default().0 += 1;
            }
            if run.state == RunState::Failed && inside(run.since) {
                counts.entry(index(run.since)).or_default().1 += 1;
            }
        }
        let most = counts.values().map(|count| count.0).max().unwrap_or(0);
        let height = |count: usize| count as f64 / most.max(1) as f64 * HIGHEST;
        let place = |index: i64| {
            let at = |seconds: i64| DateTime::from_timestamp(seconds, 0).unwrap_or(range.end);
            let left = position(at(index * step), range.start, range.end);
            let right = position(at((index + 1) * step), range.start, range.end);
            (left, right)
        };
        let per = match step {
            1 => "second".to_owned(),
            60 => "minute".to_owned(),
            3_600 => "hour".to_owned(),
            86_400 => "day".to_owned(),
            604_800 => "week".to_owned(),
            step if step < 60 => format!("{step} s"),
            step => words::duration(step as f64),
        };
        let bars = counts
            .iter()
            .map(|(index, (submitted, failed))| {
                let (left, right) = place(*index);
                let from = DateTime::from_timestamp(index * step, 0).unwrap_or(range.start);
                GraphBar {
                    left: percent(left),
                    width: percent(right - left),
                    height: percent(height(*submitted)),
                    failed: (*failed > 0)
                        .then(|| percent(height(*failed).clamp(LOWEST_FAILED, 100.0))),
                    title: format!(
                        "from {}: {submitted} submitted, {failed} failed",
                        words::clock(from, range.end)
                    ),
                }
            })
            .collect();
        let highest = counts
            .iter()
            .find(|(_, count)| most > 0 && count.0 == most)
            .map(|(index, _)| place(*index));
        let one = if per.starts_with(|first: char| first.is_ascii_digit()) {
            ""
        } else {
            "one "
        };
        let at_end = highest.is_some_and(|(left, _)| left > 85.0);
        Self {
            peak: highest.map(|_| format!("{most} in {one}{per}")),
            peak_left: highest.filter(|_| !at_end).map(|(_, right)| percent(right)),
            peak_right: highest
                .filter(|_| at_end)
                .map(|(left, _)| percent(100.0 - left)),
            per,
            bars,
            ticks: words::ticks(range.start, range.end, 8)
                .into_iter()
                .filter(|at| position(*at, range.start, range.end) < 92.0)
                .map(|at| {
                    (
                        percent(position(at, range.start, range.end)),
                        words::tick_label(at, range.end - range.start),
                    )
                })
                .collect(),
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use chrono::{Duration, TimeZone};
    use rustvello_proto::identifiers::{InvocationId, RunnerId};
    use rustvello_proto::status::{InvocationStatus as S, InvocationStatusRecord};

    use super::super::load::finish_run;
    use super::super::model::LifeContext;
    use super::super::{build_segments, RunIdentity, Worker};
    use super::*;

    pub fn at(ms: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap() + Duration::milliseconds(ms)
    }

    /// A run of `shop.<task>` seen at 60 s, from `(status, ms, note)`.
    pub fn run(id: &str, task: &str, entries: &[(S, i64, Option<HistoryNote>)]) -> Run {
        let history: Vec<InvocationHistory> = entries
            .iter()
            .map(|(status, ms, note)| {
                let slot =
                    matches!(status, S::Pending | S::Running).then(|| RunnerId::from("slot-1"));
                let mut record = InvocationStatusRecord::new(*status, slot);
                record.timestamp = at(*ms);
                let note = note.as_ref().map(ToString::to_string);
                InvocationHistory::new(InvocationId::from(id), record, note)
            })
            .collect();
        let segments = build_segments(
            &history,
            &LifeContext {
                now: at(60_000),
                queue: None,
                rate_wait: None,
                last_seen: &HashMap::new(),
                dead_after: 16,
                gap: None,
            },
        );
        let identity = RunIdentity {
            task_id: format!("python::shop.{task}"),
            call_id: format!("python::shop.{task}:{id}"),
            parent: None,
            workflow: Some(("flow-1".to_owned(), "python::shop.report".to_owned())),
        };
        finish_run(
            id.to_owned(),
            Arc::new(identity),
            history,
            None,
            segments,
            None,
        )
    }

    /// A window of 60 s with one worker, process 3826.
    pub fn window(runs: Vec<Run>) -> RunWindow {
        RunWindow {
            range: TimeRange::fixed(at(0), at(60_000)),
            runs,
            workers: vec![Worker {
                id: "worker-1".to_owned(),
                host: "web-1".to_owned(),
                pid: 3826,
                language: "python".to_owned(),
                slots: Vec::new(),
                runs: 0,
                last_seen: None,
                state: WorkerState::Answers,
                cut_off: 0,
            }],
            cut_at: None,
            more_open: 0,
            slot_worker: HashMap::from([("slot-1".to_owned(), 0)]),
        }
    }

    fn ended(id: &str, status: S, end: i64) -> Run {
        run(
            id,
            "sync",
            &[
                (S::Registered, 0, None),
                (S::Running, end - 100, None),
                (status, end, None),
            ],
        )
    }

    fn waits(id: &str, queue: &str, ms: i64) -> Run {
        let note = HistoryNote::Queue(queue.to_owned());
        run(id, "resize", &[(S::Registered, ms, Some(note))])
    }

    fn recovered(id: &str) -> Run {
        run(
            id,
            "export",
            &[
                (S::Registered, 0, None),
                (S::Running, 100, None),
                (S::RunningRecovery, 30_000, None),
                (S::Rerouted, 30_000, None),
                (S::Running, 30_100, None),
                (S::Success, 40_000, None),
            ],
        )
    }

    fn shown(lines: &[Line<'_>]) -> Vec<String> {
        lines
            .iter()
            .map(|line| match &line.kind {
                LineKind::Run(run) => run.id.clone(),
                LineKind::Member(run) => format!("- {}", run.id),
                LineKind::Group(group) => format!("{} x{}", group.key, group.runs.len()),
            })
            .collect()
    }

    fn example() -> Vec<Run> {
        vec![
            ended("done-old", S::Success, 5_000),
            ended("done-new", S::Success, 9_000),
            ended("failed-old", S::Failed, 6_000),
            ended("failed-new", S::Failed, 7_000),
            recovered("recovered"),
            run("short", "pay", &[(S::Running, 50_000, None)]),
            run("long", "pay", &[(S::Running, 20_000, None)]),
            waits("w-2", "media", 2_000),
            waits("w-1", "media", 1_000),
            waits("w-3", "mail", 500),
        ]
    }

    #[test]
    fn what_needs_a_look_comes_first_and_equal_waits_share_a_line() {
        let runs = example();
        let runs: Vec<&Run> = runs.iter().collect();
        let media = "python::shop.resize|Queue|media";
        let group = format!("{media} x2");
        let list = lines(&runs, Order::LookFirst, None);
        let expected = [
            "failed-new",
            "failed-old",
            "recovered",
            "long",
            "short",
            group.as_str(),
            "w-3",
            "done-new",
            "done-old",
        ];
        assert_eq!(shown(&list), expected);

        // Open, its runs follow, the longest waiting first.
        let list = lines(&runs, Order::LookFirst, Some(media));
        assert_eq!(
            shown(&list)[5..9],
            [group.as_str(), "- w-1", "- w-2", "w-3"]
        );

        // By time every run has its own line.
        let list = lines(&runs, Order::Newest, None);
        assert_eq!(list.len(), runs.len());
        assert_eq!(shown(&list)[0], "short");
    }

    #[test]
    fn headings_count_all_runs_of_a_section() {
        let mut runs = example();
        runs.push(ended("stopped", S::Cancelled, 8_000));
        let runs: Vec<&Run> = runs.iter().collect();
        assert_eq!(
            Section::Look.heading(&runs),
            "Needs a look: 2 failed, 1 recovered from a dead worker, newest first"
        );
        assert_eq!(Section::Running.heading(&runs), "Running: 2, longest first");
        assert!(Section::Waiting.heading(&runs).starts_with("Waiting: 3, "));
        assert_eq!(
            Section::Done.heading(&runs),
            "Success: 2 more, 1 cancelled, newest first"
        );
        let stopped: Vec<&Run> = runs
            .iter()
            .copied()
            .filter(|run| Tab::Cancelled.has(run))
            .collect();
        assert_eq!(
            Section::Done.heading(&stopped),
            "Ended: 1 cancelled, newest first"
        );
    }

    #[test]
    fn old_status_names_find_their_tab_or_stay_a_filter() {
        let tab = |name: &str| Tab::of_statuses(&[status_named(name).unwrap()]);
        assert_eq!(tab("Failed"), Some(Tab::Failed));
        assert_eq!(tab("SUCCESS"), Some(Tab::Done));
        assert_eq!(tab("ConcurrencyControlledFinal"), Some(Tab::Refused));
        assert_eq!(tab("Pending"), None);
        assert_eq!(Tab::of_statuses(WAITING_STATUSES), Some(Tab::Waiting));
        assert_eq!(
            Tab::of_statuses(&[S::Pending, S::Running]),
            Some(Tab::Running)
        );
        assert_eq!(status_named("PENDING_RECOVERY"), Some(S::PendingRecovery));
        assert_eq!(status_named("Bogus"), None);
        assert_eq!(Tab::from_value("recovered"), Some(Tab::Recovered));
        assert_eq!(Tab::from_value("other"), None);
    }

    #[test]
    fn a_filter_keeps_what_matches_every_part() {
        let window = window(example());
        let count = |filter: &RunFilter| {
            window
                .runs
                .iter()
                .filter(|run| filter.keeps(run, &window))
                .count()
        };
        let all = window.runs.len();
        assert_eq!(count(&RunFilter::default()), all);
        let mut filter = RunFilter {
            task_id: Some("python::shop.sync".to_owned()),
            workflow_id: Some("flow".to_owned()),
            ..RunFilter::default()
        };
        assert_eq!(count(&filter), 4);
        filter.statuses = Some(vec![S::Running]);
        assert_eq!(count(&filter), 0);
        filter.at_any_time = true;
        assert_eq!(count(&filter), 4);
        // Names that do not exist must not look like "no filter".
        filter.statuses = Some(Vec::new());
        assert_eq!(count(&filter), 0);
        for (id, expected) in [("worker-1", 7), ("slot-1", 7), ("worker-9", 0)] {
            let filter = RunFilter {
                runner_ids: vec![id.to_owned()],
                ..RunFilter::default()
            };
            assert_eq!(count(&filter), expected, "{id}");
        }
    }

    #[test]
    fn a_page_after_the_last_is_the_last() {
        let page = PageOf::new(250, 9, 100);
        assert_eq!((page.page, page.pages), (3, 3));
        assert_eq!((page.start, page.end), (200, 250));
        assert_eq!(page.text(), "Lines 201 to 250 of 250");
        let empty = PageOf::new(0, 1, 100);
        assert_eq!((empty.page, empty.pages, empty.end), (1, 1, 0));
    }

    #[test]
    fn the_last_column_says_what_a_person_asks() {
        let window = window(Vec::new());
        let mut options = TaskConfig::default();
        options.running_concurrency = Some(2);
        options.rate_limit = "60/m".parse().ok();
        let text =
            |run: &Run, error: Option<&str>| Remark::of(run, &window, Some(&options), error).text;

        let failed = ended("a", S::Failed, 5_000);
        let remark = Remark::of(&failed, &window, None, Some("ValueError: empty\nline 2"));
        assert_eq!(
            (remark.text.as_str(), remark.bad),
            ("ValueError: empty", true)
        );
        assert_eq!(remark.full, "ValueError: empty\nline 2");
        assert_eq!(text(&failed, None), "no error is stored");

        assert_eq!(
            text(&recovered("b"), None),
            "worker 3826 died, finished by 3826"
        );
        assert_eq!(text(&ended("c", S::Success, 5_100), None), "waited 5.00 s");
        assert_eq!(text(&waits("d", "media", 0), None), "queue media");

        let retry = |note| {
            let entries = [
                (S::Registered, 0, None),
                (S::Running, 10, None),
                (S::Retry, 20, Some(note)),
            ];
            run("e", "pay", &entries)
        };
        let until = at(90_000);
        let next = retry(HistoryNote::NextAttempt {
            at: Some(until),
            error: Some("TimeoutError: slow".to_owned()),
        });
        assert_eq!(
            text(&next, None),
            "attempt 2 at 12:01:30, after TimeoutError: slow"
        );
        let signal = retry(HistoryNote::Signal {
            name: "approval".to_owned(),
            until: Some(until),
        });
        assert_eq!(text(&signal, None), "signal approval, until 12:01:30");

        let place = [
            (S::Registered, 0, None),
            (S::ConcurrencyControlled, 10, None),
        ];
        assert_eq!(text(&run("f", "pay", &place), None), "a place, 2 at once");
        let mut rated = waits("g", "media", 0);
        let reason = WaitReason::RateLimit(Some("customer 42".to_owned()));
        rated.state = RunState::Waiting(reason);
        assert_eq!(text(&rated, None), "rate limit 60/m, customer 42");
    }

    #[test]
    fn a_recovered_run_that_fails_names_the_attempt_and_the_retries_apart() {
        let next = || {
            Some(HistoryNote::NextAttempt {
                at: None,
                error: None,
            })
        };
        let entries = [
            (S::Registered, 0, None),
            (S::Running, 1_000, None),
            (S::RunningRecovery, 20_000, None),
            (S::Rerouted, 20_001, None),
            (S::Running, 21_000, None),
            (S::Retry, 22_000, next()),
            (S::Running, 23_000, None),
            (S::Failed, 24_000, None),
        ];
        let reason = |run: &Run, max_retries| {
            let mut config = TaskConfig::default();
            config.max_retries = max_retries;
            let facts = Facts {
                worker: &words::id,
                dead_after: 16.0,
                origin: why::Origin::Unknown,
                waiting: None,
                config: Some(&config),
                max_recoveries: None,
                result_size: None,
                error_type: None,
            };
            state_reason(run, run.history.len() - 1, &facts)
        };
        let recovered = run("a", "pay", &entries);
        assert_eq!(recovered.attempts, 3);
        assert_eq!(
            reason(&recovered, 1),
            "attempt 3 failed, its one retry is used"
        );
        assert_eq!(
            reason(&recovered, 3),
            "attempt 3 failed and is not tried again"
        );
        let plain: Vec<_> = [0, 1, 5, 6, 7].map(|index| entries[index].clone()).to_vec();
        assert_eq!(
            reason(&run("b", "pay", &plain), 1),
            "attempt 2 of 2 failed, none left"
        );
    }

    #[test]
    fn a_waiting_run_has_no_worker_and_no_numbers() {
        let window = window(Vec::new());
        let row = RunRow::new(&waits("a", "media", 0), &window, None, None);
        assert_eq!(
            (row.ran.as_str(), row.tries.as_str(), row.worker.as_str()),
            ("–", "–", "–")
        );
        let row = RunRow::new(&ended("b", S::Success, 5_000), &window, None, None);
        assert_eq!(
            (row.ran.as_str(), row.tries.as_str(), row.worker.as_str()),
            ("100 ms", "1", "web-1 · 3826")
        );
        assert_eq!(row.worker_full, "web-1 · 3826, slot slot-1");
        assert_eq!(row.bars.last().unwrap().class, "b-done");
    }

    #[test]
    fn the_graph_counts_submissions_and_failures_in_round_steps() {
        let mut runs: Vec<Run> = (0..3).map(|n| waits(&n.to_string(), "a", 58_200)).collect();
        runs.push(ended("failed", S::Failed, 30_500));
        let runs: Vec<&Run> = runs.iter().collect();
        let graph = Graph::new(&runs, &TimeRange::fixed(at(0), at(60_000)));
        assert_eq!(graph.per, "second");
        assert_eq!(graph.peak.as_deref(), Some("3 in one second"));
        // Near the right end the number stands at the left of its bar.
        assert!(graph.peak_left.is_none() && graph.peak_right.is_some());
        assert_eq!(graph.bars.len(), 3);
        assert_eq!(graph.bars[0].height, percent(HIGHEST / 3.0));
        assert_eq!(graph.bars[1].left, "50.00");
        assert!(graph.bars[1].failed.is_some() && graph.bars[0].failed.is_none());
        assert_eq!(graph.bars[2].height, percent(HIGHEST));

        let day = Graph::new(&runs, &TimeRange::fixed(at(-86_400_000), at(60_000)));
        assert_eq!(day.per, "30 min");
        assert_eq!(day.peak.as_deref(), Some("4 in 30 min"));
        let empty = Graph::new(&[], &TimeRange::fixed(at(0), at(60_000)));
        assert_eq!((empty.bars.len(), empty.peak), (0, None));
    }
}
