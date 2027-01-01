//! Lists in pages: how every store hands out what can be long.
//!
//! - The type holds the limit, not the caller: a [`PageSize`] is 1 to 1,000.
//! - A page begins after the last line of the page before (a cursor), never at a
//!   number of lines to skip. So page 1,000 costs what page 1 costs, and a line that is
//!   added or removed meanwhile moves no other line.
//! - Lines are ordered by a time that never changes, then by id, both in the same
//!   direction: one index read backwards gives "newest first". Ids are compared byte
//!   by byte, not by the rules of a language.
//! - A cursor names a place, not a line. It still works when its line is gone.
//! - A store asks its database for [`PageSize::and_one`] lines. The extra line only says
//!   that there is more ([`Page::of`]).
//!
//! A count stops too ([`Count`]): people read "10,000+" as well as an exact number.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::WorkflowIdentity;
use rustvello_proto::status::InvocationStatus;
use rustvello_proto::trigger::TriggerRunId;
use serde::{Deserialize, Serialize};

/// Most lines of one page.
pub const MAX_PAGE: usize = 1000;

/// Most ids one batch read gets, such as
/// [`get_invocations`](crate::state_backend::StateBackendCore::get_invocations). A
/// caller with more asks again with the next ones.
pub const MAX_BATCH_IDS: usize = 500;

/// Where a count for people stops.
pub const COUNT_MOST: u64 = 10_000;

/// How many lines a page may have: 1 to [`MAX_PAGE`], whatever was asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "usize", into = "usize")]
pub struct PageSize(u16);

impl PageSize {
    pub const MAX: Self = Self(MAX_PAGE as u16);

    pub fn new(lines: usize) -> Self {
        Self(lines.clamp(1, MAX_PAGE) as u16)
    }

    pub fn get(self) -> usize {
        usize::from(self.0)
    }

    /// One line more than the page: whether it exists says if there is a next page.
    pub fn and_one(self) -> usize {
        self.get() + 1
    }
}

impl Default for PageSize {
    fn default() -> Self {
        Self(50)
    }
}

impl From<usize> for PageSize {
    fn from(lines: usize) -> Self {
        Self::new(lines)
    }
}

impl From<PageSize> for usize {
    fn from(size: PageSize) -> Self {
        size.get()
    }
}

/// Direction of a list, for the time and the id of its lines alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Order {
    OldestFirst,
    NewestFirst,
}

/// Some lines of a list, and where the next ones begin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Page<T, C> {
    pub items: Vec<T>,
    /// Pass it as `after` for the next page. `None`: this was the last one.
    pub next: Option<C>,
}

impl<T, C> Page<T, C> {
    pub fn empty() -> Self {
        Self {
            items: Vec::new(),
            next: None,
        }
    }

    /// From the lines of a query for [`PageSize::and_one`] of them, in their order.
    pub fn of(mut items: Vec<T>, size: PageSize, cursor: impl FnOnce(&T) -> C) -> Self {
        let more = items.len() > size.get();
        items.truncate(size.get());
        let next = if more { items.last().map(cursor) } else { None };
        Self { items, next }
    }

    /// The same page with other lines.
    pub fn map<U>(self, line: impl FnMut(T) -> U) -> Page<U, C> {
        Page {
            items: self.items.into_iter().map(line).collect(),
            next: self.next,
        }
    }
}

impl<T, C: Ord> Page<T, C> {
    /// One page out of `items` in any order, for a store that has them all at hand.
    /// Cheap for short lists only: it looks at each of them.
    pub fn pick(
        items: impl IntoIterator<Item = T>,
        after: Option<&C>,
        size: PageSize,
        order: Order,
        cursor: impl Fn(&T) -> C,
    ) -> Self {
        let mut lines: Vec<(C, T)> = items
            .into_iter()
            .map(|item| (cursor(&item), item))
            .filter(|(place, _)| {
                after.is_none_or(|after| match order {
                    Order::OldestFirst => place > after,
                    Order::NewestFirst => place < after,
                })
            })
            .collect();
        lines.sort_by(|(left, _), (right, _)| match order {
            Order::OldestFirst => left.cmp(right),
            Order::NewestFirst => right.cmp(left),
        });
        let more = lines.len() > size.get();
        lines.truncate(size.get());
        let (mut places, items): (Vec<C>, Vec<T>) = lines.into_iter().unzip();
        let next = if more { places.pop() } else { None };
        Self { items, next }
    }
}

/// How many there are. A store stops counting at a limit, so that the answer costs
/// the same with a million lines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Count {
    Exact(u64),
    /// This many and more: the store did not count further.
    AtLeast(u64),
}

impl Count {
    /// From a count that went no further than one more than `most`.
    pub fn up_to(found: u64, most: u64) -> Self {
        if found > most {
            Self::AtLeast(most)
        } else {
            Self::Exact(found)
        }
    }

    pub fn number(self) -> u64 {
        match self {
            Self::Exact(number) | Self::AtLeast(number) => number,
        }
    }
}

// ---------------------------------------------------------------------------
// Cursors
// ---------------------------------------------------------------------------

/// A text that is no cursor, for example from an address somebody changed by hand.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{text:?} names no place in this list; start again at its first page")]
pub struct ParseCursorError {
    text: String,
}

/// Nanoseconds since 1970: a rounded time would name another place.
fn nanos(at: DateTime<Utc>) -> i128 {
    i128::from(at.timestamp()) * 1_000_000_000 + i128::from(at.timestamp_subsec_nanos())
}

fn parse(text: &str) -> Result<(DateTime<Utc>, &str), ParseCursorError> {
    let read = || {
        let (at, id) = text.split_once('_')?;
        let at: i128 = at.parse().ok()?;
        let seconds = i64::try_from(at.div_euclid(1_000_000_000)).ok()?;
        let rest = u32::try_from(at.rem_euclid(1_000_000_000)).ok()?;
        Some((DateTime::from_timestamp(seconds, rest)?, id))
    };
    read().ok_or_else(|| ParseCursorError {
        text: text.to_owned(),
    })
}

/// A place in a list by time, then id. Its text form is safe in an address as long as
/// the id is.
macro_rules! cursor {
    ($(#[$doc:meta])* $name:ident { $at:ident, $id:ident: $kind:ty }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub struct $name {
            pub $at: DateTime<Utc>,
            pub $id: $kind,
        }

        impl $name {
            pub fn new($at: DateTime<Utc>, $id: $kind) -> Self {
                Self { $at, $id }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}_{}", nanos(self.$at), self.$id)
            }
        }

        impl FromStr for $name {
            type Err = ParseCursorError;

            fn from_str(text: &str) -> Result<Self, Self::Err> {
                let (at, id) = parse(text)?;
                Ok(Self::new(at, <$kind>::from(id)))
            }
        }
    };
}

cursor! {
    /// Place in a list of runs by the time they were submitted.
    RunCursor { submitted, id: InvocationId }
}

cursor! {
    /// Place in a list of runs by the time they are in their status, or are parked.
    SinceCursor { since, id: InvocationId }
}

cursor! {
    /// Place in a history. `entry` is what the store tells entries of the same time
    /// apart by, such as a row number; only the store that wrote it reads it.
    HistoryCursor { at, entry: String }
}

cursor! {
    /// Place in the list of events.
    EventCursor { at, id: String }
}

cursor! {
    /// Place in a list of trigger runs.
    TriggerRunCursor { claimed, id: TriggerRunId }
}

cursor! {
    /// Place in a list of workflow runs.
    WorkflowRunCursor { started, id: InvocationId }
}

cursor! {
    /// Place in the list of turns of the atomic service.
    TurnCursor { started, runner: RunnerId }
}

// ---------------------------------------------------------------------------
// Runs
// ---------------------------------------------------------------------------

/// Which runs; what is empty does not filter.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunFilter {
    pub task: Option<TaskId>,
    pub call: Option<CallId>,
    /// Any of these.
    pub statuses: Vec<InvocationStatus>,
}

impl RunFilter {
    pub fn of_task(task: TaskId) -> Self {
        Self {
            task: Some(task),
            ..Self::default()
        }
    }

    pub fn of_call(call: CallId) -> Self {
        Self {
            call: Some(call),
            ..Self::default()
        }
    }

    pub fn with_statuses(mut self, statuses: &[InvocationStatus]) -> Self {
        self.statuses = statuses.to_vec();
        self
    }

    /// Whether a run in this status fits.
    pub fn takes(&self, status: InvocationStatus) -> bool {
        self.statuses.is_empty() || self.statuses.contains(&status)
    }
}

/// One line of a list of runs: all that a list shows without a second question.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRow {
    pub invocation_id: InvocationId,
    pub task_id: TaskId,
    pub call_id: CallId,
    pub status: InvocationStatus,
    /// When it got this status.
    pub since: DateTime<Utc>,
    /// The worker that has it.
    pub runner_id: Option<RunnerId>,
    pub submitted: DateTime<Utc>,
}

impl RunRow {
    pub fn cursor(&self) -> RunCursor {
        RunCursor::new(self.submitted, self.invocation_id.clone())
    }
}

/// The runs that belong to another one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunsOf {
    /// Those that this run submitted itself.
    Parent(InvocationId),
    /// All members of this workflow.
    Workflow(InvocationId),
}

/// A run without news for too long; see
/// [`stale_runs`](crate::orchestrator::OrchestratorRecovery::stale_runs).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StaleRun {
    pub invocation_id: InvocationId,
    /// When it got its status.
    pub since: DateTime<Utc>,
}

impl StaleRun {
    pub fn cursor(&self) -> SinceCursor {
        SinceCursor::new(self.since, self.invocation_id.clone())
    }
}

/// One run of a workflow type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowRun {
    pub workflow: WorkflowIdentity,
    /// When the store first heard of it.
    pub started: DateTime<Utc>,
}

impl WorkflowRun {
    pub fn cursor(&self) -> WorkflowRunCursor {
        WorkflowRunCursor::new(self.started, self.workflow.workflow_id.clone())
    }
}

// ---------------------------------------------------------------------------
// Time, workers, events
// ---------------------------------------------------------------------------

/// From `start` to `end`, both included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeRange {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

impl TimeRange {
    pub fn new(start: DateTime<Utc>, end: DateTime<Utc>) -> Self {
        Self { start, end }
    }

    pub fn has(&self, at: DateTime<Utc>) -> bool {
        self.start <= at && at <= self.end
    }
}

/// Which workers, by their sign of life.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveRunnerFilter {
    /// With a sign of life in this last stretch of time.
    pub seen_within: Duration,
    /// `Some(true)`: only whole workers. `Some(false)`: only the slots inside them.
    pub can_run_atomic_service: Option<bool>,
}

/// Which stored worker contexts; what is empty does not filter.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerFilter {
    /// Only the slots of this worker.
    pub parent: Option<String>,
    /// The id starts with exactly this text: `%`, `*` and `.` are plain letters.
    pub id_prefix: Option<String>,
}

/// Which events; what is empty does not filter.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventFilter {
    pub event_code: Option<String>,
    pub emitted_by: Option<InvocationId>,
    pub start: Option<DateTime<Utc>>,
    pub end: Option<DateTime<Utc>>,
    /// Whether some condition took the event.
    pub matched: Option<bool>,
    /// Whether it started a run.
    pub triggered: Option<bool>,
}

/// Which trigger runs; what is empty does not filter.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggerRunFilter {
    pub event_id: Option<String>,
    /// A run whose end or status took part.
    pub source: Option<InvocationId>,
    /// The run that was started.
    pub started: Option<InvocationId>,
    pub start: Option<DateTime<Utc>>,
    pub end: Option<DateTime<Utc>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 7).unwrap()
    }

    #[test]
    fn a_page_is_never_larger_than_its_type_allows() {
        assert_eq!(PageSize::new(0).get(), 1);
        assert_eq!(PageSize::new(1_000_000).get(), MAX_PAGE);
        assert_eq!(PageSize::MAX.get(), MAX_PAGE);
        let sent: PageSize = serde_json::from_str("1000000").unwrap();
        assert_eq!(sent, PageSize::MAX, "also when it comes over the network");
    }

    #[test]
    fn a_page_knows_whether_there_is_more() {
        let size = PageSize::new(2);
        let page = Page::of(vec![1, 2, 3], size, |n| *n);
        assert_eq!((page.items, page.next), (vec![1, 2], Some(2)));
        let page = Page::of(vec![1, 2], size, |n| *n);
        assert_eq!((page.items, page.next), (vec![1, 2], None));
    }

    #[test]
    fn pages_out_of_any_order_give_each_line_once() {
        let numbers = [3, 1, 5, 2, 4];
        let size = PageSize::new(2);
        let mut seen = Vec::new();
        let mut after = None;
        loop {
            let page = Page::pick(numbers, after.as_ref(), size, Order::NewestFirst, |n| *n);
            seen.extend(page.items);
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(seen, [5, 4, 3, 2, 1]);
        let page = Page::pick(numbers, Some(&3), size, Order::OldestFirst, |n| *n);
        assert_eq!((page.items, page.next), (vec![4, 5], None));
    }

    #[test]
    fn a_count_says_where_it_stopped() {
        assert_eq!(Count::up_to(2, 3), Count::Exact(2));
        assert_eq!(Count::up_to(3, 3), Count::Exact(3));
        assert_eq!(Count::up_to(4, 3), Count::AtLeast(3));
    }

    #[test]
    fn a_cursor_survives_an_address() {
        for seconds in [-5, 0, 1_800_000_000] {
            let cursor = RunCursor::new(at(seconds), InvocationId::from("a_b-1"));
            assert_eq!(cursor.to_string().parse(), Ok(cursor));
        }
        let entry = HistoryCursor::new(at(1), "17".to_owned());
        assert_eq!(entry.to_string().parse(), Ok(entry));
        for text in ["", "7", "x_y", "99999999999999999999999999999999_a"] {
            assert!(text.parse::<RunCursor>().is_err(), "{text}");
        }
    }

    #[test]
    fn cursors_are_ordered_by_time_then_id() {
        let place = |seconds, id: &str| RunCursor::new(at(seconds), InvocationId::from(id));
        assert!(place(1, "z") < place(2, "a"));
        assert!(place(2, "a") < place(2, "b"));
    }
}
