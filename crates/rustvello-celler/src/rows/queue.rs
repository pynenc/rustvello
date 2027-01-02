//! Rows of queues, leases and rate limits.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rustvello_core::rate::RateKey;
use rustvello_proto::identifiers::TaskLanguage;
use rustvello_proto::rate::RatePolicy;
use serde::{Deserialize, Serialize};

use crate::id::{Id, Sym};
use crate::map::{Sorted, Spread};
use crate::reindex;
use crate::row::{count, Check, Packed, Row};
use crate::rows::Stat;
use crate::state::{App, Index};

/// Queue, language, task: the entries a worker may ask for as one.
pub type Lane = (Sym, u8, Option<Sym>);

/// Indexes of the rows in this file.
#[derive(Debug, Default, PartialEq)]
pub struct QueueIndex {
    /// Entries a worker can get now, the next one first.
    pub ready: BTreeMap<Lane, Sorted<(Prio, u64)>>,
    /// The first entry of every lane: queue, language, place, task.
    pub heads: BTreeSet<(Sym, u8, Prio, u64, Option<Sym>)>,
    /// Of the ready entries, those whose run somebody waits for: queue, language,
    /// place.
    pub waited: BTreeSet<(Sym, u8, Prio, u64)>,
    /// How many wait for a run, by its [`Id::short`]. Two runs with the same one
    /// both go first, which does no harm.
    waited_runs: BTreeMap<u64, u64>,
    /// Wall time from which an entry is ready, entry.
    pub delayed: BTreeSet<(i64, u64)>,
    /// Store time at which a delivery nobody took ends, entry.
    pub leased: BTreeSet<(i64, u64)>,
    /// [`Id::short`] of the run, entry.
    pub by_run: ByRun,
    /// The runs in the line of a rate limit, by [`Rate::no`].
    pub lines: BTreeMap<u64, LineIndex>,
    /// [`Rate::no`] and its key.
    pub rates: BTreeMap<u64, LineKey>,
    /// Keys that have a line.
    pub with_line: BTreeSet<LineKey>,
    /// Task, runs in line (most first), key: also those without a line.
    pub longest_of_task: BTreeSet<(Arc<str>, Reverse<u64>, Arc<str>)>,
    /// The same over all tasks.
    pub longest: BTreeSet<(Reverse<u64>, LineKey)>,
    pub line_of_task: BTreeMap<Arc<str>, u64>,
    /// `next_at` of the keys without a line.
    pub idle: BTreeSet<(i64, LineKey)>,
    /// When a count of starts is no longer shown, key, period.
    pub starts_end: BTreeSet<(i64, LineKey, i64)>,
}

/// An entry, and where it is among the ready ones when it is ready.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Spot {
    /// First, so that the oldest entry of a run is the smallest.
    no: u64,
    lane: Lane,
    priority: Prio,
}

impl Spot {
    /// Not above any other.
    const LOWEST: Self = Self {
        no: 0,
        lane: (Sym(0), 0, None),
        priority: Prio(i64::MIN),
    };
}

/// The entries of every run. Nearly all have one, so the others stand apart.
#[derive(Debug, Default, PartialEq)]
pub struct ByRun {
    /// The oldest entry.
    first: Spread<u64, Spot>,
    /// Run, entry: all later ones.
    more: BTreeSet<(u64, Spot)>,
}

impl ByRun {
    fn insert(&mut self, (run, entry): (u64, Spot)) {
        let place = self.first.find(&run);
        match self.first.at(place) {
            Some(first) => {
                let later = entry.max(*first);
                *first = entry.min(*first);
                self.more.insert((run, later));
            }
            None => self.first.put(place, run, entry),
        }
    }

    fn remove(&mut self, (run, entry): &(u64, Spot)) {
        if self.more.remove(&(*run, *entry)) {
            return;
        }
        let next = self.more_of(*run).next();
        let place = self.first.find(run);
        if self.first.at(place).copied() != Some(*entry) {
            return;
        }
        if let Some(next) = next {
            self.more.remove(&(*run, next));
            self.first.put(place, *run, next);
        } else {
            self.first.take(place);
        }
    }

    fn more_of(&self, run: u64) -> impl Iterator<Item = Spot> + '_ {
        let more = self.more.range((run, Spot::LOWEST)..);
        more.take_while(move |(of, _)| *of == run)
            .map(|(_, entry)| *entry)
    }

    fn spots(&self, run: u64) -> impl Iterator<Item = Spot> + '_ {
        let first = self.first.get(&run).copied();
        first.into_iter().chain(self.more_of(run))
    }

    /// The entries of the runs with this [`Id::short`], the oldest first.
    pub fn of(&self, run: u64) -> impl Iterator<Item = u64> + '_ {
        self.spots(run).map(|entry| entry.no)
    }
}

/// The line of one rate limit.
#[derive(Debug, Default, PartialEq)]
pub struct LineIndex {
    /// Not-before time, entry.
    pub called: BTreeSet<(i64, u64)>,
    pub waiting: BTreeSet<(Prio, u64)>,
}

/// A priority as a number: the highest one is the smallest, and 0 is 0.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct Prio(i64);

impl Prio {
    pub fn new(priority: f64) -> Self {
        // -0.0 is the same priority as 0.0.
        let bits = (priority + 0.0).to_bits();
        let size = (bits & !SIGN) as i64;
        Self(if bits & SIGN == 0 { -size } else { size })
    }

    pub fn value(self) -> f64 {
        let size = f64::from_bits(self.0.unsigned_abs());
        if self.0 > 0 {
            -size
        } else {
            size
        }
    }
}

const SIGN: u64 = 1 << 63;

/// A language by a number of our own.
pub fn lang(language: TaskLanguage) -> u8 {
    u8::from(language == TaskLanguage::Python)
}

/// Whether a worker can get an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Shown {
    /// Ready again after a delivery that nobody took.
    Ready,
    /// Not before this wall time.
    From(i64),
    /// Delivered; ready again at this store time, unless somebody took the run.
    Leased(i64),
    /// Waits in the line of a rate limit until it is called.
    Waiting,
    /// Its queue is in another system; here is only its place in the line.
    Elsewhere,
    /// Ready since this wall time.
    Since(i64),
}

/// A run in a queue.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    /// From [`crate::rows::Counters::seq`]: older entries go first.
    pub no: u64,
    pub run: Id,
    /// `None`: queued without a task.
    pub task: Option<Sym>,
    /// See [`lang`]; without a task it is work for Rust.
    pub lang: u8,
    pub queue: Sym,
    pub priority: Prio,
    /// How often it was delivered, so that a late answer to an earlier delivery
    /// can be told apart.
    pub delivered: u16,
    pub shown: Shown,
    pub line: Option<Box<InLine>>,
}

/// The place of a run in the line of a rate limit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InLine {
    /// [`Rate::no`].
    pub rate: u64,
    pub since: i64,
    /// Its not-before time; `None` while it waits.
    pub called: Option<i64>,
}

impl Entry {
    /// What a worker gets as the number of this delivery.
    pub fn delivery(&self) -> i64 {
        (self.no << 16) as i64 | i64::from(self.delivered)
    }

    /// The number of the entry of a delivery.
    pub fn no_of(delivery: i64) -> u64 {
        delivery as u64 >> 16
    }

    /// Whether it is in a queue of this store.
    pub fn is_here(&self) -> bool {
        self.shown != Shown::Elsewhere
    }

    fn lane(&self) -> Lane {
        (self.queue, self.lang, self.task)
    }

    /// Whether a worker can get it now.
    pub fn is_ready(&self) -> bool {
        matches!(self.shown, Shown::Ready | Shown::Since(_))
    }
}

impl QueueIndex {
    /// The entry that goes next in a queue.
    pub fn first(&self, queue: Sym, lang: u8) -> Option<(Prio, u64)> {
        let from = (queue, lang, Prio(i64::MIN), 0, None);
        let to = (queue, lang, Prio(i64::MAX), u64::MAX, Some(Sym(u32::MAX)));
        let (_, _, priority, no, _) = self.heads.range(from..=to).next()?;
        Some((*priority, *no))
    }

    /// The same among those whose run somebody waits for.
    pub fn first_waited(&self, queue: Sym, lang: u8) -> Option<(Prio, u64)> {
        let from = (queue, lang, Prio(i64::MIN), 0);
        let to = (queue, lang, Prio(i64::MAX), u64::MAX);
        let (_, _, priority, no) = self.waited.range(from..=to).next()?;
        Some((*priority, *no))
    }

    /// How many entries of a queue a worker of this language could get now, counted
    /// up to `most`.
    pub fn count_ready(&self, queue: Sym, lang: u8, most: usize) -> usize {
        let mut ready = 0;
        let lanes = (queue, lang, None)..=(queue, lang, Some(Sym(u32::MAX)));
        for (_, entries) in self.ready.range(lanes) {
            ready += entries.len();
            if ready >= most {
                return most;
            }
        }
        ready
    }

    /// Ready entries of a queue: of every task and priority the first `few`.
    pub fn firsts(&self, queue: Sym, few: usize) -> impl Iterator<Item = u64> + '_ {
        let lanes = (queue, 0, None)..=(queue, u8::MAX, Some(Sym(u32::MAX)));
        self.ready.range(lanes).flat_map(move |(_, entries)| {
            let groups = std::iter::successors(entries.first(), move |(priority, _)| {
                entries.range((*priority, u64::MAX)..).next()
            });
            groups.flat_map(move |(priority, _)| {
                let group = (*priority, 0)..=(*priority, u64::MAX);
                entries.range(group).take(few).map(|(_, no)| *no)
            })
        })
    }

    /// One more waits for the run, or one less.
    pub(super) fn wait_for(&mut self, run: &Id, up: bool) {
        let short = run.short();
        let was = self.waited_runs.contains_key(&short);
        count(&mut self.waited_runs, short, up);
        if self.waited_runs.contains_key(&short) == was {
            return;
        }
        for Spot { no, lane, priority } in self.by_run.spots(short) {
            let place = (priority, no);
            let entries = self.ready.get(&lane);
            if entries.is_none_or(|all| all.range(place..=place).next().is_none()) {
                continue;
            }
            let entry = (lane.0, lane.1, priority, no);
            if up {
                self.waited.insert(entry);
            } else {
                self.waited.remove(&entry);
            }
        }
    }

    fn change_lane(&mut self, lane: Lane, at: (Prio, u64), put: bool) {
        let entries = self.ready.entry(lane).or_default();
        let before = entries.first().copied();
        if put {
            entries.insert(at);
        } else {
            entries.remove(&at);
        }
        let after = entries.first().copied();
        if entries.is_empty() {
            self.ready.remove(&lane);
        }
        let (queue, lang, task) = lane;
        let head = |(prio, no): (Prio, u64)| (queue, lang, prio, no, task);
        reindex!(self.heads, before.map(head), after.map(head));
    }

    fn change_line(&mut self, entry: &Entry, put: bool) {
        let Some(place) = &entry.line else { return };
        let line = self.lines.entry(place.rate).or_default();
        let _ = match (place.called, put) {
            (Some(due), true) => line.called.insert((due, entry.no)),
            (Some(due), false) => line.called.remove(&(due, entry.no)),
            (None, true) => line.waiting.insert((entry.priority, entry.no)),
            (None, false) => line.waiting.remove(&(entry.priority, entry.no)),
        };
        if line.called.is_empty() && line.waiting.is_empty() {
            self.lines.remove(&place.rate);
        }
    }
}

impl Entry {
    /// What must never be written.
    fn check(old: Option<&Self>, new: Option<&Self>, app: &App) -> Result<(), String> {
        let Some(new) = new else { return Ok(()) };
        if old.is_some_and(|old| old.run != new.run) {
            return Err("an entry stays with its run".to_owned());
        }
        if let Some(line) = &new.line {
            if !app.index().queue.rates.contains_key(&line.rate) {
                return Err("it is in the line of a limit that does not exist".to_owned());
            }
        }
        let waits = new.line.as_ref().is_some_and(|line| line.called.is_none());
        match new.shown {
            Shown::Waiting if !waits => Err("only a run in a line waits to be called".to_owned()),
            Shown::Ready | Shown::Since(_) | Shown::From(_) | Shown::Leased(_) if waits => {
                Err("a run that was not called is not offered".to_owned())
            }
            Shown::Elsewhere if new.line.is_none() => {
                Err("a run that is queued elsewhere has only a place in a line".to_owned())
            }
            Shown::Ready | Shown::Since(_)
                if app
                    .see::<Stat>(&new.run)
                    .is_some_and(|stat| stat.status.is_final()) =>
            {
                Err("a run that ended is not queued again".to_owned())
            }
            _ => Ok(()),
        }
    }
}

impl Row for Entry {
    type Key = u64;
    type Kept = Self;
    const SPREAD: bool = true;
    const CHECK: Option<Check<Self>> = Some(Self::check);
    fn key(&self) -> u64 {
        self.no
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let queue = &mut index.queue;
        let lane = |entry: &Self| {
            let place = (entry.priority, entry.no);
            entry.is_ready().then(|| (entry.lane(), place))
        };
        let (was, is) = (old.and_then(lane), new.and_then(lane));
        if was != is {
            if let Some((lane, at)) = was {
                queue.change_lane(lane, at, false);
            }
            if let Some((lane, at)) = is {
                queue.change_lane(lane, at, true);
            }
        }
        let waited = |entry: &Self| {
            let is_waited = entry.is_ready() && queue.waited_runs.contains_key(&entry.run.short());
            is_waited.then_some((entry.queue, entry.lang, entry.priority, entry.no))
        };
        let (was, is) = (old.and_then(waited), new.and_then(waited));
        reindex!(queue.waited, was, is);
        let delayed = |entry: &Self| match entry.shown {
            Shown::From(time) => Some((time, entry.no)),
            _ => None,
        };
        reindex!(queue.delayed, old.and_then(delayed), new.and_then(delayed));
        let leased = |entry: &Self| match entry.shown {
            Shown::Leased(time) => Some((time, entry.no)),
            _ => None,
        };
        reindex!(queue.leased, old.and_then(leased), new.and_then(leased));
        let run = |entry: &Self| {
            let spot = Spot {
                no: entry.no,
                lane: entry.lane(),
                priority: entry.priority,
            };
            (entry.run.short(), spot)
        };
        reindex!(queue.by_run, old.map(run), new.map(run));
        let in_line = |entry: &&Self| entry.line.is_some();
        let (was, is) = (old.filter(in_line), new.filter(in_line));
        if was.is_some() != is.is_some() {
            if let Some(entry) = was.or(is) {
                index.work.hold_back(&entry.run, is.is_some());
            }
        }
        let same = old.and_then(|entry| entry.line.as_deref())
            == new.and_then(|entry| entry.line.as_deref())
            && old.map(|entry| entry.priority) == new.map(|entry| entry.priority);
        if !same {
            if let Some(old) = old {
                queue.change_line(old, false);
            }
            if let Some(new) = new {
                queue.change_line(new, true);
            }
        }
    }
}

/// What one rate limit counts. The task as text, because the lists are in the
/// order of `(task id as text, key)`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LineKey {
    pub task: Arc<str>,
    pub key: Arc<str>,
}

impl From<&RateKey> for LineKey {
    fn from(key: &RateKey) -> Self {
        Self {
            task: Arc::from(key.task_id.to_string()),
            key: Arc::from(key.key.as_str()),
        }
    }
}

/// The state of one rate limit, and how many runs stand in its line.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Rate {
    pub at: LineKey,
    /// Its short name in the entries.
    pub no: u64,
    pub label: Box<str>,
    pub policy: RatePolicy,
    pub next_at: i64,
    /// Always the numbers of [`LineIndex`]; here for the lists by length.
    pub called: u32,
    pub waiting: u64,
}

impl Rate {
    pub fn line(&self) -> u64 {
        u64::from(self.called) + self.waiting
    }
}

impl Rate {
    /// What must never be written.
    fn check(old: Option<&Self>, new: Option<&Self>, app: &App) -> Result<(), String> {
        match (old, new) {
            (Some(old), Some(new)) if old.no != new.no => {
                Err("a limit keeps its number".to_owned())
            }
            (Some(old), None) if app.index().queue.lines.contains_key(&old.no) => {
                Err("runs stand in its line".to_owned())
            }
            _ => Ok(()),
        }
    }
}

impl Row for Rate {
    type Key = LineKey;
    type Kept = Self;
    const CHECK: Option<Check<Self>> = Some(Self::check);
    fn key(&self) -> LineKey {
        self.at.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let queue = &mut index.queue;
        if old.map(|rate| rate.no) != new.map(|rate| rate.no) {
            if let Some(old) = old {
                queue.rates.remove(&old.no);
            }
            if let Some(new) = new {
                queue.rates.insert(new.no, new.at.clone());
            }
        }
        let idle = |rate: &Self| (rate.line() == 0).then(|| (rate.next_at, rate.at.clone()));
        reindex!(queue.idle, old.and_then(idle), new.and_then(idle));
        if old.map(Self::line) == new.map(Self::line) {
            return;
        }
        let with_line = |rate: &Self| (rate.line() > 0).then(|| rate.at.clone());
        reindex!(
            queue.with_line,
            old.and_then(with_line),
            new.and_then(with_line)
        );
        let of_task = |rate: &Self| {
            let LineKey { task, key } = &rate.at;
            (Arc::clone(task), Reverse(rate.line()), Arc::clone(key))
        };
        reindex!(queue.longest_of_task, old.map(of_task), new.map(of_task));
        let longest = |rate: &Self| (Reverse(rate.line()), rate.at.clone());
        reindex!(queue.longest, old.map(longest), new.map(longest));
        if let Some(rate) = new.or(old) {
            let sum = queue
                .line_of_task
                .entry(Arc::clone(&rate.at.task))
                .or_default();
            *sum = (*sum + new.map_or(0, Self::line)).saturating_sub(old.map_or(0, Self::line));
            if *sum == 0 {
                queue.line_of_task.remove(&rate.at.task);
            }
        }
    }
}

/// Starts of one rate limit in one period, for people.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RateStarts {
    pub at: LineKey,
    /// Start of the period.
    pub window: i64,
    pub starts: u64,
    /// When nobody asks for it any more.
    pub end: i64,
}

impl Row for RateStarts {
    type Key = (LineKey, i64);
    type Kept = Packed;
    fn key(&self) -> (LineKey, i64) {
        (self.at.clone(), self.window)
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let end = |starts: &Self| (starts.end, starts.at.clone(), starts.window);
        reindex!(index.queue.starts_end, old.map(end), new.map(end));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_higher_priority_goes_first_and_comes_back_as_it_was() {
        let falling = [1e300, 2.5, 1.0, 1e-9, 0.0, -1e-9, -1.0, -7.25, -1e300];
        for pair in falling.windows(2) {
            assert!(Prio::new(pair[0]) < Prio::new(pair[1]), "{pair:?}");
        }
        for priority in falling {
            assert_eq!(Prio::new(priority).value().to_bits(), priority.to_bits());
        }
        assert_eq!(Prio::new(-0.0), Prio::new(0.0));
        assert_eq!(Prio::new(0.0), Prio(0));
    }

    #[test]
    fn a_delivery_names_its_entry() {
        let entry = Entry {
            no: 1 << 40,
            run: Id::new("run"),
            task: None,
            lang: 0,
            queue: Sym(1),
            priority: Prio::default(),
            delivered: u16::MAX,
            shown: Shown::Ready,
            line: None,
        };
        assert_eq!(Entry::no_of(entry.delivery()), 1 << 40);
        assert!(entry.delivery() > 0);
    }
}
