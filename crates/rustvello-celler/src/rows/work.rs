//! Rows of waits, places, parked runs and workers.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rustvello_proto::call::SerializedArguments;
use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_128;

use crate::id::{Id, Sym};
use crate::reindex;
use crate::row::{count, Packed, Row};
use crate::state::Index;

/// Indexes of the rows in this file.
#[derive(Debug, Default, PartialEq)]
pub struct WorkIndex {
    /// Who waits, for which run.
    pub waits_of: BTreeSet<(Id, Id)>,
    /// Runs somebody waits for, and how many wait.
    pub waited_for: BTreeMap<Id, u64>,
    /// Runs that a limit makes wait: how many rows say so, their entry in a line or
    /// their status.
    pub held_back: BTreeMap<Id, u64>,
    /// Runs somebody waits for and no limit holds back.
    pub wanted: BTreeSet<Id>,
    /// Task, one argument the limit counts or the hash of all of them
    /// ([`Self::key_of_places`]), run that has a place.
    pub places: BTreeSet<(Sym, u128, Id)>,
    /// Places by each of their arguments.
    pub places_with: BTreeMap<(Sym, u128), u64>,
    /// Places by all their arguments together ([`Place::whole`]).
    pub places_whole: BTreeMap<(Sym, u128), u64>,
    /// Places of a task by their number of arguments.
    pub places_wide: BTreeMap<(Sym, usize), u64>,
    /// Store time at which it was confirmed, run: places that may be left over.
    pub loose: BTreeSet<(i64, Id)>,
    /// Task, concurrency key, arrival, number, run.
    pub parked: BTreeSet<(Sym, Arc<str>, i64, u64, Id)>,
    pub parked_keys: BTreeMap<(Sym, Arc<str>), u64>,
    /// The same with the hash of their arguments ([`whole`]) before the key.
    pub parked_with: BTreeMap<(Sym, u128, Arc<str>), u64>,
    /// Store time of the last sign of life, worker.
    pub beats: BTreeSet<(i64, Id)>,
    /// Start of the runs of the global service, number: the newest first.
    pub services: BTreeSet<(Reverse<i64>, Reverse<u64>)>,
    /// Removed runs: their id ([`Id::short`]), number.
    pub removed: BTreeSet<(u64, u64)>,
}

impl WorkIndex {
    /// Whether all places of a task have so many arguments. They differ when its limit was
    /// changed a moment ago. `None`: it has no places.
    pub fn are_alike(&self, task: Sym, arguments: usize) -> Option<bool> {
        let mut widths = self.places_wide.range((task, 0)..=(task, usize::MAX));
        let ((_, width), _) = widths.next()?;
        Some(*width == arguments && widths.next().is_none())
    }

    /// Under which key of [`Self::places`] the places with all these arguments are, and
    /// whether no others are there. `None`: there are none.
    pub fn key_of_places(&self, task: Sym, asked: &[u128]) -> Option<(u128, bool)> {
        let are_alike = self.are_alike(task, asked.len())?;
        match asked {
            [pair] => Some((*pair, true)),
            _ if are_alike => Some((whole(asked), true)),
            _ => {
                let many = |pair: &u128| self.places_with.get(&(task, *pair)).copied();
                let rarest = asked.iter().min_by_key(|pair| many(pair).unwrap_or(0));
                rarest.map(|pair| (*pair, false))
            }
        }
    }

    /// A limit makes the run wait, or no longer does.
    pub(super) fn hold_back(&mut self, run: &Id, up: bool) {
        count(&mut self.held_back, run.clone(), up);
        self.set_wanted(run);
    }

    fn set_wanted(&mut self, run: &Id) {
        if self.waited_for.contains_key(run) && !self.held_back.contains_key(run) {
            self.wanted.insert(run.clone());
        } else {
            self.wanted.remove(run);
        }
    }
}

/// A run waits for the result of another one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Wait {
    pub on: Id,
    pub waiter: Id,
}

impl Row for Wait {
    type Key = (Id, Id);
    type Kept = Self;
    fn key(&self) -> (Id, Id) {
        (self.on.clone(), self.waiter.clone())
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let work = &mut index.work;
        let pair = |wait: &Self| (wait.waiter.clone(), wait.on.clone());
        reindex!(work.waits_of, old.map(pair), new.map(pair));
        if let Some(old) = old {
            count(&mut work.waited_for, old.on.clone(), false);
            work.set_wanted(&old.on);
            index.queue.wait_for(&old.on, false);
        }
        if let Some(new) = new {
            count(&mut work.waited_for, new.on.clone(), true);
            work.set_wanted(&new.on);
            index.queue.wait_for(&new.on, true);
        }
    }
}

/// The arguments a concurrency limit counts, each as a hash, in the order of the
/// hashes.
pub fn pairs(arguments: &SerializedArguments) -> Vec<u128> {
    let mut pairs: Vec<u128> = arguments
        .cc_arg_pairs()
        .iter()
        .map(|(name, value)| {
            let mut text = Vec::with_capacity(8 + name.len() + value.len());
            text.extend_from_slice(&(name.len() as u64).to_le_bytes());
            text.extend_from_slice(name.as_bytes());
            text.extend_from_slice(value.as_bytes());
            xxh3_128(&text)
        })
        .collect();
    pairs.sort_unstable();
    pairs
}

/// All arguments of a place as one hash.
pub fn whole(pairs: &[u128]) -> u128 {
    let bytes: Vec<u8> = pairs.iter().flat_map(|pair| pair.to_le_bytes()).collect();
    xxh3_128(&bytes)
}

/// A place under a concurrency limit, taken by a run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Place {
    pub run: Id,
    pub task: Sym,
    /// See [`pairs`].
    pub pairs: Vec<u128>,
    /// Store time at which it was taken or confirmed.
    pub at: i64,
    /// Its run may be over: maintenance looks at it.
    pub loose: bool,
}

impl Place {
    fn whole(&self) -> u128 {
        whole(&self.pairs)
    }

    /// See [`WorkIndex::places`]. One argument alone is the key of all of them too.
    fn keys(&self) -> impl Iterator<Item = u128> + '_ {
        let all = (self.pairs.len() != 1).then(|| self.whole());
        self.pairs.iter().copied().chain(all)
    }
}

impl Row for Place {
    type Key = Id;
    type Kept = Self;
    fn key(&self) -> Id {
        self.run.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let work = &mut index.work;
        let loose = |place: &Self| place.loose.then(|| (place.at, place.run.clone()));
        reindex!(work.loose, old.and_then(loose), new.and_then(loose));
        let what = |place: &Self| (place.task, place.pairs.clone());
        if old.map(what) == new.map(what) {
            return;
        }
        for (place, up) in old
            .map(|old| (old, false))
            .into_iter()
            .chain(new.map(|new| (new, true)))
        {
            for key in place.keys() {
                let entry = (place.task, key, place.run.clone());
                if up {
                    work.places.insert(entry);
                } else {
                    work.places.remove(&entry);
                }
            }
            for pair in &place.pairs {
                count(&mut work.places_with, (place.task, *pair), up);
            }
            count(&mut work.places_whole, (place.task, place.whole()), up);
            count(&mut work.places_wide, (place.task, place.pairs.len()), up);
        }
    }
}

/// A run that its concurrency limit refused, until a place is free.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Parked {
    pub run: Id,
    pub task: Sym,
    pub key: Arc<str>,
    pub at: i64,
    /// From [`crate::rows::Counters::seq`]: the order of those parked at one time.
    pub seq: u64,
    /// Its arguments that the limit counts ([`whole`]).
    pub whole: u128,
    /// The `ParkedInvocation` as JSON.
    pub json: Box<str>,
}

impl Row for Parked {
    type Key = Id;
    type Kept = Packed;
    fn key(&self) -> Id {
        self.run.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let work = &mut index.work;
        let place = |parked: &Self| {
            (
                parked.task,
                Arc::clone(&parked.key),
                parked.at,
                parked.seq,
                parked.run.clone(),
            )
        };
        reindex!(work.parked, old.map(place), new.map(place));
        let key = |parked: &Self| (parked.task, parked.whole, Arc::clone(&parked.key));
        let (old, new) = (old.map(key), new.map(key));
        if old == new {
            return;
        }
        for (key, up) in [(old, false), (new, true)] {
            let Some((task, whole, key)) = key else {
                continue;
            };
            count(&mut work.parked_keys, (task, Arc::clone(&key)), up);
            count(&mut work.parked_with, (task, whole, key), up);
        }
    }
}

/// A worker and its signs of life.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Worker {
    pub id: Id,
    pub created: i64,
    /// Wall time of its last sign of life, for people.
    pub seen: i64,
    /// The same in store time: decides whether it is dead.
    pub beat: i64,
    pub runs_service: bool,
    pub service_start: Option<i64>,
    pub service_end: Option<i64>,
}

impl Row for Worker {
    type Key = Id;
    type Kept = Self;
    fn key(&self) -> Id {
        self.id.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let work = &mut index.work;
        let beat = |worker: &Self| (worker.beat, worker.id.clone());
        reindex!(work.beats, old.map(beat), new.map(beat));
    }
}

/// One run of the global service, for the timeline of the monitor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Service {
    /// From [`crate::rows::Counters::seq`].
    pub no: u64,
    pub worker: Id,
    pub start: i64,
    pub end: i64,
}

impl Row for Service {
    type Key = u64;
    type Kept = Self;
    fn key(&self) -> u64 {
        self.no
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let time = |service: &Self| (Reverse(service.start), Reverse(service.no));
        reindex!(index.work.services, old.map(time), new.map(time));
    }
}

/// A run that was removed, alone or with all others: nobody may submit its id
/// again. SQLite forgets the id of one removed alone ([`crate::calls::removed`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Removed {
    /// From [`crate::rows::Counters::seq`]: the first row is the oldest.
    pub no: u64,
    pub at: i64,
    pub run: Id,
}

impl Row for Removed {
    type Key = u64;
    type Kept = Self;
    fn key(&self) -> u64 {
        self.no
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let id = |removed: &Self| (removed.run.short(), removed.no);
        reindex!(index.work.removed, old.map(id), new.map(id));
    }
}
