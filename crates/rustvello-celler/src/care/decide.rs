//! What to do for a store, worked out from what its keepers say and from what
//! was seen in the turns before. No clock, no network: a table can test it.
//!
//! What a keeper can see to alone it does by itself (`own`). Here is what needs a look
//! at all of them.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use rustvello_core::store_story::{Footing, Risk};
use serde::{Deserialize, Serialize};

use crate::keeper::{KeeperRole, KeeperStatus, Line, StoreStatus};
use crate::net::AdminAsk;

// Times in seconds.
const MINUTE: i64 = 60;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;

/// A turn sooner than this after the last one does nothing: the apps of a store
/// each have a runner with a turn.
const TOO_SOON: i64 = 8;
/// Turns further apart than this are not in a row.
const IN_A_ROW: i64 = 2 * MINUTE;

/// So many times as long as the fastest other one: this disk is slow ..
const SLOWER: u64 = 5;
/// .. when it also takes at least this long, microseconds. Between two fast disks
/// there is nothing to win.
const SLOW: u64 = 10_000;
/// Fewer flushes than this say nothing about a disk.
const FLUSHES: u64 = 5;
/// .. unless they took this long all together, microseconds.
const LONG: u64 = 1_000_000;
/// The writer moves only after so many bad turns in a row.
const BAD_TURNS: u32 = 2;
/// The pause between two moves. It doubles with each move of the last hours ..
const PAUSE: i64 = 10 * MINUTE;
/// .. up to eight times.
const PAUSE_DOUBLES: usize = 3;
const MOVES_COUNT: i64 = 3 * HOUR;
/// A keeper that was slow, on memory or away gets the writer only after so long.
const CALM: i64 = 10 * MINUTE;
/// One frame is always on its way, and one is just confirmed. That the copy has
/// everything is checked again by the writer at the moment it hands over.
const NEAR: u64 = 2;

const ONE_PLACE: i64 = 10 * MINUTE;
const TELL_PAUSE: i64 = HOUR;
/// Percent of what may be only in memory.
const REFUGE_FULL: u64 = 70;
/// The room on a disk is compared with that of at least so long ago.
const DISK_LOOK: i64 = 30 * MINUTE;
/// A smaller loss of room is the usual up and down of files.
const DISK_FELL: u64 = 512 << 20;

fn seconds(from: DateTime<Utc>, to: DateTime<Utc>) -> i64 {
    (to - from).num_seconds()
}

pub(super) fn over(part: u64, whole: u64, percent: u64) -> bool {
    u128::from(part) * 100 > u128::from(whole) * u128::from(percent)
}

fn mib(bytes: u64) -> u64 {
    bytes >> 20
}

fn millis(micros: u64) -> String {
    format!("{}.{} ms", micros / 1_000, micros % 1_000 / 100)
}

// --- What the turns before know ---

/// What the next turn has to know. It is kept in the store, because the next
/// turn is that of another runner.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Memory {
    /// Counts the turns. Who decided on an older one comes too late.
    pub turn: u64,
    pub looked_at: Option<DateTime<Utc>>,
    /// The runner that looked then.
    pub by: String,
    pub risk: Risk,
    /// By address.
    pub keepers: BTreeMap<String, Known>,
    /// When the writer was moved, oldest first.
    pub moves: Vec<DateTime<Utc>>,
    pub one_place_since: Option<DateTime<Utc>>,
    /// What a person was told in the last hour, and when.
    pub told: BTreeMap<String, DateTime<Utc>>,
}

/// One keeper as it was.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Known {
    pub seen: Option<DateTime<Utc>>,
    /// Turns in a row in which its disk was slow, or its answers stood on memory.
    pub bad_turns: u32,
    /// When that, or that it did not answer, was seen last.
    pub bad_at: Option<DateTime<Utc>>,
    pub counted: Option<Counted>,
    /// The room on its disk: some time ago, and the next one to compare with.
    pub room: Option<Room>,
    pub next_room: Option<Room>,
}

/// Its counters, which only go up while its process lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Counted {
    pub at: DateTime<Utc>,
    pub flushes: u64,
    pub flush_micros: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Room {
    pub at: DateTime<Utc>,
    pub bytes: u64,
}

impl Memory {
    /// Somebody looked a moment ago.
    pub fn is_fresh(&self, now: DateTime<Utc>) -> bool {
        let looked = self.looked_at.map(|at| seconds(at, now));
        // A clock that went back must not stop the care.
        looked.is_some_and(|ago| (0..TOO_SOON).contains(&ago))
    }
}

// --- What is seen now ---

/// One keeper as it is seen in this turn.
#[derive(Debug, Clone, Default)]
pub(crate) struct Look {
    pub address: String,
    /// `None`: it did not answer.
    pub status: Option<KeeperStatus>,
    /// The mean flush since the turn before.
    pub flush_micros: Option<u64>,
}

impl Look {
    pub fn away(address: String) -> Self {
        Self {
            address,
            ..Self::default()
        }
    }

    /// What its counters did since the turn before `now`.
    pub fn of(status: KeeperStatus, before: &Memory, now: DateTime<Utc>) -> Self {
        let mut look = Self::away(status.address.clone());
        let store = &status.store;
        let known = before.keepers.get(&status.address);
        if let Some(last) = known.and_then(|known| known.counted) {
            let is_later = seconds(last.at, now) > 0;
            let flushes = store.flushes.checked_sub(last.flushes);
            let micros = store.flush_micros.checked_sub(last.flush_micros);
            // One that went back belongs to a new process.
            if let (Some(flushes), Some(micros), true) = (flushes, micros, is_later) {
                let enough = flushes >= FLUSHES || micros >= LONG;
                look.flush_micros = micros.checked_div(flushes).filter(|_| enough);
            }
        }
        look.status = Some(status);
        look
    }

    pub fn footing(&self) -> Footing {
        match &self.status {
            Some(status) if holds(status) => {
                if has(status, |line| matches!(line, Line::InMemory { .. })) {
                    Footing::Memory
                } else {
                    Footing::Disk
                }
            }
            _ => Footing::Nothing,
        }
    }
}

fn holds(status: &KeeperStatus) -> bool {
    matches!(status.role, KeeperRole::Writer | KeeperRole::Copy)
}

fn has(status: &KeeperStatus, is: impl Fn(&Line) -> bool) -> bool {
    status.lines.iter().any(is)
}

/// The one that decides. After a change an old one may still think so.
fn writer(looks: &[Look]) -> Option<(&Look, &KeeperStatus)> {
    looks
        .iter()
        .filter_map(|look| Some((look, look.status.as_ref()?)))
        .filter(|(_, status)| status.role == KeeperRole::Writer)
        .max_by_key(|(_, status)| status.epoch)
}

/// What can still be written before new work is refused.
fn room(store: &StoreStatus) -> Option<u64> {
    let free = (store.disk_free != u64::MAX && store.disk_bytes > 0).then_some(store.disk_free);
    let budget = (store.disk_budget > 0)
        .then(|| (store.disk_budget / 100 * 85).saturating_sub(store.disk_bytes));
    match (free, budget) {
        (Some(free), Some(budget)) => Some(free.min(budget)),
        (free, budget) => free.or(budget),
    }
}

// --- What to do ---

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Do {
    pub what: What,
    /// The numbers it was decided on.
    pub why: String,
    pub risk: Risk,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum What {
    /// `at` writes now.
    HandOver { at: String, to: String },
    /// Nobody here can help: a person has to know. `about`: a keeper.
    Tell { about: Option<String>, text: String },
}

impl Do {
    /// What was done, for people.
    pub fn words(&self) -> String {
        match &self.what {
            What::HandOver { to, .. } => format!("moved the writer to {to}"),
            What::Tell { text, .. } => format!("told a person: {text}"),
        }
    }

    /// The keeper it is about.
    pub fn keeper(&self) -> Option<&str> {
        match &self.what {
            What::HandOver { at, .. } => Some(at),
            What::Tell { about, .. } => about.as_deref(),
        }
    }

    /// Whom to ask for what; `None`: saying it is all.
    pub fn ask(&self) -> Option<(&str, AdminAsk)> {
        match &self.what {
            What::HandOver { at, to } => Some((
                at.as_str(),
                AdminAsk::HandOver {
                    to: to.clone(),
                    note: self.why.clone(),
                },
            )),
            What::Tell { .. } => None,
        }
    }
}

/// What to do now, what the next turn has to know, and how near the store is to
/// losing something.
pub(crate) fn decide(
    now: DateTime<Utc>,
    looks: &[Look],
    before: &Memory,
) -> (Vec<Do>, Memory, Risk) {
    let mut turn = Turn {
        now,
        looks,
        before,
        after: before.clone(),
        dos: Vec::new(),
    };
    turn.after.turn += 1;
    turn.after.looked_at = Some(now);
    turn.after
        .told
        .retain(|_, at| (0..TELL_PAUSE).contains(&seconds(*at, now)));
    let bad = bad_disks(looks);
    turn.note(&bad);
    turn.refuges();
    turn.disks();
    turn.places();
    // Last: from then on another keeper is asked.
    turn.move_writer(&bad);
    (turn.dos, turn.after, risk(looks))
}

/// The keepers whose disk is slow or away, by address, and the numbers.
fn bad_disks(looks: &[Look]) -> BTreeMap<&str, String> {
    let mut bad = BTreeMap::new();
    for look in looks {
        let why = match look.footing() {
            Footing::Memory => "its answers stand on memory".to_owned(),
            Footing::Disk => {
                let others = looks
                    .iter()
                    .filter(|other| other.address != look.address)
                    .filter(|other| other.footing() == Footing::Disk)
                    .filter_map(|other| Some((other.flush_micros?, &other.address)));
                match (look.flush_micros, others.min()) {
                    (Some(own), Some((best, at)))
                        if own >= SLOW && own >= best.saturating_mul(SLOWER) =>
                    {
                        let (own, best) = (millis(own), millis(best));
                        format!("a flush of its disk takes {own}, one of {at} {best}")
                    }
                    _ => continue,
                }
            }
            _ => continue,
        };
        bad.insert(look.address.as_str(), why);
    }
    bad
}

fn risk(looks: &[Look]) -> Risk {
    let is_lost = |line: &Line| matches!(line, Line::LostMemory { .. });
    let answers = || looks.iter().filter_map(|look| look.status.as_ref());
    if answers().any(|status| has(status, is_lost)) {
        return Risk::High;
    }
    let Some((_, status)) = writer(looks) else {
        // Another one takes over, if one is there.
        return if answers().any(holds) {
            Risk::Watch
        } else {
            Risk::High
        };
    };
    let footing = |address: &str| {
        let look = looks.iter().find(|look| look.address == address);
        look.map_or(Footing::Nothing, Look::footing)
    };
    let (mut on_disk, mut on_memory) = (0, 0);
    for place in &status.places {
        match footing(&place.address) {
            _ if place.kind == "bucket" => on_disk += 1,
            Footing::Disk => on_disk += 1,
            Footing::Memory => on_memory += 1,
            _ => {}
        }
    }
    if on_disk == 0 && on_memory == 1 {
        return Risk::High;
    }
    let is_grouped = !status.referee.is_empty();
    let thin = on_disk < status.places.len() || (is_grouped && status.places.len() < 2);
    let hurts = |line: &Line| {
        // The last one is about the whole way through the store, not this keeper.
        let is_calm = matches!(
            line,
            Line::Ok | Line::SetAside { .. } | Line::Starting | Line::NothingGetsThrough { .. }
        );
        !is_calm
    };
    if thin || has(status, hurts) {
        Risk::Watch
    } else {
        Risk::None
    }
}

struct Turn<'a> {
    now: DateTime<Utc>,
    looks: &'a [Look],
    before: &'a Memory,
    after: Memory,
    dos: Vec<Do>,
}

impl Turn<'_> {
    fn act(&mut self, what: What, why: String) {
        self.dos.push(Do {
            what,
            why,
            risk: Risk::None,
        });
    }

    /// Say it once an hour for as long as it is so.
    fn tell(&mut self, risk: Risk, about: Option<&str>, text: &str, why: String) {
        let key = format!("{} {text}", about.unwrap_or_default());
        if self.after.told.contains_key(&key) {
            return;
        }
        self.after.told.insert(key, self.now);
        self.dos.push(Do {
            what: What::Tell {
                about: about.map(str::to_owned),
                text: about.map_or_else(|| text.to_owned(), |about| format!("{text} ({about})")),
            },
            why,
            risk,
        });
    }

    /// Remember what the next turn compares with.
    fn note(&mut self, bad: &BTreeMap<&str, String>) {
        let now = self.now;
        let last = self.before.looked_at.map(|at| seconds(at, now));
        let in_a_row = last.is_some_and(|ago| (0..=IN_A_ROW).contains(&ago));
        for look in self.looks {
            let known = self.after.keepers.entry(look.address.clone()).or_default();
            let is_bad = bad.contains_key(look.address.as_str());
            known.bad_turns = match (is_bad, in_a_row) {
                (false, _) => 0,
                (true, true) => known.bad_turns.saturating_add(1),
                (true, false) => 1,
            };
            if is_bad || look.status.is_none() {
                known.bad_at = Some(now);
            }
            let Some(status) = &look.status else {
                // For how long it stays among the known ones.
                known.seen.get_or_insert(now);
                continue;
            };
            known.seen = Some(now);
            known.counted = Some(Counted {
                at: now,
                flushes: status.store.flushes,
                flush_micros: status.store.flush_micros,
            });
            if let Some(bytes) = room(&status.store) {
                let here = Room { at: now, bytes };
                let is_old = |room: Option<Room>| {
                    room.is_some_and(|room| seconds(room.at, now) >= DISK_LOOK)
                };
                if known.room.is_none() {
                    known.room = Some(here);
                } else if known.next_room.is_none() && is_old(known.room) {
                    known.next_room = Some(here);
                } else if is_old(known.next_room) {
                    known.room = known.next_room.replace(here);
                }
            }
        }
        self.after
            .keepers
            .retain(|_, known| known.seen.is_some_and(|at| seconds(at, now) < DAY));
    }

    // --- The writer moves ---

    fn move_writer(&mut self, bad: &BTreeMap<&str, String>) {
        let now = self.now;
        self.after
            .moves
            .retain(|at| (0..MOVES_COUNT).contains(&seconds(*at, now)));
        let Some((look, status)) = writer(self.looks) else {
            return;
        };
        let Some(trouble) = bad.get(look.address.as_str()) else {
            return;
        };
        let known = |address: &str| self.after.keepers.get(address);
        let turns = known(&look.address).map_or(0, |known| known.bad_turns);
        // Without the referee, or while a place is silent, the next writer could
        // not serve: this one can.
        let stands_still = |line: &Line| {
            matches!(
                line,
                Line::RefereeAway | Line::WaitingFor { .. } | Line::Stopped { .. }
            )
        };
        if turns < BAD_TURNS || status.places.len() < 2 || has(status, stands_still) {
            return;
        }
        if let Some(last) = self.after.moves.last() {
            let doubles = (self.after.moves.len() - 1).min(PAUSE_DOUBLES);
            if seconds(*last, now) < PAUSE << doubles {
                return;
            }
        }
        let is_fit = |other: &&Look| {
            let Some(copy) = &other.status else {
                return false;
            };
            let limps = |line: &Line| {
                !matches!(
                    line,
                    Line::Ok
                        | Line::SetAside { .. }
                        | Line::StoreFullMemory
                        | Line::Slowed { .. }
                        | Line::NothingGetsThrough { .. }
                )
            };
            let place = status.places.iter().find(|place| {
                place.address == other.address && place.kind != "bucket" && place.id == copy.id
            });
            let is_near = place
                .and_then(|place| place.behind)
                .is_some_and(|behind| behind <= NEAR);
            let is_calm = known(&other.address)
                .and_then(|known| known.bad_at)
                .is_none_or(|at| seconds(at, now) >= CALM);
            // From memory to any disk; from a slow disk to one that is known to
            // be fast.
            let is_better = look.footing() == Footing::Memory
                || other
                    .flush_micros
                    .zip(look.flush_micros)
                    .is_some_and(|(theirs, own)| own >= theirs.saturating_mul(SLOWER));
            copy.role == KeeperRole::Copy
                && copy.takes_part()
                && copy.epoch == status.epoch
                && other.footing() == Footing::Disk
                && !has(copy, limps)
                && copy.behind <= NEAR
                && is_near
                && is_calm
                && is_better
        };
        let next = self
            .looks
            .iter()
            .filter(is_fit)
            .min_by_key(|other| (other.flush_micros.unwrap_or(u64::MAX), &other.address));
        let Some(next) = next else {
            return;
        };
        let why = format!("{}: {trouble}, {turns} turns in a row", look.address);
        let (at, to) = (look.address.clone(), next.address.clone());
        self.after.moves.push(now);
        self.act(What::HandOver { at, to }, why);
    }

    // --- What a person has to know ---

    fn refuges(&mut self) {
        for look in self.looks {
            let Some(status) = &look.status else {
                continue;
            };
            let most = status.store.refuge_budget;
            let bytes = status.lines.iter().find_map(|line| match line {
                Line::InMemory { bytes, .. } => Some(*bytes),
                _ => None,
            });
            if let Some(bytes) = bytes.filter(|bytes| most > 0 && over(*bytes, most, REFUGE_FULL)) {
                let why = format!(
                    "{} of {} MiB that may be only in memory are used; when all are, nothing is \
                     confirmed any more",
                    mib(bytes),
                    mib(most)
                );
                let text = "a disk is away and the memory for it is nearly full";
                self.tell(Risk::High, Some(&look.address), text, why);
            }
        }
    }

    fn disks(&mut self) {
        for look in self.looks {
            let Some(room) = look.status.as_ref().and_then(|status| room(&status.store)) else {
                continue;
            };
            let known = self.after.keepers.get(&look.address);
            let Some(then) = known.and_then(|known| known.room) else {
                continue;
            };
            let ago = seconds(then.at, self.now);
            let fell = then.bytes.saturating_sub(room);
            if ago < DISK_LOOK || fell < DISK_FELL {
                continue;
            }
            let left = u128::from(room) * u128::from(ago.unsigned_abs()) / u128::from(fell);
            if left < u128::from(DAY.unsigned_abs()) {
                let why = format!(
                    "{} MiB of room are left, {} MiB less than {} minutes ago: enough for {} hours",
                    mib(room),
                    mib(fell),
                    ago / MINUTE,
                    left / u128::from(HOUR.unsigned_abs())
                );
                let text = "a disk is full in less than a day";
                self.tell(Risk::Watch, Some(&look.address), text, why);
            }
        }
    }

    fn places(&mut self) {
        let Some((_, status)) = writer(self.looks) else {
            // Nobody knows the list now.
            return;
        };
        // One keeper without a referee is alone because somebody wanted it so.
        if status.referee.is_empty() || status.places.len() > 1 {
            self.after.one_place_since = None;
            return;
        }
        let since = *self.after.one_place_since.get_or_insert(self.now);
        let ago = seconds(since, self.now);
        if ago >= ONE_PLACE {
            let why = format!(
                "the others have been gone for {} minutes; losing this one loses the store",
                ago / MINUTE
            );
            self.tell(Risk::Watch, None, "only one place has the store", why);
        }
    }
}
