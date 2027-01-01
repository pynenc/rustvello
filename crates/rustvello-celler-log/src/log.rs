//! One log file: where its frames lie and how they are found again.
//!
//! A log file is a row of slots on 64-byte borders. A slot is 64 bytes that this
//! folder wrote about the frame, then the frame. The slot says up to where the
//! folder had synced its log at that moment. So a bad frame with a later slot
//! that calls it synced is damage, and one without is an unfinished write.
//!
//! After each sync a slot without a frame, a mark, goes to the end of the file,
//! not synced itself. The next frame is written over it.
//!
//! What stays open: damage in the frames of the very last sync, when the power
//! went before their mark arrived, looks like an unfinished write. It is dropped
//! and told as one; only another place, or the accepted position, knows better.

use std::collections::VecDeque;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use bytes::Bytes;

use crate::disk::DiskFile;
use crate::error::{LogError, LogResult};
use crate::frame::{all_zero, array_at, u64_at, End, Frame, Hash};

pub(crate) const SLOT: u64 = 64;
/// Frames below this size share an entry of the index with their neighbours.
pub(crate) const GROUP: u64 = 16 * 1024;
/// Scans read in pieces of this size.
pub(crate) const PIECE: u64 = 1024 * 1024;
/// One read of this size holds every frame of a group.
const GROUP_READ: u64 = 2 * GROUP + 2 * SLOT;

const MAGIC: [u8; 8] = *b"CELLSLT1";
const INDEX_MAGIC: [u8; 8] = *b"CELLIDX1";

pub(crate) fn read_lock<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(crate) fn write_lock<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(crate) fn log_name(number: u64) -> String {
    format!("log-{number:020}")
}

pub(crate) fn index_name(number: u64) -> String {
    format!("log-{number:020}.index")
}

/// Number of the log file with this name, and whether it is its index.
pub(crate) fn log_number(name: &str) -> Option<(u64, bool)> {
    let rest = name.strip_prefix("log-")?;
    let (digits, index) = match rest.strip_suffix(".index") {
        Some(digits) => (digits, true),
        None => (rest, false),
    };
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((digits.parse().ok()?, index))
}

/// Where the slot after a frame of `length` bytes begins.
pub(crate) fn after(at: u64, length: u64) -> u64 {
    (at + SLOT + length).next_multiple_of(SLOT)
}

/// What the folder writes in front of a frame. Position 0: no frame follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Slot {
    pub position: u64,
    pub length: u64,
    pub synced: End,
    /// Number of the log file, so bytes of another file are not taken for ours.
    pub number: u64,
}

impl Slot {
    /// `seed` comes from the folder's id: bytes that a user sends in a body
    /// cannot look like a slot.
    pub fn bytes(&self, seed: u64) -> [u8; SLOT as usize] {
        let mut out = [0; SLOT as usize];
        out[..8].copy_from_slice(&MAGIC);
        out[8..16].copy_from_slice(&self.position.to_le_bytes());
        out[16..24].copy_from_slice(&self.length.to_le_bytes());
        out[24..32].copy_from_slice(&self.synced.position.to_le_bytes());
        out[32..48].copy_from_slice(&self.synced.hash);
        out[48..56].copy_from_slice(&self.number.to_le_bytes());
        let check = xxhash_rust::xxh3::xxh3_64_with_seed(&out[..56], seed);
        out[56..].copy_from_slice(&check.to_le_bytes());
        out
    }

    pub fn read(bytes: &[u8], seed: u64, number: u64) -> Option<Self> {
        if bytes[..8] != MAGIC
            || u64_at(bytes, 56) != xxhash_rust::xxh3::xxh3_64_with_seed(&bytes[..56], seed)
        {
            return None;
        }
        let slot = Self {
            position: u64_at(bytes, 8),
            length: u64_at(bytes, 16),
            synced: End {
                position: u64_at(bytes, 24),
                hash: array_at(bytes, 32),
            },
            number: u64_at(bytes, 48),
        };
        (slot.number == number).then_some(slot)
    }
}

/// What lies at one place of a log file.
#[allow(clippy::large_enum_variant)] // most of them are frames
pub(crate) enum Found {
    /// The frame, and where the next slot begins.
    Frame(Frame, u64),
    /// Zeros, a mark, or no room for another slot.
    End,
    Bad(String),
}

/// What lies behind a place where the chain stopped.
#[derive(Default)]
pub(crate) struct Rest {
    /// The last place with bytes that are neither zeros nor a mark.
    pub written: Option<u64>,
    /// The highest end that a slot there calls synced, and where that slot is.
    pub synced: End,
    pub said_at: u64,
    /// Slots with a frame: position, place.
    pub slots: Vec<(u64, u64)>,
}

/// Reads one log file from front to back in large pieces.
pub(crate) struct Walker {
    file: Arc<dyn DiskFile>,
    number: u64,
    seed: u64,
    uncached: bool,
    /// Bytes read at once.
    piece: u64,
    /// Nothing behind this place is read.
    pub limit: u64,
    /// The file is shorter than it was made: its end is lost.
    pub short: bool,
    /// The highest position that the slots of the frames read so far call synced.
    pub said: u64,
    at: u64,
    held: Bytes,
}

impl Walker {
    pub fn new(file: Arc<dyn DiskFile>, number: u64, seed: u64, limit: u64) -> Self {
        Self {
            file,
            number,
            seed,
            uncached: false,
            piece: PIECE,
            limit,
            short: false,
            said: 0,
            at: 0,
            held: Bytes::new(),
        }
    }

    pub fn uncached(mut self) -> Self {
        self.uncached = true;
        self
    }

    pub fn piece(mut self, piece: u64) -> Self {
        self.piece = piece;
        self
    }

    /// The next read comes from the disk again.
    fn forget(&mut self) {
        self.held = Bytes::new();
    }

    /// The bytes from `at` on; the caller has checked them against the limit.
    fn bytes(&mut self, at: u64, length: u64) -> LogResult<Bytes> {
        let held = at >= self.at && at + length <= self.at + self.held.len() as u64;
        if !held {
            let size = length.max(self.piece).min(self.limit - at);
            let mut memory = vec![0; size as usize];
            if self.uncached {
                self.file.read_at_uncached(at, &mut memory)?;
            } else {
                self.file.read_at(at, &mut memory)?;
            }
            self.held = Bytes::from(memory);
            self.at = at;
        }
        let from = (at - self.at) as usize;
        Ok(self.held.slice(from..from + length as usize))
    }

    /// The slot at `at`: `Ok(Err(..))` when there is none.
    pub fn slot(&mut self, at: u64) -> LogResult<Result<Slot, Found>> {
        if at + SLOT > self.limit {
            return Ok(Err(Found::End));
        }
        let bytes = self.bytes(at, SLOT)?;
        if all_zero(&bytes) {
            return Ok(Err(Found::End));
        }
        let Some(slot) = Slot::read(&bytes, self.seed, self.number) else {
            return Ok(Err(Found::Bad("no frame begins here".to_owned())));
        };
        if slot.position == 0 {
            return Ok(Err(Found::End));
        }
        let room = self.limit - at - SLOT;
        if slot.length > room {
            return Ok(Err(Found::Bad(
                "the frame is longer than the file".to_owned(),
            )));
        }
        Ok(Ok(slot))
    }

    /// The frame at `at`, checked, with the position its slot names.
    pub fn frame(&mut self, at: u64) -> LogResult<Found> {
        let slot = match self.slot(at)? {
            Ok(slot) => slot,
            Err(found) => return Ok(found),
        };
        self.said = self.said.max(slot.synced.position);
        let bytes = self.bytes(at + SLOT, slot.length)?;
        let bad = |why: &str| Ok(Found::Bad(why.to_owned()));
        match Frame::read(&bytes) {
            Ok(Some(f)) if f.bytes().len() as u64 != slot.length => bad("the length is wrong"),
            Ok(Some(f)) if f.head.position != slot.position => bad("the position is wrong"),
            Ok(Some(f)) => Ok(Found::Frame(f, after(at, slot.length))),
            Ok(None) => bad("the frame is not whole"),
            Err(LogError::Damage { message, .. }) => bad(&message),
            // Another layout is not damage: this program must not touch it.
            Err(e) => Err(e),
        }
    }

    /// Reads everything from `at` to the end of the file.
    pub fn rest(&mut self, from: u64) -> LogResult<Rest> {
        let mut rest = Rest::default();
        let mut at = from;
        while at < self.limit {
            let size = self.piece.next_multiple_of(SLOT).min(self.limit - at);
            let piece = self.bytes(at, size)?;
            if !all_zero(&piece) {
                for (n, cell) in piece.chunks(SLOT as usize).enumerate() {
                    if !all_zero(cell) {
                        self.note(cell, at + n as u64 * SLOT, &mut rest);
                    }
                }
            }
            at += size;
        }
        Ok(rest)
    }

    fn note(&self, cell: &[u8], at: u64, rest: &mut Rest) {
        let slot = (cell.len() as u64 == SLOT)
            .then(|| Slot::read(cell, self.seed, self.number))
            .flatten();
        if let Some(slot) = slot {
            if slot.synced.position > rest.synced.position {
                rest.synced = slot.synced;
                rest.said_at = at;
            }
            if slot.position == 0 {
                return;
            }
            rest.slots.push((slot.position, at));
        }
        rest.written = Some(at);
    }
}

/// Where some frames of a file begin: every large one, and one per
/// [`GROUP`] bytes of small ones. The frames between are found by walking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Entry {
    /// Counted from the first frame of the file.
    nth: u32,
    /// In slots.
    at: u32,
    /// Bytes of a large frame; 0 for a group of small ones.
    length: u32,
    /// Bytes of the bodies of a large frame.
    bodies: u32,
    /// The large frame was seen whole and right by this process.
    checked: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Index {
    pub first: u64,
    entries: Vec<Entry>,
    /// Where the slot after the last frame begins.
    pub used: u64,
    /// The next frame does not lie right behind the last one.
    gap: bool,
}

/// Where to look for a frame.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Place {
    /// The frame at `at` has this position; the one asked for may come later.
    pub position: u64,
    pub at: u64,
    /// The frames of this entry end before here.
    pub to: u64,
    /// Bytes of the frame and of its bodies, when it has an entry of its own.
    pub large: Option<(u32, u32)>,
    pub checked: bool,
}

impl Place {
    /// How much to read so that one read is enough.
    pub fn read_size(&self) -> u64 {
        self.large
            .map_or(GROUP_READ, |(length, _)| SLOT + u64::from(length))
    }
}

impl Index {
    pub fn new(first: u64) -> Self {
        Self {
            first,
            ..Self::default()
        }
    }

    pub fn push(&mut self, at: u64, frame: &Frame) {
        let length = frame.bytes().len() as u64;
        let large = length >= GROUP;
        let new = large
            || self.gap
            || self
                .entries
                .last()
                .is_none_or(|last| last.length != 0 || at - u64::from(last.at) * SLOT >= GROUP);
        if new {
            self.entries.push(Entry {
                nth: (frame.head.position - self.first) as u32,
                at: (at / SLOT) as u32,
                length: if large { length as u32 } else { 0 },
                bodies: if large { frame.bodies.len() as u32 } else { 0 },
                checked: true,
            });
        }
        self.gap = false;
        self.used = after(at, length);
    }

    /// Frames are missing before the next [`Self::push`].
    pub fn skip(&mut self) {
        self.gap = true;
    }

    pub fn find(&self, position: u64) -> Option<Place> {
        let nth = position.checked_sub(self.first)?;
        let next = self.entries.partition_point(|e| u64::from(e.nth) <= nth);
        let entry = self.entries.get(next.checked_sub(1)?)?;
        Some(Place {
            position: self.first + u64::from(entry.nth),
            at: u64::from(entry.at) * SLOT,
            to: self
                .entries
                .get(next)
                .map_or(self.used, |e| u64::from(e.at) * SLOT),
            large: (entry.length != 0).then_some((entry.length, entry.bodies)),
            checked: entry.checked,
        })
    }

    pub fn set_checked(&mut self, position: u64) {
        let Some(nth) = position.checked_sub(self.first) else {
            return;
        };
        if let Ok(n) = self
            .entries
            .binary_search_by_key(&nth, |e| u64::from(e.nth))
        {
            self.entries[n].checked = true;
        }
    }

    /// The bytes of the index file beside a closed log file.
    pub fn bytes(&self, number: u64, last: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(64 + self.entries.len() * 16);
        out.extend_from_slice(&INDEX_MAGIC);
        out.extend_from_slice(&[0; 16]);
        for n in [
            number,
            self.first,
            last,
            self.used,
            self.entries.len() as u64,
        ] {
            out.extend_from_slice(&n.to_le_bytes());
        }
        for e in &self.entries {
            for n in [e.nth, e.at, e.length, e.bodies] {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        let hash = crate::frame::hash(&out[24..]);
        out[8..24].copy_from_slice(&hash);
        out
    }

    /// `None`: not the index of these frames; it is made again from the log.
    pub fn read(bytes: &[u8], number: u64, first: u64, last: u64) -> Option<Self> {
        if bytes.len() < 64 || bytes[..8] != INDEX_MAGIC {
            return None;
        }
        let stated: Hash = array_at(bytes, 8);
        if stated != crate::frame::hash(&bytes[24..])
            || u64_at(bytes, 24) != number
            || u64_at(bytes, 32) != first
            || u64_at(bytes, 40) < last
            || u64_at(bytes, 56) != (bytes.len() as u64 - 64) / 16
        {
            return None;
        }
        let number_at = |b: &[u8], at| u32::from_le_bytes(array_at(b, at));
        let entries = bytes[64..]
            .as_chunks::<16>()
            .0
            .iter()
            .map(|b| Entry {
                nth: number_at(b, 0),
                at: number_at(b, 4),
                length: number_at(b, 8),
                bodies: number_at(b, 12),
                checked: false,
            })
            .collect();
        Some(Self {
            first,
            entries,
            used: u64_at(bytes, 48),
            gap: false,
        })
    }
}

/// An open log file with its index.
pub(crate) struct OpenLog {
    pub number: u64,
    pub file: Arc<dyn DiskFile>,
    pub size: u64,
    pub index: RwLock<Index>,
}

impl OpenLog {
    /// Reads the frame at `position` from this file: one read, unless damage
    /// before it hides where it begins.
    pub fn frame(&self, seed: u64, position: u64) -> LogResult<Frame> {
        let place = read_lock(&self.index).find(position);
        let Some(place) = place else {
            return Err(self.lost(position, "nothing tells where it begins"));
        };
        let (mut walker, at) = self.walk_to(seed, place, position)?;
        match walker.frame(at)? {
            Found::Frame(frame, _) if frame.head.position == position => {
                if place.large.is_some() && !place.checked {
                    write_lock(&self.index).set_checked(position);
                }
                Ok(frame)
            }
            Found::Frame(..) | Found::End => Err(self.lost(position, "it is not where it was")),
            Found::Bad(why) => Err(self.lost(position, &why)),
        }
    }

    /// Goes from the entry at `place` to the slot of `position`.
    pub fn walk_to(&self, seed: u64, place: Place, position: u64) -> LogResult<(Walker, u64)> {
        let mut walker = Walker::new(Arc::clone(&self.file), self.number, seed, place.to)
            .piece(place.read_size());
        let mut at = place.at;
        for expected in place.position..position {
            match walker.slot(at)? {
                Ok(slot) if slot.position == expected => at = after(at, slot.length),
                Err(Found::Bad(why)) => return Err(self.lost(position, &why)),
                _ => return Err(self.lost(position, "the frames before it are not in order")),
            }
        }
        Ok((walker, at))
    }

    pub fn lost(&self, position: u64, why: &str) -> LogError {
        LogError::damage(log_name(self.number), format!("frame {position}: {why}"))
    }
}

/// The range of frames that a log file should hold.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Range {
    pub first: u64,
    /// Hash of the frame before the first.
    pub prev: Hash,
    /// `None` while the file grows.
    pub last: Option<End>,
}

/// What a walk over a whole log file found.
pub(crate) struct Scan {
    pub index: Index,
    /// The last frame of the file. For a growing file, also one that is damaged
    /// but whose hash a later slot tells.
    pub end: End,
    /// The first frame that is lost, and why.
    pub lost: Option<(u64, String)>,
    /// The same for the frame after `end`, when nothing tells its hash.
    pub lost_end: Option<(u64, String)>,
    /// An unfinished write lies behind `end`.
    pub cut: bool,
    /// Where the first frame begins that no slot and no mark calls synced.
    pub unsure: Option<u64>,
}

/// Follows the chain through a log file. In a growing file a bad frame is a cut
/// one, unless a later slot, `accepted`, or the size of the file says that it
/// was once synced.
pub(crate) fn scan(walker: &mut Walker, range: Range, accepted: u64) -> LogResult<Scan> {
    let mut scan = Scan {
        index: Index::new(range.first),
        end: End {
            position: range.first - 1,
            hash: range.prev,
        },
        lost: None,
        lost_end: None,
        cut: false,
        unsure: None,
    };
    let Some(last) = range.last else {
        follow(walker, &mut scan, None, accepted)?;
        return Ok(scan);
    };
    match follow(walker, &mut scan, Some(last.position), accepted) {
        Ok(()) => {}
        // A closed file that cannot be read costs its frames, not the start.
        Err(LogError::Disk { message, .. }) => {
            scan.lost.get_or_insert((scan.end.position + 1, message));
        }
        Err(e) => return Err(e),
    }
    if scan.end != last && scan.lost.is_none() {
        let why = "its hash is not the one in the list".to_owned();
        scan.lost = Some((last.position, why));
    }
    scan.end = last;
    Ok(scan)
}

fn follow(walker: &mut Walker, scan: &mut Scan, last: Option<u64>, accepted: u64) -> LogResult<()> {
    let mut at = 0;
    // What lies behind the first place where the chain stops; read once.
    let mut rest: Option<Rest> = None;
    // The last frames and their places, from the first that no slot calls synced.
    let mut unsure = VecDeque::new();
    while last.is_none_or(|last| scan.end.position < last) {
        let position = scan.end.position + 1;
        let why = match walker.frame(at)? {
            Found::Frame(frame, next) => {
                if frame.head.position == position && frame.head.prev == scan.end.hash {
                    scan.index.push(at, &frame);
                    scan.end = frame.end();
                    if last.is_none() {
                        unsure.push_back((position, at));
                        while unsure.front().is_some_and(|(p, _)| *p <= walker.said) {
                            unsure.pop_front();
                        }
                    }
                    at = next;
                    continue;
                }
                "the frame there does not follow the one before".to_owned()
            }
            Found::End => "the frames end before it".to_owned(),
            Found::Bad(why) => why,
        };
        let first = rest.is_none();
        if first {
            rest = Some(walker.rest(at)?);
        }
        let Some(seen) = &rest else { break };
        let mut synced = seen.synced.position.max(accepted);
        if walker.short {
            synced = u64::MAX;
        }
        if last.is_none() {
            let sure = seen.synced.position;
            scan.unsure = unsure.iter().find(|(p, _)| *p > sure).map(|(_, at)| *at);
            if synced < position {
                scan.cut = seen.written.is_some_and(|place| place >= at);
                break;
            }
            if first {
                // Its owner may have written it since: only what is bad after
                // a slot has called it synced is lost.
                walker.forget();
                continue;
            }
        }
        scan.lost.get_or_insert((position, why));
        scan.index.skip();
        // Go on at the next frame that is still good.
        let Some((end, place)) = next_good(walker, seen, position, last)? else {
            if last.is_none() {
                if seen.synced.position >= position && !walker.short {
                    scan.end = seen.synced;
                }
                if scan.end.position < synced {
                    let why = "nothing tells its hash".to_owned();
                    scan.lost_end = Some((scan.end.position + 1, why));
                }
            }
            break;
        };
        scan.end = end;
        at = place;
    }
    Ok(())
}

/// The place of the first good frame after `position`, and the end before it. In
/// a growing file it lies before the slot that has the last word about syncs, or
/// is that one: what lies behind can be left from frames that were never synced.
fn next_good(
    walker: &mut Walker,
    rest: &Rest,
    position: u64,
    last: Option<u64>,
) -> LogResult<Option<(End, u64)>> {
    for &(p, place) in &rest.slots {
        if p > position && last.map_or(place <= rest.said_at, |last| p <= last) {
            if let Found::Frame(frame, _) = walker.frame(place)? {
                let end = End {
                    position: p - 1,
                    hash: frame.head.prev,
                };
                return Ok(Some((end, place)));
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::Head;

    fn frame(position: u64, size: usize) -> Frame {
        let head = Head {
            position,
            ..Head::default()
        };
        Frame::new(head, b"", &vec![1; size])
    }

    #[test]
    fn a_slot_of_another_file_or_folder_is_no_slot() {
        let slot = Slot {
            position: 5,
            length: 200,
            synced: End {
                position: 4,
                hash: [3; 16],
            },
            number: 9,
        };
        let bytes = slot.bytes(77);
        assert_eq!(Slot::read(&bytes, 77, 9), Some(slot));
        assert_eq!(Slot::read(&bytes, 78, 9), None);
        assert_eq!(Slot::read(&bytes, 77, 8), None);
        for bit in 0..bytes.len() * 8 {
            let mut bytes = bytes;
            bytes[bit / 8] ^= 1 << (bit % 8);
            assert_eq!(Slot::read(&bytes, 77, 9), None, "bit {bit}");
        }
    }

    #[test]
    fn the_index_is_small_and_finds_every_frame() {
        let mut index = Index::new(100);
        let mut places = Vec::new();
        for n in 0..5000 {
            let size = if n % 500 == 499 { 50_000 } else { 100 };
            let frame = frame(100 + n, size);
            places.push(index.used);
            index.push(index.used, &frame);
        }
        assert!(index.entries.len() < 150, "{} entries", index.entries.len());
        let copy = Index::read(&index.bytes(3, 5099), 3, 100, 5099).unwrap();
        for index in [&index, &copy] {
            assert!(index.find(99).is_none());
            for (n, at) in places.iter().enumerate() {
                let place = index.find(100 + n as u64).unwrap();
                assert!(place.at <= *at && *at < place.to);
                assert!(at - place.at < GROUP);
                assert_eq!(place.large.is_some(), n % 500 == 499);
            }
        }
        assert!(Index::read(&index.bytes(3, 5099), 4, 100, 5099).is_none());
        assert!(Index::read(&index.bytes(3, 5099), 3, 100, 5100).is_none());
    }

    #[test]
    fn names_of_log_files_are_read_back() {
        assert_eq!(log_number(&log_name(12)), Some((12, false)));
        assert_eq!(log_number(&index_name(12)), Some((12, true)));
        for name in ["log-12", "log-", "LOCK", "log-0000000000000000001x"] {
            assert_eq!(log_number(name), None);
        }
    }
}
