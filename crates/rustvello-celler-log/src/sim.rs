//! A disk in memory that lies the way real disks do. Every fault comes from a
//! seed, so a failing run can be run again.
//!
//! What a process writes is seen at once and is safe only after a sync. After
//! [`SimDisk::crash`] each write that was not synced is there, not there, or
//! there in pieces of 512 or 4096 bytes, in any order. New names and renames are
//! as unsafe until the folder was synced. On top of that come faults: random
//! ones with [`SimDisk::set_faults`], single ones with the `fail_next_..` calls,
//! and a disk that is away for some time with [`SimDisk::set_away`].
//!
//! Give each process its own handle with [`SimDisk::boot`]: it dies with the
//! crash, together with the files and locks it had open.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::disk::{Disk, DiskFile, DiskLock};
use crate::error::{LogError, LogResult};

/// How often things go wrong by themselves, in 10,000 calls.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Faults {
    /// A sync fails, some or all of the bytes are gone, and the next sync says
    /// all is well.
    pub sync_fails: u32,
    /// A sync says it is done and the bytes still wait.
    pub sync_lies: u32,
    pub write_fails: u32,
    pub read_fails: u32,
    /// A rename fails, and is done or not.
    pub rename_fails: u32,
    /// Per file and crash: one bit of it is another one afterwards.
    pub bit_flips: u32,
}

/// Whether the disk answers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Away {
    #[default]
    No,
    /// Every call fails and does nothing.
    Gone,
    /// No sync ends until this changes. Then those that wait go on.
    SyncsHang,
    /// The same for every call.
    Hangs,
}

/// What the disk was asked to do.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub calls: u64,
    pub syncs: u64,
    pub dir_syncs: u64,
    pub writes: u64,
    pub bytes_written: u64,
    pub reads: u64,
    pub bytes_read: u64,
}

/// A fault that happens once, to one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Once {
    SyncFails,
    SyncLies,
    WriteFails,
    ReadFails,
}

/// The cache holds files in pages of this size.
const PAGE: usize = 4096;

/// A small random source that gives the same numbers for the same seed.
pub(crate) struct Random(pub u64);

impl Random {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// 0 to `end` - 1.
    pub fn below(&mut self, end: u64) -> u64 {
        self.next() % end.max(1)
    }

    fn chance(&mut self, in_ten_thousand: u32) -> bool {
        in_ten_thousand > 0 && self.below(10_000) < u64::from(in_ten_thousand)
    }
}

#[derive(Default)]
struct Content {
    /// What a process reads.
    seen: Vec<u8>,
    /// What survives.
    disk: Vec<u8>,
    /// Writes since the last sync, in order.
    waiting: Vec<(usize, Vec<u8>)>,
    /// `seen` and `disk` may differ.
    apart: bool,
    /// They differ for good: a failed sync lost bytes.
    lost: bool,
}

fn put(into: &mut Vec<u8>, at: usize, bytes: &[u8]) {
    let end = at + bytes.len();
    if into.len() < end {
        grow(into, end);
    }
    into[at..end].copy_from_slice(bytes);
}

fn grow(into: &mut Vec<u8>, size: usize) {
    if into.is_empty() {
        // Memory that the system gives as zeros costs nothing until it is used.
        *into = vec![0; size];
    } else if into.len() < size {
        into.resize(size, 0);
    }
}

impl Content {
    fn settle_all(&mut self) {
        grow(&mut self.disk, self.seen.len());
        for (at, bytes) in self.waiting.drain(..) {
            put(&mut self.disk, at, &bytes);
        }
        self.apart = self.lost;
    }

    /// The power is gone: what of the waiting writes reached the disk?
    fn crash(&mut self, random: &mut Random) {
        if !self.apart {
            return;
        }
        let waiting = std::mem::take(&mut self.waiting);
        let mode = random.below(6);
        if mode != 0 {
            self.grow_in_part(random);
        }
        let kept = match mode {
            0 => Vec::new(),
            1 => waiting,
            // The first writes, the last of them in part.
            2 => {
                let whole = random.below(waiting.len() as u64 + 1) as usize;
                let mut kept = waiting;
                kept.truncate(whole + 1);
                if let Some((at, bytes)) = kept.get_mut(whole) {
                    let part = part_of(*at, bytes.len(), random);
                    bytes.truncate(part);
                }
                kept
            }
            // Any of the writes.
            3 => waiting
                .into_iter()
                .filter(|_| random.below(2) == 0)
                .collect(),
            4 => pieces(&waiting, 512, random),
            _ => pieces(&waiting, PAGE, random),
        };
        for (at, bytes) in kept {
            let end = (at + bytes.len()).min(self.disk.len());
            if at < end {
                self.disk[at..end].copy_from_slice(&bytes[..end - at]);
            }
        }
        self.seen.clone_from(&self.disk);
        self.apart = false;
        self.lost = false;
    }

    /// The new size may arrive without the bytes, which are then zeros or
    /// whatever lay there before.
    fn grow_in_part(&mut self, random: &mut Random) {
        let old = self.disk.len();
        let more = self.seen.len().saturating_sub(old) as u64;
        let more = match random.below(2) {
            0 => more,
            _ => random.below(more + 1),
        };
        if more == 0 {
            return;
        }
        grow(&mut self.disk, old + more as usize);
        if random.below(4) == 0 && more <= 1024 * 1024 {
            for b in &mut self.disk[old..] {
                *b = random.next() as u8;
            }
        }
    }
}

/// How much of a write arrives when it is interrupted: any part of it that ends
/// on a border of 512 bytes, since a disk writes such a piece whole or not.
fn part_of(at: usize, length: usize, random: &mut Random) -> usize {
    let part = random.below(length as u64 + 1) as usize;
    if part == length {
        return length;
    }
    ((at + part) / 512 * 512).saturating_sub(at)
}

/// Cuts the writes on the borders of the disk's pieces. Each piece holds what it
/// held after some of the writes, whatever the other pieces hold.
fn pieces(waiting: &[(usize, Vec<u8>)], size: usize, random: &mut Random) -> Vec<(usize, Vec<u8>)> {
    let mut parts: BTreeMap<usize, Vec<(usize, &[u8])>> = BTreeMap::new();
    for (at, bytes) in waiting {
        let mut done = 0;
        while done < bytes.len() {
            let from = at + done;
            let part = (size - from % size).min(bytes.len() - done);
            parts
                .entry(from / size)
                .or_default()
                .push((from, &bytes[done..done + part]));
            done += part;
        }
    }
    let mut kept = Vec::new();
    for writes in parts.into_values() {
        let count = random.below(writes.len() as u64 + 1) as usize;
        for (at, bytes) in writes.into_iter().take(count) {
            kept.push((at, bytes.to_vec()));
        }
    }
    kept
}

/// A change of names that waits for the sync of its folder.
enum Naming {
    New(PathBuf, u64),
    Moved(PathBuf, PathBuf),
    Gone(PathBuf),
}

impl Naming {
    fn folder(&self) -> Option<&Path> {
        match self {
            Self::New(path, _) | Self::Moved(_, path) | Self::Gone(path) => path.parent(),
        }
    }

    fn apply(&self, names: &mut BTreeMap<PathBuf, u64>) {
        match self {
            Self::New(path, file) => {
                names.insert(path.clone(), *file);
            }
            // Never half: the new name comes when the old one goes.
            Self::Moved(from, to) => {
                if let Some(file) = names.remove(from) {
                    names.insert(to.clone(), file);
                }
            }
            Self::Gone(path) => {
                names.remove(path);
            }
        }
    }
}

struct State {
    random: Random,
    faults: Faults,
    once: Vec<(PathBuf, Once)>,
    counts: Counts,
    /// The machine stops at this call.
    stop_at: Option<u64>,
    stopped: bool,
    room: u64,
    /// The processes have too many open files.
    no_handles: bool,
    files: BTreeMap<u64, Content>,
    next: u64,
    names: BTreeMap<PathBuf, u64>,
    names_on_disk: BTreeMap<PathBuf, u64>,
    naming: Vec<Naming>,
    folders: BTreeSet<PathBuf>,
    network: BTreeSet<PathBuf>,
    away: Away,
    slow: Duration,
    /// Who holds which folder.
    locks: BTreeMap<PathBuf, u64>,
    /// Goes up when all processes die.
    era: u64,
}

impl State {
    fn once(&mut self, path: &Path, fault: Once) -> bool {
        let there = self.once.iter().position(|(p, f)| p == path && *f == fault);
        there.is_some_and(|n| {
            self.once.remove(n);
            true
        })
    }

    fn used(&self) -> u64 {
        let files = self.names.values().filter_map(|file| self.files.get(file));
        files.map(|f| f.seen.len() as u64).sum()
    }

    fn name_of(&self, file: u64, opened_as: &Path) -> PathBuf {
        self.names
            .iter()
            .find(|(_, &f)| f == file)
            .map_or_else(|| opened_as.to_path_buf(), |(path, _)| path.clone())
    }

    fn end_processes(&mut self) {
        self.era += 1;
        self.locks.clear();
        self.stopped = false;
        self.stop_at = None;
    }
}

/// The disk of one simulated machine. Clones are the same disk.
#[derive(Clone)]
pub struct SimDisk {
    state: Arc<Mutex<State>>,
    /// The disk answers again, or the processes that wait for it died.
    changed: Arc<Condvar>,
}

fn broken(path: &Path, message: &str) -> LogError {
    LogError::disk(path.display().to_string(), message)
}

impl SimDisk {
    pub fn new(seed: u64) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                random: Random(seed),
                faults: Faults::default(),
                once: Vec::new(),
                counts: Counts::default(),
                stop_at: None,
                stopped: false,
                room: 1 << 50,
                no_handles: false,
                files: BTreeMap::new(),
                next: 1,
                names: BTreeMap::new(),
                names_on_disk: BTreeMap::new(),
                naming: Vec::new(),
                folders: BTreeSet::new(),
                network: BTreeSet::new(),
                away: Away::No,
                slow: Duration::ZERO,
                locks: BTreeMap::new(),
                era: 0,
            })),
            changed: Arc::new(Condvar::new()),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The disk as one process sees it. After a crash or a kill every call of it
    /// fails; the next process gets its own.
    pub fn boot(&self) -> Arc<dyn Disk> {
        Arc::new(Process {
            disk: self.clone(),
            era: self.state().era,
        })
    }

    /// The power goes and comes back: only what survived is there.
    pub fn crash(&self) {
        let mut state = self.state();
        let state = &mut *state;
        let naming = std::mem::take(&mut state.naming);
        // Names arrive in order up to some change, or any of them.
        let first = state.random.below(naming.len() as u64 + 1) as usize;
        let in_order = state.random.below(2) == 0;
        for (n, change) in naming.iter().enumerate() {
            let kept = if in_order {
                n < first
            } else {
                state.random.below(2) == 0
            };
            if kept {
                change.apply(&mut state.names_on_disk);
            }
        }
        state.names = state.names_on_disk.clone();
        let named: BTreeSet<u64> = state.names.values().copied().collect();
        state.files.retain(|file, _| named.contains(file));
        for content in state.files.values_mut() {
            content.crash(&mut state.random);
            if state.random.chance(state.faults.bit_flips) && !content.disk.is_empty() {
                let bit = state.random.below(content.disk.len() as u64 * 8) as usize;
                content.disk[bit / 8] ^= 1 << (bit % 8);
                content.seen[bit / 8] ^= 1 << (bit % 8);
            }
        }
        state.end_processes();
        self.changed.notify_all();
    }

    /// Every process dies; the machine goes on, and so does its cache.
    pub fn kill(&self) {
        self.state().end_processes();
        self.changed.notify_all();
    }

    /// From now on the disk answers, fails, or hangs.
    pub fn set_away(&self, away: Away) {
        self.state().away = away;
        self.changed.notify_all();
    }

    /// From now on every sync takes this much time.
    pub fn set_slow(&self, by: Duration) {
        self.state().slow = by;
    }

    /// The machine stops in the middle of the call that comes after `calls`
    /// more. That call and all later ones fail until [`Self::crash`].
    pub fn stop_after(&self, calls: u64) {
        let mut state = self.state();
        state.stop_at = Some(state.counts.calls + calls);
    }

    pub fn has_stopped(&self) -> bool {
        self.state().stopped
    }

    pub fn set_faults(&self, faults: Faults) {
        self.state().faults = faults;
    }

    /// Faults that were to happen once do not happen.
    pub fn forget_faults(&self) {
        self.state().once.clear();
    }

    /// The stop that was to come does not come, unless it has.
    pub fn go_on(&self) {
        self.state().stop_at = None;
    }

    pub fn counts(&self) -> Counts {
        self.state().counts
    }

    /// Bytes that fit on the disk in all.
    pub fn set_room(&self, bytes: u64) {
        self.state().room = bytes;
    }

    /// From now on no process has a file handle left for one more file, or for a
    /// folder.
    pub fn set_no_handles(&self, none_left: bool) {
        self.state().no_handles = none_left;
    }

    /// Put a folder on a network file system.
    pub fn set_network(&self, folder: &Path) {
        self.state().network.insert(folder.to_path_buf());
    }

    /// The next sync of this file or folder fails. The bytes never reach the
    /// disk, the cache goes on showing them, and the next sync succeeds.
    pub fn fail_next_sync(&self, path: &Path) {
        self.script(path, Once::SyncFails);
    }

    /// The next sync of this file or folder says it is done and does nothing.
    pub fn lie_next_sync(&self, path: &Path) {
        self.script(path, Once::SyncLies);
    }

    /// The next write to this file fails; part of it may arrive.
    pub fn fail_next_write(&self, path: &Path) {
        self.script(path, Once::WriteFails);
    }

    pub fn fail_next_read(&self, path: &Path) {
        self.script(path, Once::ReadFails);
    }

    fn script(&self, path: &Path, fault: Once) {
        self.state().once.push((path.to_path_buf(), fault));
    }

    /// Change bytes at rest, as rot or a write that went to the wrong place.
    /// `false`: there is no such place.
    pub fn damage(&self, path: &Path, at: u64, change: impl Fn(u8) -> u8, length: usize) -> bool {
        self.change_at_rest(path, at, change, length, false)
    }

    /// The same for one bit, while the cache still shows what was there.
    pub fn flip_bit_below_the_cache(&self, path: &Path, byte: u64, bit: u8) -> bool {
        self.change_at_rest(path, byte, |b| b ^ (1 << (bit % 8)), 1, true)
    }

    fn change_at_rest(
        &self,
        path: &Path,
        at: u64,
        change: impl Fn(u8) -> u8,
        length: usize,
        hidden: bool,
    ) -> bool {
        let mut state = self.state();
        let Some(file) = state.names.get(path).copied() else {
            return false;
        };
        let Some(content) = state.files.get_mut(&file) else {
            return false;
        };
        // What waits would hide the damage from a read past the cache.
        content.settle_all();
        let range = at as usize..at as usize + length;
        if range.end > content.disk.len() || range.end > content.seen.len() {
            return false;
        }
        for n in range {
            content.disk[n] = change(content.disk[n]);
            if !hidden {
                content.seen[n] = change(content.seen[n]);
            }
        }
        true
    }

    pub fn flip_bit(&self, path: &Path, byte: u64, bit: u8) -> bool {
        self.damage(path, byte, |b| b ^ (1 << (bit % 8)), 1)
    }

    /// The bytes of a file as they are safe on the disk now.
    pub fn on_disk(&self, path: &Path) -> Option<Vec<u8>> {
        let state = self.state();
        let file = state.names.get(path)?;
        state.files.get(file).map(|content| content.disk.clone())
    }

    /// Waits as long as the disk is in one of these ways, and the process lives.
    fn wait_while(&self, era: u64, hangs: &[Away]) -> MutexGuard<'_, State> {
        let state = self.state();
        self.changed
            .wait_while(state, |state| {
                state.era == era && !state.stopped && hangs.contains(&state.away)
            })
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// As [`Self::begin`], for a sync.
    fn begin_sync(&self, era: u64, path: &Path) -> LogResult<(MutexGuard<'_, State>, bool)> {
        let slow = self.wait_while(era, &[Away::Hangs, Away::SyncsHang]).slow;
        if !slow.is_zero() {
            std::thread::sleep(slow);
        }
        self.begin(era, path)
    }

    /// Counts a call. Fails after a crash, and when the machine stops now or has
    /// stopped. The bool of the answer: it stops now, in the middle of the call.
    fn begin(&self, era: u64, path: &Path) -> LogResult<(MutexGuard<'_, State>, bool)> {
        let mut state = self.wait_while(era, &[Away::Hangs]);
        if state.era != era || state.stopped {
            return Err(broken(path, "simulated: the machine is off"));
        }
        if state.away == Away::Gone {
            return Err(broken(path, "simulated: the disk is away"));
        }
        state.counts.calls += 1;
        let stops = state.stop_at.is_some_and(|at| state.counts.calls > at);
        state.stopped = stops;
        Ok((state, stops))
    }
}

/// `Err` when the machine stopped in the middle of the call.
fn went_on(stops: bool, path: &Path) -> LogResult<()> {
    if stops {
        return Err(broken(path, "simulated: the machine stopped"));
    }
    Ok(())
}

/// The disk through the eyes of one process.
struct Process {
    disk: SimDisk,
    era: u64,
}

struct SimLock {
    disk: SimDisk,
    path: PathBuf,
    era: u64,
}

impl DiskLock for SimLock {}

impl Drop for SimLock {
    fn drop(&mut self) {
        let mut state = self.disk.state();
        if state.era == self.era {
            state.locks.remove(&self.path);
        }
    }
}

struct SimFile {
    disk: SimDisk,
    file: u64,
    path: PathBuf,
    era: u64,
}

impl SimFile {
    fn read(&self, offset: u64, into: &mut [u8], cached: bool) -> LogResult<()> {
        let (mut state, stops) = self.disk.begin(self.era, &self.path)?;
        went_on(stops, &self.path)?;
        state.counts.reads += 1;
        state.counts.bytes_read += into.len() as u64;
        let name = state.name_of(self.file, &self.path);
        let chance = state.faults.read_fails;
        if state.once(&name, Once::ReadFails) || state.random.chance(chance) {
            return Err(broken(&name, "simulated: a read failed"));
        }
        let Some(content) = state.files.get(&self.file) else {
            return Err(broken(&name, "simulated: the file is lost"));
        };
        let from = offset as usize;
        let end = from + into.len();
        if end > content.seen.len() {
            return Err(broken(&name, "simulated: the file ends before"));
        }
        if cached {
            into.copy_from_slice(&content.seen[from..end]);
            return Ok(());
        }
        // The system writes what waits before it reads past its cache. Bytes
        // that a failed sync lost do not wait any more.
        into.fill(0);
        let there = content.disk.len().clamp(from, end);
        into[..there - from].copy_from_slice(&content.disk[from..there]);
        for (at, bytes) in &content.waiting {
            let (a, b) = ((*at).max(from), (at + bytes.len()).min(end));
            if a < b {
                into[a - from..b - from].copy_from_slice(&bytes[a - at..b - at]);
            }
        }
        Ok(())
    }
}

impl DiskFile for SimFile {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> LogResult<()> {
        let (mut state, stops) = self.disk.begin(self.era, &self.path)?;
        state.counts.writes += 1;
        state.counts.bytes_written += bytes.len() as u64;
        let name = state.name_of(self.file, &self.path);
        let chance = state.faults.write_fails;
        let fails = state.once(&name, Once::WriteFails) || state.random.chance(chance);
        let at = offset as usize;
        let part = if fails || stops {
            part_of(at, bytes.len(), &mut state.random)
        } else {
            bytes.len()
        };
        let bytes = &bytes[..part];
        let used = state.used();
        let room = state.room;
        let Some(content) = state.files.get_mut(&self.file) else {
            return Err(broken(&name, "simulated: the file is lost"));
        };
        let more = (at + part).saturating_sub(content.seen.len()) as u64;
        if more > 0 && used + more > room {
            return Err(LogError::Full(name.display().to_string()));
        }
        put(&mut content.seen, at, bytes);
        if content.lost {
            // A page of the cache goes to the disk whole, and takes along what a
            // failed sync left in it.
            let from = at / PAGE * PAGE;
            let to = (at + part).next_multiple_of(PAGE).min(content.seen.len());
            content
                .waiting
                .push((from, content.seen[from..to.max(from)].to_vec()));
        } else {
            content.waiting.push((at, bytes.to_vec()));
        }
        content.apart = true;
        went_on(stops, &name)?;
        if fails {
            return Err(broken(&name, "simulated: a write failed"));
        }
        Ok(())
    }

    fn read_at(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.read(offset, into, true)
    }

    fn read_at_uncached(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.read(offset, into, false)
    }

    fn sync(&self) -> LogResult<()> {
        let (mut state, stops) = self.disk.begin_sync(self.era, &self.path)?;
        state.counts.syncs += 1;
        let name = state.name_of(self.file, &self.path);
        let Faults {
            sync_fails,
            sync_lies,
            ..
        } = state.faults;
        let loses_all = state.once(&name, Once::SyncFails);
        let loses_some = state.random.chance(sync_fails);
        let lies = state.once(&name, Once::SyncLies) || state.random.chance(sync_lies);
        // A sync that the power cut interrupts may be done or not.
        let done = !stops || state.random.below(2) == 0;
        let State { files, random, .. } = &mut *state;
        let Some(content) = files.get_mut(&self.file) else {
            return Err(broken(&name, "simulated: the file is lost"));
        };
        if loses_all || loses_some {
            // The system takes the bytes for written and forgets the error.
            let waiting = std::mem::take(&mut content.waiting);
            if !loses_all {
                for (at, bytes) in pieces(&waiting, PAGE, random) {
                    put(&mut content.disk, at, &bytes);
                }
            }
            content.lost = true;
            return Err(broken(&name, "simulated: a sync failed"));
        }
        if done && !lies {
            content.settle_all();
        }
        went_on(stops, &name)
    }

    fn len(&self) -> LogResult<u64> {
        let (state, stops) = self.disk.begin(self.era, &self.path)?;
        went_on(stops, &self.path)?;
        let content = state.files.get(&self.file);
        content
            .map(|c| c.seen.len() as u64)
            .ok_or_else(|| broken(&self.path, "simulated: the file is lost"))
    }
}

impl Process {
    fn file(&self, file: u64, path: &Path) -> Arc<dyn DiskFile> {
        Arc::new(SimFile {
            disk: self.disk.clone(),
            file,
            path: path.to_path_buf(),
            era: self.era,
        })
    }

    fn begin(&self, path: &Path) -> LogResult<(MutexGuard<'_, State>, bool)> {
        self.disk.begin(self.era, path)
    }
}

fn a_handle(state: &State, path: &Path) -> LogResult<()> {
    if state.no_handles {
        return Err(LogError::NoHandles(path.display().to_string()));
    }
    Ok(())
}

fn not_there(path: &Path) -> LogError {
    LogError::NotFound(path.display().to_string())
}

impl Disk for Process {
    /// Folders are safe at once here; only the names in them can be lost.
    fn create_dir_all(&self, path: &Path) -> LogResult<()> {
        let (mut state, stops) = self.begin(path)?;
        went_on(stops, path)?;
        for folder in path.ancestors() {
            state.folders.insert(folder.to_path_buf());
        }
        Ok(())
    }

    fn lock(&self, path: &Path) -> LogResult<Box<dyn DiskLock>> {
        let (mut state, stops) = self.begin(path)?;
        went_on(stops, path)?;
        if path.ancestors().any(|p| state.network.contains(p)) {
            return Err(LogError::NetworkDisk(path.display().to_string()));
        }
        if state.locks.contains_key(path) {
            return Err(LogError::Locked(path.display().to_string()));
        }
        state.locks.insert(path.to_path_buf(), self.era);
        Ok(Box::new(SimLock {
            disk: self.disk.clone(),
            path: path.to_path_buf(),
            era: self.era,
        }))
    }

    fn create(&self, path: &Path, size: u64) -> LogResult<Arc<dyn DiskFile>> {
        let (mut state, stops) = self.begin(path)?;
        a_handle(&state, path)?;
        if state.names.contains_key(path) {
            return Err(broken(path, "simulated: the name is taken"));
        }
        if !path.parent().is_some_and(|p| state.folders.contains(p)) {
            return Err(not_there(path));
        }
        if state.used() + size > state.room {
            return Err(LogError::Full(path.display().to_string()));
        }
        let file = state.next;
        state.next += 1;
        let content = Content {
            seen: vec![0; size as usize],
            apart: size > 0,
            ..Content::default()
        };
        state.files.insert(file, content);
        state.names.insert(path.to_path_buf(), file);
        state.naming.push(Naming::New(path.to_path_buf(), file));
        went_on(stops, path)?;
        drop(state);
        Ok(self.file(file, path))
    }

    fn open(&self, path: &Path) -> LogResult<Arc<dyn DiskFile>> {
        let (state, stops) = self.begin(path)?;
        went_on(stops, path)?;
        a_handle(&state, path)?;
        let file = state.names.get(path).copied();
        drop(state);
        file.map(|file| self.file(file, path))
            .ok_or_else(|| not_there(path))
    }

    fn exists(&self, path: &Path) -> LogResult<bool> {
        let (state, stops) = self.begin(path)?;
        went_on(stops, path)?;
        Ok(state.names.contains_key(path) || state.folders.contains(path))
    }

    fn list(&self, path: &Path) -> LogResult<Vec<PathBuf>> {
        let (state, stops) = self.begin(path)?;
        went_on(stops, path)?;
        let names = state.names.keys();
        Ok(names
            .filter(|name| name.parent() == Some(path))
            .cloned()
            .collect())
    }

    fn rename(&self, from: &Path, to: &Path) -> LogResult<()> {
        let (mut state, stops) = self.begin(from)?;
        let change = Naming::Moved(from.to_path_buf(), to.to_path_buf());
        if !state.names.contains_key(from) {
            return Err(not_there(from));
        }
        let often = state.faults.rename_fails;
        let fails = state.random.chance(often);
        if !fails || state.random.below(2) == 0 {
            change.apply(&mut state.names);
            state.naming.push(change);
        }
        if fails {
            return Err(broken(from, "simulated: a rename failed"));
        }
        went_on(stops, from)
    }

    fn remove(&self, path: &Path) -> LogResult<()> {
        let (mut state, stops) = self.begin(path)?;
        if state.names.remove(path).is_none() {
            return Err(not_there(path));
        }
        state.naming.push(Naming::Gone(path.to_path_buf()));
        went_on(stops, path)
    }

    fn sync_dir(&self, path: &Path) -> LogResult<()> {
        let (mut state, stops) = self.disk.begin_sync(self.era, path)?;
        a_handle(&state, path)?;
        let state = &mut *state;
        state.counts.dir_syncs += 1;
        let Faults {
            sync_fails,
            sync_lies,
            ..
        } = state.faults;
        if state.once(path, Once::SyncFails) || state.random.chance(sync_fails) {
            state.naming.retain(|n| n.folder() != Some(path));
            return Err(broken(path, "simulated: a sync of a folder failed"));
        }
        let lies = state.once(path, Once::SyncLies) || state.random.chance(sync_lies);
        let done = !stops || state.random.below(2) == 0;
        if done && !lies {
            for change in &state.naming {
                if change.folder() == Some(path) {
                    change.apply(&mut state.names_on_disk);
                }
            }
            state.naming.retain(|n| n.folder() != Some(path));
        }
        went_on(stops, path)
    }

    fn free(&self, path: &Path) -> LogResult<u64> {
        let (state, stops) = self.begin(path)?;
        went_on(stops, path)?;
        Ok(state.room.saturating_sub(state.used()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(name: &str) -> PathBuf {
        Path::new("/d").join(name)
    }

    /// A disk with a synced file `a` of `size` bytes, all ones.
    fn disk_with_a(seed: u64, size: usize) -> (SimDisk, Arc<dyn Disk>, Arc<dyn DiskFile>) {
        let sim = SimDisk::new(seed);
        let disk = sim.boot();
        disk.create_dir_all(Path::new("/d")).unwrap();
        let file = disk.create(&path("a"), 0).unwrap();
        file.write_at(0, &vec![1; size]).unwrap();
        file.sync().unwrap();
        disk.sync_dir(Path::new("/d")).unwrap();
        (sim, disk, file)
    }

    fn all(sim: &SimDisk, name: &str) -> Option<Vec<u8>> {
        let file = sim.boot().open(&path(name)).ok()?;
        let mut bytes = vec![0; file.len().unwrap() as usize];
        file.read_at(0, &mut bytes).unwrap();
        Some(bytes)
    }

    #[test]
    fn a_crash_loses_tears_or_keeps_what_was_not_synced_and_nothing_else() {
        let (mut lost, mut kept, mut torn, mut out_of_order) = (0, 0, 0, 0);
        for seed in 0..200 {
            let (sim, _disk, file) = disk_with_a(seed, 10_000);
            file.write_at(2000, &[2; 5000]).unwrap();
            assert_eq!(all(&sim, "a").unwrap()[2000], 2, "seen at once");
            sim.crash();
            assert!(file.sync().is_err(), "the process is dead");
            let bytes = all(&sim, "a").unwrap();
            assert_eq!(bytes.len(), 10_000);
            assert!(bytes[..2000].iter().chain(&bytes[7000..]).all(|&b| b == 1));
            let new = bytes.iter().filter(|&&b| b == 2).count();
            match new {
                0 => lost += 1,
                5000 => kept += 1,
                _ => torn += 1,
            }
            if bytes[2000] == 1 && bytes[6999] == 2 {
                out_of_order += 1;
            }
        }
        assert!(lost > 20 && kept > 20 && torn > 20 && out_of_order > 5);
    }

    #[test]
    fn names_need_a_sync_of_their_folder() {
        let (mut old, mut new) = (0, 0);
        for seed in 0..100 {
            let (sim, disk, _) = disk_with_a(seed, 100);
            let file = disk.create(&path("b"), 0).unwrap();
            file.write_at(0, b"new").unwrap();
            file.sync().unwrap();
            disk.rename(&path("b"), &path("a")).unwrap();
            sim.crash();
            let found = all(&sim, "a").unwrap();
            if found == b"new" {
                new += 1;
                assert_eq!(all(&sim, "b"), None);
            } else {
                assert_eq!(found, vec![1; 100], "a rename is never half");
                old += 1;
            }
        }
        assert!(old > 10 && new > 10, "{old} old, {new} new");
        let (sim, disk, _) = disk_with_a(1, 100);
        disk.create(&path("b"), 5).unwrap().sync().unwrap();
        disk.sync_dir(Path::new("/d")).unwrap();
        sim.crash();
        assert_eq!(all(&sim, "b"), Some(vec![0; 5]));
    }

    #[test]
    fn a_failed_sync_loses_the_bytes_and_the_next_one_hides_it() {
        let (sim, _disk, file) = disk_with_a(1, 100);
        file.write_at(0, &[2; 100]).unwrap();
        sim.fail_next_sync(&path("a"));
        assert!(file.sync().is_err());
        assert!(file.sync().is_ok());
        let mut bytes = [0; 100];
        file.read_at(0, &mut bytes).unwrap();
        assert_eq!(bytes, [2; 100], "the cache still shows them");
        file.read_at_uncached(0, &mut bytes).unwrap();
        assert_eq!(bytes, [1; 100]);
        sim.crash();
        assert_eq!(all(&sim, "a"), Some(vec![1; 100]));
    }

    #[test]
    fn single_faults_happen_once_and_to_their_file() {
        let (sim, disk, file) = disk_with_a(1, 100);
        let other = disk.create(&path("b"), 10).unwrap();
        sim.fail_next_write(&path("a"));
        sim.fail_next_read(&path("a"));
        other.write_at(0, b"x").unwrap();
        assert!(file.write_at(0, b"x").is_err());
        file.write_at(0, b"x").unwrap();
        assert!(file.read_at(0, &mut [0]).is_err());
        file.read_at(0, &mut [0]).unwrap();
        sim.lie_next_sync(&path("a"));
        file.sync().unwrap();
        assert_eq!(sim.on_disk(&path("a")).unwrap()[0], 1);
        file.sync().unwrap();
        assert_eq!(sim.on_disk(&path("a")).unwrap()[0], b'x');
        assert!(sim.flip_bit(&path("a"), 0, 0));
        assert_eq!(all(&sim, "a").unwrap()[0], b'x' ^ 1);
    }

    #[test]
    fn the_same_seed_gives_the_same_faults() {
        let run = |seed| {
            let (sim, _disk, file) = disk_with_a(seed, 50_000);
            sim.set_faults(Faults {
                sync_fails: 1000,
                sync_lies: 1000,
                write_fails: 1000,
                read_fails: 1000,
                bit_flips: 5000,
                ..Faults::default()
            });
            let done: Vec<bool> = (0..200)
                .map(|n| match n % 3 {
                    0 => file.write_at(n * 100, &[n as u8; 900]).is_ok(),
                    1 => file.sync().is_ok(),
                    _ => file.read_at(n, &mut [0; 10]).is_ok(),
                })
                .collect();
            sim.crash();
            (done, sim.on_disk(&path("a")))
        };
        assert_eq!(run(7), run(7));
        assert_ne!(run(7), run(8));
        assert!(run(7).0.contains(&false));
    }

    #[test]
    fn the_machine_stops_in_the_middle_of_a_call() {
        let (sim, _disk, file) = disk_with_a(1, 100);
        sim.stop_after(1);
        file.write_at(0, b"x").unwrap();
        assert!(file.write_at(1, b"x").is_err());
        assert!(sim.has_stopped());
        assert!(file.read_at(0, &mut [0]).is_err());
        assert!(sim.boot().exists(&path("a")).is_err());
        sim.crash();
        assert!(sim.boot().exists(&path("a")).unwrap());
        assert!(file.read_at(0, &mut [0]).is_err(), "that process is gone");
    }
}
