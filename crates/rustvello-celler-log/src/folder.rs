//! The folder of one keeper.
//!
//! One thread owns the [`Folder`] and writes; any number of [`Reader`]s read.
//!
//! | File | What |
//! | --- | --- |
//! | `LOCK` | held by the one process that uses the folder |
//! | `list.a`, `list.b` | the numbered list, twice |
//! | `log-<number>` | frames; made at full size, never used again |
//! | `log-<number>.index` | where frames begin in a closed log file; can be made again |
//! | `snapshot-`, `payload-`, `cold-<name>` | written once |
//! | `tmp-..` | on its way; deleted at the next start |
//!
//! Files with any other name are left alone.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, RwLock};

use serde::{Deserialize, Serialize};

use crate::disk::{Disk, DiskFile, DiskLock};
use crate::error::{LogError, LogResult};
use crate::frame::{all_zero, array_at, u64_at, End, Frame, Hash};
use crate::list::{Change, List, Lists, LogLine, COPIES};
use crate::log::{
    after, index_name, log_name, log_number, read_lock, scan, write_lock, Index, OpenLog, Range,
    Scan, Slot, PIECE, SLOT,
};
use crate::new_file::FileState;
use crate::shared::{covered, lock, Shared, View};
use crate::spare::{new_log_file, Spare};

pub use crate::new_file::NewFile;
pub use crate::reader::{Reader, Scrubbed};
pub use crate::spare::SpareJob;

/// Places in a log file are kept as 32-bit numbers of slots.
const LARGEST_LOG_FILE: u64 = 64 * 1024 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct Options {
    /// Size of one log file; it is made at full size, filled with zeros.
    pub log_file_bytes: u64,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            log_file_bytes: 256 * 1024 * 1024,
        }
    }
}

/// Kinds of files that are written once: temporary name, sync, rename, sync of
/// the folder, and then a line in the list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Kind {
    /// The live state, written between two positions.
    Snapshot,
    /// A large payload, named by its checksum.
    Payload,
    /// Finished runs, sorted ([`crate::table`]).
    Cold,
}

impl Kind {
    const ALL: [Self; 3] = [Self::Snapshot, Self::Payload, Self::Cold];

    fn prefix(self) -> &'static str {
        match self {
            Self::Snapshot => "snapshot-",
            Self::Payload => "payload-",
            Self::Cold => "cold-",
        }
    }

    /// The name on the disk. Some disks take `A` and `a` for one name, so
    /// everything but small letters, digits, `.`, `_` and `-` is written as `%XX`.
    pub(crate) fn file_name(self, name: &str) -> LogResult<String> {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = self.prefix().to_owned();
        for b in name.bytes() {
            if b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b) {
                out.push(char::from(b));
            } else {
                out.push('%');
                out.push(char::from(HEX[usize::from(b >> 4)]));
                out.push(char::from(HEX[usize::from(b & 15)]));
            }
        }
        if name.is_empty() || out.len() > 240 {
            return Err(LogError::Refused(format!("{name:?} is no name for a file")));
        }
        Ok(out)
    }
}

/// A finished file, and the name that [`Folder::adopt_all`] gives it.
pub struct Naming {
    pub file: NewFile,
    pub kind: Kind,
    pub name: String,
    pub note: Vec<u8>,
}

/// A file as the list names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Named {
    pub kind: Kind,
    pub name: String,
    pub size: u64,
    pub hash: Hash,
    /// What the maker noted about it. For a snapshot it begins with the bytes of
    /// a [`SnapshotNote`], so a start knows which frames it must check.
    pub note: Vec<u8>,
    /// Loaded and checked by another process (rule 22).
    pub proven: bool,
}

/// The first bytes of a snapshot's note.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SnapshotNote {
    /// Where the log ended when its writing began: replay what comes after.
    pub begin: End,
    /// Where the log ended when its writing ended.
    pub end: End,
    /// Its rows name texts in the log after this, some of them before `begin`: a
    /// copy of the store needs the log from here on. A lower one is fine too.
    pub texts: End,
    /// The state hash at `end`.
    pub state: Hash,
    /// The two times and the format of the frame at `end`.
    pub store_time: i64,
    pub wall_time: i64,
    pub format: u32,
}

impl SnapshotNote {
    pub const BYTES: usize = 108;

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::BYTES);
        for end in [self.begin, self.end, self.texts] {
            out.extend_from_slice(&end.position.to_le_bytes());
            out.extend_from_slice(&end.hash);
        }
        out.extend_from_slice(&self.state);
        out.extend_from_slice(&self.store_time.to_le_bytes());
        out.extend_from_slice(&self.wall_time.to_le_bytes());
        out.extend_from_slice(&self.format.to_le_bytes());
        out
    }

    /// What follows the first [`Self::BYTES`] belongs to the maker.
    pub fn from_bytes(note: &[u8]) -> Option<Self> {
        let end = |at| End {
            position: u64_at(note, at),
            hash: array_at(note, at + 8),
        };
        (note.len() >= Self::BYTES).then(|| Self {
            begin: end(0),
            end: end(24),
            texts: end(48),
            state: array_at(note, 72),
            store_time: i64::from_le_bytes(array_at(note, 88)),
            wall_time: i64::from_le_bytes(array_at(note, 96)),
            format: u32::from_le_bytes(array_at(note, 104)),
        })
    }
}

/// One log file as the list names it: the range of frames that count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogFile {
    pub number: u64,
    pub first: u64,
    /// `None` while the file grows. Frames after it are set aside: the bytes
    /// stay in the file and nobody reads them.
    pub last: Option<u64>,
    pub size: u64,
}

/// What a damaged or cut log looked like when it was opened.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Opened {
    /// The unfinished frame at the very end of the newest file was dropped.
    pub cut_end: bool,
    /// Log files with damage, and the first position that is lost in each. When
    /// the end of the log is lost too, also the first position after
    /// [`Folder::end`]: then the log takes no frame until
    /// [`Folder::set_aside_after`] was called.
    pub damage: Vec<(u64, u64)>,
}

impl Opened {
    /// Notes what a walk through the growing log file did not find.
    pub(crate) fn lost(&mut self, number: u64, found: &Scan) {
        for (position, _) in found.lost.iter().chain(&found.lost_end) {
            if !self.damage.contains(&(number, *position)) {
                self.damage.push((number, *position));
            }
        }
    }
}

/// What the word of a place stands on. The usual one: its disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Ground {
    /// The process that said it: a later one has a higher number.
    pub life: u64,
    /// Goes up with each change of the ground in one process.
    pub turn: u64,
    /// The end of its log is only in the memory of its machine.
    pub memory: bool,
    /// It lost what its memory had and has not caught up since.
    pub lost: bool,
}

impl Ground {
    /// What `other` says was said before this.
    pub fn is_newer_than(&self, other: &Self) -> bool {
        (self.life, self.turn) > (other.life, other.turn)
    }
}

/// What a keeper must not forget besides its log. Written twice, synced.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Facts {
    pub store: Option<[u8; 16]>,
    /// The newest epoch this place ever answered (rule 2).
    pub epoch: u64,
    /// The highest position this place was told is accepted.
    pub accepted: u64,
    pub format: u32,
    /// What these files stood on, oldest first: from the one that the referee knew
    /// for sure to the present one. Files that came back without what the memory
    /// had do not name the one that others know.
    #[serde(default)]
    pub grounds: Vec<Ground>,
}

impl Facts {
    /// What these files stand on.
    pub fn ground(&self) -> Ground {
        self.grounds.last().copied().unwrap_or_default()
    }
}

pub struct Folder {
    shared: Arc<Shared>,
    lists: Lists,
    log_size: u64,
    facts: Facts,
    /// The first error of a write or a sync. Nothing is written after it.
    failed: Option<LogError>,
    /// Damage at the end of the log: it takes no frame until it is set aside.
    stuck: Option<LogError>,
    synced: End,
    unsynced: bool,
    /// The files in the list's `leaving` are off the disk for good, but for
    /// those in `left`: the next start tries again.
    gone: bool,
    left: Vec<String>,
    spare: Arc<Mutex<Spare>>,
    lock: Arc<dyn DiskLock>,
}

impl Folder {
    /// Open or make the folder: take the lock, read both copies of the list
    /// (the higher number wins), check every frame after the newest proven
    /// snapshot, drop a frame that was cut at the very end of the newest file.
    /// The end of that file is read past the system's cache.
    /// A file with frames that the list does not name stops the start.
    pub fn open(disk: Arc<dyn Disk>, path: &Path, options: Options) -> LogResult<(Self, Opened)> {
        let Options { log_file_bytes } = options;
        if log_file_bytes > LARGEST_LOG_FILE {
            return Err(LogError::Refused(
                "a log file has at most 64 GiB".to_owned(),
            ));
        }
        disk.create_dir_all(path)?;
        let held: Arc<dyn DiskLock> = Arc::from(disk.lock(path)?);
        // Names that a stopped process left behind must be as safe as they look.
        disk.sync_dir(path)?;
        let names: Vec<String> = disk
            .list(path)?
            .iter()
            .filter_map(|p| p.file_name()?.to_str().map(str::to_owned))
            .collect();
        let (lists, list) = match Lists::open(Arc::clone(&disk), path)? {
            Some(found) => found,
            None => {
                if let Some(name) = names.iter().find(|n| is_of_a_store(n)) {
                    return Err(LogError::damage(
                        path.display().to_string(),
                        format!("there is {name} and no list that names it"),
                    ));
                }
                let list = List {
                    id: *uuid::Uuid::new_v4().as_bytes(),
                    next: 1,
                    ..List::default()
                };
                (Lists::make(Arc::clone(&disk), path, &list)?, list)
            }
        };
        let mut folder = Self {
            lists,
            log_size: log_file_bytes.max(4096).next_multiple_of(SLOT),
            facts: list.facts.clone(),
            failed: None,
            stuck: None,
            synced: End::default(),
            unsynced: false,
            gone: false,
            left: Vec::new(),
            spare: Arc::new(Mutex::new(Spare::None)),
            lock: held,
            shared: Shared::new(disk, path, list, false),
        };
        folder.shared.skip_temporary(&names);
        folder.clean(&names)?;
        let opened = folder.check()?;
        Ok((folder, opened))
    }

    /// Deletes what a crash left half done. Stops at a log file that has bytes
    /// and is not in the list, before anything is deleted.
    fn clean(&mut self, names: &[String]) -> LogResult<()> {
        let shared = Arc::clone(&self.shared);
        let list = read_lock(&shared.view).list.clone();
        let mut known = BTreeSet::new();
        for line in &list.logs {
            known.insert(log_name(line.file.number));
        }
        for named in list.named.values() {
            known.insert(named.kind.file_name(&named.name)?);
        }
        let there: BTreeSet<&String> = names.iter().collect();
        let missing = known.iter().find(|name| !there.contains(name)).cloned();
        known.extend(COPIES.map(str::to_owned));
        known.extend(list.logs.iter().map(|line| index_name(line.file.number)));
        let leaving: BTreeSet<&String> = list.leaving.iter().collect();
        let mut gone = Vec::new();
        for name in names.iter().filter(|n| !known.contains(*n)) {
            let path = shared.at(name);
            if !leaving.contains(name) && matches!(log_number(name), Some((_, false))) {
                if !is_blank(&*shared.disk.open(&path)?)? {
                    return Err(LogError::damage(
                        path.display().to_string(),
                        "it has frames and the list does not name it",
                    ));
                }
            } else if name.starts_with("tmp-") {
                if let Some(missing) = &missing {
                    // A rename that the disk forgot leaves the bytes there.
                    tracing::error!(file = %path.display(), missing,
                        "this file stays: it may be the one that is missing");
                    continue;
                }
            } else if !is_of_a_store(name) {
                continue;
            }
            gone.push(name.clone());
        }
        if !gone.is_empty() || !list.leaving.is_empty() {
            self.delete(gone);
            shared.disk.sync_dir(&shared.path)?;
            self.gone = true;
        }
        Ok(())
    }

    /// Off the disk. A file that cannot be deleted costs its room, not the store.
    fn delete(&mut self, names: Vec<String>) {
        for name in names {
            match self.shared.disk.remove(&self.shared.at(&name)) {
                Ok(()) | Err(LogError::NotFound(_)) => {}
                Err(error) => {
                    tracing::warn!(%error, "a file could not be deleted");
                    self.left.push(name);
                }
            }
        }
    }

    fn check(&mut self) -> LogResult<Opened> {
        let mut opened = Opened::default();
        let shared = Arc::clone(&self.shared);
        let list = read_lock(&shared.view).list.clone();
        let covered = covered(&list);
        let mut end = list.base;
        for line in list.logs.iter().filter(|l| !l.is_empty()) {
            if let Some(last) = line.last() {
                shared.check_closed(line, covered, &mut opened)?;
                end = last;
            } else {
                end = self.check_growing(line, &mut opened)?;
            }
        }
        write_lock(&shared.view).end = end;
        self.synced = end;
        Ok(opened)
    }

    /// Reads the newest file past the cache and decides where the log ends.
    fn check_growing(&mut self, line: &LogLine, opened: &mut Opened) -> LogResult<End> {
        let shared = Arc::clone(&self.shared);
        let number = line.file.number;
        let name = log_name(number);
        let file = match shared.disk.open(&shared.at(&name)) {
            Ok(file) => file,
            Err(LogError::NotFound(_)) => {
                return Err(LogError::damage(
                    name,
                    "it is in the list and not on the disk",
                ));
            }
            Err(e) => return Err(e),
        };
        // What a stopped process wrote may still be in the cache only. After
        // this, what is read past the cache would survive a power cut.
        file.sync()?;
        let mut walker = shared.walker(line, &file)?.uncached();
        let range = Range {
            first: line.file.first,
            prev: line.prev,
            last: None,
        };
        let found = scan(&mut walker, range, self.facts.accepted)?;
        opened.lost(number, &found);
        let log = Arc::new(OpenLog {
            number,
            file,
            size: line.file.size,
            index: RwLock::new(found.index),
        });
        let end = found.end;
        if let Some(from) = found.unsure {
            // Where the cache cannot be passed, a frame that a failed sync lost
            // may still show. Written once more, it is on the disk.
            write_again(&log, from)?;
        }
        let mut goes_on = true;
        if found.cut {
            tracing::warn!(
                log_file = number,
                end = end.position,
                "an unfinished frame was dropped"
            );
            opened.cut_end = true;
            goes_on = false;
        }
        if let Some((position, why)) = found.lost {
            tracing::error!(log_file = number, position, why, "damage in the log");
            goes_on = false;
        }
        if let Some((position, why)) = found.lost_end {
            // The list stays as it is, so that the next start finds the same.
            self.stuck = Some(log.lost(position, &why));
            goes_on = true;
        }
        if goes_on {
            if self.stuck.is_none() && found.unsure.is_some() {
                // The power went before the last mark arrived.
                write_mark(&log, end, shared.seed)?;
                log.file.sync()?;
            }
            write_lock(&shared.view).growing = Some(log);
        } else {
            // Nothing is written over an unfinished frame: the file is closed.
            self.change(vec![Change::LogClosed { number, end }])?;
            shared.save_index(&log, end.position);
            shared.keep_closed(&log);
        }
        Ok(end)
    }

    fn fail(&mut self, error: LogError) -> LogError {
        let error = error.last_word();
        tracing::error!(%error, folder = %self.shared.path.display(),
            "the folder takes no more writes");
        self.failed = Some(error.clone());
        error
    }

    fn usable(&self) -> LogResult<()> {
        self.failed.clone().map_or(Ok(()), Err)
    }

    /// The error after which this folder takes no more writes.
    pub fn failed(&self) -> Option<&LogError> {
        self.failed.as_ref()
    }

    fn change(&mut self, changes: Vec<Change>) -> LogResult<()> {
        self.change_and(changes, |_| {})
    }

    /// Writes changes of the list to both copies, then shows them to readers
    /// together with what `then` does.
    fn change_and(
        &mut self,
        mut changes: Vec<Change>,
        then: impl FnOnce(&mut View),
    ) -> LogResult<()> {
        if self.gone {
            changes.insert(0, Change::Gone);
            if !self.left.is_empty() {
                changes.insert(1, Change::Leaving(self.left.clone()));
            }
        }
        let shared = Arc::clone(&self.shared);
        let written = self.lists.write(&changes, || {
            let mut list = read_lock(&shared.view).list.clone();
            for change in &changes {
                list.apply(change);
            }
            list
        });
        match written {
            Ok(()) => {}
            Err(e) if e.is_for_now() => return Err(e),
            Err(e) => return Err(self.fail(e)),
        }
        self.gone = false;
        let mut view = write_lock(&shared.view);
        for change in &changes {
            view.list.apply(change);
        }
        then(&mut view);
        Ok(())
    }

    /// Takes files off the list, then off the disk.
    fn forget(&mut self, mut changes: Vec<Change>, names: Vec<String>) -> LogResult<()> {
        changes.push(Change::Leaving(names.clone()));
        self.change(changes)?;
        self.delete(names);
        self.sync_names()?;
        self.gone = true;
        Ok(())
    }

    fn sync_names(&mut self) -> LogResult<()> {
        let done = self.shared.disk.sync_dir(&self.shared.path);
        done.map_err(|e| self.fail(e))
    }

    /// The random id this folder got when it was made.
    pub fn id(&self) -> [u8; 16] {
        read_lock(&self.shared.view).list.id
    }

    pub fn facts(&self) -> &Facts {
        &self.facts
    }

    /// Returns when both copies are synced.
    pub fn set_facts(&mut self, facts: Facts) -> LogResult<()> {
        self.usable()?;
        if facts != self.facts {
            self.change(vec![Change::Facts(facts.clone())])?;
            self.facts = facts;
        }
        Ok(())
    }

    pub fn end(&self) -> End {
        read_lock(&self.shared.view).end
    }

    /// The first position that is still in the log (1 when nothing was deleted).
    pub fn first(&self) -> u64 {
        read_lock(&self.shared.view).list.base.position + 1
    }

    /// Write the frame after the last one; refuses one that does not follow.
    /// It counts only after [`Self::sync`]. An error is final: the folder takes
    /// no more frames. Only one that [`LogError::is_for_now`], no room for the next log
    /// file, is not: the frame can be appended again later.
    pub fn append(&mut self, frame: &Frame) -> LogResult<()> {
        self.usable()?;
        if let Some(damage) = &self.stuck {
            return Err(damage.clone());
        }
        let end = self.end();
        if frame.head.position == u64::MAX {
            return Err(LogError::Refused("no frame can come after it".to_owned()));
        }
        if frame.head.position != end.position + 1 || frame.head.prev != end.hash {
            return Err(LogError::NotNext {
                position: frame.head.position,
                end: end.position,
            });
        }
        if self
            .facts
            .store
            .is_some_and(|store| store != frame.head.store)
        {
            return Err(LogError::Refused(format!(
                "frame {} belongs to another store",
                frame.head.position
            )));
        }
        let length = frame.bytes().len() as u64;
        if length > u64::from(u32::MAX) {
            return Err(LogError::Refused("a frame has at most 4 GiB".to_owned()));
        }
        let growing = read_lock(&self.shared.view).growing.clone();
        let log = match growing {
            // A mark must fit behind it.
            Some(log) if after(read_lock(&log.index).used, length) + SLOT <= log.size => log,
            _ => self.next_log_file(length)?,
        };
        let at = read_lock(&log.index).used;
        let slot = Slot {
            position: frame.head.position,
            length,
            synced: self.synced,
            number: log.number,
        };
        let written = write_frame(&*log.file, at, &slot.bytes(self.shared.seed), frame);
        written.map_err(|e| self.fail(e))?;
        self.unsynced = true;
        write_lock(&log.index).push(at, frame);
        lock(&self.shared.recent).put(log.number, frame);
        write_lock(&self.shared.view).end = frame.end();
        Ok(())
    }

    /// Closes the growing file and begins the next, with room for a frame of
    /// `length` bytes. The list names it before it gets a frame.
    fn next_log_file(&mut self, length: u64) -> LogResult<Arc<OpenLog>> {
        // The list may only state frames that are on the disk.
        self.sync()?;
        let shared = Arc::clone(&self.shared);
        let size = self.log_size.max(after(0, length) + SLOT);
        let spare = {
            let mut spare = lock(&self.spare);
            if matches!(&*spare, Spare::Ready { size: s, .. } if *s >= size) {
                std::mem::replace(&mut *spare, Spare::None)
            } else {
                Spare::None
            }
        };
        let (path, file, size) = if let Spare::Ready { path, file, size } = spare {
            (path, file, size)
        } else {
            let path = shared.temporary();
            let file = new_log_file(&shared, &path, size)?;
            (path, file, size)
        };
        let (end, number, growing) = {
            let view = read_lock(&shared.view);
            (view.end, view.list.next, view.growing.clone())
        };
        let name = log_name(number);
        let renamed = shared.disk.rename(&path, &shared.at(&name));
        renamed.map_err(|e| self.fail(e))?;
        self.sync_names()?;

        let mut changes = Vec::new();
        let mut leaving = Vec::new();
        if let Some(old) = &growing {
            if read_lock(&old.index).used == 0 {
                // Never used: too small for the first frame.
                changes.push(Change::LogRemoved(old.number));
                leaving.push(log_name(old.number));
            } else {
                changes.push(Change::LogClosed {
                    number: old.number,
                    end,
                });
            }
        }
        changes.push(Change::LogAdded(LogLine {
            file: LogFile {
                number,
                first: end.position + 1,
                last: None,
                size,
            },
            prev: end.hash,
            end: Hash::default(),
        }));
        let listed = if leaving.is_empty() {
            self.change(changes)
        } else {
            self.forget(changes, leaving)
        };
        if let Err(e) = listed {
            if self.failed.is_none() {
                // Only the list had no room: take the file back.
                let _ = shared.disk.remove(&shared.at(&name));
            }
            return Err(e);
        }
        let log = Arc::new(OpenLog {
            number,
            file,
            size,
            index: RwLock::new(Index::new(end.position + 1)),
        });
        if let Some(old) = growing.filter(|old| read_lock(&old.index).used > 0) {
            shared.save_index(&old, end.position);
            shared.keep_closed(&old);
        }
        write_lock(&shared.view).growing = Some(Arc::clone(&log));
        Ok(log)
    }

    /// Returns when every appended frame would survive a power cut.
    pub fn sync(&mut self) -> LogResult<()> {
        self.usable()?;
        if !self.unsynced {
            return Ok(());
        }
        let (end, growing) = {
            let view = read_lock(&self.shared.view);
            (view.end, view.growing.clone())
        };
        let Some(log) = growing else {
            return Ok(());
        };
        log.file.sync().map_err(|e| self.fail(e))?;
        self.synced = end;
        self.unsynced = false;
        // It reaches the disk some time later, or with the next frame.
        let marked = write_mark(&log, end, self.shared.seed);
        marked.map_err(|e| self.fail(e))
    }

    /// End the log at `position`: later frames are set aside, their bytes stay.
    /// After damage at the end of the log this is also how it goes on: the
    /// frames after [`Self::end`] are given up.
    pub fn set_aside_after(&mut self, position: u64) -> LogResult<()> {
        self.usable()?;
        let old = self.end();
        if position >= old.position && self.stuck.is_none() {
            return Ok(());
        }
        let position = position.min(old.position);
        // The list may only state frames that are on the disk.
        self.sync()?;
        let end = self.reader().end_at(position)?.ok_or_else(|| {
            LogError::Refused(format!("frame {position} is not in the log any more"))
        })?;
        let (lines, growing) = {
            let view = read_lock(&self.shared.view);
            (view.list.logs.clone(), view.growing.clone())
        };
        let mut changes = Vec::new();
        for line in lines.iter().filter(|l| !l.is_empty()) {
            if line.file.last.is_none_or(|last| last > position) {
                changes.push(Change::LogClosed {
                    number: line.file.number,
                    end: if line.file.first <= position {
                        end
                    } else {
                        line.before()
                    },
                });
            }
        }
        let turns = Arc::clone(&self.shared);
        self.change_and(changes, |view| {
            view.end = end;
            view.growing = None;
            turns.turns.fetch_add(1, Ordering::Release);
        })?;
        self.synced = end;
        self.stuck = None;
        if let Some(log) = growing {
            self.shared.save_index(&log, position);
            self.shared.keep_closed(&log);
        }
        Ok(())
    }

    pub fn reader(&self) -> Reader {
        Reader {
            shared: Arc::clone(&self.shared),
        }
    }

    pub fn log_files(&self) -> Vec<LogFile> {
        self.reader().log_files()
    }

    pub fn files(&self) -> Vec<Named> {
        self.reader().files()
    }

    /// Work for another thread: the next log file, once half of this one is
    /// used. `None`: nothing to do now. See [`SpareJob`].
    pub fn spare_job(&self) -> Option<SpareJob> {
        let due = read_lock(&self.shared.view)
            .growing
            .as_ref()
            .is_none_or(|log| read_lock(&log.index).used >= log.size / 2);
        let mut spare = lock(&self.spare);
        if !due || self.failed.is_some() || !matches!(*spare, Spare::None) {
            return None;
        }
        *spare = Spare::Underway;
        Some(SpareJob {
            shared: Arc::clone(&self.shared),
            spare: Arc::clone(&self.spare),
            size: self.log_size,
            _lock: Arc::clone(&self.lock),
        })
    }

    /// Where to write a file before [`Self::adopt`] gives it its name. Any
    /// thread may write it. It holds the lock of the folder until it is dropped
    /// or adopted.
    pub fn new_file(&self) -> LogResult<NewFile> {
        self.usable()?;
        NewFile::make(&self.shared, &self.lock)
    }

    /// Name a finished [`NewFile`] in the list. The same kind and name with the
    /// same hash again is fine, and puts good bytes where damaged ones were;
    /// with another hash it is refused.
    pub fn adopt(&mut self, file: NewFile, kind: Kind, name: &str, note: Vec<u8>) -> LogResult<()> {
        let name = name.to_owned();
        self.adopt_all(vec![Naming {
            file,
            kind,
            name,
            note,
        }])
    }

    /// [`Self::adopt`] for several files, with the syncs of one: a folder that
    /// takes a thousand files does not wait a thousand times for the disk. When
    /// one of them is refused, none gets its name.
    pub fn adopt_all(&mut self, files: Vec<Naming>) -> LogResult<()> {
        self.usable()?;
        let mut targets = Vec::with_capacity(files.len());
        let mut changes = Vec::new();
        let mut added = BTreeMap::new();
        {
            let view = read_lock(&self.shared.view);
            for Naming {
                file,
                kind,
                name,
                note,
            } in &files
            {
                if !Arc::ptr_eq(&file.shared, &self.shared)
                    || !matches!(file.state, FileState::Finished)
                {
                    return Err(LogError::Refused(format!(
                        "the file for {name} is not finished, or of another folder"
                    )));
                }
                let target = self.shared.at(&kind.file_name(name)?);
                let hash = file.hash();
                let key = (*kind, name.clone());
                let listed = view.list.named.get(&key).map(|named| named.hash);
                let listed = listed.or_else(|| added.get(&key).map(|(hash, _)| *hash));
                match listed {
                    Some(there) if there != hash => {
                        return Err(LogError::Refused(format!(
                            "{name} is there already with other bytes"
                        )))
                    }
                    Some(_) => {}
                    None => {
                        added.insert(key, (hash, target.clone()));
                        changes.push(Change::FileAdded(Named {
                            kind: *kind,
                            name: name.clone(),
                            size: file.size(),
                            hash,
                            note: note.clone(),
                            proven: false,
                        }));
                    }
                }
                targets.push(target);
            }
        }
        for (mut naming, target) in files.into_iter().zip(&targets) {
            let renamed = self.shared.disk.rename(&naming.file.path, target);
            renamed.map_err(|e| self.fail(e))?;
            naming.file.state = FileState::Named;
        }
        if targets.is_empty() {
            return Ok(());
        }
        self.sync_names()?;
        if changes.is_empty() {
            return Ok(());
        }
        let done = self.change(changes);
        if done.is_err() && self.failed.is_none() {
            for (_, target) in added.values() {
                let _ = self.shared.disk.remove(target);
            }
        }
        done
    }

    pub fn set_proven(&mut self, kind: Kind, name: &str) -> LogResult<()> {
        self.usable()?;
        let proven = self.reader().file(kind, name)?.map(|n| n.proven);
        match proven {
            None => Err(LogError::NotFound(name.to_owned())),
            Some(true) => Ok(()),
            Some(false) => self.change(vec![Change::FileProven(kind, name.to_owned())]),
        }
    }

    /// Off the list first, then off the disk. Names that are not there are fine.
    pub fn remove_files(&mut self, names: &[(Kind, String)]) -> LogResult<()> {
        self.usable()?;
        let mut changes = Vec::new();
        let mut leaving = Vec::new();
        {
            let view = read_lock(&self.shared.view);
            let there: BTreeSet<_> = names
                .iter()
                .filter(|n| view.list.named.contains_key(n))
                .collect();
            for (kind, name) in there {
                changes.push(Change::FileRemoved(*kind, name.clone()));
                leaving.push(kind.file_name(name)?);
            }
        }
        if changes.is_empty() {
            return Ok(());
        }
        self.forget(changes, leaving)
    }

    /// Delete the closed log files that end before `position`, oldest first.
    pub fn remove_log_before(&mut self, position: u64) -> LogResult<Vec<LogFile>> {
        self.usable()?;
        let mut removed = Vec::new();
        let mut changes = Vec::new();
        let mut leaving = Vec::new();
        let (lines, mut base) = {
            let view = read_lock(&self.shared.view);
            (view.list.logs.clone(), view.list.base)
        };
        for line in lines {
            let Some(last) = line.last().filter(|last| last.position < position) else {
                continue;
            };
            if !line.is_empty() && last.position > base.position {
                base = last;
            }
            changes.push(Change::LogRemoved(line.file.number));
            leaving.push(log_name(line.file.number));
            leaving.push(index_name(line.file.number));
            removed.push(line.file);
        }
        if removed.is_empty() {
            return Ok(removed);
        }
        changes.push(Change::Base(base));
        self.forget(changes, leaving)?;
        lock(&self.shared.closed).retain(|l| removed.iter().all(|r| r.number != l.number));
        Ok(removed)
    }

    /// Start an empty log that goes on after `end`, for a copy that got a
    /// snapshot instead of the old frames. Refused when the folder has frames:
    /// [`Self::set_aside_after`] the position before [`Self::first`] first.
    pub fn start_after(&mut self, end: End) -> LogResult<()> {
        self.usable()?;
        let old = self.end();
        if self.first() <= old.position || self.stuck.is_some() {
            return Err(LogError::Refused(format!(
                "the folder has frames {} to {}",
                self.first(),
                old.position
            )));
        }
        if old == end {
            return Ok(());
        }
        if end.position == u64::MAX {
            return Err(LogError::Refused("no frame can come after it".to_owned()));
        }
        let growing = read_lock(&self.shared.view).growing.clone();
        let mut changes = vec![Change::Base(end)];
        // It has no frames; the next start deletes it when this process does not.
        let unused: Vec<String> = growing.iter().map(|log| log_name(log.number)).collect();
        changes.extend(growing.map(|log| Change::LogRemoved(log.number)));
        changes.push(Change::Leaving(unused.clone()));
        self.change_and(changes, |view| {
            view.end = end;
            view.growing = None;
        })?;
        self.synced = end;
        self.delete(unused);
        self.sync_names()?;
        self.gone = true;
        Ok(())
    }

    /// Put good bytes where a file of the list is damaged or missing. The new
    /// bytes must have the hash that the list names.
    pub fn replace_file(&mut self, kind: Kind, name: &str, file: NewFile) -> LogResult<()> {
        if self.reader().file(kind, name)?.is_none() {
            return Err(LogError::NotFound(name.to_owned()));
        }
        self.adopt(file, kind, name, Vec::new())
    }

    /// Write a closed log file again with frames from another place, after
    /// damage in it. `frames` are all frames of its range, in order; they must
    /// chain with the frames before and after, whose hashes the list knows. The
    /// new file gets a new number and the damaged one is deleted.
    pub fn replace_log(
        &mut self,
        number: u64,
        frames: impl Iterator<Item = LogResult<Frame>>,
    ) -> LogResult<()> {
        self.usable()?;
        let shared = Arc::clone(&self.shared);
        let (line, next) = {
            let view = read_lock(&shared.view);
            let line = view.list.logs.iter().find(|l| l.file.number == number);
            (line.cloned(), view.list.next)
        };
        let Some((line, last)) = line.and_then(|l| l.last().map(|last| (l, last))) else {
            return Err(LogError::Refused(format!(
                "{} is no closed file of the log",
                log_name(number)
            )));
        };
        let path = shared.temporary();
        let file = shared.disk.create(&path, line.file.size)?;
        let filled = fill(&*file, frames, &line, last, next, shared.seed);
        let index = match filled.and_then(|index| file.sync().map(|()| index)) {
            Ok(index) => index,
            Err(e) => {
                let _ = shared.disk.remove(&path);
                return Err(e);
            }
        };
        // A log file with frames that no list names stops a start. So the list
        // says first that this one may be deleted when it is found alone.
        if let Err(e) = self.change(vec![Change::Leaving(vec![log_name(next)])]) {
            let _ = shared.disk.remove(&path);
            return Err(e);
        }
        let target = shared.at(&log_name(next));
        let renamed = shared.disk.rename(&path, &target);
        renamed.map_err(|e| self.fail(e))?;
        self.sync_names()?;
        let size = line.file.size;
        let mut by = line;
        by.file.number = next;
        let listed = self.forget(
            vec![Change::LogReplaced { number, by }],
            vec![log_name(number), index_name(number)],
        );
        if let Err(e) = listed {
            if self.failed.is_none() {
                let _ = shared.disk.remove(&target);
            }
            return Err(e);
        }
        let log = Arc::new(OpenLog {
            number: next,
            file,
            size,
            index: RwLock::new(index),
        });
        shared.save_index(&log, last.position);
        lock(&shared.closed).retain(|l| l.number != number);
        shared.keep_closed(&log);
        Ok(())
    }

    /// Bytes on the disk: log files, other files.
    pub fn bytes(&self) -> (u64, u64) {
        let view = read_lock(&self.shared.view);
        (
            view.list.logs.iter().map(|l| l.file.size).sum(),
            view.list.named.values().map(|n| n.size).sum(),
        )
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let spare = std::mem::replace(&mut *lock(&self.spare), Spare::None);
        if let Spare::Ready { path, .. } = spare {
            let _ = self.shared.disk.remove(&path);
        }
    }
}

/// Whether a name on the disk is one that only a store with a list has.
fn is_of_a_store(name: &str) -> bool {
    log_number(name).is_some() || Kind::ALL.iter().any(|k| name.starts_with(k.prefix()))
}

fn is_blank(file: &dyn DiskFile) -> LogResult<bool> {
    let size = file.len()?;
    let mut piece = vec![0; PIECE.min(size) as usize];
    let mut at = 0;
    while at < size {
        let part = (size - at).min(PIECE) as usize;
        file.read_at(at, &mut piece[..part])?;
        if !all_zero(&piece[..part]) {
            return Ok(false);
        }
        at += part as u64;
    }
    Ok(true)
}

/// One write for a small frame; for a large one two, instead of a copy of it.
fn write_frame(file: &dyn DiskFile, at: u64, slot: &[u8], frame: &Frame) -> LogResult<()> {
    let bytes = frame.bytes();
    if bytes.len() <= 64 * 1024 {
        let mut both = Vec::with_capacity(slot.len() + bytes.len());
        both.extend_from_slice(slot);
        both.extend_from_slice(bytes);
        return file.write_at(at, &both);
    }
    file.write_at(at, slot)?;
    file.write_at(at + SLOT, bytes)
}

/// Says behind the last frame that everything up to `end` was synced, so that a
/// later start can tell damage from an unfinished write.
fn write_mark(log: &OpenLog, end: End, seed: u64) -> LogResult<()> {
    let at = read_lock(&log.index).used;
    if at + SLOT > log.size {
        return Ok(());
    }
    let mark = Slot {
        position: 0,
        length: 0,
        synced: end,
        number: log.number,
    };
    log.file.write_at(at, &mark.bytes(seed))
}

/// Writes the bytes from `from` to the end of the last frame once more.
fn write_again(log: &OpenLog, from: u64) -> LogResult<()> {
    let end = read_lock(&log.index).used;
    let mut at = from;
    while at < end {
        let mut piece = vec![0; PIECE.min(end - at) as usize];
        log.file.read_at_uncached(at, &mut piece)?;
        log.file.write_at(at, &piece)?;
        at += piece.len() as u64;
    }
    log.file.sync()
}

fn fill(
    file: &dyn DiskFile,
    mut frames: impl Iterator<Item = LogResult<Frame>>,
    line: &LogLine,
    last: End,
    number: u64,
    seed: u64,
) -> LogResult<Index> {
    let mut end = line.before();
    let mut index = Index::new(line.file.first);
    while end.position < last.position {
        let frame = frames.next().ok_or_else(|| {
            LogError::NotFound(format!("frame {} for the repair", end.position + 1))
        })??;
        if frame.head.position != end.position + 1 || frame.head.prev != end.hash {
            return Err(LogError::NotNext {
                position: frame.head.position,
                end: end.position,
            });
        }
        let at = index.used;
        let length = frame.bytes().len() as u64;
        if after(at, length) > line.file.size || length > u64::from(u32::MAX) {
            return Err(LogError::Refused("these frames do not fit".to_owned()));
        }
        let slot = Slot {
            position: frame.head.position,
            length,
            synced: end,
            number,
        };
        write_frame(file, at, &slot.bytes(seed), &frame)?;
        index.push(at, &frame);
        end = frame.end();
    }
    if end != last {
        return Err(LogError::Refused(format!(
            "frame {} of the repair is not the one in the list",
            last.position
        )));
    }
    Ok(index)
}
