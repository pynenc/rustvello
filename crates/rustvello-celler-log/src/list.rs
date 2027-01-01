//! The numbered list: which files count, their ranges and checksums, and the
//! facts of the place. It is kept twice.
//!
//! A copy is a file of zeros made at full size. Its first line holds the whole
//! list, each later line one change, with a number that goes up by one. A change
//! is written and synced in the first copy, then in the second. When there is no
//! room for the next line, both copies are made new.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::disk::{Disk, DiskFile};
use crate::error::{LogError, LogResult};
use crate::folder::{Facts, Kind, LogFile, Named};
use crate::frame::{all_zero, array_at, u64_at, End, Hash};

pub(crate) const COPIES: [&str; 2] = ["list.a", "list.b"];
const TEMPORARY: [&str; 2] = ["tmp-list.a", "tmp-list.b"];
const MAGIC: [u8; 8] = *b"CELLLST1";
/// Length, number, hash.
const LINE: usize = 32;
const LEAST_SIZE: u64 = 64 * 1024;

/// A log file in the list, with the hashes at both ends of its range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LogLine {
    pub file: LogFile,
    /// Hash of the frame before the first.
    pub prev: Hash,
    /// Hash of the last frame, once the file is closed.
    pub end: Hash,
}

impl LogLine {
    pub fn last(&self) -> Option<End> {
        self.file.last.map(|position| End {
            position,
            hash: self.end,
        })
    }

    pub fn before(&self) -> End {
        End {
            position: self.file.first - 1,
            hash: self.prev,
        }
    }

    pub fn holds(&self, position: u64) -> bool {
        self.file.first <= position && self.file.last.is_none_or(|last| position <= last)
    }

    /// Closed, and all its frames were set aside.
    pub fn is_empty(&self) -> bool {
        self.file.last.is_some_and(|last| last < self.file.first)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct List {
    pub id: [u8; 16],
    pub facts: Facts,
    /// Where the log began, or where its oldest files were deleted.
    pub base: End,
    /// Number of the next log file; numbers are never used again.
    pub next: u64,
    /// In the order of their frames.
    pub logs: Vec<LogLine>,
    pub named: BTreeMap<(Kind, String), Named>,
    /// Names that are off the list and may still be on the disk.
    pub leaving: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Change {
    Facts(Facts),
    Base(End),
    LogAdded(LogLine),
    LogClosed {
        number: u64,
        end: End,
    },
    LogRemoved(u64),
    /// The same frames in a new file.
    LogReplaced {
        number: u64,
        by: LogLine,
    },
    FileAdded(Named),
    FileProven(Kind, String),
    FileRemoved(Kind, String),
    Leaving(Vec<String>),
    /// Everything that was leaving is gone.
    Gone,
}

impl List {
    pub fn apply(&mut self, change: &Change) {
        match change {
            Change::Facts(facts) => self.facts = facts.clone(),
            Change::Base(end) => self.base = *end,
            Change::LogAdded(line) => {
                self.next = self.next.max(line.file.number + 1);
                self.logs.push(line.clone());
            }
            Change::LogClosed { number, end } => {
                for line in self.logs.iter_mut().filter(|l| l.file.number == *number) {
                    line.file.last = Some(end.position);
                    line.end = end.hash;
                }
            }
            Change::LogRemoved(number) => self.logs.retain(|l| l.file.number != *number),
            Change::LogReplaced { number, by } => {
                self.next = self.next.max(by.file.number + 1);
                for line in self.logs.iter_mut().filter(|l| l.file.number == *number) {
                    *line = by.clone();
                }
            }
            Change::FileAdded(named) => {
                self.named
                    .insert((named.kind, named.name.clone()), named.clone());
            }
            Change::FileProven(kind, name) => {
                if let Some(named) = self.named.get_mut(&(*kind, name.clone())) {
                    named.proven = true;
                }
            }
            Change::FileRemoved(kind, name) => {
                self.named.remove(&(*kind, name.clone()));
            }
            Change::Leaving(names) => self.leaving.extend_from_slice(names),
            Change::Gone => self.leaving.clear(),
        }
    }
}

#[derive(Serialize)]
enum LineOut<'a> {
    Whole(&'a List),
    Changes(&'a [Change]),
}

#[derive(Deserialize)]
enum LineIn {
    Whole(Box<List>),
    Changes(Vec<Change>),
}

fn line(number: u64, content: &LineOut<'_>) -> LogResult<Vec<u8>> {
    let content = postcard::to_stdvec(content)
        .map_err(|e| LogError::Refused(format!("the list cannot be written: {e}")))?;
    let mut out = Vec::with_capacity(LINE + content.len());
    out.extend_from_slice(&(content.len() as u64).to_le_bytes());
    out.extend_from_slice(&number.to_le_bytes());
    out.extend_from_slice(&[0; 16]);
    out.extend_from_slice(&content);
    let hash = line_hash(&out);
    out[16..LINE].copy_from_slice(&hash);
    Ok(out)
}

/// Over length and number, then the content.
fn line_hash(line: &[u8]) -> Hash {
    let mut hasher = xxhash_rust::xxh3::Xxh3Default::new();
    hasher.update(&line[..16]);
    hasher.update(&line[LINE..]);
    hasher.digest128().to_le_bytes()
}

/// One copy as it was read.
struct Read {
    file: Arc<dyn DiskFile>,
    list: List,
    number: u64,
    used: u64,
    size: u64,
    /// Nothing but zeros behind the last good line.
    clean: bool,
}

struct Copy {
    file: Arc<dyn DiskFile>,
    used: u64,
    size: u64,
}

/// The two copies on the disk. One thread writes them.
pub(crate) struct Lists {
    disk: Arc<dyn Disk>,
    folder: PathBuf,
    number: u64,
    copies: Option<[Copy; 2]>,
}

impl Lists {
    /// Both copies of a new list.
    pub fn make(disk: Arc<dyn Disk>, folder: &Path, list: &List) -> LogResult<Self> {
        let mut lists = Self {
            disk,
            folder: folder.to_path_buf(),
            number: 0,
            copies: None,
        };
        lists.make_new(list)?;
        Ok(lists)
    }

    /// The newest list of the two copies; `None` when there is no copy at all.
    /// Both are made new: after a sync that failed in the process before, neither
    /// their names nor their bytes are surely on the disk, whatever a sync says now.
    pub fn open(disk: Arc<dyn Disk>, folder: &Path) -> LogResult<Option<(Self, List)>> {
        let Some((newest, other)) = read_both(&disk, folder, true)? else {
            return Ok(None);
        };
        let equal = newest.clean
            && other
                .as_ref()
                .is_some_and(|o| o.clean && o.number == newest.number);
        let list = newest.list.clone();
        let mut lists = Self {
            disk,
            folder: folder.to_path_buf(),
            number: newest.number,
            copies: None,
        };
        if equal {
            let mut both = [Some(newest), other].into_iter().flatten().map(|r| Copy {
                file: r.file,
                used: r.used,
                size: r.size,
            });
            lists.copies = both.next().zip(both.next()).map(|(a, b)| [a, b]);
        }
        match lists.make_new(&list) {
            // Good enough for a start on a full disk.
            Err(LogError::Full(_)) if lists.copies.is_some() => {}
            made => made?,
        }
        Ok(Some((lists, list)))
    }

    /// The newest list as it is now, for a reader without the lock. Changes
    /// nothing; a line that is being written does not count yet.
    pub fn look(disk: &Arc<dyn Disk>, folder: &Path) -> LogResult<List> {
        let mut looks = 0;
        loop {
            looks += 1;
            match read_both(disk, folder, false) {
                Ok(Some((newest, _))) => return Ok(newest.list),
                Ok(None) => {
                    let shown = folder.display();
                    return Err(LogError::NotFound(format!("a store in {shown}")));
                }
                // Each copy can be read in the middle of the same new line.
                Err(LogError::Damage { .. }) if looks < 5 => {}
                Err(e) => return Err(e),
            }
        }
    }

    /// Writes the changes to both copies; `after` makes the list with them
    /// applied. Returns when both are synced. An error [`LogError::is_for_now`] left the
    /// copies as they were; any other error is final for the folder.
    pub fn write(&mut self, changes: &[Change], after: impl FnOnce() -> List) -> LogResult<()> {
        let line = line(self.number + 1, &LineOut::Changes(changes))?;
        let length = line.len() as u64;
        let copies = match &mut self.copies {
            Some(copies) if copies.iter().all(|c| c.used + length <= c.size) => copies,
            _ => return self.make_new(&after()),
        };
        for copy in copies {
            copy.file
                .write_at(copy.used, &line)
                .and_then(|()| copy.file.sync())
                .map_err(LogError::last_word)?;
            copy.used += length;
        }
        self.number += 1;
        Ok(())
    }

    /// Temporary names, sync, rename, sync of the folder. After a crash each
    /// name holds the old copy or the new one, and both are whole.
    fn make_new(&mut self, list: &List) -> LogResult<()> {
        let number = self.number + 1;
        let mut content = MAGIC.to_vec();
        content.extend_from_slice(&line(number, &LineOut::Whole(list))?);
        let used = content.len() as u64;
        let size = (used + used.max(LEAST_SIZE)).next_multiple_of(4096);
        let mut left_over = false;
        let mut make = |name: &str| {
            let path = self.folder.join(name);
            if self.disk.exists(&path)? {
                self.disk.remove(&path)?;
                left_over = true;
            }
            let file = self.disk.create(&path, size)?;
            file.write_at(0, &content)?;
            file.sync()?;
            Ok(Copy { file, used, size })
        };
        let copies = [make(TEMPORARY[0])?, make(TEMPORARY[1])?];
        if left_over {
            // Else a crash could keep the rename and forget that the name has a new
            // file: what a stopped start left half written would be the list.
            self.disk.sync_dir(&self.folder)?;
        }
        for (from, to) in TEMPORARY.iter().zip(COPIES) {
            self.disk
                .rename(&self.folder.join(from), &self.folder.join(to))
                .map_err(LogError::last_word)?;
        }
        self.disk
            .sync_dir(&self.folder)
            .map_err(LogError::last_word)?;
        self.copies = Some(copies);
        self.number = number;
        Ok(())
    }
}

/// The newer copy and the other one; `None` when there is no copy at all. One
/// copy that is damaged or cannot be read is made good by the other.
fn read_both(
    disk: &Arc<dyn Disk>,
    folder: &Path,
    owner: bool,
) -> LogResult<Option<(Read, Option<Read>)>> {
    let mut there = false;
    let mut good: Vec<Read> = Vec::new();
    let mut failed = None;
    for name in COPIES {
        let path = folder.join(name);
        match read(disk, &path, owner) {
            Ok(Some(copy)) => good.push(copy),
            Ok(None) => {
                tracing::warn!(file = %path.display(), "this copy of the list is damaged");
            }
            Err(LogError::NotFound(_)) => continue,
            Err(error @ LogError::Disk { .. }) => {
                tracing::warn!(%error, "this copy of the list cannot be read");
                failed = Some(error);
            }
            Err(e) => return Err(e),
        }
        there = true;
    }
    let damaged = |message: &str| LogError::damage(folder.display().to_string(), message);
    good.sort_by_key(|copy| copy.number);
    let Some(newest) = good.pop() else {
        return match failed {
            Some(error) => Err(error),
            None if there => Err(damaged("no copy of the list can be read")),
            None => Ok(None),
        };
    };
    let other = good.pop();
    // A crash can leave only one copy with an unfinished line, and the other is
    // then as new as its last good line, or newer by one.
    if !newest.clean
        && other
            .as_ref()
            .is_none_or(|o| !o.clean || o.number != newest.number)
    {
        return Err(damaged("both copies of the list are damaged"));
    }
    Ok(Some((newest, other)))
}

/// Reads one copy. `None`: not even its first line is good. The owner of the
/// folder reads past the cache.
fn read(disk: &Arc<dyn Disk>, path: &Path, owner: bool) -> LogResult<Option<Read>> {
    let file = disk.open(path)?;
    if owner {
        // A line that a stopped process wrote may still wait in the cache.
        file.sync()?;
    }
    let size = file.len()?;
    let mut bytes = vec![0; size as usize];
    if owner {
        file.read_at_uncached(0, &mut bytes)?;
    } else {
        file.read_at(0, &mut bytes)?;
    }
    if bytes.len() < MAGIC.len() || bytes[..MAGIC.len()] != MAGIC {
        // A higher number is a newer layout, unless the line behind it is ours.
        if bytes.len() >= MAGIC.len()
            && bytes[..7] == MAGIC[..7]
            && bytes[7] > MAGIC[7]
            && line_at(&bytes, MAGIC.len()).is_none()
        {
            return Err(LogError::Refused(format!(
                "{} was written by a newer program",
                path.display()
            )));
        }
        return Ok(None);
    }
    let mut used = MAGIC.len();
    let mut list: Option<(List, u64)> = None;
    while let Some((number, content, next)) = line_at(&bytes, used) {
        let content: LineIn = postcard::from_bytes(content).map_err(|e| {
            LogError::Refused(format!(
                "{} has a line that this program cannot read: {e}",
                path.display()
            ))
        })?;
        match (content, &mut list) {
            (LineIn::Whole(whole), None) => list = Some((*whole, number)),
            (LineIn::Changes(changes), Some((list, last))) if number == *last + 1 => {
                for change in &changes {
                    list.apply(change);
                }
                *last = number;
            }
            _ => break,
        }
        used = next;
    }
    Ok(list.map(|(list, number)| Read {
        list,
        number,
        used: used as u64,
        size,
        clean: all_zero(&bytes[used..]),
        file,
    }))
}

/// The line at `at`, if it is whole: number, content, where the next begins.
fn line_at(bytes: &[u8], at: usize) -> Option<(u64, &[u8], usize)> {
    let start = bytes.get(at..at.checked_add(LINE)?)?;
    let length = usize::try_from(u64_at(start, 0)).ok()?;
    let next = (at + LINE).checked_add(length)?;
    let line = bytes.get(at..next)?;
    let stated: Hash = array_at(line, 16);
    if length == 0 || stated != line_hash(line) {
        return None;
    }
    Some((u64_at(line, 8), &line[LINE..], next))
}
