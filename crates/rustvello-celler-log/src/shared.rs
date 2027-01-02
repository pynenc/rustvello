//! What the owner of a folder and its readers share: the list as they see it,
//! open log files, and the frames of the last moments.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use crate::disk::{Disk, DiskFile};
use crate::error::{LogError, LogResult};
use crate::folder::{Kind, Opened, SnapshotNote};
use crate::frame::{u64_at, End, Frame};
use crate::list::{List, LogLine};
use crate::log::{index_name, log_name, read_lock, scan, Index, OpenLog, Range, Scan, Walker};

/// Closed log files that stay open, with their index in memory.
const OPEN_CLOSED: usize = 64;
/// Frames that stay in memory after they were written or read.
const RECENT_BYTES: usize = 8 * 1024 * 1024;
const RECENT_FRAME: usize = 1024 * 1024;

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What the owner and the readers share.
pub(crate) struct Shared {
    pub disk: Arc<dyn Disk>,
    pub path: PathBuf,
    /// From the folder's id; see [`Slot::bytes`].
    pub seed: u64,
    pub view: RwLock<View>,
    pub closed: Mutex<VecDeque<Arc<OpenLog>>>,
    pub recent: Mutex<Recent>,
    temporary: AtomicU64,
    /// Goes up when frames are set aside.
    pub turns: AtomicU64,
    /// Another process owns the folder; the view stays as it was read.
    outside: bool,
}

pub(crate) struct View {
    pub list: List,
    pub end: End,
    pub growing: Option<Arc<OpenLog>>,
}

#[derive(Default)]
pub(crate) struct Recent {
    /// Number of the log file and a frame of it, oldest first.
    frames: VecDeque<(u64, Frame)>,
    bytes: usize,
}

impl Recent {
    pub fn get(&self, number: u64, position: u64) -> Option<Frame> {
        self.frames
            .iter()
            .rev()
            .find(|(n, f)| *n == number && f.head.position == position)
            .map(|(_, f)| f.clone())
    }

    pub fn put(&mut self, number: u64, frame: &Frame) {
        let size = frame.bytes().len();
        if size > RECENT_FRAME {
            return;
        }
        self.bytes += size;
        self.frames.push_back((number, frame.clone()));
        while self.bytes > RECENT_BYTES || self.frames.len() > 64 {
            let Some((_, old)) = self.frames.pop_front() else {
                break;
            };
            self.bytes -= old.bytes().len();
        }
    }
}

impl Shared {
    pub fn new(disk: Arc<dyn Disk>, path: &Path, list: List, outside: bool) -> Arc<Self> {
        Arc::new(Self {
            disk,
            path: path.to_path_buf(),
            seed: u64_at(&list.id, 0),
            view: RwLock::new(View {
                list,
                end: End::default(),
                growing: None,
            }),
            closed: Mutex::new(VecDeque::new()),
            recent: Mutex::new(Recent::default()),
            temporary: AtomicU64::new(0),
            turns: AtomicU64::new(0),
            outside,
        })
    }

    pub fn at(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }

    /// Temporary names that are on the disk already are not given again.
    pub fn skip_temporary(&self, names: &[String]) {
        let taken = names
            .iter()
            .filter_map(|n| n.strip_prefix("tmp-")?.parse().ok());
        let next = taken.max().map_or(0, |n: u64| n.saturating_add(1));
        self.temporary.store(next, Ordering::Relaxed);
    }

    pub fn temporary(&self) -> PathBuf {
        let n = self.temporary.fetch_add(1, Ordering::Relaxed);
        self.at(&format!("tmp-{n}"))
    }

    /// The log file with the frame at `position`, and the last position that is
    /// known to be in it. `None`: before the first frame or after the end.
    pub fn locate(&self, position: u64) -> LogResult<Option<(Arc<OpenLog>, u64)>> {
        loop {
            let line = {
                let view = read_lock(&self.view);
                if position <= view.list.base.position || position > view.end.position {
                    return Ok(None);
                }
                let Some(line) = view.list.logs.iter().rev().find(|l| l.holds(position)) else {
                    return Err(LogError::damage(
                        self.path.display().to_string(),
                        format!("no file of the list has frame {position}"),
                    ));
                };
                match &view.growing {
                    Some(log) if log.number == line.file.number => {
                        return Ok(Some((Arc::clone(log), view.end.position)));
                    }
                    _ => line.clone(),
                }
            };
            let number = line.file.number;
            let listed = || {
                let view = read_lock(&self.view);
                view.list.logs.iter().any(|l| l.file.number == number)
            };
            match self.closed_log(&line) {
                Ok(log) => return Ok(Some((log, line.file.last.unwrap_or(position)))),
                // Deleted or replaced between the two looks.
                Err(LogError::NotFound(_)) if !listed() => {}
                Err(e) => return Err(self.missing(e)),
            }
        }
    }

    /// What it means that a file of the list is not on the disk. Beside another
    /// process it only means that the list is old.
    pub fn missing(&self, error: LogError) -> LogError {
        match error {
            LogError::NotFound(file) if !self.outside => {
                LogError::damage(file, "it is in the list and not on the disk")
            }
            other => other,
        }
    }

    /// A closed log file with its index: open already, or with the index file
    /// beside it, or by reading it whole.
    pub fn closed_log(&self, line: &LogLine) -> LogResult<Arc<OpenLog>> {
        let number = line.file.number;
        {
            let mut closed = lock(&self.closed);
            let there = closed.iter().position(|l| l.number == number);
            if let Some(log) = there.and_then(|n| closed.remove(n)) {
                closed.push_front(Arc::clone(&log));
                return Ok(log);
            }
        }
        let file = self.disk.open(&self.at(&log_name(number)))?;
        let index = match self.saved_index(line) {
            Some(index) => index,
            None => self.scan_closed(line, &file, false)?.index,
        };
        let log = Arc::new(OpenLog {
            number,
            file,
            size: line.file.size,
            index: RwLock::new(index),
        });
        self.keep_closed(&log);
        Ok(log)
    }

    pub fn keep_closed(&self, log: &Arc<OpenLog>) {
        let mut closed = lock(&self.closed);
        closed.retain(|l| l.number != log.number);
        closed.push_front(Arc::clone(log));
        closed.truncate(OPEN_CLOSED);
    }

    pub fn saved_index(&self, line: &LogLine) -> Option<Index> {
        let file = self
            .disk
            .open(&self.at(&index_name(line.file.number)))
            .ok()?;
        let mut bytes = vec![0; usize::try_from(file.len().ok()?).ok()?];
        file.read_at(0, &mut bytes).ok()?;
        Index::read(&bytes, line.file.number, line.file.first, line.file.last?)
    }

    pub fn scan_closed(
        &self,
        line: &LogLine,
        file: &Arc<dyn DiskFile>,
        uncached: bool,
    ) -> LogResult<Scan> {
        let mut walker = self.walker(line, file)?;
        if uncached {
            walker = walker.uncached();
        }
        let range = Range {
            first: line.file.first,
            prev: line.prev,
            last: line.last(),
        };
        scan(&mut walker, range, 0)
    }

    /// Reads a closed file whole and notes its damage. Files that end at or
    /// before `covered` are checked when they are read.
    pub fn check_closed(&self, line: &LogLine, covered: u64, opened: &mut Opened) -> LogResult<()> {
        let number = line.file.number;
        if line.file.last.is_some_and(|last| last <= covered) {
            return Ok(());
        }
        let file = match self.disk.open(&self.at(&log_name(number))) {
            Ok(file) => file,
            Err(LogError::NotFound(_)) => {
                tracing::error!(log_file = number, "a log file is not on the disk");
                opened.damage.push((number, line.file.first));
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        let found = self.scan_closed(line, &file, false)?;
        if let Some((position, why)) = found.lost {
            tracing::error!(log_file = number, position, why, "damage in the log");
            opened.damage.push((number, position));
        }
        self.keep_closed(&Arc::new(OpenLog {
            number,
            file,
            size: line.file.size,
            index: RwLock::new(found.index),
        }));
        Ok(())
    }

    pub fn walker(&self, line: &LogLine, file: &Arc<dyn DiskFile>) -> LogResult<Walker> {
        let size = file.len()?;
        let limit = size.min(line.file.size);
        let mut walker = Walker::new(Arc::clone(file), line.file.number, self.seed, limit);
        walker.short = size < line.file.size;
        Ok(walker)
    }

    /// Only a help for later reads: not synced, and a failure costs a warning.
    pub fn save_index(&self, log: &OpenLog, last: u64) {
        let first = read_lock(&log.index).first;
        if last < first {
            return;
        }
        let bytes = read_lock(&log.index).bytes(log.number, last);
        let path = self.at(&index_name(log.number));
        let saved = (|| {
            if self.disk.exists(&path)? {
                self.disk.remove(&path)?;
            }
            self.disk.create(&path, 0)?.write_at(0, &bytes)
        })();
        if let Err(error) = saved {
            tracing::warn!(%error,
                "the index of a log file was not written; it is made again when needed");
        }
    }
}

/// Up to here the newest proven snapshot stands for the log.
pub(crate) fn covered(list: &List) -> u64 {
    list.named
        .values()
        .filter(|n| n.kind == Kind::Snapshot && n.proven)
        .filter_map(|n| SnapshotNote::from_bytes(&n.note))
        .max_by_key(|note| note.end.position)
        .map_or(0, |note| note.begin.position)
}
