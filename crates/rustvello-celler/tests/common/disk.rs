//! The real disk, counted, and without the wait for the hardware when a test does
//! not need it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rustvello_celler_log::disk::{Disk, DiskFile, DiskLock, RealDisk};
use rustvello_celler_log::LogResult;

#[derive(Default)]
struct Counts {
    log_bytes: AtomicU64,
    syncs: AtomicU64,
}

/// A real disk that counts.
pub struct Watched {
    disk: Arc<dyn Disk>,
    /// Without it a sync says it is done and does nothing: the files outlive the
    /// process, but not the machine.
    flush: bool,
    counts: Arc<Counts>,
    /// Whether the file of this name is a log file now: a new one gets its name
    /// only after it was made under another.
    names: Mutex<HashMap<PathBuf, Arc<AtomicBool>>>,
}

fn is_log(path: &Path) -> bool {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    name.starts_with("log-") && !name.ends_with(".index")
}

impl Watched {
    pub fn new(flush: bool) -> Arc<Self> {
        Arc::new(Self {
            disk: RealDisk::new(),
            flush,
            counts: Arc::default(),
            names: Mutex::default(),
        })
    }

    fn names(&self) -> MutexGuard<'_, HashMap<PathBuf, Arc<AtomicBool>>> {
        self.names.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Bytes written to log files, without the zeros that were there first.
    pub fn log_bytes(&self) -> u64 {
        self.counts.log_bytes.load(Ordering::Relaxed)
    }

    /// How often a caller waited for the hardware, or would have.
    pub fn syncs(&self) -> u64 {
        self.counts.syncs.load(Ordering::Relaxed)
    }

    fn file(&self, path: &Path, file: Arc<dyn DiskFile>) -> Arc<dyn DiskFile> {
        let is_log = Arc::new(AtomicBool::new(is_log(path)));
        self.names().insert(path.to_owned(), Arc::clone(&is_log));
        Arc::new(WatchedFile {
            file,
            is_log,
            flush: self.flush,
            counts: Arc::clone(&self.counts),
        })
    }
}

struct WatchedFile {
    file: Arc<dyn DiskFile>,
    is_log: Arc<AtomicBool>,
    flush: bool,
    counts: Arc<Counts>,
}

impl DiskFile for WatchedFile {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> LogResult<()> {
        if self.is_log.load(Ordering::Relaxed) {
            let bytes = bytes.len() as u64;
            self.counts.log_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        self.file.write_at(offset, bytes)
    }
    fn read_at(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.file.read_at(offset, into)
    }
    fn read_at_uncached(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.file.read_at_uncached(offset, into)
    }
    fn sync(&self) -> LogResult<()> {
        self.counts.syncs.fetch_add(1, Ordering::Relaxed);
        if self.flush {
            self.file.sync()?;
        }
        Ok(())
    }
    fn len(&self) -> LogResult<u64> {
        self.file.len()
    }
}

impl Disk for Watched {
    fn create_dir_all(&self, path: &Path) -> LogResult<()> {
        self.disk.create_dir_all(path)
    }
    fn lock(&self, path: &Path) -> LogResult<Box<dyn DiskLock>> {
        self.disk.lock(path)
    }
    fn create(&self, path: &Path, size: u64) -> LogResult<Arc<dyn DiskFile>> {
        Ok(self.file(path, self.disk.create(path, size)?))
    }
    fn open(&self, path: &Path) -> LogResult<Arc<dyn DiskFile>> {
        Ok(self.file(path, self.disk.open(path)?))
    }
    fn exists(&self, path: &Path) -> LogResult<bool> {
        self.disk.exists(path)
    }
    fn list(&self, path: &Path) -> LogResult<Vec<PathBuf>> {
        self.disk.list(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> LogResult<()> {
        self.disk.rename(from, to)?;
        let mut names = self.names();
        if let Some(file) = names.remove(from) {
            file.store(is_log(to), Ordering::Relaxed);
            names.insert(to.to_owned(), file);
        }
        Ok(())
    }
    fn remove(&self, path: &Path) -> LogResult<()> {
        self.names().remove(path);
        self.disk.remove(path)
    }
    fn sync_dir(&self, path: &Path) -> LogResult<()> {
        self.counts.syncs.fetch_add(1, Ordering::Relaxed);
        if self.flush {
            self.disk.sync_dir(path)?;
        }
        Ok(())
    }
    fn free(&self, path: &Path) -> LogResult<u64> {
        self.disk.free(path)
    }
}
