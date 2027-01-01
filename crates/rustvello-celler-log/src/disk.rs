//! The few things a store asks of a file system.
//!
//! `RealDisk` does them with `std::fs`; `sim::SimDisk` does them in memory and
//! can lose, tear, swap and forget what was not synced.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::error::LogResult;

pub use crate::real::RealDisk;

/// An open file. Reads may come from any thread; only one thread writes.
pub trait DiskFile: Send + Sync {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> LogResult<()>;
    /// Fills `into`, or fails when the file ends before.
    fn read_at(&self, offset: u64, into: &mut [u8]) -> LogResult<()>;
    /// [`Self::read_at`] past the system's cache: what is really on the disk.
    fn read_at_uncached(&self, offset: u64, into: &mut [u8]) -> LogResult<()>;
    /// Returns when the bytes would survive a power cut (`F_FULLFSYNC` on macOS).
    fn sync(&self) -> LogResult<()>;
    fn len(&self) -> LogResult<u64>;
    fn is_empty(&self) -> LogResult<bool> {
        Ok(self.len()? == 0)
    }
}

/// Held for as long as a process uses a folder.
pub trait DiskLock: Send + Sync {}

pub trait Disk: Send + Sync {
    fn create_dir_all(&self, path: &Path) -> LogResult<()>;
    /// Refuses a second holder, in this process or another, and a network disk.
    fn lock(&self, path: &Path) -> LogResult<Box<dyn DiskLock>>;
    /// A new file of `size` zeros; fails when the name is taken.
    fn create(&self, path: &Path, size: u64) -> LogResult<Arc<dyn DiskFile>>;
    fn open(&self, path: &Path) -> LogResult<Arc<dyn DiskFile>>;
    fn exists(&self, path: &Path) -> LogResult<bool>;
    fn list(&self, path: &Path) -> LogResult<Vec<PathBuf>>;
    fn rename(&self, from: &Path, to: &Path) -> LogResult<()>;
    fn remove(&self, path: &Path) -> LogResult<()>;
    fn sync_dir(&self, path: &Path) -> LogResult<()>;
    /// Free bytes for this folder.
    fn free(&self, path: &Path) -> LogResult<u64>;
}
