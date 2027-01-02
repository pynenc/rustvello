//! The next log file, made on another thread before it is needed.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::disk::{DiskFile, DiskLock};
use crate::error::LogResult;
use crate::shared::{lock, Shared};

/// The next log file, made before it is needed.
pub(crate) enum Spare {
    None,
    Underway,
    Ready {
        path: PathBuf,
        file: Arc<dyn DiskFile>,
        size: u64,
    },
}

/// Makes the next log file on another thread, so that no frame waits until
/// hundreds of megabytes of zeros are on the disk.
///
/// When to ask: call [`Folder::spare_job`] after a [`Folder::sync`]; it is cheap
/// and answers `None` until half of the growing file is used, and while a job
/// runs. What to do with it: call [`Self::run`] on any other thread. There is
/// nothing to hand back: the folder takes the file when it needs one. An error
/// is only worth a log line: the folder then makes the file itself, and a later
/// `spare_job` tries again. The job holds the lock of the folder until it ends.
pub struct SpareJob {
    pub(crate) shared: Arc<Shared>,
    pub(crate) spare: Arc<Mutex<Spare>>,
    pub(crate) size: u64,
    pub(crate) _lock: Arc<dyn DiskLock>,
}

impl SpareJob {
    pub fn run(self) -> LogResult<()> {
        let path = self.shared.temporary();
        let file = new_log_file(&self.shared, &path, self.size)?;
        let mut spare = lock(&self.spare);
        if matches!(*spare, Spare::Underway) {
            *spare = Spare::Ready {
                path,
                file,
                size: self.size,
            };
        } else {
            // The folder was closed meanwhile.
            let _ = self.shared.disk.remove(&path);
        }
        Ok(())
    }
}

impl Drop for SpareJob {
    fn drop(&mut self) {
        let mut spare = lock(&self.spare);
        if matches!(*spare, Spare::Underway) {
            *spare = Spare::None;
        }
    }
}

/// Zeros at full size, synced, so that later syncs move only frames.
pub(crate) fn new_log_file(
    shared: &Shared,
    path: &Path,
    size: u64,
) -> LogResult<Arc<dyn DiskFile>> {
    let file = shared.disk.create(path, size)?;
    if let Err(e) = file.sync() {
        let _ = shared.disk.remove(path);
        return Err(e);
    }
    Ok(file)
}
