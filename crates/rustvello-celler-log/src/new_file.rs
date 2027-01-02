//! A file on its way to a name in the list.

use std::path::PathBuf;
use std::sync::Arc;

use crate::disk::{DiskFile, DiskLock};
use crate::error::{LogError, LogResult};
use crate::frame::Hash;
use crate::log::PIECE;
use crate::shared::Shared;

pub(crate) enum FileState {
    Open,
    Finished,
    /// It has its final name; nothing is left to delete.
    Named,
    Failed(LogError),
}

/// A file on its way: written under a temporary name.
pub struct NewFile {
    pub(crate) shared: Arc<Shared>,
    file: Arc<dyn DiskFile>,
    pub(crate) path: PathBuf,
    /// Small writes wait here for company.
    held: Vec<u8>,
    at: u64,
    hasher: Box<xxhash_rust::xxh3::Xxh3Default>,
    pub(crate) state: FileState,
    _lock: Arc<dyn DiskLock>,
}

impl NewFile {
    pub(crate) fn make(shared: &Arc<Shared>, lock: &Arc<dyn DiskLock>) -> LogResult<Self> {
        let path = shared.temporary();
        Ok(Self {
            file: shared.disk.create(&path, 0)?,
            shared: Arc::clone(shared),
            _lock: Arc::clone(lock),
            path,
            held: Vec::new(),
            at: 0,
            hasher: Box::new(xxhash_rust::xxh3::Xxh3Default::new()),
            state: FileState::Open,
        })
    }

    pub fn write(&mut self, bytes: &[u8]) -> LogResult<()> {
        self.open()?;
        self.hasher.update(bytes);
        if self.held.len() + bytes.len() > PIECE as usize {
            self.flush()?;
        }
        if bytes.len() >= PIECE as usize {
            return self.put(bytes);
        }
        self.held.extend_from_slice(bytes);
        Ok(())
    }

    fn open(&self) -> LogResult<()> {
        match &self.state {
            FileState::Open => Ok(()),
            FileState::Failed(e) => Err(e.clone()),
            _ => Err(LogError::Refused("the file is finished".to_owned())),
        }
    }

    fn flush(&mut self) -> LogResult<()> {
        let mut held = std::mem::take(&mut self.held);
        if !held.is_empty() {
            self.put(&held)?;
        }
        held.clear();
        self.held = held;
        Ok(())
    }

    fn put(&mut self, bytes: &[u8]) -> LogResult<()> {
        let done = self.file.write_at(self.at, bytes);
        self.note(done)?;
        self.at += bytes.len() as u64;
        Ok(())
    }

    fn note(&mut self, done: LogResult<()>) -> LogResult<()> {
        if let Err(e) = &done {
            self.state = FileState::Failed(e.clone());
        }
        done
    }

    /// Sync it. [`Folder::adopt`] refuses a file that is not finished.
    pub fn finish(&mut self) -> LogResult<()> {
        if matches!(self.state, FileState::Finished) {
            return Ok(());
        }
        self.open()?;
        self.flush()?;
        let done = self.file.sync();
        self.note(done)?;
        self.state = FileState::Finished;
        Ok(())
    }

    pub fn size(&self) -> u64 {
        self.at + self.held.len() as u64
    }

    /// Hash of all bytes, written by whoever writes them.
    pub fn hash(&self) -> Hash {
        self.hasher.digest128().to_le_bytes()
    }
}

impl Drop for NewFile {
    fn drop(&mut self) {
        if !matches!(self.state, FileState::Named) {
            let _ = self.shared.disk.remove(&self.path);
        }
    }
}
