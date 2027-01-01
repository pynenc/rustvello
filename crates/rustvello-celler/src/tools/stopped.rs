//! A store folder read from outside: no lock is taken and nothing is written.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use rustvello_celler_log::disk::RealDisk;
use rustvello_celler_log::folder::Opened;
use rustvello_celler_log::refuge::is_half_done;
use rustvello_celler_log::Reader;
use rustvello_core::error::{RustvelloError, RustvelloResult};

use super::refused;
use crate::body::Files;
use crate::call::{Job, Kind};
use crate::engine::Engine;
use crate::keeper::files::{from_log, StoreFiles};
use crate::keeper::load::{load, Loaded};
use crate::keeper::store_folder;
use crate::link::{Door, Link, Wants};
use crate::rows::store::hex;

/// Texts kept in memory while a tool works.
const CACHE: u64 = 64 << 20;

/// The files of a store as they are at this moment. Meant for a stopped store
/// or a copy of a folder; beside a running store it shows a moment of it.
pub struct Stopped {
    path: PathBuf,
    opened: Opened,
    files: Arc<StoreFiles>,
}

/// Refuses a folder that a machine left while the disk was catching up with the
/// memory: a tool would see half of it.
pub(super) fn whole(path: &Path) -> RustvelloResult<()> {
    if is_half_done(path) {
        return Err(refused(format!(
            "{} was catching up with the memory of its machine when that machine stopped: start a \
             keeper on it once, which finishes this, and stop it again",
            path.display()
        )));
    }
    Ok(())
}

impl Stopped {
    pub fn open(path: &Path) -> RustvelloResult<Self> {
        if !path.is_dir() {
            return Err(refused(format!("there is no folder {}", path.display())));
        }
        let path = store_folder(path);
        whole(&path)?;
        let (reader, opened) = Reader::open(RealDisk::new(), &path).map_err(from_log)?;
        Ok(Self {
            path,
            opened,
            files: Arc::new(StoreFiles::new(reader, CACHE)),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// What was wrong with the log when it was opened.
    pub fn opened(&self) -> &Opened {
        &self.opened
    }

    pub fn reader(&self) -> &Reader {
        self.files.reader()
    }

    pub fn files(&self) -> &Arc<StoreFiles> {
        &self.files
    }

    /// The state after the frame at `position`, or after the last one.
    pub fn load(&self, position: Option<u64>) -> RustvelloResult<Loaded> {
        load(self.reader(), position.unwrap_or(u64::MAX))
    }

    /// One app of the store for the usual adapters. Every change is refused.
    pub fn link(&self, loaded: Loaded, app: &str) -> Link {
        let files: Arc<dyn Files> = Arc::<StoreFiles>::clone(&self.files);
        let mut engine = Engine::new(loaded.state, Arc::clone(&files));
        engine.begin(None, loaded.times);
        let store = self.reader().facts().store.unwrap_or_default();
        let door = ReadOnly {
            engine: Mutex::new(engine),
            files,
            store: Arc::from(hex(&store)),
        };
        Link::here(Arc::new(door), app)
    }
}

/// Answers reads from a loaded state.
struct ReadOnly {
    engine: Mutex<Engine>,
    files: Arc<dyn Files>,
    store: Arc<str>,
}

fn only_reads() -> RustvelloError {
    refused("the files of this store are open for reading only".to_owned())
}

#[async_trait]
impl Door for ReadOnly {
    fn submit(&self, mut job: Box<dyn Job>) {
        if job.kind() == Kind::Read {
            let mut engine = self.engine.lock().unwrap_or_else(PoisonError::into_inner);
            if let Err(error) = engine.run(&mut *job) {
                job.fail(error);
            }
        } else {
            job.fail(only_reads());
        }
        job.finish();
    }

    fn files(&self) -> Arc<dyn Files> {
        Arc::clone(&self.files)
    }

    fn store_id(&self) -> Arc<str> {
        Arc::clone(&self.store)
    }

    fn work_seen(&self) -> u64 {
        0
    }

    async fn wait(&self, _: u64, _: &Wants, at_most: Duration) {
        tokio::time::sleep(at_most).await;
    }

    async fn put_blob(&self, _: &str, _: Bytes) -> RustvelloResult<()> {
        Err(only_reads())
    }
}

#[cfg(test)]
mod tests {
    use rustvello_core::state_backend::StateBackendCore;
    use rustvello_proto::identifiers::InvocationId;

    use super::*;
    use crate::tools::made::Made;
    use crate::CellerStateBackend;

    #[tokio::test]
    async fn the_adapters_read_the_files_of_a_store_that_is_in_use_and_change_nothing() {
        let made = Made::with_runs(3);
        let stopped = Stopped::open(made.path()).unwrap();
        let loaded = stopped.load(None).unwrap();
        let states = CellerStateBackend::new(stopped.link(loaded, "shop"));
        let id = InvocationId::from_string("run-1".to_owned());
        assert_eq!(states.get_invocation(&id).await.unwrap().invocation_id, id);
        assert!(states.get_result(&id).await.unwrap().is_some());
        let before = stopped.reader().end();
        let refused = states.purge().await.unwrap_err();
        assert!(refused.to_string().contains("reading only"), "{refused}");
        assert_eq!(Stopped::open(made.path()).unwrap().reader().end(), before);
    }

    #[test]
    fn the_store_of_a_keeper_that_took_a_full_copy_is_found() {
        let store = Made::with_runs(3).stop();
        let keeper = tempfile::TempDir::new().unwrap();
        std::fs::rename(store.path(), keeper.path().join("store-1")).unwrap();
        std::fs::write(keeper.path().join("current"), "store-1").unwrap();
        let stopped = Stopped::open(keeper.path()).unwrap();
        assert_eq!(stopped.reader().end().position, 3);
    }

    #[test]
    fn a_folder_that_is_not_there_is_not_made() {
        let folder = tempfile::TempDir::new().unwrap();
        let missing = folder.path().join("no");
        assert!(Stopped::open(&missing).is_err());
        assert!(!missing.exists());
    }
}
