//! A backup: a new folder with all that a store has at one position, while the store
//! goes on. It is the same store, with the same id: [`super::repair()`] can take files
//! from it, and [`super::restore()`] makes a store from it that can run beside this one.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rustvello_celler_log::disk::RealDisk;
use rustvello_celler_log::folder::{Facts, Kind};
use rustvello_celler_log::{Folder, LogError, Options};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use serde::Serialize;

use super::restore::{copy_to, is_free};
use super::stopped::Stopped;
use super::verify::{verify, Fault};
use crate::keeper::copy::{copy_store, get_files, get_log, look_at_folder, CopyProgress, Direct};
use crate::keeper::decider::{folder_answer, on_folder, Back};
use crate::keeper::files::{from_log, StoreFiles};
use crate::net::conn::Conn;
use crate::net::server::SILENCE;
use crate::net::wire::Who;
use crate::net::{parse_url, Secret};

/// For a keeper to answer.
const PATIENCE: Duration = Duration::from_secs(5);

/// What the new folder has.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Backup {
    pub store: String,
    pub position: u64,
    /// What is not whole in the new folder.
    pub faults: Vec<Fault>,
}

/// Copy a store into the folder `new`, which has to be empty or not there yet, and
/// check the copy. `from` is a folder, or says where its keepers are: `host:port` or
/// `celler://..`. The first one that answers gives the files, whether it writes or not.
pub async fn backup(from: &str, secret: Option<&str>, new: &Path) -> RustvelloResult<Backup> {
    is_free(new)?;
    if Path::new(from).is_dir() {
        let old = Stopped::open(Path::new(from))?;
        copy_to(&old, old.reader().end().position, new, None)?;
    } else {
        copy_all(async || reach(from, secret).await, new).await?;
    }
    let checked = verify(&Stopped::open(new)?);
    Ok(Backup {
        store: checked.store.unwrap_or_default(),
        position: checked.end,
        faults: checked.faults,
    })
}

async fn reach(from: &str, secret: Option<&str>) -> RustvelloResult<Arc<Conn>> {
    let url = if from.contains("://") {
        from.to_owned()
    } else {
        format!("celler://{from}")
    };
    let (addresses, in_url) = parse_url(&url)?;
    let secret = secret.map_or(in_url, Secret::new);
    let mut refused = None;
    for address in &addresses {
        match Conn::open(address, &secret, Who::Client, PATIENCE, SILENCE).await {
            Ok(conn) => return Ok(conn),
            Err(why) => refused = Some(why.error()),
        }
    }
    Err(refused.unwrap_or_else(|| RustvelloError::connection_err("no keeper answers")))
}

async fn copy_all(
    connect: impl AsyncFn() -> RustvelloResult<Arc<Conn>>,
    new: &Path,
) -> RustvelloResult<()> {
    let progress = Arc::new(CopyProgress::default());
    copy_store(&connect, open(new)?, &progress).await?;
    let conn = &connect().await?;
    let folder = open(new)?;
    let facts = folder.facts().clone();
    let mut end = folder.end().position;
    let files = Arc::new(StoreFiles::new(folder.reader(), 0));
    let back: Arc<dyn Back> = Arc::new(Direct(Mutex::new(folder)));
    if end == 0 {
        // There was no snapshot yet, so the log has everything from its beginning.
        end = get_log(conn, &back, 0, &progress).await?;
    }
    // The last frames can name files that came after the first look at the folder.
    let there = look_at_folder(conn).await?.files.into_iter();
    let wanted = there.filter(|file| Kind::from(file.kind) != Kind::Snapshot);
    get_files(conn, &back, &files, wanted.collect()).await?;
    let facts = Facts {
        accepted: end,
        ..facts
    };
    folder_answer(on_folder(&*back, move |folder| folder.set_facts(facts)).await)
}

/// The step before may hold the lock of the folder for a moment longer.
fn open(new: &Path) -> RustvelloResult<Folder> {
    let begin = Instant::now();
    loop {
        match Folder::open(RealDisk::new(), new, Options::default()) {
            Ok((folder, _)) => return Ok(folder),
            Err(LogError::Locked(_)) if begin.elapsed() < PATIENCE => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => return Err(from_log(error)),
        }
    }
}
