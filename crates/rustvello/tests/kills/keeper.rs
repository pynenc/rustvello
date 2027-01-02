//! A keeper with a Celler store, for tests whose workers die. It is a process of its own,
//! because the time after which it hands out a run again is set for a whole process.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rustvello::celler::keeper::{Keeper as Server, KeeperSettings, StoreSettings};
use tempfile::TempDir;

use crate::common::{child, told, Process};

/// The variable that tells the process its folder.
const FOLDER: &str = "KILLS_KEEPER";
/// Files of that folder: where the keeper listens, and that it has to stop.
const ADDRESS: &str = "address";
const STOP: &str = "stop";
pub const STORE: &str = "tasks.celler";

pub struct Keeper {
    process: Process,
    pub address: String,
    folder: TempDir,
}

impl Keeper {
    /// The keeper, on a free port. Returns when it listens.
    pub async fn start() -> Self {
        Self::start_in(tempfile::tempdir().unwrap()).await
    }

    /// With the store `tasks.celler` in this folder, if it has one.
    pub async fn start_in(folder: TempDir) -> Self {
        let mut process = Process::start(child!(keeper_child).env(FOLDER, folder.path()));
        let address = folder.path().join(ADDRESS);
        process.reaches(&address, "its address").await;
        Self {
            process,
            address: std::fs::read_to_string(address).unwrap(),
            folder,
        }
    }

    /// Fails when the keeper has ended before, or cannot save what it has.
    pub async fn stop(self) {
        std::fs::write(self.folder.path().join(STOP), "").unwrap();
        self.process.finish().await;
    }
}

/// The process of a keeper; does nothing unless a test starts it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keeper_child() {
    let Some(folder) = told(FOLDER) else {
        return;
    };
    let folder = PathBuf::from(folder);
    let keeper = Server::start(KeeperSettings {
        folder: folder.join(STORE),
        listen: "127.0.0.1:0".into(),
        store: StoreSettings {
            nightly_hour: None,
            log_file_bytes: 1 << 20,
            ..StoreSettings::default()
        },
        ..KeeperSettings::default()
    })
    .await
    .unwrap();
    say(&folder, &format!("celler://{}", keeper.address()));
    // For as long as the test needs it: the process ends with the test.
    while !folder.join(STOP).exists() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    keeper.stop().await.unwrap();
}

/// Whoever sees the file finds the whole address in it.
fn say(folder: &Path, address: &str) {
    let new = folder.join("new");
    std::fs::write(&new, address).unwrap();
    std::fs::rename(new, folder.join(ADDRESS)).unwrap();
}
