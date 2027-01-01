//! Settings of a store on a disk, and of a keeper process around one.

use std::path::PathBuf;
use std::time::Duration;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use serde::{Deserialize, Serialize};

use crate::cold::ColdSettings;
use crate::net::Secret;

/// What a store with files can be told. All fields have a usual value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StoreSettings {
    /// New submits are refused when the live state is estimated above this.
    pub memory_bytes: u64,
    /// New submits are refused from 85% of this, large payloads at all of it.
    /// 0: only the free space of the disk counts.
    pub disk_bytes: u64,
    /// Recently used texts that are kept in memory.
    pub cache_bytes: u64,
    /// How long a log file stays after a snapshot has made it unnecessary, if there is
    /// room: on a nearly full disk the oldest go earlier.
    pub keep_hours: u64,
    pub log_file_bytes: u64,
    /// A new snapshot after so many bytes of log.
    pub snapshot_log_bytes: u64,
    /// A new snapshot at least this often, when anything changed.
    pub snapshot_hours: u64,
    /// Every file is read again and compared this often.
    pub scrub_hours: u64,
    /// The hour of the day (UTC) for the recount and the check of the indexes.
    pub nightly_hour: Option<u8>,
    /// Finished runs leave memory for a file after so long ..
    pub cold_seconds: u64,
    /// .. when at least so many of one app are ready. 0: they never leave.
    pub cold_runs: usize,
    /// Go on in shared memory while the disk is slow or away. `false`: answers
    /// wait for the disk, and a keeper whose disk fails gives its folder up.
    pub refuge: bool,
    /// Where: a folder in memory, `/dev/shm` on Linux when missing. Without one
    /// there is no refuge: a kill would undo what this process alone has.
    pub refuge_folder: Option<PathBuf>,
    /// The most that may be only there. Then nothing is confirmed any more.
    pub refuge_bytes: u64,
    /// A flush that takes longer is not waited for.
    pub stall_ms: u64,
}

impl Default for StoreSettings {
    fn default() -> Self {
        Self {
            memory_bytes: 4 << 30,
            disk_bytes: 0,
            cache_bytes: 64 << 20,
            keep_hours: 7 * 24,
            log_file_bytes: 256 << 20,
            snapshot_log_bytes: 512 << 20,
            snapshot_hours: 6,
            scrub_hours: 7 * 24,
            nightly_hour: Some(2),
            cold_seconds: 600,
            cold_runs: 20_000,
            refuge: true,
            refuge_folder: None,
            refuge_bytes: 256 << 20,
            stall_ms: 1_000,
        }
    }
}

impl StoreSettings {
    pub(crate) fn keep_micros(&self) -> i64 {
        i64::try_from(self.keep_hours.saturating_mul(3_600_000_000)).unwrap_or(i64::MAX)
    }

    pub(crate) fn snapshot_every(&self) -> Duration {
        Duration::from_secs(self.snapshot_hours.max(1).saturating_mul(3_600))
    }

    /// `None`: finished runs stay in memory.
    pub(crate) fn cold(&self) -> Option<ColdSettings> {
        let usual = ColdSettings::default();
        (self.cold_runs > 0).then(|| ColdSettings {
            after: Duration::from_secs(self.cold_seconds),
            min_runs: self.cold_runs,
            max_runs: usual.max_runs.max(self.cold_runs),
            ..usual
        })
    }

    pub(crate) fn scrub_every(&self) -> Duration {
        Duration::from_secs(self.scrub_hours.max(1).saturating_mul(3_600))
    }
}

/// A keeper process: its folder, its address, who it agrees with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct KeeperSettings {
    pub folder: PathBuf,
    /// `host:port` to listen on; port 0 takes a free one.
    pub listen: String,
    /// `host:port` that others reach this keeper at; as `listen` when missing.
    pub address: Option<String>,
    /// `host:port` that answers `/metrics`, `/livez` and `/readyz` over plain
    /// HTTP, without a secret; port 0 takes a free one. None: nothing does.
    pub metrics_listen: Option<String>,
    /// A file with the secret that every client and keeper has to know.
    pub secret_file: Option<PathBuf>,
    /// The name of an environment variable with the secret.
    pub secret_env: Option<String>,
    /// `none`, `file:<path>`, `kubernetes:<namespace>/<name>`, the address of a
    /// bucket, or `peers:<host:port>,..`: the keepers at these addresses.
    pub referee: String,
    /// The address of a bucket that is a place of its own.
    pub bucket: Option<String>,
    /// `keeper` (the disk goes with its machine) or `disk` (it outlives it).
    pub kind: String,
    /// How many places have to have every change before submits are answered.
    pub floor: usize,
    /// The time limit of a writer without an answer from every place.
    pub limit_ms: u64,
    /// A place that is silent for so long leaves the list.
    pub silent_ms: u64,
    /// A new writer that does not serve after this time may be replaced.
    pub start_ms: u64,
    /// Start from this folder although it is not on the list: the reason, which
    /// is recorded.
    pub start_from: Option<String>,
    /// End by itself so long after the last client has gone. None: never.
    pub linger_seconds: Option<u64>,
    /// A file that gets the address of this keeper when it serves, for the
    /// processes of this machine; it goes when the keeper ends.
    pub announce: Option<PathBuf>,
    pub store: StoreSettings,
}

impl Default for KeeperSettings {
    fn default() -> Self {
        Self {
            folder: PathBuf::from("celler"),
            listen: "127.0.0.1:7717".into(),
            address: None,
            metrics_listen: None,
            secret_file: None,
            secret_env: None,
            referee: "none".into(),
            bucket: None,
            kind: "keeper".into(),
            floor: 2,
            limit_ms: 5_000,
            silent_ms: 8_000,
            start_ms: 20_000,
            start_from: None,
            linger_seconds: None,
            announce: None,
            store: StoreSettings::default(),
        }
    }
}

impl KeeperSettings {
    /// The secret from its file or variable; none when neither is named.
    pub fn secret(&self) -> RustvelloResult<Secret> {
        let wrong = |message: String| RustvelloError::Configuration { message };
        let text = if let Some(path) = &self.secret_file {
            std::fs::read_to_string(path)
                .map_err(|error| wrong(format!("the secret file {}: {error}", path.display())))?
        } else if let Some(name) = &self.secret_env {
            std::env::var(name)
                .map_err(|error| wrong(format!("the variable {name} with the secret: {error}")))?
        } else {
            return Ok(Secret::none());
        };
        let secret = Secret::new(&text);
        if secret.is_none() {
            return Err(wrong("the secret is empty".into()));
        }
        Ok(secret)
    }
}
