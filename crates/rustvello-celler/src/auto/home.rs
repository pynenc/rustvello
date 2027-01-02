//! The files of `auto:` in the folder of a store: where the keeper is, who may start
//! one, the secret, and what keepers print.

use std::fmt;
use std::fs::{File, TryLockError};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use serde::{Deserialize, Serialize};

use super::{on_file, LOCKED, STARTED_BY};
use crate::keeper::folder_store::blocking;
use crate::keeper::hex;
use crate::net::secret::nonce;
use crate::net::Secret;

/// The output of the keepers is cut to its last part when it is longer.
pub(super) const LOG_MOST: u64 = 1 << 20;
pub(super) const LOG_KEPT: u64 = 64 << 10;

/// A program, as far as it matters who runs the keeper.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Build {
    pub version: String,
    /// The newest form of a store that it knows.
    pub format: u32,
}

impl Build {
    pub(super) fn own() -> Self {
        Self {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            format: crate::rows::FORMAT,
        }
    }

    /// The text of [`fmt::Display`].
    pub(super) fn parse(text: &str) -> Option<Self> {
        let (version, format) = text.rsplit_once('/')?;
        Some(Self {
            version: version.to_owned(),
            format: format.parse().ok()?,
        })
    }

    fn age(&self) -> ([u64; 3], u32) {
        let mut parts = self.version.split(['.', '-', '+']);
        let mut number = || parts.next().and_then(|part| part.parse().ok()).unwrap_or(0);
        ([number(), number(), number()], self.format)
    }

    pub(super) fn is_older_than(&self, other: &Self) -> bool {
        self.age() < other.age()
    }
}

impl fmt::Display for Build {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.version, self.format)
    }
}

/// Where a keeper is, for the processes of its machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Announce {
    /// `host:port`.
    pub address: String,
    pub pid: u32,
    /// The folder that it holds: a copy of the folder has this file too.
    pub folder: PathBuf,
    /// The program that runs it. Nothing in it: one that did not say so yet.
    #[serde(default)]
    pub build: Build,
    /// The program that started it with `auto:`. Missing: a person or a service did,
    /// and nobody else ends it.
    pub started_by: Option<Build>,
}

impl Announce {
    /// Whether this program should run the keeper instead. Not when a program like
    /// this one has started it: then it has no newer one to run a keeper with.
    pub(super) fn gives_way(&self) -> bool {
        let own = Build::own();
        let by = self.started_by.as_ref();
        self.build.is_older_than(&own) && by.is_some_and(|by| by.is_older_than(&own))
    }
}

/// What the keeper of the store in `folder` last said about itself. It may have
/// died since.
pub fn announced(folder: &Path) -> Option<Announce> {
    Home::of(folder).ok()?.announced()
}

#[derive(Clone)]
pub(super) struct Home {
    pub folder: PathBuf,
    files: PathBuf,
}

impl Home {
    pub fn of(folder: &Path) -> io::Result<Self> {
        let folder = folder.canonicalize()?;
        let files = folder.join("auto");
        Ok(Self { folder, files })
    }

    pub fn make(folder: &Path) -> RustvelloResult<Self> {
        std::fs::create_dir_all(folder).map_err(on_file(folder))?;
        let home = Self::of(folder).map_err(on_file(folder))?;
        let mut files = std::fs::DirBuilder::new();
        files.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut files, 0o700);
        files.create(&home.files).map_err(on_file(&home.files))?;
        Ok(home)
    }

    pub fn announce(&self) -> PathBuf {
        self.files.join("keeper.json")
    }

    pub fn config(&self) -> PathBuf {
        self.files.join("keeper.toml")
    }

    pub fn secret(&self) -> PathBuf {
        self.files.join("secret")
    }

    pub fn announced(&self) -> Option<Announce> {
        let text = std::fs::read(self.announce()).ok()?;
        let announce: Announce = serde_json::from_slice(&text).ok()?;
        (announce.folder == self.folder).then_some(announce)
    }

    pub fn read_secret(&self) -> RustvelloResult<Option<Secret>> {
        let path = self.secret();
        match std::fs::read_to_string(&path) {
            Ok(text) => Ok(Some(Secret::new(&text)).filter(|secret| !secret.is_none())),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(on_file(&path)(error)),
        }
    }

    /// The secret of this folder; the first one who asks makes it.
    pub fn make_secret(&self) -> RustvelloResult<Secret> {
        if let Some(secret) = self.read_secret()? {
            return Ok(secret);
        }
        let _lock = take(&lock_of(&self.announce()), LOCKED)?;
        if let Some(secret) = self.read_secret()? {
            return Ok(secret);
        }
        let (path, text) = (self.secret(), hex(&nonce()));
        write_new(&path, text.as_bytes()).map_err(on_file(&path))?;
        Ok(Secret::new(&text))
    }
}

pub(super) fn lock_of(announce: &Path) -> PathBuf {
    announce.with_extension("lock")
}

pub(super) fn log_of(announce: &Path) -> PathBuf {
    announce.with_extension("log")
}

/// Options that make a file which only its owner may read and write.
pub(super) fn private() -> std::fs::OpenOptions {
    let mut options = std::fs::OpenOptions::new();
    options.create(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
}

/// Readers see the old file or the whole new one.
pub(super) fn write_new(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let new = path.with_extension(format!("{}.new", uuid::Uuid::new_v4().simple()));
    let written = private().write(true).truncate(true).open(&new);
    let written = written.and_then(|mut file| {
        file.write_all(bytes)?;
        file.sync_all()
    });
    let done = written.and_then(|()| std::fs::rename(&new, path));
    if done.is_err() {
        let _ = std::fs::remove_file(&new);
    }
    done
}

/// Take the lock; it goes with the file. Blocking.
pub(super) fn take(path: &Path, patience: Duration) -> RustvelloResult<File> {
    let file = private().write(true).truncate(false).open(path);
    let file = file.map_err(on_file(path))?;
    let begin = Instant::now();
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(TryLockError::WouldBlock) if begin.elapsed() < patience => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(TryLockError::WouldBlock) => {
                return Err(RustvelloError::connection_err(format!(
                    "another process has been starting a keeper for {} s and holds {}",
                    patience.as_secs(),
                    path.display()
                )))
            }
            Err(TryLockError::Error(error)) => return Err(on_file(path)(error)),
        }
    }
}

/// The end of a file, from `from` on and at most `most` bytes.
pub(super) fn end_of(path: &Path, from: u64, most: u64) -> io::Result<Vec<u8>> {
    let mut file = File::open(path)?;
    let length = file.metadata()?.len();
    // Somebody may have cut it meanwhile.
    let from = if from > length { 0 } else { from };
    file.seek(SeekFrom::Start(from.max(length.saturating_sub(most))))?;
    let mut bytes = Vec::new();
    file.take(most).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Keep the end of the output only. The keeper appends, so it goes on after it.
pub(super) fn cut(log: &Path) -> io::Result<()> {
    if std::fs::metadata(log)?.len() <= LOG_MOST {
        return Ok(());
    }
    let end = end_of(log, 0, LOG_KEPT)?;
    // Who may only append cannot cut a file on Windows.
    let options = std::fs::OpenOptions::new;
    options().write(true).truncate(true).open(log)?;
    options().append(true).open(log)?.write_all(&end)
}

/// One that listens on all addresses is reached at the one of the machine itself.
fn from_here(address: &str) -> String {
    match address.parse::<SocketAddr>() {
        Ok(mut at) if at.ip().is_unspecified() => {
            at.set_ip(match at.ip() {
                IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
                IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
            });
            at.to_string()
        }
        _ => address.to_owned(),
    }
}

/// What a keeper does with its [`KeeperSettings::announce`].
pub(crate) struct Announced {
    path: PathBuf,
    text: Vec<u8>,
    /// Held from the moment on in which the keeper ends, until its folder is free:
    /// who comes now waits for the lock and then starts a new one.
    ends: Mutex<Option<File>>,
}

impl Announced {
    /// Say where the keeper is. Blocking.
    pub fn new(path: PathBuf, address: &str, folder: &Path) -> RustvelloResult<Arc<Self>> {
        let announce = Announce {
            address: from_here(address),
            pid: std::process::id(),
            folder: folder.canonicalize().map_err(on_file(folder))?,
            build: Build::own(),
            started_by: std::env::var(STARTED_BY)
                .ok()
                .and_then(|text| Build::parse(&text)),
        };
        let text = serde_json::to_vec(&announce).map_err(|error| RustvelloError::Internal {
            message: format!("the address of the keeper: {error}"),
        })?;
        if let Some(files) = path.parent() {
            std::fs::create_dir_all(files).map_err(on_file(files))?;
        }
        write_new(&path, &text).map_err(on_file(&path))?;
        Ok(Arc::new(Self {
            path,
            text,
            ends: Mutex::new(None),
        }))
    }

    fn is_ours(&self) -> bool {
        std::fs::read(&self.path).is_ok_and(|text| text == self.text)
    }

    /// Nobody finds this keeper from now on. `false`: somebody is about to use it.
    /// Blocking.
    pub fn goes(&self, patience: Duration) -> bool {
        let mut ends = self.ends.lock().unwrap_or_else(PoisonError::into_inner);
        if ends.is_none() {
            match take(&lock_of(&self.path), patience) {
                Ok(lock) => *ends = Some(lock),
                Err(_) => return false,
            }
        }
        if self.is_ours() {
            let _ = std::fs::remove_file(&self.path);
        }
        true
    }

    /// It stays after all. Blocking.
    pub fn stays(&self) {
        let mut ends = self.ends.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = write_new(&self.path, &self.text);
        *ends = None;
    }

    /// The file may be lost, and the output grows. Blocking, now and then.
    fn look_after(&self) {
        let ends = self.ends.lock().unwrap_or_else(PoisonError::into_inner);
        // This keeper holds the folder: any other text there is old.
        if ends.is_none() && !self.is_ours() {
            let _ = write_new(&self.path, &self.text);
        }
        let _ = cut(&log_of(&self.path));
    }

    pub async fn keep(this: Weak<Self>) {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let Some(this) = this.upgrade() else { return };
            let _ = blocking(move || this.look_after()).await;
        }
    }
}

impl Drop for Announced {
    fn drop(&mut self) {
        if self.is_ours() {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}
