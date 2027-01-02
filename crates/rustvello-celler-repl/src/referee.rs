//! The referee record (rule 1): changed only by "only if nobody changed it
//! since I read it".

use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use rustvello_celler_log::disk::{Disk, DiskLock, RealDisk};
pub use rustvello_celler_log::folder::Ground;
use rustvello_celler_log::LogError;
use serde::{Deserialize, Serialize};

/// The random id a keeper wrote into its own folder. A keeper with an empty or
/// foreign folder is a new keeper.
pub type KeeperId = [u8; 16];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PlaceKind {
    /// A keeper on a disk that goes with its machine.
    Keeper,
    /// A keeper on a disk that outlives its machine.
    Disk,
}

/// A place whose confirmation every frame needs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Place {
    pub id: KeeperId,
    pub kind: PlaceKind,
    /// `host:port` of the keeper.
    pub address: String,
    #[serde(default)]
    pub ground: Ground,
}

impl Place {
    /// The same place, whatever it stands on.
    pub fn is(&self, other: &Self) -> bool {
        self.id == other.id && self.kind == other.kind && self.address == other.address
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub store: [u8; 16],
    pub format: u32,
    /// Goes up with each new writer.
    pub epoch: u64,
    pub writer: KeeperId,
    /// The time limit of the writer, in milliseconds. A keeper with a shorter one
    /// has to know how long this writer may go on. While [`Self::forced`], that of
    /// the writer before it when it is longer.
    pub limit_ms: u64,
    pub list: Vec<Place>,
    /// First position of each epoch, oldest first.
    pub epochs: Vec<(u64, u64)>,
    /// Recorded steps of a person or of a start without a listed keeper (rule 7).
    pub notes: Vec<String>,
    /// A person named the writer of this epoch, and it may not serve yet. The one
    /// before it may still run: does this one start again, it waits for it again.
    #[serde(default)]
    pub forced: bool,
}

impl Record {
    /// As every referee stores it. With the names of its fields, so that a later version
    /// can add one, and a person can read it.
    pub(crate) fn encode(&self) -> Result<String, RefereeError> {
        serde_json::to_string(self)
            .map_err(|error| RefereeError::Away(format!("cannot write the record: {error}")))
    }

    pub(crate) fn decode(text: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(text)
    }
}

/// Names one version of the record, as the referee gives it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Version(pub String);

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum RefereeError {
    /// Somebody changed the record since that version. Nothing was written.
    #[error("the referee record was changed by somebody else")]
    Changed,
    /// The write may or may not have happened: read the record back.
    #[error("no clear answer from the referee: {0}")]
    Unclear(String),
    /// Nothing was asked or written.
    #[error("the referee is away: {0}")]
    Away(String),
}

/// Blocking: a keeper asks from a thread of its own.
pub trait Referee: Send + Sync {
    fn read(&self) -> Result<Option<(Version, Record)>, RefereeError>;
    /// `expect` is the version read before; `None` makes the first record and
    /// fails when there is one.
    fn write(&self, expect: Option<&Version>, record: &Record) -> Result<Version, RefereeError>;
    /// The referee's own clock in microseconds, when it has one (rule 16).
    fn clock(&self) -> Option<i64> {
        None
    }
    /// Whether [`Self::clock`] can answer at all. Then its `None` only means "not
    /// now": the clock of this machine is not to be trusted because of it.
    fn has_clock(&self) -> bool {
        false
    }
    /// Look at every part of the referee, when it has several. A keeper does it
    /// from time to time: a part that is missing must not wait for the day when
    /// the next one is missing too.
    fn check(&self) {}
    /// What the last [`Self::check`] found, and what to do. `None`: all is well.
    fn trouble(&self) -> Option<String> {
        None
    }
    /// For people: where the record is.
    fn describe(&self) -> String;
}

/// A record in memory: for tests, and for keepers that live in one process.
#[derive(Debug, Default)]
pub struct MemoryReferee {
    inner: Mutex<InMemory>,
}

#[derive(Debug, Default)]
struct InMemory {
    record: Option<(u64, Record)>,
    away: bool,
    lose_answer: bool,
}

impl MemoryReferee {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, InMemory> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Answer nothing from now on, or answer again.
    pub fn set_away(&self, away: bool) {
        self.lock().away = away;
    }

    /// The next write happens, but its answer is lost.
    pub fn lose_next_answer(&self) {
        self.lock().lose_answer = true;
    }
}

impl Referee for MemoryReferee {
    fn read(&self) -> Result<Option<(Version, Record)>, RefereeError> {
        let inner = self.lock();
        if inner.away {
            return Err(RefereeError::Away("told to be away".to_owned()));
        }
        let record = inner.record.as_ref();
        Ok(record.map(|(number, record)| (Version(number.to_string()), record.clone())))
    }

    fn write(&self, expect: Option<&Version>, record: &Record) -> Result<Version, RefereeError> {
        let mut inner = self.lock();
        if inner.away {
            return Err(RefereeError::Away("told to be away".to_owned()));
        }
        let number = inner.record.as_ref().map(|(number, _)| *number);
        if number.map(|number| number.to_string()).as_ref() != expect.map(|version| &version.0) {
            return Err(RefereeError::Changed);
        }
        let next = number.unwrap_or(0) + 1;
        inner.record = Some((next, record.clone()));
        if std::mem::take(&mut inner.lose_answer) {
            return Err(RefereeError::Unclear("the answer was lost".to_owned()));
        }
        Ok(Version(next.to_string()))
    }

    fn describe(&self) -> String {
        "a record in memory".to_owned()
    }
}

/// How long a keeper waits for another one that has the file.
const LOCK_WAIT: Duration = Duration::from_secs(2);

/// A record in a file, for keepers on one machine. A write takes a lock beside
/// the file, compares the version, and puts a new file in the place of the old
/// one, so a reader never sees half a record.
#[derive(Clone)]
pub struct FileReferee {
    path: PathBuf,
    /// Only for the lock.
    disk: Arc<dyn Disk>,
}

impl std::fmt::Debug for FileReferee {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FileReferee({})", self.path.display())
    }
}

impl FileReferee {
    /// `path` is the record's file; its folder has to exist. On a network disk
    /// every write is refused: the lock would not hold there.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            disk: RealDisk::new(),
        }
    }

    fn beside(&self, end: &str) -> PathBuf {
        let mut name = self.path.as_os_str().to_owned();
        name.push(end);
        PathBuf::from(name)
    }

    fn away(&self, error: &std::io::Error) -> RefereeError {
        RefereeError::Away(format!("{}: {error}", self.path.display()))
    }

    /// Held until the returned lock is dropped, or its process ends.
    fn lock(&self) -> Result<Box<dyn DiskLock>, RefereeError> {
        let refused = |error: LogError| RefereeError::Away(error.to_string());
        let folder = self.beside(".lock");
        // A mistyped path must not become a second store.
        if !self.folder().is_dir() {
            return Err(self.away(&ErrorKind::NotFound.into()));
        }
        self.disk.create_dir_all(&folder).map_err(refused)?;
        let begin = Instant::now();
        loop {
            match self.disk.lock(&folder) {
                Ok(lock) => return Ok(lock),
                Err(LogError::Locked(_)) if begin.elapsed() < LOCK_WAIT => {
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(error) => return Err(refused(error)),
            }
        }
    }

    fn folder(&self) -> &Path {
        match self.path.parent() {
            Some(folder) if folder != Path::new("") => folder,
            _ => Path::new("."),
        }
    }

    fn load(&self) -> Result<Option<(u64, Version, Record)>, RefereeError> {
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(self.away(&error)),
        };
        let damaged =
            |what: &str| RefereeError::Away(format!("damage in {}: {what}", self.path.display()));
        let split = bytes
            .iter()
            .position(|byte| *byte == b'\n')
            .ok_or_else(|| damaged("no first line"))?;
        let line = std::str::from_utf8(&bytes[..split]).map_err(|_| damaged("no text"))?;
        let body = &bytes[split + 1..];
        let version = line
            .strip_prefix(FIRST_LINE)
            .ok_or_else(|| damaged("not a referee record"))?;
        let (number, sum) = version
            .split_once('-')
            .ok_or_else(|| damaged("no version"))?;
        let number: u64 = number.parse().map_err(|_| damaged("no version number"))?;
        if sum != checksum(body) {
            return Err(damaged("the checksum is wrong"));
        }
        let record = Record::decode(body).map_err(|_| damaged("the record is not readable"))?;
        Ok(Some((number, Version(version.to_owned()), record)))
    }

    #[cfg(unix)]
    fn sync_folder(&self) -> std::io::Result<()> {
        File::open(self.folder())?.sync_all()
    }

    /// A folder cannot be synced here; the system keeps its names in a journal.
    #[cfg(not(unix))]
    #[allow(clippy::unnecessary_wraps, clippy::unused_self)] // as on the other systems
    fn sync_folder(&self) -> std::io::Result<()> {
        Ok(())
    }
}

const FIRST_LINE: &str = "celler referee record, version ";

fn checksum(bytes: &[u8]) -> String {
    format!("{:016x}", xxhash_rust::xxh3::xxh3_64(bytes))
}

impl Referee for FileReferee {
    fn read(&self) -> Result<Option<(Version, Record)>, RefereeError> {
        let Some((_, version, record)) = self.load()? else {
            return Ok(None);
        };
        // Its writer may have died before it did this. Nobody may act on a record
        // that a power cut can take back.
        self.sync_folder().map_err(|error| self.away(&error))?;
        Ok(Some((version, record)))
    }

    fn write(&self, expect: Option<&Version>, record: &Record) -> Result<Version, RefereeError> {
        let body = record.encode()?;
        let _lock = self.lock()?;
        let now = self.load()?;
        if now.as_ref().map(|(_, version, _)| version) != expect {
            return Err(RefereeError::Changed);
        }
        let number = now.map_or(Some(1), |(number, _, _)| number.checked_add(1));
        let number = number.ok_or_else(|| {
            RefereeError::Away(format!(
                "damage in {}: there is no version after this one",
                self.path.display()
            ))
        })?;
        let version = format!("{number}-{}", checksum(body.as_bytes()));
        // The lock makes the name safe to use again after a crash.
        let new = self.beside(".new");
        let write = || {
            let mut file = File::create(&new)?;
            file.write_all(format!("{FIRST_LINE}{version}\n").as_bytes())?;
            file.write_all(body.as_bytes())?;
            file.sync_all()
        };
        write().map_err(|error| self.away(&error))?;
        fs::rename(&new, &self.path)
            .and_then(|()| self.sync_folder())
            .map_err(|error| RefereeError::Unclear(format!("{}: {error}", self.path.display())))?;
        Ok(Version(version))
    }

    fn describe(&self) -> String {
        format!("the file {}", self.path.display())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(epoch: u64) -> Record {
        Record {
            store: [1; 16],
            format: 1,
            epoch,
            writer: [2; 16],
            limit_ms: 5_000,
            list: vec![Place {
                id: [2; 16],
                kind: PlaceKind::Keeper,
                address: "keeper-1:7000".to_owned(),
                ground: Ground::default(),
            }],
            epochs: vec![(epoch, 1)],
            notes: Vec::new(),
            forced: false,
        }
    }

    /// Keepers of two versions read the same record while a store is updated. A new field
    /// needs a default, and no other one may change.
    #[test]
    fn a_record_has_the_same_text_for_ever() {
        let mut all = record(7);
        all.list[0].ground = Ground {
            life: 9,
            turn: 1,
            memory: true,
            lost: false,
        };
        all.notes = vec!["a person".to_owned()];
        all.forced = true;
        let (ones, twos) = (["1"; 16].join(","), ["2"; 16].join(","));
        let place = format!(r#""id":[{twos}],"kind":"keeper","address":"keeper-1:7000""#);
        let ground = r#""life":9,"turn":1,"memory":true,"lost":false"#;
        let text = |more: &str, ground: &str| {
            format!(
                r#"{{"store":[{ones}],"format":1,"epoch":7,"writer":[{twos}],"limit_ms":5000,"list":[{{{place}{ground}}}],"epochs":[[7,1]],"notes":["a person"]{more}}}"#
            )
        };
        let whole = text(r#","forced":true"#, &format!(r#","ground":{{{ground}}}"#));
        assert_eq!(all.encode().unwrap(), whole);
        assert_eq!(Record::decode(whole.as_bytes()).unwrap(), all);
        // Of another version: one field that nobody knows here, and two are missing.
        let other = text(r#","new":1"#, "");
        all.list[0].ground = Ground::default();
        all.forced = false;
        assert_eq!(Record::decode(other.as_bytes()).unwrap(), all);
    }

    /// What every referee has to do.
    fn changes_only_what_was_read(referee: &dyn Referee) {
        assert_eq!(referee.read(), Ok(None));
        let first = referee.write(None, &record(1)).unwrap();
        assert_eq!(referee.write(None, &record(9)), Err(RefereeError::Changed));
        assert_eq!(referee.read(), Ok(Some((first.clone(), record(1)))));
        let second = referee.write(Some(&first), &record(2)).unwrap();
        assert_ne!(first, second);
        assert_eq!(
            referee.write(Some(&first), &record(9)),
            Err(RefereeError::Changed)
        );
        assert_eq!(referee.read(), Ok(Some((second, record(2)))));
    }

    #[test]
    fn a_record_in_memory_changes_only_if_nobody_changed_it() {
        changes_only_what_was_read(&MemoryReferee::new());
    }

    #[test]
    fn a_record_in_memory_can_lose_an_answer_and_be_away() {
        let referee = MemoryReferee::new();
        referee.lose_next_answer();
        assert!(matches!(
            referee.write(None, &record(1)),
            Err(RefereeError::Unclear(_))
        ));
        assert_eq!(referee.read().unwrap().unwrap().1, record(1));
        referee.set_away(true);
        assert!(matches!(referee.read(), Err(RefereeError::Away(_))));
    }

    #[test]
    fn a_record_in_a_file_changes_only_if_nobody_changed_it() {
        let folder = tempfile::TempDir::new().unwrap();
        let referee = FileReferee::new(folder.path().join("referee"));
        changes_only_what_was_read(&referee);
        // Another process sees the same.
        let other = FileReferee::new(folder.path().join("referee"));
        assert_eq!(other.read(), referee.read());
    }

    #[test]
    fn of_many_keepers_that_write_a_file_at_once_one_wins() {
        let folder = tempfile::TempDir::new().unwrap();
        let path = folder.path().join("referee");
        let first = FileReferee::new(&path).write(None, &record(1)).unwrap();
        let won: usize = std::thread::scope(|scope| {
            let tries: Vec<_> = (2..10)
                .map(|epoch| {
                    let (path, first) = (&path, &first);
                    scope.spawn(move || {
                        FileReferee::new(path)
                            .write(Some(first), &record(epoch))
                            .is_ok()
                    })
                })
                .collect();
            tries
                .into_iter()
                .map(|one| usize::from(one.join().unwrap()))
                .sum()
        });
        assert_eq!(won, 1);
    }

    /// After a power cut the old record could be back.
    #[cfg(unix)]
    #[test]
    fn a_record_that_may_not_be_on_the_disk_yet_is_not_given_out() {
        use std::os::unix::fs::PermissionsExt;
        let folder = tempfile::TempDir::new().unwrap();
        let path = folder.path().join("referee");
        let referee = FileReferee::new(&path);
        let first = referee.write(None, &record(1)).unwrap();
        // Files can be put there, but the folder cannot be opened and synced.
        fs::set_permissions(folder.path(), fs::Permissions::from_mode(0o300)).unwrap();
        let written = referee.write(Some(&first), &record(2));
        let read = referee.read();
        let may_all = File::open(folder.path()).is_ok();
        fs::set_permissions(folder.path(), fs::Permissions::from_mode(0o700)).unwrap();
        if may_all {
            // This user may open everything.
            return;
        }
        assert!(matches!(written, Err(RefereeError::Unclear(_))));
        assert!(matches!(read, Err(RefereeError::Away(_))), "{read:?}");
        assert_eq!(referee.read().unwrap().unwrap().1, record(2));
    }

    #[test]
    fn a_record_on_a_network_disk_is_refused() {
        let folder = tempfile::TempDir::new().unwrap();
        let disk = rustvello_celler_log::sim::SimDisk::new(1);
        disk.set_network(folder.path());
        let referee = FileReferee {
            path: folder.path().join("referee"),
            disk: disk.boot(),
        };
        let written = referee.write(None, &record(1));
        assert!(
            matches!(&written, Err(RefereeError::Away(text)) if text.contains("network")),
            "{written:?}"
        );
        assert_eq!(referee.read(), Ok(None));
    }

    #[test]
    fn a_folder_that_is_not_there_is_not_made() {
        let folder = tempfile::TempDir::new().unwrap();
        let referee = FileReferee::new(folder.path().join("mistyped").join("referee"));
        assert_eq!(referee.read(), Ok(None));
        assert!(matches!(
            referee.write(None, &record(1)),
            Err(RefereeError::Away(_))
        ));
        assert!(!folder.path().join("mistyped").exists());
    }

    /// Each step of a write may be the last one of its process.
    #[test]
    fn a_write_that_died_half_way_changes_nothing_and_stops_nobody() {
        let folder = tempfile::TempDir::new().unwrap();
        let path = folder.path().join("referee");
        let referee = FileReferee::new(&path);
        let first = referee.write(None, &record(1)).unwrap();
        for left in [&b""[..], b"celler referee rec"] {
            fs::write(folder.path().join("referee.new"), left).unwrap();
            assert_eq!(referee.read(), Ok(Some((first.clone(), record(1)))));
        }
        referee.write(Some(&first), &record(2)).unwrap();
        assert_eq!(referee.read().unwrap().unwrap().1, record(2));
    }

    #[test]
    fn the_last_version_number_there_is_ends_no_process() {
        let folder = tempfile::TempDir::new().unwrap();
        let path = folder.path().join("referee");
        let referee = FileReferee::new(&path);
        referee.write(None, &record(1)).unwrap();
        let text = fs::read(&path).unwrap();
        let old = format!("{FIRST_LINE}1-");
        let last = format!("{FIRST_LINE}{}-", u64::MAX);
        assert!(text.starts_with(old.as_bytes()));
        fs::write(&path, [last.as_bytes(), &text[old.len()..]].concat()).unwrap();
        let (version, _) = referee.read().unwrap().unwrap();
        assert!(matches!(
            referee.write(Some(&version), &record(2)),
            Err(RefereeError::Away(_))
        ));
    }

    #[test]
    fn a_damaged_record_in_a_file_is_said_and_never_replaced() {
        let folder = tempfile::TempDir::new().unwrap();
        let path = folder.path().join("referee");
        let referee = FileReferee::new(&path);
        referee.write(None, &record(1)).unwrap();
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert!(matches!(referee.read(), Err(RefereeError::Away(_))));
        assert!(matches!(
            referee.write(None, &record(2)),
            Err(RefereeError::Away(_))
        ));
    }
}
