//! What a store that looks after itself did, for the monitor, for exporters and for
//! the atomic service.
//!
//! A database server has its own tools for this and its backend answers nothing.
//! Celler, which runs with the workers, keeps a diary of its keepers: who wrote, what
//! their answers stood on, how fast their disks were, and what happened.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Which part of the diary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoryQuery {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    /// At most so many events, the newest first to stay.
    pub max_events: usize,
    /// At most so many samples of each keeper, evenly thinned out. A thinned sample
    /// keeps the worst flush of those it stands for.
    pub max_samples: usize,
}

impl StoryQuery {
    pub fn new(from: DateTime<Utc>, to: DateTime<Utc>) -> Self {
        Self {
            from,
            to,
            max_events: 500,
            max_samples: 600,
        }
    }
}

/// The diary of one store for some time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoreStory {
    /// What the store is called, for people: `Celler`.
    pub store: String,
    /// The moment of the answer; what still goes on has no end.
    pub at: DateTime<Utc>,
    /// Every keeper that did something in this time, in the order of their names.
    pub keepers: Vec<KeeperTrack>,
    /// Oldest first.
    pub events: Vec<StoryEvent>,
    /// There were more events than asked for.
    pub cut: bool,
}

/// One keeper, which may have lived in several processes one after the other.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KeeperTrack {
    /// Its address: stays the same when its process or its folder is a new one.
    pub name: String,
    /// The machine or pod.
    pub host: String,
    /// The process that it is now, or was last.
    pub pid: Option<u32>,
    pub folder: String,
    /// Oldest first, without gaps while it was heard.
    pub spans: Vec<KeeperSpan>,
    /// Oldest first.
    pub samples: Vec<KeeperSample>,
    /// What its status page said at its last sample of this time. Empty: nothing but
    /// `OK`.
    #[serde(default)]
    pub lines: Vec<StateLine>,
}

/// One line of the status page of a keeper. `OK` is no line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateLine {
    /// `DAMAGE: ..`
    pub text: String,
    pub what_to_do: String,
    pub risk: Risk,
}

/// What a keeper says when it is asked itself, without the writer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeeperPage {
    /// As [`KeeperTrack::name`].
    pub name: String,
    /// `Away`: it did not answer.
    pub role: StoryRole,
    pub lines: Vec<StateLine>,
}

/// A time in which a keeper was one thing on one footing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeeperSpan {
    pub from: DateTime<Utc>,
    /// None: it still is.
    pub to: Option<DateTime<Utc>>,
    pub role: StoryRole,
    pub footing: Footing,
    /// Goes up with each new writer.
    pub epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StoryRole {
    Starting,
    /// Decides; all changes go through it.
    Writer,
    /// Confirms every change and can take over.
    Copy,
    /// Runs and holds nothing yet.
    Standby,
    /// Nobody hears it.
    Away,
    Stopped,
}

/// What the answers of a keeper stand on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Footing {
    /// Flushed to its disk.
    Disk,
    /// Only in the memory of its machine: the disk is slow or away.
    Memory,
    /// The disk is back and gets what it missed.
    CatchingUp,
    /// Holds nothing.
    Nothing,
}

/// A keeper at one moment. Counts are those since the sample before.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct KeeperSample {
    pub at: DateTime<Utc>,
    /// The mean and the longest flush to the disk, microseconds.
    pub flush_micros: Option<u64>,
    pub worst_flush_micros: Option<u64>,
    pub flushes: u64,
    pub calls: u64,
    /// Live state against its budget.
    pub memory_bytes: u64,
    pub memory_budget: u64,
    pub disk_bytes: u64,
    pub disk_free: Option<u64>,
    /// What only the memory of the machine has.
    pub refuge_bytes: u64,
    /// Frames that this keeper has not confirmed yet.
    pub behind: u64,
    pub waiting_calls: u64,
    /// Free memory of the machine in thousandths, if it can be read.
    pub machine_free_permille: Option<u16>,
    /// What its status page says at this moment. Empty: nothing but `OK`.
    pub lines: Vec<StateLine>,
}

/// Something that happened to the store, or that it did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoryEvent {
    pub at: DateTime<Utc>,
    /// The keeper it is about, by [`KeeperTrack::name`]; none: the whole store.
    pub keeper: Option<String>,
    pub kind: StoryKind,
    pub risk: Risk,
    /// One short sentence for people.
    pub text: String,
    /// Names and values for exporters and for a closer look.
    pub facts: Vec<(String, String)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StoryKind {
    KeeperStarted,
    KeeperStopped,
    KeeperListed,
    KeeperUnlisted,
    /// Another keeper decides now.
    WriterChanged,
    /// Answers stand on memory from now on.
    OnMemory,
    /// The disk answers again and gets what it missed.
    DiskBack,
    /// Everything is on the disk again.
    Reconciled,
    /// A machine lost what only its memory had.
    MemoryLost,
    RefereeAway,
    RefereeBack,
    /// Fewer places than the floor: submits wait.
    OneCopy,
    CopiesBack,
    SubmitsSlowed,
    SubmitsNormal,
    StoreFull,
    SnapshotMade,
    Damage,
    /// The atomic service did something for the store.
    Care,
    Other,
}

impl StoryKind {
    /// The name in exported events: `rustvello.store.on_memory`.
    pub fn event_name(self) -> &'static str {
        match self {
            Self::KeeperStarted => "rustvello.store.keeper_started",
            Self::KeeperStopped => "rustvello.store.keeper_stopped",
            Self::KeeperListed => "rustvello.store.keeper_listed",
            Self::KeeperUnlisted => "rustvello.store.keeper_unlisted",
            Self::WriterChanged => "rustvello.store.writer_changed",
            Self::OnMemory => "rustvello.store.on_memory",
            Self::DiskBack => "rustvello.store.disk_back",
            Self::Reconciled => "rustvello.store.reconciled",
            Self::MemoryLost => "rustvello.store.memory_lost",
            Self::RefereeAway => "rustvello.store.referee_away",
            Self::RefereeBack => "rustvello.store.referee_back",
            Self::OneCopy => "rustvello.store.one_copy",
            Self::CopiesBack => "rustvello.store.copies_back",
            Self::SubmitsSlowed => "rustvello.store.submits_slowed",
            Self::SubmitsNormal => "rustvello.store.submits_normal",
            Self::StoreFull => "rustvello.store.full",
            Self::SnapshotMade => "rustvello.store.snapshot_made",
            Self::Damage => "rustvello.store.damage",
            Self::Care => "rustvello.store.care",
            Self::Other => "rustvello.store.other",
        }
    }
}

/// How near the store is to losing something.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Risk {
    #[default]
    None,
    /// One more fault can lose something, or stop it.
    Watch,
    /// Something is lost, or is on one machine's memory only.
    High,
}

/// What the atomic service saw and did for the store in one turn.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CareReport {
    pub keepers: usize,
    pub risk: Risk,
    pub actions: Vec<CareAction>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CareAction {
    /// What was done: "moved the writer to b:7717".
    pub what: String,
    /// The numbers it was decided on.
    pub why: String,
    /// The error, when it did not work.
    pub failed: Option<String>,
}
