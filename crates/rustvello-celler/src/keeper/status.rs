//! What a store says about itself, for people.

use std::fmt;

use rustvello_proto::identifiers::TaskLanguage;
use serde::{Deserialize, Serialize};

/// One state line; a store can show several.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Line {
    Ok,
    /// Only one place has the data: answers to submits wait.
    OneCopy,
    WaitingFor {
        places: Vec<String>,
    },
    RefereeAway,
    StoreFullMemory,
    StoreFullDisk,
    SetAside {
        calls: u64,
    },
    Damage {
        what: String,
    },
    HashDifference {
        what: String,
    },
    ClockOff {
        why: String,
    },
    CannotServe {
        why: String,
    },
    /// The disk is slow or away: the newest answers stand on memory.
    InMemory {
        bytes: u64,
        why: String,
    },
    /// What only the memory of this machine had is gone.
    LostMemory {
        what: String,
    },
    /// Submits are taken more slowly than they come.
    Slowed {
        submits_per_second: u32,
    },
    Stopped {
        why: String,
    },
    /// The keeper opens its folder and loads the store.
    Starting,
    /// The thread that decides the calls is silent for so long.
    NotAnswering {
        seconds: u64,
    },
    /// The keeper tries a small write again and again, on the way of every call, and
    /// none worked for so long.
    NothingGetsThrough {
        seconds: u64,
        why: String,
    },
    /// Something that the store does by itself went wrong more than once in a row.
    OwnWorkFails {
        work: String,
        why: String,
    },
    /// One copy is much slower than the others. While enough others are on the list it
    /// is off it.
    SlowCopy {
        address: String,
        takes_ms: u64,
        others_ms: u64,
        listed: bool,
    },
    /// A seat of the referee does not vote.
    SeatLost {
        what: String,
    },
    /// What who asks says about a keeper that it did not reach. No keeper says it of itself.
    NotReached {
        why: String,
    },
}

impl Line {
    /// The words of every kind of line that a keeper says of itself, without what differs
    /// from one to the next.
    pub const KINDS: [&'static str; 21] = [
        "OK",
        "ONE COPY",
        "WAITING FOR",
        "REFEREE AWAY",
        "STORE FULL (memory)",
        "STORE FULL (disk)",
        "SET ASIDE",
        "DAMAGE",
        "HASH DIFFERENCE",
        "CLOCK OFF",
        "CANNOT SERVE",
        "IN MEMORY",
        "LOST MEMORY",
        "SLOWED",
        "STOPPED",
        "STARTING",
        "NOT ANSWERING",
        "NOTHING GETS THROUGH",
        "OWN WORK FAILS",
        "SLOW COPY",
        "SEAT LOST",
    ];

    /// What this line begins with: one of [`Self::KINDS`], or `NOT REACHED`.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::OneCopy => "ONE COPY",
            Self::WaitingFor { .. } => "WAITING FOR",
            Self::RefereeAway => "REFEREE AWAY",
            Self::StoreFullMemory => "STORE FULL (memory)",
            Self::StoreFullDisk => "STORE FULL (disk)",
            Self::SetAside { .. } => "SET ASIDE",
            Self::Damage { .. } => "DAMAGE",
            Self::HashDifference { .. } => "HASH DIFFERENCE",
            Self::ClockOff { .. } => "CLOCK OFF",
            Self::CannotServe { .. } => "CANNOT SERVE",
            Self::InMemory { .. } => "IN MEMORY",
            Self::LostMemory { .. } => "LOST MEMORY",
            Self::Slowed { .. } => "SLOWED",
            Self::Stopped { .. } => "STOPPED",
            Self::Starting => "STARTING",
            Self::NotAnswering { .. } => "NOT ANSWERING",
            Self::NothingGetsThrough { .. } => "NOTHING GETS THROUGH",
            Self::OwnWorkFails { .. } => "OWN WORK FAILS",
            Self::SlowCopy { .. } => "SLOW COPY",
            Self::SeatLost { .. } => "SEAT LOST",
            Self::NotReached { .. } => "NOT REACHED",
        }
    }

    /// What a person can do about it.
    pub fn what_to_do(&self) -> &'static str {
        match self {
            Self::Ok => "Nothing.",
            Self::OneCopy => "Start another keeper, or bring the lost one back.",
            Self::WaitingFor { .. } => "Look at those keepers: a silent one is taken off the list.",
            Self::RefereeAway => "Work goes on. Bring the referee back before a keeper is lost.",
            Self::StoreFullMemory => {
                "Start more workers, or raise the memory budget. New submits are refused."
            }
            Self::StoreFullDisk => {
                "Free or add disk space, or raise the disk budget. New submits are refused."
            }
            Self::SetAside { .. } => {
                "Look at them with `rustvello celler set-aside`. When their cause is mended, let \
                 each run again with `rustvello celler release`."
            }
            Self::Damage { .. } => "Run `rustvello celler verify` on the folder.",
            Self::HashDifference { .. } => {
                "Keep a copy of the folder, then run `rustvello celler bisect` on it."
            }
            Self::ClockOff { .. } => {
                "Set the clock of the machine that is off. A store that is ahead waits for the \
                 clocks by itself."
            }
            Self::CannotServe { .. } => "Update this keeper to the version of the others.",
            Self::InMemory { .. } => {
                "Look at the disk. Work goes on, but losing this machine now loses its newest \
                 answers, unless another keeper has them. Do not restart this keeper or its \
                 machine before the disk has everything: it catches up by itself."
            }
            Self::LostMemory { .. } => {
                "Compare with what your callers know: answers of that time can be missing."
            }
            Self::Slowed { .. } => "Start more workers, or raise the memory budget.",
            Self::Stopped { .. } => "Read the reason, mend it and start the store again.",
            Self::NotReached { .. } => {
                "Read the reason. Look whether this keeper runs, and whether this machine gets \
                 through to it."
            }
            Self::Starting => "Wait: a large store takes a while to load.",
            Self::NotAnswering { .. } => {
                "Nothing, if it is over soon: it works on one very long call. Else keep the log \
                 and start this keeper again. In a group it ends by itself and another one \
                 takes over."
            }
            Self::NothingGetsThrough { .. } => {
                "Read the reason, and the lines of the other keepers. Work stands still until \
                 one of them writes again."
            }
            Self::OwnWorkFails { .. } => {
                "Read the reason. It is tried again by itself. Until it works, sleeping runs may \
                 not wake, or old files stay."
            }
            Self::SlowCopy { .. } => {
                "Look at the disk of that keeper and at the network to it. It comes back by \
                 itself when it is fast again."
            }
            Self::SeatLost { .. } => {
                "Do what the line says now: with the next lost seat no other keeper can take \
                 over."
            }
        }
    }
}

impl fmt::Display for Line {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.kind())?;
        match self {
            Self::Ok
            | Self::OneCopy
            | Self::RefereeAway
            | Self::StoreFullMemory
            | Self::StoreFullDisk
            | Self::Starting => Ok(()),
            Self::WaitingFor { places } => write!(f, " {}", places.join(", ")),
            Self::SetAside { calls } => write!(f, ": {calls} calls"),
            Self::Damage { what }
            | Self::HashDifference { what }
            | Self::LostMemory { what }
            | Self::SeatLost { what } => write!(f, ": {what}"),
            Self::InMemory { bytes, why } => {
                write!(f, " ({} KiB not on the disk): {why}", bytes.div_ceil(1024))
            }
            Self::Slowed { submits_per_second } => {
                write!(f, ": {submits_per_second} submits per second")
            }
            Self::ClockOff { why }
            | Self::CannotServe { why }
            | Self::Stopped { why }
            | Self::NotReached { why } => write!(f, ": {why}"),
            Self::NotAnswering { seconds } => write!(f, " for {seconds} s"),
            Self::NothingGetsThrough { seconds, why } => {
                write!(f, " for {seconds} s: {why}")
            }
            Self::OwnWorkFails { work, why } => write!(f, ": {work}: {why}"),
            Self::SlowCopy {
                address,
                takes_ms,
                others_ms,
                listed,
            } => {
                let list = if *listed { "still on" } else { "off" };
                write!(
                    f,
                    ": {address} needs {takes_ms} ms for a frame, the others {others_ms} ms; \
                     it is {list} the list"
                )
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct SnapshotStatus {
    pub begin: u64,
    pub end: u64,
    /// Loaded again from the files, with the right state hash (rule 22).
    pub proven: bool,
    /// Wall time when it was finished, microseconds since 1970.
    pub made: i64,
}

/// The state of one store on one disk.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StoreStatus {
    /// Never empty: `OK` when nothing else is to say.
    pub lines: Vec<Line>,
    /// The last frame that was made, and the last one that counts.
    pub position: u64,
    pub accepted: u64,
    /// The hash of the whole live state at `position`.
    pub state: String,
    /// An estimate from the number and size of the rows.
    pub memory_bytes: u64,
    pub memory_budget: u64,
    pub disk_bytes: u64,
    pub disk_budget: u64,
    pub disk_free: u64,
    /// Calls that wait for their turn, and answers that wait for their frame.
    pub calls_waiting: u64,
    pub answers_waiting: u64,
    pub snapshot: Option<SnapshotStatus>,
    /// Wall time when every file was last read again without damage.
    pub scrubbed: Option<i64>,
    /// Wall time of the last recount and check of the indexes.
    pub recounted: Option<i64>,
    pub wall_time: i64,
    pub store_time: i64,
    /// Rows per kind over all apps.
    pub rows: Vec<(String, u64)>,
    /// Large payloads of all apps, as they lie on the disk.
    pub payload_bytes: u64,
    /// How often the log was brought to the disk since this process opened the
    /// folder, and how long that took all together.
    pub flushes: u64,
    pub flush_micros: u64,
    /// Calls that got their answer since then.
    pub calls_answered: u64,
    /// Runs that submits brought since then.
    pub submits: u64,
    /// The log since the newest snapshot was begun, and how much of it makes the
    /// next one due.
    pub log_since_snapshot: u64,
    pub snapshot_log_bytes: u64,
    /// The most that may be only in memory; 0: nothing may.
    pub refuge_budget: u64,
    /// Free memory of the machine in thousandths, where it can be read.
    pub machine_free_permille: Option<u16>,
    /// The last thing that went wrong in the store's own work and is tried again,
    /// or how far a full copy has come.
    pub trouble: Option<String>,
    /// Wall time of the oldest moment that `restore` can go back to; `None`: to the
    /// beginning, or not known yet.
    pub restore_from: Option<i64>,
}

impl StoreStatus {
    pub fn is_ok(&self) -> bool {
        self.lines.iter().all(|line| *line == Line::Ok)
    }
}

/// Workers that wait for work in a queue. One that waits for several queues counts in
/// each.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueWaiting {
    pub app: String,
    pub queue: String,
    pub language: TaskLanguage,
    pub workers: u64,
}

/// One part of the way of a call.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StageStatus {
    /// `queue`: until it is decided; `decide`; `accept`: until every place has what
    /// its answer shows.
    pub stage: String,
    /// All calls together.
    pub micros: u64,
    /// How many took up to 0.1 ms, 1 ms, 5 ms, 20 ms, 0.1 s, 0.5 s, 2 s, 10 s, and longer.
    pub calls: Vec<u64>,
}

/// One kind of work that held the thread that decides for long.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct LongSteps {
    /// The name of a call, or work of the store itself.
    pub step: String,
    pub times: u64,
    pub micros: u64,
}

/// Where the calls are and where their time goes, since this process began.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct FlowStatus {
    /// Calls taken out of each line: those that end something first.
    pub calls: Vec<(String, u64)>,
    /// Of them, those that were not decided, because nobody waited for the answer.
    pub dropped: u64,
    /// Callers that wait outside, because too many calls wait already.
    pub callers_waiting: u64,
    pub stages: Vec<StageStatus>,
    /// What the thread that decides was at when nobody got an answer for 0.1 s or more.
    pub long_steps: Vec<LongSteps>,
    pub workers_waiting: Vec<QueueWaiting>,
}

/// The small write that shows whether a call gets through.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CanaryStatus {
    /// How long the last one took that worked; `None`: none did yet.
    pub took_micros: Option<u64>,
    /// How long ago that was; without one: for how long this keeper writes.
    pub age_ms: u64,
}

/// What a keeper is for the others.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum KeeperRole {
    #[default]
    Starting,
    /// All calls go to it.
    Writer,
    /// Has everything, answers reads, takes over when the writer is lost.
    Copy,
    Stopped,
    /// Did not answer; only in the answer of [`crate::net::keeper_status`].
    Away,
}

impl fmt::Display for KeeperRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Starting => "starting",
            Self::Writer => "writer",
            Self::Copy => "copy",
            Self::Stopped => "stopped",
            Self::Away => "away",
        })
    }
}

/// A place whose confirmation every frame needs.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PlaceStatus {
    pub id: String,
    pub address: String,
    /// `keeper` or `disk`.
    pub kind: String,
    /// The last position it confirmed; only the writer knows.
    pub position: Option<u64>,
    /// Frames it has not confirmed yet; only the writer knows.
    pub behind: Option<u64>,
}

/// One keeper process, and the store as it sees it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct KeeperStatus {
    pub address: String,
    /// The id in its folder.
    pub id: String,
    pub role: KeeperRole,
    /// Never empty: `OK` when nothing else is to say. With the lines of its store.
    pub lines: Vec<Line>,
    pub epoch: u64,
    /// The address of the writer it knows.
    pub writer: Option<String>,
    pub places: Vec<PlaceStatus>,
    /// Frames of the writer that this copy does not have yet.
    pub behind: u64,
    /// How old the state of a copy may be.
    pub age_ms: Option<u64>,
    /// Where the referee record is; empty without one.
    pub referee: String,
    /// The version of the program.
    pub version: String,
    pub store_id: String,
    pub store: StoreStatus,
    /// Clients with a connection.
    pub clients: u64,
    pub flow: FlowStatus,
    /// Only of the keeper that writes, some seconds after it began to.
    pub canary: Option<CanaryStatus>,
    /// The thread that decides was silent for so long, ms. The numbers of the store may
    /// be as old.
    pub silent_ms: u64,
}

impl KeeperStatus {
    pub fn is_ok(&self) -> bool {
        self.lines.iter().all(|line| *line == Line::Ok)
    }

    /// Whether this keeper is on the list, as far as it knows.
    pub fn is_listed(&self) -> bool {
        self.places.iter().any(|place| place.id == self.id)
    }

    /// Whether this keeper does its part now: it serves as the writer, or is a
    /// copy on the list that hears the writer.
    pub fn takes_part(&self) -> bool {
        let waits = self.lines.iter().any(|line| {
            matches!(
                line,
                Line::WaitingFor { .. }
                    | Line::RefereeAway
                    | Line::CannotServe { .. }
                    | Line::Stopped { .. }
                    | Line::NotAnswering { .. }
            )
        });
        match self.role {
            KeeperRole::Writer => !waits,
            KeeperRole::Copy => !waits && self.is_listed(),
            _ => false,
        }
    }
}
