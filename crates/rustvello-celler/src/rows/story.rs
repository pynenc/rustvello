//! Rows of the diary that the store keeps of itself, all of them in app 0.
//!
//! They are for people and decide nothing. The oldest go when there are too many
//! ([`crate::calls::story`]).

use std::collections::BTreeMap;

use rustvello_core::store_story::{Footing, Risk, StoryKind, StoryRole};
use serde::{Deserialize, Serialize};

use crate::row::{Packed, Row};
use crate::state::Index;

/// Indexes of the rows in this file.
#[derive(Debug, Default, PartialEq)]
pub struct StoryIndex {
    /// The number of a keeper, by its name.
    pub keepers: BTreeMap<Box<str>, u64>,
    /// Sum of the texts and facts of all events, in bytes.
    pub event_bytes: u64,
}

/// An enum of the core as a row has it. The order here is part of the format; a
/// value that this version does not know becomes `$other`.
macro_rules! kept {
    ($name:ident is $core:ident, else $other:ident { $($value:ident,)* }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub enum $name { $($value,)* }

        impl From<$core> for $name {
            fn from(value: $core) -> Self {
                match value {
                    $($core::$value => Self::$value,)*
                    _ => Self::$other,
                }
            }
        }

        impl From<$name> for $core {
            fn from(value: $name) -> Self {
                match value {
                    $($name::$value => Self::$value,)*
                }
            }
        }
    };
}

kept!(What is StoryKind, else Other {
    KeeperStarted,
    KeeperStopped,
    KeeperListed,
    KeeperUnlisted,
    WriterChanged,
    OnMemory,
    DiskBack,
    Reconciled,
    MemoryLost,
    RefereeAway,
    RefereeBack,
    OneCopy,
    CopiesBack,
    SubmitsSlowed,
    SubmitsNormal,
    StoreFull,
    SnapshotMade,
    Damage,
    Care,
    Other,
});

kept!(Role is StoryRole, else Standby {
    Starting,
    Writer,
    Copy,
    Standby,
    Away,
    Stopped,
});

kept!(Stands is Footing, else Nothing {
    Disk,
    Memory,
    CatchingUp,
    Nothing,
});

/// [`Risk`] as a row has it: 0, 1, 2.
pub fn risk_no(risk: Risk) -> u8 {
    match risk {
        Risk::None => 0,
        Risk::Watch => 1,
        Risk::High => 2,
    }
}

pub fn risk_of(no: u8) -> Risk {
    match no {
        0 => Risk::None,
        1 => Risk::Watch,
        _ => Risk::High,
    }
}

/// A keeper that told something, by a number that other rows use.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Keeper {
    pub no: u64,
    /// Its address.
    pub name: Box<str>,
    pub host: Box<str>,
    pub pid: u32,
    pub folder: Box<str>,
    /// When its process began.
    pub life: i64,
    /// When it was heard first, and last.
    pub since: i64,
    pub seen: i64,
    /// It said that it may be silent until then.
    pub quiet_until: i64,
}

impl Row for Keeper {
    type Key = u64;
    type Kept = Self;
    fn key(&self) -> u64 {
        self.no
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let keepers = &mut index.story.keepers;
        if let (Some(old), Some(new)) = (old, new) {
            if old.name == new.name {
                return;
            }
        }
        if let Some(old) = old {
            keepers.remove(&old.name);
        }
        if let Some(new) = new {
            keepers.insert(new.name.clone(), new.no);
        }
    }
}

/// Which keeper an event is about.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum About {
    /// The one that told it.
    Teller,
    Store,
    Other(Box<str>),
}

/// When, told by which keeper (0: a worker), and its number there: the same event
/// told twice is the same row.
pub type EventKey = (i64, u64, u32);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub at: i64,
    pub teller: u64,
    pub no: u32,
    pub what: What,
    pub risk: u8,
    pub about: About,
    pub text: Box<str>,
    pub facts: Box<[(Box<str>, Box<str>)]>,
}

impl Event {
    fn bytes(&self) -> u64 {
        let facts = self.facts.iter();
        let facts: usize = facts.map(|(name, value)| name.len() + value.len()).sum();
        (self.text.len() + facts) as u64
    }
}

impl Row for Event {
    type Key = EventKey;
    type Kept = Packed;
    fn key(&self) -> EventKey {
        (self.at, self.teller, self.no)
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let bytes = &mut index.story.event_bytes;
        *bytes -= old.map_or(0, Self::bytes);
        *bytes += new.map_or(0, Self::bytes);
    }
}

/// What a keeper was from a moment on. It ends where its next one begins, so there
/// are no gaps.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Span {
    pub keeper: u64,
    pub from: i64,
    pub role: Role,
    pub stands: Stands,
    pub epoch: u64,
}

impl Row for Span {
    type Key = (u64, i64);
    type Kept = Packed;
    fn key(&self) -> (u64, i64) {
        (self.keeper, self.from)
    }
}

/// How long the samples of one [`Block`] go, in microseconds.
pub const BLOCK: i64 = 120_000_000;

/// The samples of one keeper in two minutes: one row for all of them takes a
/// third of the memory.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Block {
    /// A multiple of [`BLOCK`].
    pub from: i64,
    pub keeper: u64,
    /// The state lines of all samples, each once: most states last for many samples.
    pub lines: Vec<Line>,
    /// In the order of time.
    pub samples: Vec<Sample>,
}

/// One line of the status page of a keeper, such as `ONE COPY: ..`. There is none
/// for `OK`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    pub text: Box<str>,
    pub what_to_do: Box<str>,
    /// [`risk_no`].
    pub risk: u8,
}

/// So many different state lines fit in one [`Block`]; it is for people.
const LINES: usize = 64;

impl Block {
    pub fn new(from: i64, keeper: u64) -> Self {
        Self {
            from,
            keeper,
            lines: Vec::new(),
            samples: Vec::new(),
        }
    }

    /// The number of a state line for [`Sample::lines`]. `None`: too many are here.
    pub fn line(&mut self, line: Line) -> Option<u8> {
        let at = self.lines.iter().position(|known| *known == line);
        let at = at.unwrap_or(self.lines.len());
        if at == LINES {
            return None;
        }
        if at == self.lines.len() {
            self.lines.push(line);
        }
        u8::try_from(at).ok()
    }

    /// What the status page said at this sample.
    pub fn lines_of<'a>(&'a self, sample: &'a Sample) -> impl Iterator<Item = &'a Line> + 'a {
        let lines = sample.lines.iter();
        lines.filter_map(move |at| self.lines.get(usize::from(*at)))
    }
}

impl Row for Block {
    type Key = (i64, u64);
    type Kept = Packed;
    fn key(&self) -> (i64, u64) {
        (self.from, self.keeper)
    }
}

/// See [`rustvello_core::store_story::KeeperSample`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Sample {
    /// Milliseconds since the beginning of the block.
    pub after: u32,
    pub flush: Option<u64>,
    pub worst_flush: Option<u64>,
    pub flushes: u64,
    pub calls: u64,
    pub memory: u64,
    pub budget: u64,
    pub disk: u64,
    pub disk_free: Option<u64>,
    pub refuge: u64,
    pub behind: u64,
    pub waiting: u64,
    pub machine_free: Option<u16>,
    /// Places in [`Block::lines`]. Empty: nothing but `OK`.
    pub lines: Box<[u8]>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_state_line_of_many_samples_is_kept_once() {
        let line = |text: &str| Line {
            text: text.into(),
            what_to_do: "wait".into(),
            risk: 1,
        };
        let mut block = Block::new(0, 7);
        assert_eq!(block.line(line("BEHIND")), Some(0));
        assert_eq!(block.line(line("ONE COPY")), Some(1));
        assert_eq!(block.line(line("BEHIND")), Some(0));
        assert_eq!(block.lines.len(), 2);
        let sample = Sample {
            lines: Box::from([1]),
            ..Sample::default()
        };
        let lines: Vec<_> = block.lines_of(&sample).collect();
        assert_eq!(lines, [&line("ONE COPY")]);
        for n in 2..LINES {
            assert_eq!(block.line(line(&n.to_string())), u8::try_from(n).ok());
        }
        assert_eq!(block.line(line("one too many")), None);
        assert_eq!(
            block.line(line("BEHIND")),
            Some(0),
            "a known one still fits"
        );
    }
}
