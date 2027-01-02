//! Rows of payloads, repeats, queue intents, turns and the store itself.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::body::Body;
use crate::id::{Id, Sym};
use crate::reindex;
use crate::row::{count, Packed, Row};
use crate::state::Index;

/// Indexes of the rows in this file.
#[derive(Debug, Default, PartialEq)]
pub struct StoreIndex {
    /// Payloads that nobody holds: when they were used last, which.
    pub loose: BTreeSet<(i64, Digest)>,
    /// How many payloads are in a file, by its name.
    pub files: BTreeMap<[u8; 32], u64>,
    /// Sum of the stored sizes.
    pub payload_bytes: u64,
    pub intents: BTreeSet<(i64, Id)>,
    /// Last request, client.
    pub callers: BTreeSet<(i64, u64)>,
    /// Calls that failed once: when, which.
    pub failures: BTreeSet<(i64, Mark)>,
    /// How many calls are refused.
    pub set_aside: u64,
}

/// The hash of a long name, where only equality counts.
pub type Mark = [u8; 16];

pub fn mark(text: &str) -> Mark {
    xxhash_rust::xxh3::xxh3_128(text.as_bytes()).to_be_bytes()
}

/// The name that the engine gives to a payload: nearly always a SHA-256 in
/// lower case, else a key of the caller.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Digest {
    Sha(Box<[u8; 32]>),
    Text(Arc<str>),
}

impl Digest {
    pub fn new(text: &str) -> Self {
        from_hex(text).map_or_else(
            || Self::Text(Arc::from(text)),
            |sha| Self::Sha(Box::new(sha)),
        )
    }

    /// Where a walk over all digests begins.
    pub fn first() -> Self {
        Self::Sha(Box::new([0; 32]))
    }

    pub fn text(&self) -> String {
        match self {
            Self::Sha(sha) => hex(&sha[..]),
            Self::Text(text) => text.to_string(),
        }
    }
}

pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|byte| {
            [
                DIGITS[usize::from(byte >> 4)],
                DIGITS[usize::from(byte & 15)],
            ]
        })
        .map(char::from)
        .collect()
}

/// Lower case only: a text has to come back as it was.
pub fn from_hex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let digit = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let text = text.as_bytes();
    if text.len() != 2 * N {
        return None;
    }
    let mut bytes = [0; N];
    let (pairs, _) = text.as_chunks::<2>();
    for (byte, [high, low]) in bytes.iter_mut().zip(pairs) {
        *byte = digit(*high)? << 4 | digit(*low)?;
    }
    Some(bytes)
}

/// A large value in a file of its own.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Stored {
    pub digest: Digest,
    pub size: u64,
    pub stored_size: u64,
    pub codec: Codec,
    /// Name of the file: SHA-256 of its bytes.
    pub file: [u8; 32],
    pub used: i64,
    /// How many [`Hold`] rows name it. Written with them.
    pub holders: u32,
}

/// The compression of a payload by a number of our own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Codec {
    None,
    Zstd,
}

impl Row for Stored {
    type Key = Digest;
    type Kept = Packed;
    fn key(&self) -> Digest {
        self.digest.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let index = &mut index.store;
        let loose = |row: &Self| (row.holders == 0).then(|| (row.used, row.digest.clone()));
        reindex!(index.loose, old.and_then(loose), new.and_then(loose));
        if let Some(old) = old {
            count(&mut index.files, old.file, false);
            // The size is what a client says: it must not stop the store.
            index.payload_bytes = index.payload_bytes.wrapping_sub(old.stored_size);
        }
        if let Some(new) = new {
            count(&mut index.files, new.file, true);
            index.payload_bytes = index.payload_bytes.wrapping_add(new.stored_size);
        }
    }
}

/// A run, or another holder, that needs a payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Hold {
    pub holder: Id,
    pub digest: Digest,
}

impl Row for Hold {
    type Key = (Id, Digest);
    type Kept = Self;
    fn key(&self) -> (Id, Digest) {
        (self.holder.clone(), self.digest.clone())
    }
}

/// A run that has to come into a queue, noted before its status says so.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Intent {
    pub run: Id,
    pub task: Sym,
    pub queue: Sym,
    pub priority: f64,
    pub due: Option<i64>,
    pub token: i64,
    pub at: i64,
}

impl Row for Intent {
    type Key = Id;
    type Kept = Packed;
    fn key(&self) -> Id {
        self.run.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let time = |row: &Self| (row.at, row.run.clone());
        reindex!(index.store.intents, old.map(time), new.map(time));
    }
}

/// The answer to a changing request from the network, until its client has it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Answer {
    pub client: u64,
    /// The number the client gave to the request.
    pub no: u64,
    pub answer: Body,
}

impl Row for Answer {
    type Key = (u64, u64);
    type Kept = Packed;
    fn key(&self) -> (u64, u64) {
        (self.client, self.no)
    }
    fn each_body(&mut self, with: &mut dyn FnMut(&mut Body)) {
        with(&mut self.answer);
    }
}

/// A client that sends changing requests over the network.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Caller {
    pub client: u64,
    /// Requests with a smaller number are settled: a copy that comes now is late.
    pub open: u64,
    pub at: i64,
}

impl Row for Caller {
    type Key = u64;
    type Kept = Self;
    fn key(&self) -> u64 {
        self.client
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let time = |row: &Self| (row.at, row.client);
        reindex!(index.store.callers, old.map(time), new.map(time));
    }
}

/// A call that failed, or that is about to run alone. Only in app 0.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Suspect {
    /// Hash of its name, app and arguments.
    pub mark: Mark,
    pub call: Box<str>,
    pub app: Option<Box<str>>,
    /// How often it failed for the reason in `why`.
    pub failed: u32,
    /// How often it began alone and nobody saw its end. The keeper may have been
    /// killed just then for another reason, or it was not the writer any more: so
    /// a few times prove nothing.
    pub alone: u8,
    pub why: Box<str>,
    pub at: i64,
}

/// So often a call may begin alone without an end before it is refused.
const STOPS: u8 = 3;
/// How long it is refused then, in microseconds: twice as long each time.
const FIRST_REFUSAL: i64 = 60_000_000;
const LONGEST_REFUSAL: i64 = 3_600_000_000;

impl Suspect {
    pub fn is_set_aside(&self) -> bool {
        self.failed >= 2 || self.stops()
    }

    /// It stopped the process again and again, as far as anybody can tell.
    pub fn stops(&self) -> bool {
        self.alone >= STOPS
    }

    /// When it is tried again without a person; `None`: never.
    pub fn next_try(&self) -> Option<i64> {
        let more = u32::from(self.alone.saturating_sub(STOPS)).min(16);
        let wait = (FIRST_REFUSAL << more).min(LONGEST_REFUSAL);
        (self.failed < 2).then(|| self.at.saturating_add(wait))
    }
}

impl Row for Suspect {
    type Key = Mark;
    type Kept = Packed;
    fn key(&self) -> Mark {
        self.mark
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let index = &mut index.store;
        let once = |row: &Self| (!row.is_set_aside()).then_some((row.at, row.mark));
        reindex!(index.failures, old.and_then(once), new.and_then(once));
        let refused = |row: Option<&Self>| u64::from(row.is_some_and(Self::is_set_aside));
        index.set_aside = index.set_aside + refused(new) - refused(old);
    }
}

/// Who does a service of the workers now, such as the sweep for lost runs: only one
/// at a time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Turn {
    pub service: Arc<str>,
    pub runner: Id,
    /// Store time. From then on anybody may take it.
    pub until: i64,
}

impl Row for Turn {
    type Key = Arc<str>;
    type Kept = Self;
    fn key(&self) -> Arc<str> {
        Arc::clone(&self.service)
    }
}

/// The last write that the store made to see that it can. Only in app 0.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Canary {
    /// Wall time.
    pub at: i64,
}

impl Row for Canary {
    type Key = ();
    type Kept = Self;
    fn key(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_digest_comes_back_as_it_was() {
        for text in [
            &"0f".repeat(32),
            &"0F".repeat(32),
            "client-data:large",
            "",
            &"0f".repeat(31),
        ] {
            assert_eq!(Digest::new(text).text(), text);
        }
        assert!(matches!(Digest::new(&"0f".repeat(32)), Digest::Sha(_)));
    }

    #[test]
    fn the_first_digest_is_the_first() {
        assert!(Digest::first() <= Digest::new(&"0".repeat(64)));
        assert!(Digest::first() < Digest::new(""));
    }
}
