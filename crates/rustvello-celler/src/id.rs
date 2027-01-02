//! Ids and times as the engine keeps them: small, and in the same order as their text.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use serde::{Deserialize, Serialize};

/// The id of a run, a worker or anything else with a text for a name. A uuid
/// in its usual form takes 16 bytes, any other text is kept as it is.
#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Id {
    Uuid([u8; 16]),
    Text(Arc<str>),
}

const HEX: &[u8; 16] = b"0123456789abcdef";

impl Id {
    pub fn new(text: &str) -> Self {
        parse_uuid(text.as_bytes()).map_or_else(|| Self::Text(Arc::from(text)), Self::Uuid)
    }

    /// The smallest id: where a walk over all ids begins.
    pub fn first() -> Self {
        Self::Text(Arc::from(""))
    }

    /// Calls `with` with the text, without memory of its own for a uuid.
    pub fn with_text<T>(&self, with: impl FnOnce(&str) -> T) -> T {
        match self {
            Self::Uuid(bytes) => {
                let text = uuid_text(bytes);
                with(std::str::from_utf8(&text).unwrap_or_default())
            }
            Self::Text(text) => with(text),
        }
    }

    pub fn run(&self) -> InvocationId {
        self.with_text(|text| InvocationId::from_string(Arc::<str>::from(text)))
    }

    pub fn runner(&self) -> RunnerId {
        self.with_text(|text| RunnerId::from_string(Arc::<str>::from(text)))
    }

    /// 64 bits for an index that must stay small; compare the row afterwards.
    pub fn short(&self) -> u64 {
        match self {
            Self::Uuid(bytes) => xxhash_rust::xxh3::xxh3_64(bytes),
            Self::Text(text) => xxhash_rust::xxh3::xxh3_64(text.as_bytes()),
        }
    }
}

fn parse_uuid(text: &[u8]) -> Option<[u8; 16]> {
    if text.len() != 36 {
        return None;
    }
    let mut bytes = [0_u8; 16];
    let mut at = 0;
    for (n, byte) in bytes.iter_mut().enumerate() {
        if matches!(n, 4 | 6 | 8 | 10) {
            if text[at] != b'-' {
                return None;
            }
            at += 1;
        }
        *byte = digit(text[at])? << 4 | digit(text[at + 1])?;
        at += 2;
    }
    Some(bytes)
}

/// Lower case only: a text has to come back as it was.
fn digit(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    }
}

fn uuid_text(bytes: &[u8; 16]) -> [u8; 36] {
    let mut text = [b'-'; 36];
    let mut at = 0;
    for (n, byte) in bytes.iter().enumerate() {
        if matches!(n, 4 | 6 | 8 | 10) {
            at += 1;
        }
        text[at] = HEX[usize::from(byte >> 4)];
        text[at + 1] = HEX[usize::from(byte & 15)];
        at += 2;
    }
    text
}

impl Ord for Id {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            // As two numbers: the same order as the bytes, without a call for 16 of them.
            (Self::Uuid(a), Self::Uuid(b)) => u128::from_be_bytes(*a).cmp(&u128::from_be_bytes(*b)),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            _ => self.with_text(|a| other.with_text(|b| a.cmp(b))),
        }
    }
}

impl PartialOrd for Id {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Debug for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.with_text(|text| f.write_str(text))
    }
}

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.with_text(|text| f.write_str(text))
    }
}

impl From<&InvocationId> for Id {
    fn from(id: &InvocationId) -> Self {
        Self::new(id.as_str())
    }
}

impl From<&RunnerId> for Id {
    fn from(id: &RunnerId) -> Self {
        Self::new(id.as_str())
    }
}

/// A name that many rows share (a task, a queue), as a number ([`crate::rows::Name`]).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default, Serialize, Deserialize,
)]
pub struct Sym(pub u32);

/// Microseconds since 1970.
pub fn micros(time: DateTime<Utc>) -> i64 {
    time.timestamp_micros()
}

pub fn time(micros: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(micros).unwrap_or(DateTime::UNIX_EPOCH)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_comes_back_as_it_was() {
        for text in [
            "6f9619ff-8b86-4d01-b42d-00cf4fc964ff",
            "6F9619FF-8B86-4D01-B42D-00CF4FC964FF",
            "6f9619ff8b864d01b42d00cf4fc964ff",
            "run-1",
            "",
            "6f9619ff-8b86-4d01-b42d-00cf4fc964f",
            "6f9619ff-8b86-4d01-b42d_00cf4fc964ff",
        ] {
            assert_eq!(Id::new(text).to_string(), text);
        }
        assert!(matches!(
            Id::new("6f9619ff-8b86-4d01-b42d-00cf4fc964ff"),
            Id::Uuid(_)
        ));
    }

    #[test]
    fn ids_are_in_the_order_of_their_text() {
        let mut texts: Vec<String> = (0..50).map(|_| uuid::Uuid::new_v4().to_string()).collect();
        texts.extend(["a".into(), "run-7".into(), String::new(), "9".into()]);
        let mut ids: Vec<Id> = texts.iter().map(|text| Id::new(text)).collect();
        texts.sort();
        ids.sort();
        assert_eq!(ids.iter().map(Id::to_string).collect::<Vec<_>>(), texts);
    }

    #[test]
    fn a_uuid_takes_17_bytes_in_the_log() {
        let id = Id::new("6f9619ff-8b86-4d01-b42d-00cf4fc964ff");
        assert_eq!(postcard::to_stdvec(&id).unwrap().len(), 17);
    }
}
