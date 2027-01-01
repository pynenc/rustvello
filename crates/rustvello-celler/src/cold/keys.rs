//! The keys of the sections of a file of finished runs.
//!
//! A key is a prefix (what the list is about), what orders the list, and the id
//! of the run at its end. Numbers are written so that bytes are in their order.
//!
//! The time in a key is the one that the index of the live rows has, from the same
//! row: a run keeps its place in a list when it moves into a file.

use xxhash_rust::xxh3::xxh3_128;

use crate::id::{Id, Sym};
use crate::rows::St;

/// Numbers of the sections. Part of the format.
pub(crate) mod section {
    /// Number of the run -> its rows.
    pub(crate) const RUNS: u8 = 1;
    /// Id -> [`super::Known`]. With a filter.
    pub(crate) const IDS: u8 = 2;
    // The lists: key -> number of the run. Where "row" stands, also the number of its
    // shape and the row. "Submitted" is a time.
    /// Task, status, submitted, id.
    pub(crate) const TASKS: u8 = 3;
    /// Call of the status, submitted, id.
    pub(crate) const CALLS: u8 = 4;
    /// Workflow, submitted, id; with the workflow's own first run.
    pub(crate) const FLOWS: u8 = 5;
    /// Parent, submitted, id.
    pub(crate) const PARENTS: u8 = 6;
    /// Worker, submitted, id.
    pub(crate) const WORKERS: u8 = 7;
    /// Time, number of the entry, id -> row.
    pub(crate) const HISTORY: u8 = 8;
    /// Type of the workflow, when it began, id -> row.
    pub(crate) const TYPES: u8 = 9;
    /// Begin of the retention, id.
    pub(crate) const PURGES: u8 = 10;
    /// Call, submitted, id: only of runs whose status names another call.
    pub(crate) const USES: u8 = 11;
    /// Section and prefix of what the file has. Only for its filter, so that a
    /// list does not read files that have nothing for it.
    pub(crate) const HAS: u8 = 12;
    /// Worker, when it began to run it, number of the entry, id -> row.
    pub(crate) const ATTEMPTS: u8 = 13;

    /// Whether a row stands in the values of a list.
    pub(crate) fn has_rows(section: u8) -> bool {
        matches!(section, HISTORY | TYPES | ATTEMPTS)
    }
}

/// What the short entry of a run says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Known {
    pub(crate) n: u32,
    pub(crate) task: Sym,
    pub(crate) status: St,
    pub(crate) kind: Option<Sym>,
}

pub(crate) fn write_known(known: &Known) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(13);
    bytes.extend_from_slice(&known.n.to_be_bytes());
    bytes.extend_from_slice(&known.task.0.to_be_bytes());
    bytes.push(known.status.0);
    if let Some(kind) = known.kind {
        bytes.extend_from_slice(&kind.0.to_be_bytes());
    }
    bytes
}

pub(crate) fn read_known(bytes: &[u8]) -> Option<Known> {
    let (n, rest) = bytes.split_first_chunk()?;
    let (task, rest) = rest.split_first_chunk()?;
    let (status, rest) = rest.split_first()?;
    let kind = match rest {
        [] => None,
        rest => Some(Sym(number(rest)?)),
    };
    Some(Known {
        n: u32::from_be_bytes(*n),
        task: Sym(u32::from_be_bytes(*task)),
        status: St(*status),
        kind,
    })
}

/// The number at the beginning of a key or a value.
pub(crate) fn number(bytes: &[u8]) -> Option<u32> {
    Some(u32::from_be_bytes(*bytes.first_chunk()?))
}

pub(crate) fn time(time: i64) -> [u8; 8] {
    ((time as u64) ^ (1 << 63)).to_be_bytes()
}

pub(crate) fn put_time(key: &mut Vec<u8>, at: i64) {
    key.extend_from_slice(&time(at));
}

pub(crate) fn take_time(bytes: &[u8]) -> Option<(i64, &[u8])> {
    let (time, rest) = bytes.split_first_chunk()?;
    Some(((u64::from_be_bytes(*time) ^ (1 << 63)) as i64, rest))
}

/// Where something long stands in a key.
pub(crate) fn short_text(id: &Id) -> [u8; 16] {
    id.with_text(|text| xxh3_128(text.as_bytes())).to_be_bytes()
}

pub(crate) fn put_id(uuids: bool, key: &mut Vec<u8>, id: &Id) {
    match id {
        Id::Uuid(bytes) if uuids => key.extend_from_slice(bytes),
        id => id.with_text(|text| key.extend_from_slice(text.as_bytes())),
    }
}

pub(crate) fn take_id(uuids: bool, bytes: &[u8]) -> Option<Id> {
    if uuids {
        return Some(Id::Uuid(bytes.try_into().ok()?));
    }
    Some(Id::new(std::str::from_utf8(bytes).ok()?))
}

/// The key of an id; `None` when a file with only uuids cannot have it.
pub(crate) fn whole_id(uuids: bool, id: &Id) -> Option<Vec<u8>> {
    if uuids && matches!(id, Id::Text(_)) {
        return None;
    }
    let mut key = Vec::with_capacity(36);
    put_id(uuids, &mut key, id);
    Some(key)
}

pub(crate) fn has_id(key: &[u8]) -> Vec<u8> {
    has(section::IDS, key)
}

pub(crate) fn has(section: u8, prefix: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + prefix.len());
    key.push(section);
    key.extend_from_slice(prefix);
    key
}

/// The first key behind `prefix` and `id`, for an end or a beginning of a list.
pub(crate) fn after(uuids: bool, prefix: &[u8], id: &Id) -> Vec<u8> {
    bound(uuids, prefix, id, true)
}

/// The first key that is not before `prefix` and `id`.
pub(crate) fn from(uuids: bool, prefix: &[u8], id: &Id) -> Vec<u8> {
    bound(uuids, prefix, id, false)
}

fn bound(uuids: bool, prefix: &[u8], id: &Id, behind: bool) -> Vec<u8> {
    let mut key = prefix.to_vec();
    match id {
        Id::Text(text) if uuids => match next_uuid(text) {
            Some(uuid) => key.extend_from_slice(&uuid),
            None => key.extend_from_slice(&[0xff; 17]),
        },
        id => {
            put_id(uuids, &mut key, id);
            if behind {
                key.push(0);
            }
        }
    }
    key
}

/// The smallest uuid whose text is greater than a text that is no uuid.
fn next_uuid(text: &str) -> Option<[u8; 16]> {
    let greater = |n: u128| Id::Uuid(n.to_be_bytes()).with_text(|uuid| uuid > text);
    if !greater(u128::MAX) {
        return None;
    }
    let (mut low, mut high) = (0, u128::MAX);
    while low < high {
        let middle = low + (high - low) / 2;
        if greater(middle) {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    Some(low.to_be_bytes())
}

/// The first key behind all keys with this prefix; empty: there is none.
pub(crate) fn end_of(prefix: &[u8]) -> Vec<u8> {
    let mut key = prefix.to_vec();
    while let Some(last) = key.pop() {
        if last < 0xff {
            key.push(last + 1);
            break;
        }
    }
    key
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_in_the_order_of_their_bytes() {
        let times = [i64::MIN, -5, -1, 0, 1, 300, i64::MAX];
        let keys: Vec<Vec<u8>> = times
            .iter()
            .map(|time| {
                let mut key = Vec::new();
                put_time(&mut key, *time);
                assert_eq!(take_time(&key), Some((*time, &[][..])));
                key
            })
            .collect();
        assert!(keys.is_sorted());
    }

    #[test]
    fn a_text_finds_its_place_among_uuids() {
        let uuids: Vec<Id> = {
            let mut ids: Vec<Id> = (0..200)
                .map(|_| Id::Uuid(uuid::Uuid::new_v4().into_bytes()))
                .collect();
            ids.sort();
            ids
        };
        for text in ["", "5", "8f-", "run-1", "zz", "0", "a4c5f7"] {
            let text = Id::new(text);
            let key = after(true, b"p", &text);
            for uuid in &uuids {
                let mut of_uuid = b"p".to_vec();
                put_id(true, &mut of_uuid, uuid);
                assert_eq!(of_uuid >= key, *uuid > text, "{uuid} and {text}");
            }
        }
    }

    #[test]
    fn a_prefix_ends_before_the_next_one() {
        assert_eq!(end_of(&[1, 2]), [1, 3]);
        assert_eq!(end_of(&[1, 0xff, 0xff]), [2]);
        assert!(end_of(&[0xff]).is_empty());
    }

    #[test]
    fn a_short_entry_comes_back_as_it_was() {
        for kind in [None, Some(Sym(70_000))] {
            let known = Known {
                n: 9,
                task: Sym(3),
                status: St(11),
                kind,
            };
            assert_eq!(read_known(&write_known(&known)), Some(known));
        }
        assert_eq!(read_known(&[1, 2, 3]), None);
    }
}
