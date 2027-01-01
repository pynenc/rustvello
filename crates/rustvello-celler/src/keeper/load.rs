//! From files to a state: the start of a store, the proof of a snapshot, and
//! what the offline tools work with.
//!
//! A snapshot file is a row of blocks: length (4 bytes), checksum (8 bytes),
//! and changes as they stand in a frame. Its note says where its writing began,
//! where it ended, and the state hash at the end (rule 22).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use rustvello_celler_log::folder::{Kind, Named, NewFile, SnapshotNote};
use rustvello_celler_log::{End, LogError, LogResult, Reader};
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};

use super::files::from_log;
use crate::body::sum;
use crate::row::row_hash;
use crate::rows::{table_of, FORMAT};
use crate::state::{App, Changes, State};
use crate::tx::Times;

const BLOCK_HEAD: usize = 12;
/// No block is made larger than this by far; a length above it is damage.
const LARGEST_BLOCK: usize = 1 << 30;

/// A state and the frame it stands at.
#[derive(Default)]
pub struct Loaded {
    pub state: State,
    pub end: End,
    /// The times of that frame.
    pub times: Times,
    /// The snapshot that the load began with.
    pub snapshot: Option<SnapshotNote>,
}

/// The state after the frame at `up_to` (`u64::MAX`: after the last one), from
/// the newest proven snapshot before it and the frames after that.
///
/// The hash of the state has to be the one that every replayed frame states, and
/// a recount of all rows has to give it too (rule 13).
pub fn load(reader: &Reader, up_to: u64) -> RustvelloResult<Loaded> {
    let mut loaded = Loaded::default();
    let snapshot = snapshots(reader)
        .into_iter()
        .rev()
        .find(|(named, note)| named.proven && note.end.position <= up_to);
    let mut from = End::default();
    let mut right_from = 0;
    if let Some((named, note)) = snapshot {
        can_read(note.format, "the snapshot")?;
        for block in snapshot_blocks(reader, &named) {
            loaded.state.apply(&block?)?;
        }
        from = note.begin;
        right_from = note.end.position;
        loaded.end = note.begin;
        loaded.times = Times {
            wall: note.wall_time,
            store: note.store_time,
        };
        loaded.snapshot = Some(note);
    } else if reader.first() > 1 {
        return Err(damage(format!(
            "the log begins at position {} and no proven snapshot covers what was before",
            reader.first()
        )));
    }
    if up_to > from.position {
        for frame in reader.frames(from.position + 1) {
            let frame = frame.map_err(from_log)?;
            if frame.head.position > up_to {
                break;
            }
            if (frame.head.position, frame.head.prev) != (loaded.end.position + 1, loaded.end.hash)
            {
                return Err(damage(format!(
                    "the frame at position {} does not follow the one before it",
                    frame.head.position
                )));
            }
            can_read(frame.head.format, "the log")?;
            loaded.state.apply(&frame.changes)?;
            loaded.end = frame.end();
            loaded.times = Times {
                wall: frame.head.wall_time,
                store: frame.head.store_time,
            };
            if loaded.end.position >= right_from && loaded.state.hash() != frame.head.state {
                return Err(hash_difference(format!(
                    "the rows after position {} do not give the state hash that its frame states",
                    loaded.end.position
                )));
            }
        }
    }
    if let Some(note) = &loaded.snapshot {
        if loaded.end.position < note.end.position {
            return Err(damage(format!(
                "the log ends at position {}, before the end of its snapshot at {}",
                loaded.end.position, note.end.position
            )));
        }
        if loaded.end == note.end && loaded.state.hash() != note.state {
            return Err(hash_difference(format!(
                "the snapshot does not give its state hash at position {}",
                note.end.position
            )));
        }
    }
    if up_to != u64::MAX && loaded.end.position < up_to {
        return Err(damage(format!(
            "the log ends at position {}, before {up_to}",
            loaded.end.position
        )));
    }
    if loaded.state.recount() != loaded.state.hash() {
        return Err(hash_difference(format!(
            "a recount of all rows at position {} gives another state hash",
            loaded.end.position
        )));
    }
    Ok(loaded)
}

fn can_read(format: u32, what: &str) -> RustvelloResult<()> {
    if format <= FORMAT {
        return Ok(());
    }
    Err(RustvelloError::Configuration {
        message: format!(
            "CANNOT SERVE: {what} has format {format}, this version reads up to {FORMAT}"
        ),
    })
}

/// Whether the snapshot `name` gives the state hash it states at its end, worked
/// out from the files alone (rule 22). It decodes every row and needs memory
/// only for the rows that changed while the snapshot was written.
pub fn prove(reader: &Reader, name: &str) -> RustvelloResult<()> {
    prove_until(reader, name, &AtomicBool::new(false))
}

pub(crate) fn prove_until(reader: &Reader, name: &str, stop: &AtomicBool) -> RustvelloResult<()> {
    let going_on = || {
        if stop.load(Ordering::Relaxed) {
            return Err(RustvelloError::connection_err("the store is closing"));
        }
        Ok(())
    };
    let named = reader
        .file(Kind::Snapshot, name)
        .map_err(from_log)?
        .ok_or_else(|| from_log(LogError::NotFound(format!("the snapshot {name}"))))?;
    let note = note_of(&named)?;
    let nothing = App::default();

    // What the frames between beginning and end leave of each row they touch.
    let mut changed: HashMap<(u32, u8, Vec<u8>), u128> = HashMap::new();
    let mut end = note.begin;
    if note.end.position > note.begin.position {
        for frame in reader.frames(note.begin.position + 1) {
            going_on()?;
            let frame = frame.map_err(from_log)?;
            if frame.head.prev != end.hash {
                return Err(damage(format!(
                    "the snapshot {name} was begun on another log than this one"
                )));
            }
            for change in Changes(&frame.changes) {
                let change = change?;
                let (key, _) = nothing.before(change.table, change.put, change.bytes)?;
                let hash = if change.put {
                    row_hash(change.app, change.table, change.bytes)
                } else {
                    0
                };
                // One row, whatever the shape in which it was written.
                changed.insert((change.app, table_of(change.table), key), hash);
            }
            end = frame.end();
            if end.position == note.end.position {
                if frame.head.state != note.state {
                    return Err(hash_difference(format!(
                        "the snapshot {name} states another hash than the frame at its end"
                    )));
                }
                break;
            }
        }
    }
    if end != note.end {
        return Err(damage(format!(
            "the log does not reach the end of the snapshot {name}"
        )));
    }

    let mut total = changed
        .values()
        .fold(0_u128, |total, hash| total.wrapping_add(*hash));
    for block in snapshot_blocks(reader, &named) {
        going_on()?;
        for change in Changes(&block?) {
            let change = change?;
            let (key, _) = nothing.before(change.table, change.put, change.bytes)?;
            if !changed.contains_key(&(change.app, table_of(change.table), key)) {
                total = total.wrapping_add(row_hash(change.app, change.table, change.bytes));
            }
        }
    }
    if total.to_le_bytes() != note.state {
        return Err(hash_difference(format!(
            "the snapshot {name} and the frames up to its end give another state hash"
        )));
    }
    Ok(())
}

/// All snapshots with a readable note, oldest first.
pub fn snapshots(reader: &Reader) -> Vec<(Named, SnapshotNote)> {
    let mut found: Vec<(Named, SnapshotNote)> = reader
        .files()
        .into_iter()
        .filter(|named| named.kind == Kind::Snapshot)
        .filter_map(|named| SnapshotNote::from_bytes(&named.note).map(|note| (named, note)))
        .collect();
    found.sort_by_key(|(_, note)| (note.end.position, note.begin.position));
    found
}

fn note_of(named: &Named) -> RustvelloResult<SnapshotNote> {
    SnapshotNote::from_bytes(&named.note)
        .ok_or_else(|| damage(format!("the note of the snapshot {} is cut", named.name)))
}

/// The changes in a snapshot, block by block, each checked.
pub fn snapshot_blocks<'a>(
    reader: &'a Reader,
    named: &'a Named,
) -> impl Iterator<Item = RustvelloResult<Bytes>> + 'a {
    let mut at = 0;
    std::iter::from_fn(move || {
        if at >= named.size {
            return None;
        }
        let block = read_block(reader, named, at);
        match &block {
            Ok(bytes) => at += (BLOCK_HEAD + bytes.len()) as u64,
            Err(_) => at = named.size,
        }
        Some(block)
    })
}

fn read_block(reader: &Reader, named: &Named, at: u64) -> RustvelloResult<Bytes> {
    let cut = || {
        damage(format!(
            "the snapshot {} is not whole at byte {at}",
            named.name
        ))
    };
    let read = |at: u64, length: usize| {
        if at + length as u64 > named.size {
            return Err(cut());
        }
        reader
            .read_file(Kind::Snapshot, &named.name, at, length)
            .map_err(from_log)
    };
    let head = read(at, BLOCK_HEAD)?;
    let (length, check) = head.split_at(4);
    let length = u32::from_le_bytes(length.try_into().map_err(|_| cut())?) as usize;
    let check = u64::from_le_bytes(check.try_into().map_err(|_| cut())?);
    if length == 0 || length > LARGEST_BLOCK {
        return Err(cut());
    }
    let bytes = read(at + BLOCK_HEAD as u64, length)?;
    if sum(&bytes) != check {
        return Err(cut());
    }
    Ok(bytes)
}

pub(crate) fn write_block(file: &mut NewFile, changes: &[u8]) -> LogResult<()> {
    if changes.is_empty() {
        return Ok(());
    }
    let length = u32::try_from(changes.len())
        .map_err(|_| LogError::Refused("a block of a snapshot is too large".into()))?;
    file.write(&length.to_le_bytes())?;
    file.write(&sum(changes).to_le_bytes())?;
    file.write(changes)
}

fn damage(what: String) -> RustvelloError {
    RustvelloError::Infrastructure {
        kind: InfraErrorKind::DataCorruption,
        message: format!(
            "DAMAGE: {what}. `rustvello celler verify` shows what is whole; `repair --from` and \
             `restore --to` mend it"
        ),
        source: None,
    }
}

pub(crate) fn hash_difference(what: String) -> RustvelloError {
    RustvelloError::Infrastructure {
        kind: InfraErrorKind::DataCorruption,
        message: format!(
            "HASH DIFFERENCE: {what}. The store does not go on. Keep a copy of the folder; \
             `rustvello celler bisect` finds the first wrong frame"
        ),
        source: None,
    }
}
