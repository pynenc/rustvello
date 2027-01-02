//! Go back to a position: a new folder with everything up to there. It is a store of
//! its own, with an id of its own: programs and keepers of the old store do not take one
//! for the other.

use std::path::Path;

use chrono::DateTime;
use rustvello_celler_log::disk::RealDisk;
use rustvello_celler_log::folder::{Facts, Kind, Named, NewFile, SnapshotNote};
use rustvello_celler_log::{Folder, Frame, Head, LogError, LogResult, Options, Reader};
use rustvello_core::error::RustvelloResult;
use serde::Serialize;
use xxhash_rust::xxh3::Xxh3;

use super::stopped::Stopped;
use super::verify::{verify, Fault};
use super::{refused, unwritten, when};
use crate::cold::ColdView;
use crate::keeper::files::from_log;
use crate::keeper::load::snapshots;
use crate::rows::store::hex;
use crate::state::State;

/// Files are copied in pieces of this size.
const PIECE: u64 = 4 << 20;
/// Bytes of frames between two syncs.
const SYNC_AFTER: usize = 64 << 20;
/// Says to people which store a restored one was made from.
const ORIGIN: &str = "restored-from.txt";

/// What the new folder has.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Restored {
    /// The id of the new store, and of the one that it was made from.
    pub store: String,
    pub was: String,
    pub position: u64,
    /// The positions that are only in the old folder.
    pub left_out: Option<(u64, u64)>,
    pub frames: u64,
    pub files: u64,
    /// What is not whole in the new folder: it was not in the old one either.
    pub faults: Vec<Fault>,
}

/// The last position that the store had at this time, written like
/// `2026-12-31T18:30:00Z`.
pub fn position_at(old: &Stopped, at: &str) -> RustvelloResult<u64> {
    let time = DateTime::parse_from_rfc3339(at)
        .map_err(|_| {
            refused(format!(
                "{at:?} is no time: write it like 2026-12-31T18:30:00Z"
            ))
        })?
        .timestamp_micros();
    let reader = old.reader();
    // The log is only read from the last snapshot before that time on.
    let mut notes = snapshots(reader).into_iter().rev().map(|(_, note)| note);
    let known = notes.find(|note| note.wall_time <= time);
    let mut last = known.map(|note| note.end.position);
    let mut begins = None;
    let from = last.map_or(0, |last| last + 1).max(reader.first());
    for frame in reader.frames(from) {
        let head = frame.map_err(from_log)?.head;
        if head.wall_time > time {
            begins = Some(head.wall_time);
            break;
        }
        last = Some(head.position);
    }
    last.ok_or_else(|| {
        let begins = begins.map_or_else(
            || "the log is empty".to_owned(),
            |begins| format!("the log begins at {}", when(begins)),
        );
        refused(format!("nothing is kept of the time before {at}: {begins}"))
    })
}

/// Make the folder `new` with the store as it was after the frame at
/// `position`. The old folder stays as it is. The new one has to be empty or
/// not there yet.
pub fn restore(old: &Stopped, position: u64, new: &Path) -> RustvelloResult<Restored> {
    let store = *uuid::Uuid::new_v4().as_bytes();
    let (frames, files) = copy_to(old, position, new, Some(store))?;
    let was = hex(&old.reader().facts().store.unwrap_or_default());
    let text = format!("store {was}, position {position}\n");
    std::fs::write(new.join(ORIGIN), text).map_err(|error| unwritten(&error))?;
    let end = old.reader().end().position;
    Ok(Restored {
        store: hex(&store),
        was,
        position,
        left_out: (position < end).then_some((position + 1, end)),
        frames,
        files,
        faults: verify(&Stopped::open(new)?).faults,
    })
}

/// Nothing is ever written over what is there.
pub(super) fn is_free(new: &Path) -> RustvelloResult<()> {
    let has_files = || {
        new.read_dir()
            .map_or(true, |mut files| files.next().is_some())
    };
    if new.exists() && has_files() {
        return Err(refused(format!("{} is not an empty folder", new.display())));
    }
    Ok(())
}

/// Whether a folder that was made beside `new` can take its place at the end. To be asked
/// before the work of filling it.
pub(super) fn can_move_to(new: &Path) -> RustvelloResult<()> {
    let inside = || new.join("tasks.celler").display().to_string();
    if new.is_symlink() {
        return Err(refused(format!(
            "{} is a link: name the folder behind it, or a new one inside, like {}",
            new.display(),
            inside()
        )));
    }
    #[cfg(unix)]
    if let Ok(there) = std::fs::metadata(new) {
        use std::os::unix::fs::MetadataExt;
        let parent = new
            .join("..")
            .metadata()
            .map_err(|error| unwritten(&error))?;
        if there.dev() != parent.dev() {
            return Err(refused(format!(
                "{} is a disk of its own, and the store is made beside its place: name a new \
                 folder inside, like {}",
                new.display(),
                inside()
            )));
        }
    }
    Ok(())
}

/// Copy everything up to `position` into the folder `new`, as the same store or as
/// another one with the id `store`. How many frames and files it has.
pub(super) fn copy_to(
    old: &Stopped,
    position: u64,
    new: &Path,
    store: Option<[u8; 16]>,
) -> RustvelloResult<(u64, u64)> {
    let reader = old.reader();
    let end = reader.end().position;
    if position == 0 || position > end {
        return Err(refused(format!(
            "the log has positions {} to {end}, not {position}",
            reader.first()
        )));
    }
    let loaded = old.load(Some(position))?;
    is_free(new)?;
    let (mut folder, _) =
        Folder::open(RealDisk::new(), new, same_size(reader)).map_err(from_log)?;
    let old_facts = reader.facts();
    let accepted = old_facts.accepted.min(position);
    let facts = Facts {
        store: store.or(old_facts.store),
        accepted: 0,
        grounds: Vec::new(),
        ..old_facts
    };
    folder.set_facts(facts.clone()).map_err(from_log)?;
    let frames = copy_frames(reader, &mut folder, position, store).map_err(from_log)?;
    let files = copy_files(reader, &mut folder, &loaded.state, position).map_err(from_log)?;
    let facts = Facts { accepted, ..facts };
    folder.set_facts(facts).map_err(from_log)?;
    Ok((frames, files))
}

/// Log files as large as those of this store.
pub(super) fn same_size(reader: &Reader) -> Options {
    let sizes = reader.log_files().into_iter().map(|file| file.size);
    sizes
        .max()
        .map_or_else(Options::default, |log_file_bytes| Options {
            log_file_bytes,
        })
}

fn copy_frames(
    from: &Reader,
    to: &mut Folder,
    last: u64,
    store: Option<[u8; 16]>,
) -> LogResult<u64> {
    let first = from.first();
    if first > 1 {
        let before = from
            .end_at(first - 1)?
            .ok_or_else(|| LogError::NotFound(format!("the end of the frame {}", first - 1)))?;
        to.start_after(before)?;
    }
    if last < first {
        return Ok(0);
    }
    let mut unsynced = 0;
    let mut frames = 0;
    for frame in from.frames(first) {
        let frame = frame?;
        if frame.head.position > last {
            break;
        }
        let frame = match store {
            Some(store) => of_store(&frame, store, to.end().hash),
            None => frame,
        };
        to.append(&frame)?;
        frames += 1;
        unsynced += frame.bytes().len();
        if unsynced >= SYNC_AFTER {
            to.sync()?;
            unsynced = 0;
        }
    }
    to.sync()?;
    Ok(frames)
}

/// The same frame in the log of another store. Its texts stay where rows look for them.
fn of_store(frame: &Frame, store: [u8; 16], prev: [u8; 16]) -> Frame {
    let head = Head {
        store,
        prev,
        ..frame.head
    };
    Frame::new(head, &frame.changes, &frame.bodies)
}

/// The note of a snapshot with the hashes that the frames have in this log.
fn note_in(log: &Reader, note: &[u8]) -> LogResult<Vec<u8>> {
    let Some(mut known) = SnapshotNote::from_bytes(note) else {
        return Ok(note.to_vec());
    };
    for end in [&mut known.begin, &mut known.end, &mut known.texts] {
        // One from before this log is nowhere to look up.
        if let Some(there) = log.end_at(end.position)? {
            *end = there;
        }
    }
    let mut bytes = known.to_bytes();
    bytes.extend_from_slice(&note[SnapshotNote::BYTES..]);
    Ok(bytes)
}

/// The snapshots that are finished by then, and the files that rows name.
fn copy_files(from: &Reader, to: &mut Folder, state: &State, last: u64) -> LogResult<u64> {
    let mut wanted: Vec<Named> = snapshots(from)
        .into_iter()
        .filter(|(_, note)| note.end.position <= last)
        .map(|(named, _)| named)
        .collect();
    for app in state.apps() {
        for name in app.index().store.files.keys() {
            wanted.extend(from.file(Kind::Payload, &hex(name))?);
        }
        for file in ColdView::of(app).files.values() {
            wanted.extend(from.file(Kind::Cold, &file.name)?);
        }
    }
    let mut files = 0;
    for named in wanted {
        if to.reader().file(named.kind, &named.name)?.is_some() {
            continue;
        }
        let mut file = to.new_file()?;
        // A damaged file is left out: the check at the end names it.
        if !copy(from, &named, &mut file).unwrap_or(false) {
            continue;
        }
        let note = match named.kind {
            Kind::Snapshot => note_in(&to.reader(), &named.note)?,
            _ => named.note.clone(),
        };
        to.adopt(file, named.kind, &named.name, note)?;
        if named.proven {
            to.set_proven(named.kind, &named.name)?;
        }
        files += 1;
    }
    Ok(files)
}

/// Copy a named file. `false`: its bytes are not the ones that the list names.
pub(super) fn copy(from: &Reader, named: &Named, to: &mut NewFile) -> LogResult<bool> {
    let whole = read_whole(from, named, |bytes| to.write(bytes))?;
    to.finish()?;
    Ok(whole)
}

/// Read a named file from its beginning to its end and compare its hash.
pub(super) fn read_whole(
    reader: &Reader,
    named: &Named,
    mut with: impl FnMut(&[u8]) -> LogResult<()>,
) -> LogResult<bool> {
    let mut hash = Xxh3::new();
    let mut at = 0;
    while at < named.size {
        let part = (named.size - at).min(PIECE);
        let bytes = reader.read_file(named.kind, &named.name, at, part as usize)?;
        hash.update(&bytes);
        with(&bytes)?;
        at += part;
    }
    Ok(hash.digest128().to_le_bytes() == named.hash)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::made::{times, Made};

    #[test]
    fn a_restored_store_is_the_store_of_that_position() {
        let mut made = Made::with_runs(4);
        let large = made.payload(&[5; 3000]);
        let state = made.engine.state.hash();
        made.run(6);
        made.run(7);
        let new = tempfile::TempDir::new().unwrap();
        let old = Stopped::open(made.path()).unwrap();
        let restored = restore(&old, 5, new.path()).unwrap();
        assert_eq!(restored.faults, []);
        assert_eq!(restored.left_out, Some((6, 7)));
        assert_eq!((restored.frames, restored.files), (5, 1));

        let new = Stopped::open(new.path()).unwrap();
        let loaded = new.load(None).unwrap();
        assert_eq!((loaded.end.position, loaded.state.hash()), (5, state));
        assert!(new.reader().file(Kind::Payload, &large).unwrap().is_some());
        assert_eq!(new.reader().facts().accepted, 5);

        let (old, new) = (old.reader().facts().store, new.reader().facts().store);
        assert_ne!(new, old, "a store of its own");
        assert_eq!(restored.store, hex(&new.unwrap()));
        assert_eq!(restored.was, hex(&old.unwrap()));
    }

    #[test]
    fn a_time_means_the_last_position_before_it() {
        let mut made = Made::with_runs(4);
        made.snapshot();
        made.run(5);
        made.run(6);
        let old = Stopped::open(made.path()).unwrap();
        let at = |position| position_at(&old, &when(times(position).wall)).unwrap();
        // Before the snapshot, at its end, after it, and long after all.
        assert_eq!([at(2), at(4), at(5), at(900)], [2, 4, 5, 6]);
        let between = when(times(2).wall + 1);
        assert_eq!(position_at(&old, &between).unwrap(), 2);
        assert!(position_at(&old, &when(times(0).wall)).is_err());
        assert!(position_at(&old, "yesterday").is_err());
    }

    #[test]
    fn a_log_whose_beginning_is_deleted_is_restored_from_its_snapshot() {
        let mut made = Made::with_runs(20);
        made.snapshot();
        made.run(21);
        made.run(22);
        made.folder.remove_log_before(20).unwrap();
        assert!(made.folder.first() > 1);
        let old = Stopped::open(made.path()).unwrap();
        let new = tempfile::TempDir::new().unwrap();
        restore(&old, 21, new.path()).unwrap();
        let new = Stopped::open(new.path()).unwrap();
        assert_eq!(new.load(None).unwrap().end.position, 21);
        assert_eq!(new.reader().first(), old.reader().first());
        // The rows still name texts of the frames that are gone, in both folders.
        let mut faults = verify(&new).faults;
        faults.retain(|fault| !fault.what.ends_with("is not in the store"));
        assert_eq!(faults, [], "its snapshot is of its own log");

        let other = tempfile::TempDir::new().unwrap();
        assert!(
            restore(&old, 19, other.path()).is_err(),
            "no snapshot is so old"
        );
    }

    #[test]
    fn a_folder_with_files_is_never_written_to() {
        let made = Made::with_runs(2);
        let old = Stopped::open(made.path()).unwrap();
        assert!(restore(&old, 1, made.path()).is_err());
        assert_eq!(made.folder.end().position, 2);
        let new = tempfile::TempDir::new().unwrap();
        assert!(restore(&old, 3, new.path()).is_err());
        assert!(restore(&old, 0, new.path()).is_err());
    }
}
