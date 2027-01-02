//! Read everything of a store again and compare it with what it says of itself.

use rustvello_celler_log::folder::Kind;
use rustvello_celler_log::{End, Frame};
use rustvello_core::error::RustvelloResult;
use serde::Serialize;

use super::stopped::Stopped;
use crate::body::{Body, Files};
use crate::cold::ColdView;
use crate::keeper::load::{prove, snapshot_blocks, snapshots};
use crate::rows::store::{hex, Stored};
use crate::rows::{row_bodies, FORMAT};
use crate::state::{State, STORE_APP};

/// More faults than this are only counted.
const SHOWN: usize = 200;

/// One thing that is not as it was written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Fault {
    /// A file, a position or an app.
    pub place: String,
    pub what: String,
}

/// What was read, and what was wrong with it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Checked {
    pub store: Option<String>,
    pub format: u32,
    pub epoch: u64,
    /// The first and the last position in the log, and the last accepted one.
    pub first: u64,
    pub end: u64,
    pub accepted: u64,
    /// The state hash at the end, worked out from the rows.
    pub state: String,
    /// The last frame was cut while it was written, as a stopped process leaves
    /// it behind. No fault: nobody got an answer for it.
    pub cut_end: bool,
    pub files: u64,
    pub bytes: u64,
    pub frames: u64,
    pub snapshots: u64,
    pub apps: u64,
    pub rows: u64,
    /// Finished runs that are only in files.
    pub finished_runs: u64,
    pub texts: u64,
    pub payloads: u64,
    pub faults: Vec<Fault>,
    /// Faults that are not in the list, because it is full.
    pub more_faults: u64,
}

impl Checked {
    pub fn is_whole(&self) -> bool {
        self.faults.is_empty()
    }

    fn fault(&mut self, place: impl Into<String>, what: impl ToString) {
        if self.faults.len() >= SHOWN {
            self.more_faults += 1;
            return;
        }
        self.faults.push(Fault {
            place: place.into(),
            what: what.to_string(),
        });
    }

    /// Count a row and look at every text it names.
    fn row(&mut self, app: u32, table: u8, bytes: &[u8], files: &dyn Files) {
        self.rows += 1;
        let mut lost = Vec::new();
        let read = row_bodies(table, bytes, &mut |body| {
            if let Body::There(at) = body {
                self.texts += 1;
                lost.extend(files.there(at).err());
            }
        });
        for error in lost {
            self.fault(format!("app {app}"), error);
        }
        if let Err(error) = read {
            self.fault(format!("app {app}"), error);
        }
    }
}

/// Check every file, the chain of the log, the state that follows from it, its
/// indexes, and every text and file that a row names.
pub fn verify(stopped: &Stopped) -> Checked {
    let reader = stopped.reader();
    let facts = reader.facts();
    let mut checked = Checked {
        store: facts.store.map(|store| hex(&store)),
        format: facts.format,
        epoch: facts.epoch,
        first: reader.first(),
        end: reader.end().position,
        accepted: facts.accepted,
        cut_end: stopped.opened().cut_end,
        ..Checked::default()
    };
    files(stopped, &mut checked);
    if checked.end < facts.accepted {
        let what = format!(
            "it ends at position {}, and position {} was accepted",
            checked.end, facts.accepted
        );
        checked.fault("the log", what);
    }
    for (named, _) in snapshots(reader) {
        checked.snapshots += 1;
        if let Err(error) = prove(reader, &named.name) {
            checked.fault(format!("snapshot {}", named.name), error);
        }
    }
    if let Some(state) = replay(stopped, &mut checked) {
        checked.format = state.format();
        rows(stopped, &state, &mut checked);
    }
    checked
}

/// Every file against its checksums.
fn files(stopped: &Stopped, checked: &mut Checked) {
    for (number, position) in &stopped.opened().damage {
        checked.fault(
            format!("log file {number}"),
            format!("its frames are lost from position {position} on"),
        );
    }
    let mut last = None;
    loop {
        match stopped.reader().scrub(last.take()) {
            Ok(Some(file)) => {
                checked.files += 1;
                checked.bytes += file.bytes;
                if let Some(damage) = file.damage {
                    checked.fault(file.file.clone(), damage);
                }
                last = Some(file.file);
            }
            Ok(None) => return,
            Err(error) => {
                checked.fault("the folder", error);
                return;
            }
        }
    }
}

#[derive(Default)]
struct Replay {
    state: State,
    end: End,
    /// While a snapshot was written its rows are a mix of two moments: the hash
    /// is right from its end on.
    right_from: u64,
    epoch: u64,
    accepted: u64,
    wall: i64,
    store: i64,
}

impl Replay {
    /// From an empty store, or from the oldest snapshot. `None`: there is none.
    fn new(stopped: &Stopped) -> RustvelloResult<Option<Self>> {
        let reader = stopped.reader();
        if reader.first() <= 1 {
            return Ok(Some(Self::default()));
        }
        let Some((named, note)) = snapshots(reader).into_iter().next() else {
            return Ok(None);
        };
        let mut state = State::default();
        for block in snapshot_blocks(reader, &named) {
            state.apply(&block?)?;
        }
        Ok(Some(Self {
            state,
            end: note.begin,
            right_from: note.end.position,
            ..Self::default()
        }))
    }

    /// `Err`: what is wrong with this frame after the ones before it.
    fn step(&mut self, frame: &Frame, store: Option<[u8; 16]>) -> Result<(), String> {
        let head = &frame.head;
        if (head.position, head.prev) != (self.end.position + 1, self.end.hash) {
            return Err("it does not follow the frame before it".into());
        }
        if store.is_some_and(|store| store != head.store) {
            return Err("it belongs to another store".into());
        }
        if head.epoch < self.epoch {
            return Err(format!(
                "its epoch {} is older than epoch {} before it",
                head.epoch, self.epoch
            ));
        }
        if head.accepted < self.accepted || head.accepted >= head.position {
            return Err(format!(
                "it says that position {} is accepted, the one before it said {}",
                head.accepted, self.accepted
            ));
        }
        if head.wall_time < self.wall || head.store_time < self.store {
            return Err("its time is before the time of the frame before it".into());
        }
        if head.format > FORMAT {
            return Err(format!(
                "it has format {}, newer than this program",
                head.format
            ));
        }
        self.state
            .apply(&frame.changes)
            .map_err(|error| error.to_string())?;
        self.end = frame.end();
        (self.epoch, self.accepted) = (head.epoch, head.accepted);
        (self.wall, self.store) = (head.wall_time, head.store_time);
        if head.position >= self.right_from && self.state.hash() != head.state {
            return Err(format!(
                "HASH DIFFERENCE: it states {}, the rows give {}",
                hex(&head.state),
                hex(&self.state.hash())
            ));
        }
        Ok(())
    }
}

/// The first frame that is not right.
pub(super) struct Broken {
    pub(super) position: u64,
    pub(super) what: String,
}

/// Apply the log frame by frame, from its beginning or the oldest snapshot.
pub(super) fn walk(stopped: &Stopped, mut frame_read: impl FnMut()) -> Result<State, Broken> {
    let reader = stopped.reader();
    let broken = |position: u64, what: String| Broken { position, what };
    let mut replay = Replay::new(stopped)
        .map_err(|error| broken(reader.first(), error.to_string()))?
        .ok_or_else(|| {
            broken(
                reader.first(),
                "the log begins here and no snapshot is there".into(),
            )
        })?;
    let store = reader.facts().store;
    if replay.end.position < reader.end().position {
        for frame in reader.frames(replay.end.position + 1) {
            let position = replay.end.position + 1;
            frame
                .map_err(|error| error.to_string())
                .and_then(|frame| replay.step(&frame, store))
                .map_err(|what| broken(position, what))?;
            frame_read();
        }
    }
    Ok(replay.state)
}

/// The state at the end of the log. `None`: it is not known.
fn replay(stopped: &Stopped, checked: &mut Checked) -> Option<State> {
    let state = match walk(stopped, || checked.frames += 1) {
        Ok(state) => state,
        Err(broken) => {
            checked.fault(format!("position {}", broken.position), broken.what);
            return None;
        }
    };
    checked.state = hex(&state.hash());
    if state.recount() != state.hash() {
        checked.fault("the state", "a recount of all rows gives another hash");
    }
    if let Err(what) = state.audit() {
        checked.fault("the indexes", what);
    }
    Some(state)
}

/// Everything that a row names has to be there.
fn rows(stopped: &Stopped, state: &State, checked: &mut Checked) {
    let files: &dyn Files = &**stopped.files();
    for app in state.apps() {
        checked.apps += u64::from(app.no != STORE_APP);
        app.each_row(|table, bytes| checked.row(app.no, table, bytes, files));
        for payload in app.all::<Stored>() {
            checked.payloads += 1;
            let name = hex(&payload.file);
            let place = format!("payload {name}");
            match stopped.reader().file(Kind::Payload, &name) {
                Ok(Some(file)) if file.size == payload.stored_size => {}
                Ok(Some(file)) => checked.fault(
                    place,
                    format!(
                        "it has {} bytes, its row says {}",
                        file.size, payload.stored_size
                    ),
                ),
                Ok(None) => checked.fault(place, "its file is missing"),
                Err(error) => checked.fault(place, error),
            }
        }
        let finished = ColdView::of(app).each_run(files, &mut |run| {
            checked.finished_runs += 1;
            for (table, bytes) in &run.rows {
                checked.row(app.no, *table, bytes, files);
            }
            Ok(())
        });
        if let Err(error) = finished {
            checked.fault(format!("finished runs of app {}", app.no), error);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::made::{flip, Made};

    fn checked(made: &Made) -> Checked {
        verify(&Stopped::open(made.path()).unwrap())
    }

    #[test]
    fn a_whole_store_has_no_faults_and_everything_was_read() {
        let mut made = Made::with_runs(12);
        made.snapshot();
        made.run(13);
        made.payload(&[5; 3000]);
        let checked = checked(&made);
        assert_eq!(checked.faults, []);
        assert_eq!((checked.first, checked.end, checked.accepted), (1, 14, 14));
        assert_eq!((checked.frames, checked.snapshots), (14, 1));
        assert_eq!((checked.apps, checked.payloads), (1, 1));
        assert!(checked.texts >= 13, "{checked:?}");
        assert_eq!(checked.state, hex(&made.engine.state.hash()));
    }

    #[test]
    fn a_flipped_bit_in_a_closed_log_file_is_found() {
        let made = Made::with_runs(20);
        flip(&made.first_log_file());
        assert!(!checked(&made).is_whole());
    }

    #[test]
    fn a_flipped_bit_in_a_payload_is_found_and_named() {
        let mut made = Made::with_runs(1);
        let name = made.payload(&[5; 3000]);
        flip(&made.file(&name));
        let checked = checked(&made);
        assert!(checked.faults[0].place.contains(&name), "{checked:?}");
    }

    #[test]
    fn a_state_hash_that_does_not_follow_from_the_rows_is_found_with_its_position() {
        let mut made = Made::with_runs(3);
        // A frame without changes that states another hash.
        let head = made.head(4, [1; 16]);
        made.append(&Frame::new(head, &[], &[]));
        let checked = checked(&made);
        assert_eq!(checked.faults[0].place, "position 4");
        assert!(checked.faults[0].what.contains("HASH DIFFERENCE"));
    }
}
