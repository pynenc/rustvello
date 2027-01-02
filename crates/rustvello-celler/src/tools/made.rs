//! A small store on a disk for the tests of the tools.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustvello_celler_log::disk::RealDisk;
use rustvello_celler_log::folder::{Facts, Kind, SnapshotNote};
use rustvello_celler_log::{Folder, Frame, Head, Options};
use rustvello_core::error::RustvelloResult;
use rustvello_proto::payload::Payload;
use rustvello_proto::status::InvocationStatus;
use tempfile::TempDir;

use crate::body::{encode_arguments, encode_payload};
use crate::engine::Engine;
use crate::id::{Id, Sym};
use crate::keeper::files::StoreFiles;
use crate::keeper::load::write_block;
use crate::rows::store::{Digest, Stored};
use crate::rows::{ArgsId, Call, CallKey, NameKind, Outcome, Run, Stat, FORMAT};
use crate::state::{Cursor, State};
use crate::tx::{Times, Tx};

const STORE: [u8; 16] = [7; 16];
/// Longer than what stays in a row, so that it lies in the log.
pub(crate) const RESULT: &str = "\"a result that is too long for its row and lies in the log\"";

pub(crate) struct Made {
    /// Dropped in this order: what has files open goes before their folder.
    pub(crate) folder: Folder,
    pub(crate) engine: Engine,
    place: TempDir,
}

pub(crate) fn times(position: u64) -> Times {
    let at = 1_767_225_600_000_000 + i64::try_from(position).unwrap() * 1_000_000;
    Times {
        wall: at,
        store: at,
    }
}

impl Made {
    pub(crate) fn new() -> Self {
        Self::of_store(STORE)
    }

    pub(crate) fn of_store(store: [u8; 16]) -> Self {
        let place = TempDir::new().unwrap();
        // The smallest log files: a few frames each.
        let options = Options {
            log_file_bytes: 4096,
        };
        let (mut folder, _) = Folder::open(RealDisk::new(), place.path(), options).unwrap();
        folder
            .set_facts(Facts {
                store: Some(store),
                epoch: 1,
                accepted: 0,
                format: FORMAT,
                grounds: Vec::new(),
            })
            .unwrap();
        let files = Arc::new(StoreFiles::new(folder.reader(), 1 << 20));
        Self {
            engine: Engine::new(State::default(), files),
            folder,
            place,
        }
    }

    /// Frame `n` brings the finished run `run-n`.
    pub(crate) fn with_runs(runs: u64) -> Self {
        let mut made = Self::new();
        for n in 1..=runs {
            made.run(n);
        }
        made
    }

    /// Close the store; its folder stays until the answer is dropped.
    pub(crate) fn stop(self) -> TempDir {
        self.place
    }

    pub(crate) fn path(&self) -> &Path {
        self.place.path()
    }

    /// The file on the disk whose name contains `part`.
    pub(crate) fn file(&self, part: &str) -> PathBuf {
        std::fs::read_dir(self.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.file_name().unwrap().to_str().unwrap().contains(part))
            .unwrap()
    }

    /// The oldest log file; it has to be closed.
    pub(crate) fn first_log_file(&self) -> PathBuf {
        let logs = self.folder.log_files();
        assert!(logs[0].last.is_some(), "the log is too short for this test");
        self.path().join(format!("log-{:020}", logs[0].number))
    }

    pub(crate) fn run(&mut self, n: u64) {
        self.frame(|tx| run(tx, n));
    }

    pub(crate) fn frame(&mut self, work: impl FnOnce(&mut Tx<'_>) -> RustvelloResult<()>) {
        let position = self.folder.end().position + 1;
        self.engine.begin(Some(position), times(position));
        self.engine
            .upkeep(|tx| {
                tx.enter("shop")?;
                work(tx)
            })
            .unwrap();
        let state = self.engine.state.hash();
        let drafted = self.engine.end().0.unwrap();
        let frame = Frame::new(
            self.head(position, state),
            &drafted.changes,
            &drafted.bodies,
        );
        self.append(&frame);
    }

    pub(crate) fn head(&self, position: u64, state: [u8; 16]) -> Head {
        Head {
            store: self.folder.facts().store.unwrap(),
            format: FORMAT,
            epoch: 1,
            position,
            prev: self.folder.end().hash,
            accepted: position - 1,
            state,
            store_time: times(position).store,
            wall_time: times(position).wall,
        }
    }

    pub(crate) fn append(&mut self, frame: &Frame) {
        self.folder.append(frame).unwrap();
        self.folder.sync().unwrap();
        let accepted = Facts {
            accepted: frame.head.position,
            ..self.folder.facts().clone()
        };
        self.folder.set_facts(accepted).unwrap();
    }

    /// A proven snapshot of this moment; its name.
    pub(crate) fn snapshot(&mut self) -> String {
        let end = self.folder.end();
        let mut file = self.folder.new_file().unwrap();
        let mut changes = Vec::new();
        let left = self
            .engine
            .state
            .slice(Cursor::default(), usize::MAX / 2, &mut changes)
            .unwrap();
        assert!(left.is_none());
        write_block(&mut file, &changes).unwrap();
        file.finish().unwrap();
        let note = SnapshotNote {
            begin: end,
            end,
            texts: self.folder.reader().before_first(),
            state: self.engine.state.hash(),
            store_time: times(end.position).store,
            wall_time: times(end.position).wall,
            format: FORMAT,
        };
        let name = format!("s{}", end.position);
        self.folder
            .adopt(file, Kind::Snapshot, &name, note.to_bytes())
            .unwrap();
        self.folder.set_proven(Kind::Snapshot, &name).unwrap();
        name
    }

    /// A payload file and the row that names it; the name of the file.
    pub(crate) fn payload(&mut self, bytes: &[u8]) -> String {
        let name = [9_u8; 32];
        let mut file = self.folder.new_file().unwrap();
        file.write(bytes).unwrap();
        file.finish().unwrap();
        let text = crate::rows::store::hex(&name);
        self.folder
            .adopt(file, Kind::Payload, &text, Vec::new())
            .unwrap();
        let size = bytes.len() as u64;
        self.frame(|tx| {
            tx.put(Stored {
                digest: Digest::new("large"),
                size,
                stored_size: size,
                codec: crate::rows::store::Codec::None,
                file: name,
                used: 1,
                holders: 0,
            })
        });
        text
    }
}

/// Change one bit in the middle of what is in the file, not in the gap after a frame.
pub(crate) fn flip(path: &Path) {
    let mut bytes = std::fs::read(path).unwrap();
    let used: Vec<usize> = (0..bytes.len()).filter(|at| bytes[*at] != 0).collect();
    bytes[used[used.len() / 2]] ^= 0x10;
    std::fs::write(path, bytes).unwrap();
}

fn run(tx: &mut Tx<'_>, n: u64) -> RustvelloResult<()> {
    let id = Id::new(&format!("run-{n}"));
    let at = tx.now();
    let task: Sym = tx.sym(NameKind::Task, "python\nshop.pay")?;
    let key = CallKey {
        task,
        args: ArgsId::Text(Arc::from(format!("order-{n}"))),
    };
    let mut arguments = rustvello_proto::call::SerializedArguments::new();
    arguments.insert("order", Payload::inline(n.to_string()));
    let arguments = tx.put_body(&encode_arguments(&arguments))?;
    tx.put(Call {
        key: key.clone(),
        arguments,
    })?;
    tx.put(Stat {
        id: id.clone(),
        status: InvocationStatus::Success.into(),
        since: at,
        runner: Some(Id::new("w-1")),
        task,
        call: key.short(),
        retries: 0,
        purge_at: None,
        held: at,
        start: 1,
        created: at,
        args: None,
    })?;
    tx.put(Run {
        id: id.clone(),
        task,
        call: key,
        status: InvocationStatus::Success.into(),
        created: at,
        updated: at,
        parent: None,
        flow: None,
        traceparent: None,
        tracestate: None,
        submission: None,
    })?;
    let result = tx.put_body(&encode_payload(&Payload::inline(RESULT)))?;
    tx.put(Outcome { run: id, result })
}
