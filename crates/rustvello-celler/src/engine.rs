//! The engine: the state, the frame that is being made, and the calls that make it.
//!
//! It has no thread, clock, file or network of its own. The door
//! ([`crate::link::Door`]) decides when it runs and what a frame waits for.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use rustvello_core::error::RustvelloError;

use crate::body::Files;
use crate::call::{Job, Kind};
use crate::state::State;
use crate::tx::{Draft, Drafted, Rows, Signals, Times, Tx};

pub struct Engine {
    pub state: State,
    pub files: Arc<dyn Files>,
    draft: Draft,
    signals: Signals,
    times: Times,
    broken: bool,
    waits_for: u64,
    /// What the rows in memory may take, bytes. Rows of work that is over have shares of it
    /// (calls/shares.rs).
    pub rows_budget: u64,
}

/// When nobody says how much memory there is for the rows.
const BUDGET: u64 = 4 << 30;

impl Engine {
    pub fn new(state: State, files: Arc<dyn Files>) -> Self {
        Self {
            state,
            files,
            draft: Draft::default(),
            signals: Signals::default(),
            times: Times::default(),
            broken: false,
            waits_for: 0,
            rows_budget: BUDGET,
        }
    }

    /// Begin the frame at `position`; `None` when there is no log.
    pub fn begin(&mut self, position: Option<u64>, times: Times) {
        debug_assert!(self.draft.is_empty(), "a frame is still open");
        self.draft.position = position;
        self.times = times;
    }

    pub fn times(&self) -> Times {
        self.times
    }

    /// Whether the open frame changes anything yet.
    pub fn changed(&self) -> bool {
        !self.draft.is_empty()
    }

    /// Taking back a call left another state than before it: stop.
    pub fn broken(&self) -> bool {
        self.broken
    }

    /// Bytes in the frame so far.
    pub fn size(&self) -> usize {
        self.draft.size()
    }

    /// The frame that the answer of the last call waits for: the newest one that is
    /// not accepted yet and changed something the call looked at, or that the call
    /// changes itself (rule 11). 0: none.
    pub fn waits_for(&self) -> u64 {
        self.waits_for
    }

    /// The newest frame that changes something and is not accepted yet; 0: none.
    pub fn newest(&self) -> u64 {
        self.draft.newest()
    }

    /// The frame at `position` is on its way, with these changes.
    pub fn sent(&mut self, position: u64, rows: Rows) {
        self.draft.sent(position, rows);
    }

    /// The frames up to `position` are accepted.
    pub fn accepted(&mut self, position: u64) {
        self.draft.accepted(position);
    }

    /// Run one call. A call that fails or panics leaves nothing behind; its
    /// error is its answer. `Err` is a fault of the engine itself: stop.
    pub fn run(&mut self, job: &mut dyn Job) -> Result<(), RustvelloError> {
        let writes = job.kind() != Kind::Read;
        let app = job.app().map(str::to_owned);
        let mut tx = Tx::new(
            &mut self.state,
            &mut self.draft,
            &mut self.signals,
            &self.files,
            self.times,
            writes,
        );
        let entered = match &app {
            Some(app) => tx.enter(app),
            None => {
                tx.enter_store();
                Ok(())
            }
        };
        let good = match entered {
            Ok(()) => {
                catch_unwind(AssertUnwindSafe(|| job.decide(&mut tx))).unwrap_or_else(|panic| {
                    let why = panic_text(&*panic);
                    job.fail(RustvelloError::Internal {
                        message: format!("the call {} stopped: {why}", job.name()),
                    });
                    false
                })
            }
            Err(error) => {
                job.fail(error);
                false
            }
        };
        if good {
            self.waits_for = tx.keep(job.soft());
            return Ok(());
        }
        // Its changes are gone, but its error may tell what it saw.
        self.waits_for = tx.seen();
        let undone = tx.roll_back();
        self.broken |= undone.is_err();
        undone
    }

    /// Work of the store itself between calls ([`crate::calls::upkeep`]).
    pub fn upkeep<T>(
        &mut self,
        work: impl FnOnce(&mut Tx<'_>) -> Result<T, RustvelloError>,
    ) -> Result<T, RustvelloError> {
        let mut tx = Tx::new(
            &mut self.state,
            &mut self.draft,
            &mut self.signals,
            &self.files,
            self.times,
            true,
        );
        tx.enter_store();
        let done = catch_unwind(AssertUnwindSafe(|| work(&mut tx))).unwrap_or_else(|panic| {
            Err(RustvelloError::Internal {
                message: format!("the store's own work stopped: {}", panic_text(&*panic)),
            })
        });
        if done.is_ok() {
            tx.keep(false);
        } else if let Err(undone) = tx.roll_back() {
            self.broken = true;
            return Err(undone);
        }
        done
    }

    /// The bytes of a body in the frame that is still open.
    pub fn open_body(&self, at: &crate::body::There) -> Option<&[u8]> {
        self.draft.body(at)
    }

    /// The payload files whose last name the open frame took away.
    pub fn unnamed_blobs(&self) -> &[String] {
        &self.signals.unnamed_blobs
    }

    /// End a frame that goes into no log: only what to do next.
    pub fn end_without_log(&mut self) -> Signals {
        self.draft.forget();
        std::mem::take(&mut self.signals)
    }

    /// End the frame: its changes, or `None` when nothing changed, and what to
    /// do once it is accepted.
    pub fn end(&mut self) -> (Option<Drafted>, Signals) {
        let signals = std::mem::take(&mut self.signals);
        let drafted = (!self.draft.is_empty()).then(|| self.draft.take());
        (drafted, signals)
    }
}

fn panic_text(panic: &(dyn std::any::Any + Send)) -> &str {
    panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("no message")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use bytes::Bytes;
    use rustvello_celler_log::seeds;
    use rustvello_core::error::RustvelloResult;
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::body::There;
    use crate::call::{Call, Local, Reply};
    use crate::id::{Id, Sym};
    use crate::rows::{Carry, St, Stat};
    use crate::state::{Changes, Cursor};

    struct NoFiles;
    impl Files for NoFiles {
        fn there(&self, _: &There) -> RustvelloResult<Bytes> {
            Err(RustvelloError::payload_corrupt("no files"))
        }
        fn blob(&self, _: &str) -> RustvelloResult<Option<Bytes>> {
            Ok(None)
        }
        fn has_blob(&self, _: &str) -> bool {
            false
        }
    }

    /// Changes some rows, then ends well, with an error, or with a panic.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct Scribble {
        runs: Vec<(u8, Option<u8>)>,
        end: u8,
    }

    impl Call for Scribble {
        const NAME: &'static str = "Scribble";
        const KIND: Kind = Kind::Write;
        type Answer = ();
        fn run(&self, tx: &mut Tx<'_>) -> RustvelloResult<Reply<()>> {
            for (run, status) in &self.runs {
                let id = Id::new(&format!("run-{run}"));
                tx.blob_unnamed(format!("blob-{run}"));
                tx.cold_unnamed(format!("cold-{run}"));
                match status {
                    Some(status) => {
                        let since = i64::try_from(tx.next_seq()?).unwrap_or(0);
                        tx.put(Stat {
                            id: id.clone(),
                            status: St(1 + status % 14),
                            since,
                            runner: Some(Id::new("w")),
                            task: Sym(u32::from(run % 3)),
                            call: u64::from(run % 5),
                            retries: 0,
                            purge_at: (status % 2 == 0).then_some(since),
                            held: since,
                            start: 0,
                            created: since,
                            args: None,
                        })?;
                        let carry = tx.put_body(&[*run; 100][..])?;
                        tx.put(Carry { run: id, carry })?;
                    }
                    None => {
                        tx.delete::<Stat>(&id)?;
                        tx.delete::<Carry>(&id)?;
                    }
                }
            }
            match self.end {
                0 => Err(RustvelloError::state_backend("no")),
                1 => panic!("a bug"),
                _ => Ok(().into()),
            }
        }
    }

    fn engine() -> Engine {
        Engine::new(State::default(), Arc::new(NoFiles))
    }

    /// Numbers that look random and are the same in every run.
    struct Dice(u64);
    impl Dice {
        fn next(&mut self, below: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(0x5851_f42d_4c95_7f2d)
                .wrapping_add(0x1405_7b7e_f767_814f);
            (self.0 >> 33) % below
        }
        fn scribble(&mut self, end: u8) -> Scribble {
            let runs = (0..=self.next(6))
                .map(|_| {
                    let status = (self.next(4) > 0).then(|| self.next(200) as u8);
                    (self.next(20) as u8, status)
                })
                .collect();
            Scribble { runs, end }
        }
    }

    fn run(engine: &mut Engine, call: Scribble) {
        let (mut job, _answer) = Local::new(Some(Arc::from("app")), call);
        engine.run(&mut *job).unwrap();
        job.finish();
    }

    #[test]
    fn a_failed_call_leaves_nothing_behind() {
        let mut dice = Dice(7);
        let mut engine = engine();
        engine.begin(Some(1), Times::default());
        for _ in 0..50 {
            run(&mut engine, dice.scribble(2));
            let (hash, size) = (engine.state.hash(), engine.size());
            let signals = format!("{:?}", engine.signals);
            let quiet = std::panic::take_hook();
            std::panic::set_hook(Box::new(|_| {}));
            for end in [0, 1] {
                run(&mut engine, dice.scribble(end));
            }
            std::panic::set_hook(quiet);
            assert_eq!((engine.state.hash(), engine.size()), (hash, size));
            assert_eq!(format!("{:?}", engine.signals), signals);
            assert_eq!(engine.state.recount(), hash);
            engine.state.audit().unwrap();
        }
    }

    #[test]
    fn a_copy_that_applies_the_frames_is_equal_and_knows_the_hash_before() {
        let mut dice = Dice(11);
        let mut engine = engine();
        let mut copy = State::default();
        for position in 1..200 {
            engine.begin(Some(position), Times::default());
            for _ in 0..dice.next(5) {
                run(&mut engine, dice.scribble(2));
            }
            let Some(frame) = engine.end().0 else {
                continue;
            };
            assert_eq!(
                copy.hash_after(&frame.changes).unwrap(),
                engine.state.hash()
            );
            copy.apply(&frame.changes).unwrap();
            assert_eq!(copy.hash(), engine.state.hash());
        }
        copy.audit().unwrap();
        assert_eq!(copy.recount(), engine.state.hash());
    }

    #[test]
    fn a_frame_holds_each_row_once() {
        let mut engine = engine();
        engine.begin(Some(1), Times::default());
        for status in 0..10 {
            let runs = vec![(1, Some(status)), (2, Some(status))];
            run(&mut engine, Scribble { runs, end: 2 });
        }
        let frame = engine.end().0.unwrap();
        let mut rows: BTreeMap<u8, usize> = BTreeMap::new();
        for change in Changes(&frame.changes) {
            *rows.entry(change.unwrap().table).or_default() += 1;
        }
        // The app, the counters of the store and of the app, two status rows, two carries.
        assert_eq!(rows.values().sum::<usize>(), 7, "{rows:?}");
    }

    #[test]
    fn an_app_without_rows_can_be_used_after_a_start() {
        let mut first = engine();
        first.begin(Some(1), Times::default());
        run(
            &mut first,
            Scribble {
                runs: vec![(1, None)],
                end: 2,
            },
        );
        let mut second = engine();
        second.state.apply(&first.end().0.unwrap().changes).unwrap();
        second.begin(Some(2), Times::default());
        run(
            &mut second,
            Scribble {
                runs: vec![(1, Some(3))],
                end: 2,
            },
        );
        assert_eq!(second.state.app_no("app"), Some(1));
        assert_eq!(second.state.recount(), second.state.hash());
    }

    #[test]
    fn the_number_of_a_dropped_app_is_not_used_again() {
        let mut engine = engine();
        engine.begin(Some(1), Times::default());
        run(
            &mut engine,
            Scribble {
                runs: vec![],
                end: 2,
            },
        );
        engine
            .upkeep(|tx| tx.delete::<crate::rows::AppName>(&1))
            .unwrap();
        run(
            &mut engine,
            Scribble {
                runs: vec![],
                end: 2,
            },
        );
        assert_eq!(engine.state.app_no("app"), Some(2));
    }

    /// Rule 22: a snapshot written in slices while rows change, and then the log
    /// from where its writing began, give the state at the end.
    #[test]
    fn a_snapshot_taken_during_changes_is_repaired_by_the_log() {
        seeds::play(&seeds::and_new(0..30), |seed| {
            let mut dice = Dice(seed);
            let mut engine = engine();
            let mut position = 0;
            let mut frames = Vec::new();
            let mut step = |engine: &mut Engine, dice: &mut Dice, frames: &mut Vec<Vec<u8>>| {
                position += 1;
                engine.begin(Some(position), Times::default());
                run(engine, dice.scribble(2));
                frames.extend(engine.end().0.map(|frame| frame.changes));
            };
            for _ in 0..40 {
                step(&mut engine, &mut dice, &mut frames);
            }
            frames.clear();
            let mut snapshot = Vec::new();
            let mut cursor = Some(Cursor::default());
            while let Some(at) = cursor {
                cursor = engine.state.slice(at, 300, &mut snapshot).unwrap();
                step(&mut engine, &mut dice, &mut frames);
            }
            let mut loaded = State::default();
            loaded.apply(&snapshot).unwrap();
            for frame in &frames {
                loaded.apply(frame).unwrap();
            }
            assert_eq!(loaded.hash(), engine.state.hash(), "seed {seed}");
            loaded.audit().unwrap();
        });
    }

    #[test]
    fn a_read_cannot_change_anything() {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        struct Sly;
        impl Call for Sly {
            const NAME: &'static str = "Sly";
            const KIND: Kind = Kind::Read;
            type Answer = u64;
            fn run(&self, tx: &mut Tx<'_>) -> RustvelloResult<Reply<u64>> {
                tx.next_seq().map(Into::into)
            }
        }
        let mut engine = engine();
        engine.begin(None, Times::default());
        let (mut job, answer) = Local::new(Some(Arc::from("app")), Sly);
        engine.run(&mut *job).unwrap();
        job.finish();
        assert!(answer.blocking_recv().unwrap().is_err());
    }

    /// Rule 13: a copy answers reads too. One with the name of an app that nobody
    /// ever used would make its state another one than the writer's.
    #[test]
    fn a_read_does_not_make_an_app() {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        struct Look;
        impl Call for Look {
            const NAME: &'static str = "Look";
            const KIND: Kind = Kind::Read;
            type Answer = usize;
            fn run(&self, tx: &mut Tx<'_>) -> RustvelloResult<Reply<usize>> {
                Ok(tx.app().len::<Stat>().into())
            }
        }
        let mut engine = engine();
        engine.begin(Some(1), Times::default());
        run(
            &mut engine,
            Scribble {
                runs: vec![(1, Some(1))],
                end: 2,
            },
        );
        let hash = engine.state.hash();
        for (app, runs) in [("ap", 0), ("app", 1)] {
            let (mut job, answer) = Local::new(Some(Arc::from(app)), Look);
            engine.run(&mut *job).unwrap();
            job.finish();
            let answer = answer.blocking_recv().unwrap().unwrap();
            assert!(matches!(answer, Reply::Now(n) if n == runs), "{app}");
        }
        assert_eq!(engine.state.app_no("ap"), None);
        assert_eq!(engine.state.hash(), hash);
        assert_eq!(engine.state.apps().count(), 2);
    }

    /// Rule 13: when an index stops in the middle of a change, nobody can take the
    /// change back, and the store has to know it.
    #[test]
    #[cfg(debug_assertions)]
    fn a_change_that_stopped_halfway_stops_the_store() {
        use crate::rows::store::{mark, Suspect};
        let mut engine = engine();
        engine.begin(Some(1), Times::default());
        let suspect = Suspect {
            mark: mark("a"),
            call: "Call".into(),
            app: None,
            failed: 2,
            alone: 0,
            why: "".into(),
            at: 0,
        };
        engine.upkeep(|tx| tx.put(suspect)).unwrap();
        // An index that is wrong by one: counting down from zero is a panic.
        engine.state.app_mut(0).index.store.set_aside = 0;
        let quiet = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let done = engine.upkeep(|tx| tx.delete::<Suspect>(&mark("a")));
        std::panic::set_hook(quiet);
        assert!(done.is_err() && engine.broken());
    }

    #[test]
    fn a_cut_or_newer_list_of_changes_is_an_error_not_a_guess() {
        let mut engine = engine();
        engine.begin(Some(1), Times::default());
        run(&mut engine, Dice(3).scribble(2));
        let changes = engine.end().0.unwrap().changes;
        let whole = Changes(&changes).count();
        for cut in 1..changes.len() {
            let good = Changes(&changes[..cut]).filter(Result::is_ok).count();
            let bad = Changes(&changes[..cut]).filter(Result::is_err).count();
            assert!(good < whole && bad <= 1);
        }
        assert!(State::default().apply(&[2, 255, 0]).is_err());
    }
}
