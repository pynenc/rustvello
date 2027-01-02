//! The store's own long work: snapshots, their proof, old files, the nightly
//! recount and index check, reading files again, budgets and the status. And what a
//! keeper does for itself each second, see `care`.
//!
//! What needs the state runs in slices on the state thread, only between two
//! frames. What needs files runs on a thread of its own, one piece at a time.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::mpsc::{sync_channel, Receiver, Sender, SyncSender, TrySendError};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustvello_celler_log::folder::{Kind as FileKind, SnapshotNote};
use rustvello_celler_log::table::TableWriter;
use rustvello_celler_log::{End, Reader};
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};

use super::decider::{folder_answer, on_folder, Back, Decider, Mode, Shared, ToState};
use super::files::{from_log, StoreFiles};
use super::load::{prove_until, write_block};
use super::settings::StoreSettings;
use super::status::{Line, SnapshotStatus, StoreStatus};
use super::steps;
use crate::calls::cold::{
    close_unfinished, cold_names, lowest_needed, rewrite_old, shipped, Plan, Planner,
    RewriteCursor, Shipment, Step,
};
use crate::calls::store::set_aside_count;
use crate::care::machine;
use crate::care::own::{Own, Seen};
use crate::care::past::{remove_old, Keep, Removed};
use crate::state::Cursor;

const SECOND: u64 = 1_000_000;
/// The free memory of the machine is read this often.
const MACHINE: u64 = 10 * SECOND;
/// Rows of a snapshot that are encoded between two frames.
const SLICE_BYTES: usize = 256 << 10;
/// Files that are looked up between two frames.
const SWEEP: usize = 500;
/// A file that no row names stays this long: its row may be on its way.
const UNNAMED_STAYS: i64 = 3_600_000_000;
/// The index check of an app with more rows would hold up the calls for more than
/// about 20 ms. The writer waits for its copies too, so they have no more time.
const AUDIT_ROWS: usize = 20_000;
/// Rows of finished runs that one frame takes out of memory: about 3 ms.
const COLD_ROWS: usize = 1_000;
/// Old texts that one frame writes again.
const REWRITE_BYTES: usize = 1 << 20;
/// Pause after a file of finished runs could not be made.
const COLD_PAUSE: u64 = 60 * SECOND;
/// A file that no row names any more stays so long for reads that know it.
const COLD_STAYS: u64 = 60 * SECOND;
/// The room on the disk is looked at this often.
const ROOM: u64 = 10 * SECOND;
/// Percent of the disk budget from where old files go before their time.
const TIGHT: u64 = 60;
/// The same with less free space than so many log files. New work is refused at two.
const TIGHT_FILES: u64 = 4;
/// While the disk is nearly full, texts of live rows are written again this often, a
/// quarter of the log each time, so that a few of them do not hold all of it ..
const REWRITES: u64 = 300 * SECOND;
/// .. and sooner when the log grew by this part of the disk in use since the last time: a
/// busy store fills the rest before that time is over. What is written again does not
/// count, so it ends also when all texts are in use.
const REWRITE_PART: u64 = 8;

// Names of the work, in the text that tells of trouble with it.
const COLD: &str = "taking finished runs out of memory";
const OLD_FILES: &str = "removing old files";
const SNAPSHOT: &str = "the snapshot";
const SCRUB: &str = "reading files again";

pub(crate) type Chore = Box<dyn FnOnce() + Send>;

enum Part {
    Rows(Vec<u8>),
    End(SnapshotNote),
}

/// A snapshot on its way: the state thread gives slices, the other thread
/// writes them.
struct Walk {
    cursor: Cursor,
    begin: End,
    parts: SyncSender<Part>,
    /// Encoded, but the writer is still busy with the ones before.
    held: Option<Part>,
    ended: Option<SnapshotNote>,
}

/// Finished runs on their way from memory to a file.
enum Cold {
    /// Looking for enough of them, again from this time on.
    Look(u64),
    /// The other thread writes the file and puts it on every place.
    Build,
    /// The state takes the file over, one slice per frame.
    Ship(Box<Shipment>),
}

/// Files that a proven snapshot makes unnecessary, and what they wait for.
struct Later {
    note: SnapshotNote,
    /// The log before this position is not needed once the frame at the second
    /// one is accepted: it was worked out from a state that is ahead.
    log: Option<(u64, u64)>,
    /// Steady time.
    not_before: u64,
}

#[derive(Default)]
struct Scrub {
    running: bool,
    next_at: u64,
    after: Option<String>,
    found: Vec<String>,
}

/// Files of finished runs that rows name and the folder does not have.
#[derive(Default)]
struct Missing {
    names: Vec<String>,
    /// They were missing at the look before, too: people see it.
    still: bool,
}

pub(crate) struct Chores {
    missing: Missing,
    to: Sender<Chore>,
    tell: Sender<ToState>,
    next_second: u64,
    walk: Option<Walk>,
    /// The other thread writes or proves a snapshot.
    writing: bool,
    /// The newest proven one.
    proven: Option<SnapshotNote>,
    proven_at: i64,
    /// Old files that go a little later.
    later: Option<Later>,
    /// The other thread removes some.
    removing: bool,
    /// The disk is nearly full: old files go before their time.
    is_tight: bool,
    room_at: u64,
    /// Where the past begins that a restore can go back to.
    oldest: Option<i64>,
    own: Own,
    log_since: u64,
    /// Runs that submits brought.
    pub submits: u64,
    /// Free memory of the machine, and when it is read again.
    machine_free: Option<u16>,
    machine_at: u64,
    /// When the newest snapshot was begun; `None` until the first look.
    snapshot_at: Option<u64>,
    not_before: u64,
    /// Make a snapshot although little has changed.
    wanted: bool,
    night: Option<i64>,
    recounted: Option<i64>,
    audit: Vec<u32>,
    /// What the rows in memory take, and what is kept of the files of finished runs.
    memory: u64,
    scrub: Scrub,
    scrubbed: Option<i64>,
    damage: Vec<String>,
    /// The last error of each kind of work, until that work is done.
    trouble: BTreeMap<&'static str, String>,
    stopped: Option<Line>,
    /// Payload files that may be unnamed.
    sweep: Vec<String>,
    swept: bool,
    planner: Option<Planner>,
    cold: Cold,
    /// Files of finished runs that go when a snapshot covers this position, but
    /// not at once after this time: somebody may be about to open one.
    cold_gone: Vec<(u64, u64, String)>,
    /// Old log files wait for texts before this position to be written again.
    rewrite: Option<(u64, RewriteCursor)>,
    /// Not again before this time, while the disk is nearly full.
    rewrite_at: u64,
    /// Bytes of log since the last time.
    grown: u64,
}

impl Chores {
    pub fn new(
        to: Sender<Chore>,
        tell: Sender<ToState>,
        proven: Option<SnapshotNote>,
        log_since: u64,
        damage: Vec<String>,
    ) -> Self {
        Self {
            to,
            tell,
            missing: Missing::default(),
            next_second: 0,
            walk: None,
            writing: false,
            proven_at: proven.map_or(0, |note| note.wall_time),
            proven,
            later: None,
            removing: false,
            is_tight: false,
            room_at: 0,
            oldest: None,
            own: Own::default(),
            log_since,
            submits: 0,
            machine_free: None,
            machine_at: 0,
            snapshot_at: None,
            not_before: 0,
            wanted: false,
            night: None,
            recounted: None,
            audit: Vec::new(),
            memory: 0,
            scrub: Scrub::default(),
            scrubbed: None,
            damage,
            trouble: BTreeMap::new(),
            stopped: None,
            sweep: Vec::new(),
            swept: false,
            planner: None,
            cold: Cold::Look(0),
            cold_gone: Vec::new(),
            rewrite: None,
            rewrite_at: 0,
            grown: 0,
        }
    }

    /// Whether a slice waits for something that comes soon.
    pub fn busy(&self) -> bool {
        let rewrites = self.rewrite.is_some() && !matches!(self.cold, Cold::Build);
        self.walk.is_some() || matches!(self.cold, Cold::Ship(_)) || rewrites
    }

    pub fn next_look(&self) -> u64 {
        self.next_second
    }

    pub fn wrote(&mut self, bytes: usize) {
        self.log_since += bytes as u64;
        self.grown += bytes as u64;
    }

    pub fn trouble(&mut self, what: &'static str, error: &RustvelloError) {
        self.trouble.insert(what, error.to_string());
    }

    /// This work was done again: what it said before is over.
    pub fn well(&mut self, what: &'static str) {
        self.trouble.remove(what);
    }

    pub fn stopped(&mut self, line: Line) {
        self.walk = None;
        self.stopped = Some(line);
    }

    /// The memory is thrown away: a snapshot of it must not be finished.
    pub fn forget(&mut self) {
        self.walk = None;
        self.memory = 0;
        self.audit.clear();
        self.sweep.clear();
        self.cold_gone.clear();
        self.later = None;
        self.swept = false;
        self.missing = Missing::default();
        self.lead();
    }

    /// Begin to lead: what an earlier writer had half done is found again.
    pub fn lead(&mut self) {
        self.planner = None;
        self.cold = Cold::Look(0);
        self.rewrite = None;
        // What came in until now came to another writer.
        self.own = Own::default();
    }

    pub fn want_snapshot(&mut self) {
        self.wanted = true;
        self.not_before = 0;
        self.next_second = 0;
    }

    pub fn cold_unnamed(&mut self, position: u64, now: u64, names: Vec<String>) {
        self.cold_gone
            .extend(names.into_iter().map(|name| (position, now, name)));
    }

    pub fn note_damage(&mut self, what: String) {
        const SHOWN: usize = 20;
        tracing::error!(%what, "damage in the files of the store");
        if self.damage.len() < SHOWN && !self.damage.contains(&what) {
            self.damage.push(what);
        }
    }

    /// Half of the memory is taken: finished runs have to leave it faster than they come.
    pub fn is_behind(&self, settings: &StoreSettings) -> bool {
        self.memory >= rows_budget(settings) / 2
    }

    /// Which budget is used up, for new submits (rule 25).
    pub fn full(&self, shared: &Shared, settings: &StoreSettings) -> Option<Line> {
        if self.memory >= rows_budget(settings) {
            return Some(Line::StoreFullMemory);
        }
        let used = shared.disk_used.load(Ordering::Relaxed);
        let free = shared.disk_free.load(Ordering::Relaxed);
        let over = settings.disk_bytes > 0 && used >= settings.disk_bytes / 100 * 85;
        let tight = free < settings.log_file_bytes.saturating_mul(2);
        (over || tight || shared.disk_full.load(Ordering::Relaxed)).then_some(Line::StoreFullDisk)
    }

    /// Work on the other thread, then with its result on the state thread.
    fn elsewhere<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> RustvelloResult<T> + Send + 'static,
        then: impl FnOnce(&mut Decider, RustvelloResult<T>) + Send + 'static,
    ) {
        let tell = self.tell.clone();
        let chore = move || {
            let done = catch_unwind(AssertUnwindSafe(work)).unwrap_or_else(|_| {
                Err(RustvelloError::Internal {
                    message: "work on the files of the store stopped".into(),
                })
            });
            let _ = tell.send(ToState::Do(Box::new(move |decider| then(decider, done))));
        };
        let _ = self.to.send(Box::new(chore));
    }

    /// One slice of work; `false` when nothing is to do now.
    pub fn step(d: &mut Decider, now: u64) -> bool {
        if now >= d.chores.next_second {
            d.chores.next_second = now + SECOND;
            d.is_at(steps::SECOND);
            Self::second(d, now);
            return true;
        }
        if d.chores.walk.is_some() {
            d.is_at(SNAPSHOT);
            if Self::walk(d) {
                return true;
            }
        }
        if let Some(app) = d.chores.audit.pop() {
            d.is_at(steps::AUDIT);
            Self::audit(d, app);
            return true;
        }
        if !d.chores.sweep.is_empty() {
            d.is_at(steps::SWEEP);
            let from = d.chores.sweep.len().saturating_sub(SWEEP);
            let mut names = d.chores.sweep.split_off(from);
            names.retain(|name| !d.files.was_put_lately(name));
            d.remove_blobs(names);
            return true;
        }
        d.mode == Mode::Lead && (Self::cold(d, now) || Self::rewrite(d))
    }

    // --- Finished runs leave memory ---

    fn cold(d: &mut Decider, now: u64) -> bool {
        d.is_at(COLD);
        match &mut d.chores.cold {
            Cold::Build => false,
            Cold::Look(from) if now < *from => false,
            Cold::Look(from) => {
                let wall = d.engine.times().wall.max(d.last_times.wall);
                if d.chores.planner.is_none() {
                    let files = Arc::clone(&d.engine.files);
                    let settings = d.settings.cold();
                    d.chores.planner = settings.map(|cold| Planner::with_files(cold, files));
                }
                let Some(planner) = &mut d.chores.planner else {
                    *from = u64::MAX;
                    return false;
                };
                match planner.step(&d.engine.state, wall) {
                    Step::Idle => {
                        *from = now + SECOND;
                        false
                    }
                    Step::More => true,
                    Step::Ready(plan) => {
                        Self::build_cold(d, plan);
                        true
                    }
                    Step::Close => {
                        *from = now + SECOND;
                        if let Err(error) = d.upkeep(close_unfinished) {
                            d.fails(COLD, &error);
                        }
                        true
                    }
                }
            }
            Cold::Ship(_) => {
                let Cold::Ship(mut shipment) = std::mem::replace(&mut d.chores.cold, Cold::Build)
                else {
                    return false;
                };
                match d.upkeep(|tx| shipped(tx, &mut shipment, COLD_ROWS)) {
                    Ok(true) => d.chores.cold = Cold::Ship(shipment),
                    Ok(false) => {
                        d.works(COLD);
                        Self::cold_over(d, 0);
                    }
                    Err(error) => {
                        d.fails(COLD, &error);
                        Self::cold_over(d, COLD_PAUSE);
                    }
                }
                true
            }
        }
    }

    fn cold_over(d: &mut Decider, pause: u64) {
        if let Some(planner) = &mut d.chores.planner {
            planner.done();
        }
        d.chores.cold = Cold::Look(d.now() + pause);
    }

    fn build_cold(d: &mut Decider, plan: Plan) {
        d.chores.cold = Cold::Build;
        let back = Arc::clone(&d.back);
        let generation = d.generation;
        d.chores.elsewhere(
            move || build_cold(&*back, plan),
            move |d, built| {
                // Lost the lead meanwhile: a new writer looks for itself, and
                // the file goes with the others that no row names.
                if d.mode != Mode::Lead || d.generation != generation {
                    return;
                }
                match built {
                    Ok(shipment) => d.chores.cold = Cold::Ship(Box::new(shipment)),
                    Err(error) => {
                        tracing::warn!(%error, "finished runs stay in memory for now");
                        d.fails(COLD, &error);
                        Self::cold_over(d, COLD_PAUSE);
                    }
                }
            },
        );
    }

    /// Write old texts again so that old log files can go: one slice per frame.
    fn rewrite(d: &mut Decider) -> bool {
        // It brings runs back into memory: not while the planner cannot take
        // them out again (rule 25).
        if matches!(d.chores.cold, Cold::Build) {
            return false;
        }
        let Some((below, mut cursor)) = d.chores.rewrite.take() else {
            return false;
        };
        d.is_at(OLD_FILES);
        match d.upkeep(|tx| rewrite_old(tx, below, &mut cursor, REWRITE_BYTES)) {
            Ok(true) => d.chores.rewrite = Some((below, cursor)),
            // The files go with the next snapshot.
            Ok(false) => {
                d.works(OLD_FILES);
                d.chores.wanted |= d.chores.is_tight;
                d.chores.grown = 0;
            }
            Err(error) => d.fails(OLD_FILES, &error),
        }
        true
    }

    /// The time now, also when nobody writes frames.
    fn wall(d: &Decider) -> i64 {
        d.engine.times().wall.max(d.last_times.wall)
    }

    /// Once a second: what is due, and what people see.
    fn second(d: &mut Decider, now: u64) {
        d.gate.look();
        if now >= d.chores.machine_at {
            d.chores.machine_at = now + MACHINE;
            d.chores.machine_free = machine::free_permille();
        }
        let rows: u64 = d.engine.state.apps().map(|app| app.memory).sum();
        d.chores.memory = rows + d.files.memory();
        d.engine.rows_budget = rows_budget(&d.settings);
        if !d.chores.swept {
            Self::look_for_unnamed(d);
        }
        Self::look_for_missing(d);
        Self::night(d);
        if let Some(later) = d.chores.later.take() {
            Self::remove_old_files(d, later, now);
        }
        if now >= d.chores.room_at {
            d.chores.room_at = now + ROOM;
            Self::look_for_room(d, now);
        }
        if d.chores.snapshot_at.is_none() {
            // The hours count on over a restart, so that a start is not always
            // followed by a snapshot.
            let made = d.chores.proven.map(|note| note.wall_time);
            let age = made.map_or(0, |made| Self::wall(d).saturating_sub(made).max(0));
            d.chores.snapshot_at = Some(now.saturating_sub(age.unsigned_abs()));
        }
        Self::look_after_itself(d, now);
        if d.chores.snapshot_due(d.last.position, now, &d.settings) {
            d.is_at(SNAPSHOT);
            Self::begin_snapshot(d, now);
            d.is_at(steps::SECOND);
        }
        Self::scrub(d, now);
        Self::publish(d);
    }

    /// What needs neither a person nor another keeper, see [`Own`].
    fn look_after_itself(d: &mut Decider, now: u64) {
        let chores = &d.chores;
        let ground = d.shared.refuge.as_deref().and_then(super::ground::line);
        let seen = Seen {
            is_writer: d.mode == Mode::Lead,
            memory_bytes: chores.memory,
            memory_budget: rows_budget(&d.settings),
            free_permille: chores.machine_free,
            submits: chores.submits,
            calls: d.gate.answered(),
            has_disk: ground.is_none() && !chores.is_tight,
            log_bytes: chores.log_since,
            snapshot_log_bytes: d.settings.snapshot_log_bytes,
            snapshot_age: chores.snapshot_at.map_or(0, |at| now.saturating_sub(at)),
        };
        let Some(does) = d.chores.own.look(now, &seen) else {
            return;
        };
        if d.shared.pace.set(does.pace) {
            tracing::info!(
                most = ?d.shared.pace.now(),
                memory = seen.memory_bytes,
                budget = seen.memory_budget,
                "new submits have another pace per second now"
            );
        }
        if d.files.limit_cache(does.cache) {
            tracing::info!(
                most = ?does.cache,
                free_permille = ?seen.free_permille,
                "the cache has another size now"
            );
        }
        if does.give_back {
            let give = || {
                machine::give_back();
                Ok(())
            };
            d.chores.elsewhere(give, |_, _| ());
        }
        // One that is on its way counts, and one that failed waits for its time.
        if does.snapshot && !d.chores.writing && now >= d.chores.not_before {
            tracing::info!(log = seen.log_bytes, "a quiet time: a snapshot is made now");
            d.chores.wanted = true;
        }
    }

    // --- Snapshots (rule 22) ---

    fn snapshot_due(&self, position: u64, now: u64, settings: &StoreSettings) -> bool {
        if self.walk.is_some() || self.writing || now < self.not_before {
            return false;
        }
        let covered = self.proven.map_or(0, |note| note.end.position);
        let every = u64::try_from(settings.snapshot_every().as_micros()).unwrap_or(u64::MAX);
        let due = self.log_since >= settings.snapshot_log_bytes
            || self
                .snapshot_at
                .is_some_and(|at| now.saturating_sub(at) >= every);
        self.wanted || (position > covered && due)
    }

    fn begin_snapshot(d: &mut Decider, now: u64) {
        let (parts, taken) = sync_channel(4);
        let chores = &mut d.chores;
        chores.walk = Some(Walk {
            cursor: Cursor::default(),
            begin: d.last,
            parts,
            held: None,
            ended: None,
        });
        chores.writing = true;
        chores.wanted = false;
        chores.log_since = 0;
        chores.snapshot_at = Some(now);
        let (back, files) = (Arc::clone(&d.back), Arc::clone(&d.files));
        let shared = Arc::clone(&d.shared);
        let needed = lowest_needed(&d.engine.state);
        chores.elsewhere(
            move || write_snapshot(&*back, &files, &shared, &taken, needed),
            Self::snapshot_done,
        );
    }

    /// Encode the next rows, or pass on what is ready.
    fn walk(d: &mut Decider) -> bool {
        let Some(walk) = &mut d.chores.walk else {
            return false;
        };
        if let Some(part) = walk.held.take() {
            let last = matches!(part, Part::End(_));
            match walk.parts.try_send(part) {
                Ok(()) if last => {
                    d.chores.walk = None;
                    return true;
                }
                Ok(()) => return true,
                Err(TrySendError::Full(part)) => {
                    walk.held = Some(part);
                    return false;
                }
                Err(TrySendError::Disconnected(_)) => {
                    // The other thread gave up and tells why.
                    d.chores.walk = None;
                    return true;
                }
            }
        }
        if let Some(note) = walk.ended {
            // Its last rows are only the store's once that frame is accepted.
            if d.accepted < note.end.position {
                return false;
            }
            walk.held = Some(Part::End(note));
            return true;
        }
        let mut rows = Vec::with_capacity(SLICE_BYTES + (SLICE_BYTES >> 3));
        let cursor = std::mem::take(&mut walk.cursor);
        match d.engine.state.slice(cursor, SLICE_BYTES, &mut rows) {
            Ok(Some(next)) => walk.cursor = next,
            Ok(None) => {
                walk.ended = Some(SnapshotNote {
                    begin: walk.begin,
                    end: d.last,
                    // The other thread fills it in: that may take a read.
                    texts: End::default(),
                    state: d.engine.state.hash(),
                    store_time: d.last_times.store,
                    wall_time: d.last_times.wall,
                    format: d.engine.state.format(),
                });
            }
            Err(error) => {
                d.chores.walk = None;
                d.fails(SNAPSHOT, &error.into());
                return true;
            }
        }
        if !rows.is_empty() {
            walk.held = Some(Part::Rows(rows));
        }
        true
    }

    fn snapshot_done(d: &mut Decider, done: RustvelloResult<Option<SnapshotNote>>) {
        d.chores.writing = false;
        d.chores.next_second = 0;
        match done {
            Ok(Some(note)) => {
                d.works(SNAPSHOT);
                d.chores.proven = Some(note);
                d.chores.proven_at = Self::wall(d);
                // The proof has counted every row of the memory again.
                d.chores.recounted = Some(Self::wall(d));
                let later = Later {
                    note,
                    log: None,
                    not_before: 0,
                };
                let now = d.now();
                Self::remove_old_files(d, later, now);
                Self::look_for_unnamed(d);
            }
            Ok(None) => {}
            Err(error) => {
                if d.shared.stopping.load(Ordering::Relaxed) {
                    return;
                }
                tracing::error!(%error, "a snapshot was not finished; the one before it stays");
                d.chores.not_before = d.now() + 600 * SECOND;
                // The log that it was to cover does not count again by itself.
                d.chores.wanted = true;
                d.fails(SNAPSHOT, &error);
                // Is the file wrong, or the state it was made from? Calls wait
                // while all rows are counted: not when there was only no room.
                let wrong = matches!(
                    error,
                    RustvelloError::Infrastructure {
                        kind: InfraErrorKind::DataCorruption,
                        ..
                    }
                );
                if wrong && d.engine.state.recount() != d.engine.state.hash() {
                    d.stop(Line::HashDifference {
                        what: format!(
                            "a recount of all rows at position {} gives another state hash",
                            d.last.position
                        ),
                    });
                }
            }
        }
    }

    /// Whether the disk is nearly full, and what then goes before its time. New work is
    /// refused only later, see [`Self::full`].
    fn look_for_room(d: &mut Decider, now: u64) {
        let used = d.shared.disk_used.load(Ordering::Relaxed);
        let free = d.shared.disk_free.load(Ordering::Relaxed);
        let settings = &d.settings;
        let proven = d.chores.proven;
        // The next snapshot needs room too, before the last one can go.
        let snapshot = proven.and_then(|note| {
            let named = d.files.reader().file(FileKind::Snapshot, &name_of(&note));
            named.ok().flatten().map(|named| named.size)
        });
        let needs = settings.log_file_bytes.saturating_mul(TIGHT_FILES);
        let needs = needs.saturating_add(snapshot.unwrap_or(0));
        let over = settings.disk_bytes > 0 && used >= settings.disk_bytes / 100 * TIGHT;
        let is_tight = over || free < needs;
        if is_tight && !d.chores.is_tight {
            tracing::warn!(
                used,
                free,
                "the disk is nearly full: old log and snapshots go before `keep_hours` is over, \
                 the oldest first; `restore` cannot go back as far as asked"
            );
        }
        d.chores.is_tight = is_tight;
        if !is_tight {
            return;
        }
        match proven {
            Some(note) if d.chores.later.is_none() => {
                let later = Later {
                    note,
                    log: None,
                    not_before: 0,
                };
                Self::remove_old_files(d, later, now);
            }
            Some(_) => {}
            None => Self::snapshot_for_room(d),
        }
    }

    /// Only a snapshot makes more of the log unnecessary.
    fn snapshot_for_room(d: &mut Decider) {
        if d.chores.log_since >= d.settings.log_file_bytes && !d.chores.writing {
            d.chores.wanted = true;
        }
    }

    /// What a proven snapshot makes unnecessary: older snapshots and log files after
    /// their keep time, and files of finished runs that no row of them names. No log
    /// file goes that a live row points into.
    fn remove_old_files(d: &mut Decider, mut later: Later, now: u64) {
        let note = later.note;
        let covered = note.begin.position + 1;
        let (before, sure_at) = *later.log.get_or_insert_with(|| {
            let needed = lowest_needed(&d.engine.state);
            let ahead = u64::from(d.engine.changed());
            (
                needed.map_or(covered, |needed| needed.min(covered)),
                d.last.position + ahead,
            )
        });
        let waits = d.chores.removing || d.shared.being_copied() || d.accepted < sure_at;
        if waits || now < later.not_before {
            d.chores.later = Some(later);
            return;
        }
        let is_unnamed = |(position, ..): &&(u64, u64, String)| *position <= note.end.position;
        let unnamed = d.chores.cold_gone.iter().filter(is_unnamed);
        let is_old = |(_, at, _): &&(u64, u64, String)| now >= *at + COLD_STAYS;
        let (old, young): (Vec<_>, Vec<_>) = unnamed.partition(is_old);
        if !young.is_empty() {
            d.chores.later = Some(Later {
                not_before: now + COLD_STAYS,
                ..later
            });
        }
        let cold: Vec<(u64, String)> = old
            .into_iter()
            .map(|(position, _, name)| (*position, name.clone()))
            .collect();
        let micros = d.settings.keep_micros();
        let keep = Keep {
            since: d.last_times.wall.saturating_sub(micros),
            micros,
            is_tight: d.chores.is_tight,
        };
        let (back, files) = (Arc::clone(&d.back), Arc::clone(&d.files));
        d.chores.removing = true;
        d.chores.elsewhere(
            move || remove_old(&*back, &files, &note, (before, covered), cold, keep),
            move |d, removed| Self::removed(d, removed, now),
        );
    }

    fn removed(d: &mut Decider, removed: RustvelloResult<Removed>, now: u64) {
        d.chores.removing = false;
        let removed = match removed {
            Ok(removed) => removed,
            Err(error) => return d.fails(OLD_FILES, &error),
        };
        d.chores.oldest = removed.past.oldest.1;
        let is_gone = |(.., name): &(u64, u64, String)| removed.cold.contains(name);
        d.chores.cold_gone.retain(|file| !is_gone(file));
        let is_tight = d.chores.is_tight;
        if is_tight && removed.past.older == 0 {
            Self::snapshot_for_room(d);
        }
        // Texts that live long hold old files back.
        let below = removed.held_to.map(|position| position + 1);
        let part = d.shared.disk_used.load(Ordering::Relaxed) / REWRITE_PART;
        let is_time =
            now >= d.chores.rewrite_at || d.chores.grown >= part.max(d.settings.log_file_bytes);
        let is_free = d.chores.rewrite.is_none() && (!is_tight || is_time);
        match below.filter(|_| is_free && d.mode == Mode::Lead) {
            Some(below) => {
                d.chores.rewrite = Some((below, RewriteCursor::default()));
                d.chores.rewrite_at = now + REWRITES;
            }
            None => d.works(OLD_FILES),
        }
    }

    /// No submit can be answered while one is missing, because it asks all of them
    /// whether its run is there. Every place gets each file before a row names it,
    /// so this should find nothing; should it, another keeper has the file.
    /// Whether one is asked.
    pub fn look_for_missing(d: &mut Decider) -> bool {
        let reader = d.files.reader();
        let mut names = cold_names(&d.engine.state);
        names.retain(|name| matches!(reader.file(FileKind::Cold, name), Ok(None)));
        let before = std::mem::take(&mut d.chores.missing);
        if names.is_empty() {
            if !before.names.is_empty() {
                tracing::info!("all files of finished runs are here again");
            }
            return false;
        }
        if before.names.is_empty() {
            tracing::error!(?names, "files of finished runs are missing here");
        }
        let asked = d.back.fetch(&names);
        d.chores.missing = Missing {
            names,
            still: !before.names.is_empty(),
        };
        asked
    }

    /// Payload files and files of finished runs that a crash left behind, or
    /// whose row never came.
    fn look_for_unnamed(d: &mut Decider) {
        d.chores.swept = d.shared.may_sweep.load(Ordering::Acquire);
        if !d.chores.swept {
            return;
        }
        let old = d.last_times.wall.saturating_sub(UNNAMED_STAYS);
        let reader = d.files.reader().clone();
        d.chores.elsewhere(
            move || {
                let named = |kind| {
                    let files = reader.files().into_iter();
                    let old = files.filter(|file| file.kind == kind && made_at(&file.note) < old);
                    old.map(|file| file.name).collect::<Vec<String>>()
                };
                Ok((named(FileKind::Payload), named(FileKind::Cold)))
            },
            |d, names| {
                let Ok((payloads, mut cold)) = names else {
                    return;
                };
                if !d.shared.may_sweep.load(Ordering::Acquire) {
                    d.chores.swept = false;
                    return;
                }
                cold.retain(|name| !d.files.was_put_lately(name));
                d.chores.sweep = payloads;
                if !cold.is_empty() && matches!(d.chores.cold, Cold::Look(_)) {
                    let mut stay: BTreeSet<String> =
                        cold_names(&d.engine.state).into_iter().collect();
                    stay.extend(d.chores.cold_gone.iter().map(|(.., name)| name.clone()));
                    let gone: Vec<String> = cold
                        .into_iter()
                        .filter(|name| !stay.contains(name))
                        .collect();
                    let now = d.now();
                    d.chores.cold_unnamed(d.last.position, now, gone);
                }
            },
        );
    }

    // --- Every night (rules 13, 15) ---

    fn night(d: &mut Decider) {
        const HOUR: i64 = 3_600_000_000;
        let Some(hour) = d.settings.nightly_hour else {
            return;
        };
        let wall = Self::wall(d);
        let day = wall.div_euclid(24 * HOUR);
        let now = wall.rem_euclid(24 * HOUR) / HOUR;
        if now != i64::from(hour) || d.chores.night == Some(day) {
            return;
        }
        d.chores.night = Some(day);
        // A snapshot reads every row in the memory, and its proof adds their
        // hashes: that is the recount.
        d.chores.wanted = true;
        d.chores.audit = d.engine.state.apps().map(|app| app.no).collect();
    }

    pub(super) fn audit(d: &mut Decider, no: u32) {
        let Some(app) = d.engine.state.apps.get_mut(&no) else {
            return;
        };
        let rows: usize = app.sizes().iter().map(|(_, rows)| rows).sum();
        if rows > AUDIT_ROWS {
            tracing::info!(
                app = no,
                rows,
                "too many rows to check the indexes while serving: a start makes them again, and \
                 `rustvello celler verify` checks them"
            );
            return;
        }
        let right = app.rebuilt_index();
        if right != app.index {
            // The rows are the truth: go on with what follows from them.
            app.index = right;
            d.chores.note_damage(format!(
                "the indexes of app {no} did not follow from its rows and were made again"
            ));
        }
    }

    // --- Reading files again (rule 24) ---

    fn scrub(d: &mut Decider, now: u64) {
        const FIRST: u64 = 600 * SECOND;
        if d.chores.scrub.next_at == 0 {
            d.chores.scrub.next_at = now + FIRST;
        }
        if d.chores.scrub.running || d.chores.writing || now < d.chores.scrub.next_at {
            return;
        }
        d.chores.scrub.running = true;
        let reader = d.files.reader().clone();
        let mut after = d.chores.scrub.after.take();
        d.chores.elsewhere(
            move || {
                // A fifth of the time at most, so that calls keep the disk.
                let begin = Instant::now();
                let mut found = Vec::new();
                while begin.elapsed() < Duration::from_millis(200) {
                    match reader.scrub(after.take()).map_err(from_log)? {
                        Some(file) => {
                            if let Some(damage) = file.damage {
                                found.push(format!("{}: {damage}", file.file));
                            }
                            after = Some(file.file);
                        }
                        None => break,
                    }
                }
                Ok((after, found))
            },
            |d, done| {
                d.chores.scrub.running = false;
                match done {
                    Ok((after, found)) => {
                        d.works(SCRUB);
                        Self::scrubbed(d, after, found);
                    }
                    Err(error) => {
                        d.fails(SCRUB, &error);
                        d.chores.scrub.next_at = d.now() + 600 * SECOND;
                    }
                }
            },
        );
    }

    fn scrubbed(d: &mut Decider, after: Option<String>, found: Vec<String>) {
        if !found.is_empty() {
            // The memory still has the live state: write it down again.
            d.chores.want_snapshot();
        }
        for what in &found {
            d.chores.note_damage(what.clone());
        }
        d.chores.scrub.found.extend(found);
        if after.is_none() {
            let every = u64::try_from(d.settings.scrub_every().as_micros()).unwrap_or(u64::MAX);
            d.chores.scrub.next_at = d.now().saturating_add(every);
            // Damage from before that is not found again was mended.
            d.chores.damage = std::mem::take(&mut d.chores.scrub.found);
            if d.chores.damage.is_empty() {
                d.chores.scrubbed = Some(Self::wall(d));
            }
        }
        d.chores.scrub.after = after;
    }

    // --- Budgets and status ---

    /// Show the state to people.
    pub fn publish(d: &mut Decider) {
        let status = Self::status(d);
        *d.shared.status() = status;
    }

    pub fn status(d: &Decider) -> StoreStatus {
        let chores = &d.chores;
        let state = &d.engine.state;
        let mut lines = Vec::new();
        lines.extend(chores.stopped.clone());
        lines.extend(
            chores
                .damage
                .iter()
                .map(|what| Line::Damage { what: what.clone() }),
        );
        if chores.missing.still {
            lines.push(Line::Damage {
                what: format!(
                    "{} files of finished runs are not in this folder; the other keepers are \
                     asked for them",
                    chores.missing.names.len()
                ),
            });
        }
        lines.extend(chores.full(&d.shared, &d.settings));
        if let (Some(submits_per_second), Mode::Lead) = (d.shared.pace.now(), d.mode) {
            lines.push(Line::Slowed { submits_per_second });
        }
        match set_aside_count(state) {
            0 => {}
            calls => lines.push(Line::SetAside {
                calls: calls as u64,
            }),
        }
        lines.extend(d.clock_off().map(|why| Line::ClockOff { why: why.into() }));
        if lines.is_empty() {
            lines.push(Line::Ok);
        }
        let mut rows: BTreeMap<&str, u64> = BTreeMap::new();
        let mut payload_bytes = 0_u64;
        for app in state.apps() {
            payload_bytes = payload_bytes.wrapping_add(app.index().store.payload_bytes);
            for (name, count) in app.sizes() {
                *rows.entry(name).or_default() += count as u64;
            }
        }
        StoreStatus {
            lines,
            position: d.last.position,
            accepted: d.accepted,
            state: hex(&state.hash()),
            memory_bytes: chores.memory,
            memory_budget: rows_budget(&d.settings),
            disk_bytes: d.shared.disk_used.load(Ordering::Relaxed),
            disk_budget: d.settings.disk_bytes,
            disk_free: d.shared.disk_free.load(Ordering::Relaxed),
            calls_waiting: (d.shared.calls.load(Ordering::Relaxed) + d.slowed()) as u64,
            answers_waiting: d.gate.waiting() as u64,
            snapshot: chores.proven.map(|note| SnapshotStatus {
                begin: note.begin.position,
                end: note.end.position,
                proven: true,
                made: chores.proven_at,
            }),
            scrubbed: chores.scrubbed,
            recounted: chores.recounted,
            wall_time: d.engine.times().wall,
            store_time: d.engine.times().store,
            rows: rows
                .into_iter()
                .filter(|(_, count)| *count > 0)
                .map(|(name, count)| (name.to_owned(), count))
                .collect(),
            payload_bytes,
            // Counted by other threads: see `store_status`.
            flushes: 0,
            flush_micros: 0,
            calls_answered: 0,
            submits: chores.submits,
            log_since_snapshot: chores.log_since,
            snapshot_log_bytes: d.settings.snapshot_log_bytes,
            refuge_budget: if d.settings.refuge {
                d.settings.refuge_bytes
            } else {
                0
            },
            machine_free_permille: chores.machine_free,
            trouble: trouble_text(&chores.trouble),
            restore_from: chores.oldest,
        }
    }
}

fn trouble_text(trouble: &BTreeMap<&'static str, String>) -> Option<String> {
    let texts = trouble.iter().map(|(what, why)| format!("{what}: {why}"));
    let texts: Vec<String> = texts.collect();
    (!texts.is_empty()).then(|| texts.join("; "))
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

/// When the maker of a payload file wrote it, from its note.
pub(crate) fn made_at(note: &[u8]) -> i64 {
    note.get(..8)
        .and_then(|bytes| bytes.try_into().ok())
        .map_or(0, i64::from_le_bytes)
}

/// What the rows in memory may take, by the settings and by the limit of the container.
pub fn rows_budget(settings: &StoreSettings) -> u64 {
    machine::share(settings.memory_bytes, machine::ROWS)
}

fn name_of(note: &SnapshotNote) -> String {
    format!("{:016x}-{:016x}", note.begin.position, note.end.position)
}

/// On the other thread: write finished runs to a file, and put it on every
/// place before a row names it.
fn build_cold(back: &dyn Back, plan: Plan) -> RustvelloResult<Shipment> {
    let name = plan.name().to_owned();
    let file = folder_answer(on_folder(back, |folder| folder.new_file()).blocking_recv())?;
    let (file, shipment) = plan.build(TableWriter::new(file))?;
    let as_name = name.clone();
    let made = chrono::Utc::now().timestamp_micros();
    let named = on_folder(back, move |folder| {
        folder.adopt(file, FileKind::Cold, &as_name, made.to_le_bytes().to_vec())
    });
    folder_answer(named.blocking_recv())?;
    back.ship(FileKind::Cold, &name)?;
    Ok(shipment)
}

/// The end of the log before the oldest text that the rows need at `begin`; an
/// earlier one when that cannot be read.
fn before_texts(reader: &Reader, needed: Option<u64>, begin: End) -> End {
    let before = needed.map_or(begin.position, |needed| needed.saturating_sub(1));
    if before >= begin.position {
        return begin;
    }
    let first = reader.before_first();
    if before <= first.position {
        return first;
    }
    reader.end_at(before).ok().flatten().unwrap_or(first)
}

/// On the other thread: write the slices to a file, name it, prove it.
fn write_snapshot(
    back: &dyn Back,
    files: &StoreFiles,
    shared: &Shared,
    parts: &Receiver<Part>,
    needed: Option<u64>,
) -> RustvelloResult<Option<SnapshotNote>> {
    let mut file = folder_answer(on_folder(back, |folder| folder.new_file()).blocking_recv())?;
    let mut note = loop {
        match parts.recv() {
            Ok(Part::Rows(rows)) => write_block(&mut file, &rows).map_err(from_log)?,
            Ok(Part::End(note)) => break note,
            // The state thread gave it up; the file goes with this function.
            Err(_) => return Ok(None),
        }
    };
    file.finish().map_err(from_log)?;
    note.texts = before_texts(files.reader(), needed, note.begin);
    let name = name_of(&note);
    let as_name = name.clone();
    let named = on_folder(back, move |folder| {
        folder.adopt(file, FileKind::Snapshot, &as_name, note.to_bytes())
    });
    folder_answer(named.blocking_recv())?;
    if let Err(error) = prove_until(files.reader(), &name, &shared.stopping) {
        if !shared.stopping.load(Ordering::Relaxed) {
            let wrong = vec![(FileKind::Snapshot, name)];
            let _ = on_folder(back, move |folder| folder.remove_files(&wrong)).blocking_recv();
        }
        return Err(error);
    }
    let proven = on_folder(back, move |folder| {
        folder.set_proven(FileKind::Snapshot, &name)
    });
    folder_answer(proven.blocking_recv())?;
    Ok(Some(note))
}
