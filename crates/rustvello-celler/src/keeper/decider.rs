//! The state thread: the one thread that owns the engine (rules 10, 11, 14, 16).
//!
//! It takes the calls that wait, runs them one after the other into the open
//! frame, and hands the frame over as soon as the frame before it is accepted.
//! So one frame is in flight, the next one grows meanwhile, and groups get
//! larger by themselves under load.
//!
//! Each answer goes to the gate at once, with the frame that it waits for.

use std::collections::{HashSet, VecDeque};
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use rustvello_celler_log::disk::{Disk, DiskFile};
use rustvello_celler_log::folder::Kind as FileKind;
use rustvello_celler_log::refuge::Refuge;
use rustvello_celler_log::{End, Folder, Frame, Head, LogError, LogResult};
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use tokio::sync::{oneshot, Notify};

use super::chores::{self, Chores};
use super::clock::{steady, Clock, Clocks, Witness};
use super::files::{from_log, StoreFiles};
use super::flow::Flow;
use super::gate::{ask_again, Gate, CHANGED};
use super::lines::{Lines, Waiting};
use super::load::{load, Loaded};
use super::own_work::OwnWork;
use super::settings::StoreSettings;
use super::status::{Line, StoreStatus};
use super::steps::{self, Steps};
use crate::call::{line_of, Job, Kind};
use crate::calls::store::{
    begin_alone, end_alone, failures, is_fault, note_failure, note_success, trust, Trust,
};
use crate::calls::upkeep;
use crate::care::pace::{Brake, Pace};
use crate::cold::is_missing;
use crate::engine::Engine;
use crate::rows::FORMAT;
use crate::state::State;
use crate::tx::{Ready, Signals, Times, Tx};

/// A frame takes no more calls above this size. A single call is never split.
const FRAME_BYTES: usize = 4 << 20;
/// With nothing in flight, calls are gathered for at most this long, µs.
const GATHER: u64 = 1_000;
/// Things that became due are looked for at least this often, µs.
const TICK: u64 = 100_000;
/// Calls that may wait for their turn (rule 25).
pub(crate) const WAITING: usize = 10_000;

/// A thread that has shown no sign of life for so long is stuck, µs. A slow disk
/// is not: a start over would not make it faster.
const STUCK: u64 = 60_000_000;

/// Whether a sign of life at `beat` is too old; 0: there was none yet. Both are
/// steady microseconds.
pub(crate) fn is_stuck(beat: u64, now: u64) -> bool {
    beat > 0 && now.saturating_sub(beat) > STUCK
}

pub(crate) type FolderWork = Box<dyn FnOnce(&mut Folder) + Send>;

/// What the state thread is told.
pub(crate) enum ToState {
    Job {
        job: Box<dyn Job>,
        /// A read that a copy may answer. Without it only the writer may: one
        /// that lost its place while the call waited must not answer from what it
        /// knew then.
        near: bool,
        /// When it came, steady microseconds.
        since: u64,
    },
    /// The frames up to this position are accepted.
    Accepted(u64),
    Do(Box<dyn FnOnce(&mut Decider) + Send>),
    /// The log takes no more frames; final.
    Failed(String),
    /// Finish the frames in flight, then end.
    Stop,
}

/// The side that owns the folder: another thread.
#[async_trait]
pub(crate) trait Back: Send + Sync {
    /// The next frame. [`ToState::Accepted`] follows, or [`ToState::Failed`].
    fn frame(&self, frame: Frame);

    /// Work on the folder, in order with the frames.
    fn folder(&self, work: FolderWork);

    /// Put a file that is in the own folder on every other place too, before a
    /// row names it. The filters of a file of finished runs are in memory then, so that
    /// the state thread does not read them. Takes long: not on the state thread.
    fn ship(&self, kind: FileKind, name: &str) -> RustvelloResult<()> {
        let _ = (kind, name);
        Ok(())
    }

    /// [`Self::ship`] for a caller that must not hold a thread meanwhile.
    async fn ship_now(&self, kind: FileKind, name: &str) -> RustvelloResult<()> {
        self.ship(kind, name)
    }

    /// Rows name these files of finished runs, and the folder does not have them.
    /// Whether they are asked of another keeper now.
    fn fetch(&self, names: &[String]) -> bool {
        let _ = names;
        false
    }

    /// What a clock outside this machine shows.
    fn witness(&self) -> Witness {
        Witness::None
    }
}

/// Ask the thread that owns the folder to do something and wait for it.
pub(crate) fn on_folder<T: Send + 'static>(
    back: &dyn Back,
    work: impl FnOnce(&mut Folder) -> LogResult<T> + Send + 'static,
) -> oneshot::Receiver<LogResult<T>> {
    let (to, answer) = oneshot::channel();
    back.folder(Box::new(move |folder| {
        let _ = to.send(work(folder));
    }));
    answer
}

pub(crate) fn folder_answer<T>(
    answer: Result<LogResult<T>, oneshot::error::RecvError>,
) -> RustvelloResult<T> {
    // The work was dropped and not done: in a group another keeper can do it.
    answer
        .map_err(|_| ask_again("the store has stopped"))?
        .map_err(from_log)
}

/// What the threads of a store share.
pub(crate) struct Shared {
    /// Calls that wait for their turn.
    pub calls: AtomicUsize,
    pub room: Notify,
    pub disk_used: AtomicU64,
    pub disk_free: AtomicU64,
    /// What payloads may take of the disk, and what they leave free for the log.
    disk_budget: u64,
    log_reserve: u64,
    /// There was no room for a new file: nobody gets an answer until there is.
    pub disk_full: AtomicBool,
    /// Calls that found the disk unable to give back what it has.
    pub bad_reads: AtomicU64,
    /// How long a flush may take.
    pub stall: Duration,
    pub stopping: AtomicBool,
    /// The state here knows every file that counts. Not so on a copy that is
    /// behind: it would take new files for old ones.
    pub may_sweep: AtomicBool,
    pub status: Mutex<StoreStatus>,
    /// The last sign of life of the thread that decides, steady microseconds. 0: it
    /// has not begun, loads the store, or has ended.
    pub round: AtomicU64,
    pub flow: Flow,
    pub own_work: OwnWork,
    /// How often the log was brought to the disk, and the time that took, µs.
    pub flushes: AtomicU64,
    pub flush_micros: AtomicU64,
    /// The longest one since somebody took this number.
    worst_flush: AtomicU64,
    /// How fast new submits are taken.
    pub pace: Pace,
    /// Another keeper copies the files until then, steady microseconds.
    copied_until: AtomicU64,
    /// Where the log goes on while the disk is away.
    pub refuge: Option<Arc<Refuge>>,
    /// What went with the memory of this machine.
    pub lost: Mutex<Option<String>>,
}

impl Shared {
    pub fn of(settings: &StoreSettings, refuge: Option<Arc<Refuge>>) -> Self {
        Self {
            refuge,
            disk_budget: settings.disk_bytes,
            log_reserve: settings.log_file_bytes.saturating_mul(2),
            stall: Duration::from_millis(settings.stall_ms.max(1)),
            ..Self::new()
        }
    }

    pub fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            room: Notify::new(),
            disk_used: AtomicU64::new(0),
            disk_free: AtomicU64::new(u64::MAX),
            disk_budget: 0,
            log_reserve: 0,
            disk_full: AtomicBool::new(false),
            bad_reads: AtomicU64::new(0),
            stall: Duration::from_secs(1),
            stopping: AtomicBool::new(false),
            may_sweep: AtomicBool::new(true),
            status: Mutex::new(StoreStatus::default()),
            round: AtomicU64::new(0),
            flow: Flow::default(),
            own_work: OwnWork::default(),
            flushes: AtomicU64::new(0),
            flush_micros: AtomicU64::new(0),
            worst_flush: AtomicU64::new(0),
            pace: Pace::default(),
            copied_until: AtomicU64::new(0),
            refuge: None,
            lost: Mutex::new(None),
        }
    }

    /// Bring the log to the disk, and count it.
    pub fn flush(&self, folder: &mut Folder) -> LogResult<()> {
        let begin = steady();
        let done = folder.sync();
        let took = steady().saturating_sub(begin);
        self.flush_micros.fetch_add(took, Ordering::Relaxed);
        self.worst_flush.fetch_max(took, Ordering::Relaxed);
        self.flushes.fetch_add(1, Ordering::Relaxed);
        done
    }

    /// The longest flush since the last time this was asked, microseconds.
    pub fn take_worst_flush(&self) -> u64 {
        self.worst_flush.swap(0, Ordering::Relaxed)
    }

    /// For how long the thread that decides has been silent, microseconds. Also when
    /// it only works on one very long call.
    pub fn silent(&self) -> u64 {
        match self.round.load(Ordering::Relaxed) {
            0 => 0,
            round => steady().saturating_sub(round),
        }
    }

    /// Whether the thread that decides is stuck: only a new start of the process helps.
    /// Not so when the disk does not answer: then a start would lose the changes that
    /// wait for it, and the next one would meet the same disk.
    pub fn is_stuck(&self) -> bool {
        is_stuck(self.round.load(Ordering::Relaxed), steady())
    }

    /// The state lines about where the end of the log is.
    pub fn ground_lines(&self) -> Vec<Line> {
        let refuge = self.refuge.as_deref().and_then(super::ground::line);
        let lost = self.lost.lock().unwrap_or_else(PoisonError::into_inner);
        let lost = lost.clone().map(|what| Line::LostMemory { what });
        refuge.into_iter().chain(lost).collect()
    }

    /// Another keeper reads files: none of them goes for a while.
    pub fn is_copied(&self) {
        let until = steady() + 60_000_000;
        self.copied_until.fetch_max(until, Ordering::AcqRel);
    }

    pub fn being_copied(&self) -> bool {
        steady() < self.copied_until.load(Ordering::Acquire)
    }

    pub fn status(&self) -> MutexGuard<'_, StoreStatus> {
        self.status.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a payload of this size may be stored (rule 25). The log needs its
    /// room for claims and finishes.
    pub fn room_for(&self, bytes: u64) -> RustvelloResult<()> {
        let used = self.disk_used.load(Ordering::Relaxed);
        let free = self.disk_free.load(Ordering::Relaxed);
        let over = self.disk_budget > 0 && used.saturating_add(bytes) > self.disk_budget;
        if over || free < self.log_reserve.saturating_add(bytes) {
            return Err(store_full(&Line::StoreFullDisk));
        }
        Ok(())
    }

    fn took_one(&self) {
        if self.calls.fetch_sub(1, Ordering::AcqRel) == WAITING {
            self.room.notify_waiters();
        }
    }

    pub async fn wait_for_room(&self, gate: &Gate) {
        self.flow.outside.fetch_add(1, Ordering::Relaxed);
        // Counted down also when the caller goes away.
        let _outside = Outside(&self.flow.outside);
        loop {
            let room = self.room.notified();
            // After its end nobody takes calls any more: the gate says why.
            if self.calls.load(Ordering::Acquire) < WAITING || gate.stopped().is_some() {
                return;
            }
            // The number may have fallen between the two lines above.
            let _ = tokio::time::timeout(Duration::from_millis(100), room).await;
        }
    }
}

struct Outside<'a>(&'a AtomicU64);

impl Drop for Outside<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A small file beside the log that says which call is at work, so that the next
/// start knows which one stopped the process (rule 14). It is never synced: it
/// has to survive the process, not the machine. Losing it costs one more stop.
pub(crate) struct AtWork {
    file: Option<Arc<dyn DiskFile>>,
    /// Calls that were at work when a process ended, and have not come again.
    suspects: Vec<u128>,
    marked: bool,
}

const MARK: usize = 24;
const SUSPECTS: usize = 8;
/// Names the work in [`Chores::trouble`].
const DUE: &str = "what became due";

fn mark_bytes(mark: u128) -> [u8; MARK] {
    let mut bytes = [0; MARK];
    if mark != 0 {
        bytes[8..].copy_from_slice(&mark.to_le_bytes());
        let check = crate::body::sum(&bytes[8..]);
        bytes[..8].copy_from_slice(&check.to_le_bytes());
    }
    bytes
}

impl AtWork {
    pub fn open(disk: &dyn Disk, folder: &Path) -> Self {
        let path = folder.join("running");
        let size = MARK * (1 + SUSPECTS);
        let mut suspects = Vec::new();
        let file = match disk.exists(&path) {
            Ok(true) => disk.open(&path),
            Ok(false) => disk.create(&path, size as u64),
            Err(error) => Err(error),
        };
        if let Ok(file) = &file {
            let mut bytes = vec![0; size];
            if file.read_at(0, &mut bytes).is_ok() {
                for slot in bytes.as_chunks::<MARK>().0 {
                    let mut mark = [0; 16];
                    mark.copy_from_slice(&slot[8..]);
                    let mark = u128::from_le_bytes(mark);
                    if mark != 0 && *slot == mark_bytes(mark) && !suspects.contains(&mark) {
                        suspects.push(mark);
                    }
                }
                suspects.truncate(SUSPECTS);
            }
        }
        let mut at_work = Self {
            file: file.ok(),
            suspects,
            marked: true,
        };
        at_work.keep_suspects();
        at_work.clear();
        at_work
    }

    fn write(&self, slot: usize, mark: u128) {
        if let Some(file) = &self.file {
            // Only a help: a failure here must not stop the store.
            let _ = file.write_at((slot * MARK) as u64, &mark_bytes(mark));
        }
    }

    fn keep_suspects(&self) {
        for n in 0..SUSPECTS {
            self.write(n + 1, self.suspects.get(n).copied().unwrap_or_default());
        }
    }

    fn begins(&mut self, mark: u128) {
        self.write(0, mark);
        self.marked = true;
    }

    pub fn clear(&mut self) {
        if self.marked {
            self.write(0, 0);
            self.marked = false;
        }
    }

    fn cleared_of_suspicion(&mut self, mark: u128) {
        self.suspects.retain(|suspect| *suspect != mark);
        self.keep_suspects();
    }
}

/// How long only calls are taken after a slice of the store's own work that `took` so
/// long, µs: as long, or a quarter of it while memory fills up. A slice in which the
/// machine slept is no reason to do nothing else for hours.
fn turn_of_the_calls(took: Option<u64>, is_behind: bool) -> u64 {
    let share = if is_behind { 4 } else { 1 };
    took.map_or(GATHER, |took| took.min(steps::LONG) / share)
}

/// A call that stopped the process: it runs in a frame of its own, after one
/// that names it.
struct Alone {
    job: Box<dyn Job>,
    mark: u128,
    named: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Decides, and makes frames.
    Lead,
    /// Applies what was accepted elsewhere, and answers reads.
    Copy,
    Stopped,
}

/// What a store is and where its log ends, for the thread that decides.
pub(crate) struct Begin {
    pub loaded: Loaded,
    pub store: [u8; 16],
    pub epoch: u64,
    pub mode: Mode,
    pub settings: StoreSettings,
}

pub(crate) struct Decider {
    pub engine: Engine,
    pub files: Arc<StoreFiles>,
    pub gate: Arc<Gate>,
    pub back: Arc<dyn Back>,
    pub shared: Arc<Shared>,
    pub settings: StoreSettings,
    pub chores: Chores,
    pub mode: Mode,
    /// Of the answers and frames made here: see [`Gate::next_generation`].
    pub generation: u64,
    /// The last frame that was made, and its times.
    pub last: End,
    pub last_times: Times,
    pub accepted: u64,
    from: Receiver<ToState>,
    clocks: Clocks,
    clock: Clock,
    store: [u8; 16],
    epoch: u64,
    queue: Lines,
    /// Submits that wait because of [`Shared::pace`].
    brake: Brake,
    begun: bool,
    opened_at: u64,
    due_at: u64,
    /// When those who wait for work are looked at again.
    nudge_at: u64,
    /// Calls that waited when a pause ended: signs of life may be among them.
    owed: usize,
    /// Until then it is the turn of the calls that wait, see [`Self::chore`].
    calls_until: u64,
    /// Files that a frame made unnecessary, until it is accepted.
    unnamed: VecDeque<(u64, Signals)>,
    at_work: AtWork,
    alone: Option<Alone>,
    steps: Steps,
}

impl Decider {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        begin: Begin,
        files: Arc<StoreFiles>,
        gate: Arc<Gate>,
        back: Arc<dyn Back>,
        shared: Arc<Shared>,
        from: Receiver<ToState>,
        clocks: Clocks,
        at_work: AtWork,
        chores: Chores,
    ) -> Self {
        let Begin {
            loaded,
            store,
            epoch,
            mode,
            settings,
        } = begin;
        let seen: Arc<dyn crate::body::Files> = Arc::<StoreFiles>::clone(&files);
        let generation = gate.next_generation(loaded.end.position);
        let mut engine = Engine::new(loaded.state, seen);
        engine.rows_budget = chores::rows_budget(&settings);
        Self {
            engine,
            files,
            gate,
            back,
            shared,
            settings,
            chores,
            mode,
            generation,
            last: loaded.end,
            last_times: loaded.times,
            accepted: loaded.end.position,
            from,
            clocks,
            clock: Clock::after(loaded.times),
            store,
            epoch,
            queue: Lines::default(),
            brake: Brake::default(),
            begun: false,
            opened_at: 0,
            due_at: 0,
            nudge_at: 0,
            owed: 0,
            calls_until: 0,
            unnamed: VecDeque::new(),
            at_work,
            alone: None,
            steps: Steps::new(),
        }
    }

    pub fn now(&self) -> u64 {
        (self.clocks)().steady
    }

    pub fn clock_off(&self) -> Option<&str> {
        self.clock.off()
    }

    pub fn in_flight(&self) -> bool {
        self.last.position > self.accepted
    }

    /// The loop of the thread.
    pub fn run(mut self) {
        loop {
            self.lives();
            self.is_at(steps::TAKES);
            loop {
                match self.from.try_recv() {
                    Ok(message) => {
                        if self.take(message).is_break() {
                            return self.end();
                        }
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => return self.end(),
                }
            }
            if self.turn() {
                continue;
            }
            self.is_at(steps::RESTS);
            match self.from.recv_timeout(self.sleep()) {
                Ok(message) => {
                    if self.take(message).is_break() {
                        return self.end();
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return self.end(),
            }
        }
    }

    fn lives(&self) {
        self.shared.round.store(steady(), Ordering::Relaxed);
    }

    /// What this thread does from now on, see [`Steps`].
    pub fn is_at(&mut self, step: &'static str) {
        self.steps.begins(step, steady(), &self.shared.flow);
    }

    fn sleep(&self) -> Duration {
        if self.chores.busy() {
            return Duration::from_millis(2);
        }
        let now = self.now();
        let next = self.due_at.min(self.chores.next_look());
        let next = self.brake.next_at().map_or(next, |at| next.min(at));
        Duration::from_micros(next.saturating_sub(now).clamp(1_000, TICK))
    }

    fn take(&mut self, message: ToState) -> ControlFlow<()> {
        match message {
            ToState::Job { job, .. } if self.mode == Mode::Stopped => {
                self.shared.took_one();
                // The gate knows why it stopped.
                self.answer(job, self.last.position);
            }
            ToState::Job { job, near, since } => self.queue.push(Waiting { job, near, since }),
            ToState::Accepted(position) => self.accept(position),
            ToState::Do(work) => {
                self.lives();
                self.is_at(steps::RESULT);
                work(self);
            }
            ToState::Failed(why) => self.stop(Line::Stopped { why }),
            ToState::Stop => return ControlFlow::Break(()),
        }
        ControlFlow::Continue(())
    }

    /// One step of work; `false` when there is nothing to do now.
    fn turn(&mut self) -> bool {
        match self.mode {
            Mode::Lead => self.turn_lead(),
            Mode::Copy => self.turn_copy(),
            Mode::Stopped => false,
        }
    }

    fn turn_lead(&mut self) -> bool {
        let now = self.now();
        let full = self.engine.size() >= FRAME_BYTES;
        if self.engine.changed() && !self.in_flight() {
            let waited = now.saturating_sub(self.opened_at) >= GATHER;
            if self.queue.is_empty() || full || waited || self.alone.is_some() {
                self.close();
                // Between two frames is the time for a slice of the long work, unless a
                // call waits for a frame of its own: nobody gets an answer until it ran.
                if self.alone.is_none() {
                    self.chore(now);
                }
                return true;
            }
        }
        if self.alone.is_some() {
            return self.run_alone();
        }
        if !full {
            if !self.brake.is_empty() {
                let is_paced = self.shared.pace.now().is_some();
                if let Some(job) = self.brake.due(now, is_paced) {
                    if let Some(job) = self.wanted(job) {
                        self.open_for(now);
                        self.change(job);
                    }
                    return true;
                }
            }
            if now >= self.calls_until && self.chore(now) {
                return true;
            }
            // Signs of life are in the first line: after a pause all of them come
            // before the store looks who is dead.
            if let Some(waiting) = self.queue.pop(self.owed > 0) {
                self.call(waiting, now);
                return true;
            }
        }
        if self.engine.changed() {
            return false;
        }
        if now >= self.due_at {
            self.begin();
            return true;
        }
        self.chore(now)
    }

    /// Reads only, on what is accepted.
    fn turn_copy(&mut self) -> bool {
        let now = self.now();
        if now >= self.calls_until && self.chore(now) {
            return true;
        }
        let Some(waiting) = self.queue.pop(false) else {
            return self.chore(now);
        };
        self.took(&waiting);
        let near = waiting.near;
        let Some(mut job) = self.wanted(waiting.job) else {
            return true;
        };
        if near && job.kind() == Kind::Read {
            self.engine.begin(None, self.last_times);
            self.decide(job, None);
        } else {
            job.fail(ask_again("this keeper is not the writer: ask the writer"));
            self.answer(job, self.last.position);
        }
        true
    }

    fn took(&self, waiting: &Waiting) {
        self.shared.took_one();
        let waited = steady().saturating_sub(waiting.since);
        self.shared.flow.taken(line_of(waiting.job.name()), waited);
    }

    /// `None`: nobody needs its answer any more, so it is not decided. When a store is
    /// slow, callers give up and ask again: work for those who are gone would make it
    /// slower still.
    fn wanted(&self, mut job: Box<dyn Job>) -> Option<Box<dyn Job>> {
        if job.nobody_waits() && job.only_asks() {
            self.shared.flow.dropped();
            return None;
        }
        if job.is_late() {
            self.shared.flow.dropped();
            job.fail(ask_again(
                "the store is busy: this call waited for its turn until its time was over",
            ));
            job.finish();
            return None;
        }
        Some(job)
    }

    /// A slice of the store's own long work, only between two frames. It and the calls that
    /// wait take turns, or one of them could wait until the other has nothing left to do: a
    /// slice can take longer than a flush, and calls that only ask never end a frame.
    /// See [`turn_of_the_calls`].
    fn chore(&mut self, now: u64) -> bool {
        let is_their_turn = now < self.calls_until && !self.queue.is_empty();
        if is_their_turn || self.engine.changed() || self.mode == Mode::Stopped {
            return false;
        }
        let did = Chores::step(self, now);
        let end = self.now();
        let took = did.then(|| end.saturating_sub(now));
        self.calls_until = end + turn_of_the_calls(took, self.chores.is_behind(&self.settings));
        did
    }

    /// Open the next frame: its times, and what became due by them.
    pub fn begin(&mut self) {
        if self.engine.changed() {
            return;
        }
        self.is_at(DUE);
        // A call may have signalled something without a change.
        let (_, signals) = self.engine.end();
        self.signal(self.last.position, signals);

        let now = (self.clocks)();
        let times = self.clock.next(now, self.back.witness());
        if self.clock.paused() {
            self.owed = self.shared.calls.load(Ordering::Acquire);
        }
        if now.steady >= self.nudge_at {
            self.nudge_at = now.steady + TICK;
            self.gate.waiters().nudge(&self.engine.state);
        }
        for job in self.gate.unheard() {
            self.shared.calls.fetch_add(1, Ordering::AcqRel);
            self.queue.push(Waiting {
                job,
                near: false,
                since: steady(),
            });
        }
        self.engine.begin(Some(self.last.position + 1), times);
        self.begun = true;
        self.opened_at = now.steady;
        self.due_at = now.steady + TICK;
        // After a pause the signs of life that wait come first (rule 16).
        if self.owed == 0 {
            if let Err(error) = upkeep::due(&mut self.engine) {
                if self.engine.broken() {
                    self.stop(Line::HashDifference {
                        what: error.to_string(),
                    });
                    return;
                }
                self.fails(DUE, &error);
            } else {
                self.works(DUE);
            }
        }
    }

    /// The store's own work went wrong; it is tried again.
    pub fn fails(&mut self, work: &'static str, error: &RustvelloError) {
        self.shared.own_work.fails(work, error, steady());
        self.chores.trouble(work, error);
    }

    /// This work went well: what was wrong with it before is over.
    pub fn works(&mut self, work: &'static str) {
        self.shared.own_work.goes_well(work);
        self.chores.well(work);
    }

    /// Work of the store itself, in the open frame.
    pub fn upkeep<T>(
        &mut self,
        work: impl FnOnce(&mut Tx<'_>) -> RustvelloResult<T>,
    ) -> RustvelloResult<T> {
        if !self.begun {
            self.begin();
        }
        let done = self.engine.upkeep(work);
        if self.engine.broken() {
            self.stop(Line::HashDifference {
                what: "after work of the store itself was undone".into(),
            });
        }
        done
    }

    /// Submits that wait because they are slowed.
    pub fn slowed(&self) -> usize {
        self.brake.len()
    }

    /// See that a frame is open whose times are those of now.
    fn open_for(&mut self, now: u64) {
        let stale = !self.engine.changed() && now.saturating_sub(self.opened_at) >= GATHER;
        if !self.begun || stale {
            self.begin();
        }
    }

    fn call(&mut self, waiting: Waiting, now: u64) {
        self.took(&waiting);
        self.owed = self.owed.saturating_sub(1);
        let Some(job) = self.wanted(waiting.job) else {
            return;
        };
        self.open_for(now);
        match job.kind() {
            Kind::Read => self.decide(job, None),
            Kind::Submit => {
                self.chores.submits += job.brings() as u64;
                let job = match self.shared.pace.now() {
                    Some(per_second) => self.slow_down(job, per_second, now),
                    None => Some(job),
                };
                if let Some(job) = job {
                    self.change(job);
                }
            }
            Kind::Write => self.change(job),
        }
    }

    /// `None`: this submit waits for its time. One that was done before, or that
    /// comes from inside the app, never does.
    fn slow_down(&mut self, job: Box<dyn Job>, per_second: u32, now: u64) -> Option<Box<dyn Job>> {
        let state = &self.engine.state;
        // After a pause the calls that waited go first, see `begin`.
        if self.owed > 0 || job.is_repeat(state) || !job.comes_from_outside(state) {
            return Some(job);
        }
        let runs = u32::try_from(job.brings()).unwrap_or(u32::MAX);
        self.brake.hold(job, runs, per_second, now)
    }

    fn change(&mut self, mut job: Box<dyn Job>) {
        // One that was done before only gets its answer again (rule 17).
        if job.kind() == Kind::Submit && !job.is_repeat(&self.engine.state) {
            if let Some(line) = self.chores.full(&self.shared, &self.settings) {
                job.fail(store_full(&line));
                return self.gate.refuse(self.generation, job);
            }
        }
        let mark = job.mark();
        let now = self.engine.times().wall;
        let trust = trust(&self.engine.state, mark, now);
        if let Trust::Refused(until) = trust {
            let what = match until {
                None => "failed twice; a person has to release it".to_owned(),
                Some(until) => format!(
                    "stopped the store again and again; it may run again in {} seconds",
                    (until - now) / 1_000_000 + 1
                ),
            };
            job.fail(RustvelloError::Infrastructure {
                kind: InfraErrorKind::Query,
                message: format!(
                    "SET ASIDE: this call ({}, mark {mark:032x}) {what}",
                    job.name()
                ),
                source: None,
            });
            // What it rests on may be as new as the open frame.
            return self.answer(job, self.engine.newest());
        }
        if trust == Trust::RunAlone || self.at_work.suspects.contains(&mark) {
            self.alone = Some(Alone {
                job,
                mark,
                named: false,
            });
            return;
        }
        self.at_work.begins(mark);
        self.decide(job, Some(mark));
    }

    fn decide(&mut self, mut job: Box<dyn Job>, mark: Option<u128>) {
        let begin = steady();
        self.steps.begins(job.name(), begin, &self.shared.flow);
        let ran = self.engine.run(&mut *job);
        let took = steady().saturating_sub(begin);
        self.shared.flow.decide.took(took);
        if ran.is_err() {
            return self.broken(job);
        }
        let mut waits_for = self.engine.waits_for();
        if job.error().is_some_and(is_missing) && Chores::look_for_missing(self) {
            job.fail(ask_again("a file of finished runs is on its way here"));
        }
        if mark.is_some_and(|mark| self.count_failures(&*job, mark)) {
            // Who hears of a fault finds it in the list.
            waits_for = self.engine.newest();
        }
        self.answer(job, waits_for);
    }

    /// The engine could not take back what a call did: nothing more is certain.
    fn broken(&mut self, mut job: Box<dyn Job>) {
        let what = format!("after the call {} was undone", job.name());
        job.fail(ask_again("the store has stopped"));
        job.finish();
        self.stop(Line::HashDifference { what });
    }

    /// Whether it was a fault of the store.
    fn count_failures(&mut self, job: &dyn Job, mark: u128) -> bool {
        let why = job
            .error()
            .filter(|error| is_fault(error))
            .map(ToString::to_string);
        let is_fault = why.is_some();
        let noted = match why {
            Some(why) => {
                tracing::error!(call = job.name(), %why, "a call failed inside the store");
                let (name, app) = (job.name(), job.app());
                self.upkeep(|tx| note_failure(tx, mark, name, app, &why).map(|_| ()))
            }
            None if failures(&self.engine.state) > 0 => self.upkeep(|tx| note_success(tx, mark)),
            None => Ok(()),
        };
        if let Err(error) = noted {
            tracing::error!(%error, "a failed call could not be noted");
        }
        is_fault
    }

    /// The answer leaves when the frame at `position` is accepted; that can be the
    /// open one. 0: at once, if this keeper may answer.
    fn answer(&self, job: Box<dyn Job>, position: u64) {
        self.gate
            .add(self.generation, position, [job], Ready::default());
    }

    /// First a frame that names the call, then the call in a frame of its own.
    fn run_alone(&mut self) -> bool {
        if self.in_flight() || self.engine.changed() {
            return false;
        }
        let Some(mut alone) = self.alone.take() else {
            return false;
        };
        self.begin();
        let mark = alone.mark;
        if alone.named {
            self.at_work.begins(mark);
            self.decide(alone.job, Some(mark));
            if let Err(error) = self.upkeep(|tx| end_alone(tx, mark)) {
                tracing::error!(%error, "a call that ran alone stays under suspicion");
            }
            self.at_work.cleared_of_suspicion(mark);
        } else {
            let (name, app) = (alone.job.name(), alone.job.app());
            if let Err(error) = self.upkeep(|tx| begin_alone(tx, mark, name, app)) {
                alone.job.fail(error);
                self.answer(alone.job, self.engine.newest());
                return true;
            }
            alone.named = true;
            self.alone = Some(alone);
        }
        if self.engine.changed() && self.mode == Mode::Lead {
            self.close();
        }
        true
    }

    /// End the open frame and hand it over. Nothing may be in flight.
    fn close(&mut self) {
        self.is_at(steps::FRAME);
        self.at_work.clear();
        self.begun = false;
        let times = self.engine.times();
        let (drafted, signals) = self.engine.end();
        let Some(drafted) = drafted else {
            return self.signal(self.last.position, signals);
        };
        let frame = Frame::new(
            Head {
                store: self.store,
                format: self.engine.state.format(),
                epoch: self.epoch,
                position: self.last.position + 1,
                prev: self.last.hash,
                accepted: self.accepted,
                state: self.engine.state.hash(),
                store_time: times.store,
                wall_time: times.wall,
            },
            &drafted.changes,
            &drafted.bodies,
        );
        self.last = frame.end();
        self.last_times = times;
        self.chores.wrote(frame.bytes().len());
        self.files.pin(self.last.position, frame.bodies.clone());
        self.engine.sent(self.last.position, drafted.rows);
        self.signal(self.last.position, signals);
        self.back.frame(frame);
    }

    /// What has to happen when the frame at `position` is accepted.
    fn signal(&mut self, position: u64, mut signals: Signals) {
        let ready = std::mem::take(&mut signals.ready);
        if !ready.is_empty() {
            self.gate.add(self.generation, position, [], ready);
        }
        if !signals.unnamed_blobs.is_empty() || !signals.unnamed_cold.is_empty() {
            self.unnamed.push_back((position, signals));
            self.drop_unnamed();
        }
    }

    pub fn accept(&mut self, position: u64) {
        self.accepted = self.accepted.max(position);
        self.engine.accepted(position);
        self.files.unpin(position);
        self.drop_unnamed();
    }

    fn drop_unnamed(&mut self) {
        while let Some((_, signals)) = self
            .unnamed
            .pop_front_if(|(position, _)| *position <= self.accepted)
        {
            self.remove_blobs(signals.unnamed_blobs);
            let now = self.now();
            self.chores
                .cold_unnamed(self.accepted, now, signals.unnamed_cold);
        }
    }

    /// Remove the payload files among these that no row names now. The memory is
    /// ahead of the accepted log: a file whose last name went in a frame that
    /// is on its way stays until that frame is accepted, which asks here again.
    pub fn remove_blobs(&mut self, names: Vec<String>) {
        let waiting: HashSet<&str> = self
            .unnamed
            .iter()
            .flat_map(|(_, signals)| &signals.unnamed_blobs)
            .chain(self.engine.unnamed_blobs())
            .map(String::as_str)
            .collect();
        let names: Vec<String> = names
            .into_iter()
            .filter(|name| !waiting.contains(name.as_str()))
            .filter(|name| !upkeep::blob_is_named(&self.engine.state, name))
            .collect();
        if names.is_empty() {
            return;
        }
        // From here on no call finds them any more.
        for name in &names {
            self.files.begin_removal(name);
        }
        let files = Arc::clone(&self.files);
        self.back.folder(Box::new(move |folder| {
            // Somebody may have put one of them again meanwhile.
            let still: Vec<(FileKind, String)> = names
                .into_iter()
                .filter(|name| files.removal_stands(name))
                .map(|name| (FileKind::Payload, name))
                .collect();
            if let Err(error) = folder.remove_files(&still) {
                tracing::warn!(%error, "payload files could not be removed");
            }
            for (_, name) in &still {
                files.end_removal(name);
            }
        }));
    }

    // --- What a member of a group is told ---

    /// Throw the memory away and load the log up to `accepted`: the state hash
    /// there. `None`: it cannot, and the store has stopped.
    pub fn follow(&mut self, generation: u64, accepted: u64) -> Option<[u8; 16]> {
        if self.mode == Mode::Stopped {
            return None;
        }
        let mut jobs = self.brake.let_go();
        jobs.extend(self.alone.take().map(|alone| alone.job));
        // Whoever writes next is told its own pace.
        self.shared.pace.set(None);
        super::gate::fail(jobs, CHANGED);
        self.at_work.clear();
        let files: Arc<dyn crate::body::Files> = Arc::<StoreFiles>::clone(&self.files);
        // The old state goes first: two of them may not fit into the memory.
        self.engine = Engine::new(State::default(), files);
        self.engine.rows_budget = chores::rows_budget(&self.settings);
        self.begun = false;
        self.owed = 0;
        self.unnamed.clear();
        self.mode = Mode::Copy;
        self.generation = generation;
        self.chores.forget();
        // A large store takes a while.
        self.shared.round.store(0, Ordering::Relaxed);
        let loaded = match load(self.files.reader(), accepted) {
            Ok(loaded) => loaded,
            Err(error) => {
                self.stop(Line::CannotServe {
                    why: error.to_string(),
                });
                return None;
            }
        };
        self.engine.state = loaded.state;
        self.accepted = loaded.end.position;
        self.stand_at(loaded.end, loaded.times);
        Some(self.engine.state.hash())
    }

    fn stand_at(&mut self, end: End, times: Times) {
        self.last = end;
        self.last_times = times;
        self.engine.begin(None, times);
        self.accept(end.position);
        self.gate.accepted(end.position);
    }

    /// Would this frame give the state hash that it states? `None`: this keeper
    /// cannot say, and has stopped. That is no "no": a writer gives up its role
    /// when a copy works out another hash.
    pub fn check(&mut self, frame: &Frame) -> Option<bool> {
        if frame.head.format > FORMAT {
            self.unknown_format(frame);
        }
        if self.mode == Mode::Stopped {
            return None;
        }
        match self.engine.state.hash_after(&frame.changes) {
            Ok(state) => Some(frame.head.prev == self.last.hash && state == frame.head.state),
            Err(error) => {
                self.stop(Line::CannotServe {
                    why: error.to_string(),
                });
                None
            }
        }
    }

    fn unknown_format(&mut self, frame: &Frame) {
        let (format, position) = (frame.head.format, frame.head.position);
        self.stop(Line::CannotServe {
            why: format!(
                "the log has format {format} from position {position} on, this version reads up \
                 to {FORMAT}"
            ),
        });
    }

    /// Apply the frames of the log up to `up_to`: the state hash there.
    pub fn apply(&mut self, up_to: u64) -> Option<[u8; 16]> {
        while self.mode != Mode::Stopped && self.last.position < up_to {
            let next = self.last.position + 1;
            if let Some(frame) = self.files.take_frame(next, &self.last.hash) {
                self.apply_one(&frame);
                continue;
            }
            for frame in self.files.reader().clone().frames(next) {
                match frame {
                    Ok(frame) => self.apply_one(&frame),
                    Err(error) => self.stop(Line::Damage {
                        what: error.to_string(),
                    }),
                }
                if self.mode == Mode::Stopped || self.last.position >= up_to {
                    break;
                }
            }
            if self.last.position + 1 == next && self.mode != Mode::Stopped {
                self.stop(Line::Damage {
                    what: format!("the frame at position {next} is not in the log"),
                });
            }
        }
        (self.mode != Mode::Stopped).then(|| self.engine.state.hash())
    }

    fn apply_one(&mut self, frame: &Frame) {
        self.lives();
        let position = frame.head.position;
        if frame.head.prev != self.last.hash {
            return self.stop(Line::Damage {
                what: format!("the frame at position {position} does not follow the one before it"),
            });
        }
        if frame.head.format > FORMAT {
            return self.unknown_format(frame);
        }
        if let Err(error) = self.engine.state.apply(&frame.changes) {
            return self.stop(Line::HashDifference {
                what: format!("the frame at position {position} cannot be applied: {error}"),
            });
        }
        self.chores.wrote(frame.bytes().len());
        let times = Times {
            wall: frame.head.wall_time,
            store: frame.head.store_time,
        };
        self.stand_at(frame.end(), times);
    }

    /// Apply the log up to `after`, then decide: the state hash there.
    pub fn lead(
        &mut self,
        generation: u64,
        epoch: u64,
        after: End,
        store: [u8; 16],
    ) -> Option<[u8; 16]> {
        let hash = self.apply(after.position)?;
        if self.last != after {
            self.stop(Line::HashDifference {
                what: format!(
                    "the log at position {} is not the one that this keeper took over with",
                    after.position
                ),
            });
            return None;
        }
        self.mode = Mode::Lead;
        self.generation = generation;
        self.epoch = epoch;
        self.store = store;
        self.accepted = after.position;
        self.clock = Clock::after(self.last_times);
        self.begun = false;
        self.due_at = 0;
        self.owed = 0;
        self.chores.lead();
        Some(hash)
    }

    /// This folder is not served any more; nothing is wrong with it.
    pub fn leave(&mut self, why: &str) {
        if self.mode != Mode::Stopped {
            self.halt(Line::Stopped { why: why.into() }, why);
        }
    }

    /// Final: every waiting call and every later one gets an error.
    pub fn stop(&mut self, line: Line) {
        if self.mode == Mode::Stopped {
            return;
        }
        tracing::error!(state = %line, "the store has stopped");
        let why = format!("the store has stopped: {line}");
        self.halt(line, &why);
    }

    fn halt(&mut self, line: Line, why: &str) {
        self.mode = Mode::Stopped;
        self.at_work.clear();
        let mut jobs = self.queue.drain();
        for _ in &jobs {
            self.shared.took_one();
        }
        jobs.extend(self.alone.take().map(|alone| alone.job));
        jobs.extend(self.brake.let_go());
        self.gate.fail_all(why, true);
        super::gate::fail(jobs, why);
        self.chores.stopped(line);
        Chores::publish(self);
    }

    /// Finish what was decided, then let the thread end.
    fn end(mut self) {
        // It may wait for its last frame, and nobody asks it anything any more.
        self.shared.round.store(0, Ordering::Relaxed);
        let mut jobs = self.queue.drain();
        jobs.extend(self.alone.take().map(|alone| alone.job));
        jobs.extend(self.brake.let_go());
        super::gate::fail(jobs, "the store is closed");
        while self.mode == Mode::Lead {
            if self.in_flight() {
                match self.from.recv() {
                    Ok(ToState::Job { job, .. }) => {
                        super::gate::fail(vec![job], "the store is closed");
                    }
                    Ok(ToState::Stop) => {}
                    Ok(message) => {
                        let _ = self.take(message);
                    }
                    Err(_) => break,
                }
            } else if self.engine.changed() {
                self.close();
            } else {
                break;
            }
        }
        self.at_work.clear();
        Chores::publish(&mut self);
    }
}

fn store_full(line: &Line) -> RustvelloError {
    RustvelloError::Infrastructure {
        kind: InfraErrorKind::Other,
        message: format!(
            "{line}: new work is refused until there is room; {}",
            line.what_to_do()
        ),
        source: None,
    }
}

/// Whether the folder can go on after this error, once there is room or a file handle.
pub(crate) fn is_no_room(error: &LogError) -> bool {
    error.is_for_now()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_calls_get_their_turn_and_the_store_gets_its_own_back() {
        const HOUR: u64 = 3_600_000_000;
        assert_eq!(turn_of_the_calls(None, false), GATHER);
        assert_eq!(turn_of_the_calls(Some(3_000), false), 3_000);
        assert_eq!(turn_of_the_calls(Some(3_000), true), 750);
        // The machine slept in the middle of a slice.
        assert!(turn_of_the_calls(Some(HOUR), false) <= 100_000);
    }
}
