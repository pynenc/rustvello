//! A disk around a disk that goes on in shared memory while the real one is slow
//! or away.
//!
//! Every write goes to the real disk as without it, and is remembered until a
//! flush of its file has ended. When a flush fails or takes too long, what is
//! remembered goes into a journal in a folder that lives in memory, and from
//! then on files are what the disk has with the journal on top. A thread tries
//! the disk again and again. When it answers, it gets what it missed.
//!
//! **Which folder.** A refuge looks after one folder: the one that is locked. Its
//! names are read at that moment and are known from then on, as nobody else may
//! change them. Files elsewhere are those of the real disk, as without a refuge.
//! Locking another folder moves the refuge there, unless files of the first one
//! are open or it stands on memory: then that lock is a plain one.
//!
//! **Which process.** While it stands on memory the folder stays locked until the
//! disk has everything or the refuge is dropped, whatever became of the lock that
//! was handed out. A new refuge finds the journal when it locks the folder.
//!
//! **Catching up** is done in rounds. A round is written beside the store first
//! (`refuge.redo`), flushed, and only then done to its files. So a machine that
//! stops in the middle ends the round at its next start, also without the memory.
//! That is why a store that was used with a refuge has to be opened with one after
//! such a stop: a program without it would see half a round.
//!
//! | File in the folder | What |
//! | --- | --- |
//! | `refuge.id` | tells this folder from another one at the same place |
//! | `refuge.redo`, `refuge.redo2` | a round that is being done; at its names |
//! | `refuge.f<number>` | a file of the round on its way to its name |
//! | `refuge.probe`, `refuge.new` | small helpers |
//!
//! [`Disk::list`] does not show them.
//!
//! **Without a journal** (the folder in memory has no room, or takes no file) only this
//! process has what the disk lacks. Then a flush does not say yes: it waits until the
//! disk has it, or a journal can be made after all.
//!
//! What stays open: a journal knows its folder, not whether a program without a
//! refuge has changed it since. Do not start one on a folder whose journal waits.

mod extents;
mod helpers;
mod journal;
mod state;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;

use self::extents::hole;
use self::helpers::{wait_while, Helpers, Ticket};
use self::journal::{decode, encode, Item, Journal, Line, Record, LAYOUT};
use self::state::{Held, Node, Op, Plan, Root, State, Work};
use crate::disk::{Disk, DiskFile, DiskLock, RealDisk};
use crate::error::{LogError, LogResult};
use crate::shared::lock;

/// One call of the real disk moves at most this much, so that the limit of time
/// is one for a small piece of work.
const PIECE: u64 = 4 * 1024 * 1024;
/// A file with more than this that is not flushed is flushed before it grows on.
const UNFLUSHED: u64 = 16 * 1024 * 1024;
/// Catching up ends with a round for which changes wait, once so little is left.
const LAST_ROUND: u64 = 1024 * 1024;
/// And in so few files: each of them is one more flush.
const LAST_FILES: usize = 16;
/// It ends so in any case after this many rounds.
const FREE_ROUNDS: usize = 3;
const ROUNDS: usize = 50;
/// Pieces written, or bytes between two of them, before the disk is asked anew.
const PIECES: usize = 4096;
const GAP: u64 = 64 * 1024;
/// How many calls can be at the disk at the same time.
const WRITERS: usize = 6;
const BULK_WRITERS: usize = 4;
const READERS: usize = 8;
/// A start has no memory to go to yet: it is this many times as patient. So long
/// may changes wait, too, for the last round: it is many calls, one after the
/// other, and a disk that is healthy but slow needs more than one `stall` for them.
const PATIENCE: u32 = 10;
/// After a pause in vain, changes go on for this many times as long.
const BETWEEN: u32 = 4;
/// A flush that waits without a journal tries this often to make one.
const JOURNAL_AGAIN: Duration = Duration::from_millis(250);

const OWN: &str = "refuge.";
const ID: &str = "refuge.id";
const NEW: &str = "refuge.new";
const PROBE: &str = "refuge.probe";
const REDO: &str = "refuge.redo";
const REDO_AT_NAMES: &str = "refuge.redo2";
const STAGE: &str = "refuge.f";

#[derive(Debug, Clone)]
pub struct RefugeSettings {
    /// A folder in memory. `None`: `/dev/shm`. Where that is missing nothing is
    /// confirmed while the disk is away.
    pub folder: Option<PathBuf>,
    /// What may be only in memory. At most half of what is free there is used.
    /// The process holds the same bytes once more.
    pub max_bytes: u64,
    /// A call of the disk that takes longer is not waited for.
    pub stall: Duration,
    /// How often a disk that is away is tried.
    pub probe: Duration,
}

impl Default for RefugeSettings {
    fn default() -> Self {
        Self {
            folder: None,
            max_bytes: 256 * 1024 * 1024,
            stall: Duration::from_secs(1),
            probe: Duration::from_millis(250),
        }
    }
}

/// Where a change is when a flush has ended.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Ground {
    Disk,
    Memory,
    /// Still in memory; the disk is getting what it missed.
    CatchingUp,
}

#[derive(Clone, Debug)]
pub struct RefugeState {
    pub ground: Ground,
    /// What only the memory has.
    pub bytes: u64,
    pub max_bytes: u64,
    /// Why it is not on the disk; empty when it is.
    pub why: String,
    /// When it left the disk.
    pub since: Option<Instant>,
    /// The memory outlives this process, though not the machine. `false` while it is
    /// on memory: flushes wait.
    pub survives_process: bool,
    /// How often this refuge left the disk; a journal that it found counts.
    pub times: u64,
    pub last_flush: Duration,
    /// Since [`Refuge::take_worst_flush`].
    pub worst_flush: Duration,
}

pub struct Refuge {
    life: Arc<Life>,
}

/// Held by the refuge and by every file and lock it gave out.
struct Life(Arc<Inner>);

impl Drop for Life {
    fn drop(&mut self) {
        let inner = &self.0;
        let mut state = inner.lock();
        state.closing = true;
        state.release();
        drop(state);
        inner.alarm.notify_all();
        inner.news.notify_all();
        inner.writers.close();
        inner.readers.close();
    }
}

struct Inner {
    real: Arc<dyn Disk>,
    settings: RefugeSettings,
    memory: Option<PathBuf>,
    /// See [`UNFLUSHED`].
    unflushed: u64,
    writers: Helpers,
    readers: Helpers,
    state: Mutex<State>,
    /// See [`Refuge::stands`]. Changed only while the state is locked.
    stands: AtomicU64,
    /// A call of the disk ended, or changes need not wait any more.
    news: Condvar,
    /// For the thread that tries the disk.
    alarm: Condvar,
    /// One at a time brings the disk up to date.
    attempt: Mutex<()>,
    /// One flush of the folder at a time: when one fails, the next one says that all
    /// is well.
    flushing: Mutex<()>,
}

fn shown(path: &Path) -> String {
    path.display().to_string()
}

impl Refuge {
    pub fn new(real: Arc<dyn Disk>, settings: RefugeSettings) -> Arc<Self> {
        let memory = memory_folder(settings.folder.as_deref());
        let inner = Inner {
            real,
            memory,
            unflushed: UNFLUSHED.min(settings.max_bytes / 4).max(64 * 1024),
            writers: Helpers::new("celler-disk", WRITERS, BULK_WRITERS),
            readers: Helpers::new("celler-read", READERS, 0),
            state: Mutex::new(State::new(settings.max_bytes)),
            stands: AtomicU64::new(0),
            news: Condvar::new(),
            alarm: Condvar::new(),
            attempt: Mutex::new(()),
            flushing: Mutex::new(()),
            settings,
        };
        Arc::new(Self {
            life: Arc::new(Life(Arc::new(inner))),
        })
    }

    fn inner(&self) -> &Arc<Inner> {
        &self.life.0
    }

    pub fn state(&self) -> RefugeState {
        let state = self.inner().lock();
        let at = state.folder.as_ref().map(|f| f.journal.is_some());
        RefugeState {
            ground: state.ground,
            bytes: state.bytes(),
            max_bytes: state.max_bytes,
            why: state.why.clone(),
            since: state.since,
            survives_process: match state.ground {
                Ground::Disk => at.unwrap_or(self.inner().memory.is_some()),
                _ => state.journal.is_some(),
            },
            times: state.times,
            last_flush: state.last_flush,
            worst_flush: state.worst_flush,
        }
    }

    /// 0: the disk has everything that a flush confirmed. Else the number of this
    /// stay on memory, which no other stay in this process has, of this refuge or
    /// another one. Takes no lock.
    pub fn stands(&self) -> u64 {
        self.inner().stands.load(Ordering::Acquire)
    }

    /// The longest flush since the last call of this.
    pub fn take_worst_flush(&self) -> Duration {
        std::mem::take(&mut self.inner().lock().worst_flush)
    }

    /// Whether the process before was on memory and its journal was there. It can
    /// be without changes. Records of a round beside the store do not count: what
    /// came after them may be lost.
    pub fn found_journal(&self) -> bool {
        self.inner().lock().found
    }

    /// Go on in memory from now on. Does nothing before a folder is locked. Returns when
    /// the calls of before have ended: as long as one runs, the disk is not tried.
    pub fn leave_disk(&self, why: &str) {
        let inner = self.inner();
        let mut state = inner.lock();
        inner.leave(&mut state, why);
        drop(inner.at_rest(state));
    }

    /// The same while a call hangs.
    #[cfg(test)]
    pub(crate) fn leave_disk_at_once(&self, why: &str) {
        let inner = self.inner();
        inner.leave(&mut inner.lock(), why);
    }

    /// Try the disk now, and bring it up to date when it answers. Returns when
    /// that is done or did not work.
    pub fn try_disk(&self) {
        let inner = self.inner();
        if inner.probe() == Some(true) && inner.probe() == Some(true) {
            inner.catch_up();
        }
    }

    /// The end is near: a flush that waits without a journal gets an error at this time,
    /// which is the answer. Only the first call counts.
    pub fn end_within(&self, at_most: Duration) -> Instant {
        let inner = self.inner();
        let by = Instant::now() + at_most;
        let by = *inner.lock().ends.get_or_insert(by);
        inner.news.notify_all();
        by
    }

    #[cfg(test)]
    pub(crate) fn inner_state_has_a_rename(&self) -> bool {
        let state = self.inner().lock();
        state.running > 0 && state.nodes.values().any(|n| n.unsettled == Some(u64::MAX))
    }

    /// The folder is given up for good: what only the memory has goes too. Else
    /// it would wait there for a start that never comes.
    pub fn forget_journal(&self) {
        let journal = self.inner().lock().journal.take();
        if let Some(journal) = journal {
            journal.remove();
        }
    }

    fn file(&self, node: u64, path: &Path) -> Arc<dyn DiskFile> {
        Arc::new(RefugeFile {
            life: Arc::clone(&self.life),
            node,
            path: path.to_owned(),
        })
    }
}

/// Where a refuge has its journal: this folder, or `/dev/shm`. `None`: there is no such
/// folder.
pub fn memory_folder(named: Option<&Path>) -> Option<PathBuf> {
    let Some(folder) = named else {
        return Some(PathBuf::from("/dev/shm")).filter(|folder| folder.is_dir());
    };
    let made = std::fs::create_dir_all(folder);
    if let Err(error) = &made {
        tracing::warn!(folder = %folder.display(), %error, "this folder in memory cannot be used");
    }
    made.is_ok().then(|| folder.to_owned())
}

/// Whether this folder holds a round that a machine began to write to its files
/// and did not finish. Only a refuge finishes it, at its next start.
pub fn is_half_done(folder: &Path) -> bool {
    [REDO, REDO_AT_NAMES]
        .iter()
        .any(|name| std::fs::metadata(folder.join(name)).is_ok_and(|file| file.len() > 0))
}

// ---- calls of the real disk ----

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    fn patience(&self) -> Duration {
        let started = self.lock().folder.as_ref().is_none_or(|f| f.ready);
        self.settings.stall * if started { 1 } else { PATIENCE }
    }

    fn no_answer(&self, path: &Path) -> LogError {
        let message = format!("no answer within {:?}", self.patience());
        LogError::disk(shown(path), message)
    }

    /// A question that changes nothing in the folder.
    fn plain<T: Send + 'static>(
        &self,
        path: &Path,
        ask: impl FnOnce(&dyn Disk) -> LogResult<T> + Send + 'static,
    ) -> LogResult<T> {
        let stall = self.settings.stall;
        if self.readers.stuck(stall) {
            return Err(LogError::disk(shown(path), "the disk does not answer"));
        }
        let real = Arc::clone(&self.real);
        let answer = self.readers.ask(false, stall, move || ask(&*real));
        answer.unwrap_or_else(|| Err(self.no_answer(path)))
    }

    /// A call that changes the folder. `after` runs with the state locked, when
    /// the ground is still the one it was asked on. `None`: it is another one
    /// now, or the call takes too long; then it is given up, and if that was on
    /// the disk, the disk is left.
    fn change<T: Send + 'static, R: Send + 'static>(
        self: &Arc<Self>,
        what: &str,
        bulk: bool,
        era: u64,
        call: impl FnOnce(&dyn Disk) -> T + Send + 'static,
        after: impl FnOnce(&mut State, T) -> R + Send + 'static,
    ) -> Option<R> {
        let inner = Arc::clone(self);
        // Filled while the state is locked: who gives up sees it or not.
        let answer = Arc::new(Mutex::new(None));
        let theirs = Arc::clone(&answer);
        let stall = self.patience();
        self.writers.ask(bulk, stall, move || {
            {
                let mut state = inner.lock();
                if state.era != era {
                    return;
                }
                state.running += 1;
            }
            let done = call(&*inner.real);
            let mut state = inner.lock();
            state.running -= 1;
            if state.era == era {
                *lock(&theirs) = Some(after(&mut state, done));
            }
            state.release();
            drop(state);
            inner.news.notify_all();
        });
        let mut state = self.lock();
        let answer = lock(&answer).take();
        if answer.is_none() && state.era == era {
            self.leave(&mut state, &format!("{what} took longer than {stall:?}"));
        }
        answer
    }

    /// Stand on memory from now on.
    fn leave(self: &Arc<Self>, state: &mut State, why: &str) {
        let ready = state.folder.as_ref().filter(|folder| folder.ready);
        if state.ground != Ground::Disk || ready.is_none() {
            return;
        }
        let at = ready.and_then(|folder| folder.journal.clone());
        // It is read by people who know the folder.
        let folder = ready.map(|folder| format!("{}/", folder.path.display()));
        let why = folder.map_or_else(|| why.to_owned(), |folder| why.replace(&folder, ""));
        state.ground = Ground::Memory;
        state.why.clone_from(&why);
        state.since = Some(Instant::now());
        state.times += 1;
        self.stay_on_memory();
        state.era += 1;
        state.end_renames();
        // The call that failed or hangs may have been a flush of them.
        state.names_in_doubt |= !state.touched.is_empty();
        let (lines, told) = state.dump(None);
        match at.map(|at| Journal::make(&at, &lines)) {
            Some(Ok(journal)) => state.use_journal(journal, &told),
            Some(Err(error)) => {
                tracing::error!(%error,
                    "no journal in shared memory: nothing is confirmed until the disk is back or \
                     there is room for one");
                state.journal = None;
            }
            None => state.journal = None,
        }
        state.max_bytes = self.room();
        tracing::warn!(
            why,
            survives_process = state.journal.is_some(),
            "the disk is slow or away: changes are only in memory"
        );
        self.watch(state);
        self.news.notify_all();
    }

    /// Returns when what was written so far would outlive this process: it is on the
    /// disk or in a journal. An error: the refuge ends before that.
    fn kept(&self, path: &Path) -> LogResult<()> {
        let mut state = self.lock();
        loop {
            if state.ground == Ground::Disk || state.journal.is_some() {
                return Ok(());
            }
            state.renew_journal();
            if state.journal.is_some() {
                tracing::info!("there is a journal in shared memory again");
                return Ok(());
            }
            let left = state.ends.map_or(JOURNAL_AGAIN, |by| {
                by.saturating_duration_since(Instant::now())
            });
            if left.is_zero() {
                let why = "it is away, and there was no room for a journal in shared memory";
                return Err(LogError::disk(shown(path), why));
            }
            let woken = self.news.wait_timeout(state, left.min(JOURNAL_AGAIN));
            state = woken.unwrap_or_else(PoisonError::into_inner).0;
        }
    }

    fn stay_on_memory(&self) {
        static STAYS: AtomicU64 = AtomicU64::new(0);
        let number = STAYS.fetch_add(1, Ordering::Relaxed) + 1;
        self.stands.store(number, Ordering::Release);
    }

    fn leave_when(self: &Arc<Self>, era: u64, why: &str) {
        let mut state = self.lock();
        if state.era == era {
            self.leave(&mut state, why);
        }
    }

    /// How much may be in memory. A new journal needs room beside the old one.
    fn room(&self) -> u64 {
        let free = self.memory.as_ref().and_then(|at| RealDisk.free(at).ok());
        let most = free.map_or(u64::MAX, |free| free / 2);
        self.settings.max_bytes.min(most)
    }

    /// Waits for the calls that change something, but not for one that hangs.
    fn at_rest<'a>(&'a self, state: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        wait_while(&self.news, state, self.settings.stall, |state| {
            state.queued > 0 || state.running > 0
        })
    }

    /// Changes wait while the last round of catching up is done. A disk that stops
    /// to answer ends that after one `stall`. When it answers and is too slow all
    /// the same, the round is not the last one, and work goes on for a while.
    fn settled(&self) -> MutexGuard<'_, State> {
        let state = self.lock();
        if !state.paused {
            return state;
        }
        let at_most = self.settings.stall * PATIENCE;
        let mut state = wait_while(&self.news, state, at_most, |state| state.paused);
        if state.paused {
            state.paused = false;
            state.next_pause = Some(Instant::now() + at_most * BETWEEN);
            self.news.notify_all();
        }
        state
    }
}

// ---- the lane of a file: its writes and flushes, in order ----

impl Inner {
    /// Queues work for a file. `true`: a helper has to be asked for it.
    #[must_use]
    fn queue(state: &mut State, id: u64, op: Op) -> bool {
        let Some(node) = state.nodes.get_mut(&id) else {
            return false;
        };
        node.lane.push_back(op);
        state.queued += 1;
        !std::mem::replace(&mut node.running, true)
    }

    fn work_on(self: &Arc<Self>, id: u64, bulk: bool) {
        let inner = Arc::clone(self);
        self.writers
            .submit(bulk, Box::new(move || inner.run_lane(id)));
    }

    fn run_lane(self: &Arc<Self>, id: u64) {
        let mut state = self.lock();
        loop {
            let Some(node) = state.nodes.get_mut(&id) else {
                return;
            };
            let Some(op) = node.lane.pop_front() else {
                node.running = false;
                state.tidy(id);
                state.release();
                drop(state);
                self.news.notify_all();
                return;
            };
            let handle = node.handle.clone();
            state.queued -= 1;
            let done = match handle.filter(|_| op.era == state.era) {
                // It is in memory.
                None => Ok(()),
                Some(file) => {
                    state.running += 1;
                    drop(state);
                    let done = match &op.work {
                        Work::Write { at, bytes, .. } => file.write_at(*at, bytes),
                        Work::Sync => file.sync(),
                    };
                    state = self.lock();
                    state.running -= 1;
                    self.has_done(&mut state, id, &op, done)
                }
            };
            if let Some(ticket) = &op.ticket {
                ticket.answer(done);
            }
        }
    }

    fn has_done(
        self: &Arc<Self>,
        state: &mut State,
        id: u64,
        op: &Op,
        done: LogResult<()>,
    ) -> LogResult<()> {
        if state.era != op.era {
            // The end of a call that nobody waits for any more.
            return Ok(());
        }
        match (&op.work, done) {
            (Work::Write { at, bytes, .. }, Ok(())) => {
                if let Some(node) = state.nodes.get_mut(&id) {
                    node.real_len = node.real_len.max(at + bytes.len() as u64);
                }
            }
            (Work::Write { at, append, .. }, Err(full @ LogError::Full(_))) if *append => {
                // The disk is there and has no room: that is for the caller.
                state.forget(id, |extents| extents.forget_one(op.seq));
                if let Some(node) = state.nodes.get_mut(&id) {
                    node.len = Some(*at);
                }
                return Err(full);
            }
            (Work::Sync, Ok(())) => state.bytes_flushed(id, op.seq),
            (_, Err(error)) => self.leave(state, &error.to_string()),
        }
        Ok(())
    }

    /// `whole`: what the caller wants to write in all; `None` once a part of it
    /// is written.
    fn write(
        self: &Arc<Self>,
        id: u64,
        at: u64,
        bytes: Bytes,
        whole: Option<u64>,
    ) -> LogResult<()> {
        let size = bytes.len() as u64;
        let mut state = self.settled();
        if state.ground == Ground::Disk {
            let node = state.nodes.get(&id);
            let held = node.map_or(0, |node| node.extents.cost());
            if held > 0 && held + size > self.unflushed {
                let nameless = node.is_some_and(|node| node.unsettled.is_some());
                drop(state);
                self.sync(id)?;
                if nameless {
                    // Its bytes are remembered until its name is flushed too.
                    let _ = self.sync_names();
                }
                state = self.settled();
            }
        }
        let seq = state.tick();
        let (era, on_disk) = (state.era, state.ground == Ground::Disk);
        let Some(node) = state.nodes.get_mut(&id) else {
            return Err(LogError::disk("a file", "it is closed"));
        };
        let length = node.len.unwrap_or_default();
        if !on_disk {
            if node.name.is_some() {
                let mut lines = Vec::with_capacity(2);
                if !node.told {
                    let file = Record::File {
                        node: id,
                        real: node.real.clone(),
                        zeros: node.fresh,
                        len: node.len,
                    };
                    lines.push(Line { seq, record: file });
                }
                let bytes = bytes.clone();
                let record = Record::Write {
                    node: id,
                    at,
                    bytes,
                };
                lines.push(Line { seq, record });
                state.note(&lines, whole)?;
                if let Some(node) = state.nodes.get_mut(&id) {
                    node.told = true;
                }
            }
            state.put(id, at, bytes, seq);
            return Ok(());
        }
        if node.handle.is_none() {
            // It lost its name while the disk was away: nobody needs it there.
            state.put(id, at, bytes, seq);
            return Ok(());
        }
        // A longer file needs room, and whether there is any is the caller's
        // business. All other errors are not: they are known at the flush.
        let grows = at + size > length;
        node.grows |= grows;
        let bulk = node.grows;
        let ticket = grows.then(Ticket::new);
        state.put(id, at, bytes.clone(), seq);
        let op = Op {
            era,
            seq,
            work: Work::Write {
                at,
                bytes,
                append: at >= length,
            },
            ticket: ticket.clone(),
        };
        let ask = Self::queue(&mut state, id, op);
        drop(state);
        if ask {
            self.work_on(id, bulk);
        }
        match ticket {
            Some(ticket) => self.wait_for(&ticket, era, "a write"),
            None => Ok(()),
        }
    }

    fn wait_for(
        self: &Arc<Self>,
        ticket: &Ticket<LogResult<()>>,
        era: u64,
        what: &str,
    ) -> LogResult<()> {
        let stall = self.settings.stall;
        if let Some(done) = ticket.wait(stall) {
            return done;
        }
        let mut state = self.lock();
        // It may have ended just now.
        if let Some(done) = ticket.take() {
            return done;
        }
        if state.era == era {
            self.leave(&mut state, &format!("{what} took longer than {stall:?}"));
        }
        Ok(())
    }

    /// Ends when the disk has the file, or the disk was left: then see [`Self::kept`].
    fn sync(self: &Arc<Self>, id: u64) -> LogResult<()> {
        let begin = Instant::now();
        let ticket = Ticket::new();
        let mut state = self.lock();
        let (era, seq) = (state.era, state.seq);
        let node = state.nodes.get(&id);
        let Some(node) = node.filter(|node| node.handle.is_some()) else {
            return Ok(());
        };
        if state.ground != Ground::Disk {
            return Ok(());
        }
        let bulk = node.grows;
        let op = Op {
            era,
            seq,
            work: Work::Sync,
            ticket: Some(Arc::clone(&ticket)),
        };
        let ask = Self::queue(&mut state, id, op);
        drop(state);
        if ask {
            self.work_on(id, bulk);
        }
        let done = self.wait_for(&ticket, era, "a flush");
        let took = begin.elapsed();
        let mut state = self.lock();
        state.last_flush = took;
        state.worst_flush = state.worst_flush.max(took);
        done
    }

    fn read(
        &self,
        id: u64,
        path: &Path,
        at: u64,
        into: &mut [u8],
        uncached: bool,
    ) -> LogResult<()> {
        let end = at + into.len() as u64;
        let (pieces, file, on_disk) = {
            let state = self.lock();
            let Some(node) = state.nodes.get(&id) else {
                return Err(LogError::disk(shown(path), "it is closed"));
            };
            if end > node.len.unwrap_or_default() {
                return Err(LogError::disk(shown(path), "the file ends before"));
            }
            let file = node.handle.clone().filter(|_| node.fresh.is_none());
            // Taken before the disk is read: what a flush takes from here in the
            // meantime is on the disk then.
            let pieces = node.extents.over(at, end);
            if file.is_none() && node.fresh.is_none() && hole(&pieces, at, end).is_some() {
                return Err(LogError::disk(shown(path), "it is not open on the disk"));
            }
            (pieces, file, node.real_len)
        };
        if let Some((from, to)) = hole(&pieces, at, end) {
            let to_disk = if file.is_some() { on_disk } else { 0 };
            let there = to.min(to_disk).max(from);
            if let Some(file) = file.filter(|_| there > from) {
                let size = (there - from) as usize;
                let read = self.plain(path, move |_| {
                    let mut bytes = vec![0; size];
                    if uncached {
                        file.read_at_uncached(from, &mut bytes)?;
                    } else {
                        file.read_at(from, &mut bytes)?;
                    }
                    Ok(bytes)
                })?;
                into[(from - at) as usize..(there - at) as usize].copy_from_slice(&read);
            }
            into[(there - at) as usize..(to - at) as usize].fill(0);
        }
        for (begin, bytes) in pieces {
            let from = (begin - at) as usize;
            into[from..from + bytes.len()].copy_from_slice(&bytes);
        }
        Ok(())
    }

    /// Fills a new file from its first piece on, each piece flushed: zeros by the
    /// hundreds of megabytes would hold up the flushes of everybody else.
    fn fill(
        self: &Arc<Self>,
        file: &Arc<dyn DiskFile>,
        size: u64,
        era: u64,
    ) -> Option<LogResult<()>> {
        let mut at = PIECE;
        if size <= at {
            return Some(Ok(()));
        }
        let empty = Bytes::from(vec![0; PIECE as usize]);
        while at < size {
            let piece = empty.slice(..(size - at).min(PIECE) as usize);
            let (file, from) = (Arc::clone(file), at);
            let write = move |_: &dyn Disk| {
                file.write_at(from, &piece)?;
                file.sync()
            };
            let done = self.change("the filling of a new file", true, era, write, |_, done| {
                done
            })?;
            if done.is_err() {
                return Some(done);
            }
            at += PIECE;
        }
        Some(Ok(()))
    }
}

struct RefugeFile {
    life: Arc<Life>,
    node: u64,
    /// The name it was opened with.
    path: PathBuf,
}

impl RefugeFile {
    fn read(&self, offset: u64, into: &mut [u8], uncached: bool) -> LogResult<()> {
        let mut at = offset;
        for piece in into.chunks_mut(PIECE as usize) {
            self.life
                .0
                .read(self.node, &self.path, at, piece, uncached)?;
            at += piece.len() as u64;
        }
        Ok(())
    }
}

impl DiskFile for RefugeFile {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> LogResult<()> {
        let mut at = offset;
        let mut whole = Some(bytes.len() as u64);
        for piece in bytes.chunks(PIECE as usize) {
            let held = Bytes::copy_from_slice(piece);
            self.life.0.write(self.node, at, held, whole.take())?;
            at += piece.len() as u64;
        }
        Ok(())
    }

    fn read_at(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.read(offset, into, false)
    }

    fn read_at_uncached(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.read(offset, into, true)
    }

    fn sync(&self) -> LogResult<()> {
        self.life.0.sync(self.node)?;
        self.life.0.kept(&self.path)
    }

    fn len(&self) -> LogResult<u64> {
        let state = self.life.0.lock();
        let node = state.nodes.get(&self.node);
        Ok(node.and_then(|node| node.len).unwrap_or_default())
    }
}

impl Drop for RefugeFile {
    fn drop(&mut self) {
        let inner = &self.life.0;
        let mut state = inner.lock();
        let (era, seq, on_disk) = (state.era, state.seq, state.ground == Ground::Disk);
        let Some(node) = state.nodes.get_mut(&self.node) else {
            return;
        };
        node.users -= 1;
        if node.users > 0 {
            return;
        }
        let (bulk, id) = (node.grows, self.node);
        let waits = match node.flushed {
            Some(flushed) => node.extents.after(flushed).next().is_some(),
            None => node.fresh.is_some() || !node.extents.is_empty(),
        };
        let ask = on_disk && waits && node.name.is_some() && node.handle.is_some() && {
            // Nobody will flush it any more, and it is remembered until then.
            let op = Op {
                era,
                seq,
                work: Work::Sync,
                ticket: None,
            };
            Inner::queue(&mut state, id, op)
        };
        state.tidy(id);
        drop(state);
        if ask {
            inner.work_on(id, bulk);
        }
    }
}

// ---- names ----

impl Inner {
    /// What the disk did not take counts from the memory. An error only says that this
    /// process has too many open files: that is no reason to leave the disk.
    fn sync_names(self: &Arc<Self>) -> LogResult<()> {
        let _one = lock(&self.flushing);
        let (era, seq) = {
            let state = self.lock();
            if state.ground != Ground::Disk {
                return Ok(());
            }
            (state.era, state.seq)
        };
        let folder = self.path_of("");
        let inner = Arc::clone(self);
        let done = self.change(
            "a flush of the folder",
            false,
            era,
            move |disk| disk.sync_dir(&folder),
            move |state, done| {
                match done {
                    Ok(()) => state.names_flushed(seq),
                    Err(LogError::NoHandles(_)) => return done,
                    Err(error) => inner.leave(state, &error.to_string()),
                }
                Ok(())
            },
        );
        done.unwrap_or(Ok(()))
    }
}

impl Refuge {
    fn open_ours(&self, name: &str, path: &Path) -> LogResult<Arc<dyn DiskFile>> {
        let inner = self.inner();
        // Names can move on the disk while a file is opened there.
        for _ in 0..5 {
            let (id, real, moves) = {
                let mut state = inner.lock();
                let moves = state.moves;
                let Some(&id) = state.names.get(name) else {
                    return Err(LogError::NotFound(shown(path)));
                };
                let Some(node) = state.nodes.get_mut(&id) else {
                    return Err(LogError::NotFound(shown(path)));
                };
                if node.handle.is_some() || node.fresh.is_some() {
                    node.users += 1;
                    return Ok(self.file(id, path));
                }
                (id, node.real.clone(), moves)
            };
            let folder = path.parent().unwrap_or(Path::new("")).to_owned();
            let opened = inner.plain(path, move |disk| {
                for name in &real {
                    match disk.open(&folder.join(name)) {
                        Ok(file) => {
                            let length = file.len()?;
                            return Ok((file, length));
                        }
                        Err(LogError::NotFound(_)) => {}
                        Err(error) => return Err(error),
                    }
                }
                Err(LogError::NotFound(shown(&folder)))
            });
            let mut state = inner.lock();
            if state.moves != moves {
                continue;
            }
            let (file, length) = match opened {
                Ok(opened) => opened,
                Err(LogError::NotFound(_)) => return Err(LogError::NotFound(shown(path))),
                Err(error) => return Err(error),
            };
            if let Some(node) = state.nodes.get_mut(&id) {
                node.handle.get_or_insert(file);
                node.real_len = node.real_len.max(length);
                if node.len.is_none() {
                    // The journal has to learn it before the next write.
                    node.len = Some(length);
                    node.told = false;
                }
                node.users += 1;
                return Ok(self.file(id, path));
            }
        }
        Err(LogError::disk(
            shown(path),
            "its name does not come to rest",
        ))
    }

    /// An error that is about one file: the disk works otherwise. Anything else
    /// is the end of this ground.
    fn is_about_one_file(&self, error: &LogError, era: u64) -> bool {
        let inner = self.inner();
        if !matches!(error, LogError::Disk { .. }) || inner.probe() != Some(false) {
            return true;
        }
        inner.leave_when(era, &error.to_string());
        false
    }

    fn create_ours(&self, name: &str, path: &Path, size: u64) -> LogResult<Arc<dyn DiskFile>> {
        let inner = self.inner();
        loop {
            let mut state = inner.settled();
            if state.names.contains_key(name) {
                return Err(LogError::disk(shown(path), "the name is taken"));
            }
            if state.may_come_back(name) {
                drop(state);
                inner.sync_names()?;
                continue;
            }
            let id = state.new_node();
            let new = Node {
                users: 1,
                fresh: Some(size),
                len: Some(size),
                real_len: size,
                told: true,
                ..Node::default()
            };
            if state.ground != Ground::Disk {
                let seq = state.tick();
                let file = Record::File {
                    node: id,
                    real: Vec::new(),
                    zeros: Some(size),
                    len: Some(size),
                };
                let named = Record::Name {
                    name: name.to_owned(),
                    node: id,
                };
                let lines = [file, named].map(|record| Line { seq, record });
                state.note(&lines, Some(0))?;
                state.nodes.insert(id, new);
                state.set_name(id, name);
                return Ok(self.file(id, path));
            }
            state.touch(name);
            let era = state.era;
            drop(state);
            let bulk = size > PIECE;
            let (to, known) = (path.to_owned(), name.to_owned());
            let made = inner.change(
                "the making of a file",
                bulk,
                era,
                move |disk| disk.create(&to, size.min(PIECE)),
                move |state, made| {
                    made.inspect(|file| {
                        let handle = Some(Arc::clone(file));
                        let real = vec![known.clone()];
                        let new = Node {
                            handle,
                            real,
                            unsettled: Some(state.tick()),
                            told: false,
                            ..new
                        };
                        state.nodes.insert(id, new);
                        state.set_name(id, &known);
                    })
                },
            );
            let handle = match made {
                None => continue,
                Some(Ok(handle)) => handle,
                Some(Err(error)) if self.is_about_one_file(&error, era) => return Err(error),
                Some(Err(_)) => continue,
            };
            let file = self.file(id, path);
            match inner.fill(&handle, size, era) {
                Some(Err(error @ LogError::Full(_))) => {
                    // Half a file would only take room.
                    let _ = self.remove_ours(name, path);
                    return Err(error);
                }
                Some(Err(error)) => inner.leave_when(era, &error.to_string()),
                Some(Ok(())) | None => {}
            }
            return Ok(file);
        }
    }

    fn rename_ours(&self, from: (&str, &Path), to: (&str, &Path)) -> LogResult<()> {
        let inner = self.inner();
        let mut begun = None;
        loop {
            let mut state = inner.settled();
            if begun.is_some() && state.names.get(to.0).copied() == begun {
                // The disk was left in the middle of it: see `end_renames`.
                return Ok(());
            }
            let Some(&id) = state.names.get(from.0) else {
                return Err(LogError::NotFound(shown(from.1)));
            };
            if from.0 == to.0 {
                return Ok(());
            }
            let (a, b) = (from.0.to_owned(), to.0.to_owned());
            if state.ground != Ground::Disk {
                let seq = state.tick();
                let record = Record::Rename { from: a, to: b };
                state.note(&[Line { seq, record }], Some(0))?;
                state.rename(id, from.0, to.0);
                return Ok(());
            }
            if state.may_come_back(to.0) {
                drop(state);
                inner.sync_names()?;
                continue;
            }
            state.touch(from.0);
            state.touch(to.0);
            state.moves += 1;
            if let Some(node) = state.nodes.get_mut(&id) {
                // Which of them, nobody knows before the folder is flushed. The first
                // that is there is it: `b` can still be the file that had it before.
                if node.real.last() != Some(&a) {
                    node.real = vec![a.clone()];
                }
                node.real.push(b.clone());
                node.unsettled = Some(u64::MAX);
            }
            begun = Some(id);
            let era = state.era;
            drop(state);
            let (old, new) = (from.1.to_owned(), to.1.to_owned());
            let done = inner.change(
                "a rename",
                false,
                era,
                move |disk| disk.rename(&old, &new),
                move |state, done| {
                    if done.is_ok() {
                        state.rename(id, &a, &b);
                        state.moves += 1;
                        let seq = state.tick();
                        if let Some(node) = state.nodes.get_mut(&id) {
                            node.unsettled = Some(seq);
                        }
                    } else if matches!(done, Err(LogError::NotFound(_))) {
                        let seq = state.tick();
                        if let Some(node) = state.nodes.get_mut(&id) {
                            node.real.pop();
                            node.unsettled = Some(seq);
                        }
                    }
                    done
                },
            );
            match done {
                None => {}
                Some(Ok(())) => return Ok(()),
                Some(Err(error @ LogError::NotFound(_))) => return Err(error),
                Some(Err(error)) => inner.leave_when(era, &error.to_string()),
            }
        }
    }

    fn remove_ours(&self, name: &str, path: &Path) -> LogResult<()> {
        let inner = self.inner();
        loop {
            let mut state = inner.settled();
            if !state.names.contains_key(name) {
                return Err(LogError::NotFound(shown(path)));
            }
            let known = name.to_owned();
            if state.ground != Ground::Disk {
                let seq = state.tick();
                let record = Record::Remove { name: known };
                // Also when the memory is full: it makes room.
                state.note(&[Line { seq, record }], None)?;
                state.remove(name);
                return Ok(());
            }
            state.touch(name);
            let era = state.era;
            drop(state);
            let gone = path.to_owned();
            let done = inner.change(
                "a removal",
                false,
                era,
                move |disk| disk.remove(&gone),
                move |state, done| {
                    if matches!(done, Ok(()) | Err(LogError::NotFound(_))) {
                        state.remove(&known);
                    }
                    done
                },
            );
            match done {
                None => {}
                Some(Ok(())) => return Ok(()),
                Some(Err(error)) if self.is_about_one_file(&error, era) => return Err(error),
                Some(Err(_)) => {}
            }
        }
    }
}

impl Disk for Refuge {
    fn create_dir_all(&self, path: &Path) -> LogResult<()> {
        {
            let state = self.inner().lock();
            if state.is_folder(path) && state.ground != Ground::Disk {
                return Ok(());
            }
        }
        let folder = path.to_owned();
        self.inner()
            .plain(path, move |disk| disk.create_dir_all(&folder))
    }

    fn lock(&self, path: &Path) -> LogResult<Box<dyn DiskLock>> {
        let inner = self.inner();
        let handed_out = || {
            Box::new(RefugeLock {
                life: Arc::clone(&self.life),
                path: path.to_owned(),
            })
        };
        {
            let mut state = inner.lock();
            if state.is_folder(path) && state.ground != Ground::Disk {
                match state.locks.get_mut(path) {
                    Some(held) if !held.handed => {
                        held.handed = true;
                        drop(state);
                        return Ok(handed_out());
                    }
                    _ => return Err(LogError::Locked(shown(path))),
                }
            }
        }
        let folder = path.to_owned();
        let held = inner.plain(path, move |disk| disk.lock(&folder))?;
        {
            let mut state = inner.lock();
            let elsewhere = state.folder.as_ref().is_some_and(|f| f.path != path);
            if elsewhere {
                state = inner.at_rest(state);
            }
            let mut nodes = state.nodes.values();
            let in_use = nodes.any(|node| node.name.is_some() && node.users > 0)
                || state.queued > 0
                || state.running > 0;
            if elsewhere && (state.ground != Ground::Disk || in_use) {
                tracing::warn!(folder = %path.display(),
                    "this folder has no refuge: the refuge looks after another one");
                return Ok(held);
            }
            let held = Held {
                _lock: held,
                handed: true,
            };
            state.locks.insert(path.to_owned(), held);
        }
        // From here on the lock goes when this is dropped, also after an error.
        let lock = handed_out();
        inner.start(path)?;
        Ok(lock)
    }

    fn create(&self, path: &Path, size: u64) -> LogResult<Arc<dyn DiskFile>> {
        let ours = self.inner().lock().ours(path);
        if let Some(name) = ours {
            return self.create_ours(&name, path, size);
        }
        self.inner().real.create(path, size)
    }

    fn open(&self, path: &Path) -> LogResult<Arc<dyn DiskFile>> {
        let ours = self.inner().lock().ours(path);
        if let Some(name) = ours {
            return self.open_ours(&name, path);
        }
        self.inner().real.open(path)
    }

    fn exists(&self, path: &Path) -> LogResult<bool> {
        {
            let state = self.inner().lock();
            if let Some(name) = state.ours(path) {
                return Ok(state.names.contains_key(&name));
            }
        }
        let file = path.to_owned();
        self.inner().plain(path, move |disk| disk.exists(&file))
    }

    fn list(&self, path: &Path) -> LogResult<Vec<PathBuf>> {
        {
            let state = self.inner().lock();
            if state.is_folder(path) {
                return Ok(state.names.keys().map(|name| path.join(name)).collect());
            }
        }
        let folder = path.to_owned();
        self.inner().plain(path, move |disk| disk.list(&folder))
    }

    fn rename(&self, from: &Path, to: &Path) -> LogResult<()> {
        let ours = {
            let state = self.inner().lock();
            state.ours(from).zip(state.ours(to))
        };
        if let Some((a, b)) = ours {
            return self.rename_ours((&a, from), (&b, to));
        }
        self.inner().real.rename(from, to)
    }

    fn remove(&self, path: &Path) -> LogResult<()> {
        let ours = self.inner().lock().ours(path);
        if let Some(name) = ours {
            return self.remove_ours(&name, path);
        }
        self.inner().real.remove(path)
    }

    fn sync_dir(&self, path: &Path) -> LogResult<()> {
        let ours = self.inner().lock().is_folder(path);
        if ours {
            self.inner().sync_names()?;
            return self.inner().kept(path);
        }
        self.inner().real.sync_dir(path)
    }

    /// On memory: how much still fits there.
    fn free(&self, path: &Path) -> LogResult<u64> {
        {
            let state = self.inner().lock();
            if state.ground != Ground::Disk {
                return Ok(state.max_bytes.saturating_sub(state.bytes()));
            }
        }
        let folder = path.to_owned();
        self.inner().plain(path, move |disk| disk.free(&folder))
    }
}

struct RefugeLock {
    life: Arc<Life>,
    path: PathBuf,
}

impl DiskLock for RefugeLock {}

impl Drop for RefugeLock {
    fn drop(&mut self) {
        let inner = &self.life.0;
        let mut state = inner.lock();
        let current = state.folder.as_ref().is_some_and(|f| f.path == self.path);
        if !current && state.running == 0 {
            state.locks.remove(&self.path);
            return;
        }
        if state.ground == Ground::Disk {
            // The next holder must not meet a write of this one.
            state = inner.at_rest(state);
        }
        if let Some(held) = state.locks.get_mut(&self.path) {
            held.handed = false;
        }
        state.release();
    }
}

// ---- a start ----

impl Inner {
    fn path_of(&self, name: &str) -> PathBuf {
        let state = self.lock();
        let folder = state.folder.as_ref().map(|folder| folder.path.join(name));
        folder.unwrap_or_else(|| PathBuf::from(name))
    }

    /// Reads the folder, ends a round of catching up that a stop cut short, and
    /// looks for a journal.
    fn start(self: &Arc<Self>, path: &Path) -> LogResult<()> {
        let _one = lock(&self.attempt);
        {
            let mut state = self.lock();
            state.reset();
            state.folder = Some(Root {
                path: path.to_owned(),
                id: [0; 16],
                journal: None,
                ready: false,
            });
        }
        let begun = self.begin(path);
        if begun.is_err() {
            let mut state = self.lock();
            state.reset();
            state.ground = Ground::Disk;
            self.stands.store(0, Ordering::Release);
        }
        begun
    }

    /// One call at the start, when there is no memory to go to yet.
    fn first<T: Send + 'static>(
        self: &Arc<Self>,
        path: &Path,
        call: impl FnOnce(&dyn Disk) -> LogResult<T> + Send + 'static,
    ) -> LogResult<T> {
        let era = self.lock().era;
        let done = self.change("a call", false, era, call, |_, done| done);
        done.unwrap_or_else(|| Err(self.no_answer(path)))
    }

    fn names_in(self: &Arc<Self>, path: &Path) -> LogResult<Vec<String>> {
        let folder = path.to_owned();
        let there = self.first(path, move |disk| disk.list(&folder))?;
        Ok(there
            .iter()
            .filter_map(|path| path.file_name()?.to_str().map(str::to_owned))
            .collect())
    }

    fn begin(self: &Arc<Self>, path: &Path) -> LogResult<()> {
        let mut names = self.names_in(path)?;
        let there = |name: &str| names.iter().any(|n| n == name);
        let known = match there(ID) {
            true => Some(self.read_id(path)?),
            false => None,
        };
        // Also one that is there. The disk may never have got it, and with another id
        // the journal would be that of another folder.
        let id = known.unwrap_or_else(|| *uuid::Uuid::new_v4().as_bytes());
        let id = match self.write_id(path, id) {
            Ok(()) => Some(id),
            Err(LogError::Full(_)) if known.is_some() => {
                let folder = path.to_owned();
                self.first(path, move |disk| disk.sync_dir(&folder))?;
                known
            }
            Err(error @ LogError::Full(_)) => {
                tracing::warn!(%error, "without room for its id this folder has no journal");
                None
            }
            Err(error) => return Err(error),
        };
        let mut redo = None;
        for (name, at_names) in [(REDO, false), (REDO_AT_NAMES, true)] {
            if redo.is_none() && there(name) {
                let plan = self.read_redo(&path.join(name))?;
                redo = plan.map(|plan| (plan, at_names));
            }
        }
        let redo_there = there(REDO) || there(REDO_AT_NAMES);
        // A stage of another round must not be taken for one of the next.
        let numbers = names.iter().filter_map(|n| n.strip_prefix(STAGE));
        let staged: Option<u64> = numbers.filter_map(|n| n.parse().ok()).max();
        {
            let mut state = self.lock();
            state.next_node = state.next_node.max(staged.map_or(0, |n| n + 1));
        }
        let plan = match redo {
            None => None,
            Some((plan, at_names)) => {
                tracing::warn!(folder = %path.display(), files = plan.items.len(),
                    "a stop cut the catching up short; it is done to its end");
                let plan = self
                    .end_round(plan, at_names)
                    .map_err(|why| LogError::disk(shown(path), why))?;
                self.lock().unfinished = None;
                names = self.names_in(path)?;
                Some(plan)
            }
        };
        names.retain(|name| !name.starts_with(OWN));

        let at = match (&self.memory, id) {
            (Some(memory), Some(_)) => Some(memory.join(self.journal_name(path)?)),
            _ => None,
        };
        let id = id.unwrap_or_default();
        let lines = match &at {
            Some(at) => find_journal(at, id)?,
            None => Vec::new(),
        };

        // Also one without changes: that process was on memory and lost nothing.
        let found = !lines.is_empty();
        if !found {
            self.flush_all(path, &names)?;
        }
        let on_disk = {
            let mut state = self.lock();
            state.load(&names, plan.as_deref(), lines);
            state.folder = Some(Root {
                path: path.to_owned(),
                id,
                journal: at.clone(),
                ready: true,
            });
            // A removal of that process may not have come to the disk.
            state.leftover = redo_there || staged.is_some() || found;
            state.max_bytes = self.settings.max_bytes;
            state.why.clear();
            state.since = None;
            let on_disk = !found && state.is_clean();
            state.found = found;
            if !on_disk {
                self.stand_on_journal(&mut state, at.as_deref())?;
            }
            on_disk
        };
        // The records of a round go after that: the journal begins behind them now.
        // On memory they wait for the disk like everything else.
        if !on_disk {
            return Ok(());
        }
        if let Some(at) = &at {
            Journal::remove_at(at);
        }
        self.clean().map_err(|why| LogError::disk(shown(path), why))
    }

    /// What the process before had only in memory is there again.
    fn stand_on_journal(self: &Arc<Self>, state: &mut State, at: Option<&Path>) -> LogResult<()> {
        if let Some(at) = at {
            // The old one stays when this fails, and nothing was started.
            let (lines, told) = state.dump(None);
            let journal = Journal::make(at, &lines)?;
            state.use_journal(journal, &told);
        }
        // Nobody knows here why that process was on memory.
        state.names_in_doubt = true;
        state.ground = Ground::Memory;
        state.times += 1;
        self.stay_on_memory();
        state.why = "the process before had changes that were only in memory".to_owned();
        state.since = Some(Instant::now());
        state.max_bytes = self.room();
        tracing::warn!(
            bytes = state.bytes(),
            "a journal in shared memory was found and is used"
        );
        self.watch(state);
        Ok(())
    }

    fn read_id(self: &Arc<Self>, path: &Path) -> LogResult<[u8; 16]> {
        let file = path.join(ID);
        self.first(path, move |disk| {
            let mut id = [0; 16];
            disk.open(&file)?.read_at(0, &mut id)?;
            Ok(id)
        })
    }

    fn write_id(self: &Arc<Self>, path: &Path, id: [u8; 16]) -> LogResult<()> {
        let (new, file, folder) = (path.join(NEW), path.join(ID), path.to_owned());
        self.first(path, move |disk| {
            // The disk must not know one from an earlier try any more, also when nobody
            // sees it: else that one could get the name below.
            if !disk.exists(&new)? {
                drop(disk.create(&new, 0)?);
            }
            disk.remove(&new)?;
            disk.sync_dir(&folder)?;
            let made = disk.create(&new, 0)?;
            let written = made.write_at(0, &id).and_then(|()| made.sync());
            if let Err(error) = written {
                let _ = disk.remove(&new);
                return Err(error);
            }
            disk.rename(&new, &file)?;
            disk.sync_dir(&folder)
        })
    }

    /// What the process before wrote and did not flush is only in the system's cache.
    /// This one would answer for it, and has no copy.
    fn flush_all(self: &Arc<Self>, path: &Path, names: &[String]) -> LogResult<()> {
        for name in names {
            let file = path.join(name);
            self.first(path, move |disk| match disk.open(&file) {
                Ok(file) => file.sync(),
                // A folder, or not for us: nobody asks for its bytes here.
                Err(_) => Ok(()),
            })?;
        }
        Ok(())
    }

    /// The stores of one memory folder are told apart by their real paths.
    fn journal_name(self: &Arc<Self>, path: &Path) -> LogResult<String> {
        let folder = path.to_owned();
        let real = self.first(path, move |_| {
            Ok(std::fs::canonicalize(&folder).unwrap_or(folder))
        })?;
        let hash = xxhash_rust::xxh3::xxh3_128(real.as_os_str().as_encoded_bytes());
        Ok(format!("celler-refuge-{hash:032x}"))
    }

    /// `None`: an empty file, on its way out.
    fn read_redo(self: &Arc<Self>, path: &Path) -> LogResult<Option<Plan>> {
        let name = path.to_owned();
        let (file, size) = self.first(path, move |disk| {
            let file = disk.open(&name)?;
            let size = file.len()?;
            Ok((file, size))
        })?;
        if size == 0 {
            return Ok(None);
        }
        let mut bytes = Vec::new();
        while (bytes.len() as u64) < size {
            let at = bytes.len() as u64;
            let part = (size - at).min(PIECE) as usize;
            let file = Arc::clone(&file);
            let read = self.first(path, move |_| {
                let mut bytes = vec![0; part];
                file.read_at(at, &mut bytes)?;
                Ok(bytes)
            })?;
            bytes.extend_from_slice(&read);
        }
        let plan = Plan::read(decode(&bytes));
        let damage = || LogError::damage(shown(path), "its records are not whole");
        plan.ok_or_else(damage).map(Some)
    }
}

/// The records of the journal of this folder.
fn find_journal(at: &Path, id: [u8; 16]) -> LogResult<Vec<Line>> {
    let Some(lines) = Journal::read(at)? else {
        return Ok(Vec::new());
    };
    match lines.first().map(|line| &line.record) {
        Some(Record::Head { layout, .. }) if *layout != LAYOUT => Err(LogError::Refused(format!(
            "{} was written by another version",
            at.display()
        ))),
        Some(Record::Head { id: theirs, .. }) if *theirs == id => Ok(lines),
        _ => {
            Journal::set_aside(at);
            Ok(Vec::new())
        }
    }
}

// ---- the way back to the disk ----

type Done<T> = Result<T, String>;

/// Where a round begins: a part of it may have been done before.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Begin {
    Records,
    /// The records are beside the store.
    Files,
    /// The files have their bytes.
    Names,
}

impl Inner {
    /// Starts the thread that tries the disk, or wakes it.
    fn watch(self: &Arc<Self>, state: &mut State) {
        if !state.prober {
            let inner = Arc::clone(self);
            let thread = std::thread::Builder::new()
                .name("celler-probe".to_owned())
                .spawn(move || inner.try_again_and_again());
            match thread {
                Ok(_) => state.prober = true,
                Err(error) => tracing::error!(%error, "nobody will try the disk again"),
            }
        }
        self.alarm.notify_all();
    }

    fn try_again_and_again(self: &Arc<Self>) {
        let mut good = 0;
        loop {
            let mut state = self.lock();
            while state.ground == Ground::Disk && !state.closing {
                good = 0;
                state = self
                    .alarm
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            let pause = self.settings.probe;
            let waited = self
                .alarm
                .wait_timeout_while(state, pause, |state| !state.closing);
            let (state, _) = waited.unwrap_or_else(PoisonError::into_inner);
            if state.closing {
                return;
            }
            drop(state);
            good = if self.probe() == Some(true) {
                good + 1
            } else {
                0
            };
            if good >= 2 {
                good = 0;
                self.catch_up();
            }
        }
    }

    /// Whether the disk takes a small file, flushes it and gives it back. `None`: this
    /// process has too many open files, and that says nothing about the disk.
    fn probe(self: &Arc<Self>) -> Option<bool> {
        let (era, seq) = {
            let mut state = self.lock();
            let stuck = state.ground != Ground::Disk && state.running > 0;
            if stuck || state.closing || state.folder.is_none() {
                return Some(false);
            }
            (state.era, state.tick())
        };
        let path = self.path_of(PROBE);
        let probe = move |disk: &dyn Disk| -> LogResult<bool> {
            if disk.exists(&path)? {
                disk.remove(&path)?;
            }
            let text = [seq.to_le_bytes(); 64];
            let text = text.as_flattened();
            let file = disk.create(&path, 0)?;
            file.write_at(0, text)?;
            file.sync()?;
            let mut read = vec![0; text.len()];
            file.read_at_uncached(0, &mut read)?;
            disk.remove(&path)?;
            Ok(read == text)
        };
        match self.change("a small file", false, era, probe, |_, done| done) {
            Some(Err(LogError::NoHandles(_))) => None,
            done => Some(matches!(done, Some(Ok(true)))),
        }
    }

    fn catch_up(self: &Arc<Self>) {
        let _one = lock(&self.attempt);
        {
            let mut state = self.lock();
            if state.ground == Ground::Disk || state.closing {
                return;
            }
            // A call from before may still write when it wakes up.
            if state.running > 0 {
                return;
            }
            state.ground = Ground::CatchingUp;
            state.attempting = true;
        }
        let done = self.rounds();
        let mut state = self.lock();
        state.attempting = false;
        state.paused = false;
        match done {
            Ok(()) => tracing::info!("the disk has everything again"),
            Err(why) => {
                state.ground = Ground::Memory;
                tracing::warn!(why, "the disk did not catch up; changes stay in memory");
                state.why = why;
            }
        }
        state.release();
        drop(state);
        self.news.notify_all();
    }

    /// Round after round until nothing is left. Changes wait for the last one: see
    /// [`Self::settled`].
    fn rounds(self: &Arc<Self>) -> Done<()> {
        for round in 0..ROUNDS {
            self.clean()?;
            let (mut plan, begin, in_doubt) = {
                let mut state = self.lock();
                let in_doubt = state.names_in_doubt;
                if let Some((plan, at_names)) = state.unfinished.clone() {
                    if in_doubt {
                        let plan = state.renewed(&plan, at_names);
                        (Arc::new(plan), Begin::Records, true)
                    } else if at_names {
                        (plan, Begin::Names, false)
                    } else {
                        (plan, Begin::Records, false)
                    }
                } else if state.is_clean() {
                    land(&mut state);
                    self.stands.store(0, Ordering::Release);
                    return Ok(());
                } else {
                    let plan = state.plan();
                    let little = state.live < LAST_ROUND.min(state.max_bytes / 4)
                        && plan.items.len() <= LAST_FILES;
                    let again = state.next_pause.is_none_or(|at| Instant::now() >= at);
                    state.paused |= again && (little || round >= FREE_ROUNDS);
                    (Arc::new(plan), Begin::Records, in_doubt)
                }
            };
            if in_doubt {
                plan = Arc::new(self.secure(&plan)?);
            }
            self.apply(&plan, begin)?;
            self.finish(&plan)?;
        }
        Err("changes come faster than the disk takes them".to_owned())
    }

    /// One call of the disk on the way back.
    fn step<T: Send + 'static>(
        self: &Arc<Self>,
        what: &str,
        call: impl FnOnce(&dyn Disk) -> LogResult<T> + Send + 'static,
    ) -> Done<T> {
        let era = {
            let state = self.lock();
            if state.closing {
                return Err("the store closes".to_owned());
            }
            state.era
        };
        match self.change(what, false, era, call, |_, done| done) {
            Some(Ok(done)) => Ok(done),
            Some(Err(error)) => {
                self.lock().no_room |= matches!(error, LogError::Full(_));
                Err(format!("{what}: {error}"))
            }
            None => Err(format!("{what} took longer than {:?}", self.patience())),
        }
    }

    fn step_sync_names(self: &Arc<Self>) -> Done<()> {
        let folder = self.path_of("");
        let done = self.step("a flush of the folder", move |disk| disk.sync_dir(&folder));
        if done.is_err() {
            self.lock().names_in_doubt = true;
        }
        done
    }

    fn step_rename(self: &Arc<Self>, from: &str, to: &str) -> Done<()> {
        let (from, to) = (self.path_of(from), self.path_of(to));
        self.step("a rename", move |disk| disk.rename(&from, &to))
    }

    /// After the next flush of the folder no file has this name, also when an
    /// earlier removal did not come to the disk and nobody sees it.
    fn step_remove(self: &Arc<Self>, name: &str) -> Done<()> {
        let path = self.path_of(name);
        self.step("a removal", move |disk| {
            if !disk.exists(&path)? {
                drop(disk.create(&path, 0)?);
            }
            disk.remove(&path)
        })
    }

    /// Takes the records of a finished round away. Only when that is flushed may
    /// the files get newer changes: the round would undo them after a stop.
    fn clean(self: &Arc<Self>) -> Done<()> {
        if !self.lock().leftover {
            return Ok(());
        }
        self.step_remove(REDO)?;
        self.step_remove(REDO_AT_NAMES)?;
        let folder = self.path_of("");
        self.step("a look into the folder", move |disk| {
            for path in disk.list(&folder)? {
                let name = path.file_name().and_then(|name| name.to_str());
                if name.is_some_and(|name| name.starts_with(STAGE)) {
                    // From a try that did not come to its records.
                    disk.remove(&path)?;
                }
            }
            Ok(())
        })?;
        self.step_sync_names()?;
        self.lock().leftover = false;
        Ok(())
    }

    /// Files that go by way of another name are written once more under it: the
    /// one that the system shows may not be on the disk under any name. The doubt
    /// ends when the records of the round name the copies: see [`Self::apply`].
    fn secure(self: &Arc<Self>, plan: &Plan) -> Done<Plan> {
        let mut plan = plan.clone();
        let mut any = false;
        for item in &mut plan.items {
            if let (Some(stage), None) = (&item.stage, item.zeros) {
                self.copy(&item.from, stage)?;
                item.from = vec![stage.clone()];
                any = true;
            }
        }
        if any {
            self.step_sync_names()?;
        }
        Ok(plan)
    }

    fn copy(self: &Arc<Self>, from: &[String], to: &str) -> Done<()> {
        let folder = self.path_of("");
        let (names, new) = (from.to_vec(), folder.join(to));
        let (old, size) = self.step("the opening of a file", move |disk| {
            for name in &names {
                let path = folder.join(name);
                if disk.exists(&path)? {
                    let file = disk.open(&path)?;
                    let size = file.len()?;
                    return Ok((file, size));
                }
            }
            Err(LogError::NotFound(names.join(", ")))
        })?;
        let file = self.step("a new file", move |disk| disk.create(&new, 0))?;
        let mut at = 0;
        while at < size {
            let part = (size - at).min(PIECE);
            let (old, file, from) = (Arc::clone(&old), Arc::clone(&file), at);
            self.step("a copy", move |_| {
                let mut bytes = vec![0; part as usize];
                old.read_at(from, &mut bytes)?;
                file.write_at(from, &bytes)?;
                file.sync()
            })?;
            at += part;
        }
        Ok(())
    }

    /// Ends the round of a process before this one.
    fn end_round(self: &Arc<Self>, plan: Plan, at_names: bool) -> Done<Arc<Plan>> {
        // That process may have seen a flush of the folder fail.
        let renewed = {
            let mut state = self.lock();
            let numbers = plan.items.iter().filter_map(|item| item.stage.as_ref());
            let numbers = numbers.filter_map(|name| name.strip_prefix(STAGE)?.parse().ok());
            let last: u64 = numbers.max().unwrap_or(0);
            state.next_node = state.next_node.max(last + 1);
            state.no_room = false;
            state.renewed(&plan, at_names)
        };
        let (plan, from) = match self.secure(&renewed) {
            Ok(plan) => (plan, Begin::Records),
            // The next start tries it again. A full disk would never get further.
            Err(why) if self.lock().names_in_doubt || !self.lock().no_room => return Err(why),
            Err(why) => {
                tracing::warn!(
                    why,
                    "no second copy of the files of the round; it is done without"
                );
                let from = if at_names { Begin::Names } else { Begin::Files };
                (plan, from)
            }
        };
        let plan = Arc::new(plan);
        self.apply(&plan, from)?;
        Ok(plan)
    }

    /// Does a round to the real files. It can be done again from its beginning
    /// after a stop at any place.
    ///
    /// First all files get their bytes: those with a new name or no flush yet
    /// under a name of their own, so that nothing is lost when two of them change
    /// places. Then they get their names.
    fn apply(self: &Arc<Self>, plan: &Arc<Plan>, from: Begin) -> Done<()> {
        if from == Begin::Records {
            self.write_redo(plan)?;
            self.lock().names_in_doubt = false;
        }
        if from != Begin::Names {
            {
                let mut state = self.lock();
                state.unfinished = Some((Arc::clone(plan), false));
                state.moves += 1;
                for item in &plan.items {
                    let node = state.nodes.get_mut(&item.node);
                    if let (Some(node), Some(stage)) = (node, &item.stage) {
                        // First: another file can have one of the others by now.
                        node.real = vec![stage.clone()];
                        node.real.extend_from_slice(&item.from);
                    }
                }
            }
            // One from an earlier try goes; until then the other one counts.
            self.step_remove(REDO_AT_NAMES)?;
            self.step_sync_names()?;
            for item in &plan.items {
                self.bring(item)?;
            }
            if !plan.moves_names() {
                return Ok(());
            }
            self.step_sync_names()?;
            self.step_rename(REDO, REDO_AT_NAMES)?;
            self.step_sync_names()?;
            let mut state = self.lock();
            state.unfinished = Some((Arc::clone(plan), true));
            state.moves += 1;
            for item in &plan.items {
                let node = state.nodes.get_mut(&item.node);
                if let (Some(node), Some(stage)) = (node, &item.stage) {
                    node.real = vec![stage.clone(), item.name.clone()];
                }
            }
        }
        for item in &plan.items {
            let Some(stage) = &item.stage else { continue };
            let (from, to) = (self.path_of(stage), self.path_of(&item.name));
            self.step("a rename", move |disk| {
                if disk.exists(&from)? {
                    disk.rename(&from, &to)?;
                }
                Ok(())
            })?;
        }
        for name in &plan.gone {
            let path = self.path_of(name);
            self.step("a removal", move |disk| {
                if !disk.exists(&path)? {
                    // See `step_remove`.
                    drop(disk.create(&path, 0)?);
                }
                if let Err(error) = disk.remove(&path) {
                    // It costs its room, not the store.
                    tracing::warn!(%error, "a file could not be deleted");
                }
                Ok(())
            })?;
        }
        self.step_sync_names()
    }

    fn write_redo(self: &Arc<Self>, plan: &Plan) -> Done<()> {
        self.step_remove(NEW)?;
        // Else the disk could give the name below to one from an earlier try.
        self.step_sync_names()?;
        let path = self.path_of(NEW);
        let file = self.step("a new file", move |disk| disk.create(&path, 0))?;
        let line = |record| Line {
            seq: plan.seq,
            record,
        };
        let items = plan.items.iter().flat_map(|item| {
            let head = Item {
                writes: Vec::new(),
                ..item.clone()
            };
            let writes = item.writes.iter().map(move |(at, bytes)| Record::Write {
                node: item.node,
                at: *at,
                bytes: bytes.clone(),
            });
            std::iter::once(Record::Item(head)).chain(writes)
        });
        let gone = plan.gone.iter().cloned();
        let gone = gone.map(|name| Record::Remove { name });
        let mut held = Vec::new();
        let mut at = 0;
        for record in items.chain(gone).chain(std::iter::once(Record::End)) {
            let last = record == Record::End;
            encode(&line(record), &mut held).map_err(|e| e.to_string())?;
            if last || held.len() as u64 >= PIECE {
                let bytes = std::mem::take(&mut held);
                let (file, from) = (Arc::clone(&file), at);
                at += bytes.len() as u64;
                self.step("a write", move |_| {
                    file.write_at(from, &bytes)?;
                    file.sync()
                })?;
            }
        }
        self.step_rename(NEW, REDO)?;
        self.step_sync_names()
    }

    /// Brings the bytes of one file to the disk and reads them back.
    fn bring(self: &Arc<Self>, item: &Item) -> Done<()> {
        let folder = self.path_of("");
        let staged = item.stage.as_ref().map(|stage| folder.join(stage));
        let from = item.from.clone();
        let name = item.name.clone();
        let file = match (item.zeros, staged) {
            (Some(size), Some(staged)) => {
                let file = self.step("a new file", move |disk| {
                    if disk.exists(&staged)? {
                        disk.remove(&staged)?;
                    }
                    disk.create(&staged, size.min(PIECE))
                })?;
                let era = self.lock().era;
                match self.fill(&file, size, era) {
                    Some(Ok(())) => file,
                    Some(Err(error)) => return Err(error.to_string()),
                    None => return Err("the filling of a new file took too long".to_owned()),
                }
            }
            (_, staged) => self.step("the opening of a file", move |disk| {
                if let Some(staged) = &staged {
                    if disk.exists(staged)? {
                        return disk.open(staged);
                    }
                }
                for name in &from {
                    let path = folder.join(name);
                    if disk.exists(&path)? {
                        let Some(staged) = &staged else {
                            return disk.open(&path);
                        };
                        disk.rename(&path, staged)?;
                        return disk.open(staged);
                    }
                }
                Err(LogError::NotFound(shown(&folder.join(name))))
            })?,
        };
        let mut writes = &item.writes[..];
        while !writes.is_empty() {
            let mut size = 0;
            let count = writes.iter().take(PIECES).take_while(|(_, bytes)| {
                let fits = size < PIECE;
                size += bytes.len() as u64;
                fits
            });
            let (now, later) = writes.split_at(count.count());
            writes = later;
            let (file, now) = (Arc::clone(&file), now.to_vec());
            self.step("a write", move |_| {
                for (at, bytes) in &now {
                    file.write_at(*at, bytes)?;
                }
                file.sync()
            })?;
        }
        if item.writes.is_empty() {
            // Its zeros, or what the system has of it.
            let file = Arc::clone(&file);
            self.step("a flush", move |_| file.sync())?;
        }
        self.compare(item, &file)
    }

    /// A flush that says all is well has been wrong before.
    fn compare(self: &Arc<Self>, item: &Item, file: &Arc<dyn DiskFile>) -> Done<()> {
        let mut writes = &item.writes[..];
        while let Some((from, first)) = writes.first() {
            let mut end = from + first.len() as u64;
            let near = writes[1..].iter().take_while(|(at, bytes)| {
                let next = at + bytes.len() as u64;
                let near = *at <= end + GAP && next - from <= PIECE;
                if near {
                    end = next;
                }
                near
            });
            let (now, later) = writes.split_at(1 + near.count());
            writes = later;
            let (file, now, from) = (Arc::clone(file), now.to_vec(), *from);
            let same = self.step("a read", move |_| {
                let mut read = vec![0; (end - from) as usize];
                file.read_at_uncached(from, &mut read)?;
                Ok(now.iter().all(|(at, bytes)| {
                    let at = (at - from) as usize;
                    read[at..at + bytes.len()] == bytes[..]
                }))
            })?;
            if !same {
                return Err(format!(
                    "{}: the disk gave back other bytes than it got",
                    item.name
                ));
            }
        }
        Ok(())
    }

    /// The disk has the round. From here on the journal begins after it.
    fn finish(self: &Arc<Self>, plan: &Plan) -> Done<()> {
        let mut files = HashMap::new();
        for item in &plan.items {
            let path = self.path_of(&item.name);
            let file = self.step("the opening of a file", move |disk| disk.open(&path))?;
            files.insert(item.node, file);
        }
        let mut state = self.lock();
        if state.journal.is_some() {
            let at = state.folder.as_ref().and_then(|f| f.journal.clone());
            if let Some(at) = at {
                let before = std::mem::replace(&mut state.behind, plan.seq);
                let (lines, told) = state.dump(Some(plan));
                match Journal::make(&at, &lines) {
                    Ok(journal) => state.use_journal(journal, &told),
                    Err(error) => {
                        // The old one goes on, and it does not know this round.
                        state.behind = before;
                        return Err(error.to_string());
                    }
                }
            }
        }
        state.done(plan, files);
        Ok(())
    }
}

/// The disk has everything, and nothing came since.
fn land(state: &mut State) {
    state.ground = Ground::Disk;
    state.era += 1;
    state.why.clear();
    state.since = None;
    state.paused = false;
    state.next_pause = None;
    state.names_in_doubt = false;
    if let Some(journal) = state.journal.take() {
        journal.remove();
    }
}
