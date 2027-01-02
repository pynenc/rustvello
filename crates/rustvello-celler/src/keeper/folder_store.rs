//! One store in one process on one folder: no referee, no copies.
//!
//! Three threads: the state thread decides ([`super::decider`]), the log thread
//! owns the folder, and a third one does the long work on files. There is no
//! second place: a failed sync stops the store, damage after the newest proven
//! snapshot stops the start, and the lock on the folder is the only fence.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use rustvello_celler_log::disk::Disk;
use rustvello_celler_log::folder::{Kind as FileKind, Naming, NewFile, Opened};
use rustvello_celler_log::{Folder, Frame, LogError, LogResult, Options};
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::TaskLanguage;
use tokio::sync::oneshot::error::TryRecvError;

use super::chores::{hex, Chore, Chores};
use super::clock::{machine_clocks, steady, Clocks};
use super::decider::{
    folder_answer, is_no_room, on_folder, AtWork, Back, Begin, Decider, FolderWork, Mode, Shared,
    ToState, WAITING,
};
use super::files::{from_log, StoreFiles};
use super::gate::{ask_again, fail, Gate};
use super::ground::{self, Grounds};
use super::load::{load, snapshots};
use super::settings::StoreSettings;
use super::status::{FlowStatus, Line, QueueWaiting, StoreStatus};
use crate::body::Files;
use crate::call::{Job, Local};
use crate::calls::store::RaiseFormat;
use crate::link::{Door, Wants};
use crate::rows::queue::lang;
use crate::rows::FORMAT;
use crate::state::State;

/// How long the log thread waits before it asks again for room on the disk.
const NO_ROOM_WAIT: Duration = Duration::from_millis(200);

pub(crate) enum ToLog {
    Frame(Frame),
    Work(FolderWork),
    /// In an orderly end the folder notes where its log ends.
    Stop {
        orderly: bool,
    },
}

/// The way of the state thread to the log thread.
struct LogThread {
    log: Sender<ToLog>,
    files: Arc<StoreFiles>,
}

impl Back for LogThread {
    fn frame(&self, frame: Frame) {
        let _ = self.log.send(ToLog::Frame(frame));
    }
    fn folder(&self, work: FolderWork) {
        let _ = self.log.send(ToLog::Work(work));
    }
    fn ship(&self, kind: FileKind, name: &str) -> RustvelloResult<()> {
        if kind == FileKind::Cold {
            self.files.cold_filters(name)?;
        }
        Ok(())
    }
}

struct Threads {
    state: JoinHandle<()>,
    log: JoinHandle<()>,
    chores: JoinHandle<()>,
}

/// A durable store that this process has to itself.
pub struct FolderStore {
    state: Sender<ToState>,
    log: Sender<ToLog>,
    back: Arc<dyn Back>,
    gate: Arc<Gate>,
    files: Arc<StoreFiles>,
    shared: Arc<Shared>,
    id: Arc<str>,
    threads: Mutex<Option<Threads>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl FolderStore {
    /// Open or make the store in this folder. Refused while another process has
    /// it open, and on a network disk (rule 8).
    pub fn open(path: &Path, settings: StoreSettings) -> RustvelloResult<Arc<Self>> {
        Self::open_on(ground::real_disk(), path, settings, machine_clocks())
    }

    /// The store of this process in this folder: the open one, if there is one.
    /// It closes when the last user drops it.
    pub fn shared(path: &Path, settings: StoreSettings) -> RustvelloResult<Arc<Self>> {
        Self::shared_on(ground::real_disk(), path, settings)
    }

    /// The same. A store that is not open yet gets this disk.
    pub(crate) fn shared_on(
        disk: Arc<dyn Disk>,
        path: &Path,
        settings: StoreSettings,
    ) -> RustvelloResult<Arc<Self>> {
        static OPEN: Mutex<Option<HashMap<PathBuf, Weak<FolderStore>>>> = Mutex::new(None);
        std::fs::create_dir_all(path).map_err(|error| RustvelloError::Configuration {
            message: format!("the folder {} cannot be made: {error}", path.display()),
        })?;
        let key = path
            .canonicalize()
            .map_err(|error| RustvelloError::Configuration {
                message: format!("the folder {} cannot be used: {error}", path.display()),
            })?;
        let mut open = lock(&OPEN);
        let open = open.get_or_insert_with(HashMap::new);
        let known = open.get(&key);
        if let Some(store) = known.and_then(Weak::upgrade) {
            if store.healthy() {
                return Ok(store);
            }
            // Those who still hold it get errors only: the folder is free for a
            // new start.
            let _ = store.close();
        }
        // Its last user may be closing it at this moment.
        let closing = known.is_some();
        let patience = Instant::now() + Duration::from_secs(10);
        let store = loop {
            match Self::open_on(Arc::clone(&disk), &key, settings.clone(), machine_clocks()) {
                Err(error) if closing && is_locked(&error) && Instant::now() < patience => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                opened => break opened?,
            }
        };
        open.retain(|_, store| store.strong_count() > 0);
        open.insert(key, Arc::downgrade(&store));
        Ok(store)
    }

    /// With a disk and clocks of the caller's, for tests.
    pub fn open_on(
        disk: Arc<dyn Disk>,
        path: &Path,
        settings: StoreSettings,
        clocks: Clocks,
    ) -> RustvelloResult<Arc<Self>> {
        let (disk, refuge) = Grounds::default().of(&disk, path, &settings)?;
        let options = Options {
            log_file_bytes: settings.log_file_bytes,
        };
        let (mut folder, opened) =
            Folder::open(Arc::clone(&disk), path, options).map_err(from_log)?;
        let mut facts = folder.facts().clone();
        let store = match facts.store {
            Some(store) => store,
            None => {
                let store = *uuid::Uuid::new_v4().as_bytes();
                facts.store = Some(store);
                facts.format = FORMAT;
                folder.set_facts(facts.clone()).map_err(from_log)?;
                store
            }
        };
        let reader = folder.reader();
        let proven = snapshots(&reader)
            .into_iter()
            .rev()
            .find(|(named, _)| named.proven)
            .map(|(_, note)| note);
        let damage = damage_that_can_wait(&opened, proven.map_or(0, |note| note.begin.position))?;
        // What was read may still be on its way to the disk.
        folder.sync().map_err(from_log)?;
        let files = Arc::new(StoreFiles::new(reader, settings.cache_bytes));
        let loaded = load(files.reader(), u64::MAX)?;
        // How much log a start has to read again is only known by its files.
        let log_since = if loaded.end.position > proven.map_or(0, |note| note.begin.position) {
            folder.bytes().0.min(settings.snapshot_log_bytes / 2)
        } else {
            0
        };

        let shared = Arc::new(Shared::of(&settings, refuge));
        let now = {
            let clocks = Arc::clone(&clocks);
            Box::new(move || clocks().steady)
        };
        let gate = Arc::new(Gate::new(now).with_refuge(shared.refuge.clone()));
        gate.accepted(loaded.end.position);
        let (to_state, from_state) = channel();
        let (to_log, from_log_side) = channel();
        let (to_chores, waiting_chores) = channel::<Chore>();
        let back: Arc<dyn Back> = Arc::new(LogThread {
            log: to_log.clone(),
            files: Arc::clone(&files),
        });
        files.read_filters(&shared.stopping);

        let mut log = Log {
            folder,
            disk: Arc::clone(&disk),
            path: path.to_owned(),
            gate: Arc::clone(&gate),
            state: to_state.clone(),
            shared: Arc::clone(&shared),
            looked: None,
            written: 0,
            often: settings.log_file_bytes / 4,
            spares: Spares::default(),
        };
        log.measure();
        let chores = Chores::new(to_chores, to_state.clone(), proven, log_since, damage);
        let decider = Decider::new(
            Begin {
                loaded,
                store,
                epoch: facts.epoch,
                mode: Mode::Lead,
                settings,
            },
            Arc::clone(&files),
            Arc::clone(&gate),
            Arc::clone(&back),
            Arc::clone(&shared),
            from_state,
            clocks,
            AtWork::open(&*disk, path),
            chores,
        );
        let threads = Threads {
            state: thread("celler-state", &gate, move || decider.run())?,
            log: thread("celler-log", &gate, move || log.run(&from_log_side))?,
            chores: thread("celler-files", &gate, move || {
                while let Ok(chore) = waiting_chores.recv() {
                    chore();
                }
            })?,
        };
        Ok(Arc::new(Self {
            state: to_state,
            log: to_log,
            back,
            gate,
            files,
            shared,
            id: Arc::from(hex(&store)),
            threads: Mutex::new(Some(threads)),
        }))
    }

    /// Finish the frames in flight and give the folder back. Calls that come
    /// later get an error. The answer is the reason when the store had stopped
    /// before.
    pub fn close(&self) -> RustvelloResult<()> {
        self.end(true)
    }

    /// End without a last word to the disk, as after a power cut: what only the memory
    /// has stays there. For tests.
    #[doc(hidden)]
    pub fn abandon(&self) {
        let _ = self.end(false);
    }

    fn end(&self, orderly: bool) -> RustvelloResult<()> {
        let Some(threads) = lock(&self.threads).take() else {
            return Ok(());
        };
        let before = self.gate.stopped();
        self.shared.stopping.store(true, Ordering::Release);
        if let Some(refuge) = &self.shared.refuge {
            ground::ends(refuge, self.shared.stall, orderly);
        }
        let _ = self.state.send(ToState::Stop);
        // The thread for files ends when the state thread has dropped its end.
        for thread in [threads.state, threads.chores] {
            let _ = thread.join();
        }
        let _ = self.log.send(ToLog::Stop { orderly });
        let _ = threads.log.join();
        let refuge = self.shared.refuge.as_ref().filter(|_| orderly);
        if let Some(refuge) = refuge {
            ground::settle(refuge, self.shared.stall);
        }
        let after = self.gate.stopped();
        self.gate.fail_all("the store is closed", true);
        match before.or(after) {
            None => Ok(()),
            Some(why) => Err(RustvelloError::connection_err(why)),
        }
    }

    /// What the store says about itself now.
    pub fn status(&self) -> StoreStatus {
        store_status(&self.state, &self.shared, &self.gate)
    }

    pub(crate) fn flow(&self) -> FlowStatus {
        flow_status(&self.shared, &self.gate)
    }

    /// Look at the state on its thread, between two calls. For tests and tools:
    /// calls wait meanwhile.
    pub fn look<T: Send + 'static>(
        &self,
        look: impl FnOnce(&State) -> T + Send + 'static,
    ) -> RustvelloResult<T> {
        let (to, seen) = std::sync::mpsc::sync_channel(1);
        let asked = self.state.send(ToState::Do(Box::new(move |decider| {
            let _ = to.send(look(&decider.engine.state));
        })));
        asked
            .ok()
            .and_then(|()| seen.recv().ok())
            .ok_or_else(|| RustvelloError::connection_err("the store has stopped"))
    }

    /// Write a snapshot soon, without waiting for its time.
    pub fn snapshot_soon(&self) {
        let _ = self.state.send(ToState::Do(Box::new(|decider| {
            decider.chores.want_snapshot()
        })));
    }

    pub fn store_files(&self) -> &Arc<StoreFiles> {
        &self.files
    }

    /// Every frame up to here is on the disk and stays. The facts of the folder say it
    /// only for the last stop.
    pub(crate) fn accepted(&self) -> u64 {
        self.gate.accepted_up_to()
    }

    /// Why it takes no calls any more.
    pub fn stopped(&self) -> Option<String> {
        self.gate.stopped()
    }

    pub(crate) fn shared_state(&self) -> &Arc<Shared> {
        &self.shared
    }

    pub(crate) fn back(&self) -> &Arc<dyn Back> {
        &self.back
    }
}

impl Drop for FolderStore {
    fn drop(&mut self) {
        if let Err(error) = self.close() {
            tracing::warn!(%error, "the store was closed after an error");
        }
    }
}

pub(crate) fn is_locked(error: &RustvelloError) -> bool {
    matches!(error, RustvelloError::Configuration { message } if message.contains("is in use by another process"))
}

/// Damage before the newest proven snapshot does not stop a start: the state is
/// whole, only old texts are lost. Damage after it does (rule 20).
pub(crate) fn damage_that_can_wait(opened: &Opened, covered: u64) -> RustvelloResult<Vec<String>> {
    let mut told = Vec::new();
    for (file, position) in &opened.damage {
        if *position > covered {
            return Err(RustvelloError::Infrastructure {
                kind: InfraErrorKind::DataCorruption,
                message: format!(
                    "DAMAGE at position {position} in log file {file}, after the newest proven \
                     snapshot: the store does not start. Keep a copy of the folder; `rustvello \
                     celler verify` shows what is whole, `repair --from` takes good bytes from \
                     another copy, `restore --to {}` goes back to before the damage",
                    position.saturating_sub(1)
                ),
                source: None,
            });
        }
        told.push(format!(
            "log file {file} from position {position} on: texts of old runs in it are lost"
        ));
    }
    Ok(told)
}

/// A thread whose panic stops the store instead of leaving callers waiting.
pub(crate) fn thread(
    name: &str,
    gate: &Arc<Gate>,
    work: impl FnOnce() + Send + 'static,
) -> RustvelloResult<JoinHandle<()>> {
    let gate = Arc::clone(gate);
    let label = name.to_owned();
    std::thread::Builder::new()
        .name(name.to_owned())
        .spawn(move || {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).is_err() {
                gate.fail_all(&format!("the thread {label} of the store panicked"), true);
            }
        })
        .map_err(|error| RustvelloError::Infrastructure {
            kind: InfraErrorKind::Other,
            message: format!("no thread for the store: {error}"),
            source: Some(Box::new(error)),
        })
}

/// The log thread: it alone writes to the folder.
struct Log {
    folder: Folder,
    disk: Arc<dyn Disk>,
    path: PathBuf,
    gate: Arc<Gate>,
    state: Sender<ToState>,
    shared: Arc<Shared>,
    looked: Option<Instant>,
    /// Bytes since then, and how many of them ask for the next look: a disk can fill up
    /// faster than the clock goes.
    written: u64,
    often: u64,
    spares: Spares,
}

/// Makes the next log file ahead, on a thread of its own.
#[derive(Default)]
pub(crate) struct Spares(Vec<JoinHandle<()>>);

impl Spares {
    pub fn make(&mut self, folder: &Folder) {
        let Some(job) = folder.spare_job() else {
            return;
        };
        self.0.retain(|spare| !spare.is_finished());
        let spare = std::thread::Builder::new()
            .name("celler-spare".into())
            .spawn(move || {
                if let Err(error) = job.run() {
                    tracing::warn!(%error, "the next log file could not be made ahead");
                }
            });
        self.0.extend(spare);
    }

    /// They hold the lock of the folder.
    pub fn wait(&mut self) {
        for spare in self.0.drain(..) {
            let _ = spare.join();
        }
    }
}

/// Look how much room the folder takes and how much there is.
pub(crate) fn measure(folder: &Folder, disk: &dyn Disk, path: &Path, shared: &Shared) {
    let (log, others) = folder.bytes();
    shared.disk_used.store(log + others, Ordering::Relaxed);
    // On memory the answer is the room there, which is a budget of its own.
    let on_disk = || {
        let refuge = shared.refuge.as_ref();
        refuge.is_none_or(|refuge| refuge.stands() == 0)
    };
    if !on_disk() {
        return;
    }
    if let Ok(free) = disk.free(path) {
        if on_disk() {
            shared.disk_free.store(free, Ordering::Relaxed);
        }
    }
}

impl Drop for Log {
    /// The state thread must not wait for frames that nobody writes any more.
    fn drop(&mut self) {
        if std::thread::panicking() {
            let why = "the thread that writes the log panicked".to_owned();
            let _ = self.state.send(ToState::Failed(why));
        }
    }
}

impl Log {
    fn run(mut self, from: &Receiver<ToLog>) {
        let mut orderly = true;
        while let Ok(message) = from.recv() {
            match message {
                ToLog::Frame(frame) => self.frame(&frame),
                ToLog::Work(work) => {
                    work(&mut self.folder);
                    self.looked = None;
                    if let Some(error) = self.folder.failed().cloned() {
                        self.failed(&error);
                    }
                }
                ToLog::Stop { orderly: last_word } => {
                    orderly = last_word;
                    break;
                }
            }
            self.measure();
        }
        let mut facts = self.folder.facts().clone();
        facts.accepted = self.folder.end().position;
        if orderly && self.folder.failed().is_none() {
            if let Err(error) = self.folder.set_facts(facts) {
                tracing::warn!(%error, "the end of the log was not noted");
            }
        }
        self.spares.wait();
    }

    /// On the disk first, then accepted: this is the only place there is.
    fn frame(&mut self, frame: &Frame) {
        if let Err(error) = self.write(frame) {
            self.failed(&error);
            return;
        }
        self.written += frame.bytes().len() as u64;
        let position = frame.head.position;
        let _ = self.state.send(ToState::Accepted(position));
        // The answers leave from here, so the state thread goes on deciding.
        self.gate.accepted(position);
        self.spares.make(&self.folder);
    }

    fn write(&mut self, frame: &Frame) -> LogResult<()> {
        loop {
            match self.folder.append(frame) {
                // Nothing was written: every answer waits until there is room.
                Err(error)
                    if is_no_room(&error) && !self.shared.stopping.load(Ordering::Acquire) =>
                {
                    if !self.shared.disk_full.swap(true, Ordering::AcqRel) {
                        tracing::error!(%error, "nothing can be written: all answers wait");
                    }
                    std::thread::sleep(NO_ROOM_WAIT);
                }
                Err(error) => return Err(error),
                Ok(()) => break,
            }
        }
        self.shared.disk_full.store(false, Ordering::Release);
        self.shared.flush(&mut self.folder)
    }

    /// No second try (rule 19): the end of the file is read again, past the
    /// system's cache, at the next start.
    fn failed(&self, error: &LogError) {
        let why = error.to_string();
        self.gate
            .fail_all(&format!("the store has stopped: {why}"), true);
        let _ = self.state.send(ToState::Failed(why));
    }

    fn measure(&mut self) {
        let lately = |at: Instant| at.elapsed() < Duration::from_secs(2);
        if self.looked.is_some_and(lately) && self.written < self.often {
            return;
        }
        (self.looked, self.written) = (Some(Instant::now()), 0);
        measure(&self.folder, &*self.disk, &self.path, &self.shared);
        if self.shared.disk_used.load(Ordering::Relaxed) == 0 {
            // A new folder: look again after its first frame.
            self.looked = None;
        }
    }
}

/// Blocking work of an async caller.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> RustvelloResult<T> {
    if tokio::runtime::Handle::try_current().is_err() {
        return Ok(work());
    }
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| RustvelloError::Internal {
            message: format!("work on a file stopped: {error}"),
        })
}

/// Write a payload file and put it on every place (rule 25).
pub(crate) async fn put_blob(
    back: &Arc<dyn Back>,
    files: &Arc<StoreFiles>,
    shared: &Shared,
    name: &str,
    bytes: Bytes,
) -> RustvelloResult<()> {
    if let Some(file) = begin_file(back, files, FileKind::Payload, name).await? {
        shared.room_for(bytes.len() as u64)?;
        let file = blocking(move || written(file, &bytes))
            .await?
            .map_err(from_log)?;
        let now = chrono::Utc::now().timestamp_micros();
        let note = now.to_le_bytes().to_vec();
        end_file(back, files, FileKind::Payload, name, note, file).await?;
    }
    ship(back, FileKind::Payload, name).await
}

/// A new file to write, or `None` when the folder has this one.
pub(crate) async fn begin_file(
    back: &Arc<dyn Back>,
    files: &Arc<StoreFiles>,
    kind: FileKind,
    name: &str,
) -> RustvelloResult<Option<NewFile>> {
    let (files, name) = (Arc::clone(files), name.to_owned());
    let begin = on_folder(&**back, move |folder| {
        // If it was about to be removed, it stays now.
        files.is_put(&name);
        files.end_removal(&name);
        if folder.reader().file(kind, &name)?.is_some() {
            return Ok(None);
        }
        folder.new_file().map(Some)
    });
    folder_answer(begin.await)
}

/// The file is written and synced: give it its name.
pub(crate) async fn end_file(
    back: &Arc<dyn Back>,
    files: &Arc<StoreFiles>,
    kind: FileKind,
    name: &str,
    note: Vec<u8>,
    file: NewFile,
) -> RustvelloResult<()> {
    let name = name.to_owned();
    let naming = Naming {
        file,
        kind,
        name,
        note,
    };
    end_files(back, files, vec![naming]).await
}

/// [`end_file`] for several at once: the folder waits once for the disk.
pub(crate) async fn end_files(
    back: &Arc<dyn Back>,
    files: &Arc<StoreFiles>,
    written: Vec<Naming>,
) -> RustvelloResult<()> {
    let files = Arc::clone(files);
    let named = on_folder(&**back, move |folder| {
        for naming in &written {
            files.end_removal(&naming.name);
        }
        folder.adopt_all(written)
    });
    folder_answer(named.await)
}

/// Put a file of the own folder on every other place.
pub(crate) async fn ship(back: &Arc<dyn Back>, kind: FileKind, name: &str) -> RustvelloResult<()> {
    back.ship_now(kind, name).await
}

fn written(mut file: NewFile, bytes: &[u8]) -> LogResult<NewFile> {
    file.write(bytes)?;
    file.finish()?;
    Ok(file)
}

/// A thread that decides and is silent for longer than this is shown as such,
/// microseconds.
const SILENT: u64 = 2_000_000;

/// The status now, or the last one when the state thread is busy for long.
pub(crate) fn store_status(state: &Sender<ToState>, shared: &Shared, gate: &Gate) -> StoreStatus {
    let (to, status) = std::sync::mpsc::sync_channel(1);
    let asked = state.send(ToState::Do(Box::new(move |decider| {
        let _ = to.send(Chores::status(decider));
    })));
    let now = asked
        .ok()
        .and_then(|()| status.recv_timeout(Duration::from_millis(500)).ok());
    let mut status = now.unwrap_or_else(|| shared.status().clone());
    // Read here, so that they never go back when the rest is an old status.
    status.flushes = shared.flushes.load(Ordering::Relaxed);
    status.flush_micros = shared.flush_micros.load(Ordering::Relaxed);
    status.calls_answered = gate.answered();
    let mut more = shared.ground_lines();
    more.extend(shared.own_work.lines());
    let silent = shared.silent();
    if silent > SILENT && gate.stopped().is_none() {
        // The lines from before say nothing about now.
        more.push(Line::NotAnswering {
            seconds: silent / 1_000_000,
        });
    }
    if !more.is_empty() {
        status.lines.retain(|line| *line != Line::Ok);
        status.lines.extend(more);
    }
    if let Some(why) = gate.stopped() {
        let told = |line: &Line| {
            matches!(
                line,
                Line::Stopped { .. }
                    | Line::HashDifference { .. }
                    | Line::Damage { .. }
                    | Line::CannotServe { .. }
            )
        };
        if !status.lines.iter().any(told) {
            status.lines.retain(|line| *line != Line::Ok);
            status.lines.insert(0, Line::Stopped { why });
        }
    }
    status
}

/// Pass a call to a state thread, or answer that it is gone. `near`: a copy may
/// answer it, if it is a read.
pub(crate) fn submit(state: &Sender<ToState>, shared: &Shared, job: Box<dyn Job>, near: bool) {
    shared.calls.fetch_add(1, Ordering::AcqRel);
    let since = steady();
    if let Err(lost) = state.send(ToState::Job { job, near, since }) {
        shared.calls.fetch_sub(1, Ordering::AcqRel);
        if let ToState::Job { job, .. } = lost.0 {
            fail(vec![job], "the store is closed");
        }
    }
}

/// Write rows in the newest format from now on; what happened, once every place has
/// it. Blocking.
pub(crate) fn raise_format(door: &dyn Door, note: &str) -> RustvelloResult<String> {
    const PATIENCE: Duration = Duration::from_secs(5);
    tracing::info!(%note, "the format of the store goes up");
    let (job, mut answer) = Local::new(None, RaiseFormat {});
    door.submit(job);
    let begin = Instant::now();
    loop {
        match answer.try_recv() {
            Ok(reply) => return reply?.resolve(&*door.files()),
            Err(TryRecvError::Empty) if begin.elapsed() < PATIENCE => {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(TryRecvError::Empty) => {
                return Err(ask_again("this keeper did not get to it in time"));
            }
            Err(TryRecvError::Closed) => return Err(ask_again("the store has stopped")),
        }
    }
}

/// Where its calls are and where their time goes.
pub(crate) fn flow_status(shared: &Shared, gate: &Gate) -> FlowStatus {
    let waiting = gate.waiters().waiting().into_iter();
    let waiting = waiting.map(|((app, queue, no), workers)| QueueWaiting {
        app: app.to_string(),
        queue: queue.to_string(),
        language: if no == lang(TaskLanguage::Python) {
            TaskLanguage::Python
        } else {
            TaskLanguage::Rust
        },
        workers: workers as u64,
    });
    shared.flow.status(&gate.accept, waiting.collect())
}

#[async_trait]
impl Door for FolderStore {
    fn submit(&self, job: Box<dyn Job>) {
        submit(&self.state, &self.shared, job, false);
    }

    fn files(&self) -> Arc<dyn Files> {
        Arc::<StoreFiles>::clone(&self.files)
    }

    fn store_id(&self) -> Arc<str> {
        Arc::clone(&self.id)
    }

    fn work_seen(&self) -> u64 {
        self.gate.waiters().seen()
    }

    async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration) {
        self.gate.waiters().wait(seen, wants, at_most).await;
    }

    async fn put_blob(&self, name: &str, bytes: Bytes) -> RustvelloResult<()> {
        put_blob(&self.back, &self.files, &self.shared, name, bytes).await
    }

    async fn room(&self) {
        if self.shared.calls.load(Ordering::Acquire) >= WAITING {
            self.shared.wait_for_room(&self.gate).await;
        }
    }

    fn healthy(&self) -> bool {
        self.gate.stopped().is_none()
    }
}
