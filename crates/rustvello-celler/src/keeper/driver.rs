//! Carries out what [`Node`] decides, in its order: writes the folder, asks the
//! referee, tells the state thread and the other keepers.
//!
//! This one thread owns the folder and the node. Everything reaches it as an
//! [`Event`]; answers of the state thread come in the order of the questions,
//! because both are queues. A new life gets a new node and new queues, so
//! nothing that was meant for an old node reaches the new one.

use std::collections::{BTreeMap, HashMap};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use rustvello_celler_log::disk::Disk;
use rustvello_celler_log::folder::{Facts, Kind as FileKind};
use rustvello_celler_log::{End, Folder, Frame, LogError, Options};
use rustvello_celler_repl::{
    Input, KeeperId, Message, Node, Output, Place, PlaceKind, Record, Referee, RefereeError, Role,
    Settings, Version,
};
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use tokio_util::sync::CancellationToken;

use super::bucket::BucketPlace;
use super::chores::{hex, Chore, Chores};
use super::clock::{machine_clocks, steady};
use super::copy::{copy_store, get_files, look_at_folder, open_folder, CopyProgress, Layout};
use super::decider::{is_no_room, AtWork, Back, Begin, Decider, Mode, Shared, ToState};
use super::files::{from_log, StoreFiles};
use super::folder_store::{damage_that_can_wait, measure, thread, Spares};
use super::gate::Gate;
use super::load::{snapshots, Loaded};
use super::member::{lock, BucketNews, Event, Life, Links, Member, Phase, View};
use super::peers::Peers;
use super::status::Line;
use crate::net::FileInfo;
use crate::rows::FORMAT;

/// How often a frame that found no room is tried again.
const NO_ROOM_WAIT: Duration = Duration::from_millis(200);
/// While more frames come, one sync serves so many of them, or so much time. On a slow
/// disk more time: as much as two syncs take. A copy that is behind would else do little
/// more than sync, and never be as far as a busy writer.
const FRAMES: usize = 256;
const GATHER: Duration = Duration::from_millis(5);
const MOST_GATHER: Duration = Duration::from_millis(250);
/// How often the clock of the referee is read.
const CLOCK_EVERY: Duration = Duration::from_secs(30);
/// How often files of finished runs are read for their filters at most: one may be damaged.
const FILTERS_EVERY: Duration = Duration::from_secs(30);
/// How often another keeper is asked for files at most.
const FETCH_EVERY: Duration = Duration::from_secs(1);
/// A keeper that would need more log than this gets the files instead.
const FAR: u64 = 512 << 20;
/// How long a disk that is full or slow may take for the epoch and what else a
/// keeper must not forget.
const NOTE_WAIT: Duration = Duration::from_secs(2);
/// How long the next frame waits for a bucket that nearly has the others.
const HOLD: Duration = Duration::from_secs(5);
/// How long a new life waits for the lock of the folder.
const LOCKED: Duration = Duration::from_secs(60);
/// How long the last full copy waits for whoever copies from it. Kubernetes ends a
/// process after the 60 s that the manifests give it.
const LAST_COPY_WAITS: Duration = Duration::from_secs(50);

/// What comes after a life.
pub(super) enum Next {
    /// A full copy from this keeper, into a new folder.
    Copy(KeeperId, String),
    /// An empty folder, because the disk failed or the log is damaged.
    NewFolder,
    /// The same folder: the node lost its place while a bucket was closed for it.
    Again,
    Left,
    Stopped(String),
    Abandoned,
}

/// Frames that are written and not synced.
struct Unsynced {
    end: End,
    since: Instant,
    frames: usize,
}

/// How far a bucket is that the settings name and the list does not.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Adding {
    No,
    /// It gets the store.
    Copies,
    /// It has everything and waits to be listed.
    Here,
    /// Not in this reign any more.
    GivenUp,
}

/// A question to the referee that has no answer yet.
struct Asked {
    no: u64,
    write: bool,
    until: Instant,
}

pub(super) struct Driver {
    member: Arc<Member>,
    life: Arc<Life>,
    events: Receiver<Event>,
    node: Node,
    folder: Folder,
    path: PathBuf,
    disk: Arc<dyn Disk>,
    /// What the node was told about the ground: which stay in memory it is, 0 for
    /// the disk; and whether the memory of this machine was lost.
    stands: u64,
    lost: bool,
    /// As many reads had failed at the last look, and when the work was given to
    /// another keeper for it.
    bad_reads: u64,
    moved: Option<Instant>,
    state: JoinHandle<()>,
    chores: JoinHandle<()>,
    spares: Spares,
    next: Option<Next>,
    leading: bool,
    /// The gate was told this time, microseconds.
    until: u64,
    tick_at: Instant,
    measured: Option<Instant>,
    disk_failed: bool,
    unsynced: Option<Unsynced>,
    /// See [`GATHER`].
    gather: Duration,
    /// The state thread looks at a frame: another one comes soon.
    checking: bool,
    /// A frame that found no room, and when it is tried again.
    stuck: Option<(Frame, Instant)>,
    /// What the node may only hear when that frame is written.
    held: Vec<Input>,
    /// What the state thread may only be asked then: the node counts the frame as
    /// one of the log, and it is not there.
    later: Vec<Output>,
    questions: u64,
    asked: Option<Asked>,
    /// The newest record that anybody here read.
    seen: Option<Record>,
    /// Why the last question to the referee failed, as it was logged.
    referee_trouble: Option<String>,
    looking: bool,
    look_at: Instant,
    clock_at: Instant,
    clock_off: bool,
    /// The thread that reads the filters of files of finished runs, and since when.
    filters: Option<(Instant, JoinHandle<()>)>,
    /// The places as the connections know them.
    list: Vec<Place>,
    ends: BTreeMap<KeeperId, u64>,
    /// From whom all files were fetched, and when.
    fetched: Option<(KeeperId, Instant)>,
    fetching: bool,
    /// All files were fetched while this keeper was on the list. From then on every
    /// new one comes here by itself.
    has_all: bool,
    /// When this keeper asked last to be put on the list.
    joined_at: Option<Instant>,
    /// The next look at the files of another keeper, and how many there were.
    fetch_at: Instant,
    fetches: usize,
    join: Option<(KeeperId, Message)>,
    leaves_since: Option<Instant>,
    /// It is the last full copy and waits: said once in the log.
    waits_as_last: bool,
    /// Why it leaves although nobody asked for it.
    why: Option<String>,
    submits_wait: bool,
    accept_loss: bool,
    clean: Option<Box<dyn FnOnce() + Send>>,
    bucket: Option<Arc<BucketPlace>>,
    adding: Adding,
    /// Whether the record named this keeper before its last write.
    was_listed: bool,
    /// Frames of the engine wait until then, so that a bucket can catch up.
    hold_until: Option<Instant>,
    hold_next: Instant,
    proposal: Option<Frame>,
}

/// One life after the other, until the keeper goes.
pub(super) fn supervise(member: &Arc<Member>, mut layout: Layout, first: Driver) {
    let done = catch_unwind(AssertUnwindSafe(|| lives(member, &mut layout, first)));
    let why = done.unwrap_or_else(|_| {
        // Its callers and its threads wait for somebody who is gone.
        if let Some(life) = member.life() {
            life.over();
        }
        Some("the main thread of the keeper panicked".into())
    });
    member.set_life(None);
    if let Some(why) = why {
        tracing::error!(%why, "the keeper has stopped");
        member.set_phase(Phase::Stopped(why));
    }
}

/// The reason when it stopped by itself.
fn lives(member: &Arc<Member>, layout: &mut Layout, first: Driver) -> Option<String> {
    let mut driver = first;
    loop {
        let next = driver.run();
        let begin = Instant::now();
        match next {
            Next::Abandoned => return None,
            Next::Left if member.goes() => return None,
            Next::Left => return Some("this keeper has left the group".into()),
            Next::Stopped(why) => return Some(why),
            Next::Copy(writer, address) => {
                let progress = Arc::<CopyProgress>::default();
                member.set_phase(Phase::Copies(address.clone(), Arc::clone(&progress)));
                tracing::info!(from = %address, "copying the whole store");
                let copied = take_copy(member, layout, writer, &address, &progress);
                member.note_copy(copied.as_ref().err());
                if let Err(error) = copied {
                    tracing::warn!(%error, "the store was not copied; it is tried again");
                    pause(member, Duration::from_millis(member.settings.limit_ms / 5));
                }
            }
            Next::Again => {}
            Next::NewFolder => {
                member.set_phase(Phase::Starts);
                // A disk that fails all the time must not be asked all the time.
                pause(member, Duration::from_millis(200));
                let old = layout.path();
                if let Err(error) = layout.make().and_then(|path| layout.switch(&path)) {
                    return Some(error.to_string());
                }
                member.grounds.give_up(&old);
            }
        }
        if member.goes() {
            return None;
        }
        driver = match open_life(member, layout) {
            Ok(driver) => driver,
            Err(error) => return Some(error.to_string()),
        };
        member.set_phase(Phase::Starts);
        tracing::debug!(after = ?begin.elapsed(), "a new life of the keeper begins");
    }
}

fn pause(member: &Member, at_most: Duration) {
    let begin = Instant::now();
    while begin.elapsed() < at_most && !member.goes() {
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn take_copy(
    member: &Arc<Member>,
    layout: &mut Layout,
    writer: KeeperId,
    address: &str,
    progress: &Arc<CopyProgress>,
) -> RustvelloResult<()> {
    let path = layout.make()?;
    let options = Options {
        log_file_bytes: member.settings.store.log_file_bytes,
    };
    let copied = open_folder(&member.disk, &path, options, || false).and_then(|(folder, _)| {
        let peers = Peers::new(
            folder.id(),
            member.address.clone(),
            member.secret.clone(),
            patience(member),
            Box::new(|_| {}),
            member.runtime.clone(),
            member.abandoned.child_token(),
        );
        member.runtime.block_on(async {
            let copy = copy_store(async || peers.open(address, writer).await, folder, progress);
            let stops = || RustvelloError::connection_err("the keeper stops");
            tokio::select! {
                biased;
                () = member.abandoned.cancelled() => Err(stops()),
                () = member.leaving.cancelled() => Err(stops()),
                done = copy => done,
            }
        })
    });
    let old = layout.path();
    let copied = copied.and_then(|()| layout.switch(&path));
    if copied.is_err() {
        layout.drop_new(&path);
    } else {
        member.grounds.give_up(&old);
    }
    copied
}

/// The most time to reach another keeper: a part of the time limit.
fn patience(member: &Member) -> Duration {
    Duration::from_millis((member.settings.limit_ms / 2).clamp(200, 3_000))
}

/// Open the folder in use and start the threads around it. A log that is damaged
/// after its newest snapshot gives way to an empty folder when other keepers
/// have the store (rule 20).
pub(super) fn open_life(member: &Arc<Member>, layout: &mut Layout) -> RustvelloResult<Driver> {
    match open_in(member, layout) {
        Err(error) if is_damage(&error) && others_have_it(member) => {
            tracing::error!(%error, "this folder is given up; the store comes from the others");
            let path = layout.make()?;
            layout.switch(&path)?;
            open_in(member, layout)
        }
        opened => opened,
    }
}

fn is_damage(error: &RustvelloError) -> bool {
    matches!(
        error,
        RustvelloError::Infrastructure {
            kind: InfraErrorKind::DataCorruption,
            ..
        }
    )
}

/// Whether the referee names another keeper than this one.
fn others_have_it(member: &Member) -> bool {
    for _ in 0..5 {
        match member.referee.read() {
            Ok(record) => {
                return record.is_some_and(|(_, record)| {
                    let mut list = record.list.iter();
                    list.any(|place| place.address != member.address)
                })
            }
            Err(error) => tracing::warn!(%error, "is there another copy?"),
        }
        pause(member, Duration::from_secs(1));
    }
    false
}

fn open_in(member: &Arc<Member>, layout: &Layout) -> RustvelloResult<Driver> {
    let settings = &member.settings;
    let path = layout.path();
    let options = Options {
        log_file_bytes: settings.store.log_file_bytes,
    };
    let begin = Instant::now();
    let (disk, refuge) = member.grounds.of(&member.disk, &path, &settings.store)?;
    // At the first start, a folder in use is an error at once.
    let again = member.life_was() && !member.goes();
    let (mut folder, opened) = open_folder(&disk, &path, options, || {
        again && !member.goes() && begin.elapsed() < LOCKED
    })?;
    let reader = folder.reader();
    let proven = snapshots(&reader)
        .into_iter()
        .rev()
        .find(|(named, _)| named.proven)
        .map(|(_, note)| note);
    let covered = proven.map_or(0, |note| note.begin.position);
    let damage = damage_that_can_wait(&opened, covered)?;
    // What was read may still be on its way to the disk.
    folder.sync().map_err(from_log)?;
    let facts = folder.facts().clone();
    let end = folder.end();
    let last = if end.position >= folder.first() {
        reader.frame(end.position).map_err(from_log)?
    } else {
        None
    };
    let log_since = if end.position > covered {
        folder.bytes().0.min(settings.store.snapshot_log_bytes / 2)
    } else {
        0
    };

    let mut node = Settings::new(folder.id(), member.address.clone(), member.kind);
    node.limit_ms = settings.limit_ms;
    node.silent_ms = settings.silent_ms;
    node.start_ms = settings.start_ms;
    node.floor = settings.floor;
    node.format = FORMAT;
    // Later processes have higher numbers; the node corrects a clock that went back.
    node.life = u64::try_from(chrono::Utc::now().timestamp_micros()).unwrap_or(0);
    let mut node = Node::new(node, facts.clone(), end, last.as_ref());
    // Until it has looked: see `Driver::look_at_files`.
    node.has_files(false);

    let files = Arc::new(StoreFiles::new(reader, settings.store.cache_bytes));
    let shared = Arc::new(Shared::of(&settings.store, refuge));
    shared.may_sweep.store(false, Ordering::Release);
    let gate = Arc::new(Gate::new(Box::new(steady)));
    gate.answers_until(0);
    let (to_state, from_state) = channel();
    let (to_events, events) = channel();
    let (to_chores, waiting_chores) = channel::<Chore>();
    let ended = CancellationToken::new();
    let hears = to_events.clone();
    let nobody = move |keeper| {
        let _ = hears.send(Event::Answer(Input::NobodyThere { keeper }));
    };
    let links = Arc::new(Links {
        events: to_events,
        files: Arc::clone(&files),
        peers: Peers::new(
            folder.id(),
            member.address.clone(),
            member.secret.clone(),
            patience(member),
            Box::new(nobody),
            member.runtime.clone(),
            ended.clone(),
        ),
        view: Mutex::new(View {
            role: Role::Starting,
            record: None,
            epoch: facts.epoch,
            position: end.position,
            ends: BTreeMap::new(),
        }),
        leading: AtomicBool::new(false),
        joining: Mutex::new(HashMap::new()),
        bucket: Mutex::new(None),
        ended,
        runtime: member.runtime.clone(),
    });
    let back: Arc<dyn Back> = Arc::<Links>::clone(&links);
    let decider = Decider::new(
        Begin {
            loaded: Loaded::default(),
            store: facts.store.unwrap_or_default(),
            epoch: facts.epoch,
            mode: Mode::Copy,
            settings: settings.store.clone(),
        },
        files,
        Arc::clone(&gate),
        Arc::clone(&back),
        Arc::clone(&shared),
        from_state,
        machine_clocks(),
        AtWork::open(&*disk, &path),
        Chores::new(to_chores, to_state.clone(), proven, log_since, damage),
    );
    let state = thread("celler-state", &gate, move || decider.run())?;
    let chores = thread("celler-files", &gate, move || {
        while let Ok(chore) = waiting_chores.recv() {
            chore();
        }
    })?;
    let life = Arc::new(Life {
        id: folder.id(),
        state: to_state,
        gate,
        shared,
        links,
        back,
        reads_until: AtomicU64::new(0),
        fresh_at: AtomicU64::new(0),
        accepted: AtomicU64::new(0),
        queued: AtomicUsize::new(0),
        waiting: AtomicUsize::new(0),
        beat: AtomicU64::new(steady()),
    });
    member.set_life(Some(Arc::clone(&life)));
    let now = Instant::now();
    Ok(Driver {
        member: Arc::clone(member),
        life,
        events,
        node,
        folder,
        path,
        disk,
        stands: 0,
        lost: false,
        bad_reads: 0,
        moved: None,
        state,
        chores,
        spares: Spares::default(),
        next: None,
        leading: false,
        until: 0,
        tick_at: now,
        measured: None,
        disk_failed: false,
        unsynced: None,
        gather: GATHER,
        checking: false,
        stuck: None,
        held: Vec::new(),
        later: Vec::new(),
        questions: 0,
        asked: None,
        seen: None,
        referee_trouble: None,
        looking: false,
        look_at: now,
        clock_at: now,
        clock_off: false,
        filters: None,
        list: Vec::new(),
        ends: BTreeMap::new(),
        fetched: None,
        fetching: false,
        has_all: false,
        joined_at: None,
        fetch_at: now,
        fetches: 0,
        join: None,
        leaves_since: None,
        waits_as_last: false,
        why: None,
        submits_wait: false,
        accept_loss: false,
        clean: layout.old_ones(),
        bucket: None,
        adding: Adding::No,
        was_listed: false,
        hold_until: None,
        hold_next: now,
        proposal: None,
    })
}

impl Driver {
    pub fn tell(&self, event: Event) {
        let _ = self.life.links.events.send(event);
    }

    fn run(mut self) -> Next {
        loop {
            self.look();
            if let Some(next) = self.next.take() {
                return self.end(next);
            }
            match self.events.recv_timeout(self.wait()) {
                Ok(event) => self.event(event),
                Err(RecvTimeoutError::Timeout) => {}
                // It holds a sender itself.
                Err(RecvTimeoutError::Disconnected) => return self.end(Next::Abandoned),
            }
        }
    }

    fn wait(&self) -> Duration {
        let mut at = self.tick_at;
        if let Some((_, again)) = &self.stuck {
            at = at.min(*again);
        }
        if let Some(unsynced) = &self.unsynced {
            at = at.min(unsynced.since + self.gather);
        }
        if let Some(until) = self.hold_until {
            at = at.min(until);
        }
        at.saturating_duration_since(Instant::now())
    }

    /// What is due.
    fn look(&mut self) {
        let now = Instant::now();
        if let Some((frame, again)) = self.stuck.take() {
            if now < again {
                self.stuck = Some((frame, again));
            } else if !self.append(frame) {
                self.fail_disk();
            }
        }
        let due = self.unsynced.as_ref().is_some_and(|unsynced| {
            // On a copy that catches up, the next frame is on its way.
            !self.checking
                || unsynced.frames >= FRAMES
                || now.saturating_duration_since(unsynced.since) >= self.gather
        });
        if due {
            self.sync();
        }
        if self.stuck.is_none() {
            for output in std::mem::take(&mut self.later) {
                self.output(output, false);
            }
            for input in std::mem::take(&mut self.held) {
                self.input(input);
            }
        }
        self.look_at_hold(now);
        if now >= self.tick_at {
            let every = Duration::from_millis((self.member.settings.limit_ms / 10).max(5));
            self.tick_at = now + every;
            self.tick(now);
        }
    }

    fn event(&mut self, event: Event) {
        match event {
            Event::From(from, message) => self.from(from, message),
            Event::Propose(frame) if self.hold_until.is_some() => self.proposal = Some(frame),
            Event::Propose(frame) => self.input(Input::Propose { frame }),
            Event::Work(work) => {
                work(&mut self.folder);
                self.measured = None;
                if self.folder.failed().is_some() {
                    self.fail_disk();
                }
            }
            Event::Answer(input) => {
                if matches!(input, Input::Checked { .. }) {
                    self.checking = false;
                    if self.stuck.is_some() {
                        return self.held.push(input);
                    }
                }
                self.input(input);
                if !self.checking {
                    self.life.waiting.store(0, Ordering::Release);
                }
            }
            Event::Referee(no, input) => {
                if self.asked.as_ref().is_some_and(|asked| asked.no == no) {
                    self.asked = None;
                    self.tell_of_referee(&input);
                    if let Input::RefereeRead(Ok(Some((_, record)))) = &input {
                        self.see(record.clone());
                    }
                    self.input(input);
                }
            }
            Event::Looked(record) => {
                self.looking = false;
                if let Some(record) = record {
                    self.see(record);
                }
            }
            Event::Clock(heard) => self.life.links.peers.clocks().referee(heard),
            Event::Fetched(from, listed, done) => {
                self.fetching = false;
                let join = self.join.take();
                match done {
                    Ok(()) => {
                        let joined = self.joined_at;
                        self.has_all |= listed.is_some_and(|at| joined.is_none_or(|j| j < at));
                        self.node.has_files(true);
                        self.fetched = Some((from, Instant::now()));
                        if let Some((_, message)) = join.filter(|(to, _)| *to == from) {
                            self.life.links.peers.send(from, &message);
                        }
                    }
                    Err(why) => tracing::warn!(%why, "the files of the writer are not all here"),
                }
            }
            Event::Missing(names) => self.get_missing(names),
            Event::Got(done) => {
                self.fetching = false;
                if let Err(why) = done {
                    tracing::warn!(%why, "the missing files are still not here");
                }
            }
            Event::Bucket(epoch, news) => {
                if epoch == self.folder.facts().epoch {
                    self.bucket_news(epoch, news);
                }
            }
            Event::Force(note) => self.input(Input::Force { note }),
            Event::HandOver(to) => self.input(Input::HandOver { to }),
            Event::AcceptLoss(note) if self.leading => {
                tracing::warn!(%note, "a person accepts the loss: submits are answered again");
                *lock(&self.life.shared.lost) = None;
                self.accept_loss = true;
                self.life.gate.hold_submits(false);
            }
            Event::AcceptLoss(note) => self.input(Input::Force { note }),
            Event::RaiseFormat(format) => self.input(Input::RaiseFormat(format)),
            Event::Retire => self.retire(),
            Event::Abandon => self.next = Some(Next::Abandoned),
        }
    }

    // --- What the node hears ---

    /// The refuge is looked at before anything that the node hears: a sync that
    /// only the memory has is never told as one of the disk.
    fn input(&mut self, input: Input) {
        let stands = self.stands_now();
        if stands != self.stands {
            // Away, back and away again between two looks are two stays.
            if self.stands != 0 {
                self.hears(Input::OnMemory(false));
            }
            if stands != 0 {
                self.hears(Input::OnMemory(true));
            }
            self.stands = stands;
        }
        self.hears(input);
        if self.node.ground().lost != self.lost {
            self.note_loss();
        }
    }

    /// Which stay in memory it is; 0: everything is on the disk.
    fn stands_now(&self) -> u64 {
        let refuge = self.life.shared.refuge.as_ref();
        refuge.map_or(0, |refuge| refuge.stands())
    }

    fn note_loss(&mut self) {
        self.lost = !self.lost;
        let mut lost = lock(&self.life.shared.lost);
        if self.lost {
            let end = self.folder.end().position;
            *lost = Some(format!(
                "this machine lost its memory while the disk was away; its log ends at position \
                 {end} and it asks the others for the rest"
            ));
        } else if self.leading {
            let end = self.folder.end().position;
            let what = format!(
                "no other keeper had the changes after position {end}: what was answered between \
                 that and the loss of the memory is gone"
            );
            tracing::error!("LOST MEMORY: {what}");
            *lost = Some(what);
        } else {
            *lost = None;
        }
    }

    fn hears(&mut self, input: Input) {
        if self.next.is_some() {
            return;
        }
        let outputs = self.node.handle(steady() / 1_000, input);
        let until = self.node.answers_until().saturating_mul(1_000);
        // Less time counts at once, more time only when all is carried out.
        if until < self.until {
            self.set_until(until);
        }
        self.know_places();
        let over = self.node.is_over();
        let mut written = true;
        for output in outputs {
            written = self.output(output, over);
            if !written {
                break;
            }
        }
        if until != self.until {
            self.set_until(until);
            self.life.gate.look();
        }
        if !written {
            self.fail_disk();
        }
        if over && self.next.is_none() {
            self.next = Some(Next::Again);
        }
    }

    fn set_until(&mut self, until: u64) {
        self.until = until;
        self.life.gate.answers_until(until);
        let reads = if self.leading { 0 } else { until / 1_000 };
        self.life.reads_until.store(reads, Ordering::Release);
    }

    /// The addresses of the list, when it is another one.
    fn know_places(&mut self) {
        let Some(record) = self.node.record() else {
            return;
        };
        if record.list != self.list {
            self.list.clone_from(&record.list);
            for place in &self.list {
                if place.kind != PlaceKind::Bucket {
                    self.life.links.peers.lives_at(place.id, &place.address);
                }
            }
        }
    }

    fn is_listed(&self, id: &KeeperId) -> bool {
        let record = self.node.record();
        record.is_some_and(|record| record.list.iter().any(|place| place.id == *id))
    }

    /// A keeper that is not listed counts only after it has looked at all files
    /// here: only then new ones go there too (rule 25).
    fn counts(&self, id: &KeeperId) -> bool {
        self.is_listed(id) || self.life.links.is_joining(id) || self.is_bucket(id)
    }

    fn from(&mut self, from: KeeperId, message: Message) {
        let is_frame = matches!(message, Message::Frame { .. });
        if is_frame {
            self.life.queued.fetch_sub(1, Ordering::AcqRel);
            if self.stuck.is_some() {
                // There is no room for it: the writer sends it again.
                return;
            }
        }
        match &message {
            Message::Join { place, .. } if self.leading => {
                if place.kind != PlaceKind::Bucket {
                    self.life.links.peers.lives_at(from, &place.address);
                }
                if !self.counts(&from) {
                    return;
                }
            }
            Message::Mine { end, .. } if self.leading => {
                if !self.counts(&from) {
                    return;
                }
                self.ends.insert(from, end.position);
            }
            Message::Accepted { .. } if !self.leading => self.look_at_files(from),
            _ => {}
        }
        if self.leading && !self.is_listed(&from) {
            if let Some((_, at)) = lock(&self.life.links.joining).get_mut(&from) {
                *at = Instant::now();
            }
        }
        self.input(Input::From { from, message });
        if is_frame {
            if self.checking {
                self.life.waiting.fetch_add(1, Ordering::AcqRel);
            } else {
                self.life.waiting.store(0, Ordering::Release);
            }
        }
    }

    // --- What the node wants ---

    /// Ask the state thread; its answer comes back as an event.
    fn on_state(&self, work: impl FnOnce(&mut Decider) -> Option<Input> + Send + 'static) {
        let events = self.life.links.events.clone();
        let _ = self.life.state.send(ToState::Do(Box::new(move |decider| {
            if let Some(input) = work(decider) {
                let _ = events.send(Event::Answer(input));
            }
        })));
    }

    /// `false`: the disk failed, and nothing after this may happen. `over`: the
    /// node is finished, so the state is of no use any more.
    fn output(&mut self, output: Output, over: bool) -> bool {
        let life = Arc::clone(&self.life);
        match output {
            Output::Send { to, message } => self.send(to, message),
            Output::Facts(facts) => return self.note(facts),
            Output::Append(frame) => return self.append(frame),
            Output::SetAside { after } => {
                if let Err(error) = self.folder.set_aside_after(after.position) {
                    tracing::error!(%error, "the end of the log was not set aside");
                    return false;
                }
                life.links.files.forget_after(after.position);
                tracing::info!(after = after.position, "the end of the log was set aside");
            }
            Output::ReadReferee => self.ask(None),
            Output::WriteReferee { expect, record } => {
                self.was_listed = self.is_listed(&life.id);
                self.ask(Some((expect, record)));
            }
            Output::CloseBucket { epoch, place } => self.close_bucket(epoch, place),
            Output::Check(frame) if !self.later.is_empty() => self.later.push(Output::Check(frame)),
            Output::Check(frame) => {
                self.checking = true;
                self.on_state(move |decider| {
                    let end = frame.end();
                    decider
                        .check(&frame)
                        .map(|good| Input::Checked { end, good })
                });
            }
            Output::Apply { up_to } if up_to > self.there(up_to) => {
                self.later.push(Output::Apply { up_to });
            }
            Output::Apply { up_to } => {
                life.accepted.store(up_to, Ordering::Release);
                if !over {
                    self.on_state(move |decider| {
                        decider.apply(up_to).map(|state| Input::Applied {
                            position: up_to,
                            state,
                        })
                    });
                }
            }
            Output::Follow { accepted } => self.follow(accepted, over),
            Output::Lead { epoch, after } => self.lead(epoch, after),
            Output::Accepted { position } => {
                life.accepted.store(position, Ordering::Release);
                // The answers leave from here, so the state thread goes on.
                life.gate.accepted(position);
                let _ = life.state.send(ToState::Accepted(position));
            }
            Output::HoldDoor(hold) => life.gate.hold(hold),
            Output::HoldSubmits(hold) => {
                self.submits_wait = hold;
                self.accept_loss &= hold;
                life.gate.hold_submits(hold && !self.accept_loss);
            }
            Output::Find { of, ends } => self.find(of, ends),
            Output::SendLog { to, epoch, after } => {
                let up_to = self.folder.end().position;
                match self.bucket.as_ref().filter(|_| self.is_bucket(&to)) {
                    Some(bucket) => bucket.log(epoch, up_to),
                    None => {
                        let reader = life.links.files.reader().clone();
                        life.links.peers.send_log(to, reader, epoch, after, up_to);
                    }
                }
            }
            Output::CopyFrom { writer, address } => self.next = Some(Next::Copy(writer, address)),
            Output::NewFolder => self.next = Some(Next::NewFolder),
            Output::MayLeave => self.next = Some(self.after_leaving()),
            Output::Stop(why) => {
                // Else it goes on as a place; its role says why.
                if over {
                    self.next = Some(Next::Stopped(why));
                }
            }
            Output::Say(role) => {
                tracing::info!(?role, address = %self.member.address, "the role of this keeper");
                self.publish();
            }
            other => tracing::error!(?other, "this keeper cannot do that"),
        }
        true
    }

    /// The state is loaded again: what was to be applied is part of that. A look
    /// at a frame stays, because the node waits for its answer.
    fn only_checks_later(&mut self) {
        self.later
            .retain(|output| matches!(output, Output::Check(_)));
    }

    /// Up to this position, or up to a frame that still finds no room.
    fn there(&self, up_to: u64) -> u64 {
        let stuck = self.stuck.as_ref().map(|(frame, _)| frame.head.position);
        stuck.map_or(up_to, |stuck| up_to.min(stuck.saturating_sub(1)))
    }

    fn follow(&mut self, up_to: u64, over: bool) {
        self.only_checks_later();
        let accepted = self.there(up_to);
        if accepted < up_to {
            self.later.insert(0, Output::Apply { up_to });
        }
        let life = &self.life;
        self.leading = false;
        life.links.leading.store(false, Ordering::Release);
        life.accepted.store(accepted, Ordering::Release);
        let generation = life.gate.next_generation(accepted);
        life.gate.hold(false);
        life.gate.hold_submits(false);
        self.submits_wait = false;
        self.accept_loss = false;
        self.ends.clear();
        if let Some(bucket) = &self.bucket {
            bucket.leave();
        }
        *lock(&life.links.bucket) = None;
        self.adding = Adding::No;
        self.hold_until = None;
        self.proposal = None;
        if !over {
            self.on_state(move |decider| {
                decider
                    .follow(generation, accepted)
                    .map(|state| Input::Applied {
                        position: accepted,
                        state,
                    })
            });
        }
    }

    fn lead(&mut self, epoch: u64, after: End) {
        let life = &self.life;
        let store = self.folder.facts().store.unwrap_or_default();
        let generation = life.gate.next_generation(after.position);
        life.gate.hold(true);
        life.gate.hold_submits(true);
        life.accepted.store(after.position, Ordering::Release);
        self.on_state(move |decider| {
            let state = decider.lead(generation, epoch, after, store)?;
            Some(Input::Applied {
                position: after.position,
                state,
            })
        });
        self.leading = true;
        self.publish();
        self.life.links.leading.store(true, Ordering::Release);
    }

    /// Which of these ends the own log has.
    fn find(&self, of: KeeperId, ends: Vec<End>) {
        let reader = self.life.links.files.reader().clone();
        let listed = self.is_listed(&of) || self.is_bucket(&of);
        self.on_state(move |_| {
            let has = |end: &End| matches!(reader.end_at(end.position), Ok(Some(at)) if at == *end);
            let end = ends.into_iter().find(has).filter(|end| {
                // A place on the list has to get the log, however long it is.
                listed || {
                    let logs = reader.log_files();
                    let after = logs.iter().filter(|log| log.first > end.position);
                    let far = after.map(|log| log.size).sum::<u64>() > FAR;
                    let covers = |(_, note): &(_, rustvello_celler_log::SnapshotNote)| {
                        note.end.position > end.position
                    };
                    !(far && snapshots(&reader).iter().any(covers))
                }
            });
            Some(Input::Found { of, end })
        });
    }

    // --- A bucket ---

    fn is_bucket(&self, id: &KeeperId) -> bool {
        self.bucket
            .as_ref()
            .is_some_and(|bucket| bucket.id() == Some(*id))
    }

    fn listed_bucket(&self) -> Option<&Place> {
        let record = self.node.record()?;
        record
            .list
            .iter()
            .find(|place| place.kind == PlaceKind::Bucket)
    }

    /// The bucket at this address, with a thread that speaks for it.
    fn bucket_at(&mut self, address: &str) -> RustvelloResult<Arc<BucketPlace>> {
        if let Some(bucket) = self.bucket.as_ref().filter(|old| old.address() == address) {
            return Ok(Arc::clone(bucket));
        }
        if let Some(old) = &self.bucket {
            old.leave();
        }
        let (settings, life) = (&self.member.settings, &self.life);
        let bucket = BucketPlace::open(settings, &life.links, &life.shared, address)?;
        self.bucket = Some(Arc::clone(&bucket));
        Ok(bucket)
    }

    fn close_bucket(&mut self, epoch: u64, place: Place) {
        match self.bucket_at(&place.address) {
            Ok(bucket) => {
                *lock(&self.life.links.bucket) = Some(Arc::clone(&bucket));
                let accepted = self.life.accepted.load(Ordering::Acquire);
                let accepted = accepted.max(self.folder.facts().accepted);
                bucket.close(epoch, place, accepted, !self.was_listed);
            }
            Err(error) => {
                self.next = Some(Next::Stopped(format!(
                    "the store has a bucket on its list, and this keeper cannot use it: {error}"
                )));
            }
        }
    }

    fn bucket_news(&mut self, epoch: u64, news: BucketNews) {
        match news {
            BucketNews::Closed {
                place,
                end,
                last,
                reload,
            } => {
                self.unsynced = None;
                // The folder ends as the bucket does, with that frame or without.
                self.stuck = None;
                self.only_checks_later();
                if reload {
                    // The memory was made from an empty folder.
                    let generation = self.life.gate.next_generation(end.position);
                    self.on_state(move |decider| {
                        decider.follow(generation, end.position);
                        None
                    });
                }
                let last = last.map(|last| *last);
                self.input(Input::BucketClosed { place, end, last });
            }
            BucketNews::TooFar => {
                tracing::warn!("this folder is too old to go on from the bucket: a new one begins");
                self.next = Some(Next::NewFolder);
            }
            BucketNews::Nearly => self.hold(Instant::now()),
            BucketNews::Here(place) => {
                self.adding = Adding::Here;
                self.from(place.id, Message::Join { epoch, place });
            }
            BucketNews::Damage(what) => self.on_state(move |decider| {
                decider.chores.note_damage(what);
                None
            }),
            BucketNews::Wrong(why) if self.leading && self.listed_bucket().is_none() => {
                // The store goes on as it did without it.
                self.adding = Adding::GivenUp;
                self.hold_until = None;
                *lock(&self.life.links.bucket) = None;
                self.on_state(move |decider| {
                    decider
                        .chores
                        .note_damage(format!("it was not made a place: {why}"));
                    None
                });
            }
            BucketNews::Wrong(why) => self.next = Some(Next::Stopped(why)),
        }
    }

    /// A writer whose list lacks the bucket of its settings puts it there; one
    /// that has it keeps it in order.
    fn look_at_bucket(&mut self, now: Instant) {
        if !self.leading || self.leaves_since.is_some() {
            return;
        }
        let epoch = self.folder.facts().epoch;
        if self.listed_bucket().is_some() {
            if let Some(bucket) = &self.bucket {
                bucket.keep(epoch);
            }
            return;
        }
        match self.adding {
            Adding::No => {
                let Some(address) = self.member.settings.bucket.clone() else {
                    return;
                };
                match self.bucket_at(&address) {
                    Ok(bucket) => {
                        self.adding = Adding::Copies;
                        // First: what is not put there from now on is copied.
                        *lock(&self.life.links.bucket) = Some(Arc::clone(&bucket));
                        bucket.add(epoch);
                    }
                    Err(error) => {
                        tracing::error!(%error, "the bucket is not used");
                        self.adding = Adding::GivenUp;
                    }
                }
            }
            // Under load it is always one frame behind: wait for it again.
            Adding::Here if now >= self.hold_next => self.hold(now),
            _ => {}
        }
    }

    fn hold(&mut self, now: Instant) {
        self.hold_until = Some(now + HOLD);
        self.hold_next = now + 4 * HOLD;
    }

    fn look_at_hold(&mut self, now: Instant) {
        let Some(until) = self.hold_until else {
            return;
        };
        if now >= until || self.listed_bucket().is_some() {
            self.hold_until = None;
            if let Some(frame) = self.proposal.take() {
                self.input(Input::Propose { frame });
            }
        }
    }

    fn tell_bucket(&self, message: &Message) {
        let Some(bucket) = &self.bucket else {
            return;
        };
        match message {
            Message::Frame { epoch, bytes } => match Frame::read(bytes) {
                Ok(Some(frame)) => bucket.frame(*epoch, frame),
                _ => tracing::error!("a frame for the bucket is not readable"),
            },
            Message::Accepted {
                epoch,
                at: Some(at),
                ..
            } => bucket.look(*epoch, *at),
            // The rest is for keepers.
            _ => {}
        }
    }

    fn send(&mut self, to: KeeperId, message: Message) {
        if self.is_bucket(&to) {
            return self.tell_bucket(&message);
        }
        match &message {
            Message::Join { .. } => {
                // Once it is on the list, it looks once more: see `look_at_files`.
                self.has_all = false;
                self.joined_at = Some(Instant::now());
                if !self.has_files_of(&to) {
                    self.join = Some((to, message));
                    return self.fetch(to, None);
                }
            }
            // One that was taken off the list becomes silent and joins again.
            Message::Frame { .. } | Message::Accepted { .. }
                if self.leading && !self.counts(&to) =>
            {
                return
            }
            _ => {}
        }
        self.life.links.peers.send(to, &message);
    }

    fn has_files_of(&self, writer: &KeeperId) -> bool {
        let fresh = Duration::from_millis(self.member.settings.silent_ms.max(2_000));
        self.fetched
            .is_some_and(|(from, at)| from == *writer && at.elapsed() < fresh)
    }

    /// Before this keeper asks to be listed, it fetches the payloads and the
    /// files of finished runs that it lacks. From the look at the writer's folder
    /// on, the writer puts every new one here too.
    fn fetch(&mut self, from: KeeperId, listed: Option<Instant>) {
        self.get(
            from,
            |file| FileKind::from(file.kind) != FileKind::Snapshot,
            move |done| Event::Fetched(from, listed, done),
        );
    }

    /// A keeper on the list gets every new file, but it may have missed some from
    /// before: one that came just while it was put on the list, or those that only
    /// the memory of its machine had. So it asks the writer once more, after each
    /// start and each time that it was put on the list.
    fn look_at_files(&mut self, writer: KeeperId) {
        let me = self.life.id;
        let mut list = self.seen.iter().flat_map(|record| &record.list);
        let listed = list.any(|place| place.id == me);
        let now = Instant::now();
        if self.has_all || !(listed || self.lost) || now < self.fetch_at {
            return;
        }
        self.fetch_at = now + FETCH_EVERY;
        self.fetch(writer, listed.then_some(now));
    }

    /// Each time from another keeper of the list.
    fn get_missing(&mut self, names: Vec<String>) {
        let now = Instant::now();
        if now < self.fetch_at || self.fetching {
            return;
        }
        let me = self.life.id;
        let record = self.node.record().or(self.seen.as_ref());
        let others: Vec<KeeperId> = record
            .iter()
            .flat_map(|record| &record.list)
            .filter(|place| place.id != me && place.kind != PlaceKind::Bucket)
            .map(|place| place.id)
            .collect();
        if others.is_empty() {
            return;
        }
        self.fetch_at = now + FETCH_EVERY;
        self.fetches += 1;
        let from = others[self.fetches % others.len()];
        self.get(
            from,
            move |file| FileKind::from(file.kind) == FileKind::Cold && names.contains(&file.name),
            Event::Got,
        );
    }

    fn get(
        &mut self,
        from: KeeperId,
        wanted: impl Fn(&FileInfo) -> bool + Send + 'static,
        tell: impl FnOnce(Result<(), String>) -> Event + Send + 'static,
    ) {
        let links = Arc::clone(&self.life.links);
        let Some(address) = links.peers.address_of(&from).filter(|_| !self.fetching) else {
            return;
        };
        self.fetching = true;
        let back = Arc::clone(&self.life.back);
        self.member.runtime.spawn(async move {
            let work = async {
                let conn = links.peers.open(&address, from).await?;
                let info = look_at_folder(&conn).await?;
                let wanted = info.files.into_iter().filter(wanted).collect();
                get_files(&conn, &back, &links.files, wanted).await
            };
            let done: RustvelloResult<()> = tokio::select! {
                biased;
                () = links.ended.cancelled() => return,
                done = work => done,
            };
            let done = done.map_err(|error| error.to_string());
            let _ = links.events.send(tell(done));
        });
    }

    // --- The disk ---

    fn note(&mut self, facts: Facts) -> bool {
        // They name an accepted position: the log has to reach it on the disk.
        if self.unsynced.is_some() {
            if let Err(error) = self.life.shared.flush(&mut self.folder) {
                self.say_failed(&error);
                return false;
            }
        }
        let newer = facts.epoch > self.folder.facts().epoch;
        let begin = Instant::now();
        loop {
            match self.folder.set_facts(facts.clone()) {
                Ok(())
                    if newer && self.stands_now() != 0 && !self.node.epoch_may_be_in_memory() =>
                {
                    // A new process could follow an older writer again. A disk that
                    // was only slow has it in a moment; without it this folder is
                    // given up, and the next one is a whole copy.
                    if !self.is_back_on_disk(begin + NOTE_WAIT) {
                        tracing::error!("the epoch is only in memory, and nobody knows it");
                        return false;
                    }
                    return true;
                }
                Ok(()) => return true,
                Err(error) if is_no_room(&error) && begin.elapsed() < NOTE_WAIT => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(error) => {
                    tracing::error!(%error, "the epoch was not noted on the disk");
                    return false;
                }
            }
        }
    }

    /// Waits until everything that is in memory is on the disk too.
    fn is_back_on_disk(&self, until: Instant) -> bool {
        while self.stands_now() != 0 {
            if Instant::now() >= until {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        true
    }

    fn append(&mut self, frame: Frame) -> bool {
        let shared = &self.life.shared;
        match self.folder.append(&frame) {
            Ok(()) => {
                shared.disk_full.store(false, Ordering::Release);
                if !self.leading {
                    self.life.links.files.keep_frame(&frame);
                    let waiting = self.life.waiting.load(Ordering::Acquire);
                    self.life
                        .waiting
                        .store(waiting.saturating_sub(1), Ordering::Release);
                }
                let (since, frames) = self
                    .unsynced
                    .as_ref()
                    .map_or((Instant::now(), 0), |before| (before.since, before.frames));
                self.unsynced = Some(Unsynced {
                    end: frame.end(),
                    since,
                    frames: frames + 1,
                });
                true
            }
            Err(error) if is_no_room(&error) => {
                if !shared.disk_full.swap(true, Ordering::AcqRel) {
                    tracing::error!(%error, "STORE FULL (disk): this keeper confirms nothing");
                }
                self.stuck = Some((frame, Instant::now() + NO_ROOM_WAIT));
                true
            }
            Err(error) => {
                self.say_failed(&error);
                false
            }
        }
    }

    fn sync(&mut self) {
        let Some(unsynced) = self.unsynced.take() else {
            return;
        };
        let begin = Instant::now();
        let flushed = self.life.shared.flush(&mut self.folder);
        self.gather = (2 * begin.elapsed()).clamp(GATHER, MOST_GATHER);
        match flushed {
            Ok(()) => {
                self.spares.make(&self.folder);
                self.input(Input::Synced { end: unsynced.end });
            }
            Err(error) => {
                self.say_failed(&error);
                self.fail_disk();
            }
        }
    }

    fn say_failed(&self, error: &LogError) {
        tracing::error!(%error, folder = %self.path.display(), "the disk of this keeper failed");
    }

    /// No second try (rule 19): the others go on without this folder.
    fn fail_disk(&mut self) {
        if !std::mem::replace(&mut self.disk_failed, true) {
            self.input(Input::DiskFailed);
        }
    }

    // --- The referee ---

    /// Ask on a thread of its own: it may take long, or never answer.
    fn ask(&mut self, write: Option<(Option<Version>, Record)>) {
        self.questions += 1;
        let no = self.questions;
        let limit = Duration::from_millis(self.member.settings.limit_ms.max(2_000));
        self.asked = Some(Asked {
            no,
            write: write.is_some(),
            until: Instant::now() + limit,
        });
        self.with_referee(move |referee, events| {
            let input = match write {
                None => Input::RefereeRead(referee.read()),
                Some((expect, record)) => {
                    Input::RefereeWrote(referee.write(expect.as_ref(), &record))
                }
            };
            let _ = events.send(Event::Referee(no, input));
        });
    }

    fn with_referee(&self, work: impl FnOnce(&dyn Referee, &Sender<Event>) + Send + 'static) {
        let referee = Arc::clone(&self.member.referee);
        let events = self.life.links.events.clone();
        // Without a thread there is no answer, and the time limit says so.
        let _ = std::thread::Builder::new()
            .name("celler-referee".into())
            .spawn(move || work(&*referee, &events));
    }

    fn late_referee(&mut self, now: Instant) {
        if self.asked.as_ref().is_some_and(|asked| now >= asked.until) {
            let write = self.asked.take().is_some_and(|asked| asked.write);
            let late = "it did not answer in time".to_owned();
            let input = if write {
                Input::RefereeWrote(Err(RefereeError::Unclear(late)))
            } else {
                Input::RefereeRead(Err(RefereeError::Away(late)))
            };
            self.tell_of_referee(&input);
            self.input(input);
        }
    }

    /// Log why the referee does not help: once per reason, not at every try.
    fn tell_of_referee(&mut self, input: &Input) {
        let error = match input {
            Input::RefereeRead(Err(error)) | Input::RefereeWrote(Err(error)) => Some(error),
            _ => None,
        };
        let Some(error) = error.filter(|error| **error != RefereeError::Changed) else {
            // A read that works does not mean that a write does.
            if matches!(input, Input::RefereeWrote(_)) {
                self.referee_trouble = None;
            }
            return;
        };
        let text = error.to_string();
        if self.referee_trouble.as_ref() != Some(&text) {
            tracing::warn!(referee = %self.member.referee.describe(), "{text}");
            self.referee_trouble = Some(text);
        }
    }

    /// Keep the newest record. A read can be older than what came before it.
    fn see(&mut self, record: Record) {
        let old = self.seen.as_ref().map_or(0, |seen| seen.epoch);
        if record.epoch >= old {
            self.seen = Some(record);
        }
    }

    /// A copy hears nothing of changes of the list: it looks itself.
    fn look_at_referee(&mut self, now: Instant) {
        if !self.leading && !self.looking && now >= self.look_at {
            let every = self.member.settings.limit_ms.max(500);
            self.look_at = now + Duration::from_millis(every);
            self.looking = true;
            self.with_referee(|referee, events| {
                let record = referee.read().ok().flatten().map(|(_, record)| record);
                let _ = events.send(Event::Looked(record));
            });
        }
        if now >= self.clock_at {
            self.clock_at = now + CLOCK_EVERY;
            self.with_referee(|referee, events| {
                let heard = referee.has_clock().then(|| (referee.clock(), steady()));
                let _ = events.send(Event::Clock(heard));
                referee.check();
            });
        }
    }

    // --- Now and then ---

    fn tick(&mut self, now: Instant) {
        self.life.beat.store(steady(), Ordering::Relaxed);
        self.late_referee(now);
        self.look_at_copiers();
        self.look_who_hears();
        self.input(Input::Tick);
        if self
            .measured
            .is_none_or(|at| now >= at + Duration::from_secs(2))
        {
            self.measured = Some(now);
            measure(&self.folder, &*self.disk, &self.path, &self.life.shared);
            self.read_filters();
        }
        self.look_at_reads(now);
        self.look_at_clock();
        self.look_at_referee(now);
        self.look_at_bucket(now);
        self.publish();
        if self.member.abandoned.is_cancelled() {
            self.next = Some(Next::Abandoned);
            return;
        }
        if self.why.is_none() {
            if let Some(why) = self.life.gate.stopped() {
                self.why = Some(why);
                self.retire();
            }
        }
        if self.member.leaving.is_cancelled() {
            self.retire();
        }
        self.look_at_leaving(now);
    }

    /// Leave the list, or hand the work over (rule 3).
    fn retire(&mut self) {
        if self.leaves_since.is_none() {
            self.leaves_since = Some(Instant::now());
            self.look_at_copiers();
            self.input(Input::Retire);
        }
    }

    /// It does not wait for ever until somebody lets it go.
    fn look_at_leaving(&mut self, now: Instant) {
        let Some(since) = self.leaves_since.filter(|_| self.next.is_none()) else {
            return;
        };
        let settings = &self.member.settings;
        let usual = Duration::from_millis(settings.silent_ms + settings.limit_ms + 1_000);
        let last = self.node.is_last_copy();
        if last && !std::mem::replace(&mut self.waits_as_last, true) {
            tracing::warn!(
                "LAST COPY: this keeper is to stop, and nobody else has the whole store. \
                 Another keeper is getting it: this one waits for that, but not longer than \
                 {} s",
                LAST_COPY_WAITS.max(usual).as_secs()
            );
        }
        let at_most = if last {
            LAST_COPY_WAITS.max(usual)
        } else {
            usual
        };
        if now < since + at_most {
            return;
        }
        if last {
            tracing::error!(
                "LAST COPY: this keeper goes, and no other one has the whole store. All that was \
                 accepted is in its folder {} and nowhere else: keep it, and start a keeper on it \
                 again. Without it the store begins empty or not at all",
                self.path.display()
            );
        } else {
            tracing::warn!("nobody let this keeper go in time: it goes without");
        }
        self.next = Some(self.after_leaving());
    }

    /// Tell the node whether a keeper that it does not know yet copies the store from
    /// this one. That one has nothing else, so the last full copy stays for it.
    fn look_at_copiers(&mut self) {
        let mut copied = false;
        if self.leading && self.life.shared.being_copied() {
            let silent = Duration::from_millis(self.member.settings.silent_ms);
            let list = self.node.record().map(|record| record.list.as_slice());
            let peers = &self.life.links.peers;
            let copiers = peers.not_listed(list.unwrap_or_default(), silent);
            copied = !copiers.is_empty();
            if self.leaves_since.is_some() {
                // It may have been stopped too.
                for copier in copiers {
                    peers.look_for(copier);
                }
            }
        }
        self.node.others_copy(copied);
    }

    /// A writer that gets no answers has to know whether the others are away, or it is cut
    /// off itself.
    fn look_who_hears(&mut self) {
        let silent = Duration::from_millis(self.member.settings.silent_ms);
        let peers = &self.life.links.peers;
        let owe = self.node.unanswered();
        if !owe.is_empty() {
            let epoch = self.node.record().map_or(0, |record| record.epoch);
            peers.ask_who_hears(&owe, epoch);
        }
        self.node.others_live(peers.hear_this_one(silent));
    }

    fn after_leaving(&self) -> Next {
        let Some(why) = self.why.clone().filter(|_| !self.member.goes()) else {
            return Next::Left;
        };
        let mut lines = self.life.shared.status().lines.clone().into_iter();
        let damage = lines.any(|line| matches!(line, Line::Damage { .. }));
        let me = self.life.id;
        let others = self.seen.iter().flat_map(|record| &record.list);
        if damage && others.into_iter().any(|place| place.id != me) {
            // The others have what this disk lost.
            return Next::NewFolder;
        }
        Next::Stopped(why)
    }

    /// A writer that cannot read its disk leaves the work to a place that has one.
    fn look_at_reads(&mut self, now: Instant) {
        const BETWEEN: Duration = Duration::from_secs(5);
        let failed = self.life.shared.bad_reads.load(Ordering::Relaxed);
        if failed == self.bad_reads || !self.leading {
            self.bad_reads = failed;
            return;
        }
        if self.moved.is_some_and(|at| now < at + BETWEEN) {
            return;
        }
        self.bad_reads = failed;
        if let Some(to) = self.node.another_disk() {
            tracing::warn!("this disk cannot be read: another keeper becomes the writer");
            self.moved = Some(now);
            self.input(Input::HandOver { to });
        }
    }

    /// Files of finished runs came from another keeper, or this one has just started.
    /// Were their filters not in memory when it becomes the writer, its first submits
    /// would wait for all of them.
    fn read_filters(&mut self) {
        let waits = |(at, reads): &(Instant, JoinHandle<()>)| {
            at.elapsed() < FILTERS_EVERY || !reads.is_finished()
        };
        let files = Arc::clone(&self.life.links.files);
        if self.filters.as_ref().is_some_and(waits) || !files.lacks_filters() {
            return;
        }
        let shared = Arc::clone(&self.life.shared);
        let reads = std::thread::Builder::new()
            .name("celler-filters".into())
            .spawn(move || files.read_filters(&shared.stopping));
        // Without a thread they are read when somebody needs them.
        self.filters = reads.ok().map(|reads| (Instant::now(), reads));
    }

    /// Rule 16: a copy whose clock is wrong lets the others take over first.
    fn look_at_clock(&mut self) {
        let off = self.life.links.clock_apart().is_some();
        if off != self.clock_off {
            self.clock_off = off;
            self.input(Input::ClockOff(off));
        }
    }

    /// Show everybody else how things stand.
    fn publish(&mut self) {
        let life = Arc::clone(&self.life);
        let role = self.node.role();
        if self.leading {
            self.seen = self.node.record().cloned().or(self.seen.take());
        } else if let Some(record) = self.node.record().filter(|_| self.seen.is_none()) {
            self.seen = Some(record.clone());
        }
        let ids = |record: &Record| record.list.iter().any(|place| place.id == life.id);
        let listed = self.seen.as_ref().is_some_and(ids);
        let in_step = match &role {
            Role::Copy { behind, .. } => *behind <= 1,
            _ => self.leading,
        };
        if in_step {
            life.fresh_at.store(steady() / 1_000, Ordering::Release);
        }
        life.shared
            .may_sweep
            .store(listed && in_step, Ordering::Release);
        {
            let mut view = lock(&life.links.view);
            if view.record != self.seen {
                view.record.clone_from(&self.seen);
            }
            view.role = role;
            view.epoch = self.folder.facts().epoch;
            view.position = self.folder.end().position;
            view.ends.clone_from(&self.ends);
        }
        life.links.peers.note_slow(self.node.slow_places());
        if let Some(record) = &self.seen {
            // After the view: whoever puts files on all places finds them in one
            // of the two.
            let mut joining = lock(&life.links.joining);
            joining.retain(|id, _| record.list.iter().all(|place| place.id != *id));
        }
        if listed && in_step {
            if let Some(clean) = self.clean.take() {
                let _ = std::thread::Builder::new()
                    .name("celler-clean".into())
                    .spawn(clean);
            }
        }
    }

    /// End the threads and give the folder back.
    fn end(mut self, next: Next) -> Next {
        let life = Arc::clone(&self.life);
        life.links.leading.store(false, Ordering::Release);
        if let Some(bucket) = self.bucket.take() {
            // Its thread ends by itself; the bucket refuses it from the next
            // writer on.
            bucket.leave();
        }
        *lock(&life.links.bucket) = None;
        self.member.set_life(None);
        if !matches!(next, Next::Abandoned) {
            // The others wait less when they hear that this one goes.
            life.links.peers.flush(Duration::from_millis(500));
        }
        life.over();
        // Whoever waits for the folder sees that nobody answers.
        drop(self.events);
        let _ = self.state.join();
        let _ = self.chores.join();
        if self.folder.failed().is_none() && !matches!(next, Next::Abandoned) {
            let mut facts = self.folder.facts().clone();
            let accepted = life.accepted.load(Ordering::Acquire);
            if accepted > facts.accepted {
                facts.accepted = accepted.min(self.folder.end().position);
                let noted = self
                    .folder
                    .sync()
                    .and_then(|()| self.folder.set_facts(facts));
                if let Err(error) = noted {
                    tracing::warn!(%error, "the accepted end of the log was not noted");
                }
            }
        }
        self.spares.wait();
        drop(self.folder);
        if let (Next::Left | Next::Stopped(_), Some(refuge)) = (&next, &life.shared.refuge) {
            super::ground::settle(refuge, life.shared.stall);
        }
        tracing::debug!(id = %hex(&life.id), "a life of the keeper has ended");
        next
    }
}
