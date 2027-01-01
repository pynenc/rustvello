//! A keeper of a group: what the others and the clients see of it (rules 1 to
//! 7). The deciding is done by [`rustvello_celler_repl::Node`], the carrying out
//! by [`super::driver`].
//!
//! One keeper can live on several folders, one after the other: after a full
//! copy, or when its disk failed, it goes on in a new folder, as a new keeper.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use rustvello_celler_log::disk::Disk;
use rustvello_celler_log::folder::Kind as FileKind;
use rustvello_celler_log::{End, Frame};
use rustvello_celler_repl::{
    FileReferee, Input, KeeperId, MemoryReferee, Message, Place, PlaceKind, Record, Referee, Role,
};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::bucket::BucketPlace;
use super::chores::hex;
use super::clock::{moment, off_by, steady, Heard, Witness};
use super::copy::{CopyProgress, Layout};
use super::decider::{is_stuck, Back, FolderWork, Shared, ToState, WAITING};
use super::driver::{open_life, supervise};
use super::files::{from_log, StoreFiles};
use super::folder_store::{blocking, flow_status, put_blob, raise_format, store_status, submit};
use super::gate::{ask_again, Gate};
use super::ground::{self, Grounds};
use super::peers::{open_letter, Peers};
use super::serve::{Beside, Runs};
use super::settings::KeeperSettings;
use super::status::{KeeperRole, KeeperStatus, Line, PlaceStatus};
use crate::body::Files;
use crate::call::Job;
use crate::link::{Door, Wants};
use crate::net::server::{Place as Open, Served, Turn};
use crate::net::{AdminAsk, Secret};
use crate::rows::format::readable;
use crate::rows::FORMAT;

/// How long a keeper that copies files counts as one that will be listed. Each
/// sign of it begins the time again.
const JOINING: Duration = Duration::from_secs(60);
/// Frames of one writer that may wait to be checked here.
const FRAMES_WAIT: usize = 512;
/// How long a hand-over is waited for.
const HANDS_OVER: Duration = Duration::from_secs(3);
/// Looks in a row at the thread that decides, without a sign of life of it, until it
/// counts as one that hangs. Looks and not time: a process that was frozen makes none.
const LOOKS: u32 = 10;

pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What the driver is told.
pub(super) enum Event {
    From(KeeperId, Message),
    Propose(Frame),
    /// Another keeper on the list is to write.
    HandOver(KeeperId),
    Work(FolderWork),
    /// From the state thread, in the order in which it was asked.
    Answer(Input),
    /// The answer to the referee question with this number.
    Referee(u64, Input),
    /// The record as it is now, for people and for the list on a copy.
    Looked(Option<Record>),
    /// The referee's clock and the steady time when it was read, if it has one.
    Clock(Option<Heard>),
    /// All files of this keeper are here, or why not. The time: when they were
    /// asked for, if this keeper was on the list then.
    Fetched(KeeperId, Option<Instant>, Result<(), String>),
    /// These files are missing here: another keeper may have them.
    Missing(Vec<String>),
    /// Those that it had are here, or why not.
    Got(Result<(), String>),
    /// About the bucket, for the reign with this epoch.
    #[cfg_attr(not(feature = "bucket"), allow(dead_code))]
    Bucket(u64, BucketNews),
    Force(String),
    AcceptLoss(String),
    /// Rows are written in this format from now on.
    RaiseFormat(u32),
    Retire,
    Abandon,
}

/// What the thread of a bucket tells besides what a keeper would say.
#[cfg_attr(not(feature = "bucket"), allow(dead_code))]
pub(super) enum BucketNews {
    /// Its log is closed, and the own folder ends as it does. `reload`: the own
    /// folder was empty and began with a snapshot.
    Closed {
        place: KeeperId,
        end: End,
        last: Option<Box<Frame>>,
        reload: bool,
    },
    /// It has no frames any more that the own folder needs: only an empty folder
    /// can start from it.
    TooFar,
    /// It has nearly everything: the next frame should wait for it.
    Nearly,
    /// It has everything, and can be listed as this place.
    Here(Place),
    /// Something in it is not as it should be; the work goes on.
    Damage(String),
    /// This keeper cannot go on with it.
    Wrong(String),
}

/// The driver's news for everybody else.
#[derive(Clone)]
pub(super) struct View {
    pub role: Role,
    pub record: Option<Record>,
    pub epoch: u64,
    /// The end of the own log.
    pub position: u64,
    /// The ends that the writer heard of.
    pub ends: BTreeMap<KeeperId, u64>,
}

/// The way from a store to its driver and to the other places.
pub(super) struct Links {
    pub events: Sender<Event>,
    pub files: Arc<StoreFiles>,
    pub peers: Arc<Peers>,
    pub view: Mutex<View>,
    pub leading: AtomicBool,
    /// Keepers that copy the files and are not listed yet. A row names a file
    /// only when it is there too, so that they can be listed at any moment.
    pub joining: Mutex<HashMap<KeeperId, (String, Instant)>>,
    /// The bucket that gets the files of this writer.
    pub bucket: Mutex<Option<Arc<BucketPlace>>>,
    pub ended: CancellationToken,
    pub runtime: Handle,
}

impl Links {
    /// The other places, listed or on their way; `None`: not the writer.
    fn places(&self) -> Option<Vec<(KeeperId, String, bool)>> {
        if !self.leading.load(Ordering::Acquire) {
            return None;
        }
        // In this order: a keeper leaves the first when it is in the second.
        let joining: Vec<_> = lock(&self.joining)
            .iter()
            .filter(|(_, (_, at))| at.elapsed() < JOINING)
            .map(|(id, (address, _))| (*id, address.clone(), false))
            .collect();
        let me = self.files.reader().id();
        let view = lock(&self.view);
        let list = view.record.iter().flat_map(|record| &record.list);
        let mut places: Vec<_> = list
            .filter(|place| place.id != me && place.kind != PlaceKind::Bucket)
            .map(|place| (place.id, place.address.clone(), true))
            .collect();
        for one in joining {
            if places.iter().all(|(id, ..)| *id != one.0) {
                places.push(one);
            }
        }
        Some(places)
    }

    /// Whether this keeper, which is not listed, looked at all files.
    pub fn is_joining(&self, id: &KeeperId) -> bool {
        lock(&self.joining)
            .get(id)
            .is_some_and(|(_, at)| at.elapsed() < JOINING)
    }

    /// How far this machine's clock is from the time of the others, when that is too far
    /// (rule 16).
    pub fn clock_apart(&self) -> Option<i64> {
        let leads = self.leading.load(Ordering::Acquire);
        self.peers.clocks().own_apart(moment(), leads)
    }

    async fn ship_to_all(&self, kind: FileKind, name: &str) -> RustvelloResult<()> {
        let reader = self.files.reader().clone();
        let named = reader
            .file(kind, name)
            .map_err(from_log)?
            .ok_or_else(|| ask_again(format!("the file {name} is gone again")))?;
        let mut done = HashSet::new();
        let mut in_bucket = false;
        loop {
            // Again after each round: the list may have changed meanwhile.
            let places = self
                .places()
                .ok_or_else(|| ask_again("this keeper is not the writer any more"))?;
            let mut puts = JoinSet::new();
            for (id, address, listed) in places {
                if done.contains(&id) {
                    continue;
                }
                let (peers, reader, named) =
                    (Arc::clone(&self.peers), reader.clone(), named.clone());
                puts.spawn(async move {
                    let put = peers.put(id, &address, &reader, &named).await;
                    (Some(id), listed, put)
                });
            }
            let bucket = lock(&self.bucket).clone();
            if let Some(bucket) = bucket.filter(|_| !in_bucket) {
                let named = named.clone();
                puts.spawn(async move {
                    let put = blocking(move || bucket.put(&named)).await;
                    (None, true, put.unwrap_or_else(Err))
                });
            }
            if puts.is_empty() {
                return Ok(());
            }
            let mut again = false;
            while let Some(put) = puts.join_next().await {
                match put {
                    Ok((Some(id), _, Ok(()))) => {
                        done.insert(id);
                    }
                    Ok((None, _, Ok(()))) => in_bucket = true,
                    Ok((_, true, Err(error))) => {
                        tracing::debug!(%error, name, "a place has not taken a file yet");
                        again = true;
                    }
                    // It has to look at all files again before it can be listed.
                    Ok((Some(id), false, Err(_))) => {
                        lock(&self.joining).remove(&id);
                    }
                    Ok((None, false, Err(_))) | Err(_) => again = true,
                }
            }
            if again {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

#[async_trait]
impl Back for Links {
    fn frame(&self, frame: Frame) {
        let _ = self.events.send(Event::Propose(frame));
    }

    fn folder(&self, work: FolderWork) {
        let _ = self.events.send(Event::Work(work));
    }

    fn ship(&self, kind: FileKind, name: &str) -> RustvelloResult<()> {
        if kind == FileKind::Cold {
            self.files.cold_filters(name)?;
        }
        self.runtime.block_on(self.ship_now(kind, name))
    }

    fn fetch(&self, names: &[String]) -> bool {
        let _ = self.events.send(Event::Missing(names.to_vec()));
        let view = lock(&self.view);
        let mut list = view.record.iter().flat_map(|record| &record.list);
        let me = self.files.reader().id();
        list.any(|place| place.id != me && place.kind != PlaceKind::Bucket)
    }

    async fn ship_now(&self, kind: FileKind, name: &str) -> RustvelloResult<()> {
        let alone = lock(&self.bucket).is_none();
        if alone && self.places().is_some_and(|places| places.is_empty()) {
            return Ok(());
        }
        // A place that is silent leaves the list earlier than this.
        let size = self.files.reader().file(kind, name).map_err(from_log)?;
        let mib = size.map_or(0, |named| named.size >> 20);
        let at_most = Duration::from_secs(25 + 2 * mib);
        tokio::select! {
            biased;
            () = self.ended.cancelled() => Err(ask_again("this keeper stops")),
            done = tokio::time::timeout(at_most, self.ship_to_all(kind, name)) => {
                done.unwrap_or_else(|_| Err(ask_again("a place did not take a file in time")))
            }
        }
    }

    fn witness(&self) -> Witness {
        self.peers.clocks().witness(moment())
    }
}

/// A keeper on one folder.
pub(super) struct Life {
    pub id: KeeperId,
    pub state: Sender<ToState>,
    pub gate: Arc<Gate>,
    pub shared: Arc<Shared>,
    pub links: Arc<Links>,
    /// The same, for the threads of the store.
    pub back: Arc<dyn Back>,
    /// A copy answers reads before this time, steady milliseconds.
    pub reads_until: AtomicU64,
    /// When the copy last had everything that the writer has.
    pub fresh_at: AtomicU64,
    pub accepted: AtomicU64,
    /// Frames on their way to the driver, and those that wait in the node.
    pub queued: AtomicUsize,
    pub waiting: AtomicUsize,
    /// The last sign of life of the driver, steady microseconds.
    pub beat: AtomicU64,
}

impl Life {
    /// Nobody is served any more: its callers hear it and its threads end.
    pub fn over(&self) {
        self.links.leading.store(false, Ordering::Release);
        self.links.ended.cancel();
        self.shared.stopping.store(true, Ordering::Release);
        let _ = self.state.send(ToState::Do(Box::new(|decider| {
            decider.leave("this keeper does not serve the store any more: ask again");
        })));
        let _ = self.state.send(ToState::Stop);
    }

    fn leads(&self) -> bool {
        self.links.leading.load(Ordering::Acquire)
    }

    /// The address of the writer that this keeper hears.
    fn writer(&self) -> Option<String> {
        let view = lock(&self.links.view);
        let record = view.record.as_ref()?;
        let writer = match &view.role {
            Role::Copy { writer, .. } => *writer,
            _ => record.writer,
        };
        let place = record.list.iter().find(|place| place.id == writer);
        place.map(|place| place.address.clone())
    }
}

#[async_trait]
impl Door for Life {
    fn submit(&self, job: Box<dyn Job>) {
        submit(&self.state, &self.shared, job, false);
    }

    fn files(&self) -> Arc<dyn Files> {
        Arc::<StoreFiles>::clone(&self.links.files)
    }

    fn store_id(&self) -> Arc<str> {
        let store = self.links.files.reader().facts().store;
        Arc::from(hex(&store.unwrap_or_default()))
    }

    fn work_seen(&self) -> u64 {
        self.gate.waiters().seen()
    }

    async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration) {
        self.gate.waiters().wait(seen, wants, at_most).await;
    }

    async fn put_blob(&self, name: &str, bytes: Bytes) -> RustvelloResult<()> {
        put_blob(&self.back, &self.links.files, &self.shared, name, bytes).await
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

/// The door for those who take the answer of a copy too.
struct Near(Arc<Life>);

#[async_trait]
impl Door for Near {
    fn submit(&self, job: Box<dyn Job>) {
        submit(&self.0.state, &self.0.shared, job, true);
    }

    fn files(&self) -> Arc<dyn Files> {
        self.0.files()
    }

    fn store_id(&self) -> Arc<str> {
        self.0.store_id()
    }

    fn work_seen(&self) -> u64 {
        self.0.work_seen()
    }

    async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration) {
        self.0.wait(seen, wants, at_most).await;
    }

    async fn put_blob(&self, name: &str, bytes: Bytes) -> RustvelloResult<()> {
        self.0.put_blob(name, bytes).await
    }

    async fn room(&self) {
        self.0.room().await;
    }

    fn healthy(&self) -> bool {
        self.0.healthy()
    }
}

/// What it does while it has no folder.
#[derive(Debug)]
pub(super) enum Phase {
    Starts,
    Copies(String, Arc<CopyProgress>),
    Stopped(String),
}

pub(crate) struct Member {
    pub(super) settings: KeeperSettings,
    pub(super) kind: PlaceKind,
    /// Where the others reach this keeper.
    pub(super) address: String,
    pub(super) secret: Secret,
    pub(super) referee: Arc<dyn Referee>,
    pub(super) runtime: Handle,
    /// The one below the refuge.
    pub(super) disk: Arc<dyn Disk>,
    pub(super) grounds: Grounds,
    life: Mutex<Option<Arc<Life>>>,
    lived: AtomicBool,
    phase: Mutex<Phase>,
    /// Why the last full copy did not work out, and whether there was no room.
    no_copy: Mutex<Option<(String, bool)>>,
    /// Leave in order.
    pub(super) leaving: CancellationToken,
    /// End now.
    pub(super) abandoned: CancellationToken,
    /// The thread that decides hangs: nobody may wait for the threads any more.
    hung: CancellationToken,
    supervisor: Mutex<Option<JoinHandle<()>>>,
    beside: Beside,
    /// Messages of these keepers do not arrive.
    #[cfg(test)]
    pub(super) deaf_to: Mutex<std::collections::HashSet<KeeperId>>,
}

fn wrong(message: String) -> RustvelloError {
    RustvelloError::Configuration { message }
}

/// The referee that the settings name; `None`: there is none. It may ask the
/// network: not on an async thread.
pub(crate) fn referee_of(settings: &KeeperSettings) -> RustvelloResult<Option<Arc<dyn Referee>>> {
    let name = settings.referee.as_str();
    if name.is_empty() || name == "none" {
        return Ok(None);
    }
    let (kind, rest) = name.split_once(':').unwrap_or((name, ""));
    match kind {
        "file" if !rest.is_empty() => Ok(Some(Arc::new(FileReferee::new(rest)))),
        "kubernetes" => kubernetes(rest).map(Some),
        "peers" => super::seats::referee(rest, settings).map(Some),
        "s3" | "gs" | "az" | "memory" => bucket(name).map(Some),
        _ => Err(wrong(format!(
            "the referee {name:?} is not known: it is `none`, `file:<path>`, \
             `kubernetes:<namespace>/<name>`, `peers:<host:port>,..` or the address of a bucket"
        ))),
    }
}

#[cfg(feature = "kubernetes")]
fn kubernetes(name: &str) -> RustvelloResult<Arc<dyn Referee>> {
    use rustvello_celler_repl::kubernetes::{KubernetesReferee, KubernetesSettings};
    let (namespace, name) = name
        .split_once('/')
        .ok_or_else(|| wrong("the referee is `kubernetes:<namespace>/<name>`".into()))?;
    let refused = |error| wrong(format!("the referee in Kubernetes: {error}"));
    let mut settings = KubernetesSettings::in_pod(name).map_err(refused)?;
    namespace.clone_into(&mut settings.namespace);
    Ok(Arc::new(KubernetesReferee::new(settings).map_err(refused)?))
}

#[cfg(not(feature = "kubernetes"))]
fn kubernetes(_: &str) -> RustvelloResult<Arc<dyn Referee>> {
    Err(not_built("a referee in Kubernetes", "kubernetes"))
}

#[cfg(feature = "bucket")]
fn bucket(address: &str) -> RustvelloResult<Arc<dyn Referee>> {
    use rustvello_celler_repl::bucket::{Bucket, BucketReferee, BucketSettings};
    let refused = |error| wrong(format!("the referee in the bucket {address}: {error}"));
    let bucket = Bucket::open(address, BucketSettings::default()).map_err(refused)?;
    bucket.prove_conditional().map_err(refused)?;
    Ok(Arc::new(BucketReferee::new(bucket)))
}

#[cfg(not(feature = "bucket"))]
fn bucket(_: &str) -> RustvelloResult<Arc<dyn Referee>> {
    Err(not_built("a referee in a bucket", "bucket"))
}

#[cfg(not(all(feature = "kubernetes", feature = "bucket")))]
pub(super) fn not_built(what: &str, feature: &str) -> RustvelloError {
    RustvelloError::NotSupported {
        backend: "Celler".into(),
        method: format!("{what}: this program was built without the feature `{feature}`"),
    }
}

impl Member {
    /// Open the folder and begin to take part. Blocking.
    pub fn start(
        settings: KeeperSettings,
        address: String,
        secret: Secret,
        referee: Arc<dyn Referee>,
        runtime: Handle,
        disk: Arc<dyn Disk>,
        beside: Beside,
    ) -> RustvelloResult<Arc<Self>> {
        if let Some(address) = &settings.bucket {
            BucketPlace::check(address)?;
        }
        let kind = match settings.kind.as_str() {
            "keeper" => PlaceKind::Keeper,
            "disk" => PlaceKind::Disk,
            other => {
                return Err(wrong(format!(
                    "the kind of a keeper is `keeper` or `disk`, not {other:?}"
                )))
            }
        };
        let (limit, silent, start) = (settings.limit_ms, settings.silent_ms, settings.start_ms);
        if limit < 50 || silent <= limit || start <= 2 * silent {
            return Err(wrong(format!(
                "the times do not fit: limit_ms ({limit}) is at least 50, silent_ms ({silent}) \
                 is more than limit_ms, and start_ms ({start}) more than twice silent_ms"
            )));
        }
        let mut layout = Layout::open(&settings.folder, Arc::clone(&disk))?;
        let member = Arc::new(Self {
            settings,
            kind,
            address,
            secret,
            referee,
            runtime,
            disk,
            grounds: Grounds::default(),
            life: Mutex::new(None),
            lived: AtomicBool::new(false),
            phase: Mutex::new(Phase::Starts),
            no_copy: Mutex::new(None),
            leaving: CancellationToken::new(),
            abandoned: CancellationToken::new(),
            hung: CancellationToken::new(),
            supervisor: Mutex::new(None),
            beside,
            #[cfg(test)]
            deaf_to: Mutex::default(),
        });
        // Here and not on the other thread: a wrong folder is an error at once.
        let first = open_life(&member, &mut layout)?;
        if let Some(note) = member.settings.start_from.clone() {
            first.tell(Event::Force(note));
        }
        let this = Arc::clone(&member);
        let supervisor = std::thread::Builder::new()
            .name("celler-keeper".into())
            .spawn(move || supervise(&this, layout, first))
            .map_err(|error| RustvelloError::Internal {
                message: format!("no thread for the keeper: {error}"),
            })?;
        *lock(&member.supervisor) = Some(supervisor);
        member.runtime.spawn(watch(Arc::downgrade(&member)));
        Ok(member)
    }

    /// The thread that decides hangs. The others hear that this keeper lives, so none
    /// of them would take over: it has to end.
    fn hangs(&self) {
        let why = "the thread that decides the calls hangs: this keeper ends, so that \
                   another one takes over";
        tracing::error!("{why}");
        let life = self.life();
        Runs::abandon(self);
        if let Some(life) = life {
            life.links.leading.store(false, Ordering::Release);
            life.gate
                .fail_all(&format!("the store has stopped: {why}"), true);
        }
        // Last: from here on the process may end.
        self.set_phase(Phase::Stopped(why.into()));
        self.hung.cancel();
    }

    /// What waits for the disk because nothing else has its changes waits only a while
    /// longer, or not at all.
    fn let_go_of_disk(&self, orderly: bool) {
        let Some(life) = self.life() else {
            return;
        };
        if let Some(refuge) = &life.shared.refuge {
            ground::ends(refuge, life.shared.stall, orderly);
        }
    }

    pub(super) fn life(&self) -> Option<Arc<Life>> {
        lock(&self.life).clone()
    }

    pub(super) fn set_life(&self, life: Option<Arc<Life>>) {
        if life.is_some() {
            self.lived.store(true, Ordering::Release);
        }
        *lock(&self.life) = life;
    }

    /// Whether this process had the folder open before: then it may still hold
    /// the lock for a moment.
    pub(super) fn life_was(&self) -> bool {
        self.lived.load(Ordering::Acquire)
    }

    pub(super) fn set_phase(&self, phase: Phase) {
        *lock(&self.phase) = phase;
    }

    /// How the last full copy went.
    pub(super) fn note_copy(&self, error: Option<&RustvelloError>) {
        let told = error.map(|error| (format!("the full copy: {error}"), is_no_room(error)));
        *lock(&self.no_copy) = told;
    }

    /// Whether somebody wants this keeper to go.
    pub(super) fn goes(&self) -> bool {
        self.leaving.is_cancelled() || self.abandoned.is_cancelled()
    }

    fn nobody(&self) -> Turn {
        Turn::Nobody(match &*lock(&self.phase) {
            Phase::Starts => "this keeper starts".into(),
            Phase::Copies(from, progress) => {
                format!("this keeper copies the store from {from}: {progress}")
            }
            Phase::Stopped(why) => why.clone(),
        })
    }

    fn tell(&self, event: Event) -> bool {
        let life = self.life();
        life.is_some_and(|life| life.links.events.send(event).is_ok())
    }

    fn leading_life(&self) -> RustvelloResult<Arc<Life>> {
        let life = self.life().filter(|life| life.leads());
        life.ok_or_else(|| ask_again("this keeper is not the writer"))
    }

    /// Write rows in the newest format, when every other keeper can read it.
    fn finalize(&self, note: &str) -> RustvelloResult<String> {
        let life = self.leading_life()?;
        let places = life.links.places();
        let places = places.ok_or_else(|| ask_again("this keeper is not the writer"))?;
        let peers = &life.links.peers;
        let keepers = places.iter();
        readable(
            FORMAT,
            keepers.map(|(id, address, _)| (address.as_str(), peers.reads(id))),
        )?;
        let raised = raise_format(&*life, note)?;
        // Only now: the record says what is in the log of every place.
        let _ = life.links.events.send(Event::RaiseFormat(FORMAT));
        Ok(raised)
    }

    /// Let the copy at this address write from now on.
    fn hand_over(&self, to: &str, note: &str) -> RustvelloResult<String> {
        let life = self.leading_life()?;
        let id = {
            let view = lock(&life.links.view);
            let mut list = view.record.iter().flat_map(|record| &record.list);
            list.find(|place| place.address == to && place.id != life.id)
                .filter(|place| place.kind != PlaceKind::Bucket)
                .map(|place| place.id)
        };
        let id = id.ok_or_else(|| wrong(format!("{to} is not a copy on the list")))?;
        tracing::info!(%to, %note, "the work goes to another keeper");
        if !self.tell(Event::HandOver(id)) {
            return Err(ask_again("this keeper has no store at the moment"));
        }
        let begin = Instant::now();
        while begin.elapsed() < HANDS_OVER {
            let now = self.life().filter(|life| !life.leads());
            if now.is_some_and(|life| life.writer().as_deref() == Some(to)) {
                return Ok(format!("{to} writes now"));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Err(ask_again(format!(
            "{to} did not take the work over in time: it may lack something, or stand on memory"
        )))
    }

    fn page(&self) -> KeeperStatus {
        let mut page = KeeperStatus {
            address: self.address.clone(),
            referee: self.referee.describe(),
            version: env!("CARGO_PKG_VERSION").into(),
            ..KeeperStatus::default()
        };
        let Some(life) = self.life() else {
            self.beside.show(&mut page);
            page.lines = match &*lock(&self.phase) {
                Phase::Starts => vec![Line::Starting],
                Phase::Copies(from, progress) => {
                    page.store.trouble = Some(format!("the full copy: {progress}"));
                    vec![Line::WaitingFor {
                        places: vec![from.clone()],
                    }]
                }
                Phase::Stopped(why) => {
                    page.role = KeeperRole::Stopped;
                    vec![line_of(why)]
                }
            };
            if let Some((why, no_room)) = lock(&self.no_copy).clone() {
                page.store.trouble = Some(match page.store.trouble.take() {
                    Some(now) => format!("{now}; the one before: {why}"),
                    None => why,
                });
                if no_room {
                    page.lines.push(Line::StoreFullDisk);
                }
            }
            return page;
        };
        let view = lock(&life.links.view).clone();
        page.store = store_status(&life.state, &life.shared, &life.gate);
        page.silent_ms = life.shared.silent() / 1_000;
        page.flow = flow_status(&life.shared, &life.gate);
        page.store_id = life.store_id().to_string();
        page.id = hex(&life.id);
        page.epoch = view.epoch;
        page.writer = if life.leads() {
            Some(self.address.clone())
        } else {
            life.writer()
        };
        (page.role, page.lines) = self.role_and_lines(&view.role, page.writer.as_deref());
        if life.leads() {
            page.lines.extend(clocks_off(&life.links.peers));
        }
        for line in &page.store.lines {
            if *line != Line::Ok && !page.lines.contains(line) {
                page.lines.push(line.clone());
            }
        }
        if page
            .store
            .lines
            .iter()
            .any(|line| matches!(line, Line::Stopped { .. }))
        {
            page.role = KeeperRole::Stopped;
        }
        for slow in life.links.peers.slow() {
            page.lines.push(Line::SlowCopy {
                address: slow.address,
                takes_ms: slow.takes_ms,
                others_ms: slow.others_ms,
                listed: slow.listed,
            });
        }
        if let Some(what) = self.referee.trouble() {
            page.lines.push(Line::SeatLost { what });
        }
        if page.lines.is_empty() {
            page.lines.push(Line::Ok);
        }
        self.beside.show(&mut page);
        if let Role::Copy { behind, .. } = view.role {
            page.behind = behind;
            page.age_ms = self.age(&life);
        }
        let leads = life.leads();
        let list = view.record.iter().flat_map(|record| &record.list);
        // Off the list, and it hears the writer: nothing but the log it lacks.
        if view.role == Role::Unsure && list.clone().all(|place| place.id != life.id) {
            let at = page.store.position;
            let coming = format!("it gets the log that it lacks, and is at position {at}");
            page.store.trouble.get_or_insert(coming);
        }
        page.places = list
            .map(|place| {
                let end = if place.id == life.id {
                    Some(view.position)
                } else {
                    view.ends.get(&place.id).copied()
                };
                let end = end.filter(|_| leads);
                PlaceStatus {
                    id: hex(&place.id),
                    address: place.address.clone(),
                    kind: match place.kind {
                        PlaceKind::Disk => "disk",
                        PlaceKind::Bucket => "bucket",
                        _ => "keeper",
                    }
                    .into(),
                    position: end,
                    behind: end.map(|end| view.position.saturating_sub(end)),
                }
            })
            .collect();
        page
    }

    fn role_and_lines(&self, role: &Role, writer: Option<&str>) -> (KeeperRole, Vec<Line>) {
        let leads = self.life().is_some_and(|life| life.leads());
        let usual = if leads {
            KeeperRole::Writer
        } else {
            KeeperRole::Starting
        };
        match role {
            Role::Writer { .. } => (KeeperRole::Writer, Vec::new()),
            Role::OneCopy { .. } => (KeeperRole::Writer, vec![Line::OneCopy]),
            Role::WaitingFor(places) => (
                usual,
                vec![Line::WaitingFor {
                    places: places.clone(),
                }],
            ),
            Role::RefereeAway => (usual, vec![Line::RefereeAway]),
            Role::Copy { .. } => (KeeperRole::Copy, Vec::new()),
            Role::Unsure => {
                let places = writer.map(str::to_owned).into_iter().collect();
                (KeeperRole::Copy, vec![Line::WaitingFor { places }])
            }
            Role::ClockOff => {
                let apart = self.life().and_then(|life| life.links.clock_apart());
                let by = apart.map_or("not that of".into(), off_by);
                let why = format!(
                    "this machine's clock is {by} the others: this copy takes over only when no \
                     other one does"
                );
                (KeeperRole::Copy, vec![Line::ClockOff { why }])
            }
            Role::Stopped(why) => (KeeperRole::Stopped, vec![line_of(why)]),
            _ => (KeeperRole::Starting, vec![Line::Starting]),
        }
    }

    /// How old the state of a copy may be, milliseconds.
    fn age(&self, life: &Life) -> Option<u64> {
        let now = steady() / 1_000;
        let until = life.reads_until.load(Ordering::Acquire);
        let word = self
            .settings
            .limit_ms
            .saturating_sub(until.checked_sub(now)?);
        let fresh = now.saturating_sub(life.fresh_at.load(Ordering::Acquire));
        // Between two looks of the driver it may be as old as one look.
        let look = self.settings.limit_ms / 5;
        Some(word.max(if fresh > look { fresh } else { 0 }))
    }
}

fn is_no_room(error: &RustvelloError) -> bool {
    let RustvelloError::Infrastructure { source, .. } = error else {
        return false;
    };
    let source = source.as_deref().and_then(|error| error.downcast_ref());
    source.is_some_and(super::decider::is_no_room)
}

/// The state line in a text of the node.
fn line_of(why: &str) -> Line {
    match why.strip_prefix("HASH DIFFERENCE ") {
        Some(what) => Line::HashDifference { what: what.into() },
        None => Line::Stopped { why: why.into() },
    }
}

/// Look at the thread that decides for as long as there is this keeper.
async fn watch(member: Weak<Member>) {
    let mut seen = 0;
    let mut same = 0;
    loop {
        let every = {
            let Some(member) = member.upgrade() else {
                return;
            };
            // 0: there is no such thread, or it loads the store.
            let life = member.life();
            let round = life.map_or(0, |life| life.shared.round.load(Ordering::Relaxed));
            same = if round != 0 && round == seen {
                same + 1
            } else {
                0
            };
            seen = round;
            if same >= LOOKS {
                return member.hangs();
            }
            Duration::from_millis(member.settings.start_ms) / LOOKS
        };
        tokio::time::sleep(every).await;
    }
}

impl Drop for Member {
    fn drop(&mut self) {
        // Some referees wait for threads of their own when they end, and that
        // is not allowed where this may be dropped.
        let referee = std::mem::replace(&mut self.referee, Arc::new(MemoryReferee::new()));
        let _ = std::thread::Builder::new().spawn(move || drop(referee));
    }
}

#[async_trait]
impl Served for Member {
    fn store(&self) -> Option<[u8; 16]> {
        self.life()?.links.files.reader().facts().store
    }

    fn keeper(&self) -> KeeperId {
        self.life().map_or([0; 16], |life| life.id)
    }

    fn turn(&self, copy: bool) -> Turn {
        let Some(life) = self.life() else {
            return self.nobody();
        };
        if life.leads() {
            return Turn::Here {
                door: life,
                age_ms: None,
            };
        }
        // After the time limit nobody knows whether that writer still writes.
        let Some(age) = self.age(&life) else {
            return Turn::Nobody("this keeper has not heard from a writer lately".into());
        };
        if copy {
            return Turn::Here {
                door: Arc::new(Near(life)),
                age_ms: Some(age),
            };
        }
        Turn::Other(life.writer())
    }

    fn place(&self) -> Option<Open> {
        let life = self.life()?;
        Some(Open {
            back: Arc::clone(&life.back),
            files: Arc::clone(&life.links.files),
            shared: Arc::clone(&life.shared),
            accepted: life.accepted.load(Ordering::Acquire),
            ended: life.links.ended.clone(),
        })
    }

    fn status(&self) -> KeeperStatus {
        self.page()
    }

    fn admin(&self, ask: AdminAsk) -> RustvelloResult<String> {
        let event = match ask {
            AdminAsk::TakeOver { note } => Event::Force(note),
            AdminAsk::AcceptLoss { note } => Event::AcceptLoss(note),
            AdminAsk::HandOver { to, note } => return self.hand_over(&to, &note),
            AdminAsk::Finalize { note } => return self.finalize(&note),
        };
        if !self.tell(event) {
            return Err(ask_again("this keeper has no store at the moment"));
        }
        // It waits out the time limit of the old writer first.
        let patience = Duration::from_millis(3 * self.settings.limit_ms + 2_000);
        let begin = Instant::now();
        while begin.elapsed() < patience && !self.life().is_some_and(|life| life.leads()) {
            std::thread::sleep(Duration::from_millis(20));
        }
        let page = self.page();
        let lines: Vec<String> = page.lines.iter().map(ToString::to_string).collect();
        Ok(format!(
            "this keeper is now: {} ({})",
            page.role,
            lines.join("; ")
        ))
    }

    fn met(&self, id: KeeperId, address: &str, reads: u32) {
        if let Some(life) = self.life() {
            life.links.peers.is_at(id, address, reads);
        }
    }

    fn copies(&self, id: KeeperId, address: &str) {
        if let Some(life) = self.life() {
            let mut joining = lock(&life.links.joining);
            joining.retain(|_, (_, at)| at.elapsed() < JOINING);
            joining.insert(id, (address.to_owned(), Instant::now()));
        }
    }

    async fn heard(&self, to: KeeperId, from: KeeperId, message: Bytes) {
        let Some(life) = self.life().filter(|life| life.id == to) else {
            return;
        };
        let (clock, message) = match open_letter(&message, steady()) {
            Ok(read) => read,
            Err(error) => {
                tracing::warn!(%error, "a message of another keeper is not readable");
                return;
            }
        };
        #[cfg(test)]
        if lock(&self.deaf_to).contains(&from) {
            return;
        }
        {
            let mut clocks = life.links.peers.clocks();
            if message.is_from_writer() {
                clocks.writer(clock);
            } else {
                clocks.place(from, clock);
            }
        }
        if matches!(message, Message::Frame { .. }) {
            // Hold the sender back instead of dropping its frames.
            let begin = Instant::now();
            let waits =
                || life.queued.load(Ordering::Acquire) + life.waiting.load(Ordering::Acquire);
            while waits() >= FRAMES_WAIT && begin.elapsed() < Duration::from_secs(2) {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            life.queued.fetch_add(1, Ordering::AcqRel);
        }
        let _ = life.links.events.send(Event::From(from, message));
    }
}

#[async_trait]
impl Runs for Member {
    #[cfg(test)]
    fn member(&self) -> Option<&Member> {
        Some(self)
    }

    fn status(&self) -> KeeperStatus {
        self.page()
    }

    fn stopped(&self) -> Option<String> {
        match &*lock(&self.phase) {
            Phase::Stopped(why) => Some(why.clone()),
            _ => None,
        }
    }

    /// Only about the own process: that others are away is no reason to start it
    /// again. Without a folder it opens one or copies the store, for as long as
    /// that takes.
    fn alive(&self) -> Result<(), String> {
        if let Some(why) = self.stopped() {
            return Err(why);
        }
        let stuck = self
            .life()
            .is_some_and(|life| is_stuck(life.beat.load(Ordering::Relaxed), steady()));
        if stuck {
            return Err("the main thread of the keeper is stuck".into());
        }
        Ok(())
    }

    async fn stop(&self) -> RustvelloResult<()> {
        let before = self.stopped();
        self.leaving.cancel();
        self.let_go_of_disk(true);
        self.tell(Event::Retire);
        let supervisor = lock(&self.supervisor).take();
        if let Some(supervisor) = supervisor {
            // A thread of its own: a runtime that ends waits for its blocking work, and
            // this one may never be done.
            let (to, ended) = oneshot::channel();
            let waits = std::thread::Builder::new().name("celler-end".into());
            let waits = waits.spawn(move || {
                let _ = supervisor.join();
                let _ = to.send(());
            });
            waits.map_err(|error| RustvelloError::Internal {
                message: format!("no thread for the end of the keeper: {error}"),
            })?;
            tokio::select! {
                _ = ended => {}
                () = self.hung.cancelled() => {}
            }
        }
        let hung = || self.stopped().filter(|_| self.hung.is_cancelled());
        match before.or_else(hung) {
            None => Ok(()),
            Some(why) => Err(RustvelloError::connection_err(why)),
        }
    }

    fn abandon(&self) {
        self.abandoned.cancel();
        self.let_go_of_disk(false);
        self.tell(Event::Abandon);
    }
}

/// The writer knows the clocks of all places, and names those that are off.
fn clocks_off(peers: &Peers) -> Vec<Line> {
    let off = peers.clocks().places_apart(moment());
    let line = |(id, by): (KeeperId, i64)| {
        let address = peers.address_of(&id).unwrap_or_else(|| hex(&id));
        let why = format!("the clock of {address} is {} the others", off_by(by));
        Line::ClockOff { why }
    };
    off.into_iter().map(line).collect()
}
