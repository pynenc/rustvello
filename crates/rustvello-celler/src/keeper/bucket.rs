//! A bucket as a place of a group (rules 7 and 23). It cannot speak, so a thread
//! of the writer writes its log, looks whether that is still open, and tells the
//! node what a keeper in its place would say.
//!
//! A new writer first closes the bucket's log and makes its own folder end like
//! it. A keeper with an empty folder gets everything from the bucket this way.
//! A bucket that is new to a store gets the files and the log first, then it is
//! listed.

use std::cmp::Reverse;
use std::collections::{HashSet, VecDeque};
use std::io::{self, Read, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use rustvello_celler_log::folder::{Kind as FileKind, Named, NewFile, SnapshotNote};
use rustvello_celler_log::{End, Folder, Frame, LogError, LogResult, Reader};
use rustvello_celler_repl::bucket::{
    Bucket, BucketError, BucketLog, BucketReferee, BucketResult, BucketSettings, SnapshotPointer,
    StoredFile,
};
use rustvello_celler_repl::{Ground, KeeperId, Message, Place, PlaceKind};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use tokio::runtime::Handle;
use xxhash_rust::xxh3::Xxh3;

use super::copy::later;
use super::decider::{folder_answer, on_folder, Back, Shared};
use super::files::StoreFiles;
use super::folder_store::{begin_file, end_file};
use super::load::snapshots;
use super::member::{lock, BucketNews, Event, Links};
use super::settings::KeeperSettings;

/// The wait after a request without an answer; it doubles up to the second one.
const PAUSE: Duration = Duration::from_millis(50);
const LONG_PAUSE: Duration = Duration::from_secs(2);
/// So many frames, or so many bytes, go into one object of a copied log.
const RUN: usize = 1_024;
const RUN_BYTES: usize = 8 << 20;
/// Files that are copied at the same time.
const AT_ONCE: usize = 8;
/// A bucket that lacks so few frames gets them while the writer waits.
const NEARLY: u64 = 64;
/// When the bucket is checked while it is used.
const FIRST_CHECK: Duration = Duration::from_secs(600);
const CHECK_EVERY: Duration = Duration::from_secs(24 * 3_600);
/// The wait after upkeep that failed.
const UPKEEP_PAUSE: Duration = Duration::from_secs(60);

/// Why something with the bucket did not work out.
enum Trouble {
    /// This keeper does not write any more.
    Over,
    /// No answer, or the own disk had no room: try again.
    Away(String),
    /// A newer writer has closed the log.
    Superseded(u64),
    /// The bucket has no frames any more that the own folder needs.
    TooFar,
    /// Only a person can help.
    Wrong(String),
}

impl From<BucketError> for Trouble {
    fn from(error: BucketError) -> Self {
        match error {
            BucketError::Away(_) | BucketError::Unclear(_) => Self::Away(error.to_string()),
            BucketError::Superseded { by } => Self::Superseded(by),
            BucketError::Gone { .. } => Self::TooFar,
            _ => Self::Wrong(error.to_string()),
        }
    }
}

/// An error of the own folder. When the disk failed, the driver sees it too.
impl From<RustvelloError> for Trouble {
    fn from(error: RustvelloError) -> Self {
        Self::Away(error.to_string())
    }
}

impl From<LogError> for Trouble {
    fn from(error: LogError) -> Self {
        Self::Away(error.to_string())
    }
}

enum Task {
    Frame(u64, Frame),
    /// Is the log still open? Asked at this time of the node.
    Look(u64, u64),
    /// Write the own log there up to this position.
    Log(u64, u64),
    Close {
        epoch: u64,
        place: Place,
        accepted: u64,
        all_files: bool,
    },
    Add(u64),
}

impl Task {
    fn epoch(&self) -> u64 {
        match self {
            Self::Frame(epoch, _)
            | Self::Look(epoch, _)
            | Self::Log(epoch, _)
            | Self::Close { epoch, .. }
            | Self::Add(epoch) => *epoch,
        }
    }
}

/// Files on their way into the bucket.
#[derive(Default)]
struct Shipping {
    /// A file that is not there yet is waited for.
    must: bool,
    /// While it was not so, one did not get there.
    missed: bool,
}

/// What the upkeep knows of earlier turns.
struct Kept {
    /// Where the newest snapshot there begins.
    snapshot: Option<u64>,
    /// Files that the own folder did not have when the log ended here: they go
    /// when a start from the bucket begins after that.
    unnamed: (u64, Vec<(FileKind, String)>),
    /// Names that had parts but no whole file at the last check.
    half: Vec<(FileKind, String)>,
    check_at: Instant,
    compared: u64,
    not_before: Instant,
}

struct Of {
    address: String,
    bucket: Arc<Bucket>,
    /// The bucket is the referee too: only then its record can name a snapshot,
    /// and old objects can go.
    referee: Option<BucketReferee>,
    /// The epoch in which this keeper writes here; 0: in none.
    epoch: AtomicU64,
    id: Mutex<Option<KeeperId>>,
    shipping: Mutex<Shipping>,
    /// Held to put a file, and alone to delete one.
    going: RwLock<()>,
    /// Bytes of the log since the newest snapshot there.
    since: AtomicU64,
    busy: AtomicBool,
    look_every: Duration,
    kept: Mutex<Kept>,
}

/// The side of a bucket that the driver and the threads of the store see.
pub(super) struct BucketPlace {
    to: Sender<Task>,
    carrier: Carrier,
}

fn open_bucket(address: &str, limit: Duration) -> RustvelloResult<Arc<Bucket>> {
    let settings = BucketSettings {
        limit,
        tries: 3,
        ..BucketSettings::default()
    };
    Bucket::open(address, settings).map_err(|error| RustvelloError::Configuration {
        message: format!("the bucket {address}: {error}"),
    })
}

impl Of {
    fn new(settings: &KeeperSettings, address: &str) -> RustvelloResult<Self> {
        let limit = Duration::from_millis(settings.limit_ms.clamp(2_000, 10_000));
        let bucket = open_bucket(address, limit)?;
        let referee =
            same(&settings.referee, address).then(|| BucketReferee::new(Arc::clone(&bucket)));
        let now = Instant::now();
        Ok(Self {
            address: address.to_owned(),
            bucket,
            referee,
            epoch: AtomicU64::new(0),
            id: Mutex::new(None),
            shipping: Mutex::default(),
            going: RwLock::new(()),
            since: AtomicU64::new(0),
            busy: AtomicBool::new(false),
            look_every: Duration::from_millis(2 * settings.limit_ms),
            kept: Mutex::new(Kept {
                snapshot: None,
                unnamed: (0, Vec::new()),
                half: Vec::new(),
                check_at: now + FIRST_CHECK,
                compared: 0,
                not_before: now,
            }),
        })
    }
}

fn same(one: &str, other: &str) -> bool {
    one.trim_end_matches('/') == other.trim_end_matches('/')
}

impl BucketPlace {
    /// Whether this can be the address of a bucket.
    pub fn check(address: &str) -> RustvelloResult<()> {
        open_bucket(address, Duration::from_secs(1)).map(drop)
    }

    pub fn open(
        settings: &KeeperSettings,
        links: &Arc<Links>,
        shared: &Arc<Shared>,
        address: &str,
    ) -> RustvelloResult<Arc<Self>> {
        let carrier = Carrier {
            of: Arc::new(Of::new(settings, address)?),
            files: Arc::clone(&links.files),
            back: Arc::<Links>::clone(links),
            shared: Arc::clone(shared),
            events: links.events.clone(),
            runtime: links.runtime.clone(),
        };
        let (to, from) = channel();
        let speaker = Speaker::new(carrier.clone(), from);
        std::thread::Builder::new()
            .name("celler-bucket-log".into())
            .spawn(move || speaker.run())
            .map_err(|error| RustvelloError::Internal {
                message: format!("no thread for the bucket: {error}"),
            })?;
        Ok(Arc::new(Self { to, carrier }))
    }

    pub fn address(&self) -> &str {
        &self.carrier.of.address
    }

    /// The id that its log has, once this keeper has looked at it.
    pub fn id(&self) -> Option<KeeperId> {
        *lock(&self.carrier.of.id)
    }

    fn tell(&self, task: Task) {
        let _ = self.to.send(task);
    }

    pub fn frame(&self, epoch: u64, frame: Frame) {
        self.tell(Task::Frame(epoch, frame));
    }

    pub fn look(&self, epoch: u64, at: u64) {
        self.tell(Task::Look(epoch, at));
    }

    pub fn log(&self, epoch: u64, up_to: u64) {
        self.tell(Task::Log(epoch, up_to));
    }

    /// Close the log of the writers before `epoch` and make the own folder end
    /// like it; [`BucketNews::Closed`] tells the end.
    pub fn close(&self, epoch: u64, place: Place, accepted: u64, all_files: bool) {
        let of = &self.carrier.of;
        *lock(&of.id) = Some(place.id);
        *lock(&of.shipping) = Shipping {
            must: true,
            missed: false,
        };
        of.epoch.store(epoch, Ordering::Release);
        self.tell(Task::Close {
            epoch,
            place,
            accepted,
            all_files,
        });
    }

    /// Bring the whole store into a bucket that is not on the list.
    pub fn add(&self, epoch: u64) {
        let of = &self.carrier.of;
        *lock(&of.shipping) = Shipping::default();
        of.epoch.store(epoch, Ordering::Release);
        self.tell(Task::Add(epoch));
    }

    /// This keeper does not write any more.
    pub fn leave(&self) {
        self.carrier.of.epoch.store(0, Ordering::Release);
    }

    /// Put a file of the own folder there. An error: ask again, it has to be
    /// there before a row names it.
    pub fn put(&self, named: &Named) -> RustvelloResult<()> {
        let Err(error) = self.carrier.put(named) else {
            return Ok(());
        };
        let mut shipping = lock(&self.carrier.of.shipping);
        if shipping.must {
            return Err(RustvelloError::connection_err(error.to_string()));
        }
        // It is looked for again before the bucket is listed.
        shipping.missed = true;
        Ok(())
    }

    /// Snapshots, old objects and checks, when something is due; on a thread of
    /// its own.
    pub fn keep(&self, epoch: u64) {
        let of = &self.carrier.of;
        if of.busy.swap(true, Ordering::AcqRel) {
            return;
        }
        let carrier = self.carrier.clone();
        if !carrier.is_due() {
            of.busy.store(false, Ordering::Release);
            return;
        }
        let begun = std::thread::Builder::new()
            .name("celler-bucket-files".into())
            .spawn(move || {
                // After a bug too the next upkeep has to come.
                let done = catch_unwind(AssertUnwindSafe(|| carrier.keep(epoch)));
                let broke = |_| Err(Trouble::Wrong("its upkeep broke off".into()));
                if let Err(trouble) = done.unwrap_or_else(broke) {
                    carrier.upkeep_failed(epoch, trouble);
                }
                carrier.of.busy.store(false, Ordering::Release);
            });
        if begun.is_err() {
            of.busy.store(false, Ordering::Release);
        }
    }
}

/// Files between the own folder and the bucket, for any thread that may wait.
#[derive(Clone)]
struct Carrier {
    of: Arc<Of>,
    files: Arc<StoreFiles>,
    back: Arc<dyn Back>,
    shared: Arc<Shared>,
    events: Sender<Event>,
    runtime: Handle,
}

/// Do this for all of them, some at the same time.
fn at_once<T: Sync>(
    items: &[T],
    work: impl Fn(&T) -> Result<(), Trouble> + Sync,
) -> Result<(), Trouble> {
    let next = AtomicUsize::new(0);
    let failed = Mutex::new(None);
    std::thread::scope(|scope| {
        for _ in 0..AT_ONCE.min(items.len()) {
            scope.spawn(|| {
                while lock(&failed).is_none() {
                    let Some(item) = items.get(next.fetch_add(1, Ordering::Relaxed)) else {
                        return;
                    };
                    if let Err(trouble) = work(item) {
                        *lock(&failed) = Some(trouble);
                    }
                }
            });
        }
    });
    let failed = failed.into_inner().unwrap_or_else(PoisonError::into_inner);
    failed.map_or(Ok(()), Err)
}

impl Carrier {
    fn reader(&self) -> &Reader {
        self.files.reader()
    }

    fn writes(&self, epoch: u64) -> Result<(), Trouble> {
        if self.of.epoch.load(Ordering::Acquire) == epoch {
            Ok(())
        } else {
            Err(Trouble::Over)
        }
    }

    fn tell(&self, epoch: u64, news: BucketNews) {
        let _ = self.events.send(Event::Bucket(epoch, news));
    }

    fn on_own<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Folder) -> LogResult<T> + Send + 'static,
    ) -> Result<T, Trouble> {
        Ok(folder_answer(on_folder(&*self.back, work).blocking_recv())?)
    }

    /// The bucket's log of this store.
    fn log(&self) -> Result<BucketLog, Trouble> {
        let store = self.reader().facts().store;
        let store = store.ok_or_else(|| Trouble::Wrong("the store has no name yet".into()))?;
        Ok(BucketLog::new(Arc::clone(&self.of.bucket), store))
    }

    /// Create the file in the bucket; one that is there already is fine.
    fn put(&self, named: &Named) -> BucketResult<()> {
        let _stays = self.of.going.read().unwrap_or_else(PoisonError::into_inner);
        let done = self.put_whole(named);
        let gone = || matches!(self.reader().file(named.kind, &named.name), Ok(None));
        if done.is_err() && gone() {
            // Nobody needs it any more.
            return Ok(());
        }
        done
    }

    fn put_whole(&self, named: &Named) -> BucketResult<()> {
        // Bytes that went bad here must not get a name there.
        let mut hash = Xxh3::new();
        let mut pieces = Pieces::of(self.reader(), named);
        let mut piece = vec![0; 1 << 20];
        loop {
            let read = pieces
                .read(&mut piece)
                .map_err(|error| BucketError::Refused(format!("{}: {error}", named.name)))?;
            if read == 0 {
                break;
            }
            hash.update(&piece[..read]);
        }
        if hash.digest128().to_le_bytes() != named.hash {
            return Err(BucketError::Refused(format!(
                "DAMAGE: the file {} is not the one that was written",
                named.name
            )));
        }
        let mut pieces = Pieces::of(self.reader(), named);
        self.of
            .bucket
            .put_file(named.kind, &named.name, named.note.clone(), &mut pieces)
            .map(drop)
    }

    /// Put everything there that a start needs besides the log.
    fn put_all(&self) -> Result<(), Trouble> {
        self.put_missing(self.newest_snapshot().map(|(named, _)| named))
    }

    /// Put the payloads and the files of finished runs that are not there, and
    /// this file.
    fn put_missing(&self, besides: Option<Named>) -> Result<(), Trouble> {
        let mut missing: Vec<Named> = besides.into_iter().collect();
        for kind in [FileKind::Payload, FileKind::Cold] {
            let there: HashSet<String> = self.of.bucket.files(kind)?.into_iter().collect();
            let own = self.reader().files().into_iter();
            missing.extend(own.filter(|named| named.kind == kind && !there.contains(&named.name)));
        }
        at_once(&missing, |named| {
            self.shared.is_copied();
            Ok(self.put(named)?)
        })
    }

    fn newest_snapshot(&self) -> Option<(Named, SnapshotNote)> {
        let all = snapshots(self.reader()).into_iter();
        all.rev().find(|(named, _)| named.proven)
    }

    /// Get a file from the bucket, unless the own folder has it.
    fn fetch(&self, kind: FileKind, name: &str) -> Result<(), Trouble> {
        let begun = begin_file(&self.back, &self.files, kind, name);
        let Some(mut file) = self.runtime.block_on(begun)? else {
            return Ok(());
        };
        let stored = self
            .of
            .bucket
            .read_file(kind, name, &mut ToFile(&mut file))?;
        file.finish()?;
        if (file.size(), file.hash()) != (stored.size, stored.hash) {
            return Err(Trouble::Away(format!("{name} was changed on its way")));
        }
        let named = end_file(&self.back, &self.files, kind, name, stored.note, file);
        Ok(self.runtime.block_on(named)?)
    }

    /// Get the payloads and the files of finished runs that the own folder lacks.
    fn fetch_all(&self) -> Result<(), Trouble> {
        let missing = self.only_there()?;
        at_once(&missing, |(kind, name)| self.fetch(*kind, name))
    }

    /// Payloads and files of finished runs that only the bucket has.
    fn only_there(&self) -> Result<Vec<(FileKind, String)>, Trouble> {
        let mut found = Vec::new();
        for kind in [FileKind::Payload, FileKind::Cold] {
            for name in self.of.bucket.files(kind)? {
                if self.reader().file(kind, &name)?.is_none() {
                    found.push((kind, name));
                }
            }
        }
        Ok(found)
    }

    /// The snapshot there that a start begins with: the newest one that this log
    /// goes on from. And where the log has to begin for the texts of its rows.
    fn base(&self, log: &BucketLog, end: End) -> Result<Option<(StoredFile, End)>, Trouble> {
        let mut found = Vec::new();
        for name in self.of.bucket.files(FileKind::Snapshot)? {
            let Some(file) = self.of.bucket.file(FileKind::Snapshot, &name)? else {
                continue;
            };
            let note = SnapshotNote::from_bytes(&file.note);
            found.extend(
                note.filter(|note| note.end.position <= end.position)
                    .map(|note| (file, note)),
            );
        }
        found.sort_by_key(|(_, note)| Reverse(note.begin.position));
        let whole = log.whole_after()?.unwrap_or_default();
        for (file, note) in found {
            // What was deleted since then, no row at the end of the log needs.
            let from = later(note.texts, whole);
            if from.position <= note.begin.position
                && end_before(log, note.begin.position + 1, end)? == Some(note.begin)
                && end_before(log, from.position + 1, end)? == Some(from)
            {
                return Ok(Some((file, from)));
            }
        }
        Ok(None)
    }

    // --- Upkeep ---

    fn is_due(&self) -> bool {
        let mut kept = lock(&self.of.kept);
        let now = Instant::now();
        if now < kept.not_before {
            return false;
        }
        kept.not_before = now + self.of.look_every;
        now >= kept.check_at || self.new_snapshot(kept.snapshot).is_some()
    }

    /// The newest own snapshot, when the bucket should get it. A bucket that
    /// cannot name one keeps them all: then each one has to be worth its bytes.
    fn new_snapshot(&self, last: Option<u64>) -> Option<(Named, SnapshotNote)> {
        let since = self.of.since.load(Ordering::Relaxed);
        self.newest_snapshot().filter(|(named, note)| {
            last.is_none_or(|last| note.begin.position > last)
                && (self.of.referee.is_some() || since > 4 * named.size)
        })
    }

    fn keep(&self, epoch: u64) -> Result<(), Trouble> {
        let last = lock(&self.of.kept).snapshot;
        if let Some((named, note)) = self.new_snapshot(last) {
            self.put(&named)?;
            self.writes(epoch)?;
            if self.point_to(epoch, &named, &note)? {
                self.remove_old(epoch, &named, &note)?;
            }
            self.of.since.store(0, Ordering::Relaxed);
            lock(&self.of.kept).snapshot = Some(note.begin.position);
        }
        let check_at = lock(&self.of.kept).check_at;
        if Instant::now() >= check_at {
            self.check(epoch)?;
            lock(&self.of.kept).check_at = Instant::now() + CHECK_EVERY;
        }
        Ok(())
    }

    fn upkeep_failed(&self, epoch: u64, trouble: Trouble) {
        lock(&self.of.kept).not_before = Instant::now() + UPKEEP_PAUSE;
        let address = &self.of.address;
        let damage = match trouble {
            Trouble::Over | Trouble::Superseded(_) => return,
            Trouble::Away(why) => {
                tracing::warn!(%why, bucket = %address, "its upkeep waits");
                return;
            }
            Trouble::TooFar => format!("frames are missing in the bucket {address}"),
            Trouble::Wrong(why) => format!("the bucket {address}: {why}"),
        };
        self.tell(epoch, BucketNews::Damage(damage));
    }

    /// Let the referee record name this snapshot. `false`: it cannot.
    fn point_to(&self, epoch: u64, named: &Named, note: &SnapshotNote) -> Result<bool, Trouble> {
        let Some(referee) = &self.of.referee else {
            return Ok(false);
        };
        let Some((_, _, pointer)) = referee.read_all()? else {
            return Ok(false);
        };
        let old = pointer.map(|old| (old.at.position, old.texts));
        if old.is_none_or(|(at, _)| at < note.begin.position) {
            let to = SnapshotPointer {
                at: note.begin,
                texts: old.map_or(note.texts, |(_, texts)| later(texts, note.texts)),
                name: named.name.clone(),
                size: named.size,
                hash: named.hash,
            };
            referee.move_snapshot(epoch, &to)?;
        }
        Ok(true)
    }

    /// Delete what no start from the bucket needs any more.
    fn remove_old(&self, epoch: u64, named: &Named, note: &SnapshotNote) -> Result<(), Trouble> {
        let Some(referee) = &self.of.referee else {
            return Ok(());
        };
        let bucket = &self.of.bucket;
        let from = note.begin.position;
        self.log()?
            .delete_before(referee, epoch, note.texts.position + 1)?;
        for name in bucket.files(FileKind::Snapshot)? {
            let old = match bucket.file(FileKind::Snapshot, &name)? {
                Some(file) if file.name != named.name => SnapshotNote::from_bytes(&file.note),
                _ => None,
            };
            if let Some(old) = old.filter(|old| old.begin.position < from) {
                self.writes(epoch)?;
                bucket.delete_file(referee, FileKind::Snapshot, &name, old.begin.position)?;
            }
        }
        let (at, unnamed) = std::mem::take(&mut lock(&self.of.kept).unnamed);
        if at > from {
            // A start from here still reads frames that may name them.
            lock(&self.of.kept).unnamed = (at, unnamed);
            return Ok(());
        }
        for (kind, name) in &unnamed {
            // Whoever puts it again meanwhile waits here, and then creates it.
            let _alone = self
                .of
                .going
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            self.writes(epoch)?;
            if self.reader().file(*kind, name)?.is_none() {
                bucket.delete_file(referee, *kind, name, at)?;
            }
        }
        // The end first: a file that comes later is not older than it.
        let at = self.reader().end().position;
        let unnamed = self.only_there()?;
        lock(&self.of.kept).unnamed = (at, unnamed);
        Ok(())
    }

    /// Does the bucket still keep conditions, and what it was given?
    fn check(&self, epoch: u64) -> Result<(), Trouble> {
        self.of.bucket.prove_conditional()?;
        self.writes(epoch)?;
        let reader = self.reader();
        let covered = self
            .newest_snapshot()
            .map_or(0, |(_, note)| note.begin.position);
        let compared = lock(&self.of.kept).compared;
        let from = compared.max(covered) + 1;
        let log = self.log()?;
        let same = log.compare(from, &mut |position| reader.end_at(position))?;
        if let Some(end) = same.end {
            lock(&self.of.kept).compared = end.position;
        }
        self.mend(epoch)?;
        tracing::info!(frames = same.frames, bucket = %self.of.address, "the bucket was checked");
        Ok(())
    }

    /// A file that a late delete of an earlier writer took is put again, and
    /// parts go that a writer left there when it died.
    fn mend(&self, epoch: u64) -> Result<(), Trouble> {
        self.put_missing(None)?;
        let Some(referee) = &self.of.referee else {
            return Ok(());
        };
        let bucket = &self.of.bucket;
        if !matches!(referee.read_all()?, Some((_, _, Some(_)))) {
            // Nothing is deleted before the record names a snapshot.
            return Ok(());
        }
        let mut half = Vec::new();
        for kind in [FileKind::Payload, FileKind::Cold, FileKind::Snapshot] {
            half.extend(
                bucket
                    .half_files(kind)?
                    .into_iter()
                    .map(|name| (kind, name)),
            );
        }
        // Not at the first sight: an earlier writer may still be putting it.
        let before = std::mem::replace(&mut lock(&self.of.kept).half, half.clone());
        for (kind, name) in half.iter().filter(|one| before.contains(one)) {
            let _alone = self
                .of
                .going
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            self.writes(epoch)?;
            if bucket.file(*kind, name)?.is_none() {
                bucket.delete_file(referee, *kind, name, 0)?;
            }
        }
        Ok(())
    }
}

/// The end before the frame at `position`, as the bucket has it; `None`: it does
/// not have that frame any more. `end` is the end of its log.
fn end_before(log: &BucketLog, position: u64, end: End) -> Result<Option<End>, Trouble> {
    if position == end.position + 1 {
        return Ok(Some(end));
    }
    let mut frames = match log.read_from(position) {
        Err(BucketError::Gone { .. }) => return Ok(None),
        frames => frames?,
    };
    match frames.next() {
        None | Some(Err(BucketError::Gone { .. })) => Ok(None),
        Some(frame) => Ok(Some(End {
            position: position - 1,
            hash: frame?.head.prev,
        })),
    }
}

/// The thread that writes the bucket's log.
struct Speaker {
    carrier: Carrier,
    from: Receiver<Task>,
    queue: VecDeque<Task>,
    log: Option<BucketLog>,
    /// The epoch in which the log was opened, and how it ends.
    writes: Option<(u64, End)>,
    /// The epoch in which the bucket was seen to keep conditions.
    proved: u64,
    /// The own folder was begun with this snapshot from the bucket.
    snapshot: Option<String>,
}

impl Speaker {
    fn new(carrier: Carrier, from: Receiver<Task>) -> Self {
        Self {
            carrier,
            from,
            queue: VecDeque::new(),
            log: None,
            writes: None,
            proved: 0,
            snapshot: None,
        }
    }

    fn run(mut self) {
        while let Some(task) = self.next() {
            // Tasks of a reign that is over.
            if self.carrier.writes(task.epoch()).is_err() {
                continue;
            }
            match task {
                Task::Frame(epoch, frame) => self.frames(epoch, frame),
                Task::Look(epoch, at) => {
                    // A frame does not wait for a look.
                    if matches!(self.queue.front(), Some(Task::Frame(of, _)) if *of == epoch) {
                        if let Some(Task::Frame(_, frame)) = self.queue.pop_front() {
                            self.frames(epoch, frame);
                        }
                    }
                    let newer = |task: &Task| matches!(task, Task::Look(..));
                    if !self.queue.iter().any(newer) {
                        self.look(epoch, at);
                    }
                }
                Task::Log(epoch, up_to) => {
                    if self
                        .until_done(epoch, |this| this.fill(epoch, up_to))
                        .is_some()
                    {
                        self.say_end(epoch, None);
                    }
                }
                Task::Close {
                    epoch,
                    place,
                    accepted,
                    all_files,
                } => {
                    self.snapshot = None;
                    let closed = self
                        .until_done(epoch, |this| this.close(epoch, &place, accepted, all_files));
                    if let Some(news) = closed {
                        self.carrier.tell(epoch, news);
                    }
                }
                Task::Add(epoch) => {
                    if let Some(news) = self.until_done(epoch, |this| this.add(epoch)) {
                        self.carrier.tell(epoch, news);
                    }
                }
            }
        }
    }

    fn next(&mut self) -> Option<Task> {
        if self.queue.is_empty() {
            self.queue.push_back(self.from.recv().ok()?);
        }
        self.queue.extend(self.from.try_iter());
        self.queue.pop_front()
    }

    /// Try until it works, or somebody else has to act. `None`: it was given up.
    fn until_done<T>(
        &mut self,
        epoch: u64,
        mut work: impl FnMut(&mut Self) -> Result<T, Trouble>,
    ) -> Option<T> {
        let mut pause = PAUSE;
        loop {
            let done = match self.carrier.writes(epoch) {
                Ok(()) => work(self),
                Err(over) => Err(over),
            };
            match done {
                Ok(done) => return Some(done),
                Err(Trouble::Away(why)) => {
                    let bucket = &self.carrier.of.address;
                    if pause == LONG_PAUSE {
                        tracing::debug!(%why, %bucket, "it is tried again");
                    } else {
                        tracing::warn!(%why, %bucket, "it is tried again");
                    }
                    std::thread::sleep(pause);
                    pause = (2 * pause).min(LONG_PAUSE);
                }
                Err(trouble) => {
                    self.give_up(epoch, trouble);
                    return None;
                }
            }
        }
    }

    fn give_up(&self, epoch: u64, trouble: Trouble) {
        match trouble {
            Trouble::Over | Trouble::Away(_) => {}
            Trouble::Superseded(by) => self.say(Message::Refused { epoch: by }),
            Trouble::TooFar => self.carrier.tell(epoch, BucketNews::TooFar),
            Trouble::Wrong(why) => {
                let why = format!("the bucket {}: {why}", self.carrier.of.address);
                self.carrier.tell(epoch, BucketNews::Wrong(why));
            }
        }
    }

    fn say(&self, message: Message) {
        let id = *lock(&self.carrier.of.id);
        if let Some(id) = id {
            let _ = self.carrier.events.send(Event::From(id, message));
        }
    }

    fn say_end(&self, epoch: u64, at: Option<u64>) {
        if let Ok(end) = self.end(epoch) {
            self.say(Message::Mine {
                epoch,
                at,
                end,
                before: None,
                accepted: 0,
                state: None,
                ground: Ground::default(),
                // A bucket follows nobody. How long an answer may rest on this look
                // is the writer's own limit.
                holds: u64::MAX,
                refused: false,
            });
        }
    }

    // --- The writer's daily work ---

    fn end(&self, epoch: u64) -> Result<End, Trouble> {
        match self.writes {
            Some((of, end)) if of == epoch => Ok(end),
            _ => Err(Trouble::Over),
        }
    }

    fn frames(&mut self, epoch: u64, first: Frame) {
        let before = first.head.position.saturating_sub(1);
        let mut last = first.end();
        let mut run = vec![first];
        // Those that wait behind it go into the same object.
        while let Some(Task::Frame(of, next)) = self.queue.front() {
            let head = &next.head;
            if *of != epoch || head.position != last.position + 1 || head.prev != last.hash {
                break;
            }
            last = next.end();
            if let Some(Task::Frame(_, next)) = self.queue.pop_front() {
                run.push(next);
            }
        }
        let put = self.until_done(epoch, |this| {
            this.fill(epoch, before)?;
            this.put_run(epoch, &run)
        });
        if put.is_some() {
            self.say_end(epoch, None);
        }
    }

    fn put_run(&mut self, epoch: u64, run: &[Frame]) -> Result<(), Trouble> {
        let log = self.log.as_ref().ok_or(Trouble::Over)?;
        let end = log.append(run)?;
        self.writes = Some((epoch, end));
        let bytes: usize = run.iter().map(|frame| frame.bytes().len()).sum();
        self.carrier
            .of
            .since
            .fetch_add(bytes as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Write the own log there up to this position.
    fn fill(&mut self, epoch: u64, up_to: u64) -> Result<(), Trouble> {
        let mut end = self.end(epoch)?;
        if end.position >= up_to {
            return Ok(());
        }
        let mut frames = self.carrier.reader().frames(end.position + 1);
        while end.position < up_to {
            let (mut run, mut bytes) = (Vec::new(), 0);
            while run.len() < RUN && bytes < RUN_BYTES && end.position < up_to {
                let Some(frame) = frames.next() else { break };
                let frame = frame?;
                end = frame.end();
                bytes += frame.bytes().len();
                run.push(frame);
            }
            if run.is_empty() {
                return Err(Trouble::Away(format!(
                    "the own log does not reach {up_to} yet"
                )));
            }
            self.carrier.writes(epoch)?;
            self.carrier.shared.is_copied();
            self.put_run(epoch, &run)?;
        }
        Ok(())
    }

    fn look(&mut self, epoch: u64, at: u64) {
        let Some(log) = self.log.as_ref().filter(|_| self.end(epoch).is_ok()) else {
            return;
        };
        match log.confirm().map_err(Trouble::from) {
            Ok(_) => self.say_end(epoch, Some(at)),
            // The node asks again soon.
            Err(Trouble::Away(why)) => tracing::debug!(%why, "the bucket does not answer"),
            Err(trouble) => self.give_up(epoch, trouble),
        }
    }

    // --- A new writer ---

    fn prove(&mut self, epoch: u64) -> Result<(), Trouble> {
        if self.proved != epoch {
            self.carrier.of.bucket.prove_conditional()?;
            self.proved = epoch;
        }
        Ok(())
    }

    fn close(
        &mut self,
        epoch: u64,
        place: &Place,
        accepted: u64,
        all_files: bool,
    ) -> Result<BucketNews, Trouble> {
        self.writes = None;
        // First: a bucket without conditions would put the marker over a frame.
        self.prove(epoch)?;
        let log = self.carrier.log()?;
        if log.id()? != Some(place.id) {
            return Err(Trouble::Wrong(
                "it does not hold the log that the list of this store names: it was emptied, or \
                 begun again"
                    .into(),
            ));
        }
        let end = log.close(epoch)?;
        self.make_equal(&log, end, accepted)?;
        if all_files {
            self.carrier.fetch_all()?;
        }
        let reader = self.carrier.reader();
        let last = if end.position >= reader.first() {
            reader.frame(end.position)?.map(Box::new)
        } else {
            None
        };
        self.log = Some(log);
        self.writes = Some((epoch, end));
        Ok(BucketNews::Closed {
            place: place.id,
            end,
            last,
            reload: self.snapshot.is_some(),
        })
    }

    fn cut(&self, position: u64) -> Result<(), Trouble> {
        self.carrier
            .on_own(move |folder| folder.set_aside_after(position))?;
        self.carrier.files.forget_after(position);
        Ok(())
    }

    fn write(&self, run: &mut Vec<Frame>) -> Result<(), Trouble> {
        let run = std::mem::take(run);
        self.carrier.on_own(move |folder| {
            for frame in &run {
                folder.append(frame)?;
            }
            folder.sync()
        })
    }

    /// Make the own log end like the bucket's, which nobody makes longer now.
    fn make_equal(&mut self, log: &BucketLog, end: End, accepted: u64) -> Result<(), Trouble> {
        if end.position < accepted {
            return Err(Trouble::Wrong(format!(
                "its log ends at position {}, but this keeper knows that the frames up to \
                 {accepted} were accepted. Compare the keepers with `verify`",
                end.position
            )));
        }
        let reader = self.carrier.reader().clone();
        if reader.end() == End::default() {
            if let Some((file, from)) = self.carrier.base(log, end)? {
                self.carrier.fetch(FileKind::Snapshot, &file.name)?;
                self.carrier
                    .on_own(move |folder| folder.start_after(from))?;
                self.snapshot = Some(file.name);
            }
        }
        let mut at = self.common(log, end, accepted)?;
        let (mut run, mut bytes, mut parted) = (Vec::new(), 0, false);
        if at.position < end.position {
            for frame in log.read_from(at.position + 1)? {
                let frame = frame?;
                let now = frame.end();
                if now.position > end.position {
                    break;
                }
                if !parted {
                    if reader.end_at(now.position)? == Some(now) {
                        at = now;
                        continue;
                    }
                    self.cut(at.position)?;
                    parted = true;
                }
                bytes += frame.bytes().len();
                run.push(frame);
                if run.len() >= RUN || bytes >= RUN_BYTES {
                    self.write(&mut run)?;
                    bytes = 0;
                }
            }
        }
        if !parted {
            self.cut(at.position)?;
        }
        self.write(&mut run)?;
        let own = reader.end();
        if own != end {
            return Err(Trouble::Away(format!(
                "the own log ends at {} and not at {}",
                own.position, end.position
            )));
        }
        if let Some(name) = self.snapshot.clone() {
            // It was proven before it went there, and its bytes were compared.
            self.carrier
                .on_own(move |folder| folder.set_proven(FileKind::Snapshot, &name))?;
        }
        Ok(())
    }

    /// An end that both logs have: the last one, or one not far before it. Every
    /// frame names the one before it, so all before is the same too.
    fn common(&self, log: &BucketLog, end: End, accepted: u64) -> Result<End, Trouble> {
        let reader = self.carrier.reader();
        let mut at = reader.end().position.min(end.position);
        let mut step = 1;
        loop {
            let there = end_before(log, at + 1, end)?.ok_or(Trouble::TooFar)?;
            if reader.end_at(at)? == Some(there) {
                return Ok(there);
            }
            if at <= accepted {
                return Err(Trouble::Wrong(format!(
                    "its log and the one of this keeper differ at position {at}, which was \
                     accepted. Compare the keepers with `verify`"
                )));
            }
            at = at.saturating_sub(step).max(accepted);
            step *= 2;
        }
    }

    // --- A bucket that is new to the store ---

    fn add(&mut self, epoch: u64) -> Result<BucketNews, Trouble> {
        self.writes = None;
        self.carrier.shared.is_copied();
        self.prove(epoch)?;
        let log = self.carrier.log()?;
        let newest = self.carrier.newest_snapshot().map(|(_, note)| note);
        let end = self.begin_log(&log, epoch, newest)?;
        let id = log.id()?;
        let id = id.ok_or_else(|| Trouble::Away("its log is gone again".into()))?;
        *lock(&self.carrier.of.id) = Some(id);
        self.log = Some(log);
        self.writes = Some((epoch, end));
        loop {
            self.carrier.put_all()?;
            let mut shipping = lock(&self.carrier.of.shipping);
            if !std::mem::take(&mut shipping.missed) {
                // From here on, no row names a file that is not there.
                shipping.must = true;
                break;
            }
        }
        if let Some((named, note)) = self.carrier.newest_snapshot() {
            self.carrier.put(&named)?;
            self.carrier.point_to(epoch, &named, &note)?;
        }
        loop {
            let own = self.carrier.reader().end().position;
            if own.saturating_sub(self.end(epoch)?.position) <= NEARLY {
                break;
            }
            self.fill(epoch, own)?;
        }
        self.carrier.tell(epoch, BucketNews::Nearly);
        // The driver comes to this after the news: the log stands still by then.
        let own = self.carrier.on_own(|folder| Ok(folder.end().position))?;
        self.fill(epoch, own)?;
        Ok(BucketNews::Here(Place {
            id,
            kind: PlaceKind::Bucket,
            address: self.carrier.of.address.clone(),
            ground: Ground::default(),
        }))
    }

    /// Open the log there for this epoch; the answer is its end. It goes on when
    /// it is a part of the own log, else it begins again where the newest own
    /// snapshot begins, or its oldest text.
    fn begin_log(
        &self,
        log: &BucketLog,
        epoch: u64,
        newest: Option<SnapshotNote>,
    ) -> Result<End, Trouble> {
        let reader = self.carrier.reader();
        let base = later(
            newest.map_or_else(End::default, |note| note.texts),
            reader.before_first(),
        );
        let Some(there) = log.whole_after()? else {
            log.start(epoch, base)?;
            return Ok(base);
        };
        let end = log.end()?.unwrap_or_default();
        let ours = reader.end_at(end.position)? == Some(end);
        let begin = newest.map_or(0, |note| note.begin.position);
        let whole = there.position <= base.position.max(begin)
            && (base.position >= end.position
                || end_before(log, base.position.max(there.position) + 1, end)?.is_some());
        if !(ours && whole) {
            log.restart_after(epoch, base)?;
            return Ok(base);
        }
        if log.close(epoch)? != end {
            return Err(Trouble::Away("somebody else wrote to it just now".into()));
        }
        Ok(end)
    }
}

/// Reads a file of the own folder from its beginning.
struct Pieces<'a> {
    reader: &'a Reader,
    named: &'a Named,
    at: u64,
}

impl<'a> Pieces<'a> {
    fn of(reader: &'a Reader, named: &'a Named) -> Self {
        Self {
            reader,
            named,
            at: 0,
        }
    }
}

impl Read for Pieces<'_> {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        let left = usize::try_from(self.named.size - self.at).unwrap_or(usize::MAX);
        let length = left.min(into.len());
        if length == 0 {
            return Ok(0);
        }
        let bytes = self
            .reader
            .read_file(self.named.kind, &self.named.name, self.at, length)
            .map_err(io::Error::other)?;
        into[..length].copy_from_slice(&bytes);
        self.at += length as u64;
        Ok(length)
    }
}

struct ToFile<'a>(&'a mut NewFile);

impl Write for ToFile<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write(bytes).map_err(io::Error::other)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
