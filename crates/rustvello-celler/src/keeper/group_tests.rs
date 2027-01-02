//! Three keepers in one process, with real connections, real folders and short
//! time limits.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use rustvello_celler_log::disk::{Disk, DiskFile, DiskLock, RealDisk};
use rustvello_celler_log::{LogError, LogResult};
use rustvello_celler_repl::{Input, MemoryReferee, Referee};
use rustvello_core::error::RustvelloError;
use rustvello_proto::identifiers::{CallId, InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;
use tempfile::TempDir;
use tokio::task::JoinSet;

use super::files::from_log;
use super::http_tests::{get, until_fine, value, watched};
#[cfg(feature = "bucket")]
use super::member::referee_of;
use super::member::{Event, Phase};
use super::status::{KeeperRole, Line};
use super::{open, Keeper, KeeperHandle, KeeperSettings, OpenOptions, StoreSettings};
use crate::calls::status::{AddRetry, GetRetries, GetStatus, RegisterRun};
use crate::calls::triggers::{NoteReport, OpenReports};
use crate::keeper::hex;
use crate::link::Link;
use crate::net::conn::Conn;
use crate::net::wire::{Ask, Who, WireKind};
use crate::net::{begin_put, ClientSettings, Secret};
use crate::tools::{verify, Stopped};

pub(super) const PATIENCE: Duration = Duration::from_secs(60);

pub(super) struct Group {
    pub keepers: Vec<Option<KeeperHandle>>,
    referee: Arc<dyn Referee>,
    folder: TempDir,
    store: StoreSettings,
    /// The keeper with this number has no room for new files when it says so.
    tight: Option<(usize, Arc<AtomicBool>)>,
    /// The time limits of the settings: `limit_ms`, `silent_ms`, `start_ms`.
    times: [u64; 3],
}

/// The real disk without the wait for its hardware: the files outlive a keeper, and no
/// test here turns the machine off. It has no room for new files while its flag is up.
struct Quick {
    disk: Arc<dyn Disk>,
    full: Option<Arc<AtomicBool>>,
}

struct QuickFile(Arc<dyn DiskFile>);

impl DiskFile for QuickFile {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> LogResult<()> {
        self.0.write_at(offset, bytes)
    }
    fn read_at(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.0.read_at(offset, into)
    }
    fn read_at_uncached(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.0.read_at_uncached(offset, into)
    }
    fn sync(&self) -> LogResult<()> {
        Ok(())
    }
    fn len(&self) -> LogResult<u64> {
        self.0.len()
    }
}

impl Disk for Quick {
    fn create_dir_all(&self, path: &Path) -> LogResult<()> {
        self.disk.create_dir_all(path)
    }
    fn lock(&self, path: &Path) -> LogResult<Box<dyn DiskLock>> {
        self.disk.lock(path)
    }
    fn create(&self, path: &Path, size: u64) -> LogResult<Arc<dyn DiskFile>> {
        let full = self.full.as_ref();
        if full.is_some_and(|full| full.load(Ordering::SeqCst)) {
            return Err(LogError::Full(path.display().to_string()));
        }
        Ok(Arc::new(QuickFile(self.disk.create(path, size)?)))
    }
    fn open(&self, path: &Path) -> LogResult<Arc<dyn DiskFile>> {
        Ok(Arc::new(QuickFile(self.disk.open(path)?)))
    }
    fn exists(&self, path: &Path) -> LogResult<bool> {
        self.disk.exists(path)
    }
    fn list(&self, path: &Path) -> LogResult<Vec<PathBuf>> {
        self.disk.list(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> LogResult<()> {
        self.disk.rename(from, to)
    }
    fn remove(&self, path: &Path) -> LogResult<()> {
        self.disk.remove(path)
    }
    fn sync_dir(&self, _path: &Path) -> LogResult<()> {
        Ok(())
    }
    fn free(&self, path: &Path) -> LogResult<u64> {
        self.disk.free(path)
    }
}

impl Drop for Group {
    /// A keeper that is dropped still ends what it was writing: the folder is
    /// tried until it is gone.
    fn drop(&mut self) {
        self.keepers.clear();
        let begin = Instant::now();
        while std::fs::remove_dir_all(self.folder.path()).is_err()
            && self.folder.path().exists()
            && begin.elapsed() < Duration::from_secs(5)
        {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Group {
    async fn of(keepers: usize) -> Self {
        let store = StoreSettings {
            nightly_hour: None,
            log_file_bytes: 1 << 20,
            ..StoreSettings::default()
        };
        Self::with(keepers, store).await
    }

    /// Keepers that start one after the other, so that the first one writes.
    pub async fn with(keepers: usize, store: StoreSettings) -> Self {
        let mut group = Self::new(store);
        for n in 0..keepers {
            group.add().await;
            group.until_listed(n + 1).await;
        }
        group
    }

    /// Without any keeper.
    pub fn new(store: StoreSettings) -> Self {
        Self {
            store,
            keepers: Vec::new(),
            referee: Arc::new(MemoryReferee::new()),
            folder: TempDir::new().unwrap(),
            tight: None,
            times: [500, 900, 2_500],
        }
    }

    /// Start one more keeper, with an empty folder.
    pub async fn add(&mut self) {
        self.keepers.push(None);
        self.start(self.keepers.len() - 1).await;
    }

    pub fn settings(&self, n: usize) -> KeeperSettings {
        let [limit_ms, silent_ms, start_ms] = self.times;
        KeeperSettings {
            folder: self.folder.path().join(format!("keeper-{n}")),
            listen: "127.0.0.1:0".into(),
            metrics_listen: Some("127.0.0.1:0".into()),
            referee: "of the test".into(),
            limit_ms,
            silent_ms,
            start_ms,
            store: self.store.clone(),
            ..KeeperSettings::default()
        }
    }

    pub async fn start(&mut self, n: usize) {
        let referee = Arc::clone(&self.referee);
        let tight = self.tight.as_ref().filter(|(tight, _)| *tight == n);
        let disk = Arc::new(Quick {
            disk: RealDisk::new(),
            full: tight.map(|(_, full)| Arc::clone(full)),
        });
        let keeper = Keeper::start_on_disk(self.settings(n), Some(referee), disk).await;
        self.keepers[n] = Some(keeper.unwrap());
    }

    pub fn keeper(&self, n: usize) -> &KeeperHandle {
        self.keepers[n].as_ref().unwrap()
    }

    fn living(&self) -> impl Iterator<Item = &KeeperHandle> {
        self.keepers.iter().flatten()
    }

    pub async fn until<T>(&self, what: &str, look: impl Fn(&Self) -> Option<T>) -> T {
        let begin = Instant::now();
        loop {
            if let Some(found) = look(self) {
                return found;
            }
            assert!(
                begin.elapsed() < PATIENCE,
                "never: {what}: {:#?}\n{:#?}",
                self.referee.read(),
                self.living().map(KeeperHandle::status).collect::<Vec<_>>()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The writer has so many places, and all of them say OK.
    pub async fn until_listed(&self, places: usize) {
        self.until("all are listed", |group| {
            let writer = group.writer()?;
            let page = group.keeper(writer).status();
            (page.places.len() == places && (places == 1 || page.is_ok())).then_some(())
        })
        .await;
    }

    /// The folder that this keeper lives in now.
    fn store_of(&self, n: usize) -> PathBuf {
        super::store_folder(&self.settings(n).folder)
    }

    pub fn files_of(&self, n: usize) -> Vec<String> {
        let files = std::fs::read_dir(self.store_of(n)).unwrap().flatten();
        files
            .filter_map(|file| file.file_name().into_string().ok())
            .collect()
    }

    fn first_log_of(&self, n: usize) -> String {
        let files = self.files_of(n).into_iter();
        let logs = files.filter(|file| file.starts_with("log-") && !file.ends_with(".index"));
        logs.min().unwrap()
    }

    pub async fn until_same(&self) {
        self.until("all states are the same", |group| {
            let pages: Vec<_> = group.living().map(KeeperHandle::status).collect();
            let same = |page: &super::KeeperStatus| {
                page.store.accepted == pages[0].store.accepted
                    && page.store.state == pages[0].store.state
            };
            pages.iter().all(same).then_some(())
        })
        .await;
    }

    pub fn writer(&self) -> Option<usize> {
        let writes = |keeper: &Option<KeeperHandle>| {
            keeper
                .as_ref()
                .is_some_and(|keeper| keeper.status().role == KeeperRole::Writer)
        };
        self.keepers.iter().position(writes)
    }

    pub async fn link(&self, client: ClientSettings) -> Link {
        let addresses: Vec<&str> = self.living().map(KeeperHandle::address).collect();
        let options = OpenOptions {
            client,
            ..OpenOptions::default()
        };
        open(&format!("celler://{}", addresses.join(",")), "app", options)
            .await
            .unwrap()
    }
}

pub(super) fn run(n: usize) -> InvocationId {
    InvocationId::from_string(format!("run-{n}"))
}

pub(super) async fn register(link: &Link, n: usize) -> Result<(), RustvelloError> {
    let task = TaskId::new("tests", "task");
    link.call(RegisterRun {
        run: run(n),
        call: CallId::new(task.clone(), format!("arguments-{n}")),
        task,
        runner: None,
    })
    .await
    .map(|_| ())
}

#[tokio::test(flavor = "multi_thread")]
async fn when_the_writer_is_lost_another_takes_over_and_nothing_that_was_answered_is_lost() {
    let mut group = Group::of(3).await;
    for keeper in group.living() {
        until_fine(watched(keeper), "/readyz").await;
    }
    let link = Arc::new(group.link(ClientSettings::default()).await);
    register(&link, 0).await.unwrap();
    // One client goes on through the change of the writer.
    let through = {
        let link = Arc::clone(&link);
        tokio::spawn(async move {
            let mut last = 0;
            for _ in 0..40 {
                let now = link.call(AddRetry { run: run(0) }).await.unwrap();
                assert_eq!(now, last + 1, "each request is done once");
                last = now;
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            last
        })
    };
    for n in 1..20 {
        register(&link, n).await.unwrap();
    }
    let first = group.writer().unwrap();
    let (_, text) = get(watched(group.keeper(first)), "/metrics").await;
    assert_eq!(value(&text, "celler_writer"), Some(1.0), "{text}");
    assert_eq!(value(&text, "celler_places"), Some(3.0), "{text}");
    assert!(value(&text, "celler_epoch") >= Some(1.0), "{text}");
    let behind = "celler_copy_behind_frames{keeper=";
    assert_eq!(text.matches(behind).count(), 2, "{text}");

    drop(group.keepers[first].take());
    let begin = Instant::now();
    loop {
        for keeper in group.living() {
            let (code, body) = get(watched(keeper), "/livez").await;
            assert_eq!(code, 200, "it is alive without a writer: {body}");
        }
        if group.writer().is_some() {
            break;
        }
        assert!(begin.elapsed() < PATIENCE, "nobody takes over");
    }
    for n in 20..30 {
        register(&link, n).await.unwrap();
    }
    assert_eq!(through.await.unwrap(), 40);
    assert_eq!(link.call(GetRetries { run: run(0) }).await.unwrap(), 40);
    for n in 0..30 {
        let there = link.call(GetStatus { run: run(n) }).await.unwrap();
        assert_eq!(there.status, InvocationStatus::Registered, "run {n}");
    }
    // The lost one comes back as a copy, and all three have the same state.
    group.start(first).await;
    group.until_listed(3).await;
    group.until_same().await;
    let mut writers = 0.0;
    for keeper in group.living() {
        until_fine(watched(keeper), "/readyz").await;
        let (_, text) = get(watched(keeper), "/metrics").await;
        writers += value(&text, "celler_writer").unwrap();
    }
    assert_eq!(writers, 1.0);
}

/// Fails when keepers cannot agree through the record in a bucket, each with a
/// connection of its own.
#[cfg(feature = "bucket")]
#[tokio::test(flavor = "multi_thread")]
async fn keepers_with_a_bucket_as_referee_replace_a_writer_that_is_lost() {
    let mut group = Group::new(StoreSettings::default());
    for _ in 0..3 {
        // In memory; it keeps conditions as the real ones do.
        let settings = KeeperSettings {
            referee: "memory://a-group/stores/one".into(),
            ..KeeperSettings::default()
        };
        let referee = tokio::task::spawn_blocking(move || referee_of(&settings));
        group.referee = referee.await.unwrap().unwrap().unwrap();
        group.add().await;
    }
    group.until_listed(3).await;
    let link = group.link(ClientSettings::default()).await;
    register(&link, 1).await.unwrap();
    let first = group.writer().unwrap();
    drop(group.keepers[first].take());
    register(&link, 2).await.unwrap();
    for n in 1..3 {
        let there = link.call(GetStatus { run: run(n) }).await.unwrap();
        assert_eq!(there.status, InvocationStatus::Registered, "run {n}");
    }
    assert_ne!(group.writer(), Some(first));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_leaves_hands_over_without_waiting() {
    let mut group = Group::of(2).await;
    let link = group.link(ClientSettings::default()).await;
    register(&link, 0).await.unwrap();
    let first = group.writer().unwrap();
    let begin = Instant::now();
    group.keepers[first].take().unwrap().stop().await.unwrap();
    group.until("the other writes", Group::writer).await;
    assert!(
        begin.elapsed() < Duration::from_millis(2_000),
        "{:?}",
        begin.elapsed()
    );
    // It is alone now: a finish would go on, a submit waits (rule 4).
    let there = link.call(GetStatus { run: run(0) }).await.unwrap();
    assert_eq!(there.status, InvocationStatus::Registered);
    let page = group.living().next().unwrap().status();
    assert!(page.lines.contains(&Line::OneCopy), "{page:#?}");
}

/// Fails if the writer gives its role to one that goes too: then the last one waits out
/// the time limit of a writer that never served.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_and_a_copy_that_stop_together_leave_the_work_to_the_one_that_stays() {
    let mut group = Group::of(3).await;
    let link = group.link(ClientSettings::default()).await;
    register(&link, 0).await.unwrap();
    let writer = group.writer().unwrap();
    let writes = group.keepers[writer].take().unwrap();
    let copy = group.keepers[(writer + 1) % 3].take().unwrap();
    let begin = Instant::now();
    let (first, second) = tokio::join!(writes.stop(), copy.stop());
    first.and(second).unwrap();
    group
        .until("the one that stays writes", Group::writer)
        .await;
    let took = begin.elapsed();
    assert!(took < Duration::from_millis(2_000), "{took:?}");
    let there = link.call(GetStatus { run: run(0) }).await.unwrap();
    assert_eq!(there.status, InvocationStatus::Registered);
}

/// Fails if one of them waits until its time is over (2.4 s here) for others that go too.
#[tokio::test(flavor = "multi_thread")]
async fn when_all_stop_together_none_waits_for_another() {
    let mut group = Group::of(3).await;
    let link = group.link(ClientSettings::default()).await;
    register(&link, 0).await.unwrap();
    let mut stops = JoinSet::new();
    let begin = Instant::now();
    for keeper in &mut group.keepers {
        stops.spawn(keeper.take().unwrap().stop());
    }
    while let Some(stopped) = stops.join_next().await {
        stopped.unwrap().unwrap();
    }
    let took = begin.elapsed();
    assert!(took < Duration::from_millis(2_000), "{took:?}");
    for n in 0..3 {
        group.start(n).await;
    }
    group.until_listed(3).await;
    let link = group.link(ClientSettings::default()).await;
    let there = link.call(GetStatus { run: run(0) }).await.unwrap();
    assert_eq!(there.status, InvocationStatus::Registered);
}

/// Fails if every answer waits for `silent_ms` when a process was killed, although its
/// machine says that nobody is there.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_was_killed_leaves_the_list_long_before_a_silent_one() {
    let mut group = Group::new(StoreSettings {
        nightly_hour: None,
        ..StoreSettings::default()
    });
    // Windows takes two seconds to say that nobody is there, and a keeper waits half of
    // the first time for it.
    let limit = if cfg!(windows) { 5_000 } else { 500 };
    group.times = [limit, 25_000, 60_000];
    for n in 0..3 {
        group.add().await;
        group.until_listed(n + 1).await;
    }
    let link = group.link(ClientSettings::default()).await;
    register(&link, 0).await.unwrap();
    let copy = (group.writer().unwrap() + 1) % 3;
    drop(group.keepers[copy].take());
    let begin = Instant::now();
    register(&link, 1).await.unwrap();
    let took = begin.elapsed();
    assert!(took < Duration::from_secs(10), "{took:?}");
}

/// The messages of the writer arrive nowhere, or those of the others do not reach it:
/// one of the others takes over, and the first one is taken off the list.
async fn a_writer_in_one_direction(hears: bool) {
    let mut group = Group::of(3).await;
    let link = group.link(ClientSettings::default()).await;
    register(&link, 0).await.unwrap();
    let ill = group.writer().unwrap();
    let id = |n: usize| group.keeper(n).member().life().unwrap().id;
    let ids: Vec<_> = (0..3).map(id).collect();
    for n in (0..3).filter(|n| *n != ill) {
        let (deaf, to) = if hears { (n, ill) } else { (ill, n) };
        let member = group.keeper(deaf).member();
        member.deaf_to.lock().unwrap().insert(ids[to]);
    }
    let ill_id = hex(&ids[ill]);
    group
        .until("another one writes, without it", |group| {
            let writer = group.writer().filter(|writer| *writer != ill)?;
            let page = group.keeper(writer).status();
            let without = page.places.iter().all(|place| place.id != ill_id);
            (without && page.places.len() == 2 && page.is_ok()).then_some(())
        })
        .await;
    register(&link, 1).await.unwrap();
    let before = link.call(GetStatus { run: run(0) }).await.unwrap();
    assert_eq!(before.status, InvocationStatus::Registered);
    group.keepers.clear();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_nobody_hears_is_taken_off_the_list() {
    a_writer_in_one_direction(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_hears_nobody_is_taken_off_the_list() {
    a_writer_in_one_direction(false).await;
}

/// The one copy answers, and only its answers get lost: then the writer is not alone, and
/// must not go on alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_asks_whether_the_copy_hears_it_when_no_answer_arrives() {
    let group = Group::of(2).await;
    let writer = group.writer().unwrap();
    let life = |n: usize| group.keeper(n).member().life().unwrap();
    let copy = life(1 - writer).id;
    let deaf = &group.keeper(writer).member().deaf_to;
    deaf.lock().unwrap().insert(copy);
    group
        .until("the copy says that it hears the writer", |_| {
            let hear = life(writer).links.peers.hear_this_one(PATIENCE);
            hear.contains(&copy).then_some(())
        })
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_keeper_gets_the_whole_store_with_its_payloads_before_it_is_listed() {
    let mut group = Group::of(2).await;
    let link = group.link(ClientSettings::default()).await;
    for n in 0..5 {
        register(&link, n).await.unwrap();
    }
    let bytes = Bytes::from(
        (0..2_500_000_u32)
            .map(|n| (n % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let name = hex(&crate::net::secret::sha256(&[&bytes]));
    link.put_blob(&name, bytes.clone()).await.unwrap();
    let has = |group: &Group, n: usize| {
        let files = group.files_of(n);
        files.iter().any(|file| file.starts_with("payload-"))
    };
    // The answer came after both places had it.
    assert!(has(&group, 0) && has(&group, 1));
    group.add().await;
    group.until_listed(3).await;
    assert!(has(&group, 2));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_answers_reads_when_asked_and_says_how_old_they_are() {
    let group = Group::of(2).await;
    let link = group.link(ClientSettings::default()).await;
    register(&link, 0).await.unwrap();
    let copy = 1 - group.writer().unwrap();
    let address = group.keeper(copy).address().to_owned();
    let settings = ClientSettings {
        read_copies: true,
        ..ClientSettings::default()
    };
    let options = OpenOptions {
        client: settings,
        ..OpenOptions::default()
    };
    let near = open(&format!("celler://{address}"), "app", options)
        .await
        .unwrap();
    let begin = Instant::now();
    // The copy applies a frame with the next one, or with a sign of life.
    while near.call(GetStatus { run: run(0) }).await.is_err() {
        assert!(begin.elapsed() < PATIENCE);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let page = group.keeper(copy).status();
    assert_eq!(page.role, KeeperRole::Copy);
    assert!(page.age_ms.is_some_and(|age| age <= 500), "{page:#?}");
    // A change goes to the writer, also when only the copy is known.
    assert_eq!(near.call(AddRetry { run: run(0) }).await.unwrap(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn with_one_copy_submits_wait_until_there_is_another() {
    let mut group = Group::of(1).await;
    let impatient = ClientSettings {
        deadline_ms: 300,
        ..ClientSettings::default()
    };
    let link = group.link(impatient).await;
    register(&link, 0).await.unwrap_err();
    group.add().await;
    group.until_listed(2).await;
    let link = group.link(ClientSettings::default()).await;
    // It was accepted all the time; only its answer waited.
    register(&link, 1).await.unwrap();
    let there = link.call(GetStatus { run: run(0) }).await.unwrap();
    assert_eq!(there.status, InvocationStatus::Registered);
}

fn long(n: usize) -> String {
    format!("report {n} ").repeat(800)
}

/// So short that it stays in its row: old log files do not wait for it.
pub(super) fn short(n: usize) -> String {
    format!("report {n:06}")
}

/// Only the last five of them stay.
pub(super) async fn note(link: &Link, n: usize, json: String) {
    let id = format!("note-{}", n % 5);
    link.call(NoteReport { id, at: 1, json }).await.unwrap();
}

pub(super) async fn notes(link: &Link) -> Vec<String> {
    let all = OpenReports {
        before: 2,
        after: None,
        skip: 0,
        limit: 100,
    };
    link.call(all).await.unwrap().0
}

/// Settings under which a store makes many small files, and keeps no old one
/// longer than something needs it.
pub(super) fn many_files() -> StoreSettings {
    StoreSettings {
        nightly_hour: None,
        log_file_bytes: 4 << 10,
        snapshot_log_bytes: 4 << 10,
        keep_hours: 0,
        ..StoreSettings::default()
    }
}

/// A text that stays, then more notes after the first `n` until snapshots begin far
/// behind it.
pub(super) async fn note_an_old_text(group: &Group, link: &Link, n: &mut usize) -> String {
    let begin = Instant::now();
    let text = long(7);
    let (id, json) = ("old".to_owned(), text.clone());
    link.call(NoteReport { id, at: 1, json }).await.unwrap();
    let store = || group.keeper(0).status().store;
    let far = store().position + 200;
    while store().snapshot.is_none_or(|made| made.begin < far) {
        note(link, *n, short(*n)).await;
        *n += 1;
        assert!(begin.elapsed() < PATIENCE, "no snapshot after {n} changes");
    }
    text
}

/// The last five of `n` notes, and this text.
pub(super) fn last_notes(n: usize, text: String) -> Vec<String> {
    let mut all: Vec<String> = (n - 5..n).map(short).chain([text]).collect();
    all.sort();
    all
}

/// Notes until the first log file is gone: else a new keeper would get the whole log
/// and copy nothing. How many they were.
async fn note_until_the_first_log_is_gone(group: &Group, link: &Link) -> usize {
    note(link, 0, short(0)).await;
    let (first, begin) = (group.first_log_of(0), Instant::now());
    let mut n = 1;
    while group.first_log_of(0) == first {
        note(link, n, short(n)).await;
        n += 1;
        assert!(
            begin.elapsed() < PATIENCE,
            "the first log file stays: {:?}",
            group.files_of(0)
        );
    }
    n
}

/// Fails if the only keeper that has everything goes while a new one copies from it.
#[tokio::test(flavor = "multi_thread")]
async fn the_last_full_copy_goes_only_when_the_one_that_copies_from_it_has_everything() {
    let mut group = Group::with(1, many_files()).await;
    let link = group.link(ClientSettings::default()).await;
    let n = note_until_the_first_log_is_gone(&group, &link).await;
    group.add().await;
    let looks = |group: &Group| {
        let life = group.keeper(0).member().life()?;
        life.shared.being_copied().then_some(())
    };
    group.until("the new one looks at the files", looks).await;
    group.keepers[0].take().unwrap().stop().await.unwrap();
    group.until("the new one writes", Group::writer).await;
    let link = group.link(ClientSettings::default()).await;
    let mut there = notes(&link).await;
    there.sort();
    assert_eq!(there, (n - 5..n).map(short).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_keeper_that_comes_when_the_old_log_is_gone_gets_the_files_and_the_old_texts() {
    let mut group = Group::with(1, many_files()).await;
    let link = group.link(ClientSettings::default()).await;
    let mut n = note_until_the_first_log_is_gone(&group, &link).await;
    let text = note_an_old_text(&group, &link, &mut n).await;
    group.add().await;
    group.until_listed(2).await;
    group.until_same().await;
    let folder = group.store_of(1);
    assert!(folder.ends_with("store-1"), "a whole copy: {folder:?}");
    // Its log goes on after a snapshot that it did not make itself.
    assert!(group
        .files_of(1)
        .iter()
        .any(|file| file.starts_with("snapshot-")));

    // It starts again from there, and has everything when the other one goes.
    group.keepers[1].take().unwrap().stop().await.unwrap();
    group.start(1).await;
    group.until_listed(2).await;
    assert_eq!(group.store_of(1), folder);
    drop(group.keepers[0].take());
    let link = group.link(ClientSettings::default()).await;
    let mut there = notes(&link).await;
    there.sort();
    assert_eq!(there, last_notes(n, text));
    group.keepers[1].take().unwrap().stop().await.unwrap();
    let checked = verify(&Stopped::open(&folder).unwrap());
    assert!(checked.is_whole(), "{:?}", checked.faults);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_folder_is_given_up_when_another_keeper_has_the_store() {
    let mut group = Group::of(2).await;
    let link = group.link(ClientSettings::default()).await;
    for n in 0..10 {
        note(&link, n, long(n)).await;
    }
    let copy = 1 - group.writer().unwrap();
    group.keepers[copy].take().unwrap().stop().await.unwrap();
    let log = group.store_of(copy).join(group.first_log_of(copy));
    let mut bytes = std::fs::read(&log).unwrap();
    bytes[20_000] ^= 1;
    std::fs::write(&log, bytes).unwrap();
    group.start(copy).await;
    group.until_listed(2).await;
    group.until_same().await;
    let folder = group.store_of(copy);
    assert!(folder.ends_with("store-1"), "{folder:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_without_room_for_a_frame_that_the_others_accept_goes_on_when_there_is_room() {
    let small = StoreSettings {
        nightly_hour: None,
        log_file_bytes: 4 << 10,
        ..StoreSettings::default()
    };
    let mut group = Group::new(small);
    let full = Arc::new(AtomicBool::new(false));
    group.tight = Some((2, Arc::clone(&full)));
    for n in 0..3 {
        group.add().await;
        group.until_listed(n + 1).await;
    }
    let link = group.link(ClientSettings::default()).await;
    full.store(true, Ordering::SeqCst);
    let begin = Instant::now();
    let mut n = 0;
    while !group
        .keeper(2)
        .status()
        .lines
        .contains(&Line::StoreFullDisk)
    {
        note(&link, n, short(n)).await;
        n += 1;
        assert!(begin.elapsed() < PATIENCE, "it always finds room");
    }
    // The others go on, also with the frame that it could not write.
    for n in n..n + 5 {
        note(&link, n, short(n)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    full.store(false, Ordering::SeqCst);
    group.until_listed(3).await;
    group.until_same().await;
    // Nothing was wrong with its folder.
    assert_eq!(group.store_of(2), group.settings(2).folder);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upload_that_hangs_does_not_keep_a_keeper_from_its_next_folder() {
    let group = Group::of(2).await;
    let copy = 1 - group.writer().unwrap();
    let who = Who::Keeper {
        id: [9; 16],
        address: String::new(),
        reads: crate::rows::FORMAT,
    };
    let (address, time) = (group.keeper(copy).address(), Duration::from_secs(6));
    let conn = Conn::open(address, &Secret::none(), who, time, time)
        .await
        .ok()
        .unwrap();
    let name = "0c".repeat(32);
    let file = begin_put(&conn, WireKind::Payload, &name, Vec::new())
        .await
        .unwrap();
    let piece = Ask::Piece {
        no: file.no,
        last: false,
    };
    conn.say(&piece, Bytes::from_static(b"the rest never comes"))
        .await
        .unwrap();
    group
        .until("the file is begun", |group| {
            // One without bytes: a log file that is made ahead has its size.
            let begun = |file: &String| {
                let size = std::fs::metadata(group.store_of(copy).join(file));
                file.starts_with("tmp-") && size.is_ok_and(|file| file.len() == 0)
            };
            group.files_of(copy).iter().any(begun).then_some(())
        })
        .await;
    let life = group.keeper(copy).member().life().unwrap();
    let _ = life.links.events.send(Event::Answer(Input::DiskFailed));
    drop(life);
    group
        .until("it has a new folder", |group| {
            group.store_of(copy).ends_with("store-1").then_some(())
        })
        .await;
    group.until_listed(2).await;
    group.until_same().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn when_the_main_thread_of_a_writer_panics_its_callers_go_on_with_another() {
    let group = Group::of(3).await;
    let link = group.link(ClientSettings::default()).await;
    register(&link, 0).await.unwrap();
    let first = group.writer().unwrap();
    let life = group.keeper(first).member().life().unwrap();
    let _ = life.links.events.send(Event::Work(Box::new(|_| {
        std::thread::sleep(Duration::from_millis(100));
        panic!("a bug");
    })));
    drop(life);
    // Its frame waits behind the work that never ends.
    let begin = Instant::now();
    register(&link, 1).await.unwrap();
    assert!(
        begin.elapsed() < Duration::from_secs(15),
        "{:?}",
        begin.elapsed()
    );
    let page = group.keeper(first).status();
    assert_eq!(page.role, KeeperRole::Stopped, "{page:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn more_uploads_at_once_than_there_are_threads_all_get_through() {
    let group = Group::of(2).await;
    let link = group.link(ClientSettings::default()).await;
    let uploads: Vec<_> = (0..700_u32)
        .map(|n| {
            let (link, bytes) = (link.clone(), Bytes::from(n.to_le_bytes().repeat(100)));
            let name = hex(&crate::net::secret::sha256(&[&bytes]));
            tokio::spawn(async move { link.put_blob(&name, bytes).await })
        })
        .collect();
    for upload in uploads {
        upload.await.unwrap().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_keeper_without_room_for_a_full_copy_says_so() {
    let group = Group::of(1).await;
    let member = group.keeper(0).member();
    member.set_life(None);
    member.set_phase(Phase::Copies("the writer".into(), Arc::default()));
    let page = group.keeper(0).status();
    assert!(!page.lines.contains(&Line::StoreFullDisk), "{page:#?}");
    let how_far = page.store.trouble.unwrap();
    assert!(how_far.contains("0 of 0 files are here"), "{how_far}");
    member.note_copy(Some(&from_log(LogError::Full("a snapshot".into()))));
    let page = group.keeper(0).status();
    assert!(page.lines.contains(&Line::StoreFullDisk), "{page:#?}");
    assert!(page.store.trouble.unwrap().contains("no room"));
    member.note_copy(None);
    assert_eq!(group.keeper(0).status().store.trouble, Some(how_far));
}
