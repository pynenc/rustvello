//! The store on one folder: the door, stops at any step, and what a start finds.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use rustvello_celler_log::disk::{Disk, DiskFile, DiskLock};
use rustvello_celler_log::sim::SimDisk;
use rustvello_celler_log::{seeds, LogResult};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::payload::{Codec, PayloadRef};

use super::clock::{machine_clocks, Clocks, Moment};
use super::decider::WAITING;
use super::{FolderStore, Line, StoreSettings};
use crate::call::{from_wire, to_wire, Entry, Reply, RequestId};
use crate::calls::payloads::{NamePayload, PurgePayloads};
use crate::id::Id;
use crate::link::{Door, Link};
use crate::rows::store::Stored;
use crate::rows::Carry;
use crate::state::App;
use crate::tx::Tx;

crate::call! {
    Write Keep { key: u32, text: String } -> u64 = keep
}
crate::call! {
    Submit Bring { key: u32, text: String } -> u64 = bring
}
crate::call! {
    Write Drop { key: u32 } -> bool = drop_one
}
crate::call! {
    Read Look { key: u32 } -> Option<String> = look
}
crate::call! {
    Read Times {} -> (i64, i64) = times
}
crate::call! {
    Write Fall { key: u32 } -> () = fall
}
crate::call! {
    Write TakeDown { key: u32 } -> () = take_down
}

fn id(key: u32) -> Id {
    Id::new(&format!("key-{key}"))
}

fn put(tx: &mut Tx<'_>, key: u32, text: &str) -> RustvelloResult<u64> {
    let carry = tx.put_body(text.as_bytes())?;
    tx.put(Carry {
        run: id(key),
        carry,
    })?;
    tx.next_seq()
}

fn keep(call: &Keep, tx: &mut Tx<'_>) -> RustvelloResult<u64> {
    put(tx, call.key, &call.text)
}

fn bring(call: &Bring, tx: &mut Tx<'_>) -> RustvelloResult<u64> {
    put(tx, call.key, &call.text)
}

fn drop_one(call: &Drop, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    tx.delete::<Carry>(&id(call.key))
}

#[allow(clippy::unnecessary_wraps)]
fn look(call: &Look, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Option<String>>> {
    let row = tx.get::<Carry>(&id(call.key));
    Ok(Reply::later(move |files| {
        row.map(|row| {
            let bytes = files.body(&row.carry)?;
            Ok(String::from_utf8_lossy(&bytes).into_owned())
        })
        .transpose()
    }))
}

#[allow(clippy::unnecessary_wraps)]
fn times(_: &Times, tx: &mut Tx<'_>) -> RustvelloResult<(i64, i64)> {
    Ok((tx.now(), tx.store_now()))
}

fn fall(call: &Fall, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    put(tx, call.key, "never")?;
    panic!("a bug in the call");
}

/// Stops the machine's processes from inside the call, as a crash would.
fn take_down(call: &TakeDown, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    put(tx, call.key, "never")?;
    let disks = TAKEN_DOWN.lock().unwrap();
    for (key, disk, runs) in disks.iter() {
        if *key == call.key {
            runs.fetch_add(1, Ordering::SeqCst);
            disk.kill();
        }
    }
    Ok(())
}

static TAKEN_DOWN: Mutex<Vec<(u32, SimDisk, Arc<AtomicU64>)>> = Mutex::new(Vec::new());

fn settings() -> StoreSettings {
    StoreSettings {
        log_file_bytes: 64 << 10,
        nightly_hour: None,
        // Here a disk that stops is a machine that stops, and its memory with it.
        refuge: false,
        ..StoreSettings::default()
    }
}

fn folder() -> PathBuf {
    PathBuf::from("/store")
}

fn on(disk: Arc<dyn Disk>, settings: StoreSettings) -> RustvelloResult<Arc<FolderStore>> {
    FolderStore::open_on(disk, &folder(), settings, machine_clocks())
}

fn link(store: &Arc<FolderStore>) -> Link {
    Link::here(Arc::<FolderStore>::clone(store), "app")
}

async fn write(link: &Link, key: u32, text: &str) -> RustvelloResult<u64> {
    let text = text.to_owned();
    link.call(Keep { key, text }).await
}

fn text(key: u32) -> String {
    format!("text {key} ").repeat(10)
}

/// The state is what its rows say, and its indexes follow from them.
fn check(store: &FolderStore) -> [u8; 16] {
    store
        .look(|state| {
            state.audit().unwrap();
            assert_eq!(state.recount(), state.hash());
            state.hash()
        })
        .unwrap()
}

async fn until(what: &str, mut there: impl FnMut() -> bool) {
    let begin = Instant::now();
    while !there() {
        assert!(
            begin.elapsed() < Duration::from_secs(60),
            "waited too long: {what}"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// How many of these syncs may go on; `usize::MAX`: all of them.
type Syncs = (Mutex<usize>, Condvar);

/// A disk whose syncs of all files but the list wait until they may go on.
struct Slow {
    disk: Arc<dyn Disk>,
    open: Arc<Syncs>,
}

struct SlowFile {
    file: Arc<dyn DiskFile>,
    open: Arc<Syncs>,
    /// A log file made ahead, of zeros, is synced at any time.
    written: AtomicBool,
}

impl Slow {
    fn new(disk: Arc<dyn Disk>) -> (Arc<Self>, Arc<Syncs>) {
        let open = Arc::new((Mutex::new(usize::MAX), Condvar::new()));
        let slow = Self {
            disk,
            open: Arc::clone(&open),
        };
        (Arc::new(slow), open)
    }

    fn wrap(&self, path: &Path, file: Arc<dyn DiskFile>) -> Arc<dyn DiskFile> {
        let name = path.file_name().and_then(|name| name.to_str());
        if name.is_some_and(|name| name.contains("list")) {
            return file;
        }
        Arc::new(SlowFile {
            file,
            open: Arc::clone(&self.open),
            written: AtomicBool::new(false),
        })
    }
}

fn let_syncs(open: &Syncs, go: bool) {
    *open.0.lock().unwrap() = if go { usize::MAX } else { 0 };
    open.1.notify_all();
}

fn let_one_sync(open: &Syncs) {
    *open.0.lock().unwrap() = 1;
    open.1.notify_all();
}

impl DiskFile for SlowFile {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> LogResult<()> {
        self.written.store(true, Ordering::SeqCst);
        self.file.write_at(offset, bytes)
    }
    fn read_at(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.file.read_at(offset, into)
    }
    fn read_at_uncached(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.file.read_at_uncached(offset, into)
    }
    fn sync(&self) -> LogResult<()> {
        if !self.written.load(Ordering::SeqCst) {
            return self.file.sync();
        }
        let mut go = self.open.0.lock().unwrap();
        while *go == 0 {
            go = self.open.1.wait(go).unwrap();
        }
        if *go != usize::MAX {
            *go -= 1;
        }
        drop(go);
        self.file.sync()
    }
    fn len(&self) -> LogResult<u64> {
        self.file.len()
    }
}

impl Disk for Slow {
    fn create_dir_all(&self, path: &Path) -> LogResult<()> {
        self.disk.create_dir_all(path)
    }
    fn lock(&self, path: &Path) -> LogResult<Box<dyn DiskLock>> {
        self.disk.lock(path)
    }
    fn create(&self, path: &Path, size: u64) -> LogResult<Arc<dyn DiskFile>> {
        self.disk
            .create(path, size)
            .map(|file| self.wrap(path, file))
    }
    fn open(&self, path: &Path) -> LogResult<Arc<dyn DiskFile>> {
        self.disk.open(path).map(|file| self.wrap(path, file))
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
    fn sync_dir(&self, path: &Path) -> LogResult<()> {
        self.disk.sync_dir(path)
    }
    fn free(&self, path: &Path) -> LogResult<u64> {
        self.disk.free(path)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_answer_leaves_before_the_sync_of_the_frame_it_could_have_seen() {
    let (disk, open) = Slow::new(SimDisk::new(1).boot());
    let store = on(disk, settings()).unwrap();
    let link = link(&store);
    write(&link, 1, &text(1)).await.unwrap();

    let_syncs(&open, false);
    let writer = tokio::spawn({
        let link = link.clone();
        async move { write(&link, 2, &text(2)).await }
    });
    until("the frame is made", || store.status().position >= 2).await;
    // These see the row that is not on the disk yet: they wait for it too.
    let reader = tokio::spawn({
        let link = link.clone();
        async move { link.call(Look { key: 2 }).await }
    });
    let next = tokio::spawn({
        let link = link.clone();
        async move { write(&link, 3, &text(3)).await }
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(!writer.is_finished() && !reader.is_finished() && !next.is_finished());

    let_syncs(&open, true);
    writer.await.unwrap().unwrap();
    assert_eq!(reader.await.unwrap().unwrap(), Some(text(2)));
    next.await.unwrap().unwrap();
    check(&store);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_of_a_row_that_nobody_changes_does_not_wait_for_the_disk() {
    let (disk, open) = Slow::new(SimDisk::new(25).boot());
    let store = on(disk, settings()).unwrap();
    let link = link(&store);
    write(&link, 1, &text(1)).await.unwrap();
    let_syncs(&open, false);
    let writer = tokio::spawn({
        let link = link.clone();
        async move { write(&link, 2, &text(2)).await }
    });
    until("the frame is made", || store.status().position >= 2).await;
    let read = tokio::time::timeout(Duration::from_secs(10), link.call(Look { key: 1 })).await;
    let waits = !writer.is_finished();
    let_syncs(&open, true);
    let read = read.expect("it waited for the change of another row");
    assert_eq!(read.unwrap(), Some(text(1)));
    assert!(waits, "the change was answered before it was on the disk");
    writer.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calls_that_wait_for_one_sync_share_the_next_frame() {
    let (disk, open) = Slow::new(SimDisk::new(2).boot());
    let store = on(disk, settings()).unwrap();
    let link = link(&store);
    write(&link, 0, "first").await.unwrap();
    let before = store.status().position;
    let_syncs(&open, false);
    let calls: Vec<_> = (1..=200)
        .map(|key| {
            let link = link.clone();
            tokio::spawn(async move { write(&link, key, &text(key)).await })
        })
        .collect();
    until("all calls were decided", || {
        store
            .look(|state| state.app(1).unwrap().len::<Carry>())
            .unwrap()
            == 201
    })
    .await;
    let_syncs(&open, true);
    for call in calls {
        call.await.unwrap().unwrap();
    }
    let frames = store.status().position - before;
    assert!(
        frames <= 4,
        "{frames} frames for 200 calls that waited together"
    );
}

#[tokio::test]
async fn a_failed_sync_is_final_and_nothing_in_it_is_answered() {
    let sim = SimDisk::new(3);
    let store = on(sim.boot(), settings()).unwrap();
    let link_ = link(&store);
    write(&link_, 1, &text(1)).await.unwrap();
    let hash = check(&store);
    sim.set_faults(rustvello_celler_log::sim::Faults {
        sync_fails: 10_000,
        ..Default::default()
    });
    let error = write(&link_, 2, &text(2)).await.unwrap_err();
    assert!(
        error.to_string().contains("the store has stopped"),
        "{error}"
    );
    sim.set_faults(rustvello_celler_log::sim::Faults::default());
    // No second try: also not for a call that changes nothing.
    assert!(link_.call(Look { key: 1 }).await.is_err());
    assert!(matches!(store.status().lines[0], Line::Stopped { .. }));
    assert!(store.close().is_err());

    sim.crash();
    let store = on(sim.boot(), settings()).unwrap();
    // Nobody knows whether the frame reached the disk before it failed. It is
    // there whole or not at all.
    let now = check(&store);
    match link(&store).call(Look { key: 2 }).await.unwrap() {
        Some(there) => assert_eq!(there, text(2)),
        None => assert_eq!(now, hash),
    }
    let first = link(&store).call(Look { key: 1 }).await.unwrap();
    assert_eq!(first, Some(text(1)));
    write(&link(&store), 2, &text(2)).await.unwrap();
}

/// A few writes on a machine that stops after so many calls of its disk.
async fn stopped_after(calls: u64, seed: u64) {
    let sim = SimDisk::new(seed);
    let small = StoreSettings {
        log_file_bytes: 8 << 10,
        snapshot_log_bytes: 2 << 10,
        keep_hours: 0,
        ..settings()
    };
    sim.stop_after(calls);
    let mut answered = Vec::new();
    if let Ok(store) = on(sim.boot(), small.clone()) {
        let link = link(&store);
        for key in 0..60 {
            store.snapshot_soon();
            if write(&link, key % 20, &text(key)).await.is_err() {
                break;
            }
            answered.push(key);
        }
    }
    sim.crash();
    let store = on(sim.boot(), small).unwrap();
    check(&store);
    let link = link(&store);
    for (n, key) in answered.iter().enumerate() {
        if answered[n + 1..].iter().any(|later| later % 20 == key % 20) {
            continue;
        }
        let found = link.call(Look { key: key % 20 }).await.unwrap();
        // The call that was cut off may count too: it was never refused.
        let next = answered.len() as u32;
        assert!(
            found == Some(text(*key)) || (next % 20 == key % 20 && found == Some(text(next))),
            "key {key}: {found:?}"
        );
    }
    write(&link, 1_000, "it goes on").await.unwrap();
}

#[test]
fn a_stop_at_any_call_of_the_disk_loses_nothing_that_was_answered() {
    let stops: Vec<u64> = (0..400).collect();
    for seed in seeds::and_new([0]) {
        let (_, failed) = seeds::run(&stops, 1, |calls| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build();
            let work = stopped_after(calls, seed.wrapping_add(calls));
            runtime.unwrap().block_on(work);
            Ok(())
        });
        if let Some((calls, why)) = failed.first() {
            let why = format!("stopped after {calls} calls of the disk: {why}");
            panic!("{}", seeds::told(seed, &why));
        }
    }
}

/// Clocks that stand still until the test puts this time forward.
fn clocks_at(steady: &Arc<AtomicU64>) -> Clocks {
    let steady = Arc::clone(steady);
    Arc::new(move || Moment {
        steady: steady.load(Ordering::SeqCst),
        wall: 1_000_000_000_000 + steady.load(Ordering::SeqCst) as i64,
    })
}

#[tokio::test]
async fn a_start_alone_is_no_reason_for_a_snapshot() {
    const SECOND: u64 = 1_000_000;
    // The machine has run for months.
    let steady = Arc::new(AtomicU64::new(10_000_000 * SECOND));
    let sim = SimDisk::new(14);
    let start = || {
        let clocks = clocks_at(&steady);
        FolderStore::open_on(sim.boot(), &folder(), settings(), clocks).unwrap()
    };
    let first = start();
    write(&link(&first), 1, &text(1)).await.unwrap();
    first.close().unwrap();
    let store = start();
    write(&link(&store), 2, &text(2)).await.unwrap();
    // The first look, at the start, is over.
    store.look(|_| ()).unwrap();
    let page = || store.shared_state().status().clone();
    for _ in 0..3 {
        // Once a second it looks what is due, and then writes the page.
        store.shared_state().status().position = 0;
        steady.fetch_add(SECOND, Ordering::SeqCst);
        until("it looks what is due", || page().position > 0).await;
        assert!(page().log_since_snapshot > 0, "it has begun a snapshot");
        assert_eq!(page().snapshot.map(|snapshot| snapshot.end), None);
    }
    store.snapshot_soon();
    until("the snapshot that was asked for", || {
        store.status().snapshot.is_some()
    })
    .await;
}

#[tokio::test]
async fn a_replay_gives_the_live_state_with_and_without_a_snapshot() {
    let sim = SimDisk::new(5);
    let mut live = None;
    for round in 0..4 {
        let store = on(sim.boot(), settings()).unwrap();
        if let Some(hash) = live {
            assert_eq!(check(&store), hash, "round {round}");
        }
        let link = link(&store);
        for key in 0..50 {
            write(&link, key + round * 10, &text(key)).await.unwrap();
        }
        link.call(Drop { key: round }).await.unwrap();
        if round % 2 == 1 {
            store.snapshot_soon();
            until("the snapshot is proven", || {
                store
                    .status()
                    .snapshot
                    .is_some_and(|s| s.end >= store.status().accepted)
            })
            .await;
            write(&link, 7, "after the snapshot").await.unwrap();
        }
        live = Some(check(&store));
        store.close().unwrap();
        // Other calls after the end are refused, not lost in silence.
        assert!(write(&link, 1, "too late").await.is_err());
    }
}

#[tokio::test]
async fn a_folder_has_one_process_and_one_store_within_it() {
    let folder = tempfile::TempDir::new().unwrap();
    let first = FolderStore::shared(folder.path(), settings()).unwrap();
    let again = FolderStore::shared(folder.path(), settings()).unwrap();
    assert!(Arc::ptr_eq(&first, &again));
    let second = FolderStore::open(folder.path(), settings());
    let error = second
        .err()
        .expect("a second opening of the folder")
        .to_string();
    assert!(error.contains("is in use by another process"), "{error}");
    write(&link(&first), 1, &text(1)).await.unwrap();
    let id = first.store_id();
    drop((first, again));
    let later = FolderStore::shared(folder.path(), settings()).unwrap();
    assert_eq!(later.store_id(), id);
    let found = link(&later).call(Look { key: 1 }).await.unwrap();
    assert_eq!(found, Some(text(1)));
}

#[tokio::test]
async fn old_log_files_go_only_behind_a_proven_snapshot_and_without_live_texts() {
    let sim = SimDisk::new(6);
    let small = StoreSettings {
        log_file_bytes: 16 << 10,
        keep_hours: 0,
        ..settings()
    };
    let store = on(sim.boot(), small.clone()).unwrap();
    let link_ = link(&store);
    write(&link_, 0, &text(0)).await.unwrap();
    for turn in 0..200 {
        write(&link_, 1 + turn % 5, &text(turn)).await.unwrap();
    }
    let files = store.store_files();
    let logs = files.reader().log_files().len();
    assert!(logs > 3, "{logs} log files");
    let snapshot = || {
        let before = store.status().snapshot.map_or(0, |snapshot| snapshot.end);
        store.snapshot_soon();
        let store = Arc::clone(&store);
        async move {
            until("a newer snapshot", || {
                store.status().snapshot.is_some_and(|s| s.end > before)
            })
            .await;
        }
    };
    snapshot().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        files.reader().first(),
        1,
        "the text of key 0 lies in the first file"
    );
    assert_eq!(link_.call(Look { key: 0 }).await.unwrap(), Some(text(0)));

    // The indexes count in blocks of 1,024 positions: leave the first block.
    for turn in 0..1_100 {
        write(&link_, 1 + turn % 5, &text(turn)).await.unwrap();
    }
    write(&link_, 0, &text(9)).await.unwrap();
    snapshot().await;
    until("the old log files are gone", || files.reader().first() > 1).await;
    let hash = check(&store);
    store.close().unwrap();
    let store = on(sim.boot(), small).unwrap();
    assert_eq!(check(&store), hash);
    let found = link(&store).call(Look { key: 0 }).await.unwrap();
    assert_eq!(found, Some(text(9)));
}

#[tokio::test]
async fn over_a_budget_submits_are_refused_and_everything_else_goes_on() {
    let sim = SimDisk::new(7);
    let tight = StoreSettings {
        memory_bytes: 1_000,
        ..settings()
    };
    let store = on(sim.boot(), tight).unwrap();
    let link = link(&store);
    let bring = |key| {
        link.call(Bring {
            key,
            text: text(key),
        })
    };
    bring(0).await.unwrap();
    for key in 1..20 {
        write(&link, key, &text(key)).await.unwrap();
    }
    until("the memory was counted", || {
        store.status().memory_bytes > 1_000
    })
    .await;
    let error = bring(30).await.unwrap_err();
    assert!(error.to_string().contains("STORE FULL (memory)"), "{error}");
    assert_eq!(store.status().lines, [Line::StoreFullMemory]);
    write(&link, 30, "a finish is taken").await.unwrap();
}

#[tokio::test]
async fn without_room_on_the_disk_answers_wait_and_nothing_is_lost() {
    let sim = SimDisk::new(8);
    let store = on(sim.boot(), settings()).unwrap();
    let link = link(&store);
    write(&link, 0, &text(0)).await.unwrap();
    sim.set_room(100 << 10);
    let writer = tokio::spawn({
        let link = link.clone();
        async move {
            for key in 1..600 {
                write(&link, key, &text(key)).await.unwrap();
            }
        }
    });
    until("the disk is full", || {
        store.status().lines.contains(&Line::StoreFullDisk)
    })
    .await;
    assert!(!writer.is_finished());
    sim.set_room(1 << 40);
    writer.await.unwrap();
    assert_eq!(link.call(Look { key: 599 }).await.unwrap(), Some(text(599)));
    check(&store);
}

#[tokio::test]
async fn a_call_that_fails_twice_is_set_aside_and_leaves_nothing() {
    let sim = SimDisk::new(9);
    let store = on(sim.boot(), settings()).unwrap();
    let link = link(&store);
    write(&link, 1, &text(1)).await.unwrap();
    for _ in 0..2 {
        let error = link.call(Fall { key: 1 }).await.unwrap_err();
        assert!(matches!(error, RustvelloError::Internal { .. }), "{error}");
    }
    let error = link.call(Fall { key: 1 }).await.unwrap_err();
    assert!(error.to_string().contains("SET ASIDE"), "{error}");
    assert_eq!(link.call(Look { key: 1 }).await.unwrap(), Some(text(1)));
    // Another call of the same kind is not touched by it.
    let other = link.call(Fall { key: 2 }).await.unwrap_err();
    assert!(matches!(other, RustvelloError::Internal { .. }), "{other}");
    assert_eq!(store.status().lines, [Line::SetAside { calls: 1 }]);
    check(&store);
}

#[tokio::test]
async fn a_call_that_stops_the_process_runs_alone_three_times_and_is_then_refused() {
    const KEY: u32 = 71;
    let sim = SimDisk::new(10);
    let runs = Arc::new(AtomicU64::new(0));
    TAKEN_DOWN
        .lock()
        .unwrap()
        .push((KEY, sim.clone(), Arc::clone(&runs)));
    for died in 1..=4 {
        if died == 3 {
            // As on another keeper, which knows only the log.
            sim.boot().remove(&folder().join("running")).unwrap();
        }
        let store = on(sim.boot(), settings()).unwrap();
        let link = link(&store);
        write(&link, died, &text(died)).await.unwrap();
        assert!(link.call(TakeDown { key: KEY }).await.is_err());
        assert_eq!(runs.load(Ordering::SeqCst), u64::from(died));
    }
    let store = on(sim.boot(), settings()).unwrap();
    let link = link(&store);
    let error = link.call(TakeDown { key: KEY }).await.unwrap_err();
    assert!(error.to_string().contains("SET ASIDE"), "{error}");
    assert_eq!(
        runs.load(Ordering::SeqCst),
        4,
        "it did not run a fifth time"
    );
    for key in 1..=4 {
        assert_eq!(link.call(Look { key }).await.unwrap(), Some(text(key)));
    }
}

#[tokio::test]
async fn a_pause_of_the_store_moves_its_time_by_one_small_step() {
    let steady = Arc::new(AtomicU64::new(0));
    let wall = Arc::new(AtomicI64::new(1_000_000_000_000));
    let clocks: Clocks = {
        let (steady, wall) = (Arc::clone(&steady), Arc::clone(&wall));
        Arc::new(move || Moment {
            steady: steady.load(Ordering::SeqCst),
            wall: wall.load(Ordering::SeqCst),
        })
    };
    let pass = |seconds: u64| {
        steady.fetch_add(seconds * 1_000_000, Ordering::SeqCst);
        wall.fetch_add(seconds as i64 * 1_000_000, Ordering::SeqCst);
    };
    let store =
        FolderStore::open_on(SimDisk::new(11).boot(), &folder(), settings(), clocks).unwrap();
    let link = link(&store);
    let (wall_before, store_before) = link.call(Times {}).await.unwrap();
    pass(3_600);
    write(&link, 1, "after the pause").await.unwrap();
    let (wall_after, store_after) = link.call(Times {}).await.unwrap();
    assert_eq!(wall_after - wall_before, 3_600 * 1_000_000);
    assert_eq!(store_after - store_before, super::clock::STEP);
    // The machine's clock goes back: the store's time never does, and the page says so.
    wall.fetch_sub(60_000_000, Ordering::SeqCst);
    pass(1);
    let (wall_later, _) = link.call(Times {}).await.unwrap();
    assert!((0..=500_000).contains(&(wall_later - wall_after)));
    assert!(matches!(store.status().lines[..], [Line::ClockOff { .. }]));
}

#[tokio::test]
async fn a_payload_file_is_there_when_its_answer_says_so() {
    let sim = SimDisk::new(12);
    let store = on(sim.boot(), settings()).unwrap();
    let link_ = link(&store);
    let bytes = bytes::Bytes::from(vec![7_u8; 300_000]);
    link_.put_blob("0a1b", bytes.clone()).await.unwrap();
    // Putting it again is fine.
    link_.put_blob("0a1b", bytes.clone()).await.unwrap();
    sim.crash();
    let store = on(sim.boot(), settings()).unwrap();
    assert_eq!(link(&store).blob("0a1b").await.unwrap(), Some(bytes));
    assert_eq!(link(&store).blob("ffff").await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_payload_file_stays_until_the_frame_that_took_its_last_name_is_accepted() {
    let (disk, open) = Slow::new(SimDisk::new(13).boot());
    let store = on(disk, settings()).unwrap();
    let apps = ["one", "two"].map(|app| Link::here(Arc::<FolderStore>::clone(&store), app));
    let file = format!("{:064x}", 77);
    let bytes = bytes::Bytes::from(vec![7_u8; 3_000]);
    apps[0].put_blob(&file, bytes.clone()).await.unwrap();
    let meta = PayloadRef {
        digest: "ab".repeat(32),
        size: 3_000,
        stored_size: 3_000,
        codec: Codec::None,
    };
    for app in &apps {
        let (meta, file) = (meta.clone(), file.clone());
        assert!(app.call(NamePayload { meta, file }).await.unwrap());
    }
    let left = || {
        store
            .look(|state| state.apps().map(App::len::<Stored>).sum::<usize>())
            .unwrap()
    };
    assert_eq!(left(), 2);
    let before = store.status().position;

    // The first purge is on its way, the second waits for the next frame.
    let_syncs(&open, false);
    let purge = |app: usize| {
        let link = apps[app].clone();
        tokio::spawn(async move { link.call(PurgePayloads {}).await })
    };
    let first = purge(0);
    until("the first frame is made", || {
        store.status().position > before
    })
    .await;
    let second = purge(1);
    until("no row is left in memory", || left() == 0).await;

    let_one_sync(&open);
    first.await.unwrap().unwrap();
    until("the second frame is made", || {
        store.status().position > before + 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(!second.is_finished());
    // A stop now may bring back the second row: it has to find its file.
    assert_eq!(apps[1].blob(&file).await.unwrap(), Some(bytes));

    let_syncs(&open, true);
    second.await.unwrap().unwrap();
    let begin = Instant::now();
    while apps[1].blob(&file).await.unwrap().is_some() {
        assert!(
            begin.elapsed() < Duration::from_secs(10),
            "the file never goes"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    check(&store);
}

#[tokio::test]
async fn a_snapshot_that_found_no_room_is_made_later_and_its_trouble_goes_away() {
    let steady = Arc::new(AtomicU64::new(0));
    let sim = SimDisk::new(25);
    let clocks = clocks_at(&steady);
    let store = FolderStore::open_on(sim.boot(), &folder(), settings(), clocks).unwrap();
    write(&link(&store), 1, &text(1)).await.unwrap();
    sim.set_room(0);
    store.snapshot_soon();
    until("the snapshot found no room", || {
        store.status().trouble.is_some()
    })
    .await;
    assert!(store.status().snapshot.is_none());
    sim.set_room(1 << 40);
    until("it is made", || {
        steady.fetch_add(10_000_000, Ordering::SeqCst);
        store.status().snapshot.is_some()
    })
    .await;
    until("nothing is wrong any more", || {
        store.status().trouble.is_none()
    })
    .await;
}

#[tokio::test]
async fn nobody_waits_for_room_in_a_store_that_has_stopped() {
    let store = on(SimDisk::new(21).boot(), settings()).unwrap();
    // These wait when the state thread ends, and nobody takes them.
    store
        .shared_state()
        .calls
        .fetch_add(WAITING, Ordering::SeqCst);
    store.look::<()>(|_| panic!("a bug")).unwrap_err();
    until("it has stopped", || !store.healthy()).await;
    let room = tokio::time::timeout(Duration::from_secs(5), store.room()).await;
    assert!(room.is_ok(), "the connection waits for ever");
}

#[tokio::test]
async fn a_panic_of_the_log_thread_leaves_nobody_waiting() {
    let store = on(SimDisk::new(22).boot(), settings()).unwrap();
    // The call is in a frame on its way when the thread ends.
    store.back().folder(Box::new(|_| {
        std::thread::sleep(Duration::from_millis(100));
        panic!("a bug");
    }));
    write(&link(&store), 1, "never").await.unwrap_err();
    let (done, closed) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = done.send(store.close());
    });
    let closed = closed
        .recv_timeout(Duration::from_secs(5))
        .expect("it closes");
    assert!(closed.is_err(), "it says that it had stopped before");
}

#[tokio::test]
async fn a_store_that_has_stopped_is_opened_again_although_somebody_holds_it() {
    let folder = tempfile::TempDir::new().unwrap();
    let first = FolderStore::shared(folder.path(), settings()).unwrap();
    write(&link(&first), 1, "it stays").await.unwrap();
    first.look::<()>(|_| panic!("a bug")).unwrap_err();
    until("it has stopped", || !first.healthy()).await;
    let begin = Instant::now();
    let second = FolderStore::shared(folder.path(), settings()).unwrap();
    assert!(
        begin.elapsed() < Duration::from_secs(5),
        "{:?}",
        begin.elapsed()
    );
    let there = link(&second).call(Look { key: 1 }).await.unwrap();
    assert_eq!(there.as_deref(), Some("it stays"));
}

#[tokio::test]
async fn a_repeat_of_an_accepted_submit_gets_its_answer_from_a_full_store() {
    let tight = StoreSettings {
        memory_bytes: 1_000,
        ..settings()
    };
    let store = on(SimDisk::new(23).boot(), tight).unwrap();
    let bring = |no: u64| {
        let id = RequestId {
            client: 7,
            no,
            open: 0,
        };
        let call = Bring {
            key: no as u32,
            text: "once".into(),
        };
        let call = to_wire(&call).unwrap();
        let (job, answer) = Entry::of::<Bring>()
            .start(Some("app".into()), Some(id), None, None, &call)
            .unwrap();
        store.submit(job);
        async move {
            match answer.await.unwrap()? {
                Reply::Now(answer) => from_wire::<u64>(&answer),
                Reply::Ready(_) | Reply::Later(_) | Reply::OnMemory(_) => {
                    panic!("it changes something")
                }
            }
        }
    };
    let first = bring(0).await.unwrap();
    for key in 10..30 {
        write(&link(&store), key, &text(key)).await.unwrap();
    }
    until("the memory was counted", || {
        store.status().memory_bytes > 1_000
    })
    .await;
    let error = bring(1).await.unwrap_err();
    assert!(error.to_string().contains("STORE FULL (memory)"), "{error}");
    assert_eq!(bring(0).await.unwrap(), first);
}

#[tokio::test]
async fn a_payload_over_the_budget_of_the_disk_is_refused() {
    let tight = StoreSettings {
        disk_bytes: 1 << 20,
        ..settings()
    };
    let store = on(SimDisk::new(24).boot(), tight).unwrap();
    let link = link(&store);
    let bytes = |size: usize| bytes::Bytes::from(vec![7_u8; size]);
    let error = link
        .put_blob(&"0a".repeat(32), bytes(2 << 20))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("STORE FULL (disk)"), "{error}");
    link.put_blob(&"0b".repeat(32), bytes(10_000))
        .await
        .unwrap();
}

mod page;
mod state;
