//! A copy that gets files from a real keeper, on a machine that stops in the middle of
//! any of its disk calls.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use rustvello_celler_log::folder::Kind as FileKind;
use rustvello_celler_log::sim::SimDisk;
use rustvello_celler_log::{seeds, Folder, Options};
use rustvello_core::error::{RustvelloError, RustvelloResult};

use super::copy::{copy_store, get_files, look_at_folder, CopyProgress, Direct};
use super::decider::Back;
use super::files::StoreFiles;
use super::group_tests::{note, short, Group, PATIENCE};
use super::settings::StoreSettings;
use crate::keeper::hex;
use crate::net::conn::Conn;
use crate::net::wire::{Ask, Tell, Who};
use crate::net::{ClientSettings, FileInfo, Secret};

const LOG_FILE: u64 = 4 << 10;
const FILES: usize = 4;
/// No copy makes so many calls of its disk.
const NEVER: u64 = 1 << 40;

async fn another_keeper() -> (Group, Arc<Conn>, Vec<FileInfo>) {
    keeper_with(FILES).await
}

async fn connect(group: &Group) -> Arc<Conn> {
    let who = Who::Keeper {
        id: [9; 16],
        address: String::new(),
        reads: crate::rows::FORMAT,
    };
    let address = group.keeper(0).address();
    let secret = Secret::none();
    let conn = Conn::open(address, &secret, who, PATIENCE, PATIENCE);
    conn.await.ok().unwrap()
}

/// A keeper with a proven snapshot, a connection to it, and its payload files.
async fn keeper_with(payloads: usize) -> (Group, Arc<Conn>, Vec<FileInfo>) {
    let store = StoreSettings {
        nightly_hour: None,
        log_file_bytes: LOG_FILE,
        snapshot_log_bytes: LOG_FILE,
        ..StoreSettings::default()
    };
    let group = Group::with(1, store).await;
    let link = group.link(ClientSettings::default()).await;
    for n in 1..=payloads {
        let bytes = Bytes::from(vec![n as u8; 1_000 * n]);
        let name = hex(&crate::net::secret::sha256(&[&bytes]));
        link.put_blob(&name, bytes).await.unwrap();
    }
    let (begin, mut n) = (Instant::now(), 0);
    while group.keeper(0).status().store.log_since_snapshot < LOG_FILE {
        note(&link, n, short(n)).await;
        n += 1;
        assert!(begin.elapsed() < PATIENCE, "no snapshot is due after {n}");
    }
    let made = |group: &Group| group.keeper(0).status().store.snapshot;
    group.until("the snapshot is proven", made).await;
    // A few frames that it does not have.
    for n in n..n + 10 {
        note(&link, n, short(n)).await;
    }
    let conn = connect(&group).await;
    let mut files = look_at_folder(&conn).await.unwrap().files;
    files.retain(|file| FileKind::from(file.kind) == FileKind::Payload);
    assert_eq!(files.len(), payloads);
    (group, conn, files)
}

/// Fails if a copy that lacks nothing waits for an answer until its patience ends.
#[tokio::test]
async fn a_copy_that_has_the_whole_log_hears_so() {
    let (group, conn, _) = another_keeper().await;
    let after = group.keeper(0).status().store.accepted;
    let ask = |no| Ask::GetLog { no, after };
    let mut question = conn.ask(ask, Bytes::new()).await.unwrap();
    let answer = tokio::time::timeout(PATIENCE / 2, question.next()).await;
    let (tell, piece) = answer.unwrap().unwrap();
    assert!(matches!(tell, Tell::Piece { last: true, .. }), "{tell:?}");
    assert!(piece.is_empty());
}

fn open(disk: &SimDisk) -> Folder {
    let options = Options {
        log_file_bytes: LOG_FILE,
    };
    let (folder, opened) = Folder::open(disk.boot(), Path::new("/store"), options).unwrap();
    assert_eq!(opened.damage, vec![]);
    folder
}

/// What the next start finds. All that the list names is there, byte by byte.
fn after_a_power_cut(disk: &SimDisk) -> Folder {
    disk.crash();
    let folder = open(disk);
    let reader = folder.reader();
    let mut after = None;
    while let Some(read) = reader.scrub(after).unwrap() {
        assert_eq!(read.damage, None, "{}", read.file);
        after = Some(read.file);
    }
    for frame in reader.frames(reader.first()) {
        frame.unwrap();
    }
    folder
}

/// How many of these files the folder has.
fn count(folder: &Folder, files: &[FileInfo]) -> usize {
    let reader = folder.reader();
    let there = files.iter().filter_map(|file| {
        let named = reader.file(file.kind.into(), &file.name).unwrap()?;
        assert_eq!((named.size, named.hash), (file.size, file.hash));
        Some(named)
    });
    there.count()
}

/// Copy the whole store on a machine that stops after so many calls. When the copy says
/// that it is done, its keeper counts on it from then on. The answer: whether it stopped.
async fn copy_and_stop(from: &Arc<Conn>, files: &[FileInfo], calls: u64, seed: u64) -> bool {
    println!("stops after {calls} calls of the disk, seed {seed}");
    let disk = SimDisk::new(seed);
    let folder = open(&disk);
    disk.stop_after(calls);
    let progress = Arc::<CopyProgress>::default();
    let copied = copy_store(async || Ok(Arc::clone(from)), folder, &progress).await;
    let stopped = disk.has_stopped();
    if let Err(error) = copied {
        assert!(stopped, "{error}");
        return true;
    }
    // Those of the others are the files of the store and its snapshot.
    let told = progress.to_string();
    let (come, of) = told.split_once(" of ").unwrap();
    assert!(of.starts_with(&format!("{come} files")), "{told}");
    let folder = after_a_power_cut(&disk);
    assert_eq!(count(&folder, files), FILES);
    let named = folder.files();
    let mut snapshots = named.iter().filter(|file| file.kind == FileKind::Snapshot);
    assert!(snapshots.any(|file| file.proven));
    assert!(folder.end().position > 0);
    assert_eq!(folder.facts().accepted, folder.end().position);
    stopped
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_says_it_is_whole_is_whole_after_a_power_cut() {
    let (_group, conn, files) = another_keeper().await;
    let mut calls = 0;
    while copy_and_stop(&conn, &files, calls, calls).await {
        calls += 1;
    }
    assert!(calls > 3 * FILES as u64, "only {calls} calls were tried");
    for seed in seeds::and_new(0..20) {
        assert!(!copy_and_stop(&conn, &files, NEVER, seed).await);
    }
}

/// Fails if a copy begins anew when its connection breaks, also when the other keeper does
/// not answer for a moment after that, or if it does not say why it broke.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_goes_on_with_another_connection_and_the_files_that_it_lacks() {
    // More than are on their way at the same time: some have come when it breaks.
    const MANY: usize = 50;
    let (group, _, files) = keeper_with(MANY).await;
    // The folder, the snapshot and the log are three questions.
    for (breaks, tries) in [(3 + 40, 4), (3, 1)] {
        let disk = SimDisk::new(0);
        let progress = Arc::<CopyProgress>::default();
        let connects = AtomicU64::new(0);
        let from = async || {
            let before = connects.fetch_add(1, Ordering::Relaxed);
            if (1..=2).contains(&before) {
                return Err(RustvelloError::connection_err("it starts again"));
            }
            let conn = connect(&group).await;
            if before == 0 {
                conn.break_after(breaks);
            }
            Ok(conn)
        };
        let copied = copy_store(from, open(&disk), &progress).await;
        assert_eq!(connects.load(Ordering::Relaxed), tries);
        if breaks > 3 {
            copied.unwrap();
            assert_eq!(count(&after_a_power_cut(&disk), &files), MANY);
            let told = progress.to_string();
            let all = format!("{0} of {0} files", MANY + 1);
            assert!(told.starts_with(&all), "{told}");
        } else {
            // It brought no file: then a new try is the work of who asked for the copy.
            let error = copied.unwrap_err().to_string();
            assert!(error.ends_with(": it was closed"), "{error}");
        }
    }
}

async fn fetch(from: &Arc<Conn>, into: Folder, wanted: &[FileInfo]) -> RustvelloResult<()> {
    let files = Arc::new(StoreFiles::new(into.reader(), 0));
    let back: Arc<dyn Back> = Arc::new(Direct(Mutex::new(into)));
    get_files(from, &back, &files, wanted.to_vec()).await
}

/// A copy on the list gets files that it lacks. It keeps its folder after a stop: each
/// file is there whole or not at all, and the next try brings the others.
#[tokio::test(flavor = "multi_thread")]
async fn files_on_their_way_to_a_copy_that_stops_are_whole_or_come_again() {
    let (_group, conn, files) = another_keeper().await;
    for calls in 0..NEVER {
        println!("stops after {calls} calls of the disk");
        let disk = SimDisk::new(calls);
        let folder = open(&disk);
        disk.stop_after(calls);
        let fetched = fetch(&conn, folder, &files).await;
        let stopped = disk.has_stopped();
        let folder = after_a_power_cut(&disk);
        match fetched {
            Ok(()) => assert_eq!(count(&folder, &files), FILES),
            Err(error) => assert!(stopped, "{error}"),
        }
        fetch(&conn, folder, &files).await.unwrap();
        assert_eq!(count(&after_a_power_cut(&disk), &files), FILES);
        if !stopped {
            assert!(calls > 3 * FILES as u64, "only {calls} calls were tried");
            return;
        }
    }
}
