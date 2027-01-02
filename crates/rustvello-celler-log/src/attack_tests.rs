//! Tests by somebody who did not write the crate and tried to break it.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::disk::{Disk, DiskFile, DiskLock};
use crate::error::{LogError, LogResult};
use crate::folder::{Facts, Folder, Kind, Opened, Options, Reader};
use crate::folder_tests::{
    add, add_synced, at, frame_after, home, is_damage, open, open_with, put_file, random_call,
    read_all, slot_of, Model, MIB, SMALL,
};
use crate::frame::{u64_at, End, Frame};
use crate::log::{log_name, Slot};
use crate::seeds;
use crate::sim::{Faults, Random, SimDisk};
use crate::table::{Table, TableWriter};

const COPIES: [&str; 2] = ["list.a", "list.b"];

/// What a call asks of the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    Create,
    Open,
    Read,
    Write,
    Sync,
    Rename,
    Remove,
    SyncDir,
}

type Hand = Arc<dyn Fn(Call, &Path) -> LogResult<()> + Send + Sync>;

/// The simulated disk with a hand in its calls: it acts before one, or refuses it.
struct Handled {
    disk: Arc<dyn Disk>,
    hand: Hand,
    /// Reads past the cache come from the cache, as macOS may do it.
    cached: bool,
}

struct HandledFile {
    file: Arc<dyn DiskFile>,
    path: PathBuf,
    hand: Hand,
    cached: bool,
}

fn handled(
    disk: &SimDisk,
    hand: impl Fn(Call, &Path) -> LogResult<()> + Send + Sync + 'static,
) -> Arc<dyn Disk> {
    Arc::new(Handled {
        disk: disk.boot(),
        hand: Arc::new(hand),
        cached: false,
    })
}

fn refuse(path: &Path) -> LogResult<()> {
    Err(LogError::disk(path.display().to_string(), "not permitted"))
}

impl Handled {
    fn file(&self, path: &Path, file: Arc<dyn DiskFile>) -> Arc<dyn DiskFile> {
        Arc::new(HandledFile {
            file,
            path: path.to_path_buf(),
            hand: Arc::clone(&self.hand),
            cached: self.cached,
        })
    }
}

impl DiskFile for HandledFile {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> LogResult<()> {
        (self.hand)(Call::Write, &self.path)?;
        self.file.write_at(offset, bytes)
    }
    fn read_at(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        (self.hand)(Call::Read, &self.path)?;
        self.file.read_at(offset, into)
    }
    fn read_at_uncached(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        (self.hand)(Call::Read, &self.path)?;
        if self.cached {
            return self.file.read_at(offset, into);
        }
        self.file.read_at_uncached(offset, into)
    }
    fn sync(&self) -> LogResult<()> {
        (self.hand)(Call::Sync, &self.path)?;
        self.file.sync()
    }
    fn len(&self) -> LogResult<u64> {
        self.file.len()
    }
}

impl Disk for Handled {
    fn create_dir_all(&self, path: &Path) -> LogResult<()> {
        self.disk.create_dir_all(path)
    }
    fn lock(&self, path: &Path) -> LogResult<Box<dyn DiskLock>> {
        self.disk.lock(path)
    }
    fn create(&self, path: &Path, size: u64) -> LogResult<Arc<dyn DiskFile>> {
        (self.hand)(Call::Create, path)?;
        Ok(self.file(path, self.disk.create(path, size)?))
    }
    fn open(&self, path: &Path) -> LogResult<Arc<dyn DiskFile>> {
        (self.hand)(Call::Open, path)?;
        Ok(self.file(path, self.disk.open(path)?))
    }
    fn exists(&self, path: &Path) -> LogResult<bool> {
        self.disk.exists(path)
    }
    fn list(&self, path: &Path) -> LogResult<Vec<PathBuf>> {
        self.disk.list(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> LogResult<()> {
        (self.hand)(Call::Rename, from)?;
        self.disk.rename(from, to)
    }
    fn remove(&self, path: &Path) -> LogResult<()> {
        (self.hand)(Call::Remove, path)?;
        self.disk.remove(path)
    }
    fn sync_dir(&self, path: &Path) -> LogResult<()> {
        (self.hand)(Call::SyncDir, path)?;
        self.disk.sync_dir(path)
    }
    fn free(&self, path: &Path) -> LogResult<u64> {
        self.disk.free(path)
    }
}

/// Puts other bytes under a name, safe on the disk.
fn overwrite(disk: &SimDisk, name: &str, bytes: &[u8]) {
    let process = disk.boot();
    if process.exists(&at(name)).unwrap() {
        process.remove(&at(name)).unwrap();
    }
    let file = process.create(&at(name), 0).unwrap();
    file.write_at(0, bytes).unwrap();
    file.sync().unwrap();
    process.sync_dir(&home()).unwrap();
}

fn facts(epoch: u64, accepted: u64) -> Facts {
    Facts {
        epoch,
        accepted,
        ..Facts::default()
    }
}

/// Every frame can be read, or the start said that it is lost.
fn nothing_is_hidden(folder: &Folder, opened: &Opened, frames: &[Frame], context: &str) {
    let reader = folder.reader();
    let told = |position| opened.damage.iter().any(|(_, first)| *first <= position);
    for frame in frames {
        let position = frame.head.position;
        match reader.frame(position) {
            Ok(Some(found)) => assert_eq!(&found, frame, "{context}: another frame {position}"),
            Ok(None) | Err(LogError::Damage { .. }) => assert!(
                told(position),
                "{context}: frame {position} is lost and nobody said so, {opened:?}"
            ),
            Err(e) => panic!("{context}: {e}"),
        }
    }
    // Below the end that was promised the log takes no other frame.
    let promised = frames.last().map_or(0, |f| f.head.position);
    if folder.end().position < promised {
        let end = folder.end().position;
        assert!(
            opened.damage.iter().any(|(_, first)| *first == end + 1),
            "{context}: the log goes on after {end} as if nothing came later, {opened:?}"
        );
    }
}

// ---- one fault at rest ----

#[test]
fn every_flipped_bit_of_a_log_is_told_and_costs_one_frame_and_not_the_start() {
    for closed in [false, true] {
        let make = || {
            let disk = SimDisk::new(1);
            let (mut folder, _) = open(&disk);
            let frames = add_synced(&mut folder, 3, 30);
            if closed {
                add_synced(&mut folder, 1, 3500);
                assert_eq!(folder.log_files().len(), 2);
            }
            drop(folder);
            disk.kill();
            (disk, frames)
        };
        let used = {
            let (_, frames) = make();
            slot_of(3, &frames[0]) + 64
        };
        for byte in 0..used {
            let context = format!("closed: {closed}, byte {byte}");
            let (disk, frames) = make();
            assert!(disk.flip_bit(&at(&log_name(1)), byte, byte as u8 % 8));
            let (folder, opened) =
                open_with(&disk, SMALL).unwrap_or_else(|e| panic!("{context}: {e}"));
            nothing_is_hidden(&folder, &opened, &frames, &context);
            let reader = folder.reader();
            let whole = (1..=3).filter(|&n| reader.frame(n).is_ok()).count();
            assert!(whole >= 2, "{context}: {whole} frames are left");
        }
    }
}

#[test]
fn every_flipped_bit_in_one_copy_of_the_list_is_mended_from_the_other() {
    let make = || {
        let disk = SimDisk::new(1);
        let (mut folder, _) = open(&disk);
        let frames = add_synced(&mut folder, 2, 30);
        folder.set_facts(facts(7, 2)).unwrap();
        drop(folder);
        (disk, frames)
    };
    let used = {
        let bytes = make().0.on_disk(&at("list.a")).unwrap();
        bytes.iter().rposition(|&b| b != 0).unwrap() as u64
    };
    for name in COPIES {
        for byte in 0..used + 40 {
            let (disk, frames) = make();
            assert!(disk.flip_bit(&at(name), byte, byte as u8 % 8));
            let (folder, opened) =
                open_with(&disk, SMALL).unwrap_or_else(|e| panic!("{name}, byte {byte}: {e}"));
            assert_eq!(opened, Opened::default());
            assert_eq!(folder.facts(), &facts(7, 2), "{name}, byte {byte}");
            assert_eq!(read_all(&folder.reader()), frames);
        }
    }
}

#[test]
fn a_copy_of_the_list_that_cannot_be_read_is_mended_from_the_other() {
    for name in COPIES {
        let disk = SimDisk::new(1);
        let (mut folder, _) = open(&disk);
        let frames = add_synced(&mut folder, 2, 30);
        folder.set_facts(facts(7, 2)).unwrap();
        disk.fail_next_read(&at(name));
        let (reader, _) = Reader::open(disk.boot(), &home())
            .unwrap_or_else(|e| panic!("a reader without {name}: {e}"));
        assert_eq!(read_all(&reader), frames);
        drop(folder);
        disk.fail_next_read(&at(name));
        let (folder, _) = open_with(&disk, SMALL).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(folder.facts(), &facts(7, 2));
        drop(folder);
        // Both are new now: either may break.
        disk.fail_next_read(&at("list.a"));
        assert_eq!(open(&disk).0.facts(), &facts(7, 2));
    }
    let disk = SimDisk::new(1);
    drop(open(&disk));
    disk.fail_next_read(&at("list.a"));
    disk.fail_next_read(&at("list.b"));
    assert!(open_with(&disk, SMALL).is_err());
}

#[test]
fn a_reader_without_the_lock_does_not_believe_two_damaged_lists() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let first = disk.on_disk(&at("list.a")).unwrap();
    let line = first.iter().rposition(|&b| b != 0).unwrap() as u64 + 1;
    for epoch in 1..5 {
        folder.set_facts(facts(epoch, 0)).unwrap();
    }
    drop(folder);
    assert!(disk.flip_bit(&at("list.a"), line + 20, 0));
    assert!(disk.flip_bit(&at("list.b"), line + 60, 0));
    assert!(is_damage(&open_with(&disk, SMALL)));
    assert!(is_damage(&Reader::open(disk.boot(), &home())));
}

#[test]
fn a_log_file_that_lost_its_end_is_told() {
    let name = log_name(1);
    let make = || {
        let disk = SimDisk::new(1);
        let (mut folder, _) = open(&disk);
        let frames = add_synced(&mut folder, 4, 100);
        drop(folder);
        disk.kill();
        let bytes = disk.on_disk(&at(&name)).unwrap();
        (disk, frames, bytes)
    };
    let used = slot_of(4, &make().1[0]) as usize + 64;
    for length in (0..used).step_by(32).chain([used, 4095]) {
        let context = format!("cut to {length} bytes");
        let (disk, frames, bytes) = make();
        overwrite(&disk, &name, &bytes[..length]);
        for _ in 0..2 {
            let (mut folder, opened) = open(&disk);
            assert!(!opened.damage.is_empty(), "{context}");
            nothing_is_hidden(&folder, &opened, &frames, &context);
            let next = frame_after(folder.end(), b"");
            assert!(is_damage(&folder.append(&next)), "{context}: it goes on");
        }
        let (reader, opened) = Reader::open(disk.boot(), &home()).unwrap();
        assert!(!opened.damage.is_empty(), "{context}, reader");
        // Given up in so many words, it goes on.
        let (mut folder, _) = open(&disk);
        assert_eq!(reader.end(), folder.end());
        folder.set_aside_after(folder.end().position).unwrap();
        add_synced(&mut folder, 1, 10);
    }
}

#[test]
fn accepted_frames_that_the_disk_forgot_are_told() {
    // Zeros from frame `from` on; frame 2 may be damaged on top of that.
    for (from, damaged) in [(1, false), (3, false), (4, false), (4, true)] {
        let context = format!("zeros from frame {from} on, frame 2 damaged: {damaged}");
        let disk = SimDisk::new(1);
        let (mut folder, _) = open(&disk);
        let frames = add_synced(&mut folder, 5, 100);
        folder.set_facts(facts(1, 5)).unwrap();
        drop(folder);
        disk.kill();
        let place = slot_of(from - 1, &frames[0]);
        assert!(disk.damage(&at(&log_name(1)), place, |_| 0, 4096 - place as usize));
        if damaged {
            assert!(disk.flip_bit(&at(&log_name(1)), slot_of(1, &frames[0]) + 100, 0));
        }
        for _ in 0..2 {
            let (mut folder, opened) = open(&disk);
            nothing_is_hidden(&folder, &opened, &frames, &context);
            let next = frame_after(folder.end(), b"");
            assert!(is_damage(&folder.append(&next)), "{context}: it goes on");
        }
        let (_, opened) = Reader::open(disk.boot(), &home()).unwrap();
        assert!(!opened.damage.is_empty(), "{context}, reader");
    }
}

#[test]
fn a_named_file_that_is_missing_on_the_disk_is_damage_and_not_unknown() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    put_file(&mut folder, Kind::Payload, "p", b"bytes").unwrap();
    disk.boot().remove(&at("payload-p")).unwrap();
    let reader = folder.reader();
    assert!(is_damage(&reader.read_file(Kind::Payload, "p", 0, 5)));
    assert!(is_damage(&reader.open_file(Kind::Payload, "p")));
    assert!(matches!(
        reader.read_file(Kind::Payload, "q", 0, 5),
        Err(LogError::NotFound(_))
    ));
}

/// Frames of a failed sync can stay in the cache, and a later write into the
/// same page takes them along to the disk, behind the end of the log.
#[test]
fn frames_behind_the_last_synced_one_do_not_take_its_place_after_damage() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let frames = add_synced(&mut folder, 3, 200);
    let seed = u64_at(&folder.id(), 0);
    drop(folder);
    disk.kill();
    let file = disk.boot().open(&at(&log_name(1))).unwrap();
    let mut end = frame_after(frames[1].end(), &[9; 200]).end();
    for nth in [4, 5] {
        let stale = frame_after(end, &[9; 200]);
        end = stale.end();
        let slot = Slot {
            position: end.position,
            length: stale.bytes().len() as u64,
            synced: frames[1].end(),
            number: 1,
        };
        let place = slot_of(nth, &frames[0]);
        file.write_at(place, &slot.bytes(seed)).unwrap();
        file.write_at(place + 64, stale.bytes()).unwrap();
    }
    file.sync().unwrap();
    assert!(disk.flip_bit(&at(&log_name(1)), slot_of(2, &frames[0]) + 100, 0));
    let (folder, opened) = open(&disk);
    assert_eq!(opened.damage, vec![(1, 3)]);
    assert_eq!(
        folder.end(),
        frames[2].end(),
        "a frame that was never synced"
    );
}

// ---- names ----

#[test]
fn a_log_file_whose_rename_was_lost_is_not_deleted() {
    let mut found = 0;
    for seed in 0..40 {
        let disk = SimDisk::new(seed);
        let (mut folder, _) = open(&disk);
        disk.lie_next_sync(&home());
        let frame = add_synced(&mut folder, 1, 100).remove(0);
        disk.crash();
        let holds_it = |name: &str| {
            let bytes = disk.on_disk(&at(name)).unwrap_or_default();
            bytes
                .windows(frame.bytes().len())
                .any(|w| w == frame.bytes())
        };
        if !holds_it("tmp-0") {
            continue;
        }
        found += 1;
        for _ in 0..2 {
            assert!(is_damage(&open_with(&disk, SMALL)), "seed {seed}");
            assert!(holds_it("tmp-0"), "seed {seed}: the only copy is gone");
        }
        // A person gives it its name back.
        disk.boot().rename(&at("tmp-0"), &at(&log_name(1))).unwrap();
        assert_eq!(open(&disk).0.end(), frame.end());
    }
    assert!(found > 3, "{found}");
}

#[test]
fn a_start_that_stops_at_an_unknown_log_file_deletes_nothing() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    add_synced(&mut folder, 1, 3000);
    let old = COPIES.map(|name| disk.on_disk(&at(name)).unwrap());
    put_file(&mut folder, Kind::Cold, "runs", b"finished runs").unwrap();
    add_synced(&mut folder, 1, 3000);
    drop(folder);
    // Both copies of the list from yesterday's backup.
    for (name, bytes) in COPIES.iter().zip(&old) {
        overwrite(&disk, name, bytes);
    }
    assert!(is_damage(&open_with(&disk, SMALL)));
    assert!(disk.boot().exists(&at("cold-runs")).unwrap());
}

#[test]
fn a_file_that_could_not_be_deleted_does_not_stop_a_later_start() {
    let disk = SimDisk::new(1);
    let refusing = Arc::new(AtomicBool::new(true));
    let hand = {
        let refusing = Arc::clone(&refusing);
        move |call, path: &Path| {
            if call == Call::Remove && refusing.load(Ordering::Relaxed) {
                return refuse(path);
            }
            Ok(())
        }
    };
    let disk_of_owner = handled(&disk, hand);
    let (mut folder, _) = Folder::open(Arc::clone(&disk_of_owner), &home(), SMALL).unwrap();
    let frames = add_synced(&mut folder, 4, 1500);
    folder.remove_log_before(3).unwrap();
    assert!(disk.boot().exists(&at(&log_name(1))).unwrap());
    refusing.store(false, Ordering::Relaxed);
    // Later removals work, and more changes of the list follow.
    put_file(&mut folder, Kind::Payload, "p", b"x").unwrap();
    let payload = [(Kind::Payload, "p".to_owned())];
    folder.remove_files(&payload).unwrap();
    folder.set_facts(facts(3, 0)).unwrap();
    drop(folder);
    refusing.store(true, Ordering::Relaxed);
    for round in 0..3 {
        let (mut folder, opened) = Folder::open(Arc::clone(&disk_of_owner), &home(), SMALL)
            .unwrap_or_else(|e| panic!("round {round}: {e}"));
        assert_eq!(opened, Opened::default());
        assert_eq!(folder.end(), frames[3].end());
        folder.set_facts(facts(4 + round, 0)).unwrap();
        // The names that stay are not in the way of new files.
        put_file(&mut folder, Kind::Payload, "p", b"x").unwrap();
        folder.remove_files(&payload).unwrap();
        refusing.store(round == 0, Ordering::Relaxed);
    }
    assert!(!disk.boot().exists(&at(&log_name(1))).unwrap());
}

// ---- readers beside the owner ----

#[test]
fn a_reader_without_the_lock_takes_no_frame_on_its_way_for_damage() {
    let options = Options {
        log_file_bytes: 4 * MIB,
    };
    for turn in 1..8 {
        let disk = SimDisk::new(1);
        let (mut folder, _) = open_with(&disk, options.clone()).unwrap();
        add_synced(&mut folder, 3, 500);
        let folder = Mutex::new(folder);
        let reads = AtomicU64::new(0);
        let beside = handled(&disk, move |call, path| {
            let of_log = call == Call::Read && path == at(&log_name(1));
            if of_log && reads.fetch_add(1, Ordering::Relaxed) + 1 >= turn {
                add_synced(&mut folder.lock().unwrap(), 5, 500);
            }
            Ok(())
        });
        let (reader, opened) = Reader::open(beside, &home()).unwrap();
        assert_eq!(opened.damage, vec![], "written before read {turn}");
        assert!(reader.end().position >= 3);
    }
}

#[test]
fn a_reader_finds_the_frame_of_a_log_file_that_was_replaced_meanwhile() {
    let disk = SimDisk::new(1);
    let owner: Arc<Mutex<Option<(Folder, Frame)>>> = Arc::default();
    let hand = {
        let owner = Arc::clone(&owner);
        move |call, path: &Path| {
            if call == Call::Open && path == at(&log_name(1)) {
                if let Some((mut folder, frame)) = owner.lock().unwrap().take() {
                    folder.replace_log(1, std::iter::once(Ok(frame)))?;
                }
            }
            Ok(())
        }
    };
    let (mut folder, _) = Folder::open(handled(&disk, hand), &home(), SMALL).unwrap();
    // So many files that the first one is not open any more.
    let frames = add_synced(&mut folder, 70, 3000);
    assert_eq!(folder.log_files().len(), 70);
    let reader = folder.reader();
    *owner.lock().unwrap() = Some((folder, frames[0].clone()));
    assert_eq!(reader.frame(1).unwrap().as_ref(), Some(&frames[0]));
    assert!(owner.lock().unwrap().is_none(), "it was replaced");
}

#[test]
fn a_reader_in_the_middle_gives_no_frame_that_was_set_aside() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let old = add_synced(&mut folder, 6, 100);
    let mut before = folder.reader().frames(1);
    let mut behind = folder.reader().frames(1);
    assert_eq!(before.next().unwrap().unwrap(), old[0]);
    for frame in &old[..4] {
        assert_eq!(&behind.next().unwrap().unwrap(), frame);
    }
    folder.set_aside_after(2).unwrap();
    let mut now = old[..2].to_vec();
    for n in 3..=6 {
        let frame = frame_after(folder.end(), &[n; 77]);
        folder.append(&frame).unwrap();
        now.push(frame);
    }
    let rest: Vec<Frame> = before.map(Result::unwrap).collect();
    assert_eq!(rest, now[1..], "it has seen nothing that was set aside");
    // This one has given frames that are not in the log any more.
    let told = behind.next().unwrap();
    assert!(matches!(told, Err(LogError::Refused(_))), "{told:?}");
    assert!(behind.next().is_none());
}

#[test]
fn a_length_from_elsewhere_is_refused_before_memory_is_taken() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    put_file(&mut folder, Kind::Payload, "p", b"bytes").unwrap();
    let reader = folder.reader();
    let read = |offset, length| reader.read_file(Kind::Payload, "p", offset, length);
    assert_eq!(&read(1, 4).unwrap()[..], b"ytes");
    for (offset, length) in [(0, usize::MAX), (0, 6), (u64::MAX, 2), (6, 0)] {
        assert!(matches!(read(offset, length), Err(LogError::Refused(_))));
    }
}

// ---- numbers at their end ----

#[test]
fn the_last_positions_are_refused_and_do_not_wrap() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let end = |position| End {
        position,
        hash: [1; 16],
    };
    assert!(folder.start_after(end(u64::MAX)).is_err());
    folder.start_after(end(u64::MAX - 2)).unwrap();
    let last = frame_after(folder.end(), b"last");
    folder.append(&last).unwrap();
    folder.sync().unwrap();
    let beyond = frame_after(folder.end(), b"");
    assert_eq!(beyond.head.position, u64::MAX);
    assert!(folder.append(&beyond).is_err());
    let reader = folder.reader();
    assert_eq!(reader.frame(u64::MAX - 1).unwrap(), Some(last.clone()));
    assert_eq!(reader.frame(u64::MAX).unwrap(), None);
    assert!(reader.frames(u64::MAX).next().is_none());
    folder.set_aside_after(u64::MAX - 2).unwrap();
    folder.append(&last).unwrap();
    folder.sync().unwrap();
    assert!(folder.remove_log_before(u64::MAX).is_ok());
    drop(folder);
    assert_eq!(open(&disk).0.end(), last.end());
}

// ---- crashes in a row, a full disk ----

/// On a system that answers reads past the cache from the cache, a start could
/// take a frame for safe that a failed sync has lost.
#[test]
fn what_a_start_found_is_safe_also_when_the_cache_cannot_be_passed() {
    seeds::play(&seeds::and_new(0..20), |seed| {
        let disk = SimDisk::new(seed);
        let (mut folder, _) = open(&disk);
        add_synced(&mut folder, 2, 100);
        add(&mut folder, 700);
        add(&mut folder, 100);
        disk.fail_next_sync(&at(&log_name(1)));
        assert!(folder.sync().is_err());
        drop(folder);
        disk.kill();
        let cached: Arc<dyn Disk> = Arc::new(Handled {
            disk: disk.boot(),
            hand: Arc::new(|_, _| Ok(())),
            cached: true,
        });
        let (folder, _) = Folder::open(cached, &home(), SMALL).unwrap();
        let end = folder.end();
        disk.crash();
        let (folder, opened) = open(&disk);
        assert_eq!(opened.damage, vec![], "seed {seed}");
        assert_eq!(folder.end(), end, "seed {seed}");
    });
}

#[test]
fn a_frame_cut_at_any_byte_is_dropped_and_a_second_cut_too() {
    let length = {
        let (mut folder, _) = open(&SimDisk::new(1));
        64 + add(&mut folder, 100).bytes().len() as u64
    };
    for cut in 0..length {
        let context = format!("cut at byte {cut}");
        let disk = SimDisk::new(cut);
        let (mut folder, _) = open(&disk);
        let mut frames = add_synced(&mut folder, 2, 100);
        for (file, cut) in [(1, cut), (2, cut * 7 % length)] {
            let place = if file == 1 { slot_of(2, &frames[0]) } else { 0 };
            add(&mut folder, 100);
            drop(folder);
            disk.kill();
            let number = open_files(&disk);
            let from = place + cut;
            let name = log_name(number);
            assert!(disk.damage(&at(&name), from, |_| 0, 4096 - from as usize));
            let opened;
            (folder, opened) = open(&disk);
            assert_eq!(opened.damage, vec![], "{context}, file {file}");
            assert_eq!(folder.end(), frames[frames.len() - 1].end(), "{context}");
            assert_eq!(opened.cut_end, cut > 0, "{context}, file {file}");
            if file == 1 && cut == 0 {
                break;
            }
        }
        frames.extend(add_synced(&mut folder, 1, 100));
        disk.crash();
        assert_eq!(read_all(&open(&disk).0.reader()), frames, "{context}");
    }
}

/// Number of the newest log file on the disk.
fn open_files(disk: &SimDisk) -> u64 {
    let names = disk.boot().list(&home()).unwrap();
    let numbers = names
        .iter()
        .filter_map(|p| crate::log::log_number(p.file_name()?.to_str()?));
    numbers.map(|(number, _)| number).max().unwrap()
}

fn crashing_starts(seed: u64, rounds: u64) {
    let disk = SimDisk::new(seed);
    let mut random = Random(seed ^ 0x77);
    let (mut folder, _) = open(&disk);
    let mut frames: Vec<Frame> = Vec::new();
    let mut synced = 0;
    let mut epoch = 0;
    for round in 0..rounds {
        let context = format!("seed {seed}, round {round}");
        for n in 0..=random.below(4) {
            let size = match random.below(8) {
                0 => 5000,
                1 | 2 => 1500,
                _ => random.below(300),
            };
            let bodies: Vec<u8> = (0..size).map(|_| random.next() as u8).collect();
            let frame = frame_after(folder.end(), &bodies);
            folder.append(&frame).unwrap();
            frames.push(frame);
            if random.below(2) == 0 {
                folder.sync().unwrap();
                synced = frames.len();
            }
            if random.below(5) == 0 {
                epoch += 1;
                folder.set_facts(facts(epoch, synced as u64)).unwrap();
            }
            if random.below(5) == 0 {
                let name = format!("{round}-{n}");
                put_file(&mut folder, Kind::Payload, &name, b"payload").unwrap();
                if random.below(2) == 0 {
                    folder.remove_files(&[(Kind::Payload, name)]).unwrap();
                }
            }
        }
        if random.below(4) == 0 {
            disk.kill();
        } else {
            disk.crash();
        }
        for _ in 0..random.below(4) {
            disk.stop_after(random.below(45));
            let start = open_with(&disk, SMALL);
            if let Some((folder, opened)) = start.ok().filter(|_| !disk.has_stopped()) {
                assert_eq!(opened.damage, vec![], "{context}");
                // A start that ended well is a promise too.
                synced = folder.end().position as usize;
                frames.truncate(synced);
            }
            disk.crash();
        }
        let opened;
        (folder, opened) = open_with(&disk, SMALL).unwrap_or_else(|e| panic!("{context}: {e}"));
        assert_eq!(opened.damage, vec![], "{context}");
        assert_eq!(folder.facts().epoch, epoch, "{context}");
        let found = read_all(&folder.reader());
        assert!(
            found.len() >= synced && found[..] == frames[..found.len()],
            "{context}: {} frames, {synced} synced of {}",
            found.len(),
            frames.len()
        );
        synced = found.len();
        frames = found;
    }
}

#[test]
fn starts_that_crash_too_lose_nothing() {
    // In 28384 two half-written lists of stopped starts became the list.
    let seeds = seeds::and_new((0..150).chain([28384]));
    seeds::play(&seeds, |seed| crashing_starts(seed, 6));
}

#[test]
#[ignore = "thousands of seeds"]
fn starts_that_crash_too_lose_nothing_long() {
    seeds::play(&seeds::only_new(59_000), |seed| crashing_starts(seed, 10));
}

fn a_disk_that_is_often_full(seed: u64, steps: u64) -> u64 {
    const ROOM: u64 = 1 << 40;
    let disk = SimDisk::new(seed);
    disk.set_room(ROOM);
    let mut random = Random(seed ^ 0x99);
    let (mut folder, _) = open(&disk);
    let mut model = Model::default();
    let mut full = 0;
    for step in 0..steps {
        let context = format!("seed {seed}, step {step}");
        if random.below(2) == 0 {
            let used = ROOM - disk.boot().free(&home()).unwrap();
            disk.set_room(used + random.below(6000));
        }
        let (next, done) = random_call(&mut random, &model, &mut folder);
        disk.set_room(ROOM);
        match done {
            Ok(()) => model = next,
            Err(LogError::Full(_)) => full += 1,
            Err(e) => panic!("{context}: {e}"),
        }
        assert_eq!(folder.failed(), None, "{context}");
        assert_eq!(folder.end(), model.end(), "{context}");
        if random.below(8) != 0 {
            continue;
        }
        let left = disk.boot().list(&home()).unwrap();
        let left = left
            .iter()
            .filter(|p| p.to_string_lossy().contains("/tmp-") && !p.ends_with("tmp-list.a"));
        assert_eq!(left.count(), 0, "{context}: files nobody needs take room");
        disk.crash();
        let opened;
        (folder, opened) = open_with(&disk, SMALL).unwrap_or_else(|e| panic!("{context}: {e}"));
        assert_eq!(opened.damage, vec![], "{context}");
        assert!(model.fits(&folder), "{context}: {:?}", folder.end());
        let count = (folder.end().position - model.base.position) as usize;
        model.frames.truncate(count);
        model.synced = count;
    }
    full
}

#[test]
fn a_full_disk_costs_the_call_and_nothing_else() {
    let seeds = seeds::and_new(0..150);
    let full = seeds::play(&seeds, |seed| a_disk_that_is_often_full(seed, 60));
    let full: u64 = full.iter().sum();
    assert!(full > 300, "{full} calls had no room");
}

#[test]
fn a_repair_without_room_leaves_nothing_behind() {
    let frames = {
        let (mut folder, _) = open(&SimDisk::new(1));
        add_synced(&mut folder, 4, 1200)
    };
    let room_in_list = |disk: &SimDisk| {
        let list = disk.on_disk(&at("list.a")).unwrap();
        list.len() - 1 - list.iter().rposition(|&b| b != 0).unwrap()
    };
    // The list needs new copies, and so room, for its first or its second line.
    for enough in [60, 120] {
        let disk = SimDisk::new(1);
        let (mut folder, _) = open(&disk);
        add_synced(&mut folder, 4, 1200);
        let mut n = 0;
        while room_in_list(&disk) > enough {
            n += 1;
            if room_in_list(&disk) > 1000 {
                let name = "n".repeat(200) + &n.to_string();
                put_file(&mut folder, Kind::Payload, &name, b"").unwrap();
            } else {
                folder.set_facts(facts(n, 0)).unwrap();
            }
        }
        let used = (1 << 50) - disk.boot().free(&home()).unwrap();
        disk.set_room(used + 8192);
        let last = folder.log_files()[0].last.unwrap() as usize;
        let good = || frames[..last].iter().cloned().map(Ok);
        let error = folder.replace_log(1, good()).unwrap_err();
        assert!(matches!(error, LogError::Full(_)), "{error}");
        assert_eq!(folder.failed(), None);
        let names = disk.boot().list(&home()).unwrap();
        let names = names.iter().map(|p| p.to_string_lossy().into_owned());
        let left: Vec<_> = names
            .filter(|n| n.contains("/tmp-") && !n.contains("tmp-list"))
            .collect();
        assert_eq!(left, Vec::<String>::new(), "{enough}");
        disk.set_room(1 << 50);
        folder.replace_log(1, good()).unwrap();
        assert_eq!(read_all(&folder.reader()), frames);
    }
}

/// Every call of the disk may be refused. An error that is not final changed
/// nothing, and after a final one the next start finds the old state or the new.
fn calls_that_are_refused(seed: u64, steps: u64) -> u64 {
    let disk = SimDisk::new(seed);
    let mut random = Random(seed ^ 0x55);
    let armed = Arc::new(AtomicBool::new(false));
    let hand: Hand = {
        let armed = Arc::clone(&armed);
        let random = Mutex::new(Random(seed ^ 0x66));
        Arc::new(move |_, path| {
            if armed.load(Ordering::Relaxed) && random.lock().unwrap().below(40) == 0 {
                return refuse(path);
            }
            Ok(())
        })
    };
    let start = || {
        let disk: Arc<dyn Disk> = Arc::new(Handled {
            disk: disk.boot(),
            hand: Arc::clone(&hand),
            cached: false,
        });
        Folder::open(disk, &home(), SMALL)
    };
    let (mut folder, _) = start().unwrap();
    let mut model = Model::default();
    let mut refused = 0;
    for step in 0..steps {
        let context = format!("seed {seed}, step {step}");
        armed.store(true, Ordering::Relaxed);
        let (next, done) = random_call(&mut random, &model, &mut folder);
        armed.store(false, Ordering::Relaxed);
        let mut possible = vec![model.clone()];
        if done.is_ok() {
            possible = vec![next.clone()];
            model = next;
        } else {
            refused += 1;
            if folder.failed().is_some() {
                possible.push(next);
            }
        }
        if folder.failed().is_none() {
            assert_eq!(folder.end(), model.end(), "{context}");
            if random.below(12) != 0 {
                continue;
            }
        }
        for armed_start in [true, false] {
            armed.store(armed_start, Ordering::Relaxed);
            if random.below(3) == 0 {
                disk.kill();
            } else {
                disk.crash();
            }
            let started = start();
            armed.store(false, Ordering::Relaxed);
            if armed_start {
                continue;
            }
            let opened;
            (folder, opened) = started.unwrap_or_else(|e| panic!("{context}: {e}"));
            assert_eq!(opened.damage, vec![], "{context}");
        }
        let fits = possible.iter().rev().find(|m| m.fits(&folder));
        model = fits
            .unwrap_or_else(|| panic!("{context}: {done:?}, {:?}", folder.end()))
            .clone();
        model.synced = (folder.end().position - model.base.position) as usize;
        model.frames.truncate(model.synced);
    }
    refused
}

#[test]
fn a_refused_call_is_harmless_or_final_and_never_half() {
    let seeds = seeds::and_new(0..150);
    let refused = seeds::play(&seeds, |seed| calls_that_are_refused(seed, 60));
    let refused: u64 = refused.iter().sum();
    assert!(refused > 300, "{refused}");
}

#[test]
#[ignore = "thousands of seeds"]
fn a_refused_call_is_harmless_or_final_and_never_half_long() {
    seeds::play(&seeds::only_new(29_000), |seed| {
        calls_that_are_refused(seed, 100)
    });
}

/// Syncs and writes fail, the process starts again, often without a crash, so
/// with a cache that shows what is not on the disk.
fn failed_syncs(seed: u64, rounds: u64) -> u64 {
    let disk = SimDisk::new(seed);
    let mut random = Random(seed ^ 0x44);
    let (mut folder, _) = open(&disk);
    let mut frames: Vec<Frame> = Vec::new();
    let mut ever = std::collections::HashSet::new();
    let (mut synced, mut epoch, mut failed) = (0, 0, 0);
    for round in 0..rounds {
        let context = format!("seed {seed}, round {round}");
        disk.set_faults(Faults {
            sync_fails: 1500,
            write_fails: 200,
            ..Faults::default()
        });
        let mut epochs = vec![epoch];
        for _ in 0..12 {
            let position = folder.end().position as usize;
            // The same frame again, as from another place, or another history.
            let again = frames.get(position).cloned();
            let frame = again
                .filter(|f| f.head.prev == folder.end().hash && random.below(2) == 0)
                .unwrap_or_else(|| {
                    let size = [40, 40, 300, 1500][random.below(4) as usize];
                    frame_after(folder.end(), &vec![random.next() as u8; size])
                });
            frames.truncate(position);
            ever.insert(frame.end().hash);
            frames.push(frame.clone());
            if folder.append(&frame).is_err() {
                break;
            }
            if random.below(3) == 0 {
                if folder.sync().is_err() {
                    break;
                }
                synced = frames.len();
            }
            if random.below(6) == 0 {
                epochs.push(epoch + 1);
                if folder.set_facts(facts(epoch + 1, synced as u64)).is_err() {
                    break;
                }
                epoch += 1;
                epochs = vec![epoch];
            }
        }
        failed += u64::from(folder.failed().is_some());
        disk.set_faults(Faults::default());
        drop(folder);
        if random.below(3) == 0 {
            disk.crash();
        } else {
            disk.kill();
        }
        let opened;
        (folder, opened) = open_with(&disk, SMALL).unwrap_or_else(|e| panic!("{context}: {e}"));
        assert_eq!(opened.damage, vec![], "{context}");
        epoch = folder.facts().epoch;
        assert!(epochs.contains(&epoch), "{context}: {epoch} of {epochs:?}");
        let found = read_all(&folder.reader());
        assert!(
            found.len() >= synced && found[..synced] == frames[..synced],
            "{context}: {} frames, {synced} synced",
            found.len()
        );
        assert!(found.iter().all(|f| ever.contains(&f.end().hash)));
        synced = found.len();
        for (n, frame) in found.into_iter().enumerate() {
            if frames.get(n) != Some(&frame) {
                frames.truncate(n);
                frames.push(frame);
            }
        }
    }
    failed
}

#[test]
fn a_failed_sync_costs_only_what_was_not_synced_also_without_a_crash() {
    let failed = seeds::play(&seeds::and_new(0..200), |seed| failed_syncs(seed, 8));
    let failed: u64 = failed.iter().sum();
    assert!(failed > 500, "{failed}");
}

#[test]
#[ignore = "thousands of seeds"]
fn a_failed_sync_costs_only_what_was_not_synced_also_without_a_crash_long() {
    seeds::play(&seeds::only_new(59_000), |seed| failed_syncs(seed, 12));
}

#[test]
fn readers_never_see_damage_while_the_owner_changes_everything() {
    readers_beside_changes(300);
}

#[test]
#[ignore = "takes a minute"]
fn readers_never_see_damage_while_the_owner_changes_everything_long() {
    readers_beside_changes(12_000);
}

fn readers_beside_changes(steps: u32) {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    add_synced(&mut folder, 10, 700);
    let stop = Arc::new(AtomicBool::new(false));
    let threads: Vec<_> = (0..3)
        .map(|n| {
            let reader = folder.reader();
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let mut random = Random(n);
                let mut seen = 0_u64;
                let fine = |error: &LogError| {
                    matches!(error, LogError::NotFound(_) | LogError::Refused(_))
                };
                loop {
                    // Once more after the last change: a thread may come to it only then.
                    let was_last = stop.load(Ordering::Relaxed);
                    let from = reader.first() + random.below(6);
                    for frame in reader.frames(from).take(30) {
                        match frame {
                            Ok(_) => seen += 1,
                            Err(e) => assert!(fine(&e), "frames from {from}: {e}"),
                        }
                    }
                    let position = reader.end().position.saturating_sub(random.below(12));
                    if let Err(e) = reader.frame(position) {
                        assert!(fine(&e), "frame {position}: {e}");
                    }
                    if let Err(e) = reader.body(position, 0, 5) {
                        assert!(fine(&e), "body of {position}: {e}");
                    }
                    if let Err(e) = reader.end_at(position) {
                        assert!(fine(&e), "end at {position}: {e}");
                    }
                    if was_last {
                        break seen;
                    }
                }
            })
        })
        .collect();
    let mut random = Random(7);
    for _ in 0..steps {
        let (first, end) = (folder.first(), folder.end().position);
        match random.below(12) {
            0..=3 if end > first + 6 => folder.set_aside_after(end - random.below(5)).unwrap(),
            1 if end > first + 20 => drop(folder.remove_log_before(end - 12).unwrap()),
            2 => {
                let mut closed = folder.log_files().into_iter().filter(|f| {
                    let last = f.last.unwrap_or(0);
                    last >= f.first && f.first >= first
                });
                if let Some(file) = closed.next_back() {
                    let frames: Vec<_> = folder
                        .reader()
                        .frames(file.first)
                        .take((file.last.unwrap() + 1 - file.first) as usize)
                        .collect();
                    folder.replace_log(file.number, frames.into_iter()).unwrap();
                }
            }
            _ => {
                let bodies = vec![random.next() as u8; 700];
                let frame = frame_after(folder.end(), &bodies);
                folder.append(&frame).unwrap();
                folder.sync().unwrap();
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    let seen: Vec<u64> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(seen.iter().all(|&n| n > 0), "{seen:?}");
}

// ---- large ----

#[test]
fn a_frame_of_many_megabytes_is_whole_or_told() {
    const SIZE: usize = 5_000_000;
    let make = |synced: bool| {
        let disk = SimDisk::new(1);
        let (mut folder, _) = open(&disk);
        add_synced(&mut folder, 1, 10);
        let bodies: Vec<u8> = (0..SIZE).map(|n| (n % 251) as u8).collect();
        let large = frame_after(folder.end(), &bodies);
        folder.append(&large).unwrap();
        if synced {
            folder.sync().unwrap();
        }
        let name = log_name(folder.log_files().last().unwrap().number);
        drop(folder);
        disk.kill();
        (disk, name, large)
    };
    let (disk, name, large) = make(true);
    let (mut folder, _) = open(&disk);
    let body = folder.reader().body(2, 4_194_300, 10).unwrap();
    assert_eq!(body, large.bodies.slice(4_194_300..4_194_310));
    add_synced(&mut folder, 1, 10);
    drop(folder);
    assert!(disk.flip_bit(&at(&name), 3_000_000, 1));
    let (folder, opened) = open(&disk);
    assert_eq!(opened.damage.len(), 1);
    assert!(is_damage(&folder.reader().frame(2)));
    assert!(is_damage(&folder.reader().body(2, 0, 10)));
    assert_eq!(folder.end().position, 3);

    let (disk, name, _) = make(false);
    assert!(disk.damage(&at(&name), 3_000_000, |_| 0, 2_000_000));
    let (folder, opened) = open(&disk);
    assert_eq!((folder.end().position, opened.damage), (1, vec![]));
    assert!(opened.cut_end);
}

// ---- tables ----

#[test]
fn keys_at_the_edges_of_blocks_and_very_large_pairs_are_found_and_counted() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    // Long keys with the same beginning, a value of several megabytes, empty ones.
    let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = vec![(Vec::new(), vec![1; 3])];
    for n in 0..400_u32 {
        let mut key = vec![b'k'; [3, 126, 127, 128, 300, 20_000][n as usize % 6]];
        key.splice(0..0, n.to_be_bytes());
        let size = match n {
            200 => 3_000_000,
            201 => 0,
            _ => 16 * (n as usize % 70),
        };
        pairs.push((key, vec![n as u8; size]));
    }
    pairs.push((vec![255; 40], Vec::new()));
    let mut writer = TableWriter::new(folder.new_file().unwrap());
    writer.section(0, true).unwrap();
    for (key, value) in &pairs {
        writer.add(key, value).unwrap();
    }
    writer.section(1, true).unwrap();
    writer.add(b"only", b"").unwrap();
    let file = writer.finish(b"").unwrap();
    folder.adopt(file, Kind::Cold, "t", Vec::new()).unwrap();
    let table = Table::open(folder.reader().open_file(Kind::Cold, "t").unwrap()).unwrap();
    for (n, (key, value)) in pairs.iter().enumerate() {
        assert_eq!(table.get(0, key).unwrap().as_deref(), Some(&value[..]));
        let mut after = key.clone();
        after.push(0);
        assert_eq!(table.get(0, &after).unwrap(), None);
        assert_eq!(
            table.count(0, b"", key).unwrap(),
            if n == 0 { 402 } else { n as u64 }
        );
        assert_eq!(table.count(0, key, &after).unwrap(), 1);
        let first = table.range(0, key, b"").next().unwrap().unwrap();
        assert_eq!((&first.0[..], &first.1[..]), (&key[..], &value[..]));
        let mut last = table.range_back(0, b"", &after);
        assert_eq!(&last.next().unwrap().unwrap().0[..], &key[..]);
        let below = table.range_back(0, b"", key).next();
        if n > 0 {
            assert_eq!(&below.unwrap().unwrap().0[..], &pairs[n - 1].0[..]);
        }
    }
    assert_eq!(table.range(1, b"", b"").count(), 1);
    assert_eq!(table.range(1, b"only", b"only").count(), 0);
    assert_eq!(table.range(1, b"z", b"a").count(), 0);
}
