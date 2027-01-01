//! The refuge on a simulated disk that fails, hangs, and dies at every step.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tempfile::TempDir;

use crate::disk::{Disk, DiskFile, DiskLock, RealDisk};
use crate::error::{LogError, LogResult};
use crate::folder::{Folder, Opened, Options};
use crate::folder_tests::{add_synced, at, home, open_with, read_all, SMALL};
use crate::frame::Frame;
use crate::refuge::{Ground, Refuge, RefugeSettings};
use crate::seeds;
use crate::sim::{Away, Faults, Random, SimDisk};

/// Long enough for a busy machine: only a disk that hangs takes so long.
const PATIENT: Duration = Duration::from_secs(5);
/// The thread that tries the disk does nothing while a test looks.
const NEVER: Duration = Duration::from_secs(3600);

/// A simulated disk and a folder that stands for the memory of the machine.
struct Machine {
    disk: SimDisk,
    memory: TempDir,
}

impl Machine {
    fn new(seed: u64) -> Self {
        Self {
            disk: SimDisk::new(seed),
            memory: TempDir::new().unwrap(),
        }
    }

    fn settings(&self) -> RefugeSettings {
        RefugeSettings {
            folder: Some(self.memory.path().to_owned()),
            max_bytes: 16 * 1024 * 1024,
            stall: PATIENT,
            probe: NEVER,
        }
    }

    fn refuge(&self) -> Arc<Refuge> {
        Refuge::new(self.disk.boot(), self.settings())
    }

    /// With the folder locked.
    fn locked(&self, settings: RefugeSettings) -> (Arc<Refuge>, Box<dyn DiskLock>) {
        let refuge = Refuge::new(self.disk.boot(), settings);
        refuge.create_dir_all(&home()).unwrap();
        let lock = refuge.lock(&home()).unwrap();
        (refuge, lock)
    }

    /// What is in the file after a power cut, without any refuge.
    fn after_a_crash(&self, name: &str) -> Vec<u8> {
        self.disk.crash();
        let file = self.disk.boot().open(&at(name)).unwrap();
        read_whole(&*file)
    }

    fn journals(&self) -> usize {
        std::fs::read_dir(self.memory.path()).unwrap().count()
    }
}

fn read_whole(file: &dyn DiskFile) -> Vec<u8> {
    let mut bytes = vec![0; file.len().unwrap() as usize];
    file.read_at(0, &mut bytes).unwrap();
    bytes
}

fn open(refuge: &Arc<Refuge>) -> LogResult<(Folder, Opened)> {
    let disk: Arc<dyn Disk> = Arc::<Refuge>::clone(refuge);
    Folder::open(disk, &home(), SMALL)
}

fn until(what: &str, done: impl Fn() -> bool) {
    let begin = Instant::now();
    while !done() {
        assert!(begin.elapsed() < Duration::from_secs(30), "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A file `a` of 8192 bytes, all ones and flushed, with its name.
fn with_a(refuge: &Refuge) -> Arc<dyn DiskFile> {
    let file = refuge.create(&at("a"), 8192).unwrap();
    file.write_at(0, &[1; 8192]).unwrap();
    file.sync().unwrap();
    refuge.sync_dir(&home()).unwrap();
    file
}

#[test]
fn a_failed_flush_loses_nothing() {
    let machine = Machine::new(1);
    let (refuge, _lock) = machine.locked(machine.settings());
    let file = with_a(&refuge);
    assert_eq!((refuge.state().ground, refuge.stands()), (Ground::Disk, 0));
    assert_eq!(machine.journals(), 0);

    file.write_at(100, &[2; 50]).unwrap();
    machine.disk.fail_next_sync(&at("a"));
    file.sync().unwrap();
    let state = refuge.state();
    assert_eq!((state.ground, state.times), (Ground::Memory, 1));
    assert!(state.bytes > 50 && state.survives_process && state.since.is_some());
    assert!(state.why.contains("sync failed"), "{}", state.why);
    let stay = refuge.stands();
    assert_ne!(stay, 0);

    file.write_at(120, &[3; 100]).unwrap();
    file.sync().unwrap();
    refuge.try_disk();
    let state = refuge.state();
    assert_eq!((state.ground, state.bytes), (Ground::Disk, 0));
    assert_eq!((refuge.stands(), machine.journals()), (0, 0));
    // The same open file goes on, on the disk.
    file.write_at(8000, &[4; 100]).unwrap();
    file.sync().unwrap();

    refuge.leave_disk("a test");
    assert_ne!(refuge.stands(), stay, "each stay has its own number");
    let mut should = vec![1; 8192];
    should[100..120].fill(2);
    should[120..220].fill(3);
    should[8000..8100].fill(4);
    assert_eq!(read_whole(&*file), should);
    assert_eq!(machine.after_a_crash("a"), should);
}

#[test]
fn a_flush_that_hangs_is_not_waited_for_and_its_late_end_changes_nothing() {
    let machine = Machine::new(2);
    let stall = Duration::from_millis(400);
    let (refuge, _lock) = machine.locked(RefugeSettings {
        stall,
        ..machine.settings()
    });
    let file = with_a(&refuge);
    file.write_at(0, &[2; 10]).unwrap();
    machine.disk.set_away(Away::SyncsHang);
    let begin = Instant::now();
    file.sync().unwrap();
    assert!(begin.elapsed() >= stall && begin.elapsed() < 2 * stall);
    assert_eq!(refuge.state().ground, Ground::Memory);
    assert!(refuge.take_worst_flush() >= stall);
    assert_eq!(refuge.take_worst_flush(), Duration::ZERO);

    file.write_at(0, &[3; 5]).unwrap();
    file.sync().unwrap();
    // The old flush still hangs: nothing may be written beside it.
    refuge.try_disk();
    assert_eq!(refuge.state().ground, Ground::Memory);
    machine.disk.set_away(Away::No);
    until("the disk is not used again", || {
        refuge.try_disk();
        refuge.state().ground == Ground::Disk
    });
    let bytes = machine.after_a_crash("a");
    assert_eq!(bytes[..11], [3, 3, 3, 3, 3, 2, 2, 2, 2, 2, 1]);
}

#[test]
fn a_disk_that_hangs_costs_readers_little_and_no_heap_of_threads() {
    let machine = Machine::new(3);
    let stall = Duration::from_millis(100);
    let (refuge, _lock) = machine.locked(RefugeSettings {
        stall,
        ..machine.settings()
    });
    let file = with_a(&refuge);
    refuge.leave_disk("a test");
    file.write_at(10, &[2; 10]).unwrap();
    machine.disk.set_away(Away::Hangs);
    let begin = Instant::now();
    let mut byte = [0; 1];
    for _ in 0..100 {
        assert!(file.read_at(0, &mut byte).is_err());
    }
    // 100 waits would be 10 seconds.
    assert!(begin.elapsed() < 30 * stall, "{:?}", begin.elapsed());
    // What the memory has is there, and names are known without the disk.
    let mut bytes = [0; 10];
    file.read_at(10, &mut bytes).unwrap();
    assert_eq!(bytes, [2; 10]);
    let new = refuge.create(&at("b"), 100).unwrap();
    new.write_at(50, &[7]).unwrap();
    refuge.rename(&at("b"), &at("c")).unwrap();
    assert_eq!(refuge.list(&home()).unwrap(), [at("a"), at("c")]);
    assert!(!refuge.exists(&at("b")).unwrap());
    assert_eq!(
        read_whole(&*refuge.open(&at("c")).unwrap())[49..52],
        [0, 7, 0]
    );

    machine.disk.set_away(Away::No);
    until("the disk is read again", || {
        file.read_at(0, &mut [0; 1]).is_ok()
    });
}

#[test]
fn a_disk_that_hangs_in_the_middle_of_a_name_is_left_too() {
    let machine = Machine::new(4);
    let (refuge, _lock) = machine.locked(RefugeSettings {
        stall: Duration::from_millis(200),
        ..machine.settings()
    });
    let file = with_a(&refuge);
    machine.disk.set_away(Away::Hangs);
    // Late, the disk does this one after all.
    refuge.rename(&at("a"), &at("b")).unwrap();
    assert_eq!(refuge.state().ground, Ground::Memory);
    let other = refuge.create(&at("a"), 0).unwrap();
    other.write_at(0, b"new").unwrap();
    machine.disk.set_away(Away::No);
    until("the disk is not used again", || {
        refuge.try_disk();
        refuge.state().ground == Ground::Disk
    });
    assert_eq!(read_whole(&*file), [1; 8192]);
    assert_eq!(machine.after_a_crash("a"), b"new");
    assert_eq!(machine.after_a_crash("b"), [1; 8192]);
}

#[test]
fn a_full_journal_takes_nothing_more_and_loses_nothing() {
    let machine = Machine::new(5);
    let (refuge, _lock) = machine.locked(RefugeSettings {
        max_bytes: 100_000,
        ..machine.settings()
    });
    let file = refuge.create(&at("a"), 0).unwrap();
    refuge.leave_disk("a test");
    let mut size = 0;
    let error = loop {
        match file.write_at(size, &[5; 1000]) {
            Ok(()) => size += 1000,
            Err(error) => break error,
        }
    };
    assert!(matches!(error, LogError::Full(_)), "{error}");
    assert!((80_000..100_000).contains(&size), "{size}");
    assert_eq!(file.len().unwrap(), size);
    assert!(refuge.free(&home()).unwrap() < 1100);
    assert!(file.write_at(0, &[6; 200_000]).is_err());
    assert_eq!(read_whole(&*file), vec![5; size as usize]);
    // Writing over the same bytes does not use it up.
    refuge.remove(&at("a")).unwrap();
    let small = refuge.create(&at("b"), 0).unwrap();
    for n in 0..1000 {
        small.write_at(0, &[n as u8; 1000]).unwrap();
    }
    refuge.try_disk();
    assert_eq!(refuge.state().ground, Ground::Disk);
    small.write_at(1000, &[9; 200_000]).unwrap();
    small.sync().unwrap();
    assert_eq!(machine.after_a_crash("b")[999..1001], [231, 9]);
}

#[test]
fn a_full_disk_is_told_to_the_caller_and_is_no_reason_to_leave_it() {
    let machine = Machine::new(6);
    let (refuge, _lock) = machine.locked(machine.settings());
    let file = with_a(&refuge);
    let new = refuge.create(&at("b"), 0).unwrap();
    machine.disk.set_room(9000);
    let full = |done: LogResult<()>| assert!(matches!(done, Err(LogError::Full(_))));
    full(new.write_at(0, &[1; 5000]));
    full(refuge.create(&at("c"), 5000).map(drop));
    assert_eq!(new.len().unwrap(), 0);
    assert!(!refuge.exists(&at("c")).unwrap());
    file.write_at(0, &[2; 100]).unwrap();
    file.sync().unwrap();
    assert_eq!(refuge.state().ground, Ground::Disk);
}

#[test]
fn without_a_folder_in_memory_the_process_has_it() {
    let machine = Machine::new(7);
    // A file is there: no folder can be made.
    let taken = machine.memory.path().join("taken");
    std::fs::write(&taken, "").unwrap();
    let (refuge, lock) = machine.locked(RefugeSettings {
        folder: Some(taken),
        ..machine.settings()
    });
    let file = with_a(&refuge);
    refuge.leave_disk("a test");
    file.write_at(0, &[2; 100]).unwrap();
    let state = refuge.state();
    assert!(!state.survives_process && state.bytes >= 100);

    // The folder stays locked for others and opens again for this refuge.
    drop(lock);
    let other = Refuge::new(machine.disk.boot(), machine.settings());
    assert!(matches!(other.lock(&home()), Err(LogError::Locked(_))));
    let again = refuge.lock(&home()).unwrap();
    assert!(refuge.lock(&home()).is_err());
    drop(again);
    refuge.try_disk();
    assert_eq!(refuge.state().ground, Ground::Disk);
    drop(other.lock(&home()).unwrap());
    assert_eq!(machine.after_a_crash("a")[99..101], [2, 1]);
}

/// A yes that only this process knows of would be undone by a kill.
#[test]
fn without_a_journal_a_flush_waits_for_one_or_for_the_disk() {
    let machine = Machine::new(16);
    let (refuge, _lock) = machine.locked(machine.settings());
    // So that a mistake here is an error and does not hang.
    refuge.end_within(Duration::from_secs(20));
    let file = with_a(&refuge);
    let no_folder = || std::fs::remove_dir(machine.memory.path()).unwrap();
    // It waits, until `then` was done.
    let waits = |by: u8, then: &dyn Fn()| {
        let flushed = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                file.write_at(0, &[by; 100]).unwrap();
                file.sync().unwrap();
                refuge.sync_dir(&home()).unwrap();
                flushed.store(true, Ordering::Release);
            });
            until("the disk is not left", || refuge.stands() != 0);
            std::thread::sleep(Duration::from_millis(30));
            assert!(!flushed.load(Ordering::Acquire));
            assert!(!refuge.state().survives_process);
            then();
        });
    };

    no_folder();
    refuge.leave_disk("a test");
    waits(2, &|| std::fs::create_dir(machine.memory.path()).unwrap());
    assert!(refuge.state().survives_process);
    assert_eq!(
        (refuge.state().ground, machine.journals()),
        (Ground::Memory, 1)
    );
    refuge.try_disk();

    no_folder();
    machine.disk.fail_next_sync(&at("a"));
    waits(3, &|| refuge.try_disk());
    assert_eq!(refuge.state().ground, Ground::Disk);
    assert_eq!(machine.after_a_crash("a")[99..101], [3, 1]);
}

#[test]
fn a_flush_that_waits_without_a_journal_ends_with_the_refuge() {
    let machine = Machine::new(17);
    let (refuge, _lock) = machine.locked(machine.settings());
    let file = with_a(&refuge);
    std::fs::remove_dir(machine.memory.path()).unwrap();
    refuge.leave_disk("a test");
    file.write_at(0, &[2; 100]).unwrap();
    refuge.end_within(Duration::from_millis(20));
    assert!(matches!(file.sync(), Err(LogError::Disk { .. })));
    assert!(refuge.sync_dir(&home()).is_err());
}

#[test]
fn too_many_open_files_are_no_reason_to_leave_the_disk() {
    let machine = Machine::new(18);
    let (refuge, _lock) = machine.locked(machine.settings());
    let file = with_a(&refuge);
    machine.disk.set_no_handles(true);
    let none_left = |done: LogResult<()>| {
        assert!(matches!(done, Err(LogError::NoHandles(_))), "{done:?}");
    };
    none_left(refuge.create(&at("b"), 0).map(drop));
    none_left(refuge.sync_dir(&home()));
    file.write_at(0, &[2; 100]).unwrap();
    file.sync().unwrap();
    assert_eq!(refuge.state().ground, Ground::Disk);
    machine.disk.set_no_handles(false);
    drop(refuge.create(&at("b"), 0).unwrap());
    refuge.sync_dir(&home()).unwrap();
    assert_eq!((refuge.state().times, refuge.stands()), (0, 0));
}

#[test]
fn a_file_without_a_name_takes_nothing_of_the_room() {
    let machine = Machine::new(19);
    let (refuge, _lock) = machine.locked(machine.settings());
    // Without a journal its room is what the files here take.
    std::fs::remove_dir(machine.memory.path()).unwrap();
    let file = with_a(&refuge);
    refuge.remove(&at("a")).unwrap();
    file.write_at(0, &[2; 100]).unwrap();
    file.sync().unwrap();
    assert_eq!(refuge.state().ground, Ground::Disk);
    refuge.leave_disk("a test");
    file.write_at(0, &[3; 100]).unwrap();
    assert_eq!(refuge.state().bytes, 0);
}

#[test]
fn a_journal_of_another_folder_at_the_same_place_is_not_used() {
    let machine = Machine::new(8);
    let (refuge, lock) = machine.locked(machine.settings());
    let file = with_a(&refuge);
    refuge.leave_disk("a test");
    file.write_at(0, &[2; 100]).unwrap();
    drop((file, lock, refuge));
    // The disk is replaced by an empty one.
    let machine = Machine {
        disk: SimDisk::new(9),
        memory: machine.memory,
    };
    let (refuge, _lock) = machine.locked(machine.settings());
    assert!(!refuge.found_journal());
    assert_eq!(refuge.stands(), 0);
    assert_eq!(refuge.list(&home()).unwrap(), Vec::<PathBuf>::new());
}

// ---- a store on it ----

/// A store with frames on the disk and frames, files and names in memory only.
/// The last answer: how many frames were flushed to the disk.
fn on_memory(machine: &Machine) -> (Arc<Refuge>, Folder, Vec<Frame>, usize) {
    let refuge = machine.refuge();
    let (mut folder, _) = open(&refuge).unwrap();
    let mut frames = add_synced(&mut folder, 9, 300);
    // The next log file is there already, under a temporary name.
    let spare = loop {
        match folder.spare_job() {
            Some(job) => break job,
            None => frames.extend(add_synced(&mut folder, 1, 300)),
        }
    };
    spare.run().unwrap();
    let safe = frames.len();
    assert_eq!(refuge.state().ground, Ground::Disk);
    refuge.leave_disk("a test");
    frames.extend(add_synced(&mut folder, 25, 300));
    assert!(folder.log_files().len() > 3);
    (refuge, folder, frames, safe)
}

/// Opens the store without a refuge, after a power cut.
fn check_bare(machine: &Machine, frames: &[Frame]) {
    machine.disk.crash();
    let (folder, opened) = open_with(&machine.disk, SMALL).unwrap();
    assert!(opened.damage.is_empty());
    assert!(read_all(&folder.reader()) == frames, "frames are missing");
}

#[test]
fn a_process_killed_on_memory_loses_nothing() {
    let machine = Machine::new(10);
    let (refuge, folder, mut frames, _) = on_memory(&machine);
    drop((folder, refuge));
    machine.disk.kill();

    let refuge = machine.refuge();
    let (mut folder, opened) = open(&refuge).unwrap();
    assert!(refuge.found_journal());
    assert_eq!((opened.cut_end, opened.damage), (false, Vec::new()));
    let state = refuge.state();
    assert!(state.times >= 1 && refuge.stands() != 0);
    assert!(read_all(&folder.reader()) == frames);
    frames.extend(add_synced(&mut folder, 5, 300));
    refuge.try_disk();
    assert_eq!(
        refuge.state().ground,
        Ground::Disk,
        "{}",
        refuge.state().why
    );
    frames.extend(add_synced(&mut folder, 5, 300));
    drop(folder);
    check_bare(&machine, &frames);
}

/// The files that a process leaves which was on memory at its end, when the disk
/// loses its power and forgets every name that it was not asked to keep.
fn left_without_flushed_names(seed: u64, work: impl Fn(&Arc<Refuge>)) -> BTreeMap<String, Vec<u8>> {
    let machine = Machine::new(seed);
    let (refuge, lock) = machine.locked(machine.settings());
    drop(with_a(&refuge));
    work(&refuge);
    assert_eq!(refuge.state().ground, Ground::Disk);
    refuge.leave_disk("a test");
    drop((lock, refuge));
    machine.disk.crash();
    let read = |disk: &dyn Disk| -> BTreeMap<String, Vec<u8>> {
        let names = disk.list(&home()).unwrap();
        let names = names.iter().filter_map(|path| path.file_name()?.to_str());
        let names = names.filter(|name| !name.starts_with("refuge."));
        let bytes = |name: &str| read_whole(&*disk.open(&at(name)).unwrap());
        names.map(|name| (name.to_owned(), bytes(name))).collect()
    };
    let (refuge, lock) = machine.locked(machine.settings());
    assert!(refuge.found_journal());
    let on_memory = read(&*refuge);
    refuge.try_disk();
    let state = refuge.state();
    assert_eq!(state.ground, Ground::Disk, "{}", state.why);
    drop((lock, refuge));
    machine.disk.crash();
    assert!(read(&*machine.disk.boot()) == on_memory);
    on_memory
}

#[test]
fn bytes_are_kept_until_the_name_of_their_file_is_flushed_too() {
    seeds::play(&seeds::and_new(0..20), |seed| {
        let left = left_without_flushed_names(seed, |refuge| {
            let file = refuge.create(&at("new"), 100).unwrap();
            file.write_at(10, &[7; 200]).unwrap();
            file.sync().unwrap();
            refuge.rename(&at("new"), &at("b")).unwrap();
        });
        let mut b = vec![0; 210];
        b[10..].fill(7);
        let should = [("a".to_owned(), vec![1; 8192]), ("b".to_owned(), b)];
        assert!(left == BTreeMap::from(should), "seed {seed}");
    });
}

#[test]
fn a_file_is_found_under_the_name_that_the_disk_went_back_to() {
    seeds::play(&seeds::and_new(0..40), |seed| {
        let left = left_without_flushed_names(seed, |refuge| {
            refuge.rename(&at("a"), &at("b")).unwrap();
            refuge.rename(&at("b"), &at("c")).unwrap();
            // Its old name goes to another one.
            let file = refuge.create(&at("a"), 0).unwrap();
            file.write_at(0, &[2; 50]).unwrap();
            file.sync().unwrap();
        });
        let should = [
            ("a".to_owned(), vec![2; 50]),
            ("c".to_owned(), vec![1; 8192]),
        ];
        assert!(left == BTreeMap::from(should), "seed {seed}");
    });
}

/// A snapshot is large, and its folder is flushed when it is whole.
#[test]
fn a_large_new_file_does_not_stay_in_memory() {
    let machine = Machine::new(15);
    let (refuge, _lock) = machine.locked(RefugeSettings {
        max_bytes: 1024 * 1024,
        ..machine.settings()
    });
    let file = refuge.create(&at("large"), 0).unwrap();
    let part = 32 * 1024;
    for n in 0..100 {
        file.write_at(n * part, &vec![n as u8; part as usize])
            .unwrap();
    }
    refuge.leave_disk("a test");
    let state = refuge.state();
    assert!(state.bytes < 400 * 1024, "{} bytes", state.bytes);
    let whole = read_whole(&*file);
    assert!(whole
        .chunks(part as usize)
        .zip(0u8..)
        .all(|(is, n)| is.iter().all(|b| *b == n)));
}

#[test]
fn a_rename_that_hangs_when_the_disk_is_left_is_done() {
    for (seed, with_the_disk) in (0..20).zip([true, false].into_iter().cycle()) {
        let machine = Machine::new(seed);
        let (refuge, lock) = machine.locked(machine.settings());
        drop(with_a(&refuge));
        let file = refuge.create(&at("b"), 0).unwrap();
        file.write_at(0, &[2; 100]).unwrap();
        file.sync().unwrap();
        refuge.sync_dir(&home()).unwrap();
        // It has something that the journal has to name.
        file.write_at(0, &[3; 10]).unwrap();
        drop(file);
        machine.disk.set_away(Away::Hangs);
        std::thread::scope(|scope| {
            let rename = scope.spawn(|| refuge.rename(&at("a"), &at("b")));
            until("the rename does not begin", || {
                refuge.inner_state_has_a_rename()
            });
            refuge.leave_disk_at_once("a test");
            assert!(!refuge.exists(&at("a")).unwrap());
            machine.disk.set_away(Away::No);
            rename.join().unwrap().unwrap();
        });
        drop((lock, refuge));
        if with_the_disk {
            machine.disk.crash();
        } else {
            machine.disk.kill();
        }
        let (refuge, _lock) = machine.locked(machine.settings());
        assert!(!refuge.exists(&at("a")).unwrap());
        let b = refuge.open(&at("b")).unwrap();
        assert_eq!(read_whole(&*b), [1; 8192], "seed {seed}");
    }
}

#[test]
fn a_folder_that_never_kept_its_id_finds_its_journal() {
    seeds::play(&seeds::and_new(0..20), |seed| {
        let machine = Machine::new(seed);
        machine.disk.fail_next_sync(&home());
        // The first start fails, and the system shows an id that is not on the disk.
        let refuge = machine.refuge();
        refuge.create_dir_all(&home()).unwrap();
        assert!(refuge.lock(&home()).is_err());
        drop(refuge);
        machine.disk.kill();

        let (refuge, lock) = machine.locked(machine.settings());
        refuge.leave_disk("a test");
        with_a(&refuge);
        drop((lock, refuge));
        machine.disk.crash();
        let (refuge, _lock) = machine.locked(machine.settings());
        assert!(refuge.found_journal(), "seed {seed}");
        let a = refuge.open(&at("a")).unwrap();
        assert_eq!(read_whole(&*a), [1; 8192]);
    });
}

#[test]
fn flushes_of_the_folder_at_once_do_not_hide_that_one_failed() {
    seeds::play(&seeds::and_new(0..100), |seed| {
        let machine = Machine::new(seed);
        let (refuge, lock) = machine.locked(machine.settings());
        machine.disk.fail_next_sync(&home());
        std::thread::scope(|scope| {
            for name in ["a", "b", "c"] {
                let refuge = &refuge;
                scope.spawn(move || {
                    let file = refuge.create(&at(name), 0).unwrap();
                    file.write_at(0, name.as_bytes()).unwrap();
                    file.sync().unwrap();
                    refuge.sync_dir(&home()).unwrap();
                });
            }
        });
        assert_eq!(refuge.state().ground, Ground::Memory);
        if seed % 2 == 0 {
            refuge.try_disk();
            assert_eq!(refuge.state().ground, Ground::Disk);
        }
        drop((lock, refuge));
        machine.disk.crash();
        let (refuge, _lock) = machine.locked(machine.settings());
        for name in ["a", "b", "c"] {
            let file = refuge.open(&at(name)).unwrap();
            assert_eq!(read_whole(&*file), name.as_bytes(), "seed {seed}");
        }
    });
}

#[test]
fn a_start_answers_for_what_the_process_before_left_in_the_cache() {
    seeds::play(&seeds::and_new(0..20), |seed| {
        let machine = Machine::new(seed);
        let (refuge, lock) = machine.locked(machine.settings());
        let file = with_a(&refuge);
        file.write_at(0, &[5; 8192]).unwrap();
        until("the write is not done", || {
            let there = machine.disk.boot().open(&at("a"));
            there.is_ok_and(|a| read_whole(&*a) == [5; 8192])
        });
        machine.disk.kill();
        // A killed process does not tidy up: that would leave a journal.
        std::mem::forget((file, lock, refuge));
        assert_eq!(machine.journals(), 0);

        let (refuge, lock) = machine.locked(machine.settings());
        let file = refuge.open(&at("a")).unwrap();
        assert_eq!(read_whole(&*file), [5; 8192]);
        machine.disk.fail_next_sync(&at("a"));
        file.sync().unwrap();
        assert_eq!(refuge.state().ground, Ground::Memory);
        drop((file, lock, refuge));
        machine.disk.crash();
        let (refuge, _lock) = machine.locked(machine.settings());
        let file = refuge.open(&at("a")).unwrap();
        assert_eq!(read_whole(&*file), [5; 8192], "seed {seed}");
    });
}

/// A flush of the folder fails in the middle of catching up, the process is killed,
/// a start is cut short by one more fault, and then the disk loses its power.
#[test]
fn a_round_that_is_done_again_after_failed_flushes_loses_nothing() {
    seeds::play(&seeds::and_new(0..400), |seed| {
        let machine = Machine::new(seed);
        let mut random = Random(seed);
        let (refuge, lock) = machine.locked(machine.settings());
        drop(with_a(&refuge));
        refuge.leave_disk("a test");
        refuge.rename(&at("a"), &at("b")).unwrap();
        let file = refuge.create(&at("c"), 0).unwrap();
        file.write_at(0, &[3; 100]).unwrap();
        file.sync().unwrap();
        let often = |sync_fails| Faults {
            sync_fails,
            ..Faults::default()
        };
        machine.disk.set_faults(often(1500));
        refuge.try_disk();
        machine.disk.set_faults(Faults::default());
        drop((file, lock, refuge));
        machine.disk.kill();
        for _ in 0..random.below(3) {
            machine.disk.set_faults(often(1000));
            let refuge = machine.refuge();
            let started = refuge
                .create_dir_all(&home())
                .and_then(|()| refuge.lock(&home()));
            machine.disk.set_faults(Faults::default());
            if started.is_ok() {
                refuge.try_disk();
            }
            drop((started, refuge));
            machine.disk.kill();
        }
        machine.disk.crash();
        let (refuge, _lock) = machine.locked(machine.settings());
        let names = refuge.list(&home()).unwrap();
        assert_eq!(names, [at("b"), at("c")], "seed {seed}");
        for (name, should) in [("b", vec![1; 8192]), ("c", vec![3; 100])] {
            let file = refuge.open(&at(name)).unwrap();
            assert!(read_whole(&*file) == should, "seed {seed}: {name}");
        }
    });
}

#[test]
fn a_folder_stays_locked_while_a_call_of_a_failed_start_hangs() {
    let machine = Machine::new(21);
    let refuge = Refuge::new(
        machine.disk.boot(),
        RefugeSettings {
            stall: Duration::from_millis(20),
            ..machine.settings()
        },
    );
    refuge.create_dir_all(&home()).unwrap();
    machine.disk.set_away(Away::SyncsHang);
    assert!(refuge.lock(&home()).is_err());
    let again = refuge.lock(&home()).err();
    assert!(matches!(again, Some(LogError::Locked(_))), "{again:?}");
    machine.disk.set_away(Away::No);
    until("the folder stays locked", || refuge.lock(&home()).is_ok());
}

#[test]
fn a_journal_without_changes_is_found_too() {
    let machine = Machine::new(11);
    let (refuge, lock) = machine.locked(machine.settings());
    with_a(&refuge);
    refuge.leave_disk("a test");
    drop((lock, refuge));
    machine.disk.kill();
    let (refuge, _lock) = machine.locked(machine.settings());
    assert!(refuge.found_journal() && refuge.stands() != 0);
    refuge.try_disk();
    assert_eq!((refuge.stands(), machine.journals()), (0, 0));
}

/// Stops the disk in the middle of each call of catching up, one after the
/// other. `then` looks at what is left. Answers how many calls there were.
fn stopped_at_every_step(then: impl Fn(Machine, Vec<Frame>, usize)) -> u64 {
    for step in 0.. {
        let machine = Machine::new(1000 + step);
        let (refuge, folder, frames, safe) = on_memory(&machine);
        machine.disk.stop_after(step);
        refuge.try_disk();
        if !machine.disk.has_stopped() {
            assert_eq!(refuge.state().ground, Ground::Disk);
            drop((folder, refuge));
            check_bare(&machine, &frames);
            return step;
        }
        assert_ne!(refuge.stands(), 0, "step {step}");
        drop((folder, refuge));
        then(machine, frames, safe);
    }
    0
}

#[test]
fn a_process_killed_at_any_step_of_catching_up_loses_nothing() {
    ended_at_any_step_of_catching_up(SimDisk::kill);
}

#[test]
fn a_disk_without_power_at_any_step_of_catching_up_loses_nothing() {
    ended_at_any_step_of_catching_up(SimDisk::crash);
}

fn ended_at_any_step_of_catching_up(end: impl Fn(&SimDisk)) {
    let steps = stopped_at_every_step(|machine, mut frames, _| {
        end(&machine.disk);
        let refuge = machine.refuge();
        let (mut folder, opened) = open(&refuge).unwrap();
        assert!(refuge.found_journal());
        assert!(opened.damage.is_empty());
        assert!(read_all(&folder.reader()) == frames);
        frames.extend(add_synced(&mut folder, 3, 300));
        refuge.try_disk();
        assert_eq!(
            refuge.state().ground,
            Ground::Disk,
            "{}",
            refuge.state().why
        );
        drop((folder, refuge));
        check_bare(&machine, &frames);
    });
    assert!(steps > 50, "only {steps} steps");
}

#[test]
fn a_machine_lost_at_any_step_of_catching_up_leaves_an_older_whole_store() {
    let whole = std::cell::Cell::new(0);
    stopped_at_every_step(|machine, frames, safe| {
        machine.disk.crash();
        let machine = Machine {
            disk: machine.disk,
            memory: TempDir::new().unwrap(),
        };
        let refuge = machine.refuge();
        let (mut folder, opened) = open(&refuge).unwrap();
        // Nobody may take this for all there was.
        assert!(!refuge.found_journal());
        assert!(opened.damage.is_empty());
        let mut left = read_all(&folder.reader());
        assert!(left.len() >= safe && left == frames[..left.len()]);
        whole.set(whole.get() + usize::from(left.len() == frames.len()));
        left.extend(add_synced(&mut folder, 3, 300));
        assert_eq!(refuge.state().ground, Ground::Disk);
        drop((folder, refuge));
        check_bare(&machine, &left);
    });
    let whole = whole.get();
    assert!(
        whole > 10,
        "a round that has its records is done to its end"
    );
}

#[test]
fn a_machine_lost_on_memory_leaves_an_older_whole_store() {
    seeds::play(&seeds::and_new(0..30), |seed| {
        let machine = Machine::new(seed);
        let refuge = machine.refuge();
        let (mut folder, _) = open(&refuge).unwrap();
        let mut frames = Vec::new();
        while folder.log_files().len() < 3 {
            frames.extend(add_synced(&mut folder, 1, 300));
        }
        let safe = frames.len();
        let name = format!("log-{:020}", folder.log_files().last().unwrap().number);
        machine.disk.fail_next_sync(&at(&name));
        frames.extend(add_synced(&mut folder, 20, 300));
        assert_eq!(refuge.state().ground, Ground::Memory);
        drop((folder, refuge));
        machine.disk.crash();
        let (folder, opened) = open_with(&machine.disk, SMALL).unwrap();
        assert!(opened.damage.is_empty(), "seed {seed}");
        let left = read_all(&folder.reader());
        assert!(left.len() >= safe && left == frames[..left.len()]);
    });
}

#[test]
fn a_store_goes_on_through_every_outage_while_it_is_written() {
    let machine = Machine::new(12);
    let refuge = Refuge::new(
        machine.disk.boot(),
        RefugeSettings {
            probe: Duration::from_millis(5),
            ..machine.settings()
        },
    );
    let disk: Arc<dyn Disk> = Arc::<Refuge>::clone(&refuge);
    let options = Options {
        log_file_bytes: 64 * 1024,
    };
    let (mut folder, _) = Folder::open(disk, &home(), options.clone()).unwrap();
    let stop = AtomicBool::new(false);
    let frames = std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut frames = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                frames.extend(add_synced(&mut folder, 1, 200));
                // About as fast as a disk.
                std::thread::sleep(Duration::from_micros(200));
            }
            frames
        });
        for outage in 1..=4 {
            machine.disk.set_away(Away::Gone);
            until("the disk is not left", || refuge.stands() != 0);
            machine.disk.set_away(Away::No);
            until("the disk does not catch up", || refuge.stands() == 0);
            assert_eq!(refuge.state().times, outage);
        }
        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap()
    });
    assert_eq!(folder.failed(), None);
    assert!(read_all(&folder.reader()) == frames);
    drop((folder, refuge));
    machine.disk.crash();
    let (folder, opened) = open_with(&machine.disk, options).unwrap();
    assert!(opened.damage.is_empty());
    assert!(read_all(&folder.reader()) == frames);
}

/// One flush takes a fifth of what is too long, and the way back needs more
/// than five of them while changes wait.
#[test]
fn a_disk_that_is_only_slow_gets_the_store_back_while_it_is_written() {
    let machine = Machine::new(14);
    let refuge = Refuge::new(
        machine.disk.boot(),
        RefugeSettings {
            probe: Duration::from_millis(5),
            stall: Duration::from_millis(200),
            ..machine.settings()
        },
    );
    let disk: Arc<dyn Disk> = Arc::<Refuge>::clone(&refuge);
    let (mut folder, _) = Folder::open(disk, &home(), SMALL).unwrap();
    let mut frames = add_synced(&mut folder, 3, 200);
    refuge.leave_disk("a test");
    machine.disk.set_slow(Duration::from_millis(40));
    let begin = Instant::now();
    // It writes all the time, so that something waits in every pause, and slower than the
    // disk: one that gets more than it can take stays behind, and that is right.
    while refuge.stands() != 0 {
        frames.extend(add_synced(&mut folder, 1, 20));
        std::thread::sleep(Duration::from_millis(5));
        let state = refuge.state();
        assert!(begin.elapsed() < Duration::from_secs(20), "{state:?}");
    }
    machine.disk.set_slow(Duration::ZERO);
    frames.extend(add_synced(&mut folder, 3, 200));
    drop((folder, refuge));
    machine.disk.crash();
    let (folder, opened) = open_with(&machine.disk, SMALL).unwrap();
    assert!(opened.damage.is_empty());
    assert!(read_all(&folder.reader()) == frames);
}

#[test]
fn a_store_on_the_disk_of_this_machine_goes_there_and_back() {
    let machine = Machine::new(13);
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("store");
    let refuge = Refuge::new(RealDisk::new(), machine.settings());
    let disk: Arc<dyn Disk> = Arc::<Refuge>::clone(&refuge);
    let (mut store, _) = Folder::open(disk, &path, SMALL).unwrap();
    let mut frames = add_synced(&mut store, 5, 300);
    refuge.leave_disk("a test");
    frames.extend(add_synced(&mut store, 20, 300));
    assert_eq!(machine.journals(), 1);
    refuge.try_disk();
    assert_eq!(
        refuge.state().ground,
        Ground::Disk,
        "{}",
        refuge.state().why
    );
    assert_eq!(machine.journals(), 0);
    frames.extend(add_synced(&mut store, 5, 300));
    assert!(read_all(&store.reader()) == frames);
    drop((store, refuge));
    let (store, opened) = Folder::open(RealDisk::new(), &path, SMALL).unwrap();
    assert!(opened.damage.is_empty());
    assert!(read_all(&store.reader()) == frames);
}

// ---- a long walk ----

const ROUGH: Faults = Faults {
    sync_fails: 300,
    write_fails: 100,
    read_fails: 100,
    rename_fails: 200,
    sync_lies: 0,
    bit_flips: 0,
};

/// One process of the walk and the files it has open.
struct Life {
    files: BTreeMap<String, Arc<dyn DiskFile>>,
    lock: Box<dyn DiskLock>,
    refuge: Arc<Refuge>,
}

impl Life {
    fn new(machine: &Machine) -> Self {
        loop {
            let refuge = machine.refuge();
            refuge.create_dir_all(&home()).unwrap();
            match refuge.lock(&home()) {
                Ok(lock) => {
                    return Self {
                        files: BTreeMap::new(),
                        lock,
                        refuge,
                    }
                }
                // A start that fails can be tried again.
                Err(LogError::Disk { .. }) => {}
                Err(error) => panic!("{error}"),
            }
        }
    }

    fn file(&mut self, name: &str) -> Arc<dyn DiskFile> {
        let refuge = &self.refuge;
        let open = || refuge.open(&at(name)).unwrap();
        let file = self.files.entry(name.to_owned()).or_insert_with(open);
        Arc::clone(file)
    }

    /// The process ends, and another one starts. What the first one gave to the system
    /// is still there. Or the disk loses its power too, and only the memory stays.
    fn ends(self, machine: &Machine, random: &mut Random) -> Self {
        // Also with a disk that stopped in the middle of the last flush.
        let on_memory = self.refuge.stands() != 0;
        drop(self.files);
        drop(self.lock);
        drop(self.refuge);
        let end = |random: &mut Random| {
            if on_memory && random.below(2) == 0 {
                machine.disk.crash();
            } else {
                machine.disk.kill();
            }
        };
        end(random);
        if !on_memory {
            // A flush that fails here would lose what only the system has.
            machine.disk.forget_faults();
            return Self::new(machine);
        }
        // Starts that are cut short change nothing.
        for _ in 0..random.below(4) {
            machine.disk.set_faults(ROUGH);
            if random.below(2) == 0 {
                machine.disk.stop_after(random.below(100));
            }
            let refuge = machine.refuge();
            let started = refuge
                .create_dir_all(&home())
                .and_then(|()| refuge.lock(&home()));
            if let Err(error) = &started {
                assert!(matches!(error, LogError::Disk { .. }), "{error}");
            }
            drop((started, refuge));
            machine.disk.set_faults(Faults::default());
            end(random);
        }
        let new = Self::new(machine);
        assert!(new.refuge.found_journal());
        new
    }

    fn check(&mut self, plain: &BTreeMap<String, Vec<u8>>, random: &mut Random) {
        let names: Vec<PathBuf> = plain.keys().map(|name| at(name)).collect();
        assert_eq!(self.refuge.list(&home()).unwrap(), names);
        for (name, bytes) in plain {
            let file = self.file(name);
            assert_eq!(file.len().unwrap(), bytes.len() as u64, "{name}");
            let from = random.below(bytes.len() as u64 + 1) as usize;
            let to = from + random.below((bytes.len() - from) as u64 + 1) as usize;
            let mut read = vec![0; to - from];
            if random.below(2) == 0 {
                file.read_at(from as u64, &mut read).unwrap();
            } else {
                file.read_at_uncached(from as u64, &mut read).unwrap();
            }
            assert!(read == bytes[from..to], "{name}, {from} to {to}");
        }
    }
}

fn walk(seed: u64) {
    let machine = Machine::new(seed);
    let mut random = Random(seed);
    // The files as a perfect disk would have them.
    let mut plain: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut life = Life::new(&machine);
    for _ in 0..400 {
        let name = format!("f{}", random.below(5));
        let there = plain.contains_key(&name);
        match random.below(20) {
            0..=3 if !there => {
                let size = random.below(3) * 3000;
                let file = life.refuge.create(&at(&name), size).unwrap();
                life.files.insert(name.clone(), file);
                plain.insert(name, vec![0; size as usize]);
            }
            0..=9 if there => {
                let length = plain[&name].len() as u64;
                let from = random.below(length + 1);
                let bytes = vec![random.below(256) as u8; random.below(5000) as usize];
                life.file(&name).write_at(from, &bytes).unwrap();
                let end = from as usize + bytes.len();
                let known = plain.get_mut(&name).unwrap();
                known.resize(known.len().max(end), 0);
                known[from as usize..end].copy_from_slice(&bytes);
            }
            10..=11 if there => life.file(&name).sync().unwrap(),
            12 => life.refuge.sync_dir(&home()).unwrap(),
            13 if there => {
                let to = format!("f{}", random.below(5));
                life.refuge.rename(&at(&name), &at(&to)).unwrap();
                let bytes = plain.remove(&name).unwrap();
                let file = life.files.remove(&name);
                life.files.remove(&to);
                life.files.extend(file.map(|file| (to.clone(), file)));
                plain.insert(to, bytes);
            }
            14 if there => {
                life.refuge.remove(&at(&name)).unwrap();
                life.files.remove(&name);
                plain.remove(&name);
            }
            15 if there => {
                // Files are closed and opened again too.
                life.files.remove(&name);
            }
            16 => machine.disk.fail_next_sync(&match random.below(2) {
                0 => home(),
                _ => at(&name),
            }),
            17..=18 => {
                machine.disk.set_faults(ROUGH);
                if life.refuge.stands() != 0 && random.below(4) == 0 {
                    machine.disk.stop_after(random.below(120));
                }
                life.refuge.try_disk();
                machine.disk.set_faults(Faults::default());
                machine.disk.go_on();
                if machine.disk.has_stopped() {
                    life = life.ends(&machine, &mut random);
                }
            }
            19 => match random.below(6) {
                0..=1 => {
                    life.refuge.leave_disk("a test");
                    life = life.ends(&machine, &mut random);
                }
                2 => life = life.ends(&machine, &mut random),
                _ => life.refuge.leave_disk("a test"),
            },
            _ => {}
        }
        life.check(&plain, &mut random);
    }
    machine.disk.forget_faults();
    // Faults that still wait are used up here.
    until("the disk does not catch up", || {
        if life.refuge.stands() == 0 {
            life.refuge.leave_disk("the last time");
        }
        life.refuge.try_disk();
        life.refuge.stands() == 0
    });
    drop(life);
    machine.disk.crash();
    let disk = machine.disk.boot();
    let there = disk.list(&home()).unwrap();
    let names = there.iter().filter_map(|path| path.file_name()?.to_str());
    let names: Vec<&str> = names.filter(|name| !name.starts_with("refuge.")).collect();
    assert_eq!(names, plain.keys().collect::<Vec<_>>(), "seed {seed}");
    for (name, bytes) in &plain {
        let file = disk.open(&at(name)).unwrap();
        assert!(read_whole(&*file) == *bytes, "seed {seed}: {name}");
    }
}

#[test]
fn a_long_walk_reads_like_a_perfect_disk() {
    seeds::play(&seeds::and_new(0..60), walk);
}

#[test]
#[ignore = "two minutes"]
fn many_long_walks_read_like_a_perfect_disk() {
    seeds::play(&seeds::only_new(3_000), walk);
}
