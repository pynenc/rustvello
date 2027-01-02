//! One test per rule of the files, on the simulated disk, and a long walk of
//! random calls and crashes that is compared with a simple model.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::disk::{Disk, DiskFile, RealDisk};
use crate::error::{LogError, LogResult};
use crate::folder::{Facts, Folder, Kind, Naming, Opened, Options, Reader, SnapshotNote};
use crate::frame::{End, Frame, Head};
use crate::log::{index_name, log_name};
use crate::seeds;
use crate::sim::{Faults, Random, SimDisk};

pub(crate) const SMALL: Options = Options {
    log_file_bytes: 4096,
};
pub(crate) const MIB: u64 = 1024 * 1024;

pub(crate) fn home() -> PathBuf {
    PathBuf::from("/data/store")
}

pub(crate) fn at(name: &str) -> PathBuf {
    home().join(name)
}

pub(crate) fn open_with(disk: &SimDisk, options: Options) -> LogResult<(Folder, Opened)> {
    Folder::open(disk.boot(), &home(), options)
}

pub(crate) fn open(disk: &SimDisk) -> (Folder, Opened) {
    open_with(disk, SMALL).unwrap()
}

pub(crate) fn frame_after(end: End, bodies: &[u8]) -> Frame {
    let head = Head {
        position: end.position + 1,
        prev: end.hash,
        epoch: 1,
        accepted: end.position,
        ..Head::default()
    };
    Frame::new(
        head,
        format!("change {}", end.position + 1).as_bytes(),
        bodies,
    )
}

/// Appends a frame with `size` bytes of bodies.
pub(crate) fn add(folder: &mut Folder, size: usize) -> Frame {
    let end = folder.end();
    let bodies: Vec<u8> = (0..size)
        .map(|n| (n as u64 * 7 + end.position) as u8)
        .collect();
    let frame = frame_after(end, &bodies);
    folder.append(&frame).unwrap();
    frame
}

pub(crate) fn add_synced(folder: &mut Folder, count: usize, size: usize) -> Vec<Frame> {
    (0..count)
        .map(|_| {
            let frame = add(folder, size);
            folder.sync().unwrap();
            frame
        })
        .collect()
}

pub(crate) fn read_all(reader: &Reader) -> Vec<Frame> {
    reader
        .frames(reader.first())
        .collect::<LogResult<_>>()
        .unwrap()
}

pub(crate) fn put_file(folder: &mut Folder, kind: Kind, name: &str, bytes: &[u8]) -> LogResult<()> {
    let mut file = folder.new_file()?;
    file.write(bytes)?;
    file.finish()?;
    folder.adopt(file, kind, name, Vec::new())
}

fn is_disk(error: &LogError) -> bool {
    matches!(error, LogError::Disk { .. })
}

pub(crate) fn is_damage<T>(result: &LogResult<T>) -> bool {
    matches!(result, Err(LogError::Damage { .. }))
}

// ---- rule 8: one process per folder ----

#[test]
fn one_process_per_folder_until_it_ends_or_crashes() {
    let disk = SimDisk::new(1);
    let (folder, _) = open(&disk);
    assert!(matches!(open_with(&disk, SMALL), Err(LogError::Locked(_))));
    drop(folder);
    let (folder, _) = open(&disk);
    disk.crash();
    let (_again, _) = open(&disk);
    drop(folder);
    // The dead process does not release the lock of the living one.
    assert!(matches!(open_with(&disk, SMALL), Err(LogError::Locked(_))));
}

#[test]
fn a_network_file_system_is_refused() {
    let disk = SimDisk::new(1);
    disk.set_network(Path::new("/data"));
    assert!(matches!(
        open_with(&disk, SMALL),
        Err(LogError::NetworkDisk(_))
    ));
}

// ---- rule 9: the log is a chain ----

#[test]
fn a_frame_is_appended_only_onto_the_hash_it_names() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    assert_eq!(folder.end(), End::default());
    let first = add(&mut folder, 10);
    let end = folder.end();
    let wrong_hash = frame_after(
        End {
            hash: [1; 16],
            ..end
        },
        b"",
    );
    let gap = frame_after(
        End {
            position: 2,
            hash: end.hash,
        },
        b"",
    );
    for frame in [&wrong_hash, &gap, &first] {
        assert_eq!(
            folder.append(frame),
            Err(LogError::NotNext {
                position: frame.head.position,
                end: 1
            })
        );
    }
    // A refused frame harms nothing.
    add(&mut folder, 10);
    folder.sync().unwrap();
    assert_eq!(folder.end().position, 2);
}

#[test]
fn a_frame_of_another_store_is_refused() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    folder
        .set_facts(Facts {
            store: Some([9; 16]),
            ..Facts::default()
        })
        .unwrap();
    let frame = frame_after(End::default(), b"");
    assert!(matches!(folder.append(&frame), Err(LogError::Refused(_))));
}

// ---- rules 2 and 19: only what is synced counts, and an error is final ----

#[test]
fn what_was_synced_survives_every_crash() {
    seeds::play(&seeds::and_new(0..100), |seed| {
        let disk = SimDisk::new(seed);
        let (mut folder, _) = open(&disk);
        let mut frames = add_synced(&mut folder, 5, 700);
        frames.push(add(&mut folder, 300));
        frames.push(add(&mut folder, 1500));
        disk.crash();
        let (folder, opened) = open(&disk);
        assert_eq!(opened.damage, vec![], "seed {seed}");
        let found = read_all(&folder.reader());
        assert!(found.len() >= 5, "seed {seed}: a synced frame is gone");
        assert_eq!(found[..], frames[..found.len()], "seed {seed}");
    });
}

#[test]
fn an_error_of_a_sync_is_final_and_the_cache_is_not_believed_afterwards() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let frames = add_synced(&mut folder, 2, 100);
    add(&mut folder, 100);
    disk.fail_next_sync(&at(&log_name(1)));
    let error = folder.sync().unwrap_err();
    assert!(is_disk(&error));
    assert_eq!(folder.sync().unwrap_err(), error);
    assert_eq!(
        folder.append(&frame_after(folder.end(), b"")),
        Err(error.clone())
    );
    assert_eq!(
        folder.set_facts(Facts {
            epoch: 3,
            ..Facts::default()
        }),
        Err(error.clone())
    );
    assert_eq!(folder.set_aside_after(1), Err(error.clone()));
    assert_eq!(folder.failed(), Some(&error));
    // Reads go on, and the machine too: its cache still shows the lost frame.
    assert!(folder.reader().frame(3).unwrap().is_some());
    drop(folder);
    disk.kill();
    let (folder, opened) = open(&disk);
    assert_eq!(opened.damage, vec![]);
    assert_eq!(read_all(&folder.reader()), frames);
}

#[test]
fn an_error_of_a_write_is_final() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let frames = add_synced(&mut folder, 1, 100);
    disk.fail_next_write(&at(&log_name(1)));
    let error = folder
        .append(&frame_after(folder.end(), &[7; 900]))
        .unwrap_err();
    assert!(is_disk(&error));
    assert_eq!(
        folder.append(&frame_after(folder.end(), b"")),
        Err(error.clone())
    );
    assert_eq!(folder.sync(), Err(error));
    drop(folder);
    disk.crash();
    let (mut folder, opened) = open(&disk);
    assert_eq!(opened.damage, vec![]);
    assert_eq!(read_all(&folder.reader()), frames);
    add_synced(&mut folder, 1, 10);
}

#[test]
fn an_error_of_the_list_is_final_too() {
    for name in ["list.a", "list.b"] {
        let disk = SimDisk::new(1);
        let (mut folder, _) = open(&disk);
        add_synced(&mut folder, 1, 100);
        disk.fail_next_sync(&at(name));
        let facts = Facts {
            epoch: 5,
            ..Facts::default()
        };
        assert!(folder.set_facts(facts).is_err());
        assert!(folder.append(&frame_after(folder.end(), b"")).is_err());
        drop(folder);
        disk.crash();
        let (folder, _) = open(&disk);
        assert_eq!(folder.end().position, 1);
        assert!([0, 5].contains(&folder.facts().epoch));
    }
}

#[test]
fn a_full_disk_is_told_and_not_final() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    add_synced(&mut folder, 2, 1000);
    let used = (1 << 50) - disk.boot().free(&home()).unwrap();
    disk.set_room(used + 100);
    let next = frame_after(folder.end(), &[1; 3000]);
    assert!(matches!(folder.append(&next), Err(LogError::Full(_))));
    assert_eq!(folder.failed(), None);
    assert_eq!(folder.end().position, 2);
    disk.set_room(MIB);
    folder.append(&next).unwrap();
    folder.sync().unwrap();
    drop(folder);
    disk.crash();
    assert_eq!(open(&disk).0.end(), next.end());
}

#[test]
fn too_many_open_files_are_told_and_not_final() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    add_synced(&mut folder, 2, 1000);
    disk.set_no_handles(true);
    // It needs the next log file.
    let next = frame_after(folder.end(), &[1; 3000]);
    let none_left = folder.append(&next);
    assert!(matches!(none_left, Err(LogError::NoHandles(_))));
    assert!(none_left.is_err_and(|error| error.is_for_now()));
    disk.set_no_handles(false);
    folder.append(&next).unwrap();
    folder.sync().unwrap();
    assert_eq!((folder.failed(), folder.end().position), (None, 3));
}

// ---- rule 20: whole or absent, and no silent cut ----

#[test]
fn an_unfinished_frame_at_the_end_is_dropped_and_told_and_never_written_over() {
    let mut cut = 0;
    for seed in 0..100 {
        let disk = SimDisk::new(seed);
        let (mut folder, _) = open_with(
            &disk,
            Options {
                log_file_bytes: 64 * 1024,
            },
        )
        .unwrap();
        let synced = add_synced(&mut folder, 2, 500);
        let unsynced = add(&mut folder, 9000);
        disk.crash();
        let before = disk.on_disk(&at(&log_name(1))).unwrap();
        let (mut folder, opened) = open(&disk);
        assert_eq!(opened.damage, vec![], "seed {seed}");
        if folder.end() == unsynced.end() {
            assert!(!opened.cut_end);
            continue;
        }
        assert_eq!(read_all(&folder.reader()), synced, "seed {seed}");
        if opened.cut_end {
            cut += 1;
            add_synced(&mut folder, 1, 100);
            assert_eq!(folder.log_files().len(), 2, "seed {seed}");
            assert_eq!(disk.on_disk(&at(&log_name(1))).unwrap(), before);
            drop(folder);
            disk.crash();
            let (folder, opened) = open(&disk);
            assert_eq!((folder.end().position, opened), (3, Opened::default()));
        }
    }
    assert!(cut > 20, "only {cut} crashes left an unfinished frame");
}

/// Bytes where the slot of each frame begins, for frames of one size.
pub(crate) fn slot_of(nth: u64, frame: &Frame) -> u64 {
    (64 + frame.bytes().len() as u64).next_multiple_of(64) * nth
}

#[test]
fn damage_before_a_synced_frame_is_reported_and_not_cut() {
    let big = Options {
        log_file_bytes: 64 * 1024,
    };
    // Damage in the slot, the header, the bodies, the changes of frame 3.
    let length = {
        let disk = SimDisk::new(1);
        let (mut folder, _) = open(&disk);
        add(&mut folder, 200).bytes().len() as u64
    };
    for place in [0, 20, 60, 64, 70, 100, 64 + 144, 64 + length - 1] {
        let disk = SimDisk::new(1);
        let (mut folder, _) = open_with(&disk, big.clone()).unwrap();
        let frames = add_synced(&mut folder, 5, 200);
        drop(folder);
        disk.kill();
        assert!(disk.flip_bit(&at(&log_name(1)), slot_of(2, &frames[0]) + place, 3));
        for _ in 0..2 {
            // Told again at every start, not only at the first.
            let (folder, opened) = open_with(&disk, big.clone()).unwrap();
            assert_eq!(opened.damage, vec![(1, 3)], "byte {place}");
            assert!(!opened.cut_end);
            assert_eq!(folder.end(), frames[4].end());
            let reader = folder.reader();
            assert!(is_damage(&reader.frame(3)), "byte {place}");
            assert!(is_damage(&reader.body(3, 0, 1)));
            for n in [0, 1, 3, 4] {
                assert_eq!(
                    reader.frame(n as u64 + 1).unwrap().as_ref(),
                    Some(&frames[n])
                );
            }
            let read: Vec<_> = reader.frames(1).collect();
            assert_eq!(read.len(), 3);
            assert!(is_damage(&read[2]));
            assert_eq!(reader.frames(4).count(), 2);
        }
    }
}

#[test]
fn a_hole_of_zeros_before_synced_frames_is_damage_and_no_end() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let frames = add_synced(&mut folder, 5, 200);
    drop(folder);
    disk.kill();
    let hole = slot_of(1, &frames[0]);
    let size = (slot_of(4, &frames[0]) - hole) as usize;
    assert!(disk.damage(&at(&log_name(1)), hole, |_| 0, size));
    let (folder, opened) = open(&disk);
    assert_eq!(opened.damage, vec![(1, 2)]);
    assert_eq!(folder.end(), frames[4].end());
    assert!(is_damage(&folder.reader().frame(4)));
}

#[test]
fn damage_in_the_last_synced_frame_is_no_unfinished_write() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let frames = add_synced(&mut folder, 3, 200);
    drop(folder);
    disk.kill();
    assert!(disk.flip_bit(&at(&log_name(1)), slot_of(2, &frames[0]) + 300, 0));
    let (mut folder, opened) = open(&disk);
    assert_eq!(
        opened,
        Opened {
            cut_end: false,
            damage: vec![(1, 3)]
        }
    );
    // The mark after the last sync tells its hash, so the log can go on.
    assert_eq!(folder.end(), frames[2].end());
    assert!(is_damage(&folder.reader().frame(3)));
    add_synced(&mut folder, 1, 10);
    assert_eq!(folder.end().position, 4);
}

#[test]
fn an_accepted_frame_is_never_cut_even_when_nothing_tells_its_hash() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let frames = add_synced(&mut folder, 3, 200);
    let facts = Facts {
        accepted: 3,
        ..Facts::default()
    };
    folder.set_facts(facts).unwrap();
    drop(folder);
    disk.kill();
    let log = at(&log_name(1));
    assert!(disk.flip_bit(&log, slot_of(2, &frames[0]) + 300, 0));
    // The mark is gone too.
    assert!(disk.damage(&log, slot_of(3, &frames[0]), |_| 0, 64));
    for _ in 0..2 {
        let (mut folder, opened) = open(&disk);
        assert_eq!(opened.damage, vec![(1, 3)]);
        assert_eq!(folder.end(), frames[1].end());
        let refused = folder.append(&frames[2]);
        assert!(is_damage(&refused), "the log went on over lost frames");
    }
    // Given up in so many words, the log goes on with the frame from elsewhere.
    let (mut folder, _) = open(&disk);
    folder.set_aside_after(2).unwrap();
    folder.append(&frames[2]).unwrap();
    folder.sync().unwrap();
    drop(folder);
    let (folder, opened) = open(&disk);
    assert_eq!(opened, Opened::default());
    assert_eq!(read_all(&folder.reader()), frames);
}

#[test]
fn a_sync_that_lied_is_found_as_soon_as_a_later_one_was_honest() {
    let mut found = 0;
    for seed in 0..60 {
        let disk = SimDisk::new(seed);
        let (mut folder, _) = open(&disk);
        add_synced(&mut folder, 1, 100);
        add(&mut folder, 1200);
        disk.lie_next_sync(&at(&log_name(1)));
        folder.sync().unwrap();
        // The disk says "done" and the power goes with the next frame on its way.
        let frame = add(&mut folder, 100);
        disk.crash();
        let (folder, opened) = open(&disk);
        if folder.end().position < 2 && opened.damage.is_empty() {
            // Nothing of the later frame arrived: only another place can tell.
            assert!(folder.reader().frame(3).unwrap().is_none());
            continue;
        }
        if folder.end() == frame.end() && !opened.damage.is_empty() {
            assert_eq!(opened.damage, vec![(1, 2)], "seed {seed}");
            found += 1;
        }
    }
    assert!(
        found > 0,
        "no crash left the later frame without the earlier one"
    );
}

#[test]
fn damage_that_a_proven_snapshot_covers_does_not_stop_the_start() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let frames = add_synced(&mut folder, 12, 900);
    let note = SnapshotNote {
        begin: frames[7].end(),
        end: frames[8].end(),
        ..SnapshotNote::default()
    };
    assert_eq!(SnapshotNote::from_bytes(&note.to_bytes()), Some(note));
    let mut file = folder.new_file().unwrap();
    file.write(b"state").unwrap();
    file.finish().unwrap();
    let mut bytes = note.to_bytes();
    bytes.extend_from_slice(b"more of the maker");
    folder.adopt(file, Kind::Snapshot, "8", bytes).unwrap();
    drop(folder);
    disk.kill();
    assert!(disk.flip_bit(&at(&log_name(1)), 400, 0));
    let (mut folder, opened) = open(&disk);
    assert_eq!(
        opened.damage,
        vec![(1, 1)],
        "not proven: everything is checked"
    );
    folder.set_proven(Kind::Snapshot, "8").unwrap();
    drop(folder);
    let reads = disk.counts().bytes_read;
    let (folder, opened) = open(&disk);
    assert_eq!(opened, Opened::default());
    assert!(disk.counts().bytes_read - reads < 300_000);
    assert!(is_damage(&folder.reader().frame(1)));
    assert_eq!(folder.reader().frame(12).unwrap().unwrap(), frames[11]);
}

// ---- rule 21: files grow at the end or are written once ----

#[test]
fn closed_log_files_never_change_and_no_file_is_used_again() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let mut closed: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    for round in 0..12 {
        add_synced(&mut folder, 3, 600);
        if round % 4 == 3 {
            folder.set_aside_after(folder.end().position - 2).unwrap();
        }
        for file in folder.log_files() {
            let bytes = disk.on_disk(&at(&log_name(file.number))).unwrap();
            assert_eq!(bytes.len() as u64, file.size, "made at full size");
            if file.last.is_some() {
                let before = closed.entry(file.number).or_insert_with(|| bytes.clone());
                assert!(*before == bytes, "closed file {} changed", file.number);
            }
        }
    }
    let numbers: Vec<u64> = folder.log_files().iter().map(|f| f.number).collect();
    assert!(numbers.is_sorted_by(|a, b| a < b), "{numbers:?}");
    assert!(closed.len() > 5);
}

#[test]
fn the_list_names_a_file_before_it_gets_a_frame_at_every_crash() {
    // The machine stops at each call of a run that begins several files.
    let mut calls = 0;
    loop {
        let disk = SimDisk::new(calls);
        disk.stop_after(calls);
        let done = (|| -> LogResult<()> {
            let (mut folder, _) = open_with(&disk, SMALL)?;
            for n in 0..6 {
                folder.append(&frame_after(folder.end(), &[n; 1500]))?;
                folder.sync()?;
            }
            folder.remove_log_before(3)?;
            folder.set_aside_after(5)?;
            folder.append(&frame_after(folder.end(), &[9; 5000]))?;
            folder.sync()
        })();
        disk.crash();
        let (folder, opened) =
            open_with(&disk, SMALL).unwrap_or_else(|e| panic!("stopped at call {calls}: {e}"));
        assert_eq!(opened.damage, vec![], "stopped at call {calls}");
        read_all(&folder.reader());
        if done.is_ok() {
            assert_eq!(folder.end().position, 6);
            break;
        }
        calls += 1;
    }
    assert!(calls > 60, "only {calls} calls");
}

#[test]
fn a_file_with_frames_that_no_list_names_stops_the_start() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    add_synced(&mut folder, 1, 100);
    drop(folder);
    let process = disk.boot();
    // Blank: a crash came between its name and the list.
    process.create(&at(&log_name(7)), 4096).unwrap();
    process.create(&at("running"), 10).unwrap();
    drop(open(&disk));
    assert!(!process.exists(&at(&log_name(7))).unwrap());
    assert!(
        process.exists(&at("running")).unwrap(),
        "not ours to delete"
    );
    let file = process.create(&at(&log_name(7)), 4096).unwrap();
    file.write_at(4000, b"x").unwrap();
    let error = open_with(&disk, SMALL).err().unwrap();
    assert!(error.to_string().contains("does not name it"), "{error}");
}

#[test]
fn files_without_any_list_stop_the_start() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    add_synced(&mut folder, 1, 100);
    drop(folder);
    let process = disk.boot();
    process.remove(&at("list.a")).unwrap();
    process.remove(&at("list.b")).unwrap();
    assert!(is_damage(&open_with(&disk, SMALL)));
}

#[test]
fn a_missing_file_of_the_list_is_told() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    add_synced(&mut folder, 6, 1500);
    let files = folder.log_files();
    drop(folder);
    let process = disk.boot();
    process.remove(&at(&log_name(files[1].number))).unwrap();
    let (folder, opened) = open(&disk);
    assert_eq!(opened.damage, vec![(files[1].number, files[1].first)]);
    assert!(is_damage(&folder.reader().frame(files[1].first)));
    let newest = files.last().unwrap().number;
    drop(folder);
    process.remove(&at(&log_name(newest))).unwrap();
    assert!(is_damage(&open_with(&disk, SMALL)));
}

#[test]
fn the_list_is_kept_twice_and_one_good_copy_is_enough() {
    for (damaged, other) in [("list.a", "list.b"), ("list.b", "list.a")] {
        for byte in [0, 9, 30, 60] {
            let disk = SimDisk::new(1);
            let (mut folder, _) = open(&disk);
            let frames = add_synced(&mut folder, 4, 1500);
            let facts = Facts {
                epoch: 77,
                ..Facts::default()
            };
            folder.set_facts(facts.clone()).unwrap();
            drop(folder);
            assert!(disk.flip_bit(&at(damaged), byte, 1));
            let (folder, _) = open(&disk);
            assert_eq!(folder.facts(), &facts);
            assert_eq!(read_all(&folder.reader()), frames);
            drop(folder);
            // Both are good again: now the other one may break.
            assert!(disk.flip_bit(&at(other), byte, 1));
            assert_eq!(open(&disk).0.facts(), &facts);
            assert!(disk.flip_bit(&at("list.a"), byte, 1));
            assert!(disk.flip_bit(&at("list.b"), byte, 1));
            assert!(is_damage(&open_with(&disk, SMALL)));
        }
    }
}

#[test]
fn the_higher_number_of_the_two_lists_wins() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let epoch = |epoch| Facts {
        epoch,
        ..Facts::default()
    };
    folder.set_facts(epoch(1)).unwrap();
    // The first copy gets the change, the second does not.
    disk.fail_next_write(&at("list.b"));
    assert!(folder.set_facts(epoch(2)).is_err());
    drop(folder);
    disk.kill();
    assert_eq!(open(&disk).0.facts().epoch, 2);
}

#[test]
fn a_long_list_is_made_new_and_stays_right() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let mut facts = Facts::default();
    for epoch in 1..=2500 {
        facts.epoch = epoch;
        folder.set_facts(facts.clone()).unwrap();
    }
    drop(folder);
    disk.crash();
    assert_eq!(open(&disk).0.facts().epoch, 2500);
    assert!(disk.on_disk(&at("list.a")).unwrap().len() < 200_000);
}

#[test]
fn a_frame_larger_than_a_log_file_gets_a_file_of_its_own_size() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let mut frames = vec![add(&mut folder, 20_000)];
    frames.push(add(&mut folder, 10));
    frames.push(add(&mut folder, 50_000));
    folder.sync().unwrap();
    frames.push(add(&mut folder, 10));
    folder.sync().unwrap();
    let sizes: Vec<u64> = folder.log_files().iter().map(|f| f.size).collect();
    assert!(sizes[0] > 20_000 && sizes[0] < 21_000, "{sizes:?}");
    assert!(sizes.contains(&4096) && sizes.iter().any(|&s| s > 50_000));
    drop(folder);
    disk.crash();
    assert_eq!(read_all(&open(&disk).0.reader()), frames);
}

#[test]
fn a_frame_set_aside_never_comes_back_and_its_bytes_stay() {
    seeds::play(&seeds::and_new(0..20), |seed| {
        let disk = SimDisk::new(seed);
        let (mut folder, _) = open(&disk);
        let mut frames = add_synced(&mut folder, 9, 900);
        let files: Vec<u64> = folder.log_files().iter().map(|f| f.number).collect();
        folder.set_aside_after(4).unwrap();
        frames.truncate(4);
        assert_eq!(folder.end(), frames[3].end());
        assert_eq!(folder.reader().frame(5).unwrap(), None);
        for number in &files {
            let bytes = disk.on_disk(&at(&log_name(*number))).unwrap();
            assert!(bytes.iter().any(|&b| b != 0));
        }
        disk.crash();
        let (mut folder, opened) = open(&disk);
        assert_eq!(opened, Opened::default());
        assert_eq!(read_all(&folder.reader()), frames);
        // Another history goes on from there.
        let other = frame_after(folder.end(), b"another writer");
        folder.append(&other).unwrap();
        folder.sync().unwrap();
        frames.push(other);
        disk.crash();
        let (mut folder, _) = open(&disk);
        assert_eq!(read_all(&folder.reader()), frames);
        // Everything can be given up, back to the beginning.
        folder.set_aside_after(0).unwrap();
        assert_eq!(folder.end(), End::default());
        add_synced(&mut folder, 1, 10);
        assert!(folder.set_aside_after(9).is_ok());
        assert_eq!(folder.end().position, 1);
    });
}

#[test]
fn facts_are_there_after_a_crash() {
    let disk = SimDisk::new(3);
    let (mut folder, _) = open(&disk);
    let id = folder.id();
    let facts = Facts {
        store: Some([4; 16]),
        epoch: 12,
        accepted: 99,
        format: 2,
        grounds: Vec::new(),
    };
    folder.set_facts(facts.clone()).unwrap();
    let writes = disk.counts().writes;
    folder.set_facts(facts.clone()).unwrap();
    assert_eq!(disk.counts().writes, writes, "nothing new, nothing written");
    disk.crash();
    let (folder, _) = open(&disk);
    assert_eq!((folder.id(), folder.facts()), (id, &facts));
}

// ---- files that are written once ----

#[test]
fn a_named_file_is_there_whole_or_not_at_all() {
    let bytes = vec![7; 10_000];
    let (mut whole, mut absent) = (0, 0);
    for calls in 0..200 {
        let disk = SimDisk::new(calls);
        let (mut folder, _) = open(&disk);
        disk.stop_after(calls % 40);
        let done = put_file(&mut folder, Kind::Payload, "Abc/d", &bytes);
        disk.crash();
        let (folder, _) = open(&disk);
        let reader = folder.reader();
        match reader.file(Kind::Payload, "Abc/d").unwrap() {
            Some(named) => {
                assert_eq!(named.hash, crate::frame::hash(&bytes));
                let read = reader.read_file(Kind::Payload, "Abc/d", 0, 10_000).unwrap();
                assert_eq!(&read[..], &bytes[..]);
                whole += 1;
            }
            None => {
                assert!(done.is_err());
                let left = disk.boot().list(&home()).unwrap();
                assert!(
                    left.iter().all(|p| !p.to_string_lossy().contains("payload")
                        && !p.to_string_lossy().contains("tmp-")),
                    "{left:?}"
                );
                absent += 1;
            }
        }
    }
    assert!(whole > 10 && absent > 10, "{whole} whole, {absent} absent");
}

fn naming(folder: &Folder, name: &str, bytes: &[u8]) -> LogResult<Naming> {
    let mut file = folder.new_file()?;
    file.write(bytes)?;
    file.finish()?;
    let name = name.to_owned();
    Ok(Naming {
        file,
        kind: Kind::Payload,
        name,
        note: Vec::new(),
    })
}

#[test]
fn many_files_get_their_names_with_the_syncs_of_one() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let mut syncs = |count: usize, from: usize| {
        let files: Vec<_> = (from..from + count)
            .map(|n| naming(&folder, &format!("f{n}"), b"some bytes").unwrap())
            .collect();
        let before = disk.counts().syncs;
        folder.adopt_all(files).unwrap();
        disk.counts().syncs - before
    };
    let one = syncs(1, 0);
    assert_eq!(syncs(20, 1), one);
    assert_eq!(folder.files().len(), 21);
    folder.adopt_all(Vec::new()).unwrap();

    // One that is refused: none gets its name, and nothing stays behind.
    let files = ["new", "f3"].map(|name| naming(&folder, name, b"other bytes").unwrap());
    assert!(matches!(
        folder.adopt_all(files.into()),
        Err(LogError::Refused(_))
    ));
    // Twice the same name: fine with the same bytes, refused with others.
    let twice = |bytes: [&[u8]; 2]| bytes.map(|bytes| naming(&folder, "two", bytes).unwrap());
    let (same, other) = (twice([b"a", b"a"]), twice([b"a", b"b"]));
    assert!(folder.adopt_all(other.into()).is_err());
    assert_eq!(folder.files().len(), 21);
    folder.adopt_all(same.into()).unwrap();
    assert_eq!(folder.files().len(), 22);
    disk.crash();
    let (folder, _) = open(&disk);
    assert_eq!(folder.files().len(), 22);
    let left = disk.boot().list(&home()).unwrap();
    assert!(left.iter().all(|p| !p.to_string_lossy().contains("tmp-")));
}

#[test]
fn files_that_are_named_together_are_there_whole_or_not_at_all() {
    let (mut all, mut none) = (0, 0);
    for calls in 0..200 {
        let disk = SimDisk::new(calls);
        let (mut folder, _) = open(&disk);
        let bytes = |n: usize| vec![n as u8; 5_000 + n];
        let files: Vec<_> = (0..6)
            .map(|n| naming(&folder, &format!("f{n}"), &bytes(n)).unwrap())
            .collect();
        disk.stop_after(calls % 20);
        let done = folder.adopt_all(files);
        disk.crash();
        let (folder, _) = open(&disk);
        let there = folder.files().len();
        match there {
            6 => all += 1,
            0 => none += 1,
            some => panic!("{some} of 6 files after {calls} calls"),
        }
        assert!(done.is_err() || there == 6);
        for n in 0..there {
            let size = 5_000 + n;
            let read = folder
                .reader()
                .read_file(Kind::Payload, &format!("f{n}"), 0, size);
            assert_eq!(&read.unwrap()[..], &bytes(n)[..]);
        }
        let left = disk.boot().list(&home()).unwrap();
        let files = left.iter().map(|p| p.to_string_lossy());
        let ours = files.filter(|p| p.contains("payload") || p.contains("tmp-"));
        assert_eq!(ours.count(), there);
    }
    assert!(all > 10 && none > 10, "{all} whole, {none} absent");
}

#[test]
fn an_unfinished_file_or_other_bytes_under_a_name_are_refused() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let mut file = folder.new_file().unwrap();
    file.write(b"half").unwrap();
    assert!(matches!(
        folder.adopt(file, Kind::Cold, "a", Vec::new()),
        Err(LogError::Refused(_))
    ));
    put_file(&mut folder, Kind::Cold, "a", b"one").unwrap();
    put_file(&mut folder, Kind::Cold, "A", b"two").unwrap();
    put_file(&mut folder, Kind::Cold, "a", b"one").unwrap();
    assert!(put_file(&mut folder, Kind::Cold, "a", b"two").is_err());
    let read = folder.reader().read_file(Kind::Cold, "a", 0, 3).unwrap();
    assert_eq!(&read[..], b"one");
    assert_eq!(folder.files().len(), 2);
    assert_eq!(folder.bytes(), (0, 6));
    // Dropped and refused files leave nothing behind.
    let left = disk.boot().list(&home()).unwrap();
    assert!(left.iter().all(|p| !p.to_string_lossy().contains("tmp-")));
    assert!(put_file(&mut folder, Kind::Cold, "", b"x").is_err());
}

#[test]
fn a_large_file_written_in_pieces_has_the_hash_of_the_whole() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let bytes: Vec<u8> = (0..3_000_000_u32).map(|n| (n % 253) as u8).collect();
    let mut file = folder.new_file().unwrap();
    for piece in [&bytes[..10], &bytes[10..1_500_000], &bytes[1_500_000..]] {
        file.write(piece).unwrap();
    }
    assert_eq!(file.size(), 3_000_000);
    file.finish().unwrap();
    assert!(file.write(b"more").is_err());
    assert_eq!(file.hash(), crate::frame::hash(&bytes));
    folder.adopt(file, Kind::Payload, "p", vec![1]).unwrap();
    let read = folder
        .reader()
        .read_file(Kind::Payload, "p", 1_499_990, 20)
        .unwrap();
    assert_eq!(&read[..], &bytes[1_499_990..1_500_010]);
}

#[test]
fn a_file_is_off_the_list_before_it_is_off_the_disk() {
    for calls in 0..40 {
        let disk = SimDisk::new(calls);
        let (mut folder, _) = open(&disk);
        put_file(&mut folder, Kind::Payload, "a", b"aaa").unwrap();
        put_file(&mut folder, Kind::Payload, "b", b"bbb").unwrap();
        let open_file = folder.reader().open_file(Kind::Payload, "a").unwrap();
        disk.stop_after(calls);
        let gone = [
            (Kind::Payload, "a".to_owned()),
            (Kind::Cold, "x".to_owned()),
        ];
        let done = folder.remove_files(&gone);
        if done.is_ok() && !disk.has_stopped() {
            let mut read = [0; 3];
            disk.stop_after(1000);
            open_file.read_at(0, &mut read).unwrap();
            assert_eq!(&read, b"aaa", "an open file stays readable");
            // The name is free again.
            put_file(&mut folder, Kind::Payload, "a", b"new").unwrap();
            folder.remove_files(&gone).unwrap();
        }
        disk.crash();
        let (folder, _) = open(&disk);
        let on_disk = disk.boot().exists(&at("payload-a")).unwrap();
        assert_eq!(folder.files().len(), if on_disk { 2 } else { 1 });
        let mut last = None;
        while let Some(found) = folder.reader().scrub(last).unwrap() {
            assert_eq!(found.damage, None, "stopped at call {calls}");
            last = Some(found.file);
        }
    }
}

#[test]
fn a_name_that_was_removed_and_came_back_is_not_deleted_at_the_next_start() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    put_file(&mut folder, Kind::Payload, "a", b"aaa").unwrap();
    folder
        .remove_files(&[(Kind::Payload, "a".to_owned())])
        .unwrap();
    put_file(&mut folder, Kind::Payload, "a", b"aaa").unwrap();
    disk.crash();
    let (folder, _) = open(&disk);
    let read = folder.reader().read_file(Kind::Payload, "a", 0, 3).unwrap();
    assert_eq!(&read[..], b"aaa");
}

// ---- deleting and beginning in the middle ----

#[test]
fn only_closed_files_before_the_position_are_deleted() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let frames = add_synced(&mut folder, 10, 1200);
    let files = folder.log_files();
    let reader = folder.reader();
    assert_eq!(folder.remove_log_before(1).unwrap(), vec![]);
    // One before the end of the second file: only the first may go.
    let second_last = files[1].last.unwrap();
    let removed = folder.remove_log_before(second_last).unwrap();
    assert_eq!(removed, files[..1]);
    let first = files[0].last.unwrap() + 1;
    assert_eq!(folder.first(), first);
    assert_eq!(reader.frame(first - 1).unwrap(), None);
    assert!(matches!(
        reader.frames(1).next(),
        Some(Err(LogError::NotFound(_)))
    ));
    assert_eq!(
        reader.end_at(first - 1).unwrap(),
        Some(frames[first as usize - 2].end())
    );
    assert_eq!(reader.end_at(0).unwrap(), None);
    // The growing file stays, whatever is asked.
    folder.remove_log_before(1000).unwrap();
    assert_eq!(folder.log_files().len(), 1);
    let first = folder.first();
    disk.crash();
    let (mut folder, opened) = open(&disk);
    assert_eq!((folder.first(), opened), (first, Opened::default()));
    assert_eq!(read_all(&folder.reader()), frames[first as usize - 1..]);
    assert!(!disk.boot().exists(&at(&index_name(1))).unwrap());
    add_synced(&mut folder, 3, 1200);
}

#[test]
fn an_empty_log_can_go_on_after_a_snapshot_from_elsewhere() {
    let disk = SimDisk::new(1);
    let end = End {
        position: 500,
        hash: [3; 16],
    };
    let (mut folder, _) = open(&disk);
    add_synced(&mut folder, 2, 10);
    assert!(matches!(folder.start_after(end), Err(LogError::Refused(_))));
    folder.set_aside_after(folder.first() - 1).unwrap();
    folder.start_after(end).unwrap();
    assert_eq!((folder.end(), folder.first()), (end, 501));
    assert_eq!(folder.reader().end_at(500).unwrap(), Some(end));
    disk.crash();
    let (mut folder, _) = open(&disk);
    assert_eq!(folder.end(), end);
    let frames = add_synced(&mut folder, 4, 1500);
    disk.crash();
    let (mut folder, opened) = open(&disk);
    assert_eq!(opened, Opened::default());
    assert_eq!(read_all(&folder.reader()), frames);
    // The files that were set aside at the very beginning can go too.
    folder.remove_log_before(502).unwrap();
    assert!(folder.log_files().iter().all(|f| f.first >= 501));
}

// ---- reading ----

#[test]
fn readers_see_frames_before_the_sync_and_while_the_owner_writes() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let reader = folder.reader();
    let mut frames = reader.frames(1);
    assert!(frames.next().is_none());
    let mut all = Vec::new();
    for n in 0..30 {
        all.push(add(&mut folder, 100 + n * 40));
        assert_eq!(frames.next().unwrap().unwrap(), all[n]);
        assert!(frames.next().is_none(), "asked again later");
        let last = &all[n];
        assert_eq!(reader.frame(n as u64 + 1).unwrap().as_ref(), Some(last));
        assert_eq!(
            reader.body(n as u64 + 1, 10, 50).unwrap(),
            last.bodies.slice(10..60)
        );
    }
    assert!(matches!(reader.body(31, 0, 1), Err(LogError::NotFound(_))));
    assert!(matches!(reader.body(1, 90, 11), Err(LogError::Refused(_))));
    assert_eq!(reader.end_at(7).unwrap(), Some(all[6].end()));
    assert_eq!(reader.end_at(99).unwrap(), Some(all[29].end()));
    assert_eq!(reader.end_at(0).unwrap(), Some(End::default()));
}

#[test]
fn threads_read_while_the_owner_writes() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let threads: Vec<_> = (0..3)
        .map(|_| {
            let reader = folder.reader();
            std::thread::spawn(move || {
                let mut frames = reader.frames(1);
                let mut seen = 0;
                while seen < 300 {
                    let Some(frame) = frames.next() else {
                        std::thread::yield_now();
                        continue;
                    };
                    let frame = frame.unwrap();
                    seen += 1;
                    assert_eq!(frame.head.position, seen);
                    let body = reader.body(seen, 3, 20).unwrap();
                    assert_eq!(body, frame.bodies.slice(3..23));
                }
            })
        })
        .collect();
    for n in 0..300 {
        add(&mut folder, 30 + n);
    }
    for thread in threads {
        thread.join().unwrap();
    }
}

#[test]
fn a_frame_and_a_body_cost_one_read_also_in_closed_files() {
    let options = Options {
        log_file_bytes: MIB,
    };
    let disk = SimDisk::new(1);
    let (mut folder, _) = open_with(&disk, options.clone()).unwrap();
    let sizes = [100, 3000, 60_000, 20, 200_000, 16_300, 700];
    let mut frames = Vec::new();
    for n in 0..70 {
        frames.push(add(&mut folder, sizes[n % sizes.len()]));
    }
    folder.sync().unwrap();
    assert!(folder.log_files().len() > 2);
    drop(folder);
    let (folder, _) = open_with(&disk, options).unwrap();
    let reader = folder.reader();
    let reads = |f: &dyn Fn()| {
        let before = disk.counts();
        f();
        let after = disk.counts();
        (
            after.reads - before.reads,
            after.bytes_read - before.bytes_read,
        )
    };
    for (n, frame) in frames.iter().enumerate() {
        let position = n as u64 + 1;
        let (count, _) = reads(&|| {
            assert_eq!(
                reader.body(position, 5, 10).unwrap(),
                frame.bodies.slice(5..15)
            );
        });
        assert!(count <= 1, "body of frame {position}: {count} reads");
        let (count, _) = reads(&|| {
            assert_eq!(reader.frame(position).unwrap().as_ref(), Some(frame));
        });
        assert!(count <= 1, "frame {position}: {count} reads");
    }
    // A large frame that was checked at the start: only the body is read.
    let (count, bytes) = reads(&|| {
        reader.body(5, 100, 10).unwrap();
    });
    assert!(count == 0 || (count, bytes) == (1, 10), "{count}, {bytes}");
}

#[test]
fn a_frame_costs_two_writes_and_one_sync_and_a_mark() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open_with(
        &disk,
        Options {
            log_file_bytes: 8 * MIB,
        },
    )
    .unwrap();
    add_synced(&mut folder, 1, 10);
    let before = disk.counts();
    let frame = add(&mut folder, MIB as usize);
    folder.sync().unwrap();
    let after = disk.counts();
    assert_eq!(after.syncs - before.syncs, 1);
    assert_eq!(after.dir_syncs, before.dir_syncs);
    assert_eq!(after.writes - before.writes, 3);
    let bytes = after.bytes_written - before.bytes_written;
    assert_eq!(bytes, frame.bytes().len() as u64 + 128);
    folder.sync().unwrap();
    assert_eq!(disk.counts().syncs, after.syncs, "nothing new, no sync");
}

#[test]
fn a_lost_or_damaged_index_file_is_made_again() {
    for damage in [0, 1] {
        let disk = SimDisk::new(1);
        let (mut folder, _) = open(&disk);
        let frames = add_synced(&mut folder, 12, 900);
        let note = SnapshotNote {
            begin: frames[11].end(),
            end: frames[11].end(),
            ..SnapshotNote::default()
        };
        let mut file = folder.new_file().unwrap();
        file.finish().unwrap();
        folder
            .adopt(file, Kind::Snapshot, "s", note.to_bytes())
            .unwrap();
        folder.set_proven(Kind::Snapshot, "s").unwrap();
        drop(folder);
        let index = at(&index_name(1));
        if damage == 0 {
            disk.boot().remove(&index).unwrap();
        } else {
            assert!(disk.flip_bit(&index, 70, 0) || disk.on_disk(&index).unwrap().is_empty());
        }
        let (folder, _) = open(&disk);
        assert_eq!(read_all(&folder.reader()), frames);
        assert_eq!(folder.reader().frame(2).unwrap().unwrap(), frames[1]);
    }
}

#[test]
fn another_process_reads_without_the_lock() {
    let disk = SimDisk::new(1);
    let looked = Reader::open(disk.boot(), &home());
    assert!(matches!(looked, Err(LogError::NotFound(_))));
    let (mut folder, _) = open(&disk);
    let mut frames = add_synced(&mut folder, 5, 1500);
    put_file(&mut folder, Kind::Cold, "c", b"cold").unwrap();
    frames.push(add(&mut folder, 10));
    let before = disk.counts();
    let (reader, opened) = Reader::open(disk.boot(), &home()).unwrap();
    assert_eq!(disk.counts().writes, before.writes);
    assert_eq!(disk.counts().syncs, before.syncs);
    assert_eq!(opened, Opened::default());
    assert_eq!((reader.id(), reader.end()), (folder.id(), folder.end()));
    assert_eq!(reader.log_files(), folder.log_files());
    assert_eq!(reader.files(), folder.files());
    // It keeps what it saw, while the owner goes on.
    add_synced(&mut folder, 4, 1500);
    assert_eq!(read_all(&reader), frames);
    let removed = folder.remove_log_before(4).unwrap();
    assert!(!removed.is_empty());
    let (reader, _) = Reader::open(disk.boot(), &home()).unwrap();
    assert_eq!(
        (reader.first(), reader.end()),
        (folder.first(), folder.end())
    );
}

#[test]
fn a_spare_file_made_by_another_thread_is_used_for_the_next_frames() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    folder.spare_job().unwrap().run().unwrap();
    assert!(folder.spare_job().is_none(), "there is one already");
    let before = disk.counts();
    add_synced(&mut folder, 1, 100);
    // Two for the list, one for the frame; none for a file of zeros.
    assert_eq!(disk.counts().syncs - before.syncs, 3);
    assert!(folder.spare_job().is_none(), "the file is not half full");
    add_synced(&mut folder, 1, 2000);
    let job = folder.spare_job().unwrap();
    assert!(folder.spare_job().is_none(), "one at a time");
    drop(job);
    let job = folder.spare_job().unwrap();
    std::thread::spawn(move || job.run().unwrap())
        .join()
        .unwrap();
    drop(folder);
    let (folder, _) = open(&disk);
    assert_eq!(folder.end().position, 2);
    let left = disk.boot().list(&home()).unwrap();
    assert!(left.iter().all(|p| !p.to_string_lossy().contains("tmp-")));
}

// ---- rule 24: everything is read again, and repaired ----

#[test]
fn the_scrub_finds_damage_in_every_closed_file_and_it_can_be_repaired() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let frames = add_synced(&mut folder, 9, 1200);
    put_file(&mut folder, Kind::Payload, "p", &[5; 5000]).unwrap();
    put_file(&mut folder, Kind::Cold, "c", b"cold").unwrap();
    let round = |folder: &Folder| {
        let mut found = Vec::new();
        let mut last = None;
        while let Some(one) = folder.reader().scrub(last).unwrap() {
            last = Some(one.file.clone());
            found.push(one);
        }
        found
    };
    let good = round(&folder);
    assert_eq!(good.len(), folder.log_files().len() - 1 + 2);
    assert!(good.iter().all(|s| s.damage.is_none() && s.bytes > 0));

    let closed = folder.log_files()[1].clone();
    // The cache still has what was there: only the disk itself shows the damage.
    assert!(disk.flip_bit_below_the_cache(&at(&log_name(closed.number)), 500, 0));
    assert!(disk.flip_bit_below_the_cache(&at("payload-p"), 4999, 7));
    disk.boot().remove(&at("cold-c")).unwrap();
    let bad: Vec<_> = round(&folder)
        .into_iter()
        .filter(|s| s.damage.is_some())
        .map(|s| s.file)
        .collect();
    let expected = ["cold-c", &log_name(closed.number), "payload-p"];
    assert_eq!(bad, expected);

    // Wrong frames do not repair anything.
    let wrong = frames.iter().cloned().map(Ok);
    assert!(folder.replace_log(closed.number, wrong).is_err());
    let range = closed.first as usize - 1..closed.last.unwrap() as usize;
    let right = frames[range].iter().cloned().map(Ok);
    folder.replace_log(closed.number, right).unwrap();
    for (kind, name, bytes) in [
        (Kind::Payload, "p", vec![5; 5000]),
        (Kind::Cold, "c", b"cold".to_vec()),
    ] {
        let mut file = folder.new_file().unwrap();
        file.write(&bytes).unwrap();
        file.finish().unwrap();
        folder.replace_file(kind, name, file).unwrap();
    }
    assert!(round(&folder).iter().all(|s| s.damage.is_none()));
    disk.crash();
    let (folder, opened) = open(&disk);
    assert_eq!(opened, Opened::default());
    assert_eq!(read_all(&folder.reader()), frames);
    assert!(round(&folder).iter().all(|s| s.damage.is_none()));
}

/// Runs `work` on a fresh folder with the machine stopped at each of its calls,
/// and gives `check` the folder of the next start and whether the work was done.
fn stopped_at_each_call(
    prepare: impl Fn(&SimDisk, &mut Folder),
    work: impl Fn(&mut Folder) -> LogResult<()>,
    check: impl Fn(u64, Folder, Opened, bool),
) {
    for calls in 0..1000 {
        let disk = SimDisk::new(calls);
        let (mut folder, _) = open(&disk);
        prepare(&disk, &mut folder);
        disk.stop_after(calls);
        let done = work(&mut folder);
        let finished = done.is_ok();
        assert!(finished || disk.has_stopped(), "call {calls}: {done:?}");
        disk.crash();
        let (folder, opened) =
            open_with(&disk, SMALL).unwrap_or_else(|e| panic!("stopped at call {calls}: {e}"));
        check(calls, folder, opened, finished);
        if finished {
            return;
        }
    }
    panic!("the work never ends");
}

#[test]
fn a_repair_is_done_or_not_done_at_every_crash() {
    let frames = {
        let (mut folder, _) = open(&SimDisk::new(1));
        add_synced(&mut folder, 7, 1200)
    };
    stopped_at_each_call(
        |disk, folder| {
            add_synced(folder, 7, 1200);
            assert!(disk.flip_bit(&at(&log_name(1)), 700, 0));
        },
        |folder| {
            let last = folder.log_files()[0].last.unwrap() as usize;
            folder.replace_log(1, frames[..last].iter().cloned().map(Ok))
        },
        |calls, folder, opened, done| {
            assert_eq!(folder.end(), frames[6].end());
            if opened.damage.is_empty() {
                assert_eq!(read_all(&folder.reader()), frames, "call {calls}");
            } else {
                assert!(!done, "call {calls}");
                assert_eq!(opened.damage, vec![(1, 1)], "call {calls}");
            }
        },
    );
}

#[test]
fn a_new_beginning_is_made_or_not_made_at_every_crash() {
    let end = End {
        position: 70,
        hash: [8; 16],
    };
    stopped_at_each_call(
        |_, folder| {
            add_synced(folder, 5, 1200);
        },
        |folder| {
            folder.set_aside_after(0)?;
            folder.start_after(end)?;
            folder.append(&frame_after(end, b"x"))?;
            folder.sync()
        },
        |calls, folder, opened, done| {
            assert_eq!(opened.damage, vec![], "call {calls}");
            let found = (folder.first(), folder.end().position);
            assert!(
                [(1, 5), (1, 0), (71, 70), (71, 71)].contains(&found),
                "call {calls}: {found:?}"
            );
            assert!(!done || found == (71, 71));
            read_all(&folder.reader());
        },
    );
}

#[test]
fn a_closed_file_that_cannot_be_read_costs_its_frames_and_not_the_start() {
    let disk = SimDisk::new(1);
    let (mut folder, _) = open(&disk);
    let frames = add_synced(&mut folder, 8, 1200);
    let first = folder.log_files()[0].clone();
    drop(folder);
    disk.fail_next_read(&at(&log_name(first.number)));
    let (folder, opened) = open(&disk);
    assert_eq!(opened.damage, vec![(first.number, 1)]);
    assert_eq!(folder.end(), frames[7].end());
}

// ---- the real disk ----

#[test]
fn a_folder_on_the_real_disk_goes_on_after_a_restart() {
    let temporary = tempfile::TempDir::new().unwrap();
    let path = temporary.path().join("a/store");
    let options = Options {
        log_file_bytes: 64 * 1024,
    };
    let (mut folder, _) = Folder::open(RealDisk::new(), &path, options.clone()).unwrap();
    let mut frames = Vec::new();
    for size in [10, 30_000, 100, 20_000, 40_000, 5, 90_000, 7] {
        frames.push(add(&mut folder, size));
    }
    folder.sync().unwrap();
    put_file(&mut folder, Kind::Payload, "p", &[1; 1000]).unwrap();
    assert!(matches!(
        Folder::open(RealDisk::new(), &path, options.clone()),
        Err(LogError::Locked(_))
    ));
    let (outside, _) = Reader::open(RealDisk::new(), &path).unwrap();
    assert_eq!(read_all(&outside), frames);
    drop(folder);
    let (mut folder, opened) = Folder::open(RealDisk::new(), &path, options).unwrap();
    assert_eq!(opened, Opened::default());
    assert_eq!(read_all(&folder.reader()), frames);
    assert_eq!(
        folder.reader().body(4, 100, 5).unwrap(),
        frames[3].bodies.slice(100..105)
    );
    folder.set_aside_after(5).unwrap();
    add_synced(&mut folder, 1, 50);
    let mut last = None;
    while let Some(found) = folder.reader().scrub(last).unwrap() {
        assert_eq!(found.damage, None);
        last = Some(found.file);
    }
    assert_eq!(folder.end().position, 6);
}

// ---- a long walk of random calls ----

/// What the folder must hold.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Model {
    pub base: End,
    /// Every frame that was appended after `base`.
    pub frames: Vec<Frame>,
    /// So many of them were synced.
    pub synced: usize,
    pub files: BTreeMap<(Kind, String), (Vec<u8>, bool)>,
    pub facts: Facts,
}

impl Model {
    pub fn end(&self) -> End {
        self.frames.last().map_or(self.base, Frame::end)
    }

    /// Whether the folder may look like this after a crash.
    pub fn fits(&self, folder: &Folder) -> bool {
        let reader = folder.reader();
        let count = (folder.end().position.saturating_sub(self.base.position)) as usize;
        folder.first() == self.base.position + 1
            && reader.end_at(self.base.position).ok().flatten() == Some(self.base)
            && (self.synced..=self.frames.len()).contains(&count)
            && read_all(&reader) == self.frames[..count]
            && folder.facts() == &self.facts
            && folder.files().len() == self.files.len()
            && self.files.iter().all(|((kind, name), (bytes, proven))| {
                reader
                    .file(*kind, name)
                    .unwrap()
                    .is_some_and(|f| f.proven == *proven)
                    && reader.read_file(*kind, name, 0, bytes.len()).unwrap() == bytes[..]
            })
    }
}

/// One random call: the model after it, and what the folder said.
pub(crate) fn random_call(
    random: &mut Random,
    model: &Model,
    folder: &mut Folder,
) -> (Model, LogResult<()>) {
    let mut next = model.clone();
    let names = ["a", "b", "c"];
    let name = names[random.below(3) as usize].to_owned();
    let done = match random.below(20) {
        0..=8 => {
            let size = match random.below(12) {
                0 => 6000,
                1..=3 => 1500,
                _ => random.below(300),
            };
            let bodies: Vec<u8> = (0..size).map(|_| random.next() as u8).collect();
            let frame = frame_after(model.end(), &bodies);
            next.frames.push(frame.clone());
            folder.append(&frame)
        }
        9..=12 => {
            next.synced = next.frames.len();
            folder.sync()
        }
        13 => {
            let keep = random.below(model.frames.len() as u64 + 1) as usize;
            next.frames.truncate(keep);
            next.synced = if keep == model.frames.len() {
                model.synced
            } else {
                keep
            };
            folder.set_aside_after(model.base.position + keep as u64)
        }
        14 | 15 => {
            let bytes = vec![name.as_bytes()[0]; 2000];
            let proven = model
                .files
                .get(&(Kind::Payload, name.clone()))
                .is_some_and(|f| f.1);
            next.files
                .insert((Kind::Payload, name.clone()), (bytes.clone(), proven));
            put_file(folder, Kind::Payload, &name, &bytes)
        }
        16 => {
            next.files.remove(&(Kind::Payload, name.clone()));
            folder.remove_files(&[(Kind::Payload, name)])
        }
        17 => {
            next.facts.epoch += 1;
            folder.set_facts(next.facts.clone())
        }
        18 => {
            if let Some(file) = next.files.get_mut(&(Kind::Payload, name.clone())) {
                file.1 = true;
                folder.set_proven(Kind::Payload, &name)
            } else {
                Ok(())
            }
        }
        _ => {
            let position = model.base.position + random.below(model.frames.len() as u64 + 2);
            // What must go follows from the ranges in the list.
            let last = folder
                .log_files()
                .iter()
                .filter(|f| {
                    f.last
                        .is_some_and(|last| last >= f.first && last < position)
                })
                .filter_map(|f| f.last)
                .max();
            if let Some(last) = last {
                let gone = (last - model.base.position) as usize;
                next.base = model.frames[gone - 1].end();
                next.frames.drain(..gone);
                next.synced = model.synced.saturating_sub(gone);
            }
            folder.remove_log_before(position).map(|_| ())
        }
    };
    (next, done)
}

fn walk(seed: u64, steps: u64) {
    let disk = SimDisk::new(seed);
    let mut random = Random(seed ^ 0xabcd);
    let (mut folder, _) = open(&disk);
    let mut model = Model::default();
    for step in 0..steps {
        let (next, done) = random_call(&mut random, &model, &mut folder);
        let mut possible = vec![model.clone()];
        if done.is_ok() {
            possible = vec![next.clone()];
            model = next;
            assert_eq!(folder.end(), model.end(), "seed {seed}, step {step}");
        } else {
            assert!(disk.has_stopped(), "seed {seed}, step {step}: {done:?}");
            possible.push(next);
        }
        match random.below(12) {
            _ if disk.has_stopped() => {}
            0 => {}
            1 => {
                disk.stop_after(random.below(25));
                continue;
            }
            _ => continue,
        }
        disk.crash();
        let (again, opened) =
            open_with(&disk, SMALL).unwrap_or_else(|e| panic!("seed {seed}, step {step}: {e}"));
        folder = again;
        assert_eq!(opened.damage, vec![], "seed {seed}, step {step}");
        let fits = possible.iter().rev().find(|m| m.fits(&folder));
        let Some(fits) = fits else {
            panic!(
                "seed {seed}, step {step}: found {:?} from {} with {:?}, not one of {:?}",
                folder.end(),
                folder.first(),
                folder.facts(),
                possible
                    .iter()
                    .map(|m| (m.base, m.synced, m.end(), m.facts.clone(), m.files.len()))
                    .collect::<Vec<_>>()
            );
        };
        model = fits.clone();
        let count = (folder.end().position - model.base.position) as usize;
        model.frames.truncate(count);
        // The start has synced what it found.
        model.synced = count;
    }
    if !disk.has_stopped() {
        disk.stop_after(1 << 40);
        assert_eq!(read_all(&folder.reader()), model.frames, "seed {seed}");
    }
}

#[test]
fn after_every_crash_all_that_was_synced_is_there_and_nothing_else() {
    seeds::play(&seeds::and_new(0..250), |seed| walk(seed, 60));
}

#[test]
#[ignore = "thousands of seeds"]
fn after_every_crash_all_that_was_synced_is_there_and_nothing_else_long() {
    seeds::play(&seeds::only_new(19_000), |seed| walk(seed, 120));
}

/// With a disk that also fails, lies and rots, the folder may refuse and may
/// report damage, but never gives a frame that was not written there, and never
/// loses a synced one in silence.
fn walk_on_a_bad_disk(seed: u64, steps: u64) -> (u64, u64) {
    let disk = SimDisk::new(seed);
    let mut random = Random(seed ^ 0x1234);
    let faults = Faults {
        sync_fails: 60,
        write_fails: 60,
        read_fails: 0,
        sync_lies: 0,
        bit_flips: 600,
        ..Faults::default()
    };
    let mut written: Vec<Frame> = Vec::new();
    // How many frames were synced, and how many before the last sync.
    let (mut synced, mut before) = (0, 0);
    let (mut refused, mut told) = (0, 0);
    let (mut folder, _) = open(&disk);
    disk.set_faults(faults);
    for step in 0..steps {
        let end = folder.end();
        let size = random.below(1200) as usize;
        let frame = frame_after(end, &vec![step as u8; size]);
        // A failed append may still leave the whole frame on the disk.
        let mut fine = folder.append(&frame).is_ok();
        written.truncate(end.position as usize);
        written.push(frame);
        if fine && random.below(2) == 0 {
            fine = folder.sync().is_ok();
            if fine {
                before = synced;
                synced = written.len();
            }
        }
        if fine && random.below(6) != 0 {
            continue;
        }
        disk.crash();
        disk.set_faults(Faults::default());
        let Ok((again, opened)) = open_with(&disk, SMALL) else {
            refused += 1;
            return (refused, told);
        };
        folder = again;
        let reader = folder.reader();
        let end = folder.end().position as usize;
        for n in 1..=end {
            match reader.frame(n as u64) {
                Ok(frame) => assert_eq!(
                    frame.as_ref(),
                    written.get(n - 1),
                    "seed {seed}, step {step}: another frame at {n}"
                ),
                Err(LogError::Damage { .. }) => assert!(
                    opened.damage.iter().any(|(_, first)| *first <= n as u64),
                    "seed {seed}, step {step}: frame {n} is lost and nobody said so"
                ),
                Err(e) => panic!("seed {seed}, step {step}: {e}"),
            }
        }
        if end < synced {
            // Only the frames of the last sync can look like an unfinished write.
            let last_only = end >= before && opened.cut_end;
            assert!(
                !opened.damage.is_empty() || last_only,
                "seed {seed}, step {step}: ends at {end}, {synced} were synced, {opened:?}"
            );
        }
        if !opened.damage.is_empty() {
            told += 1;
            return (refused, told);
        }
        written.truncate(end);
        (synced, before) = (end, end);
        disk.set_faults(faults);
    }
    (refused, told)
}

#[test]
fn a_bad_disk_leads_to_a_refusal_or_a_report_and_never_to_silence() {
    let walks = seeds::play(&seeds::and_new(0..400), |seed| walk_on_a_bad_disk(seed, 60));
    let refused: u64 = walks.iter().map(|(refused, _)| refused).sum();
    let told: u64 = walks.iter().map(|(_, told)| told).sum();
    assert!(
        told > 50,
        "damage was reported only {told} times, {refused} refusals"
    );
}

#[test]
#[ignore = "thousands of seeds"]
fn a_bad_disk_leads_to_a_refusal_or_a_report_and_never_to_silence_long() {
    seeds::play(&seeds::only_new(39_000), |seed| {
        walk_on_a_bad_disk(seed, 100)
    });
}

/// The simulated disk is used through the same door as the real one.
#[test]
fn a_disk_can_be_shared_as_a_trait_object() {
    let disk: Arc<dyn Disk> = SimDisk::new(1).boot();
    disk.create_dir_all(&home()).unwrap();
    let file: Arc<dyn DiskFile> = disk.create(&at("x"), 3).unwrap();
    assert!(!file.is_empty().unwrap());
}

#[test]
fn the_owner_can_be_moved_to_a_thread_and_readers_are_shared() {
    fn moves<T: Send>() {}
    fn is_shared<T: Send + Sync>() {}
    moves::<Folder>();
    moves::<crate::folder::NewFile>();
    moves::<crate::folder::SpareJob>();
    is_shared::<Reader>();
    is_shared::<crate::table::Table>();
}
