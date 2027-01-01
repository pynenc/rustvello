//! What is decided, turn by turn, for keepers that are made up; and what one
//! runner leaves for the next.

use std::collections::BTreeSet;

use super::decide::{Room, What};
use super::*;
use crate::keeper::clock::machine_clocks;
use crate::keeper::{FolderStore, Line};
use crate::{open, OpenOptions, StoreSettings};

const GIB: u64 = 1 << 30;
/// Seconds between two turns.
const EVERY: i64 = 15;
/// Flushes of a keeper from one turn to the next.
const FLUSHES: u64 = 100;
const FAST: u64 = 1_000;
const SLOW: u64 = 60_000;

fn name(n: usize) -> String {
    format!("keeper-{n}.example.org:7717")
}

/// Keepers as they would be seen, and the time.
struct World {
    now: DateTime<Utc>,
    keepers: Vec<KeeperStatus>,
    away: BTreeSet<usize>,
    /// The mean flush of each, microseconds.
    flush: Vec<u64>,
    memory: Memory,
}

impl World {
    /// So many keepers of a group; the first one writes.
    fn new(count: usize) -> Self {
        let places: Vec<PlaceStatus> = (0..count)
            .map(|n| PlaceStatus {
                id: n.to_string(),
                address: name(n),
                kind: "keeper".into(),
                position: Some(7),
                behind: Some(0),
            })
            .collect();
        let keepers = (0..count).map(|n| {
            let mut keeper = KeeperStatus {
                address: name(n),
                id: n.to_string(),
                role: KeeperRole::Copy,
                lines: vec![Line::Ok],
                epoch: 1,
                writer: Some(name(0)),
                places: places.clone(),
                referee: "file:/shared/referee.json".into(),
                ..KeeperStatus::default()
            };
            keeper.store.disk_bytes = GIB;
            keeper.store.disk_free = 100 * GIB;
            keeper
        });
        let mut keepers: Vec<KeeperStatus> = keepers.collect();
        keepers[0].role = KeeperRole::Writer;
        Self {
            now: time(1_800_000_000_000_000),
            keepers,
            away: BTreeSet::new(),
            flush: vec![FAST; count],
            memory: Memory::default(),
        }
    }

    fn writer(&self) -> usize {
        let writes = |keeper: &KeeperStatus| keeper.role == KeeperRole::Writer;
        self.keepers.iter().position(writes).unwrap()
    }

    /// The next turn. What it decides for the writer happens.
    fn turn(&mut self) -> (Vec<Do>, Risk) {
        self.now += chrono::Duration::seconds(EVERY);
        let mut looks = Vec::new();
        for (n, keeper) in self.keepers.iter_mut().enumerate() {
            keeper.store.flushes += FLUSHES;
            keeper.store.flush_micros += FLUSHES * self.flush[n];
            looks.push(if self.away.contains(&n) {
                Look::away(name(n))
            } else {
                Look::of(keeper.clone(), &self.memory, self.now)
            });
        }
        let (dos, memory, risk) = decide(self.now, &looks, &self.memory);
        // The next runner reads what this one wrote.
        self.memory = read(Some(&serde_json::to_string(&memory).unwrap()));
        assert_eq!(self.memory, memory);
        for done in &dos {
            assert!(!done.why.is_empty(), "{done:?}");
            if let What::HandOver { at, to } = &done.what {
                assert_eq!(*at, name(self.writer()));
                for keeper in &mut self.keepers {
                    keeper.epoch += 1;
                    keeper.role = if keeper.address == *to {
                        KeeperRole::Writer
                    } else {
                        KeeperRole::Copy
                    };
                }
            }
        }
        (dos, risk)
    }

    /// Where the writer was moved to in so many turns, and in which.
    fn moves(&mut self, turns: usize) -> Vec<(usize, String)> {
        let mut moves = Vec::new();
        for turn in 1..=turns {
            for done in self.turn().0 {
                if let What::HandOver { to, .. } = done.what {
                    moves.push((turn, to));
                }
            }
        }
        moves
    }

    /// What was done in so many turns.
    fn news(&mut self, turns: usize) -> Vec<What> {
        let all = (0..turns).flat_map(|_| self.turn().0);
        all.map(|done| done.what).collect()
    }
}

#[test]
fn healthy_keepers_are_left_alone() {
    let mut world = World::new(3);
    for _ in 0..100 {
        assert_eq!(world.turn(), (Vec::new(), Risk::None));
    }
}

#[test]
fn a_slow_writer_goes_to_the_fastest_copy_after_two_turns() {
    let mut world = World::new(3);
    world.flush = vec![SLOW, 2 * FAST, FAST];
    // The first turn only counts, so the third is the second bad one.
    assert_eq!(world.moves(3), [(3, name(2))]);
    // The slow one is a copy now, and nothing more has to move.
    assert_eq!(world.moves(100), []);
}

#[test]
fn a_writer_on_memory_goes_to_a_disk() {
    let mut world = World::new(3);
    let line = Line::InMemory {
        bytes: 1,
        why: "a test".into(),
    };
    world.keepers[0].lines = vec![line.clone()];
    world.keepers[1].lines = vec![line];
    assert_eq!(world.moves(2), [(2, name(2))]);
}

/// Whoever writes gets slow by it: the pauses grow, and the writer rests.
#[test]
fn a_writer_does_not_go_back_and_forth() {
    for count in [2, 3] {
        let mut world = World::new(count);
        let mut moves = Vec::new();
        for turn in 0..960 {
            let writer = world.writer();
            world.flush = vec![FAST; count];
            world.flush[writer] = SLOW;
            moves.extend(world.moves(1).iter().map(|_| turn * EVERY));
        }
        // Four hours.
        assert!((2..=8).contains(&moves.len()), "{moves:?}");
        let pauses: Vec<i64> = moves.windows(2).map(|two| two[1] - two[0]).collect();
        assert!(pauses[0] >= 600, "{pauses:?}");
        assert!(
            pauses[1..].iter().all(|pause| *pause >= 1_200),
            "{pauses:?}"
        );
    }
}

/// The writer is slow or on memory, and all the same it stays.
#[test]
fn a_writer_stays_when_nobody_can_do_better() {
    type Change = fn(&mut World);
    let cases: [(&str, usize, Change); 10] = [
        ("all are slow", 3, |world| world.flush = vec![SLOW; 3]),
        ("not slow enough", 2, |world| {
            world.flush = vec![4 * FAST, FAST / 2];
        }),
        ("one turn, then well again", 2, |world| {
            world.moves(2);
            world.flush = vec![FAST; 2];
        }),
        ("the copy is behind", 2, |world| {
            world.keepers[1].behind = 40;
        }),
        ("the writer sees it behind", 2, |world| {
            for keeper in &mut world.keepers {
                keeper.places[1].behind = Some(40);
            }
        }),
        ("the copy is away", 2, |world| {
            world.away.insert(1);
        }),
        ("the copy is on memory", 2, |world| {
            world.keepers[1].lines = vec![Line::InMemory {
                bytes: 1,
                why: "a test".into(),
            }];
        }),
        ("the copy is not on the list", 3, |world| {
            for keeper in &mut world.keepers {
                keeper.places.truncate(1);
            }
        }),
        ("the referee is away", 2, |world| {
            world.keepers[0].lines = vec![Line::RefereeAway];
        }),
        ("only a bucket beside it", 2, |world| {
            for keeper in &mut world.keepers {
                keeper.places[1].kind = "bucket".into();
            }
        }),
    ];
    for (what, count, change) in cases {
        let mut world = World::new(count);
        world.flush[0] = SLOW;
        change(&mut world);
        assert_eq!(world.moves(40), [], "{what}");
    }
}

#[test]
fn without_any_answer_nothing_is_done_and_the_risk_is_high() {
    let mut world = World::new(3);
    world.turn();
    world.away.extend([0, 1, 2]);
    for _ in 0..100 {
        assert_eq!(world.turn(), (Vec::new(), Risk::High));
    }
}

#[test]
fn one_more_fault_that_would_hurt_is_a_risk() {
    let mut world = World::new(3);
    world.away.insert(2);
    assert_eq!(world.turn().1, Risk::Watch);
    world.away.clear();
    assert_eq!(world.turn().1, Risk::None);
    world.keepers[1].lines = vec![Line::LostMemory {
        what: "a test".into(),
    }];
    assert_eq!(world.turn().1, Risk::High);
}

#[test]
fn a_person_hears_of_a_lonely_place_once_an_hour() {
    let mut world = World::new(1);
    let turns = |minutes: i64| usize::try_from(minutes * 60 / EVERY).unwrap();
    assert_eq!(world.news(turns(9)), []);
    assert_eq!(world.news(turns(50)).len(), 1);
    assert_eq!(world.news(turns(60)).len(), 1);
    // One keeper without a referee is what somebody wanted.
    let mut alone = World::new(1);
    alone.keepers[0].referee.clear();
    assert_eq!(alone.news(turns(120)), []);
}

#[test]
fn a_person_hears_of_a_disk_that_fills_up() {
    let mut world = World::new(1);
    world.keepers[0].referee.clear();
    let mut told = Vec::new();
    for turn in 0..200 {
        // 40 MiB each quarter of a minute: 100 GiB last for eleven hours.
        world.keepers[0].store.disk_free -= 40 << 20;
        told.extend(world.news(1).into_iter().map(|what| (turn, what)));
    }
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].0 >= 120, "half an hour is needed to know it");
    assert!(matches!(told[0].1, What::Tell { .. }));
}

// --- In a store ---

#[tokio::test]
async fn the_next_runner_knows_what_another_one_saw() {
    let settings = StoreSettings {
        nightly_hour: None,
        log_file_bytes: 64 << 10,
        ..StoreSettings::default()
    };
    // The disk of a busy machine can be too slow for a turn.
    let disk = rustvello_celler_log::sim::SimDisk::new(1);
    disk.set_room(8 << 30);
    let disk = disk.boot();
    let path = std::path::Path::new("/store");
    let store = FolderStore::open_on(disk, path, settings, machine_clocks()).unwrap();
    let link = Link::in_folder(store, "shop");
    let kept = || async {
        let (_, json) = link.store_call(GetCare {}).await.unwrap();
        read(json.as_deref())
    };
    let first = care(&link, "worker-1").await.unwrap().unwrap();
    assert_eq!((first.keepers, first.actions.len()), (1, 0));
    let mut memory = kept().await;
    assert_eq!((memory.turn, &*memory.by), (1, "worker-1"));

    // It looked a minute ago, and long before that the disk had twice as much room.
    let ago = |at: DateTime<Utc>, seconds| at - chrono::Duration::seconds(seconds);
    memory.looked_at = memory.looked_at.map(|at| ago(at, 60));
    let known = memory.keepers.get_mut(HERE).unwrap();
    let at = known.seen.expect("when it was seen");
    known.room = Some(Room {
        at: ago(at, 3_600),
        bytes: 16 << 30,
    });
    let keep = |after| KeepCare {
        after,
        json: serde_json::to_string(&memory).unwrap(),
    };
    assert!(!link.store_call(keep(0)).await.unwrap(), "decided too late");
    assert!(link.store_call(keep(1)).await.unwrap());

    let second = care(&link, "worker-2").await.unwrap().unwrap();
    assert_eq!(second.actions.len(), 1, "{second:?}");
    assert_eq!(second.actions[0].failed, None);
    assert_eq!(&*kept().await.by, "worker-2");
    // It is in the diary.
    let told = link.folder().unwrap().look(|state| -> Vec<String> {
        let app = state.app(crate::state::STORE_APP).unwrap();
        let events = app.all::<crate::rows::story::Event>();
        let line = |row: crate::rows::story::Event| format!("{} {:?}", row.text, row.facts);
        events.map(line).collect()
    });
    let told = told.unwrap();
    let is_told = |line: &&String| line.contains("a disk is full") && line.contains("worker-2");
    assert_eq!(told.iter().filter(is_told).count(), 1, "{told:?}");
    // Another one a moment later has nothing to do.
    care(&link, "worker-3").await.unwrap();
    assert_eq!(&*kept().await.by, "worker-2");
}

#[tokio::test]
async fn a_store_in_memory_needs_nobody() {
    let link = open("memory:", "shop", OpenOptions::default())
        .await
        .unwrap();
    assert!(care(&link, "worker-1").await.unwrap().is_none());
}
