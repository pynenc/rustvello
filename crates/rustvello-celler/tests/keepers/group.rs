//! Three keepers with a referee, each a process with its own folder. The one that
//! writes is killed, or stands still for longer than its time limit, again and
//! again. The clients see nothing of it but time.
//!
//! The long run: `CELLER_KILLS=200 cargo test --release -p rustvello-celler
//! --test keepers group:: -- --ignored`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::common::disk::Watched;
use crate::common::layouts::{celler, small};
use crate::common::program::{end_with_the_test, runtime, say_address, AtTheEnd, Program, AT_MOST};
use crate::common::work::{submission, Book, Worker};
use crate::common::{setting, Backends, Dice};
use rustvello_celler::keeper::{store_folder, Keeper, KeeperRole, KeeperStatus};
use rustvello_celler::link::Remote;
use rustvello_celler::net::{keeper_status, Client, ClientSettings, Secret};
use rustvello_celler::tools::{verify, Stopped};
use rustvello_celler::{KeeperSettings, Link};
use rustvello_celler_log::disk::RealDisk;

const FOLDER: &str = "CELLER_GROUP_FOLDER";
const LISTEN: &str = "CELLER_GROUP_LISTEN";
const REFEREE: &str = "CELLER_GROUP_REFEREE";
const KEEPERS: usize = 3;
const CLIENTS: u64 = 4;
/// Runs that are finished between two faults.
const WORK: usize = 5;
/// Longer than a keeper may be silent, below.
const STILL: Duration = Duration::from_millis(1_500);

/// One keeper of the group. As a test of its own it does nothing.
#[test]
fn a_keeper_that_waits_for_its_fate() {
    let Ok(folder) = std::env::var(FOLDER) else {
        return;
    };
    let settings = KeeperSettings {
        folder: folder.into(),
        listen: std::env::var(LISTEN).unwrap(),
        referee: std::env::var(REFEREE).unwrap(),
        floor: 2,
        limit_ms: 400,
        silent_ms: 800,
        start_ms: 3_000,
        store: small(),
        ..KeeperSettings::default()
    };
    runtime().block_on(async {
        // What it wrote outlives a kill without a flush.
        let keeper = Keeper::start_with_disk(settings, Watched::new(false));
        let mut keeper = keeper.await.unwrap();
        end_with_the_test();
        say_address(keeper.address());
        // One that stops by itself is not started again: the test would show it.
        eprintln!("keeper stopped: {}", keeper.wait().await);
    });
}

struct Group {
    // Ended before the folders are removed.
    keepers: Vec<(Program, String)>,
    folder: tempfile::TempDir,
}

impl Group {
    fn start() -> Self {
        let mut group = Self {
            keepers: Vec::new(),
            folder: tempfile::TempDir::new().unwrap(),
        };
        for n in 0..KEEPERS {
            let keeper = group.program(n, "127.0.0.1:0");
            group.keepers.push(keeper);
        }
        group.until("all three have everything", |all| {
            all.iter().all(|one| one.places.len() == KEEPERS)
        });
        group
    }

    fn folder_of(&self, n: usize) -> PathBuf {
        self.folder.path().join(format!("keeper-{n}"))
    }

    fn program(&self, n: usize, listen: &str) -> (Program, String) {
        let folder = self.folder_of(n);
        let referee = self.folder.path().join("referee.json");
        let referee = format!("file:{}", referee.display());
        let mut program = Program::start(
            "group::a_keeper_that_waits_for_its_fate",
            &[
                (FOLDER, folder.to_str().unwrap()),
                (LISTEN, listen),
                (REFEREE, &referee),
            ],
        );
        let address = program.address();
        (program, address)
    }

    fn addresses(&self) -> Vec<String> {
        let addresses = self.keepers.iter().map(|(_, address)| address.clone());
        addresses.collect()
    }

    /// What each keeper says of itself.
    fn pages(&self) -> Vec<KeeperStatus> {
        let url = format!("celler://{}", self.addresses().join(","));
        runtime()
            .block_on(keeper_status(&url, None))
            .unwrap_or_default()
    }

    fn until(&self, what: &str, is_so: impl Fn(&[KeeperStatus]) -> bool) -> Vec<KeeperStatus> {
        let began = Instant::now();
        loop {
            let pages = self.pages();
            if pages.len() == KEEPERS && is_so(&pages) {
                return pages;
            }
            assert!(began.elapsed() < AT_MOST, "never: {what}: {pages:#?}");
            // Not oftener: each look takes a connection to every keeper.
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// The keeper with the newest epoch that says it writes, and that epoch.
    fn writer(&self) -> (usize, u64) {
        let writes = |page: &&KeeperStatus| page.role == KeeperRole::Writer;
        let pages = self.until("one keeper writes", |all| {
            all.iter().any(|one| writes(&one))
        });
        let writer = pages.iter().filter(writes).max_by_key(|page| page.epoch);
        let KeeperStatus { address, epoch, .. } = writer.unwrap();
        let at = self.keepers.iter().position(|(_, one)| one == address);
        (at.expect("a keeper of this group"), *epoch)
    }

    fn kill_and_start_again(&mut self, n: usize) {
        self.keepers[n].0.end();
        // The next one takes the same folder and the same address.
        self.keepers[n] = self.program(n, &self.keepers[n].1);
    }

    /// Not while it writes to the referee: a file has a lock, and one that stands
    /// still with it holds everybody up.
    fn stand_still(&self, n: usize) {
        let lock = self.folder.path().join("referee.json.lock");
        let began = Instant::now();
        let free = loop {
            match RealDisk::new().lock(&lock) {
                Ok(lock) => break lock,
                Err(why) => assert!(began.elapsed() < AT_MOST, "{why}"),
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        self.keepers[n].0.stand_still();
        drop(free);
        std::thread::sleep(STILL);
        self.keepers[n].0.go_on();
    }
}

async fn connect(addresses: Vec<String>, app: &str) -> Backends {
    let client = Client::connect(addresses, Secret::none(), ClientSettings::default());
    let client: Arc<dyn Remote> = client.await.unwrap();
    celler(Link::there(client, app))
}

fn lose_the_writer(times: u64) {
    let mut group = Group::start();
    let first_epoch = group
        .pages()
        .iter()
        .map(|page| page.epoch)
        .max()
        .unwrap_or(0);
    let addresses = group.addresses();
    let book = Mutex::new(Book::default());
    let stop = AtomicBool::new(false);
    // A run whose retries are only counted: a call that happens twice shows.
    let counted = submission();
    let run = counted.invocation.invocation_id.clone();
    let count = AtomicU32::new(0);
    runtime().block_on(async {
        let on = connect(addresses.clone(), "counter").await;
        on.publication.submit(counted).await.unwrap();
    });
    let some_work = |group: &Group| {
        let finished = || book.lock().unwrap().finished.len();
        let (began, before) = (Instant::now(), finished());
        while finished() < before + WORK {
            if began.elapsed() >= AT_MOST {
                panic!("the clients do not go on: {:#?}", group.pages());
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    let mut dice = Dice::new(times);
    let mut faults = Vec::new();
    std::thread::scope(|scope| {
        for thread in 0..CLIENTS {
            let (book, stop, addresses) = (&book, &stop, addresses.clone());
            scope.spawn(move || {
                runtime().block_on(async {
                    let on = connect(addresses, "shop").await;
                    let mut worker = Worker::new(on, &format!("client-{thread}"), thread);
                    while !stop.load(Ordering::Relaxed) {
                        let note = &mut |line: String| book.lock().unwrap().read(&line);
                        worker.turn("client", note).await;
                    }
                });
            });
        }
        scope.spawn(|| {
            runtime().block_on(async {
                let on = connect(addresses.clone(), "counter").await;
                while !stop.load(Ordering::Relaxed) {
                    let told = on.control.increment_invocation_retries(&run).await;
                    let before = count.fetch_add(1, Ordering::Relaxed);
                    assert_eq!(told.unwrap(), before + 1, "a repeat counts once");
                }
            });
        });
        let _over = AtTheEnd(&stop);
        for turn in 0..times {
            some_work(&group);
            std::thread::sleep(Duration::from_millis(dice.below(100) as u64));
            let (writer, epoch) = group.writer();
            // Windows has no signal that lets a process stand still.
            let kill = cfg!(windows) || turn.is_multiple_of(2);
            if kill {
                group.kill_and_start_again(writer);
            } else {
                group.stand_still(writer);
            }
            faults.push((
                turn,
                if kill { "killed" } else { "stood still" },
                writer,
                epoch,
            ));
        }
        some_work(&group);
    });

    let book = book.into_inner().unwrap();
    assert_eq!(book.unknown, 0, "a client repeats until it has an answer");
    runtime().block_on(async {
        book.check(&connect(addresses.clone(), "shop").await).await;
        let on = connect(addresses, "counter").await;
        let retries = on.control.get_invocation_retries(&run).await;
        assert_eq!(retries.unwrap(), count.load(Ordering::Relaxed));
    });
    // Nobody writes any more: all three come to the same state.
    let same = |all: &[KeeperStatus]| {
        let (first, lists) = (&all[0].store, all.iter().map(|one| one.places.len()));
        let of = |one: &KeeperStatus| (one.store.position, one.store.state.clone());
        lists.min() == Some(KEEPERS)
            && all
                .iter()
                .all(|one| of(one) == (first.position, first.state.clone()))
    };
    let pages = group.until("the same state on all three", same);
    // Each fault made another writer, or the same one with a new number.
    let epoch = pages.iter().map(|page| page.epoch).max().unwrap_or(0);
    let nothing_new: Vec<_> = faults
        .windows(2)
        .filter(|two| two[0].3 == two[1].3)
        .collect();
    assert!(
        epoch >= first_epoch + times,
        "{first_epoch} to {epoch}; no new epoch after the first of {nothing_new:?}"
    );
    group
        .keepers
        .iter_mut()
        .for_each(|(keeper, _)| keeper.end());
    let mut copies = 0;
    for n in 0..KEEPERS {
        let folder = store_folder(&group.folder_of(n));
        let checked = verify(&Stopped::open(&folder).unwrap());
        assert!(checked.is_whole(), "keeper {n}: {:?}", checked.faults);
        // A keeper that gives up its folder numbers the next one.
        let name = folder.file_name().unwrap().to_string_lossy();
        let number = name.strip_prefix("store-").map(str::parse::<u64>);
        copies += number.map_or(0, Result::unwrap);
    }
    // A stop of a process is no reason to give up what it has on its disk. A disk
    // that takes seconds for a flush is one, so a few may do it.
    assert!(copies <= 1 + times / 20, "{copies} folders were given up");
}

/// Fails if a keeper tells the others to look for it at "every address of the machine".
#[test]
fn a_keeper_of_a_group_needs_an_address_that_the_others_reach() {
    let folder = tempfile::TempDir::new().unwrap();
    let secret = folder.path().join("secret");
    std::fs::write(&secret, "a secret of this test").unwrap();
    let settings = KeeperSettings {
        folder: folder.path().join("keeper"),
        listen: "0.0.0.0:0".into(),
        secret_file: Some(secret),
        referee: format!("file:{}", folder.path().join("referee.json").display()),
        ..KeeperSettings::default()
    };
    let refused = runtime().block_on(Keeper::start(settings));
    let why = refused.err().expect("it starts").to_string();
    assert!(why.contains("set `address`"), "{why}");
}

#[test]
fn clients_see_nothing_of_a_writer_that_is_lost() {
    lose_the_writer(2);
}

#[test]
#[ignore = "long: faults from CELLER_KILLS"]
fn clients_see_nothing_of_a_writer_that_is_lost_long() {
    lose_the_writer(setting("CELLER_KILLS", 100));
}
