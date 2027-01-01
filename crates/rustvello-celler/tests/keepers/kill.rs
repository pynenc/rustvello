//! The process with the store is killed, again and again, while workers submit,
//! take and finish. What they were told is there afterwards, and no run is lost.
//!
//! A killed process leaves what it wrote in the cache of the system, so nobody waits
//! for the hardware here; what happens when the power goes is in `store/crash.rs`.
//!
//! The long run: `CELLER_KILLS=200 cargo test --release -p rustvello-celler
//! --test keepers kill:: -- --ignored`.

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::common::disk::Watched;
use crate::common::layouts::{celler, faults, small, Ahead};
use crate::common::program::{end_with_the_test, runtime, say_address, AtTheEnd, Program, AT_MOST};
use crate::common::work::{submission, Book, Worker};
use crate::common::{setting, Dice};
use rustvello_celler::keeper::clock::machine_clocks;
use rustvello_celler::keeper::Keeper;
use rustvello_celler::link::{Door, Remote};
use rustvello_celler::net::{Client, ClientSettings, Secret};
use rustvello_celler::tools::{verify, Stopped};
use rustvello_celler::{FolderStore, KeeperSettings, Link};
use rustvello_proto::identifiers::InvocationId;

const FOLDER: &str = "CELLER_KILL_FOLDER";
const ROUND: &str = "CELLER_KILL_ROUND";
const ADDRESS: &str = "CELLER_KILL_ADDRESS";
const THREADS: u64 = 4;
/// Runs that are finished before each kill, however slow the machine is.
const WORK: usize = 5;

/// The process that is killed. As a test of its own it does nothing.
#[test]
fn a_program_that_waits_to_be_killed() {
    let Ok(folder) = std::env::var(FOLDER) else {
        return;
    };
    let round = std::env::var(ROUND).unwrap();
    let (disk, path) = (Watched::new(false), Path::new(&folder));
    let store = FolderStore::open_on(disk, path, small(), machine_clocks()).unwrap();
    end_with_the_test();
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let door: Arc<dyn Door> = Arc::<FolderStore>::clone(&store);
            let round = &round;
            scope.spawn(move || {
                let on = celler(Link::here(door, "shop"));
                let seed = round.len() as u64 * 1_000 + thread;
                let mut worker = Worker::new(on, &format!("{round}-{thread}"), seed);
                runtime().block_on(async {
                    loop {
                        // One write per line: a killed process leaves whole ones.
                        worker.turn(round, &mut |line| println!("{line}")).await;
                    }
                });
            });
        }
    });
}

fn kill_and_check(kills: u64) {
    let folder = tempfile::TempDir::new().unwrap();
    let path = folder.path().join("store");
    let mut dice = Dice::new(kills);
    let mut book = Book::default();
    for round in 0..kills {
        let name = format!("round{round}");
        let mut program = Program::start(
            "kill::a_program_that_waits_to_be_killed",
            &[(FOLDER, path.to_str().unwrap()), (ROUND, &name)],
        );
        let output = program.output();
        let (told, finished) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            let mut lines = Vec::new();
            for line in BufReader::new(output).lines() {
                let Ok(line) = line else { break };
                if line.contains("@book finished") {
                    let _ = told.send(());
                }
                lines.push(line);
            }
            lines
        });
        let work = (0..WORK).try_for_each(|_| finished.recv_timeout(AT_MOST));
        std::thread::sleep(Duration::from_millis(dice.below(250) as u64));
        drop(program);
        let lines = reader.join().unwrap();
        assert!(work.is_ok(), "round {round} did too little: {lines:#?}");
        lines.iter().for_each(|line| book.read(line));
    }
    assert_eq!(book.unknown, 0, "no call fails in a store that runs");
    check_folder(&path, &mut book, |_| {});
}

/// Open the folder that the killed process left, and hold it against the book.
fn check_folder(path: &Path, book: &mut Book, more: impl FnOnce(Arc<dyn Door>)) {
    // The tool reads every byte again and works out every state hash.
    let checked = verify(&Stopped::open(path).unwrap());
    assert!(checked.is_whole(), "{:?}", checked.faults);
    let ahead = Ahead::default();
    let disk = Watched::new(false);
    let store = FolderStore::open_on(disk, path, small(), ahead.clocks()).unwrap();
    assert_eq!(store.look(faults).unwrap(), None);
    let door: Arc<dyn Door> = Arc::<FolderStore>::clone(&store);
    more(Arc::clone(&door));
    let on = celler(Link::here(door, "shop"));
    runtime().block_on(async {
        book.check(&on).await;
        book.finish_all(&on, |by| ahead.later(by)).await;
        book.check(&on).await;
    });
    assert_eq!(store.look(faults).unwrap(), None);
    store.close().unwrap();
}

/// The keeper that is killed. As a test of its own it does nothing.
#[test]
fn a_keeper_that_waits_to_be_killed() {
    let Ok(folder) = std::env::var(FOLDER) else {
        return;
    };
    let settings = KeeperSettings {
        folder: folder.into(),
        listen: std::env::var(ADDRESS).unwrap(),
        store: small(),
        ..KeeperSettings::default()
    };
    runtime().block_on(async {
        let keeper = Keeper::start_with_disk(settings, Watched::new(false));
        let keeper = keeper.await.unwrap();
        end_with_the_test();
        say_address(keeper.address());
        std::future::pending::<()>().await;
    });
}

/// Start a keeper process and wait until it listens. The answer: where.
fn start_keeper(folder: &Path, listen: &str) -> (Program, String) {
    let mut program = Program::start(
        "kill::a_keeper_that_waits_to_be_killed",
        &[(FOLDER, folder.to_str().unwrap()), (ADDRESS, listen)],
    );
    let address = program.address();
    (program, address)
}

/// Clients go on while their keeper is killed and started again, and see nothing
/// of it but time.
fn kill_the_keeper(kills: u64) {
    let folder = tempfile::TempDir::new().unwrap();
    let path = folder.path().join("store");
    let (mut program, address) = start_keeper(&path, "127.0.0.1:0");
    let connect = async |app: &str| {
        let client = Client::connect(
            vec![address.clone()],
            Secret::none(),
            ClientSettings::default(),
        );
        let client: Arc<dyn Remote> = client.await.unwrap();
        celler(Link::there(client, app))
    };
    let book = Mutex::new(Book::default());
    let stop = AtomicBool::new(false);
    // A run whose retries are only counted, in an app of its own: a call that
    // happens twice shows.
    let counted = submission();
    let run: InvocationId = counted.invocation.invocation_id.clone();
    let count = AtomicU32::new(0);
    runtime().block_on(async {
        let on = connect("counter").await;
        on.publication.submit(counted).await.unwrap();
    });
    // The clients have got on by so much since the last kill.
    let some_work = || {
        let finished = || book.lock().unwrap().finished.len();
        let (began, before) = (Instant::now(), finished());
        while finished() < before + WORK {
            assert!(began.elapsed() < AT_MOST, "the clients do not go on");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    let mut dice = Dice::new(kills);
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let (book, stop, connect) = (&book, &stop, &connect);
            scope.spawn(move || {
                runtime().block_on(async {
                    let name = format!("client-{thread}");
                    let mut worker = Worker::new(connect("shop").await, &name, thread);
                    while !stop.load(Ordering::Relaxed) {
                        let note = &mut |line: String| book.lock().unwrap().read(&line);
                        worker.turn("client", note).await;
                    }
                });
            });
        }
        scope.spawn(|| {
            runtime().block_on(async {
                let on = connect("counter").await;
                while !stop.load(Ordering::Relaxed) {
                    let told = on.control.increment_invocation_retries(&run).await;
                    let before = count.fetch_add(1, Ordering::Relaxed);
                    assert_eq!(told.unwrap(), before + 1, "a repeat counts once");
                }
            });
        });
        let _over = AtTheEnd(&stop);
        for _ in 0..kills {
            some_work();
            std::thread::sleep(Duration::from_millis(dice.below(250) as u64));
            program.end();
            // The next one takes the same address.
            program = start_keeper(&path, &address).0;
        }
        some_work();
    });
    drop(program);
    let mut book = book.into_inner().unwrap();
    assert_eq!(book.unknown, 0, "a client repeats until it has an answer");
    check_folder(&path, &mut book, |store| {
        let on = celler(Link::here(store, "counter"));
        let retries = runtime().block_on(on.control.get_invocation_retries(&run));
        assert_eq!(retries.unwrap(), count.load(Ordering::Relaxed));
    });
}

#[test]
fn a_store_in_a_folder_keeps_what_it_answered_when_its_process_is_killed() {
    kill_and_check(3);
}

#[test]
#[ignore = "long: kills from CELLER_KILLS"]
fn a_store_in_a_folder_keeps_what_it_answered_when_its_process_is_killed_long() {
    kill_and_check(setting("CELLER_KILLS", 100));
}

#[test]
fn clients_see_nothing_of_a_keeper_that_is_killed_and_started_again() {
    kill_the_keeper(3);
}

#[test]
#[ignore = "long: kills from CELLER_KILLS"]
fn clients_see_nothing_of_a_keeper_that_is_killed_and_started_again_long() {
    kill_the_keeper(setting("CELLER_KILLS", 100));
}
