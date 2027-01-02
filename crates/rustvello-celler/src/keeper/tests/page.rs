//! What a store says of itself when something in it does not go on.

use std::sync::atomic::Ordering;
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::Duration;

use rustvello_celler_log::disk::RealDisk;
use rustvello_celler_log::sim::SimDisk;
use rustvello_celler_repl::{MemoryReferee, Record, Referee, RefereeError, SlowPlace, Version};

use super::{let_syncs, link, on, settings, until, write, Slow};
use crate::keeper::clock::steady;
use crate::keeper::decider::ToState;
use crate::keeper::folder_store::raise_format;
use crate::keeper::serve::Runs;
use crate::keeper::{Keeper, KeeperRole, KeeperSettings, Line};

const SECOND: u64 = 1_000_000;

/// For a keeper that is alone in its group.
fn of_a_group(folder: &tempfile::TempDir) -> KeeperSettings {
    KeeperSettings {
        folder: folder.path().join("keeper"),
        listen: "127.0.0.1:0".into(),
        referee: "of the test".into(),
        limit_ms: 100,
        silent_ms: 200,
        start_ms: 600,
        store: settings(),
        ..KeeperSettings::default()
    }
}

/// Alone there is nobody who could take over, so it says so, and after a minute the
/// probe asks for a new start.
#[tokio::test]
async fn a_store_whose_deciding_thread_hangs_says_that_it_does_not_answer() {
    let store = on(SimDisk::new(41).boot(), settings()).unwrap();
    write(&link(&store), 1, "there").await.unwrap();
    let (go, waits) = channel::<()>();
    let (tell, hangs) = channel();
    let thread = std::thread::spawn({
        let store = Arc::clone(&store);
        move || {
            store.look(move |_| {
                let _ = tell.send(());
                let _ = waits.recv();
            })
        }
    });
    hangs.recv().unwrap();
    let shared = store.shared_state();
    // As if it had been so for some seconds.
    shared.round.store(steady() - 3 * SECOND, Ordering::SeqCst);
    let lines = store.status().lines;
    assert!(
        matches!(lines[..], [Line::NotAnswering { seconds: 3.. }]),
        "{lines:?}"
    );
    assert!(!shared.is_stuck(), "it may be one long call");
    shared.round.store(steady() - 61 * SECOND, Ordering::SeqCst);
    assert!(shared.is_stuck());
    drop(go);
    thread.join().unwrap().unwrap();
    assert_eq!(store.status().lines, [Line::Ok]);
}

/// A new start would lose the changes that wait, and meet the same disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disk_that_does_not_answer_is_no_reason_to_start_again() {
    let (disk, open) = Slow::new(SimDisk::new(44).boot());
    let store = on(disk, settings()).unwrap();
    let link = link(&store);
    write(&link, 1, "there").await.unwrap();
    let_syncs(&open, false);
    let writer = tokio::spawn({
        let link = link.clone();
        async move { write(&link, 2, "waits").await }
    });
    until("the frame is made", || store.status().position >= 2).await;
    let shared = store.shared_state();
    shared.round.store(steady() - 61 * SECOND, Ordering::SeqCst);
    until("the thread that decides lives", || !shared.is_stuck()).await;
    assert!(!writer.is_finished());
    let_syncs(&open, true);
    writer.await.unwrap().unwrap();
}

/// The others hear its other threads, so none of them would take over by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_keeper_of_a_group_whose_deciding_thread_hangs_ends() {
    let folder = tempfile::TempDir::new().unwrap();
    let referee: Arc<dyn Referee> = Arc::new(MemoryReferee::new());
    let settings = of_a_group(&folder);
    let started = Keeper::start_on_disk(settings, Some(referee), RealDisk::new()).await;
    let mut keeper = started.unwrap();
    until("it writes", || keeper.status().role == KeeperRole::Writer).await;
    let (go, waits) = channel::<()>();
    let hang = ToState::Do(Box::new(move |_| {
        let _ = waits.recv();
    }));
    let _ = keeper.member().life().unwrap().state.send(hang);

    let patience = Duration::from_secs(20);
    let why = tokio::time::timeout(patience, keeper.wait()).await;
    let why = why.expect("it goes on as if nothing were wrong");
    assert!(why.contains("hangs"), "{why}");
    assert_eq!(keeper.status().role, KeeperRole::Stopped);
    let stopped = tokio::time::timeout(patience, Runs::stop(keeper.member())).await;
    let error = stopped.expect("it waits for a thread that never ends");
    assert!(error.unwrap_err().to_string().contains("hangs"));
    // Now its folder gets free, and the test can end.
    drop(go);
}

/// A referee with a seat that does not vote.
struct OneSeatLess(MemoryReferee);

impl Referee for OneSeatLess {
    fn read(&self) -> Result<Option<(Version, Record)>, RefereeError> {
        self.0.read()
    }
    fn write(&self, expect: Option<&Version>, record: &Record) -> Result<Version, RefereeError> {
        self.0.write(expect, record)
    }
    fn trouble(&self) -> Option<String> {
        Some("c:1 does not vote".into())
    }
    fn describe(&self) -> String {
        self.0.describe()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_page_names_a_slow_copy_and_a_seat_that_does_not_vote() {
    let folder = tempfile::TempDir::new().unwrap();
    let referee: Arc<dyn Referee> = Arc::new(OneSeatLess(MemoryReferee::new()));
    let settings = of_a_group(&folder);
    let started = Keeper::start_on_disk(settings, Some(referee), RealDisk::new()).await;
    let keeper = started.unwrap();
    until("it writes", || keeper.status().role == KeeperRole::Writer).await;
    let life = keeper.member().life().unwrap();
    let slow = Line::SlowCopy {
        address: "b:1".into(),
        takes_ms: 900,
        others_ms: 3,
        listed: true,
    };
    let lost = Line::SeatLost {
        what: "c:1 does not vote".into(),
    };
    until("both are on the page", || {
        // Each look of the keeper notes its own measure again: none.
        life.links.peers.note_slow(vec![SlowPlace {
            address: "b:1".into(),
            takes_ms: 900,
            others_ms: 3,
            listed: true,
        }]);
        let lines = keeper.status().lines;
        lines.contains(&slow) && lines.contains(&lost)
    })
    .await;
    drop(life);
    keeper.stop().await.unwrap();
}

#[tokio::test]
async fn work_of_the_store_that_fails_again_is_a_state_line_until_it_goes_well() {
    let store = on(SimDisk::new(42).boot(), settings()).unwrap();
    let own_work = &store.shared_state().own_work;
    let fails = Line::OwnWorkFails {
        work: "the sweep".into(),
        why: "a bad row".into(),
    };
    for line in [Line::Ok, fails] {
        own_work.fails("the sweep", &"a bad row", steady());
        assert_eq!(store.status().lines, [line]);
    }
    own_work.goes_well("the sweep");
    assert_eq!(store.status().lines, [Line::Ok]);
}

#[tokio::test]
async fn a_store_that_is_alone_finalizes_through_its_own_door() {
    let store = on(SimDisk::new(43).boot(), settings()).unwrap();
    write(&link(&store), 1, "there").await.unwrap();
    // A new store begins with the newest format.
    let told = raise_format(&*store, "of the test").unwrap();
    assert!(told.contains("already"), "{told}");
}
