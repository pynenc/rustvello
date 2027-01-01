//! What a store does by itself while it serves: it reads its files again, counts its
//! rows again and makes room. How workers that are gone are forgotten, and how a store
//! is copied and goes back.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::common::disk::Watched;
use crate::common::layouts::{celler, small, Ahead, Machine};
use crate::common::work::submission;
use crate::common::Dice;
use rustvello_celler::keeper::status::{Line, StoreStatus};
use rustvello_celler::keeper::Keeper;
use rustvello_celler::net::keeper_status;
use rustvello_celler::tools::{self, Stopped};
use rustvello_celler::{open, FolderStore, KeeperSettings, Link, OpenOptions, StoreSettings};
use rustvello_core::page::RunnerFilter;
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::payload::Payload;
use rustvello_test_suite::whole::{WholeControl, WholeState};

const HOUR: Duration = Duration::from_secs(3600);

/// The clocks go on in steps until the page shows what is looked for.
async fn until<T>(
    machine: &Machine,
    step: Duration,
    look: impl Fn(&StoreStatus) -> Option<T>,
) -> T {
    const STEPS: usize = 1_000;
    let on = machine.backends();
    for _ in 0..STEPS {
        if let Some(found) = look(&machine.store().status()) {
            return found;
        }
        machine.later(step);
        // A call wakes the store.
        on.broker.count_invocations(None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("never shown: {:?}", machine.store().status());
}

fn log_files(machine: &Machine) -> Vec<PathBuf> {
    let files = machine.disk.boot().list(Path::new("/store")).unwrap();
    let mut logs: Vec<PathBuf> = files
        .into_iter()
        .filter(|path| {
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            name.starts_with("log-") && !name.contains('.')
        })
        .collect();
    logs.sort();
    logs
}

/// With several log files, which stay.
async fn filled() -> (Machine, Vec<InvocationId>) {
    let settings = StoreSettings {
        keep_hours: 24 * 365,
        // Only the size of the log and the night ask for a snapshot.
        snapshot_hours: 24 * 365,
        cold_runs: 0,
        ..small()
    };
    let machine = Machine::new(1, settings);
    machine.start().unwrap();
    let on = machine.backends();
    let mut runs = Vec::new();
    while log_files(&machine).len() < 4 {
        let block: Vec<_> = (0..50).map(|_| submission()).collect();
        runs.extend(block.iter().map(|one| one.invocation.invocation_id.clone()));
        on.publication.submit_block(block).await.unwrap();
    }
    (machine, runs)
}

#[tokio::test]
async fn damage_in_a_closed_file_is_found_on_schedule_and_does_not_stop_the_store() {
    let (machine, runs) = filled().await;
    let minute = Duration::from_secs(60);
    until(&machine, minute, |page| page.scrubbed).await;
    assert!(machine.store().status().is_ok());

    let first = log_files(&machine).remove(0);
    assert!(machine.disk.flip_bit(&first, 5_000, 3));
    let told = until(&machine, HOUR, |page| {
        page.lines.iter().find_map(|line| match line {
            Line::Damage { what } => Some(what.clone()),
            _ => None,
        })
    })
    .await;
    let name = first.file_name().unwrap().to_string_lossy().into_owned();
    assert!(told.contains(&name), "{told}");

    // The memory still had the rows and wrote them down again.
    let on = machine.backends();
    on.publication.submit(submission()).await.unwrap();
    let made = machine.store().status().position;
    // The next night can be a day away.
    until(&machine, HOUR / 2, |page| {
        let snapshot = page.snapshot.as_ref()?;
        (snapshot.proven && snapshot.end >= made).then_some(())
    })
    .await;
    machine.close().unwrap();
    machine.start().unwrap();
    assert_eq!(machine.faults(), None);
    let there = machine
        .backends()
        .control
        .get_invocation_statuses(&runs)
        .await;
    assert_eq!(there.unwrap().len(), runs.len());
}

#[tokio::test]
async fn all_rows_are_counted_again_every_night() {
    let (machine, _) = filled().await;
    // The first change may still come from the size of the log.
    let mut last = machine.store().status().recounted;
    for _night in 0..2 {
        let next = until(&machine, HOUR / 2, |page| {
            page.recounted.filter(|at| Some(*at) != last)
        })
        .await;
        last = Some(next);
    }
    assert!(machine.store().status().is_ok());
}

#[tokio::test]
async fn old_log_goes_early_when_the_disk_is_nearly_full_and_submits_go_on() {
    let settings = StoreSettings {
        keep_hours: 24 * 365,
        // Half of what is written below.
        disk_bytes: 2 << 20,
        ..small()
    };
    let machine = Machine::new(1, settings);
    machine.start().unwrap();
    let on = machine.backends();
    let run = submission();
    let id = run.invocation.invocation_id.clone();
    on.publication.submit(run).await.unwrap();
    let first = log_files(&machine).remove(0);

    let mut dice = Dice::new(1);
    let mut value = Payload::from("");
    for _ in 0..64 {
        for _ in 0..4 {
            let text: String = (0..1024).map(|_| format!("{:016x}", dice.next())).collect();
            value = Payload::from(text.as_str());
            on.state
                .set_workflow_data(&id, "step", &value)
                .await
                .unwrap();
        }
        let taken = on.publication.submit(submission()).await;
        assert!(taken.expect("there is room again"));
        machine.pass(Duration::from_secs(10)).await;
    }
    assert!(!log_files(&machine).contains(&first));
    let since = until(&machine, HOUR / 60, |page| page.restore_from).await;
    assert!(since <= machine.store().status().wall_time);

    machine.close().unwrap();
    machine.start().unwrap();
    assert_eq!(machine.faults(), None);
    let backends = machine.backends();
    let kept = backends.state.get_workflow_data(&id, "step");
    assert_eq!(kept.await.unwrap(), Some(value));
}

fn context(id: &str, parent: Option<&str>) -> StoredRunnerContext {
    StoredRunnerContext {
        parent_runner_id: parent.map(str::to_owned),
        ..StoredRunnerContext::current(id, "TaskRunner")
    }
}

#[tokio::test]
async fn workers_that_no_run_names_are_forgotten_with_their_contexts() {
    let machine = Machine::new(1, small());
    machine.start().unwrap();
    let on = machine.backends();
    let save = async |id: &str, parent: Option<&str>| {
        let context = context(id, parent);
        on.state.store_runner_context(&context).await.unwrap();
        RunnerId::from_string(id)
    };
    // What each start of a process leaves: itself and its slots.
    let mut process = vec![save("process", None).await];
    for no in 0..100 {
        process.push(save(&format!("slot-{no}"), Some("process")).await);
    }
    on.control
        .register_heartbeats(&process, false)
        .await
        .unwrap();
    let polite = [save("polite", None).await];
    on.control.register_heartbeats(&polite, true).await.unwrap();
    on.control.leave(&polite).await.unwrap();
    // These two stay: a run names one of them, and the other one lives.
    let named = save("named", None).await;
    on.control.register_heartbeat(&named, true).await.unwrap();
    let run = submission();
    let id = run.invocation.invocation_id.clone();
    on.publication.submit(run).await.unwrap();
    let claimed = on.publication.claim_not_started(&id, &named).await;
    assert!(claimed.unwrap().is_some());
    let alive = save("alive", None).await;

    let minute = Duration::from_secs(60);
    let forget = async |most| on.control.forget_runners(minute, most).await.unwrap();
    assert_eq!(forget(1_000).await, 0);
    machine.awake(minute + Duration::from_secs(5)).await;
    on.control.register_heartbeat(&alive, true).await.unwrap();
    let some = forget(10).await;
    assert!((1..=10).contains(&some), "{some}");
    assert_eq!(some + forget(1_000).await, process.len() + polite.len());
    assert_eq!(forget(1_000).await, 0);

    let contexts = on.state.runners(&RunnerFilter::default()).await.unwrap();
    let mut left: Vec<String> = contexts.into_iter().map(|one| one.runner_id).collect();
    left.sort();
    assert_eq!(left, ["alive", "named"]);
    let known = on.control.get_active_runner_ids(24 * 3600).await.unwrap();
    assert_eq!(known.len(), 2, "{known:?}");
}

#[tokio::test]
async fn a_turn_is_held_until_its_time_is_over_or_its_holder_leaves() {
    let machine = Machine::new(1, small());
    machine.start().unwrap();
    let on = machine.backends();
    let [one, two] = ["one", "two"].map(RunnerId::from_string);
    let take = async |who: &RunnerId| {
        let turn = on
            .control
            .take_turn("recovery", who, Duration::from_secs(30));
        turn.await.unwrap()
    };
    assert!(take(&one).await);
    assert!(!take(&two).await);
    machine.awake(Duration::from_secs(20)).await;
    assert!(take(&one).await, "it makes its own turn longer");
    machine.awake(Duration::from_secs(20)).await;
    assert!(!take(&two).await);
    machine.awake(Duration::from_secs(12)).await;
    assert!(take(&two).await);
    assert!(!take(&one).await);
    on.control.leave(std::slice::from_ref(&two)).await.unwrap();
    assert!(take(&one).await);
}

/// The runs that a folder has after its last position.
async fn runs_in(folder: &Path) -> usize {
    let stopped = Stopped::open(folder).unwrap();
    let loaded = stopped.load(None).unwrap();
    let shop = celler(stopped.link(loaded, "shop"));
    shop.control.count_invocations(None, None).await.unwrap()
}

#[tokio::test]
async fn a_restore_goes_back_to_any_time_that_is_kept() {
    let place = tempfile::TempDir::new().unwrap();
    let folder = place.path().join("store");
    let settings = StoreSettings {
        keep_hours: 2,
        refuge: false,
        ..small()
    };
    let ahead = Ahead::default();
    let store = FolderStore::open_on(Watched::new(false), &folder, settings, ahead.clocks());
    let store = store.unwrap();
    let on = celler(Link::here(Arc::<FolderStore>::clone(&store), "shop"));

    // Six hours of work. After each step: the time, and how many runs there are.
    let mut known = Vec::new();
    for step in 1..=36 {
        let block = (0..30).map(|_| submission()).collect();
        on.publication.submit_block(block).await.unwrap();
        known.push((store.status().wall_time, step * 30));
        ahead.later(HOUR / 6);
        on.broker.count_invocations(None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let begin = Instant::now();
    while !Stopped::open(&folder).is_ok_and(|now| now.reader().first() > 1) {
        assert!(
            begin.elapsed() < Duration::from_secs(10),
            "all of the log stays"
        );
        ahead.later(Duration::from_secs(1));
        on.broker.count_invocations(None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    store.close().unwrap();

    let old = Stopped::open(&folder).unwrap();
    // The older one is well within the two hours, before the last snapshot.
    for back in [9, 3] {
        let (time, runs) = known[known.len() - back];
        let position = tools::position_at(&old, &tools::when(time)).unwrap();
        let new = place.path().join(format!("back-{back}"));
        let restored = tools::restore(&old, position, &new).unwrap();
        assert_eq!(restored.faults, []);
        assert_ne!(restored.store, restored.was);
        assert_eq!(runs_in(&new).await, runs);
    }
}

#[tokio::test]
async fn a_backup_of_a_running_keeper_is_whole_and_is_the_same_store() {
    let place = tempfile::TempDir::new().unwrap();
    let settings = KeeperSettings {
        folder: place.path().join("store"),
        listen: "127.0.0.1:0".into(),
        store: small(),
        ..KeeperSettings::default()
    };
    let keeper = Keeper::start(settings).await.unwrap();
    let url = format!("celler://{}", keeper.address());
    let shop = celler(open(&url, "shop", OpenOptions::default()).await.unwrap());
    let submit = async |runs| {
        let block = (0..runs).map(|_| submission()).collect();
        shop.publication.submit_block(block).await.unwrap();
    };

    // From the log alone, and later from a snapshot and the log after it.
    submit(3).await;
    let early = place.path().join("early");
    let backup = tools::backup(keeper.address(), None, &early).await.unwrap();
    assert_eq!(backup.faults, []);
    assert_eq!(backup.position, 3);
    assert_eq!(runs_in(&early).await, 3);

    let mut runs = 3;
    let begin = Instant::now();
    loop {
        submit(50).await;
        runs += 50;
        let status = keeper_status(&url, None).await.unwrap().remove(0);
        if status
            .store
            .snapshot
            .is_some_and(|snapshot| snapshot.proven)
        {
            assert_eq!(backup.store, status.store_id);
            break;
        }
        assert!(begin.elapsed() < Duration::from_secs(10), "no snapshot");
    }
    let late = place.path().join("late");
    let backup = tools::backup(&url, None, &late).await.unwrap();
    assert_eq!(backup.faults, []);
    assert_eq!(runs_in(&late).await, runs);
    let again = tools::backup(&url, None, &late).await;
    assert!(again.is_err(), "nothing is written over a backup");
    keeper.stop().await.unwrap();
}
