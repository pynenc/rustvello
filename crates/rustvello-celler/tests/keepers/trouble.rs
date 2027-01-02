//! Three keepers, each a process with its own folder, whose disks are slow, hang,
//! fail or are full, and which are killed or stand still, while clients submit,
//! take and finish. What the clients were answered is kept outside of the store.
//! In the end:
//!
//! - every submit that was answered is there, and every result;
//! - no run had two owners at the same time;
//! - the answers stand on the disks again, the folders are whole, and all keepers
//!   have the same state.
//!
//! How long nobody got an answer is printed for each trouble, as a table and as JSON.
//!
//! The long run: `make store-chaos STEPS=1000`, with `SEED=..` to play one again.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::common::disk::Watched;
use crate::common::layouts::{celler, small};
use crate::common::program::{end_with_the_test, runtime, say_address, AtTheEnd, Program, AT_MOST};
use crate::common::work::{plain, QUEUE};
use crate::common::{setting, Backends, Dice};
use rustvello_celler::keeper::{store_folder, Keeper, KeeperRole, KeeperStatus, Line};
use rustvello_celler::link::Remote;
use rustvello_celler::net::{keeper_status, Client, ClientSettings, Secret};
use rustvello_celler::tools::{verify, Stopped};
use rustvello_celler::{trouble, KeeperSettings, Link, StoreSettings};
use rustvello_celler_log::disk::RealDisk;
use rustvello_celler_log::folder::Kind as FileKind;
use rustvello_celler_log::{seeds, Folder, Options};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::invocation::SavedOn;
use rustvello_core::publication::PublicationChange;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskLanguage};
use rustvello_proto::invocation::TraceContextCarrier;
use rustvello_proto::payload::Payload;
use rustvello_proto::status::InvocationStatus;
use rustvello_test_suite::whole::WholeState;
use serde_json::json;
use tokio::task::JoinSet;

const FOLDER: &str = "CELLER_TROUBLE_FOLDER";
const LISTEN: &str = "CELLER_TROUBLE_LISTEN";
const REFEREE: &str = "CELLER_TROUBLE_REFEREE";
const FLOOR: &str = "CELLER_TROUBLE_FLOOR";

const KEEPERS: usize = 3;
const CLIENTS: usize = 4;
/// Between two turns of a client: the test is about faults, not about speed.
const PAUSE: Duration = Duration::from_millis(10);
/// Runs that are finished before the test goes on.
const WORK: usize = 10;
/// How long a trouble lasts, longer than a keeper may be silent.
const LASTS: Duration = Duration::from_millis(1_000);
/// How long a keeper stands still: the others have the time to replace it.
const STILL: Duration = Duration::from_millis(1_500);
/// Between two looks at the keepers. Each look takes a connection to every one of
/// them, and a machine has only so many ports.
const LOOKS: Duration = Duration::from_millis(100);
/// Until all is well again. A keeper may have to take a full copy, which takes as
/// long as it takes: only one that does not come on is a fault.
const WELL: Duration = Duration::from_secs(60);
const WELL_AT_LAST: Duration = Duration::from_secs(600);

/// What stands in for the memory of the machine: it outlives a killed process.
fn memory_of(folder: &Path) -> PathBuf {
    folder.with_extension("memory")
}

/// One keeper of the group. As a test of its own it does nothing.
#[test]
fn a_keeper_in_trouble() {
    let Ok(folder) = std::env::var(FOLDER) else {
        return;
    };
    let folder = PathBuf::from(folder);
    let settings = KeeperSettings {
        listen: std::env::var(LISTEN).unwrap(),
        referee: std::env::var(REFEREE).unwrap(),
        floor: std::env::var(FLOOR).unwrap().parse().unwrap(),
        limit_ms: 400,
        silent_ms: 800,
        start_ms: 3_000,
        store: StoreSettings {
            refuge_folder: Some(memory_of(&folder)),
            stall_ms: 200,
            ..small()
        },
        folder,
        ..KeeperSettings::default()
    };
    runtime().block_on(async {
        // What it wrote outlives a kill without a flush.
        let disk = trouble::wrap(Watched::new(false));
        let mut keeper = Keeper::start_with_disk(settings, disk).await.unwrap();
        end_with_the_test();
        say_address(keeper.address());
        eprintln!("keeper stopped: {}", keeper.wait().await);
    });
}

// ---------------------------------------------------------------------------
// The keepers
// ---------------------------------------------------------------------------

struct Group {
    // Ended before the folders are removed. Each with its address.
    keepers: Vec<(Program, String)>,
    floor: usize,
    folder: tempfile::TempDir,
}

impl Group {
    fn start(keepers: usize, floor: usize) -> Self {
        let mut group = Self {
            keepers: Vec::new(),
            floor,
            folder: tempfile::TempDir::new().unwrap(),
        };
        for n in 0..keepers {
            let keeper = group.program(n, "127.0.0.1:0");
            group.keepers.push(keeper);
        }
        group.until_well();
        group
    }

    fn folder_of(&self, n: usize) -> PathBuf {
        self.folder.path().join(format!("keeper-{n}"))
    }

    /// The file with the orders for the disk of this keeper.
    fn orders_of(&self, n: usize) -> PathBuf {
        self.folder.path().join(format!("disk-{n}"))
    }

    fn program(&self, n: usize, listen: &str) -> (Program, String) {
        let (folder, orders) = (self.folder_of(n), self.orders_of(n));
        std::fs::create_dir_all(memory_of(&folder)).unwrap();
        let referee = self.folder.path().join("referee.json");
        let mut program = Program::start(
            "trouble::a_keeper_in_trouble",
            &[
                (FOLDER, folder.to_str().unwrap()),
                (LISTEN, listen),
                (REFEREE, &format!("file:{}", referee.display())),
                (FLOOR, &self.floor.to_string()),
                (trouble::VARIABLE, orders.to_str().unwrap()),
            ],
        );
        let address = program.address();
        (program, address)
    }

    /// In the same folder, at the same address.
    fn start_again(&mut self, n: usize) {
        self.keepers[n] = self.program(n, &self.keepers[n].1);
    }

    fn tell(&self, n: usize, order: &str) {
        trouble::tell(&self.orders_of(n), order).unwrap();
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
            if pages.len() == self.keepers.len() && is_so(&pages) {
                return pages;
            }
            assert!(began.elapsed() < AT_MOST, "never: {what}: {pages:#?}");
            std::thread::sleep(LOOKS);
        }
    }

    /// The keeper with the newest epoch that says it writes.
    fn writer(&self) -> usize {
        let writes = |page: &&KeeperStatus| page.role == KeeperRole::Writer;
        let pages = self.until("one keeper writes", |all| {
            all.iter().any(|one| writes(&one))
        });
        let writer = pages.iter().filter(writes).max_by_key(|page| page.epoch);
        let address = &writer.unwrap().address;
        let at = self.keepers.iter().position(|(_, one)| one == address);
        at.expect("a keeper of this group")
    }

    /// Until the clients have finished some more runs.
    fn until_some_work(&mut self, ledger: &Ledger) {
        let finished = || ledger.told().finished.len();
        let (began, before) = (Instant::now(), finished());
        while finished() < before + WORK {
            if began.elapsed() > AT_MOST {
                let told = ledger.told();
                let open = told.asked.iter();
                let open = open.map(|(who, (what, at))| (who, what, at.elapsed()));
                let open: Vec<_> = open.collect();
                let ended = self.keepers.iter_mut().map(|(one, _)| one.has_ended());
                let ended: Vec<bool> = ended.collect();
                panic!(
                    "the clients do not go on: {} runs in {AT_MOST:?}, {} submitted, {} refused, \
                     wrong {:#?}, in vain {:#?}, they wait for {open:#?}, ended keepers {ended:?}: {:#?}",
                    told.finished.len() - before,
                    told.submitted.len(),
                    told.refused,
                    told.wrong.iter().rev().take(5).collect::<Vec<_>>(),
                    told.in_vain,
                    self.pages()
                );
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Until one more submit was answered that the run is saved on this.
    fn until_saved_on(&self, ledger: &Ledger, what: SavedOn) {
        let answers = || ledger.told().saved_on.get(what.as_str()).copied();
        let (began, before) = (Instant::now(), answers());
        while answers() == before {
            assert!(
                began.elapsed() < AT_MOST,
                "no submit says {what}: {:#?}",
                self.pages()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn until_on_memory(&self, keepers: &[usize]) {
        self.until("their answers stand on memory", |all| {
            keepers.iter().all(|n| {
                let page = all.iter().find(|page| page.address == self.keepers[*n].1);
                page.is_some_and(|page| {
                    let mut lines = page.lines.iter();
                    lines.any(|line| matches!(line, Line::InMemory { .. }))
                })
            })
        });
    }

    /// End every trouble, and wait until each keeper is on the list, on its disk,
    /// and has nothing to say but OK. One that has ended by itself is started
    /// again, as Kubernetes does it. The answer: how many were.
    fn until_well(&mut self) -> usize {
        for n in 0..self.keepers.len() {
            self.tell(n, "ok");
        }
        let (began, mut ended) = (Instant::now(), 0);
        let (mut copied, mut came_on) = (Vec::new(), began);
        loop {
            for n in 0..self.keepers.len() {
                if self.keepers[n].0.has_ended() {
                    ended += 1;
                    self.start_again(n);
                }
            }
            let (pages, all) = (self.pages(), self.keepers.len());
            let is_well =
                |page: &KeeperStatus| page.is_ok() && page.takes_part() && page.places.len() == all;
            if pages.len() == all && pages.iter().all(is_well) {
                return ended;
            }
            let copies: Vec<_> = pages
                .iter()
                .map(|page| page.store.trouble.clone())
                .collect();
            if copies != copied {
                (copied, came_on) = (copies, Instant::now());
            }
            let hangs = came_on.elapsed() >= WELL || began.elapsed() >= WELL_AT_LAST;
            // To look at the stacks of its keepers.
            if hangs && std::env::var_os("CELLER_HOLD").is_some() {
                eprintln!("not well again, and the keepers go on: {pages:#?}");
                std::thread::sleep(Duration::from_secs(3_600));
            }
            assert!(!hangs, "not well again: {pages:#?}");
            std::thread::sleep(LOOKS);
        }
    }

    /// Nobody writes any more: all come to the same state.
    fn until_same(&self) {
        let of = |page: &KeeperStatus| (page.store.position, page.store.state.clone());
        self.until("the same state everywhere", |all| {
            all.iter().all(|page| of(page) == of(&all[0]))
        });
    }

    /// Kill all, and check every folder as `rustvello celler verify` does.
    fn end_and_verify(mut self) {
        self.keepers.iter_mut().for_each(|(keeper, _)| keeper.end());
        for n in 0..self.keepers.len() {
            let checked = verify(&Stopped::open(&self.folder_of(n)).unwrap());
            assert!(checked.is_whole(), "keeper {n}: {:?}", checked.faults);
        }
    }
}

async fn connect(addresses: Vec<String>) -> Backends {
    let settings = ClientSettings {
        deadline_ms: 120_000,
        ..ClientSettings::default()
    };
    let client = Client::connect(addresses, Secret::none(), settings);
    let client: Arc<dyn Remote> = client.await.unwrap();
    celler(Link::there(client, "shop"))
}

// ---------------------------------------------------------------------------
// The clients, and what they were told
// ---------------------------------------------------------------------------

struct Times {
    answers: u64,
    last: Instant,
    /// Between two answers to any client.
    longest: Duration,
    /// Of one call.
    slowest: Duration,
}

impl Times {
    fn begin() -> Self {
        Self {
            answers: 0,
            last: Instant::now(),
            longest: Duration::ZERO,
            slowest: Duration::ZERO,
        }
    }

    fn answer(&mut self, asked: Instant) {
        self.answers += 1;
        self.longest = self.longest.max(self.last.elapsed());
        self.slowest = self.slowest.max(asked.elapsed());
        self.last = Instant::now();
    }
}

struct Told {
    submitted: Vec<InvocationId>,
    /// How many answers to a submit said "disk", and how many "memory".
    saved_on: BTreeMap<&'static str, usize>,
    /// With its result.
    finished: HashMap<InvocationId, String>,
    /// From the yes to a claim until its worker gives the run away.
    owners: HashMap<InvocationId, RunnerId>,
    wrong: Vec<String>,
    refused: usize,
    times: Times,
    /// What each client asked last, and when.
    asked: HashMap<RunnerId, (&'static str, Instant)>,
    /// Answers that end a turn and are no fault by themselves: how often, and the
    /// last error of each.
    in_vain: BTreeMap<&'static str, (usize, String)>,
}

/// The counter outside of the store.
struct Ledger(Mutex<Told>);

impl Ledger {
    fn new() -> Self {
        Self(Mutex::new(Told {
            submitted: Vec::new(),
            saved_on: BTreeMap::new(),
            finished: HashMap::new(),
            owners: HashMap::new(),
            wrong: Vec::new(),
            refused: 0,
            times: Times::begin(),
            asked: HashMap::new(),
            in_vain: BTreeMap::new(),
        }))
    }

    fn told(&self) -> MutexGuard<'_, Told> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Note an answer to a change; an error is one that no client may see. Only
    /// that a disk is full is said, for no other disk may have room either.
    fn note<T>(&self, asked: Instant, what: &str, answer: RustvelloResult<T>) -> Option<T> {
        let mut told = self.told();
        told.times.answer(asked);
        match answer {
            Ok(answer) => Some(answer),
            Err(error) if error.to_string().contains("STORE FULL (disk)") => {
                told.refused += 1;
                None
            }
            Err(error) => {
                told.wrong.push(format!("{what}: {error}"));
                None
            }
        }
    }

    fn in_vain<T>(&self, what: &'static str, answer: &RustvelloResult<T>) {
        let mut told = self.told();
        let (times, why) = told.in_vain.entry(what).or_default();
        *times += 1;
        if let Err(error) = answer {
            *why = error.to_string();
        }
    }

    fn asks(&self, me: &RunnerId, what: &'static str) -> Instant {
        let now = Instant::now();
        self.told().asked.insert(me.clone(), (what, now));
        now
    }

    /// One turn of a client: submit a few runs, and take as many to their end.
    async fn turn(&self, on: &Backends, me: &RunnerId, turn: usize) {
        let block: Vec<_> = (0..=turn % 2).map(|_| plain()).collect();
        let runs = block.len();
        let ids = block.iter().map(|run| run.invocation.invocation_id.clone());
        let ids: Vec<InvocationId> = ids.collect();
        let asked = self.asks(me, "a submit");
        let answer = on.publication.submit_block_saved(block).await;
        if let Some((_, saved_on)) = self.note(asked, "a submit", answer) {
            let mut told = self.told();
            told.submitted.extend(ids);
            let saved_on = saved_on.map_or("nothing", SavedOn::as_str);
            *told.saved_on.entry(saved_on).or_default() += 1;
        }
        for n in 0..runs {
            self.take(on, me, &format!("\"{me}/{turn}/{n}\"")).await;
        }
    }

    /// Take a run, if there is one, to this result.
    async fn take(&self, on: &Backends, me: &RunnerId, result: &str) {
        self.asks(me, "a delivery");
        let delivery = on
            .broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, QUEUE);
        let delivery = delivery.await;
        let Ok(Some(delivery)) = delivery else {
            return self.in_vain("a delivery", &delivery);
        };
        let (id, entry) = (delivery.invocation_id, delivery.entry.unwrap());
        let publication = &on.publication;
        self.asks(me, "a claim");
        let claim = publication.claim_delivered(&id, me, entry).await;
        if !matches!(claim, Ok(Some(_))) {
            // Another one was faster, or the yes came too late to begin.
            return self.in_vain("a claim", &claim);
        }
        {
            let mut told = self.told();
            if told.finished.contains_key(&id) {
                told.wrong
                    .push(format!("{id} was given away after its end"));
            }
            if let Some(other) = told.owners.insert(id.clone(), me.clone()) {
                told.wrong.push(format!("{id} belongs to {other} and {me}"));
            }
        }
        let running = PublicationChange::Status(InvocationStatus::Running);
        let trace = TraceContextCarrier::default();
        self.asks(me, "a begin");
        let begun = async {
            publication.change(&id, me, running, false).await?;
            publication.begin_execution(&id, me, 0, &trace).await
        };
        let begun = begun.await;
        // Before the call: once it is done, the run is nobody's.
        self.told().owners.remove(&id);
        if begun.is_err() {
            // As above. The client tells the store that nobody has the run.
            return self.in_vain("a begin", &begun);
        }
        let success = PublicationChange::Success(Payload::from(result));
        let asked = self.asks(me, "a finish");
        let answer = publication.change(&id, me, success, false).await;
        if self.note(asked, "a result", answer).is_some() {
            self.told().finished.insert(id, result.to_owned());
        }
    }

    /// What the store has is what the clients were told.
    fn check(&self, addresses: Vec<String>) {
        let told = self.told();
        assert!(told.wrong.is_empty(), "{:#?}", told.wrong);
        runtime().block_on(async {
            let on = connect(addresses).await;
            let mut checks = JoinSet::new();
            for id in &told.submitted {
                if checks.len() >= 64 {
                    checks.join_next().await.unwrap().unwrap();
                }
                let (on, id) = (on.clone(), id.clone());
                let result = told.finished.get(&id).cloned();
                checks.spawn(async move { is_there(&on, &id, result).await });
            }
            while let Some(check) = checks.join_next().await {
                check.unwrap();
            }
        });
    }
}

async fn is_there(on: &Backends, id: &InvocationId, result: Option<String>) {
    let known = on.control.get_invocation_status(id).await;
    let record = known.unwrap_or_else(|error| panic!("the submitted run {id}: {error}"));
    on.state.get_invocation(id).await.unwrap();
    let Some(result) = result else { return };
    assert_eq!(record.status, InvocationStatus::Success, "{id}");
    let stored = on.state.get_result(id).await.unwrap();
    assert_eq!(stored, Some(Payload::from(result.as_str())), "{id}");
    let history = on.state.get_history(id).await.unwrap();
    let ends = history
        .iter()
        .filter(|entry| entry.status_record.status == InvocationStatus::Success);
    assert_eq!(ends.count(), 1, "{id} finished more than once");
}

/// Do something to the keepers while the clients work.
fn under_load<T>(group: &mut Group, ledger: &Ledger, work: impl FnOnce(&mut Group) -> T) -> T {
    let (stop, addresses) = (AtomicBool::new(false), group.addresses());
    std::thread::scope(|scope| {
        for n in 0..CLIENTS {
            let (stop, addresses) = (&stop, addresses.clone());
            scope.spawn(move || {
                runtime().block_on(async {
                    let on = connect(addresses).await;
                    let me = RunnerId::from_string(format!("client-{n}"));
                    let mut turn = 0;
                    while !stop.load(Ordering::Relaxed) {
                        turn += 1;
                        ledger.turn(&on, &me, turn).await;
                        tokio::time::sleep(PAUSE).await;
                    }
                });
            });
        }
        let _over = AtTheEnd(&stop);
        work(group)
    })
}

// ---------------------------------------------------------------------------
// Each trouble alone
// ---------------------------------------------------------------------------

enum Who {
    Writer,
    Copy,
    All,
}

enum What {
    /// An order for the disk, after which answers stand on memory.
    ToMemory(&'static str),
    /// One after which work goes on, on the disk.
    GoesOn(&'static str),
    /// One during which answers may wait.
    MayWait(&'static str),
    Killed,
    /// While its newest answers stand on memory only.
    KilledOnMemory,
    StandsStill,
}

/// The answer: how many keepers ended by themselves.
fn make_trouble(group: &mut Group, ledger: &Ledger, who: &Who, what: &What) -> usize {
    let writer = group.writer();
    let hit = match who {
        Who::Writer => vec![writer],
        Who::Copy => vec![(writer + 1) % KEEPERS],
        Who::All => (0..KEEPERS).collect(),
    };
    let tell = |group: &Group, order: &str| hit.iter().for_each(|n| group.tell(*n, order));
    match what {
        What::ToMemory(order) => {
            tell(group, order);
            group.until_on_memory(&hit);
            group.until_saved_on(ledger, SavedOn::Memory);
            group.until_some_work(ledger);
            std::thread::sleep(LASTS);
            group.until_some_work(ledger);
        }
        What::GoesOn(order) => {
            tell(group, order);
            group.until_some_work(ledger);
            std::thread::sleep(LASTS);
            group.until_some_work(ledger);
        }
        What::MayWait(order) => {
            tell(group, order);
            std::thread::sleep(LASTS);
        }
        What::Killed => {
            group.keepers[writer].0.end();
            // The others go on without it.
            group.until_some_work(ledger);
            group.start_again(writer);
        }
        What::KilledOnMemory => {
            tell(group, "gone");
            group.until_on_memory(&hit);
            group.until_some_work(ledger);
            group.keepers[writer].0.end();
            // Without its disk it could not start.
            tell(group, "ok");
            group.start_again(writer);
        }
        What::StandsStill => {
            let held = group.keepers[writer].0.held();
            std::thread::sleep(STILL);
            drop(held);
        }
    }
    let ended = group.until_well();
    group.until_saved_on(ledger, SavedOn::Disk);
    group.until_some_work(ledger);
    ended
}

/// Fails if a disk in trouble stops the store, if an answer gets lost with it, or if
/// a keeper does not come back to its disk.
fn each_alone(troubles: &[(&str, Who, What)]) {
    let ledger = Ledger::new();
    let mut group = Group::start(KEEPERS, 2);
    let mut found = Vec::new();
    for (name, who, what) in troubles {
        eprintln!("trouble: {name}");
        let (ended, times) = under_load(&mut group, &ledger, |group| {
            group.until_some_work(&ledger);
            ledger.told().times = Times::begin();
            let ended = make_trouble(group, &ledger, who, what);
            let times = std::mem::replace(&mut ledger.told().times, Times::begin());
            (ended, times)
        });
        group.until_same();
        assert!(ledger.told().wrong.is_empty(), "{:#?}", ledger.told().wrong);
        let ms = |time: Duration| u64::try_from(time.as_millis()).unwrap_or(u64::MAX);
        found.push(json!({
            "trouble": name,
            "longest_without_an_answer_ms": ms(times.longest),
            "slowest_call_ms": ms(times.slowest),
            "answers": times.answers,
            "keepers_that_ended": ended,
        }));
    }

    let line = |cells: [String; 5]| {
        let [trouble, longest, slowest, answers, ended] = cells;
        println!("{trouble:<28}{longest:>20}{slowest:>16}{answers:>10}{ended:>8}");
    };
    line(
        [
            "trouble",
            "no answer for, ms",
            "slowest, ms",
            "answers",
            "ended",
        ]
        .map(str::to_owned),
    );
    for one in &found {
        line([
            one["trouble"].as_str().unwrap_or_default().to_owned(),
            one["longest_without_an_answer_ms"].to_string(),
            one["slowest_call_ms"].to_string(),
            one["answers"].to_string(),
            one["keepers_that_ended"].to_string(),
        ]);
    }
    println!("{}", json!({ "troubles": found }));

    ledger.check(group.addresses());
    group.end_and_verify();
}

#[test]
fn work_goes_on_while_a_disk_is_slow_or_hangs() {
    each_alone(&[
        ("nothing", Who::Writer, What::GoesOn("ok")),
        ("writer: slow disk", Who::Writer, What::GoesOn("slow 100")),
        ("writer: disk hangs", Who::Writer, What::ToMemory("hang")),
        ("copy: disk hangs", Who::Copy, What::ToMemory("hang")),
    ]);
}

#[test]
fn work_goes_on_while_disks_are_gone_or_take_no_writes() {
    each_alone(&[
        ("writer: disk gone", Who::Writer, What::ToMemory("gone")),
        ("copy: disk gone", Who::Copy, What::ToMemory("gone")),
        ("all: disks gone", Who::All, What::ToMemory("gone")),
        (
            "writer: disk read-only",
            Who::Writer,
            What::ToMemory("read-only"),
        ),
    ]);
}

#[test]
fn nothing_is_lost_when_a_disk_is_full_or_cannot_be_read() {
    each_alone(&[
        ("writer: disk full", Who::Writer, What::MayWait("full")),
        ("writer: reads fail", Who::Writer, What::MayWait("no-reads")),
    ]);
}

#[test]
fn work_goes_on_when_the_writer_is_killed_or_stands_still() {
    each_alone(&[
        ("writer: killed", Who::Writer, What::Killed),
        (
            "writer: killed on memory",
            Who::Writer,
            What::KilledOnMemory,
        ),
        ("writer: stands still", Who::Writer, What::StandsStill),
    ]);
}

/// The folder of a keeper that does not run, and its files with finished runs.
fn finished_runs(folder: &Path) -> (Folder, HashSet<String>) {
    let log_file_bytes = small().log_file_bytes;
    let options = Options { log_file_bytes };
    let (folder, _) = Folder::open(RealDisk::new(), &store_folder(folder), options).unwrap();
    let files = folder.files().into_iter();
    let files = files.filter(|file| file.kind == FileKind::Cold);
    let names = files.map(|file| file.name).collect();
    (folder, names)
}

/// Such a keeper is on the list, so nobody sends it what it lacks. With one file
/// missing it could take no submit as the writer.
#[test]
fn a_keeper_that_lacks_files_of_finished_runs_gets_them_from_another() {
    let ledger = Ledger::new();
    let mut group = Group::start(KEEPERS, 2);
    let finished = |all: &[KeeperStatus]| {
        let mut rows = all.iter().map(|page| page.store.rows.iter());
        rows.all(|mut rows| rows.any(|(name, _)| name == "cold_files"))
    };
    // The first one to start mostly writes next: twice it lacks them.
    for has_them in (0..KEEPERS).rev() {
        under_load(&mut group, &ledger, |group| {
            group.until_well();
            group.until("finished runs in files", finished);
            // All at once: whoever writes next, the list stays as it is.
            group
                .keepers
                .iter_mut()
                .for_each(|(keeper, _)| keeper.end());
            let all = finished_runs(&group.folder_of(has_them)).1;
            for n in (0..KEEPERS).filter(|n| *n != has_them) {
                let (mut folder, names) = finished_runs(&group.folder_of(n));
                // On a busy machine one of them may be behind: nothing goes that
                // only this one has.
                let names = names.intersection(&all);
                let names: Vec<_> = names.map(|name| (FileKind::Cold, name.clone())).collect();
                folder.remove_files(&names).unwrap();
            }
            (0..KEEPERS).for_each(|n| group.start_again(n));
            group.until_some_work(&ledger);
            group.until_well();
        });
    }
    group.until_same();
    ledger.check(group.addresses());
    group.end_and_verify();
}

// ---------------------------------------------------------------------------
// All of them at random
// ---------------------------------------------------------------------------

const ORDERS: [&str; 8] = [
    "slow 50",
    "slow 400",
    "hang",
    "gone",
    "gone no-reads",
    "read-only",
    "full",
    "no-reads",
];
/// After so many steps all troubles end, and the store has to be well again.
const REST: u64 = 10;

/// At least `from` and less than `to` milliseconds.
fn pause(dice: &mut Dice, from: usize, to: usize) {
    let ms = from + dice.below(to - from);
    std::thread::sleep(Duration::from_millis(ms as u64));
}

/// One step. A disk stays in trouble while the next steps come.
fn step(group: &mut Group, dice: &mut Dice) {
    let n = dice.below(group.keepers.len());
    match dice.below(10) {
        0..=4 => group.tell(n, dice.pick(&ORDERS)),
        5 | 6 => group.tell(n, "ok"),
        7 | 8 => {
            group.keepers[n].0.end();
            pause(dice, 0, 300);
            // Without its disk it could not start.
            group.tell(n, "ok");
            group.start_again(n);
        }
        _ => {
            let held = group.keepers[n].0.held();
            pause(dice, 200, 1_500);
            drop(held);
        }
    }
    pause(dice, 100, 800);
}

fn play(steps: u64, seed: u64) {
    println!("seed {seed}, {steps} steps");
    let began = Instant::now();
    let mut dice = Dice::new(seed);
    let ledger = Ledger::new();
    let mut group = Group::start(KEEPERS, 2);
    let mut ended = 0;
    under_load(&mut group, &ledger, |group| {
        for done in 1..=steps {
            step(group, &mut dice);
            if done % REST == 0 || done == steps {
                ended += group.until_well();
                group.until_some_work(&ledger);
            }
            if done % 50 == 0 || done == steps {
                let told = ledger.told();
                println!(
                    "step {done} after {} s: {} submits answered, {} results, {ended} keepers \
                     ended by themselves, at most {} ms without an answer",
                    began.elapsed().as_secs(),
                    told.submitted.len(),
                    told.finished.len(),
                    told.times.longest.as_millis()
                );
                assert!(told.wrong.is_empty(), "seed {seed}: {:#?}", told.wrong);
            }
        }
    });
    group.until_same();
    ledger.check(group.addresses());
    group.end_and_verify();
}

/// Each play has a group of its own.
#[test]
fn work_goes_on_through_many_troubles_at_once() {
    seeds::play(&seeds::and_new(1..=3), |seed| play(20, seed));
}

/// Without a seed it is another play each time; the first line says which.
#[test]
#[ignore = "long: steps from CELLER_STEPS"]
fn store_chaos_long() {
    let steps = setting("CELLER_STEPS", 1_000);
    seeds::play(&seeds::only_new(1), |seed| play(steps, seed));
}

// ---------------------------------------------------------------------------
// The honest loss
// ---------------------------------------------------------------------------

/// Submit so many runs, one after the other.
async fn submit(on: &Backends, runs: usize) -> Vec<InvocationId> {
    let mut ids = Vec::new();
    for _ in 0..runs {
        let run = plain();
        let id = run.invocation.invocation_id.clone();
        on.publication.submit(run).await.unwrap();
        ids.push(id);
    }
    ids
}

async fn is_known(on: &Backends, id: &InvocationId) -> bool {
    match on.control.get_invocation_status(id).await {
        Ok(_) => true,
        Err(RustvelloError::InvocationNotFound { .. }) => false,
        Err(error) => panic!("{id}: {error}"),
    }
}

/// The only place stood on memory, and its machine is gone. Fails if the start hides
/// that, or if what is left is not the whole store of an earlier moment.
#[test]
fn a_machine_that_loses_its_memory_says_so_and_has_a_whole_older_store() {
    let mut group = Group::start(1, 1);
    let runtime = runtime();
    let on = runtime.block_on(connect(group.addresses()));
    let on_disk = runtime.block_on(submit(&on, 20));
    group.tell(0, "gone");
    // The first ones show the keeper that its disk is gone.
    let mut later = runtime.block_on(submit(&on, 5));
    group.until_on_memory(&[0]);
    later.extend(runtime.block_on(submit(&on, 20)));
    let last = plain();
    later.push(last.invocation.invocation_id.clone());
    let (_, saved_on) = runtime.block_on(on.publication.submit_saved(last)).unwrap();
    assert_eq!(saved_on, Some(SavedOn::Memory), "the caller is not told");

    group.keepers[0].0.end();
    std::fs::remove_dir_all(memory_of(&group.folder_of(0))).unwrap();
    group.tell(0, "ok");
    group.start_again(0);
    group.until("LOST MEMORY", |all| {
        let mut lines = all[0].lines.iter();
        lines.any(|line| matches!(line, Line::LostMemory { .. }))
    });

    runtime.block_on(async {
        for id in &on_disk {
            assert!(is_known(&on, id).await, "{id} was on the disk");
        }
        let mut lost = 0;
        for id in &later {
            let known = is_known(&on, id).await;
            assert!(
                !known || lost == 0,
                "{id} is there, and one before it is not"
            );
            lost += usize::from(!known);
        }
        assert!(lost > 0, "nothing was lost: this test shows nothing");
        // It goes on from there.
        let new = submit(&on, 1).await;
        assert!(is_known(&on, &new[0]).await);
    });
    group.end_and_verify();
}

/// The disk of the writer hangs, and its machine stands still before the referee can
/// know the first. When it goes on, another one writes: it has to note that, and has
/// only memory for it. Fails if it gives its folder up at once: the next one needs a
/// whole copy of the store.
#[test]
fn a_disk_that_hangs_for_a_moment_costs_no_whole_copy() {
    let ledger = Ledger::new();
    let mut group = Group::start(KEEPERS, 2);
    let writer = group.writer();
    under_load(&mut group, &ledger, |group| {
        group.until_some_work(&ledger);
        // Nobody can write to the referee meanwhile.
        let lock = group.folder.path().join("referee.json.lock");
        let began = Instant::now();
        let locked = loop {
            match RealDisk::new().lock(&lock) {
                Ok(locked) => break locked,
                Err(why) => assert!(began.elapsed() < AT_MOST, "{why}"),
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        group.tell(writer, "hang");
        group.until_on_memory(&[writer]);
        let held = group.keepers[writer].0.held();
        std::thread::sleep(Duration::from_millis(50));
        drop(locked);
        group.until_some_work(&ledger);
        group.tell(writer, "ok");
        drop(held);
        group.until_well();
        group.until_some_work(&ledger);
    });
    let folder = group.folder_of(writer);
    assert_eq!(store_folder(&folder), folder, "it began a new one");
    group.until_same();
    ledger.check(group.addresses());
    group.end_and_verify();
}
