//! Kill test for Celler, the store of Rustvello itself: its keepers and the workers
//! die in the same run.
//!
//! Keepers and workers are processes. While submits go on, both are killed (SIGKILL)
//! in random order and started again. One worker is not killed but stands still until
//! others have its runs, and then goes on: it is late. In the end:
//!
//! - every run whose submit was answered has its result, and no run is open;
//! - each result is from the last start that the store allowed, so a late worker
//!   published nothing for a run that another one had taken over;
//! - the files of every keeper are whole.
//!
//! A run may start more than once: the starts are counted and printed. With three
//! keepers one is killed at a time, and the next one when all three are back.
//!
//! The order has a seed: the same one in every run, and a new one. `CELLER_SEED=<number>`
//! plays one again. A run that was handed to a worker that died before it took it is left
//! alone for a minute; here for 3 s, see `GRACE`.
//!
//! Runs in `make test-fault`. The long runs are part of `make test-celler-long`:
//! `CELLER_KILLS=200 cargo test --release -p rustvello --features
//! celler-fault-injection --test celler_kill -- --ignored`.
#![cfg(all(unix, feature = "celler-fault-injection"))]

// The same processes as in the kill tests of the store alone.
#[allow(dead_code)]
#[path = "../../rustvello-celler/tests/common/program.rs"]
mod program;
#[path = "kills/seeds.rs"]
mod seeds;
/// Hundreds of workers that come and go at once.
#[path = "celler_kill/storm.rs"]
mod storm;

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use program::{end_with_the_test, say_address, AtTheEnd, Program};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};
use rustvello::app::RustvelloApp;
use rustvello::celler::keeper::{Keeper, KeeperRole, KeeperSettings, KeeperStatus, StoreSettings};
use rustvello::celler::net::{keeper_status, ClientSettings};
use rustvello::celler::tools::{verify, Stopped};
use rustvello::celler::OpenOptions;
use rustvello::prelude::*;
use rustvello_core::page::{PageSize, RunFilter};
use rustvello_test_suite::whole::{WholeControl, WholeState};
use seeds::{seeds, Playing};
use tokio::runtime::Runtime;
use tokio::signal::unix::{signal, SignalKind};

/// What the processes are told, as variables of their environment.
const FOLDER: &str = "CELLER_KILL_ALL_FOLDER";
const KEEPER: &str = "CELLER_KILL_ALL_KEEPER";
const LISTEN: &str = "CELLER_KILL_ALL_LISTEN";
const REFEREE: &str = "CELLER_KILL_ALL_REFEREE";
const WORKER: &str = "CELLER_KILL_ALL_WORKER";
const ADDRESS: &str = "CELLER_KILL_ALL_ADDRESS";
/// How many workers are in the process; one when missing.
const CROWD: &str = "CELLER_KILL_ALL_CROWD";
/// How long a body takes, in milliseconds; [`WORK`] when missing.
const WORK_MS: &str = "CELLER_KILL_ALL_WORK_MS";

/// Files beside the stores: a line for each start and end of a body, and what is
/// printed when the test fails.
const BODIES: &str = "bodies";
const EVENTS: &str = "events";

const APP: &str = "celler-kill";
const WORKERS: usize = 3;
const SLOTS: usize = 4;
/// How long a body takes: at any time some of them run, so most kills hit one.
const WORK: Duration = Duration::from_millis(300);

/// Kills in one round: these, and all workers but the one that stands still.
const KEEPER_KILLS: usize = 3;
const KILLS_PER_ROUND: usize = KEEPER_KILLS + WORKERS - 1;
/// The variable of the seeds.
const SEED: &str = "CELLER_SEED";

const LANES: usize = 2;
/// Between two submits of a lane.
const PAUSE: Duration = Duration::from_millis(150);
/// A lane makes a break while so many runs wait: on a slow disk it would be faster
/// than the workers, and a run that is taken back waits behind all the others.
const MOST_QUEUED: usize = 40;
/// How long the second lane waits for an answer: less than a keeper is away.
const HASTY: Duration = Duration::from_millis(200);

/// How long keepers leave alone what a worker received, and did not take.
const GRACE: (&str, &str) = ("RUSTVELLO_GRACE_MS", "3000");

/// The test fails when nothing moves for so long.
const NOTHING_MOVES: Duration = Duration::from_secs(120);
/// How often a test that waits for the last runs says what they wait for.
const SAYS_AGAIN: Duration = Duration::from_secs(5);

/// How long a worker may need to stop when no keeper answers: 5 s for what it begins, and
/// 20 s to save what has ended. Kubernetes gives it 30 s by default.
const STOPS_IDLE: Duration = Duration::from_secs(12);
const STOPS_BUSY: Duration = Duration::from_secs(28);

static STARTS: AtomicU32 = AtomicU32::new(0);

/// The result says which start made it. More recoveries than a run can get here: this
/// test is not about giving up.
#[rustvello::task(module = "celler_kill", max_recoveries = 100)]
async fn double(n: u32) -> RustvelloResult<(u32, String)> {
    let worker = std::env::var(WORKER).unwrap();
    let token = format!("{worker}-{}", STARTS.fetch_add(1, Ordering::Relaxed));
    let run = get_invocation_context().unwrap().invocation_id;
    let runner = get_runner_context().unwrap().runner_id;
    note(format!("start {run} {token} {runner} {}", now())).await;
    tokio::time::sleep(setting(WORK_MS).map_or(WORK, Duration::from_millis)).await;
    note(format!("end {token} {}", now())).await;
    Ok((2 * n, token))
}

/// A line about a body. Not on a thread of the runtime: on a Mac a write to any file waits
/// while a keeper flushes its own, and with it all workers of this process would stand still.
async fn note(line: String) {
    let written = tokio::task::spawn_blocking(move || append(&folder().join(BODIES), &line));
    written.await.unwrap();
}

/// Of a process of this test.
fn folder() -> PathBuf {
    std::env::var(FOLDER).unwrap().into()
}

/// A number that a process of this test was told.
fn setting(name: &str) -> Option<u64> {
    let text = std::env::var(name).ok()?;
    let number = text.parse();
    Some(number.unwrap_or_else(|_| panic!("{name} is a number, not {text:?}")))
}

/// Microseconds, the same clock in every process.
fn now() -> i64 {
    chrono::Utc::now().timestamp_micros()
}

/// One write per line: several processes share a file, and a killed one leaves whole
/// lines.
fn append(path: &Path, line: &str) {
    let file = File::options().create(true).append(true).open(path);
    let line = format!("{line}\n");
    file.unwrap().write_all(line.as_bytes()).unwrap();
}

/// The keepers have files of the usual sizes: to see how fast the store is, and not to
/// find faults. See [`small_sizes`].
const USUAL_SIZES: &str = "CELLER_USUAL_SIZES";
/// So many times the small sizes.
const TIMES: &str = "CELLER_KILL_ALL_TIMES";

/// Unless `CELLER_KILL_LOG` says more.
const LOGS: &str = "warn,rustvello_celler=info";

/// What a process of this test has to say goes to the events.
fn log_to_the_events() {
    let events = File::options()
        .create(true)
        .append(true)
        .open(folder().join(EVENTS));
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("CELLER_KILL_LOG").as_deref().unwrap_or(LOGS))
        .with_ansi(false)
        .with_writer(Mutex::new(events.unwrap()))
        .init();
}

async fn app(address: &str) -> RustvelloApp {
    let options = OpenOptions {
        client: ClientSettings {
            deadline_ms: 300_000,
            ..ClientSettings::default()
        },
        ..OpenOptions::default()
    };
    let app = Rustvello::builder()
        .app_id(APP)
        .auto_discover_tasks()
        .max_pending_seconds(3)
        .heartbeat_interval(1)
        .runner_dead_after_seconds(3)
        .recovery_check_interval(1)
        .celler_with_options(address, APP, options)
        .build()
        .await
        .unwrap();
    // Without it the test would prove the wrong thing.
    app.require_crash_consistent_publication().unwrap();
    app
}

/// As in the kill tests of the store alone: small files, and runs that ended leave the
/// memory at once. Much happens at the edges then, and the disk has far more to do.
fn small_sizes(times: u64) -> StoreSettings {
    StoreSettings {
        log_file_bytes: times * (64 << 10),
        snapshot_log_bytes: times * (128 << 10),
        keep_hours: 0,
        cache_bytes: 64 << 10,
        nightly_hour: None,
        cold_seconds: 0,
        cold_runs: 5 * usize::try_from(times).unwrap(),
        ..StoreSettings::default()
    }
}

/// A keeper that is killed. As a test of its own it does nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_kill_keeper() {
    let Ok(name) = std::env::var(KEEPER) else {
        return;
    };
    log_to_the_events();
    let settings = KeeperSettings {
        folder: folder().join(name),
        listen: std::env::var(LISTEN).unwrap(),
        referee: std::env::var(REFEREE).unwrap(),
        // A fifth of the usual times.
        limit_ms: 1_000,
        silent_ms: 1_600,
        start_ms: 4_000,
        store: if setting(USUAL_SIZES).is_some() {
            StoreSettings::default()
        } else {
            small_sizes(setting(TIMES).unwrap())
        },
        ..KeeperSettings::default()
    };
    let mut keeper = Keeper::start(settings).await.unwrap();
    end_with_the_test();
    say_address(keeper.address());
    // One that stops by itself is not started again: the test would show it.
    eprintln!("keeper stopped: {}", keeper.wait().await);
}

/// A worker that is killed. As a test of its own it does nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_kill_worker() {
    if std::env::var_os(WORKER).is_none() {
        return;
    }
    log_to_the_events();
    end_with_the_test();
    let address = std::env::var(ADDRESS).unwrap();
    let mut crowd = tokio::task::JoinSet::new();
    for _ in 0..setting(CROWD).unwrap_or(1) {
        let address = address.clone();
        let mut stop = signal(SignalKind::terminate()).unwrap();
        // Each with its own connections, like a process of its own.
        crowd.spawn(async move {
            // A process of its own would die of the signal before it has a runner. Here
            // the others listen, and this one has to hear it itself.
            let app = tokio::select! {
                app = app(&address) => app,
                _ = stop.recv() => return,
            };
            let runner = app.into_runner();
            let runner = runner.with_num_workers(SLOTS).with_idle_sleep(20);
            runner.run().await.unwrap();
        });
    }
    while let Some(worker) = crowd.join_next().await {
        worker.unwrap();
    }
}

fn until(what: &str, is_so: impl FnMut() -> bool) {
    until_or_say(what, is_so, String::new);
}

/// With more to say when it never comes.
fn until_or_say(what: &str, mut is_so: impl FnMut() -> bool, more: impl Fn() -> String) {
    let began = Instant::now();
    while !is_so() {
        if began.elapsed() > NOTHING_MOVES {
            panic!("never: {what}\n{}", more());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A body that began.
struct Start {
    run: InvocationId,
    /// `<worker>-<number>`, in the result too.
    token: String,
    runner: RunnerId,
    at: i64,
}

/// By token, for many checks.
fn by_token(starts: &[Start]) -> HashMap<&str, &Start> {
    let starts = starts.iter();
    starts.map(|start| (start.token.as_str(), start)).collect()
}

/// Runs, each with its argument.
#[derive(Default)]
struct Submits {
    answered: Vec<(InvocationId, u32)>,
    /// Each of them may be there or not.
    unanswered: Vec<(InvocationId, u32)>,
}

/// Who submits, and looks at the runs from outside.
struct Client {
    app: RustvelloApp,
    runtime: Runtime,
    bodies: PathBuf,
}

impl Client {
    fn new(folder: &Path, address: &str) -> Self {
        let runtime = Runtime::new().unwrap();
        Self {
            app: runtime.block_on(app(address)),
            runtime,
            bodies: folder.join(BODIES),
        }
    }

    fn wait<T>(&self, what: impl Future<Output = T>) -> T {
        self.runtime.block_on(what)
    }

    /// Submit one run after the other. Whoever has no patience goes away before the
    /// answer, like a caller that dies.
    fn submit(&self, lane: u32, patience: Duration, stop: &AtomicBool) -> Submits {
        let task = DoubleTask::new();
        let mut submits = Submits::default();
        for n in (lane..).step_by(LANES) {
            while !stop.load(Ordering::Relaxed) && self.queued() > MOST_QUEUED {
                std::thread::sleep(PAUSE);
            }
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let run = InvocationId::new();
            let params = DoubleParams { n };
            let submit = self
                .app
                .submit_call_with_id(run.clone(), &task, params, None);
            match self.wait(async { tokio::time::timeout(patience, submit).await }) {
                Ok(Ok(_)) => submits.answered.push((run, n)),
                Ok(Err(error)) => panic!("a client repeats until it has an answer: {error}"),
                Err(_) => submits.unanswered.push((run, n)),
            }
            std::thread::sleep(PAUSE);
        }
        submits
    }

    fn queued(&self) -> usize {
        self.wait(self.app.broker().count_invocations(None))
            .unwrap()
    }

    /// All starts, and the tokens of those that came to the end of their body, with the
    /// time.
    fn bodies(&self) -> (Vec<Start>, HashMap<String, i64>) {
        let text = std::fs::read_to_string(&self.bodies).unwrap_or_default();
        let (mut starts, mut ends) = (Vec::new(), HashMap::new());
        for line in text.lines() {
            let words: Vec<&str> = line.split(' ').collect();
            match words[..] {
                ["start", run, token, runner, at] => starts.push(Start {
                    run: InvocationId::from_string(run),
                    token: token.to_owned(),
                    runner: RunnerId::from_string(runner),
                    at: at.parse().unwrap(),
                }),
                ["end", token, at] => {
                    ends.insert(token.to_owned(), at.parse().unwrap());
                }
                _ => panic!("no line of a body: {line}"),
            }
        }
        (starts, ends)
    }

    /// The starts of a worker that have not come to their end.
    fn open_starts(&self, worker: usize) -> Vec<Start> {
        let (mut starts, ends) = self.bodies();
        let name = format!("{worker}-");
        starts.retain(|start| start.token.starts_with(&name) && !ends.contains_key(&start.token));
        starts
    }

    fn history(&self, run: &InvocationId) -> Vec<InvocationHistory> {
        self.wait(self.app.state_backend().get_history(run))
            .unwrap()
    }

    /// Whether another worker has started the run since.
    fn is_taken_over(&self, start: &Start) -> bool {
        let history = self.history(&start.run);
        let mut others = history
            .iter()
            .map(|entry| &entry.status_record)
            .filter(|record| record.status == InvocationStatus::Running)
            .map(|record| record.runner_id.as_ref() == Some(&start.runner))
            .skip_while(|is_own| !is_own);
        others.any(|is_own| !is_own)
    }

    /// What is known of a run, for a test that fails.
    fn story(&self, run: &InvocationId) -> String {
        let mut story = vec![format!("run {run}:")];
        for entry in self.history(run) {
            let record = entry.status_record;
            story.push(format!(
                "{} {:?} {:?} {:?}",
                record.timestamp, record.status, record.runner_id, entry.message
            ));
        }
        let bodies = std::fs::read_to_string(&self.bodies).unwrap_or_default();
        let of_run = bodies
            .lines()
            .filter(|line| line.contains(&run.to_string()));
        story.extend(of_run.map(str::to_owned));
        story.join("\n")
    }

    /// Wait until no run is open, for as long as something moves.
    fn until_no_run_is_open(&self) {
        let open: Vec<InvocationStatus> = ALL_STATUSES
            .iter()
            .copied()
            .filter(|status| !status.is_terminal())
            .collect();
        let control = self.app.orchestrator();
        let (mut left, mut moved) = (usize::MAX, Instant::now());
        let mut said = Instant::now();
        while left > 0 {
            let now = self.wait(control.count_invocations(None, Some(&open)));
            let now = now.unwrap();
            if now != left {
                (left, moved) = (now, Instant::now());
            }
            if said.elapsed() > SAYS_AGAIN {
                said = Instant::now();
                let of = |status: &InvocationStatus| {
                    let only = [*status];
                    let number = control.count_invocations(None, Some(&only));
                    (self.wait(number).unwrap(), *status)
                };
                let some: Vec<_> = open.iter().map(of).filter(|(n, _)| *n > 0).collect();
                println!("still open: {some:?}, {} in the queue", self.queued());
            }
            if moved.elapsed() > NOTHING_MOVES {
                let open = RunFilter::default().with_statuses(&open);
                let some = control.list_runs(&open, None, PageSize::new(3));
                let some = self.wait(some).unwrap().items;
                let stories: Vec<String> = some
                    .iter()
                    .map(|run| self.story(&run.invocation_id))
                    .collect();
                panic!("{left} runs stay open, among them {}", stories.join("\n"));
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Check the result of a run, and give the token of the start that made it. That
    /// is the last start that the store allowed, so nothing came from a worker that
    /// had lost the run.
    fn check(&self, run: &InvocationId, n: u32, starts: &HashMap<&str, &Start>) -> String {
        let status = self.wait(self.app.get_status(run));
        let status = status.unwrap_or_else(|error| panic!("{run} is lost: {error}"));
        assert_eq!(status, InvocationStatus::Success, "{}", self.story(run));
        let result = self.wait(self.app.get_result(run)).unwrap();
        let result = result.unwrap_or_else(|| panic!("no result: {}", self.story(run)));
        let (doubled, token): (u32, String) = serde_json::from_str(&result).unwrap();
        assert_eq!(doubled, 2 * n, "{}", self.story(run));

        let start = starts.get(token.as_str());
        let start = start.expect("the start of a result");
        assert_eq!(start.run, *run, "{token} made the result of another run");
        let allowed: Vec<_> = self
            .history(run)
            .into_iter()
            .map(|entry| (entry.status_record.status, entry.status_record.runner_id))
            .filter(|(status, _)| *status == InvocationStatus::Running || status.is_terminal())
            .collect();
        let runner = Some(start.runner.clone());
        assert!(
            allowed.ends_with(&[
                (InvocationStatus::Running, runner.clone()),
                (InvocationStatus::Success, runner),
            ]),
            "the result of {token} is not from the last start: {}",
            self.story(run)
        );
        let ends = allowed.iter().filter(|(status, _)| status.is_terminal());
        assert_eq!(ends.count(), 1, "{}", self.story(run));
        token
    }
}

/// What happens to a process.
enum Fate {
    KeeperDies(usize),
    WorkerDies(usize),
    WorkerStandsStill(usize),
}

/// The keepers and the workers; they end with this, also when the test fails.
struct Processes {
    folder: PathBuf,
    referee: String,
    /// See [`TIMES`].
    times: u64,
    /// Each with its address.
    keepers: Vec<(Program, String)>,
    /// Each with its number, which no other one ever had.
    workers: Vec<(Program, usize)>,
    next_worker: usize,
}

impl Processes {
    fn start(folder: &Path, keepers: usize) -> Self {
        let mut all = Self::only_keepers(folder, keepers, 1);
        for _ in 0..WORKERS {
            let worker = all.worker();
            all.workers.push(worker);
        }
        all
    }

    fn only_keepers(folder: &Path, keepers: usize, times: u64) -> Self {
        let referee = match keepers {
            1 => "none".to_owned(),
            _ => format!("file:{}", folder.join("referee.json").display()),
        };
        let mut all = Self {
            folder: folder.to_owned(),
            referee,
            times,
            keepers: Vec::new(),
            workers: Vec::new(),
            next_worker: 0,
        };
        for n in 0..keepers {
            let keeper = all.keeper(n, "127.0.0.1:0");
            all.keepers.push(keeper);
        }
        all
    }

    /// Returns when it listens.
    fn keeper(&self, n: usize, listen: &str) -> (Program, String) {
        let name = format!("keeper-{n}");
        let mut program = Program::start(
            "celler_kill_keeper",
            &[
                (FOLDER, self.folder.to_str().unwrap()),
                (KEEPER, &name),
                (LISTEN, listen),
                (REFEREE, &self.referee),
                (TIMES, &self.times.to_string()),
                GRACE,
            ],
        );
        let address = program.address();
        (program, address)
    }

    fn worker(&mut self) -> (Program, usize) {
        self.machine(1, WORK)
    }

    /// A process with so many workers.
    fn machine(&mut self, crowd: usize, work: Duration) -> (Program, usize) {
        let number = self.next_worker;
        self.next_worker += 1;
        let program = Program::start(
            "celler_kill_worker",
            &[
                (FOLDER, self.folder.to_str().unwrap()),
                (WORKER, &number.to_string()),
                (ADDRESS, &self.address()),
                (CROWD, &crowd.to_string()),
                (WORK_MS, &work.as_millis().to_string()),
                GRACE,
            ],
        );
        (program, number)
    }

    fn address(&self) -> String {
        let addresses: Vec<&str> = self
            .keepers
            .iter()
            .map(|(_, address)| address.as_str())
            .collect();
        format!("celler://{}", addresses.join(","))
    }

    /// Whether every keeper has everything, and one of them writes.
    fn are_whole(&self, client: &Client) -> bool {
        let pages = self.pages(client);
        let writes = |role: KeeperRole| role == KeeperRole::Writer;
        pages.len() == self.keepers.len()
            && pages.iter().any(|page| writes(page.role))
            && pages.iter().all(|page| {
                (writes(page.role) || page.role == KeeperRole::Copy)
                    && page.places.len() == self.keepers.len()
            })
    }

    fn pages(&self, client: &Client) -> Vec<KeeperStatus> {
        let pages = client.wait(keeper_status(&self.address(), None));
        pages.unwrap_or_default()
    }

    /// What each keeper says of itself, a line for each.
    fn words(&self, client: &Client) -> String {
        let pages = self.pages(client);
        let pages = pages.iter().map(|page| {
            let stages = page.flow.stages.iter();
            let stages: Vec<_> = stages
                .map(|one| format!("{} {}", one.stage, one.micros / 1_000))
                .collect();
            format!(
                "  {} {:?}, on the list: {}, at {}, {} behind, ms: {}, {:?}",
                page.address,
                page.role,
                page.is_listed(),
                page.store.position,
                page.behind,
                stages.join(" "),
                page.lines
            )
        });
        pages.collect::<Vec<_>>().join("\n")
    }

    fn until_whole(&self, client: &Client) {
        let said = std::cell::Cell::new(Instant::now());
        let is_so = || {
            let whole = self.are_whole(client);
            if !whole && said.get().elapsed() > SAYS_AGAIN {
                said.set(Instant::now());
                println!("not whole yet:\n{}", self.words(client));
            }
            whole
        };
        until("every keeper has everything", is_so);
    }

    /// Say what happens, in between what the processes say.
    fn note(&self, what: &str) {
        let now = chrono::Utc::now().format("%FT%T%.6fZ");
        append(&self.folder.join(EVENTS), &format!("{now} TEST {what}"));
    }

    /// In any order: a keeper dies three times, or each of three once; one worker stands
    /// still, and the others die. The answer: the starts that the one was late with.
    fn round(&mut self, client: &Client, dice: &mut StdRng) -> Vec<Start> {
        let mut workers: Vec<usize> = (0..WORKERS).collect();
        workers.shuffle(dice);
        let still = workers.remove(0);
        let mut fates = vec![Fate::WorkerStandsStill(still)];
        fates.extend(workers.into_iter().map(Fate::WorkerDies));
        fates.extend((0..KEEPER_KILLS).map(|n| Fate::KeeperDies(n % self.keepers.len())));
        fates.shuffle(dice);

        let mut late = Vec::new();
        for fate in fates {
            std::thread::sleep(Duration::from_millis(dice.random_range(200..=1_000)));
            match fate {
                Fate::KeeperDies(n) => {
                    self.until_whole(client);
                    self.note(&format!("keeper {n} is killed"));
                    self.keepers[n].0.end();
                    std::thread::sleep(Duration::from_millis(dice.random_range(0..=600)));
                    // The next one takes the same folder and the same address.
                    let address = self.keepers[n].1.clone();
                    self.keepers[n] = self.keeper(n, &address);
                    self.note(&format!("keeper {n} is back"));
                }
                Fate::WorkerDies(n) => {
                    self.note(&format!("worker {} is killed", self.workers[n].1));
                    self.workers[n].0.end();
                    self.workers[n] = self.worker();
                }
                Fate::WorkerStandsStill(n) => late = self.stand_still(n, client),
            }
        }

        until_or_say(
            "others have the runs of the late worker",
            || late.iter().all(|start| client.is_taken_over(start)),
            || {
                let stories = late.iter().map(|start| client.story(&start.run));
                let stories: Vec<String> = stories.collect();
                format!("{} runs wait\n{}", client.queued(), stories.join("\n"))
            },
        );
        self.note(&format!("worker {} goes on", self.workers[still].1));
        self.workers[still].0.go_on();
        until("the late worker comes to the end of its bodies", || {
            let (_, ends) = client.bodies();
            late.iter().all(|start| ends.contains_key(&start.token))
        });
        late
    }

    /// Stop a worker in the middle of its bodies. The answer: those.
    fn stand_still(&self, n: usize, client: &Client) -> Vec<Start> {
        let (program, number) = &self.workers[n];
        let mut late = Vec::new();
        until("a worker stands still in the middle of a body", || {
            if client.open_starts(*number).is_empty() {
                return false;
            }
            program.stand_still();
            // Until it does, and what it was writing is there.
            std::thread::sleep(Duration::from_millis(50));
            late = client.open_starts(*number);
            late.retain(|start| !client.is_taken_over(start));
            if late.is_empty() {
                program.go_on();
            }
            !late.is_empty()
        });
        let tokens: Vec<&str> = late.iter().map(|start| start.token.as_str()).collect();
        self.note(&format!("worker {number} stands still in {tokens:?}"));
        late
    }
}

impl Drop for Processes {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let events = std::fs::read_to_string(self.folder.join(EVENTS));
            println!("{}", events.unwrap_or_default());
        }
    }
}

/// Every seed at once, each with keepers and workers of its own.
fn kill_with_every_seed(keepers: usize, rounds: usize) {
    std::thread::scope(|scope| {
        for seed in seeds(SEED) {
            scope.spawn(move || kill_keepers_and_workers(keepers, rounds, seed));
        }
    });
}

fn kill_keepers_and_workers(keepers: usize, rounds: usize, seed: u64) {
    let _playing = Playing { name: SEED, seed };
    println!("{SEED}={seed}, {rounds} rounds");
    let began = Instant::now();
    let mut dice = StdRng::seed_from_u64(seed);
    let folder = tempfile::TempDir::new().unwrap();
    // Ended before the folder is removed.
    let mut processes = Processes::start(folder.path(), keepers);
    let client = Client::new(folder.path(), &processes.address());

    let mut late = Vec::new();
    let stop = AtomicBool::new(false);
    let [patient, hasty] = std::thread::scope(|scope| {
        let lanes = [(0, NOTHING_MOVES), (1, HASTY)].map(|(lane, patience)| {
            let (client, stop) = (&client, &stop);
            scope.spawn(move || client.submit(lane, patience, stop))
        });
        let over = AtTheEnd(&stop);
        for _ in 0..rounds {
            late.extend(processes.round(&client, &mut dice));
        }
        drop(over);
        lanes.map(|lane| lane.join().unwrap())
    });
    assert!(patient.unanswered.is_empty(), "no answer to a submit");
    client.until_no_run_is_open();
    processes.until_whole(&client);

    let (starts, ends) = client.bodies();
    let tokens = by_token(&starts);
    let mut results = HashMap::new();
    for (run, n) in patient.answered.iter().chain(&hasty.answered) {
        results.insert(run.clone(), client.check(run, *n, &tokens));
    }
    let answered = results.len();
    let control = client.app.orchestrator();
    for (run, n) in &hasty.unanswered {
        match client.wait(control.get_invocation_status(run)) {
            Err(RustvelloError::InvocationNotFound { .. }) => {}
            Err(error) => panic!("{run}: {error}"),
            Ok(_) => {
                results.insert(run.clone(), client.check(run, *n, &tokens));
            }
        }
    }
    for start in &late {
        let (run, token) = (&start.run, &start.token);
        let result = &results[run];
        assert_ne!(result, token, "it was late: {}", client.story(run));
    }

    drop(processes);
    for n in 0..keepers {
        let stopped = Stopped::open(&folder.path().join(format!("keeper-{n}")));
        let checked = verify(&stopped.unwrap());
        assert!(checked.is_whole(), "keeper {n}: {:?}", checked.faults);
    }

    let mut started: HashMap<&InvocationId, usize> = HashMap::new();
    for start in &starts {
        *started.entry(&start.run).or_default() += 1;
    }
    let made: HashSet<&String> = results.values().collect();
    println!(
        "{SEED}={seed}, {keepers} keepers, {} kills, {:.1} s: {answered} answered submits, \
         {} without an answer of which {} are there; {} starts, {} runs started more than \
         once, {} bodies ended for nothing, {} of them of a worker that was late",
        rounds * KILLS_PER_ROUND,
        began.elapsed().as_secs_f32(),
        hasty.unanswered.len(),
        results.len() - answered,
        starts.len(),
        started.values().filter(|times| **times > 1).count(),
        ends.keys().filter(|token| !made.contains(token)).count(),
        late.len(),
    );
}

/// The rounds of a long run.
fn many_rounds() -> usize {
    let kills = std::env::var("CELLER_KILLS").ok();
    let kills = kills.and_then(|kills| kills.parse().ok()).unwrap_or(50);
    (kills / KILLS_PER_ROUND).max(1)
}

/// Fails if a change is answered before it is on the disk, if a repeated call counts
/// twice, or if a worker may publish for a run that it has lost.
#[test]
fn celler_no_run_is_lost_when_its_keeper_and_its_workers_are_killed() {
    kill_with_every_seed(1, 1);
}

#[test]
#[ignore = "long: kills from CELLER_KILLS"]
fn celler_no_run_is_lost_when_its_keeper_and_its_workers_are_killed_long() {
    kill_with_every_seed(1, many_rounds());
}

/// Fails if a change is answered before two keepers have it. Every keeper is killed
/// once, so at least one kill hits the one that writes.
#[test]
fn celler_no_run_is_lost_when_one_of_three_keepers_and_workers_are_killed() {
    kill_with_every_seed(3, 1);
}

#[test]
#[ignore = "long: kills from CELLER_KILLS"]
fn celler_no_run_is_lost_when_one_of_three_keepers_and_workers_are_killed_long() {
    kill_with_every_seed(3, many_rounds());
}

/// Workers that are told to stop while no keeper answers. `busy`: a body runs at that
/// moment, and its result finds no store.
fn stop_without_a_keeper(gone: impl FnOnce(&mut Program), busy: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut processes = Processes::start(dir.path(), 1);
    let client = Client::new(dir.path(), &processes.address());
    // Every worker is up once it has run something.
    let mut n = 0;
    until("every worker runs", || {
        n += 1;
        let task = DoubleTask::new();
        client
            .wait(client.app.call(&task, DoubleParams { n }))
            .unwrap();
        (0..WORKERS).all(|worker| {
            let (starts, _) = client.bodies();
            let mine = format!("{worker}-");
            starts.iter().any(|start| start.token.starts_with(&mine))
        })
    });
    if !busy {
        client.until_no_run_is_open();
    }
    gone(&mut processes.keepers[0].0);
    if !busy {
        // Until the upkeep of the workers waits for the keeper too.
        std::thread::sleep(Duration::from_secs(7));
    }
    let took: Vec<Option<Duration>> = std::thread::scope(|scope| {
        let stops = processes
            .workers
            .iter_mut()
            .map(|(program, _)| scope.spawn(move || program.stops(Duration::from_secs(40))));
        let stops: Vec<_> = stops.collect();
        stops.into_iter().map(|stop| stop.join().unwrap()).collect()
    });
    println!("busy {busy}, the workers ended after {took:?}");
    let limit = if busy { STOPS_BUSY } else { STOPS_IDLE };
    assert!(
        took.iter()
            .all(|took| took.is_some_and(|took| took < limit)),
        "told to stop, the workers ended after {took:?}"
    );
}

/// Fails if a worker hears that it has to stop only when its calls to the store are over.
#[test]
fn celler_idle_workers_stop_soon_when_no_keeper_answers() {
    std::thread::scope(|scope| {
        scope.spawn(|| stop_without_a_keeper(|keeper| keeper.stand_still(), false));
        scope.spawn(|| stop_without_a_keeper(Program::end, false));
    });
}

/// Fails if each of the calls that save a result waits until its own time is over.
#[test]
fn celler_busy_workers_stop_when_no_keeper_answers() {
    stop_without_a_keeper(|keeper| keeper.stand_still(), true);
}
