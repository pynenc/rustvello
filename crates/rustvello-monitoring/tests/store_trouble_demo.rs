//! The monitor over a shop whose store is a Celler store in trouble: three keepers,
//! two workers and one client, while disks get slow, hang and go away, a keeper is
//! killed, another one is not heard, and more work comes than there is memory for.
//!
//! - For a person: `make store-demo` plays it every 8 minutes until Ctrl-C and says
//!   each step on the terminal. With `STORE_DEMO_SHOTS=1` it waits for Enter after
//!   each step, so that a picture can be taken; `@shot <name>` says of what.
//! - As a test: the same play once, and each step ends as soon as the diary of the
//!   store tells what the step is about. Then nothing that the store accepted is lost.
//!
//! The keepers and the workers are processes of their own. They end with this one,
//! however it ends. All files are in one temporary folder, also what stands in for
//! the shared memory of the machines; only a killed demo leaves it.

#[allow(dead_code)]
mod common;
// The same processes as in the kill tests of the store.
#[allow(dead_code)]
#[path = "../../rustvello-celler/tests/common/program.rs"]
mod program;

use std::collections::HashMap;
use std::net::{Ipv4Addr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use common::{should_keep_alive, start_test_server_on, TestAppSetup, TestServer};
use program::{end_with_the_test, say_address, Program};
use rustvello::celler::keeper::{Keeper, KeeperRole, KeeperSettings, KeeperStatus, Line};
use rustvello::celler::net::keeper_status;
use rustvello::celler::{
    trouble, CellerBroker, CellerOrchestrator, CellerPayloadStore, CellerStateBackend,
    CellerTriggerStore, ClientSettings, Link, OpenOptions, StoreSettings,
};
use rustvello::prelude::*;
use rustvello_core::context::RUNNER_CTX;
use rustvello_core::payload::PayloadManager;
use rustvello_core::state_backend::StateBackend;
use rustvello_core::store_story::{Footing, StoreStory, StoryKind, StoryQuery};
use rustvello_test_suite::whole::WholeState;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::mpsc;

/// What the processes are told, as variables of their environment.
const FOLDER: &str = "STORE_DEMO_FOLDER";
const KEEPER: &str = "STORE_DEMO_KEEPER";
const LISTEN: &str = "STORE_DEMO_LISTEN";
const WORKER: &str = "STORE_DEMO_WORKER";
const QUEUES: &str = "STORE_DEMO_QUEUES";
const ADDRESS: &str = "STORE_DEMO_ADDRESS";
/// The bodies are so many times shorter than in the demo.
const FASTER: &str = "STORE_DEMO_FASTER";

const APP: &str = "shop";
const DEMO_PORT: u16 = 8766;
const KEEPERS: usize = 3;
/// Each with the queues it takes from.
const WORKERS: [(&str, &str); 2] = [("web-1", "default"), ("web-2", "default,media")];
const SLOTS: usize = 4;
/// In the short play: it waits until the runs of the burst have ended.
const MORE_SLOTS: usize = 16;

const TICK: Duration = Duration::from_secs(1);
/// The client gives a submit up after this; it is not counted as accepted then.
const PATIENCE: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(200);
/// No condition of the test may need longer.
const DEADLINE: Duration = Duration::from_secs(120);

/// How long a person has to look at the steps of the demo. The test does not wait so
/// long, see [`Sign`].
const QUIET: Duration = Duration::from_secs(60);
const SLOW: Duration = Duration::from_secs(60);
const HANGS: Duration = Duration::from_secs(40);
const GONE: Duration = Duration::from_secs(30);
const DEAD: Duration = Duration::from_secs(10);
const AWAY: Duration = Duration::from_secs(15);
/// At most, until submits are slowed.
const BURST: Duration = Duration::from_secs(45);
/// After each trouble.
const CALM: Duration = Duration::from_secs(30);
/// The next round begins so long after this one, or when it is over.
const ROUND: Duration = Duration::from_secs(8 * 60);

// ---------------------------------------------------------------------------
// The tasks of the shop, as in the demo of the monitor
// ---------------------------------------------------------------------------

/// Takes `from_ms` to `to_ms`. The same `seed` always takes the same time.
async fn work(seed: u64, from_ms: u64, to_ms: u64) {
    static SHORTER: OnceLock<u32> = OnceLock::new();
    let faster = SHORTER.get_or_init(|| {
        let faster = std::env::var(FASTER).ok();
        faster.and_then(|text| text.parse().ok()).unwrap_or(1)
    });
    let spread = seed.wrapping_mul(7_919) % (to_ms - from_ms);
    tokio::time::sleep(Duration::from_millis(from_ms + spread) / *faster).await;
}

fn seed(text: &str) -> u64 {
    text.bytes().map(u64::from).sum()
}

#[rustvello::task(module = "shop")]
async fn price_order(order: u64) -> u64 {
    work(order, 60, 600).await;
    10 + order % 90
}

#[rustvello::task(module = "shop")]
async fn close_order(order: u64) -> String {
    work(order, 800, 2_600).await;
    format!("order {order} closed")
}

#[rustvello::task(module = "shop", rate_limit = "90/m")]
async fn send_receipt(order: u64) -> String {
    work(order, 150, 350).await;
    format!("receipt {order} sent")
}

#[rustvello::task(module = "shop", queue = "media")]
async fn resize_image(image: String, width: u64) -> String {
    work(seed(&image), 1_000, 2_500).await;
    format!("{image} at {width} px")
}

/// Two at once, see [`register`].
#[rustvello::task(module = "shop", concurrency = "task", on_concurrency_limit = "wait")]
async fn charge_card(order: u64, amount: f64) -> String {
    work(order, 1_200, 3_000).await;
    format!("order {order}: {amount:.2} paid")
}

/// One row of nine has no price.
#[rustvello::task(module = "shop")]
async fn import_row(file: String, row: u64) -> RustvelloResult<u64> {
    work(row, 80, 250).await;
    if row % 9 == 4 {
        return Err(RustvelloError::TaskExecution {
            error_type: "ValueError".to_owned(),
            message: format!("{file}, row {row}: price is empty"),
            traceback: None,
            error_types: Vec::new(),
        });
    }
    Ok(row)
}

#[rustvello::task(module = "shop")]
async fn export_orders(month: String, region: String) -> u64 {
    work(seed(&month) + seed(&region), 18_000, 30_000).await;
    18_234
}

/// Quick: thousands of them come at once.
#[rustvello::task(module = "shop")]
async fn send_newsletter(customer: u64) -> u64 {
    work(customer, 2, 6).await;
    customer
}

fn register(app: &mut RustvelloApp) -> RustvelloResult<()> {
    app.register(PriceOrderTask::new())?;
    app.register(CloseOrderTask::new())?;
    app.register(SendReceiptTask::new())?;
    app.register(ResizeImageTask::new())?;
    // The attribute has no option for the number of places.
    let mut charge_card = ChargeCardTask::new();
    charge_card.config.running_concurrency = Some(2);
    app.register(charge_card)?;
    app.register(ImportRowTask::new())?;
    app.register(ExportOrdersTask::new())?;
    app.register(SendNewsletterTask::new())
}

/// The shop over the store at `address`, for a worker with these queues or, without
/// any, for the client and the monitor.
async fn open_shop(address: &str, queues: &[&str]) -> TestAppSetup {
    let mut config = AppConfig::new(APP);
    config.broker_queues = vec!["default".to_owned(), "media".to_owned()];
    config.runner_queues = queues.iter().map(ToString::to_string).collect();
    config.heartbeat_interval_seconds = 2;
    config.runner_dead_after_seconds = 15;
    config.recovery_check_interval_seconds = 2;
    config.max_pending_seconds = 15;
    // The demo may run for hours, so it forgets what finished an hour ago.
    config.auto_final_invocation_purge_hours = 1.0;
    // The atomic services: a worker asks every 2.4 s whether it is its turn.
    config.atomic_service_check_interval_minutes = 0.04;

    let options = OpenOptions {
        client: ClientSettings {
            deadline_ms: 120_000,
            ..ClientSettings::default()
        },
        ..OpenOptions::default()
    };
    let link: Link = rustvello::celler::open(address, APP, options)
        .await
        .unwrap();
    let broker: Arc<dyn Broker> = Arc::new(CellerBroker::new(link.clone()));
    let orchestrator: Arc<dyn InvocationControlBackend> =
        Arc::new(CellerOrchestrator::new(link.clone()));
    let state_backend: Arc<dyn StateBackend> = Arc::new(CellerStateBackend::new(link.clone()));
    let trigger_store: Arc<dyn TriggerStore> = Arc::new(CellerTriggerStore::new(link.clone()));
    let payloads = Arc::new(PayloadManager::new(
        Arc::new(CellerPayloadStore::new(link)),
        PayloadConfig::default(),
    ));
    let mut app = RustvelloApp::with_backends_and_triggers(
        config.clone(),
        Arc::clone(&broker),
        Arc::clone(&orchestrator),
        Arc::clone(&state_backend),
        Arc::clone(&payloads),
        Some(TriggerManager::new(Arc::clone(&trigger_store))),
    );
    register(&mut app).unwrap();
    let ids = app.task_registry().task_ids();
    let mut task_ids: Vec<TaskId> = ids.into_iter().cloned().collect();
    task_ids.sort_by_cached_key(ToString::to_string);
    TestAppSetup {
        app,
        config,
        broker,
        orchestrator,
        state_backend,
        trigger_store,
        payloads,
        task_ids,
    }
}

// ---------------------------------------------------------------------------
// The other processes. As tests of their own they do nothing.
// ---------------------------------------------------------------------------

fn told(name: &str) -> String {
    std::env::var(name).unwrap()
}

/// So little that one burst fills it. The short play waits for all of these runs,
/// and each of them for several flushes of the disk.
fn memory() -> u64 {
    if should_keep_alive(false) {
        4 << 20
    } else {
        1 << 19
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_demo_keeper() {
    let Ok(name) = std::env::var(KEEPER) else {
        return;
    };
    let folder = PathBuf::from(told(FOLDER));
    let listen = told(LISTEN);
    let settings = KeeperSettings {
        folder: folder.join(&name),
        // With a name, others call it by that name.
        address: (!listen.starts_with("127.")).then(|| listen.clone()),
        listen,
        referee: format!("file:{}", folder.join("referee.json").display()),
        // A third of the usual times.
        limit_ms: 1_500,
        silent_ms: 3_000,
        start_ms: 10_000,
        store: StoreSettings {
            memory_bytes: memory(),
            log_file_bytes: 4 << 20,
            snapshot_log_bytes: 16 << 20,
            keep_hours: 1,
            // Finished runs make room soon.
            cold_seconds: 10,
            cold_runs: 20,
            refuge_folder: Some(memory_of(&folder, &name)),
            ..StoreSettings::default()
        },
        ..KeeperSettings::default()
    };
    let mut keeper = Keeper::start(settings).await.unwrap();
    end_with_the_test();
    say_address(keeper.address());
    eprintln!("{name} stopped: {}", keeper.wait().await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_demo_worker() {
    let Ok(host) = std::env::var(WORKER) else {
        return;
    };
    end_with_the_test();
    let queues = told(QUEUES);
    let queues: Vec<&str> = queues.split(',').collect();
    let shop = open_shop(&told(ADDRESS), &queues).await;
    let runner = shop.app.into_runner();
    let demo = told(FASTER) == "1";
    let slots = if demo { SLOTS } else { MORE_SLOTS };
    let runner = runner.with_num_workers(slots).with_idle_sleep(50);
    let id = runner.runner_id().clone();
    tokio::spawn(name_slots(shop.state_backend, id, host));
    runner.run().await.unwrap();
}

/// Give a worker and its slots a host of their own: the name of this machine is
/// nobody's business. Slots can appear at any time.
async fn name_slots(state: Arc<dyn StateBackend>, runner_id: RunnerId, host: String) {
    let id = runner_id.as_str();
    loop {
        let mut contexts = state
            .get_runner_contexts_by_parent(id)
            .await
            .unwrap_or_default();
        contexts.extend(state.get_runner_context(id).await.ok().flatten());
        for mut context in contexts {
            if context.hostname != host {
                host.clone_into(&mut context.hostname);
                let _ = state.store_runner_context(&context).await;
            }
        }
        tokio::time::sleep(POLL).await;
    }
}

fn start_worker(folder: &Path, (host, queues): (&str, &str), address: &str, demo: bool) -> Program {
    let mut program = Program::start(
        "store_demo_worker",
        &[
            (FOLDER, folder.to_str().unwrap()),
            (WORKER, host),
            (QUEUES, queues),
            (ADDRESS, address),
            (FASTER, if demo { "1" } else { "10" }),
        ],
    );
    // Somebody has to read what the test harness in it says now and then.
    let mut output = program.output();
    std::thread::spawn(move || std::io::copy(&mut output, &mut std::io::sink()));
    program
}

// ---------------------------------------------------------------------------
// The keepers, from outside
// ---------------------------------------------------------------------------

/// What stands in for the memory of its machine.
fn memory_of(folder: &Path, keeper: &str) -> PathBuf {
    folder.join(format!("{keeper}.memory"))
}

fn name_of(n: usize) -> String {
    format!("keeper-{}", n + 1)
}

/// The file with the orders for the disk of this keeper.
fn orders_of(folder: &Path, n: usize) -> PathBuf {
    folder.join(format!("{}.disk", name_of(n)))
}

/// Where a keeper listens: at a free port, under its name where this machine finds
/// such names.
fn place_of(n: usize) -> String {
    let host = format!("{}.localhost", name_of(n));
    let found = (host.as_str(), 0).to_socket_addrs();
    if !found.is_ok_and(|mut found| found.any(|at| at.ip() == Ipv4Addr::LOCALHOST)) {
        return "127.0.0.1:0".to_owned();
    }
    let free = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    format!("{host}:{}", free.local_addr().unwrap().port())
}

/// Returns when it listens. The answer: where.
fn start_keeper(folder: &Path, n: usize, listen: &str) -> (Program, String) {
    let name = name_of(n);
    std::fs::create_dir_all(memory_of(folder, &name)).unwrap();
    let mut program = Program::start(
        "store_demo_keeper",
        &[
            (FOLDER, folder.to_str().unwrap()),
            (KEEPER, &name),
            (LISTEN, listen),
            (trouble::VARIABLE, orders_of(folder, n).to_str().unwrap()),
        ],
    );
    let address = program.address();
    // With a name, the keepers call each other by it.
    let named = !listen.starts_with("127.");
    (program, if named { listen.to_owned() } else { address })
}

struct Keepers {
    folder: PathBuf,
    /// Each with its address.
    all: Vec<(Program, String)>,
}

impl Keepers {
    async fn start(folder: &Path) -> Self {
        let mut keepers = Self {
            folder: folder.to_owned(),
            all: Vec::new(),
        };
        for n in 0..KEEPERS {
            keepers.all.push(start_keeper(folder, n, &place_of(n)));
        }
        keepers.until_well().await;
        keepers
    }

    fn address(&self) -> String {
        let addresses: Vec<&str> = self.all.iter().map(|(_, one)| one.as_str()).collect();
        format!("celler://{}", addresses.join(","))
    }

    /// Its name and where it is, for people.
    fn shown(&self, n: usize) -> String {
        let address = &self.all[n].1;
        if address.starts_with(&name_of(n)) {
            return address.clone();
        }
        format!("{} ({address})", name_of(n))
    }

    /// What each keeper says of itself.
    async fn pages(&self) -> Vec<KeeperStatus> {
        let pages = keeper_status(&self.address(), None).await;
        pages.unwrap_or_default()
    }

    async fn writer(&self) -> usize {
        let mut writer = 0;
        until("one keeper writes", async || {
            let pages = self.pages().await;
            let writes = pages.iter().filter(|page| page.role == KeeperRole::Writer);
            let newest = writes.max_by_key(|page| page.epoch);
            let at = newest.and_then(|page| {
                let mut all = self.all.iter();
                all.position(|(_, address)| *address == page.address)
            });
            writer = at.unwrap_or(writer);
            at.is_some()
        })
        .await;
        writer
    }

    async fn copy(&self) -> usize {
        (self.writer().await + 1) % KEEPERS
    }

    /// Each does its part, and everything is on the disks.
    async fn are_well(&self) -> bool {
        let pages = self.pages().await;
        pages.len() == KEEPERS
            && pages.iter().all(|page| {
                let mut lines = page.lines.iter();
                page.takes_part()
                    && page.places.len() == KEEPERS
                    && !lines.any(|line| matches!(line, Line::InMemory { .. }))
            })
    }

    async fn until_well(&self) {
        until("all keepers are well", async || self.are_well().await).await;
    }

    async fn submits_are_slowed(&self) -> bool {
        let pages = self.pages().await;
        let mut lines = pages.iter().flat_map(|page| &page.lines);
        lines.any(|line| matches!(line, Line::Slowed { .. }))
    }

    fn tell(&self, n: usize, order: &str) {
        trouble::tell(&orders_of(&self.folder, n), order).unwrap();
    }

    fn tell_all(&self, order: &str) {
        (0..KEEPERS).for_each(|n| self.tell(n, order));
    }

    /// A new process in the same folder, at the same address.
    async fn start_again(&mut self, n: usize) {
        let (folder, address) = (self.folder.clone(), self.all[n].1.clone());
        // Not here: the client is on this thread too, and would stand still.
        let start = tokio::task::spawn_blocking(move || start_keeper(&folder, n, &address));
        self.all[n] = start.await.unwrap();
    }

    /// As Kubernetes does it with one that ended by itself.
    async fn start_those_that_ended(&mut self) {
        for n in 0..KEEPERS {
            if self.all[n].0.has_ended() {
                say(&format!("{} had ended and is started again", self.shown(n)));
                self.start_again(n).await;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The client
// ---------------------------------------------------------------------------

/// What the client was told, outside of the store.
#[derive(Default)]
struct Book {
    /// Only in the short play: the demo goes on for hours.
    accepted: Vec<InvocationId>,
    /// Since the last step.
    answers: usize,
    slowest: Duration,
    unanswered: usize,
    refused: usize,
}

struct Client {
    app: RustvelloApp,
    keeps_book: bool,
    book: Mutex<Book>,
}

impl Client {
    fn book(&self) -> MutexGuard<'_, Book> {
        self.book.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What the store wrote down about itself since `from`. `None` while it does not
    /// answer.
    async fn diary(&self, from: DateTime<Utc>) -> Option<StoreStory> {
        let mut query = StoryQuery::new(from, Utc::now());
        query.max_events = 5_000;
        query.max_samples = 0;
        let story = self.app.state_backend().store_story(&query).await;
        story.ok().flatten()
    }

    fn note(
        &self,
        asked: Instant,
        answer: Result<RustvelloResult<Vec<InvocationId>>, tokio::time::error::Elapsed>,
    ) {
        let mut book = self.book();
        book.slowest = book.slowest.max(asked.elapsed());
        match answer {
            Ok(Ok(runs)) => {
                book.answers += runs.len();
                if self.keeps_book {
                    book.accepted.extend(runs);
                }
            }
            Ok(Err(_)) => book.refused += 1,
            Err(_) => book.unanswered += 1,
        }
    }

    async fn send<T: Task>(&self, task: T, params: T::Params) {
        let asked = Instant::now();
        let submit = async {
            let run = self.app.submit_call(&task, params).await?;
            Ok::<_, RustvelloError>(vec![run.invocation_id().clone()])
        };
        self.note(asked, tokio::time::timeout(PATIENCE, submit).await);
    }

    /// A little work at every tick, for as long as somebody waits for it.
    async fn sell(&self) {
        let mut ticks = tokio::time::interval(TICK);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut tick = 0;
        loop {
            ticks.tick().await;
            self.sell_some(tick).await;
            tick += 1;
        }
    }

    async fn sell_some(&self, tick: u64) {
        let order = 1_000 + tick;
        self.send(PriceOrderTask::new(), PriceOrderParams { order })
            .await;
        self.send(CloseOrderTask::new(), CloseOrderParams { order })
            .await;
        if tick.is_multiple_of(2) {
            self.send(SendReceiptTask::new(), SendReceiptParams { order })
                .await;
        }
        if tick % 5 == 1 {
            for (order, amount) in [(order, 14.0), (order + 1, 32.5)] {
                self.send(ChargeCardTask::new(), ChargeCardParams { order, amount })
                    .await;
            }
        }
        if tick % 10 == 3 {
            for row in 1..=9 {
                let file = format!("prices-{:02}.csv", 1 + tick / 10 % 99);
                self.send(ImportRowTask::new(), ImportRowParams { file, row })
                    .await;
            }
        }
        if tick % 15 == 5 {
            for number in 0..6 {
                let params = ResizeImageParams {
                    image: format!("email/{:03}.png", (tick + number) % 900),
                    width: 320,
                };
                self.send(ResizeImageTask::new(), params).await;
            }
        }
        if tick % 60 == 7 {
            let params = ExportOrdersParams {
                month: format!("2026-{:02}", 1 + tick / 60 % 12),
                region: "west".to_owned(),
            };
            self.send(ExportOrdersTask::new(), params).await;
        }
    }

    /// A newsletter to more customers than the memory of the store has room for,
    /// until submits are slowed: in the demo for this long, else until it is full.
    async fn burst(&self, keepers: &Keepers, demo: Option<Duration>) {
        const BLOCK: u64 = 100;
        let task = SendNewsletterTask::new();
        let began = Instant::now();
        let mut customer = 0;
        while began.elapsed() < demo.unwrap_or(DEADLINE) && !keepers.submits_are_slowed().await {
            let block = (customer..customer + BLOCK)
                .map(|customer| SendNewsletterParams { customer })
                .collect();
            customer += BLOCK;
            let asked = Instant::now();
            let submit = async {
                let runs = self.app.submit_many_calls(&task, block).await?;
                let ids = runs.iter().map(|run| run.invocation_id().clone());
                Ok::<_, RustvelloError>(ids.collect::<Vec<_>>())
            };
            let answer = tokio::time::timeout(Duration::from_secs(5), submit).await;
            let is_full = matches!(answer, Ok(Err(_)));
            self.note(asked, answer);
            if is_full && demo.is_none() {
                return;
            }
            // The store counts its memory once a second: the test, which waits for every
            // run, must not bring many more than there is room for.
            if is_full || demo.is_none() {
                tokio::time::sleep(POLL).await;
            }
        }
    }
}

/// The web process that submits.
fn caller() -> RunnerContext {
    let mut context = RunnerContext::external();
    context.runner_id = RunnerId::from_string(format!("api-1-{}", context.pid));
    context.app_id = Arc::from(APP);
    context.hostname = "api-1".to_owned();
    context
}

async fn until(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    let start = Instant::now();
    while !holds().await {
        assert!(start.elapsed() < DEADLINE, "timed out: {what}");
        tokio::time::sleep(POLL).await;
    }
}

// ---------------------------------------------------------------------------
// The play
// ---------------------------------------------------------------------------

fn say(what: &str) {
    eprintln!("{}  {what}", chrono::Local::now().format("%H:%M:%S"));
}

/// What a step of the test waits for, as long as [`DEADLINE`].
#[derive(Debug, Clone, Copy)]
enum Sign {
    /// So many more submits are accepted.
    Accepted(usize),
    /// This keeper, or each of them, stands on memory by the diary.
    OnMemory(Option<usize>),
    /// The diary tells such an event of this step.
    Told(StoryKind),
    /// All keepers are well, also by the diary. Without that the next trouble of the
    /// same kind would be no news for it.
    Well,
}

struct Play<'a> {
    keepers: Keepers,
    client: &'a Client,
    /// For a person: a step lasts its time, and not until its sign.
    demo: bool,
    /// Each line on stdin, when it waits for them.
    enter: Option<mpsc::UnboundedReceiver<()>>,
    /// Of the picture that can be taken now.
    name: &'static str,
    /// When this step began.
    since: DateTime<Utc>,
}

impl Play<'_> {
    /// Say what comes, and how the client got on since the step before.
    fn step(&mut self, name: &'static str, what: &str) {
        self.name = name;
        self.since = Utc::now();
        let book = {
            let mut book = self.client.book();
            let accepted = std::mem::take(&mut book.accepted);
            let new = Book {
                accepted,
                ..Book::default()
            };
            std::mem::replace(&mut *book, new)
        };
        let mut so_far = format!(
            "{} submits accepted, the slowest answer after {} ms",
            book.answers,
            book.slowest.as_millis()
        );
        if book.refused + book.unanswered > 0 {
            so_far += &format!(
                ", {} refused, {} without an answer",
                book.refused, book.unanswered
            );
        }
        say(&format!("{what}   [{so_far}]"));
    }

    async fn hold(&mut self, time: Duration, sign: Sign) {
        if !self.demo {
            return self.wait_for(sign).await;
        }
        tokio::time::sleep(time).await;
        if let Some(enter) = &mut self.enter {
            eprintln!("@shot {}   (Enter to go on)", self.name);
            // `None`: stdin is closed, and nobody can press a key.
            let _ = enter.recv().await;
        }
    }

    /// Wait for the sign, and then for one more submit: the shop goes on.
    async fn wait_for(&mut self, sign: Sign) {
        let began = Instant::now();
        let mut answers = self.client.book().answers;
        let mut seen = false;
        while !seen || self.client.book().answers <= answers {
            assert!(
                began.elapsed() < DEADLINE,
                "timed out in the step {}: {sign:?}, seen: {seen}",
                self.name
            );
            tokio::time::sleep(POLL).await;
            if !seen && self.is_seen(sign, answers).await {
                seen = true;
                answers = self.client.book().answers;
            }
        }
    }

    /// `before`: the submits accepted in this step when the wait began.
    async fn is_seen(&mut self, sign: Sign, before: usize) -> bool {
        match sign {
            Sign::Accepted(more) => self.client.book().answers >= before + more,
            Sign::OnMemory(who) => {
                let stands = self.footings().await;
                let mut asked = (0..KEEPERS).filter(|n| who.is_none_or(|one| one == *n));
                asked.all(|n| {
                    let on_memory = [Footing::Memory, Footing::CatchingUp];
                    stands[n].is_some_and(|footing| on_memory.contains(&footing))
                })
            }
            Sign::Told(kind) => {
                let story = self.client.diary(self.since).await;
                story.is_some_and(|story| story.events.iter().any(|event| event.kind == kind))
            }
            Sign::Well => {
                self.keepers.start_those_that_ended().await;
                let stands = self.footings().await;
                stands.iter().all(|footing| *footing == Some(Footing::Disk))
                    && self.keepers.are_well().await
            }
        }
    }

    /// What the answers of each keeper stand on now, by the diary.
    async fn footings(&self) -> Vec<Option<Footing>> {
        let story = self.client.diary(self.since).await;
        let footing_of = |address: &str| {
            let mut tracks = story.as_ref()?.keepers.iter();
            let track = tracks.find(|track| track.name == address)?;
            Some(track.spans.last()?.footing)
        };
        let keepers = self.keepers.all.iter();
        keepers.map(|(_, address)| footing_of(address)).collect()
    }

    async fn round(&mut self) {
        let began = Instant::now();
        self.step("quiet", "All is quiet");
        self.hold(QUIET, Sign::Accepted(5)).await;

        let writer = self.keepers.writer().await;
        let who = self.keepers.shown(writer);
        self.keepers.tell(writer, "slow 300");
        self.step(
            "slow-writer",
            &format!(
                "The disk of {who}, which writes, is 300 ms slower: care moves the writer, \
                 but not twice in 10 minutes"
            ),
        );
        // Care looks every 15 seconds and acts when it finds the same thing twice.
        self.hold(SLOW, Sign::Told(StoryKind::Care)).await;
        self.keepers.tell(writer, "ok");

        let copy = self.keepers.copy().await;
        let who = self.keepers.shown(copy);
        self.keepers.tell(copy, "hang");
        self.step(
            "copy-on-memory",
            &format!("The disk of {who}, a copy, hangs: it goes on in memory"),
        );
        self.hold(HANGS, Sign::OnMemory(Some(copy))).await;
        self.keepers.tell(copy, "ok");
        self.step(
            "copy-back",
            &format!("The disk of {who} is back and gets what it missed"),
        );
        self.calm().await;

        self.keepers.tell_all("gone");
        self.step(
            "no-disks",
            "The disks of all three are gone: work goes on in memory",
        );
        self.hold(GONE, Sign::OnMemory(None)).await;
        self.keepers.tell_all("ok");
        self.step("disks-back", "All disks are back and get what they missed");
        self.calm().await;

        let writer = self.keepers.writer().await;
        let who = self.keepers.shown(writer);
        self.keepers.all[writer].0.end();
        self.step(
            "writer-killed",
            &format!("{who}, which wrote, is killed: a copy takes over"),
        );
        self.hold(DEAD, Sign::Told(StoryKind::WriterChanged)).await;
        self.keepers.start_again(writer).await;
        self.step("writer-back", &format!("{who} is started again"));
        self.calm().await;

        self.step(
            "burst",
            "A newsletter to thousands of customers fills the memory: care slows submits",
        );
        let demo = self.demo.then_some(BURST);
        self.client.burst(&self.keepers, demo).await;
        if !self.demo {
            self.wait_for(Sign::Told(StoryKind::SubmitsSlowed)).await;
        }
        self.calm().await;

        let copy = self.keepers.copy().await;
        let who = self.keepers.shown(copy);
        let held = self.keepers.all[copy].0.held();
        self.step(
            "keeper-away",
            &format!("Nobody hears {who}, as when its network is gone: the others go on"),
        );
        self.hold(AWAY, Sign::Told(StoryKind::KeeperUnlisted)).await;
        drop(held);
        self.step(
            "keeper-back",
            &format!("{who} is heard again and gets what it missed"),
        );
        let rest = ROUND.saturating_sub(began.elapsed());
        self.hold(rest.max(CALM), Sign::Well).await;
    }

    async fn calm(&mut self) {
        self.keepers.start_those_that_ended().await;
        self.hold(CALM, Sign::Well).await;
    }
}

/// Every line on stdin.
fn lines_on_stdin() -> mpsc::UnboundedReceiver<()> {
    let (pressed, enter) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lines() {
            if line.is_err() || pressed.send(()).is_err() {
                return;
            }
        }
    });
    enter
}

// ---------------------------------------------------------------------------
// The two ways to run
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_store_in_trouble() {
    let shots = std::env::var("STORE_DEMO_SHOTS").is_ok_and(|set| set == "1");
    let demo = shots || should_keep_alive(false);
    // Outside of what a signal ends: the processes are gone before their files.
    let folder = TempDir::new().unwrap();
    let path = folder.path().to_owned();
    let show = RUNNER_CTX.scope(caller(), show(path.clone(), demo, shots));
    let stopped = tokio::select! {
        biased;
        () = stop_signal() => true,
        () = show => false,
    };
    match folder.close() {
        Ok(()) => eprintln!("\nThe store is closed. Nothing is left behind."),
        Err(error) => eprintln!("\nRemove {} yourself: {error}", path.display()),
    }
    assert!(demo || !stopped, "stopped before the end");
}

async fn show(folder: PathBuf, demo: bool, shots: bool) {
    let began = Utc::now();
    let keepers = Keepers::start(&folder).await;
    let address = keepers.address();
    let workers = WORKERS.map(|worker| start_worker(&folder, worker, &address, demo));
    let client = Client {
        app: open_shop(&address, &[]).await.app,
        keeps_book: !demo,
        book: Mutex::default(),
    };
    let listener = demo_listener(demo).await;
    let server = start_test_server_on(open_shop(&address, &[]).await, false, listener).await;
    if demo {
        print_tour(&server.url);
    }
    for n in 0..KEEPERS {
        say(&format!(
            "{}: process {}",
            keepers.shown(n),
            keepers.all[n].0.id()
        ));
    }
    for ((host, queues), worker) in WORKERS.iter().zip(&workers) {
        say(&format!("{host} ({queues}): process {}", worker.id()));
    }

    let mut play = Play {
        keepers,
        client: &client,
        demo,
        enter: shots.then(lines_on_stdin),
        name: "",
        since: began,
    };
    tokio::select! {
        () = client.sell() => {}
        () = async {
            loop {
                play.round().await;
                if !demo {
                    break;
                }
            }
        } => {}
    }
    play.step("end", "The play is over");
    check(&play.keepers, &client, &server, began).await;
    drop(workers);
}

fn print_tour(url: &str) {
    eprintln!(
        "\nThe monitor of a shop whose store gets into trouble: {url}   (stop it with Ctrl-C)"
    );
    eprintln!(
        "  1. {url}/store?time_range=5m  who writes, what the answers stand on, what happened"
    );
    eprintln!(
        "  2. {url}/invocations/timeline?time_range=5m  the runs, and the keepers beside them"
    );
    eprintln!("  3. {url}/  what is wrong now\n");
}

/// Port 8766 or `MONITOR_PORT` for the demo, any free one for the test.
async fn demo_listener(demo: bool) -> TcpListener {
    let port = std::env::var("MONITOR_PORT").ok();
    let port = port.and_then(|port| port.parse().ok()).unwrap_or(DEMO_PORT);
    let port = if demo { port } else { 0 };
    match TcpListener::bind(("127.0.0.1", port)).await {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("Port {port} cannot be used ({error}), so any free one is taken.");
            TcpListener::bind("127.0.0.1:0").await.unwrap()
        }
    }
}

/// Ctrl-C, SIGTERM, or the terminal is closed.
async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate()).unwrap();
        let mut hangup = signal(SignalKind::hangup()).unwrap();
        tokio::select! {
            result = tokio::signal::ctrl_c() => result.unwrap(),
            _ = terminate.recv() => {}
            _ = hangup.recv() => {}
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await.unwrap();
}

/// What the diary has to tell after one round.
const HAPPENED: [StoryKind; 7] = [
    StoryKind::KeeperStarted,
    StoryKind::WriterChanged,
    StoryKind::OnMemory,
    StoryKind::DiskBack,
    StoryKind::Reconciled,
    StoryKind::Care,
    StoryKind::SubmitsSlowed,
];

async fn check(keepers: &Keepers, client: &Client, server: &TestServer, began: DateTime<Utc>) {
    keepers.until_well().await;

    let accepted = std::mem::take(&mut client.book().accepted);
    assert!(!accepted.is_empty(), "the store accepted nothing");
    let mut open = accepted.clone();
    // On a slow machine thousands of them take a while: only a stand-still is a fault.
    let mut went_on = Instant::now();
    while !open.is_empty() {
        let mut left = Vec::new();
        // One question for many runs: there can be thousands.
        for some in open.chunks(500) {
            let statuses = client.app.get_invocation_statuses(some).await;
            let statuses: HashMap<_, _> = statuses.unwrap().into_iter().collect();
            for run in some {
                let status = statuses.get(run);
                if !status
                    .unwrap_or_else(|| panic!("{run} is lost"))
                    .is_terminal()
                {
                    left.push(run.clone());
                }
            }
        }
        if left.len() < open.len() {
            went_on = Instant::now();
        }
        open = left;
        let first = open.first();
        assert!(
            went_on.elapsed() < DEADLINE,
            "{} accepted runs do not end, the first is {first:?}",
            open.len()
        );
        tokio::time::sleep(POLL).await;
    }
    say(&format!("All {} accepted runs have ended", accepted.len()));

    let mut missing = HAPPENED.to_vec();
    // The keepers write their diary a little later.
    let start = Instant::now();
    while !missing.is_empty() {
        let story = client.diary(began).await.expect("Celler keeps a diary");
        assert_eq!(story.keepers.len(), KEEPERS, "{:#?}", story.keepers);
        missing.retain(|kind| story.events.iter().all(|event| event.kind != *kind));
        assert!(
            missing.is_empty() || start.elapsed() < DEADLINE,
            "the diary has no {missing:?}: {:#?}",
            story.events
        );
        tokio::time::sleep(POLL).await;
    }

    for path in ["/store", "/invocations/timeline"] {
        let page = server.page(path).await;
        for (_, address) in &keepers.all {
            assert!(page.contains(address), "{path} does not show {address}");
        }
    }
}
