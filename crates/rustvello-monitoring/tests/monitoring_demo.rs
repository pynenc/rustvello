//! The monitor over a small shop that really works: runs that wait, fail, are tried
//! again and are taken over from a worker that died.
//!
//! - As a test: one wave of work with short times, then the pages are read.
//! - For a person: `make monitor-demo` keeps it open and sends work again and again.
//!
//! Everything is in a SQLite file in a temporary directory, which is removed at the
//! end, also after Ctrl-C (only a killed process leaves it). In memory, a run that a
//! worker took from the queue and had not started yet would be lost with that worker.
//!
//! A worker dies when its task is dropped: its bodies and its heartbeats stop at once
//! and nothing is written, as when a process is killed.

#[allow(dead_code)]
mod common;

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use common::{
    should_keep_alive, start_test_server, start_test_server_on, TestAppSetup, TestServer,
};
use regex::Regex;
use rustvello::prelude::*;
use rustvello::sqlite::db::{Database, SqliteOptions, SqliteSynchronous};
use rustvello::sqlite::prelude::*;
use rustvello_core::context::RUNNER_CTX;
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_core::suspension::{get_waiting, WaitKind};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const APP: &str = "shop";
const SLOTS: usize = 4;
const POLL: Duration = Duration::from_millis(20);
/// No condition of the test may need longer.
const DEADLINE: Duration = Duration::from_secs(60);

const ORDERS: &[&str] = &["default"];
const MEDIA: &[&str] = &["media"];

const DEMO_PORT: u16 = 8765;
/// The demo sends a little work at each step; after a round it starts again.
const STEP: Duration = Duration::from_secs(5);
const STEPS_PER_ROUND: u64 = 10;
const FIRST_DEATH: u64 = 3;
const STEPS_BETWEEN_DEATHS: u64 = 36;
const STEPS_WITHOUT_WORKER: u64 = 8;
const STEPS_TO_APPROVAL: u64 = 8;

/// Submits, also from inside a workflow.
static CLIENT: OnceLock<RustvelloApp> = OnceLock::new();
/// The bodies are this many times shorter than in the demo.
static FASTER: OnceLock<u32> = OnceLock::new();

fn client() -> &'static RustvelloApp {
    CLIENT.get().expect("set before the first run")
}

// ---------------------------------------------------------------------------
// The tasks of the shop
// ---------------------------------------------------------------------------

fn shorter(time: Duration) -> Duration {
    time / *FASTER.get().expect("set before the first run")
}

/// Takes `from_ms` to `to_ms`. The same `seed` always takes the same time.
async fn work(seed: u64, from_ms: u64, to_ms: u64) {
    let spread = seed.wrapping_mul(7_919) % (to_ms - from_ms);
    tokio::time::sleep(shorter(Duration::from_millis(from_ms + spread))).await;
}

fn seed(text: &str) -> u64 {
    text.bytes().map(u64::from).sum()
}

fn failure(error_type: &str, message: String) -> RustvelloError {
    RustvelloError::TaskExecution {
        error_type: error_type.to_owned(),
        message,
        traceback: None,
        error_types: Vec::new(),
    }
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

#[rustvello::task(
    module = "shop",
    rate_limit = "60/m",
    rate_limit_by = "keys",
    key_arguments = ["customer"]
)]
async fn sync_orders(customer: u64, page: u64) -> u64 {
    work(customer + page, 120, 400).await;
    20
}

#[rustvello::task(module = "shop", queue = "media")]
async fn resize_image(image: String, width: u64) -> String {
    work(seed(&image), 2_000, 4_000).await;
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
        let message = format!("{file}, row {row}: price is empty");
        return Err(failure("ValueError", message));
    }
    Ok(row)
}

/// EUR answers at once, GBP at the third attempt, anything else never.
#[rustvello::task(
    module = "shop",
    max_retries = 3,
    retry_for_errors = ["ConnectionError"],
    retry_delay_ms = 3_000,
    retry_backoff = 2.0,
    retry_jitter = "none"
)]
async fn fetch_rates(currency: String) -> RustvelloResult<f64> {
    work(seed(&currency), 300, 450).await;
    let tried = get_invocation_context().map_or(0, |context| context.num_retries);
    let works_after = match currency.as_str() {
        "EUR" => 0,
        "GBP" => 2,
        _ => u32::MAX,
    };
    if tried < works_after {
        let message = format!("rates.example.org: connection reset while reading {currency}");
        return Err(failure("ConnectionError", message));
    }
    Ok(1.25)
}

#[rustvello::task(module = "shop")]
async fn export_orders(month: String, region: String) -> u64 {
    work(seed(&month) + seed(&region), 18_000, 30_000).await;
    18_234
}

#[rustvello::workflow(module = "shop")]
async fn monthly_report(month: String) -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let mut exports = Vec::new();
    for region in ["north", "south"] {
        let params = ExportOrdersParams {
            month: month.clone(),
            region: region.to_owned(),
        };
        let export = client()
            .submit_step(&root, region, &ExportOrdersTask::new(), params)
            .await?;
        exports.push(export);
    }
    let mut rows = 0;
    for export in &exports {
        rows += export.wait(POLL).await?;
    }
    let most = Duration::from_secs(4 * 3_600);
    let answer: Option<String> = root.wait_signal_async("approval", Some(most)).await?;
    let pause = shorter(Duration::from_secs(20));
    root.sleep_async("before sending", pause).await?;
    let by = answer.unwrap_or_else(|| "nobody".to_owned());
    Ok(format!("{month}: {rows} rows, approved by {by}"))
}

const TASKS: [&str; 10] = [
    "price_order",
    "close_order",
    "send_receipt",
    "sync_orders",
    "resize_image",
    "charge_card",
    "import_row",
    "fetch_rates",
    "export_orders",
    "monthly_report",
];

fn register(app: &mut RustvelloApp) -> RustvelloResult<()> {
    app.register(PriceOrderTask::new())?;
    app.register(CloseOrderTask::new())?;
    app.register(SendReceiptTask::new())?;
    app.register(SyncOrdersTask::new())?;
    app.register(ResizeImageTask::new())?;
    // The attribute has no option for the number of places.
    let mut charge_card = ChargeCardTask::new();
    charge_card.config.running_concurrency = Some(2);
    app.register(charge_card)?;
    app.register(ImportRowTask::new())?;
    app.register(FetchRatesTask::new())?;
    app.register(ExportOrdersTask::new())?;
    app.register(MonthlyReportTask::new())
}

// ---------------------------------------------------------------------------
// The shop and its workers
// ---------------------------------------------------------------------------

struct Shop {
    config: AppConfig,
    broker: Arc<dyn Broker>,
    orchestrator: Arc<dyn InvocationControlBackend>,
    state: Arc<dyn StateBackend>,
    payloads: Arc<PayloadManager>,
    triggers: Arc<dyn TriggerStore>,
    /// Has the database.
    files: TempDir,
}

impl Shop {
    /// Only one per process: the bodies find the shop through [`CLIENT`].
    async fn open(demo: bool) -> Self {
        let mut config = AppConfig::new(APP);
        config.broker_queues = vec!["default".to_owned(), "media".to_owned()];
        config.heartbeat_interval_seconds = if demo { 2 } else { 1 };
        config.runner_dead_after_seconds = if demo { 10 } else { 3 };
        config.recovery_check_interval_seconds = 1;
        config.max_pending_seconds = 10;
        // The demo may run for hours, so it forgets what finished an hour ago.
        config.auto_final_invocation_purge_hours = 1.0;
        config.atomic_service_interval_minutes = 1.0;
        config.atomic_service_spread_margin_minutes = 0.1;
        config.atomic_service_check_interval_minutes = 0.1;
        let files = TempDir::new().unwrap();
        // Fast: a power cut may take the last runs of this shop.
        let options = SqliteOptions {
            synchronous: SqliteSynchronous::Normal,
            ..SqliteOptions::default()
        };
        let path = files.path().join("demo.db");
        let db = Arc::new(Database::open_with_options(path, APP, options).unwrap());
        // A run that a worker took and did not start is free again when that worker
        // counts as dead, not after a minute.
        let lease = Duration::from_secs(config.runner_dead_after_seconds);
        let broker = SqliteBroker::new(Arc::clone(&db))
            .with_reservation_lease(lease)
            .unwrap();
        let shop = Self {
            config,
            broker: Arc::new(broker),
            orchestrator: Arc::new(SqliteOrchestrator::new(Arc::clone(&db))),
            state: Arc::new(SqliteStateBackend::new(Arc::clone(&db))),
            payloads: Arc::new(PayloadManager::new(
                Arc::new(SqlitePayloadStore::new(Arc::clone(&db))),
                PayloadConfig::default(),
            )),
            triggers: Arc::new(SqliteTriggerStore::new(db)),
            files,
        };
        FASTER
            .set(if demo { 1 } else { 10 })
            .expect("one shop per process");
        assert!(CLIENT.set(shop.app(&[])).is_ok(), "one shop per process");
        TriggerBuilder::new()
            .on_event("order.paid")
            .with_static_args(serde_json::json!({ "order": 900 }))
            .build_and_register(Task::task_id(&CloseOrderTask::new()), &shop.triggers)
            .await
            .unwrap();
        shop
    }

    fn app(&self, queues: &[&str]) -> RustvelloApp {
        let mut config = self.config.clone();
        config.runner_queues = queues.iter().map(ToString::to_string).collect();
        let mut app = RustvelloApp::with_backends_and_triggers(
            config,
            Arc::clone(&self.broker),
            Arc::clone(&self.orchestrator),
            Arc::clone(&self.state),
            Arc::clone(&self.payloads),
            Some(TriggerManager::new(Arc::clone(&self.triggers))),
        );
        register(&mut app).unwrap();
        app
    }

    /// What the monitor needs.
    fn setup(&self) -> TestAppSetup {
        let app = self.app(&[]);
        let mut task_ids: Vec<TaskId> = app
            .task_registry()
            .task_ids()
            .into_iter()
            .cloned()
            .collect();
        task_ids.sort_by_cached_key(ToString::to_string);
        TestAppSetup {
            app,
            config: self.config.clone(),
            broker: Arc::clone(&self.broker),
            orchestrator: Arc::clone(&self.orchestrator),
            state_backend: Arc::clone(&self.state),
            trigger_store: Arc::clone(&self.triggers),
            payloads: Arc::clone(&self.payloads),
            task_ids,
        }
    }

    async fn start_worker(
        &self,
        host: &'static str,
        pid: u32,
        queues: &'static [&'static str],
    ) -> Worker {
        let runner = self
            .app(queues)
            .into_runner()
            .with_num_workers(SLOTS)
            .with_idle_sleep(50);
        let runner_id = runner.runner_id().clone();
        let run = tokio::spawn(async move {
            if let Err(error) = runner.run().await {
                eprintln!("the worker on {host} stopped: {error}");
            }
        });
        let names = tokio::spawn(name_slots(
            Arc::clone(&self.state),
            runner_id.clone(),
            host,
            pid,
        ));
        let worker = Worker {
            host,
            queues,
            runner_id,
            run,
            names,
        };
        until("a new worker has its name", async || {
            let slots = self.slots(&worker).await;
            slots.len() >= SLOTS && slots.iter().all(|slot| slot.hostname == host)
        })
        .await;
        worker
    }

    async fn start_workers(&self) -> Vec<Worker> {
        vec![
            self.start_worker("web-1", 3826, ORDERS).await,
            self.start_worker("web-2", 3827, ORDERS).await,
            self.start_worker("web-3", 3828, MEDIA).await,
        ]
    }

    async fn slots(&self, worker: &Worker) -> Vec<StoredRunnerContext> {
        self.state
            .get_runner_contexts_by_parent(worker.runner_id.as_str())
            .await
            .unwrap()
    }

    async fn runs(&self, status: InvocationStatus, task: &str) -> Vec<InvocationId> {
        let mut runs = Vec::new();
        for id in self
            .orchestrator
            .get_invocations_by_status(status, None)
            .await
            .unwrap()
        {
            // It may have been purged since.
            let run = self.state.get_invocation(&id).await;
            if run.is_ok_and(|run| run.task_id.name() == task) {
                runs.push(id);
            }
        }
        runs
    }

    /// The worker that runs `task` now, as its index, and the run.
    async fn find_running(&self, workers: &[Worker], task: &str) -> Option<(usize, InvocationId)> {
        let running = self.runs(InvocationStatus::Running, task).await;
        for (index, worker) in workers.iter().enumerate() {
            let slots = self.slots(worker).await;
            for id in &running {
                let history = self.state.get_history(id).await.unwrap();
                let slot = history.last().and_then(|entry| {
                    let of_status = entry.status_record.runner_id.as_ref();
                    of_status.or(entry.runner_id.as_ref())
                });
                if slot.is_some_and(|id| slots.iter().any(|slot| slot.runner_id == id.as_str())) {
                    return Some((index, id.clone()));
                }
            }
        }
        None
    }

    async fn was_recovered(&self, id: &InvocationId) -> bool {
        let history = self.state.get_history(id).await.unwrap();
        history
            .iter()
            .any(|entry| entry.status_record.status == InvocationStatus::RunningRecovery)
    }

    async fn waits_for_signal(&self, id: &InvocationId) -> bool {
        let status = client().get_status(id).await.unwrap();
        let waiting = get_waiting(self.state.as_ref(), id, status).await.unwrap();
        waiting.is_some_and(|waiting| waiting.kind == WaitKind::Signal)
    }

    /// Order paid: a trigger closes an order.
    async fn emit_paid(&self, order: u64) {
        TriggerManager::new(Arc::clone(&self.triggers))
            .emit_event("order.paid", serde_json::json!({ "order": order }))
            .await
            .unwrap();
    }
}

/// A worker process, as far as the shop can see. Drop it to kill it.
struct Worker {
    host: &'static str,
    queues: &'static [&'static str],
    runner_id: RunnerId,
    run: JoinHandle<()>,
    names: JoinHandle<()>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.run.abort();
        self.names.abort();
    }
}

/// Give a worker and its slots a host and a process number of their own. All workers
/// are in one process, and the name of this machine is nobody's business. Slots can
/// appear at any time: one is lent to each body that waits.
async fn name_slots(
    state: Arc<dyn StateBackend>,
    runner_id: RunnerId,
    host: &'static str,
    pid: u32,
) {
    let id = runner_id.as_str();
    loop {
        let mut contexts = state
            .get_runner_contexts_by_parent(id)
            .await
            .unwrap_or_default();
        contexts.extend(state.get_runner_context(id).await.ok().flatten());
        for mut context in contexts {
            if context.hostname != host || context.pid != pid {
                host.clone_into(&mut context.hostname);
                context.pid = pid;
                let _ = state.store_runner_context(&context).await;
            }
        }
        tokio::time::sleep(POLL).await;
    }
}

/// The web process that submits.
fn caller() -> RunnerContext {
    let mut context = RunnerContext::external();
    context.runner_id = RunnerId::from_string("api-1-3801");
    context.app_id = Arc::from(APP);
    context.hostname = "api-1".to_owned();
    context.pid = 3801;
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
// The work
// ---------------------------------------------------------------------------

async fn send<T: Task>(task: T, params: T::Params) -> InvocationId {
    let run = client().submit_call(&task, params).await.unwrap();
    run.invocation_id().clone()
}

/// The work of one step. The first step of a round starts a report: its run.
async fn send_step(shop: &Shop, step: u64) -> Option<InvocationId> {
    let round = step / STEPS_PER_ROUND;
    let mut report = None;
    match step % STEPS_PER_ROUND {
        0 => {
            let month = format!("2026-{:02}", 1 + round % 12);
            let params = ExportOrdersParams {
                month: month.clone(),
                region: "west".to_owned(),
            };
            send(ExportOrdersTask::new(), params).await;
            report = Some(send(MonthlyReportTask::new(), MonthlyReportParams { month }).await);
            for (customer, pages) in [(42, 25), (7, 6)] {
                for page in 1..=pages {
                    let params = SyncOrdersParams { customer, page };
                    send(SyncOrdersTask::new(), params).await;
                }
            }
        }
        1 => {
            for row in 1..=9 {
                let file = format!("prices-{:02}.csv", 1 + round % 99);
                send(ImportRowTask::new(), ImportRowParams { file, row }).await;
            }
        }
        2 => {
            for number in 0..14 {
                let params = ResizeImageParams {
                    image: format!("email/{:03}.png", round * 14 % 900 + number),
                    width: 320,
                };
                send(ResizeImageTask::new(), params).await;
            }
        }
        3 => {
            for currency in ["EUR", "GBP", "XAU"] {
                let currency = currency.to_owned();
                send(FetchRatesTask::new(), FetchRatesParams { currency }).await;
            }
        }
        4 => {
            for (number, amount) in (0..).zip([14.0, 15.5, 9.9, 120.0, 32.5, 7.25]) {
                let order = 2_000 + round * 6 + number;
                send(ChargeCardTask::new(), ChargeCardParams { order, amount }).await;
            }
        }
        5 => {
            for number in 0..12 {
                let order = 2_000 + round * 12 + number;
                send(SendReceiptTask::new(), SendReceiptParams { order }).await;
            }
        }
        6 => shop.emit_paid(2_000 + round).await,
        _ => {}
    }
    for number in 0..3 {
        let order = 1_000 + step * 3 + number;
        send(PriceOrderTask::new(), PriceOrderParams { order }).await;
    }
    let order = 1_000 + step * 3;
    send(CloseOrderTask::new(), CloseOrderParams { order }).await;
    report
}

/// The demo: work at every step, a worker that dies now and then and comes back as
/// a new process, and an approval some time after a report asks for it.
async fn keep_shop_open(shop: &Shop, url: &str) {
    let mut workers = shop.start_workers().await;
    print_tour(url);
    let mut reports: Vec<(InvocationId, Option<u64>)> = Vec::new();
    let mut next_death = FIRST_DEATH;
    let mut missing: Option<(&'static str, &'static [&'static str], u64)> = None;
    let mut next_pid = 3829;
    let mut step = 0;
    loop {
        if let Some(report) = send_step(shop, step).await {
            reports.push((report, None));
        }

        for (report, asked) in std::mem::take(&mut reports) {
            let status = client().get_status(&report).await;
            if status.map_or(true, |status| status.is_terminal()) {
                continue;
            }
            let asked = match asked {
                None if shop.waits_for_signal(&report).await => Some(step),
                asked => asked,
            };
            if asked.is_some_and(|asked| step >= asked + STEPS_TO_APPROVAL) {
                client()
                    .send_signal(&report, "approval", "finance")
                    .await
                    .unwrap();
            } else {
                reports.push((report, asked));
            }
        }

        match missing {
            Some((host, queues, since)) if step >= since + STEPS_WITHOUT_WORKER => {
                workers.push(shop.start_worker(host, next_pid, queues).await);
                next_pid += 1;
                missing = None;
            }
            None if step >= next_death => {
                if let Some((index, _)) = shop.find_running(&workers, "export_orders").await {
                    let dead = workers.remove(index);
                    missing = Some((dead.host, dead.queues, step));
                    next_death = step + STEPS_BETWEEN_DEATHS;
                }
            }
            _ => {}
        }
        tokio::time::sleep(STEP).await;
        step += 1;
    }
}

// ---------------------------------------------------------------------------
// The two ways to run
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn shop_with_live_work() {
    let demo = should_keep_alive(false);
    let shop = Shop::open(demo).await;
    if demo {
        RUNNER_CTX.scope(caller(), show(shop)).await;
    } else {
        RUNNER_CTX.scope(caller(), check(&shop)).await;
    }
}

async fn show(shop: Shop) {
    let server = start_test_server_on(shop.setup(), false, demo_listener().await).await;
    tokio::select! {
        () = stop_signal() => {}
        () = keep_shop_open(&shop, &server.url) => {}
    }
    // A browser may keep a connection open.
    let _ = tokio::time::timeout(Duration::from_secs(3), server.shutdown()).await;
    let path = shop.files.path().display().to_string();
    match shop.files.close() {
        Ok(()) => eprintln!("\nStopped. Nothing is left behind."),
        Err(error) => eprintln!("\nStopped. Remove {path} yourself: {error}"),
    }
}

fn print_tour(url: &str) {
    eprintln!("\nThe monitor of a shop that works now: {url}   (stop it with Ctrl-C)");
    eprintln!("  1. {url}/  what is wrong, what waits and why; a worker dies after 15 s");
    eprintln!("  2. {url}/invocations  runs, failed first; click one to open it at the right");
    eprintln!("  3. {url}/invocations/timeline  unfold Waiting; web-1 or web-2 dies, others go on");
    eprintln!("  4. {url}/tasks  import_row and fetch_rates fail, resize_image waits a lot");
    eprintln!("  5. {url}/rate-limits  customer 42 has a line, customer 7 a short one\n");
}

async fn demo_listener() -> TcpListener {
    let port = std::env::var("MONITOR_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .unwrap_or(DEMO_PORT);
    match TcpListener::bind(("127.0.0.1", port)).await {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("Port {port} cannot be used ({error}), so any free one is taken.");
            TcpListener::bind("127.0.0.1:0").await.unwrap()
        }
    }
}

/// Ctrl-C or SIGTERM. The workers listen to both too, so without this a SIGTERM
/// would stop them and leave the server.
async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate()).unwrap();
        tokio::select! {
            result = tokio::signal::ctrl_c() => result.unwrap(),
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await.unwrap();
}

async fn check(shop: &Shop) {
    let server = start_test_server(shop.setup()).await;
    // A worker took this run from the queue and died before it started it.
    let taken = send(PriceOrderTask::new(), PriceOrderParams { order: 1 }).await;
    let entry = shop.broker.retrieve_invocation(None).await.unwrap();
    assert_eq!(entry.as_ref(), Some(&taken));

    let mut workers = shop.start_workers().await;
    let mut report = None;
    for step in 0..STEPS_PER_ROUND {
        report = report.or(send_step(shop, step).await);
    }
    let report = report.expect("a round starts a report");

    let mut found = None;
    until("a worker runs an export", async || {
        found = shop.find_running(&workers, "export_orders").await;
        found.is_some()
    })
    .await;
    let (index, recovered) = found.unwrap();
    let dead = workers.remove(index);
    let dead_host = dead.host;
    drop(dead);

    until("another worker finished its run", async || {
        shop.was_recovered(&recovered).await
            && client().get_status(&recovered).await.unwrap() == InvocationStatus::Success
    })
    .await;
    until("the run that a dead worker had taken ended", async || {
        client().get_status(&taken).await.unwrap() == InvocationStatus::Success
    })
    .await;
    until("a row without a price failed", async || {
        !shop
            .runs(InvocationStatus::Failed, "import_row")
            .await
            .is_empty()
    })
    .await;
    let failed = shop.runs(InvocationStatus::Failed, "import_row").await;
    until("the report asks for an approval", async || {
        shop.waits_for_signal(&report).await
    })
    .await;

    // Each word is a pattern, for the words that have more than one good form.
    let died = "(?i)worker died|recovered|died";
    expect(
        &server,
        "/",
        &["Overview", "import_row", "price is empty", died, dead_host],
    )
    .await;
    expect(
        &server,
        "/invocations",
        &["Runs", "Failed", "import_row", "price is empty", died],
    )
    .await;
    expect(
        &server,
        "/invocations?status=Failed",
        &["Failed", "import_row", "price is empty"],
    )
    .await;
    expect(
        &server,
        "/invocations/timeline",
        &[
            "Rate limit",
            "Queue",
            "media",
            "sync_orders",
            "resize_image",
            died,
            dead_host,
        ],
    )
    .await;
    expect(&server, "/tasks", &TASKS).await;
    expect(&server, "/tasks", &["media", "2 at once"]).await;
    expect(&server, "/settings", &["Settings", APP]).await;
    expect(
        &server,
        "/rate-limits",
        &["Rate limit", "sync_orders", "send_receipt", "42"],
    )
    .await;
    expect(
        &server,
        &format!("/invocations/{recovered}"),
        &["export_orders", "Success", died, dead_host],
    )
    .await;
    expect(
        &server,
        &format!("/invocations/{}", failed[0]),
        &["import_row", "Failed", "ValueError", "price is empty"],
    )
    .await;
    expect(
        &server,
        &format!("/invocations/{report}"),
        &["monthly_report", "export_orders", "approval"],
    )
    .await;

    // The same signal as in the demo ends the report.
    client()
        .send_signal(&report, "approval", "finance")
        .await
        .unwrap();
    until("the approved report ended", async || {
        client().get_status(&report).await.unwrap() == InvocationStatus::Success
    })
    .await;
    drop(workers);
    server.shutdown().await;
}

/// The page answers, has the `words`, and shows no number that was not rounded or
/// could not be computed.
async fn expect(server: &TestServer, path: &str, words: &[&str]) {
    let url = format!("{}{path}", server.url);
    let response = server.client().get(url).send().await.unwrap();
    let status = response.status();
    let body = response.text().await.unwrap();
    assert_eq!(status, 200, "{path}: {body}");

    let pattern = |text: &str| Regex::new(text).unwrap();
    let html = pattern(r"(?s)<script\b.*?</script>|<style\b.*?</style>").replace_all(&body, "");
    let text = pattern(r"<[^>]*>").replace_all(&html, " ");
    let text = pattern(r"\s+").replace_all(&text, " ");
    for word in words {
        assert!(
            pattern(word).is_match(&html),
            "{path} has no {word:?}: {text}"
        );
    }
    // Also in the attributes, where it would be a bar without a width.
    let wrong = pattern(r"\bNaN\b|\binf\b").find(&html);
    assert!(wrong.is_none(), "{path} shows {wrong:?}");
    // Only what a person reads: a computed width has many digits.
    let long = pattern(r"\b0\.2666").find(&text);
    assert!(long.is_none(), "{path} shows {long:?}");
}
