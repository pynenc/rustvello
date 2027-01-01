//! How fast the store is, how much memory and log a task takes, how long a call
//! takes. Run by hand, on a quiet machine:
//!
//! ```sh
//! cargo run --release -p rustvello-celler --example speed
//! cargo run --release -p rustvello-celler --example speed -- --tasks 200000 \
//!     --layouts memory,folder --queued 1000000,10000000 --json speed.json
//! ```
//!
//! What the refuge costs, the layer that goes on in memory when the disk does not
//! answer: each layout with files is measured without it when `-no-refuge` is added.
//!
//! ```sh
//! cargo run --release -p rustvello-celler --example speed -- --queued 0 --layouts \
//!     folder,folder-no-refuge,keeper,keeper-no-refuge,three-keepers,three-keepers-no-refuge
//! ```
//!
//! Each measurement runs in a process of its own, so that the memory of one is not
//! in the numbers of the next.

#[path = "../tests/common/mod.rs"]
mod common;

use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use common::disk::Watched;
use common::layouts::{celler, group, served};
use common::work::{plain, route};
use common::Backends;
use rustvello_celler::keeper::clock::machine_clocks;
use rustvello_celler::link::Door;
use rustvello_celler::{FolderStore, Link, MemoryStore, StoreSettings};
use rustvello_core::page::{PageSize, RunFilter};
use rustvello_core::publication::{PublicationChange, SubmissionPublication};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskLanguage};
use rustvello_proto::invocation::TraceContextCarrier;
use rustvello_proto::payload::Payload;
use rustvello_proto::status::InvocationStatus;
use rustvello_test_suite::whole::WholeControl;
use serde_json::{json, Map, Value};

const LAYOUTS: [&str; 7] = [
    "memory",
    "folder",
    "folder-no-flush",
    "keeper",
    "two-keepers",
    "sqlite",
    "sqlite-memory",
];
/// More keepers, for a comparison: only when asked for.
const THREE: &str = "three-keepers";
/// Behind the name of a layout.
const NO_REFUGE: &str = "-no-refuge";
/// The marks of the design.
const TASKS_PER_SECOND: f64 = 30_000.0;
const LATENCY_MS: f64 = 10.0;
const LOG_BYTES: f64 = 1024.0;
const PAUSE_MS: f64 = 2.0;
const QUEUED_BYTES: f64 = 4.0 * 1024.0 * 1024.0 * 1024.0;

struct Args {
    layouts: Vec<String>,
    tasks: usize,
    workers: usize,
    queued: Vec<usize>,
    /// Tasks per second for the latency; half of the mark when missing.
    rate: f64,
    seconds: u64,
    json: Option<String>,
    /// One measurement, in this process: its name, layout and size.
    one: Option<(String, String, usize)>,
}

impl Args {
    fn read() -> Self {
        let mut args = Self {
            layouts: LAYOUTS.map(str::to_owned).to_vec(),
            tasks: 50_000,
            workers: 64,
            queued: vec![1_000_000],
            rate: TASKS_PER_SECOND / 2.0,
            seconds: 10,
            json: None,
            one: None,
        };
        let mut given = std::env::args().skip(1);
        while let Some(name) = given.next() {
            let mut value = || given.next().unwrap_or_else(|| panic!("{name} what?"));
            match name.as_str() {
                "--layouts" => args.layouts = value().split(',').map(str::to_owned).collect(),
                "--tasks" => args.tasks = number(&value()),
                "--workers" => args.workers = number(&value()),
                "--queued" => args.queued = value().split(',').map(number).collect(),
                "--rate" => args.rate = value().parse().expect("a number"),
                "--seconds" => args.seconds = number(&value()) as u64,
                "--json" => args.json = Some(value()),
                "--one" => args.one = Some((value(), value(), number(&value()))),
                other => panic!("unknown argument {other}"),
            }
        }
        args
    }
}

fn number(text: &str) -> usize {
    text.replace('_', "").parse().expect("a number")
}

/// A store that is measured, and what can be read off it.
struct Measured {
    on: Backends,
    disk: Option<Arc<Watched>>,
    store: Option<Arc<FolderStore>>,
    folder: tempfile::TempDir,
}

impl Measured {
    async fn open(layout: &str) -> Self {
        let folder = tempfile::TempDir::new().unwrap();
        let (disk, store, on) = Self::open_in(layout, folder.path()).await;
        Self {
            on,
            disk,
            store,
            folder,
        }
    }

    async fn open_in(
        layout: &str,
        folder: &Path,
    ) -> (Option<Arc<Watched>>, Option<Arc<FolderStore>>, Backends) {
        let without = layout.strip_suffix(NO_REFUGE);
        let layout = without.unwrap_or(layout);
        let settings = StoreSettings {
            memory_bytes: 64 << 30,
            refuge: without.is_none(),
            ..StoreSettings::default()
        };
        match layout {
            "memory" => {
                let link = Link::here(Arc::new(MemoryStore::new()), "shop");
                (None, None, celler(link))
            }
            "folder" | "folder-no-flush" => {
                let disk = Watched::new(layout == "folder");
                let path = folder.join("store");
                let on_disk = Arc::<Watched>::clone(&disk);
                let store =
                    FolderStore::open_on(on_disk, &path, settings, machine_clocks()).unwrap();
                let door: Arc<dyn Door> = Arc::<FolderStore>::clone(&store);
                (Some(disk), Some(store), celler(Link::here(door, "shop")))
            }
            // One keeper on this machine, which a client reaches over TCP.
            "keeper" => (None, None, served(settings).await.shop()),
            // Every change is on both before it is answered. Both write to the same
            // disk here, so this is slower than on two machines.
            "two-keepers" => (None, None, group(2, settings).await.shop()),
            THREE => (None, None, group(3, settings).await.shop()),
            "sqlite" => (None, None, common::sqlite_in(&folder.join("shop.db"))),
            "sqlite-memory" => (None, None, common::sqlite()),
            other => panic!("unknown layout {other}: one of {LAYOUTS:?} or {THREE}"),
        }
    }
}

/// Run `work` on `workers` tasks at once until it says there is nothing left.
/// The answer: how long it took.
async fn at_once<F>(workers: usize, work: impl Fn(usize) -> F) -> Duration
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let began = Instant::now();
    let running: Vec<_> = (0..workers).map(|n| tokio::spawn(work(n))).collect();
    for worker in running {
        worker.await.unwrap();
    }
    began.elapsed()
}

/// Submit so many tasks in blocks of `size`, many callers at once.
async fn submit(on: &Backends, tasks: usize, size: usize, callers: usize) -> Duration {
    let mut blocks = Vec::with_capacity(tasks / size + 1);
    let mut left = tasks;
    while left > 0 {
        let block: Vec<SubmissionPublication> = (0..size.min(left)).map(|_| plain()).collect();
        left -= block.len();
        blocks.push(block);
    }
    let blocks = Arc::new(Mutex::new(blocks));
    at_once(callers, |_| {
        let (on, blocks) = (on.clone(), Arc::clone(&blocks));
        async move {
            loop {
                let block = blocks.lock().unwrap().pop();
                let Some(block) = block else { return };
                on.publication.submit_block(block).await.unwrap();
            }
        }
    })
    .await
}

/// One task from the queue to its result. False: the queue is empty.
async fn finish_one(on: &Backends, worker: &RunnerId) -> bool {
    let queue = &route().queue;
    let delivery = on
        .broker
        .deliver_for_language_from_queue(TaskLanguage::Rust, queue)
        .await
        .unwrap();
    let Some(delivery) = delivery else {
        return false;
    };
    let id: InvocationId = delivery.invocation_id;
    let entry = delivery.entry.unwrap();
    let publication = &on.publication;
    publication
        .claim_delivered(&id, worker, entry)
        .await
        .unwrap();
    let running = PublicationChange::Status(InvocationStatus::Running);
    publication
        .change(&id, worker, running, false)
        .await
        .unwrap();
    publication
        .begin_execution(&id, worker, 0, &TraceContextCarrier::default())
        .await
        .unwrap();
    let success = PublicationChange::Success(Payload::from("1"));
    publication
        .change(&id, worker, success, false)
        .await
        .unwrap();
    true
}

async fn work_off(on: &Backends, tasks: usize, workers: usize) -> Duration {
    let done = Arc::new(AtomicUsize::new(0));
    at_once(workers, |n| {
        let (on, done) = (on.clone(), Arc::clone(&done));
        async move {
            let worker = RunnerId::from_string(format!("worker-{n}"));
            while done.load(Ordering::Relaxed) < tasks {
                if finish_one(&on, &worker).await {
                    done.fetch_add(1, Ordering::Relaxed);
                } else {
                    tokio::task::yield_now().await;
                }
            }
        }
    })
    .await
}

fn per_second(tasks: usize, took: Duration) -> f64 {
    (tasks as f64 / took.as_secs_f64()).round()
}

async fn measure_speed(layout: &str, tasks: usize, workers: usize) -> Value {
    let mut found = Map::new();
    let of_layout = Measured::open(layout).await;
    let on = &of_layout.on;
    // The first calls make the files and warm up the threads.
    submit(on, 1_000, 50, 8).await;
    work_off(on, 1_000, workers).await;
    for size in [1, 50, 500] {
        // Waiting for a disk one by one would take minutes.
        let tasks = if size == 1 { tasks / 5 } else { tasks };
        let took = submit(on, tasks, size, workers).await;
        let name = format!("submit {size} at once, tasks/s");
        found.insert(name, per_second(tasks, took).into());
    }
    let queued = tasks / 5 + 2 * tasks;
    let took = work_off(on, queued, workers).await;
    found.insert(
        "take and finish, tasks/s".into(),
        per_second(queued, took).into(),
    );

    let before = of_layout.disk.as_ref().map(|disk| disk.log_bytes());
    let syncs = of_layout.disk.as_ref().map(|disk| disk.syncs());
    let began = Instant::now();
    let (_, _) = tokio::join!(
        submit(on, tasks, 50, workers / 4 + 1),
        work_off(on, tasks, workers)
    );
    let took = began.elapsed();
    found.insert(
        "whole cycle, tasks/s".into(),
        per_second(tasks, took).into(),
    );
    if let (Some(disk), Some(before), Some(syncs)) = (&of_layout.disk, before, syncs) {
        let bytes = (disk.log_bytes() - before) as f64 / tasks as f64;
        found.insert("log per task, bytes".into(), bytes.round().into());
        let each = tasks as f64 / (disk.syncs() - syncs).max(1) as f64;
        found.insert("tasks per flush".into(), each.round().into());
    }
    if let Some(store) = &of_layout.store {
        store.close().unwrap();
        let began = Instant::now();
        let again = Measured::open_in(layout, of_layout.folder.path()).await;
        found.insert(
            "start after that, ms".into(),
            millis(began.elapsed()).into(),
        );
        drop(again);
    }
    found.into()
}

fn millis(time: Duration) -> f64 {
    (time.as_secs_f64() * 100_000.0).round() / 100.0
}

/// Resident bytes of this process, from the system.
fn resident() -> f64 {
    let output = Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout);
    text.trim().parse::<f64>().expect("a number of KiB") * 1024.0
}

async fn measure_queued(layout: &str, queued: usize) -> Value {
    let mut found = Map::new();
    let of_layout = Measured::open(layout).await;
    submit(&of_layout.on, 1_000, 50, 8).await;
    let before = resident();
    let mut left = queued;
    while left > 0 {
        // In parts, so that the tasks to come are not in the number.
        let part = left.min(50_000);
        submit(&of_layout.on, part, 500, 16).await;
        left -= part;
    }
    let bytes = resident() - before;
    let of = format!("{queued} queued");
    found.insert(format!("{of}, GiB"), rounded(bytes / 1024f64.powi(3)));
    found.insert(
        format!("{of}, bytes each"),
        (bytes / queued as f64).round().into(),
    );
    if let Some(store) = &of_layout.store {
        store.close().unwrap();
        let began = Instant::now();
        let again = Measured::open_in(layout, of_layout.folder.path()).await;
        found.insert(
            format!("start with {of}, ms"),
            millis(began.elapsed()).into(),
        );
        drop(again);
    }
    found.into()
}

/// How long a small call waits at most while `big` goes on.
async fn longest_wait(on: &Backends, id: &InvocationId, big: impl Future<Output = ()>) -> Value {
    let over = Arc::new(AtomicBool::new(false));
    let small_calls = {
        let (on, id, over) = (on.clone(), id.clone(), Arc::clone(&over));
        tokio::spawn(async move {
            let mut longest = Duration::ZERO;
            while !over.load(Ordering::Relaxed) {
                let began = Instant::now();
                on.control.get_invocation_status(&id).await.unwrap();
                longest = longest.max(began.elapsed());
                tokio::task::yield_now().await;
            }
            longest
        })
    };
    big.await;
    over.store(true, Ordering::Relaxed);
    millis(small_calls.await.unwrap()).into()
}

/// Everything big that a store is asked for, with half of the runs finished.
async fn measure_pauses(layout: &str, runs: usize, workers: usize) -> Value {
    let mut found = Map::new();
    let of_layout = Measured::open(layout).await;
    let on = &of_layout.on;
    submit(on, runs, 500, 16).await;
    work_off(on, runs / 2, workers).await;
    let small = plain();
    let id = &small.invocation.invocation_id.clone();
    on.publication.submit(small).await.unwrap();
    let mut add = |during: &str, longest: Value| {
        found.insert(format!("longest wait, {during}, ms"), longest);
    };

    let nothing = tokio::time::sleep(Duration::from_secs(1));
    add("nothing else", longest_wait(on, id, nothing).await);
    let blocks = async {
        submit(on, 20_000, 500, 1).await;
    };
    add("blocks of 500", longest_wait(on, id, blocks).await);
    let lists = async {
        for status in [InvocationStatus::Registered, InvocationStatus::Success] {
            let listed = on.control.get_invocations_by_status(status, None).await;
            assert!(!listed.unwrap().is_empty());
        }
    };
    add("lists of all runs", longest_wait(on, id, lists).await);
    let pages = async {
        let (every, mut after) = (RunFilter::default(), None);
        for _ in 0..20 {
            let size = PageSize::new(1_000);
            let page = on.control.list_runs(&every, after.as_ref(), size).await;
            after = page.unwrap().next;
        }
    };
    add("pages of 1,000", longest_wait(on, id, pages).await);
    let recovery = async {
        on.control.get_stale_running_invocations(0).await.unwrap();
        on.control.get_stale_pending_invocations(0).await.unwrap();
        on.payloads.sweep(Utc::now()).await.unwrap();
    };
    add("recovery and sweep", longest_wait(on, id, recovery).await);
    if let Some(store) = &of_layout.store {
        let before = store.status().snapshot.map_or(0, |snapshot| snapshot.end);
        let snapshot = async {
            store.snapshot_soon();
            while store.status().snapshot.map_or(0, |snapshot| snapshot.end) <= before {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        add("a snapshot", longest_wait(on, id, snapshot).await);
    }
    // Another app, so that the small call still finds its run.
    if let Some(store) = &of_layout.store {
        let door: Arc<dyn Door> = Arc::<FolderStore>::clone(store);
        let other = celler(Link::here(door, "other"));
        submit(&other, runs, 500, 16).await;
        let purge = async {
            other.control.purge().await.unwrap();
            other.state.purge().await.unwrap();
        };
        add("purge of an app", longest_wait(on, id, purge).await);
    }
    found.into()
}

fn rounded(number: f64) -> Value {
    ((number * 100.0).round() / 100.0).into()
}

/// The times of all calls, in microseconds.
#[derive(Default)]
struct Times(Mutex<Vec<u64>>);

impl Times {
    fn add(&self, took: Duration) {
        let took = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        self.0.lock().unwrap().push(took);
    }

    fn percentile(&self, percent: f64) -> f64 {
        let mut times = self.0.lock().unwrap();
        times.sort_unstable();
        let last = times.len().saturating_sub(1);
        let at = (last as f64 * percent / 100.0).round() as usize;
        times
            .get(at)
            .map_or(0.0, |us| (*us as f64 / 10.0).round() / 100.0)
    }
}

/// Tasks come at a fixed rate, whether the store keeps up or not. A call that is
/// late has waited since the moment it was due.
async fn measure_latency(layout: &str, rate: f64, seconds: u64, workers: usize) -> Value {
    let of_layout = Measured::open(layout).await;
    submit(&of_layout.on, 1_000, 50, 8).await;
    work_off(&of_layout.on, 1_000, workers).await;
    let submits = Arc::new(Times::default());
    let takes = Arc::new(Times::default());
    let finishes = Arc::new(Times::default());
    let tasks = (rate * seconds as f64) as u64;
    let next = Arc::new(AtomicU64::new(0));
    let began = Instant::now() + Duration::from_millis(50);
    // One task per submit: the hardest case for the store.
    let callers = at_once(workers * 4, |_| {
        let (on, next) = (of_layout.on.clone(), Arc::clone(&next));
        let submits = Arc::clone(&submits);
        async move {
            loop {
                let n = next.fetch_add(1, Ordering::Relaxed);
                if n >= tasks {
                    return;
                }
                let due = began + Duration::from_secs_f64(n as f64 / rate);
                tokio::time::sleep_until(due.into()).await;
                on.publication.submit(plain()).await.unwrap();
                submits.add(due.elapsed());
            }
        }
    });
    let done = Arc::new(AtomicU64::new(0));
    let finishers = at_once(workers, |n| {
        let (on, done) = (of_layout.on.clone(), Arc::clone(&done));
        let (takes, finishes) = (Arc::clone(&takes), Arc::clone(&finishes));
        async move {
            let worker = RunnerId::from_string(format!("worker-{n}"));
            let give_up = began + Duration::from_secs(seconds * 3);
            while done.load(Ordering::Relaxed) < tasks && Instant::now() < give_up {
                if take_and_finish(&on, &worker, &takes, &finishes).await {
                    done.fetch_add(1, Ordering::Relaxed);
                } else {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        }
    });
    let (_, took) = tokio::join!(callers, finishers);
    let done = done.load(Ordering::Relaxed);
    let at = format!("at {rate}/s");
    json!({
        format!("{at}: finished, tasks/s"): per_second(done as usize, took),
        format!("{at}: submit p50, ms"): submits.percentile(50.0),
        format!("{at}: submit p99, ms"): submits.percentile(99.0),
        format!("{at}: take p99, ms"): takes.percentile(99.0),
        format!("{at}: finish p99, ms"): finishes.percentile(99.0),
    })
}

/// As [`finish_one`], with the time of each call that a program waits for.
async fn take_and_finish(
    on: &Backends,
    worker: &RunnerId,
    takes: &Times,
    finishes: &Times,
) -> bool {
    let began = Instant::now();
    let queue = &route().queue;
    let delivery = on
        .broker
        .deliver_for_language_from_queue(TaskLanguage::Rust, queue)
        .await
        .unwrap();
    let Some(delivery) = delivery else {
        return false;
    };
    takes.add(began.elapsed());
    let (id, entry) = (delivery.invocation_id, delivery.entry.unwrap());
    let publication = &on.publication;
    publication
        .claim_delivered(&id, worker, entry)
        .await
        .unwrap();
    let running = PublicationChange::Status(InvocationStatus::Running);
    publication
        .change(&id, worker, running, false)
        .await
        .unwrap();
    publication
        .begin_execution(&id, worker, 0, &TraceContextCarrier::default())
        .await
        .unwrap();
    let began = Instant::now();
    let success = PublicationChange::Success(Payload::from("1"));
    publication
        .change(&id, worker, success, false)
        .await
        .unwrap();
    finishes.add(began.elapsed());
    true
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// This program once more, for one measurement.
fn in_its_own_process(args: &Args, name: &str, layout: &str, size: usize) -> Value {
    eprintln!("{layout}: {name} {size}");
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--one", name, layout, &size.to_string()])
        .args(["--workers", &args.workers.to_string()])
        .args(["--rate", &args.rate.to_string()])
        .args(["--seconds", &args.seconds.to_string()])
        .stderr(std::process::Stdio::inherit())
        .output()
        .unwrap();
    if !output.status.success() {
        return json!({ format!("{name} {size}"): "failed" });
    }
    serde_json::from_slice(&output.stdout).unwrap()
}

/// What a number has to be, if the design says so.
fn mark(name: &str, number: f64) -> &'static str {
    let good = if name == "whole cycle, tasks/s" {
        number >= TASKS_PER_SECOND
    } else if name.ends_with("p99, ms") {
        number <= LATENCY_MS
    } else if name.starts_with("longest wait") {
        number <= PAUSE_MS
    } else if name == "log per task, bytes" {
        // Nothing is no log at all: then the count is wrong.
        number > 0.0 && number <= LOG_BYTES
    } else if name == "10000000 queued, GiB" {
        number * 1024f64.powi(3) <= QUEUED_BYTES
    } else {
        return "";
    };
    if good {
        " ok"
    } else {
        " MISSED"
    }
}

fn print(found: &BTreeMap<String, Map<String, Value>>, layouts: &[String]) {
    let names: std::collections::BTreeSet<&String> = found
        .values()
        .flat_map(|of_layout| of_layout.keys())
        .collect();
    print!("{:<40}", "");
    layouts.iter().for_each(|layout| print!("{layout:>25}"));
    println!();
    for name in names {
        print!("{name:<40}");
        for layout in layouts {
            let value = found.get(layout).and_then(|of_layout| of_layout.get(name));
            let shown = match value {
                Some(Value::Number(number)) => {
                    let noise = found
                        .get(layout)
                        .and_then(|of_layout| of_layout.get("longest wait, nothing else, ms"))
                        .and_then(Value::as_f64);
                    let marked = if layout.starts_with("sqlite") {
                        ""
                    } else if name.starts_with("longest wait")
                        && noise.is_some_and(|noise| noise > PAUSE_MS)
                    {
                        // The machine is too busy to say anything about the store.
                        " noise"
                    } else {
                        mark(name, number.as_f64().unwrap_or(0.0))
                    };
                    format!("{number}{marked}")
                }
                Some(other) => other.to_string(),
                None => "-".to_owned(),
            };
            print!("{shown:>25}");
        }
        println!();
    }
}

fn main() {
    let args = Args::read();
    if let Some((name, layout, size)) = &args.one {
        let found = runtime().block_on(async {
            match name.as_str() {
                "speed" => measure_speed(layout, *size, args.workers).await,
                "queued" => measure_queued(layout, *size).await,
                "pauses" => measure_pauses(layout, *size, args.workers).await,
                "latency" => measure_latency(layout, args.rate, args.seconds, args.workers).await,
                other => panic!("unknown measurement {other}"),
            }
        });
        println!("{found}");
        return;
    }

    let mut found: BTreeMap<String, Map<String, Value>> = BTreeMap::new();
    for layout in &args.layouts {
        let is_sqlite = layout.starts_with("sqlite");
        let mut add = |value: Value| {
            if let Value::Object(fields) = value {
                found.entry(layout.clone()).or_default().extend(fields);
            }
        };
        // A fifth is enough to see where SQLite is, and takes long enough.
        let tasks = if is_sqlite {
            args.tasks / 5
        } else {
            args.tasks
        };
        add(in_its_own_process(&args, "speed", layout, tasks));
        if !is_sqlite {
            add(in_its_own_process(&args, "latency", layout, 0));
            // With a flush the small call waits for the disk, not for the store.
            if ["memory", "folder-no-flush"].contains(&layout.as_str()) {
                add(in_its_own_process(&args, "pauses", layout, args.tasks * 4));
            }
            // The keepers run in the process of the client: with one its memory is
            // both, with more it says nothing.
            if !layout.contains("-keepers") {
                for queued in args.queued.iter().filter(|queued| **queued > 0) {
                    add(in_its_own_process(&args, "queued", layout, *queued));
                }
            }
        }
    }
    print(&found, &args.layouts);
    if let Some(path) = &args.json {
        std::fs::write(path, serde_json::to_string_pretty(&found).unwrap()).unwrap();
    }
}
