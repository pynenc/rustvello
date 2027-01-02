//! A store that version 1 wrote, which every later version has to open.
//!
//! `tests/old/v1` is its folder, and `tests/old/v1.json` says what was in it. Both are
//! written once and never again: a new one would only show that a program reads what it
//! wrote itself.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::common::disk::Watched;
use crate::common::layouts::{celler, small, Ahead};
use crate::common::work::{plain, route, QUEUE};
use crate::common::{Backends, Dice};
use chrono::DateTime;
use rustvello_celler::keeper::clock::Moment;
use rustvello_celler::tools::{verify, Stopped};
use rustvello_celler::{open, FolderStore, Link, OpenOptions, StoreSettings};
use rustvello_core::error::TaskError;
use rustvello_core::payload::PayloadManager;
use rustvello_core::publication::{PublicationChange, PublicationRoute, SubmissionPublication};
use rustvello_core::rate::{RateKey, RateRequest, RatedClaim};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::PayloadConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier, WorkflowIdentity};
use rustvello_proto::payload::Payload;
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::InvocationStatus;
use rustvello_test_suite::whole::{WholeControl, WholeState};
use serde_json::{json, Map, Value};

/// The first of January 2026, microseconds. The store was made then.
const BEGIN: i64 = 1_767_225_600_000_000;
/// So many runs are in a file of finished runs.
const IN_FILES: u64 = 6;
/// All of the folder, which is in the repository.
const MOST_BYTES: u64 = 300 << 10;
const LIMITED: &str = "limited";

const NOT_THERE: &str = "the store of version 1 is not there. Make it once, and add what is in \
                         tests/old to the repository: CELLER_WRITE_OLD_STORE=1 cargo test -p \
                         rustvello-celler --test store old";

#[tokio::test]
async fn a_store_of_version_1_opens_and_its_work_goes_on() {
    let old = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/old");
    let (kept, noted) = (old.join("v1"), old.join("v1.json"));
    if std::env::var_os("CELLER_WRITE_OLD_STORE").is_some() {
        write(&kept, &noted).await;
    }
    assert!(kept.is_dir() && noted.is_file(), "{NOT_THERE}");
    let noted = fs::read_to_string(&noted).unwrap();
    let noted: Map<String, Value> = serde_json::from_str(&noted).unwrap();
    let place = tempfile::TempDir::new().unwrap();
    let folder = place.path().join("store");
    copy(&kept, &folder);

    // As the command line tools read it.
    let stopped = Stopped::open(&folder).unwrap();
    let checked = verify(&stopped);
    assert_eq!(checked.faults, []);
    assert_eq!(checked.finished_runs, IN_FILES);
    assert!(checked.snapshots > 0 && checked.payloads > 0);
    let loaded = stopped.load(None).unwrap();
    same(&facts(&celler(stopped.link(loaded, "shop"))).await, &noted);

    // As an app opens it.
    let url = format!("file:{}", folder.display());
    let options = OpenOptions {
        store: small(),
        ..OpenOptions::default()
    };
    let on = celler(open(&url, "shop", options).await.unwrap());
    same(&facts(&on).await, &noted);
    let delivery = on
        .broker
        .deliver_for_language_from_queue(TaskLanguage::Rust, QUEUE);
    let delivery = delivery.await.unwrap().expect("runs are queued");
    let taken = delivery.invocation_id;
    assert_eq!(noted[taken.as_str()]["status"], "REGISTERED");
    let (worker, trace) = (worker(), TraceContextCarrier::default());
    let entry = delivery.entry.unwrap();
    let begun = on
        .publication
        .claim_and_begin(&taken, &worker, entry, 0, &trace)
        .await;
    assert!(begun.unwrap().is_some());
    let done = Payload::from("\"done\"");
    change(&on, &taken, PublicationChange::Success(done.clone())).await;
    let new = plain();
    let new_id = new.invocation.invocation_id.clone();
    assert!(on.publication.submit(new).await.unwrap());
    drop(on);

    // And once more, with what today's program wrote.
    let store = FolderStore::shared(&folder, small()).unwrap();
    let on = celler(Link::here(Arc::<FolderStore>::clone(&store), "shop"));
    let status = async |run: InvocationId| {
        let record = on.control.get_invocation_status(&run).await;
        record.unwrap().status
    };
    assert_eq!(status(taken.clone()).await, InvocationStatus::Success);
    assert_eq!(status(new_id).await, InvocationStatus::Registered);
    assert_eq!(on.state.get_result(&taken).await.unwrap(), Some(done));
    for run in runs().into_iter().filter(|run| *run != taken) {
        assert_eq!(facts_of(&on, &run).await, noted[run.as_str()], "{run}");
    }
    drop(on);
    store.close().unwrap();
    assert_eq!(verify(&Stopped::open(&folder).unwrap()).faults, []);
}

fn same(now: &Map<String, Value>, noted: &Map<String, Value>) {
    for (what, was) in noted {
        assert_eq!(now.get(what), Some(was), "{what}");
    }
    assert_eq!(now.len(), noted.len());
}

/// Without the files of a process that has it open: the lock, the marks of the calls at
/// work, and files that are half made.
fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for file in fs::read_dir(from).unwrap() {
        let file = file.unwrap();
        let name = file.file_name().into_string().unwrap();
        if name != "LOCK" && name != "running" && !name.starts_with("tmp-") {
            fs::copy(file.path(), to.join(name)).unwrap();
        }
    }
}

// --- What is in it ---

/// Ids are kept in two ways: as 16 bytes, and as the text that they are.
fn id(no: u32) -> InvocationId {
    InvocationId::from_string(format!("00000000-0000-4000-8000-{no:012}"))
}

fn named() -> InvocationId {
    InvocationId::from_string("order-17")
}

fn runs() -> Vec<InvocationId> {
    (1..=16).map(id).chain([named()]).collect()
}

fn worker() -> RunnerId {
    RunnerId::from_string("worker")
}

/// All that has to be read again, by the run that it is about.
async fn facts(on: &Backends) -> Map<String, Value> {
    let mut all = Map::new();
    let runs = runs();
    for run in &runs {
        all.insert(run.to_string(), facts_of(on, run).await);
    }
    let queues = [QUEUE.to_owned()];
    let queued = on.broker.count_invocations_in_queues(&queues, None).await;
    all.insert("queued".to_owned(), json!(queued.unwrap()));
    let line = on.rates.rate_waits(&runs).await.unwrap();
    let line = line.iter().map(|wait| {
        let since = wait.since.timestamp_micros();
        let limit = wait.policy.limit().to_string();
        json!([wait.invocation_id, wait.key.key, limit, since])
    });
    all.insert("in the line of the limit".to_owned(), line.collect());
    let context = on.state.get_runner_context(worker().as_str()).await;
    let context = context.unwrap().unwrap();
    let context = json!([context.runner_cls, context.hostname, context.pid]);
    all.insert("worker".to_owned(), context);
    all
}

async fn facts_of(on: &Backends, run: &InvocationId) -> Value {
    let (control, state) = (&on.control, &on.state);
    let record = control.get_invocation_status(run).await.unwrap();
    let retries = control.get_invocation_retries(run).await.unwrap();
    let waiters = control.get_waiters(run).await.unwrap();
    let saved = state.get_invocation(run).await.unwrap();
    let call = state.get_call(&saved.call_id).await.unwrap();
    let mut arguments = Map::new();
    for (name, value) in call.serialized_arguments.0 {
        arguments.insert(name, text_of(on, Some(value)).await);
    }
    let result = text_of(on, state.get_result(run).await.unwrap()).await;
    let step = state.get_workflow_data(run, "step").await.unwrap();
    let step = text_of(on, step).await;
    let error = state.get_error(run).await.unwrap();
    let error = error.map(|error| json!([error.error_type, error.message, error.traceback]));
    let history = state.get_history(run).await.unwrap();
    let history = history.iter().map(|entry| {
        let record = &entry.status_record;
        let at = record.timestamp.timestamp_micros();
        json!([
            record.status.to_string(),
            at,
            entry.runner_id,
            entry.message
        ])
    });
    let history: Value = history.collect();
    let flow = saved
        .workflow
        .map(|flow| json!([flow.workflow_id, flow.workflow_type.to_string(), flow.depth]));
    json!({
        "status": record.status.to_string(),
        "since": record.timestamp.timestamp_micros(),
        "worker": record.runner_id,
        "retries": retries,
        "task": saved.task_id.to_string(),
        "made": saved.created_at.timestamp_micros(),
        "parent": saved.parent_invocation_id,
        "workflow": flow,
        "saved step": step,
        "arguments": arguments,
        "result": result,
        "error": error,
        "history": history,
        "who waits for it": waiters,
    })
}

/// A large one is told by its hash, which is compared with the text when it is opened.
async fn text_of(on: &Backends, value: Option<Payload>) -> Value {
    let Some(value) = value else {
        return Value::Null;
    };
    let values = PayloadManager::new(Arc::clone(&on.payloads), PayloadConfig::default());
    let text = values.open(&value).await.unwrap();
    match value {
        Payload::Inline(_) => json!(text),
        Payload::Stored(stored) => json!({ "sha256": stored.digest, "bytes": text.len() }),
    }
}

// --- How it was made ---

async fn write(kept: &Path, noted: &Path) {
    assert!(
        !kept.exists() && !noted.exists(),
        "there is a store of version 1. Before the first release it may be made again: delete \
         {} and {} by hand. After that it stays as it is",
        kept.display(),
        noted.display()
    );
    let place = tempfile::TempDir::new().unwrap();
    let (store, files) = (place.path().join("store"), place.path().join("files"));
    let facts = make(&store).await;
    copy(&store, &files);
    let bytes: u64 = fs::read_dir(&files)
        .unwrap()
        .map(|file| file.unwrap().metadata().unwrap().len())
        .sum();
    assert!(bytes <= MOST_BYTES, "{bytes} bytes are too many");
    copy(&files, kept);
    let mut text = serde_json::to_string_pretty(&facts).unwrap();
    text.push('\n');
    fs::write(noted, text).unwrap();
}

async fn submit(on: &Backends, submission: SubmissionPublication) {
    assert!(on.publication.submit(submission).await.unwrap());
}

async fn change(on: &Backends, run: &InvocationId, change: PublicationChange) {
    let changed = on.publication.change(run, &worker(), change, false).await;
    changed.unwrap();
}

async fn start(on: &Backends, run: &InvocationId) {
    for status in [InvocationStatus::Pending, InvocationStatus::Running] {
        change(on, run, PublicationChange::Status(status)).await;
    }
    let trace = TraceContextCarrier::default();
    let begun = on
        .publication
        .begin_execution(run, &worker(), 0, &trace)
        .await;
    begun.unwrap();
}

/// A run with an argument, and with nothing in it that differs from one day to the next.
fn run(id: InvocationId) -> SubmissionPublication {
    let mut arguments = SerializedArguments::new();
    arguments.insert("order", format!("\"{id}\""));
    let call = CallDTO::new(TaskId::new("shop", "work"), arguments);
    let mut invocation = InvocationDTO::new(id, call.task_id.clone(), call.call_id.clone());
    let begin = DateTime::from_timestamp_micros(BEGIN).unwrap();
    invocation.created_at = begin;
    invocation.updated_at = begin;
    SubmissionPublication {
        invocation,
        call,
        ..plain()
    }
}

fn failed(message: &str) -> TaskError {
    TaskError {
        error_type: "ValueError".to_owned(),
        message: message.to_owned(),
        traceback: Some("shop.py, line 7".to_owned()),
    }
}

/// Fill a store, close it, and say what is in it.
async fn make(folder: &Path) -> Map<String, Value> {
    let ahead = Ahead::default();
    let now = ahead.clocks();
    let since = now().wall - BEGIN;
    let clocks = Arc::new(move || {
        let now = now();
        Moment {
            wall: now.wall - since,
            ..now
        }
    });
    let settings = StoreSettings {
        log_file_bytes: 16 << 10,
        cold_runs: usize::try_from(IN_FILES).unwrap(),
        // To let an old log file go, the store would take the runs out of their file again.
        keep_hours: StoreSettings::default().keep_hours,
        refuge: false,
        ..small()
    };
    let store = FolderStore::open_on(Watched::new(false), folder, settings, clocks).unwrap();
    let on = celler(Link::here(Arc::<FolderStore>::clone(&store), "shop"));
    let context = StoredRunnerContext {
        pid: 7,
        hostname: "machine-1".to_owned(),
        thread_id: 1,
        started_at: DateTime::from_timestamp_micros(BEGIN).unwrap(),
        ..StoredRunnerContext::current("worker", "TaskRunner")
    };
    on.state.store_runner_context(&context).await.unwrap();

    finished(&on).await;
    in_steps(&ahead, "the finished runs go into a file", async || {
        let stats = on.state.usage_stats().await;
        let in_files = stats
            .iter()
            .find(|(name, _)| *name == "Invocations In Files");
        in_files.is_some_and(|(_, number)| *number == IN_FILES.to_string())
    })
    .await;
    let position = store.status().accepted;
    store.snapshot_soon();
    in_steps(&ahead, "a snapshot is made", async || {
        on.broker.count_invocations(None).await.unwrap();
        let snapshot = store.status().snapshot;
        snapshot.is_some_and(|snapshot| snapshot.proven && snapshot.end >= position)
    })
    .await;
    open_ones(&on).await;

    let facts = facts(&on).await;
    drop(on);
    store.close().unwrap();
    facts
}

/// The clocks go on a second at a time until the store has done it.
async fn in_steps(ahead: &Ahead, what: &str, is_done: impl AsyncFn() -> bool) {
    let begin = Instant::now();
    while !is_done().await {
        assert!(begin.elapsed() < Duration::from_secs(30), "never: {what}");
        ahead.later(Duration::from_secs(1));
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// Runs 1 to 6: one of them failed, and one has a large result.
async fn finished(on: &Backends) {
    let config = PayloadConfig::default().with_inline_threshold(4 << 10);
    let values = PayloadManager::new(Arc::clone(&on.payloads), config);
    let mut dice = Dice::new(1);
    let text: String = (0..1280).map(|_| format!("{:016x}", dice.next())).collect();
    let large = values
        .seal_for(id(6).as_str(), "the result", format!("\"{text}\""))
        .await
        .unwrap();
    for no in 1..=6 {
        submit(on, run(id(no))).await;
        start(on, &id(no)).await;
        let end = match no {
            5 => PublicationChange::Failure(failed("no such order")),
            6 => PublicationChange::Success(large.clone()),
            _ => PublicationChange::Success(Payload::from(no.to_string())),
        };
        change(on, &id(no), end).await;
    }
}

/// The others, which are only in the log: most are not finished.
async fn open_ones(on: &Backends) {
    for id in [id(7), id(8), named()] {
        submit(on, run(id)).await;
    }

    // It failed once, and is due in a hundred years.
    submit(on, run(id(9))).await;
    start(on, &id(9)).await;
    let later = PublicationChange::DelayedRetry {
        route: route(),
        delay: Duration::from_secs(100 * 365 * 24 * 3600),
        error: Some(failed("the shop is closed")),
    };
    change(on, &id(9), later).await;

    // One waits for the other.
    submit(on, run(id(10))).await;
    start(on, &id(10)).await;
    let mut child = run(id(11));
    child.invocation.parent_invocation_id = Some(id(10));
    submit(on, child).await;
    on.control.set_waiting_for(&id(10), &id(11)).await.unwrap();

    // One of three begins today, and the others wait in line.
    let limited = PublicationRoute {
        queue: LIMITED.into(),
        priority: 8.0,
    };
    let task = run(id(12)).call.task_id;
    let once_a_day = RatePolicy::new("1/d".parse().unwrap(), Some(1)).unwrap();
    let rate = RateRequest::new(RateKey::new(task, "north"), "", once_a_day, limited.clone());
    for no in 12..=14 {
        let submission = SubmissionPublication {
            rate: Some(rate.clone()),
            route: limited.clone(),
            ..run(id(no))
        };
        submit(on, submission).await;
    }
    let first = on
        .broker
        .deliver_for_language_from_queue(TaskLanguage::Rust, LIMITED);
    let first = first.await.unwrap().unwrap();
    assert_eq!(first.invocation_id, id(12));
    let claim = on
        .publication
        .claim_rated(&id(12), &worker(), first.entry, &rate)
        .await;
    assert!(matches!(claim, Ok(Some(RatedClaim::Started { .. }))));

    // A workflow with a saved step, at work.
    let mut flow = run(id(15));
    let task = flow.call.task_id.clone();
    flow.invocation.workflow = Some(WorkflowIdentity::root(id(15), task));
    flow.workflow_root = true;
    submit(on, flow).await;
    start(on, &id(15)).await;
    let step = Payload::from("\"paid\"");
    let saved = on.state.set_workflow_data(&id(15), "step", &step).await;
    saved.unwrap();

    // Finished, and not yet in a file.
    submit(on, run(id(16))).await;
    start(on, &id(16)).await;
    change(on, &id(16), PublicationChange::Success(Payload::from("16"))).await;
}
