//! A change is one transaction: before its commit nobody sees a part of it. At every
//! failpoint, so between its writes, another connection finds each row as it was. The kill
//! tests of `rustvello` check the same with real deaths, and what others do afterwards.

use std::future::Future;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use chrono::Utc;
use rusqlite::types::Value;
use rustvello_core::broker::Broker;
use rustvello_core::error::TaskError;
use rustvello_core::orchestrator::{OrchestratorConcurrency, OrchestratorStatus, ParkedInvocation};
use rustvello_core::publication::{
    PublicationChange, RuntimePublication, SubmissionPublication, SuspendPublication,
};
use rustvello_core::rate::{RateKey, RateRequest, RatedClaim};
use rustvello_core::suspension::{signal_key, SignalOutcome, WaitKind, Waiting};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskLanguage};
use rustvello_proto::invocation::TraceContextCarrier;
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use super::submission;
use crate::broker::SqliteBroker;
use crate::db::Database;
use crate::orchestrator::SqliteOrchestrator;
use crate::publication::SqlitePublication;

type Look = Arc<dyn Fn(&str) + Send + Sync>;

/// Runs, and what looks when a change of one of them is at a failpoint.
static LOOKS: Mutex<Vec<(String, Look)>> = Mutex::new(Vec::new());

/// Called at every failpoint of this crate, by `crate::failpoints::boundary`.
pub(crate) fn passes(point: &str, run: &str) {
    let looks = LOOKS.lock().unwrap_or_else(PoisonError::into_inner);
    let look = looks.iter().find(|(watched, _)| watched == run);
    let look = look.map(|(_, look)| Arc::clone(look));
    drop(looks);
    if let Some(look) = look {
        look(point);
    }
}

/// Another connection to the same file.
struct Other {
    db: Database,
    before: Mutex<Vec<String>>,
    /// The failpoints that a change passed, and whether any row was different there.
    seen: Mutex<Vec<(String, bool)>>,
}

impl Other {
    /// Every row of every table.
    fn rows(&self) -> Vec<String> {
        let conn = self.db.conn.lock().unwrap();
        let mut names = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .unwrap();
        let tables = names.query_map([], |row| row.get::<_, String>(0)).unwrap();
        let mut rows = Vec::new();
        for table in tables.map(Result::unwrap) {
            let mut all = conn.prepare(&format!("SELECT * FROM {table}")).unwrap();
            let columns = all.column_count();
            let found = all.query_map([], |row| {
                let values = (0..columns).map(|column| row.get::<_, Value>(column));
                values.collect::<rusqlite::Result<Vec<_>>>()
            });
            rows.extend(
                found
                    .unwrap()
                    .map(|row| format!("{table} {:?}", row.unwrap())),
            );
        }
        rows
    }

    fn look(&self, point: &str) {
        let differs = self.rows() != *self.before.lock().unwrap();
        self.seen.lock().unwrap().push((point.to_owned(), differs));
    }
}

/// A run whose changes are watched, until this is dropped.
struct Watched {
    run: InvocationId,
    other: Arc<Other>,
}

impl Watched {
    fn new(file: &Path, run: &InvocationId) -> Self {
        let other = Arc::new(Other {
            db: Database::open(file, "test").unwrap(),
            before: Mutex::default(),
            seen: Mutex::default(),
        });
        let eyes = Arc::clone(&other);
        let look: Look = Arc::new(move |point: &str| eyes.look(point));
        LOOKS.lock().unwrap().push((run.to_string(), look));
        let run = run.clone();
        Self { run, other }
    }

    /// The change passes these stages, and shows nothing before the one after its commit.
    async fn sees(&self, operation: &str, stages: &[&str], change: impl Future<Output = ()>) {
        let before = self.other.rows();
        *self.other.before.lock().unwrap() = before;
        change.await;
        let seen = std::mem::take(&mut *self.other.seen.lock().unwrap());
        let expected: Vec<(String, bool)> = stages
            .iter()
            .map(|stage| (format!("{operation}.{stage}"), *stage == "after_commit"))
            .collect();
        assert_eq!(seen, expected);
    }
}

impl Drop for Watched {
    fn drop(&mut self) {
        let mut looks = LOOKS.lock().unwrap_or_else(PoisonError::into_inner);
        looks.retain(|(run, _)| run != self.run.as_str());
    }
}

const STATUS: &[&str] = &[
    "before_begin",
    "status_history",
    "before_commit",
    "after_commit",
];

fn worker() -> RunnerId {
    RunnerId::from_string("worker")
}

async fn change(publication: &SqlitePublication, run: &InvocationId, change: PublicationChange) {
    let done = publication.change(run, &worker(), change, true).await;
    assert!(done.unwrap().is_some());
}

/// Submit a run, and watch it from the start.
async fn submit(
    file: &Path,
    publication: &SqlitePublication,
    submission: SubmissionPublication,
) -> Watched {
    let watched = Watched::new(file, &submission.invocation.invocation_id);
    let stages = [
        "before_begin",
        "control",
        "call",
        "workflow",
        "history",
        "queue",
        "before_commit",
        "after_commit",
    ];
    let submit = async { assert!(publication.submit(submission).await.unwrap()) };
    watched.sees("submit", &stages, submit).await;
    watched
}

async fn start(publication: &SqlitePublication, watched: &Watched) {
    for (operation, status) in [
        ("status.PENDING", InvocationStatus::Pending),
        ("status.RUNNING", InvocationStatus::Running),
    ] {
        let status = PublicationChange::Status(status);
        let started = change(publication, &watched.run, status);
        watched.sees(operation, STATUS, started).await;
    }
}

/// Fails if a write of a change is outside its transaction.
#[tokio::test]
async fn nobody_sees_a_change_before_its_commit() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("db.sqlite");
    let db = Arc::new(Database::open(&file, "test").unwrap());
    let publication = SqlitePublication::new(Arc::clone(&db));
    let control = SqliteOrchestrator::new(db);
    let submission = submission();
    let (task, route) = (submission.call.task_id.clone(), submission.route.clone());
    let watched = submit(&file, &publication, submission).await;
    let run = &watched.run;

    start(&publication, &watched).await;
    let execution = async {
        let trace = TraceContextCarrier::default();
        let begun = publication.begin_execution(run, &worker(), 0, &trace).await;
        assert_eq!(begun.unwrap().attempt, 0);
    };
    let stages = ["before_commit", "after_commit"];
    watched.sees("execution", &stages, execution).await;

    let retry = PublicationChange::Retry {
        route: route.clone(),
        error: None,
    };
    let stages = [
        "before_begin",
        "status_history",
        "counter",
        "queue",
        "before_commit",
        "after_commit",
    ];
    let retried = change(&publication, run, retry);
    watched.sees("retry", &stages, retried).await;

    start(&publication, &watched).await;
    let waiting = Waiting {
        kind: WaitKind::Signal,
        name: "approval".to_owned(),
        until: None,
        since: Utc::now(),
        attempt: 0,
    };
    let suspend = PublicationChange::Suspend(SuspendPublication {
        route: route.clone(),
        delay: Duration::from_secs(3600),
        waiting: waiting.encode().unwrap(),
        signal_key: Some(signal_key("approval")),
    });
    let stages = [
        "before_begin",
        "status_history",
        "waiting",
        "queue",
        "before_commit",
        "after_commit",
    ];
    let suspended = change(&publication, run, suspend);
    watched.sees("suspend", &stages, suspended).await;

    let signal = async {
        let sent = publication.send_signal(run, "approval", &"1".into()).await;
        assert_eq!(sent.unwrap(), SignalOutcome::Accepted);
    };
    let stages = ["before_begin", "stored", "before_commit", "after_commit"];
    watched.sees("signal", &stages, signal).await;

    start(&publication, &watched).await;
    let recover = PublicationChange::Recover {
        status: InvocationStatus::RunningRecovery,
        stale_after_seconds: 0,
        route: route.clone(),
    };
    let stages = [
        "before_begin",
        "recovery_status",
        "status_history",
        "queue",
        "before_commit",
        "after_commit",
    ];
    let recovered = change(&publication, run, recover);
    watched.sees("recover", &stages, recovered).await;

    // With a limit of 0 its own park does not wake it.
    let args = SerializedArguments::new();
    let parked = |run: &InvocationId, limit| {
        let (run, task) = (run.clone(), task.clone());
        PublicationChange::Park(ParkedInvocation::new(
            run,
            task,
            Some(&args),
            limit,
            "critical",
            8.0,
        ))
    };
    let stages = [
        "before_begin",
        "status_history",
        "parked",
        "before_commit",
        "after_commit",
    ];
    let park = change(&publication, run, parked(run, 0));
    watched.sees("park", &stages, park).await;
    let stages = [
        "before_begin",
        "status_history",
        "queue",
        "before_commit",
        "after_commit",
    ];
    let reroute = change(&publication, run, PublicationChange::Reroute(route));
    watched.sees("reroute", &stages, reroute).await;

    // The end of the run gives its place to another one, which waits for it.
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);
    let place = control.try_acquire_concurrency_slot(run, &task, &config, Some(&args));
    assert!(place.await.unwrap());
    let next = submit(&file, &publication, super::submission()).await;
    change(&publication, &next.run, parked(&next.run, 1)).await;
    let status = control.get_invocation_status(&next.run).await.unwrap();
    assert_eq!(status.status, InvocationStatus::ConcurrencyControlled);
    start(&publication, &watched).await;
    let stages = [
        "before_begin",
        "status_history",
        "payload",
        "terminal_effects",
        "wake",
        "before_commit",
        "after_commit",
    ];
    let success = change(&publication, run, PublicationChange::Success("1".into()));
    watched.sees("complete", &stages, success).await;
    let status = control.get_invocation_status(&next.run).await.unwrap();
    assert_eq!(status.status, InvocationStatus::Rerouted);
}

/// Fails if the error of a run is stored apart from its status.
#[tokio::test]
async fn nobody_sees_a_failure_before_its_commit() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("db.sqlite");
    let publication = SqlitePublication::new(Arc::new(Database::open(&file, "test").unwrap()));
    let watched = submit(&file, &publication, submission()).await;
    start(&publication, &watched).await;
    let stages = [
        "before_begin",
        "status_history",
        "payload",
        "terminal_effects",
        "before_commit",
        "after_commit",
    ];
    let error = PublicationChange::Failure(TaskError {
        error_type: "ValueError".to_owned(),
        message: "broken".to_owned(),
        traceback: None,
    });
    let failed = change(&publication, &watched.run, error);
    watched.sees("complete", &stages, failed).await;
}

/// Fails if a run is taken, begun or given up in more than one transaction.
#[tokio::test]
async fn nobody_sees_half_of_a_start_or_of_a_give_up() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("db.sqlite");
    let db = Arc::new(Database::open(&file, "test").unwrap());
    let publication = SqlitePublication::new(Arc::clone(&db));
    let watched = submit(&file, &publication, submission()).await;
    let broker = SqliteBroker::new(db);
    let queues = ["critical".to_owned()];
    let next = broker.next_delivery(TaskLanguage::Rust, &queues).await;
    let entry = next.unwrap().unwrap().entry.unwrap();
    let start = async {
        let trace = TraceContextCarrier::default();
        let worker = worker();
        let begun = publication.claim_and_begin(&watched.run, &worker, entry, 0, &trace);
        let (record, identity) = begun.await.unwrap().unwrap();
        assert_eq!(record.status, InvocationStatus::Running);
        assert_eq!(identity.attempt, 0);
    };
    watched.sees("claim_and_begin", STATUS, start).await;

    let stages = [
        "before_begin",
        "recovery_status",
        "status_history",
        "payload",
        "terminal_effects",
        "before_commit",
        "after_commit",
    ];
    let give_up = PublicationChange::GiveUp {
        status: InvocationStatus::RunningRecovery,
        stale_after_seconds: 0,
        error: TaskError {
            error_type: "Lost".to_owned(),
            message: "recovered too often".to_owned(),
            traceback: None,
        },
    };
    let given_up = change(&publication, &watched.run, give_up);
    watched.sees("give_up", &stages, given_up).await;
}

/// Fails if a start of a rate limit is spent apart from the status of the run.
#[tokio::test]
async fn nobody_sees_a_rated_claim_before_its_commit() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("db.sqlite");
    let publication = SqlitePublication::new(Arc::new(Database::open(&file, "test").unwrap()));
    let mut submission = submission();
    let rate = RateRequest::new(
        RateKey::new(submission.call.task_id.clone(), "one"),
        "",
        RatePolicy::new("1/h".parse().unwrap(), Some(1)).unwrap(),
        submission.route.clone(),
    );
    submission.rate = Some(rate.clone());
    let watched = submit(&file, &publication, submission).await;
    let stages = [
        "before_begin",
        "spent",
        "status_history",
        "counted",
        "before_commit",
        "after_commit",
    ];
    let claim = async {
        let worker = worker();
        let claim = publication.claim_rated(&watched.run, &worker, None, &rate);
        let claim = claim.await.unwrap();
        assert!(matches!(claim, Some(RatedClaim::Started { .. })));
    };
    watched.sees("claim_rated", &stages, claim).await;
}
