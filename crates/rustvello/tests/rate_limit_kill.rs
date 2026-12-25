//! Kill test for rate limits.
//!
//! A task may start 20 times a second, 5 of them at once. Its workers are killed
//! (SIGKILL):
//!
//! - at random: 200 runs, four workers, and every moment another one dies;
//! - between any two steps of taking a run (`claim_rated`), or of refusing one.
//!
//! Whatever the moment: every run ends, and no second has more starts than the limit
//! allows. A start is a run that became `PENDING`, so a retry and a recovery count
//! too. SQLite and PostgreSQL take a run in one transaction, so a kill wastes no
//! start there. On MongoDB the start is spent first, so a kill can waste it.
//!
//! SQLite runs in `make test-fault`. PostgreSQL runs in `make test-fault-postgres`,
//! with `RUSTVELLO_POSTGRES_DSN` set to a disposable database. MongoDB runs in
//! `make test-fault-mongo`, on a replica set; there it can take over a minute,
//! because a run that was handed to a dead worker is left alone for 60 s.
#![cfg(any(
    feature = "sqlite-fault-injection",
    feature = "postgres-fault-injection",
    feature = "mongodb-fault-injection"
))]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeDelta, Utc};
use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello::Retry;
use rustvello_core::rate::RateKey;

const DEADLINE: Duration = Duration::from_secs(180);

/// Most starts in any second: 20 and a burst of 5, less the one both count.
const MOST_PER_SECOND: usize = 20 + 5 - 1;

const RUNS: u32 = 200;
const WORKERS: usize = 4;
/// Each task takes 0.3 s, so one worker can start more than 20 a second. Otherwise
/// the line would be empty at each retry, and no claim would ever be refused.
const SLOTS: usize = 8;
/// All while runs are left: 200 of them take 10 s or more, the kills at most 9.
const RANDOM_KILLS: usize = 10;

/// Runs of a kill at one step. The line is a second long, so a retry finds it there
/// and is refused.
const FEW_RUNS: u32 = 30;

/// Every tenth run asks for a second attempt, which has to wait for the rate again.
fn is_retried(run: u32) -> bool {
    run.is_multiple_of(10)
}

// More recoveries than a run can get here: this test is not about giving up.
#[rustvello::task(
    module = "rate_limit_kill",
    rate_limit = "20/s",
    rate_limit_burst = 5,
    max_recoveries = 100
)]
async fn limited(run: u32) -> RustvelloResult<u32> {
    // With 20 starts a second some six run at any time, so most kills hit one.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let retries = get_invocation_context().unwrap().num_retries;
    if is_retried(run) && retries == 0 {
        let retry = Retry::new().delay(Duration::from_millis(1));
        return Err(retry.max_retries(1).into());
    }
    Ok(run)
}

/// A backend, and what is special about it.
#[derive(Clone, Copy)]
enum Backend {
    #[cfg(feature = "sqlite-fault-injection")]
    Sqlite,
    #[cfg(feature = "postgres-fault-injection")]
    Postgres,
    #[cfg(feature = "mongodb-fault-injection")]
    MongoDb,
}

impl Backend {
    /// As in the names of its failpoint variables.
    fn name(self) -> &'static str {
        match self {
            #[cfg(feature = "sqlite-fault-injection")]
            Self::Sqlite => "SQLITE",
            #[cfg(feature = "postgres-fault-injection")]
            Self::Postgres => "POSTGRES",
            #[cfg(feature = "mongodb-fault-injection")]
            Self::MongoDb => "MONGO",
        }
    }

    fn named(name: &str) -> Self {
        match name {
            #[cfg(feature = "sqlite-fault-injection")]
            "SQLITE" => Self::Sqlite,
            #[cfg(feature = "postgres-fault-injection")]
            "POSTGRES" => Self::Postgres,
            #[cfg(feature = "mongodb-fault-injection")]
            "MONGO" => Self::MongoDb,
            other => panic!("unsupported backend {other}"),
        }
    }

    /// Spending the start, `PENDING` and its history are one transaction.
    fn claims_in_one_transaction(self) -> bool {
        self.name() != "MONGO"
    }

    async fn app(self, location: &str, app_id: &str) -> RustvelloApp {
        let builder = Rustvello::builder()
            .app_id(app_id)
            .max_pending_seconds(3)
            .auto_discover_tasks()
            .heartbeat_interval(1)
            .runner_dead_after_seconds(3)
            .recovery_check_interval(1);
        // Where it can be set, a run that was handed to a killed worker, but not
        // taken, comes back after 3 s.
        let builder = match self {
            #[cfg(feature = "sqlite-fault-injection")]
            Self::Sqlite => {
                use rustvello::sqlite::{broker::SqliteBroker, db::Database};
                let db = Database::open(location, app_id).unwrap();
                let broker = SqliteBroker::new(std::sync::Arc::new(db))
                    .with_reservation_lease(Duration::from_secs(3))
                    .unwrap();
                builder
                    .sqlite(location, app_id)
                    .broker(std::sync::Arc::new(broker))
            }
            #[cfg(feature = "postgres-fault-injection")]
            Self::Postgres => builder.postgres_with_options(
                location,
                app_id,
                rustvello::postgres::db::PostgresOptions {
                    // Generous budget: CI hosts may be loaded while schemas initialize.
                    operation_timeout_ms: 30_000,
                    delivery_lease_ms: 3_000,
                    ..Default::default()
                },
            ),
            #[cfg(feature = "mongodb-fault-injection")]
            Self::MongoDb => builder.mongodb(location, "rvtest", app_id),
        };
        let app = builder.build().await.unwrap();
        // Without it the test would prove the wrong thing.
        app.require_crash_consistent_publication().unwrap();
        app
    }
}

struct Worker(Child);

/// `kill` sends SIGKILL.
impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Case {
    backend: Backend,
    location: String,
    app_id: String,
    dir: PathBuf,
}

impl Case {
    fn new(backend: Backend, location: &str, name: &str, dir: PathBuf) -> Self {
        std::fs::create_dir(&dir).unwrap();
        let file = dir.join("kill.db");
        Self {
            backend,
            // SQLite has no server to share: a file for each case.
            location: match location {
                "" => file.to_str().unwrap().to_owned(),
                server => server.to_owned(),
            },
            app_id: format!("ratekill{}x{name}", std::process::id()),
            dir,
        }
    }

    fn barrier(&self) -> PathBuf {
        self.dir.join("barrier")
    }

    fn worker(&self, failpoint: &str) -> Worker {
        let name = self.backend.name();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "rate_limit_kill_child", "--nocapture"])
            .env("RATE_KILL_BACKEND", name)
            .env("RATE_KILL_LOCATION", &self.location)
            .env("RATE_KILL_APP", &self.app_id)
            .env(format!("RUSTVELLO_{name}_FAILPOINT"), failpoint)
            .env(format!("RUSTVELLO_{name}_BARRIER_FILE"), self.barrier())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn();
        Worker(child.unwrap())
    }

    async fn submit(&self, runs: u32) -> Line {
        let client = self.backend.app(&self.location, &self.app_id).await;
        let task = LimitedTask::new();
        let params = (0..runs).map(|run| LimitedParams { run }).collect();
        let handles = client.submit_many_calls(&task, params).await.unwrap();
        Line {
            runs: handles
                .iter()
                .map(|handle| handle.invocation_id().clone())
                .collect(),
            key: RateKey::new(Task::task_id(&task).clone(), ""),
            client,
            backend: self.backend,
            counted: BTreeMap::new(),
        }
    }

    /// Four workers; every moment one of them is killed and another one started.
    async fn kill_at_random(&self) {
        let mut line = self.submit(RUNS).await;
        let mut workers: Vec<Worker> = (0..WORKERS).map(|_| self.worker("none")).collect();
        for _ in 0..RANDOM_KILLS {
            let pause = rand::random_range(300..=900);
            tokio::time::sleep(Duration::from_millis(pause)).await;
            line.count().await;
            drop(workers.swap_remove(rand::random_range(0..WORKERS)));
            workers.push(self.worker("none"));
        }
        line.end("random kills").await;
        let starts = line.check("random kills", RANDOM_KILLS * SLOTS).await;
        let asked_for: usize = (0..RUNS).map(|run| 1 + usize::from(is_retried(run))).sum();
        assert!(starts > asked_for, "no kill hit a run: {starts} starts");
    }

    /// One worker, killed at `failpoint`; two others do the rest.
    async fn kill_at(&self, failpoint: &str) {
        let mut line = self.submit(FEW_RUNS).await;
        let first = self.worker(failpoint);
        let start = Instant::now();
        while !self.barrier().exists() {
            assert!(start.elapsed() < DEADLINE, "{failpoint} was not reached");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(first);
        let _others = [self.worker("none"), self.worker("none")];
        line.end(failpoint).await;
        line.check(failpoint, SLOTS).await;
    }
}

/// The runs of one limit, seen from outside the workers.
struct Line {
    client: RustvelloApp,
    backend: Backend,
    key: RateKey,
    runs: Vec<InvocationId>,
    /// Starts by second, as the backend counted them. It shows the last 60 seconds
    /// only, so they are collected on the way.
    counted: BTreeMap<DateTime<Utc>, u64>,
}

impl Line {
    async fn count(&mut self) {
        let store = self.client.orchestrator().rate_limits().unwrap();
        let view = store.get_rate_limit(&self.key).await.unwrap().unwrap();
        for window in view.starts {
            let starts = self.counted.entry(window.start).or_default();
            *starts = window.starts.max(*starts);
        }
    }

    /// Wait for the end of every run.
    async fn end(&mut self, what: &str) {
        let control = self.client.orchestrator();
        let start = Instant::now();
        loop {
            let mut open = control.get_invocation_statuses(&self.runs).await.unwrap();
            open.retain(|(_, status)| !status.is_terminal());
            // After the statuses, so that the last look sees every start.
            self.count().await;
            if open.is_empty() {
                return;
            }
            assert!(
                start.elapsed() < DEADLINE,
                "{what}: {} runs did not end: {open:?}",
                open.len()
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Check the result of every run and the number of starts, and return it. A kill
    /// hits at most `hit` runs in all.
    async fn check(&self, what: &str, hit: usize) -> usize {
        let mut starts = Vec::new();
        for run in &self.runs {
            let status = self.client.get_status(run).await.unwrap();
            assert_eq!(status, InvocationStatus::Success, "{what}: {run}");
            let history = self.client.state_backend().get_history(run).await.unwrap();
            let times = |status: InvocationStatus| {
                history
                    .iter()
                    .map(|entry| &entry.status_record)
                    .filter(move |record| record.status == status)
                    .map(|record| record.timestamp)
            };
            assert!(
                times(InvocationStatus::Pending).count()
                    >= times(InvocationStatus::Running).count(),
                "{what}: a start is missing in the history of {run}"
            );
            starts.extend(times(InvocationStatus::Pending));
        }
        starts.sort();

        // By the count of the backend, made with the decision itself.
        for (second, count) in &self.counted {
            assert!(
                *count <= MOST_PER_SECOND as u64,
                "{what}: {count} starts in the second from {second}"
            );
        }
        // By the history, which does not depend on that count, in any second. Its time
        // is taken a little before or after the decision.
        let slack = if self.backend.claims_in_one_transaction() {
            TimeDelta::milliseconds(100)
        } else {
            TimeDelta::milliseconds(500)
        };
        for (first, next) in starts.iter().zip(&starts[MOST_PER_SECOND..]) {
            assert!(
                *next - *first >= TimeDelta::seconds(1) - slack,
                "{what}: {} starts from {first} to {next}",
                MOST_PER_SECOND + 1
            );
        }

        // Each start is counted, and none is spent for nothing but by a kill.
        let counted = self.counted.values().sum::<u64>() as usize;
        let wasted = if self.backend.claims_in_one_transaction() {
            0
        } else {
            hit
        };
        assert!(
            counted.abs_diff(starts.len()) <= wasted,
            "{what}: {} starts, {counted} counted",
            starts.len()
        );
        starts.len()
    }
}

async fn kill_at_random(backend: Backend, location: &str) {
    let dir = tempfile::tempdir().unwrap();
    let case = Case::new(backend, location, "random", dir.path().join("random"));
    case.kill_at_random().await;
}

/// Every step at once: most of the time is waiting for a dead worker to be noticed.
async fn kill_at_every_step(backend: Backend, location: &str, failpoints: &[&'static str]) {
    let dir = tempfile::tempdir().unwrap();
    let mut cases = tokio::task::JoinSet::new();
    let local = tokio::task::LocalSet::new();
    for (index, failpoint) in failpoints.iter().copied().enumerate() {
        let name = index.to_string();
        let case = Case::new(backend, location, &name, dir.path().join(&name));
        cases.spawn_local_on(async move { case.kill_at(failpoint).await }, &local);
    }
    local
        .run_until(async {
            while let Some(case) = cases.join_next().await {
                case.unwrap();
            }
        })
        .await;
}

/// Fails if a start is allowed outside the transaction that spends it, or if a kill
/// leaves a run in the line that nobody calls.
#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_rate_limit_holds_while_workers_are_killed_at_random() {
    kill_at_random(Backend::Sqlite, "").await;
}

#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_rate_limit_holds_and_no_run_is_lost_at_every_step() {
    let failpoints = [
        "claim_rated.before_begin",
        "claim_rated.refused",
        "claim_rated.spent",
        "claim_rated.status_history",
        "claim_rated.counted",
        "claim_rated.before_commit",
        "claim_rated.after_commit",
    ];
    kill_at_every_step(Backend::Sqlite, "", &failpoints).await;
}

#[cfg(feature = "postgres-fault-injection")]
fn postgres() -> String {
    std::env::var("RUSTVELLO_POSTGRES_DSN").expect("RUSTVELLO_POSTGRES_DSN")
}

#[cfg(feature = "postgres-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_POSTGRES_DSN (disposable database)"]
async fn postgres_rate_limit_holds_while_workers_are_killed_at_random() {
    kill_at_random(Backend::Postgres, &postgres()).await;
}

#[cfg(feature = "postgres-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_POSTGRES_DSN (disposable database)"]
async fn postgres_rate_limit_holds_and_no_run_is_lost_at_every_step() {
    let failpoints = [
        "claim_rated.before_begin",
        "claim_rated.checked",
        "claim_rated.decided",
        "claim_rated.before_commit",
        "claim_rated.after_commit",
    ];
    kill_at_every_step(Backend::Postgres, &postgres(), &failpoints).await;
}

#[cfg(feature = "mongodb-fault-injection")]
fn mongodb() -> String {
    std::env::var("RUSTVELLO_MONGODB_URI").expect("RUSTVELLO_MONGODB_URI")
}

#[cfg(feature = "mongodb-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set)"]
async fn mongodb_rate_limit_holds_while_workers_are_killed_at_random() {
    kill_at_random(Backend::MongoDb, &mongodb()).await;
}

/// Fails if the start is spent after the run is `PENDING`, or if nobody repairs a line
/// whose next runs were not called.
#[cfg(feature = "mongodb-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set)"]
async fn mongodb_rate_limit_holds_and_no_run_is_lost_at_every_step() {
    // The steps of a start, one write each, then those of calling the next runs.
    let failpoints = [
        "claim_rated.before_begin",
        "claim_rated.spent",
        "status.PENDING.status",
        "status.PENDING.queue",
        "status.PENDING.after_commit",
        "rate.reserved",
        "rate.called",
    ];
    kill_at_every_step(Backend::MongoDb, &mongodb(), &failpoints).await;
}

/// Child process body; a no-op unless spawned by the tests above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rate_limit_kill_child() {
    let Ok(name) = std::env::var("RATE_KILL_BACKEND") else {
        return;
    };
    let location = std::env::var("RATE_KILL_LOCATION").unwrap();
    let app_id = std::env::var("RATE_KILL_APP").unwrap();
    let app = Backend::named(&name).app(&location, &app_id).await;
    let runner = app.into_runner();
    let runner = runner.with_num_workers(SLOTS).with_idle_sleep(20);
    runner.run().await.unwrap();
}
