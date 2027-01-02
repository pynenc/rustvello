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
//! SQLite and Celler run in `make test-fault`. PostgreSQL runs in
//! `make test-fault-postgres`, with `RUSTVELLO_POSTGRES_DSN` set to a disposable
//! database. MongoDB runs in `make test-fault-mongo`, on a replica set. Celler makes a
//! claim in its keeper, so its workers are killed before and after it.
//!
//! The random kills have a seed: the same one in every run, and a new one.
//! `RATE_SEED=<number>` plays one again.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeDelta, Utc};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello::Retry;
use rustvello_core::rate::RateKey;
use rustvello_test_suite::whole::WholeState;

#[cfg(any(
    feature = "postgres-fault-injection",
    feature = "mongodb-fault-injection"
))]
use crate::common::server;
use crate::common::{at_once, child, Place, Process, DEADLINE, POLL};
#[cfg(feature = "celler-fault-injection")]
use crate::keeper::Keeper;
use crate::seeds::{seeds, Playing};

const SEED: &str = "RATE_SEED";

/// Most starts in any second: 20 and a burst of 5, less the one both count.
const MOST_PER_SECOND: usize = 20 + 5 - 1;

const RUNS: u32 = 200;
const WORKERS: usize = 4;
/// Each task takes 0.3 s, so one worker can start more than 20 a second. Otherwise
/// the line would be empty at each retry, and no claim would ever be refused.
const SLOTS: usize = 8;
/// All while runs are left: 200 of them take 10 s or more, the kills at most 9.
const RANDOM_KILLS: usize = 10;

/// Runs of a kill at one step. The line is some seconds long, so a retry finds it there
/// and is refused.
const FEW_RUNS: u32 = 6;
/// As [`MOST_PER_SECOND`], for [`limited_to_few`].
const MOST_OF_FEW: usize = 1 + 2 - 1;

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
    work(run).await
}

/// For the kills at one step. On the busiest machine a worker still asks for runs
/// faster than this, so there is a refusal to be killed at.
#[rustvello::task(
    module = "rate_limit_kill",
    rate_limit = "1/s",
    rate_limit_burst = 2,
    max_recoveries = 100
)]
async fn limited_to_few(run: u32) -> RustvelloResult<u32> {
    work(run).await
}

async fn work(run: u32) -> RustvelloResult<u32> {
    // With 20 starts a second some six run at any time, so most kills hit one.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let retries = get_invocation_context().unwrap().num_retries;
    if is_retried(run) && retries == 0 {
        let retry = Retry::new().delay(Duration::from_millis(1));
        return Err(retry.max_retries(1).into());
    }
    Ok(run)
}

/// Spending the start, `PENDING` and its history are one transaction.
fn claims_in_one_transaction(place: &Place) -> bool {
    place.backend != "mongodb"
}

async fn app(place: &Place) -> RustvelloApp {
    let builder = place
        .builder()
        .max_pending_seconds(3)
        .auto_discover_tasks()
        .heartbeat_interval(1)
        .runner_dead_after_seconds(3)
        .recovery_check_interval(1);
    let app = builder.build().await.unwrap();
    // Without it the test would prove the wrong thing.
    app.require_crash_consistent_publication().unwrap();
    app
}

fn worker(place: &Place, failpoint: &str) -> Process {
    place.start(child!(rate_limit_kill_child), "work", failpoint)
}

async fn submit<T: Task>(place: &Place, task: T, params: Vec<T::Params>, most: usize) -> Line {
    let client = app(place).await;
    let handles = client.submit_many_calls(&task, params).await.unwrap();
    Line {
        runs: handles
            .iter()
            .map(|handle| handle.invocation_id().clone())
            .collect(),
        key: RateKey::new(task.task_id().clone(), ""),
        client,
        most,
        one_transaction: claims_in_one_transaction(place),
        counted: BTreeMap::new(),
    }
}

/// Four workers; every moment one of them is killed and another one started. Once all
/// four die together while runs are at work, so a kill hits some in every run.
async fn kill_at_random(place: &Place, seed: u64) {
    let _playing = Playing { name: SEED, seed };
    let mut dice = StdRng::seed_from_u64(seed);
    let what = format!("random kills, {SEED}={seed}");
    let params = (0..RUNS).map(|run| LimitedParams { run }).collect();
    let mut line = submit(place, LimitedTask::new(), params, MOST_PER_SECOND).await;
    let mut workers: Vec<Process> = (0..WORKERS).map(|_| worker(place, "")).collect();
    // Early, so that there are runs left.
    let all_at = dice.random_range(0..RANDOM_KILLS / 2);
    for kill in 0..RANDOM_KILLS {
        let pause = Duration::from_millis(dice.random_range(300..=900));
        tokio::time::sleep(pause).await;
        line.count().await;
        if kill == all_at {
            line.until_one_runs(&what).await;
            workers.drain(..).for_each(Process::kill);
        } else {
            workers.swap_remove(dice.random_range(0..WORKERS)).kill();
        }
        workers.resize_with(WORKERS, || worker(place, ""));
    }
    line.end(&what).await;
    let starts = line.check(&what, (RANDOM_KILLS + WORKERS) * SLOTS).await;
    let asked_for: usize = (0..RUNS).map(|run| 1 + usize::from(is_retried(run))).sum();
    assert!(
        starts > asked_for,
        "{what}: no kill hit a run: {starts} starts"
    );
}

/// One worker, killed at `failpoint`; two others do the rest.
async fn kill_at(place: &Place, failpoint: &str) {
    let params = (0..FEW_RUNS)
        .map(|run| LimitedToFewParams { run })
        .collect();
    let mut line = submit(place, LimitedToFewTask::new(), params, MOST_OF_FEW).await;
    let first = worker(place, failpoint);
    first.kill_at(&place.barrier(), failpoint).await;
    let _others = [worker(place, ""), worker(place, "")];
    line.end(failpoint).await;
    line.check(failpoint, SLOTS).await;
}

/// The runs of one limit, seen from outside the workers.
struct Line {
    client: RustvelloApp,
    /// Most starts in any second.
    most: usize,
    /// See [`claims_in_one_transaction`].
    one_transaction: bool,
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

    async fn until_one_runs(&self, what: &str) {
        let control = self.client.orchestrator();
        let start = Instant::now();
        loop {
            let runs = control.get_invocation_statuses(&self.runs).await.unwrap();
            if runs
                .iter()
                .any(|(_, status)| *status == InvocationStatus::Running)
            {
                return;
            }
            assert!(start.elapsed() < DEADLINE, "{what}: no run starts");
            tokio::time::sleep(POLL).await;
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
                *count <= self.most as u64,
                "{what}: {count} starts in the second from {second}"
            );
        }
        // By the history, which does not depend on that count, in any second. Its time
        // is taken a little before or after the decision.
        let slack = if self.one_transaction {
            TimeDelta::milliseconds(250)
        } else {
            TimeDelta::milliseconds(500)
        };
        for (first, next) in starts.iter().zip(&starts[self.most..]) {
            assert!(
                *next - *first >= TimeDelta::seconds(1) - slack,
                "{what}: {} starts from {first} to {next}",
                self.most + 1
            );
        }

        // Each start is counted, and none is spent for nothing but by a kill.
        let counted = self.counted.values().sum::<u64>() as usize;
        let wasted = if self.one_transaction { 0 } else { hit };
        assert!(
            counted.abs_diff(starts.len()) <= wasted,
            "{what}: {} starts, {counted} counted",
            starts.len()
        );
        starts.len()
    }
}

async fn kill_with_every_seed(backend: &str, server: Option<&str>) {
    at_once(seeds(SEED), |seed| {
        let place = Place::new(backend, server);
        async move { kill_at_random(&place, seed).await }
    })
    .await;
}

async fn kill_at_every_step(backend: &str, server: Option<&str>, failpoints: &[&'static str]) {
    at_once(failpoints.iter().copied(), |failpoint| {
        let place = Place::new(backend, server);
        async move { kill_at(&place, failpoint).await }
    })
    .await;
}

/// Fails if a start is allowed outside the transaction that spends it, or if a kill
/// leaves a run in the line that nobody calls.
#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_rate_limit_holds_while_workers_are_killed_at_random() {
    kill_with_every_seed("sqlite", None).await;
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
    kill_at_every_step("sqlite", None, &failpoints).await;
}

#[cfg(feature = "postgres-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_POSTGRES_DSN (disposable database)"]
async fn postgres_rate_limit_holds_while_workers_are_killed_at_random() {
    let server = server("RUSTVELLO_POSTGRES_DSN");
    kill_with_every_seed("postgres", Some(&server)).await;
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
    let server = server("RUSTVELLO_POSTGRES_DSN");
    kill_at_every_step("postgres", Some(&server), &failpoints).await;
}

#[cfg(feature = "mongodb-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set)"]
async fn mongodb_rate_limit_holds_while_workers_are_killed_at_random() {
    let server = server("RUSTVELLO_MONGODB_URI");
    kill_with_every_seed("mongodb", Some(&server)).await;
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
    let server = server("RUSTVELLO_MONGODB_URI");
    kill_at_every_step("mongodb", Some(&server), &failpoints).await;
}

/// Fails if a start is allowed outside the change that counts it, or if a kill leaves
/// a run in the line that nobody calls.
#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_rate_limit_holds_while_workers_are_killed_at_random() {
    let keeper = Keeper::start().await;
    kill_with_every_seed("celler", Some(&keeper.address)).await;
    keeper.stop().await;
}

/// Fails if a run is lost that a worker got and did not start.
#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_rate_limit_holds_and_no_run_is_lost_before_and_after_a_claim() {
    let keeper = Keeper::start().await;
    let failpoints = ["take.delivered", "take.pending"];
    kill_at_every_step("celler", Some(&keeper.address), &failpoints).await;
    keeper.stop().await;
}

/// Child process body; a no-op unless spawned by the tests above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rate_limit_kill_child() {
    let Some(place) = Place::told() else {
        return;
    };
    let runner = app(&place).await.into_runner();
    let runner = runner.with_num_workers(SLOTS).with_idle_sleep(20);
    runner.run().await.unwrap();
}
