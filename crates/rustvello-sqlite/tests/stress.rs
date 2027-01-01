//! SQLite contention tests for the scheduled soak lane.
//!
//! Every test has several connections to one file, as several processes have, so
//! SQLite's own locks decide and not the lock around one connection.

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustvello_core::broker::Broker;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{InvocationControlBackend, OrchestratorBlocking};
use rustvello_core::trigger::TriggerStore;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};
use rustvello_sqlite::broker::SqliteBroker;
use rustvello_sqlite::db::{Database, SqliteOptions};
use rustvello_sqlite::orchestrator::SqliteOrchestrator;
use rustvello_sqlite::trigger::SqliteTriggerStore;
use rustvello_test_suite::whole::WholeControl;
use tempfile::TempDir;
use tokio::sync::Barrier;

const CONNECTIONS: usize = 4;

/// How long a test waits for a lock, or for what must happen.
const DEADLINE: Duration = Duration::from_secs(60);

/// Several connections to one new file.
fn connections(name: &str) -> (TempDir, Vec<Arc<Database>>) {
    let dir = tempfile::tempdir().expect("temporary SQLite directory");
    let path = dir.path().join("stress.db");
    let open = |_| {
        let options = SqliteOptions {
            busy_timeout: DEADLINE,
            ..SqliteOptions::default()
        };
        let db = Database::open_with_options(&path, name, options);
        Arc::new(db.expect("open SQLite database"))
    };
    let databases = (0..CONNECTIONS).map(open).collect();
    (dir, databases)
}

fn brokers(name: &str) -> (TempDir, Vec<Arc<dyn Broker>>) {
    let (dir, databases) = connections(name);
    let brokers = databases
        .into_iter()
        .map(|db| Arc::new(SqliteBroker::new(db)) as Arc<dyn Broker>)
        .collect();
    (dir, brokers)
}

fn orchestrators(name: &str) -> (TempDir, Vec<Arc<dyn InvocationControlBackend>>) {
    let (dir, databases) = connections(name);
    let orchestrators = databases
        .into_iter()
        .map(|db| Arc::new(SqliteOrchestrator::new(db)) as Arc<dyn InvocationControlBackend>)
        .collect();
    (dir, orchestrators)
}

/// Whether this change was the first. Another error than that of a lost race, such
/// as a locked file, fails the test.
fn won<T>(changed: RustvelloResult<T>) -> bool {
    match changed {
        Ok(_) => true,
        Err(
            RustvelloError::InvalidStatusTransition { .. }
            | RustvelloError::OwnershipViolation { .. }
            | RustvelloError::StatusRaceCondition { .. },
        ) => false,
        Err(error) => panic!("not a lost race: {error}"),
    }
}

fn call(task_id: &TaskId, args: &SerializedArguments) -> CallDTO {
    CallDTO::new(task_id.clone(), args.clone())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "slow stress lane"]
async fn sqlite_concurrent_route_and_retrieve_is_exactly_once() {
    let (_dir, brokers) = brokers("route-retrieve");
    let count = 200;
    let ids: Vec<_> = (0..count).map(|_| InvocationId::new()).collect();

    let barrier = Arc::new(Barrier::new(count));
    let mut routes = Vec::with_capacity(count);
    for (n, id) in ids.iter().enumerate() {
        let broker = Arc::clone(&brokers[n % CONNECTIONS]);
        let barrier = Arc::clone(&barrier);
        let id = id.clone();
        routes.push(tokio::spawn(async move {
            barrier.wait().await;
            broker.route_invocation(&id).await
        }));
    }
    for route in routes {
        route.await.expect("route task").expect("route invocation");
    }

    let barrier = Arc::new(Barrier::new(count));
    let mut retrieves = Vec::with_capacity(count);
    for n in 0..count {
        let broker = Arc::clone(&brokers[n % CONNECTIONS]);
        let barrier = Arc::clone(&barrier);
        retrieves.push(tokio::spawn(async move {
            barrier.wait().await;
            broker.retrieve_invocation(None).await
        }));
    }
    let mut seen = HashSet::with_capacity(count);
    for retrieve in retrieves {
        let id = retrieve
            .await
            .expect("retrieve task")
            .expect("retrieve invocation")
            .expect("queued invocation");
        assert!(seen.insert(id), "invocation retrieved more than once");
    }
    assert_eq!(seen.len(), count);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "slow stress lane"]
async fn sqlite_status_claim_has_one_winner() {
    let (_dir, orchestrators) = orchestrators("status-claim");
    let task_id = TaskId::new("stress", "claim");
    let invocation_id = Arc::new(
        orchestrators[0]
            .register_invocation(&call(&task_id, &SerializedArguments::new()))
            .await
            .expect("register invocation"),
    );
    let contenders = 64;
    let winners = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(contenders));
    let mut tasks = Vec::with_capacity(contenders);
    for n in 0..contenders {
        let orchestrator = Arc::clone(&orchestrators[n % CONNECTIONS]);
        let invocation_id = Arc::clone(&invocation_id);
        let winners = Arc::clone(&winners);
        let barrier = Arc::clone(&barrier);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            let runner = RunnerId::new();
            let claimed = orchestrator
                .set_invocation_status(&invocation_id, InvocationStatus::Pending, Some(&runner))
                .await;
            if won(claimed) {
                winners.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    for task in tasks {
        task.await.expect("claim task");
    }
    assert_eq!(winners.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "slow stress lane"]
async fn sqlite_concurrency_slot_acquisition_is_atomic() {
    let (_dir, orchestrators) = orchestrators("slot-claim");
    let task_id = TaskId::new("stress", "slot");
    let mut args = SerializedArguments::new();
    args.insert("account", "same");
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Argument;
    config.running_concurrency = Some(1);

    let contenders = 48;
    let mut ids = Vec::with_capacity(contenders);
    for _ in 0..contenders {
        let id = orchestrators[0]
            .register_invocation(&call(&task_id, &args))
            .await
            .expect("register invocation");
        let runner = RunnerId::new();
        orchestrators[0]
            .set_invocation_status(&id, InvocationStatus::Pending, Some(&runner))
            .await
            .expect("set pending");
        ids.push(id);
    }

    let winners = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(contenders));
    let config = Arc::new(config);
    let args = Arc::new(args);
    let mut tasks = Vec::with_capacity(contenders);
    for (n, id) in ids.into_iter().enumerate() {
        let orchestrator = Arc::clone(&orchestrators[n % CONNECTIONS]);
        let task_id = task_id.clone();
        let winners = Arc::clone(&winners);
        let barrier = Arc::clone(&barrier);
        let config = Arc::clone(&config);
        let args = Arc::clone(&args);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            if orchestrator
                .try_acquire_concurrency_slot(&id, &task_id, &config, Some(&args))
                .await
                .expect("acquire slot")
            {
                winners.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    for task in tasks {
        task.await.expect("slot task");
    }
    assert_eq!(winners.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "slow stress lane"]
async fn sqlite_recovery_claims_each_stale_invocation_once() {
    let (_dir, orchestrators) = orchestrators("recovery");
    let task_id = TaskId::new("stress", "recovery");
    let count = 80;
    for _ in 0..count {
        let id = orchestrators[0]
            .register_invocation(&call(&task_id, &SerializedArguments::new()))
            .await
            .expect("register invocation");
        orchestrators[0]
            .set_invocation_status(&id, InvocationStatus::Pending, Some(&RunnerId::new()))
            .await
            .expect("set pending");
    }
    let started = Instant::now();
    let stale = loop {
        let stale = orchestrators[0]
            .get_stale_pending_invocations(0)
            .await
            .expect("query stale pending");
        // The last ones are stale from the next tick of the clock.
        if stale.len() == count {
            break stale;
        }
        assert!(started.elapsed() < DEADLINE, "{} stale", stale.len());
        tokio::time::sleep(Duration::from_millis(5)).await;
    };

    let recovered = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::with_capacity(count * 2);
    for id in stale {
        // Two recovery passes, each with a connection of its own.
        for orchestrator in &orchestrators[..2] {
            let orchestrator = Arc::clone(orchestrator);
            let recovered = Arc::clone(&recovered);
            let id = id.clone();
            tasks.push(tokio::spawn(async move {
                let claimed = orchestrator
                    .set_invocation_status(&id, InvocationStatus::PendingRecovery, None)
                    .await;
                if won(claimed) {
                    recovered.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }
    }
    for task in tasks {
        task.await.expect("recovery task");
    }
    assert_eq!(recovered.load(Ordering::Relaxed), count);
}

/// A transaction that reads before it writes fails as "locked" when another process
/// wrote in between, whatever the time it may wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_processes_release_waiters_side_by_side() {
    let (_dir, databases) = connections("release");
    let barrier = Arc::new(Barrier::new(CONNECTIONS));
    let mut processes = Vec::with_capacity(CONNECTIONS);
    for db in databases {
        let barrier = Arc::clone(&barrier);
        processes.push(tokio::spawn(async move {
            let runs = SqliteOrchestrator::new(Arc::clone(&db));
            let triggers = SqliteTriggerStore::new(db);
            barrier.wait().await;
            for round in 0..100 {
                let (waiter, child) = (InvocationId::new(), InvocationId::new());
                runs.set_waiting_for(&waiter, &child).await.expect("wait");
                let released = runs.release_waiters(&child).await.expect("release");
                assert_eq!(released, [waiter]);
                let task = TaskId::new("stress", format!("round_{round}"));
                let removed = triggers.remove_triggers_for_task(&task).await;
                assert_eq!(removed.expect("remove triggers"), 0);
            }
        }));
    }
    for process in processes {
        process.await.expect("one process");
    }
}
