//! Kill test for durable sleep and signals.
//!
//! A workflow does one thing, sleeps, does another, waits for a signal and does
//! a last one. Its worker is killed (SIGKILL) at every boundary of the sleep and
//! of the signal, and so is the process that sends the signal. A fresh worker, and
//! a sender that tries again, finish the work. Whatever the boundary, the sleep is
//! neither lost nor short, the signal counts once, and every effect happens once.
//!
//! SQLite runs in `make test-fault`. PostgreSQL runs in
//! `make test-fault-postgres`, with `RUSTVELLO_POSTGRES_DSN` set to a
//! disposable database. MongoDB runs in `make test-fault-mongo`, on a replica
//! set: there a kill also leaves a transaction open on the server. Redis runs with
//! the feature `redis-fault-injection` and `RUSTVELLO_REDIS_URI` set to a disposable
//! server. Its scripts are atomic, so there is no boundary inside a change, only
//! before a script and between a script and its answer. Celler runs in
//! `make test-fault`: a change happens in its keeper, so its workers are killed between
//! two changes. A crash inside a change is in the tests of `rustvello-celler`.

use std::time::Duration;

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_core::suspension::{get_waiting, SignalOutcome, WaitKind};

#[cfg(any(
    feature = "postgres-fault-injection",
    feature = "mongodb-fault-injection",
    feature = "redis-fault-injection"
))]
use crate::common::server;
use crate::common::{append, at_once, child, dir, role, until, Place, Process};
#[cfg(feature = "celler-fault-injection")]
use crate::keeper::Keeper;

const NAP: Duration = Duration::from_millis(500);

// Not every backend has a point for each of them.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq)]
enum Killed {
    Worker,
    /// The signal is already there when the worker gets to it.
    WorkerWithSignal,
    Sender,
    Nobody,
}

#[cfg(any(
    feature = "sqlite-fault-injection",
    feature = "postgres-fault-injection",
    feature = "mongodb-fault-injection"
))]
const KILLS: [(&str, Killed); 15] = [
    ("step.nap.wait_saved", Killed::Worker),
    ("suspend.before_begin", Killed::Worker),
    ("suspend.status_history", Killed::Worker),
    ("suspend.waiting", Killed::Worker),
    ("suspend.queue", Killed::Worker),
    ("suspend.before_commit", Killed::Worker),
    ("suspend.after_commit", Killed::Worker),
    // The worker that woke the workflow dies.
    ("step.middle.before_run", Killed::Worker),
    ("step.go.wait_saved", Killed::Worker),
    ("step.go.signal_saved", Killed::WorkerWithSignal),
    ("signal.before_begin", Killed::Sender),
    ("signal.stored", Killed::Sender),
    ("signal.before_commit", Killed::Sender),
    ("signal.after_commit", Killed::Sender),
    ("none", Killed::Nobody),
];

/// The same for Redis, and the boundaries of taking and ending a run.
#[cfg(feature = "redis-fault-injection")]
const REDIS_KILLS: [(&str, Killed); 14] = [
    ("step.nap.wait_saved", Killed::Worker),
    ("suspend.before_begin", Killed::Worker),
    ("suspend.after_commit", Killed::Worker),
    ("step.middle.before_run", Killed::Worker),
    ("step.go.wait_saved", Killed::Worker),
    ("step.go.signal_saved", Killed::WorkerWithSignal),
    ("signal.before_begin", Killed::Sender),
    ("signal.after_commit", Killed::Sender),
    // Delivered, but not taken.
    ("delivery.after_commit", Killed::Worker),
    // Taken and begun, in one script.
    ("claim_and_begin.before_begin", Killed::Worker),
    ("claim_and_begin.after_commit", Killed::Worker),
    ("complete.before_begin", Killed::WorkerWithSignal),
    ("complete.after_commit", Killed::WorkerWithSignal),
    ("none", Killed::Nobody),
];

/// The steps of the runner; those inside a change happen in the keeper.
#[cfg(feature = "celler-fault-injection")]
const CELLER_KILLS: [(&str, Killed); 5] = [
    ("step.nap.wait_saved", Killed::Worker),
    ("step.middle.before_run", Killed::Worker),
    ("step.go.wait_saved", Killed::Worker),
    ("step.go.signal_saved", Killed::WorkerWithSignal),
    ("none", Killed::Nobody),
];

/// One durable line per effect: `<what> <key> <milliseconds>`.
fn effect(what: &str, key: &str) {
    let now = chrono::Utc::now().timestamp_millis();
    append(&dir().join("effects.log"), &format!("{what} {key} {now}"));
}

#[rustvello::workflow]
async fn trial() -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let act = |what: &'static str| {
        root.step_async(what, move |step| {
            effect(what, &step.key());
            async { Ok(()) }
        })
    };
    act("start").await?;
    root.sleep_async("nap", NAP).await?;
    act("middle").await?;
    let answer: Option<String> = root.wait_signal_async("go", None).await?;
    act("end").await?;
    Ok(answer.unwrap_or_default())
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

/// Its role is `work`, or the id of the run that it sends the signal to.
fn start(place: &Place, role: &str, failpoint: &str) -> Process {
    place.start(child!(wait_kill_child), role, failpoint)
}

async fn kill_at(place: &Place, failpoint: &str, killed: Killed) {
    let client = app(place).await;
    let handle = client.submit_call(&TrialTask::new(), ()).await.unwrap();
    let id = handle.invocation_id().clone();
    if killed == Killed::WorkerWithSignal {
        let sent = client.send_signal(&id, "go", "yes").await.unwrap();
        assert_eq!(sent, SignalOutcome::Accepted);
    }

    if matches!(killed, Killed::Worker | Killed::WorkerWithSignal) {
        let first = start(place, "work", failpoint);
        first.kill_at(&place.barrier(), failpoint).await;
    }
    let _worker = start(place, "work", "");

    if killed != Killed::WorkerWithSignal {
        until("the run waits for its signal", async || {
            let status = client.get_status(&id).await.unwrap();
            let state = client.state_backend();
            let waiting = get_waiting(state.as_ref(), &id, status).await.unwrap();
            waiting.is_some_and(|waiting| waiting.kind == WaitKind::Signal)
        })
        .await;
        if killed == Killed::Sender {
            let sender = start(place, id.as_str(), failpoint);
            sender.kill_at(&place.barrier(), failpoint).await;
        }
        // Sent again after a crash: the first one that was stored counts.
        let sent = client.send_signal(&id, "go", "yes").await.unwrap();
        if killed != Killed::Sender {
            assert_eq!(sent, SignalOutcome::Accepted, "{failpoint}");
        }
    }

    until("the run ends", async || {
        client.get_status(&id).await.unwrap().is_terminal()
    })
    .await;
    assert_eq!(
        client.get_result(&id).await.unwrap().as_deref(),
        Some("\"yes\""),
        "{failpoint}"
    );
    let log = std::fs::read_to_string(place.dir.join("effects.log")).unwrap();
    let lines: Vec<Vec<&str>> = log.lines().map(|line| line.split(' ').collect()).collect();
    let effects: Vec<(&str, &str)> = lines.iter().map(|line| (line[0], line[1])).collect();
    let [start, middle, end] = [1, 3, 5].map(|place| format!("{id}:step:{place}"));
    assert_eq!(
        effects,
        [("start", &*start), ("middle", &*middle), ("end", &*end)],
        "{failpoint}"
    );
    let at = |line: usize| lines[line][2].parse::<i64>().unwrap();
    assert!(
        at(1) - at(0) >= NAP.as_millis() as i64,
        "{failpoint}: short"
    );
}

async fn kill_at_every_boundary(
    backend: &str,
    server: Option<&str>,
    kills: &[(&'static str, Killed)],
) {
    at_once(kills.iter().copied(), |(failpoint, killed)| {
        let place = Place::new(backend, server);
        async move { kill_at(&place, failpoint, killed).await }
    })
    .await;
}

#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_waits_survive_kill_at_every_boundary() {
    kill_at_every_boundary("sqlite", None, &KILLS).await;
}

#[cfg(feature = "postgres-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_POSTGRES_DSN (disposable database)"]
async fn postgres_waits_survive_kill_at_every_boundary() {
    let server = server("RUSTVELLO_POSTGRES_DSN");
    kill_at_every_boundary("postgres", Some(&server), &KILLS).await;
}

/// Fails if the parts of a suspension or of a signal are committed one by one
/// (a sleep without its entry, a signal nobody is woken for), or if the
/// transaction of the killed process blocks the run for longer than the test.
#[cfg(feature = "mongodb-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set)"]
async fn mongodb_waits_survive_kill_at_every_boundary() {
    let server = server("RUSTVELLO_MONGODB_URI");
    kill_at_every_boundary("mongodb", Some(&server), &KILLS).await;
}

/// Fails if a suspension, a signal or a claim is more than one script.
#[cfg(feature = "redis-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_REDIS_URI (disposable server)"]
async fn redis_waits_survive_kill_at_every_boundary() {
    let server = server("RUSTVELLO_REDIS_URI");
    kill_at_every_boundary("redis", Some(&server), &REDIS_KILLS).await;
}

/// Fails if the sleep or the signal depends on the worker that began to wait.
#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_waits_survive_kill_between_any_two_changes() {
    let keeper = Keeper::start().await;
    kill_at_every_boundary("celler", Some(&keeper.address), &CELLER_KILLS).await;
    keeper.stop().await;
}

/// Child process body; a no-op unless spawned by the tests above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_kill_child() {
    let Some(place) = Place::told() else {
        return;
    };
    let app = app(&place).await;
    let role = role();
    if role != "work" {
        let id = InvocationId::from_string(role);
        app.send_signal(&id, "go", "yes").await.unwrap();
        return;
    }
    let runner = app.into_runner().with_num_workers(1).with_idle_sleep(20);
    runner.run().await.unwrap();
}
