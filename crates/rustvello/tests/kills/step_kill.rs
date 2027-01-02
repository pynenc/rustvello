//! Kill test for saved steps.
//!
//! A workflow charges, ships (a child task) and notifies, each as a step. Its
//! worker is killed (SIGKILL) at every boundary of a step: before the function
//! runs, after its effect and before the save, after the save, and between
//! saving a child's id and submitting the child. A fresh worker finishes the
//! workflow. Whatever the boundary:
//!
//! - a saved step never runs again, so each effect happens once;
//! - the one exception is a step killed after its effect and before its save:
//!   it runs twice, both times with the same key;
//! - there is one child task. Its body follows the rule of every task: killed
//!   while it runs, it runs again, under the same invocation id.
//!
//! The same holds when the app moves to another store in between: the runs of the killed
//! worker are imported into Celler, and a worker finishes the workflow there.
//!
//! SQLite and Celler run in `make test-fault`. PostgreSQL runs in
//! `make test-fault-postgres`, with `RUSTVELLO_POSTGRES_DSN` set to a
//! disposable database. MongoDB runs in `make test-fault-mongo`, on a replica set.
//! Redis runs with `RUSTVELLO_REDIS_URI` set to a disposable server.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_test_suite::whole::{WholeControl, WholeState};

#[cfg(any(feature = "postgres", feature = "mongodb", feature = "redis"))]
use crate::common::server;
use crate::common::{append, at_once, child, comes, dir, Place, Process};
#[cfg(feature = "celler")]
use crate::keeper::{Keeper, STORE};

/// Where the worker dies, and the step that then runs twice.
const KILLS: [(&str, Option<&str>); 8] = [
    ("step.charge.before_run", None),
    ("step.charge.before_save", Some("charge")),
    ("step.charge.after_save", None),
    ("step.ship.child_saved", None),
    // After the child was submitted, before anything else.
    ("step.notify.before_run", None),
    ("step.notify.before_save", Some("notify")),
    ("step.notify.after_save", None),
    // No kill: the plain run, as a control.
    ("none", None),
];

static APP: OnceLock<Arc<RustvelloApp>> = OnceLock::new();

/// One durable line per effect: `<what> <key>`.
fn effect(what: &str, key: &str) {
    append(&dir().join("effects.log"), &format!("{what} {key}"));
}

#[rustvello::task]
fn ship(order: String) -> String {
    let id = get_invocation_context().unwrap().invocation_id;
    effect("ship", id.as_str());
    format!("parcel {order}")
}

#[rustvello::workflow]
async fn place_order(order: String) -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let payment = root
        .step_with_input_async("charge", &order, |step| {
            effect("charge", &step.key());
            async { Ok("paid".to_owned()) }
        })
        .await?;
    let params = ShipParams {
        order: order.clone(),
    };
    let app = APP.get().expect("app");
    let parcel = app
        .submit_step(&root, "ship", &ShipTask::new(), params)
        .await?;
    let notice = root
        .step_async("notify", |step| {
            effect("notify", &step.key());
            async { Ok("told".to_owned()) }
        })
        .await?;
    let parcel = parcel.wait(Duration::from_millis(20)).await?;
    Ok(format!("{payment}, {parcel}, {notice}"))
}

async fn app(place: &Place) -> RustvelloApp {
    let builder = place
        .builder()
        // How long a child that the killed worker had claimed, but not started,
        // waits before another worker may take it.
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
    place.start(child!(step_kill_child), "work", failpoint)
}

async fn kill_at(place: &Place, failpoint: &str, runs_twice: Option<&str>) {
    let client = app(place).await;
    let params = PlaceOrderParams { order: "A1".into() };
    let handle = client
        .submit_call(&PlaceOrderTask::new(), params)
        .await
        .unwrap();
    let id = handle.invocation_id().clone();

    if failpoint != "none" {
        let first = worker(place, failpoint);
        first.kill_at(&place.barrier(), failpoint).await;
        assert_eq!(
            client.get_status(&id).await.unwrap(),
            InvocationStatus::Running
        );
    }
    finishes(place, &client, &id, failpoint, runs_twice).await;
}

/// A fresh worker ends the workflow in this place, and each effect was there once.
async fn finishes(
    place: &Place,
    client: &RustvelloApp,
    id: &InvocationId,
    failpoint: &str,
    runs_twice: Option<&str>,
) {
    let _worker = worker(place, "");
    if !comes(async || client.get_status(id).await.unwrap().is_terminal()).await {
        let story = describe(place, client).await;
        panic!("{failpoint}: not finished\n{story}");
    }
    assert_eq!(
        client.get_result(id).await.unwrap().as_deref(),
        Some("\"paid, parcel A1, told\""),
        "{failpoint}"
    );

    let log = std::fs::read_to_string(place.dir.join("effects.log")).unwrap();
    let children = client
        .orchestrator()
        .get_invocations_by_task(Task::task_id(&ShipTask::new()))
        .await
        .unwrap();
    assert_eq!(children.len(), 1, "{failpoint}: one child");
    for (what, key) in [
        ("charge", format!("{id}:step:1")),
        ("ship", children[0].to_string()),
        ("notify", format!("{id}:step:3")),
    ] {
        let keys: Vec<&str> = log
            .lines()
            .filter_map(|line| line.strip_prefix(what)?.strip_prefix(' '))
            .collect();
        let mut times = if runs_twice == Some(what) { 2 } else { 1 };
        // The killed worker may have been running the child as well.
        if what == "ship" && failpoint.starts_with("step.notify") && keys.len() == 2 {
            times = 2;
        }
        assert_eq!(keys, vec![key.as_str(); times], "{failpoint}: {what}");
    }
}

/// Every invocation with its history, for a run that did not finish.
async fn describe(place: &Place, client: &RustvelloApp) -> String {
    let mut out = std::fs::read_to_string(place.dir.join("effects.log")).unwrap_or_default();
    for task in [
        Task::task_id(&PlaceOrderTask::new()),
        Task::task_id(&ShipTask::new()),
    ] {
        let ids = client.orchestrator().get_invocations_by_task(task).await;
        for id in ids.unwrap() {
            out.push_str(&format!("{task} {id}\n"));
            for entry in client.state_backend().get_history(&id).await.unwrap() {
                let record = entry.status_record;
                out.push_str(&format!("  {} {}\n", record.timestamp, record.status));
            }
        }
    }
    out
}

/// The worker dies, and the app goes on with a new store that has its runs.
#[cfg(feature = "celler")]
async fn kill_and_move(old: &Place, failpoint: &str) {
    use rustvello::celler::tools::import::{import, ImportOptions, Source};

    let client = app(old).await;
    let params = || PlaceOrderParams { order: "A1".into() };
    let task = PlaceOrderTask::new();
    let key = "order-A1";
    let handle = client.submit_call_with_key(key, &task, params(), None);
    let id = handle.await.unwrap().invocation_id().clone();
    let first = worker(old, failpoint);
    first.kill_at(&old.barrier(), failpoint).await;

    let folder = tempfile::tempdir().unwrap();
    let (broker, states) = (client.broker(), client.state_backend());
    let (control, payloads) = (client.orchestrator(), client.payloads().store());
    let source = Source {
        states: &*states,
        control: &*control,
        payloads: &**payloads,
        triggers: &**client.trigger_manager().unwrap().store(),
        broker: &*broker,
    };
    let options = ImportOptions {
        restart_running: true,
        ..ImportOptions::default()
    };
    let store = folder.path().join(STORE);
    let done = import(source, &old.app_id, &store, options, &|_, _| {}).await;
    let done = done.unwrap();
    assert!(done.again >= 1, "{failpoint}: {done:?}");
    assert_eq!(done.no_priority, done.again, "{failpoint}: {done:?}");

    let keeper = Keeper::start_in(folder).await;
    let mut new = Place::new("celler", Some(&keeper.address));
    new.app_id.clone_from(&old.app_id);
    std::fs::copy(old.dir.join("effects.log"), new.dir.join("effects.log")).unwrap();
    let client = app(&new).await;
    // The client does not know of the move, and sends its order again.
    let again = client.submit_call_with_key(key, &task, params(), None);
    assert_eq!(again.await.unwrap().invocation_id(), &id, "{failpoint}");
    finishes(&new, &client, &id, failpoint, None).await;
    keeper.stop().await;
}

/// The child is noted and not submitted, or submitted and perhaps running already.
#[cfg(feature = "celler")]
async fn kill_and_move_at_each(backend: &str, server: Option<&str>) {
    at_once(
        ["step.ship.child_saved", "step.notify.before_run"],
        |failpoint| {
            let place = Place::new(backend, server);
            async move { kill_and_move(&place, failpoint).await }
        },
    )
    .await;
}

async fn kill_at_every_boundary(backend: &str, server: Option<&str>) {
    at_once(KILLS, |(failpoint, runs_twice)| {
        let place = Place::new(backend, server);
        async move { kill_at(&place, failpoint, runs_twice).await }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_saved_steps_survive_kill_at_every_boundary() {
    kill_at_every_boundary("sqlite", None).await;
}

#[cfg(feature = "celler")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_workflow_goes_on_after_a_move_to_celler() {
    kill_and_move_at_each("sqlite", None).await;
}

#[cfg(all(feature = "celler", feature = "postgres"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_POSTGRES_DSN (disposable database)"]
async fn postgres_workflow_goes_on_after_a_move_to_celler() {
    let server = server("RUSTVELLO_POSTGRES_DSN");
    kill_and_move_at_each("postgres", Some(&server)).await;
}

#[cfg(all(feature = "celler", feature = "mongodb"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set)"]
async fn mongodb_workflow_goes_on_after_a_move_to_celler() {
    let server = server("RUSTVELLO_MONGODB_URI");
    kill_and_move_at_each("mongodb", Some(&server)).await;
}

#[cfg(all(feature = "celler", feature = "redis"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_REDIS_URI (disposable server)"]
async fn redis_workflow_goes_on_after_a_move_to_celler() {
    let server = server("RUSTVELLO_REDIS_URI");
    kill_and_move_at_each("redis", Some(&server)).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_POSTGRES_DSN (disposable database)"]
async fn postgres_saved_steps_survive_kill_at_every_boundary() {
    let server = server("RUSTVELLO_POSTGRES_DSN");
    kill_at_every_boundary("postgres", Some(&server)).await;
}

/// Fails if a step is saved outside the check of its attempt, or if saving a
/// child's id and submitting the child can create two children.
#[cfg(feature = "mongodb")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set)"]
async fn mongodb_saved_steps_survive_kill_at_every_boundary() {
    let server = server("RUSTVELLO_MONGODB_URI");
    kill_at_every_boundary("mongodb", Some(&server)).await;
}

/// Fails if a step is saved outside the check of its attempt, or if saving a
/// child's id and submitting the child can create two children.
#[cfg(feature = "redis")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs RUSTVELLO_REDIS_URI (disposable server)"]
async fn redis_saved_steps_survive_kill_at_every_boundary() {
    let server = server("RUSTVELLO_REDIS_URI");
    kill_at_every_boundary("redis", Some(&server)).await;
}

/// Fails if a step is saved outside the check of its attempt, or if saving a
/// child's id and submitting the child can create two children.
#[cfg(feature = "celler")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_saved_steps_survive_kill_at_every_boundary() {
    let keeper = Keeper::start().await;
    kill_at_every_boundary("celler", Some(&keeper.address)).await;
    keeper.stop().await;
}

/// Child worker process body; a no-op unless spawned by the tests above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn step_kill_child() {
    let Some(place) = Place::told() else {
        return;
    };
    assert!(APP.set(Arc::new(app(&place).await)).is_ok());
    let runner = app(&place).await.into_runner();
    let runner = runner.with_num_workers(2).with_idle_sleep(20);
    runner.run().await.unwrap();
}
