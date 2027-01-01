//! A join survives the death of the process that finished its last member.
//!
//! The worker that runs the last member is killed (SIGKILL) at each boundary
//! between the member's final status and the join's completion. A fresh
//! process then runs the maintenance sweep twice. The only accepted outcome
//! is exactly one callback, under the id derived from the join, with the
//! members' results in member order: never zero, never two.
//!
//! A second table kills the worker while it fails a join: the callback and
//! the steps after it must end FAILED (never run) and a join waiting on
//! them must fail too.
//!
//! A third table kills the process that cancels a step before it started: the
//! step must never run, and end CANCELLED once the runs before it have ended.
//!
//! SQLite and Celler run in `make test-fault`. Celler does each change in its keeper, so
//! its workers are killed between two changes; a crash inside one is in the tests of
//! `rustvello-celler`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use rustvello::prelude::*;
use rustvello_test_suite::whole::{WholeControl, WholeState};

use crate::common::{at_once, child, role, Place};
#[cfg(feature = "celler-fault-injection")]
use crate::keeper::Keeper;

fn task(name: &str) -> TaskId {
    TaskId::new("joinkill", name)
}

async fn app(place: &Place) -> RustvelloApp {
    let mut app = place.builder().build().await.unwrap();
    // Without it the test would prove the wrong thing.
    app.require_crash_consistent_publication().unwrap();
    // Claims of a killed process go stale after one second.
    app.config.runner_dead_after_seconds = 1;
    let fetch_price: rustvello_core::task::TaskFn = Arc::new(|args_json: String| {
        let args: BTreeMap<String, String> = serde_json::from_str(&args_json).unwrap();
        Ok(args["price"].clone())
    });
    app.register_task(task("fetch_price"), TaskConfig::default(), fetch_price)
        .unwrap();
    app.register_task(
        task("total"),
        TaskConfig::default(),
        Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
    app.register_task(
        task("broken"),
        TaskConfig::default(),
        Arc::new(|_| {
            Err(RustvelloError::TaskExecution {
                error_type: "PriceUnavailable".into(),
                message: "no price".into(),
                traceback: None,
                error_types: Vec::new(),
            })
        }),
    )
    .unwrap();
    app
}

fn price(value: &str) -> SerializedArguments {
    let mut args = SerializedArguments::new();
    args.insert("price", value);
    args
}

/// Do one thing in a process of its own; for what, see `join_child`.
async fn run(place: &Place, role: &str) {
    place.start(child!(join_child), role, "").finish().await;
}

/// Kill a process of this role when it is at `point`.
async fn kill_at(place: &Place, role: &str, point: &str) {
    place.kill_at(child!(join_child), role, point).await;
}

/// A dead process may have claimed the join. Another one can claim it a second later,
/// see `app`; then the sweep of a new process finds it, and a second one nothing to do.
async fn sweep(place: &Place) {
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    run(place, "sweep").await;
    run(place, "sweep").await;
}

/// Child process body; a no-op unless spawned by the tests below.
#[test]
fn join_child() {
    let Some(place) = Place::told() else {
        return;
    };
    let dir = &*place.dir;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            match &*role() {
                // First member finishes before the join exists; the second
                // stays queued for the worker that is killed.
                "seed" => {
                    let client = app(&place).await;
                    let first = client
                        .submit(&task("fetch_price"), price("1"))
                        .await
                        .unwrap();
                    let worker = app(&place).await.into_runner();
                    assert!(worker.run_one().await.unwrap());
                    assert_eq!(
                        client.get_status(&first).await.unwrap(),
                        InvocationStatus::Success
                    );
                    let second = client
                        .submit(&task("fetch_price"), price("2"))
                        .await
                        .unwrap();
                    let handle = client
                        .when_all([first, second])
                        .then(&task("total"))
                        .into_arg("results")
                        .submit()
                        .await
                        .unwrap();
                    write_id(dir, "step", handle.invocation_id());
                }
                // Two steps after a run that fails, and a join that waits on
                // the second.
                "fail_seed" => {
                    let client = app(&place).await;
                    let ok = client
                        .submit(&task("fetch_price"), price("1"))
                        .await
                        .unwrap();
                    let worker = app(&place).await.into_runner();
                    assert!(worker.run_one().await.unwrap());
                    let broken = client
                        .submit(&task("broken"), SerializedArguments::new())
                        .await
                        .unwrap();
                    let inner = client
                        .then(broken, &task("total"))
                        .into_arg("result")
                        .then(&task("total"))
                        .into_arg("result")
                        .submit()
                        .await
                        .unwrap();
                    let outer = client
                        .when_all([inner.invocation_id().clone(), ok])
                        .then(&task("total"))
                        .into_arg("results")
                        .submit()
                        .await
                        .unwrap();
                    write_id(dir, "inner", inner.invocation_id());
                    write_id(dir, "outer", outer.invocation_id());
                }
                "cancel_seed" => {
                    let client = app(&place).await;
                    let run = client
                        .submit(&task("fetch_price"), price("1"))
                        .await
                        .unwrap();
                    let step = client
                        .then(run, &task("total"))
                        .into_arg("result")
                        .submit()
                        .await
                        .unwrap();
                    write_id(dir, "step", step.invocation_id());
                }
                "cancel" => {
                    let step = read_id(dir, "step");
                    let _ = app(&place).await.cancel(&step).await.unwrap();
                }
                // Runs the last member and parks at the armed boundary.
                "work" => {
                    let worker = app(&place).await.into_runner();
                    worker.run_one().await.unwrap();
                }
                "sweep" => {
                    app(&place).await.sweep_joins().await.unwrap();
                }
                other => panic!("unknown role {other}"),
            }
        });
}

fn write_id(dir: &Path, name: &str, id: &InvocationId) {
    std::fs::write(dir.join(name), id.as_str()).unwrap();
}

fn read_id(dir: &Path, name: &str) -> InvocationId {
    InvocationId::from_string(std::fs::read_to_string(dir.join(name)).unwrap())
}

/// The join that starts this step.
async fn join_of(app: &RustvelloApp, step: &InvocationId) -> JoinRecord {
    let state = app.state_backend();
    let joins = state
        .get_member_joins(&JoinRecord::step_key(step))
        .await
        .unwrap();
    state.get_join(&joins[0]).await.unwrap().unwrap()
}

async fn assert_exactly_one_callback(place: &Place, point: &str) {
    let application = app(place).await;
    let callback = read_id(&place.dir, "step");

    let callbacks = application
        .orchestrator()
        .get_existing_invocations(&task("total"), None, ALL_STATUSES)
        .await
        .unwrap();
    assert_eq!(
        callbacks,
        vec![callback.clone()],
        "{point}: exactly one callback, under the derived id"
    );
    let history = application
        .state_backend()
        .get_history(&callback)
        .await
        .unwrap();
    assert_eq!(
        history
            .iter()
            .filter(|h| h.status_record.status == InvocationStatus::Registered)
            .count(),
        1,
        "{point}: one registration"
    );
    let invocation = application
        .state_backend()
        .get_invocation(&callback)
        .await
        .unwrap();
    let call = application
        .state_backend()
        .get_call(&invocation.call_id)
        .await
        .unwrap();
    assert_eq!(
        call.serialized_arguments
            .0
            .get("results")
            .and_then(|p| p.as_inline()),
        Some("[1,2]"),
        "{point}: results in member order"
    );
    let join = join_of(&application, &callback).await;
    assert_eq!(join.state, JoinState::Completed, "{point}: join completed");
}

/// Boundaries in commit order: before the join update, before the claim,
/// after the claim, inside the callback's publication transaction, and
/// after the callback was published but before the join was marked done.
#[cfg(feature = "sqlite-fault-injection")]
const KILL_POINTS: &[&str] = &[
    "join.member_final",
    "join.complete.before_claim",
    "join.complete.claimed",
    "submit.before_commit",
    "submit.after_commit",
    "join.complete.submitted",
];

#[cfg(feature = "celler-fault-injection")]
const CELLER_KILL_POINTS: &[&str] = &[
    "join.member_final",
    "join.complete.before_claim",
    "join.complete.claimed",
    "join.complete.submitted",
];

async fn callback_survives_kills(backend: &str, server: Option<&str>, points: &[&'static str]) {
    at_once(points.iter().copied(), |point| {
        let place = Place::new(backend, server);
        async move {
            run(&place, "seed").await;
            kill_at(&place, "work", point).await;
            sweep(&place).await;
            assert_exactly_one_callback(&place, point).await;
        }
    })
    .await;
}

/// Without a kill the workers do it all, and no sweep has to.
async fn joins_need_no_sweep(backend: &str, server: Option<&str>) {
    let place = Place::new(backend, server);
    run(&place, "seed").await;
    run(&place, "work").await;
    assert_exactly_one_callback(&place, "no fault").await;

    let place = Place::new(backend, server);
    run(&place, "fail_seed").await;
    run(&place, "work").await;
    assert_steps_failed_once(&place, "no fault").await;
}

async fn assert_steps_failed_once(place: &Place, point: &str) {
    let application = app(place).await;
    let second = read_id(&place.dir, "inner");
    let outer = read_id(&place.dir, "outer");
    let inner_join = join_of(&application, &second).await;
    let outer_join = join_of(&application, &outer).await;
    let mut expected = vec![
        inner_join.steps()[0].0.to_string(),
        second.to_string(),
        outer.to_string(),
    ];
    expected.sort();
    let mut stored: Vec<String> = application
        .orchestrator()
        .get_existing_invocations(&task("total"), None, ALL_STATUSES)
        .await
        .unwrap()
        .iter()
        .map(ToString::to_string)
        .collect();
    stored.sort();
    assert_eq!(
        stored, expected,
        "{point}: one record per step, derived ids"
    );
    for step in &expected {
        let step = InvocationId::from_string(step.clone());
        assert_eq!(
            application.get_status(&step).await.unwrap(),
            InvocationStatus::Failed,
            "{point}: {step} failed"
        );
        let error = application
            .state_backend()
            .get_error(&step)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(error.error_type, "EarlierRunFailed", "{point}");
        let history = application
            .state_backend()
            .get_history(&step)
            .await
            .unwrap();
        let count = |status| {
            history
                .iter()
                .filter(|h| h.status_record.status == status)
                .count()
        };
        assert_eq!(
            count(InvocationStatus::Registered),
            1,
            "{point}: one registration"
        );
        assert_eq!(count(InvocationStatus::Running), 0, "{point}: never ran");
        assert_eq!(count(InvocationStatus::Failed), 1, "{point}: failed once");
    }
    assert_eq!(inner_join.state, JoinState::Failed, "{point}");
    assert_eq!(outer_join.state, JoinState::Failed, "{point}");
    assert_eq!(outer_join.failed_member, Some(second), "{point}");
}

/// Boundaries while a join fails: before the join update, before and after
/// the claim, after the first step was registered but before it is FAILED,
/// inside that walk (the status transactions), and after every step failed but
/// before the join was marked failed.
#[cfg(feature = "sqlite-fault-injection")]
const FAIL_KILL_POINTS: &[&str] = &[
    "join.member_final",
    "join.complete.before_claim",
    "join.complete.claimed",
    "join.step.registered",
    "status.PENDING_RECOVERY.after_commit",
    "status.FAILED.before_commit",
    "join.complete.steps_failed",
];

#[cfg(feature = "celler-fault-injection")]
const CELLER_FAIL_KILL_POINTS: &[&str] = &[
    "join.member_final",
    "join.complete.before_claim",
    "join.complete.claimed",
    "join.step.registered",
    "join.complete.steps_failed",
];

async fn failed_steps_survive_kills(backend: &str, server: Option<&str>, points: &[&'static str]) {
    at_once(points.iter().copied(), |point| {
        let place = Place::new(backend, server);
        async move {
            run(&place, "fail_seed").await;
            kill_at(&place, "work", point).await;
            sweep(&place).await;
            assert_steps_failed_once(&place, point).await;
        }
    })
    .await;
}

/// Boundaries while a step is cancelled before it started: before and after
/// the step is marked in its join, and after it was registered but before it is
/// CANCELLED. Then the point at which the completion could still start it.
#[cfg(feature = "sqlite-fault-injection")]
const CANCEL_KILL_POINTS: &[&str] = &[
    "join.step.cancelled",
    "join.step.registered",
    "status.CANCELLED.before_commit",
];

#[cfg(feature = "celler-fault-injection")]
const CELLER_CANCEL_KILL_POINTS: &[&str] = &["join.step.cancelled", "join.step.registered"];

async fn cancelled_step_never_runs(backend: &str, server: Option<&str>, points: &[&'static str]) {
    at_once(points.iter().copied(), |point| {
        let place = Place::new(backend, server);
        async move {
            run(&place, "cancel_seed").await;
            kill_at(&place, "cancel", point).await;
            // The run before the step ends; its worker completes the join.
            run(&place, "work").await;
            assert_step_cancelled(&place, point).await;
        }
    })
    .await;
}

/// The canceller dies, and then the worker that completes the join too.
async fn cancelled_step_survives_two_kills(backend: &str, server: Option<&str>) {
    let points = ["join.complete.claimed", "join.member_final"];
    at_once(points, |point| {
        let place = Place::new(backend, server);
        async move {
            run(&place, "cancel_seed").await;
            kill_at(&place, "cancel", "join.step.cancelled").await;
            kill_at(&place, "work", point).await;
            sweep(&place).await;
            assert_step_cancelled(&place, point).await;
        }
    })
    .await;
}

async fn assert_step_cancelled(place: &Place, point: &str) {
    let application = app(place).await;
    let step = read_id(&place.dir, "step");
    assert_eq!(
        application.get_status(&step).await.unwrap(),
        InvocationStatus::Cancelled,
        "{point}"
    );
    let history: Vec<InvocationStatus> = application
        .state_backend()
        .get_history(&step)
        .await
        .unwrap()
        .iter()
        .map(|h| h.status_record.status)
        .collect();
    assert_eq!(
        history,
        [InvocationStatus::Registered, InvocationStatus::Cancelled],
        "{point}: never ran"
    );
    let join = join_of(&application, &step).await;
    assert!(!join.state.is_open(), "{point}: nothing left open");
    assert!(
        !application.into_runner().run_one().await.unwrap(),
        "{point}: nothing left to run"
    );
}

#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_join_callback_survives_worker_kill_and_is_submitted_once() {
    callback_survives_kills("sqlite", None, KILL_POINTS).await;
}

#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_joins_without_faults_need_no_sweep() {
    joins_need_no_sweep("sqlite", None).await;
}

#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_failed_join_steps_survive_worker_kill() {
    failed_steps_survive_kills("sqlite", None, FAIL_KILL_POINTS).await;
}

#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_cancelled_step_never_runs_when_the_canceller_dies() {
    cancelled_step_never_runs("sqlite", None, CANCEL_KILL_POINTS).await;
}

#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_cancelled_step_survives_the_death_of_the_completing_worker() {
    cancelled_step_survives_two_kills("sqlite", None).await;
}

/// Fails if a callback is lost, or submitted twice, between two changes of the store.
#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_join_callback_survives_worker_kill_and_is_submitted_once() {
    let keeper = Keeper::start().await;
    callback_survives_kills("celler", Some(&keeper.address), CELLER_KILL_POINTS).await;
    keeper.stop().await;
}

#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_joins_without_faults_need_no_sweep() {
    let keeper = Keeper::start().await;
    joins_need_no_sweep("celler", Some(&keeper.address)).await;
    keeper.stop().await;
}

/// Fails if a step after a failed run is left open, or runs.
#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_failed_join_steps_survive_worker_kill() {
    let keeper = Keeper::start().await;
    failed_steps_survive_kills("celler", Some(&keeper.address), CELLER_FAIL_KILL_POINTS).await;
    keeper.stop().await;
}

/// Fails if a step that was cancelled can still start.
#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_cancelled_step_never_runs_when_the_canceller_dies() {
    let keeper = Keeper::start().await;
    cancelled_step_never_runs("celler", Some(&keeper.address), CELLER_CANCEL_KILL_POINTS).await;
    keeper.stop().await;
}

#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_cancelled_step_survives_the_death_of_the_completing_worker() {
    let keeper = Keeper::start().await;
    cancelled_step_survives_two_kills("celler", Some(&keeper.address)).await;
    keeper.stop().await;
}
