//! M1.1: a trigger firing survives OS process death at every boundary between
//! claim, condition clear, invocation publication and run completion.
//!
//! Each case kills a child process parked on a fault-injection barrier, then
//! lets fresh processes recover. The only accepted outcome is exactly one
//! logical invocation per firing: never zero (a lost firing), never two.
//!
//! SQLite and Celler run in `make test-fault`. PostgreSQL runs with
//! `--features postgres-fault-injection` and `RUSTVELLO_POSTGRES_DSN` set to an
//! isolated database (the cases are `#[ignore]`d without it). MongoDB runs with
//! `--features mongodb-fault-injection` and `RUSTVELLO_MONGODB_URI` set to an
//! isolated replica set. Celler does each change in its keeper, so only the points
//! between two changes are here; a crash inside one is in the tests of
//! `rustvello-celler`.

use rustvello::prelude::*;
use rustvello_core::trigger::trigger_run_invocation_id;
use rustvello_test_suite::whole::{WholeControl, WholeState, WholeTriggers};

#[cfg(any(
    feature = "postgres-fault-injection",
    feature = "mongodb-fault-injection"
))]
use crate::common::server;
use crate::common::{at_once, child, role, Place, Process};
#[cfg(feature = "celler-fault-injection")]
use crate::keeper::Keeper;

const EVENT: &str = "trgcrash_ready";

/// Do one thing in a process of its own; for what, see `trigger_child`.
async fn run(place: &Place, role: &str) {
    start(place, role).finish().await;
}

fn start(place: &Place, role: &str) -> Process {
    place.start(child!(trigger_child), role, "")
}

/// Kill a process of this role when it is at `point`.
async fn kill_at(place: &Place, role: &str, point: &str) {
    place.kill_at(child!(trigger_child), role, point).await;
}

fn target() -> TaskId {
    TaskId::new("trgcrash", "target")
}

/// The task whose runs fire the target in the report cases.
fn source() -> TaskId {
    TaskId::new("trgcrash", "source")
}

fn runner() -> RunnerId {
    RunnerId::from_string("trgcrash-atomic-service")
}

async fn runs_of(application: &RustvelloApp, task: &TaskId) -> Vec<InvocationId> {
    application
        .orchestrator()
        .get_existing_invocations(task, None, ALL_STATUSES)
        .await
        .unwrap()
}

/// Every note is old enough for a sweep at this time.
fn soon() -> chrono::DateTime<chrono::Utc> {
    chrono::Utc::now() + chrono::Duration::seconds(60)
}

async fn app(place: &Place) -> RustvelloApp {
    let mut app = place.builder().build().await.unwrap();
    // A replica set taken for a standalone server would prove nothing.
    app.require_crash_consistent_publication().unwrap();
    let mut config = TaskConfig::default();
    config.queue = "critical".into();
    config.priority = 3.0;
    app.register_task(target(), config, std::sync::Arc::new(|_| Ok("null".into())))
        .unwrap();
    app.register_task(
        source(),
        TaskConfig::default(),
        std::sync::Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
    app
}

/// One trigger per kind of report, and one run of the source task, taken.
async fn seed_source(application: &RustvelloApp) {
    let store = application.trigger_manager().unwrap().store();
    let status = |status| TriggerBuilder::new().on_status(&source(), &[status]);
    for trigger in [
        status(InvocationStatus::Running),
        status(InvocationStatus::Success),
        status(InvocationStatus::Failed),
        TriggerBuilder::new().on_result(&source()),
        TriggerBuilder::new().on_exception(&source(), &[]),
    ] {
        trigger
            .with_static_args(serde_json::json!({"batch": 7}))
            .build_and_register(&target(), store)
            .await
            .unwrap();
    }
    let id = application
        .submit(&source(), SerializedArguments::new())
        .await
        .unwrap();
    let taken = application
        .get_invocations_to_run(1, &runner())
        .await
        .unwrap();
    assert_eq!(taken, vec![id]);
}

#[test]
fn trigger_child() {
    let Some(place) = Place::told() else {
        return;
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let application = app(&place).await;
            let manager = application.trigger_manager().unwrap().clone();
            match &*role() {
                "seed" => {
                    TriggerBuilder::new()
                        .on_event(EVENT)
                        .with_static_args(serde_json::json!({"batch": 7}))
                        .build_and_register(&target(), manager.store())
                        .await
                        .unwrap();
                    manager
                        .emit_event(EVENT, serde_json::json!({"batch": 7}))
                        .await
                        .unwrap();
                }
                "fire" => {
                    application.trigger_loop_iteration(&runner()).await.unwrap();
                }
                // Its failpoint fails, and nothing else.
                "fail_to_fire" => {
                    let result = application.trigger_loop_iteration(&runner()).await;
                    let error = result.unwrap_err().to_string();
                    assert!(
                        error.contains("injected"),
                        "failed for another reason: {error}"
                    );
                }
                // A schedule whose only slot of the day is now.
                "seed_cron" => {
                    let now = chrono::Utc::now().format("%-S %-M %-H * * *").to_string();
                    TriggerBuilder::new()
                        .on_cron(&now)
                        .unwrap()
                        .with_static_args(serde_json::json!({"batch": 7}))
                        .build_and_register(&target(), manager.store())
                        .await
                        .unwrap();
                }
                "seed_source" => seed_source(&application).await,
                "start" => {
                    let id = &runs_of(&application, &source()).await[0];
                    application
                        .set_invocation_status(id, InvocationStatus::Running, &runner())
                        .await
                        .unwrap();
                }
                "succeed" => {
                    let id = &runs_of(&application, &source()).await[0];
                    application
                        .set_invocation_result(id, "1", &runner())
                        .await
                        .unwrap();
                }
                "fail" => {
                    let id = &runs_of(&application, &source()).await[0];
                    application
                        .set_invocation_exception(id, "ValueError", "broken", &runner())
                        .await
                        .unwrap();
                }
                "sweep" => {
                    application
                        .sweep_trigger_reports_before(soon())
                        .await
                        .unwrap();
                }
                other => panic!("unknown role {other}"),
            }
        });
}

/// Every firing ends with exactly one logical invocation, linked from its run.
async fn assert_exactly_one_invocation(place: &Place, point: &str) {
    let application = app(place).await;
    let manager = application.trigger_manager().unwrap();
    let store = manager.store();

    let invocations = application
        .orchestrator()
        .get_existing_invocations(&target(), None, ALL_STATUSES)
        .await
        .unwrap();
    assert_eq!(
        invocations.len(),
        1,
        "{point}: expected exactly one triggered invocation, found {invocations:?}"
    );
    let invocation_id = &invocations[0];

    let runs = store.get_trigger_runs().await.unwrap();
    assert_eq!(runs.len(), 1, "{point}: one claimed run per firing");
    let run = &runs[0];
    assert_eq!(
        run.triggered_invocation_id.as_ref(),
        Some(invocation_id),
        "{point}: run completion links the published invocation"
    );
    assert_eq!(
        &trigger_run_invocation_id(&run.trigger_run_id),
        invocation_id,
        "{point}: invocation identity is derived from the run id"
    );
    assert!(
        store.get_pending_trigger_runs().await.unwrap().is_empty(),
        "{point}: no run left in the outbox"
    );
    assert!(
        store.get_valid_conditions().await.unwrap().is_empty(),
        "{point}: consumed conditions are cleared"
    );

    let history = application
        .state_backend()
        .get_history(invocation_id)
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
    let call = application
        .state_backend()
        .get_call(
            &application
                .state_backend()
                .get_invocation(invocation_id)
                .await
                .unwrap()
                .call_id,
        )
        .await
        .unwrap();
    assert_eq!(
        call.serialized_arguments.inline("batch"),
        Some("7"),
        "{point}: trigger arguments survive recovery"
    );
    assert_eq!(
        application.broker().count_invocations(None).await.unwrap(),
        1,
        "{point}: exactly one queued delivery"
    );
}

/// Kill points in commit order: claim transaction, publication transaction,
/// run completion. Orchestrator points use the core failpoint family; the
/// others live inside the backend transaction.
#[cfg(any(
    feature = "sqlite-fault-injection",
    feature = "postgres-fault-injection",
    feature = "mongodb-fault-injection"
))]
const KILL_POINTS: &[&str] = &[
    "trigger.claim.before_commit",
    "trigger.claim.after_commit",
    "trigger.claimed",
    "submit.before_begin",
    "submit.queue",
    "submit.before_commit",
    "submit.after_commit",
    "trigger.published",
    "trigger.completed",
];

#[cfg(any(
    feature = "sqlite-fault-injection",
    feature = "postgres-fault-injection",
    feature = "mongodb-fault-injection"
))]
const RACE_POINTS: &[&str] = &[
    "trigger.claimed",
    "submit.after_commit",
    "trigger.published",
];

/// Those between two changes, for a store that makes each change in its own process.
#[cfg(feature = "celler-fault-injection")]
const CELLER_KILL_POINTS: &[&str] = &[
    "trigger.claim.before_commit",
    "trigger.claim.after_commit",
    "trigger.claimed",
    "trigger.published",
    "trigger.completed",
];

#[cfg(feature = "celler-fault-injection")]
const CELLER_RACE_POINTS: &[&str] = &["trigger.claimed", "trigger.published"];

async fn kill_at_every_boundary(backend: &str, server: Option<&str>, points: &[&'static str]) {
    at_once(points.iter().copied(), |point| {
        let place = Place::new(backend, server);
        async move {
            run(&place, "seed").await;
            kill_at(&place, "fire", point).await;
            // Recovery happens in fresh processes; a second pass must be a no-op.
            run(&place, "fire").await;
            run(&place, "fire").await;
            assert_exactly_one_invocation(&place, point).await;
        }
    })
    .await;
}

/// A process dies between the steps of a cron firing: the slot is recorded, then
/// marked. Marked first, a kill in between would lose the slot.
async fn cron_kill_at_every_boundary(backend: &str, server: Option<&str>) {
    let points = ["trigger.cron.recorded", "trigger.cron.marked"];
    at_once(points, |point| {
        let place = Place::new(backend, server);
        async move {
            run(&place, "seed_cron").await;
            kill_at(&place, "fire", point).await;
            run(&place, "fire").await;
            run(&place, "fire").await;
            assert_exactly_one_invocation(&place, point).await;
        }
    })
    .await;
}

/// A process dies between the steps of a status change that triggers watch.
async fn report_kill_at_every_boundary(backend: &str, server: Option<&str>) {
    let points = [
        "trigger.report.noted",
        "trigger.report.committed",
        "trigger.report.reported",
    ];
    // The change, and how many triggers have fired once it is done: one for the
    // start, and two for the end (its status, and its result or exception).
    let changes = [("start", 1), ("succeed", 3), ("fail", 3)];
    let cases = changes
        .into_iter()
        .flat_map(|(change, fired)| points.map(|point| (change, point, fired)));
    at_once(cases, |(change, point, fired)| {
        let place = Place::new(backend, server);
        async move {
            let case = format!("{} {change} {point}", place.backend);
            run(&place, "seed_source").await;
            if change != "start" {
                run(&place, "start").await;
            }
            kill_at(&place, change, point).await;

            // Fire what was recorded, repeat the report, and fire again.
            run(&place, "fire").await;
            run(&place, "sweep").await;
            run(&place, "fire").await;
            if point == "trigger.report.noted" {
                // The status was not written: nothing more has fired.
                let application = app(&place).await;
                let targets = runs_of(&application, &target()).await;
                assert_eq!(targets.len(), usize::from(change != "start"), "{case}");
                run(&place, change).await;
                run(&place, "fire").await;
                run(&place, "sweep").await;
                run(&place, "fire").await;
            }
            assert_fired(&place, fired, &case).await;
        }
    })
    .await;
}

/// Each trigger fired once, and nothing is left to do.
async fn assert_fired(place: &Place, fired: usize, case: &str) {
    let application = app(place).await;
    let store = application.trigger_manager().unwrap().store();
    let targets = runs_of(&application, &target()).await;
    assert_eq!(targets.len(), fired, "{case}: {targets:?}");
    let runs = store.get_trigger_runs().await.unwrap();
    assert_eq!(runs.len(), fired, "{case}");
    assert!(
        runs.iter().all(|run| run.triggered_invocation_id.is_some()),
        "{case}: every run is published"
    );
    assert!(
        store.get_valid_conditions().await.unwrap().is_empty(),
        "{case}: conditions left"
    );
    let notes = store.open_reports(soon(), 0, 10).await.unwrap();
    assert!(notes.is_empty(), "{case}: notes left: {notes:?}");
}

async fn write_failure_at_every_boundary(
    backend: &str,
    server: Option<&str>,
    points: &[&'static str],
) {
    at_once(points.iter().copied(), |point| {
        let place = Place::new(backend, server);
        async move {
            run(&place, "seed").await;
            place
                .start_with(child!(trigger_child), "fail_to_fire", point, "error")
                .finish()
                .await;
            run(&place, "fire").await;
            run(&place, "fire").await;
            assert_exactly_one_invocation(&place, point).await;
        }
    })
    .await;
}

async fn concurrent_recoverers_publish_once(
    backend: &str,
    server: Option<&str>,
    points: &[&'static str],
) {
    at_once(points.iter().copied(), |point| {
        let place = Place::new(backend, server);
        async move {
            run(&place, "seed").await;
            kill_at(&place, "fire", point).await;
            let racers = [(); 3].map(|()| start(&place, "fire"));
            for racer in racers {
                racer.finish().await;
            }
            assert_exactly_one_invocation(&place, point).await;
        }
    })
    .await;
}

#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test]
async fn sqlite_trigger_firing_survives_kill_at_every_boundary() {
    kill_at_every_boundary("sqlite", None, KILL_POINTS).await;
}

#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test]
async fn sqlite_trigger_firing_survives_write_failure_at_every_boundary() {
    write_failure_at_every_boundary("sqlite", None, KILL_POINTS).await;
}

/// Fails if a cron slot is marked before its condition is recorded.
#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test]
async fn sqlite_cron_slot_survives_kill_at_every_boundary() {
    cron_kill_at_every_boundary("sqlite", None).await;
}

/// Fails if a status is written before anybody else can know what it reports.
#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test]
async fn sqlite_status_report_survives_kill_at_every_boundary() {
    report_kill_at_every_boundary("sqlite", None).await;
}

#[cfg(feature = "sqlite-fault-injection")]
#[tokio::test]
async fn sqlite_concurrent_trigger_recoverers_publish_once() {
    concurrent_recoverers_publish_once("sqlite", None, RACE_POINTS).await;
}

#[cfg(feature = "postgres-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated PostgreSQL gate: set RUSTVELLO_POSTGRES_DSN"]
async fn postgres_trigger_firing_survives_kill_at_every_boundary() {
    let server = server("RUSTVELLO_POSTGRES_DSN");
    kill_at_every_boundary("postgres", Some(&server), KILL_POINTS).await;
}

#[cfg(feature = "postgres-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated PostgreSQL gate: set RUSTVELLO_POSTGRES_DSN"]
async fn postgres_trigger_firing_survives_write_failure_at_every_boundary() {
    let server = server("RUSTVELLO_POSTGRES_DSN");
    write_failure_at_every_boundary("postgres", Some(&server), KILL_POINTS).await;
}

#[cfg(feature = "postgres-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated PostgreSQL gate: set RUSTVELLO_POSTGRES_DSN"]
async fn postgres_concurrent_trigger_recoverers_publish_once() {
    let server = server("RUSTVELLO_POSTGRES_DSN");
    concurrent_recoverers_publish_once("postgres", Some(&server), RACE_POINTS).await;
}

/// Fails if a claimed run is committed apart from its record or from the
/// condition it consumes: the firing is then lost, or happens twice.
#[cfg(feature = "mongodb-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated MongoDB gate: set RUSTVELLO_MONGODB_URI"]
async fn mongodb_trigger_firing_survives_kill_at_every_boundary() {
    let server = server("RUSTVELLO_MONGODB_URI");
    kill_at_every_boundary("mongodb", Some(&server), KILL_POINTS).await;
}

/// Fails if an error inside a transaction still commits what came before it.
#[cfg(feature = "mongodb-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated MongoDB gate: set RUSTVELLO_MONGODB_URI"]
async fn mongodb_trigger_firing_survives_write_failure_at_every_boundary() {
    let server = server("RUSTVELLO_MONGODB_URI");
    write_failure_at_every_boundary("mongodb", Some(&server), KILL_POINTS).await;
}

/// Fails if three recoverers of one run can each publish it.
#[cfg(feature = "mongodb-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated MongoDB gate: set RUSTVELLO_MONGODB_URI"]
async fn mongodb_concurrent_trigger_recoverers_publish_once() {
    let server = server("RUSTVELLO_MONGODB_URI");
    concurrent_recoverers_publish_once("mongodb", Some(&server), RACE_POINTS).await;
}

#[cfg(feature = "postgres-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated PostgreSQL gate: set RUSTVELLO_POSTGRES_DSN"]
async fn postgres_cron_slot_survives_kill_at_every_boundary() {
    let server = server("RUSTVELLO_POSTGRES_DSN");
    cron_kill_at_every_boundary("postgres", Some(&server)).await;
}

#[cfg(feature = "postgres-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated PostgreSQL gate: set RUSTVELLO_POSTGRES_DSN"]
async fn postgres_status_report_survives_kill_at_every_boundary() {
    let server = server("RUSTVELLO_POSTGRES_DSN");
    report_kill_at_every_boundary("postgres", Some(&server)).await;
}

#[cfg(feature = "mongodb-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated MongoDB gate: set RUSTVELLO_MONGODB_URI"]
async fn mongodb_cron_slot_survives_kill_at_every_boundary() {
    let server = server("RUSTVELLO_MONGODB_URI");
    cron_kill_at_every_boundary("mongodb", Some(&server)).await;
}

#[cfg(feature = "mongodb-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated MongoDB gate: set RUSTVELLO_MONGODB_URI"]
async fn mongodb_status_report_survives_kill_at_every_boundary() {
    let server = server("RUSTVELLO_MONGODB_URI");
    report_kill_at_every_boundary("mongodb", Some(&server)).await;
}

/// Fails if a firing is lost, or happens twice, between two changes of the store.
#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_trigger_firing_survives_kill_between_any_two_changes() {
    let keeper = Keeper::start().await;
    kill_at_every_boundary("celler", Some(&keeper.address), CELLER_KILL_POINTS).await;
    keeper.stop().await;
}

/// Fails if the next iteration does not go on where one was cut short.
#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_trigger_firing_survives_failure_between_any_two_changes() {
    let keeper = Keeper::start().await;
    write_failure_at_every_boundary("celler", Some(&keeper.address), CELLER_KILL_POINTS).await;
    keeper.stop().await;
}

/// Fails if a cron slot is marked before its condition is recorded.
#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_cron_slot_survives_kill_at_every_boundary() {
    let keeper = Keeper::start().await;
    cron_kill_at_every_boundary("celler", Some(&keeper.address)).await;
    keeper.stop().await;
}

/// Fails if a status is written before anybody else can know what it reports.
#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_status_report_survives_kill_at_every_boundary() {
    let keeper = Keeper::start().await;
    report_kill_at_every_boundary("celler", Some(&keeper.address)).await;
    keeper.stop().await;
}

/// Fails if three recoverers of one run can each publish it.
#[cfg(feature = "celler-fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn celler_concurrent_trigger_recoverers_publish_once() {
    let keeper = Keeper::start().await;
    concurrent_recoverers_publish_once("celler", Some(&keeper.address), CELLER_RACE_POINTS).await;
    keeper.stop().await;
}
