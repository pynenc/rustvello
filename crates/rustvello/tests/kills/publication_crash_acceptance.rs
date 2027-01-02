//! LC-07-C: OS process death, never test-side database repair.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustvello::prelude::*;
use rustvello::sqlite::db::SqliteOptions;
use rustvello_core::context::with_invocation_context;
use rustvello_core::execution::get_execution_identity;
use rustvello_proto::invocation::TraceContextCarrier;
use rustvello_test_suite::whole::{WholeControl, WholeState};

use crate::common::{at_once, child, fault_at, told, Process, DEADLINE};

const ID: &str = "7eaec910-1234-4567-890a-123456789abc";

/// What a process is told, as variables of its environment.
const DIR: &str = "LC07C_DIR";
const ROLE: &str = "LC07C_ROLE";
const FAULT: &str = "LC07C_FAULT";

struct Fixture(tempfile::TempDir);
impl Fixture {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }
    fn path(&self) -> &Path {
        self.0.path()
    }
    /// Lets the attempts of the task behave as this file says; see `app`.
    fn mark(&self, name: &str) {
        std::fs::write(self.path().join(name), "").unwrap();
    }
    fn barrier(&self) -> PathBuf {
        self.path().join("barrier")
    }
    /// The file with which the role `pause` says that it runs the task.
    fn executing(&self) -> PathBuf {
        self.path().join("executing")
    }
    fn spawn_at(&self, role: &str, point: &str, fault: &str, barrier: &Path) -> Process {
        let mut command = child!(publication_child);
        command
            .env(DIR, self.path())
            .env(ROLE, role)
            .env(FAULT, fault);
        fault_at(&mut command, point, fault, barrier);
        Process::start(&mut command)
    }
    /// A process that no fault stops.
    fn spawn(&self, role: &str) -> Process {
        self.spawn_at(role, "", "", &self.barrier())
    }
    async fn run(&self, role: &str) {
        self.spawn(role).finish().await;
    }
    /// Kill a process of this role when it is at `point`.
    async fn kill_at(&self, role: &str, point: &str) {
        let barrier = self.barrier();
        let process = self.spawn_at(role, point, "pause", &barrier);
        process.kill_at(&barrier, point).await;
    }
}

fn carrier() -> TraceContextCarrier {
    TraceContextCarrier {
        traceparent: Some("00-11111111111111111111111111111111-2222222222222222-01".into()),
        tracestate: Some("example=qualified".into()),
    }
}
fn id() -> InvocationId {
    InvocationId::from_string(ID)
}
fn task() -> TaskId {
    TaskId::new("lc07c", "workflow")
}

/// A second run of the task, waiting for the place `id()` holds.
fn waiter_run_id() -> InvocationId {
    InvocationId::from_string("7eaec910-1234-4567-890a-123456789abe")
}

fn waiter_id() -> InvocationId {
    InvocationId::from_string("7eaec910-1234-4567-890a-123456789abd")
}

fn cleanup_cc_args() -> SerializedArguments {
    let mut args = SerializedArguments::new();
    args.insert("account", "\"lc07c\"");
    args
}

fn cleanup_cc_config() -> TaskConfig {
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);
    config
}

async fn app(dir: &Path, role: &str) -> RustvelloApp {
    let cleanup = dir.join("cleanup-effects").exists();
    let mut options = SqliteOptions::default();
    if role == "submit_busy" {
        // It asks while another process holds the lock, and must give up.
        options.busy_timeout = Duration::from_millis(300);
    }
    let broker = rustvello::sqlite::broker::SqliteBroker::new(Arc::new(
        rustvello::sqlite::db::Database::open(dir.join("runtime.db"), "publication").unwrap(),
    ))
    .with_reservation_lease(Duration::from_millis(100))
    .unwrap();
    let mut app = Rustvello::builder()
        .app_id("publication")
        .sqlite_with_options(
            dir.join("runtime.db").to_str().unwrap(),
            "publication",
            options,
        )
        .broker(Arc::new(broker))
        .heartbeat_interval(1)
        .runner_dead_after_seconds(3)
        .recovery_check_interval(1)
        .max_pending_seconds(1)
        .auto_final_invocation_purge_hours(if cleanup { 24.0 } else { 0.0 })
        .build()
        .await
        .unwrap();
    app.config.atomic_service_check_interval_minutes = 0.001;
    app.config.broker_queues = vec!["critical".into()];
    let dir = dir.to_path_buf();
    let pause = role == "pause";
    let mut config = TaskConfig::default();
    config.is_workflow_task = true;
    config.blocking = true;
    config.max_retries = 1;
    config.queue = "critical".into();
    config.priority = 7.0;
    if role == "park" {
        // Never admitted: the run is parked until a runner without the limit
        // (role "run") sweeps it back to its queue.
        config.concurrency_control = ConcurrencyControlType::Task;
        config.running_concurrency = Some(0);
        config.on_concurrency_limit = rustvello_proto::config::OnConcurrencyLimit::Wait;
    }
    // `limited`: its place is taken before the run is, so claim and start are two steps.
    let holding = matches!(role, "hold" | "run_both" | "limited");
    if holding {
        config.concurrency_control = ConcurrencyControlType::Task;
        config.running_concurrency = Some(1);
        config.on_concurrency_limit = rustvello_proto::config::OnConcurrencyLimit::Wait;
    }
    let waits_for_the_other = role == "hold";
    let orchestrator = app.orchestrator();
    app.register_task(
        task(),
        config,
        Arc::new(move |_| {
            let (retries, trace) =
                with_invocation_context(|c| (c.num_retries, c.trace_context.clone())).unwrap();
            if cleanup {
                // Seed through public ports on every execution, including retry/recovery.
                tokio::runtime::Handle::current().block_on(async {
                    orchestrator
                        .set_waiting_for(&waiter_id(), &id())
                        .await
                        .unwrap();
                    assert!(orchestrator
                        .try_acquire_concurrency_slot(
                            &id(),
                            &task(),
                            &cleanup_cc_config(),
                            Some(&cleanup_cc_args()),
                        )
                        .await
                        .unwrap());
                });
            }
            if waits_for_the_other {
                // Both runs are claimed at once; the one admitted holds the
                // place until the other is parked.
                let deadline = Instant::now() + DEADLINE;
                let parked = || {
                    tokio::runtime::Handle::current()
                        .block_on(orchestrator.get_parked_keys(None))
                        .unwrap()
                };
                while parked().is_empty() {
                    assert!(Instant::now() < deadline, "the other run is not parked");
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            if pause {
                std::fs::write(dir.join("executing"), serde_json::to_vec(&trace).unwrap()).unwrap();
                let deadline = Instant::now() + DEADLINE;
                while !dir.join("executing.release").exists() {
                    assert!(Instant::now() < deadline, "execution barrier expired");
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            if dir.join("fail-permanently").exists() {
                return Err(RustvelloError::TaskExecution {
                    error_type: "FixturePermanentError".into(),
                    message: "fixture permanent failure".into(),
                    traceback: None,
                    error_types: Vec::new(),
                });
            }
            if dir.join("fail-once").exists() && retries == 0 {
                return Err(RustvelloError::Internal {
                    message: "fixture fail once".into(),
                });
            }
            Ok(
                serde_json::json!({"pid": std::process::id(), "retries": retries, "trace": trace})
                    .to_string(),
            )
        }),
    )
    .unwrap();
    app
}

#[test]
fn publication_child() {
    let Some(dir) = told(DIR) else {
        return;
    };
    let dir = PathBuf::from(dir);
    let role = std::env::var(ROLE).unwrap();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let application = app(&dir, &role).await;
            match role.as_str() {
                "submit_waiter" => {
                    let mut args = SerializedArguments::new();
                    args.insert("waiter", "true");
                    let submitted = application
                        .submit_with_id(waiter_run_id(), &task(), args, Some(carrier()))
                        .await
                        .unwrap();
                    assert_eq!(submitted, waiter_run_id());
                }
                "hold" => {
                    let _ = application
                        .into_runner()
                        .with_num_workers(2)
                        .with_graceful_shutdown(std::future::pending::<()>())
                        .await;
                }
                "run_both" => {
                    let state = application.state_backend();
                    let signal = async {
                        loop {
                            let mut done = true;
                            for run in [id(), waiter_run_id()] {
                                done &= state
                                    .get_invocation(&run)
                                    .await
                                    .unwrap()
                                    .status
                                    .is_terminal();
                            }
                            if done {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    };
                    tokio::time::timeout(
                        DEADLINE,
                        application
                            .into_runner()
                            .with_num_workers(2)
                            .with_bounded_shutdown(signal, Duration::from_secs(1)),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                }
                "submit" | "submit_busy" => {
                    let result = application
                        .submit_with_id(id(), &task(), SerializedArguments::new(), Some(carrier()))
                        .await;
                    let refused = if role == "submit_busy" {
                        Some("database is locked")
                    } else if std::env::var(FAULT).unwrap() == "error" {
                        Some("injected publication write failure")
                    } else {
                        None
                    };
                    if let Some(why) = refused {
                        let error = result.unwrap_err().to_string();
                        assert!(error.contains(why), "failed for another reason: {error}");
                    } else {
                        assert_eq!(result.unwrap(), id());
                    }
                }
                "pause" | "park" | "limited" => {
                    let _ = application
                        .into_runner()
                        .with_num_workers(1)
                        .run_one()
                        .await;
                }
                "run" => {
                    let state = application.state_backend();
                    let signal = async {
                        loop {
                            if state
                                .get_invocation(&id())
                                .await
                                .unwrap()
                                .status
                                .is_terminal()
                            {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    };
                    tokio::time::timeout(
                        DEADLINE,
                        application
                            .into_runner()
                            .with_num_workers(1)
                            .with_bounded_shutdown(signal, Duration::from_secs(1)),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                }
                other => panic!("unknown role {other}"),
            }
        });
}

/// Who runs, or ran, the invocation.
async fn execution(f: &Fixture) -> ExecutionAttemptIdentity {
    let application = app(f.path(), "inspect").await;
    get_execution_identity(application.state_backend().as_ref(), &id())
        .await
        .unwrap()
        .unwrap()
}

async fn assert_complete(f: &Fixture) {
    let application = app(f.path(), "inspect").await;
    let inv = application
        .state_backend()
        .get_invocation(&id())
        .await
        .unwrap();
    assert_eq!(inv.status, InvocationStatus::Success);
    assert_eq!(inv.trace_context, carrier());
    assert_eq!(inv.workflow.unwrap().workflow_id, id());
    assert_eq!(
        application
            .state_backend()
            .get_workflow_runs(&task())
            .await
            .unwrap()
            .len(),
        1
    );
    let history = application
        .state_backend()
        .get_history(&id())
        .await
        .unwrap();
    assert_eq!(
        history
            .iter()
            .filter(|h| h.status_record.status == InvocationStatus::Registered)
            .count(),
        1
    );
    assert_eq!(
        history
            .iter()
            .filter(|h| h.status_record.status.is_terminal())
            .count(),
        1
    );
    assert_eq!(
        application.broker().count_invocations(None).await.unwrap(),
        0
    );
    let expected_retries = u32::from(f.path().join("fail-once").exists());
    assert_eq!(
        application
            .orchestrator()
            .get_invocation_retries(&id())
            .await
            .unwrap(),
        expected_retries
    );
    assert_eq!(
        history
            .iter()
            .filter(|h| h.status_record.status == InvocationStatus::Retry)
            .count(),
        expected_retries as usize
    );
    let result: serde_json::Value =
        serde_json::from_str(&application.get_result(&id()).await.unwrap().unwrap()).unwrap();
    let identity = get_execution_identity(application.state_backend().as_ref(), &id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(identity.execution_trace_context).unwrap(),
        result["trace"]
    );
}

async fn assert_cleanup(application: &RustvelloApp, released: bool) {
    let orchestrator = application.orchestrator();
    assert_eq!(
        orchestrator.get_waiters(&id()).await.unwrap(),
        if released { vec![] } else { vec![waiter_id()] }
    );
    let probe = InvocationId::new();
    // Acquisition checks the index itself, unlike a status-filtered CC query.
    let acquired = orchestrator
        .try_acquire_concurrency_slot(
            &probe,
            &task(),
            &cleanup_cc_config(),
            Some(&cleanup_cc_args()),
        )
        .await
        .unwrap();
    assert_eq!(acquired, released, "terminal CC index release");
    if acquired {
        orchestrator
            .remove_from_concurrency_index(&probe)
            .await
            .unwrap();
    }
}

async fn assert_failed(f: &Fixture) {
    let application = app(f.path(), "inspect").await;
    let state = application.state_backend();
    let invocation = state.get_invocation(&id()).await.unwrap();
    assert_eq!(invocation.status, InvocationStatus::Failed);
    assert_eq!(invocation.trace_context, carrier());
    assert_eq!(invocation.workflow.unwrap().workflow_id, id());
    let history = state.get_history(&id()).await.unwrap();
    for status in [
        InvocationStatus::Registered,
        InvocationStatus::Retry,
        InvocationStatus::Failed,
    ] {
        assert_eq!(
            history
                .iter()
                .filter(|h| h.status_record.status == status)
                .count(),
            1
        );
    }
    assert_eq!(
        history
            .iter()
            .filter(|h| h.status_record.status.is_terminal())
            .count(),
        1
    );
    assert!(state.get_result(&id()).await.unwrap().is_none());
    let error = state.get_error(&id()).await.unwrap().unwrap();
    assert_eq!(error.error_type, "FixturePermanentError");
    assert_eq!(error.message, "fixture permanent failure");
    assert_eq!(error.traceback, None);
    assert_eq!(
        application
            .orchestrator()
            .get_invocation_retries(&id())
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        application.broker().count_invocations(None).await.unwrap(),
        0
    );
}

#[tokio::test]
async fn terminal_payload_and_cleanup_survive_every_kill_boundary() {
    let points = [
        "complete.before_begin",
        "complete.status_history",
        "complete.payload",
        "complete.terminal_effects",
        "complete.before_commit",
        "complete.after_commit",
    ];
    let cases = points
        .into_iter()
        .flat_map(|point| [(point, "success"), (point, "failure")]);
    at_once(cases, |(point, end)| async move {
        let permanent_failure = end == "failure";
        let f = Fixture::new();
        f.mark("cleanup-effects");
        f.mark("fail-once");
        if permanent_failure {
            f.mark("fail-permanently");
        }
        f.run("submit").await;
        f.kill_at("run", point).await;

        let application = app(f.path(), "inspect").await;
        let committed = point == "complete.after_commit";
        assert_cleanup(&application, committed).await;
        if !committed {
            let state = application.state_backend();
            assert_eq!(
                application.get_status(&id()).await.unwrap(),
                InvocationStatus::Running
            );
            assert!(state.get_result(&id()).await.unwrap().is_none());
            assert!(state.get_error(&id()).await.unwrap().is_none());
            assert!(!state
                .get_history(&id())
                .await
                .unwrap()
                .iter()
                .any(|h| h.status_record.status.is_terminal()));
            assert!(application
                .orchestrator()
                .run_auto_purge(0)
                .await
                .unwrap()
                .is_empty());
        } else if permanent_failure {
            assert_failed(&f).await;
        } else {
            assert_complete(&f).await;
        }

        f.run("run").await;
        f.run("submit").await;
        if permanent_failure {
            assert_failed(&f).await;
        } else {
            assert_complete(&f).await;
            assert!(application
                .state_backend()
                .get_error(&id())
                .await
                .unwrap()
                .is_none());
        }
        assert_cleanup(&application, true).await;
        // Consume the schedule only after all payload/replay assertions; never repair state.
        assert_eq!(
            application.orchestrator().run_auto_purge(0).await.unwrap(),
            vec![id()]
        );
        assert!(application
            .orchestrator()
            .run_auto_purge(0)
            .await
            .unwrap()
            .is_empty());
    })
    .await;
}

const SUBMIT_POINTS: [&str; 8] = [
    "submit.before_begin",
    "submit.control",
    "submit.call",
    "submit.workflow",
    "submit.history",
    "submit.queue",
    "submit.before_commit",
    "submit.after_commit",
];

#[tokio::test]
async fn busy_submitter_and_killed_writer_leave_no_unclaimable_submission() {
    let f = Fixture::new();
    let marker = f.path().join("contender");
    let mut contender = f.spawn_at("submit_busy", "submit.before_begin", "pause", &marker);
    contender.reaches(&marker, "submit.before_begin").await;
    let mut writer = f.spawn_at("submit", "submit.queue", "pause", &f.barrier());
    writer.reaches(&f.barrier(), "submit.queue").await;
    f.mark("contender.release");
    contender.finish().await;
    writer.kill();
    assert!(app(f.path(), "inspect")
        .await
        .get_status(&id())
        .await
        .is_err());
    f.run("submit").await;
    f.run("run").await;
    assert_complete(&f).await;
}

#[tokio::test]
async fn submission_kill_at_every_boundary_and_lost_ack_replay() {
    at_once(SUBMIT_POINTS, |point| async move {
        let f = Fixture::new();
        f.kill_at("submit", point).await;
        let application = app(f.path(), "inspect").await;
        if point == "submit.after_commit" {
            assert_eq!(
                application.get_status(&id()).await.unwrap(),
                InvocationStatus::Registered
            );
        } else {
            assert!(application.get_status(&id()).await.is_err());
            assert!(application
                .state_backend()
                .get_history(&id())
                .await
                .unwrap()
                .is_empty());
            assert!(application
                .state_backend()
                .get_workflow_runs(&task())
                .await
                .unwrap()
                .is_empty());
            assert_eq!(
                application.broker().count_invocations(None).await.unwrap(),
                0
            );
        }
        // Replay in a new process. An acknowledged replay must never reset terminal state.
        f.run("submit").await;
        f.run("run").await;
        f.run("submit").await;
        assert_complete(&f).await;
    })
    .await;
}

#[tokio::test]
async fn submission_write_failures_roll_back_without_orphans() {
    let points = SUBMIT_POINTS
        .into_iter()
        .filter(|point| *point != "submit.after_commit");
    at_once(points, |point| async move {
        let f = Fixture::new();
        let failing = f.spawn_at("submit", point, "error", &f.barrier());
        failing.finish().await;
        assert!(app(f.path(), "inspect")
            .await
            .get_status(&id())
            .await
            .is_err());
        f.run("submit").await;
        f.run("run").await;
        assert_complete(&f).await;
    })
    .await;
}

#[tokio::test]
async fn concurrency_park_does_not_strand_unclaimable_work() {
    let points = [
        "park.before_begin",
        "park.status_history",
        "park.parked",
        "park.before_commit",
        "park.after_commit",
    ];
    at_once(points, |point| async move {
        let f = Fixture::new();
        f.run("submit").await;
        f.kill_at("park", point).await;
        // The run role has no limit: its sweep sends a parked run back.
        f.run("run").await;
        assert_complete(&f).await;
        let application = app(f.path(), "inspect").await;
        assert!(application
            .orchestrator()
            .get_parked_keys(None)
            .await
            .unwrap()
            .is_empty());
    })
    .await;
}

/// The worker dies after its run released the place and before the parked
/// run was woken. SQLite does both in one transaction, so a kill at the wake
/// step rolls the release back too: recovery (the dead runner's run) frees
/// the place again and wakes the parked run in that same transaction. A kill
/// after the commit leaves a woken run queued. Either way both runs finish
/// and nothing stays parked.
#[tokio::test]
async fn kill_between_release_and_wake_leaves_no_parked_run_behind() {
    let points = [
        "complete.wake",
        "complete.before_commit",
        "complete.after_commit",
    ];
    at_once(points, |point| async move {
        let f = Fixture::new();
        f.run("submit").await;
        f.run("submit_waiter").await;
        f.kill_at("hold", point).await;
        f.run("run_both").await;

        let application = app(f.path(), "inspect").await;
        let state = application.state_backend();
        let mut parked_entries = 0;
        for run in [id(), waiter_run_id()] {
            let invocation = state.get_invocation(&run).await.unwrap();
            assert_eq!(invocation.status, InvocationStatus::Success, "{point}");
            let history = state.get_history(&run).await.unwrap();
            assert_eq!(
                history
                    .iter()
                    .filter(|h| h.status_record.status.is_terminal())
                    .count(),
                1,
                "{point}"
            );
            parked_entries += history
                .iter()
                .filter(|h| h.status_record.status == InvocationStatus::ConcurrencyControlled)
                .count();
        }
        assert!(parked_entries >= 1, "{point}: one run waited for the place");
        assert!(application
            .orchestrator()
            .get_parked_keys(None)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            application.broker().count_invocations(None).await.unwrap(),
            0
        );
    })
    .await;
}

/// The points of the end of a run, `complete.*`, are in
/// `terminal_payload_and_cleanup_survive_every_kill_boundary`.
#[tokio::test]
async fn retry_and_claim_publication_survive_every_kill_boundary() {
    let points = [
        "retry.before_begin",
        "retry.status_history",
        "retry.counter",
        "retry.queue",
        "retry.before_commit",
        "retry.after_commit",
        "claim_and_begin.before_begin",
        "claim_and_begin.status_history",
        "claim_and_begin.before_commit",
        "claim_and_begin.after_commit",
    ]
    .map(|point| ("run", point));
    let in_two_steps = [
        "status.PENDING.before_commit",
        "status.PENDING.after_commit",
        "status.RUNNING.before_commit",
        "status.RUNNING.after_commit",
        "execution.before_commit",
        "execution.after_commit",
    ]
    .map(|point| ("limited", point));
    at_once(
        points.into_iter().chain(in_two_steps),
        |(role, point)| async move {
            let f = Fixture::new();
            f.mark("fail-once");
            f.run("submit").await;
            f.kill_at(role, point).await;
            f.run("run").await;
            assert_complete(&f).await;
        },
    )
    .await;
}

#[tokio::test]
async fn recovery_of_crashed_recovery_and_competing_recoverers_preserves_lineage() {
    let points = [
        "recover.before_begin",
        "recover.recovery_status",
        "recover.status_history",
        "recover.queue",
        "recover.before_commit",
        "recover.after_commit",
    ];
    at_once(points, |point| async move {
        let f = Fixture::new();
        f.run("submit").await;
        let mut first = f.spawn("pause");
        first.reaches(&f.executing(), "the body").await;
        let old = execution(&f).await;
        first.kill();
        f.kill_at("run", point).await;
        let racers = [(); 3].map(|()| f.spawn("run"));
        for racer in racers {
            racer.finish().await;
        }
        assert_complete(&f).await;
        let new = execution(&f).await;
        assert_eq!(new.attempt, old.attempt + 1);
        assert_eq!(
            new.previous_attempt_trace_context,
            old.execution_trace_context
        );
    })
    .await;
}

#[tokio::test]
async fn resumed_stale_worker_cannot_publish_after_replacement() {
    let f = Fixture::new();
    f.run("submit").await;
    let mut old = f.spawn("pause");
    old.reaches(&f.executing(), "the body").await;
    f.run("run").await;
    let application = app(f.path(), "inspect").await;
    let result = application.get_result(&id()).await.unwrap();
    f.mark("executing.release");
    old.finish().await;
    assert_eq!(application.get_result(&id()).await.unwrap(), result);
    assert_complete(&f).await;
}
