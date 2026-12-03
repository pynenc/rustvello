//! A join survives the death of the process that finished its last member.
//!
//! The worker that runs the last member is killed (SIGKILL) at each boundary
//! between the member's final status and the join's completion. A fresh
//! process then runs the maintenance sweep twice. The only accepted outcome
//! is exactly one callback, under the id derived from the join, with the
//! members' results in member order: never zero, never two.
//!
//! A second table kills the worker while it fails a join: the callback and
//! the later chain steps must end FAILED (never run) and a join waiting on
//! the chain must fail too.
//!
//! SQLite runs with `--features sqlite-fault-injection` (`make test-fault`).
#![cfg(feature = "sqlite-fault-injection")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustvello::prelude::*;

const TIMEOUT: Duration = Duration::from_secs(30);

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
impl Process {
    fn finish(&mut self) {
        let start = Instant::now();
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                assert!(status.success(), "process {} failed: {status}", self.0.id());
                return;
            }
            assert!(start.elapsed() < TIMEOUT, "child deadline");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    fn kill(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

fn task(name: &str) -> TaskId {
    TaskId::new("joinkill", name)
}

async fn app(dir: &Path, app_id: &str) -> RustvelloApp {
    let mut app = Rustvello::builder()
        .app_id(app_id)
        .sqlite(dir.join("runtime.db").to_str().unwrap(), app_id)
        .build()
        .await
        .unwrap();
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

struct Fixture {
    dir: tempfile::TempDir,
    app_id: String,
}

impl Fixture {
    fn new() -> Self {
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        Self {
            dir: tempfile::tempdir().unwrap(),
            app_id: format!("joinkill_{}", &suffix[..12]),
        }
    }
    fn path(&self) -> &Path {
        self.dir.path()
    }
    fn spawn(&self, role: &str, point: &str) -> Process {
        let barrier = self.path().join("barrier");
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "join_child", "--nocapture", "--include-ignored"])
            .env("JOINKILL_DIR", self.path())
            .env("JOINKILL_ROLE", role)
            .env("JOINKILL_APP", &self.app_id)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        for family in ["RUSTVELLO", "RUSTVELLO_SQLITE"] {
            command
                .env(format!("{family}_FAILPOINT"), point)
                .env(format!("{family}_FAULT"), "pause")
                .env(format!("{family}_BARRIER_FILE"), &barrier);
        }
        Process(command.spawn().unwrap())
    }
}

/// Child process body; a no-op unless spawned by the test below.
#[test]
fn join_child() {
    let Ok(dir) = std::env::var("JOINKILL_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let role = std::env::var("JOINKILL_ROLE").unwrap();
    let app_id = std::env::var("JOINKILL_APP").unwrap();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            match role.as_str() {
                // First member finishes before the join exists; the second
                // stays queued for the worker that is killed.
                "seed" => {
                    let client = app(&dir, &app_id).await;
                    let first = client
                        .submit(&task("fetch_price"), price("1"))
                        .await
                        .unwrap();
                    let worker = app(&dir, &app_id).await.into_runner();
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
                        .group([first, second])
                        .then(&task("total"))
                        .submit()
                        .await
                        .unwrap();
                    std::fs::write(dir.join("join_id"), handle.join_id().as_str()).unwrap();
                }
                // A chain of three whose first member fails, and a join
                // that waits on the chain's final step.
                "fail_seed" => {
                    let client = app(&dir, &app_id).await;
                    let ok = client
                        .submit(&task("fetch_price"), price("1"))
                        .await
                        .unwrap();
                    let worker = app(&dir, &app_id).await.into_runner();
                    assert!(worker.run_one().await.unwrap());
                    let broken = client
                        .submit(&task("broken"), SerializedArguments::new())
                        .await
                        .unwrap();
                    let inner = client
                        .chain(broken)
                        .then(&task("total"))
                        .then(&task("total"))
                        .submit()
                        .await
                        .unwrap();
                    let outer = client
                        .group([inner.invocation_id().clone(), ok])
                        .then(&task("total"))
                        .submit()
                        .await
                        .unwrap();
                    std::fs::write(dir.join("inner_join"), inner.join_id().as_str()).unwrap();
                    std::fs::write(dir.join("outer_join"), outer.join_id().as_str()).unwrap();
                }
                // Runs the last member and parks at the armed boundary.
                "work" => {
                    let worker = app(&dir, &app_id).await.into_runner();
                    worker.run_one().await.unwrap();
                }
                "sweep" => {
                    app(&dir, &app_id).await.sweep_joins().await.unwrap();
                }
                other => panic!("unknown role {other}"),
            }
        });
}

async fn wait_for_barrier(path: &Path, child: &mut Process, point: &str) {
    let started = Instant::now();
    while !path.exists() {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "child exited before reaching {point}"
        );
        assert!(started.elapsed() < TIMEOUT, "barrier timeout at {point}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn assert_exactly_one_callback(f: &Fixture, point: &str) {
    let application = app(f.path(), &f.app_id).await;
    let join_id = JoinId::from_string(std::fs::read_to_string(f.path().join("join_id")).unwrap());
    let callback = join_id.callback_invocation_id();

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
    let join = application
        .state_backend()
        .get_join(&join_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(join.state, JoinState::Completed, "{point}: join completed");
    assert_eq!(
        application.join_outcome(&join_id).await.unwrap(),
        JoinOutcome::Submitted(callback),
        "{point}"
    );
}

/// Boundaries in commit order: before the join update, before the claim,
/// after the claim, inside the callback's publication transaction, and
/// after the callback was published but before the join was marked done.
const KILL_POINTS: &[&str] = &[
    "join.member_final",
    "join.complete.before_claim",
    "join.complete.claimed",
    "submit.before_commit",
    "submit.after_commit",
    "join.complete.submitted",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_join_callback_survives_worker_kill_and_is_submitted_once() {
    for point in KILL_POINTS {
        let f = Fixture::new();
        f.spawn("seed", "").finish();

        let mut worker = f.spawn("work", point);
        wait_for_barrier(&f.path().join("barrier"), &mut worker, point).await;
        worker.kill();
        let _ = std::fs::remove_file(f.path().join("barrier"));

        // Let a claim taken by the dead worker go stale.
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        // Recovery in fresh processes; the second pass must be a no-op.
        f.spawn("sweep", "").finish();
        f.spawn("sweep", "").finish();
        assert_exactly_one_callback(&f, point).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_join_without_faults_needs_no_sweep() {
    let f = Fixture::new();
    f.spawn("seed", "").finish();
    f.spawn("work", "").finish();
    assert_exactly_one_callback(&f, "no fault").await;
}

async fn assert_steps_failed_once(f: &Fixture, point: &str) {
    let application = app(f.path(), &f.app_id).await;
    let read =
        |name: &str| JoinId::from_string(std::fs::read_to_string(f.path().join(name)).unwrap());
    let inner = read("inner_join");
    let outer = read("outer_join");
    let chain_end = inner.nth_in_chain(1).callback_invocation_id();
    let mut expected = vec![
        inner.callback_invocation_id().to_string(),
        chain_end.to_string(),
        outer.callback_invocation_id().to_string(),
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
        assert_eq!(error.error_type, "JoinMemberFailed", "{point}");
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
    let inner_join = application
        .state_backend()
        .get_join(&inner)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inner_join.state, JoinState::Failed, "{point}: chain failed");
    let outer_join = application
        .state_backend()
        .get_join(&outer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        outer_join.state,
        JoinState::Failed,
        "{point}: outer join failed"
    );
    assert_eq!(outer_join.failed_member, Some(chain_end), "{point}");
}

/// Boundaries while a join fails: before the join update, before and after
/// the claim, inside the walk of the first step to FAILED (the status
/// transactions of the SQLite publication), and after every step failed but
/// before the join was marked failed.
const FAIL_KILL_POINTS: &[&str] = &[
    "join.member_final",
    "join.complete.before_claim",
    "join.complete.claimed",
    "status.PENDING_RECOVERY.after_commit",
    "status.FAILED.before_commit",
    "join.complete.steps_failed",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_failed_join_steps_survive_worker_kill() {
    for point in FAIL_KILL_POINTS {
        let f = Fixture::new();
        f.spawn("fail_seed", "").finish();

        let mut worker = f.spawn("work", point);
        wait_for_barrier(&f.path().join("barrier"), &mut worker, point).await;
        worker.kill();
        let _ = std::fs::remove_file(f.path().join("barrier"));

        tokio::time::sleep(Duration::from_millis(1_100)).await;
        f.spawn("sweep", "").finish();
        f.spawn("sweep", "").finish();
        assert_steps_failed_once(&f, point).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_failed_join_without_faults_needs_no_sweep() {
    let f = Fixture::new();
    f.spawn("fail_seed", "").finish();
    f.spawn("work", "").finish();
    assert_steps_failed_once(&f, "no fault").await;
}
