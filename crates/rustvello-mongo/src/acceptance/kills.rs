//! Kill a worker at every step of every change, then look at what is left.

use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use mongodb::bson::{doc, DateTime};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::execution::IDENTITY_KEY;
use rustvello_core::orchestrator::{OrchestratorConcurrency, OrchestratorStatus};
use rustvello_core::publication::PublicationChange;
use rustvello_core::state_backend::{StateBackendCore, StateBackendQuery};
use rustvello_core::suspension::SignalOutcome;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::TraceContextCarrier;
use rustvello_proto::payload::Payload;

use super::{failure, owner, replacement, Fixture, Status, HOUR};

/// Cases at a time. A killed worker's transaction stays open for 3 s here, so they
/// mostly wait.
const AT_ONCE: usize = 12;

/// How long a child may take to reach its step.
const START: Duration = Duration::from_secs(25);

/// A case that gets an error before its commit, in place of a kill.
const ERROR: &str = "error";

/// What the worker does, the name of the change in the boundaries, the steps before
/// its commit, and those after it.
type Role = (
    &'static str,
    &'static str,
    &'static [&'static str],
    &'static [&'static str],
);

const ROLES: &[Role] = &[
    (
        "submit",
        "submit",
        &[
            "before_begin",
            "call",
            "control",
            "workflow",
            "history",
            "queue",
            "before_commit",
        ],
        &["after_commit"],
    ),
    (
        "block",
        "submit",
        &["control", "before_commit"],
        &["after_commit"],
    ),
    (
        "running",
        "status.RUNNING",
        &["before_begin", "status_history", "before_commit"],
        &["after_commit"],
    ),
    (
        "execution",
        "execution",
        &["before_commit"],
        &["after_commit"],
    ),
    (
        "success",
        "complete",
        &[
            "before_begin",
            "status_history",
            "payload",
            "terminal_effects",
            "before_commit",
        ],
        &["after_commit", "wake"],
    ),
    (
        "failure",
        "complete",
        &["payload", "before_commit"],
        &["after_commit", "wake"],
    ),
    (
        "retry",
        "retry",
        &[
            "before_begin",
            "status_history",
            "counter",
            "queue",
            "before_commit",
        ],
        &["after_commit", "wake"],
    ),
    (
        "suspend",
        "suspend",
        &[
            "before_begin",
            "status_history",
            "waiting",
            "queue",
            "before_commit",
        ],
        &["after_commit", "wake"],
    ),
    (
        "signal",
        "signal",
        &["before_begin", "stored", "before_commit"],
        &["after_commit"],
    ),
    (
        "recover",
        "recover",
        &[
            "before_begin",
            "recovery_status",
            "status_history",
            "queue",
            "before_commit",
        ],
        &["after_commit", "wake"],
    ),
    (
        "park",
        "park",
        &["before_begin", "status_history", "parked", "before_commit"],
        &["after_commit", "wake"],
    ),
    ("wake", "wake", &["after_place"], &[]),
    (
        "reroute",
        "reroute",
        &["before_begin", "status_history", "queue", "before_commit"],
        &["after_commit", "wake"],
    ),
];

struct Worker(Child);

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn worker(f: &Fixture, role: &str, point: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "acceptance::kills::child", "--nocapture"])
        .env("MONGO_CHILD_ROLE", role)
        .env("MONGO_CHILD_DB", &f.db)
        .env("MONGO_CHILD_ID", f.id.as_str())
        .env("MONGO_CHILD_URI", &f.uri)
        .env("RUSTVELLO_MONGO_FAILPOINT", point)
        .stdout(Stdio::null());
    command
}

/// Let another process do `role` and kill it (SIGKILL) at `point`.
pub(super) async fn kill_at(f: &Fixture, role: &str, point: &str) {
    let files = tempfile::tempdir().unwrap();
    let marker = files.path().join("reached");
    let mut child = Worker(
        worker(f, role, point)
            .env("RUSTVELLO_MONGO_BARRIER_FILE", &marker)
            .spawn()
            .unwrap(),
    );
    let started = Instant::now();
    while !marker.exists() {
        let ended = child.0.try_wait().unwrap();
        assert!(ended.is_none(), "{role}: ended before {point}");
        assert!(started.elapsed() < START, "{role}: never at {point}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Let another process do `role`, which gets an error at `point`.
async fn fail_at(f: &Fixture, role: &str, point: &str) {
    let mut child = Worker(
        worker(f, role, point)
            .env("RUSTVELLO_MONGO_FAULT", ERROR)
            .spawn()
            .unwrap(),
    );
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(started.elapsed() < START, "{role}: stuck at {point}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert!(status.success(), "{role}: no error at {point}");
}

/// The other process. Does nothing when it runs as a normal test.
#[tokio::test]
async fn child() {
    let Ok(role) = std::env::var("MONGO_CHILD_ROLE") else {
        return;
    };
    let var = |name: &str| std::env::var(name).unwrap();
    let id = InvocationId::from_string(var("MONGO_CHILD_ID"));
    let f = Fixture::open(var("MONGO_CHILD_URI"), var("MONGO_CHILD_DB"), id).await;
    let done = f.perform(&role).await;
    if std::env::var("RUSTVELLO_MONGO_FAULT").is_ok() {
        let error = done.unwrap_err().to_string();
        assert!(error.contains("injected"), "{error}");
    } else {
        done.unwrap();
    }
}

impl Fixture {
    /// Bring the run to where `role` starts.
    pub(super) async fn prepare(&self, role: &str) {
        match role {
            "submit" | "block" => {}
            "claim" => self.submit().await,
            "running" => {
                self.submit().await;
                assert!(self.take(&self.id).await);
                self.change(PublicationChange::Status(Status::Pending))
                    .await;
            }
            "execution" => self.seed_running().await,
            "success" | "failure" | "retry" | "suspend" | "recover" => {
                self.seed_running().await;
                self.begin(&owner()).await;
            }
            "signal" => {
                self.seed_running().await;
                let attempt = self.begin(&owner()).await.attempt;
                self.change(self.suspension(attempt)).await;
            }
            "park" => {
                self.submit().await;
                assert!(self.take(&self.holder()).await);
            }
            "wake" | "reroute" => {
                self.submit().await;
                self.change(PublicationChange::Park(self.parked())).await;
                if role == "reroute" {
                    let next = self.control.wake_next_parked(&self.task(), "").await;
                    assert_eq!(next.unwrap().unwrap().invocation_id, self.id);
                }
            }
            _ => unreachable!("{role}"),
        }
    }

    /// The run that has the only place while this one is parked.
    fn holder(&self) -> InvocationId {
        InvocationId::from_string(format!("holder-{}", self.id))
    }

    async fn perform(&self, role: &str) -> RustvelloResult<()> {
        let publication = self.publication();
        let mut runner = owner();
        let change = match role {
            "submit" => return publication.submit(self.submission()).await.map(drop),
            "block" => return publication.submit_block(self.block()).await.map(drop),
            "submit_rated" => return self.submit_rated().await.map(drop),
            "claim_rated" => return self.claim_rated(&self.id, None).await.map(drop),
            "claim" => {
                let delivery = self.deliver().await.unwrap();
                assert!(self.take(&self.id).await);
                let entry = delivery.entry.unwrap();
                return publication
                    .claim_delivered(&self.id, &runner, entry)
                    .await
                    .map(drop);
            }
            "execution" => {
                let trace = TraceContextCarrier::default();
                return publication
                    .begin_execution(&self.id, &runner, 0, &trace)
                    .await
                    .map(drop);
            }
            "signal" => {
                return publication
                    .send_signal(&self.id, "go", &"1".into())
                    .await
                    .map(drop)
            }
            "wake" => {
                return self
                    .control
                    .wake_next_parked(&self.task(), "")
                    .await
                    .map(drop)
            }
            "cancel_rated" => PublicationChange::Status(Status::Cancelled),
            "running" => PublicationChange::Status(Status::Running),
            "success" => PublicationChange::Success("\"exact result\"".into()),
            "failure" => PublicationChange::Failure(failure()),
            "retry" => PublicationChange::DelayedRetry {
                route: self.route(),
                delay: HOUR,
                error: None,
            },
            // The first attempt has the number 0.
            "suspend" => self.suspension(0),
            "park" => PublicationChange::Park(self.parked()),
            "recover" => {
                runner = replacement();
                self.recovery(Status::RunningRecovery, 0)
            }
            "reroute" => {
                runner = replacement();
                PublicationChange::Reroute(self.route())
            }
            _ => unreachable!("{role}"),
        };
        let changed = publication.change(&self.id, &runner, change, true).await?;
        assert!(changed.is_some(), "{role}: refused");
        Ok(())
    }

    /// Everything that `role` changes is there, once.
    async fn assert_done(&self, role: &str, what: &str) {
        use Status::{
            ConcurrencyControlled as Parked, Failed, Pending, Registered, Rerouted, Retry, Running,
            RunningRecovery, Success,
        };
        // The history, the queue entries, and how many of them are due.
        let (history, queued, due): (&[Status], u64, u64) = match role {
            "submit" => (&[Registered], 1, 1),
            "running" | "execution" => (&[Registered, Pending, Running], 0, 0),
            "success" => (&[Registered, Pending, Running, Success], 0, 0),
            "failure" => (&[Registered, Pending, Running, Failed], 0, 0),
            "retry" | "suspend" => (&[Registered, Pending, Running, Retry], 1, 0),
            "signal" => (&[Registered, Pending, Running, Retry], 1, 1),
            "recover" => (
                &[Registered, Pending, Running, RunningRecovery, Rerouted],
                1,
                1,
            ),
            "park" => (&[Registered, Parked], 0, 0),
            "wake" | "reroute" => (&[Registered, Parked, Rerouted], 1, 1),
            _ => unreachable!("{role}"),
        };
        assert_eq!(self.history().await, history, "{what}");
        self.assert_history_is_complete(what).await;
        assert_eq!(self.queued().await, queued, "{what}");
        assert_eq!(self.due().await, due, "{what}");
        let own = doc! { "_id": self.id.as_str() };
        let parked = self.count("orch_parked", own.clone()).await;
        assert_eq!(parked, u64::from(role == "park"), "{what}");
        let purges = self.count("orch_auto_purge", own).await;
        let ended = matches!(role, "success" | "failure");
        assert_eq!(purges, u64::from(ended), "{what}");
        let retries = self.control.get_invocation_retries(&self.id).await.unwrap();
        assert_eq!(retries, u32::from(role == "retry"), "{what}");
        let result = self.state.get_result(&self.id).await.unwrap();
        let expected = (role == "success").then(|| Payload::from("\"exact result\""));
        assert_eq!(result, expected, "{what}");
        let error = self.state.get_error(&self.id).await.unwrap();
        let expected = (role == "failure").then(failure);
        assert_eq!(
            error.map(|error| (error.error_type, error.message, error.traceback)),
            expected.map(|error| (error.error_type, error.message, error.traceback)),
            "{what}"
        );
        if role == "execution" {
            let identity = self.state.get_workflow_data(&self.id, IDENTITY_KEY);
            assert!(identity.await.unwrap().is_some(), "{what}");
        }
        if role == "signal" {
            let again = self.publication();
            let payload = "2".into();
            let again = again.send_signal(&self.id, "go", &payload);
            assert_eq!(again.await.unwrap(), SignalOutcome::AlreadySent, "{what}");
        }
    }

    /// What the system does next with this run, up to its end.
    async fn carry_on(&self, role: &str, what: &str) {
        match role {
            "success" | "failure" => {
                assert!(self.place_is_free().await, "{what}: place kept");
                return;
            }
            "running" | "execution" => {
                let recover = self.recovery(Status::RunningRecovery, 0);
                self.change_as(&replacement(), recover).await;
            }
            "retry" => self.make_due().await,
            "suspend" => self.perform("signal").await.unwrap(),
            "park" => {
                self.leave(&self.holder()).await;
                assert_eq!(self.wake().await, 1, "{what}: not woken");
            }
            _ => {}
        }
        self.run_to_the_end(what).await;
    }

    /// The items of a block: all of them, in their order, or none.
    async fn assert_block(&self, what: &str) {
        for item in self.block() {
            let next = self.deliver().await.expect(what).invocation_id;
            assert_eq!(next, item.invocation.invocation_id, "{what}");
            let item = Self::on(
                Arc::clone(&self.pool),
                self.uri.clone(),
                self.db.clone(),
                next,
            );
            assert_eq!(item.history().await, [Status::Registered], "{what}");
            assert_eq!(item.queued().await, 1, "{what}");
        }
        assert!(self.deliver().await.is_none(), "{what}: queued twice");
    }
}

async fn check(f: &Fixture, role: &str, operation: &str, step: &str, committed: bool) {
    let what = format!("{role} at {step}");
    f.prepare(role).await;
    let before = f.documents().await;
    if step == ERROR {
        fail_at(f, role, &format!("{operation}.before_commit")).await;
    } else {
        kill_at(f, role, &format!("{operation}.{step}")).await;
    }

    if committed {
        // Killed between the commit and the release: the place is not free yet, and
        // nobody but the maintenance pass will free it.
        let ends = matches!(role, "success" | "failure" | "retry" | "suspend");
        if ends && step == "after_commit" {
            assert!(!f.place_is_free().await, "{what}: the kill came too late");
            f.release_stale_place().await;
        }
        if ends {
            assert!(f.place_is_free().await, "{what}: place lost");
        }
    } else {
        assert_eq!(f.documents().await, before, "{what}: half a change");
        match role {
            // Killed with the place of the run it wanted to wake.
            "wake" | "reroute" => {
                assert!(!f.place_is_free().await, "{what}: its place");
                f.control.park_invocation(&f.parked()).await.unwrap();
                assert_eq!(f.wake().await, 1, "{what}: not woken");
            }
            _ => f.perform(role).await.expect(&what),
        }
    }
    if matches!(role, "submit" | "block") {
        // The client sends it again, not knowing how far it got.
        f.perform(role).await.expect(&what);
    }
    if role == "block" {
        f.assert_block(&what).await;
    } else {
        f.assert_done(role, &what).await;
        f.carry_on(role, &what).await;
    }
}

/// Every change is all or nothing, and the run goes on after it.
///
/// Killed before the commit, nothing may be stored and the same change must work
/// again. This catches a statement without the session, one put before or after the
/// transaction, and a transaction that stays open and blocks the run for good.
/// Killed after the commit, everything must be there. This catches an effect that
/// is not in the transaction. In both cases a new worker then ends the run, which
/// catches a lost queue entry, a second one, a place that is never free again and a
/// parked run that nobody wakes. With an error in place of the kill, it catches an
/// error path that commits or leaves the transaction open.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_change_is_all_or_nothing_at_every_step() {
    let base = Fixture::new().await;
    let mut cases = Vec::new();
    for &(role, operation, before, after) in ROLES {
        cases.extend(before.iter().map(|&step| (role, operation, step, false)));
        cases.extend(after.iter().map(|&step| (role, operation, step, true)));
        if before.contains(&"before_commit") {
            cases.push((role, operation, ERROR, false));
        }
    }
    futures_util::stream::iter(cases)
        .for_each_concurrent(AT_ONCE, |(role, operation, step, committed)| {
            let f = base.another();
            async move { check(&f, role, operation, step, committed).await }
        })
        .await;
}

/// Taking a run is no transaction: the place, `PENDING`, the queue entry and the
/// history are separate writes. A kill between any two of them must be made up for.
///
/// Catches: an entry that is gone before the status is set (the run is lost); a
/// lease that never ends; an entry left behind that starts the run a second time; a
/// history without the claim, or with two; a place given to another run while this
/// one may still run, or kept for good.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_kill_between_two_steps_of_a_claim_loses_nothing() {
    let base = Fixture::new().await;
    futures_util::stream::iter([
        "delivery.after_commit",
        "status.PENDING.before_begin",
        "status.PENDING.status",
        "status.PENDING.queue",
        "status.PENDING.after_commit",
    ])
    .for_each_concurrent(AT_ONCE, |point| {
        let f = base.another();
        async move { check_claim(&f, point).await }
    })
    .await;
}

async fn check_claim(f: &Fixture, point: &str) {
    f.prepare("claim").await;
    kill_at(f, "claim", point).await;
    assert_eq!(
        f.place_is_free().await,
        point == "delivery.after_commit",
        "{point}: place"
    );
    let left = u64::from(!point.ends_with("queue") && !point.ends_with("PENDING.after_commit"));
    assert_eq!(f.queued().await, left, "{point}");
    assert_eq!(f.due().await, 0, "{point}: hidden by its lease");
    if left == 1 {
        let soon = DateTime::from_millis(DateTime::now().timestamp_millis() + 65_000);
        let in_a_minute = doc! {
            "invocation_id": f.id.as_str(),
            "not_before": { "$lt": soon },
        };
        assert_eq!(f.count("broker_queue", in_a_minute).await, 1, "{point}");
        f.make_due().await;
    }

    if f.status().await == Status::Pending {
        let written = point.ends_with("after_commit");
        let history = f.history().await;
        assert_eq!(history.contains(&Status::Pending), written, "{point}");
        if left == 1 {
            let again = f.deliver().await.unwrap();
            let refused = f
                .publication()
                .claim_delivered(&f.id, &replacement(), again.entry.unwrap())
                .await;
            assert!(
                matches!(refused, Err(RustvelloError::InvalidStatusTransition { .. })),
                "{point}: {refused:?}"
            );
        }
        let recover = f.recovery(Status::PendingRecovery, 0);
        f.change_as(&replacement(), recover).await;
        let expected = [
            Status::Registered,
            Status::Pending,
            Status::PendingRecovery,
            Status::Rerouted,
        ];
        assert_eq!(f.history().await, expected, "{point}");
        assert_eq!(f.queued().await, 1, "{point}");
    } else {
        assert!(!point.ends_with("status"), "{point}: not taken");
        assert_eq!(f.history().await, [Status::Registered], "{point}");
    }
    f.run_to_the_end(point).await;
}
