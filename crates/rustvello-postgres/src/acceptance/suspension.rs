//! Suspended workflows and signals: one transaction each, no signal missed.
use super::{connect, dsn, options, route, runner, submission, Fixture};
use crate::db::PostgresOptions;
use chrono::Utc;
use rustvello_core::{
    broker::Broker,
    error::RustvelloError,
    orchestrator::OrchestratorStatus,
    publication::{PublicationChange, SuspendPublication},
    state_backend::{StateBackendCore, StateBackendQuery},
    suspension::{get_waiting, signal_key, SignalOutcome, WaitKind, Waiting},
};
use rustvello_proto::{
    identifiers::{InvocationId, RunnerId},
    invocation::TraceContextCarrier,
    payload::Payload,
    status::InvocationStatus as Status,
};
use std::time::Duration;

const HOUR: Duration = Duration::from_secs(3600);
const NOT_DUE: &str = "broker_queue WHERE reserved_until > clock_timestamp()";

pub(super) fn wait_for(kind: WaitKind, name: &str, attempt: u32) -> SuspendPublication {
    let waiting = Waiting {
        kind,
        name: name.to_owned(),
        until: None,
        since: Utc::now(),
        attempt,
    };
    SuspendPublication {
        route: route(),
        delay: HOUR,
        waiting: waiting.encode().unwrap(),
        signal_key: (kind == WaitKind::Signal).then(|| signal_key(name)),
    }
}

impl Fixture {
    /// A workflow in its first attempt, and the number of that attempt.
    async fn in_first_attempt() -> (Self, u32) {
        let f = Self::new().await;
        f.seed_running().await;
        let attempt = f.begin().await;
        (f, attempt)
    }

    async fn begin(&self) -> u32 {
        self.publication()
            .begin_execution(&self.id, &runner(), 0, &TraceContextCarrier::default())
            .await
            .unwrap()
            .attempt
    }

    async fn suspend(&self, suspend: SuspendPublication) {
        self.change(PublicationChange::Suspend(suspend)).await;
    }

    async fn signal(&self, name: &str, value: &str) -> SignalOutcome {
        self.publication()
            .send_signal(&self.id, name, &value.into())
            .await
            .unwrap()
    }

    /// What a worker that polls now gets.
    async fn claim(&self) -> Option<InvocationId> {
        self.broker()
            .retrieve_invocation_from_queue("critical", None)
            .await
            .unwrap()
    }

    async fn retries(&self) -> u32 {
        self.control()
            .get_invocation_retries(&self.id)
            .await
            .unwrap()
    }

    /// Every row a suspension or a signal may write.
    async fn rows(&self) -> Vec<String> {
        let client = self.db.conn().await.unwrap();
        let mut found = Vec::new();
        for table in [
            "status_records",
            "invocations",
            "history",
            "retries",
            "workflow_data",
            "broker_queue",
            "cc_arg_pairs",
        ] {
            let sql = format!(
                "SELECT COALESCE(string_agg(t::text, ';' ORDER BY t::text), '') FROM {table} t"
            );
            let rows: String = client.query_one(&sql, &[]).await.unwrap().get(0);
            found.push(format!("{table}: {rows}"));
        }
        found
    }
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_suspended_workflow_is_queued_for_later_and_uses_no_retry() {
    let (f, attempt) = Fixture::in_first_attempt().await;
    assert!(f.publication().suspends_in_transaction());
    f.suspend(wait_for(WaitKind::Sleep, "trial", attempt)).await;

    assert_eq!(f.status().await, Status::Retry);
    assert_eq!(f.retries().await, 0);
    let history = f.state().get_history(&f.id).await.unwrap();
    assert_eq!(history.len(), 4);
    assert_eq!(history.last().unwrap().status_record.status, Status::Retry);
    let waiting = get_waiting(&f.state(), &f.id, Status::Retry)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((waiting.name.as_str(), waiting.attempt), ("trial", attempt));

    assert_eq!(f.claim().await, None);
    assert_eq!(f.count("broker_queue").await, 1);
    let due_in_an_hour = "broker_queue WHERE reserved_until BETWEEN \
         clock_timestamp() + interval '59 minutes' AND clock_timestamp() + interval '1 hour'";
    assert_eq!(f.count(due_in_an_hour).await, 1);
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_signal_sent_before_the_wait_makes_it_due_at_once() {
    let (f, attempt) = Fixture::in_first_attempt().await;
    assert_eq!(f.signal("approval", "1").await, SignalOutcome::Accepted);
    assert_eq!(f.status().await, Status::Running);
    assert_eq!(f.count("broker_queue").await, 0);
    f.suspend(wait_for(WaitKind::Signal, "approval", attempt))
        .await;
    assert_eq!(f.claim().await, Some(f.id.clone()));
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn the_first_signal_wakes_the_wait_and_keeps_its_value() {
    let (f, attempt) = Fixture::in_first_attempt().await;
    f.suspend(wait_for(WaitKind::Signal, "approval", attempt))
        .await;
    assert_eq!(f.claim().await, None);
    assert_eq!(f.signal("approval", "1").await, SignalOutcome::Accepted);
    assert_eq!(f.signal("approval", "2").await, SignalOutcome::AlreadySent);
    assert_eq!(
        f.state()
            .get_workflow_data(&f.id, &signal_key("approval"))
            .await
            .unwrap(),
        Some(Payload::from("1"))
    );
    assert_eq!(f.count("broker_queue").await, 1);
    assert_eq!(f.claim().await, Some(f.id.clone()));
    assert_eq!(f.status().await, Status::Retry);
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_signal_wakes_only_the_wait_that_asks_for_it() {
    for (kind, name) in [
        (WaitKind::Signal, "payment"),
        // A sleep may have the name of a signal.
        (WaitKind::Sleep, "approval"),
    ] {
        let (f, attempt) = Fixture::in_first_attempt().await;
        f.suspend(wait_for(kind, name, attempt)).await;
        assert_eq!(f.signal("approval", "1").await, SignalOutcome::Accepted);
        assert_eq!(f.claim().await, None, "{kind:?} {name}");
    }
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_signal_does_not_shorten_the_backoff_of_a_retry() {
    let (f, attempt) = Fixture::in_first_attempt().await;
    f.suspend(wait_for(WaitKind::Signal, "approval", attempt))
        .await;
    // The wait of the first attempt stays stored while the second one fails.
    f.change(PublicationChange::Status(Status::Pending)).await;
    f.change(PublicationChange::Status(Status::Running)).await;
    assert!(f.begin().await > attempt);
    f.change(PublicationChange::DelayedRetry {
        route: route(),
        delay: HOUR,
        error: None,
    })
    .await;
    assert_eq!(f.signal("approval", "1").await, SignalOutcome::Accepted);
    assert_eq!(f.claim().await, None);
    assert_eq!(f.retries().await, 1);
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_signal_to_a_finished_or_unknown_workflow_stores_nothing() {
    let (f, _) = Fixture::in_first_attempt().await;
    f.change(PublicationChange::Success("1".into())).await;
    let before = f.rows().await;
    assert_eq!(f.signal("approval", "1").await, SignalOutcome::Finished);
    let unknown = InvocationId::new();
    assert!(matches!(
        f.publication()
            .send_signal(&unknown, "approval", &"1".into())
            .await,
        Err(RustvelloError::InvocationNotFound { invocation_id }) if invocation_id == unknown
    ));
    assert_eq!(f.rows().await, before);
}

#[tokio::test]
#[ignore = "isolated network gate"]
async fn only_the_owner_of_the_run_suspends_it() {
    let (f, attempt) = Fixture::in_first_attempt().await;
    let replaced = RunnerId::from_string("replaced");
    let suspend = PublicationChange::Suspend(wait_for(WaitKind::Signal, "approval", attempt));
    let before = f.rows().await;
    assert!(matches!(
        f.publication()
            .change(&f.id, &replaced, suspend, false)
            .await,
        Err(RustvelloError::OwnershipViolation { .. })
    ));
    assert_eq!(f.rows().await, before);
}

/// Both sides of every pair wait for the workflow's status row; half of the
/// time the signal is first in line. The second one must see what the first
/// one wrote although its statement began before that was committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "isolated network gate"]
async fn a_signal_racing_a_suspension_is_never_missed() {
    const ROUNDS: usize = 10;
    const PAIRS: usize = 8;
    let policy = PostgresOptions {
        max_pool_size: 2 * PAIRS + 2,
        operation_timeout_ms: 10_000,
        ..options()
    };
    let app = format!("race_{}", RunnerId::new());
    let f = Fixture {
        db: connect(&dsn(), &app, policy).await,
        app,
        id: InvocationId::new(),
    };
    let suspend = |id: &InvocationId| {
        let (publication, id) = (f.publication(), id.clone());
        tokio::spawn(async move {
            let wait = wait_for(WaitKind::Signal, "approval", 0);
            publication
                .change(&id, &runner(), PublicationChange::Suspend(wait), false)
                .await
                .unwrap();
        })
    };
    let signal = |id: &InvocationId| {
        let (publication, id) = (f.publication(), id.clone());
        tokio::spawn(async move {
            let outcome = publication
                .send_signal(&id, "approval", &"1".into())
                .await
                .unwrap();
            assert_eq!(outcome, SignalOutcome::Accepted);
        })
    };
    for _ in 0..ROUNDS {
        let mut ids = Vec::new();
        for _ in 0..PAIRS {
            let id = InvocationId::new();
            let publication = f.publication();
            publication.submit(submission(&id)).await.unwrap();
            for status in [Status::Pending, Status::Running] {
                publication
                    .change(&id, &runner(), PublicationChange::Status(status), false)
                    .await
                    .unwrap();
            }
            let identity = publication
                .begin_execution(&id, &runner(), 0, &TraceContextCarrier::default())
                .await
                .unwrap();
            assert_eq!(identity.attempt, 0);
            ids.push(id);
        }
        let mut client = f.db.conn().await.unwrap();
        let gate = client.transaction().await.unwrap();
        gate.query("SELECT 1 FROM status_records FOR UPDATE", &[])
            .await
            .unwrap();
        let mut running = Vec::new();
        for turn in 0..2 {
            for (n, id) in ids.iter().enumerate() {
                running.push(if (n + turn) % 2 == 0 {
                    suspend(id)
                } else {
                    signal(id)
                });
            }
            // Until this turn waits for the lock.
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        gate.commit().await.unwrap();
        for task in running {
            task.await.unwrap();
        }
    }
    let all = i64::try_from(ROUNDS * PAIRS).unwrap();
    assert_eq!(f.count("status_records WHERE status='RETRY'").await, all);
    assert_eq!(f.count("broker_queue").await, all);
    assert_eq!(f.count(NOT_DUE).await, 0, "a signal was missed");
}

/// The process gets an error, or is killed, at each failpoint.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated process-kill gate"]
#[cfg(feature = "fault-injection")]
async fn a_fault_at_each_failpoint_leaves_all_or_nothing() {
    let suspend: &[&str] = &[
        "before_begin",
        "status_history",
        "waiting",
        "queue",
        "before_commit",
        "after_commit",
    ];
    let signal: &[&str] = &["before_begin", "stored", "before_commit", "after_commit"];
    let points = [("suspend", suspend), ("signal", signal)]
        .into_iter()
        .flat_map(|(operation, stages)| stages.iter().map(move |stage| (operation, *stage)));
    for (operation, stage) in points {
        for fault in ["error", "kill"] {
            let point = format!("{operation}.{stage}");
            let (f, attempt) = Fixture::in_first_attempt().await;
            assert_eq!(attempt, 0);
            if operation == "signal" {
                f.suspend(wait_for(WaitKind::Signal, "approval", 0)).await;
            }
            let before = f.rows().await;
            let temp = tempfile::tempdir().unwrap();
            let marker = temp.path().join("barrier");
            let mut child = super::Process(
                std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "acceptance::publication_child", "--nocapture"])
                    .env("NETWORK_CHILD_ROLE", operation)
                    .env("NETWORK_CHILD_APP", &f.app)
                    .env("NETWORK_CHILD_ID", f.id.as_str())
                    .env("RUSTVELLO_POSTGRES_FAILPOINT", &point)
                    .env("RUSTVELLO_POSTGRES_FAULT", fault)
                    .env("RUSTVELLO_POSTGRES_BARRIER_FILE", &marker)
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .spawn()
                    .unwrap(),
            );
            let started = std::time::Instant::now();
            let exit = loop {
                if marker.exists() {
                    break None;
                }
                if let Some(status) = child.0.try_wait().unwrap() {
                    break Some(status);
                }
                assert!(started.elapsed() < Duration::from_secs(15), "{point}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            };
            // Kills it when it waits at the barrier.
            drop(child);
            assert_eq!(exit.is_some(), fault == "error", "{point} {fault}");
            assert!(!exit.is_some_and(|status| status.success()), "{point}");

            let committed = stage == "after_commit";
            assert_eq!(f.rows().await != before, committed, "{point} {fault}");
            if operation == "suspend" && !committed {
                f.suspend(wait_for(WaitKind::Signal, "approval", 0)).await;
            }
            // Repeated by its sender, the signal is delivered once.
            let expected = if operation == "signal" && committed {
                SignalOutcome::AlreadySent
            } else {
                SignalOutcome::Accepted
            };
            assert_eq!(f.signal("approval", "1").await, expected, "{point} {fault}");
            assert_eq!(f.count("broker_queue").await, 1, "{point} {fault}");
            assert_eq!(f.count(NOT_DUE).await, 0, "{point} {fault}");
        }
    }
}
