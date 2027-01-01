//! Suspended workflows and signals: one transaction each, no signal missed. What they
//! do is tested by the shared suite.
use super::{connect, dsn, options, route, runner, submission, Fixture, DEADLINE, POLL};
use crate::db::PostgresOptions;
use chrono::Utc;
use rustvello_core::{
    publication::{PublicationChange, SuspendPublication},
    suspension::{signal_key, SignalOutcome, WaitKind, Waiting},
};
use rustvello_proto::{
    identifiers::{InvocationId, RunnerId},
    invocation::TraceContextCarrier,
    status::InvocationStatus as Status,
};
use std::time::{Duration, Instant};

const HOUR: Duration = Duration::from_secs(3600);
const NOT_DUE: &str = "broker_queue WHERE reserved_until > clock_timestamp()";
/// The connections of this app that wait for a status row.
const IN_LINE: &str = "(SELECT DISTINCT blocked.pid \
     FROM pg_locks blocked JOIN pg_locks held ON held.pid = blocked.pid \
     WHERE NOT blocked.granted AND held.relation = 'status_records'::regclass) AS in_line";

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

#[cfg(feature = "fault-injection")]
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
        operation_timeout_ms: 60_000,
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
            let expected = i64::try_from(running.len()).unwrap();
            let started = Instant::now();
            while f.count(IN_LINE).await < expected {
                assert!(started.elapsed() < DEADLINE, "not in line");
                tokio::time::sleep(POLL).await;
            }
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
            let started = Instant::now();
            let exit = loop {
                if marker.exists() {
                    break None;
                }
                if let Some(status) = child.0.try_wait().unwrap() {
                    break Some(status);
                }
                assert!(started.elapsed() < DEADLINE, "{point}");
                tokio::time::sleep(POLL).await;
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
