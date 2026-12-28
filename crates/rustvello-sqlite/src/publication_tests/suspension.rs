//! Suspended workflows and signals: one transaction each, nothing half-written.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rustvello_core::broker::Broker;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{OrchestratorStatus, ParkedInvocation};
use rustvello_core::publication::{PublicationChange, RuntimePublication, SuspendPublication};
use rustvello_core::state_backend::{StateBackendCore, StateBackendQuery};
use rustvello_core::suspension::{get_waiting, signal_key, SignalOutcome, WaitKind, Waiting};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::TraceContextCarrier;
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::submission;
use crate::broker::SqliteBroker;
use crate::db::Database;
use crate::orchestrator::SqliteOrchestrator;
use crate::publication::SqlitePublication;
use crate::state_backend::SqliteStateBackend;

const HOUR: Duration = Duration::from_secs(3600);

fn worker() -> RunnerId {
    RunnerId::from_string("worker")
}

struct Workflow {
    db: Arc<Database>,
    publication: SqlitePublication,
    id: InvocationId,
}

impl Workflow {
    fn open(db: Database, id: InvocationId) -> Self {
        let db = Arc::new(db);
        Self {
            publication: SqlitePublication::new(Arc::clone(&db)),
            db,
            id,
        }
    }

    /// Submitted, not started.
    async fn submitted(db: Database) -> Self {
        let submission = submission();
        let workflow = Self::open(db, submission.invocation.invocation_id.clone());
        workflow.publication.submit(submission).await.unwrap();
        workflow
    }

    /// A workflow in its first attempt, and the number of that attempt.
    async fn running() -> (Self, u32) {
        let workflow = Self::submitted(Database::in_memory().unwrap()).await;
        let attempt = workflow.start().await;
        (workflow, attempt)
    }

    async fn start(&self) -> u32 {
        for status in [InvocationStatus::Pending, InvocationStatus::Running] {
            self.change(PublicationChange::Status(status))
                .await
                .unwrap();
        }
        self.publication
            .begin_execution(&self.id, &worker(), 0, &TraceContextCarrier::default())
            .await
            .unwrap()
            .attempt
    }

    async fn change(
        &self,
        change: PublicationChange,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        self.publication
            .change(&self.id, &worker(), change, false)
            .await
    }

    async fn suspend(&self, suspend: SuspendPublication) {
        self.change(PublicationChange::Suspend(suspend))
            .await
            .unwrap();
    }

    async fn signal(&self, name: &str, value: &str) -> SignalOutcome {
        self.publication
            .send_signal(&self.id, name, &value.into())
            .await
            .unwrap()
    }

    /// What a worker that polls now gets.
    async fn claim(&self) -> Option<InvocationId> {
        SqliteBroker::new(Arc::clone(&self.db))
            .retrieve_invocation_from_queue("critical", None)
            .await
            .unwrap()
    }

    async fn retries(&self) -> u32 {
        SqliteOrchestrator::new(Arc::clone(&self.db))
            .get_invocation_retries(&self.id)
            .await
            .unwrap()
    }

    async fn status(&self) -> InvocationStatus {
        SqliteOrchestrator::new(Arc::clone(&self.db))
            .get_invocation_status(&self.id)
            .await
            .unwrap()
            .status
    }

    fn state(&self) -> SqliteStateBackend {
        SqliteStateBackend::new(Arc::clone(&self.db))
    }

    /// Every row a suspension or a signal may write.
    fn rows(&self) -> Vec<String> {
        let conn = self.db.conn.lock().unwrap();
        let mut found = Vec::new();
        for sql in [
            "SELECT status || ifnull(runner_id, '') || timestamp FROM status_records ORDER BY 1",
            "SELECT status || updated_at FROM invocations ORDER BY 1",
            "SELECT status || timestamp FROM history ORDER BY id",
            "SELECT invocation_id || retry_count FROM retries ORDER BY 1",
            "SELECT data_key || data_value FROM workflow_data ORDER BY 1",
            "SELECT id || queue_name FROM broker_queue ORDER BY id",
            "SELECT queue_id || ':' || expires_at_ms FROM broker_reservations ORDER BY 1",
            "SELECT invocation_id || arg_key FROM cc_arg_pairs ORDER BY 1",
        ] {
            let mut statement = conn.prepare(sql).unwrap();
            let rows = statement
                .query_map([], |row| row.get::<_, String>(0))
                .unwrap();
            found.extend(rows.map(|row| format!("{sql}: {}", row.unwrap())));
        }
        found
    }
}

fn wait_for(kind: WaitKind, name: &str, attempt: u32) -> SuspendPublication {
    let waiting = Waiting {
        kind,
        name: name.to_owned(),
        until: None,
        since: Utc::now(),
        attempt,
    };
    SuspendPublication {
        route: submission().route,
        delay: HOUR,
        waiting: waiting.encode().unwrap(),
        signal_key: (kind == WaitKind::Signal).then(|| signal_key(name)),
    }
}

#[tokio::test]
async fn a_suspended_workflow_is_queued_for_later_and_uses_no_retry() {
    let (w, attempt) = Workflow::running().await;
    assert!(w.publication.suspends_in_transaction());
    w.suspend(wait_for(WaitKind::Sleep, "trial", attempt)).await;

    assert_eq!(w.status().await, InvocationStatus::Retry);
    assert_eq!(w.retries().await, 0);
    let history = w.state().get_history(&w.id).await.unwrap();
    assert_eq!(history.len(), 4);
    assert_eq!(
        history.last().unwrap().status_record.status,
        InvocationStatus::Retry
    );
    let waiting = get_waiting(&w.state(), &w.id, InvocationStatus::Retry)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((waiting.name.as_str(), waiting.attempt), ("trial", attempt));

    assert_eq!(w.claim().await, None);
    let (entries, due_in_ms): (i64, i64) =
        w.db.conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT COUNT(*), MAX(r.expires_at_ms) - ?1 FROM broker_queue q
             JOIN broker_reservations r ON r.queue_id = q.id",
                [Utc::now().timestamp_millis()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
    assert_eq!(entries, 1);
    let hour = i64::try_from(HOUR.as_millis()).unwrap();
    assert!((hour - 60_000..=hour).contains(&due_in_ms), "{due_in_ms}");
}

#[tokio::test]
async fn a_signal_sent_before_the_wait_makes_it_due_at_once() {
    let (w, attempt) = Workflow::running().await;
    assert_eq!(w.signal("approval", "1").await, SignalOutcome::Accepted);
    assert_eq!(w.status().await, InvocationStatus::Running);
    assert_eq!(w.claim().await, None);
    w.suspend(wait_for(WaitKind::Signal, "approval", attempt))
        .await;
    assert_eq!(w.claim().await, Some(w.id.clone()));
}

#[tokio::test]
async fn the_first_signal_wakes_the_wait_and_keeps_its_value() {
    let (w, attempt) = Workflow::running().await;
    w.suspend(wait_for(WaitKind::Signal, "approval", attempt))
        .await;
    assert_eq!(w.claim().await, None);
    assert_eq!(w.signal("approval", "1").await, SignalOutcome::Accepted);
    assert_eq!(w.signal("approval", "2").await, SignalOutcome::AlreadySent);
    assert_eq!(
        w.state()
            .get_workflow_data(&w.id, &signal_key("approval"))
            .await
            .unwrap(),
        Some(Payload::from("1"))
    );
    assert_eq!(w.claim().await, Some(w.id.clone()));
    assert_eq!(w.claim().await, None, "queued once");
    assert_eq!(w.status().await, InvocationStatus::Retry);
}

#[tokio::test]
async fn a_signal_wakes_only_the_wait_that_asks_for_it() {
    for (kind, name) in [
        (WaitKind::Signal, "payment"),
        // A sleep may have the name of a signal.
        (WaitKind::Sleep, "approval"),
    ] {
        let (w, attempt) = Workflow::running().await;
        w.suspend(wait_for(kind, name, attempt)).await;
        assert_eq!(w.signal("approval", "1").await, SignalOutcome::Accepted);
        assert_eq!(w.claim().await, None, "{kind:?} {name}");
    }
}

#[tokio::test]
async fn a_signal_does_not_shorten_the_backoff_of_a_retry() {
    let (w, attempt) = Workflow::running().await;
    let mut wait = wait_for(WaitKind::Signal, "approval", attempt);
    wait.delay = Duration::ZERO;
    w.suspend(wait).await;
    // The wait of the first attempt stays stored while the second one fails.
    let second = w.start().await;
    assert!(second > attempt);
    w.change(PublicationChange::DelayedRetry {
        route: submission().route,
        delay: HOUR,
        error: None,
    })
    .await
    .unwrap();
    assert_eq!(w.signal("approval", "1").await, SignalOutcome::Accepted);
    assert_eq!(w.claim().await, None);
    assert_eq!(w.retries().await, 1);
}

#[tokio::test]
async fn a_signal_to_a_finished_or_unknown_workflow_stores_nothing() {
    let (w, _) = Workflow::running().await;
    w.change(PublicationChange::Success("1".into()))
        .await
        .unwrap();
    let before = w.rows();
    assert_eq!(w.signal("approval", "1").await, SignalOutcome::Finished);
    let unknown = InvocationId::new();
    assert!(matches!(
        w.publication
            .send_signal(&unknown, "approval", &"1".into())
            .await,
        Err(RustvelloError::InvocationNotFound { invocation_id }) if invocation_id == unknown
    ));
    assert_eq!(w.rows(), before);
}

#[tokio::test]
async fn only_the_owner_of_the_run_suspends_it() {
    let (w, attempt) = Workflow::running().await;
    let suspend = || PublicationChange::Suspend(wait_for(WaitKind::Signal, "approval", attempt));
    let before = w.rows();
    assert!(matches!(
        w.publication
            .change(&w.id, &RunnerId::from_string("replaced"), suspend(), false)
            .await,
        Err(RustvelloError::OwnershipViolation { .. })
    ));
    assert_eq!(w.rows(), before);
    w.change(PublicationChange::Recover {
        status: InvocationStatus::RunningRecovery,
        stale_after_seconds: 0,
        route: submission().route,
    })
    .await
    .unwrap()
    .unwrap();
    let before = w.rows();
    assert!(w.change(suspend()).await.is_err(), "recovered meanwhile");
    assert_eq!(w.rows(), before);
}

#[tokio::test]
async fn a_suspended_workflow_gives_its_place_to_a_parked_run() {
    let mut first = submission();
    first.cc_arguments = Some(SerializedArguments::new());
    let w = Workflow::open(
        Database::in_memory().unwrap(),
        first.invocation.invocation_id.clone(),
    );
    w.publication.submit(first).await.unwrap();
    let attempt = w.start().await;
    let second = submission();
    let (parked, task) = (
        second.invocation.invocation_id.clone(),
        second.call.task_id.clone(),
    );
    w.publication.submit(second).await.unwrap();
    let record = ParkedInvocation::new(parked.clone(), task, None, 1, "critical", 8.0);
    w.publication
        .change(&parked, &worker(), PublicationChange::Park(record), false)
        .await
        .unwrap();
    assert_eq!(w.claim().await, None);

    w.suspend(wait_for(WaitKind::Sleep, "trial", attempt)).await;
    assert_eq!(w.claim().await, Some(parked));
}

#[tokio::test]
async fn a_failed_write_undoes_the_whole_suspension_or_signal() {
    for (operation, write) in [
        ("suspend", "INSERT ON history"),
        ("suspend", "INSERT ON workflow_data"),
        ("suspend", "INSERT ON broker_queue"),
        ("suspend", "INSERT ON broker_reservations"),
        ("signal", "INSERT ON workflow_data"),
        ("signal", "DELETE ON broker_reservations"),
    ] {
        let (w, attempt) = Workflow::running().await;
        let wait = wait_for(WaitKind::Signal, "approval", attempt);
        if operation == "signal" {
            w.suspend(wait.clone()).await;
        }
        let before = w.rows();
        w.db.conn
            .lock()
            .unwrap()
            .execute_batch(&format!(
                "CREATE TRIGGER reject_write BEFORE {write} \
                 BEGIN SELECT RAISE(ABORT, 'disk write fixture'); END"
            ))
            .unwrap();
        let refused = if operation == "signal" {
            w.publication
                .send_signal(&w.id, "approval", &"1".into())
                .await
                .is_err()
        } else {
            w.change(PublicationChange::Suspend(wait.clone()))
                .await
                .is_err()
        };
        assert!(refused, "{operation}: {write}");
        assert_eq!(w.rows(), before, "{operation}: {write}");

        w.db.conn
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER reject_write")
            .unwrap();
        if operation == "suspend" {
            w.suspend(wait).await;
        }
        w.signal("approval", "1").await;
        assert_eq!(w.claim().await, Some(w.id.clone()));
    }
}

/// Failpoints are read from the environment, so each one gets a process.
#[cfg(feature = "fault-injection")]
mod failpoints {
    use super::*;

    const FILE: &str = "SUSPENSION_FAULT_FILE";
    const OPERATION: &str = "SUSPENSION_FAULT_OPERATION";
    const ID: &str = "SUSPENSION_FAULT_ID";

    #[tokio::test]
    async fn child() {
        let Ok(file) = std::env::var(FILE) else {
            return;
        };
        let id = InvocationId::from_string(std::env::var(ID).unwrap());
        let w = Workflow::open(Database::open(file, "test").unwrap(), id);
        let failed = if std::env::var(OPERATION).unwrap() == "signal" {
            w.publication
                .send_signal(&w.id, "approval", &"1".into())
                .await
                .is_err()
        } else {
            let wait = wait_for(WaitKind::Signal, "approval", 0);
            w.change(PublicationChange::Suspend(wait)).await.is_err()
        };
        assert!(failed, "the failpoint was not reached");
    }

    #[tokio::test]
    async fn an_error_at_each_failpoint_leaves_all_or_nothing() {
        let suspend: &[&str] = &[
            "before_begin",
            "status_history",
            "waiting",
            "queue",
            "before_commit",
            "after_commit",
        ];
        let signal: &[&str] = &["before_begin", "stored", "before_commit", "after_commit"];
        for (operation, stages) in [("suspend", suspend), ("signal", signal)] {
            for stage in stages {
                let point = format!("{operation}.{stage}");
                let dir = tempfile::tempdir().unwrap();
                let file = dir.path().join("db.sqlite");
                let w = Workflow::submitted(Database::open(&file, "test").unwrap()).await;
                assert_eq!(w.start().await, 0);
                if operation == "signal" {
                    w.suspend(wait_for(WaitKind::Signal, "approval", 0)).await;
                }
                let before = w.rows();
                let child = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "publication_tests::suspension::failpoints::child",
                        "--nocapture",
                    ])
                    .env(FILE, &file)
                    .env(OPERATION, operation)
                    .env(ID, w.id.as_str())
                    .env("RUSTVELLO_SQLITE_FAILPOINT", &point)
                    .env("RUSTVELLO_SQLITE_FAULT", "error")
                    .stdout(std::process::Stdio::null())
                    .status()
                    .unwrap();
                assert!(child.success(), "{point}");

                let committed = *stage == "after_commit";
                assert_eq!(w.rows() != before, committed, "{point}");
                if operation == "suspend" && !committed {
                    w.suspend(wait_for(WaitKind::Signal, "approval", 0)).await;
                }
                // Repeated by its sender, the signal is delivered once.
                let repeated = w.signal("approval", "1").await;
                let expected = if operation == "signal" && committed {
                    SignalOutcome::AlreadySent
                } else {
                    SignalOutcome::Accepted
                };
                assert_eq!(repeated, expected, "{point}");
                assert_eq!(w.claim().await, Some(w.id.clone()), "{point}");
                assert_eq!(w.claim().await, None, "{point}");
            }
        }
    }
}
