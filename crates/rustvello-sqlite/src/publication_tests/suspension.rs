//! Suspended workflows and signals: one transaction each, nothing half-written. What
//! they promise is in the shared suite.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rustvello_core::broker::Broker;
use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_core::publication::{PublicationChange, RuntimePublication, SuspendPublication};
use rustvello_core::suspension::{signal_key, SignalOutcome, WaitKind, Waiting};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::TraceContextCarrier;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::submission;
use crate::broker::SqliteBroker;
use crate::db::Database;
use crate::publication::SqlitePublication;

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
