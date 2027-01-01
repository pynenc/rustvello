//! Proof of what the guarantee matrix says about MongoDB as a replica set.
//!
//! `make test-fault-mongo` runs it and names two disposable servers:
//! `RUSTVELLO_MONGODB_URI`, a replica set of one node that ends open transactions
//! after 3 s, and `RUSTVELLO_MONGODB_STANDALONE_URI`. Each test says which mistake
//! in the code it would catch.
#![cfg(feature = "fault-injection")]

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures_util::TryStreamExt;
use mongodb::bson::{doc, DateTime, Document};

use rustvello_core::broker::{Broker, Delivery};
use rustvello_core::error::{RustvelloError, TaskError};
use rustvello_core::orchestrator::{
    OrchestratorConcurrency, OrchestratorStatus, ParkedInvocation, PLACE_GRACE,
};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
    SuspendPublication,
};
use rustvello_core::state_backend::StateBackendCore;
use rustvello_core::suspension::{signal_key, WaitKind, Waiting};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{
    ExecutionAttemptIdentity, InvocationDTO, TraceContextCarrier, WorkflowIdentity,
};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus as Status};
use rustvello_test_suite::whole::WholeState;

use crate::databases::TestDatabase;
use crate::orchestrator::upgrade::adopt_listed_runs;
use crate::prelude::*;

mod abandoned;
mod kills;
mod races;
mod rate;
mod suites;

const HOUR: Duration = Duration::from_secs(3600);

fn replica_set() -> String {
    std::env::var("RUSTVELLO_MONGODB_URI").expect("use make test-fault-mongo")
}

fn standalone() -> String {
    std::env::var("RUSTVELLO_MONGODB_STANDALONE_URI").expect("use make test-fault-mongo")
}

fn new_db() -> String {
    format!("proof_{}", RunnerId::new())
}

fn owner() -> RunnerId {
    RunnerId::from_string("owner")
}

fn replacement() -> RunnerId {
    RunnerId::from_string("replacement")
}

/// One run of an app, with its own queue and its own task, so that many of them
/// share a database and nothing else. The task has one place.
struct Fixture {
    uri: String,
    /// Name of the database, and of the application on the server.
    db: String,
    pool: Arc<MongoPool>,
    control: MongoOrchestrator,
    state: MongoStateBackend,
    broker: MongoBroker,
    id: InvocationId,
    /// `None` when the caller has the database.
    lease: Option<Arc<TestDatabase>>,
}

impl Fixture {
    async fn open(uri: String, db: String, id: InvocationId) -> Self {
        let pool = Arc::new(MongoPool::with_exact_database(&uri, &db, None));
        pool.connect().await.unwrap();
        Self::on(pool, uri, db, id)
    }

    fn on(pool: Arc<MongoPool>, uri: String, db: String, id: InvocationId) -> Self {
        Self {
            uri,
            db,
            control: MongoOrchestrator::new(Arc::clone(&pool)),
            state: MongoStateBackend::new(Arc::clone(&pool)),
            broker: MongoBroker::new(Arc::clone(&pool)),
            pool,
            id,
            lease: None,
        }
    }

    /// In a database that no other test uses now.
    async fn leased(uri: String) -> Self {
        let database = TestDatabase::lease(&uri).await;
        let mut f = Self::open(uri, database.name.clone(), InvocationId::new()).await;
        f.lease = Some(Arc::new(database));
        f
    }

    /// In such a database on the replica set.
    async fn new() -> Self {
        let f = Self::leased(replica_set()).await;
        assert!(f.pool.transactions(), "the server must be a replica set");
        f
    }

    /// Another run in the same database.
    fn another(&self) -> Self {
        let (uri, db) = (self.uri.clone(), self.db.clone());
        let mut other = Self::on(Arc::clone(&self.pool), uri, db, InvocationId::new());
        other.lease = self.lease.clone();
        other
    }

    fn publication(&self) -> Arc<dyn RuntimePublication> {
        self.control.runtime_publication().unwrap()
    }

    fn task(&self) -> TaskId {
        TaskId::new("proof", format!("t{}", self.id.as_str().replace('-', "")))
    }

    fn route(&self) -> PublicationRoute {
        PublicationRoute {
            queue: self.id.as_str().to_owned(),
            priority: 7.0,
        }
    }

    /// A run of this task on this queue: this one, or an item of a block.
    fn submission_of(&self, id: InvocationId) -> SubmissionPublication {
        let task = self.task();
        let call = CallDTO::new(task.clone(), SerializedArguments::default());
        let mut invocation = InvocationDTO::new(id.clone(), task.clone(), call.call_id.clone());
        invocation.workflow = Some(WorkflowIdentity {
            workflow_id: id,
            workflow_type: task,
            depth: 1,
            parent_id: Some(InvocationId::from_string("outer-workflow")),
        });
        SubmissionPublication {
            invocation,
            call,
            runner_id: owner(),
            runner_context: None,
            workflow_root: true,
            cc_arguments: None,
            rate: None,
            route: self.route(),
        }
    }

    fn submission(&self) -> SubmissionPublication {
        self.submission_of(self.id.clone())
    }

    fn block(&self) -> Vec<SubmissionPublication> {
        (0..3)
            .map(|n| self.submission_of(InvocationId::from_string(format!("{}-{n}", self.id))))
            .collect()
    }

    async fn submit(&self) {
        let new = self.publication().submit(self.submission()).await.unwrap();
        assert!(new, "a new run");
    }

    /// Change the run as `runner`; it must be possible.
    async fn change_as(&self, runner: &RunnerId, change: PublicationChange) {
        self.publication()
            .change(&self.id, runner, change, true)
            .await
            .unwrap()
            .expect("changed");
    }

    async fn change(&self, change: PublicationChange) {
        self.change_as(&owner(), change).await;
    }

    /// Submitted, with its place, and running.
    async fn seed_running(&self) {
        self.submit().await;
        assert!(self.take(&self.id).await);
        self.change(PublicationChange::Status(Status::Pending))
            .await;
        self.change(PublicationChange::Status(Status::Running))
            .await;
    }

    async fn begin(&self, runner: &RunnerId) -> ExecutionAttemptIdentity {
        self.publication()
            .begin_execution(&self.id, runner, 0, &TraceContextCarrier::default())
            .await
            .unwrap()
    }

    /// What a worker that polls now gets.
    async fn deliver(&self) -> Option<Delivery> {
        self.broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, self.id.as_str())
            .await
            .unwrap()
    }

    /// Ask for the only place of the task, or renew it.
    async fn take(&self, run: &InvocationId) -> bool {
        self.control
            .try_acquire_concurrency_slot(run, &self.task(), &one_place(), None)
            .await
            .unwrap()
    }

    /// Whether a run that has no place yet could take one now.
    async fn place_is_free(&self) -> bool {
        let stranger = InvocationId::new();
        let free = self.take(&stranger).await;
        self.leave(&stranger).await;
        free
    }

    async fn leave(&self, run: &InvocationId) {
        self.control
            .remove_from_concurrency_index(run)
            .await
            .unwrap();
    }

    /// End attempt `attempt` until the signal `go` arrives, for an hour at most.
    fn suspension(&self, attempt: u32) -> PublicationChange {
        let waiting = Waiting {
            kind: WaitKind::Signal,
            name: "go".into(),
            until: None,
            since: Utc::now(),
            attempt,
        };
        PublicationChange::Suspend(SuspendPublication {
            route: self.route(),
            delay: HOUR,
            waiting: waiting.encode().unwrap(),
            signal_key: Some(signal_key("go")),
        })
    }

    fn recovery(&self, status: Status, stale_after_seconds: u64) -> PublicationChange {
        PublicationChange::Recover {
            status,
            stale_after_seconds,
            route: self.route(),
        }
    }

    fn parked(&self) -> ParkedInvocation {
        let queue = self.id.as_str();
        ParkedInvocation::new(self.id.clone(), self.task(), None, 1, queue, 7.0)
    }

    /// Wake parked runs as the engine does: after a release, after a park, and in
    /// each maintenance pass.
    async fn wake(&self) -> usize {
        let mut woken = 0;
        while let Some(parked) = self
            .control
            .wake_next_parked(&self.task(), "")
            .await
            .unwrap()
        {
            let reroute = PublicationChange::Reroute(self.route());
            self.publication()
                .change(&parked.invocation_id, &replacement(), reroute, false)
                .await
                .unwrap();
            woken += 1;
        }
        woken
    }

    /// Let the time pass that a lost place is left alone, and take it back.
    async fn release_stale_place(&self) {
        let grace = i64::try_from(PLACE_GRACE.as_millis()).unwrap();
        let before = DateTime::from_millis(DateTime::now().timestamp_millis() - 2 * grace);
        self.collection("orch_admission")
            .await
            .update_one(
                doc! { "_id": self.task().to_string() },
                doc! { "$set": { "places.$[].at": before } },
            )
            .await
            .unwrap();
        self.control
            .release_stale_places(PLACE_GRACE, 1000)
            .await
            .unwrap();
    }

    async fn collection(&self, name: &str) -> mongodb::Collection<Document> {
        self.pool.db().await.unwrap().collection(name)
    }

    async fn count(&self, collection: &str, filter: Document) -> u64 {
        self.collection(collection)
            .await
            .count_documents(filter)
            .await
            .unwrap()
    }

    /// Queue entries of the run, whether due or not.
    async fn queued(&self) -> u64 {
        let own = doc! { "invocation_id": self.id.as_str() };
        self.count("broker_queue", own).await
    }

    /// Queue entries of the run that a worker would get now.
    async fn due(&self) -> u64 {
        let due = doc! {
            "invocation_id": self.id.as_str(),
            "not_before": { "$lte": DateTime::now() },
        };
        self.count("broker_queue", due).await
    }

    /// End a delivery lease, or a delay: the entry is due now.
    async fn make_due(&self) {
        self.collection("broker_queue")
            .await
            .update_many(
                doc! { "invocation_id": self.id.as_str() },
                doc! { "$set": { "not_before": DateTime::from_millis(0) } },
            )
            .await
            .unwrap();
    }

    async fn status(&self) -> Status {
        self.control
            .get_invocation_status(&self.id)
            .await
            .unwrap()
            .status
    }

    async fn history(&self) -> Vec<Status> {
        let mut history = self.state.get_history(&self.id).await.unwrap();
        history.sort_by_key(|entry| entry.status_record.timestamp);
        history
            .into_iter()
            .map(|entry| entry.status_record.status)
            .collect()
    }

    /// Every step is in the history, once: each follows from the one before.
    async fn assert_history_is_complete(&self, what: &str) {
        let history = self.history().await;
        assert_eq!(history.first(), Some(&Status::Registered), "{what}");
        assert_eq!(history.last(), Some(&self.status().await), "{what}");
        for step in history.windows(2) {
            assert!(
                step[0].valid_transitions().contains(&step[1]),
                "{what}: {history:?}"
            );
        }
    }

    /// Every document that belongs to this run alone, as text.
    async fn documents(&self) -> Vec<String> {
        let mut found = Vec::new();
        for (collection, field) in [
            ("orch_submissions", "_id"),
            ("orch_status", "_id"),
            ("orch_retries", "_id"),
            ("orch_parked", "_id"),
            ("orch_waiters", "_id"),
            ("orch_auto_purge", "_id"),
            ("state_invocations", "_id"),
            ("state_results", "_id"),
            ("state_errors", "_id"),
            ("state_workflow_runs", "_id"),
            ("state_workflow_data", "workflow_id"),
            ("state_history", "invocation_id"),
            ("broker_queue", "invocation_id"),
        ] {
            // The items of a block have the ID of the fixture as prefix.
            let own = doc! { field: { "$regex": format!("^{}", self.id) } };
            let documents: Vec<Document> = self
                .collection(collection)
                .await
                .find(own)
                .sort(doc! { "_id": 1 })
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            found.extend(documents.iter().map(|d| format!("{collection}: {d}")));
        }
        found
    }

    /// The run is not lost: a new worker gets it from its queue and ends it, the
    /// history has every step, and the place is free afterwards.
    async fn run_to_the_end(&self, what: &str) {
        let worker = replacement();
        let delivery = self
            .deliver()
            .await
            .unwrap_or_else(|| panic!("{what}: lost"));
        assert_eq!(delivery.invocation_id, self.id, "{what}");
        assert!(self.take(&self.id).await, "{what}: no place");
        self.publication()
            .claim_delivered(&self.id, &worker, delivery.entry.expect("an entry"))
            .await
            .unwrap_or_else(|error| panic!("{what}: {error}"));
        self.change_as(&worker, PublicationChange::Status(Status::Running))
            .await;
        self.end_as(&worker, what).await;
    }

    async fn end_as(&self, worker: &RunnerId, what: &str) {
        self.change_as(worker, PublicationChange::Success("\"end\"".into()))
            .await;
        assert_eq!(self.status().await, Status::Success, "{what}");
        assert_eq!(self.queued().await, 0, "{what}: left in the queue");
        self.assert_history_is_complete(what).await;
        assert!(self.place_is_free().await, "{what}: place kept");
    }
}

fn one_place() -> TaskConfig {
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);
    config
}

fn failure() -> TaskError {
    TaskError {
        error_type: "Failure".into(),
        message: "exact error".into(),
        traceback: Some("exact traceback".into()),
    }
}

/// Catches a result, an error or a new attempt accepted from a worker whose run
/// was given to another one, and two recoveries of the same dead worker.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_replaced_worker_can_change_nothing() {
    let f = Fixture::new().await;
    f.seed_running().await;
    let first = f.begin(&owner()).await;
    let recover = || f.recovery(Status::RunningRecovery, 0);
    let publication = f.publication();
    let (one, two) = (RunnerId::from_string("one"), RunnerId::from_string("two"));
    let (one, two) = tokio::join!(
        publication.change(&f.id, &one, recover(), false),
        publication.change(&f.id, &two, recover(), false),
    );
    let recovered = [one.unwrap(), two.unwrap()];
    assert_eq!(recovered.iter().flatten().count(), 1);
    assert_eq!(f.status().await, Status::Rerouted);
    assert_eq!(f.queued().await, 1);

    let worker = replacement();
    f.change_as(&worker, PublicationChange::Status(Status::Pending))
        .await;
    f.change_as(&worker, PublicationChange::Status(Status::Running))
        .await;
    let second = f.begin(&worker).await;
    assert_eq!(
        second.previous_attempt_trace_context,
        first.execution_trace_context
    );
    let before = f.documents().await;
    let (stale, trace) = (owner(), TraceContextCarrier::default());
    let late = publication.begin_execution(&f.id, &stale, 0, &trace);
    assert!(late.await.is_err());
    for change in [
        PublicationChange::Success("\"stale\"".into()),
        PublicationChange::Failure(failure()),
        PublicationChange::Retry {
            route: f.route(),
            error: None,
        },
    ] {
        let late = publication.change(&f.id, &stale, change, true).await;
        assert!(
            matches!(late, Err(RustvelloError::OwnershipViolation { .. })),
            "{late:?}"
        );
    }
    let (result, error) = (Payload::from("\"stale\""), failure());
    let late = f.state.store_result_for_runner(&f.id, &result, &stale);
    assert!(late.await.is_err());
    let late = f.state.store_error_for_runner(&f.id, &error, &stale);
    assert!(late.await.is_err());
    assert_eq!(f.documents().await, before);
    f.end_as(&worker, "replaced").await;
}

/// Documents as 0.16 wrote them. Catches a claim or a recovery that needs a field
/// only this version writes, and an ID that is submitted a second time.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn runs_of_an_old_version_go_on() {
    let base = Fixture::new().await;
    for status in [Status::Registered, Status::Pending, Status::Running] {
        let f = base.another();
        let what = format!("old {status}");
        let submission = f.submission();
        let (run, call) = (&submission.invocation, &submission.call);
        let mut statuses = vec![Status::Registered];
        statuses.extend((status != Status::Registered).then_some(Status::Pending));
        statuses.extend((status == Status::Running).then_some(Status::Running));
        let mut last = Document::new();
        for (minute, status) in (0..).zip(statuses) {
            let at = Utc::now() - chrono::TimeDelta::minutes(10 - minute);
            let record = rustvello_proto::status::InvocationStatusRecord {
                status,
                timestamp: at,
                runner_id: (status != Status::Registered).then(owner),
            };
            last = doc! {
                "record": serde_json::to_string(&record).unwrap(),
                "status_name": status.to_string(),
                "runner_id": record.runner_id.as_ref().map(ToString::to_string),
            };
            let entry =
                rustvello_proto::invocation::InvocationHistory::new(f.id.clone(), record, None);
            let entry = doc! {
                "invocation_id": f.id.as_str(),
                "runner_id": owner().as_str(),
                "timestamp": DateTime::from_millis(at.timestamp_millis()),
                "data": serde_json::to_string(&entry).unwrap(),
            };
            let history = f.collection("state_history").await;
            history.insert_one(entry).await.unwrap();
        }
        last.insert("_id", f.id.as_str());
        last.insert("task_id", f.task().to_string());
        last.insert("call_id", call.call_id.to_string());
        let mut old = vec![
            ("orch_status", last),
            (
                "state_invocations",
                doc! {
                    "_id": f.id.as_str(),
                    "data": serde_json::to_string(run).unwrap(),
                    "call_id": call.call_id.to_string(),
                    "workflow_id": f.id.as_str(),
                    "parent_invocation_id": mongodb::bson::Bson::Null,
                },
            ),
            (
                "state_calls",
                doc! {
                    "_id": call.call_id.to_string(),
                    "task_id": f.task().to_string(),
                    "arguments": [],
                },
            ),
        ];
        if status == Status::Registered {
            old.push((
                "broker_queue",
                doc! {
                    "invocation_id": f.id.as_str(),
                    "task_id": f.task().to_string(),
                    "queue_name": f.id.as_str(),
                    "priority": 7.0,
                    "not_before": DateTime::from_millis(0),
                },
            ));
        } else {
            // The place of a task-level limit, in the list of the old workers.
            old.push((
                "orch_concurrency",
                doc! {
                    "_id": format!("{}\x1f\x1f", f.task()),
                    "invocations": [f.id.as_str()],
                },
            ));
        }
        for (collection, document) in old {
            let collection = f.collection(collection).await;
            collection.insert_one(document).await.unwrap();
        }
        // As the first process of the new version does when it connects.
        let db = f.pool.db().await.unwrap();
        adopt_listed_runs(&db).await.unwrap();

        assert!(f.publication().submit(submission).await.is_err(), "{what}");
        let recovery = match status {
            Status::Pending => Some(Status::PendingRecovery),
            Status::Running => Some(Status::RunningRecovery),
            _ => None,
        };
        if let Some(recovery) = recovery {
            assert!(!f.place_is_free().await, "{what}: its place");
            f.change_as(&replacement(), f.recovery(recovery, 60)).await;
        }
        f.run_to_the_end(&what).await;
    }
}

/// The statements of `operation`, as the server's profiler describes them.
async fn profile(f: &Fixture, operation: impl AsyncFnOnce()) -> Vec<Document> {
    let client = mongodb::Client::with_uri_str(&f.uri).await.unwrap();
    let db = client.database(&f.db);
    db.run_command(doc! { "profile": 2 }).await.unwrap();
    operation().await;
    db.run_command(doc! { "profile": 0 }).await.unwrap();
    let log = db.collection::<Document>("system.profile");
    // A write is logged a second time as a command of the whole database.
    let statements = log
        .find(doc! { "ns": { "$not": { "$regex": "\\.(\\$cmd|system\\.profile)$" } } })
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    log.drop().await.unwrap();
    statements
}

async fn statements(f: &Fixture, operation: impl AsyncFnOnce()) -> u64 {
    profile(f, operation).await.len() as u64
}

/// Catches a statement per run in a block, and one added to the common steps.
/// Commits are not counted: they go to another database.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn the_statements_of_each_step_are_few() {
    let f = Fixture::new().await;
    let submit = statements(&f, async || f.submit().await).await;
    let block: Vec<SubmissionPublication> = (0..200)
        .map(|_| f.submission_of(InvocationId::new()))
        .collect();
    let other = f.another();
    let many = statements(&f, async || {
        other.publication().submit_block(block).await.unwrap();
    })
    .await;
    let entry = f.collection("broker_queue").await;
    entry
        .delete_many(doc! { "invocation_id": { "$ne": f.id.as_str() } })
        .await
        .unwrap();
    let delivery = f.deliver().await.unwrap();
    let claim = statements(&f, async || {
        f.publication()
            .claim_delivered(&f.id, &owner(), delivery.entry.unwrap())
            .await
            .unwrap();
    })
    .await;
    f.change(PublicationChange::Status(Status::Running)).await;
    let success = statements(&f, async || {
        f.change(PublicationChange::Success("1".into())).await;
    })
    .await;
    println!("STATEMENTS submit={submit} block={many} claim={claim} success={success}");
    // Zero would mean that the profiler saw nothing.
    assert!((3..=9).contains(&submit), "submit: {submit}");
    assert!(many <= submit + 4, "a block of 200: {many}");
    assert!((2..=4).contains(&claim), "claim: {claim}");
    assert!((3..=10).contains(&success), "success: {success}");
}
