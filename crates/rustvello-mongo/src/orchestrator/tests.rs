use std::sync::Arc;

use chrono::{DateTime, TimeDelta, Utc};
use futures_util::TryStreamExt;
use mongodb::bson::{doc, Document};
use rustvello_core::broker::{Broker, Delivery, DEFAULT_QUEUE};
use rustvello_core::error::{RustvelloError, TaskError};
use rustvello_core::orchestrator::{OrchestratorConcurrency, OrchestratorStatus, ParkedInvocation};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
    MAX_SUBMIT_BLOCK,
};
use rustvello_core::state_backend::{StateBackendCore, StateBackendQuery};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus, InvocationStatusRecord};
use rustvello_test_suite::whole::WholeState;

use super::concurrency::place_of;
use super::{
    deserialize_record, serialize_record, MongoOrchestrator, ADMISSION_COL, CC_COL, HEARTBEAT_COL,
    INTENTS_COL, PARKED_COL, STATUS_COL, TURNS_COL, WAITERS_COL,
};
use crate::broker::{MongoBroker, QUEUE_COL};
use crate::connection::{testing, MongoPool};
use crate::fence;
use crate::page::date;
use crate::state_backend::{
    result_fields, sweep_unused_calls, workflow_data_id, MongoStateBackend, CALL_COL, HISTORY_COL,
    INV_COL, RESULT_COL, WF_DATA_COL,
};

#[test]
fn serialize_deserialize_record_roundtrip() {
    let record = InvocationStatusRecord {
        status: InvocationStatus::Running,
        timestamp: Utc::now(),
        runner_id: Some(RunnerId::new()),
    };
    let json = serialize_record(&record).unwrap();
    let decoded = deserialize_record(&json).unwrap();
    assert_eq!(decoded.status, record.status);
    assert!(decoded.runner_id.is_some());
}

#[test]
fn deserialize_bad_json_returns_serialization_error() {
    let result = deserialize_record("{invalid}");
    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        RustvelloError::Serialization { .. }
    ));
}

#[test]
fn collection_names_are_distinct() {
    let cols = [
        STATUS_COL,
        WAITERS_COL,
        CC_COL,
        HEARTBEAT_COL,
        ADMISSION_COL,
        PARKED_COL,
        INTENTS_COL,
        TURNS_COL,
        MongoOrchestrator::RETRIES_COL,
    ];
    for (i, a) in cols.iter().enumerate() {
        for (j, b) in cols.iter().enumerate() {
            if i != j {
                assert_ne!(a, b, "collection names at {i} and {j} collide");
            }
        }
    }
}

fn task() -> TaskId {
    TaskId::new("shop", "order")
}

fn route() -> PublicationRoute {
    PublicationRoute {
        queue: DEFAULT_QUEUE.into(),
        priority: 0.0,
    }
}

/// The attempt failed; the next one comes at once.
fn retry() -> PublicationChange {
    PublicationChange::Retry {
        route: route(),
        error: None,
    }
}

/// A run without arguments: all of them share one call.
fn submission(id: &InvocationId) -> SubmissionPublication {
    let call = CallDTO::new(task(), SerializedArguments::new());
    SubmissionPublication {
        invocation: InvocationDTO::new(id.clone(), task(), call.call_id.clone()),
        call,
        runner_id: RunnerId::from_string("producer"),
        runner_context: None,
        workflow_root: false,
        cc_arguments: None,
        route: route(),
        rate: None,
    }
}

/// The backends of one application, on a server with transactions.
struct App {
    pool: Arc<MongoPool>,
    control: MongoOrchestrator,
    state: MongoStateBackend,
    broker: MongoBroker,
    publication: Arc<dyn RuntimePublication>,
    worker: RunnerId,
}

impl App {
    fn new(pool: &Arc<MongoPool>) -> Self {
        let control = MongoOrchestrator::new(Arc::clone(pool));
        let publication = control
            .runtime_publication()
            .expect("these tests need a replica set");
        Self {
            pool: Arc::clone(pool),
            control,
            state: MongoStateBackend::new(Arc::clone(pool)),
            broker: MongoBroker::new(Arc::clone(pool)),
            publication,
            worker: RunnerId::from_string("worker"),
        }
    }

    async fn collection(&self, name: &str) -> mongodb::Collection<Document> {
        self.pool.db().await.unwrap().collection(name)
    }

    async fn count(&self, name: &str) -> u64 {
        self.collection(name)
            .await
            .count_documents(doc! {})
            .await
            .unwrap()
    }

    async fn submit(&self) -> InvocationId {
        let id = InvocationId::new();
        assert!(self.publication.submit(submission(&id)).await.unwrap());
        id
    }

    async fn deliver(&self) -> Delivery {
        self.broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, DEFAULT_QUEUE)
            .await
            .unwrap()
            .expect("an entry is due")
    }

    async fn change(
        &self,
        id: &InvocationId,
        change: PublicationChange,
    ) -> Option<InvocationStatusRecord> {
        self.publication
            .change(id, &self.worker, change, false)
            .await
            .unwrap()
    }

    async fn set(&self, id: &InvocationId, status: InvocationStatus) {
        self.change(id, PublicationChange::Status(status)).await;
    }

    async fn history(&self, id: &InvocationId) -> Vec<InvocationStatus> {
        let history = self.state.get_history(id).await.unwrap();
        history
            .iter()
            .map(|entry| entry.status_record.status)
            .collect()
    }

    async fn stored_status(&self, id: &InvocationId) -> Document {
        self.collection(STATUS_COL)
            .await
            .find_one(doc! { "_id": id.as_str() })
            .await
            .unwrap()
            .unwrap()
    }

    /// Make the shared call look as if it was last used an hour ago.
    async fn age_calls(&self) {
        let then: DateTime<Utc> = Utc::now() - TimeDelta::hours(1);
        let then = mongodb::bson::DateTime::from_millis(then.timestamp_millis());
        self.collection(CALL_COL)
            .await
            .update_many(doc! {}, doc! { "$set": { "used_at": then } })
            .await
            .unwrap();
    }

    async fn sweep_calls(&self) {
        sweep_unused_calls(&self.pool.db().await.unwrap())
            .await
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_repeated_submission_changes_nothing() {
    let (_server, pool) = testing::pool().await;
    let app = App::new(&pool);
    let id = app.submit().await;
    assert!(!app.publication.submit(submission(&id)).await.unwrap());
    assert_eq!(app.count(QUEUE_COL).await, 1);
    assert_eq!(app.history(&id).await, [InvocationStatus::Registered]);

    let mut changed = submission(&id);
    changed.route.priority = 8.0;
    let refused = app.publication.submit(changed).await.unwrap_err();
    assert!(refused.to_string().contains("different content"));

    // Its status is gone, but not its other records.
    app.control.remove_invocation(&id).await.unwrap();
    assert_eq!(app.count(QUEUE_COL).await, 0);
    let refused = app.publication.submit(submission(&id)).await.unwrap_err();
    assert!(refused.to_string().contains("legacy"));

    let id = app.submit().await;
    app.state.purge().await.unwrap();
    app.control.purge().await.unwrap();
    let refused = app.publication.submit(submission(&id)).await.unwrap_err();
    assert!(refused.to_string().contains("was removed"));
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_full_block_keeps_its_order_and_is_all_or_nothing() {
    let (_server, pool) = testing::pool().await;
    let app = App::new(&pool);
    let ids: Vec<InvocationId> = (0..MAX_SUBMIT_BLOCK).map(|_| InvocationId::new()).collect();
    let block: Vec<_> = ids.iter().map(submission).collect();
    let created = app.publication.submit_block(block.clone()).await.unwrap();
    assert_eq!(created, vec![true; MAX_SUBMIT_BLOCK]);
    let entries: Vec<Document> = app
        .collection(QUEUE_COL)
        .await
        .find(doc! {})
        .sort(doc! { "_id": 1 })
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let queued: Vec<&str> = entries
        .iter()
        .map(|entry| entry.get_str("invocation_id").unwrap())
        .collect();
    let expected: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
    assert_eq!(queued, expected);

    let fresh = submission(&InvocationId::new());
    let mut changed = block[1].clone();
    changed.route.priority = 1.0;
    let mixed = vec![block[0].clone(), fresh.clone(), changed];
    assert!(app.publication.submit_block(mixed).await.is_err());
    assert_eq!(app.count(INV_COL).await, MAX_SUBMIT_BLOCK as u64);

    let mixed = vec![block[0].clone(), fresh, block[1].clone()];
    let created = app.publication.submit_block(mixed).await.unwrap();
    assert_eq!(created, [false, true, false]);
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_purge_leaves_the_call_of_a_submission_that_is_not_visible_yet() {
    let (_server, pool) = testing::pool().await;
    let app = App::new(&pool);
    let call = submission(&InvocationId::new()).call.call_id;

    // Used a moment ago: another submission may be about to commit.
    let first = app.submit().await;
    app.state.purge_invocation(&first).await.unwrap();
    app.sweep_calls().await;
    assert!(app.state.get_call(&call).await.is_ok());

    // A submission protects an old call again.
    app.age_calls().await;
    let second = app.submit().await;
    app.sweep_calls().await;
    app.state.purge_invocation(&second).await.unwrap();
    assert!(app.state.get_call(&call).await.is_ok());

    // An old call goes with its last run, not before.
    let third = app.submit().await;
    let fourth = app.submit().await;
    app.age_calls().await;
    app.state.purge_invocation(&third).await.unwrap();
    assert!(app.state.get_call(&call).await.is_ok());
    app.state.purge_invocation(&fourth).await.unwrap();
    assert!(app.state.get_call(&call).await.is_err());

    // One that was too young then goes with a later sweep.
    let last = app.submit().await;
    app.state.purge_invocation(&last).await.unwrap();
    app.age_calls().await;
    app.sweep_calls().await;
    assert!(app.state.get_call(&call).await.is_err());
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_retry_is_only_taken_with_its_current_entry() {
    let (_server, pool) = testing::pool().await;
    let app = App::new(&pool);
    let id = app.submit().await;
    let old = app.deliver().await.entry.expect("the entry is kept");
    let claim = |entry| app.publication.claim_delivered(&id, &app.worker, entry);
    let record = claim(old).await.unwrap().unwrap();
    assert_eq!(record.status, InvocationStatus::Pending);
    assert_eq!(record.runner_id.as_ref(), Some(&app.worker));
    assert_eq!(app.count(QUEUE_COL).await, 0);

    app.set(&id, InvocationStatus::Running).await;
    app.change(&id, retry()).await;
    let new = app.deliver().await.entry.unwrap();
    let late = claim(old).await.unwrap_err();
    assert!(matches!(
        late,
        RustvelloError::InvalidStatusTransition { .. }
    ));
    assert_eq!(app.count(QUEUE_COL).await, 1);
    claim(new).await.unwrap();
    assert_eq!(
        app.history(&id).await,
        [
            InvocationStatus::Registered,
            InvocationStatus::Pending,
            InvocationStatus::Running,
            InvocationStatus::Retry,
            InvocationStatus::Pending,
        ]
    );
    assert_eq!(app.control.get_invocation_retries(&id).await.unwrap(), 1);
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn recovery_writes_what_a_killed_claim_left_out() {
    let (_server, pool) = testing::pool().await;
    let app = App::new(&pool);
    let id = app.submit().await;
    app.set(&id, InvocationStatus::Pending).await;
    let recover = || PublicationChange::Recover {
        status: InvocationStatus::PendingRecovery,
        stale_after_seconds: 60,
        route: route(),
    };
    assert!(app.change(&id, recover()).await.is_none(), "not due yet");

    // As after a kill between the status and the other two steps, a while ago.
    let stored = app.stored_status(&id).await;
    let written = stored.get_object_id("pending_history").unwrap();
    app.collection(HISTORY_COL)
        .await
        .delete_one(doc! { "_id": written })
        .await
        .unwrap();
    let submitted = date(Utc::now() - TimeDelta::minutes(10));
    app.collection(HISTORY_COL)
        .await
        .update_many(doc! {}, doc! { "$set": { "written": submitted } })
        .await
        .unwrap();
    app.broker
        .route_invocation_for_task(&id, &task())
        .await
        .unwrap();
    let mut record = deserialize_record(stored.get_str("record").unwrap()).unwrap();
    record.timestamp -= TimeDelta::minutes(5);
    app.collection(STATUS_COL)
        .await
        .update_one(
            doc! { "_id": id.as_str() },
            doc! { "$set": { "record": serialize_record(&record).unwrap() } },
        )
        .await
        .unwrap();

    let recovered = app.change(&id, recover()).await.unwrap();
    assert_eq!(recovered.status, InvocationStatus::Rerouted);
    assert_eq!(
        app.history(&id).await,
        [
            InvocationStatus::Registered,
            InvocationStatus::Pending,
            InvocationStatus::PendingRecovery,
            InvocationStatus::Rerouted,
        ]
    );
    assert_eq!(app.count(QUEUE_COL).await, 1);
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn the_end_of_an_attempt_frees_its_place_but_a_wake_keeps_the_new_one() {
    let (_server, pool) = testing::pool().await;
    let app = App::new(&pool);
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);
    let task = task();
    let take = |id| {
        app.control
            .try_acquire_concurrency_slot(id, &task, &config, None)
    };

    let (first, second) = (app.submit().await, app.submit().await);
    assert!(take(&first).await.unwrap());
    app.set(&first, InvocationStatus::Pending).await;
    app.set(&first, InvocationStatus::Running).await;
    assert!(!take(&second).await.unwrap());
    let parked = ParkedInvocation::new(second.clone(), task.clone(), None, 1, DEFAULT_QUEUE, 0.0);
    app.change(&second, PublicationChange::Park(parked)).await;
    assert_eq!(app.count(PARKED_COL).await, 1);

    app.change(&first, retry()).await;
    assert!(place_of(&pool, &first).await.unwrap().is_none());
    let woken = app.control.wake_next_parked(&task, "").await.unwrap();
    assert_eq!(woken.unwrap().invocation_id, second);
    let place = place_of(&pool, &second).await.unwrap();
    assert!(place.is_some());
    app.change(&second, PublicationChange::Reroute(route()))
        .await;
    assert_eq!(place_of(&pool, &second).await.unwrap(), place);
}

/// A run without transactions, which `worker` runs.
async fn separate_run(control: &MongoOrchestrator, worker: &RunnerId) -> InvocationId {
    let call = CallDTO::new(task(), SerializedArguments::new());
    let id = control.register_invocation(&call).await.unwrap();
    for status in [InvocationStatus::Pending, InvocationStatus::Running] {
        control
            .set_invocation_status(&id, status, Some(worker))
            .await
            .unwrap();
    }
    id
}

/// `worker` looks dead, and `next` runs its run.
async fn replace_worker(control: &MongoOrchestrator, id: &InvocationId, next: &RunnerId) {
    for status in [
        InvocationStatus::RunningRecovery,
        InvocationStatus::Rerouted,
        InvocationStatus::Pending,
        InvocationStatus::Running,
    ] {
        control
            .set_invocation_status(id, status, Some(next))
            .await
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_status_is_only_changed_from_the_record_that_was_read() {
    let (_server, pool) = testing::separate_pool().await;
    let control = MongoOrchestrator::new(Arc::clone(&pool));
    let (old, new) = (RunnerId::from_string("old"), RunnerId::from_string("new"));
    let id = separate_run(&control, &old).await;
    let read = control.stored_status(&id).await.unwrap();
    replace_worker(&control, &id, &new).await;
    let success = InvocationStatus::Success;
    // The status has the same name as before, but another owner.
    let late = control.replace_status(&id, &read, success, Some(&old));
    let late = late.await.unwrap_err();
    assert!(
        matches!(late, RustvelloError::OwnershipViolation { .. }),
        "{late:?}"
    );

    // The same worker, but a later attempt.
    let read = control.stored_status(&id).await.unwrap();
    replace_worker(&control, &id, &new).await;
    let late = control.replace_status(&id, &read, success, Some(&new));
    let late = late.await.unwrap_err();
    assert!(
        matches!(late, RustvelloError::StatusRaceCondition { .. }),
        "{late:?}"
    );
    let now = control.get_invocation_status(&id).await.unwrap();
    assert_eq!(now.status, InvocationStatus::Running);
    assert_eq!(now.runner_id, Some(new));

    // Two workers take the same run: the second is told what it finds.
    let (old, new) = (RunnerId::from_string("old"), RunnerId::from_string("new"));
    for status in [
        InvocationStatus::RunningRecovery,
        InvocationStatus::Rerouted,
    ] {
        let moved = control.set_invocation_status(&id, status, Some(&new));
        moved.await.unwrap();
    }
    let read = control.stored_status(&id).await.unwrap();
    let pending = InvocationStatus::Pending;
    let taken = control.replace_status(&id, &read, pending, Some(&new));
    taken.await.unwrap();
    let late = control.replace_status(&id, &read, pending, Some(&old));
    let late = late.await.unwrap_err();
    assert!(
        matches!(late, RustvelloError::InvalidStatusTransition { .. }),
        "{late:?}"
    );
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_late_worker_cannot_store_its_result() {
    let (_server, pool) = testing::separate_pool().await;
    let control = MongoOrchestrator::new(Arc::clone(&pool));
    let state = MongoStateBackend::new(Arc::clone(&pool));
    let (old, new) = (RunnerId::from_string("old"), RunnerId::from_string("new"));
    let (good, stale) = (Payload::inline("1"), Payload::inline("2"));
    let id = separate_run(&control, &old).await;
    replace_worker(&control, &id, &new).await;

    let late = state.store_result_for_runner(&id, &stale, &old).await;
    assert!(
        matches!(late, Err(RustvelloError::OwnershipViolation { .. })),
        "{late:?}"
    );
    let error = TaskError {
        error_type: "Stale".into(),
        message: "late".into(),
        traceback: None,
    };
    let late = state.store_error_for_runner(&id, &error, &old).await;
    assert!(
        matches!(late, Err(RustvelloError::OwnershipViolation { .. })),
        "{late:?}"
    );
    assert_eq!(state.get_result(&id).await.unwrap(), None);
    assert!(state.get_error(&id).await.unwrap().is_none());

    // It was checked just before it was replaced, and it writes before the other.
    let results = pool.db().await.unwrap().collection(RESULT_COL);
    let late = || result_fields(&stale).unwrap();
    assert!(fence::write(&results, id.as_str(), None, late())
        .await
        .unwrap());
    let seen = fence::mark_of(&results, id.as_str()).await.unwrap();
    assert!(seen.is_some());
    state
        .store_result_for_runner(&id, &good, &new)
        .await
        .unwrap();
    // Or after it, whatever it read before the check.
    for seen in [None, seen] {
        assert!(!fence::write(&results, id.as_str(), seen, late())
            .await
            .unwrap());
    }
    assert_eq!(state.get_result(&id).await.unwrap(), Some(good));
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_late_attempt_cannot_replace_a_saved_step() {
    let (_server, pool) = testing::separate_pool().await;
    let state = MongoStateBackend::new(Arc::clone(&pool));
    let id = InvocationId::new();
    let (first, second) = (Payload::inline("attempt 1"), Payload::inline("attempt 2"));
    let (good, stale) = (Payload::inline("1"), Payload::inline("2"));
    state
        .set_workflow_data(&id, "guard", &second)
        .await
        .unwrap();
    let save = |guard, value| state.set_workflow_data_if(&id, ("guard", guard), "step", value);
    assert!(save(&second, &good).await.unwrap());
    assert!(!save(&first, &stale).await.unwrap());

    // The late attempt saw its guard just before that changed.
    let data = pool.db().await.unwrap().collection(WF_DATA_COL);
    let step = workflow_data_id(&id, "step");
    let fields = doc! { "value": "2" };
    assert!(!fence::write(&data, &step, None, fields).await.unwrap());
    let step = state.get_workflow_data(&id, "step").await.unwrap();
    assert_eq!(step.as_ref(), Some(&good));
    assert!(save(&second, &stale).await.unwrap(), "its own step");
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_result_is_stored_when_the_statuses_are_in_another_database() {
    for (_server, pool) in [testing::separate_pool().await, testing::pool().await] {
        let state = MongoStateBackend::new(pool);
        let (id, result) = (InvocationId::new(), Payload::inline("1"));
        let worker = RunnerId::from_string("worker");
        state
            .store_result_for_runner(&id, &result, &worker)
            .await
            .unwrap();
        assert_eq!(state.get_result(&id).await.unwrap(), Some(result));
    }
}
