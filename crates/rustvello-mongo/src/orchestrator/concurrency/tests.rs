use std::sync::Arc;

use mongodb::bson::DateTime;
use rustvello_core::orchestrator::{OrchestratorStatus, PLACE_GRACE};
use rustvello_proto::call::CallDTO;

use super::*;
use crate::connection::testing;

#[test]
fn a_place_is_read_from_both_collections() {
    let token = ObjectId::new();
    let documents = [
        doc! { "_id": "rust::shop.order", "places": [{ "i": "run", "t": token }] },
        doc! { "_id": "rust::shop.order\x1f\x1f" },
    ];
    let place = place_from("run", &documents).unwrap();
    assert_eq!(place.taken, Some(("rust::shop.order".to_owned(), token)));
    assert_eq!(place.listed, ["rust::shop.order\x1f\x1f"]);
    assert!(place_from("run", &[]).is_none());
}

#[test]
fn runs_listed_by_older_workers_use_up_the_limit() {
    let listed = HashSet::from(["old".to_owned()]);
    let update = take_update("run", &["\x1f".to_owned()], &listed, 3, ObjectId::new());
    let free = update
        .get_document("$set")
        .and_then(|set| set.get_document("places"))
        .and_then(|places| places.get_document("$let"))
        .and_then(|bindings| bindings.get_document("in"))
        .and_then(|chosen| chosen.get_array("$cond"))
        .unwrap()[0]
        .as_document()
        .and_then(|smaller| smaller.get_array("$lt").ok())
        .and_then(|sides| sides[1].as_i64());
    assert_eq!(free, Some(2));
}

/// A task with one place, unless said otherwise.
struct Fixture {
    control: MongoOrchestrator,
    task: TaskId,
    config: TaskConfig,
}

impl Fixture {
    fn new(pool: &Arc<MongoPool>) -> Self {
        let mut config = TaskConfig::default();
        config.concurrency_control = ConcurrencyControlType::Task;
        config.running_concurrency = Some(1);
        Self {
            control: MongoOrchestrator::new(Arc::clone(pool)),
            task: TaskId::new("shop", "order"),
            config,
        }
    }

    async fn run_in(&self, status: InvocationStatus) -> InvocationId {
        let call = CallDTO::new(self.task.clone(), SerializedArguments::new());
        let id = self.control.register_invocation(&call).await.unwrap();
        self.set(&id, status).await;
        id
    }

    /// Set the status past the state machine: only its name matters here.
    async fn set(&self, id: &InvocationId, status: InvocationStatus) {
        let db = self.control.pool.db().await.unwrap();
        db.collection::<Document>(STATUS_COL)
            .update_one(
                doc! { "_id": id.as_str() },
                doc! { "$set": { "status_name": status.to_string() } },
            )
            .await
            .unwrap();
    }

    async fn take(&self, id: &InvocationId) -> bool {
        self.control
            .try_acquire_concurrency_slot(id, &self.task, &self.config, None)
            .await
            .unwrap()
    }

    async fn park(&self, id: &InvocationId) {
        let task = self.task.clone();
        let parked = ParkedInvocation::new(id.clone(), task, None, 1, "default", 0.0);
        self.control.park_invocation(&parked).await.unwrap();
    }

    async fn wake(&self) -> Option<InvocationId> {
        self.control
            .wake_next_parked(&self.task, "")
            .await
            .unwrap()
            .map(|parked| parked.invocation_id)
    }

    /// Make every place look as if it was taken `PLACE_GRACE` ago.
    async fn age_places(&self) {
        let grace_ms = i64::try_from(PLACE_GRACE.as_millis()).unwrap();
        let then = DateTime::from_millis(DateTime::now().timestamp_millis() - 2 * grace_ms);
        admission(&self.control.pool)
            .await
            .unwrap()
            .update_many(doc! {}, doc! { "$set": { "places.$[].at": then } })
            .await
            .unwrap();
    }

    async fn free_stale(&self) -> Vec<TaskId> {
        self.control
            .release_stale_places(PLACE_GRACE, 100)
            .await
            .unwrap()
    }
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn twenty_claims_at_once_get_the_places_there_are() {
    let (_server, pool) = testing::pool().await;
    let mut f = Fixture::new(&pool);
    f.config.running_concurrency = Some(3);
    let runs: Vec<InvocationId> = (0..20).map(|_| InvocationId::new()).collect();
    let taken = futures_util::future::join_all(runs.iter().map(|id| f.take(id))).await;
    assert_eq!(taken.into_iter().filter(|taken| *taken).count(), 3);
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_late_release_frees_only_the_place_it_read() {
    let (_server, pool) = testing::pool().await;
    let f = Fixture::new(&pool);
    let (run, other) = (InvocationId::new(), InvocationId::new());
    assert!(f.take(&run).await);
    let old = place_of(&pool, &run).await.unwrap().unwrap();
    assert!(f.take(&run).await, "its own place never counts");

    release(&pool, &old).await.unwrap();
    assert!(!f.take(&other).await, "the new place stays");
    let new = place_of(&pool, &run).await.unwrap().unwrap();
    release(&pool, &new).await.unwrap();
    release(&pool, &new).await.unwrap();
    assert!(place_of(&pool, &run).await.unwrap().is_none());
    assert!(f.take(&other).await);
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn places_of_older_workers_count_until_their_run_has_ended() {
    let (_server, pool) = testing::pool().await;
    let f = Fixture::new(&pool);
    let old = f.run_in(InvocationStatus::Running).await;
    let whole_task = SerializedArguments::new();
    f.control
        .index_for_concurrency_control(&old, &f.task, Some(&whole_task))
        .await
        .unwrap();
    let run = InvocationId::new();
    assert!(!f.take(&run).await);
    assert!(f.take(&old).await, "in both collections, but one run");
    f.control.remove_from_concurrency_index(&old).await.unwrap();
    assert!(f.take(&run).await, "one release cleans both");
    f.control.remove_from_concurrency_index(&run).await.unwrap();

    // Its worker was killed after the end was saved.
    f.control
        .index_for_concurrency_control(&old, &f.task, Some(&whole_task))
        .await
        .unwrap();
    f.set(&old, InvocationStatus::Success).await;
    assert!(f.take(&run).await);
    assert!(place_of(&pool, &old).await.unwrap().is_none());
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn only_old_places_of_runs_that_cannot_use_them_are_stale() {
    let (_server, pool) = testing::pool().await;
    let mut f = Fixture::new(&pool);
    f.config.running_concurrency = Some(10);
    let ended = f.run_in(InvocationStatus::Failed).await;
    let retried = f.run_in(InvocationStatus::Retry).await;
    let in_line = f.run_in(InvocationStatus::Retry).await;
    let running = f.run_in(InvocationStatus::Running).await;
    let woken = f.run_in(InvocationStatus::Rerouted).await;
    let purged = InvocationId::new();
    pool.db()
        .await
        .unwrap()
        .collection::<Document>(crate::broker::QUEUE_COL)
        .insert_one(doc! { "invocation_id": in_line.as_str(), "rate_key": "" })
        .await
        .unwrap();
    for id in [&ended, &retried, &in_line, &running, &woken, &purged] {
        assert!(f.take(id).await);
    }
    assert!(f.free_stale().await.is_empty(), "all of them are new");

    f.age_places().await;
    assert!(f.take(&retried).await, "confirmed: new again");
    assert_eq!(f.free_stale().await, [f.task.clone()]);
    for (id, stays) in [
        (&ended, false),
        (&purged, false),
        (&retried, true),
        (&in_line, true),
        (&running, true),
        (&woken, true),
    ] {
        assert_eq!(place_of(&pool, id).await.unwrap().is_some(), stays);
    }
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn the_oldest_waiting_run_wakes_with_its_place() {
    let (_server, pool) = testing::pool().await;
    let f = Fixture::new(&pool);
    let holder = InvocationId::new();
    assert!(f.take(&holder).await);
    let cancelled = f.run_in(InvocationStatus::Cancelled).await;
    let first = f.run_in(InvocationStatus::ConcurrencyControlled).await;
    let second = f.run_in(InvocationStatus::ConcurrencyControlled).await;
    for id in [&cancelled, &first, &second, &first] {
        f.park(id).await;
    }
    assert_eq!(f.wake().await, None);
    let keys = f.control.get_parked_keys(None).await.unwrap();
    assert_eq!(keys, [(f.task.clone(), String::new())]);

    f.control
        .remove_from_concurrency_index(&holder)
        .await
        .unwrap();
    // A waker was killed between taking the place and removing the entry.
    assert!(f.take(&first).await);
    assert_eq!(f.wake().await, Some(first.clone()));
    assert_eq!(f.wake().await, None, "the woken run has the only place");
    f.control
        .remove_from_concurrency_index(&first)
        .await
        .unwrap();
    assert_eq!(f.wake().await, Some(second));
    assert!(f.control.get_parked_keys(None).await.unwrap().is_empty());
}
