//! Places under a concurrency limit, without any transaction.
//!
//! A place is taken under a lock that one worker holds at a time. The lock lasts
//! [`CC_LOCK_TIMEOUT_MS`], so that a killed worker stops nobody for longer. A worker
//! that needs more time loses it to another one, and both may have found the same
//! place free. So a place counts only when its worker still held the lock after
//! writing it: whoever gets the lock later sees that place.
//!
//! A run that was submitted under a limit is *listed*: its status has the field
//! [`ARGUMENTS`] until its attempt ends. A listed run that a worker has counts too, once,
//! also if it has no place. All reads stop at the limit.

use std::collections::{BTreeSet, HashSet};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::try_join;
use futures_util::TryStreamExt;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, Bson, DateTime, Document};
use mongodb::options::UpdateOptions;
use mongodb::Collection;
use tokio::time::sleep;

use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{OrchestratorConcurrency, ParkedInvocation};
use rustvello_core::page::{Page, PageSize, SinceCursor};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use super::rate::{RATED, RUNS_COL};
use super::{parking, status_names, Mongo3Orchestrator, ARGUMENTS, CC_COL, PLACES_COL, STATUS_COL};
use crate::connection::{is_duplicate_key, mongo_err};
use crate::indexes;
use crate::page::{self, Lines};

const CC_LOCK_ID: &str = "__rustvello_concurrency_lock__";
const CC_LOCK_TIMEOUT_MS: i64 = 5_000;
const CC_LOCK_ATTEMPTS: usize = 500;
/// How often a worker that lost the lock tries to take its place again.
const PLACE_ATTEMPTS: usize = 5;

/// The statuses of a run that a worker has.
const HELD: [InvocationStatus; 2] = [InvocationStatus::Pending, InvocationStatus::Running];

impl Mongo3Orchestrator {
    async fn acquire_concurrency_lock(&self) -> RustvelloResult<ObjectId> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(CC_COL);
        let owner = ObjectId::new();

        for _ in 0..CC_LOCK_ATTEMPTS {
            let now = mongodb::bson::DateTime::now();
            let expires_at =
                mongodb::bson::DateTime::from_millis(now.timestamp_millis() + CC_LOCK_TIMEOUT_MS);
            let filter = doc! {
                "_id": CC_LOCK_ID,
                "$or": [
                    { "locked_until": { "$lte": now } },
                    { "owner": owner },
                ],
            };
            let update = doc! { "$set": { "owner": owner, "locked_until": expires_at } };

            match col
                .update_one(
                    filter,
                    update,
                    Some(
                        mongodb::options::UpdateOptions::builder()
                            .upsert(true)
                            .build(),
                    ),
                )
                .await
            {
                Ok(result) if result.matched_count == 1 || result.upserted_id.is_some() => {
                    return Ok(owner);
                }
                Ok(_) => sleep(Duration::from_millis(10)).await,
                Err(error) if is_duplicate_key(&error) => sleep(Duration::from_millis(10)).await,
                Err(error) => return Err(mongo_err(error)),
            }
        }

        Err(RustvelloError::Infrastructure {
            kind: InfraErrorKind::Timeout,
            message: "timed out acquiring MongoDB concurrency-control lock".to_string(),
            source: None,
        })
    }

    /// Whether `owner` had the lock until now: nobody took it over.
    async fn release_concurrency_lock(&self, owner: ObjectId) -> RustvelloResult<bool> {
        self.set_lock_end(owner, 0).await
    }

    /// Whether `owner` has the lock, now for its full time again.
    async fn renew_concurrency_lock(&self, owner: ObjectId) -> RustvelloResult<bool> {
        let end = DateTime::now().timestamp_millis() + CC_LOCK_TIMEOUT_MS;
        self.set_lock_end(owner, end).await
    }

    async fn set_lock_end(&self, owner: ObjectId, end_ms: i64) -> RustvelloResult<bool> {
        let locks: Collection<Document> = self.pool.db().await?.collection(CC_COL);
        let updated = locks
            .update_one(
                doc! { "_id": CC_LOCK_ID, "owner": owner },
                doc! { "$set": { "locked_until": DateTime::from_millis(end_ms) } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(updated.matched_count == 1)
    }

    async fn places(&self) -> RustvelloResult<Collection<Document>> {
        Ok(self.pool.db().await?.collection(PLACES_COL))
    }

    async fn statuses(&self) -> RustvelloResult<Collection<Document>> {
        Ok(self.pool.db().await?.collection(STATUS_COL))
    }

    /// The clock that writes the time of a place.
    pub(super) async fn server_time_ms(&self) -> RustvelloResult<i64> {
        let db = self.pool.db().await?;
        let answer = db
            .run_command(doc! { "isMaster": 1 }, None)
            .await
            .map_err(mongo_err)?;
        answer
            .get_datetime("localTime")
            .map(|now| now.timestamp_millis())
            .map_err(|e| RustvelloError::state_backend(e.to_string()))
    }

    /// The ids of at most `most` documents.
    async fn ids_of(
        &self,
        collection: &'static str,
        filter: Document,
        index: Document,
        most: usize,
    ) -> RustvelloResult<HashSet<String>> {
        let found = Lines {
            collection,
            filter,
            index,
            fields: indexes::by_id(),
            most,
            ..Lines::default()
        };
        let found = found.read(&self.pool).await?;
        let ids = found.iter().filter_map(|line| line.get_str("_id").ok());
        Ok(ids.map(ToOwned::to_owned).collect())
    }

    /// Runs of other ids than `own` that are listed under the same arguments and that a
    /// worker has; at most `most`.
    async fn listed_runs(
        &self,
        task_id: &TaskId,
        args: &SerializedArguments,
        own: Option<&str>,
        most: usize,
    ) -> RustvelloResult<HashSet<String>> {
        let mut filter = doc! {
            "task_id": task_id.to_string(),
            ARGUMENTS: SerializedArguments::cc_key(Some(args)),
            "status_name": { "$in": status_names(&HELD) },
        };
        if let Some(own) = own {
            filter.insert("_id", doc! { "$ne": own });
        }
        let index = indexes::runs_by_arguments();
        self.ids_of(STATUS_COL, filter, index, most).await
    }

    /// Runs of other ids than `own` that hold a place of the same arguments; at most
    /// `most`.
    ///
    /// A place of an older version does not say its arguments. [`upgrade`](super::upgrade)
    /// adds them, but a worker of that version may take one later. Such a place counts for
    /// all arguments of its task: for a while fewer runs may start, never too many.
    async fn holders(
        &self,
        task_id: &TaskId,
        args: &SerializedArguments,
        own: Option<&str>,
        most: usize,
    ) -> RustvelloResult<HashSet<String>> {
        let key = SerializedArguments::cc_key(Some(args));
        let mut filter = doc! {
            "task_id": task_id.to_string(),
            ARGUMENTS: { "$in": [key, Bson::Null] },
        };
        if let Some(own) = own {
            filter.insert("_id", doc! { "$ne": own });
        }
        let index = indexes::places_by_arguments();
        self.ids_of(PLACES_COL, filter, index, most).await
    }

    /// Take a place for a run, or renew the one it has: the token of that place, or
    /// `None` when there is no room. Only under the lock.
    async fn take_place(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        limit: u32,
        args: &SerializedArguments,
    ) -> RustvelloResult<Option<ObjectId>> {
        let id = invocation_id.as_str();
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        // Never its own: a place left by an earlier attempt, which recovery put back in
        // the queue, must not block the run.
        let (mut others, listed) = try_join(
            self.holders(task_id, args, Some(id), limit),
            self.listed_runs(task_id, args, Some(id), limit),
        )
        .await?;
        others.extend(listed);
        if others.len() >= limit {
            return Ok(None);
        }
        #[cfg(test)]
        tests::slow_worker().await;
        let token = ObjectId::new();
        let key = SerializedArguments::cc_key(Some(args));
        self.places()
            .await?
            .update_one(
                doc! { "_id": id },
                doc! {
                    "$set": { "task_id": task_id.to_string(), ARGUMENTS: key, "token": token },
                    "$currentDate": { "at": true },
                },
                UpdateOptions::builder().upsert(true).build(),
            )
            .await
            .map_err(mongo_err)?;
        Ok(Some(token))
    }

    /// Free those of the places that nobody took again. Only under the lock.
    async fn free_places(
        &self,
        lock: ObjectId,
        stale: &[Document],
    ) -> RustvelloResult<Vec<TaskId>> {
        let ids: Vec<&str> = stale.iter().filter_map(|p| p.get_str("_id").ok()).collect();
        let tokens: Vec<ObjectId> = stale
            .iter()
            .filter_map(|place| place.get_object_id("token").ok())
            .collect();
        let places = self.places().await?;
        let same = doc! { "_id": { "$in": ids }, "token": { "$in": tokens } };
        let same: Vec<Document> = places
            .find(same, None)
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)?;
        let ids: Vec<&str> = same.iter().filter_map(|p| p.get_str("_id").ok()).collect();
        // Without the lock, a run may be taking its place again at this moment.
        if ids.is_empty() || !self.renew_concurrency_lock(lock).await? {
            return Ok(Vec::new());
        }
        places
            .delete_many(doc! { "_id": { "$in": &ids } }, None)
            .await
            .map_err(mongo_err)?;
        let tasks: BTreeSet<&str> = same
            .iter()
            .filter_map(|place| place.get_str("task_id").ok())
            .collect();
        tasks
            .into_iter()
            .map(|task| {
                task.parse::<TaskId>()
                    .map_err(|error| RustvelloError::Serialization {
                        message: format!("task id of a place: {error}"),
                    })
            })
            .collect()
    }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

fn stale_places(taken_before: i64, limit: usize) -> Vec<Document> {
    let mut useless = status_names(InvocationStatus::final_statuses());
    useless.extend(status_names(&[
        InvocationStatus::Retry,
        InvocationStatus::ConcurrencyControlled,
    ]));
    vec![
        doc! { "$match": { "at": { "$lte": DateTime::from_millis(taken_before) } } },
        doc! { "$lookup": {
            "from": STATUS_COL,
            "localField": "_id",
            "foreignField": "_id",
            "as": "run",
        } },
        doc! { "$match": { "$or": [
            { "run": { "$size": 0 } },
            { "run.status_name": { "$in": useless } },
        ] } },
        // A run in the line of a rate limit keeps its place in any status.
        doc! { "$match": { format!("run.{RATED}"): { "$ne": true } } },
        doc! { "$lookup": {
            "from": RUNS_COL,
            "localField": "_id",
            "foreignField": "_id",
            "as": "in_line",
        } },
        doc! { "$match": { "in_line": { "$size": 0 } } },
        doc! { "$limit": i64::try_from(limit).unwrap_or(i64::MAX) },
        doc! { "$project": { "token": 1 } },
    ]
}

#[async_trait]
impl OrchestratorConcurrency for Mongo3Orchestrator {
    async fn check_running_concurrency(
        &self,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        if task_config.concurrency_control == ConcurrencyControlType::Unlimited {
            return Ok(true);
        }
        let limit = task_config.running_concurrency.unwrap_or(1);
        let Some(args) = cc_args else {
            let running = doc! {
                "task_id": task_id.to_string(),
                "status_name": { "$in": status_names(&HELD) },
            };
            let (index, limit) = (indexes::runs_by_task(), u64::from(limit));
            let running = page::count(&self.pool, STATUS_COL, running, index, limit).await?;
            return Ok(running.number() < limit);
        };
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        let mut running = self.listed_runs(task_id, args, None, limit).await?;
        if running.len() < limit {
            let holders = self.holders(task_id, args, None, limit).await?;
            let most = holders.len();
            let filter = doc! {
                "_id": { "$in": Vec::from_iter(holders) },
                "status_name": { "$in": status_names(&HELD) },
            };
            let index = indexes::by_id();
            running.extend(self.ids_of(STATUS_COL, filter, index, most).await?);
        }
        Ok(running.len() < limit)
    }

    async fn index_for_concurrency_control(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<()> {
        let Some(args) = cc_args else {
            return Ok(());
        };
        self.statuses()
            .await?
            .update_one(
                doc! { "_id": invocation_id.as_str(), "task_id": task_id.to_string() },
                doc! { "$set": { ARGUMENTS: SerializedArguments::cc_key(Some(args)) } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn remove_from_concurrency_index(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        let places = self.places().await?;
        let id = invocation_id.as_str();
        // The place goes last, and only the one that is there now: if this worker is
        // killed before that, `release_stale_places` finds it.
        let place = places
            .find_one(doc! { "_id": id }, None)
            .await
            .map_err(mongo_err)?;
        self.statuses()
            .await?
            .update_one(
                doc! { "_id": id },
                doc! { "$unset": { ARGUMENTS: "" } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        if let Some(token) = place.and_then(|place| place.get_object_id("token").ok()) {
            places
                .delete_one(doc! { "_id": id, "token": token }, None)
                .await
                .map_err(mongo_err)?;
        }
        Ok(())
    }

    /// Count the other places and write this one, under a short lock in the database:
    /// MongoDB changes one document atomically, also on a standalone server, but these are
    /// several.
    async fn try_acquire_concurrency_slot(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        if task_config.concurrency_control == ConcurrencyControlType::Unlimited {
            self.index_for_concurrency_control(invocation_id, task_id, cc_args)
                .await?;
            return Ok(true);
        }

        let Some(args) = cc_args else {
            return self
                .check_running_concurrency(task_id, task_config, cc_args)
                .await;
        };

        let limit = task_config.running_concurrency.unwrap_or(1);
        // The place written by the attempt before, which lost the lock.
        let mut unsure: Option<ObjectId> = None;
        for _ in 0..PLACE_ATTEMPTS {
            let lock = self.acquire_concurrency_lock().await?;
            let mut taken = self.take_place(invocation_id, task_id, limit, args).await;
            if let (Ok(None), Some(token)) = (&taken, unsure) {
                let place = doc! { "_id": invocation_id.as_str(), "token": token };
                if let Err(error) = self.free_places(lock, &[place]).await {
                    taken = Err(error);
                }
            }
            let held = self.release_concurrency_lock(lock).await?;
            match taken? {
                None => return Ok(false),
                Some(_) if held => return Ok(true),
                Some(token) => unsure = Some(token),
            }
            tracing::warn!(
                %invocation_id,
                "the database took over {CC_LOCK_TIMEOUT_MS} ms to give a place; trying again"
            );
        }
        Err(RustvelloError::Infrastructure {
            kind: InfraErrorKind::Timeout,
            message: "MongoDB is too slow to take a place under a concurrency limit".to_string(),
            source: None,
        })
    }

    /// Places older than `held_for` whose run cannot use them any more. A place is
    /// read before the status of its run, and freed under the lock only if it was
    /// not taken again since: then it has another token.
    async fn release_stale_places(
        &self,
        held_for: Duration,
        limit: usize,
    ) -> RustvelloResult<Vec<TaskId>> {
        // For the server, 0 is an error.
        if limit == 0 {
            return Ok(Vec::new());
        }
        let taken_before = self
            .server_time_ms()
            .await?
            .saturating_sub(millis(held_for));
        let stale: Vec<Document> = self
            .places()
            .await?
            .aggregate(stale_places(taken_before, limit), None)
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)?;
        if stale.is_empty() {
            return Ok(Vec::new());
        }
        let lock = self.acquire_concurrency_lock().await?;
        let freed = self.free_places(lock, &stale).await;
        self.release_concurrency_lock(lock).await?;
        freed
    }

    async fn park_invocation(&self, parked: &ParkedInvocation) -> RustvelloResult<()> {
        parking::park(&self.pool, parked).await
    }

    async fn wake_next_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Option<ParkedInvocation>> {
        rustvello_core::orchestrator::reserve_oldest_parked(self, task_id, cc_key).await
    }

    async fn has_parked(&self, task_id: &TaskId) -> RustvelloResult<bool> {
        parking::has(&self.pool, task_id).await
    }

    async fn parked_keys(
        &self,
        task_id: Option<&TaskId>,
        after: Option<&(TaskId, String)>,
        size: PageSize,
    ) -> RustvelloResult<Page<(TaskId, String), (TaskId, String)>> {
        parking::keys(&self.pool, task_id, after, size).await
    }

    async fn list_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<ParkedInvocation, SinceCursor>> {
        parking::list(&self.pool, task_id, cc_key, after, size).await
    }

    async fn parked_among(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<InvocationId>> {
        parking::among(&self.pool, ids).await
    }

    async fn raise_parked_limit(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        limit: u32,
        most: usize,
    ) -> RustvelloResult<usize> {
        parking::raise_limit(&self.pool, task_id, cc_key, limit, most).await
    }

    async fn remove_parked_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        parking::unpark(&self.pool, invocation_id).await
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::Arc;

    use rustvello_core::orchestrator::{OrchestratorQuery, OrchestratorStatus, PLACE_GRACE};
    use rustvello_proto::call::CallDTO;
    use tokio::sync::oneshot;

    use super::*;
    use crate::connection::{testing, MongoPool};
    use crate::orchestrator::upgrade::adopt_listed_runs;

    type Pause = (oneshot::Sender<()>, oneshot::Receiver<()>);

    tokio::task_local! {
        /// Stops the first attempt of this task to take a place: it says that it is
        /// there, then waits.
        static PAUSE: Cell<Option<Pause>>;
    }

    /// Between finding room and writing the place.
    pub(super) async fn slow_worker() {
        if let Ok(Some((there, go_on))) = PAUSE.try_with(Cell::take) {
            there.send(()).unwrap();
            go_on.await.unwrap();
        }
    }

    /// A task with a limit of runs at once.
    struct Fixture {
        control: Mongo3Orchestrator,
        task: TaskId,
        config: TaskConfig,
    }

    impl Fixture {
        fn new(pool: &Arc<MongoPool>, limit: u32) -> Self {
            let mut config = TaskConfig::default();
            config.concurrency_control = ConcurrencyControlType::Task;
            config.running_concurrency = Some(limit);
            Self {
                control: Mongo3Orchestrator::new(Arc::clone(pool)),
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
                    None,
                )
                .await
                .unwrap();
        }

        async fn take(&self, id: &InvocationId) -> bool {
            let whole_task = SerializedArguments::new();
            self.control
                .try_acquire_concurrency_slot(id, &self.task, &self.config, Some(&whole_task))
                .await
                .unwrap()
        }

        /// `slow` finds room and then needs longer than the lock lasts; `other` asks
        /// in that time. Who got a place.
        async fn take_both(&self, slow: &InvocationId, other: &InvocationId) -> (bool, bool) {
            let (there, is_there) = oneshot::channel();
            let (go_on, may_go_on) = oneshot::channel();
            let first = PAUSE.scope(Cell::new(Some((there, may_go_on))), self.take(slow));
            let second = async {
                is_there.await.unwrap();
                let db = self.control.pool.db().await.unwrap();
                db.collection::<Document>(CC_COL)
                    .update_one(
                        doc! { "_id": CC_LOCK_ID },
                        doc! { "$set": { "locked_until": DateTime::from_millis(0) } },
                        None,
                    )
                    .await
                    .unwrap();
                let got = self.take(other).await;
                go_on.send(()).unwrap();
                got
            };
            tokio::join!(first, second)
        }

        async fn list(&self, id: &InvocationId) {
            let whole_task = SerializedArguments::new();
            self.control
                .index_for_concurrency_control(id, &self.task, Some(&whole_task))
                .await
                .unwrap();
        }

        /// The runs with a place.
        async fn held(&self) -> HashSet<String> {
            let whole_task = SerializedArguments::new();
            let holders = self.control.holders(&self.task, &whole_task, None, 100);
            holders.await.unwrap()
        }

        /// Make every place look as if it was taken long ago.
        async fn age_places(&self) {
            let then = DateTime::now().timestamp_millis() - 2 * millis(PLACE_GRACE);
            self.control
                .places()
                .await
                .unwrap()
                .update_many(
                    doc! {},
                    doc! { "$set": { "at": DateTime::from_millis(then) } },
                    None,
                )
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
    async fn a_worker_slower_than_the_lock_breaks_no_limit() {
        let (_server, pool) = testing::pool().await;
        let f = Fixture::new(&pool, 1);
        let slow = f.run_in(InvocationStatus::Registered).await;
        let other = f.run_in(InvocationStatus::Registered).await;
        assert_eq!(f.take_both(&slow, &other).await, (false, true));
        assert_eq!(f.held().await, HashSet::from([other.to_string()]));

        f.control
            .remove_from_concurrency_index(&other)
            .await
            .unwrap();
        assert!(f.take(&slow).await);
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn a_worker_slower_than_the_lock_gets_a_place_that_is_free() {
        let (_server, pool) = testing::pool().await;
        let f = Fixture::new(&pool, 2);
        let slow = f.run_in(InvocationStatus::Registered).await;
        let other = f.run_in(InvocationStatus::Registered).await;
        assert_eq!(f.take_both(&slow, &other).await, (true, true));
        assert_eq!(f.held().await.len(), 2);
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn only_old_places_of_runs_that_cannot_use_them_are_stale() {
        let (_server, pool) = testing::pool().await;
        let f = Fixture::new(&pool, 10);
        let ended = f.run_in(InvocationStatus::Failed).await;
        let retried = f.run_in(InvocationStatus::Retry).await;
        let marked = f.run_in(InvocationStatus::Retry).await;
        let in_line = f.run_in(InvocationStatus::Retry).await;
        let running = f.run_in(InvocationStatus::Running).await;
        let woken = f.run_in(InvocationStatus::Rerouted).await;
        let purged = InvocationId::new();
        let db = pool.db().await.unwrap();
        db.collection::<Document>(STATUS_COL)
            .update_one(
                doc! { "_id": marked.as_str() },
                doc! { "$set": { RATED: true } },
                None,
            )
            .await
            .unwrap();
        db.collection::<Document>(RUNS_COL)
            .insert_one(doc! { "_id": in_line.as_str() }, None)
            .await
            .unwrap();
        for id in [
            &ended, &retried, &marked, &in_line, &running, &woken, &purged,
        ] {
            assert!(f.take(id).await);
        }
        assert!(f.free_stale().await.is_empty(), "all of them are new");

        f.age_places().await;
        assert!(f.take(&retried).await, "confirmed: new again");
        let none = f.control.release_stale_places(PLACE_GRACE, 0).await;
        assert!(none.unwrap().is_empty());
        assert_eq!(f.free_stale().await, std::slice::from_ref(&f.task));
        let left = f.held().await;
        for (id, stays) in [
            (&ended, false),
            (&purged, false),
            (&retried, true),
            (&marked, true),
            (&in_line, true),
            (&running, true),
            (&woken, true),
        ] {
            assert_eq!(left.contains(id.as_str()), stays);
        }
        assert!(f.free_stale().await.is_empty());
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn a_place_that_was_taken_again_is_not_freed() {
        let (_server, pool) = testing::pool().await;
        let f = Fixture::new(&pool, 1);
        let run = f.run_in(InvocationStatus::Retry).await;
        assert!(f.take(&run).await);
        let places = f.control.places().await.unwrap();
        let old = places.find_one(None, None).await.unwrap().unwrap();
        assert!(f.take(&run).await, "its own place never counts");
        let lock = f.control.acquire_concurrency_lock().await.unwrap();
        let old = std::slice::from_ref(&old);
        let freed = f.control.free_places(lock, old).await;
        assert!(freed.unwrap().is_empty());
        // Or the next one would wait until the lock ends by itself.
        assert!(f.control.release_concurrency_lock(lock).await.unwrap());
        assert!(!f.take(&InvocationId::new()).await);

        f.control.remove_from_concurrency_index(&run).await.unwrap();
        assert!(f.held().await.is_empty());
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn a_listed_run_counts_while_a_worker_has_it() {
        let (_server, pool) = testing::pool().await;
        let f = Fixture::new(&pool, 1);
        let old = f.run_in(InvocationStatus::Running).await;
        f.list(&old).await;
        let run = InvocationId::new();
        assert!(!f.take(&run).await);
        // Two that only wait must not keep each other out.
        f.set(&old, InvocationStatus::Registered).await;
        assert!(f.take(&run).await);
        assert_eq!(f.held().await, HashSet::from([run.to_string()]));
    }

    /// Else the runs in flight at an upgrade start once more than the limit allows, or the
    /// same work is submitted twice.
    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn runs_listed_by_an_older_version_still_count() {
        let (_server, pool) = testing::pool().await;
        let f = Fixture::new(&pool, 2);
        let running = f.run_in(InvocationStatus::Running).await;
        let waiting = f.run_in(InvocationStatus::Registered).await;
        let ended = f.run_in(InvocationStatus::Success).await;
        let db = pool.db().await.unwrap();
        let arrays = db.collection::<Document>(CC_COL);
        let task = &f.task;
        let run_ids = [&running, &waiting, &ended].map(InvocationId::as_str);
        let old = [
            doc! { "_id": format!("{task}\x1f\x1f"), "invocations": run_ids.to_vec() },
            doc! { "_id": format!("{task}\x1fx\x1fnobody"), "invocations": [] },
        ];
        arrays.insert_many(old, None).await.unwrap();
        let place = doc! { "_id": "woken", "task_id": task.to_string(), "token": ObjectId::new() };
        let places = f.control.places().await.unwrap();
        places.insert_one(place, None).await.unwrap();

        for _ in 0..2 {
            adopt_listed_runs(&db).await.unwrap();
            assert!(!f.take(&InvocationId::new()).await);
            let whole_task = SerializedArguments::new();
            let registered = [InvocationStatus::Registered];
            let found = f
                .control
                .find_existing(task, Some(&whole_task), &registered);
            assert_eq!(found.await.unwrap(), Some(waiting.clone()));
        }
        let old = doc! { "invocations": { "$exists": true } };
        assert_eq!(arrays.count_documents(old, None).await.unwrap(), 0);
    }
}
