//! Places under a concurrency limit, without any transaction.
//!
//! A place is taken under a lock that one worker holds at a time. The lock lasts
//! [`CC_LOCK_TIMEOUT_MS`], so that a killed worker stops nobody for longer. A worker
//! that needs more time loses it to another one, and both may have found the same
//! place free. So a place counts only when its worker still held the lock after
//! writing it: whoever gets the lock later sees that place.

use std::collections::{BTreeSet, HashSet};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::TryStreamExt;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, DateTime, Document};
use mongodb::options::{FindOptions, UpdateOptions};
use mongodb::Collection;
use tokio::time::sleep;

use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{OrchestratorConcurrency, ParkedInvocation};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use super::rate::{RATED, RUNS_COL};
use super::{cc_pair_mongo_key, Mongo3Orchestrator, CC_COL, PARKED_COL, PLACES_COL, STATUS_COL};
use crate::connection::{is_duplicate_key, mongo_err};

const CC_LOCK_ID: &str = "__rustvello_concurrency_lock__";
const CC_LOCK_TIMEOUT_MS: i64 = 5_000;
const CC_LOCK_ATTEMPTS: usize = 500;
/// How often a worker that lost the lock tries to take its place again.
const PLACE_ATTEMPTS: usize = 5;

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
        let updated = self
            .listed()
            .await?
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

    async fn listed(&self) -> RustvelloResult<Collection<Document>> {
        Ok(self.pool.db().await?.collection(CC_COL))
    }

    /// The clock that writes the time of a place.
    async fn server_time_ms(&self) -> RustvelloResult<i64> {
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

    /// The runs listed under every one of `pairs`.
    async fn listed_runs(
        &self,
        task_id: &TaskId,
        pairs: &[(String, String)],
    ) -> RustvelloResult<HashSet<String>> {
        let listed = self.listed().await?;
        let mut runs: Option<HashSet<String>> = None;
        for key in pair_keys(task_id, pairs) {
            let document = listed
                .find_one(doc! { "_id": key }, None)
                .await
                .map_err(mongo_err)?;
            let members: HashSet<String> = document
                .iter()
                .filter_map(|document| document.get_array("invocations").ok())
                .flatten()
                .filter_map(|run| run.as_str().map(ToOwned::to_owned))
                .collect();
            let in_all: HashSet<String> = match runs {
                Some(runs) => runs.intersection(&members).cloned().collect(),
                None => members,
            };
            if in_all.is_empty() {
                return Ok(in_all);
            }
            runs = Some(in_all);
        }
        Ok(runs.unwrap_or_default())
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
        let pairs = args.cc_arg_pairs();
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        let mut others = self.listed_runs(task_id, &pairs).await?;
        // An entry left by this run's own earlier attempt (rerouted by recovery)
        // must not block it.
        others.remove(id);
        if others.len() >= limit {
            self.forget_finished(task_id, &pairs, &mut others).await?;
            if others.len() >= limit {
                return Ok(None);
            }
        }
        #[cfg(test)]
        tests::slow_worker().await;
        let token = ObjectId::new();
        // Written before the run is listed: a kill in between leaves a record that
        // `release_stale_places` removes, never a listed run it knows nothing of.
        self.places()
            .await?
            .update_one(
                doc! { "_id": id },
                doc! {
                    "$set": { "task_id": task_id.to_string(), "token": token },
                    "$currentDate": { "at": true },
                },
                UpdateOptions::builder().upsert(true).build(),
            )
            .await
            .map_err(mongo_err)?;
        self.index_for_concurrency_control(invocation_id, task_id, Some(args))
            .await?;
        Ok(Some(token))
    }

    /// Drop listed runs that have ended or were purged, and that have no record of
    /// their place: a worker before 0.19 that was killed after the end was saved
    /// leaves them behind, and nothing says when. Only done when they stand in
    /// somebody's way.
    async fn forget_finished(
        &self,
        task_id: &TaskId,
        pairs: &[(String, String)],
        runs: &mut HashSet<String>,
    ) -> RustvelloResult<()> {
        let ids: Vec<&str> = runs.iter().map(String::as_str).collect();
        let unfinished = doc! {
            "_id": { "$in": &ids },
            "status_name": { "$nin": names(InvocationStatus::final_statuses()) },
        };
        let mut kept = self.ids_of(STATUS_COL, unfinished).await?;
        let recorded = doc! { "_id": { "$in": &ids } };
        kept.extend(self.ids_of(PLACES_COL, recorded).await?);
        let finished: Vec<&str> = ids.into_iter().filter(|id| !kept.contains(*id)).collect();
        if finished.is_empty() {
            return Ok(());
        }
        self.listed()
            .await?
            .update_many(
                doc! { "_id": { "$in": pair_keys(task_id, pairs) } },
                doc! { "$pull": { "invocations": { "$in": finished } } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        runs.retain(|run| kept.contains(run));
        Ok(())
    }

    async fn ids_of(&self, collection: &str, filter: Document) -> RustvelloResult<HashSet<String>> {
        let options = FindOptions::builder().projection(doc! { "_id": 1 }).build();
        let found: Vec<Document> = self
            .pool
            .db()
            .await?
            .collection::<Document>(collection)
            .find(filter, options)
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)?;
        Ok(found
            .iter()
            .filter_map(|document| document.get_str("_id").ok().map(ToOwned::to_owned))
            .collect())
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
        self.listed()
            .await?
            .update_many(
                doc! { "invocations": { "$in": &ids } },
                doc! { "$pull": { "invocations": { "$in": &ids } } },
                None,
            )
            .await
            .map_err(mongo_err)?;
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

fn names(statuses: &[InvocationStatus]) -> Vec<String> {
    statuses.iter().map(ToString::to_string).collect()
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

fn pair_keys(task_id: &TaskId, pairs: &[(String, String)]) -> Vec<String> {
    pairs
        .iter()
        .map(|(key, value)| cc_pair_mongo_key(task_id, key, value))
        .collect()
}

fn stale_places(taken_before: i64, limit: usize) -> Vec<Document> {
    let mut useless = names(InvocationStatus::final_statuses());
    useless.extend(names(&[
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
        let db = self.pool.db().await?;

        // Get candidate invocation IDs via per-pair intersection
        let candidates: Vec<String> = match cc_args {
            Some(args) => {
                let runs = self.listed_runs(task_id, &args.cc_arg_pairs()).await?;
                runs.into_iter().collect()
            }
            None => {
                // Task-level CC: all invocations for this task
                let col = db.collection::<mongodb::bson::Document>(STATUS_COL);
                let filter = doc! { "task_id": task_id.to_string() };
                let mut cursor = col.find(filter, None).await.map_err(mongo_err)?;
                let mut ids = Vec::new();
                use futures_util::StreamExt;
                while let Some(doc_result) = StreamExt::next(&mut cursor).await {
                    let d = doc_result.map_err(mongo_err)?;
                    if let Ok(id) = d.get_str("_id") {
                        ids.push(id.to_string());
                    }
                }
                ids
            }
        };

        if candidates.is_empty() {
            let limit = task_config.running_concurrency.unwrap_or(1) as usize;
            return Ok(0 < limit);
        }

        // Batch query: count Pending/Running among candidates
        let status_col = db.collection::<mongodb::bson::Document>(STATUS_COL);
        let bson_ids: Vec<mongodb::bson::Bson> = candidates
            .into_iter()
            .map(mongodb::bson::Bson::String)
            .collect();
        let count_filter = doc! {
            "_id": { "$in": &bson_ids },
            "status_name": { "$in": ["PENDING", "RUNNING"] },
        };
        let count = status_col
            .count_documents(count_filter, None)
            .await
            .map_err(mongo_err)?;
        let count = usize::try_from(count).unwrap_or(usize::MAX);

        let limit = task_config.running_concurrency.unwrap_or(1) as usize;
        Ok(count < limit)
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
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(CC_COL);
        let pairs = args.cc_arg_pairs();

        for (k, v) in &pairs {
            let mongo_key = cc_pair_mongo_key(task_id, k, v);
            let filter = doc! { "_id": &mongo_key };
            let update = doc! { "$addToSet": { "invocations": invocation_id.to_string() } };
            col.update_one(
                filter,
                update,
                Some(
                    mongodb::options::UpdateOptions::builder()
                        .upsert(true)
                        .build(),
                ),
            )
            .await
            .map_err(mongo_err)?;
        }
        Ok(())
    }

    async fn remove_from_concurrency_index(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        let places = self.places().await?;
        let id = invocation_id.as_str();
        // Its record goes last: if this worker is killed before that,
        // `release_stale_places` finds the record and does all of this again.
        let place = places
            .find_one(doc! { "_id": id }, None)
            .await
            .map_err(mongo_err)?;
        self.listed()
            .await?
            .update_many(doc! {}, doc! { "$pull": { "invocations": id } }, None)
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

    /// Atomically check and index using a short database-backed mutex.
    ///
    /// MongoDB guarantees atomic updates for one document even on standalone
    /// deployments. The mutex serializes the multi-document pair intersection
    /// and index updates without requiring replica-set transactions.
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
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(PARKED_COL);
        let record =
            serde_json::to_string(parked).map_err(|error| RustvelloError::Serialization {
                message: format!("parked invocation: {error}"),
            })?;
        let document = doc! {
            "_id": parked.invocation_id.as_str(),
            "task_id": parked.task_id.to_string(),
            "cc_key": &parked.cc_key,
            "parked_at_us": parked.parked_at.timestamp_micros(),
            "record": record,
        };
        match col.insert_one(document, None).await {
            Ok(_) => Ok(()),
            // Already parked: it keeps its place.
            Err(error) if is_duplicate_key(&error) => Ok(()),
            Err(error) => Err(mongo_err(error)),
        }
    }

    async fn wake_next_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Option<ParkedInvocation>> {
        rustvello_core::orchestrator::reserve_oldest_parked(self, task_id, cc_key).await
    }

    async fn get_parked_keys(
        &self,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Vec<(TaskId, String)>> {
        use futures_util::StreamExt;
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(PARKED_COL);
        let filter = match task_id {
            Some(task) => doc! { "task_id": task.to_string() },
            None => doc! {},
        };
        let mut cursor = col.find(filter, None).await.map_err(mongo_err)?;
        let mut seen = std::collections::BTreeSet::new();
        while let Some(document) = StreamExt::next(&mut cursor).await {
            let document = document.map_err(mongo_err)?;
            let (Ok(task), Ok(key)) = (document.get_str("task_id"), document.get_str("cc_key"))
            else {
                continue;
            };
            seen.insert((task.to_owned(), key.to_owned()));
        }
        seen.into_iter()
            .map(|(task, key)| {
                task.parse::<TaskId>()
                    .map(|task| (task, key))
                    .map_err(|error| RustvelloError::Serialization {
                        message: format!("parked task id: {error}"),
                    })
            })
            .collect()
    }

    async fn get_parked_invocations(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Vec<ParkedInvocation>> {
        use futures_util::StreamExt;
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(PARKED_COL);
        let filter = doc! { "task_id": task_id.to_string(), "cc_key": cc_key };
        let options = mongodb::options::FindOptions::builder()
            .sort(doc! { "parked_at_us": 1, "_id": 1 })
            .build();
        let mut cursor = col.find(filter, Some(options)).await.map_err(mongo_err)?;
        let mut parked = Vec::new();
        while let Some(document) = StreamExt::next(&mut cursor).await {
            let document = document.map_err(mongo_err)?;
            let Ok(record) = document.get_str("record") else {
                continue;
            };
            parked.push(serde_json::from_str(record).map_err(|error| {
                RustvelloError::Serialization {
                    message: format!("parked invocation: {error}"),
                }
            })?);
        }
        Ok(parked)
    }

    async fn remove_parked_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        let db = self.pool.db().await?;
        let col = db.collection::<mongodb::bson::Document>(PARKED_COL);
        let result = col
            .delete_one(doc! { "_id": invocation_id.as_str() }, None)
            .await
            .map_err(mongo_err)?;
        Ok(result.deleted_count > 0)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::Arc;

    use rustvello_core::orchestrator::{OrchestratorStatus, PLACE_GRACE};
    use rustvello_proto::call::CallDTO;
    use tokio::sync::oneshot;

    use super::*;
    use crate::connection::{testing, MongoPool};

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
                self.control
                    .listed()
                    .await
                    .unwrap()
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

        async fn listed(&self) -> HashSet<String> {
            let pairs = SerializedArguments::new().cc_arg_pairs();
            self.control.listed_runs(&self.task, &pairs).await.unwrap()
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
        assert_eq!(f.listed().await, HashSet::from([other.to_string()]));
        let places = f.control.ids_of(PLACES_COL, doc! {}).await.unwrap();
        assert_eq!(places, HashSet::from([other.to_string()]));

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
        assert_eq!(f.listed().await.len(), 2);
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
        let left = f.listed().await;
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
        assert!(!f.take(&InvocationId::new()).await);

        f.control.remove_from_concurrency_index(&run).await.unwrap();
        assert!(f.listed().await.is_empty());
        assert_eq!(places.count_documents(None, None).await.unwrap(), 0);
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn a_run_listed_by_an_older_worker_counts_until_it_has_ended() {
        let (_server, pool) = testing::pool().await;
        let f = Fixture::new(&pool, 1);
        let old = f.run_in(InvocationStatus::Running).await;
        f.list(&old).await;
        let run = InvocationId::new();
        assert!(!f.take(&run).await);
        // Its worker was killed after the end was saved.
        f.set(&old, InvocationStatus::Success).await;
        assert!(f.take(&run).await);
        assert_eq!(f.listed().await, HashSet::from([run.to_string()]));
    }
}
