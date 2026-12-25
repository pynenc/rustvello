//! Places under a concurrency limit, without any transaction.
//!
//! One document per task in [`ADMISSION_COL`] lists the runs that hold a place:
//!
//! - `i`: the run;
//! - `a`: its counted arguments, one text per pair;
//! - `at`: when it took or confirmed the place, on the server's clock;
//! - `t`: a token, new each time, so that a late release cannot free a place
//!   that the run has taken again since.
//!
//! Taking a place is one conditional update of that document, so two workers can
//! never take the last one together. A place is freed in a step of its own;
//! [`release_stale_places`](OrchestratorConcurrency::release_stale_places) repeats
//! a release lost in a crash.
//!
//! Workers before 0.17 list their runs in [`CC_COL`], one document per argument
//! pair, and so does a submission with `registration_concurrency`. Those runs
//! count too, each once.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::TryStreamExt;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::ReturnDocument;
use mongodb::Collection;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{OrchestratorConcurrency, ParkedInvocation};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use super::rate::RATED;
use super::{
    cc_pair_mongo_key, parking, status_names, MongoOrchestrator, ADMISSION_COL, CC_COL, STATUS_COL,
};
use crate::connection::{is_duplicate_key, mongo_err, MongoPool};

/// Two first claims of a task may both try to create its document; the server
/// then refuses one of them.
const MAX_CREATE_RACES: usize = 5;

/// The place of a run as it was when it was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Place {
    invocation_id: String,
    /// The task's document and the token in it.
    taken: Option<(String, ObjectId)>,
    /// Documents of [`CC_COL`] that list the run.
    listed: Vec<String>,
}

/// The place `invocation_id` holds, in one statement. Read it before the end of
/// the attempt is saved: afterwards another worker may take the run again.
pub(crate) async fn place_of(
    pool: &MongoPool,
    invocation_id: &InvocationId,
) -> RustvelloResult<Option<Place>> {
    let id = invocation_id.as_str();
    let documents: Vec<Document> = admission(pool)
        .await?
        .aggregate([
            doc! { "$match": { "places.i": id } },
            doc! { "$project": { "places": { "$filter": {
                "input": "$places",
                "cond": { "$eq": ["$$this.i", { "$literal": id }] },
            } } } },
            doc! { "$unionWith": { "coll": CC_COL, "pipeline": [
                { "$match": { "invocations": id } },
                { "$project": { "_id": 1 } },
            ] } },
        ])
        .await
        .map_err(mongo_err)?
        .try_collect()
        .await
        .map_err(mongo_err)?;
    Ok(place_from(id, &documents))
}

fn place_from(id: &str, documents: &[Document]) -> Option<Place> {
    let mut place = Place {
        invocation_id: id.to_owned(),
        taken: None,
        listed: Vec::new(),
    };
    for document in documents {
        let Ok(key) = document.get_str("_id") else {
            continue;
        };
        if let Ok(places) = document.get_array("places") {
            place.taken = places
                .iter()
                .filter_map(Bson::as_document)
                .find_map(|entry| entry.get_object_id("t").ok())
                .map(|token| (key.to_owned(), token));
        } else {
            place.listed.push(key.to_owned());
        }
    }
    (place.taken.is_some() || !place.listed.is_empty()).then_some(place)
}

/// Give back exactly the place that was read. Safe to repeat.
pub(crate) async fn release(pool: &MongoPool, place: &Place) -> RustvelloResult<()> {
    if let Some((task, token)) = &place.taken {
        remove_places(pool, task, &[*token]).await?;
    }
    if !place.listed.is_empty() {
        listed(pool)
            .await?
            .update_many(
                doc! { "_id": { "$in": &place.listed } },
                doc! { "$pull": { "invocations": &place.invocation_id } },
            )
            .await
            .map_err(mongo_err)?;
    }
    Ok(())
}

/// Whether any of the places was still there.
async fn remove_places(pool: &MongoPool, task: &str, tokens: &[ObjectId]) -> RustvelloResult<bool> {
    let result = admission(pool)
        .await?
        .update_one(
            doc! { "_id": task },
            doc! { "$pull": { "places": { "t": { "$in": tokens.to_vec() } } } },
        )
        .await
        .map_err(mongo_err)?;
    Ok(result.modified_count > 0)
}

/// Take a place of `(task, args)` for a run, or renew the one it has. False when
/// other runs hold `limit` places or more; then nothing changes.
pub(super) async fn take(
    pool: &MongoPool,
    invocation_id: &InvocationId,
    task_id: &TaskId,
    limit: u32,
    args: &SerializedArguments,
) -> RustvelloResult<bool> {
    let own = invocation_id.as_str();
    let pairs = args.cc_arg_pairs();
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut others = listed_runs(pool, task_id, &pairs).await?;
    others.remove(own);
    if others.len() >= limit {
        forget_finished(pool, task_id, &pairs, &mut others).await?;
        if others.len() >= limit {
            return Ok(false);
        }
    }
    let token = ObjectId::new();
    let update = take_update(own, &pair_texts(&pairs), &others, limit, token);
    let places = admission(pool).await?;
    let mut races = 0;
    loop {
        let result = places
            .find_one_and_update(doc! { "_id": task_id.to_string() }, vec![update.clone()])
            .upsert(true)
            .return_document(ReturnDocument::After)
            .projection(doc! { "places": { "$elemMatch": { "t": token } } })
            .await;
        match result {
            Ok(after) => {
                return Ok(after.is_some_and(|document| {
                    document
                        .get_array("places")
                        .is_ok_and(|places| !places.is_empty())
                }))
            }
            Err(error) if is_duplicate_key(&error) && races < MAX_CREATE_RACES => races += 1,
            Err(error) => return Err(mongo_err(error)),
        }
    }
}

/// Add the run's place if fewer than `limit` other runs hold one of the same
/// arguments. `listed` are the runs that [`CC_COL`] adds to them.
///
/// The place of the run itself never counts: a run that recovery put back in its
/// queue finds its own place there.
fn take_update(
    own: &str,
    pairs: &[String],
    listed: &HashSet<String>,
    limit: usize,
    token: ObjectId,
) -> Document {
    let free = i64::try_from(limit.saturating_sub(listed.len())).unwrap_or(i64::MAX);
    let listed: Vec<&str> = listed.iter().map(String::as_str).collect();
    let current = doc! { "$ifNull": ["$places", []] };
    let others = doc! { "$filter": {
        "input": current.clone(),
        "cond": { "$ne": ["$$this.i", { "$literal": own }] },
    } };
    let same_arguments = doc! { "$filter": {
        "input": "$$others",
        "cond": { "$and": [
            { "$not": [{ "$in": ["$$this.i", { "$literal": listed }] }] },
            { "$setIsSubset": [{ "$literal": pairs }, "$$this.a"] },
        ] },
    } };
    let place = doc! {
        "i": { "$literal": own },
        "a": { "$literal": pairs },
        "at": "$$NOW",
        "t": token,
    };
    doc! { "$set": { "places": { "$let": {
        "vars": { "others": others },
        "in": { "$cond": [
            { "$lt": [{ "$size": same_arguments }, free] },
            { "$concatArrays": ["$$others", [place]] },
            current,
        ] },
    } } } }
}

fn pair_texts(pairs: &[(String, String)]) -> Vec<String> {
    pairs
        .iter()
        .map(|(key, value)| format!("{key}\x1f{value}"))
        .collect()
}

/// Every run that holds or lists all of `pairs`, whatever its status.
pub(super) async fn runs_with(
    pool: &MongoPool,
    task_id: &TaskId,
    pairs: &[(String, String)],
) -> RustvelloResult<HashSet<String>> {
    let mut runs = listed_runs(pool, task_id, pairs).await?;
    let wanted = pair_texts(pairs);
    let document = admission(pool)
        .await?
        .find_one(doc! { "_id": task_id.to_string() })
        .await
        .map_err(mongo_err)?;
    let places = document
        .as_ref()
        .and_then(|document| document.get_array("places").ok());
    for place in places.into_iter().flatten().filter_map(Bson::as_document) {
        let (Ok(run), Ok(held)) = (place.get_str("i"), place.get_array("a")) else {
            continue;
        };
        if wanted
            .iter()
            .all(|pair| held.iter().any(|held| held.as_str() == Some(pair.as_str())))
        {
            runs.insert(run.to_owned());
        }
    }
    Ok(runs)
}

/// The runs in [`CC_COL`] listed under every one of `pairs`.
async fn listed_runs(
    pool: &MongoPool,
    task_id: &TaskId,
    pairs: &[(String, String)],
) -> RustvelloResult<HashSet<String>> {
    let documents: Vec<Document> = listed(pool)
        .await?
        .find(doc! { "_id": { "$in": pair_keys(task_id, pairs) } })
        .await
        .map_err(mongo_err)?
        .try_collect()
        .await
        .map_err(mongo_err)?;
    // A pair without a document has no runs.
    if documents.len() < pairs.len() {
        return Ok(HashSet::new());
    }
    let mut runs: Option<HashSet<String>> = None;
    for document in &documents {
        let members: HashSet<String> = document
            .get_array("invocations")
            .into_iter()
            .flatten()
            .filter_map(|run| run.as_str().map(ToOwned::to_owned))
            .collect();
        runs = Some(match runs {
            Some(runs) => runs.intersection(&members).cloned().collect(),
            None => members,
        });
    }
    Ok(runs.unwrap_or_default())
}

/// Drop listed runs that have ended or were purged: a worker before 0.17 that is
/// killed after the end was saved leaves them behind, and nothing says when. Only
/// done when they stand in somebody's way.
async fn forget_finished(
    pool: &MongoPool,
    task_id: &TaskId,
    pairs: &[(String, String)],
    runs: &mut HashSet<String>,
) -> RustvelloResult<()> {
    let ids: Vec<&str> = runs.iter().map(String::as_str).collect();
    let unfinished: Vec<Document> = pool
        .db()
        .await?
        .collection::<Document>(STATUS_COL)
        .find(doc! {
            "_id": { "$in": &ids },
            "status_name": { "$nin": status_names(InvocationStatus::final_statuses()) },
        })
        .projection(doc! { "_id": 1 })
        .await
        .map_err(mongo_err)?
        .try_collect()
        .await
        .map_err(mongo_err)?;
    let unfinished: HashSet<&str> = unfinished
        .iter()
        .filter_map(|status| status.get_str("_id").ok())
        .collect();
    let finished: Vec<&str> = ids
        .into_iter()
        .filter(|id| !unfinished.contains(id))
        .collect();
    if finished.is_empty() {
        return Ok(());
    }
    listed(pool)
        .await?
        .update_many(
            doc! { "_id": { "$in": pair_keys(task_id, pairs) } },
            doc! { "$pull": { "invocations": { "$in": finished } } },
        )
        .await
        .map_err(mongo_err)?;
    runs.retain(|run| unfinished.contains(run.as_str()));
    Ok(())
}

fn pair_keys(task_id: &TaskId, pairs: &[(String, String)]) -> Vec<String> {
    pairs
        .iter()
        .map(|(key, value)| cc_pair_mongo_key(task_id, key, value))
        .collect()
}

/// Places older than `held_for` whose run cannot use them any more. Each place is
/// read before the status of its run, so a place that was confirmed in between
/// has another token and stays.
fn stale_places(held_for: Duration, limit: usize) -> Vec<Document> {
    let held_ms = i64::try_from(held_for.as_millis()).unwrap_or(i64::MAX);
    let mut useless = status_names(InvocationStatus::final_statuses());
    useless.extend(status_names(&[
        InvocationStatus::Retry,
        InvocationStatus::ConcurrencyControlled,
    ]));
    vec![
        doc! { "$match": { "places.i": { "$type": "string" } } },
        doc! { "$unwind": "$places" },
        doc! { "$match": { "$expr": {
            "$gte": [{ "$subtract": ["$$NOW", "$places.at"] }, held_ms],
        } } },
        doc! { "$lookup": {
            "from": STATUS_COL,
            "localField": "places.i",
            "foreignField": "_id",
            "as": "run",
        } },
        doc! { "$match": { "$or": [
            { "run": { "$size": 0 } },
            { "run.status_name": { "$in": useless } },
        ] } },
        // A run in the line of a rate limit keeps its place in any status. It is
        // marked, and beside another broker the mark is all there is to see here.
        doc! { "$match": { format!("run.{RATED}"): { "$ne": true } } },
        doc! { "$lookup": {
            "from": crate::broker::QUEUE_COL,
            "localField": "places.i",
            "foreignField": "invocation_id",
            "as": "queued",
        } },
        doc! { "$match": { "queued.rate_key": { "$not": { "$type": "string" } } } },
        doc! { "$limit": i64::try_from(limit).unwrap_or(i64::MAX) },
        doc! { "$project": { "token": "$places.t" } },
    ]
}

async fn admission(pool: &MongoPool) -> RustvelloResult<Collection<Document>> {
    Ok(pool.db().await?.collection(ADMISSION_COL))
}

async fn listed(pool: &MongoPool) -> RustvelloResult<Collection<Document>> {
    Ok(pool.db().await?.collection(CC_COL))
}

#[async_trait]
impl OrchestratorConcurrency for MongoOrchestrator {
    async fn check_running_concurrency(
        &self,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        let mut filter = doc! { "status_name": { "$in": ["PENDING", "RUNNING"] } };
        match cc_args {
            Some(args) => {
                let runs = runs_with(&self.pool, task_id, &args.cc_arg_pairs()).await?;
                filter.insert("_id", doc! { "$in": Vec::from_iter(runs) });
            }
            None => {
                filter.insert("task_id", task_id.to_string());
            }
        }
        let count = self
            .pool
            .db()
            .await?
            .collection::<Document>(STATUS_COL)
            .count_documents(filter)
            .await
            .map_err(mongo_err)?;
        Ok(count < u64::from(task_config.running_concurrency.unwrap_or(1)))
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
        let listed = listed(&self.pool).await?;
        for key in pair_keys(task_id, &args.cc_arg_pairs()) {
            listed
                .update_one(
                    doc! { "_id": key },
                    doc! { "$addToSet": { "invocations": invocation_id.as_str() } },
                )
                .upsert(true)
                .await
                .map_err(mongo_err)?;
        }
        Ok(())
    }

    async fn remove_from_concurrency_index(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        match place_of(&self.pool, invocation_id).await? {
            Some(place) => release(&self.pool, &place).await,
            None => Ok(()),
        }
    }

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
        let whole_task = SerializedArguments::default();
        take(
            &self.pool,
            invocation_id,
            task_id,
            task_config.running_concurrency.unwrap_or(1),
            cc_args.unwrap_or(&whole_task),
        )
        .await
    }

    async fn release_stale_places(
        &self,
        held_for: Duration,
        limit: usize,
    ) -> RustvelloResult<Vec<TaskId>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let stale: Vec<Document> = admission(&self.pool)
            .await?
            .aggregate(stale_places(held_for, limit))
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)?;
        let mut by_task: BTreeMap<&str, Vec<ObjectId>> = BTreeMap::new();
        for place in &stale {
            if let (Ok(task), Ok(token)) = (place.get_str("_id"), place.get_object_id("token")) {
                by_task.entry(task).or_default().push(token);
            }
        }
        let mut freed = Vec::with_capacity(by_task.len());
        for (task, tokens) in by_task {
            if remove_places(&self.pool, task, &tokens).await? {
                freed.push(task.parse::<TaskId>().map_err(|error| {
                    RustvelloError::Serialization {
                        message: format!("task id of a place: {error}"),
                    }
                })?);
            }
        }
        Ok(freed)
    }

    async fn park_invocation(&self, parked: &ParkedInvocation) -> RustvelloResult<()> {
        parking::park_alone(&self.pool, parked).await
    }

    async fn wake_next_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Option<ParkedInvocation>> {
        parking::wake_next(&self.pool, task_id, cc_key).await
    }

    async fn get_parked_keys(
        &self,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Vec<(TaskId, String)>> {
        parking::keys(&self.pool, task_id).await
    }

    async fn get_parked_invocations(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Vec<ParkedInvocation>> {
        parking::list(&self.pool, task_id, cc_key).await
    }

    async fn remove_parked_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        parking::unpark_alone(&self.pool, invocation_id).await
    }
}

#[cfg(test)]
mod tests;
