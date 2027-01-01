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
//! A run that was submitted under a limit is *listed*: its status has the field
//! [`ARGUMENTS`] until its attempt ends. A listed run that a worker has counts too, once,
//! also if it has no place. All reads stop at the limit.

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
use rustvello_core::page::{Page, PageSize, SinceCursor};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use super::rate::RATED;
use super::{parking, status_names, MongoOrchestrator, ADMISSION_COL, ARGUMENTS, STATUS_COL};
use crate::connection::{is_duplicate_key, mongo_err, MongoPool};
use crate::indexes;
use crate::page::{self, Lines};

/// Two first claims of a task may both try to create its document; the server
/// then refuses one of them.
const MAX_CREATE_RACES: usize = 5;

/// The statuses of a run that a worker has.
const HELD: [InvocationStatus; 2] = [InvocationStatus::Pending, InvocationStatus::Running];

/// The place of a run as it was when it was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Place {
    /// `_id` of the task's document.
    task: String,
    token: ObjectId,
}

/// The place `invocation_id` holds. Read it before the end of the attempt is saved:
/// afterwards another worker may take the run again.
pub(crate) async fn place_of(
    pool: &MongoPool,
    invocation_id: &InvocationId,
) -> RustvelloResult<Option<Place>> {
    let id = invocation_id.as_str();
    let document = admission(pool)
        .await?
        .find_one(doc! { "places.i": id })
        .projection(doc! { "places": { "$elemMatch": { "i": id } } })
        .await
        .map_err(mongo_err)?;
    Ok(document.as_ref().and_then(read_place))
}

fn read_place(document: &Document) -> Option<Place> {
    let place = document.get_array("places").ok()?.first()?.as_document()?;
    Some(Place {
        task: document.get_str("_id").ok()?.to_owned(),
        token: place.get_object_id("t").ok()?,
    })
}

/// Give back exactly the place that was read. Safe to repeat.
pub(crate) async fn release(pool: &MongoPool, place: &Place) -> RustvelloResult<()> {
    remove_places(pool, &place.task, &[place.token]).await?;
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
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let others = listed_runs(pool, task_id, args, Some(own), limit).await?;
    if others.len() >= limit {
        return Ok(false);
    }
    let token = ObjectId::new();
    let update = take_update(own, &pair_texts(args), &others, limit, token);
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
/// arguments. `listed` are the [`listed_runs`], which count too.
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
            { "$setEquals": [{ "$literal": pairs }, "$$this.a"] },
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

/// The field `a` of a place.
fn pair_texts(args: &SerializedArguments) -> Vec<String> {
    args.cc_arg_pairs()
        .iter()
        .map(|(key, value)| format!("{key}\x1f{value}"))
        .collect()
}

/// Runs of other ids than `own` that are listed under the same arguments and that a
/// worker has; at most `most`.
async fn listed_runs(
    pool: &MongoPool,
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
    ids(pool, filter, index, most).await
}

/// The ids of at most `most` runs by their status.
async fn ids(
    pool: &MongoPool,
    filter: Document,
    index: Document,
    most: usize,
) -> RustvelloResult<HashSet<String>> {
    let runs = Lines {
        collection: STATUS_COL,
        filter,
        index,
        fields: indexes::by_id(),
        most,
        ..Lines::default()
    };
    let runs = runs.read(pool).await?;
    let ids = runs.iter().filter_map(|run| run.get_str("_id").ok());
    Ok(ids.map(ToOwned::to_owned).collect())
}

/// The runs that hold a place of these arguments. There are as many as the limit allows.
async fn holders(
    pool: &MongoPool,
    task_id: &TaskId,
    args: &SerializedArguments,
) -> RustvelloResult<Vec<String>> {
    let document = admission(pool)
        .await?
        .find_one(doc! { "_id": task_id.to_string() })
        .await
        .map_err(mongo_err)?;
    let places = document
        .as_ref()
        .and_then(|document| document.get_array("places").ok());
    let wanted = pair_texts(args);
    let wanted: HashSet<&str> = wanted.iter().map(String::as_str).collect();
    let same = |place: &&Document| {
        let held = place.get_array("a").into_iter().flatten();
        held.filter_map(Bson::as_str).collect::<HashSet<_>>() == wanted
    };
    Ok(places
        .into_iter()
        .flatten()
        .filter_map(Bson::as_document)
        .filter(same)
        .filter_map(|place| place.get_str("i").ok().map(ToOwned::to_owned))
        .collect())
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

async fn statuses(pool: &MongoPool) -> RustvelloResult<Collection<Document>> {
    Ok(pool.db().await?.collection(STATUS_COL))
}

#[async_trait]
impl OrchestratorConcurrency for MongoOrchestrator {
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
        let mut running = listed_runs(&self.pool, task_id, args, None, limit).await?;
        if running.len() < limit {
            let holders = holders(&self.pool, task_id, args).await?;
            let most = holders.len();
            let filter = doc! {
                "_id": { "$in": holders },
                "status_name": { "$in": status_names(&HELD) },
            };
            running.extend(ids(&self.pool, filter, indexes::by_id(), most).await?);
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
        statuses(&self.pool)
            .await?
            .update_one(
                doc! { "_id": invocation_id.as_str(), "task_id": task_id.to_string() },
                doc! { "$set": { ARGUMENTS: SerializedArguments::cc_key(Some(args)) } },
            )
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn remove_from_concurrency_index(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        statuses(&self.pool)
            .await?
            .update_one(
                doc! { "_id": invocation_id.as_str() },
                doc! { "$unset": { ARGUMENTS: "" } },
            )
            .await
            .map_err(mongo_err)?;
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
        parking::unpark_alone(&self.pool, invocation_id).await
    }
}

#[cfg(test)]
mod tests;
