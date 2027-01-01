//! Signs of life of the workers, whose turn a service is, and which runs are lost.
//!
//! The time of a sign of life is a text (RFC 3339, in UTC), as older versions read and
//! write it. Such texts sort like the times they stand for.

use std::collections::{HashMap, HashSet};
use std::sync::{MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::future::try_join;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::ReturnDocument;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{
    page_of_turns, ActiveRunnerInfo, AtomicServiceExecution, OrchestratorRecovery,
};
use rustvello_core::page::{
    ActiveRunnerFilter, Order, Page, PageSize, SinceCursor, StaleRun, TurnCursor, MAX_BATCH_IDS,
};
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::InvocationStatus;

use super::{
    blocking, deserialize_record, status_names, MongoOrchestrator, ATOMIC_TIMELINE_COL,
    HEARTBEAT_COL, STATUS_COL, TURNS_COL,
};
use crate::connection::{is_duplicate_key, mongo_err};
use crate::indexes;
use crate::page::{self, date, Lines};
use crate::state_backend::{HISTORY_COL, RUNNER_CTX_COL};

/// Nobody needs a turn for longer, and the server refuses a time too far away.
const LONGEST_HOLD: Duration = Duration::from_secs(365 * 24 * 3600);

/// Two workers may both try to create the document of a service; the server then
/// refuses one of them.
const MAX_CREATE_RACES: usize = 5;

/// Turns of the atomic service that are kept for the monitor.
const MAX_TIMELINE: usize = 200;

/// Blocks of [`MAX_BATCH_IDS`] old runners that one call of `forget_runners` looks at in
/// each list. Those that a run names stay for good, so there may be many.
const BLOCKS_AT_ONCE: usize = 2;

/// The time that was `ago` before now.
fn before(ago: Duration) -> DateTime<Utc> {
    chrono::Duration::from_std(ago)
        .ok()
        .and_then(|ago| Utc::now().checked_sub_signed(ago))
        .unwrap_or(page::OLDEST)
}

/// One `update` command for the signs of life of these runners.
fn signs_of_life(runner_ids: &[RunnerId], can_run_atomic_service: bool) -> Document {
    let now = Utc::now();
    let updates: Vec<Document> = runner_ids
        .iter()
        .map(|runner_id| {
            doc! {
                "q": { "_id": runner_id.as_str() },
                "u": {
                    "$set": {
                        "timestamp": now.to_rfc3339(),
                        "can_run_atomic_service": can_run_atomic_service,
                    },
                    "$setOnInsert": { "created_at": date(now) },
                },
                "upsert": true,
            }
        })
        .collect();
    doc! { "update": HEARTBEAT_COL, "updates": updates, "ordered": false }
}

/// The filter for runners with a sign of life since `since`.
fn active(since: DateTime<Utc>, can_run_atomic_service: Option<bool>) -> Document {
    let mut filter = doc! { "timestamp": { "$gte": since.to_rfc3339() } };
    match can_run_atomic_service {
        // An older version does not say it, and calls each of its runners a whole one.
        Some(true) => filter.insert("can_run_atomic_service", doc! { "$ne": false }),
        Some(false) => filter.insert("can_run_atomic_service", false),
        None => None,
    };
    filter
}

/// `None`: a document without a readable time.
fn active_runner(document: &Document) -> Option<ActiveRunnerInfo> {
    let id = document.get_str("_id").ok()?;
    let seen = DateTime::parse_from_rfc3339(document.get_str("timestamp").ok()?).ok()?;
    let seen = seen.with_timezone(&Utc);
    let created = document.contains_key("created_at");
    Some(ActiveRunnerInfo {
        runner_id: RunnerId::from_string(id.to_owned()),
        creation_time: if created {
            page::time(document, "created_at")
        } else {
            seen
        },
        last_heartbeat: seen,
        can_run_atomic_service: document.get_bool("can_run_atomic_service").unwrap_or(true),
        last_service_start: None,
        last_service_end: None,
    })
}

/// Turns of the atomic service, the last one first.
fn service_turns(skip: usize, most: usize) -> Lines {
    Lines {
        collection: ATOMIC_TIMELINE_COL,
        index: indexes::service_turns(),
        sort: indexes::service_turns(),
        skip,
        most,
        ..Lines::default()
    }
}

/// The update that gives `runner_id` the turn if it is free, on the server's clock.
/// A service that nobody has had yet has no time, which sorts before every time.
fn turn_update(runner_id: &RunnerId, hold: Duration) -> Document {
    let hold = i64::try_from(hold.min(LONGEST_HOLD).as_millis()).unwrap_or(i64::MAX);
    let me = doc! { "$literal": runner_id.as_str() };
    let free = doc! { "$or": [
        { "$eq": ["$runner_id", me.clone()] },
        { "$lte": ["$until", "$$NOW"] },
    ] };
    doc! { "$set": {
        "runner_id": { "$cond": [free.clone(), me, "$runner_id"] },
        "until": { "$cond": [free, { "$add": ["$$NOW", hold] }, "$until"] },
    } }
}

/// The runs of `stale_runs`, with one line more than the page.
///
/// A run of a runner without any sign of life counts from the time it got its status:
/// a worker that just started has not given one yet.
fn stale(
    status: InvocationStatus,
    before: DateTime<Utc>,
    after: Option<&SinceCursor>,
    size: PageSize,
) -> Vec<Document> {
    let order = Order::OldestFirst;
    let after = after.map(|after| (after.since, after.id.as_str().into()));
    let next = page::part("since", (None, None), after, order);
    // `$not` takes the runs without a date too; `run_is_stale` looks at their record.
    let old = doc! { "since": { "$not": { "$gt": date(before) } } };
    let in_status = doc! { "status_name": status.to_string() };
    let sort = doc! { "$sort": page::sorted_by("since", order) };
    let limit = doc! { "$limit": size.and_one() as i64 };
    if status != InvocationStatus::Running {
        return vec![
            doc! { "$match": { "$and": [in_status, old, next] } },
            sort,
            limit,
            doc! { "$project": { "since": 1, "record": 1 } },
        ];
    }
    vec![
        doc! { "$match": { "$and": [in_status, next] } },
        sort,
        doc! { "$lookup": {
            "from": HEARTBEAT_COL,
            "localField": "runner_id",
            "foreignField": "_id",
            "as": "signs",
        } },
        doc! { "$match": { "$or": [
            { "signs.timestamp": { "$lt": before.to_rfc3339() } },
            { "$and": [{ "signs": { "$size": 0 } }, old] },
        ] } },
        limit,
        doc! { "$project": { "since": 1, "record": 1, "signs._id": 1 } },
    ]
}

/// Whether the run is in its status for too long. The record tells it, not `since`: a
/// worker of an older version changes the status without the date.
fn run_is_stale(document: &Document, before: DateTime<Utc>) -> RustvelloResult<Option<StaleRun>> {
    let text = |field: &str| {
        document
            .get_str(field)
            .map_err(|e| RustvelloError::state_backend(e.to_string()))
    };
    let since = deserialize_record(text("record")?)?.timestamp;
    let quiet_runner = document
        .get_array("signs")
        .is_ok_and(|signs| !signs.is_empty());
    if !quiet_runner && since >= before {
        return Ok(None);
    }
    Ok(Some(StaleRun {
        invocation_id: InvocationId::from_string(text("_id")?.to_owned()),
        since,
    }))
}

impl MongoOrchestrator {
    /// Those of `runner_ids` that a stored run names: in its history, or as the worker
    /// that has it now.
    async fn named_runners(&self, runner_ids: &[&str]) -> RustvelloResult<HashSet<String>> {
        let db = self.pool.db().await?;
        let (history, statuses) = (
            db.collection::<Document>(HISTORY_COL),
            db.collection::<Document>(STATUS_COL),
        );
        let held = status_names(&[
            InvocationStatus::Pending,
            InvocationStatus::Running,
            InvocationStatus::Paused,
        ]);
        let these = doc! { "$in": runner_ids };
        let of_runs = doc! { "status_name": { "$in": held }, "runner_id": these.clone() };
        let (then, now) = try_join(
            async {
                history
                    .distinct("runner_id", doc! { "runner_id": these })
                    .await
            },
            async { statuses.distinct("runner_id", of_runs).await },
        )
        .await
        .map_err(mongo_err)?;
        Ok(then
            .iter()
            .chain(&now)
            .filter_map(Bson::as_str)
            .map(ToOwned::to_owned)
            .collect())
    }

    /// Runners whose time in `field` is before `limit`, the oldest first, those after the
    /// document `after`.
    async fn old_runners(
        &self,
        collection: &'static str,
        field: &str,
        limit: &Bson,
        after: Option<&Document>,
    ) -> RustvelloResult<Vec<Document>> {
        let mut times = doc! { "$lt": limit.clone() };
        let mut filter = Document::new();
        if let Some(after) = after {
            let (time, id) = (after.get(field).cloned(), after.get("_id").cloned());
            times.insert("$gte", time.clone());
            filter = page::past(field, time, id, Order::OldestFirst);
        }
        filter.insert(field, times);
        Lines {
            collection,
            filter,
            index: indexes::runners_by_time(field),
            sort: indexes::runners_by_time(field),
            fields: doc! { field: 1 },
            most: MAX_BATCH_IDS,
            ..Lines::default()
        }
        .read(&self.pool)
        .await
    }

    /// By collection, where the next call of `forget_runners` goes on.
    fn looked_at(&self) -> MutexGuard<'_, HashMap<&'static str, Document>> {
        self.looked_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    async fn with_signs_of_life(&self, runner_ids: &[&str]) -> RustvelloResult<HashSet<String>> {
        let signs = Lines {
            collection: HEARTBEAT_COL,
            filter: doc! { "_id": { "$in": runner_ids } },
            index: indexes::by_id(),
            fields: indexes::by_id(),
            most: runner_ids.len(),
            ..Lines::default()
        };
        let signs = signs.read(&self.pool).await?;
        let ids = signs.iter().filter_map(|sign| sign.get_str("_id").ok());
        Ok(ids.map(ToOwned::to_owned).collect())
    }

    /// Remove the contexts and signs of life of those of `runner_ids` that no run and no
    /// slot of theirs names, at most `most`. Returns how many.
    async fn forget_unnamed(&self, runner_ids: &[&str], most: usize) -> RustvelloResult<usize> {
        if runner_ids.is_empty() {
            return Ok(0);
        }
        let db = self.pool.db().await?;
        let contexts = db.collection::<Document>(RUNNER_CTX_COL);
        let signs = db.collection::<Document>(HEARTBEAT_COL);
        let children = doc! { "parent_runner_id": { "$in": runner_ids } };
        let (named, parents) = try_join(self.named_runners(runner_ids), async {
            contexts
                .distinct("parent_runner_id", children)
                .await
                .map_err(mongo_err)
        })
        .await?;
        let parents: HashSet<&str> = parents.iter().filter_map(Bson::as_str).collect();
        let gone: Vec<&str> = runner_ids
            .iter()
            .filter(|id| !named.contains(**id) && !parents.contains(**id))
            .take(most)
            .copied()
            .collect();
        if gone.is_empty() {
            return Ok(0);
        }
        // The sign of life last: after a crash in between, the next pass finds it.
        for collection in [contexts, signs] {
            collection
                .delete_many(doc! { "_id": { "$in": &gone } })
                .await
                .map_err(mongo_err)?;
        }
        Ok(gone.len())
    }
}

#[async_trait]
impl OrchestratorRecovery for MongoOrchestrator {
    async fn register_heartbeat(
        &self,
        runner_id: &RunnerId,
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        self.register_heartbeats(std::slice::from_ref(runner_id), can_run_atomic_service)
            .await
    }

    async fn register_heartbeats(
        &self,
        runner_ids: &[RunnerId],
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        for block in runner_ids.chunks(MAX_BATCH_IDS) {
            let command = signs_of_life(block, can_run_atomic_service);
            if !blocking::update_all(&db, command, "recording signs of life").await? {
                tracing::debug!("some signs of life were not recorded; the next ones will be");
            }
        }
        Ok(())
    }

    async fn leave(&self, runner_ids: &[RunnerId]) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        for block in runner_ids.chunks(MAX_BATCH_IDS) {
            let ids: Vec<&str> = block.iter().map(RunnerId::as_str).collect();
            for (collection, field) in [(TURNS_COL, "runner_id"), (HEARTBEAT_COL, "_id")] {
                db.collection::<Document>(collection)
                    .delete_many(doc! { field: { "$in": &ids } })
                    .await
                    .map_err(mongo_err)?;
            }
        }
        Ok(())
    }

    /// First those whose signs of life are old. Then those of which only the context is
    /// left, because they said goodbye. Each call looks at a bounded part and the next one
    /// goes on there, from the start again after the end.
    async fn forget_runners(&self, older: Duration, most: usize) -> RustvelloResult<usize> {
        let before = before(older);
        let quiet = (HEARTBEAT_COL, "timestamp", Bson::from(before.to_rfc3339()));
        let gone = (RUNNER_CTX_COL, "started_at", Bson::from(date(before)));
        let mut forgotten = 0;
        for (collection, field, limit) in [quiet, gone] {
            let mut after = self.looked_at().remove(collection);
            let mut blocks = 0;
            while forgotten < most && blocks < BLOCKS_AT_ONCE {
                let runners = self
                    .old_runners(collection, field, &limit, after.as_ref())
                    .await?;
                let mut ids: Vec<&str> = runners
                    .iter()
                    .filter_map(|runner| runner.get_str("_id").ok())
                    .collect();
                if collection == RUNNER_CTX_COL {
                    let alive = self.with_signs_of_life(&ids).await?;
                    ids.retain(|id| !alive.contains(*id));
                }
                forgotten += self.forget_unnamed(&ids, most - forgotten).await?;
                blocks += 1;
                if forgotten >= most {
                    // The rest of this block is not done.
                    break;
                }
                if runners.len() < MAX_BATCH_IDS {
                    after = None;
                    break;
                }
                after = runners.into_iter().next_back();
            }
            if let Some(after) = after {
                self.looked_at().insert(collection, after);
            }
        }
        Ok(forgotten)
    }

    async fn take_turn(
        &self,
        service: &str,
        runner_id: &RunnerId,
        hold: Duration,
    ) -> RustvelloResult<bool> {
        let turns = self.pool.db().await?.collection::<Document>(TURNS_COL);
        let update = turn_update(runner_id, hold);
        let mut races = 0;
        loop {
            let after = turns
                .find_one_and_update(doc! { "_id": service }, vec![update.clone()])
                .upsert(true)
                .return_document(ReturnDocument::After)
                .await;
            match after {
                Ok(turn) => {
                    let holder = turn
                        .as_ref()
                        .and_then(|turn| turn.get_str("runner_id").ok());
                    return Ok(holder == Some(runner_id.as_str()));
                }
                Err(error) if is_duplicate_key(&error) && races < MAX_CREATE_RACES => races += 1,
                Err(error) => return Err(mongo_err(error)),
            }
        }
    }

    async fn stale_runs(
        &self,
        status: InvocationStatus,
        older: Duration,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<StaleRun, SinceCursor>> {
        let before = before(older);
        let stages = stale(status, before, after, size);
        let index = indexes::runs_by_age();
        let runs = page::aggregate(&self.pool, STATUS_COL, index, stages).await?;
        let page = Page::of(runs, size, |run| {
            let id = run.get_str("_id").unwrap_or_default().to_owned();
            SinceCursor::new(page::time(run, "since"), InvocationId::from_string(id))
        });
        let mut items = Vec::with_capacity(page.items.len());
        for run in &page.items {
            items.extend(run_is_stale(run, before)?);
        }
        let next = page.next;
        Ok(Page { items, next })
    }

    async fn list_active_runners(
        &self,
        filter: &ActiveRunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ActiveRunnerInfo, RunnerId>> {
        let mut filter = active(before(filter.seen_within), filter.can_run_atomic_service);
        if let Some(after) = after {
            filter.insert("_id", doc! { "$gt": after.as_str() });
        }
        let runners = Lines {
            collection: HEARTBEAT_COL,
            filter,
            index: indexes::by_id(),
            sort: indexes::by_id(),
            most: size.and_one(),
            ..Lines::default()
        }
        .read(&self.pool)
        .await?;
        let page = Page::of(runners, size, |runner| {
            RunnerId::from_string(runner.get_str("_id").unwrap_or_default().to_owned())
        });
        Ok(Page {
            items: page.items.iter().filter_map(active_runner).collect(),
            next: page.next,
        })
    }

    async fn signs_of_life(
        &self,
        runner_ids: &[RunnerId],
    ) -> RustvelloResult<Vec<ActiveRunnerInfo>> {
        let ids: Vec<&str> = runner_ids.iter().map(RunnerId::as_str).collect();
        let runners = Lines {
            collection: HEARTBEAT_COL,
            filter: doc! { "_id": { "$in": ids } },
            index: indexes::by_id(),
            sort: indexes::by_id(),
            most: runner_ids.len().max(1),
            ..Lines::default()
        };
        let runners = runners.read(&self.pool).await?;
        Ok(runners.iter().filter_map(active_runner).collect())
    }

    async fn count_active_runners(&self, timeout_seconds: u64) -> RustvelloResult<Option<usize>> {
        let whole = active(before(Duration::from_secs(timeout_seconds)), Some(true));
        let index = indexes::runners_by_time("timestamp");
        let count = page::count(&self.pool, HEARTBEAT_COL, whole, index, u64::MAX).await?;
        Ok(Some(usize::try_from(count.number()).unwrap_or(usize::MAX)))
    }

    async fn record_atomic_service_execution(
        &self,
        runner_id: &RunnerId,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        let timeline = db.collection::<Document>(ATOMIC_TIMELINE_COL);
        timeline
            .insert_one(doc! {
                "runner_id": runner_id.as_str(),
                "start": date(start),
                "end": date(end),
            })
            .await
            .map_err(mongo_err)?;
        // Two workers may both miss a line here; the next one removes it.
        let old = service_turns(MAX_TIMELINE, MAX_BATCH_IDS);
        let old: Vec<Bson> = old
            .read(&self.pool)
            .await?
            .iter()
            .filter_map(|line| line.get("_id").cloned())
            .collect();
        if !old.is_empty() {
            timeline
                .delete_many(doc! { "_id": { "$in": old } })
                .await
                .map_err(mongo_err)?;
        }
        Ok(())
    }

    async fn service_turns(
        &self,
        runner_id: Option<&RunnerId>,
        after: Option<&TurnCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<AtomicServiceExecution, TurnCursor>> {
        let lines = service_turns(0, MAX_TIMELINE).read(&self.pool).await?;
        let turn = |line: &Document| {
            Ok(AtomicServiceExecution {
                runner_id: line
                    .get_str("runner_id")
                    .map_err(|e| RustvelloError::state_backend(e.to_string()))?
                    .to_owned(),
                start: page::time(line, "start"),
                end: page::time(line, "end"),
            })
        };
        let turns: Vec<_> = lines.iter().map(turn).collect::<RustvelloResult<_>>()?;
        Ok(page_of_turns(turns, runner_id, after, size))
    }
}

#[cfg(test)]
mod tests {
    use rustvello_proto::status::InvocationStatusRecord;

    use super::super::serialize_record;
    use super::*;

    #[test]
    fn signs_of_life_are_one_command() {
        let runners = [RunnerId::from("worker"), RunnerId::from("worker/1")];
        let command = signs_of_life(&runners, false);
        assert_eq!(command.keys().next().map(String::as_str), Some("update"));
        let updates = command.get_array("updates").unwrap();
        assert_eq!(updates.len(), 2);
        let update = updates[1].as_document().unwrap();
        let set = update.get_document("u").unwrap().get_document("$set");
        let set = set.unwrap();
        assert!(!set.get_bool("can_run_atomic_service").unwrap());
        assert!(
            set.get_str("timestamp").is_ok(),
            "older versions read a text"
        );
    }

    #[test]
    fn a_runner_of_an_older_version_is_a_whole_one() {
        let now = Utc::now();
        let old = doc! { "_id": "worker", "timestamp": now.to_rfc3339() };
        let runner = active_runner(&old).unwrap();
        assert!(runner.can_run_atomic_service);
        assert_eq!((runner.creation_time, runner.last_heartbeat), (now, now));
        let whole = active(now, Some(true));
        let missing_counts = doc! { "$ne": false };
        let filter = whole.get_document("can_run_atomic_service").unwrap();
        assert_eq!(filter, &missing_counts);
        assert!(active_runner(&doc! { "_id": "worker" }).is_none());
    }

    /// `since` is right as long as nobody of an older version changed the status.
    #[test]
    fn the_record_says_how_long_a_run_is_in_its_status() {
        let now = Utc::now();
        let record = |at| {
            let mut record = InvocationStatusRecord::new(InvocationStatus::Pending, None);
            record.timestamp = at;
            serialize_record(&record).unwrap()
        };
        let hour = chrono::Duration::hours(1);
        let fresh = doc! { "_id": "run", "record": record(now), "since": date(now - hour) };
        assert_eq!(run_is_stale(&fresh, now - hour / 2).unwrap(), None);
        let old = doc! { "_id": "run", "record": record(now - hour) };
        let stale = run_is_stale(&old, now - hour / 2).unwrap().unwrap();
        assert_eq!(stale.since, now - hour);
        let mut quiet = fresh;
        quiet.insert("signs", vec![doc! { "_id": "worker" }]);
        assert!(run_is_stale(&quiet, now - hour / 2).unwrap().is_some());
    }
}
