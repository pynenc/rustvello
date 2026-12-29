//! Submissions, one transaction per block: every run of the block or none.
//!
//! What runs share is written before the transaction, because a transaction may
//! only write documents of its own runs: the arguments, the runner, and the entries
//! of `route_call` with `index_cc`. If the transaction then fails, they are left
//! over: other runs use the same ones, or a later cleanup removes them.
//!
//! A run with a rate limit is counted in its line before the transaction, saved as
//! waiting in it, and the next runs of the line are called after it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures_util::future::try_join;
use mongodb::bson::{doc, Document};
use mongodb::options::ReturnDocument;
use mongodb::{ClientSession, Collection, Database};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::OrchestratorConcurrency;
use rustvello_core::publication::{SubmissionPublication, MAX_SUBMIT_BLOCK};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use crate::broker::QUEUE_COL;
use crate::connection::{is_duplicate_key, mongo_err, MongoPool};
use crate::failpoints::boundary;
use crate::orchestrator::rate::{waiting_entry, Joining, Runs, RATED};
use crate::orchestrator::{MongoOrchestrator, STATUS_COL};
use crate::payload_store::only_duplicates;
use crate::publication::{
    find_all, invalid, next_count, queue_entry, server_time, status_fields, validate_route,
};
use crate::state_backend::{
    call_document, history_document, invocation_fields, runner_context_fields, workflow_run_fields,
    CALL_COL, HISTORY_COL, INV_COL, RUNNER_CTX_COL, WF_RUNS_COL,
};
use crate::transaction::{self, TxError};

/// One document per submission: `identity` is what a repeated submission must
/// equal, or empty when its run was removed by a purge of everything.
pub(crate) const SUBMISSIONS_COL: &str = "orch_submissions";

/// A submission does not write the time of use of a call that has a newer one:
/// runs without arguments all share one call.
pub(crate) const CALL_FRESH_MS: i64 = 60 * 1000;

/// How often a purge may delete a call between two steps of [`save_calls`].
const CALL_ATTEMPTS: usize = 3;

/// The IDs stay taken after a purge of everything.
pub(crate) async fn forget_submissions(db: &Database) -> RustvelloResult<()> {
    db.collection::<Document>(SUBMISSIONS_COL)
        .update_many(doc! {}, doc! { "$set": { "identity": "" } })
        .await
        .map_err(mongo_err)?;
    Ok(())
}

/// What identifies the content of a submission. The ID of a call contains a hash
/// of its arguments, so they are not stored a second time.
fn identity(submission: &SubmissionPublication) -> RustvelloResult<String> {
    let invocation = &submission.invocation;
    if invocation.task_id != submission.call.task_id
        || invocation.call_id != submission.call.call_id
    {
        return Err(invalid("invocation and call identities differ"));
    }
    validate_route(&submission.route)?;
    if let Some(rate) = &submission.rate {
        validate_route(&rate.route)?;
    }
    serde_json::to_string(&serde_json::json!({
        "call": submission.call.call_id.to_string(),
        "parent": invocation.parent_invocation_id,
        "workflow": invocation.workflow,
        "trace": invocation.trace_context,
        "queue": submission.route.queue,
        "priority": submission.route.priority,
        "workflow_root": submission.workflow_root,
        "cc": submission.cc_arguments,
    }))
    .map_err(|_| invalid("invalid submission"))
}

/// Submit every item or none; `false` marks an identical replay.
pub(crate) async fn submit_block(
    pool: &Arc<MongoPool>,
    items: Vec<SubmissionPublication>,
) -> RustvelloResult<Vec<bool>> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    if items.len() > MAX_SUBMIT_BLOCK {
        return Err(invalid("too many submissions in one block"));
    }
    let identities = items
        .iter()
        .map(identity)
        .collect::<RustvelloResult<Vec<_>>>()?;
    if items.iter().map(id_of).collect::<HashSet<_>>().len() < items.len() {
        return Err(invalid("the same submission ID appears twice in one block"));
    }
    let first = items[0].invocation.invocation_id.clone();
    boundary("submit.before_begin", first.as_str()).await?;

    let db = pool.db().await?;
    try_join(save_calls(&db, &items), save_runners(&db, &items)).await?;
    let orchestrator = MongoOrchestrator {
        pool: Arc::clone(pool),
    };
    for item in items.iter().filter(|item| item.cc_arguments.is_some()) {
        let run = &item.invocation;
        orchestrator
            .index_for_concurrency_control(
                &run.invocation_id,
                &run.task_id,
                item.cc_arguments.as_ref(),
            )
            .await?;
    }
    boundary("submit.call", first.as_str()).await?;
    let limits: Vec<_> = items.iter().map(|item| item.rate.as_ref()).collect();
    let joining = Joining::raise(pool, &limits).await?;
    boundary("submit.line", first.as_str()).await?;

    let block = Block {
        db,
        items,
        identities,
    };
    let published = transaction::run(pool, async move |session| block.publish(session).await).await;
    let created = match published {
        Ok(created) => created,
        Err(error) => {
            joining.give_up(pool, &error).await;
            return Err(error);
        }
    };
    boundary("submit.after_commit", first.as_str()).await?;
    joining.settle(pool, &created).await;
    Ok(created)
}

fn id_of(item: &SubmissionPublication) -> &str {
    item.invocation.invocation_id.as_str()
}

/// Store the calls and protect them from a purge while the submission runs: it
/// never deletes a call that was used in the last minutes.
async fn save_calls(db: &Database, items: &[SubmissionPublication]) -> RustvelloResult<()> {
    let collection = db.collection::<Document>(CALL_COL);
    let mut calls = BTreeMap::new();
    for item in items {
        let mut call = call_document(&item.call)?;
        call.insert("used_at", mongodb::bson::DateTime::now());
        calls.insert(item.call.call_id.to_string(), call);
    }
    let ids: Vec<&str> = calls.keys().map(String::as_str).collect();
    for _ in 0..CALL_ATTEMPTS {
        let Err(error) = collection.insert_many(calls.values()).ordered(false).await else {
            return Ok(());
        };
        if !only_duplicates(&error) {
            return Err(mongo_err(error));
        }
        // Some were there before, the others are there now.
        if still_there(&collection, &ids).await? {
            return Ok(());
        }
    }
    Err(RustvelloError::state_backend(
        "the arguments of a submission were purged at the same time; submit again",
    ))
}

/// Whether all these calls exist and are protected from now on.
async fn still_there(calls: &Collection<Document>, ids: &[&str]) -> RustvelloResult<bool> {
    let now = mongodb::bson::DateTime::now();
    let fresh = mongodb::bson::DateTime::from_millis(now.timestamp_millis() - CALL_FRESH_MS);
    let all = ids.len() as u64;
    let used_lately = calls
        .count_documents(doc! { "_id": { "$in": ids }, "used_at": { "$gte": fresh } })
        .await
        .map_err(mongo_err)?;
    if used_lately == all {
        return Ok(true);
    }
    let refreshed = calls
        .update_many(
            doc! { "_id": { "$in": ids } },
            doc! { "$max": { "used_at": now } },
        )
        .await
        .map_err(mongo_err)?;
    Ok(refreshed.matched_count == all)
}

/// One process submits a block: one runner, or a few.
async fn save_runners(db: &Database, items: &[SubmissionPublication]) -> RustvelloResult<()> {
    let contexts: BTreeMap<&str, _> = items
        .iter()
        .filter_map(|item| item.runner_context.as_ref())
        .map(|context| (context.runner_id.as_str(), context))
        .collect();
    let collection = db.collection::<Document>(RUNNER_CTX_COL);
    for (id, context) in contexts {
        collection
            .update_one(
                doc! { "_id": id },
                doc! { "$setOnInsert": runner_context_fields(context)? },
            )
            .upsert(true)
            .await
            .map_err(mongo_err)?;
    }
    Ok(())
}

struct Block {
    db: Database,
    items: Vec<SubmissionPublication>,
    /// The [`identity`] of each item.
    identities: Vec<String>,
}

impl Block {
    async fn publish(&self, session: &mut ClientSession) -> Result<Vec<bool>, TxError> {
        let first = id_of(&self.items[0]);
        let (created, at) = self.claim(session).await?;
        let new: Vec<&SubmissionPublication> = self
            .items
            .iter()
            .zip(&created)
            .filter_map(|(item, created)| created.then_some(item))
            .collect();
        if new.is_empty() {
            return Ok(created);
        }
        let mut statuses = Vec::with_capacity(new.len());
        let mut runs = Vec::with_capacity(new.len());
        let mut workflows = Vec::new();
        let mut history = Vec::with_capacity(new.len());
        let mut entries = Vec::with_capacity(new.len());
        for item in new {
            let mut run = item.invocation.clone();
            run.created_at = at;
            run.updated_at = at;
            let record = InvocationStatusRecord {
                status: InvocationStatus::Registered,
                timestamp: at,
                runner_id: Some(item.runner_id.clone()),
            };
            let id = run.invocation_id.as_str();
            let task = run.task_id.to_string();
            let mut about = doc! { "task_id": &task, "call_id": run.call_id.to_string(), "n": 1 };
            if item.rate.is_some() {
                about.insert(RATED, true);
            }
            statuses.push(with_id(id, about, status_fields(&record)?));
            runs.push(with_id(
                id,
                Document::new(),
                invocation_fields(&run, &run.call_id)?,
            ));
            if let Some(workflow) = run.workflow.as_ref().filter(|_| item.workflow_root) {
                workflows.push(with_id(
                    workflow.workflow_id.as_str(),
                    Document::new(),
                    workflow_run_fields(workflow),
                ));
            }
            history.push(history_document(&InvocationHistory::new(
                run.invocation_id.clone(),
                record,
                item.message(),
            ))?);
            // Their ids are made here, in the order of the block: first submitted,
            // first served.
            entries.push(match &item.rate {
                Some(rate) => {
                    let since = at.timestamp_micros();
                    waiting_entry(Runs::Queue, &run.invocation_id, rate, since)
                }
                None => queue_entry(&run.invocation_id, &task, &item.route, None),
            });
        }
        self.insert(session, STATUS_COL, statuses).await?;
        self.insert(session, INV_COL, runs).await?;
        boundary("submit.control", first).await?;
        self.insert(session, WF_RUNS_COL, workflows).await?;
        boundary("submit.workflow", first).await?;
        self.insert(session, HISTORY_COL, history).await?;
        boundary("submit.history", first).await?;
        self.insert(session, QUEUE_COL, entries).await?;
        boundary("submit.queue", first).await?;
        boundary("submit.before_commit", first).await?;
        Ok(created)
    }

    /// Take the IDs that are free and compare the others. Returns which are new,
    /// and the server's clock.
    async fn claim(
        &self,
        session: &mut ClientSession,
    ) -> Result<(Vec<bool>, DateTime<Utc>), TxError> {
        let submissions = self.db.collection::<Document>(SUBMISSIONS_COL);
        // One statement for the first ID, which is mostly the only one.
        let first = submissions
            .find_one_and_update(
                doc! { "_id": id_of(&self.items[0]) },
                vec![doc! { "$set": {
                    "identity": { "$ifNull": ["$identity", { "$literal": &self.identities[0] }] },
                    "n": next_count("n"),
                    "at": "$$NOW",
                } }],
            )
            .upsert(true)
            .return_document(ReturnDocument::After)
            .session(&mut *session)
            .await?
            .ok_or_else(|| RustvelloError::state_backend("a submission was not stored"))?;
        let at = server_time(&first, "at")?;
        let mut known = Vec::new();
        if first.get_i32("n").ok() != Some(1) {
            known.push(first);
        }
        if self.items.len() > 1 {
            let rest: Vec<&str> = self.items[1..].iter().map(id_of).collect();
            known.extend(
                find_all(
                    &self.db,
                    session,
                    SUBMISSIONS_COL,
                    doc! { "_id": { "$in": rest } },
                )
                .await?,
            );
        }
        let known: HashMap<&str, &str> = known
            .iter()
            .filter_map(|d| Some((d.get_str("_id").ok()?, d.get_str("identity").ok()?)))
            .collect();
        let mut created = Vec::with_capacity(self.items.len());
        let mut new = Vec::new();
        for (index, (item, identity)) in self.items.iter().zip(&self.identities).enumerate() {
            let id = id_of(item);
            match known.get(id) {
                Some(&"") => {
                    return Err(invalid("submission ID was removed; use a fresh ID").into())
                }
                Some(existing) if existing != identity => {
                    return Err(invalid(
                        "submission ID already accepted with different content or lineage",
                    )
                    .into())
                }
                Some(_) => created.push(false),
                None => {
                    created.push(true);
                    if index > 0 {
                        new.push(doc! { "_id": id, "identity": identity, "n": 1 });
                    }
                }
            }
        }
        if !new.is_empty() {
            // Taken by another process since they were read: the transaction starts
            // again and finds them.
            submissions.insert_many(new).session(&mut *session).await?;
        }
        Ok((created, at))
    }

    async fn insert(
        &self,
        session: &mut ClientSession,
        collection: &str,
        documents: Vec<Document>,
    ) -> Result<(), TxError> {
        if documents.is_empty() {
            return Ok(());
        }
        let inserted = self
            .db
            .collection::<Document>(collection)
            .insert_many(documents)
            .session(&mut *session)
            .await;
        match inserted {
            Ok(_) => Ok(()),
            // The submission ID was free, so its run is older than submission IDs.
            Err(error) if is_duplicate_key(&error) => {
                Err(invalid("submission ID belongs to a legacy invocation; use a fresh ID").into())
            }
            Err(error) => Err(error.into()),
        }
    }
}

fn with_id(id: &str, more: Document, fields: Document) -> Document {
    let mut document = doc! { "_id": id };
    document.extend(more);
    document.extend(fields);
    document
}
