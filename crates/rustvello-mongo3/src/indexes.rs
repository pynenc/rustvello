//! Every index.
//!
//! The keys that a query names (its `hint`) are functions, so that query and index
//! cannot differ. Uniqueness never depends on one of these; it always comes from `_id`.

use std::collections::BTreeMap;

use mongodb::bson::{doc, Document};
use mongodb::options::IndexOptions;
use mongodb::{Database, IndexModel};

use crate::broker::QUEUE_COL;
use crate::join::JOIN_COL;
use crate::orchestrator::{
    rate, ARGUMENTS, ATOMIC_TIMELINE_COL, AUTO_PURGE_COL, HEARTBEAT_COL, INTENTS_COL, PARKED_COL,
    PLACES_COL, STATUS_COL, WAITERS_COL,
};
use crate::payload_store::{CHUNKS_COL, HOLDERS_COL, PAYLOADS_COL};
use crate::state_backend::{HISTORY_COL, INV_COL, RUNNER_CTX_COL, WF_RUNS_COL};
use crate::trigger::{EVENT_RECORD_COL, TRIGGER_RUN_RECORD_COL, VALID_COL};

// ---------------------------------------------------------------------------
// The keys that queries name. A list is in the order of the last two.
// ---------------------------------------------------------------------------

pub(crate) fn by_id() -> Document {
    doc! { "_id": 1 }
}

/// Queue entries as they are claimed. All that are ready have the same `not_before`, so
/// they stand together, by priority and then by age. The others are behind them and are
/// not read; neither are those of another language.
pub(crate) fn claims() -> Document {
    doc! { "queue_name": 1, "language": 1, "not_before": 1, "priority": -1, "_id": 1 }
}

/// [`claims`] of one task.
pub(crate) fn claims_of_task() -> Document {
    doc! { "queue_name": 1, "task_id": 1, "not_before": 1, "priority": -1, "_id": 1 }
}

pub(crate) fn runs() -> Document {
    doc! { "created_at": -1, "_id": -1 }
}

pub(crate) fn runs_by_status() -> Document {
    doc! { "status_name": 1, "created_at": -1, "_id": -1 }
}

pub(crate) fn runs_by_task() -> Document {
    doc! { "task_id": 1, "status_name": 1, "created_at": -1, "_id": -1 }
}

/// With the status: all runs of a task without arguments have the same call.
pub(crate) fn runs_by_call() -> Document {
    doc! { "call_id": 1, "status_name": 1, "created_at": -1, "_id": -1 }
}

/// The runs listed under their limited arguments, the first submitted first.
pub(crate) fn runs_by_arguments() -> Document {
    doc! { "task_id": 1, ARGUMENTS: 1, "status_name": 1, "created_at": 1, "_id": 1 }
}

/// The places under a concurrency limit that count together.
pub(crate) fn places_by_arguments() -> Document {
    doc! { "task_id": 1, ARGUMENTS: 1, "_id": 1 }
}

/// For recovery: the runs of a status, those longest in it first.
pub(crate) fn runs_by_age() -> Document {
    doc! { "status_name": 1, "since": 1, "_id": 1 }
}

/// For [`children`](rustvello_core::page::RunsOf::Parent) (`parent_invocation_id`) and
/// members (`workflow_id`).
pub(crate) fn related_runs(field: &str) -> Document {
    doc! { field: 1, "created_at": -1, "_id": -1 }
}

pub(crate) fn workflow_runs() -> Document {
    doc! { "workflow_type": 1, "started_at": -1, "_id": -1 }
}

pub(crate) fn history_of_run() -> Document {
    doc! { "invocation_id": 1, "written": 1, "_id": 1 }
}

pub(crate) fn history_by_time() -> Document {
    doc! { "timestamp": 1, "_id": 1 }
}

pub(crate) fn history_of_runner() -> Document {
    doc! { "runner_id": 1, "status": 1, "timestamp": -1, "_id": -1 }
}

pub(crate) fn contexts_of_parent() -> Document {
    doc! { "parent_runner_id": 1, "_id": 1 }
}

/// Signs of life by `timestamp`, or contexts by `started_at`.
pub(crate) fn runners_by_time(field: &str) -> Document {
    doc! { field: 1, "_id": 1 }
}

pub(crate) fn service_turns() -> Document {
    doc! { "start": -1, "_id": -1 }
}

pub(crate) fn parked_by_key() -> Document {
    doc! { "task_id": 1, "cc_key": 1, "parked_at_us": 1, "_id": 1 }
}

pub(crate) fn joins_by_age() -> Document {
    doc! { "state": 1, "created_at": 1, "_id": 1 }
}

/// The valid ones of a condition. A used one is under the empty id.
pub(crate) fn valid_by_condition() -> Document {
    doc! { "condition_id": 1, "_id": 1 }
}

/// Events, and also trigger runs.
pub(crate) fn by_moment() -> Document {
    doc! { "at": -1, "_id": -1 }
}

/// Events or trigger runs with one value in `field`. With `pending`: the trigger runs
/// whose run is not submitted yet, and those that may be forgotten.
pub(crate) fn by_moment_with(field: &str) -> Document {
    doc! { field: 1, "at": -1, "_id": -1 }
}

pub(crate) fn events_by_use() -> Document {
    doc! { "matched": 1, "triggered": 1, "at": -1, "_id": -1 }
}

pub(crate) fn events_by_code() -> Document {
    doc! { "event_code": 1, "matched": 1, "triggered": 1, "at": -1, "_id": -1 }
}

/// The keys of every index but the [`special_indexes`], by collection.
fn indexes() -> Vec<(&'static str, Vec<Document>)> {
    vec![
        (
            QUEUE_COL,
            vec![
                claims(),
                claims_of_task(),
                // The entries of one invocation.
                doc! { "invocation_id": 1 },
            ],
        ),
        (
            STATUS_COL,
            vec![
                runs(),
                runs_by_status(),
                runs_by_task(),
                runs_by_call(),
                runs_by_age(),
            ],
        ),
        // Places by age and by key; the runs one waiter waits for; parked runs of one key,
        // oldest first.
        (PLACES_COL, vec![doc! { "at": 1 }, places_by_arguments()]),
        (WAITERS_COL, vec![doc! { "waiters": 1 }]),
        (PARKED_COL, vec![parked_by_key()]),
        (HEARTBEAT_COL, vec![runners_by_time("timestamp")]),
        // Notes of runs about to be queued, in the order of their pages.
        (INTENTS_COL, vec![doc! { "noted_at": 1, "_id": 1 }]),
        (ATOMIC_TIMELINE_COL, vec![service_turns()]),
        (AUTO_PURGE_COL, vec![doc! { "scheduled_at": 1 }]),
        (
            "trg_conditions",
            vec![
                doc! { "condition_type": 1 },
                doc! { "event_code": 1 },
                doc! { "task_ids": 1 },
            ],
        ),
        (
            "trg_definitions",
            vec![doc! { "task_id": 1 }, doc! { "condition_ids": 1 }],
        ),
        (
            EVENT_RECORD_COL,
            vec![
                by_moment(),
                events_by_use(),
                events_by_code(),
                by_moment_with("emitted_by_invocation_id"),
            ],
        ),
        (
            TRIGGER_RUN_RECORD_COL,
            vec![
                by_moment(),
                by_moment_with("pending"),
                by_moment_with("event_ids"),
                by_moment_with("source_ids"),
                by_moment_with("triggered_invocation_id"),
            ],
        ),
        // Conditions still to use, and old used ones; notes of reports by age.
        (
            VALID_COL,
            vec![doc! { "consumed_at": 1 }, valid_by_condition()],
        ),
        ("trg_report_notes", vec![doc! { "noted_at": 1, "_id": 1 }]),
        (
            HISTORY_COL,
            vec![history_of_run(), history_by_time(), history_of_runner()],
        ),
        (
            RUNNER_CTX_COL,
            vec![contexts_of_parent(), runners_by_time("started_at")],
        ),
        // Retention purge looks up the users of a call.
        (
            INV_COL,
            vec![
                doc! { "call_id": 1 },
                related_runs("parent_invocation_id"),
                related_runs("workflow_id"),
            ],
        ),
        ("state_workflow_data", vec![doc! { "workflow_id": 1 }]),
        (WF_RUNS_COL, vec![workflow_runs()]),
        // Payloads: last use for the sweep; chunks in order, and by age for orphan
        // cleanup; holders by holder (release) and by payload (sweep).
        (PAYLOADS_COL, vec![doc! { "used_at": 1 }]),
        (CHUNKS_COL, vec![doc! { "d": 1, "n": 1 }, doc! { "at": 1 }]),
        (HOLDERS_COL, vec![doc! { "h": 1 }, doc! { "d": 1 }]),
        (JOIN_COL, vec![doc! { "members": 1 }, joins_by_age()]),
    ]
}

/// Those of the rate limits, and one with only the documents that match its filter: a
/// run without a limit costs it nothing.
fn special_indexes() -> Vec<(&'static str, Document, Option<Document>)> {
    let limited = (
        STATUS_COL,
        runs_by_arguments(),
        Some(doc! { ARGUMENTS: { "$exists": true } }),
    );
    rate::indexes().into_iter().chain([limited]).collect()
}

/// Indexes of older versions that no query uses any more. Each one costs time at every
/// write, so they are removed.
const OBSOLETE: &[(&str, &[&str])] = &[
    (
        QUEUE_COL,
        &[
            "queue_name_1_priority_-1__id_1_not_before_1",
            "queue_name_1_task_id_1_priority_-1__id_1_not_before_1",
        ],
    ),
    (STATUS_COL, &["task_id_1", "call_id_1", "status_name_1"]),
    (INV_COL, &["workflow_id_1__id_1"]),
    (WF_RUNS_COL, &["workflow_type_1__id_-1", "workflow_type_1"]),
    (
        HISTORY_COL,
        &["runner_id_1", "timestamp_1", "invocation_id_1"],
    ),
    (RUNNER_CTX_COL, &["parent_runner_id_1"]),
    (
        EVENT_RECORD_COL,
        &[
            "event_code_1_timestamp_-1",
            "emitted_by_invocation_id_1_timestamp_-1",
        ],
    ),
    (
        TRIGGER_RUN_RECORD_COL,
        &["claimed_at_-1", "triggered_invocation_id_1"],
    ),
    (JOIN_COL, &["state_1_created_at_1"]),
    (ATOMIC_TIMELINE_COL, &["start_-1"]),
];

/// [`indexes`] and [`special_indexes`] by collection: what one command creates.
fn index_models() -> BTreeMap<&'static str, Vec<IndexModel>> {
    let mut models: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (collection, keys) in indexes() {
        let new = keys
            .into_iter()
            .map(|keys| IndexModel::builder().keys(keys).build());
        models.entry(collection).or_default().extend(new);
    }
    for (collection, keys, filter) in special_indexes() {
        let options = filter.map(|filter| {
            IndexOptions::builder()
                .partial_filter_expression(filter)
                .build()
        });
        let model = IndexModel::builder().keys(keys).options(options).build();
        models.entry(collection).or_default().push(model);
    }
    models
}

/// One command per collection: on a slow disk each command can take a second.
pub(crate) async fn ensure_indexes(db: &Database) -> mongodb::error::Result<()> {
    for (collection, models) in index_models() {
        db.collection::<Document>(collection)
            .create_indexes(models, None)
            .await?;
    }
    drop_obsolete(db).await;
    Ok(())
}

/// After the new ones exist. What is left over only costs time, and another process
/// may remove it at the same moment, so nothing here is an error.
async fn drop_obsolete(db: &Database) {
    for &(name, obsolete) in OBSOLETE {
        let collection = db.collection::<Document>(name);
        let existing = match collection.list_index_names().await {
            Ok(existing) => existing,
            Err(error) => {
                tracing::debug!("the indexes of {name} were not listed: {error}");
                continue;
            }
        };
        for index in existing {
            if !obsolete.contains(&index.as_str()) {
                continue;
            }
            match collection.drop_index(&index, None).await {
                Ok(()) => tracing::info!("removed the unused MongoDB index {index} of {name}"),
                Err(error) => tracing::debug!("the index {index} of {name} stays: {error}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use mongodb::event::command::{CommandEventHandler, CommandStartedEvent};
    use mongodb::options::ClientOptions;
    use mongodb::Client;

    use super::*;
    use crate::connection::testing;

    /// The name that a server gives to an index without one.
    fn name_of(keys: &Document) -> String {
        let parts: Vec<String> = keys
            .iter()
            .map(|(key, direction)| format!("{key}_{}", direction.as_i32().unwrap()))
            .collect();
        parts.join("_")
    }

    /// Else each start of a worker would drop and build it again.
    #[test]
    fn no_index_is_created_and_removed() {
        for &(collection, obsolete) in OBSOLETE {
            for model in &index_models()[collection] {
                let name = name_of(&model.keys);
                assert!(!obsolete.contains(&name.as_str()), "{collection}: {name}");
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn indexes_of_older_versions_are_removed() {
        let (_server, pool) = testing::pool().await;
        let db = pool.db().await.unwrap();
        let joins = db.collection::<Document>(JOIN_COL);
        let old = IndexModel::builder()
            .keys(doc! { "state": 1, "created_at": 1 })
            .build();
        joins.create_index(old, None).await.unwrap();
        ensure_indexes(&db).await.unwrap();
        let names = joins.list_index_names().await.unwrap();
        assert!(!names.contains(&"state_1_created_at_1".to_owned()));
        assert!(names.contains(&name_of(&joins_by_age())));
    }

    /// Counts the `createIndexes` commands that a client sends.
    #[derive(Default)]
    struct IndexCommands(AtomicUsize);

    impl CommandEventHandler for IndexCommands {
        fn handle_command_started_event(&self, event: CommandStartedEvent) {
            if event.command_name == "createIndexes" {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn one_command_creates_all_indexes_of_a_collection() {
        let ((database, _server), _) = testing::pool().await;
        let sent = Arc::new(IndexCommands::default());
        let mut options = ClientOptions::parse(&database.uri).await.unwrap();
        options.command_event_handler = Some(Arc::clone(&sent) as Arc<dyn CommandEventHandler>);
        let client = Client::with_options(options).unwrap();
        let db = client.database(&database.name);

        ensure_indexes(&db).await.unwrap();
        let models = index_models();
        assert!(models["broker_queue"].len() > 1);
        assert_eq!(sent.0.load(Ordering::Relaxed), models.len());
        for (collection, expected) in &models {
            let found = db
                .collection::<Document>(collection)
                .list_index_names()
                .await
                .unwrap();
            // And the one of `_id`.
            assert_eq!(found.len(), expected.len() + 1, "{collection}: {found:?}");
        }
    }
}
