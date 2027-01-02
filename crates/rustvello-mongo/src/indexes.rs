//! Every index, and the collections they are on.
//!
//! The keys that a query names (its `hint`) are functions, so that query and index
//! cannot differ. Uniqueness never depends on one of these; it always comes from `_id`.

use std::collections::BTreeMap;

use mongodb::bson::{doc, Document};
use mongodb::options::IndexOptions;
use mongodb::{Database, IndexModel};

use crate::broker::QUEUE_COL;
use crate::connection::command_code;
use crate::join::JOIN_COL;
use crate::orchestrator::rate::{self, Runs, LIMITS_COL, LINE, RUNS_COL, STARTS_COL};
use crate::orchestrator::{
    ARGUMENTS, ATOMIC_TIMELINE_COL, HEARTBEAT_COL, INTENTS_COL, PARKED_COL, STATUS_COL,
};
use crate::payload_store::{CHUNKS_COL, HOLDERS_COL, PAYLOADS_COL};
use crate::state_backend::{HISTORY_COL, INV_COL, RUNNER_CTX_COL, WF_RUNS_COL};
use crate::trigger::{EVENT_RECORD_COL, TRIGGER_RUN_RECORD_COL, VALID_COL};

/// Collections that exist before the first transaction: creating one inside a
/// transaction conflicts with every other transaction that does the same.
const COLLECTIONS: &[&str] = &[
    "broker_queue",
    "orch_admission",
    "orch_atomic_service_timeline",
    "orch_auto_purge",
    "orch_heartbeat",
    "orch_parked",
    "orch_queue_intents",
    "orch_retries",
    "orch_status",
    "orch_submissions",
    "orch_turns",
    "orch_waiters",
    "payload_chunks",
    "payload_holders",
    "payloads",
    "rate_limits",
    "rate_runs",
    "rate_starts",
    "state_app_infos",
    "state_calls",
    "state_errors",
    "state_history",
    "state_invocations",
    "state_joins",
    "state_results",
    "state_retry_carries",
    "state_runner_contexts",
    "state_unused_calls",
    "state_workflow_data",
    "state_workflow_runs",
    "trg_conditions",
    "trg_cron_executions",
    "trg_definitions",
    "trg_event_records",
    "trg_report_notes",
    "trg_runs",
    "trg_trigger_run_records",
    "trg_valid_conditions",
];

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

/// The keys of every index but the partial ones, by collection.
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
        // The place of one run; the runs one waiter waits for; parked runs of one
        // key, oldest first.
        ("orch_admission", vec![doc! { "places.i": 1 }]),
        ("orch_waiters", vec![doc! { "waiters": 1 }]),
        (PARKED_COL, vec![parked_by_key()]),
        (HEARTBEAT_COL, vec![runners_by_time("timestamp")]),
        // Notes of runs about to be queued, in the order of their pages.
        (INTENTS_COL, vec![doc! { "noted_at": 1, "_id": 1 }]),
        (ATOMIC_TIMELINE_COL, vec![service_turns()]),
        ("orch_auto_purge", vec![doc! { "scheduled_at": 1 }]),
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
        // Rate limits: pages of the monitor, keys to forget, runs in a line.
        (
            LIMITS_COL,
            vec![
                rate::page_index(false),
                rate::page_index(true),
                rate::idle_index(),
            ],
        ),
        (STARTS_COL, vec![doc! { "expires_at": 1 }]),
        (RUNS_COL, vec![Runs::Own.index()]),
    ]
}

/// Indexes with only the documents that match a filter: a run without a limit and a key
/// without a line cost them nothing.
fn partial_indexes() -> Vec<(&'static str, Document, Document)> {
    vec![
        (
            QUEUE_COL,
            Runs::Queue.index(),
            doc! { LINE: { "$exists": true } },
        ),
        (
            LIMITS_COL,
            rate::open_lines_index(),
            doc! { "line": { "$gt": 0 } },
        ),
        (
            STATUS_COL,
            runs_by_arguments(),
            doc! { ARGUMENTS: { "$exists": true } },
        ),
    ]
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

/// [`indexes`] and [`partial_indexes`] by collection: what one command creates.
fn index_models() -> BTreeMap<&'static str, Vec<IndexModel>> {
    let mut models: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (collection, keys) in indexes() {
        let new = keys
            .into_iter()
            .map(|keys| IndexModel::builder().keys(keys).build());
        models.entry(collection).or_default().extend(new);
    }
    for (collection, keys, filter) in partial_indexes() {
        let options = IndexOptions::builder()
            .partial_filter_expression(filter)
            .build();
        let model = IndexModel::builder().keys(keys).options(options).build();
        models.entry(collection).or_default().push(model);
    }
    models
}

pub(crate) async fn ensure_collections(db: &Database) -> mongodb::error::Result<()> {
    const NAMESPACE_EXISTS: i32 = 48;
    let existing = db.list_collection_names().await?;
    for name in COLLECTIONS {
        if existing.iter().any(|known| known == name) {
            continue;
        }
        match db.create_collection(*name).await {
            // Another process starts at the same time.
            Err(error) if command_code(&error) == Some(NAMESPACE_EXISTS) => {}
            result => result?,
        }
    }
    Ok(())
}

/// One command per collection: on a slow disk each command can take a second.
pub(crate) async fn ensure_indexes(db: &Database) -> mongodb::error::Result<()> {
    for (collection, models) in index_models() {
        db.collection::<Document>(collection)
            .create_indexes(models)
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
            match collection.drop_index(&index).await {
                Ok(()) => tracing::info!("removed the unused MongoDB index {index} of {name}"),
                Err(error) => tracing::debug!("the index {index} of {name} stays: {error}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The name that a server gives to an index without one.
    fn name_of(keys: &Document) -> String {
        let parts: Vec<String> = keys
            .iter()
            .map(|(key, direction)| format!("{key}_{}", direction.as_i32().unwrap()))
            .collect();
        parts.join("_")
    }

    #[test]
    fn every_indexed_collection_is_created_first() {
        for collection in index_models().into_keys() {
            assert!(COLLECTIONS.contains(&collection), "{collection} is missing");
        }
    }

    /// The partial ones too, so that each collection needs one command.
    #[test]
    fn all_indexes_of_a_collection_are_created_together() {
        let models = index_models();
        for (collection, keys, _) in partial_indexes() {
            let together = &models[collection];
            assert!(together.len() > 1, "{collection}");
            assert!(together.iter().any(|model| model.keys == keys));
        }
        let listed: usize = indexes().iter().map(|(_, keys)| keys.len()).sum();
        let created: usize = models.values().map(Vec::len).sum();
        assert_eq!(created, listed + partial_indexes().len());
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
        let (_server, pool) = crate::connection::testing::pool().await;
        let db = pool.db().await.unwrap();
        let joins = db.collection::<Document>(JOIN_COL);
        let old = IndexModel::builder()
            .keys(doc! { "state": 1, "created_at": 1 })
            .build();
        joins.create_index(old).await.unwrap();
        ensure_indexes(&db).await.unwrap();
        let names = joins.list_index_names().await.unwrap();
        assert!(!names.contains(&"state_1_created_at_1".to_owned()));
        assert!(names.contains(&name_of(&joins_by_age())));
    }
}
