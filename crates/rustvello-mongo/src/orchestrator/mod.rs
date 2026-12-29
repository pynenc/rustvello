mod blocking;
pub(crate) mod concurrency;
mod intents;
pub(crate) mod parking;
mod query;
pub(crate) mod rate;
mod recovery;
mod status;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use crate::connection::MongoPool;

/// `_id` of the document in [`CC_COL`] for one argument pair.
fn cc_pair_mongo_key(task_id: &TaskId, arg_key: &str, arg_value: &str) -> String {
    format!("{}\x1f{}\x1f{}", task_id, arg_key, arg_value)
}

/// The values of the field `status_name`.
fn status_names(statuses: &[InvocationStatus]) -> Vec<String> {
    statuses.iter().map(ToString::to_string).collect()
}

pub(crate) const STATUS_COL: &str = "orch_status";
const WAITERS_COL: &str = "orch_waiters";
/// Runs by argument pair, one document per pair: written at submission for
/// `route_call` with `index_cc`, and the places taken by workers before 0.17.
const CC_COL: &str = "orch_concurrency";
/// Places under a concurrency limit, one document per task.
pub(crate) const ADMISSION_COL: &str = "orch_admission";
const HEARTBEAT_COL: &str = "orch_heartbeat";
pub(crate) const ATOMIC_TIMELINE_COL: &str = "orch_atomic_service_timeline";
pub(crate) const AUTO_PURGE_COL: &str = "orch_auto_purge";
pub(crate) const PARKED_COL: &str = "orch_parked";
/// Notes of the runs about to be queued, one document per run.
pub(crate) const INTENTS_COL: &str = "orch_queue_intents";

/// MongoDB-backed orchestrator for distributed invocation lifecycle management.
#[non_exhaustive]
pub struct MongoOrchestrator {
    pub(crate) pool: Arc<MongoPool>,
}

impl MongoOrchestrator {
    pub fn new(pool: Arc<MongoPool>) -> Self {
        pool.note_orchestrator();
        Self { pool }
    }
}

pub(crate) fn serialize_record(record: &InvocationStatusRecord) -> RustvelloResult<String> {
    serde_json::to_string(record).map_err(|e| RustvelloError::Serialization {
        message: format!("status record: {}", e),
    })
}

pub(crate) fn deserialize_record(s: &str) -> RustvelloResult<InvocationStatusRecord> {
    serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
        message: format!("status record: {}", e),
    })
}
