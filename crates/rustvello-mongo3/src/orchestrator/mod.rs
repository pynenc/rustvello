use std::sync::Arc;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::status::InvocationStatusRecord;

use crate::connection::MongoPool;

mod blocking;
mod concurrency;
mod intents;
mod query;
pub(crate) mod rate;
mod recovery;
mod status;
#[cfg(test)]
mod tests;

pub(crate) const STATUS_COL: &str = "orch_status";
pub(crate) const WAITERS_COL: &str = "orch_waiters";
pub(crate) const CC_COL: &str = "orch_concurrency";
pub(crate) const HEARTBEAT_COL: &str = "orch_heartbeat";
pub(crate) const ATOMIC_TIMELINE_COL: &str = "orch_atomic_service_timeline";
pub(crate) const AUTO_PURGE_COL: &str = "orch_auto_purge";
pub(crate) const PARKED_COL: &str = "orch_parked";
/// When each run took its place under a concurrency limit, one document per run. The
/// runs that count are listed in [`CC_COL`].
pub(crate) const PLACES_COL: &str = "orch_places";
/// Notes of the runs about to be queued, one document per run.
pub(crate) const INTENTS_COL: &str = "orch_queue_intents";

/// Build the per-pair `_id` for the `orch_concurrency` collection.
pub(crate) fn cc_pair_mongo_key(task_id: &TaskId, arg_key: &str, arg_value: &str) -> String {
    format!("{}\x1f{}\x1f{}", task_id, arg_key, arg_value)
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

/// MongoDB-backed orchestrator for distributed invocation lifecycle management.
#[non_exhaustive]
pub struct Mongo3Orchestrator {
    pub(crate) pool: Arc<MongoPool>,
}

impl Mongo3Orchestrator {
    pub fn new(pool: Arc<MongoPool>) -> Self {
        Self { pool }
    }
}
