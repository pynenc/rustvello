use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use mongodb::bson::Document;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use crate::connection::MongoPool;

pub(crate) mod blocking;
mod concurrency;
mod intents;
mod parking;
mod query;
pub(crate) mod rate;
mod recovery;
mod status;
#[cfg(test)]
mod tests;
pub(crate) mod upgrade;

pub(crate) const STATUS_COL: &str = "orch_status";
pub(crate) const WAITERS_COL: &str = "orch_waiters";
/// The lock for taking a place. Also runs by argument pair, as versions up to 0.21 listed
/// them; see [`upgrade`].
const CC_COL: &str = "orch_concurrency";
/// Field of the status of a run that is listed for a limit, and of every place: the
/// limited arguments, as [`cc_key`](rustvello_proto::call::SerializedArguments::cc_key).
pub(crate) const ARGUMENTS: &str = "cc_key";
pub(crate) const HEARTBEAT_COL: &str = "orch_heartbeat";
/// Who does a service for the whole application, one document per service.
const TURNS_COL: &str = "orch_turns";
pub(crate) const ATOMIC_TIMELINE_COL: &str = "orch_atomic_service_timeline";
pub(crate) const AUTO_PURGE_COL: &str = "orch_auto_purge";
pub(crate) const PARKED_COL: &str = "orch_parked";
/// Places under a concurrency limit, one document per run.
pub(crate) const PLACES_COL: &str = "orch_places";
/// Notes of the runs about to be queued, one document per run.
pub(crate) const INTENTS_COL: &str = "orch_queue_intents";

/// The values of the field `status_name`.
pub(crate) fn status_names(statuses: &[InvocationStatus]) -> Vec<String> {
    statuses.iter().map(ToString::to_string).collect()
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
    /// By collection, the old runner that was looked at last, to forget those that no run
    /// names.
    looked_at: Mutex<HashMap<&'static str, Document>>,
}

impl Mongo3Orchestrator {
    pub fn new(pool: Arc<MongoPool>) -> Self {
        Self {
            pool,
            looked_at: Mutex::default(),
        }
    }
}
