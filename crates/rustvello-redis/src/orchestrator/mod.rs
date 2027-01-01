mod blocking;
pub(crate) mod concurrency;
pub(crate) mod parking;
mod query;
pub(crate) mod rate;
mod recovery;
mod status;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::status::InvocationStatusRecord;

use crate::connection::RedisPool;

fn prefixed_key(prefix: &str, suffix: &str) -> String {
    let mut s = String::with_capacity(prefix.len() + suffix.len());
    s.push_str(prefix);
    s.push_str(suffix);
    s
}

/// Redis-backed orchestrator for distributed invocation lifecycle management.
///
/// A run is a status record and its lines in the lists of [`crate::lists`]. Whatever
/// changes more than one key is one script.
#[non_exhaustive]
pub struct RedisOrchestrator {
    pub(crate) pool: Arc<RedisPool>,
    pub(crate) status_prefix: String,
    pub(crate) waiters_prefix: String,
    pub(crate) cc_prefix: String,
    pub(crate) retries_prefix: String,
    /// Sorted set of finished invocations, scored by when they finished (ms).
    pub(crate) auto_purge_key: String,
    pub(crate) atomic_timeline_key: String,
}

impl RedisOrchestrator {
    pub fn new(pool: Arc<RedisPool>) -> Self {
        let p = pool.prefix();
        Self {
            status_prefix: format!("{p}orch:status:"),
            waiters_prefix: format!("{p}orch:waiters:"),
            cc_prefix: format!("{p}orch:cc:"),
            retries_prefix: format!("{p}orch:retries:"),
            auto_purge_key: format!("{p}orch:auto_purge"),
            atomic_timeline_key: format!("{p}orch:atomic_timeline"),
            pool,
        }
    }

    fn status_key(&self, inv_id: &rustvello_proto::identifiers::InvocationId) -> String {
        prefixed_key(&self.status_prefix, inv_id.as_str())
    }
}

fn serialize_status_record(record: &InvocationStatusRecord) -> RustvelloResult<String> {
    serde_json::to_string(record).map_err(|e| RustvelloError::Serialization {
        message: format!("status record: {}", e),
    })
}

fn deserialize_status_record(s: &str) -> RustvelloResult<InvocationStatusRecord> {
    serde_json::from_str(s).map_err(|e| RustvelloError::Serialization {
        message: format!("status record: {}", e),
    })
}
