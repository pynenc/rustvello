//! Retention purge of finished invocations.
//!
//! A purge removes **every** stored record of a finished invocation. One
//! pass (run by a worker in its maintenance slot, see
//! `auto_final_invocation_purge_hours`) goes like this:
//!
//! 1. [`OrchestratorStatus::due_for_purge`] lists the oldest finished
//!    invocations, at most [`PURGE_BATCH_SIZE`] per batch and
//!    [`PURGE_MAX_BATCHES_PER_PASS`] batches per pass. It reads an index of
//!    finished invocations by time, so its cost does not grow with history.
//! 2. An invocation is kept (and checked again one retention period later)
//!    when it is not final, when another invocation waits on it, or when its
//!    parent or workflow root is not final.
//! 3. [`StateBackendCore::purge_invocation`] removes the state records, and
//!    [`StateBackendJoin::remove_finished_joins_of`] the finished joins the
//!    invocation was a member of (open joins stay).
//! 4. [`OrchestratorStatus::remove_invocation`] removes the control records,
//!    the purge-schedule entry last, so an interrupted purge is retried.
//! 5. Client data that only the purged invocation held, and runner contexts
//!    no invocation refers to any more, are removed.
//!
//! Each backend lists the records it removes per invocation in one place,
//! marked with the comment `PURGE RECORDS`. A new kind of per-invocation
//! record is added to that list, once per backend.
//!
//! [`OrchestratorStatus::due_for_purge`]: crate::orchestrator::OrchestratorStatus::due_for_purge
//! [`OrchestratorStatus::remove_invocation`]: crate::orchestrator::OrchestratorStatus::remove_invocation
//! [`StateBackendCore::purge_invocation`]: crate::state_backend::StateBackendCore::purge_invocation
//! [`StateBackendJoin::remove_finished_joins_of`]: crate::join::StateBackendJoin::remove_finished_joins_of

use chrono::{DateTime, Utc};

use crate::client_data_store::is_reference;

/// Finished invocations purged per batch.
pub const PURGE_BATCH_SIZE: usize = 500;

/// Batches per purge pass; a pass removes at most
/// `PURGE_BATCH_SIZE * PURGE_MAX_BATCHES_PER_PASS` invocations.
pub const PURGE_MAX_BATCHES_PER_PASS: usize = 10;

/// What [`crate::state_backend::StateBackendCore::purge_invocation`] removed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PurgedState {
    /// Client-data-store keys held by the removed call (only when no other
    /// invocation shared it) and by the removed result.
    pub client_data_keys: Vec<String>,
}

impl PurgedState {
    /// A report listing the client-data keys found in `values`.
    pub fn with_client_data<'a>(values: impl IntoIterator<Item = &'a str>) -> Self {
        Self {
            client_data_keys: client_data_references(values),
        }
    }
}

/// The client-data-store reference keys among `values`, sorted and unique.
pub fn client_data_references<'a>(values: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut keys: Vec<String> = values
        .into_iter()
        .filter(|value| is_reference(value))
        .map(str::to_owned)
        .collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

/// The time before which finished invocations are purged, for a retention of
/// `max_age_secs`; `None` when nothing can be that old.
pub fn purge_cutoff(max_age_secs: u64) -> Option<DateTime<Utc>> {
    let secs = i64::try_from(max_age_secs).ok()?;
    let age = chrono::TimeDelta::try_seconds(secs)?;
    Utc::now().checked_sub_signed(age)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client_data_store::REFERENCE_PREFIX;

    #[test]
    fn references_are_filtered_sorted_and_unique() {
        let a = format!("{REFERENCE_PREFIX}a");
        let b = format!("{REFERENCE_PREFIX}b");
        let keys = client_data_references([b.as_str(), "inline", a.as_str(), b.as_str()]);
        assert_eq!(keys, vec![a, b]);
    }

    #[test]
    fn cutoff_is_none_for_huge_ages() {
        assert!(purge_cutoff(u64::MAX).is_none());
        assert!(purge_cutoff(0).unwrap() <= Utc::now());
    }
}
