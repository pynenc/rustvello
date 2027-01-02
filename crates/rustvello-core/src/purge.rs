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
//!    when it is not final, when another invocation waits on it, when an open join
//!    needs its result, or when its parent or workflow root is not final.
//! 3. [`StateBackendJoin::remove_finished_joins_of`] removes the finished joins the
//!    invocation was a member of, and [`StateBackendCore::purge_invocation`] the state
//!    records.
//! 4. [`OrchestratorStatus::remove_invocation`] removes the control records,
//!    the purge-schedule entry last, so an interrupted purge is retried.
//! 5. The invocation's holds on stored payloads are released
//!    ([`crate::payload::PayloadManager::release`]), and runner contexts no
//!    invocation refers to any more are removed. Payloads nobody holds are
//!    deleted later by the payload sweep.
//!
//! Each backend lists the records it removes per invocation in one place,
//! marked with the comment `PURGE RECORDS`. A new kind of per-invocation
//! record is added to that list, once per backend.
//!
//! Several invocations are purged at the same time, also two with the same call: the
//! later one has to remove the call.
//!
//! [`OrchestratorStatus::due_for_purge`]: crate::orchestrator::OrchestratorStatus::due_for_purge
//! [`OrchestratorStatus::remove_invocation`]: crate::orchestrator::OrchestratorStatus::remove_invocation
//! [`StateBackendCore::purge_invocation`]: crate::state_backend::StateBackendCore::purge_invocation
//! [`StateBackendJoin::remove_finished_joins_of`]: crate::join::StateBackendJoin::remove_finished_joins_of

use chrono::{DateTime, Utc};

/// Finished invocations purged per batch.
pub const PURGE_BATCH_SIZE: usize = 500;

/// Batches per purge pass; a pass removes at most
/// `PURGE_BATCH_SIZE * PURGE_MAX_BATCHES_PER_PASS` invocations.
pub const PURGE_MAX_BATCHES_PER_PASS: usize = 10;

/// What [`crate::state_backend::StateBackendCore::purge_invocation`] removed.
///
/// Empty today: stored payloads are released by holder, not reported here.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct PurgedState {}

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

    #[test]
    fn cutoff_is_none_for_huge_ages() {
        assert!(purge_cutoff(u64::MAX).is_none());
        assert!(purge_cutoff(0).unwrap() <= Utc::now());
    }
}
