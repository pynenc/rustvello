//! Storage port for stored joins (`then` and `when_all`).
//!
//! See [`rustvello_proto::join`] for the data model. The orchestration layer
//! owns the protocol; a backend only has to make each method atomic:
//!
//! - [`StateBackendJoin::create_join`] stores the join and its member index
//!   together, or nothing when the id exists;
//! - [`StateBackendJoin::record_join_member_final`] adds to the finished set;
//! - [`StateBackendJoin::cancel_join_step`] and
//!   [`StateBackendJoin::claim_join`] exclude each other;
//! - [`StateBackendJoin::claim_join`] lets exactly one process complete an
//!   open join until its claim goes stale (the claimer died).

use std::collections::HashMap;

use async_trait::async_trait;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::{JoinId, JoinRecord, JoinState};
use rustvello_proto::status::InvocationStatus;

use crate::error::{RustvelloError, RustvelloResult};

/// Stored joins: part of every [`crate::state_backend::StateBackend`].
#[async_trait]
pub trait StateBackendJoin: Send + Sync {
    /// Store a new join under its [`JoinRecord::index_keys`]. Returns `false` and changes
    /// nothing when a join with this id exists.
    async fn create_join(&self, join: &JoinRecord) -> RustvelloResult<bool>;

    /// Read a join; `None` when it does not exist.
    async fn get_join(&self, join_id: &JoinId) -> RustvelloResult<Option<JoinRecord>>;

    /// Ids of the joins with this index key, oldest first: those that wait on
    /// this invocation, or, for a [`JoinRecord::step_key`], those that start it.
    async fn get_member_joins(&self, member: &InvocationId) -> RustvelloResult<Vec<JoinId>>;

    /// Add `step` to the cancelled steps while the join is `Waiting`. Returns
    /// `false`, and changes nothing, once somebody claimed or finished it.
    async fn cancel_join_step(
        &self,
        join_id: &JoinId,
        step: &InvocationId,
    ) -> RustvelloResult<bool>;

    /// Add `member` to the join's finished set (a repeat changes nothing) and
    /// return the join as stored afterwards; `None` when it does not exist.
    async fn record_join_member_final(
        &self,
        join_id: &JoinId,
        member: &InvocationId,
    ) -> RustvelloResult<Option<JoinRecord>>;

    /// Claim the completion of an open join: succeeds when it is `Waiting`, or
    /// `Claimed` longer than `stale_after_seconds` ago. Returns the claimed
    /// join, or `None` when someone else holds it or it is finished.
    async fn claim_join(
        &self,
        join_id: &JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<Option<JoinRecord>>;

    /// Move an open join to `Completed` or `Failed`; a finished join keeps
    /// its first outcome.
    async fn finish_join(
        &self,
        join_id: &JoinId,
        state: JoinState,
        failed_member: Option<&InvocationId>,
    ) -> RustvelloResult<()>;

    /// Ids of open joins (`Waiting` or `Claimed`), at most `limit`.
    async fn get_open_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>>;

    /// Remove every finished join (`Completed` or `Failed`) that `member`
    /// belongs to, with all member-index entries of those joins. Open joins
    /// (`Waiting` or `Claimed`) stay: they still need their member list.
    /// Returns how many joins were removed. The retention purge calls it for
    /// each purged invocation.
    async fn remove_finished_joins_of(&self, member: &InvocationId) -> RustvelloResult<usize>;
}

/// The status of a run the status store does not know (`error`): `Pending` for a
/// step whose runs before it have not ended, else the error itself.
pub async fn status_before_start<S: StateBackendJoin + ?Sized>(
    joins: &S,
    invocation_id: &InvocationId,
    error: RustvelloError,
) -> RustvelloResult<InvocationStatus> {
    if !matches!(error, RustvelloError::InvocationNotFound { .. }) {
        return Err(error);
    }
    let key = JoinRecord::step_key(invocation_id);
    if joins.get_member_joins(&key).await?.is_empty() {
        return Err(error);
    }
    Ok(InvocationStatus::Pending)
}

/// Process-local join table shared by the in-memory backends.
///
/// Callers hold it behind their own lock; every method is one atomic step.
#[derive(Debug, Default)]
pub struct InMemoryJoins {
    joins: HashMap<JoinId, JoinRecord>,
    by_member: HashMap<InvocationId, Vec<JoinId>>,
    order: Vec<JoinId>,
}

impl InMemoryJoins {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn create(&mut self, join: &JoinRecord) -> bool {
        if self.joins.contains_key(&join.join_id) {
            return false;
        }
        for key in join.index_keys() {
            let joins = self.by_member.entry(key).or_default();
            if !joins.contains(&join.join_id) {
                joins.push(join.join_id.clone());
            }
        }
        self.order.push(join.join_id.clone());
        self.joins.insert(join.join_id.clone(), join.clone());
        true
    }

    pub fn get(&self, join_id: &JoinId) -> Option<JoinRecord> {
        self.joins.get(join_id).cloned()
    }

    pub fn member_joins(&self, member: &InvocationId) -> Vec<JoinId> {
        self.by_member.get(member).cloned().unwrap_or_default()
    }

    pub fn record_final(&mut self, join_id: &JoinId, member: &InvocationId) -> Option<JoinRecord> {
        let join = self.joins.get_mut(join_id)?;
        join.mark_finished(member);
        Some(join.clone())
    }

    pub fn cancel_step(&mut self, join_id: &JoinId, step: &InvocationId) -> bool {
        self.joins
            .get_mut(join_id)
            .is_some_and(|join| join.cancel_step(step))
    }

    pub fn claim(&mut self, join_id: &JoinId, stale_after_seconds: u64) -> Option<JoinRecord> {
        let join = self.joins.get_mut(join_id)?;
        let now = chrono::Utc::now();
        if !join.is_claimable(now, stale_after_seconds) {
            return None;
        }
        join.claim(now);
        Some(join.clone())
    }

    pub fn finish(&mut self, join_id: &JoinId, state: JoinState, failed: Option<&InvocationId>) {
        if let Some(join) = self.joins.get_mut(join_id) {
            join.finish(state, failed.cloned());
        }
    }

    pub fn open(&self, limit: usize) -> Vec<JoinId> {
        self.order
            .iter()
            .filter(|id| self.joins.get(*id).is_some_and(|j| j.state.is_open()))
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn remove_finished_of(&mut self, member: &InvocationId) -> usize {
        let finished: Vec<JoinId> = self
            .member_joins(member)
            .into_iter()
            .filter(|id| self.joins.get(id).is_some_and(|j| !j.state.is_open()))
            .collect();
        for join_id in &finished {
            let Some(join) = self.joins.remove(join_id) else {
                continue;
            };
            for key in join.index_keys() {
                if let Some(joins) = self.by_member.get_mut(&key) {
                    joins.retain(|id| id != join_id);
                    if joins.is_empty() {
                        self.by_member.remove(&key);
                    }
                }
            }
            self.order.retain(|id| id != join_id);
        }
        finished.len()
    }

    pub fn clear(&mut self) {
        self.joins.clear();
        self.by_member.clear();
        self.order.clear();
    }
}
