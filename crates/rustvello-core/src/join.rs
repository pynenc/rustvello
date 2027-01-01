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

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::{JoinId, JoinRecord, JoinState};
use rustvello_proto::status::InvocationStatus;
use serde::{Deserialize, Serialize};

use crate::error::{RustvelloError, RustvelloResult};

/// All that the report of a member needs to know: whether this was the last one. The
/// join itself can be long, and only the process that completes it reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinProgress {
    /// Nobody has completed the join yet.
    pub open: bool,
    /// Every member was seen in a final status.
    pub all_finished: bool,
}

impl JoinProgress {
    /// The join still waits for somebody to complete it, and can be completed.
    pub fn is_ready(self) -> bool {
        self.open && self.all_finished
    }
}

impl From<&JoinRecord> for JoinProgress {
    fn from(join: &JoinRecord) -> Self {
        Self {
            open: join.state.is_open(),
            all_finished: join.all_finished(),
        }
    }
}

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

    /// The first `limit` of [`Self::get_member_joins`]: the read ends there. For people,
    /// and to see whether there is any.
    async fn first_member_joins(
        &self,
        member: &InvocationId,
        limit: usize,
    ) -> RustvelloResult<Vec<JoinId>>;

    /// Add `step` to the cancelled steps while the join is `Waiting`. Returns
    /// `false`, and changes nothing, once somebody claimed or finished it.
    async fn cancel_join_step(
        &self,
        join_id: &JoinId,
        step: &InvocationId,
    ) -> RustvelloResult<bool>;

    /// Add `member` to the join's finished set (a repeat changes nothing) and tell
    /// how the join stands afterwards; `None` when it does not exist. Of the reports
    /// of different members at least one sees that all are there. The cost does not
    /// depend on the number of members.
    async fn record_join_member_final(
        &self,
        join_id: &JoinId,
        member: &InvocationId,
    ) -> RustvelloResult<Option<JoinProgress>>;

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

    /// Ids of open joins (`Waiting` or `Claimed`), oldest first, at most `limit`. For the
    /// sweep where the statuses of the runs are in another store; else it takes
    /// [`Self::ready_joins`].
    async fn get_open_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>>;

    /// Ids of the open joins that may need somebody to complete them, oldest first, at
    /// most `limit`: those whose members all ended, and those somebody claimed and did
    /// not finish. A claim that is still fresh may be among them;
    /// [`Self::claim_join`] refuses it.
    ///
    /// A member has ended when it was reported, or when its stored run says so: a
    /// process can die between the two. So the caller reads no status, except those of
    /// a join it got here. A join with a member that has not ended is not among them.
    ///
    /// The default cannot tell and returns all open joins.
    async fn ready_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        self.get_open_joins(limit).await
    }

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
    if joins.first_member_joins(&key, 1).await?.is_empty() {
        return Err(error);
    }
    Ok(InvocationStatus::Pending)
}

/// Process-local join table shared by the in-memory backends.
///
/// Callers hold it behind their own lock; every method is one atomic step.
#[derive(Debug, Default)]
pub struct InMemoryJoins {
    joins: HashMap<JoinId, Stored>,
    by_member: HashMap<InvocationId, Vec<JoinId>>,
    order: Vec<JoinId>,
}

/// A join, with its finished members kept as those that are missing: the report of a
/// member costs the same in a join of any size.
#[derive(Debug)]
struct Stored {
    /// `finished` stays empty in here.
    join: JoinRecord,
    missing: HashSet<InvocationId>,
}

impl Stored {
    fn new(mut join: JoinRecord) -> Self {
        let finished: HashSet<InvocationId> = join.finished.drain(..).collect();
        let missing = join
            .members
            .iter()
            .filter(|member| !finished.contains(*member))
            .cloned()
            .collect();
        Self { join, missing }
    }

    fn record(&self) -> JoinRecord {
        let mut join = self.join.clone();
        let finished: Vec<InvocationId> = join
            .members
            .iter()
            .filter(|member| !self.missing.contains(*member))
            .cloned()
            .collect();
        join.set_finished(finished);
        join
    }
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
            // A member can be named twice.
            if !joins.contains(&join.join_id) {
                joins.push(join.join_id.clone());
            }
        }
        self.order.push(join.join_id.clone());
        self.joins
            .insert(join.join_id.clone(), Stored::new(join.clone()));
        true
    }

    pub fn get(&self, join_id: &JoinId) -> Option<JoinRecord> {
        self.joins.get(join_id).map(Stored::record)
    }

    pub fn member_joins(&self, member: &InvocationId) -> Vec<JoinId> {
        self.by_member.get(member).cloned().unwrap_or_default()
    }

    pub fn record_final(
        &mut self,
        join_id: &JoinId,
        member: &InvocationId,
    ) -> Option<JoinProgress> {
        let stored = self.joins.get_mut(join_id)?;
        stored.missing.remove(member);
        Some(JoinProgress {
            open: stored.join.state.is_open(),
            all_finished: stored.missing.is_empty(),
        })
    }

    pub fn cancel_step(&mut self, join_id: &JoinId, step: &InvocationId) -> bool {
        self.joins
            .get_mut(join_id)
            .is_some_and(|stored| stored.join.cancel_step(step))
    }

    pub fn claim(&mut self, join_id: &JoinId, stale_after_seconds: u64) -> Option<JoinRecord> {
        let stored = self.joins.get_mut(join_id)?;
        let now = chrono::Utc::now();
        if !stored.join.is_claimable(now, stale_after_seconds) {
            return None;
        }
        stored.join.claim(now);
        Some(stored.record())
    }

    pub fn finish(&mut self, join_id: &JoinId, state: JoinState, failed: Option<&InvocationId>) {
        if let Some(stored) = self.joins.get_mut(join_id) {
            stored.join.finish(state, failed.cloned());
        }
    }

    fn first(&self, limit: usize, fits: impl Fn(&Stored) -> bool) -> Vec<JoinId> {
        self.order
            .iter()
            .filter(|id| self.joins.get(*id).is_some_and(&fits))
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn open(&self, limit: usize) -> Vec<JoinId> {
        self.first(limit, |stored| stored.join.state.is_open())
    }

    /// Open joins that were claimed, or whose members have all ended: reported here, or
    /// `has_ended` elsewhere.
    pub fn ready(&self, limit: usize, has_ended: impl Fn(&InvocationId) -> bool) -> Vec<JoinId> {
        self.first(limit, |stored| match stored.join.state {
            JoinState::Waiting => stored.missing.iter().all(&has_ended),
            JoinState::Claimed => true,
            JoinState::Completed | JoinState::Failed => false,
        })
    }

    pub fn remove_finished_of(&mut self, member: &InvocationId) -> usize {
        let finished: Vec<JoinId> = self
            .member_joins(member)
            .into_iter()
            .filter(|id| {
                self.joins
                    .get(id)
                    .is_some_and(|stored| !stored.join.state.is_open())
            })
            .collect();
        for join_id in &finished {
            let Some(stored) = self.joins.remove(join_id) else {
                continue;
            };
            for key in stored.join.index_keys() {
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

#[cfg(test)]
mod tests {
    use std::slice;

    use rustvello_proto::identifiers::TaskId;
    use rustvello_proto::join::{JoinFailurePolicy, JoinStep};

    use super::*;

    fn join_of(members: &[&InvocationId]) -> JoinRecord {
        let step = JoinStep {
            task_id: TaskId::new("shop", "total"),
            kwargs: std::collections::BTreeMap::new(),
            arg_name: "results".into(),
            queue: "default".into(),
            priority: 0.0,
            workflow_root: false,
            single_result: false,
        };
        let members = members.iter().map(|id| (*id).clone()).collect();
        let policy = JoinFailurePolicy::Fail;
        JoinRecord::new(JoinId::new(), members, step, policy, Vec::new())
    }

    #[test]
    fn a_member_named_twice_belongs_to_its_join_once() {
        let (a, b) = (InvocationId::new(), InvocationId::new());
        let join = join_of(&[&a, &b, &a]);
        let mut joins = InMemoryJoins::new();
        assert!(joins.create(&join));
        assert_eq!(joins.member_joins(&a), slice::from_ref(&join.join_id));

        let progress = joins.record_final(&join.join_id, &a).unwrap();
        assert!(progress.open && !progress.all_finished);
        assert_eq!(
            joins.get(&join.join_id).unwrap().finished,
            slice::from_ref(&a)
        );
        assert!(joins.record_final(&join.join_id, &b).unwrap().is_ready());
        let claimed = joins.claim(&join.join_id, 60).unwrap();
        assert_eq!(claimed.finished, [a, b]);
        assert!(claimed.all_finished());
    }

    #[test]
    fn a_join_is_ready_when_its_last_member_ended() {
        let (a, b) = (InvocationId::new(), InvocationId::new());
        let (one, two) = (join_of(&[&a, &b]), join_of(&[&b]));
        let mut joins = InMemoryJoins::new();
        assert!(joins.create(&one) && joins.create(&two));
        joins.record_final(&one.join_id, &a);
        assert!(joins.ready(8, |_| false).is_empty());
        // The process of `b` died between the end and its report.
        let ready = joins.ready(8, |member| *member == b);
        assert_eq!(ready, [one.join_id.clone(), two.join_id.clone()]);
        assert_eq!(joins.ready(1, |_| true), slice::from_ref(&one.join_id));

        joins.claim(&two.join_id, 60);
        assert_eq!(joins.ready(8, |_| false), slice::from_ref(&two.join_id));
        joins.finish(&two.join_id, JoinState::Completed, None);
        assert_eq!(joins.ready(8, |_| true), [one.join_id]);
    }
}
