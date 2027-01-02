//! Stored joins: what `then` and `when_all` save, with no worker waiting.
//!
//! A join waits for a fixed list of member invocations. When every member has
//! reached a final status, the join submits its callback once, with the
//! members' results in member order. With several steps, the callback is
//! followed by a join of one member that runs the remaining steps.
//!
//! The join keeps the *set* of finished members, not a counter: reporting the
//! same member twice changes nothing. The callback's invocation id is derived
//! from the join id, so a repeated completion never submits a second callback.
//! The ids of all steps are known when the join is stored, and they are in its
//! index ([`JoinRecord::index_keys`]): an id alone tells that a run is a step
//! that has not started, and what it waits for.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::identifiers::{InvocationId, TaskId};

/// Namespace of ids derived from a join id (UUID v5).
/// Changing it changes every derived id: never do that.
const JOIN_NAMESPACE: uuid::Uuid = uuid::Uuid::from_bytes([
    0x4d, 0x1e, 0x8a, 0x27, 0xc3, 0x90, 0x4f, 0x5b, 0x9e, 0x62, 0x0b, 0x7d, 0x31, 0xa4, 0xe8, 0x15,
]);

/// Identifies one stored join (UUID).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JoinId(Arc<str>);

impl JoinId {
    /// A fresh random join id.
    pub fn new() -> Self {
        Self(Arc::from(uuid::Uuid::new_v4().to_string()))
    }

    pub fn from_string(id: impl Into<Arc<str>>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn derive(&self, suffix: &str) -> String {
        let name = format!("{}\n{suffix}", self.0);
        uuid::Uuid::new_v5(&JOIN_NAMESPACE, name.as_bytes()).to_string()
    }

    /// Invocation id of the callback this join submits.
    pub fn callback_invocation_id(&self) -> InvocationId {
        InvocationId::from_string(self.derive("callback"))
    }

    /// Id of the join that runs the step after this one.
    pub fn next_in_chain(&self) -> JoinId {
        JoinId(Arc::from(self.derive("next")))
    }

    /// Id of the join `steps` steps further on (`0` is this join).
    pub fn nth_in_chain(&self, steps: usize) -> JoinId {
        let mut id = self.clone();
        for _ in 0..steps {
            id = id.next_in_chain();
        }
        id
    }
}

impl Default for JoinId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for JoinId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for JoinId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// What a join does when a member ends in a status other than `Success`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinFailurePolicy {
    /// The callback and the steps after it never run.
    #[default]
    Fail,
    /// The callback runs and receives an error description for that member.
    Call,
}

impl JoinFailurePolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fail => "fail",
            Self::Call => "call",
        }
    }
}

impl FromStr for JoinFailurePolicy {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "fail" => Ok(Self::Fail),
            "call" => Ok(Self::Call),
            other => Err(format!(
                "on_failure must be \"fail\" or \"call\", not {other:?}"
            )),
        }
    }
}

/// The task a join submits, with its fixed arguments and route.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinStep {
    pub task_id: TaskId,
    /// Extra keyword arguments, sealed like any argument: a large one is a
    /// reference to the payload store, held by this step's invocation id.
    #[serde(default)]
    pub kwargs: BTreeMap<String, crate::payload::Payload>,
    /// Parameter that receives the joined results.
    pub arg_name: String,
    pub queue: String,
    pub priority: f64,
    /// Whether the callback task is a workflow root.
    #[serde(default)]
    pub workflow_root: bool,
    /// Pass the only member's result itself instead of a one-item list: every
    /// step of `then`.
    #[serde(default)]
    pub single_result: bool,
}

/// Lifecycle of a join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinState {
    /// Some members are not final yet, or nobody started the completion.
    Waiting,
    /// A process is completing the join. A claim older than the stale
    /// threshold belongs to a dead process and may be taken over.
    Claimed,
    /// The callback was submitted.
    Completed,
    /// A member failed under [`JoinFailurePolicy::Fail`]. The callback and
    /// the steps after it are stored as FAILED and never run.
    Failed,
}

impl JoinState {
    /// Whether the join still has to submit its callback or fail.
    pub fn is_open(self) -> bool {
        matches!(self, Self::Waiting | Self::Claimed)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::Claimed => "claimed",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

impl FromStr for JoinState {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "waiting" => Ok(Self::Waiting),
            "claimed" => Ok(Self::Claimed),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            other => Err(format!("unknown join state {other:?}")),
        }
    }
}

/// One stored join.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinRecord {
    pub join_id: JoinId,
    /// Member invocations, in the order their results are passed.
    pub members: Vec<InvocationId>,
    /// Members already seen in a final status (a set, in member order).
    #[serde(default)]
    pub finished: Vec<InvocationId>,
    pub callback: JoinStep,
    #[serde(default)]
    pub on_member_failure: JoinFailurePolicy,
    /// Steps that follow the callback, in order.
    #[serde(default)]
    pub remaining_steps: Vec<JoinStep>,
    /// Steps cancelled before they started (invocation ids): each is stored as
    /// CANCELLED and never runs.
    #[serde(default)]
    pub cancelled_steps: Vec<InvocationId>,
    pub state: JoinState,
    #[serde(default)]
    pub claimed_at: Option<DateTime<Utc>>,
    /// The member that failed the join, when `state` is `Failed`.
    #[serde(default)]
    pub failed_member: Option<InvocationId>,
    pub created_at: DateTime<Utc>,
}

impl JoinRecord {
    /// A new waiting join.
    pub fn new(
        join_id: JoinId,
        members: Vec<InvocationId>,
        callback: JoinStep,
        on_member_failure: JoinFailurePolicy,
        remaining_steps: Vec<JoinStep>,
    ) -> Self {
        Self {
            join_id,
            members,
            finished: Vec::new(),
            callback,
            on_member_failure,
            remaining_steps,
            cancelled_steps: Vec::new(),
            state: JoinState::Waiting,
            claimed_at: None,
            failed_member: None,
            created_at: Utc::now(),
        }
    }

    /// Invocation id of the callback this join submits.
    pub fn callback_invocation_id(&self) -> InvocationId {
        self.join_id.callback_invocation_id()
    }

    /// The steps of this join with the invocation ids they run as, in order.
    pub fn steps(&self) -> Vec<(InvocationId, &JoinStep)> {
        let mut link = self.join_id.clone();
        let mut steps = Vec::with_capacity(1 + self.remaining_steps.len());
        for step in std::iter::once(&self.callback).chain(&self.remaining_steps) {
            steps.push((link.callback_invocation_id(), step));
            link = link.next_in_chain();
        }
        steps
    }

    /// The key under which joins are indexed by a step they will start.
    pub fn step_key(step: &InvocationId) -> InvocationId {
        InvocationId::from_string(format!("step:{step}"))
    }

    /// Everything a backend finds this join by: its members, and
    /// [`Self::step_key`] of each step.
    pub fn index_keys(&self) -> Vec<InvocationId> {
        let steps = self.steps().into_iter().map(|(id, _)| Self::step_key(&id));
        self.members.iter().cloned().chain(steps).collect()
    }

    /// Cancel a step that no process has started to submit; returns whether
    /// this join still was the one to decide.
    pub fn cancel_step(&mut self, step: &InvocationId) -> bool {
        if self.state != JoinState::Waiting {
            return false;
        }
        if !self.cancelled_steps.contains(step) {
            self.cancelled_steps.push(step.clone());
        }
        true
    }

    /// Whether every member has been seen in a final status.
    pub fn all_finished(&self) -> bool {
        // A list is searched once per member otherwise, and a join may have
        // tens of thousands of them.
        let finished: HashSet<&InvocationId> = self.finished.iter().collect();
        self.members.iter().all(|m| finished.contains(m))
    }

    /// Record a member as finished; returns whether this changed anything.
    ///
    /// Unknown invocations and repeated reports are ignored.
    pub fn mark_finished(&mut self, member: &InvocationId) -> bool {
        if !self.members.contains(member) || self.finished.contains(member) {
            return false;
        }
        let mut finished = std::mem::take(&mut self.finished);
        finished.push(member.clone());
        self.set_finished(finished);
        true
    }

    /// Replace the finished set, keeping only members, in member order.
    pub fn set_finished(&mut self, finished: impl IntoIterator<Item = InvocationId>) {
        let mut seen: HashSet<InvocationId> = finished.into_iter().collect();
        // `take` leaves a member out that the list names a second time.
        self.finished = self.members.iter().filter_map(|m| seen.take(m)).collect();
    }

    /// Whether a process may claim the completion now.
    pub fn is_claimable(&self, now: DateTime<Utc>, stale_after_seconds: u64) -> bool {
        match self.state {
            JoinState::Waiting => true,
            JoinState::Claimed => self.claimed_at.is_none_or(|at| {
                let stale =
                    chrono::Duration::seconds(stale_after_seconds.min(i64::MAX as u64) as i64);
                now.signed_duration_since(at) >= stale
            }),
            JoinState::Completed | JoinState::Failed => false,
        }
    }

    /// Claim the completion at `now`.
    pub fn claim(&mut self, now: DateTime<Utc>) {
        self.state = JoinState::Claimed;
        self.claimed_at = Some(now);
    }

    /// Move an open join to a final state; a finished join keeps its outcome.
    pub fn finish(&mut self, state: JoinState, failed_member: Option<InvocationId>) -> bool {
        if !self.state.is_open() || state.is_open() {
            return false;
        }
        self.state = state;
        self.failed_member = failed_member;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step() -> JoinStep {
        JoinStep {
            task_id: TaskId::new("shop", "total"),
            kwargs: BTreeMap::new(),
            arg_name: "results".into(),
            queue: "default".into(),
            priority: 0.0,
            workflow_root: false,
            single_result: false,
        }
    }

    #[test]
    fn derived_ids_are_stable_and_distinct() {
        let join = JoinId::from_string("6c0e8f4a-1d2b-4c3d-9e8f-0a1b2c3d4e5f");
        assert_eq!(join.callback_invocation_id(), join.callback_invocation_id());
        assert_ne!(
            join.callback_invocation_id().as_str(),
            join.next_in_chain().as_str()
        );
        assert_eq!(join.nth_in_chain(2), join.next_in_chain().next_in_chain());
        assert_eq!(join.nth_in_chain(0), join);
    }

    #[test]
    fn finished_is_a_set_in_member_order() {
        let a = InvocationId::new();
        let b = InvocationId::new();
        let mut join = JoinRecord::new(
            JoinId::new(),
            vec![a.clone(), b.clone()],
            step(),
            JoinFailurePolicy::Fail,
            Vec::new(),
        );
        assert!(join.mark_finished(&b));
        assert!(!join.mark_finished(&b), "a repeated report changes nothing");
        assert!(!join.mark_finished(&InvocationId::new()), "not a member");
        assert!(!join.all_finished());
        assert!(join.mark_finished(&a));
        assert_eq!(join.finished, vec![a, b]);
        assert!(join.all_finished());
    }

    #[test]
    fn a_join_of_many_members_is_checked_quickly() {
        let members: Vec<InvocationId> = (0..20_000).map(|_| InvocationId::new()).collect();
        let mut join = JoinRecord::new(
            JoinId::new(),
            members.clone(),
            step(),
            JoinFailurePolicy::Fail,
            Vec::new(),
        );
        // Last member first: the worst case for a search from the front.
        let before = std::time::Instant::now();
        join.set_finished(members.iter().rev().cloned());
        assert!(join.all_finished());
        let took = before.elapsed();
        assert_eq!(join.finished, members);
        // A list inside a list needs seconds for this.
        assert!(took.as_millis() < 500, "took {took:?}");
    }

    #[test]
    fn a_member_named_twice_finishes_once() {
        let (a, b) = (InvocationId::new(), InvocationId::new());
        let mut join = JoinRecord::new(
            JoinId::new(),
            vec![a.clone(), b.clone(), a.clone()],
            step(),
            JoinFailurePolicy::Fail,
            Vec::new(),
        );
        assert!(join.mark_finished(&b));
        assert!(join.mark_finished(&a));
        assert_eq!(join.finished, [a, b]);
        assert!(join.all_finished());
    }

    #[test]
    fn claims_go_stale_and_final_states_stay() {
        let mut join = JoinRecord::new(
            JoinId::new(),
            vec![InvocationId::new()],
            step(),
            JoinFailurePolicy::Call,
            Vec::new(),
        );
        let now = Utc::now();
        assert!(join.is_claimable(now, 60));
        join.claim(now);
        assert!(!join.is_claimable(now, 60));
        assert!(join.is_claimable(now + chrono::Duration::seconds(61), 60));
        assert!(join.finish(JoinState::Completed, None));
        assert!(!join.finish(JoinState::Failed, None));
        assert_eq!(join.state, JoinState::Completed);
        assert!(!join.is_claimable(now + chrono::Duration::days(1), 0));
    }

    #[test]
    fn a_join_is_indexed_by_its_members_and_its_steps() {
        let member = InvocationId::new();
        let mut join = JoinRecord::new(
            JoinId::new(),
            vec![member.clone()],
            step(),
            JoinFailurePolicy::Fail,
            vec![step()],
        );
        let ids: Vec<InvocationId> = join.steps().into_iter().map(|(id, _)| id).collect();
        assert_eq!(
            ids,
            [
                join.join_id.callback_invocation_id(),
                join.join_id.nth_in_chain(1).callback_invocation_id()
            ]
        );
        let keys = [
            member,
            JoinRecord::step_key(&ids[0]),
            JoinRecord::step_key(&ids[1]),
        ];
        assert_eq!(join.index_keys(), keys);

        assert!(join.cancel_step(&ids[1]));
        assert!(join.cancel_step(&ids[1]), "a repeat changes nothing");
        assert_eq!(join.cancelled_steps, [ids[1].clone()]);
        join.claim(Utc::now());
        assert!(!join.cancel_step(&ids[0]), "being completed");
    }

    #[test]
    fn policy_parses() {
        assert_eq!("call".parse(), Ok(JoinFailurePolicy::Call));
        assert!("sometimes".parse::<JoinFailurePolicy>().is_err());
    }
}
