//! Optional, co-located transaction port. Mixed backends must not claim this capability.
//!
//! A submission and the end of an attempt are one transaction. Taking a run is
//! defined by its result instead ([`RuntimePublication::claim_delivered`]), so a
//! backend without row locks can do it in single atomic updates: a transaction
//! that a dead worker left open would block other runs there.

use std::sync::Arc;

use async_trait::async_trait;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{ExecutionAttemptIdentity, InvocationDTO, TraceContextCarrier};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use crate::error::{RustvelloError, RustvelloResult, TaskError};
use crate::history_note::HistoryNote;
use crate::invocation::SavedOn;
use crate::orchestrator::ParkedInvocation;
use crate::rate::{RateRequest, RatedClaim};
use crate::state_backend::StoredRunnerContext;
use crate::suspension::{SignalOutcome, Waiting};

/// An identity shared only by ports backed by the same transaction manager.
pub type PublicationDomain = Arc<str>;

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PublicationRoute {
    pub queue: String,
    pub priority: f64,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct SubmissionPublication {
    pub invocation: InvocationDTO,
    pub call: CallDTO,
    pub runner_id: RunnerId,
    pub runner_context: Option<StoredRunnerContext>,
    pub workflow_root: bool,
    pub cc_arguments: Option<SerializedArguments>,
    pub route: PublicationRoute,
    /// The run's rate limit, only for a publication that
    /// [`limits_rates`](RuntimePublication::limits_rates). The run then joins the
    /// line of its key ([`crate::rate`]) in place of the plain queue entry: it is
    /// called at once if fewer than the burst are called, else it waits, so no
    /// worker takes it only to be refused. Runs of one submission join in their
    /// order. A replay changes nothing.
    ///
    /// The queue entry is committed with the submission, marked as waiting. The
    /// key's row changes in the same transaction where rows can be locked, else in
    /// steps of its own; see "Locks" and "Without row locks" in [`crate::rate`].
    pub rate: Option<RateRequest>,
}

impl SubmissionPublication {
    /// The message of its `Registered` history entry.
    pub fn message(&self) -> Option<String> {
        HistoryNote::queue(&self.route.queue).map(|note| note.to_string())
    }
}

/// End the attempt of a waiting workflow, in one transaction: the status becomes
/// `Retry` (with its history entry) and the concurrency place is released as for
/// a retry, but the retry counter stays as it is; `waiting` is stored under
/// [`WAITING_KEY`](crate::suspension::WAITING_KEY); the queued entry is due after
/// `delay`, or at once when `signal_key` already has a value. The check and
/// [`RuntimePublication::send_signal`] must exclude each other (lock the status
/// row first), or a signal sent meanwhile is missed. The place may be given back
/// after the commit, as in [`RuntimePublication::change`].
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct SuspendPublication {
    pub route: PublicationRoute,
    pub delay: std::time::Duration,
    pub waiting: Payload,
    pub signal_key: Option<String>,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub enum PublicationChange {
    Status(InvocationStatus),
    /// `error` ended the attempt, as far as the caller knows it. It goes into the
    /// history entry only ([`Self::message`]).
    Retry {
        route: PublicationRoute,
        error: Option<TaskError>,
    },
    /// Like [`Self::Retry`], but the queued entry must not be delivered
    /// before `delay` elapses. Only sent to publications that return
    /// `true` from [`RuntimePublication::supports_delayed_retry`].
    DelayedRetry {
        route: PublicationRoute,
        delay: std::time::Duration,
        error: Option<TaskError>,
    },
    /// The attempt ends and the workflow waits ([`crate::suspension`]).
    /// Only sent to publications that return `true` from
    /// [`RuntimePublication::suspends_in_transaction`].
    Suspend(SuspendPublication),
    Reroute(PublicationRoute),
    /// Refused by the concurrency limit with `on_concurrency_limit = wait`:
    /// set `ConcurrencyControlled`, drop the queued entry and park the run.
    /// Publications that wake in their transaction also wake the task's
    /// parked runs when a place is free (a release may have just happened).
    Park(ParkedInvocation),
    Recover {
        status: InvocationStatus,
        stale_after_seconds: u64,
        route: PublicationRoute,
    },
    /// A lost run that was recovered too often ends as failed, but only if it is still
    /// lost: the same second look as [`Self::Recover`], in the same step as the change.
    /// `status` is the recovery status it goes through, with its history entry; then
    /// `Failed` with `error`. A run that somebody took meanwhile stays as it is, and the
    /// answer is `None`. All that [`Self::Failure`] does at the end of a run happens
    /// here too, such as giving back its concurrency place.
    GiveUp {
        status: InvocationStatus,
        stale_after_seconds: u64,
        error: TaskError,
    },
    /// The sealed result (a reference when large).
    Success(Payload),
    Failure(TaskError),
}

impl PublicationChange {
    /// For a change of a lost run: the recovery status it goes through, and for how many
    /// seconds the run must have been lost. The store looks at both again.
    pub fn recovery(&self) -> Option<(InvocationStatus, u64)> {
        match self {
            Self::Recover {
                status,
                stale_after_seconds,
                ..
            }
            | Self::GiveUp {
                status,
                stale_after_seconds,
                ..
            } => Some((*status, *stale_after_seconds)),
            _ => None,
        }
    }

    /// Why the run gets its new status, for people; `None` when the status says it
    /// all, and for a wait that cannot be read.
    pub fn note(&self) -> Option<HistoryNote> {
        match self {
            Self::Retry { error, .. } => Some(HistoryNote::next_attempt(None, error.as_ref())),
            Self::DelayedRetry { delay, error, .. } => {
                let at = chrono::Duration::from_std(*delay)
                    .ok()
                    .and_then(|delay| chrono::Utc::now().checked_add_signed(delay));
                Some(HistoryNote::next_attempt(at, error.as_ref()))
            }
            Self::Suspend(suspend) => {
                let waiting = suspend.waiting.as_inline()?;
                let waiting: Waiting = serde_json::from_str(waiting).ok()?;
                Some(HistoryNote::suspended(&waiting))
            }
            Self::Status(_)
            | Self::Reroute(_)
            | Self::Park(_)
            | Self::Recover { .. }
            | Self::GiveUp { .. }
            | Self::Success(_)
            | Self::Failure(_) => None,
        }
    }

    /// The message of the history entry this change writes for its last status.
    pub fn message(&self) -> Option<String> {
        self.note().map(|note| note.to_string())
    }
}

/// Most submissions one [`RuntimePublication::submit_block`] receives.
pub const MAX_SUBMIT_BLOCK: usize = 500;

#[async_trait]
pub trait RuntimePublication: Send + Sync {
    fn domain(&self) -> PublicationDomain;

    /// Whether the app must not run with a queue or a state backend of another
    /// [`PublicationDomain`]. When true, such an app is refused when it is built.
    /// When false, it works without this publication, in separate ordered writes:
    /// best effort, as a backend that has no publication at all.
    fn needs_own_queue(&self) -> bool {
        true
    }

    /// Whether [`PublicationChange::DelayedRetry`] is committed with a
    /// durable not-before time in the same transaction as the Retry status.
    fn supports_delayed_retry(&self) -> bool {
        false
    }

    /// Whether [`Self::change`] wakes parked runs in the same transaction
    /// that releases a concurrency place, and [`Self::wake_parked`] works.
    /// When `false`, the orchestrator wakes right after the release, with
    /// [`wake_next_parked`](crate::orchestrator::OrchestratorConcurrency::wake_next_parked),
    /// and the maintenance pass repeats a wake lost in a crash.
    fn wakes_parked_in_transaction(&self) -> bool {
        false
    }

    /// Wake parked runs of `task_id` whose key has a free place, one
    /// transaction: reserve the place, record `Rerouted`, queue the run.
    /// Returns the woken runs.
    async fn wake_parked(
        &self,
        task_id: &TaskId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let _ = (task_id, runner_id);
        Err(RustvelloError::NotSupported {
            backend: "publication".to_owned(),
            method: "wake_parked".to_owned(),
        })
    }

    /// Whether [`PublicationChange::Suspend`] and [`Self::send_signal`] work.
    /// When `false`, the orchestrator does the same in separate writes.
    fn suspends_in_transaction(&self) -> bool {
        false
    }

    /// Store the signal `name` of a workflow unless it has one, and make the
    /// queued entry of a workflow that waits for it due now, in one
    /// transaction. An unknown invocation is `InvocationNotFound`.
    async fn send_signal(
        &self,
        workflow_id: &InvocationId,
        name: &str,
        value: &Payload,
    ) -> RustvelloResult<SignalOutcome> {
        let _ = (workflow_id, name, value);
        Err(RustvelloError::NotSupported {
            backend: "publication".to_owned(),
            method: "send_signal".to_owned(),
        })
    }

    /// [`OrchestratorStatus::claim_not_started`](crate::orchestrator::OrchestratorStatus::claim_not_started)
    /// with the effects of [`PublicationChange::Status`], and with the promises of
    /// [`Self::claim_delivered`]. `None`: not supported, and nothing was done.
    async fn claim_not_started(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        let _ = (invocation_id, runner_id);
        Ok(None)
    }

    /// Take an invocation that its queue handed out as `entry`: set `Pending` with
    /// its history entry, and remove the queue entry. A retry is only taken while
    /// `entry` is its current one: if another worker ran the invocation since, the
    /// new retry has an entry of its own, and its delay counts. The error is
    /// `InvalidStatusTransition`, as for any lost race. `None`: not supported, and
    /// nothing was done.
    ///
    /// What must hold, in one transaction or not:
    ///
    /// - checking and setting the status is one atomic step, so one worker wins;
    /// - no kill loses the run: before that step its entry comes back when the
    ///   delivery lease ends, after it the run is `Pending` and gets recovered;
    /// - what a kill leaves undone after that step is harmless and made up for: an
    ///   entry left behind is refused by the status, and [`PublicationChange::Recover`]
    ///   first writes a missing `Pending` history entry from the status record.
    async fn claim_delivered(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        entry: i64,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        let _ = (invocation_id, runner_id, entry);
        Ok(None)
    }

    /// Whether [`Self::claim_rated`] works and [`Self::submit`],
    /// [`Self::submit_block`] and [`Self::change`] keep the line of a rate limit
    /// ([`crate::rate`]).
    ///
    /// When true, every change that deletes a queue entry which is in a line
    /// (cancelled, parked, dropped, purged) also takes the run out of the line and
    /// calls the next ones: in its own transaction where rows can be locked, else
    /// right after it. It learns this from the deleted entry, so a run without a
    /// limit costs no extra statement.
    fn limits_rates(&self) -> bool {
        false
    }

    /// Take a run of a task with a rate limit: [`Self::claim_delivered`] with an
    /// `entry`, [`Self::claim_not_started`] without, with all they promise, and in
    /// addition:
    ///
    /// 1. Check the status, then read the run's own queue entry: called, waiting,
    ///    or a newcomer. A waiting one, offered because somebody waits for it,
    ///    stays: answer [`RatedClaim::Waiting`], nothing is written.
    /// 2. Decide on the database's clock and spend the start, in **one atomic
    ///    step** on the key's row
    ///    ([`RateState::decide`](crate::rate::RateState::decide)).
    /// 3. Start: set `Pending` with its history entry
    ///    ([`waited_message`](RateRequest::waited_message) if it was in the line),
    ///    delete the queue entry, and count the start in its period.
    ///    Refused: status, history and concurrency place stay as they are; the
    ///    entry keeps its id and joins the line, or gets a new not-before time if
    ///    it was called.
    /// 4. Call the next runs, also after a refusal.
    ///
    /// The start is spent before the run is `Pending`, so a kill or a lost race in
    /// between wastes one start but never allows one too many. In one transaction
    /// it wastes none. A kill before step 4 delays the line until
    /// [`repair_line`](crate::rate::RateLimitStore::repair_line). A lost race is
    /// the error `InvalidStatusTransition`. `None`: not supported, and nothing was
    /// done.
    async fn claim_rated(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        entry: Option<i64>,
        rate: &RateRequest,
    ) -> RustvelloResult<Option<RatedClaim>> {
        let _ = (invocation_id, runner_id, entry, rate);
        Ok(None)
    }

    async fn begin_execution(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        retries: u32,
        incoming: &TraceContextCarrier,
    ) -> RustvelloResult<ExecutionAttemptIdentity>;

    /// Take a delivered run of a task without limits and begin it, in one step:
    /// [`Self::claim_delivered`], the status `Running`, and [`Self::begin_execution`].
    /// Both history entries are written, and the queue entry is gone. `entry` counts as
    /// in `claim_delivered`: a retry that has a newer entry is refused.
    ///
    /// The record is the one of `Running`. A lost race is the error
    /// `InvalidStatusTransition`, and nothing was changed. `None`: not supported, and
    /// nothing was done.
    async fn claim_and_begin(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        entry: i64,
        retries: u32,
        incoming: &TraceContextCarrier,
    ) -> RustvelloResult<Option<(InvocationStatusRecord, ExecutionAttemptIdentity)>> {
        let _ = (invocation_id, runner_id, entry, retries, incoming);
        Ok(None)
    }

    /// Commit the entire submission, or verify an identical existing submission.
    /// Returns false on a replay; never resets an existing invocation's state.
    /// The history entry has [`SubmissionPublication::message`].
    async fn submit(&self, submission: SubmissionPublication) -> RustvelloResult<bool>;

    /// [`Self::submit`], and what the run was saved on, for a store that can tell. That
    /// is what is true when the answer leaves, also on a replay. When in doubt it is
    /// [`SavedOn::Memory`], never [`SavedOn::Disk`].
    async fn submit_saved(
        &self,
        submission: SubmissionPublication,
    ) -> RustvelloResult<(bool, Option<SavedOn>)> {
        Ok((self.submit(submission).await?, None))
    }

    /// Whether [`Self::submit_block`] commits all its submissions or none.
    fn submits_blocks_atomically(&self) -> bool {
        false
    }

    /// Submit up to [`MAX_SUBMIT_BLOCK`] different invocations; one answer
    /// each, as in [`Self::submit`]. The default submits them one by one.
    async fn submit_block(
        &self,
        submissions: Vec<SubmissionPublication>,
    ) -> RustvelloResult<Vec<bool>> {
        let mut created = Vec::with_capacity(submissions.len());
        for submission in submissions {
            created.push(self.submit(submission).await?);
        }
        Ok(created)
    }

    /// [`Self::submit_block`], and what all its runs were saved on, as in
    /// [`Self::submit_saved`].
    async fn submit_block_saved(
        &self,
        submissions: Vec<SubmissionPublication>,
    ) -> RustvelloResult<(Vec<bool>, Option<SavedOn>)> {
        Ok((self.submit_block(submissions).await?, None))
    }

    /// Commit status, history (with [`PublicationChange::message`]), retry count,
    /// payload and queue effects together.
    /// A raced or non-stale [`PublicationChange::Recover`] or
    /// [`PublicationChange::GiveUp`] returns `None` without mutation.
    ///
    /// For [`PublicationChange::Status`] with `Pending`, the promises of
    /// [`Self::claim_delivered`] are enough. The concurrency place is given back in
    /// the same transaction, or by this method right after the commit; a kill in
    /// between is made up for by
    /// [`release_stale_places`](crate::orchestrator::OrchestratorConcurrency::release_stale_places).
    /// Such a late release removes only the place this attempt had, never one the
    /// run has taken again since.
    async fn change(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        change: PublicationChange,
        auto_purge: bool,
    ) -> RustvelloResult<Option<InvocationStatusRecord>>;
}
