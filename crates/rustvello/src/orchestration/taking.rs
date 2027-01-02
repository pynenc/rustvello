//! How a worker takes the run its queue handed out, and begins it.
//!
//! A task without limits needs one call where the store has a step for it: the run is
//! `Running` and its attempt has begun, or somebody else has it. Else the run is taken
//! first (`Pending`), and the worker sets it to `Running` and begins it afterwards.

use std::collections::BTreeMap;

use rustvello_core::error::RustvelloResult;
use rustvello_core::failpoints;
use rustvello_core::orchestrator::require_not_started;
use rustvello_core::rate::RatedClaim;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::ExecutionAttemptIdentity;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};
use rustvello_proto::trigger::{ConditionContext, StatusContext};

use super::{queueing, Candidate, Orchestrator};

/// How far a claim has brought the run.
pub(crate) enum Claim {
    /// It is `Running`, and this is its attempt.
    Begun(ExecutionAttemptIdentity),
    /// It is `Pending`, or waits for its rate limit.
    Taken(RatedClaim),
}

impl Orchestrator {
    /// Take an admitted invocation for a worker, and begin it if one call can do both.
    /// Errors as in [`Self::take`].
    pub(crate) async fn claim(
        &self,
        candidate: &Candidate,
        runner_id: &RunnerId,
    ) -> RustvelloResult<Claim> {
        if let Some(attempt) = self.take_and_begin(candidate, runner_id).await? {
            return Ok(Claim::Begun(attempt));
        }
        self.take(candidate, runner_id).await.map(Claim::Taken)
    }

    /// `None`: nothing was done, because the store has no such step, or the run has a
    /// limit whose place or start has to be kept first.
    async fn take_and_begin(
        &self,
        candidate: &Candidate,
        runner_id: &RunnerId,
    ) -> RustvelloResult<Option<ExecutionAttemptIdentity>> {
        let (Some(run), Some(entry)) = (candidate.run.as_deref(), candidate.entry) else {
            return Ok(None);
        };
        if candidate.not_started || candidate.place.is_some() || candidate.rate.is_some() {
            return Ok(None);
        }
        let Some(publication) = self.publication()? else {
            return Ok(None);
        };
        let id = &candidate.invocation_id;
        let task_id = &run.invocation.task_id;
        let running = InvocationStatus::Running;
        let is_watched = self.backends.trigger_manager.is_some();
        let note = if is_watched {
            let context = ConditionContext::Status(StatusContext {
                invocation_id: id.clone(),
                task_id: task_id.clone(),
                status: running,
                arguments: run.call.serialized_arguments.0.clone(),
            });
            self.note_change(id, runner_id, running, task_id, vec![context])
                .await?
        } else {
            None
        };
        let incoming = &run.invocation.trace_context;
        let begun = publication
            .claim_and_begin(id, runner_id, entry, run.retries, incoming)
            .await;
        let Some((record, attempt)) = self.after_write(note.as_ref(), begun).await? else {
            if let Some(note) = &note {
                self.forget_report(note).await;
            }
            return Ok(None);
        };
        failpoints::boundary("take.pending", id.as_str()).await?;
        if is_watched {
            let arguments = run.call.serialized_arguments.0.clone();
            self.report_published_status(
                id,
                runner_id,
                InvocationStatus::Pending,
                task_id,
                arguments,
            )
            .await?;
            self.report_change(note.as_ref(), &record).await?;
        }
        Ok(Some(attempt))
    }

    /// Take an admitted invocation for a worker: set `Pending`, if asked only
    /// while no worker has started it. The error is `InvalidStatusTransition`,
    /// as for any lost race.
    ///
    /// The answer is `Waiting` when its rate limit does not let it start yet. The
    /// worker then has nothing to do or to release: the run stands in the line and
    /// keeps its concurrency place.
    pub(crate) async fn take(
        &self,
        candidate: &Candidate,
        runner_id: &RunnerId,
    ) -> RustvelloResult<RatedClaim> {
        let claim = match candidate.rate.as_deref() {
            Some(rate) => self.start_rated(candidate, runner_id, rate).await,
            None => self
                .set_pending(candidate, runner_id)
                .await
                .map(|record| RatedClaim::started(record, None)),
        };
        if claim.as_ref().err().is_none_or(queueing::is_final_refusal) {
            let id = &candidate.invocation_id;
            failpoints::boundary("take.pending", id.as_str()).await?;
            self.settle(id, candidate.entry).await;
        }
        let claim = claim?;
        if matches!(claim, RatedClaim::Started { .. }) {
            self.confirm_place(candidate, runner_id).await?;
        }
        Ok(claim)
    }

    /// [`Self::take`] for a task without a rate limit.
    async fn set_pending(
        &self,
        candidate: &Candidate,
        runner_id: &RunnerId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let id = &candidate.invocation_id;
        let status = InvocationStatus::Pending;
        if !candidate.not_started && candidate.entry.is_none() {
            return self.set_invocation_status(id, status, runner_id).await;
        }
        let (task_id, arguments) = match candidate.run.as_deref() {
            _ if self.backends.trigger_manager.is_none() => {
                (TaskId::new("_", "_"), BTreeMap::new())
            }
            Some(run) => (
                run.invocation.task_id.clone(),
                run.call.serialized_arguments.0.clone(),
            ),
            None => self.get_trigger_context(id).await,
        };
        let control = &self.backends.invocation_control;
        if let Some(publication) = self.publication()? {
            let claimed = match candidate.entry {
                Some(entry) => publication.claim_delivered(id, runner_id, entry).await?,
                None => publication.claim_not_started(id, runner_id).await?,
            };
            if let Some(record) = claimed {
                self.report_published_status(id, runner_id, status, &task_id, arguments)
                    .await?;
                return Ok(record);
            }
            // Not in one transaction: check, then write.
            if candidate.not_started {
                require_not_started(id, control.get_invocation_status(id).await?.status)?;
            }
            return self
                .set_invocation_status_with_context(id, status, runner_id, &task_id, arguments)
                .await;
        }
        if !candidate.not_started {
            return self
                .set_invocation_status_with_context(id, status, runner_id, &task_id, arguments)
                .await;
        }
        let record = control.claim_not_started(id, runner_id).await?;
        self.record_status_change(id, &record, runner_id, &task_id, arguments, None)
            .await?;
        if candidate.skips_queue {
            self.forget_queue_entry(id).await;
        }
        Ok(record)
    }

    /// Drop the queue entry of an invocation just taken without it. A failure
    /// costs at most an early retry, so the invocation still runs.
    pub(super) async fn forget_queue_entry(&self, invocation_id: &InvocationId) {
        if let Err(error) = self.backends.broker.forget_invocation(invocation_id).await {
            tracing::warn!(%invocation_id, %error, "queue entry not removed");
        }
    }
}
