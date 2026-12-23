//! Optional, co-located transaction port. Mixed backends must not claim this capability.

use std::sync::Arc;

use async_trait::async_trait;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use crate::error::{RustvelloError, RustvelloResult, TaskError};
use crate::orchestrator::ParkedInvocation;
use crate::state_backend::StoredRunnerContext;

/// An identity shared only by ports backed by the same transaction manager.
pub type PublicationDomain = Arc<str>;

#[derive(Clone)]
pub struct PublicationRoute {
    pub queue: String,
    pub priority: f64,
}

#[derive(Clone)]
pub struct SubmissionPublication {
    pub invocation: InvocationDTO,
    pub call: CallDTO,
    pub runner_id: RunnerId,
    pub runner_context: Option<StoredRunnerContext>,
    pub workflow_root: bool,
    pub cc_arguments: Option<SerializedArguments>,
    pub route: PublicationRoute,
}

#[derive(Clone)]
pub enum PublicationChange {
    Status(InvocationStatus),
    Retry(PublicationRoute),
    /// Like [`Self::Retry`], but the queued entry must not be delivered
    /// before `delay` elapses. Only sent to publications that return
    /// `true` from [`RuntimePublication::supports_delayed_retry`].
    DelayedRetry {
        route: PublicationRoute,
        delay: std::time::Duration,
    },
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
    /// The sealed result (a reference when large).
    Success(rustvello_proto::payload::Payload),
    Failure(TaskError),
}

/// Most submissions one [`RuntimePublication::submit_block`] receives.
pub const MAX_SUBMIT_BLOCK: usize = 500;

#[async_trait]
pub trait RuntimePublication: Send + Sync {
    fn domain(&self) -> PublicationDomain;

    /// Whether [`PublicationChange::DelayedRetry`] is committed with a
    /// durable not-before time in the same transaction as the Retry status.
    fn supports_delayed_retry(&self) -> bool {
        false
    }

    /// Whether [`Self::change`] wakes parked runs in the same transaction
    /// that releases a concurrency place, and [`Self::wake_parked`] works.
    /// When `false`, the orchestrator wakes right after the release.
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

    async fn begin_execution(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        retries: u32,
        incoming: &rustvello_proto::invocation::TraceContextCarrier,
    ) -> RustvelloResult<rustvello_proto::invocation::ExecutionAttemptIdentity>;

    /// Commit the entire submission, or verify an identical existing submission.
    /// Returns false on a replay; never resets an existing invocation's state.
    async fn submit(&self, submission: SubmissionPublication) -> RustvelloResult<bool>;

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

    /// Commit status, history, retry count, payload and queue effects together.
    /// A raced/non-stale recovery returns None without mutation.
    async fn change(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        change: PublicationChange,
        auto_purge: bool,
    ) -> RustvelloResult<Option<InvocationStatusRecord>>;
}
