//! Workflow run events: one per run start and one per run end.
//!
//! A workflow run is the root invocation of a workflow (its workflow id is its
//! own invocation id; sub-workflows are runs of their own). It ends when that
//! invocation reaches a final status. The status machine allows one final
//! status per invocation, so only the write that succeeds reaches this code
//! and a run ends once, even when a late attempt or a recovery pass tries to
//! write a second final status (that write is rejected and reports nothing).

use std::sync::Arc;

use rustvello_core::context::get_or_create_runner_context;
use rustvello_core::observability::{
    EventEmitter, WorkerTelemetryContext, WorkflowLifecycleEvent, WorkflowOutcome,
};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::WorkflowIdentity;
use rustvello_proto::status::InvocationStatus;

use super::Orchestrator;

/// Whether `workflow` is the run rooted at `invocation_id`.
pub(crate) fn is_workflow_root(workflow: &WorkflowIdentity, invocation_id: &InvocationId) -> bool {
    workflow.workflow_id == *invocation_id
}

impl Orchestrator {
    /// Send workflow run events to `emitter` (runners use this: their
    /// orchestrator does not send task events).
    pub(crate) fn with_workflow_emitter(mut self, emitter: Arc<dyn EventEmitter>) -> Self {
        self.workflow_emitter = emitter;
        self
    }

    /// Report the end of a workflow run after a final status write succeeded.
    ///
    /// Does nothing for a status that does not end a run, for an invocation
    /// that is not a workflow root, and (without reading anything) when no
    /// sink wants workflow events. Never fails the caller.
    pub(crate) async fn report_workflow_finished(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
    ) {
        let Some(outcome) = WorkflowOutcome::from_status(status) else {
            return;
        };
        if !self.workflow_emitter.wants_workflow_events() {
            return;
        }
        let workflow = match self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await
        {
            Ok(invocation) => invocation.workflow,
            Err(error) => {
                tracing::debug!(%invocation_id, "workflow end not reported, invocation unreadable: {error}");
                return;
            }
        };
        let Some(workflow) = workflow.filter(|w| is_workflow_root(w, invocation_id)) else {
            return;
        };
        let worker = WorkerTelemetryContext::from(&get_or_create_runner_context());
        self.workflow_emitter
            .on_workflow_lifecycle(&WorkflowLifecycleEvent::finished(worker, workflow, outcome));
    }
}
