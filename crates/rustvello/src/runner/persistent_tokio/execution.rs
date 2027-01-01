use std::sync::Arc;

use rustvello_core::context::RunnerContext;
use rustvello_core::error::RustvelloResult;

use super::PersistentTokioRunner;
use crate::orchestration::Candidate;
use crate::runner::executor_common::{execute_invocation_common, ExecutionDeps};
use crate::runner::lending::Lender;

impl PersistentTokioRunner {
    /// Execute a single invocation as the worker of `worker_ctx`.
    pub(super) async fn execute_invocation(
        &self,
        candidate: &Candidate,
        worker_ctx: &RunnerContext,
        lender: Option<&Arc<Lender>>,
    ) -> RustvelloResult<()> {
        let deps = Arc::new(ExecutionDeps {
            lifecycle: self
                .control_plane
                .lifecycle()
                .with_workflow_emitter(Arc::clone(&self.emitter)),
            state_backend: Arc::clone(&self.control_plane.state_backend),
            emitter: Arc::clone(&self.emitter),
            middlewares: self.middlewares.clone(),
            task_catalog: Arc::clone(&self.control_plane.task_catalog),
            app_config: self.control_plane.config.clone(),
            worker_states: Some(Arc::clone(&self.worker_states)),
            lender: lender.cloned(),
            stopping: self.control_plane.stopping(),
        });

        execute_invocation_common(
            &deps,
            candidate,
            "Worker",
            worker_ctx,
            self.executor.as_ref(),
            None,
        )
        .await
    }

    pub(super) async fn recover_stale_invocations(&self) -> RustvelloResult<u32> {
        self.control_plane
            .recover_stale_invocations(&self.runner_id, &self.emitter)
            .await
    }

    pub(super) async fn sweep_joins_and_parked(&self) {
        self.control_plane
            .sweep_joins_and_parked(&self.runner_id, &self.emitter)
            .await;
    }
}
