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

    pub(super) async fn should_run_atomic_service(&self) -> bool {
        let timeout = self.control_plane.config.runner_dead_after_seconds;
        let runners = self
            .control_plane
            .orchestrator
            .get_active_runners(timeout, Some(true))
            .await
            .unwrap_or_default();

        if runners.is_empty() {
            return false;
        }
        if runners.len() == 1 {
            return true;
        }

        let position = runners.iter().position(|r| r.runner_id == self.runner_id);
        let position = match position {
            Some(p) => p,
            None => return false,
        };

        let total = runners.len();
        let interval_secs = self.control_plane.config.atomic_service_interval_minutes * 60.0;
        let margin_secs = self
            .control_plane
            .config
            .atomic_service_spread_margin_minutes
            * 60.0;

        let slot_size = interval_secs / total as f64;
        let slot_start = position as f64 * slot_size;
        let mut slot_end = slot_start + slot_size - margin_secs;
        if slot_end <= slot_start {
            slot_end = slot_start + slot_size / 2.0;
        }

        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64();
        let time_in_cycle = now_secs % interval_secs;

        slot_start <= time_in_cycle && time_in_cycle < slot_end
    }
}
