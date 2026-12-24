use rustvello_core::error::RustvelloResult;

use super::control_plane::RunnerControlPlane;
use crate::orchestration::Candidate;

/// Claim the next invocation from this process's language and logical queues.
pub(crate) async fn claim_next(
    control_plane: &RunnerControlPlane,
) -> RustvelloResult<Option<Candidate>> {
    control_plane
        .lifecycle()
        .claim_next(
            &control_plane.config,
            &control_plane.task_catalog,
            control_plane.runner_language,
        )
        .await
}
