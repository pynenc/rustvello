use rustvello_core::error::RustvelloResult;

use super::control_plane::RunnerControlPlane;
use crate::orchestration::{Candidate, Look};

/// Claim the next invocation from this process's language and logical queues, unless this
/// runner has to stop.
pub(crate) async fn claim_next(
    control_plane: &RunnerControlPlane,
) -> RustvelloResult<Option<Candidate>> {
    control_plane
        .lifecycle()
        .claim_next(
            &control_plane.config,
            &control_plane.task_catalog,
            control_plane.runner_language,
            || control_plane.is_shutdown(),
        )
        .await
}

/// One look for it, which ends after a few runs whose limit is reached.
pub(crate) async fn look_for_run(control_plane: &RunnerControlPlane) -> RustvelloResult<Look> {
    control_plane
        .lifecycle()
        .look_for_run(
            &control_plane.config,
            &control_plane.task_catalog,
            control_plane.runner_language,
        )
        .await
}
