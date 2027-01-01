//! The journeys that run in memory (a few also on SQLite), in one program: each program
//! links all backends, which takes longer than running these tests.

mod async_task_tests;
mod combination_tests;
mod concurrency_stress_tests;
mod cross_language_tests;
mod join_tests;
mod mock_tests;
mod orchestrator_failure_tests;
mod retry_request;
mod retry_timeout_cancel;
mod run_one_lifecycle;
mod runner_context_tests;
mod runner_hardening_tests;
mod trigger_tests;
mod typed_task_tests;
mod workflow_events;
mod workflow_tests;

use std::future::Future;
use std::time::{Duration, Instant};

use rustvello::prelude::*;
use rustvello_test_suite::whole::WholeState;

/// No test needs so long, also on a busy machine.
const LIMIT: Duration = Duration::from_secs(60);

/// Ends when `done` says yes; fails after [`LIMIT`].
async fn until<F, Fut>(what: &str, mut done: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let start = Instant::now();
    while !done().await {
        assert!(start.elapsed() < LIMIT, "too late: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Ends when all `runs` have ended: the signal that stops a worker with nothing left to do.
fn all_ended(
    app: &RustvelloApp,
    runs: &[InvocationId],
) -> impl Future<Output = ()> + Send + 'static {
    let (control, runs) = (app.orchestrator(), runs.to_vec());
    async move {
        for id in &runs {
            until("every run ends", || async {
                let record = control.get_invocation_status(id).await.unwrap();
                record.status.is_terminal()
            })
            .await;
        }
    }
}

/// How many attempts of `run` have started.
async fn starts(app: &RustvelloApp, run: &InvocationId) -> usize {
    let history = app.state_backend().get_history(run).await.unwrap();
    history
        .iter()
        .filter(|entry| entry.status_record.status == InvocationStatus::Running)
        .count()
}
