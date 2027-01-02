//! Execution deadline, grace period and cooperative cancellation around one
//! task attempt.
//!
//! A deadline works in two steps, like SIGTERM then SIGKILL:
//!
//! 1. At the deadline the runner raises the attempt's timeout
//!    ([`AttemptSignal::time_out`]). Executors turn it into an exception inside
//!    the body, so `finally` blocks and `except` handlers run: a Python thread
//!    gets `TaskTimeoutError` between bytecodes, a Python coroutine is
//!    cancelled at its next `await`, and a worker process raises it from a
//!    signal handler. Rust bodies watch the deadline through the signal.
//!    The attempt keeps running.
//! 2. If the body is still running `grace` later, the attempt future is
//!    dropped and the attempt fails with `TaskTimeoutError`:
//!    - async task bodies are aborted at their next `.await` point;
//!    - subprocess executors kill the worker process (`kill_on_drop`);
//!    - sync bodies on a blocking/Rayon thread cannot be stopped safely. The
//!      thread runs to completion in the background (still holding its
//!      executor permit, so concurrency stays bounded) and its result is
//!      discarded. Sync bodies that never yield (not `blocking`) are only
//!      checked after they return; a result past the grace is discarded.
//!
//! A body that returns within the grace keeps its outcome: a result is a
//! success, an error is that error. An error of type `TaskTimeoutError` counts
//! as a timeout, so `retry_on_timeout` applies to it.
//!
//! A cancellation abandons the attempt at once (step 2 without step 1). The
//! caller then raises the attempt's [`AttemptSignal`] abandon flag, so code
//! that cannot be preempted can still stop.
//!
//! [`AttemptSignal`]: rustvello_core::context::AttemptSignal
//! [`AttemptSignal::time_out`]: rustvello_core::context::AttemptSignal::time_out

use std::future::Future;
use std::time::{Duration, Instant};

use rustvello_core::context::AttemptSignal;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::config::TASK_TIMEOUT_ERROR;
use rustvello_proto::identifiers::InvocationId;

use crate::orchestration::Orchestrator;

/// Why an attempt stopped before producing its own result, or why its error
/// counts as a timeout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Interruption {
    /// The execution deadline expired: the body was abandoned after the grace
    /// period, or it stopped with `TaskTimeoutError`.
    TimedOut(Duration),
    /// A user cancelled the invocation while it was running.
    Cancelled,
}

/// Limits applied to one attempt.
pub(crate) struct AttemptLimits {
    pub timeout: Option<Duration>,
    pub grace: Duration,
    pub cancel_check: Option<Duration>,
}

impl AttemptLimits {
    pub(crate) fn new(
        timeout: Option<Duration>,
        grace: Duration,
        cancel_check_seconds: f64,
    ) -> Self {
        let cancel_check = (cancel_check_seconds.is_finite() && cancel_check_seconds > 0.0)
            .then(|| Duration::from_secs_f64(cancel_check_seconds.max(0.01)));
        Self {
            timeout,
            grace,
            cancel_check,
        }
    }

    /// The deadline of an attempt that starts now.
    pub(crate) fn deadline_from_now(&self) -> Option<Instant> {
        self.timeout.map(|timeout| Instant::now() + timeout)
    }
}

/// Error recorded for an attempt abandoned after its deadline and grace.
pub(crate) fn timeout_error(timeout: Duration) -> RustvelloError {
    RustvelloError::TaskExecution {
        error_type: TASK_TIMEOUT_ERROR.to_owned(),
        message: format!(
            "attempt exceeded its execution deadline of {} ms and did not stop within its grace period",
            timeout.as_millis()
        ),
        traceback: None,
        error_types: Vec::new(),
    }
}

/// Run `attempt` under `limits`; `signal` carries its deadline.
///
/// Returns the attempt's own result, or a synthetic error plus the reason
/// when the attempt was abandoned (the attempt future is dropped then).
pub(crate) async fn supervise<F>(
    attempt: F,
    limits: &AttemptLimits,
    signal: &AttemptSignal,
    lifecycle: &Orchestrator,
    invocation_id: &InvocationId,
) -> (RustvelloResult<String>, Option<Interruption>)
where
    F: Future<Output = RustvelloResult<String>>,
{
    supervise_with(
        attempt,
        limits,
        signal,
        move || lifecycle.is_cancelled(invocation_id),
        invocation_id,
    )
    .await
}

async fn sleep_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await,
        None => std::future::pending().await,
    }
}

/// [`supervise`] with the cancellation check as a closure (unit-testable).
async fn supervise_with<F, C, CF>(
    attempt: F,
    limits: &AttemptLimits,
    signal: &AttemptSignal,
    is_cancelled: C,
    invocation_id: &InvocationId,
) -> (RustvelloResult<String>, Option<Interruption>)
where
    F: Future<Output = RustvelloResult<String>>,
    C: Fn() -> CF,
    CF: Future<Output = bool>,
{
    let deadline = signal.deadline();
    if deadline.is_none() && limits.cancel_check.is_none() {
        return (attempt.await, None);
    }
    let timeout = limits.timeout.unwrap_or_default();
    let abandon_at = deadline.map(|at| at + limits.grace);
    let mut raised = false;
    // Beside the body, which goes on while the store takes its time to answer.
    let cancelled = async {
        let Some(every) = limits.cancel_check else {
            return std::future::pending().await;
        };
        loop {
            tokio::time::sleep(every).await;
            if is_cancelled().await {
                return;
            }
        }
    };
    tokio::pin!(attempt, cancelled);
    loop {
        tokio::select! {
            biased;
            result = &mut attempt => {
                return settle(result, limits.timeout, abandon_at);
            }
            () = sleep_until(deadline), if !raised => {
                raised = true;
                tracing::warn!(
                    %invocation_id,
                    timeout_ms = timeout.as_millis() as u64,
                    grace_ms = limits.grace.as_millis() as u64,
                    "attempt reached its execution deadline; raising the timeout inside its body"
                );
                // Hooks may take the GIL, so they run off the async runtime.
                let signal = signal.clone();
                drop(tokio::task::spawn_blocking(move || signal.time_out()));
            }
            () = sleep_until(abandon_at), if raised => {
                tracing::warn!(
                    %invocation_id,
                    timeout_ms = timeout.as_millis() as u64,
                    grace_ms = limits.grace.as_millis() as u64,
                    "attempt still running after its grace period; abandoning it"
                );
                return (Err(timeout_error(timeout)), Some(Interruption::TimedOut(timeout)));
            }
            () = &mut cancelled => {
                tracing::info!(%invocation_id, "invocation cancelled while running; abandoning attempt");
                return (
                    Err(RustvelloError::InvocationCancelled {
                        invocation_id: invocation_id.clone(),
                    }),
                    Some(Interruption::Cancelled),
                );
            }
        }
    }
}

/// Outcome of an attempt that returned by itself.
fn settle(
    result: RustvelloResult<String>,
    timeout: Option<Duration>,
    abandon_at: Option<Instant>,
) -> (RustvelloResult<String>, Option<Interruption>) {
    let Some(timeout) = timeout else {
        return (result, None);
    };
    // A body that blocked the runtime past its grace could not be preempted;
    // its late result is discarded all the same.
    if abandon_at.is_some_and(|at| Instant::now() > at) {
        return (
            Err(timeout_error(timeout)),
            Some(Interruption::TimedOut(timeout)),
        );
    }
    let timed_out = matches!(
        &result,
        Err(RustvelloError::TaskExecution { error_type, .. }) if error_type == TASK_TIMEOUT_ERROR
    );
    (result, timed_out.then_some(Interruption::TimedOut(timeout)))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    use super::*;

    fn limits(timeout_ms: u64, grace_ms: u64) -> AttemptLimits {
        AttemptLimits::new(
            Some(Duration::from_millis(timeout_ms)),
            Duration::from_millis(grace_ms),
            0.0,
        )
    }

    fn signal_for(limits: &AttemptLimits) -> AttemptSignal {
        AttemptSignal::with_deadline(limits.deadline_from_now())
    }

    async fn never_cancelled() -> bool {
        false
    }

    async fn run<F>(
        body: F,
        limits: &AttemptLimits,
        signal: &AttemptSignal,
    ) -> (RustvelloResult<String>, Option<Interruption>)
    where
        F: Future<Output = RustvelloResult<String>>,
    {
        supervise_with(
            body,
            limits,
            signal,
            never_cancelled,
            &InvocationId::from_string("inv-attempt"),
        )
        .await
    }

    fn error_type(result: &RustvelloResult<String>) -> Option<&str> {
        match result {
            Err(RustvelloError::TaskExecution { error_type, .. }) => Some(error_type.as_str()),
            _ => None,
        }
    }

    /// A mock body that waits for the timeout, then cleans up and returns.
    async fn returns_after_timeout(
        signal: AttemptSignal,
        cleaned: Arc<AtomicBool>,
    ) -> RustvelloResult<String> {
        signal.deadline_reached().await;
        while !signal.is_timed_out() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        cleaned.store(true, Ordering::SeqCst);
        Ok("\"cleaned up\"".into())
    }

    #[tokio::test]
    async fn body_that_returns_within_the_grace_keeps_its_result() {
        let limits = limits(30, 500);
        let signal = signal_for(&limits);
        let cleaned = Arc::new(AtomicBool::new(false));
        let (result, interruption) = run(
            returns_after_timeout(signal.clone(), Arc::clone(&cleaned)),
            &limits,
            &signal,
        )
        .await;
        assert_eq!(result.unwrap(), "\"cleaned up\"");
        assert_eq!(interruption, None);
        assert!(cleaned.load(Ordering::SeqCst));
        assert!(
            signal.is_timed_out(),
            "the timeout was raised inside the body"
        );
    }

    #[tokio::test]
    async fn body_that_raises_the_timeout_counts_as_timed_out() {
        let limits = limits(20, 500);
        let signal = signal_for(&limits);
        let body = {
            let signal = signal.clone();
            async move {
                signal.deadline_reached().await;
                Err(RustvelloError::TaskExecution {
                    error_type: TASK_TIMEOUT_ERROR.to_owned(),
                    message: "raised in the body".into(),
                    traceback: None,
                    error_types: vec![TASK_TIMEOUT_ERROR.to_owned()],
                })
            }
        };
        let (result, interruption) = run(body, &limits, &signal).await;
        assert_eq!(error_type(&result), Some(TASK_TIMEOUT_ERROR));
        assert!(
            matches!(result, Err(RustvelloError::TaskExecution { ref message, .. }) if message == "raised in the body")
        );
        assert_eq!(
            interruption,
            Some(Interruption::TimedOut(Duration::from_millis(20)))
        );
    }

    #[tokio::test]
    async fn other_error_during_the_grace_is_kept_as_is() {
        let limits = limits(20, 500);
        let signal = signal_for(&limits);
        let body = {
            let signal = signal.clone();
            async move {
                signal.deadline_reached().await;
                Err(RustvelloError::TaskExecution {
                    error_type: "CleanupFailed".into(),
                    message: "cleanup broke".into(),
                    traceback: None,
                    error_types: vec!["CleanupFailed".into()],
                })
            }
        };
        let (result, interruption) = run(body, &limits, &signal).await;
        assert_eq!(error_type(&result), Some("CleanupFailed"));
        assert_eq!(interruption, None);
    }

    #[tokio::test]
    async fn body_still_running_after_the_grace_is_abandoned() {
        let limits = limits(20, 60);
        let signal = signal_for(&limits);
        let started = Instant::now();
        let (result, interruption) = run(
            async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok("\"late\"".to_owned())
            },
            &limits,
            &signal,
        )
        .await;
        let elapsed = started.elapsed();
        assert_eq!(error_type(&result), Some(TASK_TIMEOUT_ERROR));
        assert!(matches!(interruption, Some(Interruption::TimedOut(_))));
        assert!(
            elapsed >= Duration::from_millis(80) && elapsed < Duration::from_secs(2),
            "abandoned after deadline + grace, got {elapsed:?}"
        );
        // Raised on another thread, which a busy machine may start late.
        while !signal.is_timed_out() {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "the timeout was raised"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn zero_grace_abandons_at_the_deadline() {
        let limits = limits(20, 0);
        let signal = signal_for(&limits);
        let started = Instant::now();
        let (result, interruption) = run(
            async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok("\"late\"".to_owned())
            },
            &limits,
            &signal,
        )
        .await;
        assert_eq!(error_type(&result), Some(TASK_TIMEOUT_ERROR));
        assert!(matches!(interruption, Some(Interruption::TimedOut(_))));
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn timeout_hooks_run_at_the_deadline() {
        let limits = limits(20, 500);
        let signal = signal_for(&limits);
        let hooked = Arc::new(AtomicBool::new(false));
        signal.on_timeout({
            let hooked = Arc::clone(&hooked);
            move || hooked.store(true, Ordering::SeqCst)
        });
        let body = {
            let hooked = Arc::clone(&hooked);
            async move {
                while !hooked.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                Ok("\"stopped by the hook\"".to_owned())
            }
        };
        let (result, interruption) = run(body, &limits, &signal).await;
        assert_eq!(result.unwrap(), "\"stopped by the hook\"");
        assert_eq!(interruption, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_goes_on_while_the_store_does_not_say_if_it_is_cancelled() {
        let mut limits = limits(60_000, 0);
        limits.cancel_check = Some(Duration::from_millis(10));
        let signal = signal_for(&limits);
        let body = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok("1".to_owned())
        };
        let (result, interruption) = supervise_with(
            body,
            &limits,
            &signal,
            std::future::pending::<bool>,
            &InvocationId::new(),
        )
        .await;
        assert_eq!(result.unwrap(), "1");
        assert_eq!(interruption, None);
    }

    #[tokio::test]
    async fn result_before_the_deadline_is_untouched() {
        let limits = limits(5_000, 0);
        let signal = signal_for(&limits);
        let (result, interruption) = run(async { Ok("1".to_owned()) }, &limits, &signal).await;
        assert_eq!(result.unwrap(), "1");
        assert_eq!(interruption, None);
        assert!(!signal.is_timed_out());
    }

    #[test]
    fn late_result_past_the_grace_is_discarded() {
        let past = Instant::now() - Duration::from_millis(1);
        let (result, interruption) = settle(
            Ok("\"late\"".into()),
            Some(Duration::from_millis(10)),
            Some(past),
        );
        assert_eq!(error_type(&result), Some(TASK_TIMEOUT_ERROR));
        assert!(matches!(interruption, Some(Interruption::TimedOut(_))));
    }
}
