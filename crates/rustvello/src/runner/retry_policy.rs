//! Whether a failed attempt runs again, after which delay, and with which carry.
//!
//! Two kinds of failure ask for a retry:
//!
//! - an ordinary error retries while `max_retries` allows, when its type is
//!   named in `retry_for_errors` (exact names; empty means every error) and,
//!   for a timeout, when `retry_on_timeout` holds;
//! - a [`Retry`](rustvello_core::error::Retry) returned by the body always
//!   asks for one; its own `max_retries` and `delay` replace the task's for
//!   this decision, and its carry replaces the stored one.

use std::time::Duration;

use rustvello_core::error::{RustvelloError, TaskError, RETRY_BUDGET_EXHAUSTED};
use rustvello_proto::config::TaskConfig;

/// Error type recorded for an attempt that ended with a `Retry` request.
pub(crate) const RETRY_REQUESTED: &str = "Retry";

/// Error type of [`RustvelloError::WorkflowStepMismatch`], also as the Python
/// exception's name.
const STEP_MISMATCH: &str = "WorkflowStepMismatch";

/// Python's exception for a signal that did not arrive in time.
const SIGNAL_TIMEOUT: &str = "SignalTimeout";

/// A retry the runner will schedule.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PlannedRetry {
    /// Wait before the next attempt.
    pub delay: Duration,
    /// `Some(carry)` replaces the stored carry (`Some(None)` clears it);
    /// `None` leaves it as it is.
    pub carry: Option<Option<String>>,
}

/// The outcome of one failed attempt.
#[derive(Debug, Clone)]
pub(crate) struct RetryDecision {
    /// How the failure is reported, and the error stored when not retried.
    pub error: TaskError,
    /// The retry to schedule, or `None` to fail permanently.
    pub retry: Option<PlannedRetry>,
    /// The retry budget compared with the retries already made.
    pub budget: u32,
}

/// Whether an error matches `retry_for`: exact names, compared with the
/// error's type and, for a Python exception, the types it inherits from.
pub(crate) fn matches_retry_for(
    retry_for: &[String],
    error_type: &str,
    error_types: &[String],
) -> bool {
    retry_for.is_empty()
        || retry_for.iter().any(|name| {
            if error_types.is_empty() {
                name == error_type
            } else {
                error_types.iter().any(|candidate| candidate == name)
            }
        })
}

/// The error stored for a run that failed with `err`, and the names it matches in `retry_for`.
pub(crate) fn task_error(err: &RustvelloError) -> (TaskError, &[String]) {
    match err {
        RustvelloError::TaskExecution {
            error_type,
            message,
            traceback,
            error_types,
        } => (
            TaskError {
                error_type: error_type.clone(),
                message: message.clone(),
                traceback: traceback.clone(),
            },
            error_types.as_slice(),
        ),
        RustvelloError::WorkflowStepMismatch { .. } => (
            TaskError {
                error_type: STEP_MISMATCH.to_owned(),
                message: err.to_string(),
                traceback: None,
            },
            &[],
        ),
        _ => (
            TaskError {
                error_type: "TaskExecutionError".to_string(),
                message: err.to_string(),
                traceback: None,
            },
            &[],
        ),
    }
}

/// Decide what happens after a failed attempt.
///
/// `retry_count` is the number of retries already made; `random_unit` is
/// uniform in `[0, 1)` and only feeds the backoff jitter.
pub(crate) fn decide(
    err: &RustvelloError,
    retry_count: u32,
    config: &TaskConfig,
    timed_out: bool,
    random_unit: f64,
) -> RetryDecision {
    if let RustvelloError::Retry(request) = err {
        let budget = request.max_retries.unwrap_or(config.max_retries);
        if retry_count < budget {
            return RetryDecision {
                error: TaskError {
                    error_type: RETRY_REQUESTED.to_owned(),
                    message: "the task asked for a retry".to_owned(),
                    traceback: None,
                },
                retry: Some(PlannedRetry {
                    delay: request
                        .delay
                        .unwrap_or_else(|| config.retry_delay(retry_count, random_unit)),
                    carry: Some(request.carry.clone()),
                }),
                budget,
            };
        }
        let error = request.failure.clone().unwrap_or_else(|| TaskError {
            error_type: RETRY_BUDGET_EXHAUSTED.to_owned(),
            message: format!(
                "retry budget exhausted: the task asked for a retry after {retry_count} \
                 retries and max_retries is {budget}"
            ),
            traceback: None,
        });
        return RetryDecision {
            error,
            retry: None,
            budget,
        };
    }

    let (error, error_types) = task_error(err);
    let budget = config.max_retries;
    // Saved steps and timeouts do not change between attempts, so neither would these.
    let retry = ![STEP_MISMATCH, SIGNAL_TIMEOUT].contains(&error.error_type.as_str())
        && retry_count < budget
        && (!timed_out || config.retry_on_timeout)
        && matches_retry_for(&config.retry_for_errors, &error.error_type, error_types);
    RetryDecision {
        retry: retry.then(|| PlannedRetry {
            delay: config.retry_delay(retry_count, random_unit),
            carry: None,
        }),
        error,
        budget,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_core::error::Retry;

    fn config(max_retries: u32, retry_for: &[&str]) -> TaskConfig {
        let mut config = TaskConfig::default();
        config.max_retries = max_retries;
        config.retry_for_errors = retry_for.iter().map(ToString::to_string).collect();
        config
    }

    fn failure(error_type: &str, error_types: &[&str]) -> RustvelloError {
        RustvelloError::TaskExecution {
            error_type: error_type.to_owned(),
            message: "boom".to_owned(),
            traceback: None,
            error_types: error_types.iter().map(ToString::to_string).collect(),
        }
    }

    #[test]
    fn retry_for_matches_exact_names_only() {
        let config = config(3, &["Error"]);
        let decision = decide(&failure("ValueError", &[]), 0, &config, false, 0.0);
        assert!(decision.retry.is_none(), "substring must not match");
        let decision = decide(&failure("Error", &[]), 0, &config, false, 0.0);
        assert!(decision.retry.is_some());
    }

    #[test]
    fn retry_for_matches_parent_types_of_python_errors() {
        let config = config(3, &["ValueError"]);
        let subclass = failure(
            "ParseError",
            &["ParseError", "ValueError", "Exception", "BaseException"],
        );
        assert!(decide(&subclass, 0, &config, false, 0.0).retry.is_some());
        let lookalike = failure(
            "MyValueErrorish",
            &["MyValueErrorish", "Exception", "BaseException"],
        );
        assert!(decide(&lookalike, 0, &config, false, 0.0).retry.is_none());
    }

    #[test]
    fn empty_retry_for_retries_every_error_within_budget() {
        let config = config(1, &[]);
        let decision = decide(&failure("AnyError", &[]), 0, &config, false, 0.0);
        assert_eq!(decision.retry.unwrap().carry, None);
        let decision = decide(&failure("AnyError", &[]), 1, &config, false, 0.0);
        assert!(decision.retry.is_none());
        assert_eq!(decision.error.error_type, "AnyError");
    }

    #[test]
    fn timeout_respects_retry_on_timeout() {
        let mut config = config(2, &[]);
        config.retry_on_timeout = false;
        assert!(
            decide(&failure("TaskTimeoutError", &[]), 0, &config, true, 0.0)
                .retry
                .is_none()
        );
    }

    #[test]
    fn retry_request_ignores_retry_for_and_uses_its_delay_and_carry() {
        let config = config(2, &["SomethingElse"]);
        let request: RustvelloError = Retry::new()
            .delay(Duration::from_millis(200))
            .carry(serde_json::json!({"page": 2}))
            .into();
        let decision = decide(&request, 0, &config, false, 0.0);
        let retry = decision.retry.expect("a Retry request retries");
        assert_eq!(retry.delay, Duration::from_millis(200));
        assert_eq!(retry.carry, Some(Some(r#"{"page":2}"#.to_owned())));
        assert_eq!(decision.error.error_type, RETRY_REQUESTED);
    }

    #[test]
    fn retry_request_without_carry_clears_it() {
        let decision = decide(&Retry::new().into(), 0, &config(1, &[]), false, 0.0);
        assert_eq!(decision.retry.unwrap().carry, Some(None));
    }

    #[test]
    fn retry_request_without_delay_uses_the_task_backoff() {
        let mut config = config(3, &[]);
        config.retry_delay_ms = 1_000;
        config.retry_jitter = rustvello_proto::config::RetryJitter::None;
        let decision = decide(&Retry::new().into(), 1, &config, false, 0.5);
        assert_eq!(decision.retry.unwrap().delay, Duration::from_millis(2_000));
    }

    #[test]
    fn retry_request_budget_overrides_the_task_budget() {
        let decision = decide(
            &Retry::new().max_retries(5).into(),
            3,
            &config(0, &[]),
            false,
            0.0,
        );
        assert!(decision.retry.is_some());
        assert_eq!(decision.budget, 5);
        let decision = decide(
            &Retry::new().max_retries(1).into(),
            1,
            &config(10, &[]),
            false,
            0.0,
        );
        assert!(decision.retry.is_none());
    }

    #[test]
    fn exhausted_retry_request_fails_with_its_failure_or_a_budget_error() {
        let exhausted = decide(&Retry::new().into(), 0, &config(0, &[]), false, 0.0);
        assert!(exhausted.retry.is_none());
        assert_eq!(exhausted.error.error_type, RETRY_BUDGET_EXHAUSTED);
        assert!(exhausted.error.message.contains("retry budget exhausted"));

        let with_failure: RustvelloError = Retry::new()
            .max_retries(1)
            .failure("QuotaError", "quota used up")
            .into();
        let exhausted = decide(&with_failure, 1, &config(0, &[]), false, 0.0);
        assert_eq!(exhausted.error.error_type, "QuotaError");
        assert_eq!(exhausted.error.message, "quota used up");
    }
}
