use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::{InvocationStatus, StatusMachineError};
use std::fmt;

/// Classification of infrastructure failures.
///
/// Used to distinguish retriable (Connection, Timeout) from non-retriable
/// (Query, DataCorruption) infrastructure errors without string parsing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum InfraErrorKind {
    /// Network or pool connection failure (retriable).
    Connection,
    /// Operation timed out (retriable).
    Timeout,
    /// Query or command failed (not retriable).
    Query,
    /// Stored data is corrupt or unparsable.
    DataCorruption,
    /// Uncategorised infrastructure error.
    Other,
}

impl fmt::Display for InfraErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connection => write!(f, "connection"),
            Self::Timeout => write!(f, "timeout"),
            Self::Query => write!(f, "query"),
            Self::DataCorruption => write!(f, "data_corruption"),
            Self::Other => write!(f, "other"),
        }
    }
}

impl InfraErrorKind {
    /// Returns `true` for errors that are typically transient and worth retrying.
    pub fn is_retriable(self) -> bool {
        matches!(self, Self::Connection | Self::Timeout)
    }
}

/// Root error type — mirrors pynenc's exception hierarchy.
///
/// Each variant maps 1:1 to a pynenc exception class (see 302 §4).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RustvelloError {
    // --- Retry errors (mirror RetryError) ---
    /// The task body asked for a retry (see [`Retry`]).
    #[error("retry requested")]
    Retry(Box<Retry>),

    /// Concurrency control triggered a retry
    #[error("concurrency retry: task {task_id} — {reason}")]
    ConcurrencyRetry { task_id: TaskId, reason: String },

    // --- Serialization (mirror SerializationError) ---
    /// Serialization/deserialization error
    #[error("serialization error: {message}")]
    Serialization { message: String },

    // --- Task errors (mirror TaskError hierarchy) ---
    /// Task definition not found in any registry
    #[error("task not found: {task_id}")]
    TaskNotFound { task_id: TaskId },

    /// Task exists but is not registered in this app instance
    #[error("task not registered: {task_id}")]
    TaskNotRegistered { task_id: TaskId },

    /// Dependency cycle detected in task graph
    #[error("cycle detected: {task_id} — {message}")]
    CycleDetected { task_id: TaskId, message: String },

    /// Runner cannot execute this task type
    #[error("runner not executable: {task_id} — {message}")]
    RunnerNotExecutable { task_id: TaskId, message: String },

    /// Task class/type not found during deserialization
    #[error("task class not found: {task_id}")]
    TaskClassNotFound { task_id: TaskId },

    // --- Invocation errors (mirror InvocationError hierarchy) ---
    /// Invocation not found
    #[error("invocation not found: {invocation_id}")]
    InvocationNotFound { invocation_id: InvocationId },

    /// Invalid status transition attempted
    #[error("invalid status transition: {from_status} -> {to_status}")]
    InvalidStatusTransition {
        invocation_id: InvocationId,
        from_status: InvocationStatus,
        to_status: InvocationStatus,
        allowed_statuses: Vec<InvocationStatus>,
    },

    /// Runner ownership violation during status transition
    #[error("ownership violation: {from_status} -> {to_status}, owner={current_owner}, requester={attempted_owner}")]
    OwnershipViolation {
        invocation_id: InvocationId,
        from_status: InvocationStatus,
        to_status: InvocationStatus,
        current_owner: String,
        attempted_owner: String,
        reason: String,
    },

    /// Status changed between read and write (optimistic locking failure)
    #[error("status race condition on {invocation_id}")]
    StatusRaceCondition {
        invocation_id: InvocationId,
        previous_status: InvocationStatus,
        expected_status: InvocationStatus,
        actual_status: InvocationStatus,
    },

    /// The invocation was cancelled by a user request before it finished.
    #[error("invocation {invocation_id} was cancelled")]
    InvocationCancelled { invocation_id: InvocationId },

    // --- Task execution errors ---
    /// Task function raised an error during execution.
    /// Carries the original exception type name for retry matching.
    #[error("task execution error ({error_type}): {message}")]
    TaskExecution {
        error_type: String,
        message: String,
        traceback: Option<String>,
        /// Every type name the error matches in `retry_for_errors`: for a
        /// Python exception, the `__qualname__` of its class and of each
        /// parent class. Empty means `error_type` alone.
        error_types: Vec<String>,
    },

    // --- Infrastructure errors ---
    /// Unified infrastructure error with structured classification.
    #[error("infrastructure error ({kind}): {message}")]
    Infrastructure {
        kind: InfraErrorKind,
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    // --- Payload errors ---
    /// A value is larger than `PayloadConfig::max_payload_size`. Raised
    /// before anything is written.
    #[error("{what} is {size} bytes, more than the largest payload allowed ({limit} bytes, PayloadConfig::max_payload_size)")]
    PayloadTooLarge {
        /// What the value is, for example `argument "rows" of task app.load`.
        what: String,
        size: u64,
        limit: u64,
    },

    // --- Submission errors ---
    /// A bulk submit failed after some of its tasks were saved: the first
    /// `submitted` ones, in the order given. Submit only the others again.
    #[error("{submitted} of {total} tasks were submitted, in order, before this error: {source}")]
    PartialSubmission {
        submitted: usize,
        total: usize,
        source: Box<RustvelloError>,
    },

    // --- Config errors ---
    /// Configuration error
    #[error("configuration error: {message}")]
    Configuration { message: String },

    // --- Workflow errors ---
    /// A workflow operation was requested outside a runner-managed invocation.
    #[error("workflow context is unavailable outside a running invocation")]
    WorkflowContextUnavailable,

    /// A workflow operation was requested by an invocation with no workflow.
    #[error("invocation {invocation_id} is not a workflow member")]
    WorkflowMembershipRequired { invocation_id: InvocationId },

    /// A root-only workflow operation was requested by an ordinary member.
    #[error("invocation {invocation_id} is not the defining root of workflow {workflow_id}")]
    WorkflowRootRequired {
        invocation_id: InvocationId,
        workflow_id: InvocationId,
    },

    /// The workflow asks for a step other than the one an earlier attempt saved
    /// at the same place. The code changed under a running workflow; retrying
    /// cannot help, so the workflow fails.
    #[error(
        "step {position} of workflow {workflow_id} does not match: saved {saved}, now asked for {asked}"
    )]
    WorkflowStepMismatch {
        workflow_id: InvocationId,
        position: u64,
        saved: String,
        asked: String,
    },

    /// Steps and deterministic values are not available inside a step: they
    /// would be skipped once the step is saved.
    #[error("workflow steps, sleeps, signals, random(), utc_now() and uuid() cannot be used inside step {step:?}")]
    WorkflowStepNested { step: String },

    /// A newer attempt of the workflow is running, so this one cannot save.
    #[error(
        "a newer attempt of workflow {workflow_id} is running; this one can no longer save steps"
    )]
    WorkflowAttemptReplaced { workflow_id: InvocationId },

    /// The workflow waits and this attempt ends here. Not a failure: return it
    /// with `?`. The runner suspends the workflow whatever the body returns.
    #[error("the workflow is suspended by {waiting:?}; this attempt ends here")]
    WorkflowSuspended { waiting: String },

    // --- Internal (no pynenc equivalent — for Rust-only bugs) ---
    /// Generic internal error
    #[error("internal error: {message}")]
    Internal { message: String },

    /// Backend does not support this operation.
    #[error("{backend} backend does not support {method}")]
    NotSupported { backend: String, method: String },
}

impl RustvelloError {
    /// State backend query/storage error (not retriable).
    pub fn state_backend(message: impl Into<String>) -> Self {
        Self::Infrastructure {
            kind: InfraErrorKind::Query,
            message: message.into(),
            source: None,
        }
    }

    /// Broker messaging error (not retriable).
    pub fn broker_err(message: impl Into<String>) -> Self {
        Self::Infrastructure {
            kind: InfraErrorKind::Query,
            message: message.into(),
            source: None,
        }
    }

    /// Runner infrastructure error.
    pub fn runner_err(message: impl Into<String>) -> Self {
        Self::Infrastructure {
            kind: InfraErrorKind::Other,
            message: message.into(),
            source: None,
        }
    }

    /// A stored payload is missing, incomplete or does not match its digest.
    pub fn payload_corrupt(message: impl Into<String>) -> Self {
        Self::Infrastructure {
            kind: InfraErrorKind::DataCorruption,
            message: message.into(),
            source: None,
        }
    }

    /// No answer in time (retriable).
    pub fn timeout_err(message: impl Into<String>) -> Self {
        Self::Infrastructure {
            kind: InfraErrorKind::Timeout,
            message: message.into(),
            source: None,
        }
    }

    /// Connection failure (retriable).
    pub fn connection_err(message: impl Into<String>) -> Self {
        Self::Infrastructure {
            kind: InfraErrorKind::Connection,
            message: message.into(),
            source: None,
        }
    }
}

/// Convenience type alias for Results in Rustvello.
pub type RustvelloResult<T> = Result<T, RustvelloError>;

/// Convert a mutex lock-poison error into [`RustvelloError::Internal`].
///
/// Use this in backend implementations to avoid duplicating lock-error
/// conversion logic.
pub fn lock_err(e: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Internal {
        message: format!("lock poisoned: {}", e),
    }
}

/// Error type stored when a [`Retry`] finds its retry budget used up and
/// names no failure of its own.
pub const RETRY_BUDGET_EXHAUSTED: &str = "RetryBudgetExhausted";

/// A retry requested by the task body.
///
/// Return it as an error (`Err(Retry::new().delay(..).into())`) to ask for
/// another attempt, whatever `retry_for_errors` says. The arguments of the
/// invocation never change; `carry` hands a JSON value to the next attempt,
/// which reads it with `InvocationContext::retry_carry`.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Retry {
    /// Wait before the next attempt; `None` uses the task's retry backoff.
    pub delay: Option<std::time::Duration>,
    /// Retry budget for this decision, compared with the retries already
    /// made; `None` uses the task's `max_retries`.
    pub max_retries: Option<u32>,
    /// JSON text for the next attempt. Each `Retry` replaces the stored
    /// carry; `None` clears it.
    pub carry: Option<String>,
    /// Error stored when the budget is used up; `None` stores a
    /// [`RETRY_BUDGET_EXHAUSTED`] error.
    pub failure: Option<TaskError>,
}

impl Retry {
    /// A retry with the task's backoff and budget and no carry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Wait `delay` before the next attempt instead of the computed backoff.
    #[must_use]
    pub fn delay(mut self, delay: std::time::Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    /// Use `max_retries` as the retry budget for this decision.
    #[must_use]
    pub fn max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = Some(max_retries);
        self
    }

    /// Hand `carry` to the next attempt.
    #[must_use]
    pub fn carry(mut self, carry: serde_json::Value) -> Self {
        self.carry = Some(carry.to_string());
        self
    }

    /// Fail with this error when the retry budget is used up.
    #[must_use]
    pub fn failure(mut self, error_type: impl Into<String>, message: impl Into<String>) -> Self {
        self.failure = Some(TaskError {
            error_type: error_type.into(),
            message: message.into(),
            traceback: None,
        });
        self
    }
}

impl From<Retry> for RustvelloError {
    fn from(retry: Retry) -> Self {
        Self::Retry(Box::new(retry))
    }
}

/// Build the error of a failed attempt from a language worker's report.
///
/// The report is the JSON a Python worker sends for an exception:
/// `{"error_type", "message", "traceback", "error_types": [..], "retry": null |
/// {"delay": seconds | null, "max_retries": n | null, "carry": "<json>" | null,
/// "failure": null | {"error_type", "message", "traceback"}}}`. Missing fields
/// fall back to a generic `TaskExecutionError`.
pub fn task_error_from_report(report: &serde_json::Value) -> RustvelloError {
    let text = |value: &serde_json::Value, key: &str| {
        value
            .get(key)
            .and_then(serde_json::Value::as_str)
            .map(ToOwned::to_owned)
    };
    if let Some(retry) = report.get("retry").filter(|retry| retry.is_object()) {
        let failure = retry
            .get("failure")
            .filter(|failure| failure.is_object())
            .map(|failure| TaskError {
                error_type: text(failure, "error_type")
                    .unwrap_or_else(|| "TaskExecutionError".to_owned()),
                message: text(failure, "message").unwrap_or_default(),
                traceback: text(failure, "traceback"),
            });
        return Retry {
            delay: retry
                .get("delay")
                .and_then(serde_json::Value::as_f64)
                .and_then(|secs| std::time::Duration::try_from_secs_f64(secs).ok()),
            max_retries: retry
                .get("max_retries")
                .and_then(serde_json::Value::as_u64)
                .map(|n| u32::try_from(n).unwrap_or(u32::MAX)),
            carry: text(retry, "carry"),
            failure,
        }
        .into();
    }
    RustvelloError::TaskExecution {
        error_type: text(report, "error_type").unwrap_or_else(|| "TaskExecutionError".to_owned()),
        message: text(report, "message").unwrap_or_default(),
        traceback: text(report, "traceback"),
        error_types: report
            .get("error_types")
            .and_then(serde_json::Value::as_array)
            .map(|names| {
                names
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .map(ToOwned::to_owned)
                    .collect()
            })
            .unwrap_or_default(),
    }
}

/// Error information stored with a failed invocation.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TaskError {
    pub error_type: String,
    pub message: String,
    pub traceback: Option<String>,
}

impl TaskError {
    /// The same error with `message` and `traceback` each cut to at most
    /// `max_bytes` (on a character boundary), the cut marked with how much
    /// was left out. Errors are diagnostics, not data: the runner bounds them
    /// by `PayloadConfig::inline_threshold` before storing, so a huge
    /// exception text can never make a record too large.
    #[must_use]
    pub fn bounded(mut self, max_bytes: usize) -> Self {
        self.message = bound_text(self.message, max_bytes);
        self.traceback = self.traceback.map(|t| bound_text(t, max_bytes));
        self
    }
}

fn bound_text(text: String, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}… ({} bytes cut)", &text[..end], text.len() - end)
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.error_type, self.message)
    }
}

/// Convert a [`StatusMachineError`] into a [`RustvelloError`].
///
/// `fallback_from_status` is used when the transition error's `from` field
/// is `None` (i.e. the current status was not captured in the error itself).
pub fn status_machine_error_to_rustvello(
    e: StatusMachineError,
    invocation_id: &InvocationId,
    fallback_from_status: InvocationStatus,
) -> RustvelloError {
    match e {
        StatusMachineError::Transition(t) => RustvelloError::InvalidStatusTransition {
            invocation_id: invocation_id.clone(),
            from_status: t.from.unwrap_or(fallback_from_status),
            to_status: t.to,
            allowed_statuses: t.allowed,
        },
        StatusMachineError::Ownership(o) => RustvelloError::OwnershipViolation {
            invocation_id: invocation_id.clone(),
            from_status: o.from_status,
            to_status: o.to_status,
            current_owner: o.current_owner.unwrap_or_default(),
            attempted_owner: o.attempted_owner.unwrap_or_default(),
            reason: o.reason,
        },
        _ => RustvelloError::Internal {
            message: format!("unexpected status machine error: {e}"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_task_error_cuts_on_char_boundaries() {
        let e = TaskError {
            error_type: "E".into(),
            message: "日本語".into(),
            traceback: Some("tb".into()),
        }
        .bounded(4);
        assert_eq!(e.message, "日… (6 bytes cut)");
        assert_eq!(e.traceback.as_deref(), Some("tb"));
    }

    #[test]
    fn error_display_messages() {
        let e = RustvelloError::InvalidStatusTransition {
            invocation_id: InvocationId::from_string("inv-1"),
            from_status: InvocationStatus::Registered,
            to_status: InvocationStatus::Running,
            allowed_statuses: vec![InvocationStatus::Pending],
        };
        assert!(e.to_string().contains("REGISTERED"));
        assert!(e.to_string().contains("RUNNING"));

        let e = RustvelloError::InvocationNotFound {
            invocation_id: InvocationId::from_string("inv-1"),
        };
        assert!(e.to_string().contains("inv-1"));

        let e = RustvelloError::TaskNotRegistered {
            task_id: TaskId::new("mod", "func"),
        };
        assert!(e.to_string().contains("mod.func"));

        let e = RustvelloError::Serialization {
            message: "bad json".to_string(),
        };
        assert!(e.to_string().contains("bad json"));

        let e = RustvelloError::state_backend("disk full".to_string());
        assert!(e.to_string().contains("disk full"));

        let e = RustvelloError::Configuration {
            message: "bad config".to_string(),
        };
        assert!(e.to_string().contains("bad config"));

        let e = RustvelloError::broker_err("queue full".to_string());
        assert!(e.to_string().contains("queue full"));

        let e = RustvelloError::runner_err("timeout waiting for invocation inv-2".to_string());
        assert!(e.to_string().contains("inv-2"));

        let e = RustvelloError::Internal {
            message: "unexpected".to_string(),
        };
        assert!(e.to_string().contains("unexpected"));
    }

    #[test]
    fn task_error_display() {
        let te = TaskError {
            error_type: "ValueError".to_string(),
            message: "negative number".to_string(),
            traceback: Some("line 1".to_string()),
        };
        assert_eq!(te.to_string(), "ValueError: negative number");
    }

    #[test]
    fn task_error_serde() {
        let te = TaskError {
            error_type: "RuntimeError".to_string(),
            message: "oops".to_string(),
            traceback: None,
        };
        let json = serde_json::to_string(&te).unwrap();
        let back: TaskError = serde_json::from_str(&json).unwrap();
        assert_eq!(back.error_type, "RuntimeError");
        assert_eq!(back.message, "oops");
        assert!(back.traceback.is_none());
    }

    #[test]
    fn ownership_violation_display() {
        let e = RustvelloError::OwnershipViolation {
            invocation_id: InvocationId::from_string("inv-1"),
            from_status: InvocationStatus::Running,
            to_status: InvocationStatus::Success,
            current_owner: "runner-a".to_string(),
            attempted_owner: "runner-b".to_string(),
            reason: "status requires ownership".to_string(),
        };
        let s = e.to_string();
        assert!(s.contains("runner-a"));
        assert!(s.contains("runner-b"));
    }

    #[test]
    fn retry_builder_converts_into_error() {
        let e: RustvelloError = Retry::new()
            .delay(std::time::Duration::from_millis(200))
            .max_retries(5)
            .carry(serde_json::json!({"page": 2}))
            .failure("QuotaError", "quota used up")
            .into();
        assert!(e.to_string().contains("retry"));
        let RustvelloError::Retry(retry) = e else {
            panic!("expected Retry");
        };
        assert_eq!(retry.delay, Some(std::time::Duration::from_millis(200)));
        assert_eq!(retry.max_retries, Some(5));
        assert_eq!(retry.carry.as_deref(), Some(r#"{"page":2}"#));
        assert_eq!(retry.failure.unwrap().error_type, "QuotaError");
    }

    #[test]
    fn report_without_retry_is_a_task_execution_error() {
        let report = serde_json::json!({
            "error_type": "MyError",
            "message": "boom",
            "traceback": "tb",
            "error_types": ["MyError", "ValueError", "Exception", "BaseException"],
            "retry": null,
        });
        match task_error_from_report(&report) {
            RustvelloError::TaskExecution {
                error_type,
                message,
                traceback,
                error_types,
            } => {
                assert_eq!(error_type, "MyError");
                assert_eq!(message, "boom");
                assert_eq!(traceback.as_deref(), Some("tb"));
                assert_eq!(error_types[1], "ValueError");
            }
            other => panic!("expected TaskExecution, got {other:?}"),
        }
    }

    #[test]
    fn report_with_retry_is_a_retry_request() {
        let report = serde_json::json!({
            "error_type": "Retry",
            "message": "",
            "retry": {
                "delay": 0.25,
                "max_retries": 7,
                "carry": "{\"cursor\":3}",
                "failure": {"error_type": "QuotaError", "message": "no quota", "traceback": null},
            },
        });
        let RustvelloError::Retry(retry) = task_error_from_report(&report) else {
            panic!("expected Retry");
        };
        assert_eq!(retry.delay, Some(std::time::Duration::from_millis(250)));
        assert_eq!(retry.max_retries, Some(7));
        assert_eq!(retry.carry.as_deref(), Some(r#"{"cursor":3}"#));
        assert_eq!(retry.failure.unwrap().error_type, "QuotaError");

        let bare = serde_json::json!({"retry": {"delay": null, "max_retries": null, "carry": null, "failure": null}});
        let RustvelloError::Retry(retry) = task_error_from_report(&bare) else {
            panic!("expected Retry");
        };
        assert!(retry.delay.is_none() && retry.max_retries.is_none());
        assert!(retry.carry.is_none() && retry.failure.is_none());
    }

    #[test]
    fn concurrency_retry_display() {
        let e = RustvelloError::ConcurrencyRetry {
            task_id: TaskId::new("mod", "my_task"),
            reason: "task-level lock held".to_string(),
        };
        let s = e.to_string();
        assert!(s.contains("mod.my_task"));
        assert!(s.contains("task-level lock held"));
    }

    #[test]
    fn lock_err_converts_to_internal() {
        let e = lock_err("PoisonError { .. }");
        match e {
            RustvelloError::Internal { message } => assert!(message.contains("lock poisoned")),
            other => panic!("expected Internal, got {other:?}"),
        }
    }

    #[test]
    fn status_race_condition_display() {
        let e = RustvelloError::StatusRaceCondition {
            invocation_id: InvocationId::from_string("inv-1"),
            previous_status: InvocationStatus::Pending,
            expected_status: InvocationStatus::Running,
            actual_status: InvocationStatus::Failed,
        };
        let s = e.to_string();
        assert!(s.contains("inv-1"));
    }

    #[test]
    fn runner_error_display() {
        let e = RustvelloError::runner_err("process exited with code 1".to_string());
        assert!(e.to_string().contains("process exited"));
    }

    #[test]
    fn task_error_variants_display() {
        let tid = TaskId::new("mymod", "myfunc");

        let e = RustvelloError::TaskNotFound {
            task_id: tid.clone(),
        };
        assert!(e.to_string().contains("mymod.myfunc"));

        let e = RustvelloError::CycleDetected {
            task_id: tid.clone(),
            message: "A -> B -> A".to_string(),
        };
        assert!(e.to_string().contains("cycle"));

        let e = RustvelloError::TaskClassNotFound {
            task_id: tid.clone(),
        };
        assert!(e.to_string().contains("class not found"));
    }
}
