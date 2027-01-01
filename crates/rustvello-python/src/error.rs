use pyo3::create_exception;
use pyo3::prelude::*;
use rustvello_core::error::RustvelloError as CoreError;

// ─── Exception hierarchy ────────────────────────────────────────────
//
// Mirrors pynenc's exception tree (see 302 §4).
// The first argument to create_exception! is the Python module name.

// Base
create_exception!(rustvello, RustvelloError, pyo3::exceptions::PyException);

// Retry
create_exception!(rustvello, RetryError, RustvelloError);
create_exception!(rustvello, ConcurrencyRetryError, RetryError);

// Serialization
create_exception!(rustvello, SerializationError, RustvelloError);
// A value is larger than the configured `max_payload_size`.
create_exception!(rustvello, PayloadTooLargeError, RustvelloError);

// Task hierarchy
create_exception!(rustvello, TaskError, RustvelloError);
create_exception!(rustvello, TaskNotFoundError, TaskError);
create_exception!(rustvello, TaskNotRegisteredError, TaskError);
create_exception!(rustvello, CycleDetectedError, TaskError);
create_exception!(rustvello, RunnerNotExecutableError, TaskError);
create_exception!(rustvello, TaskClassNotFoundError, TaskError);
// Raised inside a task body when its execution deadline passes.
create_exception!(rustvello, TaskTimeoutError, TaskError);

// Invocation hierarchy
create_exception!(rustvello, InvocationError, RustvelloError);
create_exception!(rustvello, InvocationNotFoundError, InvocationError);
create_exception!(rustvello, InvocationCancelledError, InvocationError);

// Workflow. The name is also the error type that is never retried.
create_exception!(rustvello, WorkflowStepMismatch, RustvelloError);
// Not an `Exception`: `except Exception` in a workflow body must not catch it.
create_exception!(
    rustvello,
    WorkflowSuspended,
    pyo3::exceptions::PyBaseException,
    "Leaves the workflow body while it sleeps or waits for a signal. Do not catch it: \
     the body runs again from the top when the wait is over."
);

// Status hierarchy (under Invocation)
create_exception!(rustvello, InvocationStatusError, InvocationError);
create_exception!(rustvello, StatusTransitionError, InvocationStatusError);
create_exception!(rustvello, StatusOwnershipError, InvocationStatusError);
create_exception!(rustvello, StatusRaceConditionError, InvocationStatusError);

// Infrastructure
create_exception!(rustvello, StateBackendError, RustvelloError);
create_exception!(rustvello, BrokerError, RustvelloError);
create_exception!(rustvello, RunnerError, RustvelloError);
create_exception!(rustvello, ConfigurationError, RustvelloError);

// Internal
create_exception!(rustvello, InternalError, RustvelloError);

// ─── Error conversion ───────────────────────────────────────────────

/// Convert a [`CoreError`] to the matching typed Python exception.
///
/// Uses [`Python::attach`] internally so callers can pass this as
/// `.map_err(to_py_err)` without threading a `Python<'_>` token.
pub fn to_py_err(e: CoreError) -> PyErr {
    Python::attach(|py| to_py_err_impl(py, e))
}

fn to_py_err_impl(py: Python<'_>, e: CoreError) -> PyErr {
    if let CoreError::PayloadTooLarge { what, size, limit } = &e {
        let err = PayloadTooLargeError::new_err(e.to_string());
        {
            let val = err.value(py);
            let _ = val.setattr("what", what.as_str());
            let _ = val.setattr("size", *size);
            let _ = val.setattr("limit", *limit);
        }
        return err;
    }
    match e {
        // ── Retry ───────────────────────────────────────────────
        CoreError::Retry(request) => {
            let err = RetryError::new_err("retry requested");
            {
                let val = err.value(py);
                let _ = val.setattr("delay", request.delay.map(|d| d.as_secs_f64()));
                let _ = val.setattr("max_retries", request.max_retries);
                let _ = val.setattr("carry", request.carry.as_deref());
            }
            err
        }
        CoreError::ConcurrencyRetry { task_id, reason } => {
            let err =
                ConcurrencyRetryError::new_err(format!("concurrency retry: {task_id} — {reason}"));
            {
                let val = err.value(py);
                let _ = val.setattr("task_id", task_id.to_string());
                let _ = val.setattr("reason", &*reason);
            }
            err
        }

        // ── Serialization ───────────────────────────────────────
        CoreError::Serialization { message } => SerializationError::new_err(message),

        // ── Task ────────────────────────────────────────────────
        CoreError::TaskNotFound { task_id } => {
            let err = TaskNotFoundError::new_err(format!("task not found: {task_id}"));
            let _ = err.value(py).setattr("task_id", task_id.to_string());
            err
        }
        CoreError::TaskNotRegistered { task_id } => {
            let err = TaskNotRegisteredError::new_err(format!("task not registered: {task_id}"));
            let _ = err.value(py).setattr("task_id", task_id.to_string());
            err
        }
        CoreError::CycleDetected { task_id, message } => {
            let err = CycleDetectedError::new_err(format!("cycle detected: {task_id} — {message}"));
            {
                let val = err.value(py);
                let _ = val.setattr("task_id", task_id.to_string());
                let _ = val.setattr("message", &*message);
            }
            err
        }
        CoreError::RunnerNotExecutable { task_id, message } => {
            let err = RunnerNotExecutableError::new_err(format!(
                "runner not executable: {task_id} — {message}"
            ));
            {
                let val = err.value(py);
                let _ = val.setattr("task_id", task_id.to_string());
                let _ = val.setattr("message", &*message);
            }
            err
        }
        CoreError::TaskClassNotFound { task_id } => {
            let err = TaskClassNotFoundError::new_err(format!("task class not found: {task_id}"));
            let _ = err.value(py).setattr("task_id", task_id.to_string());
            err
        }

        // ── Invocation ──────────────────────────────────────────
        CoreError::InvocationNotFound { invocation_id } => {
            let err =
                InvocationNotFoundError::new_err(format!("invocation not found: {invocation_id}"));
            let _ = err
                .value(py)
                .setattr("invocation_id", invocation_id.to_string());
            err
        }

        CoreError::InvocationCancelled { invocation_id } => {
            let err = InvocationCancelledError::new_err(format!(
                "invocation {invocation_id} was cancelled"
            ));
            let _ = err
                .value(py)
                .setattr("invocation_id", invocation_id.to_string());
            err
        }

        // ── Status ──────────────────────────────────────────────
        CoreError::InvalidStatusTransition {
            invocation_id,
            from_status,
            to_status,
            allowed_statuses,
        } => {
            let err = StatusTransitionError::new_err(format!(
                "invalid status transition: {from_status} → {to_status}"
            ));
            {
                let val = err.value(py);
                let _ = val.setattr("invocation_id", invocation_id.to_string());
                let _ = val.setattr("from_status", from_status.to_string());
                let _ = val.setattr("to_status", to_status.to_string());
                let _ = val.setattr(
                    "allowed_statuses",
                    allowed_statuses
                        .iter()
                        .map(std::string::ToString::to_string)
                        .collect::<Vec<_>>(),
                );
            }
            err
        }
        CoreError::OwnershipViolation {
            invocation_id,
            from_status,
            to_status,
            current_owner,
            attempted_owner,
            reason,
        } => {
            let err = StatusOwnershipError::new_err(format!(
                "ownership violation: {from_status} → {to_status}, \
                 owner={current_owner}, requester={attempted_owner}"
            ));
            {
                let val = err.value(py);
                let _ = val.setattr("invocation_id", invocation_id.to_string());
                let _ = val.setattr("from_status", from_status.to_string());
                let _ = val.setattr("to_status", to_status.to_string());
                let _ = val.setattr("current_owner", &*current_owner);
                let _ = val.setattr("attempted_owner", &*attempted_owner);
                let _ = val.setattr("reason", &*reason);
            }
            err
        }
        CoreError::StatusRaceCondition {
            invocation_id,
            previous_status,
            expected_status,
            actual_status,
        } => {
            let err = StatusRaceConditionError::new_err(format!(
                "status race condition on {invocation_id}"
            ));
            {
                let val = err.value(py);
                let _ = val.setattr("invocation_id", invocation_id.to_string());
                let _ = val.setattr("previous_status", previous_status.to_string());
                let _ = val.setattr("expected_status", expected_status.to_string());
                let _ = val.setattr("actual_status", actual_status.to_string());
            }
            err
        }

        // ── Infrastructure ──────────────────────────────────────
        CoreError::TaskExecution {
            error_type,
            message,
            traceback,
            ..
        } => {
            let err = RunnerError::new_err(format!("{error_type}: {message}"));
            {
                let val = err.value(py);
                let _ = val.setattr("error_type", &*error_type);
                let _ = val.setattr("message", &*message);
                let _ = val.setattr("traceback", traceback.as_deref());
            }
            err
        }
        CoreError::Infrastructure { kind, message, .. } => {
            use rustvello_core::error::InfraErrorKind;
            match kind {
                InfraErrorKind::Other => RunnerError::new_err(message),
                _ => StateBackendError::new_err(message),
            }
        }

        // ── Submission ──────────────────────────────────────────
        CoreError::PartialSubmission {
            submitted,
            total,
            source,
        } => {
            let err = RustvelloError::new_err(format!(
                "{submitted} of {total} tasks were submitted, in order, before this error: {source}"
            ));
            let _ = err.value(py).setattr("submitted", submitted);
            let _ = err.value(py).setattr("total", total);
            err.set_cause(py, Some(to_py_err(*source)));
            err
        }

        // ── Workflow ────────────────────────────────────────────
        CoreError::WorkflowStepMismatch {
            position,
            ref saved,
            ref asked,
            ..
        } => {
            let err = WorkflowStepMismatch::new_err(e.to_string());
            let _ = err.value(py).setattr("position", position);
            let _ = err.value(py).setattr("saved", saved);
            let _ = err.value(py).setattr("asked", asked);
            err
        }
        CoreError::WorkflowSuspended { ref waiting } => {
            let err = WorkflowSuspended::new_err(e.to_string());
            let _ = err.value(py).setattr("waiting", waiting);
            err
        }

        // ── Config ──────────────────────────────────────────────
        CoreError::Configuration { message } => ConfigurationError::new_err(message),

        // ── Internal ────────────────────────────────────────────
        CoreError::Internal { message } => InternalError::new_err(message),

        // Non-exhaustive catch-all for future variants
        _ => RustvelloError::new_err(e.to_string()),
    }
}

/// Register all exception classes in the given Python module.
pub fn register_exceptions(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    // Base
    m.add("RustvelloError", py.get_type::<RustvelloError>())?;

    // Retry
    m.add("RetryError", py.get_type::<RetryError>())?;
    m.add(
        "ConcurrencyRetryError",
        py.get_type::<ConcurrencyRetryError>(),
    )?;

    // Serialization
    m.add("SerializationError", py.get_type::<SerializationError>())?;
    m.add(
        "PayloadTooLargeError",
        py.get_type::<PayloadTooLargeError>(),
    )?;

    // Task
    m.add("TaskError", py.get_type::<TaskError>())?;
    m.add("TaskNotFoundError", py.get_type::<TaskNotFoundError>())?;
    m.add(
        "TaskNotRegisteredError",
        py.get_type::<TaskNotRegisteredError>(),
    )?;
    m.add("CycleDetectedError", py.get_type::<CycleDetectedError>())?;
    m.add(
        "RunnerNotExecutableError",
        py.get_type::<RunnerNotExecutableError>(),
    )?;
    m.add(
        "TaskClassNotFoundError",
        py.get_type::<TaskClassNotFoundError>(),
    )?;
    m.add("TaskTimeoutError", py.get_type::<TaskTimeoutError>())?;

    // Invocation
    m.add("InvocationError", py.get_type::<InvocationError>())?;
    m.add(
        "InvocationNotFoundError",
        py.get_type::<InvocationNotFoundError>(),
    )?;
    m.add(
        "InvocationCancelledError",
        py.get_type::<InvocationCancelledError>(),
    )?;

    // Workflow
    m.add(
        "WorkflowStepMismatch",
        py.get_type::<WorkflowStepMismatch>(),
    )?;
    m.add("WorkflowSuspended", py.get_type::<WorkflowSuspended>())?;

    // Status
    m.add(
        "InvocationStatusError",
        py.get_type::<InvocationStatusError>(),
    )?;
    m.add(
        "StatusTransitionError",
        py.get_type::<StatusTransitionError>(),
    )?;
    m.add(
        "StatusOwnershipError",
        py.get_type::<StatusOwnershipError>(),
    )?;
    m.add(
        "StatusRaceConditionError",
        py.get_type::<StatusRaceConditionError>(),
    )?;

    // Infrastructure
    m.add("StateBackendError", py.get_type::<StateBackendError>())?;
    m.add("BrokerError", py.get_type::<BrokerError>())?;
    m.add("RunnerError", py.get_type::<RunnerError>())?;
    m.add("ConfigurationError", py.get_type::<ConfigurationError>())?;

    // Internal
    m.add("InternalError", py.get_type::<InternalError>())?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::Python;
    use rustvello_proto::identifiers::InvocationId;
    use rustvello_proto::status::InvocationStatus;

    // ── Type mapping ────────────────────────────────────────────────

    #[test]
    fn retry_maps_to_retry_error() {
        Python::attach(|py| {
            let err = to_py_err(rustvello_core::error::Retry::new().max_retries(2).into());
            assert!(err.is_instance_of::<RetryError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
        });
    }

    #[test]
    fn concurrency_retry_maps_to_concurrency_retry_error() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::ConcurrencyRetry {
                task_id: "mod.task".parse().unwrap(),
                reason: "locked".into(),
            });
            assert!(err.is_instance_of::<ConcurrencyRetryError>(py));
            assert!(err.is_instance_of::<RetryError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
        });
    }

    #[test]
    fn serialization_maps_to_serialization_error() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::Serialization {
                message: "bad json".into(),
            });
            assert!(err.is_instance_of::<SerializationError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
        });
    }

    #[test]
    fn payload_too_large_maps_to_payload_too_large_error() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::PayloadTooLarge {
                what: "argument \"rows\" of task app.load".into(),
                size: 20,
                limit: 10,
            });
            assert!(err.is_instance_of::<PayloadTooLargeError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
            let val = err.value(py);
            let limit: u64 = val.getattr("limit").unwrap().extract().unwrap();
            assert_eq!(limit, 10);
            assert!(err.to_string().contains("max_payload_size"));
        });
    }

    #[test]
    fn task_not_found_maps_to_task_not_found_error() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::TaskNotFound {
                task_id: "mod.func".parse().unwrap(),
            });
            assert!(err.is_instance_of::<TaskNotFoundError>(py));
            assert!(err.is_instance_of::<TaskError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
        });
    }

    #[test]
    fn task_not_registered_maps_to_task_not_registered_error() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::TaskNotRegistered {
                task_id: "mod.my_task".parse().unwrap(),
            });
            assert!(err.is_instance_of::<TaskNotRegisteredError>(py));
            assert!(err.is_instance_of::<TaskError>(py));
        });
    }

    #[test]
    fn invocation_not_found_maps_to_invocation_not_found_error() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::InvocationNotFound {
                invocation_id: InvocationId::from_string("abc-123"),
            });
            assert!(err.is_instance_of::<InvocationNotFoundError>(py));
            assert!(err.is_instance_of::<InvocationError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
        });
    }

    #[test]
    fn status_transition_maps_to_status_transition_error() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::InvalidStatusTransition {
                invocation_id: InvocationId::from_string("inv-1"),
                from_status: InvocationStatus::Registered,
                to_status: InvocationStatus::Running,
                allowed_statuses: vec![InvocationStatus::Pending],
            });
            assert!(err.is_instance_of::<StatusTransitionError>(py));
            assert!(err.is_instance_of::<InvocationStatusError>(py));
            assert!(err.is_instance_of::<InvocationError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
        });
    }

    #[test]
    fn ownership_violation_maps_to_status_ownership_error() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::OwnershipViolation {
                invocation_id: InvocationId::from_string("inv-2"),
                from_status: InvocationStatus::Pending,
                to_status: InvocationStatus::Running,
                current_owner: "runner-a".into(),
                attempted_owner: "runner-b".into(),
                reason: "already owned".into(),
            });
            assert!(err.is_instance_of::<StatusOwnershipError>(py));
            assert!(err.is_instance_of::<InvocationStatusError>(py));
        });
    }

    #[test]
    fn race_condition_maps_to_status_race_condition_error() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::StatusRaceCondition {
                invocation_id: InvocationId::from_string("inv-3"),
                previous_status: InvocationStatus::Registered,
                expected_status: InvocationStatus::Pending,
                actual_status: InvocationStatus::Running,
            });
            assert!(err.is_instance_of::<StatusRaceConditionError>(py));
            assert!(err.is_instance_of::<InvocationStatusError>(py));
        });
    }

    #[test]
    fn state_backend_maps_to_state_backend_error() {
        Python::attach(|py| {
            use rustvello_core::error::InfraErrorKind;
            let err = to_py_err(CoreError::Infrastructure {
                kind: InfraErrorKind::Query,
                message: "disk full".into(),
                source: None,
            });
            assert!(err.is_instance_of::<StateBackendError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
        });
    }

    #[test]
    fn a_lost_connection_maps_to_state_backend_error() {
        Python::attach(|py| {
            use rustvello_core::error::InfraErrorKind;
            let err = to_py_err(CoreError::Infrastructure {
                kind: InfraErrorKind::Connection,
                message: "connection refused".into(),
                source: None,
            });
            // Connection errors map to StateBackendError (non-Other kind)
            assert!(err.is_instance_of::<StateBackendError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
        });
    }

    #[test]
    fn runner_maps_to_runner_error() {
        Python::attach(|py| {
            use rustvello_core::error::InfraErrorKind;
            let err = to_py_err(CoreError::Infrastructure {
                kind: InfraErrorKind::Other,
                message: "task failed".into(),
                source: None,
            });
            assert!(err.is_instance_of::<RunnerError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
        });
    }

    #[test]
    fn configuration_maps_to_configuration_error() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::Configuration {
                message: "missing field".into(),
            });
            assert!(err.is_instance_of::<ConfigurationError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
        });
    }

    #[test]
    fn internal_maps_to_internal_error() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::Internal {
                message: "lock contention".into(),
            });
            assert!(err.is_instance_of::<InternalError>(py));
            assert!(err.is_instance_of::<RustvelloError>(py));
        });
    }

    #[test]
    fn suspended_is_not_an_exception_and_converts_both_ways() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::WorkflowSuspended {
                waiting: "trial".into(),
            });
            assert!(err.is_instance_of::<WorkflowSuspended>(py));
            assert!(!err.is_instance_of::<pyo3::exceptions::PyException>(py));
            let back = crate::utils::task_error_from_py(py, &err);
            assert!(matches!(back, CoreError::WorkflowSuspended { waiting } if waiting == "trial"));
        });
    }

    // ── Structured attributes ───────────────────────────────────────

    #[test]
    fn status_transition_carries_structured_attrs() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::InvalidStatusTransition {
                invocation_id: InvocationId::from_string("inv-1"),
                from_status: InvocationStatus::Registered,
                to_status: InvocationStatus::Running,
                allowed_statuses: vec![InvocationStatus::Pending],
            });
            let val = err.value(py);
            let inv_id: String = val.getattr("invocation_id").unwrap().extract().unwrap();
            assert_eq!(inv_id, "inv-1");
            let from: String = val.getattr("from_status").unwrap().extract().unwrap();
            assert!(from.contains("REGISTERED"));
            let to: String = val.getattr("to_status").unwrap().extract().unwrap();
            assert!(to.contains("RUNNING"));
            let allowed: Vec<String> = val.getattr("allowed_statuses").unwrap().extract().unwrap();
            assert_eq!(allowed.len(), 1);
            assert!(allowed[0].contains("PENDING"));
        });
    }

    #[test]
    fn ownership_violation_carries_structured_attrs() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::OwnershipViolation {
                invocation_id: InvocationId::from_string("inv-2"),
                from_status: InvocationStatus::Pending,
                to_status: InvocationStatus::Running,
                current_owner: "runner-a".into(),
                attempted_owner: "runner-b".into(),
                reason: "already owned".into(),
            });
            let val = err.value(py);
            let owner: String = val.getattr("current_owner").unwrap().extract().unwrap();
            assert_eq!(owner, "runner-a");
            let requester: String = val.getattr("attempted_owner").unwrap().extract().unwrap();
            assert_eq!(requester, "runner-b");
            let reason: String = val.getattr("reason").unwrap().extract().unwrap();
            assert_eq!(reason, "already owned");
        });
    }

    #[test]
    fn race_condition_carries_structured_attrs() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::StatusRaceCondition {
                invocation_id: InvocationId::from_string("inv-3"),
                previous_status: InvocationStatus::Registered,
                expected_status: InvocationStatus::Pending,
                actual_status: InvocationStatus::Running,
            });
            let val = err.value(py);
            let prev: String = val.getattr("previous_status").unwrap().extract().unwrap();
            assert!(prev.contains("REGISTERED"));
            let actual: String = val.getattr("actual_status").unwrap().extract().unwrap();
            assert!(actual.contains("RUNNING"));
        });
    }

    #[test]
    fn concurrency_retry_carries_structured_attrs() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::ConcurrencyRetry {
                task_id: "mod.task".parse().unwrap(),
                reason: "locked".into(),
            });
            let val = err.value(py);
            let tid: String = val.getattr("task_id").unwrap().extract().unwrap();
            // TaskId is language-qualified, like every task key Python sees
            assert_eq!(tid, "rust::mod.task");
            let reason: String = val.getattr("reason").unwrap().extract().unwrap();
            assert_eq!(reason, "locked");
        });
    }

    #[test]
    fn invocation_not_found_carries_invocation_id() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::InvocationNotFound {
                invocation_id: InvocationId::from_string("abc-123"),
            });
            let val = err.value(py);
            let inv_id: String = val.getattr("invocation_id").unwrap().extract().unwrap();
            assert_eq!(inv_id, "abc-123");
        });
    }

    #[test]
    fn task_not_found_carries_task_id() {
        Python::attach(|py| {
            let err = to_py_err(CoreError::TaskNotFound {
                task_id: "mod.func".parse().unwrap(),
            });
            let val = err.value(py);
            let tid: String = val.getattr("task_id").unwrap().extract().unwrap();
            assert_eq!(tid, "rust::mod.func");
        });
    }
}
