use pyo3::prelude::*;
use std::sync::Arc;

use rustvello_mem::orchestrator::MemOrchestrator;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

pub fn parse_status(s: &str) -> PyResult<InvocationStatus> {
    s.parse::<InvocationStatus>()
        .map_err(pyo3::exceptions::PyValueError::new_err)
}

/// Parse a Python `ConcurrencyControlType` name to the Rust enum variant.
pub fn parse_cc_type(s: &str) -> PyResult<ConcurrencyControlType> {
    s.parse::<ConcurrencyControlType>()
        .map_err(pyo3::exceptions::PyValueError::new_err)
}

/// Rust in-memory orchestrator exposed to Python.
///
/// Wraps `MemOrchestrator` — manages invocation lifecycle with atomic
/// status transitions in process memory.
#[pyclass(name = "RustMemOrchestrator")]
pub struct PyMemOrchestrator {
    pub(crate) inner: Arc<MemOrchestrator>,
}

#[pymethods]
impl PyMemOrchestrator {
    #[new]
    fn new() -> Self {
        Self {
            inner: Arc::new(MemOrchestrator::new()),
        }
    }
}

impl_py_orchestrator!(PyMemOrchestrator);

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::types::PyDict;
    use pyo3::Python;
    use rustvello_core::orchestrator::OrchestratorStatus;
    use rustvello_proto::call::{CallDTO, SerializedArguments};
    use rustvello_proto::identifiers::TaskId;

    /// Helper: register an invocation directly on the inner MemOrchestrator and
    /// return the generated invocation ID string.
    fn register_invocation(orch: &PyMemOrchestrator, module: &str, name: &str) -> String {
        let task_id = TaskId::try_for_language(
            rustvello_proto::identifiers::TaskLanguage::Python,
            module,
            name,
        )
        .unwrap();
        let call = CallDTO::new(task_id, SerializedArguments::new());
        let rt = crate::runtime::shared_runtime().unwrap();
        rt.block_on(orch.inner.register_invocation(&call))
            .unwrap()
            .as_str()
            .to_string()
    }

    #[test]
    fn set_and_get_status() {
        Python::attach(|py| {
            let orch = PyMemOrchestrator::new();
            let inv = register_invocation(&orch, "mod", "func");

            // Newly registered → REGISTERED
            let (status, _, _) = orch.get_invocation_status(py, &inv).unwrap();
            assert_eq!(status, "REGISTERED");

            // Transition to Pending (acquires_ownership → needs runner_id)
            let (status, rid, _) = orch
                .set_invocation_status(py, &inv, "PENDING", Some("runner-1"))
                .unwrap();
            assert_eq!(status, "PENDING");
            assert_eq!(rid.as_deref(), Some("runner-1"));

            // Read back
            let (status, _, _) = orch.get_invocation_status(py, &inv).unwrap();
            assert_eq!(status, "PENDING");
        });
    }

    #[test]
    fn runs_come_in_pages() {
        Python::attach(|py| {
            let orch = PyMemOrchestrator::new();
            let inv1 = register_invocation(&orch, "mod", "func");
            let inv2 = register_invocation(&orch, "mod", "func");
            let list = |statuses: Option<&str>, limit: usize, after: Option<&str>| {
                let statuses = statuses.map(|status| vec![status.to_owned()]);
                let (runs, next) = orch
                    .list_runs(py, None, None, statuses, None, limit, after)
                    .unwrap();
                let id = |run: &Bound<'_, PyDict>| -> String {
                    let id = run.get_item("invocation_id").unwrap().unwrap();
                    id.extract().unwrap()
                };
                (runs.iter().map(id).collect::<Vec<_>>(), next)
            };

            // Pending acquires_ownership → needs runner_id
            orch.set_invocation_status(py, &inv1, "PENDING", Some("runner-1"))
                .unwrap();
            assert_eq!(list(Some("PENDING"), 100, None), (vec![inv1.clone()], None));
            assert_eq!(
                list(Some("REGISTERED"), 100, None),
                (vec![inv2.clone()], None)
            );

            let (mut seen, next) = list(None, 1, None);
            assert_eq!(seen.len(), 1);
            let (rest, next) = list(None, 1, Some(&next.expect("there is one more")));
            seen.extend(rest);
            assert_eq!(next, None);
            seen.sort();
            let mut all = vec![inv1, inv2];
            all.sort();
            assert_eq!(seen, all);
        });
    }

    #[test]
    fn waiting_for_and_clear() {
        Python::attach(|py| {
            let orch = PyMemOrchestrator::new();
            let inv1 = register_invocation(&orch, "mod", "f1");
            let inv2 = register_invocation(&orch, "mod", "f2");

            orch.set_waiting_for(py, &inv1, &inv2).unwrap();
            let waiters = || orch.list_waiters(py, &inv2, 100, None).unwrap();
            assert!(orch.has_waiters(py, &inv2).unwrap());
            assert_eq!(waiters(), (vec![inv1], None));

            orch.clear_waiters(py, &inv2).unwrap();
            assert!(!orch.has_waiters(py, &inv2).unwrap());
            assert_eq!(waiters(), (vec![], None));
        });
    }

    #[test]
    fn invalid_status_string() {
        Python::attach(|py| {
            let orch = PyMemOrchestrator::new();
            let inv = register_invocation(&orch, "mod", "func");
            let result = orch.set_invocation_status(py, &inv, "NONEXISTENT", None);
            assert!(result.is_err());
            let err = result.unwrap_err();
            assert!(err.is_instance_of::<pyo3::exceptions::PyValueError>(py));
        });
    }

    #[test]
    fn status_with_runner_id() {
        Python::attach(|py| {
            let orch = PyMemOrchestrator::new();
            let inv = register_invocation(&orch, "mod", "func");

            // Pending acquires_ownership with runner-1
            orch.set_invocation_status(py, &inv, "PENDING", Some("runner-1"))
                .unwrap();
            // Running requires_ownership — must use same runner-1
            let status = orch
                .set_invocation_status(py, &inv, "RUNNING", Some("runner-1"))
                .unwrap();
            assert_eq!(status.0, "RUNNING");
        });
    }
}
