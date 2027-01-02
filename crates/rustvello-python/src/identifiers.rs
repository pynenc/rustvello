use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use rustvello_core::invocation::{SavedOn, Submitted};

use crate::utils::parse_task_id;

/// Python wrapper for TaskId
#[pyclass(name = "TaskId", from_py_object)]
#[derive(Clone)]
pub struct PyTaskId {
    pub inner: rustvello_proto::identifiers::TaskId,
}

#[pymethods]
impl PyTaskId {
    #[new]
    #[pyo3(signature = (module, name, language = "python".to_owned()))]
    fn new(module: String, name: String, language: String) -> PyResult<Self> {
        let inner = parse_task_id(&language, &module, &name)?;
        Ok(Self { inner })
    }

    #[getter]
    fn language(&self) -> &str {
        self.inner.language().as_str()
    }

    #[getter]
    fn module(&self) -> &str {
        self.inner.module()
    }

    #[getter]
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }

    fn __repr__(&self) -> String {
        format!(
            "TaskId('{}', '{}', language='{}')",
            self.inner.module(),
            self.inner.name(),
            self.inner.language()
        )
    }
}

/// Python wrapper for InvocationId
#[pyclass(name = "InvocationId", from_py_object)]
#[derive(Clone)]
pub struct PyInvocationId {
    pub inner: rustvello_proto::identifiers::InvocationId,
    /// Only the id that a submit returns has it.
    pub saved_on: Option<SavedOn>,
}

impl From<rustvello_proto::identifiers::InvocationId> for PyInvocationId {
    fn from(inner: rustvello_proto::identifiers::InvocationId) -> Self {
        Self {
            inner,
            saved_on: None,
        }
    }
}

impl From<Submitted> for PyInvocationId {
    fn from(run: Submitted) -> Self {
        Self {
            inner: run.invocation_id,
            saved_on: run.saved_on,
        }
    }
}

#[pymethods]
impl PyInvocationId {
    #[new]
    fn new() -> Self {
        rustvello_proto::identifiers::InvocationId::new().into()
    }

    #[staticmethod]
    fn from_string(id: String) -> PyResult<Self> {
        uuid::Uuid::parse_str(&id).map_err(|e| {
            PyValueError::new_err(format!("invalid invocation_id (expected UUID): {e}"))
        })?;
        Ok(rustvello_proto::identifiers::InvocationId::from_string(id).into())
    }

    /// Deterministic id for an idempotency ``key`` submitted to ``task_id``.
    ///
    /// ``task_id`` is the full task key (``"python::module.name"``). Rust's
    /// ``InvocationId::from_key`` returns the same id for the same inputs.
    #[staticmethod]
    fn from_key(task_id: &str, key: &str) -> PyResult<Self> {
        let task_id: rustvello_proto::identifiers::TaskId = task_id
            .parse()
            .map_err(|e| PyValueError::new_err(format!("invalid task_id {task_id:?}: {e}")))?;
        Ok(rustvello_proto::identifiers::InvocationId::from_key(&task_id, key).into())
    }

    /// What the store had saved the run on when it accepted it; see
    /// ``Invocation.saved_on``. ``None`` for an id that no submit returned.
    #[getter]
    fn saved_on(&self) -> Option<&'static str> {
        self.saved_on.map(SavedOn::as_str)
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }

    fn __repr__(&self) -> String {
        format!("InvocationId::from('{}')", self.inner.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::Python;

    #[test]
    fn task_id_valid() {
        Python::attach(|_py| {
            let tid = PyTaskId::new("my_module".into(), "my_func".into(), "python".into()).unwrap();
            assert_eq!(tid.language(), "python");
            assert_eq!(tid.module(), "my_module");
            assert_eq!(tid.name(), "my_func");
            assert!(tid.__str__().contains("my_module"));
            assert!(tid.__str__().contains("my_func"));
        });
    }

    #[test]
    fn task_id_repr() {
        Python::attach(|_py| {
            let tid = PyTaskId::new("mod".into(), "fn".into(), "python".into()).unwrap();
            let repr = tid.__repr__();
            assert!(repr.starts_with("TaskId("));
            assert!(repr.contains("mod"));
            assert!(repr.contains("fn"));
        });
    }

    #[test]
    fn invocation_id_new_generates_unique() {
        let a = PyInvocationId::new();
        let b = PyInvocationId::new();
        assert_ne!(a.__str__(), b.__str__());
    }

    #[test]
    fn invocation_id_from_valid_uuid() {
        Python::attach(|_py| {
            let uuid_str = "550e8400-e29b-41d4-a716-446655440000";
            let id = PyInvocationId::from_string(uuid_str.into()).unwrap();
            assert_eq!(id.__str__(), uuid_str);
        });
    }

    #[test]
    fn invocation_id_from_invalid_uuid() {
        Python::attach(|_py| {
            let result = PyInvocationId::from_string("not-a-uuid".into());
            assert!(result.is_err());
        });
    }

    #[test]
    fn invocation_id_repr() {
        let id = PyInvocationId::new();
        let repr = id.__repr__();
        assert!(repr.starts_with("InvocationId::from('"));
    }
}
