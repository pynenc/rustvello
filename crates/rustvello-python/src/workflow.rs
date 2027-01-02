//! PyO3 wrappers for explicit workflow-root operations.

use std::time::Duration;

use chrono::DateTime;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

use rustvello_core::context::get_invocation_context;
use rustvello_core::error::RustvelloError;
use rustvello_core::steps::{PendingStep, StepSlot, StepStart};
use rustvello_core::workflow::WorkflowRoot;
use tokio::sync::Mutex;

use crate::error::{to_py_err, ConfigurationError};

/// Root-scoped deterministic operations for a running workflow invocation.
///
/// Obtain this with `workflow_root()` from inside a Python function registered
/// through `App.workflow`. Ordinary tasks and child workflow members cannot
/// construct this handle.
#[pyclass(name = "WorkflowRoot")]
pub struct PyWorkflowRoot {
    /// For steps and waits, which may run side by side.
    pub(crate) inner: WorkflowRoot,
    /// For `random`, `utc_now` and `uuid`, which count their calls: one after the other.
    values: Mutex<WorkflowRoot>,
}

/// The place of one step in its workflow (`WorkflowRoot.step_slot`, `wait_slot`).
#[pyclass(name = "WorkflowStepSlot")]
pub struct PyStepSlot {
    inner: Option<StepSlot>,
}

impl PyStepSlot {
    pub(crate) fn take(&mut self) -> PyResult<StepSlot> {
        self.inner
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("this step slot was already used"))
    }
}

/// One step that was looked up: finished before, or to be run now.
#[pyclass(name = "WorkflowStepRun")]
pub struct PyStepRun {
    /// The saved result as JSON, or `None` when the step has to run.
    #[pyo3(get)]
    saved: Option<String>,
    /// The step's idempotency key; `None` when it was saved.
    #[pyo3(get)]
    key: Option<String>,
    pending: Option<PendingStep>,
}

#[pymethods]
impl PyStepRun {
    /// Give the step's place back after its function failed.
    fn abandon(&mut self) {
        self.pending = None;
    }
}

#[pymethods]
impl PyWorkflowRoot {
    /// Return the next deterministic random value in `[0, 1)`.
    fn random(&self, py: Python<'_>) -> PyResult<f64> {
        py.detach(|| {
            crate::runtime::shared_runtime()?
                .block_on(async { self.values.lock().await.random_async().await })
                .map_err(to_py_err)
        })
    }

    /// Return the next deterministic UTC timestamp as an RFC 3339 string.
    fn utc_now(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| {
            crate::runtime::shared_runtime()?
                .block_on(async { self.values.lock().await.utc_now_async().await })
                .map(|dt| dt.to_rfc3339())
                .map_err(to_py_err)
        })
    }

    /// Return the next deterministic UUID string.
    fn uuid(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| {
            crate::runtime::shared_runtime()?
                .block_on(async { self.values.lock().await.uuid_async().await })
                .map_err(to_py_err)
        })
    }

    /// Take a place in the workflow for a step called `name`; `input` tells
    /// calls with the same name apart and is compared with the saved step's.
    #[pyo3(signature = (name, input=None))]
    fn step_slot(&self, name: &str, input: Option<&str>) -> PyResult<PyStepSlot> {
        let slot = self.inner.step_slot(name, input).map_err(to_py_err)?;
        Ok(PyStepSlot { inner: Some(slot) })
    }

    /// Look a step up.
    fn begin_step(&self, py: Python<'_>, slot: &mut PyStepSlot) -> PyResult<PyStepRun> {
        let _running = crate::running::adopt(py);
        let slot = slot.take()?;
        let start = py.detach(|| {
            crate::runtime::shared_runtime()?
                .block_on(self.inner.begin_step(slot))
                .map_err(to_py_err)
        })?;
        Ok(match start {
            StepStart::Saved(result) => PyStepRun {
                saved: Some(result),
                key: None,
                pending: None,
            },
            StepStart::Run(step) => PyStepRun {
                saved: None,
                key: Some(step.current().key()),
                pending: Some(*step),
            },
        })
    }

    /// Save the result (JSON) of a step this attempt ran.
    fn save_step(&self, py: Python<'_>, step: &mut PyStepRun, result: &str) -> PyResult<()> {
        let _running = crate::running::adopt(py);
        let step = step
            .pending
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("this step is not running"))?;
        py.detach(|| {
            crate::runtime::shared_runtime()?
                .block_on(self.inner.save_step(step, result))
                .map_err(to_py_err)
        })
    }

    /// Take a place in the workflow for a sleep or a wait for a signal.
    fn wait_slot(&self, name: &str) -> PyResult<PyStepSlot> {
        let slot = self.inner.wait_slot(name).map_err(to_py_err)?;
        Ok(PyStepSlot { inner: Some(slot) })
    }

    /// Whether the sleep is over. `False`: the workflow is suspended and the
    /// caller must leave the body.
    fn begin_sleep(
        &self,
        py: Python<'_>,
        slot: &mut PyStepSlot,
        until_epoch_ms: i64,
    ) -> PyResult<bool> {
        let _running = crate::running::adopt(py);
        let until = DateTime::from_timestamp_millis(until_epoch_ms)
            .ok_or_else(|| PyValueError::new_err("the end of the sleep is out of range"))?;
        let slot = slot.take()?;
        py.detach(|| {
            let slept =
                crate::runtime::shared_runtime()?.block_on(self.inner.begin_sleep(slot, until));
            match slept {
                Ok(()) => Ok(true),
                Err(RustvelloError::WorkflowSuspended { .. }) => Ok(false),
                Err(error) => Err(to_py_err(error)),
            }
        })
    }

    /// Whether the wait is over, and the signal's value as JSON (`None` after
    /// the timeout). `False`: as in `begin_sleep`.
    #[pyo3(signature = (slot, timeout_seconds=None))]
    fn begin_signal(
        &self,
        py: Python<'_>,
        slot: &mut PyStepSlot,
        timeout_seconds: Option<f64>,
    ) -> PyResult<(bool, Option<String>)> {
        let _running = crate::running::adopt(py);
        let timeout = timeout_seconds
            .map(Duration::try_from_secs_f64)
            .transpose()
            .map_err(|error| PyValueError::new_err(format!("timeout: {error}")))?;
        let slot = slot.take()?;
        py.detach(|| {
            let received =
                crate::runtime::shared_runtime()?.block_on(self.inner.begin_signal(slot, timeout));
            match received {
                Ok(value) => Ok((true, value)),
                Err(RustvelloError::WorkflowSuspended { .. }) => Ok((false, None)),
                Err(error) => Err(to_py_err(error)),
            }
        })
    }

    fn __repr__(&self) -> &'static str {
        "WorkflowRoot(...)"
    }
}

/// Resolve the current explicit workflow root.
#[pyfunction]
pub fn workflow_root(py: Python<'_>) -> PyResult<PyWorkflowRoot> {
    let _running = crate::running::adopt(py);
    WorkflowRoot::current()
        .and_then(|inner| {
            let values = Mutex::new(WorkflowRoot::current()?);
            Ok(PyWorkflowRoot { inner, values })
        })
        .map_err(|error| match error {
            // Only a worker process runs a body without a state backend.
            RustvelloError::WorkflowContextUnavailable if get_invocation_context().is_some() => {
                ConfigurationError::new_err(
                    "a workflow in a worker process needs a database backend: the memory backend \
                     cannot be shared between processes. Use a database (SQLite is enough on one \
                     machine), or a worker with threads (--workers N instead of --processes N)",
                )
            }
            error => to_py_err(error),
        })
}

/// What the workflow of this thread has to wait for, as JSON, once a sleep or a
/// signal ended its body. A worker process sends it to the runner.
#[pyfunction]
pub fn get_current_suspension() -> PyResult<Option<String>> {
    get_invocation_context()
        .and_then(|context| context.steps.suspended())
        .map(|suspended| {
            serde_json::to_string(&suspended).map_err(|error| {
                to_py_err(RustvelloError::Serialization {
                    message: error.to_string(),
                })
            })
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workflow_root_requires_running_context() {
        pyo3::Python::initialize();
        Python::attach(|py| {
            let Err(err) = workflow_root(py) else {
                panic!("workflow_root should fail outside an invocation context");
            };
            assert!(err.value(py).to_string().contains("workflow"));
        });
    }
}
