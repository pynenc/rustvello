//! A Python task body that waits for other runs: `result()`, `wait_results()`
//! and `JoinHandle.result()` of the Python layer.
//!
//! The Python layer polls. While it does, it holds a [`PyOpenWait`], which tells
//! the worker of this body what it waits for (see [`rustvello_core::waiting`]), and
//! the backend has a record, which tells the other workers. In a worker process
//! there is no handle to hold: `rustvello.worker` writes the wait to the runner.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use pyo3::prelude::*;
use rustvello_core::context::get_invocation_context;
use rustvello_core::error::RustvelloError;
use rustvello_core::waiting::{current_wait_handle, WaitGuard, WaitHandle, WaitTarget};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::JoinId;

use crate::app::PyRustvello;
use crate::error::{to_py_err, InvocationCancelledError};
use crate::runtime::shared_runtime;
use crate::status::PyInvocationStatus;
use crate::utils::parse_invocation_id;

/// One open wait of the running task body.
#[pyclass(name = "OpenWait", frozen)]
pub struct PyOpenWait {
    guard: Mutex<Option<WaitGuard>>,
    handle: WaitHandle,
}

impl PyOpenWait {
    fn guard(&self) -> MutexGuard<'_, Option<WaitGuard>> {
        self.guard.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[pymethods]
impl PyOpenWait {
    /// Wait only for these runs from now on.
    fn narrow(&self, invocation_ids: Vec<String>) -> PyResult<()> {
        let targets = parse_ids(&invocation_ids)?;
        if let Some(guard) = self.guard().as_ref() {
            guard.set_targets(targets.into_iter().map(WaitTarget::Invocation));
        }
        Ok(())
    }

    /// Raise when the worker gave up this attempt, so that nobody needs the
    /// answer. Called at every poll.
    fn check(&self) -> PyResult<()> {
        if self.handle.is_stopped() {
            return Err(InvocationCancelledError::new_err(
                "the waiting task was cancelled, or ran past its timeout and timeout_grace",
            ));
        }
        Ok(())
    }

    /// The wait is over. More calls do nothing.
    fn end(&self) {
        drop(self.guard().take());
    }
}

fn parse_ids(ids: &[String]) -> PyResult<Vec<InvocationId>> {
    ids.iter().map(|id| parse_invocation_id(id)).collect()
}

#[pymethods]
impl PyRustvello {
    /// The running task body waits for these runs and for this stored join. Tells
    /// its worker, which lends a slot to them, and records the runs in the backend.
    ///
    /// Returns the open wait, or `None` outside a task body (nothing is recorded)
    /// and in a worker process. Raises `CycleDetectedError` when a run waits for
    /// itself.
    #[pyo3(signature = (invocation_ids, join_id=None))]
    fn begin_wait(
        &self,
        py: Python<'_>,
        invocation_ids: Vec<String>,
        join_id: Option<String>,
    ) -> PyResult<Option<PyOpenWait>> {
        let _running = crate::running::adopt(py);
        let Some(running) = get_invocation_context() else {
            return Ok(None);
        };
        let waiter = running.invocation_id;
        let waited_on = parse_ids(&invocation_ids)?;
        if waited_on.contains(&waiter) {
            return Err(to_py_err(RustvelloError::CycleDetected {
                task_id: running.task_id,
                message: format!("run {waiter} waits for its own result"),
            }));
        }
        let open = current_wait_handle().map(|handle| {
            let runs = waited_on.iter().cloned().map(WaitTarget::Invocation);
            let join = join_id.map(|id| WaitTarget::Join(JoinId::from_string(id)));
            PyOpenWait {
                guard: Mutex::new(Some(handle.begin_wait(runs.chain(join)))),
                handle,
            }
        });
        if !waited_on.is_empty() {
            let app = Arc::clone(&self.inner);
            py.detach(|| {
                shared_runtime()?
                    .block_on(async {
                        let app = app.lock().await;
                        app.set_waiting_for_many(&waiter, &waited_on).await
                    })
                    .map_err(to_py_err)
            })?;
        }
        Ok(open)
    }

    /// The status of each run by its id, with one statement per 500 of them.
    /// Unknown runs are left out.
    fn get_statuses(
        &self,
        py: Python<'_>,
        invocation_ids: Vec<String>,
    ) -> PyResult<BTreeMap<String, PyInvocationStatus>> {
        let ids = parse_ids(&invocation_ids)?;
        let app = Arc::clone(&self.inner);
        let statuses = py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.get_invocation_statuses(&ids).await
                })
                .map_err(to_py_err)
        })?;
        Ok(statuses
            .into_iter()
            .map(|(id, status)| (id.to_string(), PyInvocationStatus { inner: status }))
            .collect())
    }
}
