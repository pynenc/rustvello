//! A Python task body that waits for other runs: `result()` and `wait_results()`
//! of the Python layer.
//!
//! The Python layer looks at the statuses. Between two looks it holds a [`PyEndWait`]:
//! a task of the shared runtime that hears from the store when a run ends, so no thread
//! waits and no loop asks every few milliseconds.
//!
//! During the whole wait it holds a [`PyOpenWait`], which tells the worker of this body
//! what it waits for (see [`rustvello_core::waiting`]), and the backend has a record,
//! which tells the other workers. In a worker process there is no handle to hold:
//! `rustvello.worker` writes the wait to the runner.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use pyo3::prelude::*;
use rustvello_core::context::get_invocation_context;
use rustvello_core::error::RustvelloError;
use rustvello_core::waiting::{current_wait_handle, WaitGuard, WaitHandle};
use rustvello_proto::identifiers::InvocationId;
use tokio::sync::watch;
use tokio::task::AbortHandle;

use crate::app::PyRustvello;
use crate::error::{to_py_err, InvocationCancelledError};
use crate::pages::seconds;
use crate::runtime::shared_runtime;
use crate::status::PyInvocationStatus;
use crate::utils::{call_python, parse_invocation_id};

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
            guard.set_targets(targets);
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

/// Listens for the end of some runs until it is stopped or dropped.
#[pyclass(name = "EndWait", frozen)]
pub struct PyEndWait {
    /// The other side goes when there is news.
    news: watch::Receiver<()>,
    task: AbortHandle,
}

#[pymethods]
impl PyEndWait {
    /// Block for up to this long. Returns whether one of the runs may have ended.
    ///
    /// Python sees Ctrl-C and the timeout of a task only between two calls: keep them
    /// short.
    fn wait(&self, py: Python<'_>, at_most: f64) -> PyResult<bool> {
        let at_most = seconds(at_most)?;
        let mut news = self.news.clone();
        py.detach(|| {
            let heard = async { tokio::time::timeout(at_most, news.changed()).await.is_ok() };
            Ok(shared_runtime()?.block_on(heard))
        })
    }

    /// Nobody waits any more. More calls do nothing.
    fn stop(&self) {
        self.task.abort();
    }
}

impl Drop for PyEndWait {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn parse_ids(ids: &[String]) -> PyResult<Vec<InvocationId>> {
    ids.iter().map(|id| parse_invocation_id(id)).collect()
}

#[pymethods]
impl PyRustvello {
    /// The running task body waits for these runs. Tells its worker, which lends a
    /// slot to them, and records them in the backend.
    ///
    /// Returns the open wait, or `None` outside a task body (nothing is recorded)
    /// and in a worker process. Raises `CycleDetectedError` when a run waits for
    /// itself.
    fn begin_wait(
        &self,
        py: Python<'_>,
        invocation_ids: Vec<String>,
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
        let open = current_wait_handle().map(|handle| PyOpenWait {
            guard: Mutex::new(Some(handle.begin_wait(waited_on.iter().cloned()))),
            handle,
        });
        if !waited_on.is_empty() {
            let app = self.inner.get();
            py.detach(|| {
                shared_runtime()?
                    .block_on(app.set_waiting_for_many(&waiter, &waited_on))
                    .map_err(to_py_err)
            })?;
        }
        Ok(open)
    }

    /// Listen for the end of these runs, which the store must know, for up to `at_most`
    /// seconds. News is a hint: look at the statuses, then listen again. It comes no
    /// sooner than `at_least` seconds from now, so a hint that is wrong each time cannot
    /// make a loop spin. `told()` is called with it, from another thread.
    ///
    /// Without runs, or when the store does not answer, no news comes: the caller keeps
    /// its own time, and its next look says what is wrong.
    #[pyo3(signature = (invocation_ids, at_least, at_most, told=None))]
    fn wait_for_end(
        &self,
        invocation_ids: Vec<String>,
        at_least: f64,
        at_most: f64,
        told: Option<Py<PyAny>>,
    ) -> PyResult<PyEndWait> {
        let ids = parse_ids(&invocation_ids)?;
        let at_least = seconds(at_least)?;
        let at_most = seconds(at_most)?;
        let app = self.inner.get();
        let (silence, news) = watch::channel(());
        let task = shared_runtime()?.spawn(async move {
            let least = tokio::time::sleep(at_least);
            let orchestrator = app.orchestrator();
            if ids.is_empty() || orchestrator.wait_for_end(&ids, at_most).await.is_err() {
                std::future::pending::<()>().await;
            }
            least.await;
            drop(silence);
            if let Some(told) = told {
                tokio::task::spawn_blocking(move || call_python(&told));
            }
        });
        Ok(PyEndWait {
            news,
            task: task.abort_handle(),
        })
    }

    /// The status of each run by its id, with one statement per 500 of them.
    /// Unknown runs are left out.
    fn get_statuses(
        &self,
        py: Python<'_>,
        invocation_ids: Vec<String>,
    ) -> PyResult<BTreeMap<String, PyInvocationStatus>> {
        let ids = parse_ids(&invocation_ids)?;
        let app = self.inner.get();
        let statuses = py.detach(|| {
            shared_runtime()?
                .block_on(app.get_invocation_statuses(&ids))
                .map_err(to_py_err)
        })?;
        Ok(statuses
            .into_iter()
            .map(|(id, status)| (id.to_string(), PyInvocationStatus { inner: status }))
            .collect())
    }
}
