//! The running invocation in the other threads of a task body.
//!
//! The runner tells a task body which invocation it is through thread-locals of
//! the body's own thread. Python code moves work to other threads
//! (`asyncio.to_thread`, a plain `def` tool of an agent), which get a copy of the
//! caller's context variables but no thread-locals. So the body also carries its
//! invocation in a context variable ([`carry_running_invocation`]), and what
//! needs the invocation calls [`adopt`] first.
//!
//! The attempt's deadline signal is not carried: it belongs to the body's thread. Its
//! wait handle is, so that waiting for a child in another thread counts as well.

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use rustvello_core::context::{
    clear_thread_invocation_context, clear_thread_runner_context, get_invocation_context,
    get_or_create_runner_context, set_thread_invocation_context, set_thread_runner_context,
    InvocationContext, RunnerContext,
};
use rustvello_core::waiting::{current_wait_handle, set_thread_wait_handle, WaitHandle};

/// Value of the context variable; Python code only passes it on.
#[pyclass(name = "RunningInvocation", frozen)]
struct RunningInvocation {
    invocation: InvocationContext,
    runner: RunnerContext,
    /// `None` in a worker process, which has no attempt signal.
    waits: Option<WaitHandle>,
}

static RUNNING: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn context_variable(py: Python<'_>) -> PyResult<&Bound<'_, PyAny>> {
    RUNNING
        .get_or_try_init(py, || {
            py.import("contextvars")?
                .getattr("ContextVar")?
                .call1(("rustvello_invocation",))
                .map(Bound::unbind)
        })
        .map(|variable| variable.bind(py))
}

/// Put this thread's invocation in the context variable. Returns the
/// `contextvars.Token` that undoes it, or `None` outside an invocation.
#[pyfunction]
pub fn carry_running_invocation(py: Python<'_>) -> PyResult<Option<Bound<'_, PyAny>>> {
    let Some(invocation) = get_invocation_context() else {
        return Ok(None);
    };
    let running = RunningInvocation {
        invocation,
        runner: get_or_create_runner_context(),
        waits: current_wait_handle(),
    };
    context_variable(py)?
        .call_method1("set", (Py::new(py, running)?,))
        .map(Some)
}

/// Undoes [`adopt`] when dropped.
#[must_use = "the invocation is adopted only while this lives"]
pub(crate) struct Adopted(bool);

/// Let this thread act for the invocation its Python context carries, unless the
/// thread already runs one.
///
/// Must be called with the GIL, before `py.detach`; the value must live until the
/// native call is over.
pub(crate) fn adopt(py: Python<'_>) -> Adopted {
    if get_invocation_context().is_some() {
        return Adopted(false);
    }
    let carried = context_variable(py)
        .and_then(|variable| variable.call_method1("get", (py.None(),)))
        .ok()
        .and_then(|value| value.cast_into::<RunningInvocation>().ok());
    let Some(running) = carried else {
        return Adopted(false);
    };
    let running = running.get();
    set_thread_runner_context(running.runner.clone());
    set_thread_invocation_context(running.invocation.clone());
    set_thread_wait_handle(running.waits.clone());
    Adopted(true)
}

impl Drop for Adopted {
    fn drop(&mut self) {
        if self.0 {
            set_thread_wait_handle(None);
            clear_thread_invocation_context();
            clear_thread_runner_context();
        }
    }
}
