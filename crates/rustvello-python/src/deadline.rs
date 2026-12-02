//! Raising a task's execution timeout inside its running Python body.
//!
//! At the deadline the runner raises the attempt's timeout
//! ([`AttemptSignal::time_out`]); a body that is still running gets
//! `rustvello.TaskTimeoutError` so its `finally` blocks and `except` handlers
//! run. How it gets there depends on where the body runs:
//!
//! - **Runner thread** (`app.run()` without processes): a timeout hook sets an
//!   asynchronous exception on the body's thread (`PyThreadState_SetAsyncExc`).
//!   CPython raises it between bytecodes, so it does not interrupt a blocking
//!   C call such as `time.sleep`; it lands when that call returns.
//! - **Worker process**: the worker arms `SIGALRM` for the deadline and its
//!   handler raises the exception while [`task_body_armed`] is true. The signal
//!   interrupts `time.sleep` and blocking reads.
//! - **Coroutines**: `rustvello.app` cancels the coroutine's asyncio task
//!   ([`on_attempt_timeout`]) and reports `TaskTimeoutError`.
//!
//! [`call_task_body`] arms the delivery only while the body itself runs. It
//! disarms in Rust right after the body's frame returns, with the GIL held and
//! no Python bytecode in between, and clears an exception still pending then,
//! so the timeout never lands in Rustvello's own code around the body.
//!
//! [`AttemptSignal::time_out`]: rustvello_core::context::AttemptSignal::time_out

use std::cell::Cell;
use std::sync::{Arc, Mutex, PoisonError};

use pyo3::prelude::*;
use pyo3::types::PyDict;
use rustvello_core::context::current_attempt_signal;

use crate::error::TaskTimeoutError;
use crate::utils::RunnerPythonCall;

/// Message of a `TaskTimeoutError` raised without one (the thread delivery).
const TIMEOUT_MESSAGE: &str =
    "the task's execution deadline passed (timeout); clean up and return within timeout_grace";

std::thread_local! {
    /// Task bodies running on this thread inside `call_task_body` (nested in dev mode).
    static BODY_DEPTH: Cell<u32> = const { Cell::new(0) };
}

/// Delivery state of one body call, shared with its timeout hook.
#[derive(Default)]
struct Delivery {
    disarmed: bool,
    fired: bool,
}

/// Set (or with `None` clear) the asynchronous exception of a Python thread.
#[allow(unsafe_code)]
fn set_async_exc(_py: Python<'_>, thread_id: u64, exc: Option<&Bound<'_, PyAny>>) {
    let exc = exc.map_or(std::ptr::null_mut(), Bound::as_ptr);
    // SAFETY: `_py` proves the GIL is held; `exc` is a live exception type or
    // NULL (which clears a pending one). CPython takes its own reference.
    unsafe {
        pyo3::ffi::PyThreadState_SetAsyncExc(thread_id as std::os::raw::c_long, exc);
    }
}

/// Call a task body `func(**kwargs)` with the timeout delivery armed.
///
/// In a runner thread, the attempt's timeout raises `TaskTimeoutError` inside
/// `func` (between bytecodes). In a worker process, [`task_body_armed`] is true
/// while `func` runs, for the deadline signal handler. Outside a runner
/// attempt (dev mode) this is a plain call.
#[pyfunction]
pub fn call_task_body(
    py: Python<'_>,
    func: &Bound<'_, PyAny>,
    kwargs: &Bound<'_, PyDict>,
) -> PyResult<Py<PyAny>> {
    let delivery = Arc::new(Mutex::new(Delivery::default()));
    let thread_id: u64 = py
        .import("threading")?
        .getattr("get_ident")?
        .call0()?
        .extract()?;
    if let Some(signal) = current_attempt_signal() {
        let delivery = Arc::clone(&delivery);
        signal.on_timeout(move || {
            let _calling = RunnerPythonCall::enter();
            // GIL first, then the lock: the body thread disarms holding the GIL.
            Python::attach(|py| {
                let mut delivery = delivery.lock().unwrap_or_else(PoisonError::into_inner);
                if delivery.disarmed || delivery.fired {
                    return;
                }
                delivery.fired = true;
                let exc = py.get_type::<TaskTimeoutError>();
                set_async_exc(py, thread_id, Some(exc.as_any()));
            });
        });
    }

    BODY_DEPTH.with(|depth| depth.set(depth.get() + 1));
    let outcome = func.call((), Some(kwargs));
    BODY_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));

    let fired = {
        let mut delivery = delivery.lock().unwrap_or_else(PoisonError::into_inner);
        delivery.disarmed = true;
        delivery.fired
    };
    if fired {
        // The body may have returned before the exception fired: drop it.
        set_async_exc(py, thread_id, None);
    }
    outcome.map(Bound::unbind).map_err(|error| {
        if error.is_instance_of::<TaskTimeoutError>(py) {
            let value = error.value(py);
            let bare = value
                .getattr("args")
                .and_then(|args| args.len())
                .is_ok_and(|len| len == 0);
            if bare {
                let _ = value.setattr("args", (TIMEOUT_MESSAGE,));
            }
        }
        error
    })
}

/// Whether a task body is running on this thread inside `call_task_body`.
///
/// The worker process's deadline signal handler raises `TaskTimeoutError` only
/// then, so a late signal never interrupts the worker's own code.
#[pyfunction]
pub fn task_body_armed() -> bool {
    BODY_DEPTH.with(|depth| depth.get() > 0)
}

/// Call `callback()` once when the running attempt reaches its deadline.
///
/// `callback` runs on a runner thread (at once if the deadline already passed);
/// exceptions it raises are reported as unraisable. Returns `False`,
/// registering nothing, outside a runner attempt (dev mode, worker processes,
/// which get the deadline through the request instead).
#[pyfunction]
pub fn on_attempt_timeout(callback: Py<PyAny>) -> bool {
    let Some(signal) = current_attempt_signal() else {
        return false;
    };
    signal.on_timeout(move || {
        let _calling = RunnerPythonCall::enter();
        Python::attach(|py| {
            if let Err(error) = callback.call0(py) {
                error.write_unraisable(py, None);
            }
        });
    });
    true
}
