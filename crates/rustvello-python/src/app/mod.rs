mod composites;
mod joins;

use pyo3::prelude::*;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::telemetry::TelemetryEmitter;
use rustvello::app::RustvelloApp;
use rustvello_core::error::RustvelloError;
use rustvello_core::rate::RateLimitQuery;
use rustvello_core::suspension::SignalOutcome;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{TaskId, TaskLanguage};
use rustvello_proto::invocation::TraceContextCarrier;

use crate::config::{PyAppConfig, PyTaskConfig};
use crate::error::to_py_err;
use crate::identifiers::PyInvocationId;
use crate::runtime::shared_runtime;
use crate::status::PyInvocationStatus;
use crate::utils::parse_task_id;
use crate::workflow::{PyStepSlot, PyWorkflowRoot};

/// The main Rustvello application exposed to Python.
///
/// Provides task registration, submission and result retrieval.
///
/// Uses the process-global `shared_runtime()` — the same tokio runtime that
/// all other PyO3 wrapper objects (`PyMemOrchestrator`, `PyMemStateBackend`,
/// etc.) use. This ensures a single thread pool services all async operations
/// across all objects, preventing divergent runtime-fence issues.
#[pyclass(name = "Rustvello")]
pub struct PyRustvello {
    pub(crate) inner: Arc<tokio::sync::Mutex<RustvelloApp>>,
    telemetry: Option<TelemetryEmitter>,
}

#[pymethods]
impl PyRustvello {
    #[new]
    #[pyo3(signature = (config=None))]
    fn new(config: Option<PyAppConfig>) -> PyResult<Self> {
        // Eagerly initialise the shared runtime so any failure surfaces here
        // rather than on the first async call.
        shared_runtime()?;
        let app_config = config.map_or_else(python_app_config, |c| c.inner);
        let app = RustvelloApp::new(app_config);
        Ok(Self {
            inner: Arc::new(tokio::sync::Mutex::new(app)),
            telemetry: None,
        })
    }

    /// Enable bounded OTLP/HTTP-Protobuf lifecycle export for submissions.
    /// Switch synchronous in-process execution on or off at runtime (tests flip this).
    fn set_dev_mode_force_sync(&self, py: Python<'_>, enabled: bool) -> PyResult<()> {
        let app = Arc::clone(&self.inner);
        py.detach(|| {
            shared_runtime()?.block_on(async {
                app.lock().await.config.dev_mode_force_sync = enabled;
            });
            Ok(())
        })
    }

    fn enable_otlp(&mut self, py: Python<'_>, endpoint: &str, bearer_token: &str) -> PyResult<()> {
        if self.telemetry.is_some() {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "OTLP telemetry is already enabled",
            ));
        }
        let emitter = crate::telemetry::emitter(endpoint, bearer_token)?;
        let app = Arc::clone(&self.inner);
        let shared = Arc::new(emitter.clone());
        py.detach(|| {
            shared_runtime()?.block_on(async {
                app.lock()
                    .await
                    .add_shared_event_emitter(crate::telemetry::LEVEL, shared);
                Ok::<(), PyErr>(())
            })
        })?;
        self.telemetry = Some(emitter);
        Ok(())
    }

    /// Read delivery counters without waiting, including after an export timeout.
    fn telemetry_stats(&self) -> PyResult<std::collections::BTreeMap<&'static str, u64>> {
        self.telemetry
            .as_ref()
            .map(crate::telemetry::snapshot)
            .ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err("OTLP telemetry is not enabled")
            })
    }

    #[pyo3(signature = (timeout_ms=5000))]
    fn flush_telemetry(
        &self,
        py: Python<'_>,
        timeout_ms: u64,
    ) -> PyResult<std::collections::BTreeMap<&'static str, u64>> {
        let emitter = self.telemetry.as_ref().ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err("OTLP telemetry is not enabled")
        })?;
        py.detach(|| crate::telemetry::flush(emitter, timeout_ms))
    }

    #[pyo3(signature = (timeout_ms=5000))]
    fn shutdown_telemetry(
        &self,
        py: Python<'_>,
        timeout_ms: u64,
    ) -> PyResult<std::collections::BTreeMap<&'static str, u64>> {
        let emitter = self.telemetry.as_ref().ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err("OTLP telemetry is not enabled")
        })?;
        py.detach(|| crate::telemetry::shutdown(emitter, timeout_ms))
    }

    /// Register a Python callable as a task.
    #[pyo3(signature = (module, name, func, config=None, replace=false))]
    fn register_task(
        &self,
        py: Python<'_>,
        module: &str,
        name: &str,
        func: Py<PyAny>,
        config: Option<PyTaskConfig>,
        replace: bool,
    ) -> PyResult<()> {
        let task_id = TaskId::try_for_language(TaskLanguage::Python, module, name)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        let task_config = config.map(|c| c.inner).unwrap_or_default();

        // Wrap the Python function in a Rust closure
        let py_func = func.clone_ref(py);
        let task_fn: rustvello_core::task::TaskFn = Arc::new(move |args_json: String| {
            Python::attach(|py| {
                let result = py_func
                    .call1(py, (args_json,))
                    .map_err(|e| crate::utils::task_error_from_py(py, &e))?;
                result
                    .extract::<String>(py)
                    .map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })
            })
        });

        // Release the GIL while waiting on the async lock so other Python
        // threads are not blocked during startup task registration.
        py.detach(|| {
            shared_runtime()?.block_on(async {
                let mut app = self.inner.lock().await;
                if replace {
                    app.unregister_task(&task_id);
                }
                app.register_task(task_id, task_config, task_fn)
                    .map_err(to_py_err)
            })
        })
    }

    /// Remove a registered Python task; returns whether it existed.
    fn unregister_task(&self, py: Python<'_>, module: &str, name: &str) -> PyResult<bool> {
        let task_id = TaskId::try_for_language(TaskLanguage::Python, module, name)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        py.detach(|| {
            shared_runtime()?.block_on(async {
                let mut app = self.inner.lock().await;
                Ok(app.unregister_task(&task_id))
            })
        })
    }

    /// Register a task implemented by another language runtime.
    #[pyo3(signature = (language, module, name, config=None))]
    fn register_foreign_task(
        &self,
        py: Python<'_>,
        language: &str,
        module: &str,
        name: &str,
        config: Option<PyTaskConfig>,
    ) -> PyResult<()> {
        if language == "python" {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "register Python tasks with register_task()",
            ));
        }
        let task_id = parse_task_id(language, module, name)?;
        let task_config = config.map(|c| c.inner).unwrap_or_default();

        py.detach(|| {
            shared_runtime()?.block_on(async {
                let mut app = self.inner.lock().await;
                app.register_foreign_task(task_id, task_config)
                    .map_err(to_py_err)
            })
        })
    }

    /// Register a task known by name only, so this process can submit it
    /// without its code (`App.send_task`). Any language, including Python.
    ///
    /// The proxy carries the routing (queue, priority) used at submission; a
    /// worker of this process that dequeues it fails loudly instead of running
    /// it, so a process that executes the task must import its module.
    #[pyo3(signature = (language, module, name, config=None, replace=false))]
    fn register_task_proxy(
        &self,
        py: Python<'_>,
        language: &str,
        module: &str,
        name: &str,
        config: Option<PyTaskConfig>,
        replace: bool,
    ) -> PyResult<()> {
        let task_id = parse_task_id(language, module, name)?;
        let task_config = config.map(|c| c.inner).unwrap_or_default();
        py.detach(|| {
            shared_runtime()?.block_on(async {
                let mut app = self.inner.lock().await;
                if replace {
                    app.unregister_task(&task_id);
                }
                app.register_foreign_task(task_id, task_config)
                    .map_err(to_py_err)
            })
        })
    }

    /// Whether a task (any language) is registered in this process, as a
    /// function or as a proxy.
    fn has_task(&self, py: Python<'_>, language: &str, module: &str, name: &str) -> PyResult<bool> {
        let task_id = parse_task_id(language, module, name)?;
        py.detach(|| {
            shared_runtime()?.block_on(async {
                let app = self.inner.lock().await;
                Ok(app.task_registry().get_dyn(&task_id).is_some())
            })
        })
    }

    /// The options of a registered task with the environment overrides of this
    /// process applied, or `None` when the task is not registered here.
    fn task_config(
        &self,
        py: Python<'_>,
        language: &str,
        module: &str,
        name: &str,
    ) -> PyResult<Option<PyTaskConfig>> {
        let task_id = parse_task_id(language, module, name)?;
        py.detach(|| {
            shared_runtime()?.block_on(async {
                let app = self.inner.lock().await;
                Ok(app.get_task(&task_id).map(|task| PyTaskConfig {
                    inner: app.resolve_task_config(&task_id, task.config()),
                }))
            })
        })
    }

    /// Submit a task for asynchronous execution.
    #[pyo3(signature = (module, name, kwargs=None, traceparent=None, tracestate=None))]
    fn submit(
        &self,
        py: Python<'_>,
        module: &str,
        name: &str,
        kwargs: Option<BTreeMap<String, String>>,
        traceparent: Option<String>,
        tracestate: Option<String>,
    ) -> PyResult<PyInvocationId> {
        let _running = crate::running::adopt(py);
        let task_id = TaskId::try_for_language(TaskLanguage::Python, module, name)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        // Each value is already JSON text; the app stores large ones.
        let args = SerializedArguments::from_inline(kwargs.unwrap_or_default());

        let app = Arc::clone(&self.inner);
        let inv_id = py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.submit_with_trace_context(
                        &task_id,
                        args,
                        trace_carrier(traceparent, tracestate),
                    )
                    .await
                })
                .map_err(to_py_err)
        })?;

        Ok(PyInvocationId { inner: inv_id })
    }

    /// Submit a task by fully qualified language/module/name identity.
    #[allow(clippy::too_many_arguments)] // Flat parameters are part of the Python API.
    #[pyo3(signature = (language, module, name, kwargs=None, traceparent=None, tracestate=None, invocation_id=None))]
    fn submit_task(
        &self,
        py: Python<'_>,
        language: &str,
        module: &str,
        name: &str,
        kwargs: Option<BTreeMap<String, String>>,
        traceparent: Option<String>,
        tracestate: Option<String>,
        invocation_id: Option<&PyInvocationId>,
    ) -> PyResult<PyInvocationId> {
        let _running = crate::running::adopt(py);
        let task_id = parse_task_id(language, module, name)?;
        // Each value is already JSON text; the app stores large ones.
        let args = SerializedArguments::from_inline(kwargs.unwrap_or_default());

        let app = Arc::clone(&self.inner);
        let requested_id = invocation_id.map(|id| id.inner.clone());
        let inv_id = py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    if let Some(id) = requested_id {
                        return app
                            .submit_with_id(
                                id,
                                &task_id,
                                args,
                                trace_carrier(traceparent, tracestate),
                            )
                            .await;
                    }
                    app.submit_with_trace_context(
                        &task_id,
                        args,
                        trace_carrier(traceparent, tracestate),
                    )
                    .await
                })
                .map_err(to_py_err)
        })?;

        Ok(PyInvocationId { inner: inv_id })
    }

    /// Submit a child task as a saved step; see `RustvelloApp::submit_step`.
    #[pyo3(signature = (root, slot, language, module, name, kwargs, traceparent=None, tracestate=None))]
    #[allow(clippy::too_many_arguments)] // Flat parameters, as in `submit_task`.
    fn submit_step(
        &self,
        py: Python<'_>,
        root: &PyWorkflowRoot,
        slot: &mut PyStepSlot,
        language: &str,
        module: &str,
        name: &str,
        kwargs: BTreeMap<String, String>,
        traceparent: Option<String>,
        tracestate: Option<String>,
    ) -> PyResult<PyInvocationId> {
        let _running = crate::running::adopt(py);
        let task_id = parse_task_id(language, module, name)?;
        let slot = slot.take()?;
        let app = Arc::clone(&self.inner);
        let inner = py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.submit_step_with_trace_context(
                        &root.inner,
                        slot,
                        &task_id,
                        SerializedArguments::from_inline(kwargs),
                        trace_carrier(traceparent, tracestate),
                    )
                    .await
                })
                .map_err(to_py_err)
        })?;
        Ok(PyInvocationId { inner })
    }

    /// Submit one task many times, in order; see `RustvelloApp::submit_many`.
    #[pyo3(signature = (language, module, name, kwargs_list, traceparent=None, tracestate=None))]
    #[allow(clippy::too_many_arguments)] // Flat parameters, as in `submit_task`.
    fn submit_many(
        &self,
        py: Python<'_>,
        language: &str,
        module: &str,
        name: &str,
        kwargs_list: Vec<BTreeMap<String, String>>,
        traceparent: Option<String>,
        tracestate: Option<String>,
    ) -> PyResult<Vec<PyInvocationId>> {
        let _running = crate::running::adopt(py);
        let task_id = parse_task_id(language, module, name)?;
        let args = kwargs_list
            .into_iter()
            .map(SerializedArguments::from_inline)
            .collect();
        let app = Arc::clone(&self.inner);
        let ids = py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.submit_many_with_trace_context(
                        &task_id,
                        args,
                        trace_carrier(traceparent, tracestate),
                    )
                    .await
                })
                .map_err(to_py_err)
        })?;
        Ok(ids
            .into_iter()
            .map(|inner| PyInvocationId { inner })
            .collect())
    }

    /// Mark one invocation as waiting for another invocation.
    fn set_waiting_for(
        &self,
        py: Python<'_>,
        waiter: &PyInvocationId,
        waited_on: &PyInvocationId,
    ) -> PyResult<()> {
        let app = Arc::clone(&self.inner);
        let waiter_id = waiter.inner.clone();
        let waited_on_id = waited_on.inner.clone();
        py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.set_waiting_for(&waiter_id, &waited_on_id).await
                })
                .map_err(to_py_err)
        })
    }

    /// Raise `ConfigurationError` unless a submission, and the end of an attempt, are
    /// saved as a whole or not at all, also when a process is killed in between.
    fn require_crash_consistent_publication(&self, py: Python<'_>) -> PyResult<()> {
        let app = Arc::clone(&self.inner);
        py.detach(|| {
            shared_runtime()?.block_on(async {
                app.lock()
                    .await
                    .require_crash_consistent_publication()
                    .map_err(to_py_err)
            })
        })
    }

    /// The rate limits in use as a JSON list of `RateLimitView`, the longest lines
    /// first; those of one task `(language, module, name)`, or all.
    fn rate_limits(
        &self,
        py: Python<'_>,
        task: Option<(String, String, String)>,
        limit: usize,
        offset: usize,
    ) -> PyResult<String> {
        let query = RateLimitQuery {
            task_id: task
                .map(|(language, module, name)| parse_task_id(&language, &module, &name))
                .transpose()?,
            limit,
            offset,
        };
        let app = Arc::clone(&self.inner);
        let page = py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.rate_limits(&query).await
                })
                .map_err(to_py_err)
        })?;
        serde_json::to_string(&page.rate_limits).map_err(|error| {
            to_py_err(RustvelloError::Serialization {
                message: error.to_string(),
            })
        })
    }

    /// Execute a task synchronously, bypassing the broker and runner.
    ///
    /// Calls the registered task function directly in the current thread and
    /// returns the raw JSON result string. Used by the standalone DX layer
    /// (`App`) when `dev_mode_force_sync=True`.
    ///
    /// Unlike `submit()`, this does not create an invocation record, store
    /// history, or route through the broker. It is a direct synchronous call.
    #[pyo3(signature = (module, name, kwargs=None))]
    fn call_sync(
        &self,
        py: Python<'_>,
        module: &str,
        name: &str,
        kwargs: Option<BTreeMap<String, String>>,
    ) -> PyResult<Option<String>> {
        let _running = crate::running::adopt(py);
        let task_id = TaskId::try_for_language(TaskLanguage::Python, module, name)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        // Each value is already JSON text; the app stores large ones.
        let args = SerializedArguments::from_inline(kwargs.unwrap_or_default());

        let app = Arc::clone(&self.inner);
        let result = py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.submit_sync(&task_id, args).await
                })
                .map_err(to_py_err)
        })?;

        Ok(Some(result))
    }

    /// Cancel an invocation that has not finished yet.
    ///
    /// Returns ``True`` when this call moved it to ``CANCELLED`` and ``False``
    /// when it had already finished (success, failure or an earlier cancel).
    /// A running attempt is abandoned by its worker within
    /// ``AppConfig.cancellation_check_interval_seconds``; its late result is
    /// discarded, but side effects it already performed are not undone.
    fn cancel(&self, py: Python<'_>, invocation_id: &PyInvocationId) -> PyResult<bool> {
        let _running = crate::running::adopt(py);
        let app = Arc::clone(&self.inner);
        let inv_id = invocation_id.inner.clone();
        py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.cancel(&inv_id).await
                })
                .map(rustvello::orchestration::CancelOutcome::was_cancelled)
                .map_err(to_py_err)
        })
    }

    /// Send a signal (its value is JSON) to a workflow.
    ///
    /// Returns ``False`` when nothing was stored: a signal with this name was
    /// sent before, or the workflow has ended.
    fn send_signal(
        &self,
        py: Python<'_>,
        workflow_id: &PyInvocationId,
        name: &str,
        value_json: String,
    ) -> PyResult<bool> {
        let _running = crate::running::adopt(py);
        let app = Arc::clone(&self.inner);
        let workflow_id = workflow_id.inner.clone();
        py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.send_signal_json(&workflow_id, name, value_json).await
                })
                .map(|outcome| outcome == SignalOutcome::Accepted)
                .map_err(to_py_err)
        })
    }

    /// Get the current status of an invocation.
    fn get_status(
        &self,
        py: Python<'_>,
        invocation_id: &PyInvocationId,
    ) -> PyResult<PyInvocationStatus> {
        let app = Arc::clone(&self.inner);
        let inv_id = invocation_id.inner.clone();
        let status = py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.get_status(&inv_id).await
                })
                .map_err(to_py_err)
        })?;

        Ok(PyInvocationStatus { inner: status })
    }

    /// Get the result of a completed invocation.
    fn get_result(
        &self,
        py: Python<'_>,
        invocation_id: &PyInvocationId,
    ) -> PyResult<Option<String>> {
        let app = Arc::clone(&self.inner);
        let inv_id = invocation_id.inner.clone();
        py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    match app.state_backend().get_result(&inv_id).await? {
                        Some(payload) => app.payloads().open(&payload).await.map(Some),
                        None => Ok(None),
                    }
                })
                .map_err(to_py_err)
        })
    }

    /// Create a `Rustvello` that shares backends with existing PyO3 wrapper objects.
    ///
    /// This allows the composite hot-path operations to read/write the same
    /// state as the individual backend adapters, enabling zero-copy native mode.
    ///
    /// Accepts **any** backend variant (mem, sqlite, postgres, redis, mongo).
    /// The backends are extracted via PyO3 downcasting and their inner `Arc`s
    /// are shared with the new `RustvelloApp`.
    ///
    /// The `RustvelloApp` created here has an **empty task registry**, so
    /// `get_invocations_to_run_with_context()` cannot resolve per-task
    /// `TaskConfig` for concurrency-control checks.  The Python-side
    /// `_RustvelloNativeOrchestrator` therefore does **not** override
    /// `get_invocations_to_run` and falls back to pynenc's Python CC
    /// logic.
    ///
    /// Large values go to the state backend's payload store (its
    /// `inline_threshold` and `max_payload_size` apply). `client_data_store`
    /// is accepted for compatibility and not used.
    #[staticmethod]
    #[pyo3(signature = (orchestrator, state_backend, broker, trigger, client_data_store=None, config=None))]
    fn from_backends(
        orchestrator: &Bound<'_, PyAny>,
        state_backend: &Bound<'_, PyAny>,
        broker: &Bound<'_, PyAny>,
        trigger: &Bound<'_, PyAny>,
        client_data_store: Option<&Bound<'_, PyAny>>,
        config: Option<PyAppConfig>,
    ) -> PyResult<Self> {
        use crate::backend_extract::{
            extract_broker, extract_orchestrator, extract_payloads, extract_state_backend,
            extract_trigger_manager,
        };

        let app_config = config.map_or_else(python_app_config, |c| c.inner);
        let orch = extract_orchestrator(orchestrator)?;
        let sb = extract_state_backend(state_backend)?;
        let br = extract_broker(broker)?;
        let payloads = extract_payloads(state_backend)?;
        let _ = client_data_store;
        let tm = Some(extract_trigger_manager(trigger)?);

        shared_runtime()?;
        let app = RustvelloApp::with_backends_and_triggers(app_config, br, orch, sb, payloads, tm);
        app.check_backends().map_err(crate::error::to_py_err)?;
        Ok(Self {
            inner: Arc::new(tokio::sync::Mutex::new(app)),
            telemetry: None,
        })
    }

    fn __repr__(&self) -> String {
        "Rustvello(...)".to_string()
    }
}

fn trace_carrier(
    traceparent: Option<String>,
    tracestate: Option<String>,
) -> Option<TraceContextCarrier> {
    if traceparent.is_none() && tracestate.is_none() {
        None
    } else {
        Some(TraceContextCarrier {
            traceparent,
            tracestate,
        })
    }
}

fn python_app_config() -> rustvello_proto::config::AppConfig {
    rustvello_proto::config::AppConfig::default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::Python;

    #[test]
    fn new_without_config() {
        Python::attach(|_py| {
            let app = PyRustvello::new(None).unwrap();
            assert_eq!(app.__repr__(), "Rustvello(...)");
        });
    }

    #[test]
    fn new_with_default_config() {
        Python::attach(|_py| {
            let config = PyAppConfig {
                inner: rustvello_proto::config::AppConfig::default(),
            };
            let app = PyRustvello::new(Some(config)).unwrap();
            assert_eq!(app.__repr__(), "Rustvello(...)");
        });
    }

    #[test]
    fn submit_unknown_task_returns_error() {
        Python::attach(|py| {
            let app = PyRustvello::new(None).unwrap();
            let result = app.submit(py, "unknown_module", "unknown_func", None, None, None);
            assert!(result.is_err());
        });
    }
}
