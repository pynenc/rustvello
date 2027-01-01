/// Macro that generates all trait-forwarding `#[pymethods]` for any PyO3
/// state-backend wrapper whose struct has `inner: Arc<T>` where
/// `T: StateBackend`, and `payloads: Arc<PayloadManager>` over the same
/// backend's payload store.
///
/// Python passes and reads plain strings: values at or above the inline
/// threshold are stored through `payloads` and held by their invocation;
/// reads return the opened text.
///
/// Usage:
/// ```ignore
/// impl_py_state_backend!(PyMemStateBackend);
/// impl_py_state_backend!(PySqliteStateBackend);
/// ```
///
/// The `#[new]` constructor is NOT generated — each backend defines its
/// own constructor in a separate `#[pymethods]` block.
macro_rules! impl_py_state_backend {
    ($py_type:ty) => {
        #[pymethods]
        impl $py_type {
            // ── StateBackendCore ────────────────────────────────

            #[pyo3(signature = (
                                        invocation_id, task_module, task_name, serialized_arguments,
                                        parent_invocation_id=None, workflow_json=None
                                    ))]
            #[allow(clippy::too_many_arguments)]
            fn upsert_invocation(
                &self,
                py: pyo3::Python<'_>,
                invocation_id: &str,
                task_module: &str,
                task_name: &str,
                serialized_arguments: std::collections::BTreeMap<String, String>,
                parent_invocation_id: Option<&str>,
                workflow_json: Option<&str>,
            ) -> pyo3::PyResult<()> {
                use rustvello_proto::call::{CallDTO, SerializedArguments};
                use rustvello_proto::identifiers::TaskId;
                use rustvello_proto::invocation::{InvocationDTO, WorkflowIdentity};

                let task_id = TaskId::try_for_language(rustvello_proto::identifiers::TaskLanguage::Python, task_module, task_name)
                    .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
                let args = SerializedArguments::from_inline(serialized_arguments);
                let call = CallDTO::new(task_id.clone(), args);
                let inv_id = crate::utils::parse_invocation_id(invocation_id)?;
                let mut inv = InvocationDTO::new(inv_id, task_id, call.call_id.clone());

                if let Some(pid) = parent_invocation_id {
                    inv.parent_invocation_id = Some(crate::utils::parse_invocation_id(pid)?);
                }

                let workflow: Option<WorkflowIdentity> = workflow_json
                    .map(|s| {
                        serde_json::from_str(s)
                            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
                    })
                    .transpose()?;
                if let Some(ref wf) = workflow {
                    inv.workflow = Some(wf.clone());
                }

                let backend = std::sync::Arc::clone(&self.inner);
                let payloads = std::sync::Arc::clone(&self.payloads);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| {
                    rt.block_on(crate::payloads::upsert_invocation(
                        backend.as_ref(),
                        &payloads,
                        &inv,
                        call,
                        workflow.as_ref(),
                    ))
                })
                .map_err(crate::error::to_py_err)
            }

            fn store_result(
                &self,
                py: pyo3::Python<'_>,
                invocation_id: &str,
                result: &str,
            ) -> pyo3::PyResult<()> {
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let payloads = std::sync::Arc::clone(&self.payloads);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| {
                    rt.block_on(crate::payloads::store_result(
                        backend.as_ref(),
                        &payloads,
                        &id,
                        result,
                    ))
                })
                .map_err(crate::error::to_py_err)
            }

            fn get_result(
                &self,
                py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<Option<String>> {
                use rustvello_core::state_backend::StateBackendCore;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let payloads = std::sync::Arc::clone(&self.payloads);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| {
                    rt.block_on(async {
                        let result = backend.get_result(&id).await?;
                        crate::payloads::open_optional(&payloads, result).await
                    })
                })
                .map_err(crate::error::to_py_err)
            }

            /// JSON text the last `Retry` handed to the next attempt, if any.
            fn get_retry_carry(
                &self,
                py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<Option<String>> {
                use rustvello_core::state_backend::StateBackendCore;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let payloads = std::sync::Arc::clone(&self.payloads);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| {
                    rt.block_on(async {
                        let carry = backend.get_retry_carry(&id).await?;
                        crate::payloads::open_optional(&payloads, carry).await
                    })
                })
                .map_err(crate::error::to_py_err)
            }

            #[pyo3(signature = (invocation_id, error_type, message, traceback=None))]
            fn store_error(
                &self,
                py: pyo3::Python<'_>,
                invocation_id: &str,
                error_type: &str,
                message: &str,
                traceback: Option<&str>,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::state_backend::StateBackendCore;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let error = rustvello_core::error::TaskError {
                    error_type: error_type.to_string(),
                    message: message.to_string(),
                    traceback: traceback.map(std::string::ToString::to_string),
                };
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(backend.store_error(&id, &error)))
                    .map_err(crate::error::to_py_err)
            }

            fn get_error(
                &self,
                py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<Option<String>> {
                use rustvello_core::state_backend::StateBackendCore;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let error = py
                    .detach(|| rt.block_on(backend.get_error(&id)))
                    .map_err(crate::error::to_py_err)?;
                Ok(error.map(|e| e.to_string()))
            }

            fn get_error_json(
                &self,
                py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<Option<String>> {
                use rustvello_core::state_backend::StateBackendCore;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let error = py
                    .detach(|| rt.block_on(backend.get_error(&id)))
                    .map_err(crate::error::to_py_err)?;
                match error {
                    Some(e) => {
                        let json = serde_json::to_string(&e).map_err(|err| {
                            pyo3::exceptions::PyValueError::new_err(err.to_string())
                        })?;
                        Ok(Some(json))
                    }
                    None => Ok(None),
                }
            }

            /// Delete every state record and every stored payload.
            fn purge(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
                use rustvello_core::state_backend::StateBackendCore;
                let backend = std::sync::Arc::clone(&self.inner);
                let payloads = std::sync::Arc::clone(&self.payloads);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| {
                    rt.block_on(async {
                        backend.purge().await?;
                        payloads.purge().await
                    })
                })
                .map_err(crate::error::to_py_err)
            }

            /// Remove every state record of one finished invocation and
            /// release its payloads (a later sweep deletes the unused ones).
            /// Returns an empty list (kept for compatibility).
            fn purge_invocation(
                &self,
                py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<Vec<String>> {
                use rustvello_core::state_backend::StateBackendCore;
                let backend = std::sync::Arc::clone(&self.inner);
                let payloads = std::sync::Arc::clone(&self.payloads);
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| {
                    rt.block_on(async {
                        backend.purge_invocation(&id).await?;
                        payloads.release(id.as_str()).await
                    })
                })
                .map(|()| Vec::new())
                .map_err(crate::error::to_py_err)
            }

            /// Delete stored payloads nobody holds and nobody used for the
            /// grace period. Returns how many were deleted.
            fn sweep_payloads(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<usize> {
                let payloads = std::sync::Arc::clone(&self.payloads);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(payloads.sweep()))
                    .map_err(crate::error::to_py_err)
            }

            // ── History ────────────────────────────────────────

            #[pyo3(signature = (
                                        invocation_id, status,
                                        runner_id=None, runner_context_id=None, message=None,
                                        sr_timestamp_us=None, history_timestamp_us=None
                                    ))]
            #[allow(clippy::too_many_arguments)]
            fn add_history(
                &self,
                py: pyo3::Python<'_>,
                invocation_id: &str,
                status: &str,
                runner_id: Option<&str>,
                runner_context_id: Option<&str>,
                message: Option<&str>,
                sr_timestamp_us: Option<i64>,
                history_timestamp_us: Option<i64>,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::state_backend::StateBackendCore;
                use rustvello_proto::identifiers::RunnerId;
                use rustvello_proto::invocation::InvocationHistory;
                use rustvello_proto::status::InvocationStatusRecord;

                let inv_id = crate::utils::parse_invocation_id(invocation_id)?;
                let parsed_status = crate::orchestrator::parse_status(status)?;
                let rid = runner_id.map(RunnerId::from_string);
                let ctx_rid = runner_context_id.map(RunnerId::from_string);

                let record = if let Some(us) = sr_timestamp_us {
                    let secs = us / 1_000_000;
                    let nanos = ((us % 1_000_000) * 1000) as u32;
                    let dt = chrono::DateTime::<chrono::Utc>::from_timestamp(secs, nanos)
                        .ok_or_else(|| {
                            pyo3::exceptions::PyValueError::new_err("invalid timestamp")
                        })?;
                    InvocationStatusRecord {
                        status: parsed_status,
                        runner_id: rid,
                        timestamp: dt,
                    }
                } else {
                    InvocationStatusRecord::new(parsed_status, rid)
                };

                let history_ts = history_timestamp_us.and_then(|us| {
                    let secs = us / 1_000_000;
                    let nanos = ((us % 1_000_000) * 1000) as u32;
                    chrono::DateTime::<chrono::Utc>::from_timestamp(secs, nanos)
                });

                let history = InvocationHistory {
                    invocation_id: inv_id,
                    status_record: record,
                    message: message.map(str::to_string),
                    runner_id: ctx_rid,
                    registered_by_inv_id: None,
                    history_timestamp: history_ts,
                };
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(backend.add_history(&history)))
                    .map_err(crate::error::to_py_err)
            }

            /// One page of what happened to a run, as JSON texts in the order of writing.
            #[pyo3(signature = (invocation_id, limit=100, after=None, newest_first=false))]
            fn list_history(
                &self,
                py: pyo3::Python<'_>,
                invocation_id: &str,
                limit: usize,
                after: Option<&str>,
                newest_first: bool,
            ) -> pyo3::PyResult<crate::pages::PyPage<String>> {
                use rustvello_core::state_backend::StateBackendCore;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let after = crate::pages::place::<rustvello_core::page::HistoryCursor>(after)?;
                let order = crate::pages::order(newest_first);
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py
                    .detach(|| {
                        rt.block_on(backend.list_history(&id, after.as_ref(), limit.into(), order))
                    })
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |entry| crate::pages::json(serde_json::to_string(entry)))
            }

            // ── Invocation retrieval ───────────────────────────

            fn get_invocation(
                &self,
                py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<String> {
                use rustvello_core::state_backend::StateBackendCore;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let inv = py
                    .detach(|| rt.block_on(backend.get_invocation(&id)))
                    .map_err(crate::error::to_py_err)?;
                serde_json::to_string(&inv)
                    .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
            }

            fn get_call(&self, py: pyo3::Python<'_>, call_id: &str) -> pyo3::PyResult<String> {
                use rustvello_core::state_backend::StateBackendCore;
                let cid = call_id
                    .parse::<rustvello_proto::identifiers::CallId>()
                    .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
                let backend = std::sync::Arc::clone(&self.inner);
                let payloads = std::sync::Arc::clone(&self.payloads);
                let rt = crate::runtime::shared_runtime()?;
                let call = py
                    .detach(|| {
                        rt.block_on(async {
                            let call = backend.get_call(&cid).await?;
                            crate::payloads::open_call(&payloads, call).await
                        })
                    })
                    .map_err(crate::error::to_py_err)?;
                serde_json::to_string(&call)
                    .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
            }

            // ── StateBackendQuery ──────────────────────────────

            /// One page of the runs that this one submitted itself, the last one first, each
            /// the JSON text that `get_invocation` gives.
            #[pyo3(signature = (parent_invocation_id, limit=100, after=None))]
            fn list_child_invocations(
                &self,
                py: pyo3::Python<'_>,
                parent_invocation_id: &str,
                limit: usize,
                after: Option<&str>,
            ) -> pyo3::PyResult<crate::pages::PyPage<String>> {
                use rustvello_core::state_backend::StateBackendQuery;
                let of = rustvello_core::page::RunsOf::Parent(
                    crate::utils::parse_invocation_id(parent_invocation_id)?,
                );
                let after = crate::pages::place::<rustvello_core::page::RunCursor>(after)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py
                    .detach(|| {
                        rt.block_on(backend.list_related(&of, after.as_ref(), limit.into()))
                    })
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |run| crate::pages::json(serde_json::to_string(run)))
            }

            fn store_workflow_run(
                &self,
                py: pyo3::Python<'_>,
                workflow_json: &str,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::state_backend::StateBackendQuery;
                use rustvello_proto::invocation::WorkflowIdentity;
                let wf: WorkflowIdentity = serde_json::from_str(workflow_json)
                    .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(backend.store_workflow_run(&wf)))
                    .map_err(crate::error::to_py_err)
            }

            /// One page of the workflow types, by id.
            #[pyo3(signature = (limit=100, after=None))]
            fn workflow_types(
                &self,
                py: pyo3::Python<'_>,
                limit: usize,
                after: Option<&str>,
            ) -> pyo3::PyResult<crate::pages::PyPage<String>> {
                use rustvello_core::state_backend::StateBackendQuery;
                let after = crate::pages::place::<rustvello_proto::identifiers::TaskId>(after)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py
                    .detach(|| {
                        rt.block_on(backend.workflow_types(after.as_ref(), limit.into()))
                    })
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |task| Ok(task.to_string()))
            }

            /// One page of the runs of a workflow type, the last started first, as JSON texts of
            /// their identity.
            #[pyo3(signature = (task_module, task_name, limit=100, after=None))]
            fn list_workflow_runs(
                &self,
                py: pyo3::Python<'_>,
                task_module: &str,
                task_name: &str,
                limit: usize,
                after: Option<&str>,
            ) -> pyo3::PyResult<crate::pages::PyPage<String>> {
                use rustvello_core::state_backend::StateBackendQuery;
                let task_id = crate::utils::parse_task_id("python", task_module, task_name)?;
                let after =
                    crate::pages::place::<rustvello_core::page::WorkflowRunCursor>(after)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py
                    .detach(|| {
                        rt.block_on(backend.list_workflow_runs(&task_id, after.as_ref(), limit.into()))
                    })
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |run| crate::pages::json(serde_json::to_string(&run.workflow)))
            }

            fn set_workflow_data(
                &self,
                py: pyo3::Python<'_>,
                workflow_invocation_id: &str,
                key: &str,
                value: &str,
            ) -> pyo3::PyResult<()> {
                let id = crate::utils::parse_invocation_id(workflow_invocation_id)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let payloads = std::sync::Arc::clone(&self.payloads);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| {
                    rt.block_on(crate::payloads::set_workflow_data(
                        backend.as_ref(),
                        &payloads,
                        &id,
                        key,
                        value,
                    ))
                })
                .map_err(crate::error::to_py_err)
            }

            fn get_workflow_data(
                &self,
                py: pyo3::Python<'_>,
                workflow_invocation_id: &str,
                key: &str,
            ) -> pyo3::PyResult<Option<String>> {
                use rustvello_core::state_backend::StateBackendQuery;
                let id = crate::utils::parse_invocation_id(workflow_invocation_id)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let payloads = std::sync::Arc::clone(&self.payloads);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| {
                    rt.block_on(async {
                        let value = backend.get_workflow_data(&id, key).await?;
                        crate::payloads::open_optional(&payloads, value).await
                    })
                })
                .map_err(crate::error::to_py_err)
            }

            /// One page of the members of a workflow, the last submitted first, each the JSON
            /// text that `get_invocation` gives.
            #[pyo3(signature = (workflow_id, limit=100, after=None))]
            fn list_workflow_invocations(
                &self,
                py: pyo3::Python<'_>,
                workflow_id: &str,
                limit: usize,
                after: Option<&str>,
            ) -> pyo3::PyResult<crate::pages::PyPage<String>> {
                use rustvello_core::state_backend::StateBackendQuery;
                let of = rustvello_core::page::RunsOf::Workflow(
                    crate::utils::parse_invocation_id(workflow_id)?,
                );
                let after = crate::pages::place::<rustvello_core::page::RunCursor>(after)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py
                    .detach(|| {
                        rt.block_on(backend.list_related(&of, after.as_ref(), limit.into()))
                    })
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |run| crate::pages::json(serde_json::to_string(run)))
            }

            fn store_app_info(
                &self,
                py: pyo3::Python<'_>,
                app_id: &str,
                info_json: &str,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::state_backend::StateBackendQuery;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(backend.store_app_info(app_id, info_json)))
                    .map_err(crate::error::to_py_err)
            }

            fn get_app_info(
                &self,
                py: pyo3::Python<'_>,
                app_id: &str,
            ) -> pyo3::PyResult<Option<String>> {
                use rustvello_core::state_backend::StateBackendQuery;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(backend.get_app_info(app_id)))
                    .map_err(crate::error::to_py_err)
            }

            fn get_all_app_infos(
                &self,
                py: pyo3::Python<'_>,
            ) -> pyo3::PyResult<Vec<(String, String)>> {
                use rustvello_core::state_backend::StateBackendQuery;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(backend.get_all_app_infos()))
                    .map_err(crate::error::to_py_err)
            }

            // ── StateBackendRunner ─────────────────────────────

            #[pyo3(signature = (
                                        runner_id, runner_cls, pid, hostname, thread_id,
                                        runner_language="rust",
                                        executor_kind="tokio",
                                        parent_runner_id=None, parent_runner_cls=None
                                    ))]
            #[allow(clippy::too_many_arguments)]
            fn store_runner_context(
                &self,
                py: pyo3::Python<'_>,
                runner_id: &str,
                runner_cls: &str,
                pid: u32,
                hostname: &str,
                thread_id: u64,
                runner_language: &str,
                executor_kind: &str,
                parent_runner_id: Option<&str>,
                parent_runner_cls: Option<&str>,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::state_backend::StateBackendRunner;
                let ctx = rustvello_core::state_backend::StoredRunnerContext {
                    runner_cls: runner_cls.to_string(),
                    runner_language: runner_language
                        .parse::<rustvello_proto::identifiers::TaskLanguage>()
                        .map_err(|error| {
                            pyo3::exceptions::PyValueError::new_err(error.to_string())
                        })?,
                    executor_kind: executor_kind
                        .parse::<rustvello_proto::identifiers::ExecutorKind>()
                        .map_err(|error| {
                            pyo3::exceptions::PyValueError::new_err(error.to_string())
                        })?,
                    runner_id: runner_id.to_string(),
                    pid,
                    hostname: hostname.to_string(),
                    thread_id,
                    started_at: chrono::Utc::now(),
                    parent_runner_id: parent_runner_id.map(str::to_string),
                    parent_runner_cls: parent_runner_cls.map(str::to_string),
                };
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(backend.store_runner_context(&ctx)))
                    .map_err(crate::error::to_py_err)
            }

            fn get_runner_context(
                &self,
                py: pyo3::Python<'_>,
                runner_id: &str,
            ) -> pyo3::PyResult<Option<String>> {
                use rustvello_core::state_backend::StateBackendRunner;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let ctx = py
                    .detach(|| rt.block_on(backend.get_runner_context(runner_id)))
                    .map_err(crate::error::to_py_err)?;
                match ctx {
                    Some(c) => {
                        let json = serde_json::to_string(&c).map_err(|e| {
                            pyo3::exceptions::PyValueError::new_err(e.to_string())
                        })?;
                        Ok(Some(json))
                    }
                    None => Ok(None),
                }
            }

            /// One page of the stored runners, by id, as JSON texts: those inside `parent`,
            /// those whose id starts with `id_prefix`, or all.
            #[pyo3(signature = (parent=None, id_prefix=None, limit=100, after=None))]
            fn list_runner_contexts(
                &self,
                py: pyo3::Python<'_>,
                parent: Option<String>,
                id_prefix: Option<String>,
                limit: usize,
                after: Option<&str>,
            ) -> pyo3::PyResult<crate::pages::PyPage<String>> {
                use rustvello_core::state_backend::StateBackendRunner;
                let filter = rustvello_core::page::RunnerFilter { parent, id_prefix };
                let after = after.map(rustvello_proto::identifiers::RunnerId::from);
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py
                    .detach(|| {
                        rt.block_on(backend.list_runner_contexts(
                            &filter,
                            after.as_ref(),
                            limit.into(),
                        ))
                    })
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |runner| {
                    crate::pages::json(serde_json::to_string(runner))
                })
            }

            /// One page of the attempts that a runner began, the last one first, as JSON texts
            /// of the history entries.
            #[pyo3(signature = (runner_id, limit=100, after=None))]
            fn list_attempts(
                &self,
                py: pyo3::Python<'_>,
                runner_id: &str,
                limit: usize,
                after: Option<&str>,
            ) -> pyo3::PyResult<crate::pages::PyPage<String>> {
                use rustvello_core::state_backend::StateBackendRunner;
                let after = crate::pages::place::<rustvello_core::page::HistoryCursor>(after)?;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py
                    .detach(|| {
                        rt.block_on(backend.list_attempts(runner_id, after.as_ref(), limit.into()))
                    })
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |entry| crate::pages::json(serde_json::to_string(entry)))
            }

            /// How many attempts a runner began, and whether that is exact: a count stops
            /// at `most`.
            #[pyo3(signature = (runner_id, most=10_000))]
            fn count_attempts(
                &self,
                py: pyo3::Python<'_>,
                runner_id: &str,
                most: u64,
            ) -> pyo3::PyResult<(u64, bool)> {
                use rustvello_core::state_backend::StateBackendRunner;
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(backend.count_attempts(runner_id, most)))
                    .map(crate::pages::count)
                    .map_err(crate::error::to_py_err)
            }

            /// One page of what happened to all runs between two times, in seconds since
            /// 1970, both included, as JSON texts.
            #[pyo3(signature = (start_ts, end_ts, limit=100, after=None, newest_first=false))]
            fn history_page(
                &self,
                py: pyo3::Python<'_>,
                start_ts: f64,
                end_ts: f64,
                limit: usize,
                after: Option<&str>,
                newest_first: bool,
            ) -> pyo3::PyResult<crate::pages::PyPage<String>> {
                use rustvello_core::state_backend::StateBackendRunner;
                let range = rustvello_core::page::TimeRange::new(
                    crate::pages::moment(start_ts)?,
                    crate::pages::moment(end_ts)?,
                );
                let after = crate::pages::place::<rustvello_core::page::HistoryCursor>(after)?;
                let order = crate::pages::order(newest_first);
                let backend = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py
                    .detach(|| {
                        rt.block_on(backend.history_page(range, after.as_ref(), limit.into(), order))
                    })
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |entry| crate::pages::json(serde_json::to_string(entry)))
            }

        }
    };
}
