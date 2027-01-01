/// Generates all trait-forwarding `#[pymethods]` for a PyO3 orchestrator wrapper.
///
/// The target type must have an `inner` field that dereferences to a type
/// implementing `OrchestratorStatus + OrchestratorConcurrency + OrchestratorBlocking + OrchestratorQuery + OrchestratorRecovery`.
///
/// Each backend keeps its own `#[new]` constructor in a separate
/// `#[pymethods]` block. This macro generates the other methods. Lists come in
/// pages, see [`crate::pages`].
macro_rules! impl_py_orchestrator {
    ($py_type:ty) => {
        #[pyo3::pymethods]
        impl $py_type {
            // ─── OrchestratorStatus: Status ───────────────────────────

            fn get_invocation_status(
                &self, py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<(String, Option<String>, f64)> {
                use rustvello_core::orchestrator::OrchestratorStatus;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let record = py.detach(|| rt.block_on(orch.get_invocation_status(&id)))
                    .map_err(crate::error::to_py_err)?;
                Ok((
                    record.status.to_string(),
                    record.runner_id.map(|r| r.as_str().to_string()),
                    record.timestamp.timestamp() as f64
                        + record.timestamp.timestamp_subsec_nanos() as f64 / 1_000_000_000.0,
                ))
            }

            #[pyo3(signature = (invocation_id, status, runner_id=None))]
            fn set_invocation_status(
                &self, py: pyo3::Python<'_>,
                invocation_id: &str,
                status: &str,
                runner_id: Option<&str>,
            ) -> pyo3::PyResult<(String, Option<String>, f64)> {
                use rustvello_core::orchestrator::OrchestratorStatus;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let new_status = crate::orchestrator::parse_status(status)?;
                let rid = runner_id
                    .map(rustvello_proto::identifiers::RunnerId::from_string);
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let record = py.detach(|| rt.block_on(orch.set_invocation_status(&id, new_status, rid.as_ref())))
                    .map_err(crate::error::to_py_err)?;
                Ok((
                    record.status.to_string(),
                    record.runner_id.map(|r| r.as_str().to_string()),
                    record.timestamp.timestamp() as f64
                        + record.timestamp.timestamp_subsec_nanos() as f64 / 1_000_000_000.0,
                ))
            }

            // ─── OrchestratorBlocking: Waiting ──────────────────────────

            fn set_waiting_for(
                &self, py: pyo3::Python<'_>,
                waiter: &str,
                waited_on: &str,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::orchestrator::OrchestratorBlocking;
                let waiter_id = crate::utils::parse_invocation_id(waiter)?;
                let waited_on_id = crate::utils::parse_invocation_id(waited_on)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.set_waiting_for(&waiter_id, &waited_on_id)))
                    .map_err(crate::error::to_py_err)
            }

            /// Whether any run waits for this one.
            fn has_waiters(
                &self, py: pyo3::Python<'_>,
                waited_on: &str,
            ) -> pyo3::PyResult<bool> {
                use rustvello_core::orchestrator::OrchestratorBlocking;
                let id = crate::utils::parse_invocation_id(waited_on)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.has_waiters(&id)))
                    .map_err(crate::error::to_py_err)
            }

            /// One page of the runs that wait for this one, by id.
            #[pyo3(signature = (waited_on, limit=100, after=None))]
            fn list_waiters(
                &self, py: pyo3::Python<'_>,
                waited_on: &str,
                limit: usize,
                after: Option<&str>,
            ) -> pyo3::PyResult<crate::pages::PyPage<String>> {
                use rustvello_core::orchestrator::OrchestratorBlocking;
                let id = crate::utils::parse_invocation_id(waited_on)?;
                let after = after.map(crate::utils::parse_invocation_id).transpose()?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py.detach(|| rt.block_on(orch.list_waiters(&id, after.as_ref(), limit.into())))
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |id| Ok(id.to_string()))
            }

            /// Nobody waits for this run any more.
            fn clear_waiters(
                &self, py: pyo3::Python<'_>,
                completed: &str,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::orchestrator::OrchestratorBlocking;
                let id = crate::utils::parse_invocation_id(completed)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.clear_waiters(&id)))
                    .map_err(crate::error::to_py_err)
            }

            // ─── OrchestratorStatus: Registration ─────────────────────

            fn register_invocation(
                &self, py: pyo3::Python<'_>,
                task_module: &str,
                task_name: &str,
                serialized_arguments: std::collections::BTreeMap<String, String>,
            ) -> pyo3::PyResult<String> {
                use rustvello_core::orchestrator::OrchestratorStatus;
                let task_id = rustvello_proto::identifiers::TaskId::try_for_language(rustvello_proto::identifiers::TaskLanguage::Python,
                    task_module, task_name,
                )
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
                let mut args = rustvello_proto::call::SerializedArguments::new();
                for (k, v) in serialized_arguments {
                    args.insert(k, v);
                }
                let call = rustvello_proto::call::CallDTO::new(task_id, args);
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let inv_id = py.detach(|| rt.block_on(orch.register_invocation(&call)))
                    .map_err(crate::error::to_py_err)?;
                Ok(inv_id.as_str().to_string())
            }

            #[pyo3(signature = (invocation_id, task_module, task_name, serialized_arguments, runner_id=None))]
            fn register_invocation_with_id(
                &self, py: pyo3::Python<'_>,
                invocation_id: &str,
                task_module: &str,
                task_name: &str,
                serialized_arguments: std::collections::BTreeMap<String, String>,
                runner_id: Option<&str>,
            ) -> pyo3::PyResult<(String, Option<String>, f64)> {
                use rustvello_core::orchestrator::OrchestratorStatus;
                let inv_id = crate::utils::parse_invocation_id(invocation_id)?;
                let task_id = rustvello_proto::identifiers::TaskId::try_for_language(rustvello_proto::identifiers::TaskLanguage::Python,
                    task_module, task_name,
                )
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
                let mut args = rustvello_proto::call::SerializedArguments::new();
                for (k, v) in serialized_arguments {
                    args.insert(k, v);
                }
                let call = rustvello_proto::call::CallDTO::new(task_id, args);
                let rid = runner_id
                    .map(rustvello_proto::identifiers::RunnerId::from_string);
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let record = py.detach(|| rt.block_on(orch.register_invocation_with_id(
                        &inv_id, &call, rid.as_ref(),
                    )))
                    .map_err(crate::error::to_py_err)?;
                Ok((
                    record.status.to_string(),
                    record.runner_id.map(|r| r.as_str().to_string()),
                    record.timestamp.timestamp() as f64
                        + record.timestamp.timestamp_subsec_nanos() as f64 / 1_000_000_000.0,
                ))
            }

            // ─── OrchestratorStatus: Retries ──────────────────────────

            fn increment_invocation_retries(
                &self, py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<u32> {
                use rustvello_core::orchestrator::OrchestratorStatus;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.increment_invocation_retries(&id)))
                    .map_err(crate::error::to_py_err)
            }

            fn get_invocation_retries(
                &self, py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<u32> {
                use rustvello_core::orchestrator::OrchestratorStatus;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.get_invocation_retries(&id)))
                    .map_err(crate::error::to_py_err)
            }

            // ─── OrchestratorStatus: Removal & purge ──────────────────

            fn remove_invocation(
                &self, py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::orchestrator::OrchestratorStatus;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.remove_invocation(&id)))
                    .map_err(crate::error::to_py_err)
            }

            fn purge(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
                use rustvello_core::orchestrator::OrchestratorStatus;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.purge()))
                    .map_err(crate::error::to_py_err)
            }

            // ─── OrchestratorConcurrency: Concurrency control ──────────────

            #[pyo3(signature = (task_module, task_name, task_config_json, cc_args=None))]
            fn check_running_concurrency(
                &self, py: pyo3::Python<'_>,
                task_module: &str,
                task_name: &str,
                task_config_json: &str,
                cc_args: Option<std::collections::BTreeMap<String, String>>,
            ) -> pyo3::PyResult<bool> {
                use rustvello_core::orchestrator::OrchestratorConcurrency;
                let task_id = rustvello_proto::identifiers::TaskId::try_for_language(rustvello_proto::identifiers::TaskLanguage::Python,
                    task_module, task_name,
                )
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
                let config: rustvello_proto::config::TaskConfig =
                    serde_json::from_str(task_config_json).map_err(|e| {
                        pyo3::exceptions::PyValueError::new_err(e.to_string())
                    })?;
                let args = cc_args.map(|m| {
                    let mut sa = rustvello_proto::call::SerializedArguments::new();
                    for (k, v) in m {
                        sa.insert(k, v);
                    }
                    sa
                });
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.check_running_concurrency(
                        &task_id, &config, args.as_ref(),
                    )))
                    .map_err(crate::error::to_py_err)
            }

            #[pyo3(signature = (invocation_id, task_module, task_name, cc_args=None))]
            fn index_for_concurrency_control(
                &self, py: pyo3::Python<'_>,
                invocation_id: &str,
                task_module: &str,
                task_name: &str,
                cc_args: Option<std::collections::BTreeMap<String, String>>,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::orchestrator::OrchestratorConcurrency;
                let inv_id = crate::utils::parse_invocation_id(invocation_id)?;
                let task_id = rustvello_proto::identifiers::TaskId::try_for_language(rustvello_proto::identifiers::TaskLanguage::Python,
                    task_module, task_name,
                )
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
                let args = cc_args.map(|m| {
                    let mut sa = rustvello_proto::call::SerializedArguments::new();
                    for (k, v) in m {
                        sa.insert(k, v);
                    }
                    sa
                });
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.index_for_concurrency_control(
                        &inv_id, &task_id, args.as_ref(),
                    )))
                    .map_err(crate::error::to_py_err)
            }

            fn remove_from_concurrency_index(
                &self, py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::orchestrator::OrchestratorConcurrency;
                let inv_id = crate::utils::parse_invocation_id(invocation_id)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.remove_from_concurrency_index(&inv_id)))
                    .map_err(crate::error::to_py_err)
            }

            // ─── OrchestratorStatus: Auto-purge ───────────────────────

            fn schedule_auto_purge(
                &self, py: pyo3::Python<'_>,
                invocation_id: &str,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::orchestrator::OrchestratorStatus;
                let id = crate::utils::parse_invocation_id(invocation_id)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.schedule_auto_purge(&id)))
                    .map_err(crate::error::to_py_err)
            }

            fn run_auto_purge(
                &self, py: pyo3::Python<'_>,
                max_age_secs: u64,
            ) -> pyo3::PyResult<Vec<String>> {
                use rustvello_core::orchestrator::OrchestratorStatus;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let ids = py.detach(|| rt.block_on(orch.run_auto_purge(max_age_secs)))
                    .map_err(crate::error::to_py_err)?;
                Ok(ids.into_iter().map(|id| id.as_str().to_string()).collect())
            }

            // ─── OrchestratorQuery ──────────────────────────────────

            /// One page of the runs that fit, the last submitted first. Times are
            /// seconds since 1970.
            #[pyo3(signature = (task_module=None, task_name=None, statuses=None, call_id=None, limit=100, after=None))]
            #[allow(clippy::too_many_arguments)]
            fn list_runs<'py>(
                &self,
                py: pyo3::Python<'py>,
                task_module: Option<&str>,
                task_name: Option<&str>,
                statuses: Option<Vec<String>>,
                call_id: Option<&str>,
                limit: usize,
                after: Option<&str>,
            ) -> pyo3::PyResult<crate::pages::PyPage<pyo3::Bound<'py, pyo3::types::PyDict>>> {
                use rustvello_core::orchestrator::OrchestratorQuery;
                let filter = crate::pages::run_filter(
                    task_module, task_name, statuses.as_deref(), call_id,
                )?;
                let after = crate::pages::place::<rustvello_core::page::RunCursor>(after)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py.detach(|| rt.block_on(orch.list_runs(&filter, after.as_ref(), limit.into())))
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |run| {
                    let line = pyo3::types::PyDict::new(py);
                    line.set_item("invocation_id", run.invocation_id.as_str())?;
                    line.set_item("task_id", run.task_id.to_string())?;
                    line.set_item("call_id", run.call_id.to_string())?;
                    line.set_item("status", run.status.to_string())?;
                    line.set_item("since", crate::pages::epoch(run.since))?;
                    line.set_item(
                        "runner_id",
                        run.runner_id.as_ref().map(rustvello_proto::identifiers::RunnerId::as_str),
                    )?;
                    line.set_item("submitted", crate::pages::epoch(run.submitted))?;
                    Ok(line)
                })
            }

            /// How many runs fit, and whether that is exact: a count stops at `most`.
            #[pyo3(signature = (task_module=None, task_name=None, statuses=None, call_id=None, most=10_000))]
            fn count_runs(
                &self, py: pyo3::Python<'_>,
                task_module: Option<&str>,
                task_name: Option<&str>,
                statuses: Option<Vec<String>>,
                call_id: Option<&str>,
                most: u64,
            ) -> pyo3::PyResult<(u64, bool)> {
                use rustvello_core::orchestrator::OrchestratorQuery;
                let filter = crate::pages::run_filter(
                    task_module, task_name, statuses.as_deref(), call_id,
                )?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.count_runs(&filter, most)))
                    .map(crate::pages::count)
                    .map_err(crate::error::to_py_err)
            }

            fn filter_by_status(
                &self, py: pyo3::Python<'_>,
                invocation_ids: Vec<String>,
                statuses: Vec<String>,
            ) -> pyo3::PyResult<Vec<String>> {
                use rustvello_core::orchestrator::OrchestratorQuery;
                let ids: Vec<_> = invocation_ids
                    .iter()
                    .map(|s| crate::utils::parse_invocation_id(s))
                    .collect::<pyo3::PyResult<_>>()?;
                let parsed_statuses: Vec<rustvello_proto::status::InvocationStatus> =
                    statuses
                        .iter()
                        .map(|s| crate::orchestrator::parse_status(s))
                        .collect::<pyo3::PyResult<_>>()?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let filtered = py.detach(|| rt.block_on(orch.filter_by_status(&ids, &parsed_statuses)))
                    .map_err(crate::error::to_py_err)?;
                Ok(filtered.into_iter().map(|id| id.as_str().to_string()).collect())
            }

            #[pyo3(signature = (max_num=100))]
            fn get_blocking_invocations(
                &self, py: pyo3::Python<'_>,
                max_num: usize,
            ) -> pyo3::PyResult<Vec<String>> {
                use rustvello_core::orchestrator::OrchestratorQuery;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let ids = py.detach(|| rt.block_on(orch.get_blocking_invocations(max_num)))
                    .map_err(crate::error::to_py_err)?;
                Ok(ids.into_iter().map(|id| id.as_str().to_string()).collect())
            }

            /// The run submitted first among those of this task that are in one of these
            /// statuses and, with `cc_args`, have these arguments.
            #[pyo3(signature = (task_module, task_name, statuses, cc_args=None))]
            fn find_existing(
                &self, py: pyo3::Python<'_>,
                task_module: &str,
                task_name: &str,
                statuses: Vec<String>,
                cc_args: Option<std::collections::BTreeMap<String, String>>,
            ) -> pyo3::PyResult<Option<String>> {
                use rustvello_core::orchestrator::OrchestratorQuery;
                let task_id = crate::utils::parse_task_id("python", task_module, task_name)?;
                let statuses = crate::pages::statuses(&statuses)?;
                let args = cc_args.map(|m| {
                    let mut sa = rustvello_proto::call::SerializedArguments::new();
                    for (k, v) in m {
                        sa.insert(k, v);
                    }
                    sa
                });
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let found = py.detach(|| rt.block_on(orch.find_existing(
                        &task_id,
                        args.as_ref(),
                        &statuses,
                    )))
                    .map_err(crate::error::to_py_err)?;
                Ok(found.map(|id| id.to_string()))
            }

            // ─── OrchestratorRecovery ───────────────────────────────

            #[pyo3(signature = (runner_id, can_run_atomic_service=false))]
            fn register_heartbeat(
                &self, py: pyo3::Python<'_>,
                runner_id: &str,
                can_run_atomic_service: bool,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::orchestrator::OrchestratorRecovery;
                let rid = rustvello_proto::identifiers::RunnerId::from_string(runner_id);
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.register_heartbeat(&rid, can_run_atomic_service)))
                    .map_err(crate::error::to_py_err)
            }

            /// One page of the runs that need a recovery, those longest in `status` first:
            /// `RUNNING` ones whose runner gave no sign of life for `older_seconds`, or
            /// `PENDING` and recovering ones that are in it for longer.
            #[pyo3(signature = (status, older_seconds, limit=100, after=None))]
            fn stale_runs(
                &self, py: pyo3::Python<'_>,
                status: &str,
                older_seconds: f64,
                limit: usize,
                after: Option<&str>,
            ) -> pyo3::PyResult<crate::pages::PyPage<String>> {
                use rustvello_core::orchestrator::OrchestratorRecovery;
                let status = crate::orchestrator::parse_status(status)?;
                let older = crate::pages::seconds(older_seconds)?;
                let after = crate::pages::place::<rustvello_core::page::SinceCursor>(after)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py.detach(|| rt.block_on(orch.stale_runs(status, older, after.as_ref(), limit.into())))
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |run| Ok(run.invocation_id.to_string()))
            }

            /// One page of the runners with a sign of life in the last
            /// `seen_within_seconds`, by id.
            #[pyo3(signature = (seen_within_seconds, can_run_atomic_service=None, limit=100, after=None))]
            fn list_active_runners<'py>(
                &self,
                py: pyo3::Python<'py>,
                seen_within_seconds: f64,
                can_run_atomic_service: Option<bool>,
                limit: usize,
                after: Option<&str>,
            ) -> pyo3::PyResult<crate::pages::PyPage<pyo3::Bound<'py, pyo3::types::PyDict>>> {
                use rustvello_core::orchestrator::OrchestratorRecovery;
                let filter = rustvello_core::page::ActiveRunnerFilter {
                    seen_within: crate::pages::seconds(seen_within_seconds)?,
                    can_run_atomic_service,
                };
                let after = after.map(rustvello_proto::identifiers::RunnerId::from);
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py.detach(|| rt.block_on(orch.list_active_runners(&filter, after.as_ref(), limit.into())))
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |runner| {
                    let line = pyo3::types::PyDict::new(py);
                    line.set_item("runner_id", runner.runner_id.as_str())?;
                    line.set_item("creation_time", runner.creation_time.to_rfc3339())?;
                    line.set_item("last_heartbeat", runner.last_heartbeat.to_rfc3339())?;
                    line.set_item("can_run_atomic_service", runner.can_run_atomic_service)?;
                    line.set_item(
                        "last_service_start",
                        runner.last_service_start.map(|at| at.to_rfc3339()),
                    )?;
                    line.set_item(
                        "last_service_end",
                        runner.last_service_end.map(|at| at.to_rfc3339()),
                    )?;
                    Ok(line)
                })
            }

            fn record_atomic_service_execution(
                &self, py: pyo3::Python<'_>,
                runner_id: &str,
                start_ts: f64,
                end_ts: f64,
            ) -> pyo3::PyResult<()> {
                use rustvello_core::orchestrator::OrchestratorRecovery;
                use chrono::{DateTime, Utc};
                let rid = rustvello_proto::identifiers::RunnerId::from_string(runner_id);
                let start_secs = start_ts as i64;
                let start_nanos =
                    ((start_ts - start_secs as f64) * 1_000_000_000.0) as u32;
                let start = DateTime::<Utc>::from_timestamp(start_secs, start_nanos)
                    .ok_or_else(|| {
                        pyo3::exceptions::PyValueError::new_err("invalid start timestamp")
                    })?;
                let end_secs = end_ts as i64;
                let end_nanos =
                    ((end_ts - end_secs as f64) * 1_000_000_000.0) as u32;
                let end = DateTime::<Utc>::from_timestamp(end_secs, end_nanos)
                    .ok_or_else(|| {
                        pyo3::exceptions::PyValueError::new_err("invalid end timestamp")
                    })?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(orch.record_atomic_service_execution(&rid, start, end)))
                    .map_err(crate::error::to_py_err)
            }

            /// One page of the turns of the atomic service, of all runners or of one, the
            /// last one first.
            #[pyo3(signature = (runner_id=None, limit=100, after=None))]
            fn service_turns<'py>(
                &self,
                py: pyo3::Python<'py>,
                runner_id: Option<&str>,
                limit: usize,
                after: Option<&str>,
            ) -> pyo3::PyResult<crate::pages::PyPage<pyo3::Bound<'py, pyo3::types::PyDict>>> {
                use rustvello_core::orchestrator::OrchestratorRecovery;
                let runner = runner_id.map(rustvello_proto::identifiers::RunnerId::from);
                let after = crate::pages::place::<rustvello_core::page::TurnCursor>(after)?;
                let orch = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                let page = py.detach(|| rt.block_on(orch.service_turns(runner.as_ref(), after.as_ref(), limit.into())))
                    .map_err(crate::error::to_py_err)?;
                crate::pages::page(page, |turn| {
                    let line = pyo3::types::PyDict::new(py);
                    line.set_item("runner_id", turn.runner_id.as_str())?;
                    line.set_item("start_time", crate::pages::epoch(turn.start))?;
                    line.set_item("end_time", crate::pages::epoch(turn.end))?;
                    Ok(line)
                })
            }
        }
    };
}
