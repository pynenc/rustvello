//! PyO3 binding for `then` and `when_all`; the Python layer is `rustvello.then`.

use pyo3::prelude::*;
use std::collections::BTreeMap;
use std::sync::Arc;

use rustvello::app::JoinStepSpec;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::join::JoinFailurePolicy;

use super::PyRustvello;
use crate::error::to_py_err;
use crate::identifiers::PyInvocationId;
use crate::runtime::shared_runtime;
use crate::utils::{parse_invocation_id, parse_task_id};

/// One step as Python passes it: (language, module, name, kwargs, arg_name).
type PyJoinStep = (String, String, String, BTreeMap<String, String>, String);

#[pymethods]
impl PyRustvello {
    /// Store `steps` to run one after the other once `runs` have ended. The first
    /// gets the result of the one run, or the list of results with `as_list`.
    /// Returns the invocation id of the last step.
    fn create_join(
        &self,
        py: Python<'_>,
        runs: Vec<String>,
        steps: Vec<PyJoinStep>,
        as_list: bool,
        on_failure: &str,
    ) -> PyResult<PyInvocationId> {
        let _running = crate::running::adopt(py);
        let policy: JoinFailurePolicy = on_failure
            .parse()
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        let runs = runs
            .iter()
            .map(|id| parse_invocation_id(id))
            .collect::<PyResult<Vec<_>>>()?;
        let mut specs = Vec::with_capacity(steps.len());
        for (language, module, name, kwargs, arg_name) in steps {
            let mut spec = JoinStepSpec::new(parse_task_id(&language, &module, &name)?);
            spec.kwargs = SerializedArguments::from_inline(kwargs);
            spec.arg_name = Some(arg_name);
            specs.push(spec);
        }
        let app = Arc::clone(&self.inner);
        let last = py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.create_join(runs, specs, as_list, policy).await
                })
                .map_err(to_py_err)
        })?;
        Ok(PyInvocationId { inner: last })
    }

    /// Complete open joins whose members are all final; returns how many
    /// it finished. Workers do this in every recovery pass.
    fn sweep_joins(&self, py: Python<'_>) -> PyResult<u32> {
        let app = Arc::clone(&self.inner);
        py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.sweep_joins().await
                })
                .map_err(to_py_err)
        })
    }
}
