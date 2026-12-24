//! PyO3 bindings for stored joins (group, chain, chord).
//!
//! The Python layer (`rustvello.canvas`) builds on these four calls.

use pyo3::prelude::*;
use std::collections::BTreeMap;
use std::sync::Arc;

use rustvello::app::JoinStepSpec;
use rustvello::orchestration::JoinOutcome;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::join::{JoinFailurePolicy, JoinId};

use super::PyRustvello;
use crate::error::to_py_err;
use crate::identifiers::PyInvocationId;
use crate::runtime::shared_runtime;
use crate::utils::{parse_invocation_id, parse_task_id};

/// One step as Python passes it:
/// (language, module, name, kwargs, arg_name, single_result).
type PyJoinStep = (
    String,
    String,
    String,
    BTreeMap<String, String>,
    String,
    bool,
);

#[pymethods]
impl PyRustvello {
    /// Store a join of `members` (invocation ids); `steps[0]` is the callback
    /// and later steps form a chain. Returns `(join_id, final_invocation_id)`.
    #[pyo3(signature = (members, steps, on_member_failure="fail"))]
    fn create_join(
        &self,
        py: Python<'_>,
        members: Vec<String>,
        steps: Vec<PyJoinStep>,
        on_member_failure: &str,
    ) -> PyResult<(String, PyInvocationId)> {
        let _running = crate::running::adopt(py);
        let policy: JoinFailurePolicy = on_member_failure
            .parse()
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        let members = members
            .iter()
            .map(|id| parse_invocation_id(id))
            .collect::<PyResult<Vec<_>>>()?;
        let mut specs = Vec::with_capacity(steps.len());
        for (language, module, name, kwargs, arg_name, single_result) in steps {
            let mut spec = JoinStepSpec::new(parse_task_id(&language, &module, &name)?, arg_name);
            spec.kwargs = SerializedArguments::from_inline(kwargs);
            spec.single_result = single_result;
            specs.push(spec);
        }
        let app = Arc::clone(&self.inner);
        let handle = py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.create_join(members, specs, policy).await
                })
                .map_err(to_py_err)
        })?;
        Ok((
            handle.join_id().to_string(),
            PyInvocationId {
                inner: handle.invocation_id().clone(),
            },
        ))
    }

    /// Where a join (or a chain, from its first link) stands:
    /// `("waiting", None, None)`, `("submitted", callback_id, None)` or
    /// `("failed", member_id, member_status)`.
    fn join_outcome(
        &self,
        py: Python<'_>,
        join_id: &str,
    ) -> PyResult<(String, Option<String>, Option<String>)> {
        let join_id = JoinId::from_string(join_id.to_owned());
        let app = Arc::clone(&self.inner);
        let outcome = py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.join_outcome(&join_id).await
                })
                .map_err(to_py_err)
        })?;
        Ok(match outcome {
            JoinOutcome::Submitted(id) => ("submitted".into(), Some(id.to_string()), None),
            JoinOutcome::Failed { member, status, .. } => (
                "failed".into(),
                Some(member.to_string()),
                status.map(|s| s.to_string()),
            ),
            _ => ("waiting".into(), None, None),
        })
    }

    /// The first stored join that waits on this invocation, or `None`.
    fn join_of_member(&self, py: Python<'_>, invocation_id: &str) -> PyResult<Option<String>> {
        let invocation_id = parse_invocation_id(invocation_id)?;
        let app = Arc::clone(&self.inner);
        py.detach(|| {
            shared_runtime()?
                .block_on(async {
                    let app = app.lock().await;
                    app.join_of_member(&invocation_id).await
                })
                .map(|join| join.map(|id| id.to_string()))
                .map_err(to_py_err)
        })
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
