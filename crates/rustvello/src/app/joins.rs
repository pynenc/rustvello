//! Group, chain and chord: callbacks that run when invocations finish,
//! with no worker waiting for them.
//!
//! ```rust,no_run
//! # use rustvello::prelude::*;
//! # async fn example(app: &RustvelloApp, a: InvocationId, b: InvocationId) -> RustvelloResult<()> {
//! // chord: `shop.total(results=[a, b])` once a and b are final
//! let total = app
//!     .group([a.clone(), b])
//!     .then(&TaskId::new("shop", "total"))
//!     .submit()
//!     .await?;
//! let raw_json = total.result(app, std::time::Duration::from_secs(30)).await?;
//!
//! // chain: send_receipt(result=total(result=<a's result>))
//! let receipt = app
//!     .chain(a)
//!     .then(&TaskId::new("shop", "total"))
//!     .then(&TaskId::new("shop", "send_receipt"))
//!     .submit()
//!     .await?;
//! # let _ = (raw_json, receipt);
//! # Ok(())
//! # }
//! ```

use std::time::Duration;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::waiting::{current_wait_handle, WaitHandle};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinStep};
use rustvello_proto::status::InvocationStatus;

use crate::orchestration::JoinOutcome;

use super::RustvelloApp;

/// Default parameter that receives a group's results.
pub const DEFAULT_RESULTS_ARG: &str = "results";
/// Default parameter that receives the previous chain step's result.
pub const DEFAULT_RESULT_ARG: &str = "result";

const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// One callback or chain step, before its route is resolved.
#[derive(Debug, Clone)]
pub struct JoinStepSpec {
    pub task_id: TaskId,
    /// Extra keyword arguments (JSON values).
    pub kwargs: SerializedArguments,
    /// Parameter that receives the joined results.
    pub arg_name: String,
    /// Pass the previous step's result itself, not a one-item list (chains).
    pub single_result: bool,
}

impl JoinStepSpec {
    pub fn new(task_id: TaskId, arg_name: impl Into<String>) -> Self {
        Self {
            task_id,
            kwargs: SerializedArguments::new(),
            arg_name: arg_name.into(),
            single_result: false,
        }
    }

    /// A chain step: receives the previous result itself.
    pub fn chain_step(task_id: TaskId, arg_name: impl Into<String>) -> Self {
        Self {
            single_result: true,
            ..Self::new(task_id, arg_name)
        }
    }
}

/// Already-submitted invocations whose results feed one callback.
#[must_use = "call .then(callback) and .submit() to store the join"]
pub struct Group<'a> {
    app: &'a RustvelloApp,
    members: Vec<InvocationId>,
}

impl<'a> Group<'a> {
    /// The callback that receives the members' results (a chord).
    pub fn then(self, callback: &TaskId) -> JoinBuilder<'a> {
        JoinBuilder {
            app: self.app,
            members: self.members,
            callback: JoinStepSpec::new(callback.clone(), DEFAULT_RESULTS_ARG),
            policy: JoinFailurePolicy::Fail,
        }
    }
}

/// A group with its callback; [`Self::submit`] stores it.
#[must_use = "call .submit() to store the join"]
pub struct JoinBuilder<'a> {
    app: &'a RustvelloApp,
    members: Vec<InvocationId>,
    callback: JoinStepSpec,
    policy: JoinFailurePolicy,
}

impl JoinBuilder<'_> {
    /// Parameter that receives the results (default `results`).
    pub fn results_arg(mut self, name: impl Into<String>) -> Self {
        self.callback.arg_name = name.into();
        self
    }

    /// What to do when a member does not succeed (default [`JoinFailurePolicy::Fail`]).
    pub fn on_member_failure(mut self, policy: JoinFailurePolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Extra keyword arguments for the callback (JSON values).
    pub fn args(mut self, kwargs: SerializedArguments) -> Self {
        for (key, value) in kwargs.0 {
            self.callback.kwargs.insert(key, value);
        }
        self
    }

    /// Store the join. The callback runs once every member is final.
    pub async fn submit(self) -> RustvelloResult<JoinHandle> {
        self.app
            .create_join(self.members, vec![self.callback], self.policy)
            .await
    }
}

/// Steps that each receive the previous step's result.
#[must_use = "call .submit() to store the chain"]
pub struct Chain<'a> {
    app: &'a RustvelloApp,
    first: InvocationId,
    steps: Vec<JoinStepSpec>,
    result_arg: String,
}

impl Chain<'_> {
    /// Add a step that receives the previous result.
    pub fn then(self, task_id: &TaskId) -> Self {
        self.then_with(task_id, SerializedArguments::new())
    }

    /// Add a step with extra keyword arguments (JSON values).
    pub fn then_with(mut self, task_id: &TaskId, kwargs: SerializedArguments) -> Self {
        let mut step = JoinStepSpec::chain_step(task_id.clone(), self.result_arg.clone());
        step.kwargs = kwargs;
        self.steps.push(step);
        self
    }

    /// Parameter that receives the previous result in every step (default `result`).
    pub fn result_arg(mut self, name: impl Into<String>) -> Self {
        self.result_arg = name.into();
        for step in &mut self.steps {
            step.arg_name.clone_from(&self.result_arg);
        }
        self
    }

    /// Store the chain. Each step runs once the previous one succeeded.
    pub async fn submit(self) -> RustvelloResult<JoinHandle> {
        self.app
            .create_join(vec![self.first], self.steps, JoinFailurePolicy::Fail)
            .await
    }
}

/// Handle to a stored join: the final callback may not exist yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinHandle {
    join_id: JoinId,
    invocation_id: InvocationId,
}

impl JoinHandle {
    /// The first join (for a chain, the link that waits on the first invocation).
    pub fn join_id(&self) -> &JoinId {
        &self.join_id
    }

    /// Invocation id of the final callback, known before it is submitted.
    pub fn invocation_id(&self) -> &InvocationId {
        &self.invocation_id
    }

    /// Where the join stands.
    pub async fn outcome(&self, app: &RustvelloApp) -> RustvelloResult<JoinOutcome> {
        app.join_outcome(&self.join_id).await
    }

    /// The final callback's status; `Pending` while it is not submitted yet,
    /// `Failed` when a member failed the join.
    pub async fn status(&self, app: &RustvelloApp) -> RustvelloResult<InvocationStatus> {
        match self.outcome(app).await? {
            JoinOutcome::Failed { .. } => Ok(InvocationStatus::Failed),
            JoinOutcome::Submitted(id) => match app.get_status(&id).await {
                Ok(status) => Ok(status),
                Err(RustvelloError::InvocationNotFound { .. }) => Ok(InvocationStatus::Pending),
                Err(error) => Err(error),
            },
            _ => Ok(InvocationStatus::Pending),
        }
    }

    /// Wait for the final callback's result (raw JSON).
    ///
    /// Fails with the failed member's error when the join failed, with the
    /// callback's error when the callback failed, and after `timeout`.
    pub async fn result(&self, app: &RustvelloApp, timeout: Duration) -> RustvelloResult<String> {
        let deadline = tokio::time::Instant::now() + timeout;
        // Inside a task body, tell the runner what this body waits for, so that
        // it can lend a slot to it.
        let waits = current_wait_handle();
        let _guard = waits
            .as_ref()
            .map(|waits| waits.begin_wait([self.join_id.clone().into()]));
        loop {
            if waits.as_ref().is_some_and(WaitHandle::is_stopped) {
                return Err(RustvelloError::runner_err(format!(
                    "stopped waiting for join {}: the attempt that waited was abandoned",
                    self.join_id
                )));
            }
            match self.outcome(app).await? {
                JoinOutcome::Failed { member, status } => {
                    let error = app.state_backend().get_error(&member).await?;
                    return Err(match error {
                        Some(error) => RustvelloError::TaskExecution {
                            error_types: vec![error.error_type.clone()],
                            error_type: error.error_type,
                            message: error.message,
                            traceback: error.traceback,
                        },
                        None => RustvelloError::TaskExecution {
                            error_type: "JoinMemberFailed".into(),
                            error_types: vec!["JoinMemberFailed".into()],
                            message: format!(
                                "member {member} ended {}",
                                status.map_or_else(|| "without success".into(), |s| s.to_string())
                            ),
                            traceback: None,
                        },
                    });
                }
                JoinOutcome::Submitted(id) => {
                    let status = match app.get_status(&id).await {
                        Ok(status) => Some(status),
                        Err(RustvelloError::InvocationNotFound { .. }) => None,
                        Err(error) => return Err(error),
                    };
                    match status {
                        Some(InvocationStatus::Success) => {
                            return Ok(app.get_result(&id).await?.unwrap_or_else(|| "null".into()))
                        }
                        Some(InvocationStatus::Failed) => {
                            let error = app.state_backend().get_error(&id).await?;
                            return Err(error.map_or_else(
                                || RustvelloError::runner_err("callback failed".to_string()),
                                |e| RustvelloError::TaskExecution {
                                    error_types: vec![e.error_type.clone()],
                                    error_type: e.error_type,
                                    message: e.message,
                                    traceback: e.traceback,
                                },
                            ));
                        }
                        Some(InvocationStatus::Cancelled) => {
                            return Err(RustvelloError::InvocationCancelled { invocation_id: id })
                        }
                        Some(other) if other.is_terminal() => {
                            return Err(RustvelloError::runner_err(format!(
                                "callback {id} ended {other}"
                            )))
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(RustvelloError::runner_err(format!(
                    "timeout waiting for join {}",
                    self.join_id
                )));
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }
}

impl RustvelloApp {
    /// Start a group of already-submitted invocations; `.then(callback)`
    /// makes it a chord.
    pub fn group(&self, members: impl IntoIterator<Item = InvocationId>) -> Group<'_> {
        Group {
            app: self,
            members: members.into_iter().collect(),
        }
    }

    /// Start a chain from an already-submitted invocation.
    pub fn chain(&self, first: InvocationId) -> Chain<'_> {
        Chain {
            app: self,
            first,
            steps: Vec::new(),
            result_arg: DEFAULT_RESULT_ARG.into(),
        }
    }

    /// Store a join of `members` whose callback is `steps[0]`; later steps
    /// form a chain. Each step's task must be registered (as a function, a
    /// proxy or a foreign task) so its queue and priority are known.
    pub async fn create_join(
        &self,
        members: Vec<InvocationId>,
        steps: Vec<JoinStepSpec>,
        on_member_failure: JoinFailurePolicy,
    ) -> RustvelloResult<JoinHandle> {
        if members.is_empty() {
            return Err(RustvelloError::Configuration {
                message: "a group needs at least one member invocation".into(),
            });
        }
        let mut resolved = Vec::with_capacity(steps.len());
        for spec in steps {
            resolved.push(self.resolve_join_step(spec).await?);
        }
        let mut steps = resolved.into_iter();
        let Some(callback) = steps.next() else {
            return Err(RustvelloError::Configuration {
                message: "a join needs a callback task".into(),
            });
        };
        let remaining: Vec<JoinStep> = steps.collect();
        let join_id = JoinId::new();
        let invocation_id = join_id
            .nth_in_chain(remaining.len())
            .callback_invocation_id();
        let join = JoinRecord::new(
            join_id.clone(),
            members,
            callback,
            on_member_failure,
            remaining,
        );
        // Each step's stored arguments are held by the invocation id the step
        // will run as (known now), before the join record refers to them, so
        // they live until that run is purged.
        let steps = std::iter::once(&join.callback).chain(&join.remaining_steps);
        for (link, step) in steps.enumerate() {
            let holder = join.join_id.nth_in_chain(link).callback_invocation_id();
            self.payloads()
                .hold(holder.as_str(), step.kwargs.values())
                .await?;
        }
        self.orchestrator.register_join(&join).await?;
        Ok(JoinHandle {
            join_id,
            invocation_id,
        })
    }

    async fn resolve_join_step(&self, spec: JoinStepSpec) -> RustvelloResult<JoinStep> {
        let task = self.task_catalog.get(&spec.task_id).ok_or_else(|| {
            RustvelloError::TaskNotRegistered {
                task_id: spec.task_id.clone(),
            }
        })?;
        let config = self
            .task_catalog
            .resolve_config(&self.config, &spec.task_id, task.config());
        if spec.kwargs.0.contains_key(&spec.arg_name) {
            return Err(RustvelloError::Configuration {
                message: format!(
                    "argument {:?} receives the joined results; do not pass it as an extra argument",
                    spec.arg_name
                ),
            });
        }
        // Extra arguments are sealed: a large one goes to the payload store
        // and the join record keeps its reference.
        let kwargs = self
            .payloads()
            .seal_arguments(&spec.task_id, spec.kwargs)
            .await?
            .0;
        Ok(JoinStep {
            task_id: spec.task_id,
            kwargs,
            arg_name: spec.arg_name,
            queue: config.queue,
            priority: config.priority,
            workflow_root: config.is_workflow_task,
            single_result: spec.single_result,
        })
    }

    /// Where a join (or a whole chain, from its first link) stands.
    pub async fn join_outcome(&self, join_id: &JoinId) -> RustvelloResult<JoinOutcome> {
        self.orchestrator.join_outcome(join_id).await
    }

    /// The first stored join that waits on this invocation, if any.
    pub async fn join_of_member(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<JoinId>> {
        self.orchestrator.join_of_member(invocation_id).await
    }

    /// Complete open joins whose members are all final (runners do this in
    /// every recovery pass). Returns how many joins it finished.
    pub async fn sweep_joins(&self) -> RustvelloResult<u32> {
        self.orchestrator.sweep_joins(&self.config).await
    }
}
