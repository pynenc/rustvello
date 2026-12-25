//! `then` and `when_all`: run a task when other runs have ended, with no worker
//! waiting for them.
//!
//! ```rust,no_run
//! # use rustvello::prelude::*;
//! # async fn example(app: &RustvelloApp, a: InvocationId, b: InvocationId) -> RustvelloResult<()> {
//! // shop.total(prices=[a, b]) once a and b have succeeded
//! let total = app
//!     .when_all([&a, &b])
//!     .then(&TaskId::new("shop", "total"))
//!     .submit()
//!     .await?;
//! let sum = total.wait(std::time::Duration::from_millis(50)).await?;
//!
//! // shop.send_receipt(<result of shop.add_tax(<result of a>)>), stored in one write
//! let receipt = app
//!     .then(&a, &TaskId::new("shop", "add_tax"))
//!     .then(&TaskId::new("shop", "send_receipt"))
//!     .submit()
//!     .await?;
//! # let _ = (sum, receipt);
//! # Ok(())
//! # }
//! ```

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::invocation::InvocationHandle;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinStep};

use super::RustvelloApp;

/// One step, before its route is resolved.
#[derive(Debug, Clone)]
pub struct JoinStepSpec {
    pub task_id: TaskId,
    /// Extra keyword arguments (JSON values).
    pub kwargs: SerializedArguments,
    /// Parameter that receives the result; `None` is the first one of the task
    /// that is not among `kwargs`.
    pub arg_name: Option<String>,
}

impl JoinStepSpec {
    pub fn new(task_id: TaskId) -> Self {
        Self {
            task_id,
            kwargs: SerializedArguments::new(),
            arg_name: None,
        }
    }
}

/// One step that can run: its task exists and the parameter for the result is known.
pub(super) struct PlannedStep {
    pub(super) task_id: TaskId,
    pub(super) kwargs: SerializedArguments,
    pub(super) arg_name: String,
    config: TaskConfig,
}

/// Runs whose results go, as a list, to the task of [`Self::then`].
#[must_use = "call .then(task) and .submit()"]
pub struct WhenAll<'a> {
    app: &'a RustvelloApp,
    runs: Vec<InvocationId>,
    on_failure: JoinFailurePolicy,
}

impl<'a> WhenAll<'a> {
    /// What to do when a run does not succeed (default [`JoinFailurePolicy::Fail`]:
    /// nothing after it runs).
    pub fn on_failure(mut self, policy: JoinFailurePolicy) -> Self {
        self.on_failure = policy;
        self
    }

    /// Run `task` with the list of results, in the order of the runs, once all
    /// have ended.
    pub fn then(self, task: &TaskId) -> Steps<'a> {
        Steps {
            app: self.app,
            runs: self.runs,
            as_list: true,
            on_failure: self.on_failure,
            steps: vec![JoinStepSpec::new(task.clone())],
        }
    }
}

/// Tasks that run one after the other, each with the result of the one before.
/// [`Self::submit`] stores them all in one write.
#[must_use = "call .submit() to store the steps"]
pub struct Steps<'a> {
    app: &'a RustvelloApp,
    runs: Vec<InvocationId>,
    as_list: bool,
    on_failure: JoinFailurePolicy,
    /// Never empty.
    steps: Vec<JoinStepSpec>,
}

impl Steps<'_> {
    /// Add a step that receives the result of the last one.
    pub fn then(mut self, task: &TaskId) -> Self {
        self.steps.push(JoinStepSpec::new(task.clone()));
        self
    }

    /// Extra keyword arguments for the last step added (JSON values).
    pub fn args(mut self, kwargs: SerializedArguments) -> Self {
        if let Some(step) = self.steps.last_mut() {
            step.kwargs.0.extend(kwargs.0);
        }
        self
    }

    /// Parameter of the last step added that receives the result. Without this it
    /// is the first one that is not in [`Self::args`]; tasks not written with
    /// `#[rustvello::task]`, and those of another language, need it.
    pub fn into_arg(mut self, name: impl Into<String>) -> Self {
        if let Some(step) = self.steps.last_mut() {
            step.arg_name = Some(name.into());
        }
        self
    }

    /// Store the steps. Returns the last one: its id is known and can be used at
    /// once, although it starts only after the others.
    pub async fn submit(self) -> RustvelloResult<InvocationHandle<serde_json::Value>> {
        let id = self
            .app
            .create_join(self.runs, self.steps, self.as_list, self.on_failure)
            .await?;
        Ok(self.app.handle_of(id))
    }
}

impl RustvelloApp {
    /// Run `task` with the result of `run` once it succeeded. No worker waits.
    pub fn then(&self, run: impl Into<InvocationId>, task: &TaskId) -> Steps<'_> {
        Steps {
            app: self,
            runs: vec![run.into()],
            as_list: false,
            on_failure: JoinFailurePolicy::Fail,
            steps: vec![JoinStepSpec::new(task.clone())],
        }
    }

    /// Start with several submitted runs: `.then(task)` gets the list of their
    /// results. No worker waits.
    pub fn when_all<R: Into<InvocationId>>(
        &self,
        runs: impl IntoIterator<Item = R>,
    ) -> WhenAll<'_> {
        WhenAll {
            app: self,
            runs: runs.into_iter().map(Into::into).collect(),
            on_failure: JoinFailurePolicy::Fail,
        }
    }

    /// A handle to the run `id`, which can be a step that has not started.
    pub fn handle_of(&self, id: InvocationId) -> InvocationHandle<serde_json::Value> {
        self.handle(id)
    }

    /// Store `steps` to run one after the other once `runs` have ended, and return
    /// the id of the last one. The first step gets the result of the one run, or
    /// the list of results with `as_list`. Each task must be registered (as a
    /// function, a proxy or a foreign task) so its queue and priority are known.
    pub async fn create_join(
        &self,
        runs: Vec<InvocationId>,
        steps: Vec<JoinStepSpec>,
        as_list: bool,
        on_failure: JoinFailurePolicy,
    ) -> RustvelloResult<InvocationId> {
        let configuration = |message: &str| RustvelloError::Configuration {
            message: message.into(),
        };
        if runs.is_empty() {
            return Err(configuration("when_all needs at least one run"));
        }
        let planned = steps
            .into_iter()
            .map(|spec| self.plan_step(spec))
            .collect::<RustvelloResult<Vec<_>>>()?;
        if self.config.dev_mode_force_sync {
            return self
                .run_steps_inline(&runs, planned, as_list, on_failure)
                .await;
        }
        let mut resolved = Vec::with_capacity(planned.len());
        for (index, step) in planned.into_iter().enumerate() {
            let single_result = index > 0 || !as_list;
            resolved.push(self.resolve_join_step(step, single_result).await?);
        }
        let mut steps = resolved.into_iter();
        let callback = steps
            .next()
            .ok_or_else(|| configuration("then needs at least one task"))?;
        let join = JoinRecord::new(JoinId::new(), runs, callback, on_failure, steps.collect());
        // Each step's stored arguments are held by the invocation id the step
        // will run as (known now), before the join record refers to them, so
        // they live until that run is purged.
        let mut last = join.callback_invocation_id();
        for (id, step) in join.steps() {
            self.payloads()
                .hold(id.as_str(), step.kwargs.values())
                .await?;
            last = id;
        }
        self.orchestrator.register_join(&join).await?;
        Ok(last)
    }

    /// Check a step and find the parameter that gets the result.
    fn plan_step(&self, spec: JoinStepSpec) -> RustvelloResult<PlannedStep> {
        let task = self.task_catalog.get(&spec.task_id).ok_or_else(|| {
            RustvelloError::TaskNotRegistered {
                task_id: spec.task_id.clone(),
            }
        })?;
        let config = self
            .task_catalog
            .resolve_config(&self.config, &spec.task_id, task.config());
        let arg_name = match spec.arg_name {
            Some(name) if spec.kwargs.0.contains_key(&name) => {
                return Err(RustvelloError::Configuration {
                    message: format!(
                        "argument {name:?} of {} receives the result; do not give it a value too",
                        spec.task_id
                    ),
                })
            }
            Some(name) => name,
            None => first_free(task.parameters(), &spec)?,
        };
        Ok(PlannedStep {
            task_id: spec.task_id,
            kwargs: spec.kwargs,
            arg_name,
            config,
        })
    }

    async fn resolve_join_step(
        &self,
        step: PlannedStep,
        single_result: bool,
    ) -> RustvelloResult<JoinStep> {
        let PlannedStep {
            task_id,
            kwargs,
            arg_name,
            config,
        } = step;
        // Extra arguments are sealed: a large one goes to the payload store
        // and the join record keeps its reference.
        let kwargs = self.payloads().seal_arguments(&task_id, kwargs).await?.0;
        Ok(JoinStep {
            task_id,
            kwargs,
            arg_name,
            queue: config.queue,
            priority: config.priority,
            workflow_root: config.is_workflow_task,
            single_result,
        })
    }

    /// Complete open joins whose members are all final (runners do this in
    /// every recovery pass). Returns how many joins it finished.
    pub async fn sweep_joins(&self) -> RustvelloResult<u32> {
        self.orchestrator.sweep_joins(&self.config).await
    }
}

/// The first parameter without a value.
fn first_free(parameters: &[&str], spec: &JoinStepSpec) -> RustvelloResult<String> {
    let free = parameters
        .iter()
        .find(|name| !spec.kwargs.0.contains_key(**name));
    free.map(|name| (*name).to_owned()).ok_or_else(|| {
        let why = if parameters.is_empty() {
            "its parameters are not known here"
        } else {
            "all its parameters have a value"
        };
        RustvelloError::Configuration {
            message: format!(
                "which parameter of {} receives the result? {why}: name it with .into_arg(\"...\")",
                spec.task_id
            ),
        }
    })
}
