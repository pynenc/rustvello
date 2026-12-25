//! Synchronous dev mode (`dev_mode_force_sync`): every submitted task runs at
//! once in the calling task, with no backend and no worker, and tests can
//! replace tasks with [`RustvelloApp::mock`].

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde::de::DeserializeOwned;
use serde::Serialize;

use rustvello_core::call::params_to_serialized_arguments;
use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::invocation::{InvocationHandle, SyncInvocation};
use rustvello_core::task::{serialized_args_to_json, ForeignTask, Task};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::join::JoinFailurePolicy;
use rustvello_proto::status::InvocationStatus;

use super::joins::PlannedStep;
use super::RustvelloApp;
use crate::orchestration::joins::{failed_run_value, why_step_never_ran, EARLIER_RUN_FAILED};
use crate::runner::retry_policy::task_error;

/// What a mock does with one call: the outer error is a call that the task
/// could not have received, the inner result is how the run ends.
type Replacement =
    Arc<dyn Fn(&SerializedArguments) -> RustvelloResult<RustvelloResult<String>> + Send + Sync>;

/// How a run ended: its result as JSON, or its error.
pub(super) type Outcome = Result<String, TaskError>;

#[derive(Clone)]
pub(super) struct FinishedRun {
    task_id: TaskId,
    pub(super) outcome: Arc<Outcome>,
}

/// The runs and mocks of an app in synchronous dev mode; empty otherwise.
#[derive(Default)]
pub(super) struct TestMode {
    runs: Mutex<HashMap<InvocationId, FinishedRun>>,
    mocks: Mutex<HashMap<TaskId, Replacement>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The calls that a mocked task got, from [`RustvelloApp::mock`].
#[derive(Clone, Default)]
pub struct MockCalls {
    calls: Arc<Mutex<Vec<serde_json::Value>>>,
}

impl MockCalls {
    /// The parameters of each call so far, in order, as JSON:
    /// `[{"sku": "sku-1"}]`.
    pub fn all(&self) -> Vec<serde_json::Value> {
        lock(&self.calls).clone()
    }

    /// How many calls so far.
    pub fn count(&self) -> usize {
        lock(&self.calls).len()
    }
}

impl std::fmt::Debug for MockCalls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("MockCalls").field(&self.all()).finish()
    }
}

fn from_json<T: DeserializeOwned>(json: &str) -> RustvelloResult<T> {
    serde_json::from_str(json).map_err(|error| RustvelloError::Serialization {
        message: error.to_string(),
    })
}

fn to_json<T: Serialize>(value: &T) -> RustvelloResult<String> {
    serde_json::to_string(value).map_err(|error| RustvelloError::Serialization {
        message: error.to_string(),
    })
}

impl RustvelloApp {
    /// Call `replacement` in place of `task` in a test.
    ///
    /// Every way to run the task uses it: `call`, the `submit` methods, `then`
    /// and `when_all`. An `Err` makes the run fail. Parameters and result pass
    /// through JSON, as with a worker. Mocking a task again replaces the mock;
    /// it lasts as long as the app.
    ///
    /// An error unless the app is in synchronous dev mode (`.dev_mode(true)` or
    /// `RUSTVELLO__DEV_MODE_FORCE_SYNC=true`), so a mock cannot reach production.
    ///
    /// ```rust
    /// use rustvello::prelude::*;
    ///
    /// #[rustvello::task]
    /// fn price(sku: String) -> i64 {
    ///     unimplemented!("asks the shop for the price of {sku}")
    /// }
    ///
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let mut app = Rustvello::builder().app_id("shop").dev_mode(true).build().await?;
    /// app.register(PriceTask::new())?;
    /// let calls = app.mock(&PriceTask::new(), |_| Ok(42))?;
    ///
    /// let run = app.call(&PriceTask::new(), PriceParams { sku: "sku-1".into() }).await?;
    /// assert_eq!(run.result().await?, 42);
    /// assert_eq!(calls.all(), [serde_json::json!({"sku": "sku-1"})]);
    /// # RustvelloResult::Ok(()) }).unwrap();
    /// ```
    pub fn mock<T: Task>(
        &self,
        task: &T,
        replacement: impl Fn(T::Params) -> RustvelloResult<T::Result> + Send + Sync + 'static,
    ) -> RustvelloResult<MockCalls> {
        self.add_mock(task.task_id(), replacement)
    }

    /// [`Self::mock`] for a task of another language, which cannot run in
    /// synchronous dev mode otherwise.
    pub fn mock_foreign<F: ForeignTask>(
        &self,
        task: &F,
        replacement: impl Fn(F::Params) -> RustvelloResult<F::Result> + Send + Sync + 'static,
    ) -> RustvelloResult<MockCalls> {
        self.add_mock(&task.task_id(), replacement)
    }

    fn add_mock<P: DeserializeOwned, R: Serialize>(
        &self,
        task_id: &TaskId,
        replacement: impl Fn(P) -> RustvelloResult<R> + Send + Sync + 'static,
    ) -> RustvelloResult<MockCalls> {
        if !self.config.dev_mode_force_sync {
            return Err(RustvelloError::Configuration {
                message: format!(
                    "{task_id} can be mocked in synchronous dev mode only: use .dev_mode(true) on \
                     the builder, or set RUSTVELLO__DEV_MODE_FORCE_SYNC=true for the tests"
                ),
            });
        }
        if !self.task_catalog.contains(task_id) {
            return Err(RustvelloError::TaskNotRegistered {
                task_id: task_id.clone(),
            });
        }
        let calls = MockCalls::default();
        let seen = calls.clone();
        let mock: Replacement = Arc::new(move |args| {
            let json = serialized_args_to_json(args)?;
            let params: P = from_json(&json)?;
            lock(&seen.calls).push(from_json(&json)?);
            Ok(replacement(params).and_then(|result| to_json(&result)))
        });
        lock(&self.test_mode.mocks).insert(task_id.clone(), mock);
        Ok(calls)
    }

    fn mocked(&self, task_id: &TaskId) -> Option<Replacement> {
        lock(&self.test_mode.mocks).get(task_id).cloned()
    }

    /// The run `id`, when it ran in synchronous dev mode.
    pub(super) fn finished_run(&self, id: &InvocationId) -> Option<FinishedRun> {
        if !self.config.dev_mode_force_sync {
            return None;
        }
        lock(&self.test_mode.runs).get(id).cloned()
    }

    fn keep_run(&self, id: &InvocationId, task_id: &TaskId, outcome: Outcome) -> FinishedRun {
        let run = FinishedRun {
            task_id: task_id.clone(),
            outcome: Arc::new(outcome),
        };
        lock(&self.test_mode.runs).insert(id.clone(), run.clone());
        run
    }

    /// A handle to the run `id`, wherever it ran.
    pub(super) fn handle<R: DeserializeOwned>(&self, id: InvocationId) -> InvocationHandle<R> {
        match self.finished_run(&id) {
            Some(run) => InvocationHandle::finished(id, run.outcome),
            None => InvocationHandle::new(
                id,
                self.orchestrator.invocation_control(),
                self.orchestrator.state_backend(),
                Arc::clone(self.payloads()),
            ),
        }
    }

    /// Run a task now, or its mock, and keep how it ended under `id`. An error
    /// when the call itself is wrong; a run that fails is `Ok`.
    pub(super) async fn run_inline(
        &self,
        id: InvocationId,
        task_id: &TaskId,
        args: SerializedArguments,
    ) -> RustvelloResult<InvocationId> {
        let task =
            self.task_catalog
                .get(task_id)
                .ok_or_else(|| RustvelloError::TaskNotRegistered {
                    task_id: task_id.clone(),
                })?;
        let result = if let Some(mock) = self.mocked(task_id) {
            mock(&args)?
        } else if task.is_foreign() {
            return Err(RustvelloError::Configuration {
                message: format!(
                    "{task_id} is a {} task: there is no code here to run it in synchronous dev \
                     mode (dev_mode_force_sync). Replace it with app.mock_foreign(), or test with \
                     a worker",
                    task_id.language()
                ),
            });
        } else {
            let mut attempt = 0;
            loop {
                let result = Arc::clone(&task).execute_async(args.clone()).await;
                if result.is_ok() || attempt >= task.config().max_retries {
                    break result;
                }
                attempt += 1;
            }
        };
        self.keep_run(&id, task_id, result.map_err(|error| task_error(&error).0));
        Ok(id)
    }

    /// The typed path of `call` in synchronous dev mode; the caller gets the
    /// error of the task as it is.
    pub(super) async fn call_inline<T: Task>(
        &self,
        task: &T,
        params: T::Params,
    ) -> RustvelloResult<SyncInvocation<T::Result>>
    where
        T::Params: Clone,
    {
        let id = InvocationId::new();
        let result = match self.mocked(task.task_id()) {
            Some(mock) => mock(&params_to_serialized_arguments(&params)?)?
                .and_then(|json| from_json::<T::Result>(&json)),
            None => run_with_retries(task, params).await,
        };
        let outcome = match &result {
            Ok(value) => Ok(to_json(value)?),
            Err(error) => Err(task_error(error).0),
        };
        self.keep_run(&id, task.task_id(), outcome);
        Ok(match result {
            Ok(value) => SyncInvocation::success(id, value),
            Err(error) => SyncInvocation::failed(id, error),
        })
    }

    /// The steps of `then` and `when_all`, called now one after the other.
    /// Returns the id of the last one.
    pub(super) async fn run_steps_inline(
        &self,
        runs: &[InvocationId],
        steps: Vec<PlannedStep>,
        as_list: bool,
        on_failure: JoinFailurePolicy,
    ) -> RustvelloResult<InvocationId> {
        let mut results = Vec::with_capacity(runs.len());
        let mut failed = None;
        for id in runs {
            let run = self
                .finished_run(id)
                .ok_or_else(|| RustvelloError::InvocationNotFound {
                    invocation_id: id.clone(),
                })?;
            match &*run.outcome {
                Ok(json) => results.push(from_json(json)?),
                Err(error) if on_failure == JoinFailurePolicy::Call => results.push(
                    failed_run_value(id, InvocationStatus::Failed, Some(error.clone())),
                ),
                Err(error) => {
                    failed = Some(never_ran(id, &run.task_id, error));
                    break;
                }
            }
        }
        let mut value = if as_list {
            serde_json::Value::Array(results)
        } else {
            results.pop().unwrap_or_default()
        };
        let mut last = InvocationId::new();
        for step in steps {
            last = InvocationId::new();
            if let Some(error) = &failed {
                self.keep_run(&last, &step.task_id, Err(error.clone()));
                continue;
            }
            let mut args = step.kwargs;
            args.insert(step.arg_name, value.to_string());
            self.run_inline(last.clone(), &step.task_id, args).await?;
            if let Some(run) = self.finished_run(&last) {
                match &*run.outcome {
                    Ok(json) => value = from_json(json)?,
                    Err(error) => failed = Some(never_ran(&last, &step.task_id, error)),
                }
            }
        }
        Ok(last)
    }
}

/// The error of the steps after a run that failed, as with a worker.
fn never_ran(id: &InvocationId, task_id: &TaskId, error: &TaskError) -> TaskError {
    TaskError {
        error_type: EARLIER_RUN_FAILED.to_owned(),
        message: why_step_never_ran(
            id,
            Some(task_id),
            InvocationStatus::Failed,
            Some(error.clone()),
        ),
        traceback: None,
    }
}

async fn run_with_retries<T: Task>(task: &T, params: T::Params) -> RustvelloResult<T::Result>
where
    T::Params: Clone,
{
    let max_retries = task.config().max_retries;
    let mut attempt = 0;
    loop {
        match task.run_async(params.clone()).await {
            Err(error) if attempt < max_retries => {
                attempt += 1;
                tracing::warn!(
                    "{} failed in synchronous dev mode (attempt {attempt} of {}): {error}",
                    task.task_id(),
                    max_retries + 1
                );
            }
            result => return result,
        }
    }
}
