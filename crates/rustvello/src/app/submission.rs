use rustvello_core::call::{params_to_serialized_arguments, Call};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::invocation::{Invocation, InvocationHandle, Submitted};
use rustvello_core::steps::StepSlot;
use rustvello_core::suspension::SignalOutcome;
use rustvello_core::task::{ForeignTask, Task};
use rustvello_core::workflow::WorkflowRoot;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::TraceContextCarrier;
use rustvello_proto::status::InvocationStatus;
use serde::de::DeserializeOwned;

use super::RustvelloApp;

/// A run in synchronous dev mode: no store has it.
fn inline(invocation_id: InvocationId) -> Submitted {
    Submitted {
        invocation_id,
        saved_on: None,
    }
}

impl RustvelloApp {
    /// Fail when the broker cannot work with the other backends, for example
    /// RabbitMQ next to PostgreSQL. The builder checks this too.
    pub fn check_backends(&self) -> RustvelloResult<()> {
        self.orchestrator.check_backends()
    }

    /// Reject unsupported or mixed transaction domains before accepting durable work.
    pub fn require_crash_consistent_publication(&self) -> RustvelloResult<()> {
        self.orchestrator.require_crash_consistent_publication()
    }

    /// Idempotent durable submission. Reuse this ID and identical arguments/lineage
    /// after an ambiguous acknowledgement. Unsupported/mixed backends fail closed.
    pub async fn submit_with_id(
        &self,
        invocation_id: InvocationId,
        task_id: &TaskId,
        args: SerializedArguments,
        trace_context: Option<TraceContextCarrier>,
    ) -> RustvelloResult<InvocationId> {
        let id = Some(invocation_id);
        let run = self.submit_saved(task_id, args, trace_context, id).await?;
        Ok(run.invocation_id)
    }

    /// Submit a task for distributed execution.
    ///
    /// Creates a call from the task and arguments, registers an invocation
    /// with the orchestrator, stores it in the state backend, and routes
    /// it through the broker.
    pub async fn submit(
        &self,
        task_id: &TaskId,
        args: SerializedArguments,
    ) -> RustvelloResult<InvocationId> {
        self.submit_with_trace_context(task_id, args, None).await
    }

    /// Submit a task with an explicit W3C carrier supplied by another runtime.
    pub async fn submit_with_trace_context(
        &self,
        task_id: &TaskId,
        args: SerializedArguments,
        trace_context: Option<TraceContextCarrier>,
    ) -> RustvelloResult<InvocationId> {
        let run = self
            .submit_saved(task_id, args, trace_context, None)
            .await?;
        Ok(run.invocation_id)
    }

    /// Untyped submission for language bindings, which also says what the run was saved
    /// on ([`InvocationHandle::saved_on`]): [`submit_with_id`](Self::submit_with_id) when
    /// there is an id, else
    /// [`submit_with_trace_context`](Self::submit_with_trace_context).
    pub async fn submit_saved(
        &self,
        task_id: &TaskId,
        args: SerializedArguments,
        trace_context: Option<TraceContextCarrier>,
        invocation_id: Option<InvocationId>,
    ) -> RustvelloResult<Submitted> {
        if self.config.dev_mode_force_sync {
            let id = invocation_id.unwrap_or_default();
            return self.run_inline(id, task_id, args).await.map(inline);
        }
        self.orchestrator
            .submit_with_id(
                &self.config,
                &self.task_catalog,
                CallDTO::new(task_id.clone(), args),
                trace_context,
                invocation_id,
            )
            .await
    }

    /// Submit one task many times: one invocation per item of `args`, in order.
    ///
    /// Much faster than a loop of [`submit`](Self::submit) on SQLite,
    /// PostgreSQL and a MongoDB replica set, which save each block of up to 500 tasks in one transaction:
    /// 500 tasks or fewer are all submitted or none. In a longer list a failure
    /// can leave the earlier blocks submitted; the error is then
    /// [`RustvelloError::PartialSubmission`] and says how many. Other backends
    /// submit one task after another and report a failure the same way.
    pub async fn submit_many(
        &self,
        task_id: &TaskId,
        args: Vec<SerializedArguments>,
    ) -> RustvelloResult<Vec<InvocationId>> {
        self.submit_many_with_trace_context(task_id, args, None)
            .await
    }

    /// [`submit_many`](Self::submit_many) with an explicit W3C carrier.
    pub async fn submit_many_with_trace_context(
        &self,
        task_id: &TaskId,
        args: Vec<SerializedArguments>,
        trace_context: Option<TraceContextCarrier>,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let runs = self.submit_many_saved(task_id, args, trace_context).await?;
        Ok(runs.into_iter().map(|run| run.invocation_id).collect())
    }

    /// [`submit_many_with_trace_context`](Self::submit_many_with_trace_context), which
    /// also says what each run was saved on, as [`submit_saved`](Self::submit_saved).
    pub async fn submit_many_saved(
        &self,
        task_id: &TaskId,
        args: Vec<SerializedArguments>,
        trace_context: Option<TraceContextCarrier>,
    ) -> RustvelloResult<Vec<Submitted>> {
        if self.config.dev_mode_force_sync {
            let mut runs = Vec::with_capacity(args.len());
            for args in args {
                let id = self.run_inline(InvocationId::new(), task_id, args).await?;
                runs.push(inline(id));
            }
            return Ok(runs);
        }
        let calls = args
            .into_iter()
            .map(|args| CallDTO::new(task_id.clone(), args))
            .collect();
        self.orchestrator
            .submit_many(&self.config, &self.task_catalog, calls, trace_context)
            .await
    }

    /// Execute a task synchronously (dev mode).
    ///
    /// Bypasses the broker/runner — executes immediately in the current thread.
    pub async fn submit_sync(
        &self,
        task_id: &TaskId,
        args: SerializedArguments,
    ) -> RustvelloResult<String> {
        let task_def = self.task_catalog.registry().get(task_id).ok_or_else(|| {
            RustvelloError::TaskNotRegistered {
                task_id: task_id.clone(),
            }
        })?;

        let args_json =
            serde_json::to_string(&args.0).map_err(|e| RustvelloError::Serialization {
                message: e.to_string(),
            })?;

        (task_def.func)(args_json)
    }

    /// Get the current status of an invocation. A step of `then` or `when_all`
    /// is `Pending` until the runs before it have ended.
    pub async fn get_status(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<InvocationStatus> {
        if self.finished_run(invocation_id).is_some() {
            return self.handle_of(invocation_id.clone()).status().await;
        }
        self.orchestrator.run_status(invocation_id).await
    }

    /// Cancel an invocation that has not finished yet.
    ///
    /// Queued or backing-off invocations never run; a running attempt is
    /// abandoned by its worker within `cancellation_check_interval_seconds`
    /// and its late result is discarded. Finished invocations are left
    /// untouched ([`CancelOutcome::AlreadyFinal`]). A step of `then` or
    /// `when_all` that has not started never runs; the runs before it go on. See the "Retries,
    /// timeouts and cancellation" guide for side-effect semantics.
    pub async fn cancel(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<crate::orchestration::CancelOutcome> {
        if self.finished_run(invocation_id).is_some() {
            let status = self.get_status(invocation_id).await?;
            return Ok(crate::orchestration::CancelOutcome::AlreadyFinal(status));
        }
        let runner_id = rustvello_core::context::get_or_create_runner_context().runner_id;
        let outcome = self
            .orchestrator
            .cancel_invocation(invocation_id, &runner_id)
            .await?;
        if outcome.was_cancelled() && self.has_rate_limits() {
            self.orchestrator.leave_line(invocation_id).await;
        }
        Ok(outcome)
    }

    /// Send the signal `name` to a workflow, which receives it with
    /// [`WorkflowRoot::wait_signal`]. Any process with the same backend can
    /// send. A signal sent before the wait is kept; of several with one name,
    /// the first counts.
    pub async fn send_signal<T: serde::Serialize + ?Sized>(
        &self,
        workflow_id: &InvocationId,
        name: &str,
        value: &T,
    ) -> RustvelloResult<SignalOutcome> {
        let value =
            serde_json::to_string(value).map_err(|error| RustvelloError::Serialization {
                message: format!("signal {name:?}: {error}"),
            })?;
        self.send_signal_json(workflow_id, name, value).await
    }

    /// Untyped [`Self::send_signal`]; `value` is JSON.
    pub async fn send_signal_json(
        &self,
        workflow_id: &InvocationId,
        name: &str,
        value: String,
    ) -> RustvelloResult<SignalOutcome> {
        self.orchestrator
            .send_signal(workflow_id, name, value)
            .await
    }

    /// Get the result of a completed invocation (opened from the payload
    /// store when it is large).
    pub async fn get_result(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<String>> {
        if let Some(run) = self.finished_run(invocation_id) {
            return Ok(run.outcome.as_ref().as_ref().ok().cloned());
        }
        let Some(payload) = self
            .orchestrator
            .state_backend()
            .get_result(invocation_id)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(self.payloads().open(&payload).await?))
    }

    /// Submit a typed task for distributed execution, returning a typed handle.
    ///
    /// Creates a [`Call`], registers the invocation, stores it in the state
    /// backend, and routes it through the broker. Returns an
    /// [`InvocationHandle`] that provides typed result access.
    pub async fn submit_call<T: Task>(
        &self,
        task: &T,
        params: T::Params,
    ) -> RustvelloResult<InvocationHandle<T::Result>> {
        let task_id = task.task_id();

        if !self.task_catalog.contains(task_id) {
            return Err(RustvelloError::TaskNotRegistered {
                task_id: task_id.clone(),
            });
        }

        let call = Call::new(task, params).to_dto()?;
        let run = self
            .submit_saved(task_id, call.serialized_arguments, None, None)
            .await?;

        Ok(self.handle_to(run))
    }

    /// The handle to a run that was just submitted.
    fn handle_to<R: DeserializeOwned>(&self, run: Submitted) -> InvocationHandle<R> {
        self.handle(run.invocation_id).with_saved_on(run.saved_on)
    }

    /// Typed [`submit_many`](Self::submit_many): one handle per item, in order.
    pub async fn submit_many_calls<T: Task>(
        &self,
        task: &T,
        params: Vec<T::Params>,
    ) -> RustvelloResult<Vec<InvocationHandle<T::Result>>> {
        let args = params
            .iter()
            .map(params_to_serialized_arguments)
            .collect::<RustvelloResult<Vec<_>>>()?;
        let runs = self.submit_many_saved(task.task_id(), args, None).await?;
        Ok(runs.into_iter().map(|run| self.handle_to(run)).collect())
    }

    /// Typed, idempotent durable submission with an explicit original trace carrier.
    pub async fn submit_call_with_id<T: Task>(
        &self,
        invocation_id: InvocationId,
        task: &T,
        params: T::Params,
        trace_context: Option<TraceContextCarrier>,
    ) -> RustvelloResult<InvocationHandle<T::Result>> {
        let call = Call::new(task, params).to_dto()?;
        let run = self
            .submit_saved(
                &call.task_id,
                call.serialized_arguments,
                trace_context,
                Some(invocation_id),
            )
            .await?;
        Ok(self.handle_to(run))
    }

    /// Submit a child task as the saved step `name` of the running workflow.
    ///
    /// When the workflow body runs again, the same step returns the child
    /// submitted before instead of a new one. The step takes its place when
    /// this is called, not when it is first polled, like
    /// [`WorkflowRoot::step_async`].
    pub fn submit_step<'a, T: Task>(
        &'a self,
        root: &'a WorkflowRoot,
        name: &str,
        task: &T,
        params: T::Params,
    ) -> impl std::future::Future<Output = RustvelloResult<InvocationHandle<T::Result>>> + use<'a, T>
    {
        let slot = root.step_slot(name, None);
        let call = Call::new(task, params).to_dto();
        async move {
            let call = call?;
            let run = self
                .submit_step_with_trace_context(
                    root,
                    slot?,
                    &call.task_id,
                    call.serialized_arguments,
                    None,
                )
                .await?;
            Ok(self.handle_to(run))
        }
    }

    /// Untyped [`Self::submit_step`] for language bindings; `slot` comes from
    /// [`WorkflowRoot::step_slot`].
    pub async fn submit_step_with_trace_context(
        &self,
        root: &WorkflowRoot,
        slot: StepSlot,
        task_id: &TaskId,
        args: SerializedArguments,
        trace_context: Option<TraceContextCarrier>,
    ) -> RustvelloResult<Submitted> {
        if self.config.dev_mode_force_sync {
            let id = InvocationId::new();
            return self.run_inline(id, task_id, args).await.map(inline);
        }
        self.orchestrator
            .submit_step(
                &self.config,
                &self.task_catalog,
                root,
                slot,
                CallDTO::new(task_id.clone(), args),
                trace_context,
            )
            .await
    }

    /// Submit a typed task at most once per idempotency `key`.
    ///
    /// The invocation id is [`InvocationId::from_key`] of the task and the key,
    /// and the submission is [`submit_call_with_id`](Self::submit_call_with_id):
    /// repeating it with the same key, arguments and lineage returns the same
    /// invocation instead of creating another one; the same key with different
    /// arguments fails. Needs a backend with atomic publication (SQLite,
    /// PostgreSQL, a MongoDB replica set or Redis); others fail closed. The key deduplicates *submissions*:
    /// the task body still runs at least once (see the idempotency guide).
    pub async fn submit_call_with_key<T: Task>(
        &self,
        key: &str,
        task: &T,
        params: T::Params,
        trace_context: Option<TraceContextCarrier>,
    ) -> RustvelloResult<InvocationHandle<T::Result>> {
        let invocation_id = InvocationId::from_key(task.task_id(), key);
        self.submit_call_with_id(invocation_id, task, params, trace_context)
            .await
    }

    /// Submit a typed foreign task for distributed execution.
    ///
    /// The task is registered and routed exactly like any other task, but only
    /// a runner whose language matches the task ID can execute it. In synchronous
    /// dev mode, where no runner exists, it is an error unless the task is
    /// replaced with [`Self::mock_foreign`].
    pub async fn submit_foreign_call<F: ForeignTask>(
        &self,
        task: &F,
        params: F::Params,
    ) -> RustvelloResult<InvocationHandle<F::Result>> {
        let task_id = task.task_id();
        if !self.task_catalog.contains(&task_id) {
            return Err(RustvelloError::TaskNotRegistered { task_id });
        }
        let args = params_to_serialized_arguments(&params)?;
        let run = self.submit_saved(&task_id, args, None, None).await?;

        Ok(self.handle_to(run))
    }

    /// Execute a typed task synchronously (dev mode).
    ///
    /// Bypasses the broker/runner — executes immediately in the current thread.
    /// Returns the typed result directly. An async task is driven to completion
    /// with [`rustvello_core::task::block_on_task_future`]; prefer
    /// [`RustvelloApp::call`] from async code.
    pub fn execute_sync<T: Task>(&self, task: &T, params: T::Params) -> RustvelloResult<T::Result> {
        task.run(params)
    }

    /// Unified call routing — automatically selects sync or distributed execution.
    ///
    /// Checks `config.dev_mode_force_sync`:
    /// - `true` → executes immediately with retry loop, returns `Invocation::Sync`;
    ///   the `submit` methods run the task at once too
    /// - `false` → routes through broker, returns `Invocation::Distributed`
    ///
    /// This is the primary API for task submission. Matches pynenc's
    /// `Task._call()` pattern.
    pub async fn call<T: Task>(
        &self,
        task: &T,
        params: T::Params,
    ) -> RustvelloResult<Invocation<T::Result>>
    where
        T::Params: Clone,
    {
        let task_id = task.task_id();

        // Verify task is registered
        if !self.task_catalog.contains(task_id) {
            return Err(RustvelloError::TaskNotRegistered {
                task_id: task_id.clone(),
            });
        }

        if self.config.dev_mode_force_sync {
            Ok(Invocation::Sync(self.call_inline(task, params).await?))
        } else {
            // Distributed path: delegate to submit_call
            let handle = self.submit_call(task, params).await?;
            Ok(Invocation::Distributed(handle))
        }
    }
}
