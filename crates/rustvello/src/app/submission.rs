use rustvello_core::call::{params_to_serialized_arguments, Call};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::invocation::{Invocation, InvocationHandle, SyncInvocation};
use rustvello_core::steps::StepSlot;
use rustvello_core::suspension::SignalOutcome;
use rustvello_core::task::{ForeignTask, Task};
use rustvello_core::workflow::WorkflowRoot;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::TraceContextCarrier;
use rustvello_proto::status::InvocationStatus;

use super::RustvelloApp;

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
        self.orchestrator
            .submit_with_id(
                &self.config,
                &self.task_catalog,
                CallDTO::new(task_id.clone(), args),
                trace_context,
                Some(invocation_id),
            )
            .await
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
        self.orchestrator
            .submit_with_trace_context(
                &self.config,
                &self.task_catalog,
                CallDTO::new(task_id.clone(), args),
                trace_context,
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
        let calls = args
            .into_iter()
            .map(|args| CallDTO::new(task_id.clone(), args))
            .collect();
        self.orchestrator
            .submit_many(&self.config, &self.task_catalog, calls, trace_context)
            .await
    }

    /// Submit a task with registration concurrency control.
    ///
    /// Checks for existing non-terminal invocations matching the given CC
    /// key arguments before creating a new one. If a matching invocation
    /// already exists, returns its ID (dedup). Otherwise, delegates to
    /// `submit()` to create and route a new invocation.
    ///
    /// `key_args` controls the CC scope:
    /// - `Some(args)`: arg-level CC — dedup by the CC key hash of these args
    /// - `None`: task-level CC — dedup across all invocations for this task
    ///
    /// Mirrors pynenc's `BaseOrchestrator.route_call()` registration CC logic.
    pub async fn submit_with_cc(
        &self,
        task_id: &TaskId,
        args: SerializedArguments,
        _key_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<InvocationId> {
        self.orchestrator
            .submit_with_registration_control(&self.config, &self.task_catalog, task_id, args)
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

        let invocation_id = self
            .orchestrator
            .submit(
                &self.config,
                &self.task_catalog,
                Call::new(task, params).to_dto()?,
            )
            .await?;

        Ok(InvocationHandle::new(
            invocation_id,
            self.orchestrator.invocation_control(),
            self.orchestrator.state_backend(),
            std::sync::Arc::clone(self.payloads()),
        ))
    }

    /// Typed [`submit_many`](Self::submit_many): one handle per item, in order.
    pub async fn submit_many_calls<T: Task>(
        &self,
        task: &T,
        params: Vec<T::Params>,
    ) -> RustvelloResult<Vec<InvocationHandle<T::Result>>> {
        let calls = params
            .into_iter()
            .map(|params| Call::new(task, params).to_dto())
            .collect::<RustvelloResult<Vec<_>>>()?;
        let ids = self
            .orchestrator
            .submit_many(&self.config, &self.task_catalog, calls, None)
            .await?;
        Ok(ids
            .into_iter()
            .map(|id| {
                InvocationHandle::new(
                    id,
                    self.orchestrator.invocation_control(),
                    self.orchestrator.state_backend(),
                    std::sync::Arc::clone(self.payloads()),
                )
            })
            .collect())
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
        let id = self
            .submit_with_id(
                invocation_id,
                &call.task_id,
                call.serialized_arguments,
                trace_context,
            )
            .await?;
        Ok(InvocationHandle::new(
            id,
            self.orchestrator.invocation_control(),
            self.orchestrator.state_backend(),
            std::sync::Arc::clone(self.payloads()),
        ))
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
            let id = self
                .submit_step_with_trace_context(
                    root,
                    slot?,
                    &call.task_id,
                    call.serialized_arguments,
                    None,
                )
                .await?;
            Ok(InvocationHandle::new(
                id,
                self.orchestrator.invocation_control(),
                self.orchestrator.state_backend(),
                std::sync::Arc::clone(self.payloads()),
            ))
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
    ) -> RustvelloResult<InvocationId> {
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
    /// a runner whose language matches the task ID can execute it. An error in
    /// synchronous dev mode, where no runner exists.
    pub async fn submit_foreign_call<F: ForeignTask>(
        &self,
        task: &F,
        params: F::Params,
    ) -> RustvelloResult<InvocationHandle<F::Result>> {
        let task_id = task.task_id();
        if !self.task_catalog.contains(&task_id) {
            return Err(RustvelloError::TaskNotRegistered { task_id });
        }
        if self.config.dev_mode_force_sync {
            return Err(RustvelloError::Configuration {
                message: format!(
                    "{task_id} is a {} task: there is no code here to run it in synchronous dev \
                     mode (dev_mode_force_sync). Replace it in the test, or test with a worker",
                    task_id.language()
                ),
            });
        }

        let args = params_to_serialized_arguments(&params)?;
        let invocation_id = self.submit(&task_id, args).await?;

        Ok(InvocationHandle::new(
            invocation_id,
            self.orchestrator.invocation_control(),
            self.orchestrator.state_backend(),
            std::sync::Arc::clone(self.payloads()),
        ))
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
    /// - `true` → executes immediately with retry loop, returns `Invocation::Sync`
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
            Ok(Invocation::Sync(
                Self::run_sync_with_retries(task, params).await,
            ))
        } else {
            // Distributed path: delegate to submit_call
            let handle = self.submit_call(task, params).await?;
            Ok(Invocation::Distributed(handle))
        }
    }

    /// Execute a task synchronously with retry logic.
    ///
    /// Mirrors pynenc's `ConcurrentInvocation` retry behaviour. Async task
    /// bodies are awaited in place; synchronous bodies run inline as before.
    async fn run_sync_with_retries<T: Task>(
        task: &T,
        params: T::Params,
    ) -> SyncInvocation<T::Result>
    where
        T::Params: Clone,
    {
        let invocation_id = InvocationId::new();
        let max_retries = task.config().max_retries;

        let mut last_err = None;
        for attempt in 0..=max_retries {
            match task.run_async(params.clone()).await {
                Ok(result) => {
                    return SyncInvocation::success(invocation_id, result);
                }
                Err(e) => {
                    if attempt < max_retries {
                        tracing::warn!(
                            "Sync invocation:{} status:failed (attempt {}/{}): {}",
                            invocation_id,
                            attempt + 1,
                            max_retries,
                            e
                        );
                    }
                    last_err = Some(e);
                }
            }
        }

        SyncInvocation::failed(
            invocation_id,
            last_err.unwrap_or_else(|| RustvelloError::Internal {
                message: "retry loop exited without result".into(),
            }),
        )
    }
}
