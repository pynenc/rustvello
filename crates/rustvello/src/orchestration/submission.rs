use std::time::Duration;

use rustvello_core::context::{
    get_or_create_runner_context, with_invocation_context, RunnerContext,
};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::observability::{
    capture_w3c_trace_context, is_valid_w3c_trace_context, TaskAttemptContext, TaskLifecycleEvent,
    TraceContextCarrier, WorkerTelemetryContext,
};
use rustvello_core::publication::{PublicationRoute, SubmissionPublication, MAX_SUBMIT_BLOCK};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_core::steps::StepSlot;
use rustvello_core::workflow::WorkflowRoot;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::status::{
    ConcurrencyControlType, InvocationStatus, InvocationStatusRecord, ALL_STATUSES,
};

use crate::task_catalog::TaskCatalog;

use super::Orchestrator;

/// What one submission writes, and who submits it.
struct PreparedSubmission {
    records: SubmissionPublication,
    caller: RunnerContext,
}

impl Orchestrator {
    pub(crate) async fn submit_with_registration_control(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        task_id: &TaskId,
        args: SerializedArguments,
    ) -> RustvelloResult<InvocationId> {
        let task = task_catalog
            .get(task_id)
            .ok_or_else(|| RustvelloError::TaskNotRegistered {
                task_id: task_id.clone(),
            })?;
        let config = task_catalog.resolve_config(app_config, task_id, task.config());

        if config.registration_concurrency != ConcurrencyControlType::Unlimited {
            let non_terminal: Vec<_> = ALL_STATUSES
                .iter()
                .copied()
                .filter(|status| !status.is_terminal())
                .collect();
            let requested_key = crate::task_config::concurrency_arguments(
                config.registration_concurrency,
                &config.key_arguments,
                &args,
            );
            // Compare digests: a stored value equals its inline text.
            let requested_key = requested_key
                .as_ref()
                .map(SerializedArguments::cc_arg_pairs);

            for invocation_id in self
                .backends
                .invocation_control
                .get_existing_invocations(task_id, None, &non_terminal)
                .await?
            {
                if config.registration_concurrency == ConcurrencyControlType::Task {
                    return Ok(invocation_id);
                }
                let invocation = self
                    .backends
                    .state_backend
                    .get_invocation(&invocation_id)
                    .await?;
                let call = self
                    .backends
                    .state_backend
                    .get_call(&invocation.call_id)
                    .await?;
                let existing_key = crate::task_config::concurrency_arguments(
                    config.registration_concurrency,
                    &config.key_arguments,
                    &call.serialized_arguments,
                );
                if existing_key.as_ref().map(SerializedArguments::cc_arg_pairs) == requested_key {
                    return Ok(invocation_id);
                }
            }
        }

        self.submit(
            app_config,
            task_catalog,
            CallDTO::new(task_id.clone(), args),
        )
        .await
    }

    /// Submit one registered task through the complete persistence and routing use case.
    pub(crate) async fn submit(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        call: CallDTO,
    ) -> RustvelloResult<InvocationId> {
        self.submit_with_trace_context(app_config, task_catalog, call, None)
            .await
    }

    pub(crate) async fn submit_with_trace_context(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        call: CallDTO,
        explicit_trace_context: Option<TraceContextCarrier>,
    ) -> RustvelloResult<InvocationId> {
        self.submit_with_id(app_config, task_catalog, call, explicit_trace_context, None)
            .await
    }

    pub(crate) async fn submit_with_id(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        call: CallDTO,
        explicit_trace_context: Option<TraceContextCarrier>,
        requested_id: Option<InvocationId>,
    ) -> RustvelloResult<InvocationId> {
        if requested_id.is_some() {
            self.require_crash_consistent_publication()?;
        }
        self.submit_one(
            app_config,
            task_catalog,
            call,
            explicit_trace_context,
            requested_id,
        )
        .await
    }

    /// Submit `call` as the workflow step `slot`. The child's id is saved with
    /// the step before the child is submitted, so every attempt submits the
    /// same child: a repeated submission finds it instead of creating another.
    pub(crate) async fn submit_step(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        root: &WorkflowRoot,
        slot: StepSlot,
        call: CallDTO,
        explicit_trace_context: Option<TraceContextCarrier>,
    ) -> RustvelloResult<InvocationId> {
        if !task_catalog.contains(&call.task_id) {
            return Err(RustvelloError::TaskNotRegistered {
                task_id: call.task_id,
            });
        }
        let trace_context = Self::resolve_trace_context(explicit_trace_context)?;
        let child = root.begin_child(slot, &call, trace_context).await?;
        // Without atomic publication a repeated submission would write the
        // child's records again, so look for it first. By its status: that is the
        // last record, and from then on it is noted for its queue.
        if child.saved && self.publication()?.is_none() {
            match self
                .backends
                .invocation_control
                .get_invocation_status(&child.invocation_id)
                .await
            {
                Ok(_) => return Ok(child.invocation_id),
                Err(RustvelloError::InvocationNotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        self.submit_one(
            app_config,
            task_catalog,
            call,
            Some(child.trace_context),
            Some(child.invocation_id),
        )
        .await
    }

    async fn submit_one(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        call: CallDTO,
        explicit_trace_context: Option<TraceContextCarrier>,
        requested_id: Option<InvocationId>,
    ) -> RustvelloResult<InvocationId> {
        let publication = self.publication()?;
        let submission = self
            .prepare_submission(
                app_config,
                task_catalog,
                call,
                explicit_trace_context,
                requested_id,
            )
            .await?;
        let invocation_id = submission.records.invocation.invocation_id.clone();
        let created = if let Some(publication) = publication {
            publication.submit(submission.records.clone()).await?
        } else {
            self.write_submission(&submission).await?;
            true
        };
        if created {
            self.report_submitted(app_config, vec![submission]).await;
        }
        Ok(invocation_id)
    }

    /// Submit many calls, in order. Each block of up to
    /// [`MAX_SUBMIT_BLOCK`] calls is one transaction where the backend
    /// supports it; other backends submit one call after another.
    pub(crate) async fn submit_many(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        calls: Vec<CallDTO>,
        explicit_trace_context: Option<TraceContextCarrier>,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let total = calls.len();
        let mut submitted = Vec::with_capacity(total);
        let mut calls = calls.into_iter().peekable();
        while calls.peek().is_some() {
            let block: Vec<CallDTO> = calls.by_ref().take(MAX_SUBMIT_BLOCK).collect();
            let ids = self
                .submit_block(
                    app_config,
                    task_catalog,
                    block,
                    explicit_trace_context.as_ref(),
                )
                .await
                .map_err(|(saved, error)| {
                    match submitted.len() + saved {
                        // Nothing was saved: the plain error says it all.
                        0 => error,
                        saved => RustvelloError::PartialSubmission {
                            submitted: saved,
                            total,
                            source: Box::new(error),
                        },
                    }
                })?;
            submitted.extend(ids);
        }
        Ok(submitted)
    }

    /// One block; an error carries how many of its calls were saved.
    async fn submit_block(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        calls: Vec<CallDTO>,
        trace_context: Option<&TraceContextCarrier>,
    ) -> Result<Vec<InvocationId>, (usize, RustvelloError)> {
        let publication = self
            .publication()
            .map_err(|error| (0, error))?
            .filter(|publication| publication.submits_blocks_atomically());
        let Some(publication) = publication else {
            let mut ids = Vec::with_capacity(calls.len());
            for call in calls {
                let id = self
                    .submit_with_trace_context(
                        app_config,
                        task_catalog,
                        call,
                        trace_context.cloned(),
                    )
                    .await
                    .map_err(|error| (ids.len(), error))?;
                ids.push(id);
            }
            return Ok(ids);
        };
        let mut submissions = Vec::with_capacity(calls.len());
        for call in calls {
            submissions.push(
                self.prepare_submission(
                    app_config,
                    task_catalog,
                    call,
                    trace_context.cloned(),
                    None,
                )
                .await
                .map_err(|error| (0, error))?,
            );
        }
        publication
            .submit_block(submissions.iter().map(|s| s.records.clone()).collect())
            .await
            .map_err(|error| (0, error))?;
        let ids = submissions
            .iter()
            .map(|s| s.records.invocation.invocation_id.clone())
            .collect();
        self.report_submitted(app_config, submissions).await;
        Ok(ids)
    }

    /// Everything one submission writes, resolved from the caller's context.
    async fn prepare_submission(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        call: CallDTO,
        explicit_trace_context: Option<TraceContextCarrier>,
        requested_id: Option<InvocationId>,
    ) -> RustvelloResult<PreparedSubmission> {
        let task =
            task_catalog
                .get(&call.task_id)
                .ok_or_else(|| RustvelloError::TaskNotRegistered {
                    task_id: call.task_id.clone(),
                })?;
        let task_config = task_catalog.resolve_config(app_config, &call.task_id, task.config());
        // Large arguments go to the payload store before any record; a
        // too-large one fails here with nothing written.
        let invocation_id = requested_id.unwrap_or_default();
        let call = self
            .backends
            .payloads
            .seal_call_for(invocation_id.as_str(), call)
            .await?;
        let rate = self.rate_request(
            &call.task_id,
            &task_config,
            app_config.into(),
            &call.serialized_arguments,
        )?;
        let (parent_id, workflow) =
            Self::resolve_workflow(&invocation_id, &call.task_id, task_config.is_workflow_task);
        let invocation = Self::invocation_dto(
            invocation_id,
            call.task_id.clone(),
            call.call_id.clone(),
            parent_id,
            workflow,
        )
        .with_trace_context(Self::resolve_trace_context(explicit_trace_context)?);
        let mut caller = get_or_create_runner_context();
        if caller.app_id.as_ref() != app_config.app_id {
            caller = RunnerContext::external();
            caller.app_id = app_config.app_id.clone().into();
        }
        let records = SubmissionPublication {
            invocation,
            call,
            runner_id: caller.runner_id.clone(),
            runner_context: Some(StoredRunnerContext::from_runtime(&caller)),
            workflow_root: task_config.is_workflow_task,
            cc_arguments: None,
            rate,
            route: PublicationRoute {
                queue: task_config.queue,
                priority: task_config.priority,
            },
        };
        Ok(PreparedSubmission { records, caller })
    }

    /// The same records on a backend without atomic publication: ordered writes,
    /// the queue last.
    async fn write_submission(&self, prepared: &PreparedSubmission) -> RustvelloResult<()> {
        let SubmissionPublication {
            invocation,
            call,
            runner_id,
            workflow_root,
            rate,
            route,
            ..
        } = &prepared.records;
        let invocation_id = &invocation.invocation_id;
        self.backends
            .state_backend
            .upsert_invocation(invocation, call)
            .await?;
        if let (true, Some(workflow)) = (*workflow_root, invocation.workflow.as_ref()) {
            self.backends
                .state_backend
                .store_workflow_run(workflow)
                .await?;
        }
        self.ensure_runner_context_stored(&prepared.caller).await?;
        // The status last: a run that has one has all its records.
        let intent = self
            .note_queueing(
                invocation_id,
                &call.task_id,
                &route.queue,
                route.priority,
                Duration::ZERO,
            )
            .await?;
        self.backends
            .invocation_control
            .register_invocation_with_id(invocation_id, call, Some(runner_id))
            .await?;
        self.backends
            .state_backend
            .add_history(
                &InvocationHistory::new(
                    invocation_id.clone(),
                    InvocationStatusRecord::new(
                        InvocationStatus::Registered,
                        Some(runner_id.clone()),
                    ),
                    prepared.records.message(),
                )
                .with_runner(runner_id.clone()),
            )
            .await?;
        rustvello_core::failpoints::boundary("queue.status", invocation_id.as_str()).await?;
        self.queue_new(invocation_id, &call.task_id, route, rate.as_ref())
            .await?;
        rustvello_core::failpoints::boundary("queue.queued", invocation_id.as_str()).await?;
        self.drop_note(&intent).await;
        Ok(())
    }

    /// Report submissions that one caller made together.
    async fn report_submitted(&self, app_config: &AppConfig, submissions: Vec<PreparedSubmission>) {
        let Some(caller) = submissions.first().map(|first| first.caller.clone()) else {
            return;
        };
        let mut rated = Vec::new();
        for prepared in submissions {
            let SubmissionPublication {
                invocation,
                rate,
                route,
                ..
            } = prepared.records;
            if rate.is_some() {
                rated.push((invocation.invocation_id.clone(), invocation.task_id.clone()));
            }
            self.event_emitter
                .on_task_lifecycle(&TaskLifecycleEvent::submitted(TaskAttemptContext::new(
                    app_config.app_id.clone(),
                    invocation.task_id,
                    invocation.invocation_id,
                    0,
                    route.queue,
                    invocation.parent_invocation_id,
                    invocation.workflow,
                    WorkerTelemetryContext::from(&prepared.caller),
                    invocation.trace_context,
                )));
        }
        self.report_delayed(&caller, &rated).await;
    }

    fn resolve_trace_context(
        explicit: Option<TraceContextCarrier>,
    ) -> RustvelloResult<TraceContextCarrier> {
        let inherited = with_invocation_context(|context| context.trace_context.clone());
        let active = capture_w3c_trace_context();
        let carrier = explicit
            .or_else(|| (!active.is_empty()).then_some(active))
            .or(inherited)
            .unwrap_or_default();
        if !is_valid_w3c_trace_context(&carrier) {
            return Err(RustvelloError::Configuration {
                message: "invalid W3C traceparent or tracestate".to_string(),
            });
        }
        Ok(carrier)
    }

    fn resolve_workflow(
        invocation_id: &InvocationId,
        task_id: &TaskId,
        is_workflow_task: bool,
    ) -> (Option<InvocationId>, Option<WorkflowIdentity>) {
        let parent_info =
            with_invocation_context(|ctx| (ctx.invocation_id.clone(), ctx.workflow.clone()));

        match (parent_info, is_workflow_task) {
            (Some((parent_id, Some(parent_workflow))), false) => (
                Some(parent_id.clone()),
                Some(WorkflowIdentity::child(
                    parent_workflow.workflow_id,
                    parent_workflow.workflow_type,
                    parent_id,
                    parent_workflow.depth + 1,
                )),
            ),
            (Some((parent_id, Some(parent_workflow))), true) => (
                Some(parent_id),
                Some(WorkflowIdentity::sub_workflow(
                    invocation_id.clone(),
                    task_id.clone(),
                    parent_workflow.workflow_id,
                )),
            ),
            (Some((parent_id, None)), false) => (Some(parent_id), None),
            (Some((parent_id, None)), true) => (
                Some(parent_id),
                Some(WorkflowIdentity::root(
                    invocation_id.clone(),
                    task_id.clone(),
                )),
            ),
            (None, false) => (None, None),
            (None, true) => (
                None,
                Some(WorkflowIdentity::root(
                    invocation_id.clone(),
                    task_id.clone(),
                )),
            ),
        }
    }

    fn invocation_dto(
        invocation_id: InvocationId,
        task_id: TaskId,
        call_id: rustvello_proto::identifiers::CallId,
        parent_id: Option<InvocationId>,
        workflow: Option<WorkflowIdentity>,
    ) -> InvocationDTO {
        match workflow {
            Some(workflow) => {
                InvocationDTO::with_workflow(invocation_id, task_id, call_id, parent_id, workflow)
            }
            None => {
                let mut invocation = InvocationDTO::new(invocation_id, task_id, call_id);
                invocation.parent_invocation_id = parent_id;
                invocation
            }
        }
    }

    async fn ensure_runner_context_stored(
        &self,
        context: &rustvello_core::context::RunnerContext,
    ) -> RustvelloResult<()> {
        let runner_id = context.runner_id.to_string();
        {
            let cache = self.stored_runner_cache.lock().await;
            if cache.contains(&runner_id) {
                return Ok(());
            }
        }

        if self
            .backends
            .state_backend
            .get_runner_context(&runner_id)
            .await?
            .is_some()
        {
            self.stored_runner_cache.lock().await.insert(runner_id);
            return Ok(());
        }

        self.backends
            .state_backend
            .store_runner_context(&StoredRunnerContext::from_runtime(context))
            .await?;
        self.stored_runner_cache.lock().await.insert(runner_id);
        Ok(())
    }
}
