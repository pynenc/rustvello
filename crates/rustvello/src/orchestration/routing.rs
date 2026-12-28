//! Call routing and rerouting use cases.

use std::collections::HashMap;
use std::time::Duration;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::publication::PublicationRoute;
use rustvello_core::rate::RateRequest;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use crate::task_catalog::TaskCatalog;

use super::{queue_note, Orchestrator};

/// Result of a `route_call` composite operation.
#[derive(Debug)]
#[non_exhaustive]
pub enum RouteCallResult {
    /// A new invocation was created and routed.
    New(InvocationId),
    /// An existing REGISTERED invocation was reused (same call_id).
    Reused(InvocationId),
    /// An existing REGISTERED invocation was found with a different call_id.
    /// The caller decides: reuse or raise `on_diff_non_key_args_raise`.
    ReusedDifferentCall {
        invocation_id: InvocationId,
        existing_call_id: CallId,
    },
}

impl Orchestrator {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn route_catalog_call(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        new_invocation_id: &InvocationId,
        call_dto: &CallDTO,
        cc_args: Option<&SerializedArguments>,
        registration_cc: ConcurrencyControlType,
        index_cc: bool,
        runner_id: &RunnerId,
    ) -> RustvelloResult<RouteCallResult> {
        let (queue, priority) = task_catalog
            .routing_for(app_config, &call_dto.task_id)
            .ok_or_else(|| RustvelloError::TaskNotRegistered {
                task_id: call_dto.task_id.clone(),
            })?;
        let rate = self.catalog_rate_request(
            app_config,
            task_catalog,
            &call_dto.task_id,
            &call_dto.serialized_arguments,
        )?;
        self.route_call_with(
            new_invocation_id,
            call_dto,
            cc_args,
            registration_cc,
            index_cc,
            runner_id,
            PublicationRoute { queue, priority },
            rate,
        )
        .await
    }

    pub(crate) async fn reroute_catalog_invocations(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        invocation_ids: &[InvocationId],
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        let mut routes = HashMap::with_capacity(invocation_ids.len());
        for invocation_id in invocation_ids {
            let invocation = self
                .backends
                .state_backend
                .get_invocation(invocation_id)
                .await?;
            let route = task_catalog
                .routing_for(app_config, &invocation.task_id)
                .ok_or_else(|| RustvelloError::TaskNotRegistered {
                    task_id: invocation.task_id,
                })?;
            routes.insert(invocation_id.clone(), route);
        }
        self.reroute_invocations(invocation_ids, runner_id, &routes)
            .await
    }

    /// Route a call: check registration CC, create or reuse an invocation, route.
    ///
    /// Mirrors pynenc's `BaseOrchestrator.route_call()`:
    /// 1. If `registration_cc == Unlimited`: always create a new invocation.
    /// 2. Else: query existing REGISTERED invocations with matching CC args.
    ///    - No match -> create new.
    ///    - Match with same `call_id` -> reuse.
    ///    - Match with different `call_id` -> return `ReusedDifferentCall`.
    /// 3. For new invocations: register, persist, index CC, and publish.
    #[allow(clippy::too_many_arguments)]
    pub async fn route_call(
        &self,
        new_invocation_id: &InvocationId,
        call_dto: &CallDTO,
        cc_args: Option<&SerializedArguments>,
        registration_cc: ConcurrencyControlType,
        index_cc: bool,
        runner_id: &RunnerId,
        queue_name: &str,
        priority: f64,
    ) -> RustvelloResult<RouteCallResult> {
        self.route_call_with(
            new_invocation_id,
            call_dto,
            cc_args,
            registration_cc,
            index_cc,
            runner_id,
            PublicationRoute {
                queue: queue_name.to_owned(),
                priority,
            },
            None,
        )
        .await
    }

    /// [`Self::route_call`] for a task whose rate limit is known.
    #[allow(clippy::too_many_arguments)]
    async fn route_call_with(
        &self,
        new_invocation_id: &InvocationId,
        call_dto: &CallDTO,
        cc_args: Option<&SerializedArguments>,
        registration_cc: ConcurrencyControlType,
        index_cc: bool,
        runner_id: &RunnerId,
        route: PublicationRoute,
        rate: Option<RateRequest>,
    ) -> RustvelloResult<RouteCallResult> {
        if registration_cc == ConcurrencyControlType::Unlimited {
            return self
                .create_and_route_invocation(
                    new_invocation_id,
                    call_dto,
                    cc_args,
                    index_cc,
                    runner_id,
                    route,
                    rate,
                )
                .await
                .map(RouteCallResult::New);
        }

        let existing = self
            .backends
            .invocation_control
            .get_existing_invocations(&call_dto.task_id, cc_args, &[InvocationStatus::Registered])
            .await?;

        if let Some(existing_inv_id) = existing.into_iter().next() {
            let existing_inv = self
                .backends
                .state_backend
                .get_invocation(&existing_inv_id)
                .await?;

            if existing_inv.call_id == call_dto.call_id {
                return Ok(RouteCallResult::Reused(existing_inv_id));
            }
            return Ok(RouteCallResult::ReusedDifferentCall {
                invocation_id: existing_inv_id,
                existing_call_id: existing_inv.call_id,
            });
        }

        self.create_and_route_invocation(
            new_invocation_id,
            call_dto,
            cc_args,
            index_cc,
            runner_id,
            route,
            rate,
        )
        .await
        .map(RouteCallResult::New)
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_and_route_invocation(
        &self,
        invocation_id: &InvocationId,
        call_dto: &CallDTO,
        cc_args: Option<&SerializedArguments>,
        index_cc: bool,
        runner_id: &RunnerId,
        route: PublicationRoute,
        rate: Option<RateRequest>,
    ) -> RustvelloResult<InvocationId> {
        // Seal before any write; concurrency arguments reuse the sealed
        // values so a large one is never copied into an index record.
        let sealed = self
            .backends
            .payloads
            .seal_call_for(invocation_id.as_str(), call_dto.clone())
            .await?;
        let call_dto = &sealed;
        let sealed_cc = cc_args.map(|args| sealed_cc_arguments(args, call_dto));
        let cc_args = sealed_cc.as_ref();
        let inv_dto = InvocationDTO::new(
            invocation_id.clone(),
            call_dto.task_id.clone(),
            call_dto.call_id.clone(),
        );

        if let Some(publication) = self.publication()? {
            let created = publication
                .submit(rustvello_core::publication::SubmissionPublication {
                    invocation: inv_dto,
                    call: call_dto.clone(),
                    runner_id: runner_id.clone(),
                    runner_context: None,
                    workflow_root: false,
                    cc_arguments: if index_cc { cc_args.cloned() } else { None },
                    rate,
                    route,
                })
                .await?;
            if created {
                self.report_published_status(
                    invocation_id,
                    runner_id,
                    InvocationStatus::Registered,
                    &call_dto.task_id,
                    call_dto.serialized_arguments.0.clone(),
                )
                .await?;
            }
            return Ok(invocation_id.clone());
        }

        self.backends
            .state_backend
            .upsert_invocation(&inv_dto, call_dto)
            .await?;
        let intent = self
            .note_queueing(
                invocation_id,
                &call_dto.task_id,
                &route.queue,
                route.priority,
                Duration::ZERO,
            )
            .await?;

        let record = self
            .backends
            .invocation_control
            .register_invocation_with_id(invocation_id, call_dto, Some(runner_id))
            .await?;

        let note = queue_note(&route.queue);
        let history = InvocationHistory::new(invocation_id.clone(), record.clone(), note)
            .with_runner(runner_id.clone());
        self.backends.state_backend.add_history(&history).await?;

        if let Some(ref tm) = self.backends.trigger_manager {
            let ctx = rustvello_proto::trigger::StatusContext {
                invocation_id: invocation_id.clone(),
                task_id: call_dto.task_id.clone(),
                status: record.status,
                arguments: call_dto.serialized_arguments.0.clone(),
            };
            tm.report_status_change(&ctx).await?;
        }

        if index_cc {
            self.backends
                .invocation_control
                .index_for_concurrency_control(invocation_id, &call_dto.task_id, cc_args)
                .await?;
        }

        self.queue_new(invocation_id, &call_dto.task_id, &route, rate.as_ref())
            .await?;
        self.drop_note(&intent).await;

        Ok(invocation_id.clone())
    }

    /// Reroute a set of invocations: transition to Rerouted, then re-enqueue.
    ///
    /// Invalid status transitions are skipped because they normally mean a
    /// racing runner already moved the invocation.
    pub async fn reroute_invocations(
        &self,
        invocation_ids: &[InvocationId],
        runner_id: &RunnerId,
        routes: &HashMap<InvocationId, (String, f64)>,
    ) -> RustvelloResult<()> {
        for inv_id in invocation_ids {
            if let Some(publication) = self.publication()? {
                let (queue, priority) =
                    routes.get(inv_id).ok_or_else(|| RustvelloError::Internal {
                        message: format!("missing routing for invocation {inv_id}"),
                    })?;
                match publication
                    .change(
                        inv_id,
                        runner_id,
                        rustvello_core::publication::PublicationChange::Reroute(
                            rustvello_core::publication::PublicationRoute {
                                queue: queue.clone(),
                                priority: *priority,
                            },
                        ),
                        false,
                    )
                    .await
                {
                    Ok(_) | Err(RustvelloError::InvalidStatusTransition { .. }) => {}
                    Err(error) => return Err(error),
                }
                continue;
            }
            let (queue, priority) = routes.get(inv_id).ok_or_else(|| RustvelloError::Internal {
                message: format!("missing routing for invocation {inv_id}"),
            })?;
            let task_id = self
                .backends
                .state_backend
                .get_invocation(inv_id)
                .await?
                .task_id;
            let intent = self
                .note_queueing(inv_id, &task_id, queue, *priority, Duration::ZERO)
                .await?;
            match self
                .backends
                .invocation_control
                .set_invocation_status(inv_id, InvocationStatus::Rerouted, Some(runner_id))
                .await
            {
                Ok(record) => {
                    let history = InvocationHistory::new(inv_id.clone(), record.clone(), None)
                        .with_runner(runner_id.clone());
                    let _ = self.backends.state_backend.add_history(&history).await;

                    if let Some(ref tm) = self.backends.trigger_manager {
                        let (task_id, arguments) = self.get_trigger_context(inv_id).await;
                        let ctx = rustvello_proto::trigger::StatusContext {
                            invocation_id: inv_id.clone(),
                            task_id,
                            status: InvocationStatus::Rerouted,
                            arguments,
                        };
                        let _ = tm.report_status_change(&ctx).await;
                    }

                    self.queue_noted(&intent, Duration::ZERO).await?;
                }
                Err(RustvelloError::InvalidStatusTransition { .. }) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

/// Concurrency arguments with each value taken from the sealed call when it
/// has the same name and digest, so a large value is a reference there too.
fn sealed_cc_arguments(cc_args: &SerializedArguments, call: &CallDTO) -> SerializedArguments {
    let mut aligned = SerializedArguments::new();
    for (name, value) in &cc_args.0 {
        let value = match call.serialized_arguments.0.get(name) {
            Some(sealed) if sealed.digest() == value.digest() => sealed.clone(),
            _ => value.clone(),
        };
        aligned.0.insert(name.clone(), value);
    }
    aligned
}
