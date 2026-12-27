//! Park and wake: runs refused by their concurrency limit.
//!
//! With `on_concurrency_limit = wait`, a refused run is set to
//! `ConcurrencyControlled` once and parked under its task and concurrency
//! key, in arrival order. When a run of the task frees its place (a final
//! status, a retry, a cancellation, a recovery that releases the place), the
//! oldest parked run of a key with a free place gets that place reserved and
//! goes back to its queue as `Rerouted`. Nothing polls in between.
//!
//! Backends with a transactional publication (SQLite, PostgreSQL) park and
//! wake inside the transaction that releases the place. The others wake
//! right after the release; the maintenance sweep repairs a wake or a park
//! lost in a crash.

use std::collections::{BTreeSet, HashSet};
use std::time::Duration;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{ParkedInvocation, MAX_WAKES_PER_KEY};
use rustvello_core::publication::{PublicationChange, PublicationRoute};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::{AppConfig, OnConcurrencyLimit, TaskConfig};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use crate::task_catalog::TaskCatalog;

use super::Orchestrator;

impl Orchestrator {
    /// Apply the task's `on_concurrency_limit` to a run the limit refused.
    ///
    /// `Skip` ends it as `ConcurrencyControlledFinal`; `Wait` parks it. A
    /// workflow that comes back from a sleep or a signal is always parked:
    /// `skip` is for new runs, not for one that is half done.
    pub(crate) async fn refuse_for_concurrency(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<()> {
        if config.on_concurrency_limit == OnConcurrencyLimit::Wait
            || self.is_waking(invocation_id).await?
        {
            let runner = runner_id.cloned().unwrap_or_else(|| {
                rustvello_core::context::get_or_create_runner_context().runner_id
            });
            return self
                .park_refused(invocation_id, task_id, config, cc_args, &runner)
                .await;
        }
        let dropped = InvocationStatus::ConcurrencyControlledFinal;
        let is_rated = config.rate_limit.is_some();
        let publication = self.publication()?.filter(|_| is_rated);
        let written = if let Some(publication) = publication {
            // Its queue entry holds a place in the line and has to go with it.
            let runner = runner_id.cloned().unwrap_or_else(|| {
                rustvello_core::context::get_or_create_runner_context().runner_id
            });
            let change = PublicationChange::Status(dropped);
            let auto_purge = self.auto_purge_delay_secs > 0;
            publication
                .change(invocation_id, &runner, change, auto_purge)
                .await
                .map(drop)
        } else {
            self.backends
                .invocation_control
                .set_invocation_status(invocation_id, dropped, runner_id)
                .await
                .map(drop)
        };
        match written {
            Ok(()) => {
                if is_rated {
                    self.leave_line(invocation_id).await;
                }
                // A dropped run is final: the joins it belongs to count it.
                self.report_join_member_final(invocation_id).await;
                Ok(())
            }
            Err(RustvelloError::InvalidStatusTransition { .. }) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Set a refused run to `ConcurrencyControlled` (one history entry), drop
    /// its queued entry and park it. A run that already moved on is left alone.
    async fn park_refused(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        let parked = ParkedInvocation::new(
            invocation_id.clone(),
            task_id.clone(),
            cc_args,
            config.running_concurrency.unwrap_or(1),
            config.queue.clone(),
            config.priority,
        );
        if let Some(publication) = self.publication()? {
            match publication
                .change(
                    invocation_id,
                    runner_id,
                    PublicationChange::Park(parked),
                    false,
                )
                .await
            {
                Ok(_) => {}
                Err(RustvelloError::InvalidStatusTransition { .. }) => return Ok(()),
                Err(error) => return Err(error),
            }
            self.report_status_with_lookup(
                invocation_id,
                runner_id,
                InvocationStatus::ConcurrencyControlled,
                task_id,
            )
            .await?;
            if publication.wakes_parked_in_transaction() {
                return Ok(());
            }
        } else {
            match self
                .set_invocation_status(
                    invocation_id,
                    InvocationStatus::ConcurrencyControlled,
                    runner_id,
                )
                .await
            {
                Ok(_) => {}
                Err(RustvelloError::InvalidStatusTransition { .. }) => return Ok(()),
                Err(error) => return Err(error),
            }
            self.backends
                .invocation_control
                .park_invocation(&parked)
                .await?;
            if config.rate_limit.is_some() {
                self.leave_line(invocation_id).await;
            }
        }
        // A place freed between the refusal and the park woke nobody.
        if let Err(error) = self.wake_parked(task_id, runner_id).await {
            tracing::warn!(%invocation_id, "waking parked runs failed (the sweep retries): {error}");
        }
        Ok(())
    }

    /// Wake parked runs of `task_id` whose key has a free place.
    ///
    /// Returns the runs sent back to their queue.
    pub(crate) async fn wake_parked(
        &self,
        task_id: &TaskId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        if let Some(publication) = self.publication()? {
            if publication.wakes_parked_in_transaction() {
                let woken = publication.wake_parked(task_id, runner_id).await?;
                for invocation_id in &woken {
                    self.report_status_with_lookup(
                        invocation_id,
                        runner_id,
                        InvocationStatus::Rerouted,
                        task_id,
                    )
                    .await?;
                }
                return Ok(woken);
            }
        }
        let mut woken = Vec::new();
        for (task, cc_key) in self
            .backends
            .invocation_control
            .get_parked_keys(Some(task_id))
            .await?
        {
            for _ in 0..MAX_WAKES_PER_KEY {
                let Some(parked) = self
                    .backends
                    .invocation_control
                    .wake_next_parked(&task, &cc_key)
                    .await?
                else {
                    break;
                };
                if self.route_woken(&parked, runner_id).await? {
                    woken.push(parked.invocation_id);
                }
            }
        }
        Ok(woken)
    }

    /// Wake parked runs of the task of `invocation_id`, which just released
    /// its place. Cheap when nothing is parked: one read.
    pub(crate) async fn wake_after_release(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        if self
            .publication()?
            .is_some_and(|publication| publication.wakes_parked_in_transaction())
        {
            return Ok(());
        }
        let parked_keys = self
            .backends
            .invocation_control
            .get_parked_keys(None)
            .await?;
        if parked_keys.is_empty() {
            return Ok(());
        }
        let task_id = self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await?
            .task_id;
        if !parked_keys.iter().any(|(task, _)| *task == task_id) {
            return Ok(());
        }
        let runner_id = rustvello_core::context::get_or_create_runner_context().runner_id;
        self.wake_parked(&task_id, &runner_id).await?;
        Ok(())
    }

    /// Send a woken run (its place already reserved) back to its queue as
    /// `Rerouted`. Returns `false` when the run moved on meanwhile.
    async fn route_woken(
        &self,
        parked: &ParkedInvocation,
        runner_id: &RunnerId,
    ) -> RustvelloResult<bool> {
        let invocation_id = &parked.invocation_id;
        let written = if let Some(publication) = self.publication()? {
            let route = PublicationRoute {
                queue: parked.queue.clone(),
                priority: parked.priority,
            };
            publication
                .change(
                    invocation_id,
                    runner_id,
                    PublicationChange::Reroute(route),
                    false,
                )
                .await
                .map(|_| None)
        } else {
            let intent = self
                .note_queueing(
                    invocation_id,
                    &parked.task_id,
                    &parked.queue,
                    parked.priority,
                    Duration::ZERO,
                )
                .await?;
            self.set_invocation_status(invocation_id, InvocationStatus::Rerouted, runner_id)
                .await
                .map(|_| Some(intent))
        };
        match written {
            Ok(noted) => {
                if let Some(intent) = noted {
                    self.queue_noted(&intent, Duration::ZERO).await?;
                } else {
                    self.report_status_with_lookup(
                        invocation_id,
                        runner_id,
                        InvocationStatus::Rerouted,
                        &parked.task_id,
                    )
                    .await?;
                }
                Ok(true)
            }
            Err(RustvelloError::InvalidStatusTransition { .. })
            | Err(RustvelloError::StatusRaceCondition { .. }) => {
                // Cancelled (or woken by someone else) meanwhile: give back
                // the place reserved for it unless it still runs.
                if let Ok(record) = self
                    .backends
                    .invocation_control
                    .get_invocation_status(invocation_id)
                    .await
                {
                    if record.status.is_terminal() {
                        self.backends
                            .invocation_control
                            .remove_from_concurrency_index(invocation_id)
                            .await?;
                    }
                }
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// Maintenance sweep: park `ConcurrencyControlled` runs missing from the
    /// parked set (a park lost in a crash), then wake every key with a free
    /// place (a wake lost in a crash). A task whose limit was removed wakes
    /// all its parked runs. Tasks this runner does not know are left alone.
    ///
    /// Returns the number of runs sent back to their queue.
    pub(crate) async fn sweep_parked_invocations(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_id: &RunnerId,
    ) -> RustvelloResult<u32> {
        let control = &self.backends.invocation_control;
        let mut parked_ids: HashSet<InvocationId> = HashSet::new();
        for (task, cc_key) in control.get_parked_keys(None).await? {
            for parked in control.get_parked_invocations(&task, &cc_key).await? {
                parked_ids.insert(parked.invocation_id);
            }
        }
        for invocation_id in control
            .get_invocations_by_status(InvocationStatus::ConcurrencyControlled, None)
            .await?
        {
            if parked_ids.contains(&invocation_id) {
                continue;
            }
            if let Err(error) = self.repark(app_config, task_catalog, &invocation_id).await {
                tracing::warn!(%invocation_id, "parked-run sweep could not park: {error}");
            }
        }

        let tasks: BTreeSet<String> = control
            .get_parked_keys(None)
            .await?
            .into_iter()
            .map(|(task, _)| task.to_string())
            .collect();
        let mut woken = 0_u32;
        for task in tasks {
            let Ok(task_id) = task.parse::<TaskId>() else {
                continue;
            };
            let Some(definition) = task_catalog.get(&task_id) else {
                continue;
            };
            let config = task_catalog.resolve_config(app_config, &task_id, definition.config());
            let count = if config.concurrency_control == ConcurrencyControlType::Unlimited {
                self.release_all_parked(&task_id, runner_id).await?
            } else {
                self.wake_parked(&task_id, runner_id).await?.len()
            };
            woken = woken.saturating_add(u32::try_from(count).unwrap_or(u32::MAX));
        }
        if woken > 0 {
            tracing::info!("parked-run sweep: {woken} run(s) sent back to their queue");
        }
        Ok(woken)
    }

    /// Park a `ConcurrencyControlled` run found outside the parked set, keeping
    /// its arrival time (the time it became `ConcurrencyControlled`).
    async fn repark(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        let invocation = self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await?;
        let Some(definition) = task_catalog.get(&invocation.task_id) else {
            return Ok(());
        };
        let config =
            task_catalog.resolve_config(app_config, &invocation.task_id, definition.config());
        let call = self
            .backends
            .state_backend
            .get_call(&invocation.call_id)
            .await?;
        let record = self
            .backends
            .invocation_control
            .get_invocation_status(invocation_id)
            .await?;
        if record.status != InvocationStatus::ConcurrencyControlled {
            return Ok(());
        }
        let cc_args = crate::task_config::concurrency_arguments(
            config.concurrency_control,
            &config.key_arguments,
            &call.serialized_arguments,
        );
        let mut parked = ParkedInvocation::new(
            invocation_id.clone(),
            invocation.task_id.clone(),
            cc_args.as_ref(),
            config.running_concurrency.unwrap_or(1),
            config.queue.clone(),
            config.priority,
        );
        parked.parked_at = record.timestamp;
        self.backends
            .invocation_control
            .park_invocation(&parked)
            .await
    }

    /// Send every parked run of a task back to its queue (its limit is gone).
    async fn release_all_parked(
        &self,
        task_id: &TaskId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<usize> {
        let control = &self.backends.invocation_control;
        let mut woken = 0;
        for (task, cc_key) in control.get_parked_keys(Some(task_id)).await? {
            for parked in control.get_parked_invocations(&task, &cc_key).await? {
                if control
                    .remove_parked_invocation(&parked.invocation_id)
                    .await?
                    && self.route_woken(&parked, runner_id).await?
                {
                    woken += 1;
                }
            }
        }
        Ok(woken)
    }

    /// Trigger notification for a status written through a publication.
    pub(super) async fn report_status_with_lookup(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
        status: InvocationStatus,
        task_id: &TaskId,
    ) -> RustvelloResult<()> {
        if self.backends.trigger_manager.is_none() {
            return Ok(());
        }
        let arguments = self.get_invocation_arguments(invocation_id).await;
        self.report_published_status(invocation_id, runner_id, status, task_id, arguments)
            .await
    }
}
