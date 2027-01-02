//! Park and wake: runs refused by their concurrency limit.
//!
//! With `on_concurrency_limit = wait`, a refused run is set to
//! `ConcurrencyControlled` once and parked under its task and concurrency
//! key, in arrival order. When a run of the task frees its place (a final
//! status, a retry, a cancellation, a recovery that releases the place), the
//! oldest parked run of a key with a free place gets that place reserved and
//! goes back to its queue as `Rerouted`. Nothing polls in between.
//!
//! Backends with a transactional publication (SQLite, PostgreSQL, Celler) park and
//! wake inside the transaction that releases the place. The others wake
//! right after the release; the maintenance sweep repairs a wake or a park
//! lost in a crash. Where both are one transaction nothing gets lost, and the sweep only
//! looks for runs that wait for a limit that a task no longer has.
//!
//! There can be a key for each customer and very many parked runs. So the end of a run
//! looks at the keys of its task only when they are few ([`FEW_KEYS`]), else at its own,
//! and a pass of the sweep looks at a part of all keys and goes on there the next time.

use std::collections::HashSet;
use std::sync::{MutexGuard, PoisonError};
use std::time::Duration;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{ParkedInvocation, MAX_WAKES_PER_KEY};
use rustvello_core::page::{PageSize, RunCursor, RunFilter, MAX_BATCH_IDS};
use rustvello_core::publication::{PublicationChange, PublicationRoute};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::{AppConfig, OnConcurrencyLimit, TaskConfig};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use crate::task_catalog::TaskCatalog;

use super::at_once::AT_ONCE;
use super::Orchestrator;

/// The end of a run wakes all keys of a task with no more parked keys than this.
const FEW_KEYS: usize = 16;

/// Keys with parked runs that one pass of the sweep looks at.
const KEYS_PER_PASS: usize = 500;

/// Pages of refused runs that one pass looks for among the parked ones.
const REFUSED_PAGES_PER_PASS: usize = 4;

/// Parked runs of one key that get a new limit in one pass.
const RAISED_PER_PASS: usize = 1000;

type Key = (TaskId, String);

/// Where the last pass of the sweep stopped.
#[derive(Default)]
pub(super) struct ParkedLook {
    /// `None`: the next pass begins with the first key.
    key: Option<Key>,
    /// `None`: the next pass begins with the newest refused run.
    refused: Option<RunCursor>,
    /// Keys that got a new limit on this way through all keys.
    raised: HashSet<Key>,
    /// The same of the way before: these may have more runs with the old limit, behind
    /// those that got the new one.
    raised_before: HashSet<Key>,
    /// Tasks whose parked runs were woken on this way through all keys.
    woken: HashSet<TaskId>,
}

impl ParkedLook {
    fn go_on_after(&mut self, key: Option<Key>) {
        if key.is_none() {
            self.raised_before = std::mem::take(&mut self.raised);
            self.woken.clear();
        }
        self.key = key;
    }
}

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
        let written = if let Some(publication) = self.publication()? {
            // Its queue entry has to go with it, and its place in the line.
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
        let cc_key = parked.cc_key.clone();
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
        if let Err(error) = self.wake_key(task_id, &cc_key, runner_id).await {
            tracing::warn!(%invocation_id, "waking parked runs failed (the sweep retries): {error}");
        }
        Ok(())
    }

    /// Wake parked runs of `task_id` whose key has a free place. Of a task with very many
    /// keys the sweep does the rest.
    pub(crate) async fn wake_parked(
        &self,
        task_id: &TaskId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        if let Some(publication) = self.publication()? {
            if publication.wakes_parked_in_transaction() {
                for invocation_id in publication.wake_parked(task_id, runner_id).await? {
                    self.report_status_with_lookup(
                        &invocation_id,
                        runner_id,
                        InvocationStatus::Rerouted,
                        task_id,
                    )
                    .await?;
                }
                return Ok(());
            }
        }
        let keys = self
            .backends
            .invocation_control
            .parked_keys(Some(task_id), None, PageSize::new(KEYS_PER_PASS))
            .await?;
        for (_, cc_key) in &keys.items {
            self.wake_key(task_id, cc_key, runner_id).await?;
        }
        Ok(())
    }

    /// Give the free places of one key to its oldest parked runs. Returns how many went
    /// back to their queue.
    async fn wake_key(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        runner_id: &RunnerId,
    ) -> RustvelloResult<usize> {
        let control = &self.backends.invocation_control;
        let mut woken = 0;
        for _ in 0..MAX_WAKES_PER_KEY {
            let Some(parked) = control.wake_next_parked(task_id, cc_key).await? else {
                break;
            };
            woken += usize::from(self.route_woken(&parked, runner_id).await?);
        }
        Ok(woken)
    }

    /// Wake parked runs of the task of `invocation_id`, which just released
    /// its place. Cheap when nothing is parked: one read.
    pub(crate) async fn wake_after_release(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        if self.wakes_in_transaction()? {
            return Ok(());
        }
        let control = &self.backends.invocation_control;
        let any = control.parked_keys(None, None, PageSize::new(1)).await?;
        if any.items.is_empty() {
            return Ok(());
        }
        let invocation = self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await?;
        let task_id = &invocation.task_id;
        if !control.has_parked(task_id).await? {
            return Ok(());
        }
        let keys = control
            .parked_keys(Some(task_id), None, PageSize::new(FEW_KEYS + 1))
            .await?;
        let mut keys: Vec<String> = keys.items.into_iter().map(|(_, cc_key)| cc_key).collect();
        if keys.len() > FEW_KEYS {
            keys = self.keys_of(&invocation, &keys[0]).await?;
        }
        let runner_id = rustvello_core::context::get_or_create_runner_context().runner_id;
        for cc_key in &keys {
            self.wake_key(task_id, cc_key, &runner_id).await?;
        }
        Ok(())
    }

    /// The key that the place of this run had, from its arguments: the limit counts all
    /// of them, or only those that it counts of a run parked with `parked_key`.
    async fn keys_of(
        &self,
        invocation: &InvocationDTO,
        parked_key: &str,
    ) -> RustvelloResult<Vec<String>> {
        let control = &self.backends.invocation_control;
        let Some(parked) = control
            .oldest_parked(&invocation.task_id, parked_key)
            .await?
        else {
            return Ok(Vec::new());
        };
        let call = self
            .backends
            .state_backend
            .get_call(&invocation.call_id)
            .await?;
        let mut args = call.serialized_arguments;
        let mut keys = vec![SerializedArguments::cc_key(Some(&args))];
        args.0.retain(|name, _| parked.cc_args.0.contains_key(name));
        keys.push(SerializedArguments::cc_key(Some(&args)));
        keys.dedup();
        Ok(keys)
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

    /// Whether the store parks and wakes in the transaction that frees the place, so
    /// that neither can get lost.
    fn wakes_in_transaction(&self) -> RustvelloResult<bool> {
        let publication = self.publication()?;
        Ok(publication.is_some_and(|publication| publication.wakes_parked_in_transaction()))
    }

    /// Park the `ConcurrencyControlled` runs that are missing from the parked set: some
    /// pages of them per pass.
    async fn repark_lost(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
    ) -> RustvelloResult<()> {
        let refused =
            RunFilter::default().with_statuses(&[InvocationStatus::ConcurrencyControlled]);
        let control = &self.backends.invocation_control;
        for _ in 0..REFUSED_PAGES_PER_PASS {
            let after = self.parked_look().refused.clone();
            let page = control
                .list_runs(&refused, after.as_ref(), PageSize::new(MAX_BATCH_IDS))
                .await?;
            let ids: Vec<InvocationId> = page
                .items
                .into_iter()
                .map(|run| run.invocation_id)
                .collect();
            if !ids.is_empty() {
                let parked = control.parked_among(&ids).await?;
                let parked: HashSet<InvocationId> = parked.into_iter().collect();
                let is_lost = |id: &InvocationId| !parked.contains(id);
                let lost: Vec<_> = ids.into_iter().filter(is_lost).collect();
                self.at_once.each(&lost, |invocation_id| async move {
                    if let Err(error) = self.repark(app_config, task_catalog, invocation_id).await {
                        tracing::warn!(%invocation_id, "parked-run sweep could not park: {error}");
                    }
                })
                .await;
            }
            let is_last = page.next.is_none();
            self.parked_look().refused = page.next;
            if is_last {
                break;
            }
        }
        Ok(())
    }

    /// Maintenance sweep: park `ConcurrencyControlled` runs missing from the parked set
    /// (a park lost in a crash; only where it can get lost), then look at a part of the
    /// keys with parked runs: see [`Self::sweep_key`]. Tasks this runner does not know
    /// are left alone: another version of the program may know them.
    ///
    /// Returns the number of runs sent back to their queue.
    pub(crate) async fn sweep_parked_invocations(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_id: &RunnerId,
    ) -> RustvelloResult<u32> {
        if !self.wakes_in_transaction()? {
            self.repark_lost(app_config, task_catalog).await?;
        }
        let after = self.parked_look().key.clone();
        let page = self
            .backends
            .invocation_control
            .parked_keys(None, after.as_ref(), PageSize::new(KEYS_PER_PASS))
            .await?;
        if self.wakes_in_transaction()? {
            // An end gives its place to its own key, and looks at the others only when they
            // are few. Once per way through all keys, every key of a task has its turn.
            for (task_id, _) in &page.items {
                if self.parked_look().woken.insert(task_id.clone()) {
                    self.wake_parked(task_id, runner_id).await?;
                }
            }
        }
        let mut woken = 0;
        for key in page.items {
            let Some(definition) = task_catalog.get(&key.0) else {
                continue;
            };
            let config = task_catalog.resolve_config(app_config, &key.0, definition.config());
            match self.sweep_key(&key, &config, runner_id).await {
                Ok(count) => woken += count,
                Err(error) => {
                    // After this one, so that a bad key cannot hold up the others.
                    self.parked_look().go_on_after(Some(key));
                    return Err(error);
                }
            }
        }
        self.parked_look().go_on_after(page.next);
        if woken > 0 {
            tracing::info!("parked-run sweep: {woken} run(s) sent back to their queue");
        }
        Ok(u32::try_from(woken).unwrap_or(u32::MAX))
    }

    /// Wake the parked runs of one key that have a free place (a wake lost in a crash),
    /// under the limit that the task has now.
    ///
    /// A run is parked with the limit that its task had then, and it wakes by that one.
    /// Under a higher limit, or none, it could wait for ever while new runs pass it. So
    /// it gets the limit of today, or goes back to its queue when there is none.
    async fn sweep_key(
        &self,
        key: &Key,
        config: &TaskConfig,
        runner_id: &RunnerId,
    ) -> RustvelloResult<usize> {
        let (task_id, cc_key) = key;
        let wakes = self.wakes_in_transaction()?;
        if config.concurrency_control == ConcurrencyControlType::Unlimited {
            return self.release_key(task_id, cc_key, wakes, runner_id).await;
        }
        let control = &self.backends.invocation_control;
        let Some(oldest) = control.oldest_parked(task_id, cc_key).await? else {
            return Ok(0);
        };
        let limit = config.running_concurrency.unwrap_or(1);
        let has_more = self.parked_look().raised_before.contains(key);
        if oldest.limit < limit || has_more {
            let raised = control
                .raise_parked_limit(task_id, cc_key, limit, RAISED_PER_PASS)
                .await?;
            if raised > 0 {
                self.parked_look().raised.insert(key.clone());
            }
        }
        if !wakes {
            return self.wake_key(task_id, cc_key, runner_id).await;
        }
        // The store gives a place away when a run of the key ends. Only the places that
        // are new go here, back to the queue, where the limit of today counts.
        let new_places = limit.saturating_sub(oldest.limit) as usize;
        if new_places == 0 {
            return Ok(0);
        }
        let parked = control
            .list_parked(task_id, cc_key, None, PageSize::new(new_places))
            .await?;
        let mut woken = 0;
        for parked in &parked.items {
            woken += usize::from(self.route_woken(parked, runner_id).await?);
        }
        Ok(woken)
    }

    /// The task has no limit any more: all parked runs of this key go back to their queue.
    async fn release_key(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        wakes: bool,
        runner_id: &RunnerId,
    ) -> RustvelloResult<usize> {
        let control = &self.backends.invocation_control;
        let mut woken = 0;
        let mut after = None;
        loop {
            let page = control
                .list_parked(
                    task_id,
                    cc_key,
                    after.as_ref(),
                    PageSize::new(MAX_BATCH_IDS),
                )
                .await?;
            // After an error the rest waits for the next pass: the store may be away.
            for some in page.items.chunks(AT_ONCE) {
                let released = self.at_once.each(some, |parked| async move {
                    // Where the store wakes them, the change below does it. Elsewhere a
                    // crash between the two is what `repark_lost` repairs.
                    let id = &parked.invocation_id;
                    if !wakes && !control.remove_parked_invocation(id).await? {
                        return Ok(false);
                    }
                    self.route_woken(parked, runner_id).await
                });
                for released in released.await {
                    woken += usize::from(released?);
                }
            }
            after = page.next;
            if after.is_none() {
                return Ok(woken);
            }
        }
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

    fn parked_look(&self) -> MutexGuard<'_, ParkedLook> {
        self.parked_look
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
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
