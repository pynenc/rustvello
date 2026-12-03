//! Retention purge of finished invocations (`auto_final_invocation_purge_hours`).
//!
//! One pass reads the oldest finished invocations from the purge schedule,
//! a bounded number per batch, and removes every stored record of each one:
//! state first (with the finished joins it was a member of), then its holds
//! on stored payloads, then control records (the schedule entry last), then
//! runner contexts nothing refers to any more. Each pass also sweeps stored
//! payloads that nobody holds (see [`rustvello_core::payload`]). See
//! [`rustvello_core::purge`] for the rules and the per-backend record lists.
//!
//! An invocation is kept, and checked again one retention period later, when
//! it is not final, when another invocation waits on it, or when its parent or
//! workflow root is not final. One invocation's error is logged and the pass
//! continues with the next.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::purge::{purge_cutoff, PURGE_BATCH_SIZE, PURGE_MAX_BATCHES_PER_PASS};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::InvocationDTO;

use super::Orchestrator;

/// What the purge did with one scheduled invocation.
#[derive(Debug, PartialEq, Eq)]
enum PurgeOutcome {
    Purged,
    /// Still needed; rescheduled.
    Kept,
}

impl Orchestrator {
    /// Remove the finished invocations older than the retention
    /// (`auto_final_invocation_purge_hours`); does nothing when it is 0.
    ///
    /// Returns how many invocations were removed.
    pub(crate) async fn run_auto_purge(&self) -> RustvelloResult<usize> {
        // Payloads left by a crash between their write and their hold are
        // removed even when retention is off.
        match self.backends.payloads.sweep().await {
            Ok(0) => {}
            Ok(n) => tracing::info!("payload sweep: removed {n} unused stored value(s)"),
            Err(error) => tracing::warn!(%error, "payload sweep failed; retried next pass"),
        }
        if self.auto_purge_delay_secs == 0 {
            return Ok(0);
        }
        let Some(cutoff) = purge_cutoff(self.auto_purge_delay_secs) else {
            return Ok(0);
        };
        self.purge_finished_before(cutoff).await
    }

    /// Purge finished invocations scheduled at or before `cutoff`, in bounded
    /// batches. Returns how many were removed.
    pub async fn purge_finished_before(&self, cutoff: DateTime<Utc>) -> RustvelloResult<usize> {
        let control = &self.backends.invocation_control;
        let mut purged = 0;
        let mut runners = BTreeSet::new();
        for _ in 0..PURGE_MAX_BATCHES_PER_PASS {
            let due = control.due_for_purge(cutoff, PURGE_BATCH_SIZE).await?;
            let full_batch = due.len() >= PURGE_BATCH_SIZE;
            for invocation_id in due {
                match self.purge_one(&invocation_id, &mut runners).await {
                    Ok(PurgeOutcome::Purged) => purged += 1,
                    Ok(PurgeOutcome::Kept) => {}
                    Err(error) => {
                        tracing::warn!(%invocation_id, %error, "purge of a finished invocation failed; retried later");
                        // Move it to the back so it cannot block the next batches.
                        if let Err(error) = control.schedule_auto_purge(&invocation_id).await {
                            tracing::warn!(%invocation_id, %error, "could not reschedule the purge");
                        }
                    }
                }
            }
            if !full_batch {
                break;
            }
        }
        if let Err(error) = self.remove_unused_runner_contexts(runners, cutoff).await {
            tracing::warn!(%error, "purge of unused runner contexts failed");
        }
        Ok(purged)
    }

    async fn purge_one(
        &self,
        invocation_id: &InvocationId,
        runners: &mut BTreeSet<String>,
    ) -> RustvelloResult<PurgeOutcome> {
        let control = &self.backends.invocation_control;
        let state = &self.backends.state_backend;
        match control.get_invocation_status(invocation_id).await {
            Ok(record) if !record.status.is_terminal() => return self.keep(invocation_id).await,
            // Not found: a previous purge removed the control part already.
            Ok(_) | Err(RustvelloError::InvocationNotFound { .. }) => {}
            Err(error) => return Err(error),
        }
        if !control.get_waiters(invocation_id).await?.is_empty() {
            return self.keep(invocation_id).await;
        }
        let invocation = match state.get_invocation(invocation_id).await {
            Ok(invocation) => Some(invocation),
            Err(RustvelloError::InvocationNotFound { .. }) => None,
            Err(error) => return Err(error),
        };
        if let Some(invocation) = &invocation {
            if self.needed_by_parent(invocation).await? {
                return self.keep(invocation_id).await;
            }
            for entry in state.get_history(invocation_id).await? {
                if let Some(runner) = entry.runner_id.or(entry.status_record.runner_id) {
                    runners.insert(runner.as_str().to_owned());
                }
            }
        }
        let _removed = state.purge_invocation(invocation_id).await?;
        // Its stored values go at a later sweep, unless another invocation
        // holds the same content.
        self.backends
            .payloads
            .release(invocation_id.as_str())
            .await?;
        // Finished joins it belonged to; open ones still need their members.
        if let Err(error) = state.remove_finished_joins_of(invocation_id).await {
            tracing::warn!(%invocation_id, %error, "purge of finished joins failed");
        }
        control.remove_invocation(invocation_id).await?;
        Ok(PurgeOutcome::Purged)
    }

    async fn keep(&self, invocation_id: &InvocationId) -> RustvelloResult<PurgeOutcome> {
        self.backends
            .invocation_control
            .schedule_auto_purge(invocation_id)
            .await?;
        Ok(PurgeOutcome::Kept)
    }

    /// Whether the invocation's parent or workflow root is still not final.
    async fn needed_by_parent(&self, invocation: &InvocationDTO) -> RustvelloResult<bool> {
        let workflow_root = invocation
            .workflow
            .as_ref()
            .map(|workflow| &workflow.workflow_id)
            .filter(|root| **root != invocation.invocation_id);
        for owner in invocation.parent_invocation_id.iter().chain(workflow_root) {
            match self
                .backends
                .invocation_control
                .get_invocation_status(owner)
                .await
            {
                Ok(record) if !record.status.is_terminal() => return Ok(true),
                Ok(_) | Err(RustvelloError::InvocationNotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(false)
    }

    /// Remove the contexts of runners that started before `cutoff`, that no
    /// stored invocation refers to and that have no child runner left; then
    /// check their parents the same way.
    async fn remove_unused_runner_contexts(
        &self,
        mut candidates: BTreeSet<String>,
        cutoff: DateTime<Utc>,
    ) -> RustvelloResult<()> {
        let state = &self.backends.state_backend;
        let mut checked = BTreeSet::new();
        while let Some(runner_id) = candidates.pop_first() {
            if !checked.insert(runner_id.clone()) {
                continue;
            }
            let Some(context) = state.get_runner_context(&runner_id).await? else {
                continue;
            };
            if context.started_at >= cutoff
                || state.runner_is_referenced(&runner_id).await?
                || !state
                    .get_runner_contexts_by_parent(&runner_id)
                    .await?
                    .is_empty()
            {
                continue;
            }
            state.remove_runner_context(&runner_id).await?;
            if let Some(parent) = context.parent_runner_id {
                // Its last child may just have gone: check the parent again.
                checked.remove(&parent);
                candidates.insert(parent);
            }
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "mem"))]
mod tests {
    use std::sync::Arc;

    use rustvello_core::orchestrator::{InvocationControlBackend, OrchestratorStatus};
    use rustvello_core::payload::PayloadManager;
    use rustvello_core::state_backend::{StateBackend, StateBackendCore};
    use rustvello_mem::broker::MemBroker;
    use rustvello_mem::orchestrator::MemOrchestrator;
    use rustvello_mem::payload_store::MemPayloadStore;
    use rustvello_mem::state_backend::MemStateBackend;
    use rustvello_proto::call::{CallDTO, SerializedArguments};
    use rustvello_proto::config::PayloadConfig;
    use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
    use rustvello_proto::invocation::InvocationDTO;
    use rustvello_proto::status::InvocationStatus;

    use super::Orchestrator;

    struct Fixture {
        orchestrator: Orchestrator,
        control: Arc<MemOrchestrator>,
        state: Arc<MemStateBackend>,
        runner: RunnerId,
    }

    fn fixture() -> Fixture {
        fixture_with(PayloadConfig::default())
    }

    fn fixture_with(config: PayloadConfig) -> Fixture {
        let control = Arc::new(MemOrchestrator::new());
        let state = Arc::new(MemStateBackend::new());
        let payloads = Arc::new(PayloadManager::new(
            Arc::new(MemPayloadStore::new()),
            config,
        ));
        let orchestrator = Orchestrator::new(
            Arc::clone(&control) as Arc<dyn InvocationControlBackend>,
            Arc::clone(&state) as Arc<dyn StateBackend>,
            Arc::new(MemBroker::new()),
            payloads,
            None,
            168.0,
        );
        Fixture {
            orchestrator,
            control,
            state,
            runner: RunnerId::new(),
        }
    }

    async fn add(f: &Fixture, parent: Option<&InvocationId>, finished: bool) -> InvocationId {
        let id = InvocationId::new();
        let call = CallDTO::new(TaskId::new("tests", "work"), SerializedArguments::new());
        f.control
            .register_invocation_with_id(&id, &call, None)
            .await
            .unwrap();
        let mut invocation =
            InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone());
        invocation.parent_invocation_id = parent.cloned();
        f.state.upsert_invocation(&invocation, &call).await.unwrap();
        f.control
            .set_invocation_status(&id, InvocationStatus::Pending, Some(&f.runner))
            .await
            .unwrap();
        f.control
            .set_invocation_status(&id, InvocationStatus::Running, Some(&f.runner))
            .await
            .unwrap();
        if finished {
            finish(f, &id).await;
        }
        id
    }

    async fn finish(f: &Fixture, id: &InvocationId) {
        f.control
            .set_invocation_status(id, InvocationStatus::Success, Some(&f.runner))
            .await
            .unwrap();
        f.control.schedule_auto_purge(id).await.unwrap();
    }

    #[tokio::test]
    async fn a_running_parent_keeps_its_finished_children() {
        let f = fixture();
        let alone = add(&f, None, true).await;
        let parent = add(&f, None, false).await;
        let child = add(&f, Some(&parent), true).await;

        let purged = f
            .orchestrator
            .purge_finished_before(chrono::Utc::now())
            .await
            .unwrap();
        assert_eq!(purged, 1);
        assert!(f.state.get_invocation(&alone).await.is_err());
        assert!(f.control.get_invocation_status(&alone).await.is_err());
        assert!(f.state.get_invocation(&child).await.is_ok());
        assert!(f.control.get_invocation_status(&child).await.is_ok());

        finish(&f, &parent).await;
        let purged = f
            .orchestrator
            .purge_finished_before(chrono::Utc::now())
            .await
            .unwrap();
        assert_eq!(purged, 2);
        for id in [&parent, &child] {
            assert!(f.state.get_invocation(id).await.is_err());
            assert!(f.control.get_invocation_status(id).await.is_err());
        }
    }

    #[tokio::test]
    async fn purge_releases_stored_arguments_for_the_sweep() {
        let f = fixture_with(PayloadConfig::default().with_inline_threshold(16));
        let payloads = Arc::clone(f.orchestrator.payloads());
        let mut args = SerializedArguments::new();
        args.insert("rows", format!("\"{}\"", "r".repeat(100)));
        let call = payloads
            .seal_call(CallDTO::new(TaskId::new("tests", "work"), args))
            .await
            .unwrap();
        assert!(call.serialized_arguments.has_stored());

        let id = InvocationId::new();
        f.control
            .register_invocation_with_id(&id, &call, None)
            .await
            .unwrap();
        let invocation = InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone());
        f.state.upsert_invocation(&invocation, &call).await.unwrap();
        payloads.hold_call(id.as_str(), &call).await.unwrap();
        for status in [InvocationStatus::Pending, InvocationStatus::Running] {
            f.control
                .set_invocation_status(&id, status, Some(&f.runner))
                .await
                .unwrap();
        }
        finish(&f, &id).await;

        // A cutoff in the future: only the holder protects the value.
        let later = chrono::Utc::now() + chrono::TimeDelta::minutes(1);
        assert_eq!(payloads.store().sweep(later).await.unwrap(), 0);
        let purged = f
            .orchestrator
            .purge_finished_before(chrono::Utc::now())
            .await
            .unwrap();
        assert_eq!(purged, 1);
        assert_eq!(payloads.store().sweep(later).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn retention_zero_purges_nothing() {
        let f = fixture();
        let id = add(&f, None, true).await;
        let keep = Orchestrator::new(
            Arc::clone(&f.control) as Arc<dyn InvocationControlBackend>,
            Arc::clone(&f.state) as Arc<dyn StateBackend>,
            Arc::new(MemBroker::new()),
            Arc::new(PayloadManager::new(
                Arc::new(MemPayloadStore::new()),
                PayloadConfig::default(),
            )),
            None,
            0.0,
        );
        assert_eq!(keep.run_auto_purge().await.unwrap(), 0);
        assert!(f.state.get_invocation(&id).await.is_ok());
    }
}
