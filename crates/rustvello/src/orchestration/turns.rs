//! Work that one process does for all of them.
//!
//! Recovery, triggers and the like look at the whole store, so of a thousand processes
//! one is enough. Each such [`Service`] has a turn in the store. Who asks first has it,
//! and keeps it by asking again. It is free at once when that process stops in order
//! ([`leave`](rustvello_core::orchestrator::OrchestratorRecovery::leave)), and after
//! two rounds when the process was killed.
//!
//! A turn saves work and protects nothing: two processes that do the same at the same
//! moment, because a turn ran out, must do no harm.

use std::future::Future;
use std::time::Duration;

use rustvello_core::error::RustvelloError;
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::RunnerId;

use super::Orchestrator;
use crate::task_catalog::TaskCatalog;

/// Rounds are never shorter, whatever the settings say.
const SHORTEST_ROUND: Duration = Duration::from_millis(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Service {
    Triggers,
    /// The runs of dead workers, and what else a killed process left half-done.
    Recovery,
    /// Joins that nobody completed and parked runs that nobody woke.
    JoinsAndParked,
    /// Old runs, stored values and workers.
    Purge,
    Care,
    Gauges,
}

impl Service {
    fn name(self) -> &'static str {
        match self {
            Self::Triggers => "triggers",
            Self::Recovery => "recovery",
            Self::JoinsAndParked => "joins and parked",
            Self::Purge => "purge",
            Self::Care => "care",
            Self::Gauges => "gauges",
        }
    }

    /// Whether a process does it only for the tasks it knows.
    fn needs_tasks(self) -> bool {
        matches!(self, Self::Triggers | Self::Recovery | Self::JoinsAndParked)
    }
}

/// How often a process asks for the turn of the atomic service.
pub(crate) fn atomic_service_round(config: &AppConfig) -> Duration {
    let seconds = config.atomic_service_check_interval_minutes * 60.0;
    // Below zero or no number: the default.
    Duration::try_from_secs_f64(seconds).unwrap_or(Duration::from_secs(30))
}

impl Orchestrator {
    /// Do `work` if this process has the turn of `service`, and keep the turn while it
    /// lasts. `every` is how often the process asks. `None`: somebody else does it.
    pub(crate) async fn in_turn<T>(
        &self,
        service: Service,
        task_catalog: &TaskCatalog,
        runner_id: &RunnerId,
        every: Duration,
        work: impl Future<Output = T>,
    ) -> Option<T> {
        let name = self.turn_name(service, task_catalog);
        let every = every.max(SHORTEST_ROUND);
        if !self.has_turn(&name, runner_id, every).await {
            return None;
        }
        tokio::select! {
            biased;
            done = work => Some(done),
            () = self.keep_turn(&name, runner_id, every) => None,
        }
    }

    /// Workers with other tasks have a turn of their own: a run whose task only they
    /// know would wait for ever for the one that has the turn.
    fn turn_name(&self, service: Service, task_catalog: &TaskCatalog) -> String {
        let name = service.name();
        if !service.needs_tasks() {
            return name.to_owned();
        }
        let tasks = task_catalog.fingerprint();
        let watches = if self.backends.trigger_manager.is_some() {
            " with triggers"
        } else {
            ""
        };
        format!("{name}{watches} {tasks}")
    }

    /// Never ends.
    async fn keep_turn(&self, name: &str, runner_id: &RunnerId, every: Duration) {
        loop {
            tokio::time::sleep(every).await;
            self.has_turn(name, runner_id, every).await;
        }
    }

    async fn has_turn(&self, name: &str, runner_id: &RunnerId, every: Duration) -> bool {
        // Two rounds: one question that comes late does not cost the turn.
        let hold = every.saturating_mul(2);
        let control = &self.backends.invocation_control;
        let taken = control.take_turn(name, runner_id, hold).await;
        if matches!(taken, Err(RustvelloError::NotSupported { .. })) {
            // A store without turns: every process does everything.
            return true;
        }
        self.turn_failures.record(&taken);
        taken.unwrap_or(false)
    }
}

#[cfg(all(test, feature = "mem"))]
mod tests {
    use std::sync::Arc;

    use rustvello_core::orchestrator::OrchestratorRecovery;
    use rustvello_mem::broker::MemBroker;
    use rustvello_mem::orchestrator::MemOrchestrator;
    use rustvello_mem::state_backend::MemStateBackend;
    use rustvello_proto::config::TaskConfig;
    use rustvello_proto::identifiers::TaskId;

    use super::*;

    const ROUND: Duration = Duration::from_secs(60);

    fn store() -> (Arc<MemOrchestrator>, Orchestrator) {
        let control = Arc::new(MemOrchestrator::new());
        let orchestrator = Orchestrator::for_runner(
            Arc::clone(&control) as _,
            Arc::new(MemStateBackend::new()),
            Arc::new(MemBroker::new()),
            None,
            None,
            0.0,
        );
        (control, orchestrator)
    }

    fn that_know(tasks: &[&str]) -> TaskCatalog {
        let mut catalog = TaskCatalog::new();
        for task in tasks {
            catalog
                .register_task(
                    TaskId::new("tests", *task),
                    TaskConfig::default(),
                    Arc::new(|_| Ok("null".to_owned())),
                )
                .unwrap();
        }
        catalog
    }

    #[tokio::test(start_paused = true)]
    async fn one_process_has_the_turn_until_it_leaves_or_is_silent() {
        let (control, orchestrator) = store();
        let tasks = that_know(&["a"]);
        let [first, second, third] = [RunnerId::new(), RunnerId::new(), RunnerId::new()];
        let asks = async |runner: &RunnerId| {
            orchestrator
                .in_turn(Service::Recovery, &tasks, runner, ROUND, async {})
                .await
                .is_some()
        };
        assert!(asks(&first).await);
        for _ in 0..5 {
            assert!(!asks(&second).await);
            tokio::time::sleep(ROUND).await;
            assert!(asks(&first).await, "the one that has it keeps it");
        }
        // It stops in order: no pause.
        control.leave(std::slice::from_ref(&first)).await.unwrap();
        assert!(asks(&second).await);
        // It is killed: two rounds.
        assert!(!asks(&third).await);
        tokio::time::sleep(ROUND * 2).await;
        assert!(asks(&third).await);
    }

    #[tokio::test(start_paused = true)]
    async fn long_work_keeps_the_turn() {
        let (_, orchestrator) = store();
        let tasks = that_know(&["a"]);
        let (busy, other) = (RunnerId::new(), RunnerId::new());
        let work = tokio::time::sleep(ROUND * 10);
        let asks = async {
            tokio::time::sleep(ROUND * 9).await;
            orchestrator
                .in_turn(Service::Purge, &tasks, &other, ROUND, async {})
                .await
        };
        let (done, taken) = tokio::join!(
            orchestrator.in_turn(Service::Purge, &tasks, &busy, ROUND, work),
            asks
        );
        assert_eq!((done, taken), (Some(()), None));
    }

    #[test]
    fn only_processes_that_know_the_same_tasks_share_a_turn() {
        let (_, orchestrator) = store();
        let name = |service, tasks: &[&str]| orchestrator.turn_name(service, &that_know(tasks));
        for service in [
            Service::Triggers,
            Service::Recovery,
            Service::JoinsAndParked,
        ] {
            assert_eq!(name(service, &["a", "b"]), name(service, &["b", "a"]));
            assert_ne!(name(service, &["a", "b"]), name(service, &["a"]));
        }
        for service in [Service::Purge, Service::Care, Service::Gauges] {
            assert_eq!(name(service, &["a"]), name(service, &["b"]));
        }
    }
}
