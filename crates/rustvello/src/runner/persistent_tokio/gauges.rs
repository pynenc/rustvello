//! The state of the queues and the workers, sent to the exporters by one runner.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rustvello_core::gauges::measure_app_gauges;

use super::PersistentTokioRunner;

/// How often the runner that has the turn calls [`PersistentTokioRunner::send_gauges`].
pub(super) const GAUGES_INTERVAL: Duration = Duration::from_secs(15);

/// Whether the last measurement failed, so that a store that is away for an hour
/// gives one warning.
static FAILING: AtomicBool = AtomicBool::new(false);

impl PersistentTokioRunner {
    /// Measure and send. The numbers are about the whole application, so only the
    /// runner that has the turn does it. A failure is only logged.
    pub(super) async fn send_gauges(&self) {
        let measured = measure_app_gauges(
            &self.control_plane.app_id,
            &self.control_plane.config,
            self.control_plane.broker.as_ref(),
            self.control_plane.orchestrator.as_ref(),
        )
        .await;
        match measured {
            Ok(gauges) => {
                FAILING.store(false, Ordering::Relaxed);
                self.emitter.on_app_gauges(&gauges);
            }
            Err(error) if FAILING.swap(true, Ordering::Relaxed) => {
                tracing::debug!(%error, "The gauges are still not measured");
            }
            Err(error) => {
                tracing::warn!(%error, "The gauges are not measured; tried again later");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use rustvello_core::broker::Broker;
    use rustvello_core::gauges::AppGauges;
    use rustvello_core::observability::{EventEmitter, EventLevel};
    use rustvello_core::orchestrator::InvocationControlBackend;
    use rustvello_core::runner::Runner;
    use rustvello_core::state_backend::StateBackend;
    use rustvello_core::task::TaskRegistry;
    use rustvello_proto::config::AppConfig;
    use rustvello_proto::identifiers::InvocationId;

    use super::*;

    #[derive(Clone, Default)]
    struct GaugeSink(Arc<Mutex<Vec<AppGauges>>>);

    impl EventEmitter for GaugeSink {
        fn on_app_gauges(&self, gauges: &AppGauges) {
            self.0.lock().unwrap().push(gauges.clone());
        }

        fn wants_app_gauges(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn the_gauges_are_about_the_whole_application() {
        let broker: Arc<dyn Broker> = Arc::new(rustvello_mem::broker::MemBroker::new());
        let orchestrator: Arc<dyn InvocationControlBackend> =
            Arc::new(rustvello_mem::orchestrator::MemOrchestrator::new());
        let state_backend: Arc<dyn StateBackend> =
            Arc::new(rustvello_mem::state_backend::MemStateBackend::new());
        let mut config = AppConfig::new("shop");
        config.broker_queues = vec!["default".to_owned(), "mail".to_owned()];
        let sink = GaugeSink::default();
        let runner = || {
            PersistentTokioRunner::new(
                "shop".to_owned(),
                config.clone(),
                Arc::clone(&broker),
                Arc::clone(&orchestrator),
                Arc::clone(&state_backend),
                Arc::new(TaskRegistry::new()),
                None,
            )
            .with_event_emitter(EventLevel::QueueConcurrency, sink.clone())
        };
        let runners = [runner(), runner()];
        for runner in &runners {
            runner.heartbeat().await.unwrap();
        }
        broker.route_invocation(&InvocationId::new()).await.unwrap();

        runners[0].send_gauges().await;

        let sent = sink.0.lock().unwrap().clone();
        let [gauges] = sent.as_slice() else {
            panic!("sent once: {sent:?}")
        };
        let queues: Vec<_> = gauges
            .queues
            .iter()
            .map(|queue| (queue.queue.as_str(), queue.waiting))
            .collect();
        assert_eq!(gauges.app_id, "shop");
        assert_eq!(queues, [("default", 1), ("mail", 0)]);
        assert_eq!((gauges.running, gauges.active_runners), (Some(0), Some(2)));
    }
}
