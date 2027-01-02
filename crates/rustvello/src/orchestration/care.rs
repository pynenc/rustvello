//! The atomic service looks after a store that nobody else looks after.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rustvello_core::error::RustvelloError;
use rustvello_proto::identifiers::RunnerId;

use super::Orchestrator;
use crate::runner::failure_log::FailureLog;

/// The backend keeps to a shorter time by itself; this is for one that does not.
const LIMIT: Duration = Duration::from_secs(6);

pub(super) struct Care {
    /// The backend said that there is nothing to look after.
    is_needless: AtomicBool,
    failures: FailureLog,
}

impl Default for Care {
    fn default() -> Self {
        Self {
            is_needless: AtomicBool::new(false),
            failures: FailureLog::new("the care for the store"),
        }
    }
}

impl Orchestrator {
    /// `false` once the backend said that its store needs no care: a database
    /// server has its own tools.
    pub(crate) fn store_wants_care(&self) -> bool {
        !self.care.is_needless.load(Ordering::Relaxed)
    }

    /// One look at the store and what helps it, by the runner whose turn it is. An
    /// error is logged: the turn goes on.
    pub(crate) async fn care_for_store(&self, by: &RunnerId) {
        if !self.store_wants_care() {
            return;
        }
        let care = self.backends.state_backend.care_for_store(by.as_str());
        let done = match tokio::time::timeout(LIMIT, care).await {
            Ok(done) => done,
            Err(_) => Err(RustvelloError::connection_err("no answer in time")),
        };
        self.care.failures.record(&done);
        if matches!(done, Ok(None)) {
            self.care.is_needless.store(true, Ordering::Relaxed);
        }
    }
}

#[cfg(all(test, feature = "mem"))]
mod tests {
    use std::sync::Arc;

    use rustvello_mem::broker::MemBroker;
    use rustvello_mem::orchestrator::MemOrchestrator;
    use rustvello_mem::state_backend::MemStateBackend;

    use super::*;

    #[tokio::test]
    async fn a_store_without_a_need_is_asked_once() {
        let orchestrator = Orchestrator::for_runner(
            Arc::new(MemOrchestrator::new()),
            Arc::new(MemStateBackend::new()),
            Arc::new(MemBroker::new()),
            None,
            None,
            0.0,
        );
        // What a runner clones remembers it too.
        let clone = orchestrator.clone();
        assert!(orchestrator.store_wants_care());
        clone.care_for_store(&RunnerId::new()).await;
        assert!(!orchestrator.store_wants_care());
    }
}
