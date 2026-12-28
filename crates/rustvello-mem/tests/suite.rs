//! Integration tests using the shared test suite.

use std::sync::Arc;

use rustvello_mem::broker::MemBroker;
use rustvello_mem::orchestrator::MemOrchestrator;
use rustvello_mem::state_backend::MemStateBackend;
use rustvello_test_suite::lifecycle::BackendTriple;

mod broker_suite {
    use rustvello_mem::broker::MemBroker;
    rustvello_test_suite::broker_suite!(MemBroker::new());

    #[tokio::test]
    async fn suite_broker_forget_invocation() {
        rustvello_test_suite::broker::test_forget_invocation(&MemBroker::new()).await;
    }
}

mod waited_delivery_suite {
    use rustvello_mem::broker::MemBroker;
    rustvello_test_suite::waited_delivery_suite!(((), MemBroker::new()));
}

mod orchestrator_suite {
    use rustvello_mem::orchestrator::MemOrchestrator;
    rustvello_test_suite::orchestrator_suite!(MemOrchestrator::new());
}

mod waiting_suite {
    use rustvello_mem::orchestrator::MemOrchestrator;
    rustvello_test_suite::waiting_suite!(((), MemOrchestrator::new()));
}

mod state_backend_suite {
    use rustvello_mem::state_backend::MemStateBackend;
    rustvello_test_suite::state_backend_suite!(MemStateBackend::new());
}

mod join_suite {
    use rustvello_mem::state_backend::MemStateBackend;
    rustvello_test_suite::join_suite!(MemStateBackend::new());
}

mod trigger_suite {
    use rustvello_mem::trigger::MemTriggerStore;
    rustvello_test_suite::trigger_suite!(MemTriggerStore::new());
}

mod payload_store_suite {
    use rustvello_mem::payload_store::MemPayloadStore;
    rustvello_test_suite::payload_store_suite!(MemPayloadStore::new());
}

mod concurrency_suite {
    use rustvello_mem::orchestrator::MemOrchestrator;
    rustvello_test_suite::concurrency_suite!(MemOrchestrator::new());
}

fn make_triple() -> BackendTriple {
    BackendTriple {
        broker: Arc::new(MemBroker::new()),
        orchestrator: Arc::new(MemOrchestrator::new()),
        state_backend: Arc::new(MemStateBackend::new()),
    }
}

mod lifecycle_suite {
    use super::*;
    rustvello_test_suite::lifecycle_suite!(make_triple());
}

mod rate_suite {
    use super::*;
    rustvello_test_suite::rate_store_suite!(((), make_triple()));
}

mod queue_intent_suite {
    use super::*;
    rustvello_test_suite::queue_intent_suite!(((), make_triple()));
}

mod purge_suite {
    use std::sync::Arc;

    use rustvello_mem::orchestrator::MemOrchestrator;
    use rustvello_mem::payload_store::MemPayloadStore;
    use rustvello_mem::state_backend::MemStateBackend;
    use rustvello_test_suite::purge::PurgeBackends;

    rustvello_test_suite::purge_suite!(PurgeBackends {
        orchestrator: Arc::new(MemOrchestrator::new()),
        state_backend: Arc::new(MemStateBackend::new()),
        payload_store: Arc::new(MemPayloadStore::new()),
    });
}

#[test]
fn declared_guarantees_match_ports() {
    rustvello_test_suite::trigger::test_declared_guarantees(
        &rustvello_mem::orchestrator::MemOrchestrator::new(),
        &rustvello_mem::trigger::MemTriggerStore::new(),
    );
}
