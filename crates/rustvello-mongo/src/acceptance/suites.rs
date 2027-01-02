//! The shared suites of a publication, which only a replica set has.

use std::sync::Arc;

use rustvello_test_suite::lifecycle::BackendTriple;

use super::Fixture;
use crate::databases::TestDatabase;

async fn make_triple() -> (Option<Arc<TestDatabase>>, BackendTriple) {
    let f = Fixture::new().await;
    let triple = BackendTriple {
        broker: Arc::new(f.broker),
        orchestrator: Arc::new(f.control),
        state_backend: Arc::new(f.state),
    };
    (f.lease, triple)
}

mod rate_suite {
    use super::*;
    rustvello_test_suite::rate_publication_suite!(ignored: make_triple().await);
}

mod publication_suite {
    use super::*;
    rustvello_test_suite::publication_suite!(ignored: make_triple().await);
}

mod suspension_suite {
    use super::*;
    rustvello_test_suite::suspension_suite!(ignored: make_triple().await);
}
