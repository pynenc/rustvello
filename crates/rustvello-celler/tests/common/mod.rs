//! What the test programs of this crate share.
#![allow(dead_code)]

pub mod disk;
pub mod layouts;
pub mod program;
pub mod work;

use std::sync::Arc;

use rustvello_core::broker::Broker;
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::payload::PayloadStore;
use rustvello_core::publication::RuntimePublication;
use rustvello_core::rate::RateLimitStore;
use rustvello_core::state_backend::StateBackend;
use rustvello_core::trigger::TriggerStore;

/// All backends of one app over one store.
#[derive(Clone)]
pub struct Backends {
    pub broker: Arc<dyn Broker>,
    pub control: Arc<dyn InvocationControlBackend>,
    pub state: Arc<dyn StateBackend>,
    pub triggers: Arc<dyn TriggerStore>,
    pub payloads: Arc<dyn PayloadStore>,
    pub publication: Arc<dyn RuntimePublication>,
    pub rates: Arc<dyn RateLimitStore>,
}

impl Backends {
    pub fn new(
        broker: Arc<dyn Broker>,
        control: Arc<dyn InvocationControlBackend>,
        state: Arc<dyn StateBackend>,
        triggers: Arc<dyn TriggerStore>,
        payloads: Arc<dyn PayloadStore>,
    ) -> Self {
        let publication = control.runtime_publication().expect("one transaction");
        let rates = control.rate_limits().expect("rate limits");
        Self {
            broker,
            control,
            state,
            triggers,
            payloads,
            publication,
            rates,
        }
    }
}

/// The reference: SQLite in memory.
pub fn sqlite() -> Backends {
    over_sqlite(rustvello_sqlite::db::Database::in_memory().unwrap())
}

/// SQLite in a file, with the settings it has without being told.
pub fn sqlite_in(path: &std::path::Path) -> Backends {
    over_sqlite(rustvello_sqlite::db::Database::open(path, "shop").unwrap())
}

fn over_sqlite(db: rustvello_sqlite::db::Database) -> Backends {
    use rustvello_sqlite::broker::SqliteBroker;
    use rustvello_sqlite::orchestrator::SqliteOrchestrator;
    use rustvello_sqlite::payload_store::SqlitePayloadStore;
    use rustvello_sqlite::state_backend::SqliteStateBackend;
    use rustvello_sqlite::trigger::SqliteTriggerStore;

    let db = Arc::new(db);
    Backends::new(
        Arc::new(SqliteBroker::new(Arc::clone(&db))),
        Arc::new(SqliteOrchestrator::new(Arc::clone(&db))),
        Arc::new(SqliteStateBackend::new(Arc::clone(&db))),
        Arc::new(SqliteTriggerStore::new(Arc::clone(&db))),
        Arc::new(SqlitePayloadStore::new(db)),
    )
}

/// Random numbers from a seed (splitmix64), the same on every machine.
#[derive(Debug, Clone)]
pub struct Dice(u64);

impl Dice {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Below `n`.
    pub fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % (n.max(1) as u64)).unwrap_or(0)
    }

    /// True in `percent` of 100 cases.
    pub fn one_in_hundred(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    pub fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len())]
    }
}

/// A number from the environment, for the long runs.
pub fn setting(name: &str, otherwise: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(otherwise)
}
