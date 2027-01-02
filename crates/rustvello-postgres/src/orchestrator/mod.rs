pub(crate) mod blocking;
mod concurrency;
pub(crate) mod parking;
pub(crate) mod places;
pub(crate) mod query;
pub(crate) mod rate;
pub(crate) mod recovery;
mod status;

use std::sync::Arc;

use crate::db::Database;

/// PostgreSQL-backed orchestrator implementation.
pub struct PostgresOrchestrator {
    pub(crate) db: Arc<Database>,
}

impl PostgresOrchestrator {
    pub fn new(db: Arc<Database>) -> Self {
        Self { db }
    }
}
