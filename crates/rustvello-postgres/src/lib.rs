//! PostgreSQL backend implementations for Rustvello.
//!
//! Provides persistent storage using PostgreSQL, suitable for multi-node
//! production deployments with full ACID guarantees and connection pooling.

#[cfg(test)]
mod acceptance;
mod bounded;
pub mod broker;
pub mod db;
pub mod failpoints;
mod history;
mod join;
pub mod orchestrator;
mod page;
pub mod payload_store;
mod publication;
mod refused;
mod runs;
mod schema;
pub mod state_backend;
mod submission;
pub mod trigger;

pub mod prelude {
    pub use crate::broker::PostgresBroker;
    #[cfg(feature = "tls")]
    pub use crate::db::PostgresTlsOptions;
    pub use crate::db::{Database, PostgresOptions};
    pub use crate::orchestrator::PostgresOrchestrator;
    pub use crate::payload_store::PostgresPayloadStore;
    pub use crate::state_backend::PostgresStateBackend;
    pub use crate::trigger::PostgresTriggerStore;
}
