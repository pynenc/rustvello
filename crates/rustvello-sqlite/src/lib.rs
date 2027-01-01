//! SQLite backend implementations for Rustvello.
//!
//! Provides persistent storage using SQLite, suitable for single-node
//! production deployments and development.

pub mod broker;
mod completion;
pub mod db;
pub mod failpoints;
mod history;
pub mod orchestrator;
mod page;
#[cfg(test)]
mod page_tests;
pub mod payload_store;
mod publication;
#[cfg(test)]
mod publication_tests;
mod runs;
mod schema;
pub mod state_backend;
pub mod trigger;

#[cfg(test)]
mod reservation_tests;

pub mod prelude {
    pub use crate::broker::SqliteBroker;
    pub use crate::orchestrator::SqliteOrchestrator;
    pub use crate::payload_store::SqlitePayloadStore;
    pub use crate::state_backend::SqliteStateBackend;
    pub use crate::trigger::SqliteTriggerStore;
}
