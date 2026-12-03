//! MongoDB backend implementations for Rustvello.
//!
//! Provides all five backend components backed by MongoDB:
//! - [`MongoBroker`] — FIFO invocation queue via MongoDB collections
//! - [`MongoOrchestrator`] — Invocation lifecycle management
//! - [`MongoStateBackend`] — Invocation/call persistence in MongoDB documents
//! - [`MongoPayloadStore`] — Large arguments and results, in chunks
//! - [`MongoTriggerStore`] — Trigger and condition persistence
//!
//! Suitable for distributed, multi-process deployments.

pub mod broker;
mod connection;
mod join;
pub mod orchestrator;
pub mod payload_store;
pub mod state_backend;
pub mod trigger;

pub mod prelude {
    pub use crate::broker::MongoBroker;
    pub use crate::connection::MongoPool;
    pub use crate::orchestrator::MongoOrchestrator;
    pub use crate::payload_store::MongoPayloadStore;
    pub use crate::state_backend::MongoStateBackend;
    pub use crate::trigger::MongoTriggerStore;
}
