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
//!
//! On a replica set (one node is enough) a submission and the end of an attempt
//! are transactions; see [`MongoPool::connect`](prelude::MongoPool::connect). A
//! standalone server has none, and the same changes are separate writes there. A run
//! is still never lost: a delivered queue entry stays until its run is taken, and what
//! has to be queued is noted before the status says so.

#[cfg(test)]
mod acceptance;
pub mod broker;
mod connection;
#[cfg(test)]
#[path = "../tests/common/databases.rs"]
mod databases;
pub mod failpoints;
mod fence;
mod indexes;
mod join;
pub mod orchestrator;
mod page;
#[cfg(test)]
mod page_tests;
pub mod payload_store;
mod publication;
pub mod state_backend;
mod submission;
mod transaction;
pub mod trigger;

pub mod prelude {
    pub use crate::broker::MongoBroker;
    pub use crate::connection::MongoPool;
    pub use crate::orchestrator::MongoOrchestrator;
    pub use crate::payload_store::MongoPayloadStore;
    pub use crate::state_backend::MongoStateBackend;
    pub use crate::trigger::MongoTriggerStore;
}
