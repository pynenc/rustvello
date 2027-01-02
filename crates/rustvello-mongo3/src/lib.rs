//! MongoDB 3.6+ backend implementations for Rustvello.
//!
//! Uses the `mongodb` crate v2 driver, which supports MongoDB server 3.6+.
//! For MongoDB 4.2+ deployments, prefer `rustvello-mongo` which uses the
//! latest driver version.
//!
//! This crate is tested on MongoDB 3.6 and uses no transactions, also on a newer
//! server. A queue entry stays until its run is claimed, and a run is noted before
//! it is queued, so a kill between two writes loses no run: another worker takes it
//! up later. `rustvello-mongo` on a replica set changes a run and its queue entry in
//! one transaction.
//!
//! Provides all five backend components backed by MongoDB:
//! - [`Mongo3Broker`] — FIFO invocation queue via MongoDB collections
//! - [`Mongo3Orchestrator`] — Invocation lifecycle management
//! - [`Mongo3StateBackend`] — Invocation/call persistence in MongoDB documents
//! - [`Mongo3PayloadStore`] — Large arguments and results, in chunks
//! - [`Mongo3TriggerStore`] — Trigger and condition persistence

pub mod broker;
mod connection;
#[cfg(test)]
#[path = "../tests/common/databases.rs"]
mod databases;
mod fence;
mod indexes;
mod join;
pub mod orchestrator;
mod page;
#[cfg(test)]
mod page_tests;
pub mod payload_store;
pub mod state_backend;
pub mod trigger;

pub mod prelude {
    pub use crate::broker::Mongo3Broker;
    pub use crate::connection::MongoPool;
    pub use crate::orchestrator::Mongo3Orchestrator;
    pub use crate::payload_store::Mongo3PayloadStore;
    pub use crate::state_backend::Mongo3StateBackend;
    pub use crate::trigger::Mongo3TriggerStore;
}
