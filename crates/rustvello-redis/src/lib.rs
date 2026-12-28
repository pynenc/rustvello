//! Redis backend implementations for Rustvello.
//!
//! Provides all five backend components backed by Redis:
//! - [`RedisBroker`] — priority queue with crash-safe delivery leases
//! - [`RedisOrchestrator`] — Invocation lifecycle management with atomic Redis operations
//! - [`RedisStateBackend`] — Invocation/call persistence in Redis hashes
//! - [`RedisPayloadStore`] — Chunked store for large arguments and results
//! - [`RedisTriggerStore`] — Trigger and condition persistence
//!
//! Suitable for distributed, multi-process deployments.

pub mod broker;
mod connection;
pub mod failpoints;
mod join;
pub mod orchestrator;
pub mod payload_store;
mod publication;
pub mod state_backend;
pub mod trigger;

pub mod prelude {
    pub use crate::broker::RedisBroker;
    pub use crate::connection::{RedisOptions, RedisPool, RedisTlsOptions};
    pub use crate::orchestrator::RedisOrchestrator;
    pub use crate::payload_store::RedisPayloadStore;
    pub use crate::state_backend::RedisStateBackend;
    pub use crate::trigger::RedisTriggerStore;
}
