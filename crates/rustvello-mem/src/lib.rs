//! In-memory backend implementations for Rustvello.
//!
//! These implementations store everything in process memory and are suitable
//! for testing and development. They are not distributed and not persistent.

pub mod broker;
pub mod orchestrator;
pub mod payload_store;
pub mod state_backend;
pub mod trigger;

pub mod prelude {
    pub use crate::broker::MemBroker;
    pub use crate::orchestrator::MemOrchestrator;
    pub use crate::payload_store::MemPayloadStore;
    pub use crate::state_backend::MemStateBackend;
    pub use crate::trigger::MemTriggerStore;
}
