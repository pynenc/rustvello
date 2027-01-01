//! Celler, the store of Rustvello itself: runs, statuses, queues, triggers and
//! payloads without a database server.
//!
//! It is one backend among others and never the default. A store lives in memory
//! ([`memory::MemoryStore`]), in a folder that one process holds, or in keeper
//! processes that several machines reach over the network. With [`auto`] the
//! first process that needs a keeper starts it.
//!
//! Every change goes through one door: a call decides on the state in memory,
//! its changes go into a frame, and its answer leaves when the frame is on every
//! place that has to have it.

pub mod auto;
pub mod body;
pub mod call;
pub mod calls;
mod care;
pub mod cold;
pub mod engine;
pub mod id;
pub mod keeper;
pub mod link;
pub mod map;
pub mod memory;
pub mod net;
pub mod row;
pub mod rows;
pub mod state;
pub mod tools;
pub mod tx;

pub use auto::AutoSettings;
pub use calls::broker::CellerBroker;
pub use calls::intents::CellerIntents;
pub use calls::payloads::CellerPayloadStore;
pub use calls::publication::CellerPublication;
pub use calls::rate::CellerRates;
pub use calls::runs::CellerStateBackend;
pub use calls::status::CellerOrchestrator;
pub use calls::triggers::CellerTriggerStore;
pub use keeper::{
    open, FolderStore, Keeper, KeeperHandle, KeeperSettings, OpenOptions, StoreSettings,
};
pub use link::Link;
pub use memory::MemoryStore;
pub use net::ClientSettings;
#[cfg(feature = "trouble")]
pub use rustvello_celler_log::trouble;
