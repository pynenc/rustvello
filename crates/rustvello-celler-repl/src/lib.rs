//! How the keepers of one Celler store agree on one log.
//!
//! - [`referee`]: the small record outside the keepers that names the writer
//!   and the places that have to confirm.
//! - [`node`]: one keeper's decisions, without any input or output of its own:
//!   it gets what happened and answers what to do. The same code runs in a
//!   keeper process and in the simulator.
//! - [`message`]: what keepers say to each other.
//! - [`seats`]: a referee that lives in the keepers.

pub mod message;
pub mod node;
pub mod referee;
pub mod seats;
#[cfg(test)]
mod sim;

#[cfg(feature = "bucket")]
pub mod bucket;
#[cfg(feature = "kubernetes")]
pub mod kubernetes;

pub use message::Message;
pub use node::{Input, Node, Output, Role, Settings, SlowPlace};
pub use referee::{
    FileReferee, Ground, KeeperId, MemoryReferee, Place, PlaceKind, Record, Referee, RefereeError,
    Version,
};
