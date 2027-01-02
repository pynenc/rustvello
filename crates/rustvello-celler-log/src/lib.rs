//! The files of one Celler store folder. Everything here works on bytes it
//! does not understand: what a change means is the business of `rustvello-celler`.
//!
//! - [`frame`]: one batch of changes, whole or absent, chained by hashes.
//! - [`folder`]: the open folder of one keeper: its lock, its numbered list of
//!   files, the log, and files that are written once.
//! - [`table`]: a sorted, checked file that is written once and read by key.
//! - [`refuge`]: a disk around a disk that goes on in shared memory while the real
//!   one is slow or away.
//! - [`disk`]: the few things asked of a file system, so that a test can put a
//!   disk there that lies.

#[cfg(test)]
mod attack_tests;
pub mod disk;
pub mod error;
pub mod folder;
#[cfg(test)]
mod folder_tests;
pub mod frame;
pub mod handles;
mod list;
mod log;
mod new_file;
mod reader;
mod real;
pub mod refuge;
#[cfg(test)]
mod refuge_tests;
#[cfg(any(test, feature = "sim"))]
pub mod seeds;
mod shared;
#[cfg(any(test, feature = "sim"))]
pub mod sim;
mod spare;
pub mod table;
#[cfg(any(test, feature = "trouble"))]
pub mod trouble;

pub use error::{LogError, LogResult};
pub use folder::{Folder, Options, Reader, SnapshotNote, SpareJob};
pub use frame::{End, Frame, Hash, Head};
