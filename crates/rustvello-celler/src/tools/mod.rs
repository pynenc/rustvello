//! Tools for the files of a store, and for the hand of a person on a running one.
//!
//! The offline tools read a folder through [`Stopped`]: they take no lock and
//! change nothing. Only [`backup`], [`restore`] and [`import`] write, into a new folder,
//! and [`repair`] puts good files in the place of damaged ones.

pub mod backup;
pub mod bisect;
pub mod export;
pub mod import;
pub mod live;
pub mod repair;
pub mod restore;
pub(crate) mod rows;
pub mod show;
pub mod stopped;
pub mod verify;

#[cfg(test)]
pub(crate) mod made;

pub use backup::backup;
pub use bisect::bisect;
pub use export::export;
pub use import::import;
pub use repair::repair;
pub use restore::{position_at, restore};
pub use rows::when;
pub use show::{dump, show_log, show_run};
pub use stopped::Stopped;
pub use verify::verify;

use rustvello_core::error::RustvelloError;

pub(crate) fn refused(message: String) -> RustvelloError {
    RustvelloError::Configuration { message }
}

/// The output could not be written.
pub(crate) fn unwritten(error: &std::io::Error) -> RustvelloError {
    refused(format!("the output cannot be written: {error}"))
}
