//! Runner implementations for Rustvello.
//!
//! This module provides multiple runner types for executing tasks:
//!
//! - [`PersistentTokioRunner`]: Persistent worker pool using tokio tasks (default).
//! - [`RayonRunner`]: Uses rayon thread pool for CPU-bound tasks (feature-gated).
//!
//! [`PersistentTokioRunner::with_subprocess_executor`] swaps the in-process executor for a pool
//! of worker processes (one interpreter per process for Python tasks).
//!
//! A task that waits for other runs keeps its worker slot, so its runner lends it one extra
//! slot for those runs (`max_lent_slots` in the configuration limits how many).
//!
//! The [`TaskRunner`] type alias points to [`PersistentTokioRunner`].

mod attempt;
mod bounded;
mod control_plane;
mod dispatcher;
mod executor;
pub(crate) mod executor_common;
pub(crate) mod failure_log;
mod lending;
mod lookout;
mod persistent_tokio;
#[cfg(feature = "rayon")]
mod rayon_runner;
pub(crate) mod retry_policy;
mod stopping;
mod timers;

pub use bounded::ShutdownOutcome;
pub use executor::SubprocessSpec;
pub use persistent_tokio::PersistentTokioRunner;
#[cfg(feature = "rayon")]
pub use rayon_runner::RayonRunner;

/// Alias for the default Tokio-backed runner.
pub type TaskRunner = PersistentTokioRunner;
