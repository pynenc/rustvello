//! Shared test definitions for rustvello backend implementations.
//!
//! This crate provides reusable async test functions that exercise the
//! abstract traits ([`Broker`], [`Orchestrator`], [`StateBackend`], etc.)
//! Each backend crate (mem, sqlite, redis, …) calls these functions with
//! its own concrete implementation to verify consistent behavior.
//!
//! # Usage
//!
//! ```rust,ignore
//! // In crates/rustvello-mem/tests/suite.rs
//! use rustvello_mem::broker::MemBroker;
//!
//! #[tokio::test]
//! async fn suite_broker_route_and_retrieve() {
//!     let broker = MemBroker::new();
//!     rustvello_test_suite::broker::test_route_and_retrieve(&broker).await;
//! }
//! ```

pub mod broker;
pub mod concurrency;
pub mod helpers;
pub mod isolation;
pub mod join;
pub mod lifecycle;
pub mod next_delivery;
pub mod orchestrator;
pub mod pages;
pub mod payload_store;
pub mod publication;
pub mod purge;
pub mod queue_intent;
pub mod rate;
pub mod recovery;
pub mod state_backend;
pub mod suspension;
pub mod trigger;
pub mod whole;

#[cfg(test)]
mod wiring;

/// One test of the suites that take `(guard, value)` from their setup; not for
/// direct use. `$value` names the value inside `$test`.
#[doc(hidden)]
#[macro_export]
macro_rules! __suite_test {
    ([$($attr:meta)?] $setup:expr, $name:ident, $value:ident => $test:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        $(#[$attr])?
        async fn $name() {
            let (_guard, $value) = $setup;
            $test.await;
        }
    };
}

/// The tests of one suite, `name: test` each; not for direct use. `$attr` is the
/// attribute of every test in brackets, or `[]`.
#[doc(hidden)]
#[macro_export]
macro_rules! __suite_tests {
    ($attr:tt $setup:expr, $value:ident { $($name:ident: $test:expr,)* }) => {
        $($crate::__suite_test!($attr $setup, $name, $value => $test);)*
    };
}
