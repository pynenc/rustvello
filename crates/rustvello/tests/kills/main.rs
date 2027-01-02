//! Kill tests: a process dies at the worst moment (SIGKILL), and others go on without
//! losing or repeating anything.
//!
//! Each test starts this program again for the processes that it kills, with one test that
//! is their body; see [`common::child`]. The tests run beside each other: most of their
//! time is waiting until a dead worker is noticed.
//!
//! `make test-fault` runs the tests of SQLite and Celler, `make test-fault-postgres`,
//! `make test-fault-mongo` and `make test-fault-redis` those of the other backends, which
//! are ignored without a server. A module needs the features named here; without them it is
//! not there.

// Each set of features uses another part of it.
#[allow(dead_code, unused_imports, unused_macros)]
mod common;
#[cfg(feature = "celler")]
#[allow(dead_code)]
mod keeper;
#[cfg(any(
    feature = "sqlite-fault-injection",
    feature = "postgres-fault-injection",
    feature = "mongodb-fault-injection",
    feature = "celler-fault-injection"
))]
mod seeds;

#[cfg(feature = "sqlite")]
mod durable_retry_kill;
#[cfg(all(unix, feature = "mem"))]
mod early_stop;
#[cfg(feature = "sqlite")]
mod idempotency_kill;
#[cfg(any(feature = "sqlite-fault-injection", feature = "celler-fault-injection"))]
mod join_kill;
#[cfg(feature = "mongodb-fault-injection")]
mod limit_kill;
#[cfg(all(
    feature = "fault-injection",
    feature = "mongodb",
    feature = "mongodb3",
    feature = "rabbitmq",
    feature = "redis"
))]
mod lost_run_kill;
#[cfg(feature = "sqlite-fault-injection")]
mod publication_crash_acceptance;
#[cfg(any(
    feature = "sqlite-fault-injection",
    feature = "postgres-fault-injection",
    feature = "mongodb-fault-injection",
    feature = "celler-fault-injection"
))]
mod rate_limit_kill;
#[cfg(feature = "sqlite-fault-injection")]
mod retry_carry_kill;
#[cfg(feature = "sqlite-fault-injection")]
mod stale_owner_concurrency;
#[cfg(all(feature = "sqlite", feature = "fault-injection"))]
mod step_kill;
#[cfg(any(
    feature = "sqlite-fault-injection",
    feature = "postgres-fault-injection",
    feature = "mongodb-fault-injection",
    feature = "celler-fault-injection"
))]
mod trigger_crash_acceptance;
#[cfg(all(feature = "mem", feature = "fault-injection"))]
mod trigger_fallback_faults;
#[cfg(any(
    feature = "sqlite-fault-injection",
    feature = "postgres-fault-injection",
    feature = "mongodb-fault-injection",
    feature = "redis-fault-injection",
    feature = "celler-fault-injection"
))]
mod wait_kill;
#[cfg(feature = "sqlite")]
mod waiting_kill;
