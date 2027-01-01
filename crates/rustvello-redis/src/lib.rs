//! Redis backend implementations for Rustvello.
//!
//! Provides all five backend components backed by Redis:
//! - [`RedisBroker`] — priority queue with crash-safe delivery leases
//! - [`RedisOrchestrator`] — Invocation lifecycle management with atomic Redis operations
//! - [`RedisStateBackend`] — Invocation/call persistence
//! - [`RedisPayloadStore`] — Chunked store for large arguments and results
//! - [`RedisTriggerStore`] — Trigger and condition persistence
//!
//! Suitable for distributed, multi-process deployments.

pub mod broker;
mod connection;
pub mod failpoints;
mod join;
mod lists;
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

#[cfg(test)]
mod tests {
    /// The code of every file, without its tests.
    const SOURCES: [(&str, &str); 17] = [
        ("broker.rs", include_str!("broker.rs")),
        ("connection.rs", include_str!("connection.rs")),
        ("failpoints.rs", include_str!("failpoints.rs")),
        ("join.rs", include_str!("join.rs")),
        ("lists.rs", include_str!("lists.rs")),
        ("payload_store.rs", include_str!("payload_store.rs")),
        ("publication.rs", include_str!("publication.rs")),
        ("state_backend.rs", include_str!("state_backend.rs")),
        ("trigger.rs", include_str!("trigger.rs")),
        (
            "orchestrator/blocking.rs",
            include_str!("orchestrator/blocking.rs"),
        ),
        (
            "orchestrator/concurrency.rs",
            include_str!("orchestrator/concurrency.rs"),
        ),
        ("orchestrator/mod.rs", include_str!("orchestrator/mod.rs")),
        (
            "orchestrator/parking.rs",
            include_str!("orchestrator/parking.rs"),
        ),
        (
            "orchestrator/query.rs",
            include_str!("orchestrator/query.rs"),
        ),
        ("orchestrator/rate.rs", include_str!("orchestrator/rate.rs")),
        (
            "orchestrator/recovery.rs",
            include_str!("orchestrator/recovery.rs"),
        ),
        (
            "orchestrator/status.rs",
            include_str!("orchestrator/status.rs"),
        ),
    ];

    /// Commands that read all of a key, however long it is.
    const READ_ALL: [&str; 7] = [
        "SMEMBERS",
        "HGETALL",
        "HVALS",
        "HKEYS",
        "0, -1",
        ".arg(-1)",
        "hscan_match",
    ];

    /// A store of a million runs answers as fast as an empty one only while nothing
    /// looks through all keys, and nothing reads a list whose end nobody knows. Where
    /// all of something is read, a comment with `short:` says why it is short.
    #[test]
    fn nothing_reads_without_an_end() {
        for (file, source) in SOURCES {
            let code = source.split("#[cfg(test)]").next().unwrap_or_default();
            let mut before = "";
            for (number, line) in code.lines().enumerate() {
                let place = format!("{file}:{}: {}", number + 1, line.trim());
                let looks_through_keys = ["\"SCAN\"", "'SCAN'", "\"KEYS\"", "'KEYS'"]
                    .iter()
                    .any(|command| line.contains(command));
                assert!(
                    file == "connection.rs" || !looks_through_keys,
                    "only a purge of everything may look through the keys: {place}"
                );
                let upper = line.to_uppercase();
                let reads_all = READ_ALL
                    .iter()
                    .any(|command| upper.contains(&command.to_uppercase()));
                let says_why = line.contains("short:") || before.contains("short:");
                assert!(
                    !reads_all || says_why,
                    "say with `short:` why this list stays short, or read it in pages: {place}"
                );
                before = line;
            }
        }
    }
}
