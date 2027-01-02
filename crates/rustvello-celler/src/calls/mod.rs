//! All calls, by subject, and the adapters that give them the shape of the
//! engine's backend traits.

// Every call answers with a `Result`, also one that cannot fail.
#![allow(clippy::unnecessary_wraps)]

pub(crate) mod broker;
pub(crate) mod cold;
pub(crate) mod flows;
pub(crate) mod intents;
pub(crate) mod joins;
pub(crate) mod limits;
pub(crate) mod lists;
pub(crate) mod pages;
pub(crate) mod payloads;
pub(crate) mod publication;
pub(crate) mod rate;
pub(crate) mod removed;
pub(crate) mod repeat;
pub(crate) mod runners;
pub(crate) mod runs;
pub(crate) mod shared;
pub(crate) mod shares;
pub(crate) mod status;
pub(crate) mod store;
pub(crate) mod story;
pub(crate) mod triggers;
pub(crate) mod upkeep;
pub(crate) mod worker_pages;
pub(crate) mod workers;

#[cfg(test)]
mod pages_tests;
#[cfg(test)]
pub(crate) mod shapes;
#[cfg(test)]
mod waits_tests;

use crate::call::Entry;

/// Every call that another process may ask for, by name. Each subject lists its own.
pub fn entries() -> impl Iterator<Item = &'static Entry> {
    [
        broker::CALLS,
        crate::care::CALLS,
        cold::CALLS,
        flows::CALLS,
        intents::CALLS,
        joins::CALLS,
        limits::CALLS,
        lists::CALLS,
        pages::CALLS,
        payloads::CALLS,
        publication::CALLS,
        rate::CALLS,
        runners::CALLS,
        runs::CALLS,
        status::CALLS,
        store::CALLS,
        story::CALLS,
        triggers::CALLS,
        worker_pages::CALLS,
        workers::CALLS,
    ]
    .into_iter()
    .flatten()
}

#[cfg(test)]
mod tests {
    #[test]
    fn every_call_has_a_name_of_its_own() {
        let names: Vec<&str> = super::entries().map(|entry| entry.name).collect();
        let unique: std::collections::BTreeSet<&str> = names.iter().copied().collect();
        assert_eq!(unique.len(), names.len());
    }
}
