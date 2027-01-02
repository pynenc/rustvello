//! The store itself: its answers held against SQLite, power cuts at every disk call,
//! its upkeep, and the rules with their tests.

mod care;
mod checks;
#[path = "../common/mod.rs"]
mod common;
mod compare;
mod contract;
mod crash;
mod old;
mod rules;
mod saved_on;
mod suite;
mod upkeep;
