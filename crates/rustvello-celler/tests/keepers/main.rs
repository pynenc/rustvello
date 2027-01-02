//! Keepers that are processes of their own: a test starts this program again, and
//! kills it, stops it or gives its disk trouble.

#[cfg(unix)]
mod auto;
#[path = "../common/mod.rs"]
mod common;
mod group;
mod kill;
#[cfg(feature = "trouble")]
mod trouble;
