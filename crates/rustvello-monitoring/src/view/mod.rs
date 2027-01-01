//! Shared presentation primitives for monitoring pages.

mod actions;
mod list;
mod pagination;
mod temporal;

pub use actions::{ActionKind, RowAction};
pub use list::{Badge, FilterSummaryItem, RowBase, RowLink};
pub use pagination::{at_least, count_words, stopped_early, PaginationView};
pub use temporal::{page_time_range, TemporalExtent, TemporalPosition};
