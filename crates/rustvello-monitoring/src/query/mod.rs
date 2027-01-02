//! What an address asks of a list, for pages and for JSON.

mod page;

pub use page::{CursorRequest, PageRequest, DEFAULT_PAGE_SIZE, PAGE_SIZES};
