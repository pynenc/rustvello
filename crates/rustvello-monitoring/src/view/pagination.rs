//! The foot of a list in pages: `components/pager.html`.

use std::fmt::Display;

use rustvello_core::page::{Count, Page, PageSize};

use crate::query::CursorRequest;
use crate::util::formatting::thousands;

/// How many lines there are, a link to the first page and one to the next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaginationView {
    /// Lines of one page.
    pub limit: usize,
    /// `1,234` or `10,000+`; `None` when nobody counted.
    pub total: Option<String>,
    /// Address of the first page, unless this is it.
    pub first: Option<String>,
    /// Address of the page after this one, when there is one.
    pub next: Option<String>,
    pub first_words: &'static str,
    pub next_words: &'static str,
}

impl PaginationView {
    /// For a list with the newest line first. `address` is the path and the query of the
    /// list, with its filters and its `limit`, without `after`; `next` is what the store
    /// said about more.
    pub fn new<C: Display>(address: &str, request: &CursorRequest<C>, next: Option<&C>) -> Self {
        Self {
            limit: request.size.get(),
            total: None,
            first: request.after.as_ref().map(|_| address.to_owned()),
            next: next.map(|next| after(address, next)),
            first_words: "Newest",
            next_words: "Older",
        }
    }

    #[must_use]
    pub fn with_total(mut self, total: Count) -> Self {
        self.total = Some(count_words(total));
        self
    }

    /// Other words for the links, when the list is not in the order of time:
    /// `("First workers", "Next workers")`.
    #[must_use]
    pub fn with_words(mut self, first: &'static str, next: &'static str) -> Self {
        self.first_words = first;
        self.next_words = next;
        self
    }
}

/// `address` with the place where its next page begins.
fn after(address: &str, place: &impl Display) -> String {
    let place: String =
        url::form_urlencoded::byte_serialize(place.to_string().as_bytes()).collect();
    let mark = if address.contains('?') { '&' } else { '?' };
    format!("{address}{mark}after={place}")
}

/// `1,234`, or `10,000+` when the store stopped counting.
pub fn count_words(count: Count) -> String {
    let number = thousands(usize::try_from(count.number()).unwrap_or(usize::MAX));
    match count {
        Count::Exact(_) => number,
        Count::AtLeast(_) => format!("{number}+"),
    }
}

/// Whether a store stopped before the page was full: it looked through many lines that do
/// not fit the filters. The next page goes on from there, also after an empty one.
pub fn stopped_early<T, C>(page: &Page<T, C>, size: PageSize) -> bool {
    page.next.is_some() && page.items.len() < size.get()
}

/// A count that stopped can know less than the page beside it, which has `shown` lines.
pub fn at_least(count: Count, shown: usize) -> Count {
    match count {
        Count::AtLeast(number) => Count::AtLeast(number.max(shown as u64)),
        exact @ Count::Exact(_) => exact,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use rustvello_core::page::EventCursor;

    #[test]
    fn a_page_links_to_the_first_and_to_the_next_one() {
        let place = EventCursor::new(DateTime::from_timestamp(1, 5).unwrap(), "a&b".to_owned());
        let first = CursorRequest::<EventCursor>::parse(None, None).unwrap();
        let pages = PaginationView::new("/events", &first, Some(&place));
        assert_eq!(pages.first, None, "this is the first page");
        let next = pages.next.unwrap();
        assert_eq!(next, "/events?after=1000000005_a%26b");

        let second = CursorRequest {
            after: Some(place),
            ..first
        };
        let pages = PaginationView::new("/events?limit=50", &second, None);
        assert_eq!(pages.first.as_deref(), Some("/events?limit=50"));
        assert_eq!(pages.next, None, "and the last one");
        let pages = PaginationView::new("/events?limit=50", &second, second.after.as_ref());
        assert_eq!(
            pages.next.as_deref(),
            Some("/events?limit=50&after=1000000005_a%26b")
        );
    }

    #[test]
    fn a_count_that_stopped_says_so() {
        assert_eq!(count_words(Count::Exact(1_234)), "1,234");
        assert_eq!(count_words(Count::AtLeast(10_000)), "10,000+");
    }

    #[test]
    fn a_page_that_is_not_full_and_has_a_next_one_stopped_early() {
        let stopped = |items: Vec<u8>, next: Option<u8>| {
            stopped_early(&Page { items, next }, PageSize::new(2))
        };
        assert!(stopped(vec![], Some(1)) && stopped(vec![1], Some(1)));
        assert!(!stopped(vec![1, 2], Some(2)), "it is full");
        assert!(!stopped(vec![1], None), "it is the last one");

        assert_eq!(at_least(Count::AtLeast(0), 3), Count::AtLeast(3));
        assert_eq!(at_least(Count::AtLeast(9), 3), Count::AtLeast(9));
        assert_eq!(at_least(Count::Exact(1), 3), Count::Exact(1));
    }
}
