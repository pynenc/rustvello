//! Which page of a list an address asks for.
//!
//! Lists that can be long go from place to place: `?after=<place>&limit=50` is what comes
//! after a line of the page before ([`CursorRequest`]). A page number would mean skipping
//! lines, and a store that skips 5,000 lines reads them. Only the short lists of the rate
//! limits still have page numbers ([`PageRequest`]).

use std::str::FromStr;

use axum::http::StatusCode;
use rustvello_core::page::{PageSize, ParseCursorError};

use crate::util::view_helpers::{render_error, AppResult};

pub const PAGE_SIZES: [usize; 4] = [25, 50, 100, 200];
pub const DEFAULT_PAGE_SIZE: usize = 50;
/// Most lines of a list in a page for people.
const MAX_LINES: usize = 200;

/// One page of a list whose place is a cursor of the store, such as
/// [`RunCursor`](rustvello_core::page::RunCursor).
///
/// ```ignore
/// let request = CursorRequest::<EventCursor>::read(query.after.as_deref(), query.limit)?;
/// let page = store.list_events(&filter, request.after.as_ref(), request.size).await?;
/// let pagination = PaginationView::new("/events?limit=50", &request, page.next.as_ref());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorRequest<C> {
    /// `None`: the first page.
    pub after: Option<C>,
    pub size: PageSize,
}

impl<C: FromStr<Err = ParseCursorError>> CursorRequest<C> {
    /// From the `after` and the `limit` of an address. The error is a text for people.
    pub fn parse(after: Option<&str>, limit: Option<usize>) -> Result<Self, ParseCursorError> {
        Ok(Self {
            after: after
                .filter(|after| !after.is_empty())
                .map(str::parse)
                .transpose()?,
            size: PageSize::new(limit.unwrap_or(DEFAULT_PAGE_SIZE)),
        })
    }

    /// The same for a page for people: at most 200 lines, and the error is its answer.
    pub fn read(after: Option<&str>, limit: Option<usize>) -> AppResult<Self> {
        Self::parse(after, limit.map(|limit| limit.min(MAX_LINES)))
            .map_err(|error| render_error(StatusCode::BAD_REQUEST, &error.to_string()))
    }
}

/// One page of a list with page numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageRequest {
    pub page: usize,
    pub limit: usize,
}

impl PageRequest {
    pub fn new(page: Option<usize>, limit: Option<usize>) -> Self {
        Self {
            page: page.unwrap_or(1).max(1),
            limit: limit.unwrap_or(DEFAULT_PAGE_SIZE).clamp(1, MAX_LINES),
        }
    }

    pub fn offset(self) -> usize {
        (self.page - 1).saturating_mul(self.limit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_core::page::RunCursor;

    #[test]
    fn request_clamps_invalid_page_sizes() {
        assert_eq!(PageRequest::new(Some(0), Some(50)).page, 1);
        assert_eq!(PageRequest::new(Some(2), Some(1000)).limit, 200);
    }

    #[test]
    fn a_place_comes_from_the_address_or_the_answer_says_what_to_do() {
        type Request = CursorRequest<RunCursor>;
        for first in [None, Some("")] {
            let request = Request::read(first, None).unwrap();
            assert_eq!((request.after, request.size.get()), (None, 50));
        }
        let later = Request::read(Some("7_a_b-1"), Some(1_000_000)).unwrap();
        assert_eq!(later.after.unwrap().id.as_str(), "a_b-1");
        assert_eq!(later.size.get(), MAX_LINES);
        assert_eq!(
            Request::read(Some("page 2"), None).unwrap_err().status(),
            StatusCode::BAD_REQUEST
        );
    }
}
