use rustvello_core::error::RustvelloResult;
use rustvello_core::rate::{RateKey, RateLimitPage, RateLimitQuery, RateLimitView};

use super::RustvelloApp;

impl RustvelloApp {
    /// The rate limits in use, those with the most runs waiting first: starts used
    /// of the quota, runs waiting, and when the next and the last of them start.
    ///
    /// A limit shows up with the first run submitted for it, and disappears an
    /// hour after the last one. Empty on a backend without rate limits.
    pub async fn rate_limits(&self, query: &RateLimitQuery) -> RustvelloResult<RateLimitPage> {
        match self.orchestrator.invocation_control().rate_limits() {
            Some(store) => store.list_rate_limits(query).await,
            None => Ok(RateLimitPage::new(Vec::new(), query.page_size())),
        }
    }

    /// One rate limit with its starts in each of the last periods, or `None` when
    /// nothing is known about it.
    pub async fn rate_limit(&self, key: &RateKey) -> RustvelloResult<Option<RateLimitView>> {
        match self.orchestrator.invocation_control().rate_limits() {
            Some(store) => store.get_rate_limit(key).await,
            None => Ok(None),
        }
    }

    /// Whether a registered task has a rate limit. A bad option counts as one.
    pub(super) fn has_rate_limits(&self) -> bool {
        self.task_catalog
            .rate_limits(&self.config)
            .map_or(true, |limits| !limits.is_empty())
    }
}
