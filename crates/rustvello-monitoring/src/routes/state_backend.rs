//! The page of the state backend: what it holds, and the purge.

use std::future::Future;
use std::time::Duration;

use askama::Template;
use axum::extract::State;
use axum::response::{IntoResponse, Redirect};
use axum::Router;

use crate::routes::settings::retention_words;
use crate::state::AppState;
use crate::util::formatting::thousands;
use crate::util::view_helpers::{get_active_app, not_done, AppResult, HtmlTemplate};

/// How long a page waits for what a store counts about itself: many read every record.
const STATS_PATIENCE: Duration = Duration::from_secs(2);

/// What a store says about itself: label and value.
type Stats = Vec<(&'static str, String)>;

/// The numbers of a store about itself; `None` when it did not count them in time.
pub(crate) async fn stats_in_time(stats: impl Future<Output = Stats>) -> Option<Stats> {
    tokio::time::timeout(STATS_PATIENCE, stats).await.ok()
}

#[derive(Template)]
#[template(path = "state_backend/overview.html")]
struct StateBackendOverviewTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    backend_name: &'static str,
    /// Label and number.
    counts: Vec<(String, String)>,
    /// What it says about itself that is no number.
    others: Vec<(String, String)>,
    /// It did not count what it holds in time.
    uncounted: bool,
    finished_runs: String,
    read_only: bool,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(overview))
        .route("/purge", axum::routing::post(purge))
}

/// A number of a backend about itself, with the words of the pages.
pub(crate) fn stat_words(label: &str, value: &str) -> (String, String) {
    let label = match label {
        "Invocations" => "Runs",
        "History Entries" => "History entries",
        "Runner Contexts" => "Worker records",
        "Oldest Record" => "Oldest record",
        "Newest Record" => "Newest record",
        "Active Runners" => "Heartbeat records",
        "Atomic Service Executions" => "Rounds of the atomic service",
        "Concurrency Indexed" => "Counted for a limit",
        "Blocking Waiters" => "Runs that wait for others",
        other => other,
    };
    let value = value
        .parse::<usize>()
        .map_or_else(|_| value.to_owned(), thousands);
    let value = if label.ends_with(" record") {
        format!("{value} UTC")
    } else {
        value
    };
    (label.to_owned(), value)
}

async fn overview(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let stats = stats_in_time(app.state_backend.usage_stats()).await;
    let uncounted = stats.is_none();
    let (counts, others): (Vec<_>, Vec<_>) = stats
        .unwrap_or_default()
        .into_iter()
        .partition(|(_, value)| value.parse::<usize>().is_ok());
    let in_words = |stats: Stats| -> Vec<(String, String)> {
        stats
            .into_iter()
            .map(|(label, value)| stat_words(label, &value))
            .collect()
    };
    Ok(HtmlTemplate(StateBackendOverviewTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "state_backend",
        backend_name: app.state_backend.backend_name(),
        counts: in_words(counts),
        others: in_words(others),
        uncounted,
        finished_runs: retention_words(app.config.auto_final_invocation_purge_hours),
        read_only: state.read_only(),
    }))
}

async fn purge(State(state): State<AppState>) -> AppResult<Redirect> {
    let app = get_active_app(&state)?;
    let purged = app.state_backend.purge().await;
    purged
        .map_err(|error| not_done("The state backend was not purged, or not all of it", &error))?;
    Ok(Redirect::to("/state-backend"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_have_separators_and_times_a_zone() {
        let words = |label, value| {
            let (label, value) = stat_words(label, value);
            format!("{label}: {value}")
        };
        assert_eq!(words("History Entries", "10407"), "History entries: 10,407");
        assert_eq!(
            words("Oldest Record", "2026-01-01 12:00:00"),
            "Oldest record: 2026-01-01 12:00:00 UTC"
        );
        assert_eq!(words("Shards", "three"), "Shards: three");
    }
}
