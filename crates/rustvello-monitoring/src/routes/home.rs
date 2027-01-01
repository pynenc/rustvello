//! The first page: what is wrong, what waits and why, what runs.
//!
//! It reads; [`crate::runs::overview`] decides what to say.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use askama::Template;
use axum::extract::{Query, State};
use axum::response::IntoResponse;
use axum::Router;
use chrono::Utc;
use futures_util::{stream, StreamExt};
use rustvello_core::page::{Count, RunFilter, COUNT_MOST};
use rustvello_core::rate::RateKey;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::InvocationId;

use crate::health::{health_report, HealthReport};
use crate::routes::settings::retention_words;
use crate::runs::overview::{
    self, count_of, in_range, larger_ranges, length, refused_rows, Facts, Overview, RateLine,
    RefusedStore, StoredError, Wrong, RUNNING_ROWS, RUNNING_STATUSES, WAITING_STATUSES, WAIT_ROWS,
};
use crate::runs::texts::{read_arguments, read_errors};
use crate::runs::{self, words, RangeParams, RunWindow, TimeRange, WaitReason};
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::view::count_words;
use crate::AppInstance;

/// Lines of rate limits read at the same time.
const PARALLEL: usize = 12;

/// The card about the system, with a link to all settings.
struct SystemCard {
    database: String,
    refuses: bool,
    finished_runs: String,
    dead_worker: String,
}

/// What to say when no run is in the range.
struct NoRuns {
    range: String,
    larger: Vec<(&'static str, &'static str)>,
    /// How many runs are stored from other times.
    stored: String,
    /// None at all: say how to send the first one.
    never: bool,
}

impl NoRuns {
    /// `stored`: all runs of the app; `None` when they could not be counted.
    fn new(range: &TimeRange, stored: Option<Count>) -> Self {
        Self {
            range: in_range(range),
            larger: larger_ranges(range),
            stored: match stored {
                None => "How many runs are stored could not be read.".to_owned(),
                Some(Count::Exact(0)) => "This app has no stored run.".to_owned(),
                Some(Count::Exact(1)) => "1 run is stored from other times.".to_owned(),
                Some(count) => {
                    format!("{} runs are stored from other times.", count_words(count))
                }
            },
            never: stored == Some(Count::Exact(0)),
        }
    }
}

#[derive(Template)]
#[template(path = "index.html")]
struct IndexTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    range: TimeRange,
    as_of: String,
    /// `None` when the runs could not be read.
    page: Option<Overview>,
    wrong: Wrong,
    no_runs: Option<NoRuns>,
    system: SystemCard,
}

pub fn router() -> Router<AppState> {
    Router::new().route("/", axum::routing::get(index))
}

async fn index(
    State(state): State<AppState>,
    Query(params): Query<RangeParams>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let now = Utc::now();
    let mut range = TimeRange::parse(&params, now);
    let (window, health) = tokio::join!(runs::load(&state, &app, &range), health_report(&app));
    let mut refused = refused_stores(&health);

    let (page, no_runs) = match window {
        Ok(window) => {
            // The window can be a moment older than this look.
            range = window.range.clone();
            let facts = read_facts(&app, &window, refused.clone()).await;
            let no_runs = if window.runs.is_empty() {
                let all = RunFilter::default();
                let stored = app.orchestrator.count_runs(&all, COUNT_MOST).await;
                Some(NoRuns::new(&range, stored.ok()))
            } else {
                None
            };
            (Some(overview::overview(&window, &facts)), no_runs)
        }
        Err(error) => {
            tracing::warn!(%error, "cannot read the runs for the first page");
            refused.push(RefusedStore {
                parts: "runs of this time range".to_owned(),
                implementation: app.state_backend.backend_name().to_owned(),
                error: error.to_string(),
            });
            (None, None)
        }
    };
    let wrong = page.as_ref().map_or_else(
        || Wrong {
            rows: refused_rows(&refused, range.end),
            ..Wrong::default()
        },
        |page| page.wrong.clone(),
    );

    Ok(HtmlTemplate(IndexTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "dashboard",
        as_of: words::clock(range.end, now),
        range,
        page,
        wrong,
        no_runs,
        system: system_card(&app, &health, &refused),
    }))
}

/// The parts that refuse reads, those with the same error in one entry.
fn refused_stores(health: &HealthReport) -> Vec<RefusedStore> {
    let mut by_error: BTreeMap<(&str, &str), Vec<String>> = BTreeMap::new();
    for (part, component) in &health.components {
        if let Some(error) = &component.error {
            by_error
                .entry((component.implementation.as_str(), error.as_str()))
                .or_default()
                .push(part.replace('_', " "));
        }
    }
    by_error
        .into_iter()
        .map(|((implementation, error), parts)| RefusedStore {
            parts: parts.join(", "),
            implementation: implementation.to_owned(),
            error: error.to_owned(),
        })
        .collect()
}

fn system_card(app: &AppInstance, health: &HealthReport, refused: &[RefusedStore]) -> SystemCard {
    let mut names = vec![
        app.state_backend.backend_name(),
        app.orchestrator.backend_name(),
        app.broker.backend_name(),
        app.payloads.backend_name(),
    ];
    let mut seen = HashSet::new();
    names.retain(|name| seen.insert(*name));
    let names = names.join(", ");
    SystemCard {
        database: if refused.is_empty() {
            format!("{names}, answers")
        } else {
            format!("{names}, refuses reads")
        },
        refuses: !refused.is_empty(),
        finished_runs: retention_words(health.retention.purge_hours),
        dead_worker: format!(
            "after {} of silence",
            length(app.config.runner_dead_after_seconds as f64)
        ),
    }
}

/// What the window does not hold, only for the rows that are shown.
async fn read_facts(app: &AppInstance, window: &RunWindow, refused: Vec<RefusedStore>) -> Facts {
    let ids = |run: &runs::Run| (run.id.clone(), run.identity.call_id.clone());
    let failed: Vec<(String, String)> = overview::failures_to_read(window)
        .into_iter()
        .map(ids)
        .collect();
    let mut calls = failed.clone();
    calls.extend(
        overview::running_runs(window)
            .into_iter()
            .take(RUNNING_ROWS)
            .map(ids),
    );

    let mut keys: Vec<RateKey> = Vec::new();
    let mut configs: HashMap<String, TaskConfig> = HashMap::new();
    for group in overview::wait_groups(window).into_iter().take(WAIT_ROWS) {
        if let Some(wait) = group.runs.iter().find_map(|run| run.rate_wait.as_ref()) {
            keys.push(wait.key.clone());
        }
        if *group.reason == WaitReason::Place {
            for run in &group.runs {
                let task_id = run.task_id();
                if configs.contains_key(task_id) {
                    continue;
                }
                if let Some(config) = app.task_config(task_id) {
                    configs.insert(task_id.to_owned(), config.clone());
                }
            }
        }
    }

    let failed: Vec<InvocationId> = failed
        .iter()
        .map(|(id, _)| InvocationId::from(id.as_str()))
        .collect();
    let (errors, arguments, rates, totals) = tokio::join!(
        stored_errors(app, &failed),
        arguments_of(app, calls),
        read_rates(app, keys),
        read_totals(app, window.more_open > 0),
    );
    Facts {
        refused,
        errors,
        arguments,
        rates,
        configs,
        waiting_total: totals.0,
        running_total: totals.1,
    }
}

/// `Unreadable` for all of them when the store does not answer.
async fn stored_errors(app: &AppInstance, ids: &[InvocationId]) -> HashMap<String, StoredError> {
    let found = read_errors(app, ids).await.map_err(|error| {
        tracing::warn!(%error, "cannot read the errors of the failed runs");
    });
    ids.iter()
        .map(|id| {
            let error = match &found {
                Ok(errors) => errors
                    .get(id.as_str())
                    .map_or(StoredError::Missing, |error| StoredError::Is {
                        kind: error.error_type.clone(),
                        message: error.message.clone(),
                    }),
                Err(()) => StoredError::Unreadable,
            };
            (id.to_string(), error)
        })
        .collect()
}

/// The arguments of `(run id, call id)`. A run whose call cannot be read is left out.
async fn arguments_of(
    app: &AppInstance,
    runs: Vec<(String, String)>,
) -> HashMap<String, overview::Arguments> {
    let calls = runs.iter().map(|(_, call_id)| call_id.clone()).collect();
    let found = read_arguments(app, calls).await;
    runs.into_iter()
        .filter_map(|(id, call_id)| {
            let arguments = found.get(&call_id)?.as_ref().ok()?;
            Some((id, arguments.clone()))
        })
        .collect()
}

/// The lines of these keys. One that cannot be read is left out.
async fn read_rates(app: &AppInstance, keys: Vec<RateKey>) -> HashMap<(String, String), RateLine> {
    let Some(store) = app.orchestrator.rate_limits() else {
        return HashMap::new();
    };
    stream::iter(keys.into_iter().map(|key| {
        let store = Arc::clone(&store);
        async move {
            let view = match store.get_rate_limit(&key).await {
                Ok(view) => view?,
                Err(error) => {
                    tracing::warn!(%error, "cannot read the line of a rate limit");
                    return None;
                }
            };
            Some((
                (key.task_id.to_string(), key.key),
                RateLine {
                    limit: view.limit,
                    next: view.next_start,
                    last: view.last_start,
                },
            ))
        }
    }))
    .buffer_unordered(PARALLEL)
    .filter_map(|found| async move { found })
    .collect()
    .await
}

/// All waiting and all running runs, asked only when the window does not hold them.
async fn read_totals(app: &AppInstance, needed: bool) -> (Option<Count>, Option<Count>) {
    if !needed {
        return (None, None);
    }
    match app.orchestrator.count_by_status(None, COUNT_MOST).await {
        Ok(counts) => (
            Some(count_of(&counts, WAITING_STATUSES)),
            Some(count_of(&counts, RUNNING_STATUSES)),
        ),
        Err(error) => {
            tracing::warn!(%error, "cannot count the open runs");
            (None, None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::health::{ComponentHealth, Retention, RunnerSummary};
    use rustvello_proto::config::AppConfig;

    #[test]
    fn parts_with_the_same_error_are_one_thing() {
        let component = |error: Option<&str>| ComponentHealth {
            status: if error.is_some() { "error" } else { "ok" },
            implementation: "PostgreSQL".to_owned(),
            error: error.map(str::to_owned),
        };
        let health = HealthReport {
            status: "error",
            app_id: "shop".to_owned(),
            components: BTreeMap::from([
                ("broker", component(Some("permission denied"))),
                ("orchestrator", component(None)),
                ("state_backend", component(Some("permission denied"))),
            ]),
            runners: RunnerSummary {
                active: 0,
                dead_after_seconds: 16,
            },
            queues: BTreeMap::new(),
            retention: Retention::from_config(&AppConfig::new("shop")),
            problems: Vec::new(),
        };
        assert_eq!(
            refused_stores(&health),
            [RefusedStore {
                parts: "broker, state backend".to_owned(),
                implementation: "PostgreSQL".to_owned(),
                error: "permission denied".to_owned(),
            }]
        );
    }
}
