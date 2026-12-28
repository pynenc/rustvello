//! The page of the orchestrator: how many runs have which status, and the runs that
//! others wait for.

use askama::Template;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::Router;
use rustvello_proto::config::AppConfig;
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use crate::routes::runners::{collect_runner_rows, process_count, Setting};
use crate::routes::settings::retention_words;
use crate::routes::{atomic_service, state_backend};
use crate::runs::overview::length;
use crate::runs::words;
use crate::state::AppState;
use crate::util::formatting::{cron_to_human, thousands, truncate_id};
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::AppInstance;

/// Most runs of the table of waited-for runs.
const WAITED_FOR_ROWS: usize = 10;

/// A run that somebody waits for and that no worker has.
struct WaitedFor {
    id: String,
    short: String,
    task_id: String,
    task: String,
    class: &'static str,
    word: &'static str,
}

struct StatusLine {
    class: &'static str,
    word: &'static str,
    /// Its share of the bar.
    count: usize,
    number: String,
    share: String,
    /// Width of its own bar in percent.
    width: String,
    href: String,
}

struct Tile {
    label: &'static str,
    value: String,
    bad: bool,
    detail: String,
    href: Option<&'static str>,
}

/// Everything on the page that changes.
struct OrchestratorView {
    tiles: Vec<Tile>,
    total: usize,
    statuses: Vec<StatusLine>,
    waited_for: Vec<WaitedFor>,
    facts: Vec<Setting>,
    storage: Vec<(String, String)>,
}

#[derive(Template)]
#[template(path = "orchestrator/overview.html")]
struct OrchestratorOverviewTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    backend_name: &'static str,
    view: OrchestratorView,
}

#[derive(Template)]
#[template(path = "orchestrator/partials/stats.html")]
struct OrchestratorStatsPartial {
    view: OrchestratorView,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(overview))
        .route("/refresh", axum::routing::get(refresh))
}

async fn overview(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    Ok(HtmlTemplate(OrchestratorOverviewTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "orchestrator",
        backend_name: app.orchestrator.backend_name(),
        view: read_view(&app).await,
    }))
}

async fn refresh(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let view = read_view(&app).await;
    Ok(HtmlTemplate(OrchestratorStatsPartial { view }))
}

async fn read_view(app: &AppInstance) -> OrchestratorView {
    let (counts, waited_for, runners, stats) = tokio::join!(
        read_counts(app),
        read_waited_for(app),
        collect_runner_rows(app),
        app.orchestrator.usage_stats(),
    );
    OrchestratorView {
        tiles: tiles(&counts, waited_for.len(), process_count(&runners)),
        total: counts.iter().map(|(_, count)| count).sum(),
        statuses: status_lines(&counts),
        waited_for,
        facts: settings(&app.config),
        storage: stats
            .into_iter()
            // The page says these two better.
            .filter(|(label, _)| !matches!(*label, "Total Invocations" | "Status Breakdown"))
            .map(|(label, value)| state_backend::stat_words(label, &value))
            .collect(),
    }
}

async fn read_counts(app: &AppInstance) -> Vec<(InvocationStatus, usize)> {
    let mut counts = Vec::with_capacity(ALL_STATUSES.len());
    for status in ALL_STATUSES {
        let count = app
            .orchestrator
            .count_invocations(None, Some(std::slice::from_ref(status)))
            .await
            .unwrap_or(0);
        counts.push((*status, count));
    }
    counts
}

async fn read_waited_for(app: &AppInstance) -> Vec<WaitedFor> {
    let ids = app
        .orchestrator
        .get_waited_for(WAITED_FOR_ROWS)
        .await
        .unwrap_or_default();
    let mut rows = Vec::with_capacity(ids.len());
    for id in ids {
        let Ok(record) = app.orchestrator.get_invocation_status(&id).await else {
            continue;
        };
        let task_id = app
            .state_backend
            .get_invocation(&id)
            .await
            .map_or_else(|_| "–".to_owned(), |run| run.task_id.to_string());
        let id = id.to_string();
        rows.push(WaitedFor {
            short: truncate_id(&id),
            id,
            task: words::task(&task_id).to_owned(),
            task_id,
            class: words::status_class(record.status),
            word: words::status(record.status),
        });
    }
    rows
}

fn status_lines(counts: &[(InvocationStatus, usize)]) -> Vec<StatusLine> {
    let total: usize = counts.iter().map(|(_, count)| count).sum();
    let most = counts.iter().map(|(_, count)| *count).max().unwrap_or(0);
    counts
        .iter()
        .map(|(status, count)| StatusLine {
            class: words::status_class(*status),
            word: words::status(*status),
            count: *count,
            number: thousands(*count),
            share: words::percent(*count, total),
            width: format!("{:.2}", *count as f64 * 100.0 / most.max(1) as f64),
            href: format!("/invocations?status={status:?}&time_range=1w"),
        })
        .collect()
}

fn tiles(
    counts: &[(InvocationStatus, usize)],
    waited_for: usize,
    (processes, slots): (usize, usize),
) -> Vec<Tile> {
    let total: usize = counts.iter().map(|(_, count)| count).sum();
    let sum = |wanted: &dyn Fn(InvocationStatus) -> bool| -> usize {
        counts
            .iter()
            .filter(|(status, _)| wanted(*status))
            .map(|(_, count)| count)
            .sum()
    };
    let running = sum(&|status| status == InvocationStatus::Running);
    let failed = sum(&|status| status == InvocationStatus::Failed);
    let ended = sum(&|status| status.is_terminal());
    vec![
        Tile {
            label: "Runs",
            value: thousands(total),
            bad: false,
            detail: format!("{} ended", thousands(ended)),
            href: Some("/invocations"),
        },
        Tile {
            label: "Not started or waiting",
            value: thousands(total - ended - running),
            bad: false,
            detail: "in a queue, a line or a pause".to_owned(),
            href: Some("/invocations?state=waiting"),
        },
        Tile {
            label: "Running",
            value: thousands(running),
            bad: false,
            detail: "a worker has them now".to_owned(),
            href: Some("/invocations?status=Running"),
        },
        Tile {
            label: "Failed",
            value: thousands(failed),
            bad: failed > 0,
            detail: format!("{} of the ended runs", words::percent(failed, ended)),
            href: Some("/invocations?status=Failed&time_range=1w"),
        },
        Tile {
            label: "Workers that answer",
            value: thousands(processes),
            bad: processes == 0 && ended + running < total,
            detail: format!("with {}", words::count(slots, "slot", "slots")),
            href: Some("/runners"),
        },
        Tile {
            label: "Waited for, without a worker",
            value: if waited_for >= WAITED_FOR_ROWS {
                format!("{waited_for} or more")
            } else {
                waited_for.to_string()
            },
            bad: false,
            detail: "another run waits for their result".to_owned(),
            href: (waited_for > 0).then_some("#waited-for"),
        },
    ]
}

/// `every 5 min (*/5 * * * *)`, or `off`.
fn cron(expression: &str) -> String {
    let expression = expression.trim();
    let words = cron_to_human(expression);
    if expression.is_empty() {
        "off".to_owned()
    } else if words == expression {
        words
    } else {
        format!("{words} ({expression})")
    }
}

fn settings(config: &AppConfig) -> Vec<Setting> {
    let mut settings = vec![
        (
            "A taken run must start within",
            length(config.max_pending_seconds as f64),
            "max_pending_seconds",
        ),
        (
            "Recovers taken runs",
            cron(&config.recover_pending_cron),
            "recover_pending_cron",
        ),
        (
            "A worker counts as dead after",
            format!(
                "{} of silence",
                length(config.runner_dead_after_seconds as f64)
            ),
            "runner_dead_after_seconds",
        ),
        (
            "Recovers runs of dead workers",
            cron(&config.recover_running_cron),
            "recover_running_cron",
        ),
        (
            "Runs may wait for other runs",
            if config.blocking_control { "yes" } else { "no" }.to_owned(),
            "blocking_control",
        ),
        (
            "Finished runs",
            retention_words(config.auto_final_invocation_purge_hours),
            "auto_final_invocation_purge_hours",
        ),
    ];
    settings.extend(atomic_service::settings(config));
    settings
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_have_separators_and_a_share() {
        let counts = [
            (InvocationStatus::Running, 4),
            (InvocationStatus::Success, 2348),
            (InvocationStatus::Failed, 0),
            (InvocationStatus::Retry, 48),
        ];
        let lines = status_lines(&counts);
        assert_eq!(lines[1].number, "2,348");
        assert_eq!(lines[1].width, "100.00");
        assert_eq!(lines[0].share, "0.2 %");
        assert_eq!(lines[2].share, "0 %");
        let tiles = tiles(&counts, 0, (2, 8));
        let values: Vec<&str> = tiles.iter().map(|tile| tile.value.as_str()).collect();
        assert_eq!(values, ["2,400", "48", "4", "0", "2", "0"]);
        assert_eq!(tiles[4].detail, "with 8 slots");
    }

    #[test]
    fn a_plan_is_told_in_words_and_as_it_is_written() {
        assert_eq!(cron("*/5 * * * *"), "every 5 min (*/5 * * * *)");
        assert_eq!(cron("0 3 * * 1-5"), "0 3 * * 1-5");
        assert_eq!(cron(" "), "off");
    }
}
