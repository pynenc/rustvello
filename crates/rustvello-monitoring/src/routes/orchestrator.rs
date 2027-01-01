//! The page of the orchestrator: how many runs have which status, and the runs that
//! others wait for.

use askama::Template;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::Router;
use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{Count, COUNT_MOST};
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use crate::health::count_runners;
use crate::routes::runners::{unread, Setting};
use crate::routes::settings::retention_words;
use crate::routes::{atomic_service, state_backend};
use crate::runs::overview::length;
use crate::runs::words;
use crate::state::AppState;
use crate::util::formatting::{thousands, truncate_id};
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::view::count_words;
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
    count: u64,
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
    total: u64,
    statuses: Vec<StatusLine>,
    waited_for: Vec<WaitedFor>,
    facts: Vec<Setting>,
    storage: Vec<(String, String)>,
    /// It did not count what it keeps in time.
    uncounted: bool,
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

pub fn router() -> Router<AppState> {
    Router::new().route("/", axum::routing::get(overview))
}

async fn overview(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    Ok(HtmlTemplate(OrchestratorOverviewTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "orchestrator",
        backend_name: app.orchestrator.backend_name(),
        view: read_view(&app).await?,
    }))
}

async fn read_view(app: &AppInstance) -> AppResult<OrchestratorView> {
    let dead_after = app.config.runner_dead_after_seconds;
    let (counts, waited_for, workers, stats) = tokio::join!(
        app.orchestrator.count_by_status(None, COUNT_MOST),
        read_waited_for(app),
        count_runners(app.orchestrator.as_ref(), dead_after),
        state_backend::stats_in_time(app.orchestrator.usage_stats()),
    );
    let read = |error| unread("The numbers of the orchestrator", &error);
    let counts = with_every_status(&counts.map_err(read)?);
    let waited_for = waited_for.map_err(read)?;
    Ok(OrchestratorView {
        tiles: tiles(
            &counts,
            waited_for.len(),
            workers.map_err(read)?,
            dead_after,
        ),
        total: sum(counts.iter().map(|(_, count)| *count)).number(),
        statuses: status_lines(&counts),
        waited_for,
        facts: settings(&app.config),
        uncounted: stats.is_none(),
        storage: stats
            .unwrap_or_default()
            .into_iter()
            // The page says these two better.
            .filter(|(label, _)| !matches!(*label, "Total Invocations" | "Status Breakdown"))
            .map(|(label, value)| state_backend::stat_words(label, &value))
            .collect(),
    })
}

/// The store leaves out a status that no run has.
fn with_every_status(counts: &[(InvocationStatus, Count)]) -> Vec<(InvocationStatus, Count)> {
    ALL_STATUSES
        .iter()
        .map(|status| {
            let found = counts.iter().find(|(counted, _)| counted == status);
            (*status, found.map_or(Count::Exact(0), |(_, count)| *count))
        })
        .collect()
}

/// Exact only when every part is.
pub(crate) fn sum(counts: impl Iterator<Item = Count>) -> Count {
    counts.fold(Count::Exact(0), |sum, count| {
        let number = sum.number() + count.number();
        match (sum, count) {
            (Count::Exact(_), Count::Exact(_)) => Count::Exact(number),
            _ => Count::AtLeast(number),
        }
    })
}

/// `12 %`, or a dash when the store stopped counting: the share is not known then.
fn share(part: Count, all: Count) -> String {
    match (part, all) {
        (Count::Exact(part), Count::Exact(all)) => words::percent(part as usize, all as usize),
        _ => "–".to_owned(),
    }
}

async fn read_waited_for(app: &AppInstance) -> RustvelloResult<Vec<WaitedFor>> {
    let ids = app.orchestrator.get_waited_for(WAITED_FOR_ROWS).await?;
    let (statuses, runs) = tokio::try_join!(
        app.orchestrator.get_invocation_statuses(&ids),
        app.state_backend.get_invocations(&ids),
    )?;
    let line = |id: InvocationId| {
        let (_, status) = statuses.iter().find(|(found, _)| *found == id)?;
        let run = runs.iter().find(|run| run.invocation_id == id);
        let task_id = run.map_or_else(|| "–".to_owned(), |run| run.task_id.to_string());
        let id = id.to_string();
        Some(WaitedFor {
            short: truncate_id(&id),
            id,
            task: words::task(&task_id).to_owned(),
            task_id,
            class: words::status_class(*status),
            word: words::status(*status),
        })
    };
    Ok(ids.into_iter().filter_map(line).collect())
}

fn status_lines(counts: &[(InvocationStatus, Count)]) -> Vec<StatusLine> {
    let total = sum(counts.iter().map(|(_, count)| *count));
    let most = counts.iter().map(|(_, count)| count.number()).max();
    let most = most.unwrap_or(0).max(1) as f64;
    counts
        .iter()
        .map(|(status, count)| StatusLine {
            class: words::status_class(*status),
            word: words::status(*status),
            count: count.number(),
            number: count_words(*count),
            share: share(*count, total),
            width: format!("{:.2}", count.number() as f64 * 100.0 / most),
            href: format!("/invocations?status={status:?}&time_range=1w"),
        })
        .collect()
}

fn tiles(
    counts: &[(InvocationStatus, Count)],
    waited_for: usize,
    workers: usize,
    dead_after: u64,
) -> Vec<Tile> {
    let count = |wanted: fn(InvocationStatus) -> bool| {
        let wanted = counts.iter().filter(|(status, _)| wanted(*status));
        sum(wanted.map(|(_, count)| *count))
    };
    let running = count(|status| status == InvocationStatus::Running);
    let failed = count(|status| status == InvocationStatus::Failed);
    let ended = count(|status| status.is_terminal());
    let waiting = count(|status| status != InvocationStatus::Running && !status.is_terminal());
    vec![
        Tile {
            label: "Runs",
            value: count_words(count(|_| true)),
            bad: false,
            detail: format!("{} ended", count_words(ended)),
            href: Some("/invocations"),
        },
        Tile {
            label: "Not started or waiting",
            value: count_words(waiting),
            bad: false,
            detail: "in a queue, a line or a pause".to_owned(),
            href: Some("/invocations?state=waiting"),
        },
        Tile {
            label: "Running",
            value: count_words(running),
            bad: false,
            detail: "a worker has them now".to_owned(),
            href: Some("/invocations?status=Running"),
        },
        Tile {
            label: "Failed",
            value: count_words(failed),
            bad: failed.number() > 0,
            detail: format!("{} of the ended runs", share(failed, ended)),
            href: Some("/invocations?status=Failed&time_range=1w"),
        },
        Tile {
            label: "Workers that answer",
            value: thousands(workers),
            bad: workers == 0 && waiting.number() > 0,
            detail: format!("a sign of life in the last {}", length(dead_after as f64)),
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

fn settings(config: &AppConfig) -> Vec<Setting> {
    let mut settings = vec![
        (
            "A taken run must start within",
            length(config.max_pending_seconds as f64),
            "max_pending_seconds",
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
            "Looks for lost runs every",
            length(config.recovery_check_interval_seconds as f64),
            "recovery_check_interval_seconds",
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
        let mut counts = [
            (InvocationStatus::Running, Count::Exact(4)),
            (InvocationStatus::Success, Count::Exact(2348)),
            (InvocationStatus::Failed, Count::Exact(0)),
            (InvocationStatus::Retry, Count::Exact(48)),
        ];
        let lines = status_lines(&counts);
        assert_eq!(lines[1].number, "2,348");
        assert_eq!(lines[1].width, "100.00");
        assert_eq!(lines[0].share, "0.2 %");
        assert_eq!(lines[2].share, "0 %");
        let numbers = |counts: &[_]| -> Vec<String> {
            let tiles = tiles(counts, 0, 2, 300);
            tiles.into_iter().map(|tile| tile.value).collect()
        };
        assert_eq!(numbers(&counts), ["2,400", "48", "4", "0", "2", "0"]);

        // The store stopped counting: what rests on that number says so, or nothing.
        counts[1].1 = Count::AtLeast(COUNT_MOST);
        assert_eq!(numbers(&counts), ["10,052+", "48", "4", "0", "2", "0"]);
        assert_eq!(status_lines(&counts)[0].share, "–");
    }

    #[test]
    fn a_status_that_the_store_left_out_has_a_line() {
        let counts = with_every_status(&[(InvocationStatus::Running, Count::Exact(4))]);
        assert_eq!(counts.len(), ALL_STATUSES.len());
        assert_eq!(
            sum(counts.into_iter().map(|(_, count)| count)),
            Count::Exact(4)
        );
    }
}
