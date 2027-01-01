//! The pages of the atomic service: the shared work that one worker at a time does.

use std::collections::{BTreeSet, HashMap};

use askama::Template;
use axum::extract::{Query, State};
use axum::response::IntoResponse;
use axum::Router;
use chrono::{DateTime, Utc};
use rustvello_core::orchestrator::AtomicServiceExecution;
use rustvello_core::page::{Page, PageSize, TriggerRunFilter, TurnCursor};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::config::AppConfig;

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::query::CursorRequest;
use crate::routes::runners::{minutes, process_name, read_contexts, stamp, unread, Setting};
use crate::routes::store::read_story;
use crate::runs::words;
use crate::state::AppState;
use crate::store_view::care_between;
use crate::util::formatting::thousands;
use crate::util::view_helpers::{get_active_app, render_error, AppResult, HtmlTemplate};
use crate::view::{page_time_range, PaginationView, TemporalExtent};
use crate::AppInstance;

/// Most labels under the strip.
const TICKS: usize = 6;
/// Triggered runs on the page of one round, then a sign that there are more.
const TRIGGER_RUNS: usize = 200;

/// One round: a worker had its turn.
pub(crate) struct Round {
    pub runner_id: String,
    pub worker: String,
    pub start: String,
    pub start_title: String,
    pub end: String,
    pub end_title: String,
    pub took: String,
    /// Width of its bar in percent; the longest round of the list has all of it.
    pub width: String,
    /// Another worker had a round at the same time.
    pub overlaps: bool,
    pub timeline_url: String,
    pub detail_url: String,
    /// What it did for a store that keeps a diary.
    pub care: Vec<String>,
}

/// The rounds of one worker on the strip.
struct Lane {
    runner_id: String,
    worker: String,
    rounds: usize,
    marks: Vec<Mark>,
}

struct Mark {
    left: String,
    width: String,
    title: String,
}

struct Strip {
    lanes: Vec<Lane>,
    /// Place in percent and label.
    ticks: Vec<(String, String)>,
}

struct Tile {
    label: &'static str,
    value: String,
    detail: String,
}

#[derive(serde::Deserialize)]
struct AtomicExecutionQuery {
    runner_id: String,
    start: String,
    end: String,
}

#[derive(serde::Deserialize, Default)]
struct AtomicListQuery {
    after: Option<String>,
    limit: Option<usize>,
}

struct AtomicTriggerRunRow {
    task_id: String,
    task: String,
    claimed: String,
    claimed_title: String,
    invocation_id: Option<String>,
}

#[derive(Template)]
#[template(path = "atomic_service/timeline.html")]
struct AtomicServiceTimelineTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    tiles: Vec<Tile>,
    facts: Vec<Setting>,
    strip: Strip,
    rounds: Vec<Round>,
    pagination: PaginationView,
}

#[derive(Template)]
#[template(path = "atomic_service/detail.html")]
struct AtomicServiceDetailTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    runner_id: String,
    worker: String,
    start: String,
    end: String,
    took: String,
    timeline_url: String,
    trigger_runs: Vec<AtomicTriggerRunRow>,
    more_trigger_runs: bool,
    trigger_store_available: bool,
    /// What this round did for the store: the sentence and its numbers.
    care: Vec<(String, String)>,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(timeline))
        .route("/execution", axum::routing::get(execution_detail))
}

fn execution_urls(runner_id: &str, start: DateTime<Utc>, end: DateTime<Utc>) -> (String, String) {
    let detail_url = MonitoringLink::new(MonitoringDestination::AtomicExecution {
        runner_id: runner_id.to_owned(),
        start,
        end,
    })
    .href();
    let timeline_url = MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(MonitoringScope::default().with_time(TimeWindow::fit_default(start, end)))
        .href();
    (detail_url, timeline_url)
}

/// The settings of the service, in units a person reads.
pub(crate) fn settings(config: &AppConfig) -> Vec<Setting> {
    vec![(
        "A worker asks for its turn every",
        minutes(config.atomic_service_check_interval_minutes),
        "atomic_service_check_interval_minutes",
    )]
}

fn seconds_of(round: &AtomicServiceExecution) -> f64 {
    words::seconds_between(round.start, round.end).max(0.0)
}

fn longest_of(executions: &[AtomicServiceExecution]) -> f64 {
    executions.iter().map(seconds_of).fold(0.0, f64::max)
}

fn percent(value: f64) -> String {
    format!("{value:.3}")
}

/// The lines of the table. `contexts` gives the workers their names.
pub(crate) fn rounds(
    executions: &[AtomicServiceExecution],
    contexts: &HashMap<String, StoredRunnerContext>,
    now: DateTime<Utc>,
) -> Vec<Round> {
    let longest = longest_of(executions);
    executions
        .iter()
        .enumerate()
        .map(|(index, round)| {
            let extent = TemporalExtent::new(round.start, round.end);
            let overlaps = executions.iter().enumerate().any(|(other_index, other)| {
                other_index != index && extent.overlaps(TemporalExtent::new(other.start, other.end))
            });
            let seconds = seconds_of(round);
            let (detail_url, timeline_url) =
                execution_urls(&round.runner_id, round.start, round.end);
            Round {
                runner_id: round.runner_id.clone(),
                worker: process_name(contexts.get(&round.runner_id), &round.runner_id),
                start: words::clock(round.start, now),
                start_title: stamp(round.start),
                end: words::clock(round.end, now),
                end_title: stamp(round.end),
                took: words::duration(seconds),
                width: percent(if longest > 0.0 {
                    seconds / longest * 100.0
                } else {
                    0.0
                }),
                overlaps,
                timeline_url,
                detail_url,
                care: Vec::new(),
            }
        })
        .collect()
}

/// The rounds of the page on one axis, a lane for each worker.
fn strip(
    executions: &[AtomicServiceExecution],
    contexts: &HashMap<String, StoredRunnerContext>,
) -> Strip {
    let range = page_time_range(
        executions
            .iter()
            .map(|round| TemporalExtent::new(round.start, round.end)),
    );
    let Some(range) = range else {
        return Strip {
            lanes: Vec::new(),
            ticks: Vec::new(),
        };
    };
    let mut lanes: Vec<Lane> = Vec::new();
    for round in executions {
        let place = TemporalExtent::new(round.start, round.end).position_within(range);
        let mark = Mark {
            left: percent(place.left_percent),
            width: percent(place.width_percent),
            title: format!(
                "{}, took {}",
                stamp(round.start),
                words::duration(seconds_of(round))
            ),
        };
        if let Some(lane) = lanes
            .iter_mut()
            .find(|lane| lane.runner_id == round.runner_id)
        {
            lane.rounds += 1;
            lane.marks.push(mark);
        } else {
            lanes.push(Lane {
                runner_id: round.runner_id.clone(),
                worker: process_name(contexts.get(&round.runner_id), &round.runner_id),
                rounds: 1,
                marks: vec![mark],
            });
        }
    }
    lanes.sort_by(|a, b| (&a.worker, &a.runner_id).cmp(&(&b.worker, &b.runner_id)));

    let (start, end) = (range.actual_start, range.actual_end);
    let ticks = words::ticks(start, end, TICKS)
        .into_iter()
        .map(|at| (words::position(at, start, end), at))
        // A label at the edge would stick out.
        .filter(|(left, _)| (4.0..=96.0).contains(left))
        .map(|(left, at)| (percent(left), words::tick_label(at, end - start)))
        .collect();
    Strip { lanes, ticks }
}

/// About the rounds of the page only: the rounds of a month are not read for them.
fn tiles(
    executions: &[AtomicServiceExecution],
    contexts: &HashMap<String, StoredRunnerContext>,
    now: DateTime<Utc>,
) -> Vec<Tile> {
    let nothing = || "–".to_owned();
    let seconds: f64 = executions.iter().map(seconds_of).sum();
    let first = executions.iter().map(|round| round.start).min();
    let last = executions.iter().map(|round| round.start).max();
    let longest = executions
        .iter()
        .max_by(|a, b| seconds_of(a).total_cmp(&seconds_of(b)));
    let workers: BTreeSet<&str> = executions
        .iter()
        .map(|round| round.runner_id.as_str())
        .collect();
    let between = first.zip(last).filter(|_| executions.len() > 1);
    vec![
        Tile {
            label: "Rounds on this page",
            value: thousands(executions.len()),
            detail: last.map_or_else(
                || "no round yet".to_owned(),
                |last| format!("the last at {}", words::clock(last, now)),
            ),
        },
        Tile {
            label: "Average round",
            value: if executions.is_empty() {
                nothing()
            } else {
                words::duration(seconds / executions.len() as f64)
            },
            detail: format!("{} of work in all", words::duration(seconds)),
        },
        Tile {
            label: "Longest round",
            value: longest.map_or_else(nothing, |round| words::duration(seconds_of(round))),
            detail: longest.map_or_else(nothing, |round| {
                format!(
                    "{}, at {}",
                    process_name(contexts.get(&round.runner_id), &round.runner_id),
                    words::clock(round.start, now)
                )
            }),
        },
        Tile {
            label: "One round every",
            value: between.map_or_else(nothing, |(first, last)| {
                let gaps = (executions.len() - 1) as f64;
                words::duration(words::seconds_between(first, last) / gaps)
            }),
            detail: first.map_or_else(nothing, |first| {
                format!("on average since {}", words::clock(first, now))
            }),
        },
        Tile {
            label: "Workers with a round",
            value: thousands(workers.len()),
            detail: "among the rounds of this page".to_owned(),
        },
    ]
}

async fn timeline(
    State(state): State<AppState>,
    Query(query): Query<AtomicListQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let now = Utc::now();
    let request = CursorRequest::<TurnCursor>::read(query.after.as_deref(), query.limit)?;
    let page = app
        .orchestrator
        .service_turns(None, request.after.as_ref(), request.size)
        .await
        .map_err(|error| unread("The rounds", &error))?;
    let shown = page.items;

    let ids: BTreeSet<String> = shown.iter().map(|round| round.runner_id.clone()).collect();
    let contexts = read_contexts(&app, ids.into_iter().collect()).await;
    let mut lines = rounds(&shown, &contexts, now);
    add_care(&app, &shown, &mut lines).await;
    let address = format!("/atomic-service?limit={}", request.size.get());

    Ok(HtmlTemplate(AtomicServiceTimelineTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "atomic_service",
        tiles: tiles(&shown, &contexts, now),
        facts: settings(&app.config),
        strip: strip(&shown, &contexts),
        rounds: lines,
        pagination: PaginationView::new(&address, &request, page.next.as_ref()),
    }))
}

/// Write into the lines what their rounds did for the store.
async fn add_care(app: &AppInstance, shown: &[AtomicServiceExecution], lines: &mut [Round]) {
    let first = shown.iter().map(|round| round.start).min();
    let last = shown.iter().map(|round| round.end).max();
    let Some((first, last)) = first.zip(last) else {
        return;
    };
    let Ok(Some(story)) = read_story(app, first, last).await else {
        return;
    };
    for (round, line) in shown.iter().zip(lines) {
        line.care = care_between(&story, &round.runner_id, round.start, round.end)
            .into_iter()
            .map(|event| event.text.clone())
            .collect();
    }
}

async fn execution_detail(
    State(state): State<AppState>,
    Query(query): Query<AtomicExecutionQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let start = DateTime::parse_from_rfc3339(&query.start)
        .map_err(|error| {
            render_error(
                axum::http::StatusCode::BAD_REQUEST,
                &format!("invalid atomic execution start: {error}"),
            )
        })?
        .with_timezone(&Utc);
    let end = DateTime::parse_from_rfc3339(&query.end)
        .map_err(|error| {
            render_error(
                axum::http::StatusCode::BAD_REQUEST,
                &format!("invalid atomic execution end: {error}"),
            )
        })?
        .with_timezone(&Utc);
    let (_, timeline_url) = execution_urls(&query.runner_id, start, end);
    let trigger_store_available = app.trigger_store.is_some();
    let in_this_round = TriggerRunFilter {
        start: Some(start),
        end: Some(end),
        ..TriggerRunFilter::default()
    };
    let triggered = match &app.trigger_store {
        Some(store) => store
            .list_trigger_runs(&in_this_round, None, PageSize::new(TRIGGER_RUNS))
            .await
            .map_err(|error| unread("The triggered runs", &error))?,
        None => Page::empty(),
    };
    let trigger_runs = triggered
        .items
        .into_iter()
        .map(|run| {
            let task_id = run.task_id.to_string();
            AtomicTriggerRunRow {
                task: words::task(&task_id).to_owned(),
                task_id,
                claimed: run.claimed_at.format("%H:%M:%S%.3f").to_string(),
                claimed_title: stamp(run.claimed_at),
                invocation_id: run.triggered_invocation_id.map(|id| id.to_string()),
            }
        })
        .collect();
    let story = read_story(&app, start, end).await.ok().flatten();
    let care = story.map_or_else(Vec::new, |story| {
        care_between(&story, &query.runner_id, start, end)
            .into_iter()
            .map(|event| {
                let numbers: Vec<String> = event
                    .facts
                    .iter()
                    .filter(|(name, _)| name != "by")
                    .map(|(name, value)| format!("{} {value}", name.replace('_', " ")))
                    .collect();
                (event.text.clone(), numbers.join(", "))
            })
            .collect()
    });
    let context = app
        .state_backend
        .get_runner_context(&query.runner_id)
        .await
        .ok()
        .flatten();

    Ok(HtmlTemplate(AtomicServiceDetailTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "atomic_service",
        worker: process_name(context.as_ref(), &query.runner_id),
        runner_id: query.runner_id,
        start: stamp(start),
        end: stamp(end),
        took: words::duration(words::seconds_between(start, end).max(0.0)),
        timeline_url,
        trigger_runs,
        more_trigger_runs: triggered.next.is_some(),
        trigger_store_available,
        care,
    }))
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone};

    use super::*;

    fn round(worker: &str, start_ms: i64, took_ms: i64) -> AtomicServiceExecution {
        let start = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap();
        let start = start + Duration::milliseconds(start_ms);
        AtomicServiceExecution {
            runner_id: worker.to_owned(),
            start,
            end: start + Duration::milliseconds(took_ms),
        }
    }

    #[test]
    fn short_rounds_are_told_in_milliseconds() {
        let executions = [
            round("worker-b", 12_000, 0),
            round("worker-a", 6_000, 430),
            round("worker-b", 0, 3),
        ];
        let now = executions[0].end;
        let lines = rounds(&executions, &HashMap::new(), now);
        let took: Vec<&str> = lines.iter().map(|line| line.took.as_str()).collect();
        assert_eq!(took, ["<1 ms", "430 ms", "3 ms"]);
        assert_eq!(lines[1].width, "100.000");
        assert!(lines.iter().all(|line| !line.overlaps));

        let tiles = tiles(&executions, &HashMap::new(), now);
        let values: Vec<&str> = tiles.iter().map(|tile| tile.value.as_str()).collect();
        assert_eq!(values, ["3", "144 ms", "430 ms", "6.00 s", "2"]);

        let strip = strip(&executions, &HashMap::new());
        let lanes: Vec<(&str, usize)> = strip
            .lanes
            .iter()
            .map(|lane| (lane.worker.as_str(), lane.rounds))
            .collect();
        assert_eq!(lanes, [("worker-a", 1), ("worker-b", 2)]);
    }

    #[test]
    fn two_rounds_at_the_same_time_are_marked() {
        let executions = [round("a", 100, 100), round("b", 50, 100), round("a", 0, 10)];
        let lines = rounds(&executions, &HashMap::new(), executions[0].end);
        let overlaps: Vec<bool> = lines.iter().map(|line| line.overlaps).collect();
        assert_eq!(overlaps, [true, true, false]);
    }

    #[test]
    fn no_round_yet_gives_an_empty_strip() {
        assert!(strip(&[], &HashMap::new()).lanes.is_empty());
        let tiles = tiles(&[], &HashMap::new(), Utc::now());
        assert_eq!(tiles[0].value, "0");
        assert_eq!(tiles[1].value, "–");
    }
}
