//! The timeline page: reads the runs, `crate::timeline` places them.

use std::collections::{BTreeSet, HashMap, HashSet};

use askama::Template;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::AtomicServiceExecution;
use rustvello_core::page::{
    EventFilter, Page, PageSize, RunsOf, TriggerRunFilter, TurnCursor, COUNT_MOST,
};
use rustvello_core::rate::{RateKey, RateLimitQuery, RateLimitView, MAX_RATE_PAGE};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::status::ConcurrencyControlType;
use rustvello_proto::trigger::{EventRecord, TriggerRunRecord};

use crate::histogram::{
    build_histogram, parse_categories, HistogramEntry, HistogramPanel, HistogramPanelOptions,
};
use crate::routes::store::read_story;
use crate::runs::{
    self, words, RangeParams, Run, RunState, RunWindow, Strip, TimeRange, WaitReason, PRESETS,
};
use crate::state::AppState;
use crate::store_view;
use crate::timeline::{self, Scope, StripRow, Timeline, Waits};
use crate::util::view_helpers::{get_active_app, render_error, AppResult, HtmlTemplate};
use crate::view::FilterSummaryItem;
use crate::AppInstance;

const PATH: &str = "/invocations/timeline";
/// Width of the drawing below the timeline, close to that of a track, so that its
/// text keeps its size.
const HISTOGRAM_WIDTH: f64 = 1_100.0;
/// Events of one page, trigger runs, and rounds of the atomic service.
const MAX_MARKS: usize = 500;
/// Members of a workflow of one page.
const MAX_MEMBERS: usize = 500;
/// Up to this many listed runs the Tab key stops at every bar.
const MAX_REACHABLE: usize = 50;

#[derive(serde::Deserialize, Default)]
pub struct TimelineQuery {
    #[serde(flatten)]
    pub range: RangeParams,
    pub task_id: Option<String>,
    pub workflow_type: Option<String>,
    pub workflow_id: Option<String>,
    pub limit: Option<String>,
    pub selected: Option<String>,
    pub inv_ids: Option<String>,
    pub runner_ids: Option<String>,
    pub histogram_status: Option<String>,
}

fn given(value: Option<&String>) -> Option<&str> {
    value
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
}

/// Ids separated by commas or blanks, each once, in their order.
fn ids(value: Option<&String>) -> Vec<String> {
    let mut seen = HashSet::new();
    given(value)
        .unwrap_or_default()
        .split(|c: char| c == ',' || c.is_whitespace())
        .filter(|id| !id.is_empty() && seen.insert(*id))
        .map(str::to_owned)
        .collect()
}

impl TimelineQuery {
    fn is_custom(&self) -> bool {
        self.range.time_range.as_deref() == Some("custom")
    }

    /// The parameters that are not the time range.
    fn pairs(&self) -> Vec<(&'static str, &str)> {
        let mut pairs: Vec<(&'static str, &str)> = [
            ("task_id", &self.task_id),
            ("workflow_type", &self.workflow_type),
            ("workflow_id", &self.workflow_id),
            ("limit", &self.limit),
            ("inv_ids", &self.inv_ids),
            ("runner_ids", &self.runner_ids),
            ("selected", &self.selected),
        ]
        .into_iter()
        .filter_map(|(key, value)| Some((key, given(value.as_ref())?)))
        .collect();
        // Empty means something here: no status at all.
        if let Some(value) = &self.histogram_status {
            pairs.push(("histogram_status", value.as_str()));
        }
        pairs
    }

    fn range_pairs(&self) -> Vec<(&'static str, &str)> {
        [
            ("time_range", &self.range.time_range),
            ("start_date", &self.range.start_date),
            ("end_date", &self.range.end_date),
        ]
        .into_iter()
        .filter_map(|(key, value)| Some((key, given(value.as_ref())?)))
        .collect()
    }

    fn without(&self, removed: &str) -> String {
        let pairs = self.pairs().into_iter().chain(self.range_pairs());
        let query = encode(pairs.filter(|(key, _)| *key != removed));
        if query.is_empty() {
            PATH.to_owned()
        } else {
            format!("{PATH}?{query}")
        }
    }

    /// The filters as words that can be taken away.
    fn words(&self) -> Vec<FilterSummaryItem> {
        let one_or_count = |value: Option<&String>| {
            let ids = ids(value);
            match ids.as_slice() {
                [id] => words::id(id),
                ids => ids.len().to_string(),
            }
        };
        self.pairs()
            .into_iter()
            .filter_map(|(key, value)| {
                let (label, value) = match key {
                    "task_id" => ("Task", value.to_owned()),
                    "workflow_type" => ("Workflow type", value.to_owned()),
                    "workflow_id" => ("Workflow", words::id(value)),
                    "limit" => ("Newest", format!("{value} runs")),
                    "inv_ids" => ("Runs", one_or_count(self.inv_ids.as_ref())),
                    "runner_ids" => ("Workers", one_or_count(self.runner_ids.as_ref())),
                    "selected" => ("Selected run", words::id(value)),
                    _ => return None,
                };
                Some(FilterSummaryItem {
                    label: label.to_owned(),
                    value,
                    remove_url: self.without(key),
                    removable: true,
                })
            })
            .collect()
    }
}

fn encode<'a>(pairs: impl IntoIterator<Item = (&'static str, &'a str)>) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        serializer.append_pair(key, value);
    }
    serializer.finish()
}

#[derive(Template)]
#[template(path = "invocations/timeline.html")]
struct TimelineTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    range: TimeRange,
    /// Whether the end of the range is now.
    live: bool,
    fact: String,
    notes: Vec<String>,
    empty: bool,
    /// Longer ranges to look at when this one is empty.
    longer: Vec<(&'static str, String)>,
    zoom_in: Option<String>,
    zoom_out: Option<String>,
    /// The page with the usual time; `None` when it shows it already.
    reset: Option<String>,
    filters: Vec<FilterSummaryItem>,
    task_ids: Vec<String>,
    workflow_types: Vec<String>,
    query: TimelineQuery,
    limit: String,
    limits: Vec<(&'static str, &'static str)>,
    /// Parameters the filter form keeps.
    kept: Vec<(&'static str, String)>,
    waits: Waits,
    timeline: Timeline,
    /// Up to here the page is not complete, in percent.
    complete_from: Option<f64>,
    /// Lanes of the keepers, when the store keeps a diary.
    store: Option<store_view::Group>,
    levels: Vec<(usize, String)>,
    histogram: HistogramPanel,
}

pub(crate) async fn timeline(
    State(state): State<AppState>,
    Query(query): Query<TimelineQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let now = Utc::now();
    let (loaded, workflow_types) = tokio::join!(
        load_window(&state, &app, &query, now),
        app.state_backend.workflow_types(None, PageSize::MAX),
    );
    let (mut window, fitted) = loaded.map_err(|error| {
        render_error(
            StatusCode::SERVICE_UNAVAILABLE,
            &format!("The runs of this time range could not be read: {error}"),
        )
    })?;
    let live = window.range.is_live();
    if fitted {
        // It was live only for the load: its dates belong to the runs.
        window.range.preset = None;
    }
    let mut notes = Vec::new();
    if let Some(from) = window.cut_at {
        notes.push(format!(
            "Too much happened in this time range to show all of it. The page is complete from {} UTC; there is more before, in the hatched part. Zoom in to see that time.",
            words::clock_ms(from, window.as_of())
        ));
    }
    if window.more_open > 0 {
        notes.push(format!(
            "At least {} left out, because there are too many to read at once.",
            words::count(window.more_open, "more run is", "more runs are")
        ));
    }

    let mut filtered = filter(&mut window, &query);
    let limit = given(query.limit.as_ref())
        .and_then(|limit| limit.parse::<usize>().ok())
        .filter(|limit| *limit > 0);
    if let Some(limit) = limit.filter(|limit| *limit < window.runs.len()) {
        notes.push(format!(
            "The newest {limit} of {} runs are shown.",
            window.runs.len()
        ));
        let older = window.runs.len() - limit;
        window.runs.drain(..older);
        filtered = true;
    }
    let selected = given(query.selected.as_ref());
    if selected.is_some_and(|id| window.run(id).is_none()) {
        notes.push("The selected run did nothing in this time range.".to_owned());
    }

    let (happened, story) = tokio::join!(
        read_happened(&app, &window.range, &mut notes),
        read_story(&app, window.range.start, window.range.end),
    );
    let story = story.unwrap_or_else(|error| {
        notes.push(format!("The diary of the store could not be read: {error}"));
        None
    });
    let store = story.map(|story| store_view::group(&story, &window.range, &window.workers));
    let mut waits = timeline::waits(&window, filtered);
    read_limits(&app, &mut waits.reasons, &window, live, filtered).await;
    let base = encode(query.pairs());
    let scope = Scope {
        selected,
        filtered,
        all_reachable: !ids(query.inv_ids.as_ref()).is_empty()
            && window.runs.len() <= MAX_REACHABLE,
        query: &base,
        dead_after: app.config.runner_dead_after_seconds,
        service: &happened.rounds,
        events: &happened.events,
        trigger_runs: &happened.trigger_runs,
    };
    let layout = timeline::layout(&window, &scope);
    let range = window.range.clone();
    let zoom = |wider| timeline::zoom(&range, wider, now).map(|range| scope.link(&range));
    let (zoom_in, zoom_out) = (zoom(false), zoom(true));
    let reset = (!query.range_pairs().is_empty()).then(|| {
        if base.is_empty() {
            PATH.to_owned()
        } else {
            format!("{PATH}?{base}")
        }
    });
    let longer = if window.runs.is_empty() {
        longer_ranges(&range)
            .map(|(value, words)| {
                let range = TimeRange {
                    preset: Some(value.to_owned()),
                    ..range.clone()
                };
                (words, scope.link(&range))
            })
            .collect()
    } else {
        Vec::new()
    };

    let mut task_ids: BTreeSet<String> = app.task_ids.iter().map(ToString::to_string).collect();
    task_ids.extend(given(query.task_id.as_ref()).map(str::to_owned));
    let mut workflow_types: BTreeSet<String> = workflow_types
        .map(|page| page.items)
        .unwrap_or_default()
        .iter()
        .map(ToString::to_string)
        .collect();
    workflow_types.extend(given(query.workflow_type.as_ref()).map(str::to_owned));
    let kept = query
        .range_pairs()
        .into_iter()
        .chain(query.pairs())
        .filter(|(key, _)| {
            matches!(
                *key,
                "time_range"
                    | "start_date"
                    | "end_date"
                    | "runner_ids"
                    | "selected"
                    | "histogram_status"
            )
        })
        .map(|(key, value)| (key, value.to_owned()))
        .collect();
    let histogram = histogram(&app, &window, &query);
    Ok(HtmlTemplate(TimelineTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "timeline",
        live,
        fact: fact(&window, layout.groups.len()),
        notes,
        empty: window.runs.is_empty(),
        longer,
        zoom_in,
        zoom_out,
        reset,
        filters: query.words(),
        task_ids: task_ids.into_iter().collect(),
        workflow_types: workflow_types.into_iter().collect(),
        limit: given(query.limit.as_ref()).unwrap_or_default().to_owned(),
        limits: vec![
            ("", "all"),
            ("100", "newest 100"),
            ("500", "newest 500"),
            ("1000", "newest 1000"),
            ("5000", "newest 5000"),
        ],
        kept,
        waits,
        timeline: layout,
        complete_from: window
            .cut_at
            .map(|at| words::position(at, range.start, range.end)),
        store,
        levels: Strip::legend(),
        histogram,
        query,
        range,
    }))
}

/// What happened in the range beside the runs, the newest first.
struct Happened {
    events: Vec<EventRecord>,
    trigger_runs: Vec<TriggerRunRecord>,
    rounds: Vec<AtomicServiceExecution>,
}

async fn read_happened(app: &AppInstance, range: &TimeRange, notes: &mut Vec<String>) -> Happened {
    let size = PageSize::new(MAX_MARKS);
    let of_events = EventFilter {
        start: Some(range.start),
        end: Some(range.end),
        ..EventFilter::default()
    };
    let of_started = TriggerRunFilter {
        start: Some(range.start),
        end: Some(range.end),
        ..TriggerRunFilter::default()
    };
    // Rounds have no filter by time, but a place in their list is a time.
    let at_end = TurnCursor::new(range.end, RunnerId::from(""));
    let triggers = app.trigger_store.as_ref();
    let (events, trigger_runs, rounds) = tokio::join!(
        async {
            match triggers {
                Some(store) => store.list_events(&of_events, None, size).await,
                None => Ok(Page::empty()),
            }
        },
        async {
            match triggers {
                Some(store) => store.list_trigger_runs(&of_started, None, size).await,
                None => Ok(Page::empty()),
            }
        },
        app.orchestrator.service_turns(None, Some(&at_end), size),
    );
    let rounds = rounds.map(|page| Page {
        next: page.next.filter(|last| last.started > range.start),
        ..page
    });
    Happened {
        events: take(events, "events", notes),
        trigger_runs: take(trigger_runs, "trigger runs", notes),
        rounds: take(rounds, "rounds of the atomic service", notes),
    }
}

/// The things of a page. The notes say what is missing.
fn take<T, C>(page: RustvelloResult<Page<T, C>>, what: &str, notes: &mut Vec<String>) -> Vec<T> {
    match page {
        Ok(page) => {
            if page.next.is_some() {
                notes.push(format!(
                    "Only the last {MAX_MARKS} {what} are shown. Zoom in to see all."
                ));
            }
            page.items
        }
        Err(error) => {
            notes.push(format!("The {what} could not be read: {error}"));
            Vec::new()
        }
    }
}

/// `545 runs in the last 15 min, 3 worker processes`.
fn fact(window: &RunWindow, workers: usize) -> String {
    let runs = words::count(window.runs.len(), "run", "runs");
    let time = if window.range.preset.is_some() {
        format!("the {}", window.range.label())
    } else {
        words::duration(window.range.seconds())
    };
    let workers = words::count(workers, "worker process", "worker processes");
    format!("{runs} in {time}, {workers}")
}

/// Presets longer than the range, at most four.
fn longer_ranges(range: &TimeRange) -> impl Iterator<Item = (&'static str, &'static str)> {
    let from = match &range.preset {
        Some(preset) => PRESETS
            .iter()
            .position(|(value, _)| value == preset)
            .map_or(0, |index| index + 1),
        // The default range is a good place to start again.
        None => 2,
    };
    PRESETS.iter().skip(from).step_by(2).take(4).copied()
}

/// The runs the page is about, before the filters that look at the runs, and
/// whether the range was fitted to them: without fixed dates, a selected run, a
/// list of runs and a workflow show their whole life.
async fn load_window(
    state: &AppState,
    app: &AppInstance,
    query: &TimelineQuery,
    now: DateTime<Utc>,
) -> RustvelloResult<(RunWindow, bool)> {
    let mut range = TimeRange::parse(&query.range, now);
    let mut fitted = false;
    if !query.is_custom() {
        if let Some(selected) = given(query.selected.as_ref()) {
            if let Some(life) = runs::life_of(app, &InvocationId::from_string(selected)).await? {
                range = life;
                fitted = true;
            }
        }
    }
    let fixed = query.is_custom() || fitted;
    let listed: Vec<InvocationId> = ids(query.inv_ids.as_ref())
        .into_iter()
        .map(InvocationId::from_string)
        .collect();
    if !listed.is_empty() {
        if !fixed {
            if let Some(window) = runs::load_ids(state, app, listed.clone(), None).await? {
                return Ok((window, true));
            }
        }
        // Nothing is stored about these ids: an empty window, never other runs.
        if let Some(window) = runs::load_ids(state, app, listed, Some(&range)).await? {
            return Ok((window, fitted));
        }
    }
    if !fixed {
        if let Some(workflow) = given(query.workflow_id.as_ref()) {
            let root = InvocationId::from_string(workflow);
            let (members, left_out) = members_of(app, root).await?;
            // A part of an id has no members; the filter finds it in the range.
            if let Some(window) = runs::load_ids(state, app, members, None).await? {
                let more_open = window.more_open + left_out;
                return Ok((
                    RunWindow {
                        more_open,
                        ..window
                    },
                    true,
                ));
            }
        }
    }
    Ok((runs::load(state, app, &range).await?, fitted))
}

/// The first run of a workflow with the last submitted members, and how many members are
/// left out.
async fn members_of(
    app: &AppInstance,
    root: InvocationId,
) -> RustvelloResult<(Vec<InvocationId>, usize)> {
    let of = RunsOf::Workflow(root.clone());
    let store = &app.state_backend;
    let found = store
        .list_related(&of, None, PageSize::new(MAX_MEMBERS))
        .await?;
    let mut members: Vec<InvocationId> = found
        .items
        .into_iter()
        .map(|run| run.invocation_id)
        .collect();
    if !members.contains(&root) {
        members.push(root);
    }
    let left_out = if found.next.is_some() {
        let all = store.count_related(&of, COUNT_MOST).await?.number();
        usize::try_from(all)
            .unwrap_or(usize::MAX)
            .saturating_sub(members.len())
    } else {
        0
    };
    Ok((members, left_out))
}

/// Keep the runs of the filters. True when there is a filter.
fn filter(window: &mut RunWindow, query: &TimelineQuery) -> bool {
    let task = given(query.task_id.as_ref());
    let workflow_type = given(query.workflow_type.as_ref());
    let workflow_id = given(query.workflow_id.as_ref());
    let workers: HashSet<String> = ids(query.runner_ids.as_ref()).into_iter().collect();
    let listed = given(query.inv_ids.as_ref()).is_some();
    let runs = std::mem::take(&mut window.runs);
    let kept = runs
        .into_iter()
        .filter(|run| task.is_none_or(|task| run.task_id() == task))
        .filter(|run| {
            let workflow = run.identity.workflow.as_ref();
            workflow_type.is_none_or(|wanted| workflow.is_some_and(|(_, task)| task == wanted))
                && workflow_id
                    .is_none_or(|wanted| workflow.is_some_and(|(id, _)| id.contains(wanted)))
        })
        .filter(|run| workers.is_empty() || was_at(window, run, &workers))
        .collect();
    window.runs = kept;
    listed
        || task.is_some()
        || workflow_type.is_some()
        || workflow_id.is_some()
        || !workers.is_empty()
}

/// Whether one of these workers had the run. A process stands for its slots.
fn was_at(window: &RunWindow, run: &Run, workers: &HashSet<String>) -> bool {
    run.history.iter().any(|entry| {
        [&entry.runner_id, &entry.status_record.runner_id]
            .into_iter()
            .flatten()
            .any(|slot| {
                workers.contains(slot.as_str())
                    || window
                        .worker_of_slot(slot.as_str())
                        .is_some_and(|worker| workers.contains(&worker.id))
            })
    })
}

/// Write "in use of limit" beside the reasons that have a limit.
async fn read_limits(
    app: &AppInstance,
    rows: &mut [StripRow],
    window: &RunWindow,
    live: bool,
    filtered: bool,
) {
    let mut stored: HashMap<String, Vec<RateLimitView>> = HashMap::new();
    // The store knows only the starts of this moment.
    if let Some(store) = app.orchestrator.rate_limits().filter(|_| live) {
        let tasks: HashSet<String> = rows
            .iter()
            .filter_map(|row| match &row.source {
                Some((task, WaitReason::RateLimit(_))) => Some(task.clone()),
                _ => None,
            })
            .collect();
        for task in tasks {
            let Ok(task_id) = task.parse::<TaskId>() else {
                continue;
            };
            let query = RateLimitQuery {
                task_id: Some(task_id),
                limit: MAX_RATE_PAGE,
                offset: 0,
            };
            if let Ok(page) = store.list_rate_limits(&query).await {
                stored.insert(task, page.rate_limits);
            }
        }
    }
    for row in rows {
        let Some((task, reason)) = &row.source else {
            continue;
        };
        let config = app.task_config(task);
        row.limit = match reason {
            WaitReason::RateLimit(key) => stored
                .get(task)
                .and_then(|views| starts_of(views, key.as_deref()))
                .or_else(|| Some(format!("of {}", config?.rate_limit?)))
                .unwrap_or_default(),
            WaitReason::Place => config
                .filter(|config| {
                    // With key arguments every key has places of its own.
                    config.concurrency_control == ConcurrencyControlType::Task
                        && config.key_arguments.is_empty()
                })
                .map(|config| {
                    let places = config.running_concurrency.unwrap_or(1);
                    if filtered {
                        return format!("of {places}");
                    }
                    let taken = window
                        .runs
                        .iter()
                        .filter(|run| run.state == RunState::Running && run.task_id() == task)
                        .count();
                    format!("{taken} of {places}")
                })
                .unwrap_or_default(),
            _ => String::new(),
        };
    }
}

/// `3 of 10/m`: the starts of the current period of one key, and its limit.
fn starts_of(views: &[RateLimitView], key: Option<&str>) -> Option<String> {
    let view = views.iter().find(|view| {
        let words = view.task_id.parse::<TaskId>().ok().and_then(|task_id| {
            RateKey::new(task_id, view.partition_key.clone()).words(&view.label)
        });
        words.as_deref().unwrap_or_default() == key.unwrap_or_default()
    })?;
    Some(format!("{} of {}", view.used, view.limit))
}

/// "Task occupancy", with the same axis as the timeline above it.
fn histogram(app: &AppInstance, window: &RunWindow, query: &TimelineQuery) -> HistogramPanel {
    let entries: Vec<HistogramEntry> = window
        .runs
        .iter()
        .flat_map(|run| run.history.iter().map(move |entry| (run, entry)))
        .map(|(run, entry)| {
            let mut entry = HistogramEntry::from_history(entry, run.task_id());
            entry.runner_language = entry
                .runner_id
                .as_deref()
                .and_then(|slot| window.worker_of_slot(slot))
                .map(|worker| worker.language.clone())
                .filter(|language| !language.is_empty());
            entry
        })
        .collect();
    let data = build_histogram(
        &entries,
        window.range.start,
        window.range.end,
        parse_categories(query.histogram_status.as_deref()),
        None,
    );
    let params: Vec<(String, String)> = query
        .pairs()
        .into_iter()
        .filter(|(key, _)| matches!(*key, "task_id" | "workflow_type" | "workflow_id"))
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
    HistogramPanel::from_data_with_options(
        &data,
        &params,
        "/invocations",
        false,
        HistogramPanelOptions {
            width: Some(HISTOGRAM_WIDTH),
            plot_left: Some(0.0),
            plot_right: Some(HISTOGRAM_WIDTH),
            known_tasks: app.task_ids.iter().map(ToString::to_string).collect(),
            ..HistogramPanelOptions::default()
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_of_ids_accepts_commas_and_blanks() {
        assert_eq!(
            ids(Some("first, second\nfirst\tthird".to_owned()).as_ref()),
            ["first", "second", "third"]
        );
        assert!(ids(Some("  , \n\t".to_owned()).as_ref()).is_empty());
        assert!(ids(None).is_empty());
    }

    #[test]
    fn a_filter_word_takes_away_only_itself() {
        let query = TimelineQuery {
            task_id: Some("rust::shop.send".to_owned()),
            inv_ids: Some("a,b".to_owned()),
            limit: Some("".to_owned()),
            range: RangeParams {
                time_range: Some("1h".to_owned()),
                ..RangeParams::default()
            },
            ..TimelineQuery::default()
        };
        let words = query.words();
        assert_eq!(words.len(), 2);
        assert_eq!(
            (words[1].label.as_str(), words[1].value.as_str()),
            ("Runs", "2")
        );
        assert_eq!(
            words[0].remove_url,
            "/invocations/timeline?inv_ids=a%2Cb&time_range=1h"
        );
        assert_eq!(TimelineQuery::default().without("task_id"), PATH);
    }

    #[test]
    fn an_empty_range_offers_longer_ones() {
        let now = Utc::now();
        let of = |preset: &str| {
            let params = RangeParams {
                time_range: Some(preset.to_owned()),
                ..RangeParams::default()
            };
            let range = TimeRange::parse(&params, now);
            longer_ranges(&range)
                .map(|(value, _)| value)
                .collect::<Vec<_>>()
        };
        assert_eq!(of("15m"), ["1h", "12h", "3d"]);
        assert!(of("1w").is_empty());
    }
}
