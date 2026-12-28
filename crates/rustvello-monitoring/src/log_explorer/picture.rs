//! The small timeline of the runs that the lines name, and the histogram under it.
//!
//! The drawing has only shapes and grows with the page. Its words (times, workers,
//! statuses) are HTML over it, so they keep the size of the page.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;

use chrono::{DateTime, Duration, Utc};
use futures_util::{stream, StreamExt};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use super::parser::ParsedLogLine;
use super::resolve::{Known, KnownRun, Lookup};
use crate::histogram::{
    build_histogram, HistogramCategory, HistogramEntry, HistogramPanel, HistogramPanelOptions,
};
use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::runs::words;
use crate::svg::data::TimelineData;
use crate::svg::runner_info::RunnerInfo;
use crate::svg::{render_elements, render_lanes, TimelineConfig, TimelineDataBuilder};
use crate::AppInstance;

/// Most workers whose names are read for the rows.
const MAX_ROWS: usize = 200;
/// A parent may make the picture this many times wider, not more: a workflow of three
/// days would leave no width for runs of a second.
const MOST_WIDER: i32 = 20;
/// The drawing in its own units: about pixels on a small screen.
const WIDTH: f64 = 1100.0;
/// The names of the workers stand here.
const LABELS: f64 = 300.0;
const RIGHT_GAP: f64 = 24.0;

/// The name of a worker beside its rows. Places are percent of the drawing.
pub struct Label {
    pub id: String,
    pub short: String,
    pub url: Option<String>,
    pub language: String,
    pub class: String,
    /// How many rows it needs, because its runs overlap; empty for one.
    pub rows: String,
    pub host: String,
    pub title: String,
    /// A worker under its runner.
    pub inner: bool,
    pub top: String,
    pub height: String,
}

/// A time over the drawing, with its place in percent.
pub struct Time {
    pub left: String,
    pub label: String,
}

pub struct Picture {
    pub svg: String,
    pub labels: Vec<Label>,
    pub times: Vec<Time>,
    /// Word and CSS class of the statuses that the drawing has.
    pub legend: Vec<(&'static str, &'static str)>,
    /// The same runs and time on the timeline page.
    pub timeline_url: String,
    pub fact: String,
    pub histogram: HistogramPanel,
}

/// `None` when no line names a run with a stored history.
pub async fn draw(
    app: &AppInstance,
    known: &Known,
    lines: &[ParsedLogLine],
    categories: BTreeSet<HistogramCategory>,
) -> Option<Picture> {
    let mut named: Vec<&KnownRun> = known.runs.values().filter_map(Lookup::found).collect();
    named.sort_by(|a, b| a.id.cmp(&b.id));
    let last_line = lines.iter().filter_map(ParsedLogLine::time).max();
    let of_named = lives(&named, last_line)?;
    let (start, end) = with_parents(of_named, &known.parents);

    let inside = |run: &&KnownRun| {
        let mut times = run
            .history
            .iter()
            .map(|entry| entry.status_record.timestamp);
        times.any(|time| time >= start && time <= end)
    };
    let parents: Vec<&KnownRun> = known.parents.iter().filter(inside).collect();
    let fact = match (parents.len(), known.parents.len() - parents.len()) {
        (0, 0) => String::new(),
        (shown, 0) => format!("with {}", words::count(shown, "parent", "parents")),
        (0, far) => format!(
            "{} outside this time",
            words::count(far, "parent", "parents")
        ),
        (shown, far) => format!(
            "with {}, {far} more outside this time",
            words::count(shown, "parent", "parents")
        ),
    };

    let window = TimeWindow::fit_default(start, end);
    let runs: Vec<&KnownRun> = named.into_iter().chain(parents).collect();
    let ids: Vec<String> = runs.iter().map(|run| run.id.clone()).collect();
    let contexts = load_contexts(app, known, &runs).await;
    let entries: Vec<HistogramEntry> = runs
        .iter()
        .flat_map(|run| {
            let task = run.task.to_string();
            let contexts = &contexts;
            run.history.iter().map(move |entry| {
                HistogramEntry::from_history_with_runner_contexts(entry, &task, contexts)
            })
        })
        .collect();

    let config = TimelineConfig {
        width: WIDTH,
        left_margin: LABELS,
        right_margin: RIGHT_GAP,
        top_margin: 2.0,
        bottom_margin: 0.0,
        ..TimelineConfig::default()
    };
    let options = HistogramPanelOptions {
        width: Some(config.width),
        plot_left: Some(config.left_margin),
        plot_right: Some(config.left_margin + config.drawable_width()),
        known_tasks: app.task_ids.iter().map(ToString::to_string).collect(),
        ..HistogramPanelOptions::default()
    };
    let data = build_histogram(&entries, window.start, window.end, categories, None);
    let histogram = HistogramPanel::from_data_with_options(
        &data,
        &[("inv_ids".to_owned(), ids.join(","))],
        "/invocations/timeline",
        true,
        options,
    )
    .with_form_id("log-form");

    let mut builder = TimelineDataBuilder::new(config);
    builder.set_time_bounds(window.start, window.end);
    for run in runs {
        builder.add_history_batch_for_task(run.history.clone(), &run.task.to_string());
    }
    builder.set_runner_contexts(contexts);
    let scope = MonitoringScope {
        invocation_ids: ids,
        ..MonitoringScope::default()
    };
    let mut data = builder.build();
    let legend = colour(&mut data);
    let times = times(window.start, window.end);
    Some(Picture {
        svg: shapes(&data, &times),
        labels: labels(&data),
        times: times
            .into_iter()
            .map(|(x, label)| Time {
                left: share(x, WIDTH),
                label,
            })
            .collect(),
        legend,
        timeline_url: MonitoringLink::new(MonitoringDestination::Timeline)
            .with_scope(scope.with_time(window))
            .href(),
        fact,
        histogram,
    })
}

/// `part` of `whole` in percent, for a style.
fn share(part: f64, whole: f64) -> String {
    format!("{:.3}", part / whole.max(1.0) * 100.0)
}

/// Gives the marks the colours of the page and says which statuses there are.
fn colour(data: &mut TimelineData) -> Vec<(&'static str, &'static str)> {
    let mut seen: Vec<InvocationStatus> = Vec::new();
    let mut colour_of = |status: InvocationStatus| {
        if !seen.contains(&status) {
            seen.push(status);
        }
        let class = words::status_class(status);
        format!("var(--{})", class.strip_prefix("s-").unwrap_or(class))
    };
    for group in &mut data.groups {
        for lane in group.control_plane.iter_mut().chain(&mut group.lanes) {
            for segment in &mut lane.segments {
                segment.color = colour_of(segment.status);
            }
            for point in &mut lane.points {
                point.color = colour_of(point.status);
            }
        }
    }
    ALL_STATUSES
        .iter()
        .filter(|status| seen.contains(status))
        .map(|status| (words::status(*status), words::status_class(*status)))
        .collect()
}

/// Round times inside the window with their places in the drawing: the same as in the
/// histogram under it.
fn times(start: DateTime<Utc>, end: DateTime<Utc>) -> Vec<(f64, String)> {
    let span = end - start;
    let mut at: Vec<(DateTime<Utc>, String)> = words::ticks(start, end, 8)
        .into_iter()
        .map(|at| (at, words::tick_label(at, span)))
        .collect();
    if at.len() < 3 {
        // Too short for whole seconds.
        at = (1..=5)
            .map(|index| start + span * index / 6)
            .map(|at| (at, at.format("%H:%M:%S%.3f").to_string()))
            .collect();
    }
    let plot = WIDTH - LABELS - RIGHT_GAP;
    at.into_iter()
        .map(|(at, label)| {
            let x = LABELS + words::position(at, start, end) / 100.0 * plot;
            (x, label)
        })
        .collect()
}

/// The drawing: rows of workers, grid, bars and points, without any text.
fn shapes(data: &TimelineData, times: &[(f64, String)]) -> String {
    let (width, height) = (data.config.width, data.total_height);
    let mut svg = String::with_capacity(8192);
    let _ = write!(
        svg,
        concat!(
            r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {} {:.1}" role="img" aria-label="The statuses of the runs over time, a row per worker">"#,
            r#"<defs><pattern id="ongoing-stripes" patternUnits="userSpaceOnUse" width="8" height="8" patternTransform="rotate(45)">"#,
            r#"<line x1="0" y1="0" x2="0" y2="8" stroke="rgba(255,255,255,0.3)" stroke-width="4"/></pattern></defs>"#,
        ),
        width, height,
    );
    render_lanes::render_group_containers(&mut svg, &data.config, &data.groups);
    for (x, _) in times {
        let _ = write!(
            svg,
            r#"<line class="lx-grid" x1="{x:.1}" y1="0" x2="{x:.1}" y2="{height:.1}"/>"#
        );
    }
    render_elements::render_relation_paths(
        &mut svg,
        &data.config,
        &data.groups,
        &data.global_lines,
    );
    render_elements::render_segments(&mut svg, &data.config, &data.groups);
    render_elements::render_points(&mut svg, &data.config, &data.groups);
    svg.push_str("</svg>");
    svg
}

/// The names beside the rows: a runner, and under it its workers when it has several.
fn labels(data: &TimelineData) -> Vec<Label> {
    let row = data.config.lane_height;
    let whole = data.total_height;
    let mut labels = Vec::new();
    for group in &data.groups {
        let runner = &group.runner_info;
        let headed = group.has_children() || group.has_control_plane();
        let height = if headed { row } else { group.height };
        let rows = if headed || group.lanes.len() < 2 {
            String::new()
        } else {
            format!("{} at the same time", group.lanes.len())
        };
        labels.push(label(runner, None, rows, (group.y_start, height), whole));
        if !headed {
            continue;
        }
        for lane in &group.lanes {
            if let Some(worker) = &lane.worker_info {
                let place = (lane.y_offset, row);
                labels.push(label(worker, Some(runner), String::new(), place, whole));
            }
        }
    }
    labels
}

fn label(
    info: &RunnerInfo,
    parent: Option<&RunnerInfo>,
    rows: String,
    (top, height): (f64, f64),
    whole: f64,
) -> Label {
    let known = |text: &str| !matches!(text, "" | "unknown" | "external");
    // Statuses that no worker set, as the first one of a run.
    let stored = info.runner_id != "unassigned";
    let host = if known(&info.hostname) && parent.is_none_or(|p| p.hostname != info.hostname) {
        info.hostname.clone()
    } else {
        String::new()
    };
    let class = match (stored, info.runner_cls.as_str()) {
        (false, _) => "No worker",
        (true, "Unknown") => "Worker",
        (true, class) => class,
    };
    let title = if !stored {
        "Statuses that were set outside of a worker, as by the program that started the run"
            .to_owned()
    } else if known(&info.hostname) {
        format!(
            "{class} on {}, process {}: {}",
            info.hostname, info.pid, info.runner_id
        )
    } else {
        format!("{class}: {}", info.runner_id)
    };
    let language = Some(&info.runner_language)
        .filter(|language| parent.is_none() && known(language))
        .cloned()
        .unwrap_or_default();
    Label {
        id: info.runner_id.clone(),
        short: if stored {
            words::id(&info.runner_id)
        } else {
            String::new()
        },
        url: (stored && info.runner_cls != "Unknown")
            .then(|| super::refs::page_of("runner", &info.runner_id))
            .flatten(),
        language,
        class: class.to_owned(),
        rows,
        host,
        title,
        inner: parent.is_some(),
        top: share(top, whole),
        height: share(height, whole),
    }
}

/// First and last entry of a run.
fn life(run: &KnownRun) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
    let first = run.history.first()?.status_record.timestamp;
    let last = run.history.last()?.status_record.timestamp;
    Some((first, last))
}

/// The whole lives of the runs. One that has not ended goes on until the last line.
fn lives(
    runs: &[&KnownRun],
    last_line: Option<DateTime<Utc>>,
) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
    let start = runs.iter().filter_map(|run| life(run)).map(|life| life.0);
    let end = runs.iter().filter_map(|run| {
        let (_, last) = life(run)?;
        let open = !run.status.is_terminal();
        Some(
            last_line
                .filter(|_| open)
                .map_or(last, |line| line.max(last)),
        )
    });
    Some((start.min()?, end.max()?))
}

/// The time of the named runs, wider for each parent that does not make them too small.
fn with_parents(
    (mut start, mut end): (DateTime<Utc>, DateTime<Utc>),
    parents: &[KnownRun],
) -> (DateTime<Utc>, DateTime<Utc>) {
    let most = (end - start).max(Duration::milliseconds(500)) * MOST_WIDER;
    for (first, last) in parents.iter().filter_map(life) {
        let (wider_start, wider_end) = (start.min(first), end.max(last));
        if wider_end - wider_start <= most {
            (start, end) = (wider_start, wider_end);
        }
    }
    (start, end)
}

/// Class and host of the workers in the histories, for the labels of the rows.
async fn load_contexts(
    app: &AppInstance,
    known: &Known,
    runs: &[&KnownRun],
) -> HashMap<String, StoredRunnerContext> {
    let mut contexts = HashMap::new();
    let mut seen = HashSet::new();
    let mut unread = Vec::new();
    for entry in runs.iter().flat_map(|run| &run.history) {
        let ids = [&entry.runner_id, &entry.status_record.runner_id];
        for id in ids.into_iter().flatten() {
            if !seen.insert(id.as_str()) {
                continue;
            }
            if let Some(context) = known.runner(id.as_str()) {
                contexts.insert(id.to_string(), context.clone());
            } else if unread.len() < MAX_ROWS {
                unread.push(id.to_string());
            }
        }
    }
    let read: Vec<_> = stream::iter(unread.into_iter().map(|id| async move {
        let context = app.state_backend.get_runner_context(&id).await;
        (id, context)
    }))
    .buffer_unordered(16)
    .collect()
    .await;
    for (id, context) in read {
        if let Ok(Some(context)) = context {
            contexts.insert(id, context);
        }
    }
    contexts
}
