//! The small timeline of the runs that the lines name, and the histogram under it.

use std::collections::{BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use futures_util::{stream, StreamExt};
use rustvello_core::state_backend::StoredRunnerContext;

use super::parser::ParsedLogLine;
use super::resolve::{Known, KnownRun, Lookup};
use crate::histogram::{
    build_histogram, HistogramCategory, HistogramEntry, HistogramPanel, HistogramPanelOptions,
};
use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::runs::words;
use crate::svg::{TimelineConfig, TimelineDataBuilder, TimelineSvgRenderer};
use crate::AppInstance;

/// Most workers whose names are read for the rows.
const MAX_ROWS: usize = 200;
/// A parent may make the picture this many times wider, not more: a workflow of three
/// days would leave no width for runs of a second.
const MOST_WIDER: i32 = 20;

pub struct Picture {
    pub svg: String,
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

    let config = TimelineConfig::default();
    let options = HistogramPanelOptions {
        plot_left: Some(config.left_margin),
        plot_right: Some(config.left_margin + config.drawable_width()),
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
    Some(Picture {
        svg: TimelineSvgRenderer::render(&builder.build()),
        timeline_url: MonitoringLink::new(MonitoringDestination::Timeline)
            .with_scope(scope.with_time(window))
            .href(),
        fact,
        histogram,
    })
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
