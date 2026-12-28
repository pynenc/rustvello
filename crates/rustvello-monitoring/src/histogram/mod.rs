//! "Task occupancy": how many runs of each task are in the chosen statuses at the
//! same time, and how many slots are busy.
//!
//! This file counts ([`build_histogram`]), `panel.rs` turns the counts into what
//! the template draws ([`HistogramPanel`]).

mod panel;
#[cfg(test)]
mod tests;

pub use panel::{HistogramPanel, HistogramPanelOptions, HistogramSelector};

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Duration, Utc};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatus;

const MAX_BUCKETS: i64 = 240;
const TARGET_BUCKETS: i64 = 220;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum HistogramCategory {
    Registered,
    Pending,
    Running,
}

impl HistogramCategory {
    pub const ALL: [Self; 3] = [Self::Registered, Self::Pending, Self::Running];

    const fn index(self) -> usize {
        match self {
            Self::Registered => 0,
            Self::Pending => 1,
            Self::Running => 2,
        }
    }

    pub const fn value(self) -> &'static str {
        match self {
            Self::Registered => "registered",
            Self::Pending => "pending",
            Self::Running => "running",
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Registered => "Registered",
            Self::Pending => "Pending",
            Self::Running => "Running",
        }
    }
}

pub fn parse_categories(value: Option<&str>) -> BTreeSet<HistogramCategory> {
    value.map_or_else(
        || {
            [HistogramCategory::Pending, HistogramCategory::Running]
                .into_iter()
                .collect()
        },
        |raw| {
            raw.split(',')
                .filter_map(|item| match item.trim().to_ascii_lowercase().as_str() {
                    "registered" => Some(HistogramCategory::Registered),
                    "pending" => Some(HistogramCategory::Pending),
                    "running" => Some(HistogramCategory::Running),
                    _ => None,
                })
                .collect()
        },
    )
}

pub fn serialize_categories(categories: &BTreeSet<HistogramCategory>) -> String {
    HistogramCategory::ALL
        .into_iter()
        .filter(|category| categories.contains(category))
        .map(HistogramCategory::value)
        .collect::<Vec<_>>()
        .join(",")
}

fn language_from_task_id(task_id: &str) -> &str {
    task_id
        .split_once("::")
        .map_or("unknown", |(language, _)| language)
}

fn runner_id_for_history(history: &InvocationHistory) -> Option<&str> {
    history
        .runner_id
        .as_ref()
        .or(history.status_record.runner_id.as_ref())
        .map(rustvello_proto::identifiers::RunnerId::as_str)
}

fn category_for_status(status: InvocationStatus) -> Option<HistogramCategory> {
    match status {
        InvocationStatus::Registered
        | InvocationStatus::Rerouted
        | InvocationStatus::ConcurrencyControlled => Some(HistogramCategory::Registered),
        InvocationStatus::Pending | InvocationStatus::PendingRecovery | InvocationStatus::Retry => {
            Some(HistogramCategory::Pending)
        }
        InvocationStatus::Running | InvocationStatus::RunningRecovery => {
            Some(HistogramCategory::Running)
        }
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub struct HistogramEntry {
    pub invocation_id: String,
    pub task_id: String,
    pub runner_id: Option<String>,
    pub runner_language: Option<String>,
    pub status: InvocationStatus,
    pub timestamp: DateTime<Utc>,
}

impl HistogramEntry {
    pub fn from_history(history: &InvocationHistory, task_id: &str) -> Self {
        Self::from_history_with_runner_contexts(history, task_id, &HashMap::new())
    }

    pub fn from_history_with_runner_contexts(
        history: &InvocationHistory,
        task_id: &str,
        runner_contexts: &HashMap<String, StoredRunnerContext>,
    ) -> Self {
        let runner_id = runner_id_for_history(history).map(str::to_owned);
        let runner_language = runner_id
            .as_ref()
            .and_then(|id| runner_contexts.get(id))
            .map(|context| context.runner_language.to_string());
        Self {
            invocation_id: history.invocation_id.to_string(),
            task_id: task_id.to_owned(),
            runner_id,
            runner_language,
            status: history.status_record.status,
            // Occupancy must use the same timestamp that the timeline lanes
            // render. The optional history timestamp is a persistence/query
            // timestamp and can differ from the status transition timestamp.
            timestamp: history.status_record.timestamp,
        }
    }
}

/// One column of the chart.
#[derive(Debug, Clone)]
pub struct HistogramBucket {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    /// Runs in each of [`HistogramCategory::ALL`]; a run may be in more than one.
    pub counts: [usize; 3],
    pub counts_by_task: BTreeMap<String, usize>,
    /// The slots that ran something, by the language of their worker.
    pub runner_ids_by_runtime: BTreeMap<String, Vec<String>>,
    pub invocation_ids: Vec<String>,
}

impl HistogramBucket {
    pub fn total_count(&self) -> usize {
        self.invocation_ids.len()
    }
}

#[derive(Debug, Clone)]
pub struct HistogramData {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub bucket_size: Duration,
    pub buckets: Vec<HistogramBucket>,
    pub selected: BTreeSet<HistogramCategory>,
    pub max_count: usize,
    pub empty_reason: Option<&'static str>,
}

impl HistogramData {
    pub fn peak_worker_count(&self) -> usize {
        self.buckets
            .iter()
            .flat_map(|bucket| bucket.runner_ids_by_runtime.values())
            .map(Vec::len)
            .max()
            .unwrap_or(0)
    }
}

pub fn bucket_size_for_window(duration: Duration) -> Duration {
    let milliseconds = duration.num_milliseconds().max(1);
    let seconds = (milliseconds + 999) / 1_000;
    let candidate = if milliseconds <= 5_000 {
        250
    } else if milliseconds <= 30_000 {
        500
    } else if milliseconds <= 60_000 {
        1_000
    } else if seconds <= 15 * 60 {
        5_000
    } else if seconds <= 60 * 60 {
        15_000
    } else if seconds <= 3 * 60 * 60 {
        60_000
    } else if seconds <= 12 * 60 * 60 {
        5 * 60_000
    } else if seconds <= 3 * 24 * 60 * 60 {
        30 * 60_000
    } else {
        60 * 60_000
    };
    let minimum_for_bucket_cap = (milliseconds + MAX_BUCKETS - 1) / MAX_BUCKETS;
    // Prefer temporal detail over wide bars. The display has room for roughly
    // 220 buckets; retain that resolution when the semantic default is coarser.
    let maximum_for_detail = (milliseconds / TARGET_BUCKETS).max(1);
    Duration::milliseconds(
        candidate
            .min(maximum_for_detail)
            .max(minimum_for_bucket_cap),
    )
}

/// The runs that were in one column, before they are counted.
#[derive(Clone, Default)]
struct Occupants<'a> {
    by_category: [BTreeSet<&'a str>; 3],
    by_task: BTreeMap<&'a str, BTreeSet<&'a str>>,
    runners: BTreeMap<&'a str, BTreeSet<&'a str>>,
}

impl Occupants<'_> {
    fn into_bucket(self, start: DateTime<Utc>, end: DateTime<Utc>) -> HistogramBucket {
        let all: BTreeSet<&str> = self.by_category.iter().flatten().copied().collect();
        HistogramBucket {
            start,
            end,
            counts: std::array::from_fn(|category| self.by_category[category].len()),
            counts_by_task: self
                .by_task
                .iter()
                .map(|(task, ids)| ((*task).to_owned(), ids.len()))
                .collect(),
            runner_ids_by_runtime: self
                .runners
                .iter()
                .map(|(runtime, ids)| {
                    let ids = ids.iter().map(|id| (*id).to_owned()).collect();
                    ((*runtime).to_owned(), ids)
                })
                .collect(),
            invocation_ids: all.into_iter().map(str::to_owned).collect(),
        }
    }
}

pub fn build_histogram(
    entries: &[HistogramEntry],
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    selected: BTreeSet<HistogramCategory>,
    explicit_bucket_size: Option<Duration>,
) -> HistogramData {
    let bucket_size = explicit_bucket_size.unwrap_or_else(|| bucket_size_for_window(end - start));
    let empty = |reason| HistogramData {
        start,
        end,
        bucket_size,
        buckets: Vec::new(),
        selected: selected.clone(),
        max_count: 0,
        empty_reason: Some(reason),
    };
    if end <= start {
        return empty("Invalid time range.");
    }
    if selected.is_empty() {
        return empty("Select at least one status.");
    }
    if entries.is_empty() {
        return empty("No runs in this time.");
    }

    let size_ms = bucket_size.num_milliseconds();
    assert!(size_ms > 0, "bucket size must be positive");
    let duration_ms = (end - start).num_milliseconds();
    // A sub-millisecond range still needs one drawable bucket.
    let bucket_count = ((duration_ms + size_ms - 1) / size_ms).max(1);
    let mut occupants = vec![Occupants::default(); bucket_count as usize];

    let mut histories: HashMap<&str, Vec<&HistogramEntry>> = HashMap::new();
    for entry in entries {
        histories
            .entry(entry.invocation_id.as_str())
            .or_default()
            .push(entry);
    }
    for (invocation_id, mut history) in histories {
        history.sort_by_key(|entry| entry.timestamp);
        let task_id = history
            .iter()
            .copied()
            .find(|entry| !entry.task_id.is_empty())
            .map_or("unknown", |entry| entry.task_id.as_str());
        for (index, entry) in history.iter().copied().enumerate() {
            let Some(category) = category_for_status(entry.status) else {
                continue;
            };
            if !selected.contains(&category) || entry.status.is_terminal() {
                continue;
            }
            let next = history.get(index + 1).map_or(end, |next| next.timestamp);
            if entry.timestamp < start && next <= start {
                continue;
            }
            let interval_start = entry.timestamp.max(start);
            let interval_end = next.min(end);
            // Keep instantaneous transitions visible: a status shorter than a bucket
            // counts in the bucket where it began.
            let is_point_status =
                interval_end <= interval_start || interval_end - interval_start < bucket_size;
            if is_point_status && interval_start >= end {
                continue;
            }
            let first = ((interval_start - start).num_milliseconds() / size_ms).max(0);
            let last = if is_point_status {
                first
            } else {
                ((interval_end - start).num_milliseconds() + size_ms - 1) / size_ms - 1
            };
            for bucket_index in first..=last.min(bucket_count - 1) {
                let bucket_start = start + bucket_size * bucket_index as i32;
                let bucket_end = (bucket_start + bucket_size).min(end);
                let overlaps = if is_point_status {
                    interval_start >= bucket_start && interval_start < bucket_end
                } else {
                    interval_start < bucket_end && interval_end > bucket_start
                };
                if !overlaps {
                    continue;
                }
                let bucket = &mut occupants[bucket_index as usize];
                bucket.by_category[category.index()].insert(invocation_id);
                bucket
                    .by_task
                    .entry(task_id)
                    .or_default()
                    .insert(invocation_id);
                if category != HistogramCategory::Running {
                    continue;
                }
                if let Some(runner_id) = entry.runner_id.as_deref() {
                    let runtime = entry
                        .runner_language
                        .as_deref()
                        .unwrap_or_else(|| language_from_task_id(task_id));
                    bucket.runners.entry(runtime).or_default().insert(runner_id);
                }
            }
        }
    }

    let buckets: Vec<HistogramBucket> = occupants
        .into_iter()
        .enumerate()
        .map(|(index, occupants)| {
            let bucket_start = start + bucket_size * index as i32;
            occupants.into_bucket(bucket_start, (bucket_start + bucket_size).min(end))
        })
        .collect();
    let max_count = buckets
        .iter()
        .map(HistogramBucket::total_count)
        .max()
        .unwrap_or_default();
    HistogramData {
        start,
        end,
        bucket_size,
        buckets,
        selected,
        max_count,
        empty_reason: (max_count == 0).then_some("No run had one of these statuses in this time."),
    }
}
