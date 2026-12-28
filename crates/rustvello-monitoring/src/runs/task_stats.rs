//! What each task did in a time range, and its options in short words.

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use rustvello_proto::config::{AppConfig, OnConcurrencyLimit, TaskConfig, DEFAULT_QUEUE};
use rustvello_proto::rate::RateLimitBy;
use rustvello_proto::status::ConcurrencyControlType;

use super::table::percent;
use super::why::planned;
use super::words;
use super::{Activity, Outcome, Run, RunState, RunWindow};

const NOTHING: &str = "–";

// ---------------------------------------------------------------------------
// Numbers
// ---------------------------------------------------------------------------

/// Counts and durations of the runs of one task in a window.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskStats {
    pub runs: usize,
    pub failed: usize,
    pub waiting: usize,
    pub running: usize,
    pub done: usize,
    /// Cancelled, or refused by the concurrency limit.
    pub stopped: usize,
    /// Seconds of each attempt that ended in the range by itself, sorted. An attempt
    /// that still runs or that lost its worker says nothing about the task.
    pub attempts: Vec<f64>,
    /// Seconds of waiting before each start in the range, sorted: queue, limit,
    /// place, sleep and pauses.
    pub waits: Vec<f64>,
    pub last_start: Option<DateTime<Utc>>,
}

impl TaskStats {
    fn add(&mut self, run: &Run, from: DateTime<Utc>) {
        self.runs += 1;
        match run.state {
            RunState::Failed => self.failed += 1,
            RunState::Waiting(_) => self.waiting += 1,
            RunState::Running => self.running += 1,
            RunState::Done => self.done += 1,
            RunState::Cancelled | RunState::Refused => self.stopped += 1,
        }
        let mut waited = 0.0;
        for segment in &run.segments {
            match segment.activity {
                Activity::Waits(_) | Activity::Taken => waited += segment.seconds(),
                Activity::Silent => {}
                Activity::Runs(outcome) => {
                    if segment.start >= from {
                        self.waits.push(waited);
                        self.last_start = self.last_start.max(Some(segment.start));
                    }
                    waited = 0.0;
                    let ended = !matches!(
                        outcome,
                        Outcome::StillRuns | Outcome::CutOff | Outcome::Cancelled
                    );
                    if ended && segment.end >= from {
                        self.attempts.push(segment.seconds());
                    }
                }
            }
        }
    }

    pub fn p50(&self) -> Option<f64> {
        words::quantile(&self.attempts, 0.5)
    }

    pub fn p95(&self) -> Option<f64> {
        words::quantile(&self.attempts, 0.95)
    }

    pub fn longest(&self) -> Option<f64> {
        self.attempts.last().copied()
    }

    pub fn wait_p95(&self) -> Option<f64> {
        words::quantile(&self.waits, 0.95)
    }
}

/// The numbers of every task with runs in the window, by task id.
pub fn by_task(window: &RunWindow) -> BTreeMap<String, TaskStats> {
    let from = window.counted_from();
    let mut tasks: BTreeMap<String, TaskStats> = BTreeMap::new();
    for run in &window.runs {
        tasks
            .entry(run.task_id().to_owned())
            .or_default()
            .add(run, from);
    }
    for stats in tasks.values_mut() {
        stats.attempts.sort_by(f64::total_cmp);
        stats.waits.sort_by(f64::total_cmp);
    }
    tasks
}

/// A duration, or a dash when there is none.
pub fn duration_or_nothing(seconds: Option<f64>) -> String {
    seconds.map_or_else(|| NOTHING.to_owned(), words::duration)
}

// ---------------------------------------------------------------------------
// The shared axis of the durations
// ---------------------------------------------------------------------------

/// Seconds that have a round name.
const ROUND: &[f64] = &[
    0.001, 0.01, 0.1, 1.0, 10.0, 60.0, 600.0, 3_600.0, 36_000.0, 86_400.0, 864_000.0,
];
/// The same with steps between them, for tasks that all take about as long.
const FINE: &[f64] = &[
    0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 30.0, 60.0,
    120.0, 300.0, 600.0, 1_200.0, 1_800.0, 3_600.0, 7_200.0, 18_000.0, 36_000.0, 86_400.0,
];

/// A logarithmic axis: 10 ms and 10 min fit on one line.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Axis {
    low: f64,
    high: f64,
}

impl Axis {
    /// From the shortest median to the longest attempt. `None` without attempts.
    pub fn new<'a>(tasks: impl Iterator<Item = &'a TaskStats>) -> Option<Self> {
        let mut found: Option<Self> = None;
        for stats in tasks {
            let (Some(low), Some(high)) = (stats.p50(), stats.longest()) else {
                continue;
            };
            found = Some(found.map_or(Self { low, high }, |axis| Self {
                low: axis.low.min(low),
                high: axis.high.max(high),
            }));
        }
        found.map(|axis| {
            let low = (axis.low / 1.5).max(0.0005);
            Self {
                low,
                high: (axis.high * 1.3).max(low * 2.0),
            }
        })
    }

    /// Percent from the left.
    pub fn place(&self, seconds: f64) -> f64 {
        let share = (seconds.max(self.low) / self.low).ln() / (self.high / self.low).ln();
        (share * 100.0).clamp(0.0, 100.0)
    }

    /// Place and word of the labels.
    pub fn ticks(&self) -> Vec<(String, String)> {
        let inside = |values: &[f64]| -> Vec<f64> {
            // A label at the very edge would be cut.
            let fits = |value: &f64| (4.0..=96.0).contains(&self.place(*value));
            let in_range = |value: &f64| *value > self.low && *value < self.high;
            values
                .iter()
                .copied()
                .filter(|value| in_range(value) && fits(value))
                .collect()
        };
        let mut values = inside(ROUND);
        if values.len() < 2 {
            values = inside(FINE);
        }
        values
            .into_iter()
            .map(|value| (percent(self.place(value)), planned(value)))
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Options
// ---------------------------------------------------------------------------

/// `customer` for `customer_id`, as the names of rate limit keys.
fn key_names(options: &TaskConfig) -> Option<String> {
    let names: Vec<&str> = options
        .key_arguments
        .iter()
        .map(|name| {
            name.strip_suffix("_id")
                .filter(|short| !short.is_empty())
                .unwrap_or(name)
        })
        .collect();
    (!names.is_empty()).then(|| names.join(" and "))
}

/// `60/m per customer`; `None` without a limit.
fn rate_words(options: &TaskConfig) -> Option<String> {
    let limit = options.rate_limit?;
    let keys = (options.rate_limit_by == RateLimitBy::Keys)
        .then(|| key_names(options))
        .flatten();
    Some(keys.map_or_else(|| limit.to_string(), |keys| format!("{limit} per {keys}")))
}

/// `2 at once`; `None` without a limit.
fn at_once_words(options: &TaskConfig) -> Option<String> {
    let most = options.running_concurrency.unwrap_or(1);
    match options.concurrency_control {
        ConcurrencyControlType::Unlimited => None,
        ConcurrencyControlType::Task => Some(format!("{most} at once")),
        ConcurrencyControlType::Argument => Some(format!(
            "{most} at once per {}",
            key_names(options).unwrap_or_else(|| "same arguments".to_owned())
        )),
        _ => Some(format!("{most} at once per same arguments")),
    }
}

/// The options that are not the usual ones, in one short line.
pub fn option_words(options: &TaskConfig) -> String {
    let mut words = Vec::new();
    if options.is_workflow_task {
        words.push("workflow".to_owned());
    }
    if options.queue != DEFAULT_QUEUE {
        words.push(format!("queue {}", options.queue));
    }
    if options.max_retries > 0 {
        words.push(super::words::count(
            options.max_retries as usize,
            "retry",
            "retries",
        ));
    }
    words.extend(at_once_words(options));
    words.extend(rate_words(options));
    if let Some(limit) = options.timeout() {
        words.push(format!("time limit {}", planned(limit.as_secs_f64())));
    }
    if words.is_empty() {
        NOTHING.to_owned()
    } else {
        words.join(", ")
    }
}

/// The options with their names, also the usual ones.
pub fn option_list(options: &TaskConfig, app: &AppConfig) -> Vec<(&'static str, String)> {
    let retries = if options.max_retries == 0 {
        "0".to_owned()
    } else if options.retry_delay_ms == 0 {
        format!("{}, without a pause", options.max_retries)
    } else {
        let first = std::time::Duration::from_millis(options.retry_delay_ms);
        format!(
            "{}, the first after about {}",
            options.max_retries,
            planned(first.as_secs_f64())
        )
    };
    let recoveries = options
        .max_recoveries
        .unwrap_or(app.max_invocation_recoveries);
    let none = || "no limit".to_owned();
    let at_once = at_once_words(options).map(|words| {
        if options.on_concurrency_limit == OnConcurrencyLimit::Wait {
            format!("{words}, others wait")
        } else {
            format!("{words}, others are refused")
        }
    });
    vec![
        ("Queue", options.queue.clone()),
        ("Retries", retries),
        ("Recoveries", format!("at most {recoveries}")),
        (
            "Time limit",
            options
                .timeout()
                .map_or_else(none, |limit| planned(limit.as_secs_f64())),
        ),
        ("At once", at_once.unwrap_or_else(none)),
        ("Rate limit", rate_words(options).unwrap_or_else(none)),
    ]
}

// ---------------------------------------------------------------------------
// The table
// ---------------------------------------------------------------------------

/// One line of the list of tasks. Places and widths are percent.
#[derive(Debug, Clone)]
pub struct TaskRow {
    pub task_id: String,
    pub name: String,
    pub language: String,
    /// `None` when the monitor does not have the options.
    pub options: Option<String>,
    pub stats: TaskStats,
    /// The bar of states: class, place and width. It is as long as the task had runs,
    /// beside the task with the most.
    pub states: Vec<(&'static str, String, String)>,
    pub states_title: String,
    /// Place and width of p50 to p95, and the place of the longest.
    pub span: Option<(String, String, String)>,
    pub p50: String,
    pub p95: String,
    pub longest: String,
    pub wait_p95: String,
    pub last: String,
}

/// The language in front of `python::shop.pay`.
fn language(task_id: &str) -> &str {
    task_id
        .split_once("::")
        .map_or("", |(language, _)| language)
}

/// One row per task that is registered or had runs: failures first, then by runs.
/// Also the axis of the durations.
pub fn rows<'a>(
    registered: impl Iterator<Item = (String, Option<&'a TaskConfig>)>,
    window: &RunWindow,
) -> (Vec<TaskRow>, Option<Axis>) {
    let mut stats = by_task(window);
    let axis = Axis::new(stats.values());
    let mut options: HashMap<String, Option<&TaskConfig>> = HashMap::new();
    for (task, config) in registered {
        stats.entry(task.clone()).or_default();
        options.insert(task, config);
    }
    let most = stats.values().map(|task| task.runs).max().unwrap_or(0);
    let mut same_name: HashMap<String, usize> = HashMap::new();
    for task in stats.keys() {
        *same_name.entry(words::task(task).to_owned()).or_default() += 1;
    }
    let mut rows: Vec<TaskRow> = stats
        .into_iter()
        .map(|(task_id, stats)| {
            let short = words::task(&task_id);
            // Two tasks must not look like one.
            let name = if same_name.get(short).copied().unwrap_or(0) > 1 {
                task_id.clone()
            } else {
                short.to_owned()
            };
            let (states, states_title) = states(&stats, most);
            TaskRow {
                name,
                language: language(&task_id).to_owned(),
                options: options.get(&task_id).copied().flatten().map(option_words),
                states,
                states_title,
                span: span(&stats, axis),
                p50: duration_or_nothing(stats.p50()),
                p95: duration_or_nothing(stats.p95()),
                longest: duration_or_nothing(stats.longest()),
                wait_p95: duration_or_nothing(stats.wait_p95()),
                last: stats
                    .last_start
                    .map_or_else(|| NOTHING.to_owned(), |at| words::clock(at, window.as_of())),
                task_id,
                stats,
            }
        })
        .collect();
    rows.sort_by(|a, b| {
        (b.stats.failed, b.stats.runs)
            .cmp(&(a.stats.failed, a.stats.runs))
            .then_with(|| a.task_id.cmp(&b.task_id))
    });
    (rows, axis)
}

/// The bar of states, and its words.
fn states(stats: &TaskStats, most: usize) -> (Vec<(&'static str, String, String)>, String) {
    let parts = [
        ("b-fail", stats.failed, "failed"),
        ("b-wait-now", stats.waiting, "waiting"),
        ("b-run", stats.running, "running"),
        ("b-done", stats.done, "done"),
        ("b-off", stats.stopped, "cancelled or refused"),
    ];
    let mut left = 0.0;
    let mut bars = Vec::new();
    let mut title = Vec::new();
    for (class, count, word) in parts {
        if count == 0 {
            continue;
        }
        // Five failures of 10,000 runs must still be seen.
        let width = (count as f64 * 100.0 / most.max(1) as f64).max(2.0);
        bars.push((class, percent(left), percent(width)));
        title.push(format!("{count} {word}"));
        left += width;
    }
    (bars, title.join(", "))
}

fn span(stats: &TaskStats, axis: Option<Axis>) -> Option<(String, String, String)> {
    let axis = axis?;
    let (from, to) = (axis.place(stats.p50()?), axis.place(stats.p95()?));
    Some((
        percent(from),
        percent(to - from),
        percent(axis.place(stats.longest()?)),
    ))
}

#[cfg(test)]
mod tests {
    use rustvello_core::history_note::HistoryNote;
    use rustvello_proto::status::InvocationStatus as S;

    use super::super::table::tests::{at, run, window};
    use super::*;

    fn done(id: &str, task: &str, start: i64, ms: i64) -> Run {
        run(
            id,
            task,
            &[
                (S::Registered, 0, None),
                (S::Running, start, None),
                (S::Success, start + ms, None),
            ],
        )
    }

    #[test]
    fn a_wait_counts_everything_before_a_start_and_an_attempt_only_its_body() {
        let retried = run(
            "a",
            "pay",
            &[
                (S::Registered, 0, None),
                (S::Running, 1_000, None),
                (
                    S::Retry,
                    3_000,
                    Some(HistoryNote::NextAttempt {
                        at: Some(at(8_000)),
                        error: None,
                    }),
                ),
                (S::Running, 10_000, None),
                (S::Failed, 14_000, None),
            ],
        );
        let running = run(
            "b",
            "pay",
            &[(S::Registered, 0, None), (S::Running, 500, None)],
        );
        let stats = by_task(&window(vec![retried, running]));
        let pay = &stats["python::shop.pay"];
        assert_eq!((pay.runs, pay.failed, pay.running), (2, 1, 1));
        assert_eq!(pay.attempts, [2.0, 4.0]);
        assert_eq!(pay.waits, [0.5, 1.0, 7.0]);
        assert_eq!(pay.last_start, Some(at(10_000)));
        assert_eq!((pay.p50(), pay.longest()), (Some(2.0), Some(4.0)));
    }

    #[test]
    fn failures_come_first_and_tasks_without_runs_last() {
        let failed = run(
            "f",
            "rare",
            &[(S::Registered, 0, None), (S::Failed, 10, None)],
        );
        let window = window(vec![
            done("1", "often", 100, 100),
            done("2", "often", 100, 200),
            done("3", "slow", 100, 20_000),
            failed,
        ]);
        let options = TaskConfig::default();
        let registered = [
            ("python::shop.idle".to_owned(), None),
            ("python::shop.often".to_owned(), Some(&options)),
        ];
        let (rows, axis) = rows(registered.into_iter(), &window);
        let names: Vec<&str> = rows.iter().map(|row| row.name.as_str()).collect();
        assert_eq!(names, ["rare", "often", "slow", "idle"]);
        assert_eq!(rows[1].options.as_deref(), Some("–"));
        assert_eq!(rows[3].options, None);
        assert_eq!((rows[3].stats.runs, rows[3].p50.as_str()), (0, "–"));
        assert_eq!(rows[1].states_title, "2 done");
        assert_eq!(
            rows[1].states,
            [("b-done", "0.00".to_owned(), "100.00".to_owned())]
        );
        assert!(rows[0].span.is_none() && rows[2].span.is_some());

        let axis = axis.unwrap();
        let ticks: Vec<String> = axis.ticks().into_iter().map(|(_, word)| word).collect();
        assert_eq!(ticks, ["100 ms", "1 s", "10 s"]);
        assert!(axis.place(0.1) < axis.place(1.0) && axis.place(1e9) <= 100.0);
    }

    #[test]
    fn two_tasks_with_one_name_show_their_whole_ids() {
        let window = window(vec![done("1", "sync", 1, 1)]);
        let (rows, _) = rows([("rust::mail.sync".to_owned(), None)].into_iter(), &window);
        let names: Vec<&str> = rows.iter().map(|row| row.name.as_str()).collect();
        assert_eq!(names, ["python::shop.sync", "rust::mail.sync"]);
        assert_eq!(rows[1].language, "rust");
    }

    #[test]
    fn an_axis_of_equal_tasks_has_finer_labels() {
        let stats = TaskStats {
            attempts: vec![0.3, 0.4, 0.5],
            ..TaskStats::default()
        };
        let axis = Axis::new([stats].iter()).unwrap();
        let ticks: Vec<String> = axis.ticks().into_iter().map(|(_, word)| word).collect();
        assert_eq!(ticks, ["500 ms"]);
        assert_eq!(Axis::new([TaskStats::default()].iter()), None);
    }

    #[test]
    fn options_are_short_words() {
        let mut options = TaskConfig::default();
        assert_eq!(option_words(&options), "–");
        options.queue = "mail".to_owned();
        options.max_retries = 3;
        options.rate_limit = "120/m".parse().ok();
        options.timeout_ms = Some(30_000);
        assert_eq!(
            option_words(&options),
            "queue mail, 3 retries, 120/m, time limit 30 s"
        );
        let mut options = TaskConfig::default();
        options.is_workflow_task = true;
        options.key_arguments = vec!["customer_id".to_owned()];
        options.rate_limit = "60/m".parse().ok();
        options.rate_limit_by = RateLimitBy::Keys;
        options.concurrency_control = ConcurrencyControlType::Task;
        options.running_concurrency = Some(2);
        assert_eq!(
            option_words(&options),
            "workflow, 2 at once, 60/m per customer"
        );
        let list = option_list(&options, &AppConfig::new("shop"));
        assert_eq!(list[0], ("Queue", "default".to_owned()));
        assert_eq!(list[2], ("Recoveries", "at most 3".to_owned()));
        assert_eq!(
            list[4],
            ("At once", "2 at once, others are refused".to_owned())
        );
    }
}
