//! The counts as the template draws them: a stacked column chart with one count
//! axis for tasks and busy slots. All text is HTML; the drawing has none, so it may
//! be stretched to the width of the page.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write;
use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::{DateTime, Duration, Utc};
use serde::Serialize;

use super::{HistogramBucket, HistogramCategory, HistogramData};
use crate::runs::words;

/// Tasks with a colour of their own (`--t1` to `--t8` in histogram.css).
const COLOURS: usize = 8;
/// Tasks named in the legend of a low chart before "n more".
const SHORT_LEGEND: usize = 4;
/// Most tasks named one by one behind "Other".
const NAMED_OTHERS: usize = 40;
/// Most runs that a link of a column names one by one.
const LINKED_RUNS: usize = 50;
const PLOT_HEIGHT: usize = 132;
const LOW_PLOT_HEIGHT: usize = 84;
/// Width of the log explorer's drawing, the default of [`HistogramPanelOptions::width`].
const WIDTH: f64 = 2_000.0;
const OTHER: &str = "__other__";

static NEXT_HISTOGRAM_PANEL: AtomicUsize = AtomicUsize::new(1);

#[derive(Debug, Clone)]
pub struct HistogramSelector {
    pub value: &'static str,
    pub label: &'static str,
    /// The stored statuses that it counts.
    pub title: &'static str,
    pub selected: bool,
}

#[derive(Clone, Debug, Default)]
pub struct HistogramPanelOptions {
    /// Units of the drawing from edge to edge; `plot_left` and `plot_right` are
    /// places in it.
    pub width: Option<f64>,
    /// Highest number of runs in the charts beside this one.
    pub y_axis_max: Option<usize>,
    /// Highest number of busy slots in the charts beside this one.
    pub worker_axis_max: Option<usize>,
    /// Where the time range begins and ends. More than zero: the label column gets the
    /// same share of the width as the drawing above. Zero: the page sets `--label`
    /// and `--right`.
    pub plot_left: Option<f64>,
    pub plot_right: Option<f64>,
    /// Time since the start instead of the time of day, for charts side by side.
    /// Such a chart has no label column and is low.
    pub relative_time: bool,
    /// All tasks of the app. A task takes its colour from its place among them, so it
    /// keeps it in every time range and on every page.
    pub known_tasks: Vec<String>,
}

/// All that `partials/histogram.html` shows.
#[derive(Debug, Clone)]
pub struct HistogramPanel {
    /// `None`: `empty_reason` says why.
    pub plot: Option<Plot>,
    pub data_json: String,
    pub empty_reason: String,
    pub categories: Vec<HistogramSelector>,
    /// A low plot with a short legend.
    pub compact: bool,
    pub relative: bool,
    /// Custom properties with the widths of the label column and the right gap.
    pub style: String,
    pub form_id: String,
    pub panel_id: String,
}

/// The drawing and its words. Places are percent, with 0 at the left or the bottom.
#[derive(Debug, Clone)]
pub struct Plot {
    pub start: String,
    pub end: String,
    pub left: String,
    pub right: String,
    pub statuses: String,
    pub view_box: String,
    pub counts: Vec<CountLine>,
    pub times: Vec<TimeMark>,
    pub series: Vec<Series>,
    pub slots: Vec<Slots>,
    pub columns: Vec<Column>,
    pub legend: Vec<LegendTask>,
    /// The tasks inside "Other".
    pub others: Vec<LegendTask>,
    /// Tasks inside "Other" that are not named.
    pub unnamed: usize,
    /// Tasks that the legend names only after a click.
    pub more: usize,
    /// How much time one column covers.
    pub column_time: String,
}

#[derive(Debug, Clone)]
pub struct CountLine {
    pub bottom: String,
    pub count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeMark {
    pub left: String,
    pub label: String,
    /// `first` or `last`: at an edge, where the label may not be centred.
    pub class: &'static str,
}

/// The segments of one task in all columns.
#[derive(Debug, Clone)]
pub struct Series {
    pub id: String,
    pub name: String,
    pub class: &'static str,
    pub path: String,
}

/// Busy slots of the workers of one language.
#[derive(Debug, Clone)]
pub struct Slots {
    pub runtime: String,
    pub name: String,
    pub class: &'static str,
    pub peak: usize,
    pub path: String,
}

/// The place to click of one column that has runs.
#[derive(Debug, Clone)]
pub struct Column {
    pub index: usize,
    pub left: String,
    pub width: String,
    pub start: String,
    pub end: String,
    pub href: String,
    pub words: String,
}

#[derive(Debug, Clone)]
pub struct LegendTask {
    pub id: String,
    pub name: String,
    pub class: &'static str,
    pub peak: usize,
    /// Shown only after a click on "n more".
    pub folded: bool,
}

impl HistogramPanel {
    pub fn from_data_with_options(
        data: &HistogramData,
        common_params: &[(String, String)],
        link_path: &str,
        compact: bool,
        options: HistogramPanelOptions,
    ) -> Self {
        let compact = compact || options.relative_time;
        let width = options.width.unwrap_or(WIDTH);
        let left = options.plot_left.unwrap_or(0.0);
        let right = options.plot_right.unwrap_or(width);
        let style = if left > 0.0 && width > 0.0 {
            format!(
                "--hg-label:{:.4}%;--hg-right:{:.4}%",
                left / width * 100.0,
                (width - right).max(0.0) / width * 100.0,
            )
        } else {
            String::new()
        };
        let (plot, data_json) = if data.buckets.is_empty() || data.max_count == 0 {
            (None, String::new())
        } else {
            let drawing = Drawing::new(data, &options, compact, right - left);
            let plot = Plot {
                left: left.to_string(),
                right: right.to_string(),
                columns: columns(data, common_params, link_path, options.relative_time),
                ..drawing.plot(compact, options.relative_time)
            };
            (
                Some(plot),
                drawing.client_json(link_path, options.relative_time),
            )
        };
        Self {
            plot,
            data_json,
            empty_reason: data.empty_reason.unwrap_or_default().to_owned(),
            categories: HistogramCategory::ALL
                .into_iter()
                .map(|category| HistogramSelector {
                    value: category.value(),
                    label: category.label(),
                    title: match category {
                        HistogramCategory::Registered => {
                            "Count runs in Registered, Rerouted and Concurrency controlled"
                        }
                        HistogramCategory::Pending => {
                            "Count runs in Pending, Pending recovery and Retry"
                        }
                        HistogramCategory::Running => "Count runs in Running and Running recovery",
                    },
                    selected: data.selected.contains(&category),
                })
                .collect(),
            compact,
            relative: options.relative_time,
            style,
            form_id: String::new(),
            panel_id: format!(
                "histogram-panel-{}",
                NEXT_HISTOGRAM_PANEL.fetch_add(1, Ordering::Relaxed)
            ),
        }
    }

    pub fn with_form_id(mut self, form_id: impl Into<String>) -> Self {
        self.form_id = form_id.into();
        self
    }
}

/// A task with a colour, or all the others together.
#[derive(Debug, Clone)]
pub(super) struct ShownTask {
    pub(super) id: String,
    pub(super) name: String,
    /// Place in the stack from the baseline up, and the number of the colour.
    pub(super) colour: usize,
    counts: Vec<usize>,
    peak: usize,
}

struct BusySlots {
    runtime: String,
    name: String,
    counts: Vec<usize>,
    peak: usize,
}

struct Drawing<'a> {
    data: &'a HistogramData,
    width: f64,
    height: usize,
    /// The highest grid line, and the count between two of them.
    top: usize,
    step: usize,
    tasks: Vec<ShownTask>,
    others: Vec<LegendTask>,
    unnamed: usize,
    slots: Vec<BusySlots>,
}

impl<'a> Drawing<'a> {
    fn new(
        data: &'a HistogramData,
        options: &HistogramPanelOptions,
        compact: bool,
        width: f64,
    ) -> Self {
        let (tasks, mut others) = shown_tasks(data, &options.known_tasks);
        let unnamed = others.len().saturating_sub(NAMED_OTHERS);
        others.truncate(NAMED_OTHERS);
        let slots = busy_slots(data);
        let highest = data
            .max_count
            .max(data.peak_worker_count())
            .max(options.y_axis_max.unwrap_or_default())
            .max(options.worker_axis_max.unwrap_or_default())
            .max(1);
        let step = count_step(highest);
        Self {
            data,
            width,
            height: if compact {
                LOW_PLOT_HEIGHT
            } else {
                PLOT_HEIGHT
            },
            top: step * highest.div_ceil(step),
            step,
            tasks,
            others,
            unnamed,
            slots,
        }
    }

    /// Everything but the places in the page and the links.
    fn plot(&self, compact: bool, relative: bool) -> Plot {
        let all = self.tasks.iter().filter(|task| task.id != OTHER).count()
            + self.others.len()
            + self.unnamed;
        // One task alone behind "more" may as well be named.
        let named = if compact && all > SHORT_LEGEND + 1 {
            SHORT_LEGEND
        } else {
            COLOURS
        };
        Plot {
            start: self.data.start.to_rfc3339(),
            end: self.data.end.to_rfc3339(),
            left: String::new(),
            right: String::new(),
            statuses: super::serialize_categories(&self.data.selected),
            view_box: format!("0 0 {} {}", self.width, self.height),
            counts: (0..=self.top)
                .step_by(self.step)
                .map(|count| CountLine {
                    bottom: format!("{:.3}", count as f64 / self.top as f64 * 100.0),
                    count,
                })
                .collect(),
            times: if relative {
                elapsed_marks(self.data.end - self.data.start)
            } else {
                clock_marks(self.data.start, self.data.end)
            },
            series: self.series(),
            slots: self
                .slots
                .iter()
                .enumerate()
                .map(|(index, slots)| Slots {
                    runtime: slots.runtime.clone(),
                    name: slots.name.clone(),
                    class: line_class(index),
                    peak: slots.peak,
                    path: self.steps(&slots.counts),
                })
                .collect(),
            columns: Vec::new(),
            legend: self
                .tasks
                .iter()
                .enumerate()
                .map(|(index, task)| LegendTask {
                    id: task.id.clone(),
                    name: task.name.clone(),
                    class: colour_class(task.colour),
                    peak: task.peak,
                    folded: named < COLOURS && index >= named,
                })
                .collect(),
            others: self.others.clone(),
            unnamed: self.unnamed,
            more: all.saturating_sub(named),
            column_time: words::duration(self.data.bucket_size.num_milliseconds() as f64 / 1_000.0),
        }
    }

    /// The units from the left edge to `at`.
    fn x(&self, at: DateTime<Utc>) -> f64 {
        words::position(at, self.data.start, self.data.end) / 100.0 * self.width
    }

    /// The units from the top edge to `count`.
    fn y(&self, count: usize) -> f64 {
        let height = self.height as f64;
        height - count as f64 / self.top as f64 * height
    }

    /// The stack from the baseline up, in the order of the colours: neighbours are
    /// then the pairs that are easiest to tell apart. histogram.js stacks the same
    /// way when a task is hidden.
    fn series(&self) -> Vec<Series> {
        let mut tasks: Vec<&ShownTask> = self.tasks.iter().collect();
        tasks.sort_by_key(|task| task.colour);
        let mut below = vec![0; self.data.buckets.len()];
        tasks
            .into_iter()
            .map(|task| {
                let mut path = String::new();
                for ((bucket, count), below) in
                    self.data.buckets.iter().zip(&task.counts).zip(&mut below)
                {
                    if *count == 0 {
                        continue;
                    }
                    let (bottom, top) = (self.y(*below), self.y(*below + count));
                    let _ = write!(
                        path,
                        "M{:.2} {bottom:.2}V{top:.2}H{:.2}V{bottom:.2}Z",
                        self.x(bucket.start),
                        self.x(bucket.end),
                    );
                    *below += count;
                }
                Series {
                    id: task.id.clone(),
                    name: task.name.clone(),
                    class: colour_class(task.colour),
                    path,
                }
            })
            .collect()
    }

    /// A line with steps: the count holds for the whole column.
    fn steps(&self, counts: &[usize]) -> String {
        let mut path = String::new();
        let mut last = None;
        for (bucket, count) in self.data.buckets.iter().zip(counts) {
            if last == Some(count) {
                continue;
            }
            let (x, y) = (self.x(bucket.start), self.y(*count));
            let _ = if last.is_none() {
                write!(path, "M{x:.2} {y:.2}")
            } else {
                write!(path, "H{x:.2}V{y:.2}")
            };
            last = Some(count);
        }
        let _ = write!(path, "H{:.2}", self.x(self.data.end));
        path
    }

    /// What histogram.js needs for the tip and to stack again.
    fn client_json(&self, link_path: &str, relative: bool) -> String {
        let buckets = &self.data.buckets;
        let client = ClientData {
            start: millis(self.data.start),
            end: millis(self.data.end),
            size: self.data.bucket_size.num_milliseconds(),
            relative,
            width: self.width,
            height: self.height,
            top: self.top,
            click: match link_path {
                "" => "",
                "/invocations" => "Click to list these runs",
                _ => "Click to open the timeline at this time",
            },
            labels: buckets
                .iter()
                .map(|bucket| self.time_words(bucket, relative))
                .collect(),
            tasks: self
                .tasks
                .iter()
                .map(|task| ClientTask {
                    id: &task.id,
                    name: &task.name,
                    colour: task.colour,
                    class: colour_class(task.colour),
                    counts: &task.counts,
                })
                .collect(),
            slots: self
                .slots
                .iter()
                .enumerate()
                .map(|(index, slots)| ClientSlots {
                    id: &slots.runtime,
                    name: &slots.name,
                    class: line_class(index),
                    counts: &slots.counts,
                })
                .collect(),
        };
        // Safe inside <script>: no end tag, no entity.
        serde_json::to_string(&client)
            .unwrap_or_else(|_| "{}".to_owned())
            .replace('<', "\\u003c")
            .replace('&', "\\u0026")
    }

    fn time_words(&self, bucket: &HistogramBucket, relative: bool) -> String {
        if relative {
            let since = words::seconds_between(self.data.start, bucket.start);
            return if since <= 0.0 {
                "at the start".to_owned()
            } else {
                format!("{} after the start", words::duration(since))
            };
        }
        let format = match (
            self.data.end - self.data.start > Duration::days(1),
            self.data.bucket_size < Duration::seconds(1),
        ) {
            (true, _) => "%-d %b %H:%M:%S",
            (false, true) => "%H:%M:%S%.3f",
            (false, false) => "%H:%M:%S",
        };
        bucket.start.format(format).to_string()
    }
}

#[derive(Serialize)]
struct ClientData<'a> {
    /// Milliseconds since 1970, as `Date` counts them.
    start: f64,
    end: f64,
    size: i64,
    relative: bool,
    width: f64,
    height: usize,
    top: usize,
    click: &'static str,
    labels: Vec<String>,
    tasks: Vec<ClientTask<'a>>,
    slots: Vec<ClientSlots<'a>>,
}

#[derive(Serialize)]
struct ClientTask<'a> {
    id: &'a str,
    name: &'a str,
    colour: usize,
    class: &'static str,
    counts: &'a [usize],
}

#[derive(Serialize)]
struct ClientSlots<'a> {
    id: &'a str,
    name: &'a str,
    class: &'static str,
    counts: &'a [usize],
}

fn millis(at: DateTime<Utc>) -> f64 {
    at.timestamp_micros() as f64 / 1_000.0
}

const fn colour_class(colour: usize) -> &'static str {
    match colour {
        0 => "hg-t1",
        1 => "hg-t2",
        2 => "hg-t3",
        3 => "hg-t4",
        4 => "hg-t5",
        5 => "hg-t6",
        6 => "hg-t7",
        7 => "hg-t8",
        _ => "hg-other",
    }
}

/// Solid, dashed, dotted: the lines have no colour of their own.
const fn line_class(index: usize) -> &'static str {
    match index {
        0 => "hg-l1",
        1 => "hg-l2",
        _ => "hg-l3",
    }
}

/// The colour that belongs to the name of a task, whatever else is shown.
fn own_colour(task_id: &str, known: &BTreeSet<&str>) -> usize {
    if let Some(place) = known.iter().position(|name| *name == task_id) {
        return place % COLOURS;
    }
    let hash = task_id.bytes().fold(2_166_136_261_u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(16_777_619)
    });
    hash as usize % COLOURS
}

/// The tasks with a colour, the busiest first and "Other" last, and the tasks
/// inside "Other".
pub(super) fn shown_tasks(
    data: &HistogramData,
    known_tasks: &[String],
) -> (Vec<ShownTask>, Vec<LegendTask>) {
    // For each task: runs in all columns together, and in the highest one.
    let mut sizes = BTreeMap::<&str, (usize, usize)>::new();
    for (task_id, count) in data
        .buckets
        .iter()
        .flat_map(|bucket| &bucket.counts_by_task)
    {
        let size = sizes.entry(task_id.as_str()).or_default();
        *size = (size.0 + count, size.1.max(*count));
    }
    let mut same_name = HashMap::<&str, usize>::new();
    for task_id in sizes.keys().copied() {
        *same_name.entry(words::task(task_id)).or_default() += 1;
    }
    let name = |task_id: &str| {
        let short = words::task(task_id);
        if same_name.get(short).copied().unwrap_or_default() > 1 {
            task_id.to_owned()
        } else {
            short.to_owned()
        }
    };
    let mut ordered: Vec<(&str, (usize, usize))> = sizes.into_iter().collect();
    // Stable: tasks of one size stay in the order of their names.
    ordered.sort_by_key(|(_, size)| std::cmp::Reverse(size.0));
    let rest = ordered.split_off(ordered.len().min(COLOURS));

    // Two tasks with one colour: the first by name keeps it, the other takes a colour
    // that no task has as its own. The order of size has no part in it.
    let known: BTreeSet<&str> = known_tasks.iter().map(String::as_str).collect();
    let by_name: BTreeSet<&str> = ordered.iter().map(|(task_id, _)| *task_id).collect();
    let mut taken = [false; COLOURS];
    let mut colours = HashMap::<&str, usize>::new();
    let mut without = Vec::new();
    for task_id in by_name {
        let own = own_colour(task_id, &known);
        if taken[own] {
            without.push((task_id, own));
        } else {
            taken[own] = true;
            colours.insert(task_id, own);
        }
    }
    for (task_id, own) in without {
        let colour = (0..COLOURS)
            .map(|step| (own + step) % COLOURS)
            .find(|colour| !taken[*colour])
            .unwrap_or(own);
        taken[colour] = true;
        colours.insert(task_id, colour);
    }

    let mut tasks: Vec<ShownTask> = ordered
        .iter()
        .copied()
        .map(|(task_id, (_, peak))| ShownTask {
            id: task_id.to_owned(),
            name: name(task_id),
            colour: colours.get(&task_id).copied().unwrap_or_default(),
            counts: data
                .buckets
                .iter()
                .map(|bucket| {
                    bucket
                        .counts_by_task
                        .get(task_id)
                        .copied()
                        .unwrap_or_default()
                })
                .collect(),
            peak,
        })
        .collect();
    if !rest.is_empty() {
        let counts: Vec<usize> = data
            .buckets
            .iter()
            .map(|bucket| {
                let named: usize = ordered
                    .iter()
                    .filter_map(|(task_id, _)| bucket.counts_by_task.get(*task_id))
                    .sum();
                bucket.counts_by_task.values().sum::<usize>() - named
            })
            .collect();
        tasks.push(ShownTask {
            id: OTHER.to_owned(),
            name: "Other".to_owned(),
            colour: COLOURS,
            peak: counts.iter().copied().max().unwrap_or_default(),
            counts,
        });
    }
    let others = rest
        .into_iter()
        .map(|(task_id, (_, peak))| LegendTask {
            id: task_id.to_owned(),
            name: name(task_id),
            class: colour_class(COLOURS),
            peak,
            folded: true,
        })
        .collect();
    (tasks, others)
}

fn busy_slots(data: &HistogramData) -> Vec<BusySlots> {
    let runtimes: BTreeSet<&str> = data
        .buckets
        .iter()
        .flat_map(|bucket| bucket.runner_ids_by_runtime.keys())
        .map(String::as_str)
        .collect();
    let mut runtimes: Vec<&str> = runtimes.into_iter().collect();
    runtimes.sort_by_key(|runtime| match *runtime {
        "rust" => 0,
        "python" => 1,
        _ => 2,
    });
    let alone = runtimes.len() == 1;
    runtimes
        .into_iter()
        .map(|runtime| {
            let counts: Vec<usize> = data
                .buckets
                .iter()
                .map(|bucket| {
                    bucket
                        .runner_ids_by_runtime
                        .get(runtime)
                        .map_or(0, Vec::len)
                })
                .collect();
            BusySlots {
                runtime: runtime.to_owned(),
                name: match runtime {
                    _ if alone => "Busy slots".to_owned(),
                    "rust" => "Busy Rust slots".to_owned(),
                    "python" => "Busy Python slots".to_owned(),
                    "unknown" => "Busy slots, language not known".to_owned(),
                    other => format!("Busy {other} slots"),
                },
                peak: counts.iter().copied().max().unwrap_or_default(),
                counts,
            }
        })
        .collect()
}

/// 1, 2, 5, 10, 20 … so that at most four steps reach `highest`.
pub(super) fn count_step(highest: usize) -> usize {
    let mut unit = 1;
    loop {
        for step in [unit, 2 * unit, 5 * unit] {
            if highest.div_ceil(step) <= 4 {
                return step;
            }
        }
        unit *= 10;
    }
}

fn mark(left: f64, label: String) -> TimeMark {
    TimeMark {
        left: format!("{left:.3}"),
        label,
        class: if left < 4.0 {
            "first"
        } else if left > 96.0 {
            "last"
        } else {
            ""
        },
    }
}

/// The same times as the axis of the timeline page (`ticks` in timeline/mod.rs).
fn clock_marks(start: DateTime<Utc>, end: DateTime<Utc>) -> Vec<TimeMark> {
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
    at.into_iter()
        .map(|(at, label)| mark(words::position(at, start, end), label))
        .collect()
}

/// `0`, `5 s`, `10 s`: round times since the start.
pub(super) fn elapsed_marks(span: Duration) -> Vec<TimeMark> {
    const STEPS: &[i64] = &[
        1,
        2,
        5,
        10,
        20,
        50,
        100,
        200,
        500,
        1_000,
        2_000,
        5_000,
        10_000,
        15_000,
        30_000,
        60_000,
        120_000,
        300_000,
        600_000,
        900_000,
        1_800_000,
        3_600_000,
        7_200_000,
        10_800_000,
        21_600_000,
        43_200_000,
        86_400_000,
        172_800_000,
        604_800_000,
    ];
    let span = span.num_milliseconds().max(1);
    let step = STEPS
        .iter()
        .copied()
        .find(|step| span / step < 6)
        .unwrap_or(span);
    (0..=span / step)
        .map(|index| {
            let at = index * step;
            let label = if at == 0 {
                "0".to_owned()
            } else if at % 1_000 == 0 && at < 60_000 {
                format!("{} s", at / 1_000)
            } else {
                words::duration(at as f64 / 1_000.0)
            };
            mark(at as f64 / span as f64 * 100.0, label)
        })
        .collect()
}

pub(super) fn exact_statuses(selected: &BTreeSet<HistogramCategory>) -> String {
    let mut statuses = Vec::new();
    if selected.contains(&HistogramCategory::Registered) {
        statuses.extend(["Registered", "Rerouted", "ConcurrencyControlled"]);
    }
    if selected.contains(&HistogramCategory::Pending) {
        statuses.extend(["Pending", "PendingRecovery", "Retry"]);
    }
    if selected.contains(&HistogramCategory::Running) {
        statuses.extend(["Running", "RunningRecovery"]);
    }
    statuses.join(",")
}

/// The links of the columns that have runs; none without a page to open.
fn columns(
    data: &HistogramData,
    common_params: &[(String, String)],
    link_path: &str,
    relative: bool,
) -> Vec<Column> {
    if link_path.is_empty() || relative {
        return Vec::new();
    }
    data.buckets
        .iter()
        .enumerate()
        .filter(|(_, bucket)| bucket.total_count() > 0)
        .map(|(index, bucket)| {
            let left = words::position(bucket.start, data.start, data.end);
            let right = words::position(bucket.end, data.start, data.end);
            Column {
                index,
                left: format!("{left:.3}"),
                width: format!("{:.3}", right - left),
                start: bucket.start.to_rfc3339(),
                end: bucket.end.to_rfc3339(),
                href: column_href(data, bucket, common_params, link_path),
                words: format!(
                    "{}, {}",
                    bucket.start.format("%H:%M:%S%.3f"),
                    words::count(bucket.total_count(), "run", "runs"),
                ),
            }
        })
        .collect()
}

fn column_href(
    data: &HistogramData,
    bucket: &HistogramBucket,
    common_params: &[(String, String)],
    link_path: &str,
) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in common_params {
        query.append_pair(key, value);
    }
    query
        .append_pair("time_range", "custom")
        .append_pair("start_date", &bucket.start.to_rfc3339())
        .append_pair("end_date", &bucket.end.to_rfc3339());
    if link_path == "/invocations" {
        query
            .append_pair("status", &exact_statuses(&data.selected))
            .append_pair("status_mode", "history");
    } else {
        query.append_pair(
            "histogram_status",
            &super::serialize_categories(&data.selected),
        );
    }
    let has_runs = common_params.iter().any(|(key, _)| key == "inv_ids");
    if !has_runs && bucket.invocation_ids.len() <= LINKED_RUNS {
        query.append_pair("inv_ids", &bucket.invocation_ids.join(","));
    }
    format!("{link_path}?{}", query.finish())
}
