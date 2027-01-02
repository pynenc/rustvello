use chrono::TimeZone;

use rustvello_proto::status::ALL_STATUSES;

use super::panel::{count_step, elapsed_marks, exact_statuses, shown_tasks};
use super::*;

fn start() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 9, 2, 12, 0, 0).unwrap()
}

fn entry_millis(
    id: &str,
    milliseconds: i64,
    status: InvocationStatus,
    task: &str,
) -> HistogramEntry {
    HistogramEntry {
        invocation_id: id.to_owned(),
        task_id: task.to_owned(),
        runner_id: None,
        runner_language: None,
        status,
        timestamp: start() + Duration::milliseconds(milliseconds),
    }
}

fn entry(id: &str, seconds: i64, status: InvocationStatus, task: &str) -> HistogramEntry {
    entry_millis(id, seconds * 1_000, status, task)
}

/// A run that begins to run on `slot` of a worker of `language`.
fn running_on(id: &str, seconds: i64, task: &str, slot: &str, language: &str) -> HistogramEntry {
    HistogramEntry {
        runner_id: Some(slot.to_owned()),
        runner_language: Some(language.to_owned()),
        ..entry(id, seconds, InvocationStatus::Running, task)
    }
}

fn all() -> BTreeSet<HistogramCategory> {
    HistogramCategory::ALL.into_iter().collect()
}

fn only(category: HistogramCategory) -> BTreeSet<HistogramCategory> {
    [category].into_iter().collect()
}

/// Columns of one second from the start on.
fn seconds(entries: &[HistogramEntry], seconds: i64) -> HistogramData {
    build_histogram(
        entries,
        start(),
        start() + Duration::seconds(seconds),
        all(),
        Some(Duration::seconds(1)),
    )
}

fn panel(data: &HistogramData, params: &[(String, String)], path: &str) -> HistogramPanel {
    HistogramPanel::from_data_with_options(
        data,
        params,
        path,
        false,
        HistogramPanelOptions::default(),
    )
}

/// One task for each name, all running from the start on.
fn running_tasks(names: &[String]) -> HistogramData {
    let entries: Vec<HistogramEntry> = names
        .iter()
        .map(|name| entry(name, 0, InvocationStatus::Running, name))
        .collect();
    seconds(&entries, 4)
}

#[test]
fn long_running_invocation_occupies_every_overlapping_bucket() {
    let data = build_histogram(
        &[
            entry("i1", 0, InvocationStatus::Running, "tests.task"),
            entry("i1", 12, InvocationStatus::Success, "tests.task"),
        ],
        start(),
        start() + Duration::seconds(15),
        only(HistogramCategory::Running),
        Some(Duration::seconds(5)),
    );
    let totals: Vec<usize> = data
        .buckets
        .iter()
        .map(HistogramBucket::total_count)
        .collect();
    assert_eq!(totals, [1, 1, 1]);
}

#[test]
fn category_transitions_use_half_open_bucket_boundaries() {
    let data = build_histogram(
        &[
            entry("i1", -5, InvocationStatus::Pending, "tests.task"),
            entry("i1", 5, InvocationStatus::Running, "tests.task"),
        ],
        start(),
        start() + Duration::seconds(10),
        all(),
        Some(Duration::seconds(5)),
    );
    assert_eq!(data.buckets[0].counts, [0, 1, 0]);
    assert_eq!(data.buckets[1].counts, [0, 0, 1]);
}

#[test]
fn a_status_that_ended_before_the_range_is_not_in_its_first_column() {
    let data = seconds(
        &[
            entry("i1", -5, InvocationStatus::Running, "task"),
            entry("i1", -3, InvocationStatus::Success, "task"),
        ],
        4,
    );
    assert_eq!(data.max_count, 0);
}

#[test]
fn same_category_is_counted_once_and_selection_filters_ids() {
    let data = build_histogram(
        &[
            entry("i1", 0, InvocationStatus::Registered, "alpha"),
            entry("i1", 2, InvocationStatus::Rerouted, "alpha"),
            entry("i2", 0, InvocationStatus::Running, "beta"),
        ],
        start(),
        start() + Duration::seconds(5),
        only(HistogramCategory::Registered),
        Some(Duration::seconds(5)),
    );
    assert_eq!(data.buckets[0].counts, [1, 0, 0]);
    assert_eq!(data.buckets[0].invocation_ids, ["i1"]);
    assert_eq!(data.buckets[0].counts_by_task.get("alpha"), Some(&1));
}

#[test]
fn final_status_and_empty_selection_have_no_occupancy() {
    let finished = seconds(&[entry("i1", 1, InvocationStatus::Success, "task")], 10);
    assert_eq!(finished.max_count, 0);
    let shown = panel(&finished, &[], "/invocations");
    assert!(shown.plot.is_none());
    assert_eq!(
        shown.empty_reason,
        "No run had one of these statuses in this time."
    );

    let no_selection = build_histogram(
        &[entry("i1", 1, InvocationStatus::Running, "task")],
        start(),
        start() + Duration::seconds(10),
        BTreeSet::new(),
        None,
    );
    assert_eq!(
        no_selection.empty_reason,
        Some("Select at least one status.")
    );
}

#[test]
fn instantaneous_and_sub_millisecond_statuses_are_visible() {
    let instant_data = build_histogram(
        &[
            entry_millis("i1", 2, InvocationStatus::Pending, "task"),
            entry_millis("i1", 2, InvocationStatus::Running, "task"),
            entry_millis("i1", 2, InvocationStatus::Success, "task"),
        ],
        start(),
        start() + Duration::milliseconds(5),
        all(),
        None,
    );
    assert_eq!(instant_data.max_count, 1);

    let sub_millisecond_data = build_histogram(
        &[
            HistogramEntry {
                timestamp: start() + Duration::microseconds(200),
                ..entry("i2", 0, InvocationStatus::Running, "task")
            },
            HistogramEntry {
                timestamp: start() + Duration::microseconds(700),
                ..entry("i2", 0, InvocationStatus::Success, "task")
            },
        ],
        start() + Duration::microseconds(100),
        start() + Duration::microseconds(900),
        only(HistogramCategory::Running),
        None,
    );
    assert_eq!(sub_millisecond_data.buckets.len(), 1);
    assert_eq!(sub_millisecond_data.max_count, 1);
}

#[test]
fn automatic_resolution_is_capped_and_parser_preserves_empty() {
    assert!(bucket_size_for_window(Duration::seconds(5)) <= Duration::milliseconds(250));
    assert!(
        bucket_size_for_window(Duration::seconds(3)) <= Duration::milliseconds(14),
        "short workflow windows need fine-grained occupancy bars"
    );
    assert!(bucket_size_for_window(Duration::days(30)) >= Duration::hours(3));
    assert_eq!(parse_categories(Some("")), BTreeSet::new());
    assert_eq!(
        parse_categories(None),
        [HistogramCategory::Pending, HistogramCategory::Running]
            .into_iter()
            .collect()
    );
    assert_eq!(
        serialize_categories(
            &[HistogramCategory::Running, HistogramCategory::Registered]
                .into_iter()
                .collect()
        ),
        "registered,running"
    );
}

#[test]
fn busy_slots_are_counted_by_the_language_of_their_worker() {
    let data = seconds(
        &[
            entry("i1", 0, InvocationStatus::Pending, "rust::demo.cross"),
            running_on("i1", 1, "rust::demo.cross", "python-slot", "python"),
            entry("i1", 3, InvocationStatus::Success, "rust::demo.cross"),
            running_on("i2", 0, "rust::demo.other", "rust-slot", "rust"),
        ],
        4,
    );
    assert!(!data.buckets[0].runner_ids_by_runtime.contains_key("python"));
    assert_eq!(
        data.buckets[1].runner_ids_by_runtime.get("python"),
        Some(&vec!["python-slot".to_owned()])
    );

    let plot = panel(&data, &[], "/invocations").plot.expect("a drawing");
    let names: Vec<(&str, &str)> = plot
        .slots
        .iter()
        .map(|slots| (slots.name.as_str(), slots.class))
        .collect();
    assert_eq!(
        names,
        [("Busy Rust slots", "hg-l1"), ("Busy Python slots", "hg-l2")]
    );
}

#[test]
fn tasks_are_stacked_and_slots_are_a_line_with_steps_on_one_axis() {
    let data = seconds(
        &[
            running_on("i1", 0, "rust::shop.alpha", "slot-1", "rust"),
            entry("i1", 2, InvocationStatus::Success, "rust::shop.alpha"),
            running_on("i2", 0, "rust::shop.beta", "slot-2", "rust"),
        ],
        4,
    );
    let panel = HistogramPanel::from_data_with_options(
        &data,
        &[],
        "/invocations",
        false,
        HistogramPanelOptions {
            width: Some(400.0),
            plot_left: Some(0.0),
            plot_right: Some(400.0),
            ..HistogramPanelOptions::default()
        },
    );
    assert!(panel.style.is_empty(), "the page sets the label column");
    let plot = panel.plot.expect("a drawing");
    assert_eq!(plot.view_box, "0 0 400 132");
    let counts: Vec<usize> = plot.counts.iter().map(|line| line.count).collect();
    assert_eq!(counts, [0, 1, 2]);
    // The one that is lower begins at the baseline, the other on top of it.
    assert!(plot.series[0]
        .path
        .starts_with("M0.00 132.00V66.00H100.00V132.00Z"));
    assert!(plot.series[1]
        .path
        .starts_with("M0.00 66.00V0.00H100.00V66.00Z"));
    assert_eq!(plot.slots.len(), 1);
    assert_eq!(plot.slots[0].name, "Busy slots");
    assert_eq!(plot.slots[0].path, "M0.00 0.00H200.00V66.00H400.00");
    let peaks: Vec<(&str, usize)> = plot
        .legend
        .iter()
        .map(|task| (task.name.as_str(), task.peak))
        .collect();
    assert_eq!(peaks, [("beta", 1), ("alpha", 1)], "the busiest first");
}

#[test]
fn the_label_column_follows_the_drawing_above() {
    let data = seconds(&[entry("i1", 0, InvocationStatus::Running, "task")], 4);
    let panel = HistogramPanel::from_data_with_options(
        &data,
        &[],
        "/invocations/timeline",
        true,
        HistogramPanelOptions {
            plot_left: Some(420.0),
            plot_right: Some(1_956.0),
            ..HistogramPanelOptions::default()
        },
    );
    assert_eq!(panel.style, "--hg-label:21.0000%;--hg-right:2.2000%");
    let plot = panel.plot.expect("a drawing");
    assert_eq!((plot.left.as_str(), plot.right.as_str()), ("420", "1956"));
    assert_eq!(plot.view_box, "0 0 1536 84");
}

#[test]
fn charts_side_by_side_share_the_axis_and_show_elapsed_time() {
    let data = seconds(&[entry("i1", 0, InvocationStatus::Running, "task")], 10);
    let panel = HistogramPanel::from_data_with_options(
        &data,
        &[],
        "",
        false,
        HistogramPanelOptions {
            y_axis_max: Some(36),
            worker_axis_max: Some(40),
            relative_time: true,
            ..HistogramPanelOptions::default()
        },
    );
    assert!(panel.compact && panel.relative);
    let plot = panel.plot.expect("a drawing");
    assert!(plot.columns.is_empty(), "no page to open");
    assert_eq!(plot.counts.last().map(|line| line.count), Some(40));
    let labels: Vec<&str> = plot.times.iter().map(|time| time.label.as_str()).collect();
    assert_eq!(labels, ["0", "2 s", "4 s", "6 s", "8 s", "10 s"]);
    assert!(panel.data_json.contains("\"4.00 s after the start\""));
}

#[test]
fn axes_have_few_round_numbers() {
    let tops: Vec<(usize, usize)> = [1, 3, 5, 13, 40, 41, 999]
        .into_iter()
        .map(|highest: usize| {
            let step = count_step(highest);
            (step, step * highest.div_ceil(step))
        })
        .collect();
    assert_eq!(
        tops,
        [
            (1, 1),
            (1, 3),
            (2, 6),
            (5, 15),
            (10, 40),
            (20, 60),
            (500, 1_000)
        ]
    );
    let labels: Vec<String> = elapsed_marks(Duration::milliseconds(340))
        .into_iter()
        .map(|time| time.label)
        .collect();
    assert_eq!(labels, ["0", "100 ms", "200 ms", "300 ms"]);
}

#[test]
fn a_task_keeps_its_colour_when_it_becomes_smaller() {
    let of = |alpha: i64, beta: i64| {
        let data = seconds(
            &[
                entry("a", alpha, InvocationStatus::Running, "alpha"),
                entry("b", beta, InvocationStatus::Running, "beta"),
            ],
            10,
        );
        let (mut tasks, _) = shown_tasks(&data, &[]);
        tasks.sort_by(|a, b| a.id.cmp(&b.id));
        tasks
            .into_iter()
            .map(|task| task.colour)
            .collect::<Vec<_>>()
    };
    assert_eq!(of(0, 9), of(9, 0));
}

#[test]
fn eight_tasks_have_colours_and_the_rest_is_other() {
    let names: Vec<String> = (0..11).map(|index| format!("shop.task_{index}")).collect();
    let data = running_tasks(&names);
    let (tasks, others) = shown_tasks(&data, &[]);
    let colours: BTreeSet<usize> = tasks.iter().map(|task| task.colour).collect();
    assert_eq!(tasks.len(), 9);
    assert_eq!(colours.len(), 9, "no colour twice");
    assert_eq!(tasks[8].name, "Other");
    assert_eq!(others.len(), 3);

    let plot = panel(&data, &[], "/invocations").plot.expect("a drawing");
    assert_eq!(plot.legend[8].peak, 3);
    assert!(plot.legend.iter().all(|task| !task.folded));
    assert_eq!(plot.more, 3);

    let low = HistogramPanel::from_data_with_options(
        &data,
        &[],
        "",
        true,
        HistogramPanelOptions::default(),
    );
    let plot = low.plot.expect("a drawing");
    assert_eq!(plot.legend.iter().filter(|task| !task.folded).count(), 4);
    assert_eq!(plot.more, 7);
}

#[test]
fn two_tasks_with_one_short_name_show_their_whole_ids() {
    let names = ["shop.send", "mail.send", "mail.sort"].map(str::to_owned);
    let (tasks, _) = shown_tasks(&running_tasks(&names), &[]);
    let names: BTreeSet<&str> = tasks.iter().map(|task| task.name.as_str()).collect();
    assert_eq!(names, BTreeSet::from(["mail.send", "shop.send", "sort"]));
}

#[test]
fn links_use_matching_status_scope_without_duplicate_invocation_ids() {
    let data = build_histogram(
        &[entry("i1", 0, InvocationStatus::Running, "task")],
        start(),
        start() + Duration::seconds(5),
        only(HistogramCategory::Running),
        Some(Duration::seconds(1)),
    );
    let list = panel(&data, &[], "/invocations").plot.expect("a drawing");
    assert_eq!(list.columns.len(), 5);
    let href = &list.columns[0].href;
    assert!(href.starts_with("/invocations?time_range=custom&"));
    assert!(href.contains("status_mode=history"));
    assert!(href.contains("status=Running"));
    assert!(href.contains("inv_ids=i1"));

    let scope = [("inv_ids".to_owned(), "scope-1".to_owned())];
    let timeline = panel(&data, &scope, "/invocations/timeline")
        .plot
        .expect("a drawing");
    assert!(timeline
        .columns
        .iter()
        .all(|column| column.href.contains("histogram_status=running")
            && column.href.matches("inv_ids=").count() == 1));
}

/// The list of runs shows exact statuses, the histogram groups of them: a link has to
/// name every status of its group, or the list shows fewer runs than the column.
#[test]
fn a_link_names_every_status_of_its_group() {
    for status in ALL_STATUSES {
        let Some(category) = category_for_status(*status) else {
            continue;
        };
        let names = exact_statuses(&only(category));
        let own = format!("{status:?}");
        assert!(names.split(',').any(|name| name == own), "{own}: {names}");
    }
}

#[test]
fn names_cannot_end_the_script_that_holds_the_data() {
    let name = "shop.</script><b>&amp;";
    let data = seconds(&[entry("i1", 0, InvocationStatus::Running, name)], 4);
    let json = panel(&data, &[], "/invocations").data_json;
    assert!(!json.contains('<') && !json.contains('&'));
    let read: serde_json::Value = serde_json::from_str(&json).expect("JSON");
    assert_eq!(read["tasks"][0]["id"], name);
}

#[test]
fn a_known_task_has_one_colour_whatever_else_runs() {
    let known: Vec<String> = (0..10).map(|index| format!("shop.task_{index}")).collect();
    let colour_of_three = |names: &[String]| {
        let (tasks, _) = shown_tasks(&running_tasks(names), &known);
        tasks
            .iter()
            .find(|task| task.id == known[3])
            .map(|task| task.colour)
    };
    assert_eq!(colour_of_three(&known[3..4]), Some(3));
    assert_eq!(colour_of_three(&known[2..9]), Some(3));
}
