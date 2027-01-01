use std::sync::Arc;

use chrono::TimeZone;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::bars::holds;
use super::*;
use crate::runs::{RunIdentity, Segment, WaitReason};

/// Milliseconds after noon. The window is 60 s, so 1 % of a track is 600 ms and one
/// pixel about 55 ms.
fn at(ms: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap() + Duration::milliseconds(ms)
}

fn runs_at(slot: &str, start: i64, end: i64, outcome: Outcome) -> Segment {
    Segment {
        activity: Activity::Runs(outcome),
        start: at(start),
        end: at(end),
        slot: Some(slot.to_owned()),
    }
}

fn waits_for(reason: WaitReason, start: i64, end: i64) -> Segment {
    Segment {
        activity: Activity::Waits(reason),
        start: at(start),
        end: at(end),
        slot: None,
    }
}

fn queue(start: i64, end: i64) -> Segment {
    waits_for(WaitReason::Queue("default".to_owned()), start, end)
}

fn run(id: &str, task: &str, state: RunState, segments: Vec<Segment>) -> Run {
    let first = segments.first().map_or(at(0), |segment| segment.start);
    let last = segments.last().map_or(at(0), |segment| segment.end);
    Run {
        id: id.to_owned(),
        identity: Arc::new(RunIdentity {
            task_id: format!("python::shop.{task}"),
            call_id: format!("python::shop.{task}:{id}"),
            parent: None,
            workflow: None,
        }),
        history: Vec::new(),
        gap: None,
        segments,
        state,
        since: last,
        submitted: first,
        attempts: 1,
        recovered: 0,
        rate_wait: None,
    }
}

fn done(id: &str, slot: &str, start: i64, end: i64) -> Run {
    let segments = vec![runs_at(slot, start, end, Outcome::Done)];
    run(id, "send_receipt", RunState::Done, segments)
}

fn worker(pid: u32, state: WorkerState, last_seen: i64, slots: &[(&str, bool)]) -> Worker {
    Worker {
        id: format!("worker-{pid}"),
        host: "web-1".to_owned(),
        pid,
        language: "python".to_owned(),
        slots: slots
            .iter()
            .map(|(id, lent)| Slot {
                id: (*id).to_owned(),
                lent: *lent,
                runs: 1,
            })
            .collect(),
        runs: 1,
        last_seen: Some(at(last_seen)),
        state,
        cut_off: 0,
    }
}

fn window(runs: Vec<Run>, workers: Vec<Worker>) -> RunWindow {
    let slot_worker = workers
        .iter()
        .enumerate()
        .flat_map(|(index, worker)| {
            worker
                .slots
                .iter()
                .map(|slot| slot.id.clone())
                .chain([worker.id.clone()])
                .map(move |id| (id, index))
        })
        .collect();
    RunWindow {
        range: TimeRange::fixed(at(0), at(60_000)),
        runs,
        workers,
        cut_at: None,
        more_open: 0,
        slot_worker,
    }
}

fn scope<'a>() -> Scope<'a> {
    Scope {
        selected: None,
        filtered: false,
        all_reachable: false,
        query: "",
        dead_after: 16,
        service: &[],
        events: &[],
        trigger_runs: &[],
    }
}

/// One worker that answers, with the slot `s1`.
fn one_slot(runs: Vec<Run>) -> RunWindow {
    window(
        runs,
        vec![worker(1, WorkerState::Answers, 60_000, &[("s1", false)])],
    )
}

#[test]
fn many_short_runs_become_few_bars() {
    let runs = (0..5_000)
        .map(|index| done(&format!("r{index}"), "s1", index * 12, index * 12 + 10))
        .collect();
    let layout = layout(&one_slot(runs), &scope());
    let bars = &layout.groups[0].rows[0].bars;
    assert_eq!(bars.len(), 1);
    assert!(bars[0]
        .title
        .starts_with("5000 short runs\nsend_receipt 5000\n"));
    assert_eq!(bars[0].class, "b-done many");
    assert!(bars[0].href.contains("time_range=custom"), "it zooms in");
    assert!(bars[0].run.is_empty());
    assert!(layout.groups[0].about.contains("5000 runs"));
}

#[test]
fn bars_join_only_when_they_are_short_and_close() {
    let layout = layout(
        &one_slot(vec![
            done("a", "s1", 1_000, 1_050),
            done("b", "s1", 1_150, 1_200),
            // Far enough to be seen apart.
            done("c", "s1", 2_000, 2_050),
            // Long enough to be seen, though it touches the next one.
            done("d", "s1", 3_000, 9_000),
            done("e", "s1", 9_000, 9_010),
        ]),
        &scope(),
    );
    let runs: Vec<(&str, &str)> = layout.groups[0].rows[0]
        .bars
        .iter()
        .map(|bar| (bar.run.as_str(), bar.text.as_str()))
        .collect();
    assert_eq!(
        runs,
        [("", ""), ("c", ""), ("d", "send_receipt"), ("e", "")]
    );
}

#[test]
fn a_name_stands_in_its_bar_only_when_it_fits_whole() {
    // A track is 1100 px wide: 9 % are 99 px, and a character has 6.3 px.
    assert!(holds(9.0, "send_receipt"));
    assert!(!holds(8.0, "send_receipt"));
    assert!(holds(8.0, "send"));
    // One percent of the window is 600 ms.
    let layout = layout(
        &one_slot(vec![
            done("long", "s1", 1_000, 8_000),
            done("short", "s1", 9_000, 12_000),
        ]),
        &scope(),
    );
    let bars = &layout.groups[0].rows[0].bars;
    assert_eq!(bars[0].text, "send_receipt");
    assert_eq!(bars[1].text, "", "a name is never cut");
}

#[test]
fn the_tip_of_a_failed_attempt_has_the_first_line_of_its_error() {
    let mut run = run(
        "r",
        "fetch_rates",
        RunState::Failed,
        vec![runs_at("s1", 1_000, 9_000, Outcome::Failed)],
    );
    let mut last = change("r", InvocationStatus::Failed, Some("s1"), 9_000);
    last.message = Some("\nConnectionError: reset\nat line 3".to_owned());
    run.history = vec![last];
    let layout = layout(&one_slot(vec![run]), &scope());
    let title = &layout.groups[0].rows[0].bars[0].title;
    assert!(title.ends_with("\nConnectionError: reset"), "{title}");
}

#[test]
fn the_legend_names_the_bars_that_are_no_status() {
    let layout = layout(&after_a_death(), &scope());
    let legend: Vec<(&str, usize)> = layout
        .legend
        .iter()
        .map(|entry| (entry.word, entry.runs))
        .collect();
    assert_eq!(legend, [("Cut off", 2)]);
}

#[test]
fn a_mark_without_room_is_moved_and_keeps_its_place() {
    let failed = |id: &str, end: i64| {
        run(
            id,
            "import_row",
            RunState::Failed,
            vec![runs_at("s1", end - 10, end, Outcome::Failed)],
        )
    };
    // Dead at 30 s, and a failure 0.5 s later: less than the width of the mark.
    let mut window = after_a_death();
    window.runs.push(failed("late", 30_500));
    let layout = layout(&window, &scope());
    let (dead, fail) = (&layout.marks[0], &layout.marks[1]);
    assert_eq!(dead.text, "✕");
    assert_eq!(dead.long, "✕ worker 1 died", "for a wider track");
    assert!((dead.left - dead.at).abs() < 1e-9);
    assert!(fail.left > fail.at, "it stands beside the first one");
}

#[test]
fn a_failure_among_short_runs_is_marked() {
    let failed = run(
        "b",
        "import_row",
        RunState::Failed,
        vec![runs_at("s1", 1_020, 1_030, Outcome::Failed)],
    );
    let layout = layout(
        &one_slot(vec![
            done("a", "s1", 1_000, 1_010),
            failed,
            done("c", "s1", 1_040, 1_050),
        ]),
        &scope(),
    );
    let bar = &layout.groups[0].rows[0].bars[0];
    assert_eq!(bar.class, "b-done many has-fail");
    assert!(bar.title.starts_with("3 short runs, 1 failed\n"));
}

#[test]
fn the_selected_run_stays_alone_and_its_parent_is_marked() {
    let mut child = done("child", "s1", 1_020, 1_030);
    child.identity = Arc::new(RunIdentity {
        task_id: "python::shop.price_order".to_owned(),
        call_id: "python::shop.price_order:1".to_owned(),
        parent: Some("parent".to_owned()),
        workflow: None,
    });
    let window = one_slot(vec![
        done("a", "s1", 1_000, 1_010),
        child,
        done("c", "s1", 1_040, 1_050),
        done("parent", "s1", 2_000, 5_000),
    ]);
    let layout = layout(
        &window,
        &Scope {
            selected: Some("child"),
            ..scope()
        },
    );
    let bars = &layout.groups[0].rows[0].bars;
    let classes: Vec<(&str, &str, bool)> = bars
        .iter()
        .map(|bar| (bar.run.as_str(), bar.class.as_str(), bar.reachable))
        .collect();
    assert_eq!(
        classes,
        [
            ("a", "b-done", false),
            ("child", "b-done sel", true),
            ("c", "b-done", false),
            ("parent", "b-done par", true),
        ]
    );
    assert_eq!(layout.runs.len(), 1);
    assert!(layout.runs[0].selected);
}

#[test]
fn a_moment_between_taken_and_started_is_not_drawn() {
    let taken = |start, end| Segment {
        activity: Activity::Taken,
        start: at(start),
        end: at(end),
        slot: Some("s1".to_owned()),
    };
    let window = one_slot(vec![
        run(
            "quick",
            "send",
            RunState::Done,
            vec![
                taken(1_000, 1_002),
                runs_at("s1", 1_002, 4_000, Outcome::Done),
            ],
        ),
        run(
            "slow",
            "send",
            RunState::Done,
            vec![
                taken(5_000, 8_000),
                runs_at("s1", 8_000, 9_000, Outcome::Done),
            ],
        ),
    ]);
    let layout = layout(&window, &scope());
    let states: Vec<&str> = layout.groups[0].rows[0]
        .bars
        .iter()
        .map(|bar| bar.state)
        .collect();
    assert_eq!(states, ["Success", "Pending", "Success"]);
}

/// Worker 1 died at 30 s with two runs; the first went on at worker 2.
fn after_a_death() -> RunWindow {
    let silent = |slot: &str| Segment {
        activity: Activity::Silent,
        start: at(30_000),
        end: at(46_000),
        slot: Some(slot.to_owned()),
    };
    window(
        vec![
            run(
                "a",
                "charge_card",
                RunState::Done,
                vec![
                    runs_at("s1", 20_000, 30_000, Outcome::CutOff),
                    silent("s1"),
                    queue(46_000, 47_000),
                    runs_at("s3", 47_000, 50_000, Outcome::Done),
                ],
            ),
            run(
                "b",
                "charge_card",
                RunState::Waiting(WaitReason::Queue("default".to_owned())),
                vec![
                    runs_at("s2", 25_000, 30_000, Outcome::CutOff),
                    silent("s2"),
                    queue(46_000, 60_000),
                ],
            ),
        ],
        vec![
            worker(
                1,
                WorkerState::Died,
                30_000,
                &[("s1", false), ("s2", false)],
            ),
            worker(2, WorkerState::Answers, 60_000, &[("s3", false)]),
        ],
    )
}

#[test]
fn a_dead_worker_stops_at_its_last_sign_of_life() {
    let layout = layout(&after_a_death(), &scope());
    let dead = &layout.groups[0];
    assert_eq!(
        (dead.state, dead.state_class),
        ("no sign of life", "s-fail")
    );
    assert_eq!(dead.hatched_from, Some(50.0));
    for row in &dead.rows {
        assert_eq!(row.cross, Some(50.0));
        assert_eq!(row.bars.len(), 1, "the silent part is hatched, not a bar");
        assert_eq!(row.bars[0].class, "b-cut");
        assert!(row.bars[0].left + row.bars[0].width <= 50.001);
    }
    assert_eq!(
        dead.story.as_ref().unwrap().text,
        "last sign of life 12:00:30.000 UTC, counted as dead after 16.0 s; \
         of its 2 runs 1 went on at other workers, 1 wait to start again"
    );
    assert_eq!(layout.marks.len(), 1);
    assert_eq!(layout.marks[0].text, "✕ worker 1 died");
    assert_eq!(layout.marks[0].class, "ev-dead");

    let alive = &layout.groups[1];
    assert_eq!(alive.state, "answers");
    assert!(alive.hatched_from.is_none() && alive.story.is_none());
}

#[test]
fn a_filtered_page_does_not_tell_what_became_of_runs_it_does_not_show() {
    let window = after_a_death();
    let layout = layout(
        &window,
        &Scope {
            filtered: true,
            ..scope()
        },
    );
    let story = &layout.groups[0].story.as_ref().unwrap().text;
    assert!(story.ends_with("counted as dead after 16.0 s"), "{story}");
}

#[test]
fn lent_slots_share_rows() {
    let slots = [("s1", false), ("l1", true), ("l2", true), ("l3", true)];
    let window = window(
        vec![
            done("a", "s1", 0, 30_000),
            done("b", "l1", 1_000, 5_000),
            done("c", "l2", 2_000, 6_000),
            done("d", "l3", 7_000, 9_000),
        ],
        vec![worker(1, WorkerState::Answers, 60_000, &slots)],
    );
    let layout = layout(&window, &scope());
    let rows: Vec<(&str, usize)> = layout.groups[0]
        .rows
        .iter()
        .map(|row| (row.words.as_str(), row.bars.len()))
        .collect();
    assert_eq!(rows, [("", 1), ("lent slots", 2), ("lent slot", 1),]);
    let group = &layout.groups[0];
    assert_eq!(group.about, "python, 1 slot, 4 runs");
    assert_eq!(
        (
            group.language.as_str(),
            group.slots.as_str(),
            group.runs.as_str()
        ),
        ("python", "1 slot", "4 runs")
    );
}

#[test]
fn a_process_with_a_slot_per_run_gets_as_many_rows_as_it_used() {
    let ids: Vec<String> = (0..100).map(|index| format!("t{index}")).collect();
    let slots: Vec<(&str, bool)> = ids.iter().map(|id| (id.as_str(), false)).collect();
    let runs = (0_i64..100)
        .zip(&ids)
        .map(|(index, slot)| done(&format!("r{index}"), slot, index * 500, index * 500 + 900))
        .collect();
    let window = window(runs, vec![worker(1, WorkerState::Answers, 60_000, &slots)]);
    let layout = layout(&window, &scope());
    let rows = &layout.groups[0].rows;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].words, "100 slots, at most 2 at once");
}

#[test]
fn runs_without_a_worker_get_a_row_when_the_page_is_filtered() {
    let waiting = |index: usize| {
        run(
            &format!("r{index}"),
            "resize_image",
            RunState::Waiting(WaitReason::Queue("default".to_owned())),
            vec![queue(1_000, 60_000)],
        )
    };
    let window = one_slot((0..20).map(waiting).collect());
    assert!(layout(&window, &scope()).runs.is_empty());
    let filtered = layout(
        &window,
        &Scope {
            filtered: true,
            ..scope()
        },
    );
    assert_eq!((filtered.runs.len(), filtered.more_runs), (12, 8));
    assert_eq!(filtered.runs[0].bars[0].run, "r0");
    assert_eq!(filtered.runs[0].bars[0].state, "Waiting");
    assert!(filtered.groups.is_empty(), "no worker had one of them");
}

#[test]
fn failures_at_the_same_time_are_one_mark() {
    let failed = |id: &str, end: i64| {
        run(
            id,
            "import_row",
            RunState::Failed,
            vec![runs_at("s1", end - 10, end, Outcome::Failed)],
        )
    };
    let layout = layout(
        &one_slot(vec![
            failed("a", 10_000),
            failed("b", 10_200),
            failed("c", 40_000),
        ]),
        &scope(),
    );
    let marks: Vec<(&str, &str)> = layout
        .marks
        .iter()
        .map(|mark| (mark.text.as_str(), mark.class.as_str()))
        .collect();
    assert_eq!(marks, [("! 2", "ev-fail"), ("! 1", "ev-fail")]);
    assert!(layout.marks[0]
        .href
        .starts_with("/invocations?status=Failed&"));
    assert_eq!(layout.marks[1].href, "/invocations/c");
}

#[test]
fn recovered_runs_are_counted_once() {
    let entry = |id: &str, status, ms| {
        let mut record = InvocationStatusRecord::new(status, Some(RunnerId::from("s2")));
        record.timestamp = at(ms);
        InvocationHistory::new(InvocationId::from(id), record, None)
    };
    let mut window = after_a_death();
    for run in &mut window.runs {
        run.history = vec![
            entry(&run.id, InvocationStatus::RunningRecovery, 46_000),
            entry(&run.id, InvocationStatus::Rerouted, 46_001),
        ];
    }
    let layout = layout(&window, &scope());
    let marks: Vec<&str> = layout.marks.iter().map(|mark| mark.text.as_str()).collect();
    assert_eq!(marks, ["✕ worker 1 died", "↻ 2 runs recovered"]);
}

#[test]
fn only_the_longest_lines_get_a_row() {
    // Reason `n` has a line of `n + 1` runs, all at the same time.
    let runs = (0..15_usize)
        .flat_map(|reason| (0..=reason).map(move |index| (reason, index)))
        .map(|(reason, index)| {
            run(
                &format!("r{reason}-{index}"),
                "sync_orders",
                RunState::Waiting(WaitReason::RateLimit(None)),
                vec![waits_for(
                    WaitReason::RateLimit(Some(format!("customer {reason:02}"))),
                    1_000,
                    60_000,
                )],
            )
        })
        .collect();
    let waits = waits(&one_slot(runs), false);
    assert_eq!((waits.reasons.len(), waits.more), (MAX_REASONS, 3));
    assert_eq!(waits.reasons[0].what, "sync_orders, customer 03");
    assert_eq!(waits.reasons[0].kind, "Rate limit");
    assert_eq!(waits.reasons[11].peak, 15);
    assert_eq!((waits.all.peak, waits.all.now), (120, 120));
    assert_eq!(waits.all.what, "peak 120 at 12:00:01");
    assert!(waits.reasons.iter().all(|row| row.source.is_some()));
}

#[test]
fn busy_slots_are_a_share_of_the_slots_that_answer() {
    let slots = [("s1", false), ("s2", false), ("l1", true)];
    let window = window(
        vec![done("a", "s1", 0, 60_000)],
        vec![worker(1, WorkerState::Answers, 60_000, &slots)],
    );
    let waits = waits(&window, false);
    assert_eq!(waits.busy.limit, "of 2");
    assert_eq!(waits.busy.pieces[0].class, "u3");
    assert_eq!(waits.all.what, "nothing waited");
    assert!(waits.all.pieces.is_empty() && waits.reasons.is_empty());
}

#[test]
fn rounds_of_the_atomic_service_that_touch_are_one_mark() {
    let round = |runner: &str, start: i64, end: i64| AtomicServiceExecution {
        runner_id: runner.to_owned(),
        start: at(start),
        end: at(end),
    };
    let service = [
        round("worker-1", 1_000, 1_010),
        round("worker-1", 1_100, 1_110),
        round("worker-1", 30_000, 30_500),
        round("elsewhere", 5_000, 5_010),
        round("worker-1", 90_000, 90_010),
    ];
    let window = one_slot(Vec::new());
    let layout = layout(
        &window,
        &Scope {
            service: &service,
            ..scope()
        },
    );
    let marks = &layout.groups[0].service;
    assert_eq!(marks.len(), 2, "the one after the window is not drawn");
    assert_eq!(marks[0].href, "/atomic-service");
    assert!(marks[0].title.starts_with("2 rounds"));
    assert!(marks[1].title.starts_with("Atomic service, 500 ms"));
    assert_eq!(layout.other_service.len(), 1);
}

#[test]
fn zoom_goes_from_preset_to_preset_and_then_into_the_newest_half() {
    let now = at(60_000);
    let live = |index: usize| TimeRange {
        start: at(0),
        end: now,
        preset: Some(PRESETS[index].0.to_owned()),
    };
    let preset = |range: Option<TimeRange>| range.and_then(|range| range.preset);
    assert_eq!(
        preset(zoom(&live(1), true, now)).as_deref(),
        Some(PRESETS[2].0)
    );
    assert_eq!(
        preset(zoom(&live(1), false, now)).as_deref(),
        Some(PRESETS[0].0)
    );
    assert!(zoom(&live(PRESETS.len() - 1), true, now).is_none());
    let closer = zoom(&live(0), false, now).unwrap();
    assert_eq!((closer.start, closer.end), (at(30_000), at(60_000)));

    let fixed = TimeRange::fixed(at(10_000), at(30_000));
    let closer = zoom(&fixed, false, now).unwrap();
    assert_eq!((closer.start, closer.end), (at(15_000), at(25_000)));
    let wider = zoom(&fixed, true, at(35_000)).unwrap();
    assert_eq!(
        (wider.start, wider.end),
        (at(0), at(35_000)),
        "never into the future"
    );
}

#[test]
fn a_short_range_still_has_an_axis() {
    let mut window = one_slot(Vec::new());
    window.range = TimeRange::fixed(at(100), at(700));
    let layout = layout(&window, &scope());
    assert_eq!(layout.ticks.len(), 5);
    assert!(layout.ticks[0].label.contains('.'), "with milliseconds");
}

/// A status change of `run` at `ms`, made by `runner`.
fn change(run: &str, status: InvocationStatus, runner: Option<&str>, ms: i64) -> InvocationHistory {
    let mut record = InvocationStatusRecord::new(status, runner.map(RunnerId::from_string));
    record.timestamp = at(ms);
    InvocationHistory::new(InvocationId::from_string(run), record, None)
}

/// Row and status word of the points of a run.
fn points(layout: &Timeline, id: &str) -> Vec<(usize, &'static str)> {
    let run = layout.paths.runs.iter().find(|run| run.id == id).unwrap();
    run.points
        .iter()
        .map(|point| (point.0, layout.paths.statuses[point.2].0))
        .collect()
}

#[test]
fn the_points_of_a_run_lie_where_each_status_changed() {
    use InvocationStatus as S;
    let mut parent = done("parent", "s1", 1_000, 9_000);
    parent.history = vec![
        change("parent", S::Registered, None, 500),
        change("parent", S::Running, Some("s1"), 1_000),
        change("parent", S::Success, Some("s1"), 9_000),
    ];
    let mut child = done("child", "s2", 3_000, 5_000);
    child.identity = Arc::new(RunIdentity {
        parent: Some("parent".to_owned()),
        ..RunIdentity::clone(&child.identity)
    });
    child.history = vec![
        change("child", S::Registered, None, 2_000),
        change("child", S::Running, Some("s2"), 3_000),
        change("child", S::Rerouted, Some("worker-1"), 4_000),
        change("child", S::Failed, Some("s2"), 5_000),
    ];
    let window = window(
        vec![parent, child],
        vec![worker(
            1,
            WorkerState::Answers,
            60_000,
            &[("s1", false), ("s2", false)],
        )],
    );
    let layout = layout(&window, &scope());
    let head = layout.groups[0].row;
    let (first, second) = (layout.groups[0].rows[0].row, layout.groups[0].rows[1].row);
    assert_eq!(layout.callers, 1, "only the parent came from outside");
    assert_eq!(
        points(&layout, "parent"),
        [
            (path::CALLERS_ROW, "Registered"),
            (first, "Running"),
            (first, "Success")
        ]
    );
    // The child begins on the bar of its parent; the worker itself queued it again.
    assert_eq!(
        points(&layout, "child"),
        [
            (first, "Registered"),
            (second, "Running"),
            (head, "Rerouted"),
            (second, "Failed")
        ]
    );
    assert_eq!(layout.paths.runs[1].parent, Some(0));
    let legend: Vec<(&str, usize)> = layout
        .legend
        .iter()
        .map(|entry| (entry.word, entry.runs))
        .collect();
    assert_eq!(
        legend,
        [
            ("Registered", 2),
            ("Running", 2),
            ("Success", 1),
            ("Failed", 1),
            ("Rerouted", 1)
        ]
    );
}

#[test]
fn slots_that_share_rows_have_their_points_on_the_right_row() {
    // Two lent slots at the same time need two rows, the third fits in the first.
    let runs = [
        ("a", "l1", 0, 100),
        ("b", "l2", 50, 150),
        ("c", "l3", 200, 300),
    ];
    let runs = runs
        .into_iter()
        .map(|(id, slot, start, end)| {
            let mut run = done(id, slot, start * 100, end * 100);
            let running = InvocationStatus::Running;
            run.history = vec![change(id, running, Some(slot), start * 100)];
            run
        })
        .collect();
    let slots = [("s1", false), ("l1", true), ("l2", true), ("l3", true)];
    let window = window(runs, vec![worker(1, WorkerState::Answers, 60_000, &slots)]);
    let layout = layout(&window, &scope());
    let rows: Vec<usize> = layout.groups[0].rows.iter().map(|row| row.row).collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(points(&layout, "a"), [(rows[1], "Running")]);
    assert_eq!(points(&layout, "b"), [(rows[2], "Running")]);
    assert_eq!(points(&layout, "c"), [(rows[1], "Running")]);
}

#[test]
fn an_event_joins_the_run_that_emitted_it_and_the_run_it_started() {
    let mut order = done("order", "s1", 1_000, 5_000);
    order.history = vec![change(
        "order",
        InvocationStatus::Running,
        Some("s1"),
        1_000,
    )];
    let mut close = done("close", "s1", 7_000, 8_000);
    close.history = vec![change("close", InvocationStatus::Registered, None, 6_000)];
    let event: EventRecord = serde_json::from_value(serde_json::json!({
        "event_id": "e1", "event_code": "order.paid", "payload": null,
        "timestamp": at(3_000), "matched_condition_ids": [], "valid_condition_ids": [],
        "triggered_invocation_ids": ["close"], "emitted_by_invocation_id": "order",
        "emitted_by_task_id": null, "emitted_by_runner_id": null,
    }))
    .unwrap();
    let cause = |event: Option<&str>, run: Option<&str>| {
        serde_json::json!({
            "context_type": "event", "condition_id": "c", "valid_condition_id": "v",
            "event_id": event, "source_invocation_id": run, "context_summary": "",
        })
    };
    let fired: TriggerRunRecord = serde_json::from_value(serde_json::json!({
        "trigger_run_id": "t1", "trigger_id": "t", "task_id": "python::shop.close".parse::<TaskId>().unwrap(),
        "logic": "Or", "arguments": {}, "claimed_at": at(5_500), "executed_at": null,
        "participants": [cause(Some("e1"), None), cause(None, Some("order"))],
        "triggered_invocation_id": "close", "atomic_service_run_id": null,
        "atomic_service_runner_id": null,
    }))
    .unwrap();
    let window = one_slot(vec![order, close]);
    let layout = layout(
        &window,
        &Scope {
            events: &[event],
            trigger_runs: &[fired],
            ..scope()
        },
    );
    assert_eq!(layout.emitted[0].text, "◆ order.paid");
    assert_eq!(layout.emitted[0].href, "/events/e1");
    assert_eq!(
        layout.emitted[0].event, "e1",
        "a click opens it in the page"
    );
    let events: Vec<Option<&str>> = layout
        .paths
        .links
        .iter()
        .map(|link| link.event.as_deref())
        .collect();
    assert_eq!(events, [Some("e1"), Some("e1"), None]);
    assert!(layout.paths.has("trigger") && !layout.paths.has("other"));
    assert!(layout.emitted[0].title.contains("it started 1 run"));
    let ends = |run| at(run).timestamp_millis();
    let links: Vec<_> = layout
        .paths
        .links
        .iter()
        .map(|link| {
            (
                link.kind,
                link.from.at,
                link.from.run,
                link.to.at,
                link.to.run,
            )
        })
        .collect();
    assert_eq!(
        links,
        [
            ("emits", ends(3_000), Some(0), ends(3_000), None),
            ("event", ends(3_000), None, ends(6_000), Some(1)),
            ("trigger", ends(1_000), Some(0), ends(6_000), Some(1)),
        ]
    );
}

#[test]
fn a_name_cannot_end_the_script_with_the_points() {
    let mut run = run("r", "</script><b>", RunState::Done, Vec::new());
    run.history = vec![change("r", InvocationStatus::Registered, None, 0)];
    let json = layout(&one_slot(vec![run]), &scope()).paths.json();
    assert!(!json.contains('<'));
    assert!(json.contains("\\u003c/script>"));
}
