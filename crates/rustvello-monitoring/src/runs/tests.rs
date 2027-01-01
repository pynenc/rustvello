use std::collections::HashMap;

use chrono::{DateTime, Duration, TimeZone, Utc};
use rustvello_core::history_note::HistoryNote;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::{InvocationStatus as S, InvocationStatusRecord};

use super::model::{build_segments, state_of, LifeContext};
use super::*;

fn at(ms: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap() + Duration::milliseconds(ms)
}

fn entry(status: S, ms: i64, note: Option<HistoryNote>) -> InvocationHistory {
    let slot = matches!(status, S::Pending | S::Running).then(|| RunnerId::from("slot-1"));
    let mut record = InvocationStatusRecord::new(status, slot);
    record.timestamp = at(ms);
    InvocationHistory::new(
        InvocationId::from("run"),
        record,
        note.map(|note| note.to_string()),
    )
}

fn life(history: &[InvocationHistory], now: i64) -> (Vec<(Activity, i64, i64)>, RunState) {
    let last_seen = HashMap::from([("slot-1".to_owned(), at(5_000))]);
    let segments = build_segments(
        history,
        &LifeContext {
            now: at(now),
            queue: None,
            rate_wait: None,
            last_seen: &last_seen,
            dead_after: 16,
            gap: None,
        },
    );
    let state = state_of(history, &segments);
    let ms = |time: DateTime<Utc>| (time - at(0)).num_milliseconds();
    let segments = segments
        .into_iter()
        .map(|segment| (segment.activity, ms(segment.start), ms(segment.end)))
        .collect();
    (segments, state)
}

fn queue(name: &str) -> Activity {
    Activity::Waits(WaitReason::Queue(name.to_owned()))
}

#[test]
fn a_run_waits_in_its_queue_then_for_its_rate_then_runs() {
    let history = [
        entry(S::Registered, 0, Some(HistoryNote::Queue("media".into()))),
        entry(
            S::Pending,
            3_000,
            Some(HistoryNote::Rated {
                since: at(1_000),
                key: Some("customer 42".into()),
            }),
        ),
        entry(S::Running, 3_001, None),
        entry(S::Success, 4_000, None),
    ];
    let (segments, state) = life(&history, 10_000);
    assert_eq!(
        segments,
        [
            (queue("media"), 0, 1_000),
            (
                Activity::Waits(WaitReason::RateLimit(Some("customer 42".into()))),
                1_000,
                3_000
            ),
            (Activity::Taken, 3_000, 3_001),
            (Activity::Runs(Outcome::Done), 3_001, 4_000),
        ]
    );
    assert_eq!(state, RunState::Done);
}

#[test]
fn a_dead_worker_does_not_run_until_somebody_notices() {
    let history = [
        entry(S::Registered, 0, None),
        entry(S::Running, 1_000, None),
        entry(S::RunningRecovery, 21_000, None),
        entry(S::Rerouted, 21_000, None),
        entry(S::Running, 21_500, None),
        entry(S::Success, 22_000, None),
    ];
    let (segments, _) = life(&history, 30_000);
    assert!(segments.contains(&(Activity::Runs(Outcome::CutOff), 1_000, 5_000)));
    assert!(segments.contains(&(Activity::Silent, 5_000, 21_000)));

    // Nobody noticed yet: the status is still Running.
    let (segments, state) = life(&history[..2], 30_000);
    assert_eq!(
        segments[1..],
        [
            (Activity::Runs(Outcome::CutOff), 1_000, 5_000),
            (Activity::Silent, 5_000, 30_000)
        ]
    );
    assert_eq!(state, RunState::Running);

    // Silent for less than it takes to count as dead.
    let (segments, _) = life(&history[..2], 15_000);
    assert_eq!(
        segments[1..],
        [(Activity::Runs(Outcome::StillRuns), 1_000, 15_000)]
    );
}

#[test]
fn a_retry_says_which_kind_of_wait_it_is() {
    let retry = |note| {
        let history = [
            entry(S::Registered, 0, None),
            entry(S::Running, 0, None),
            entry(S::Retry, 1_000, note),
        ];
        let (segments, state) = life(&history, 9_000);
        (segments[1..].to_vec(), state)
    };
    let until = at(4_000);
    let (segments, state) = retry(Some(HistoryNote::Sleep {
        name: "pause".into(),
        until,
    }));
    assert_eq!(segments[0].0, Activity::Runs(Outcome::Suspended));
    assert_eq!(
        segments[1..],
        [
            (
                Activity::Waits(WaitReason::Sleep("pause".into())),
                1_000,
                4_000
            ),
            (queue("default"), 4_000, 9_000)
        ]
    );
    assert_eq!(
        state,
        RunState::Waiting(WaitReason::Queue("default".into()))
    );

    let signal = HistoryNote::Signal {
        name: "approval".into(),
        until: Some(until),
    };
    let (_, state) = retry(Some(signal));
    assert_eq!(
        state,
        RunState::Waiting(WaitReason::Signal("approval".into()))
    );

    let (segments, state) = retry(None);
    assert_eq!(segments[0].0, Activity::Runs(Outcome::WillRetry));
    assert_eq!(state, RunState::Waiting(WaitReason::NextAttempt));
}

fn range() -> TimeRange {
    TimeRange::fixed(at(0), at(120_000))
}

#[test]
fn a_strip_counts_exactly_and_joins_equal_neighbours() {
    // 40 at once in the first 10 s, 3 from then to the end, nobody lost at 10 s.
    let mut spans = vec![(at(0), at(10_000)); 37];
    spans.extend([(at(0), at(500_000)); 3]);
    let strip = Strip::new(&spans, &range());
    assert_eq!((strip.peak, strip.peak_at, strip.now), (40, at(0), 3));
    assert_eq!(strip.buckets[5], 40);
    assert_eq!(strip.buckets[60], 3);
    let pieces = strip.pieces();
    assert_eq!(
        pieces.iter().map(|piece| piece.level).collect::<Vec<_>>(),
        [5, 1]
    );
    let end = pieces[1].left + pieces[1].width;
    assert!((end - 100.0).abs() < 1e-6, "{end}");
    let labels: Vec<usize> = strip.labels(8).iter().map(|label| label.value).collect();
    assert_eq!(labels, [40, 3]);
}

#[test]
fn a_strip_sees_a_peak_shorter_than_a_bucket() {
    let strip = Strip::new(&[(at(50_100), at(50_200)); 7], &range());
    assert_eq!((strip.peak, strip.buckets[50], strip.now), (7, 7, 0));
    assert_eq!(strip.buckets[49], 0);
    assert_eq!(strip.buckets[51], 0);
    // One after another is one at a time.
    let strip = Strip::new(&[(at(0), at(1_000)), (at(1_000), at(2_000))], &range());
    assert_eq!(strip.peak, 1);
    assert_eq!(Strip::new(&[], &range()).pieces(), []);
}

#[test]
fn a_range_reads_presets_and_dates_and_writes_them_back() {
    let now = at(0);
    let parse = |time_range: &str, start: &str, end: &str| {
        let text = |value: &str| (!value.is_empty()).then(|| value.to_owned());
        TimeRange::parse(
            &RangeParams {
                time_range: text(time_range),
                start_date: text(start),
                end_date: text(end),
            },
            now,
        )
    };
    assert_eq!(parse("", "", "").query(), "time_range=15m");
    assert_eq!(parse("99y", "", "").query(), "time_range=15m");
    let hour = parse("1h", "", "");
    assert_eq!((hour.start, hour.is_live()), (at(-3_600_000), true));
    let fixed = parse("custom", "2026-01-01T11:00:00.5", "2026-01-01T11:30:00");
    assert_eq!(fixed.label(), "11:00:00 to 11:30:00 UTC, 1 Jan");
    assert!(!fixed.is_live());
    assert_eq!(
        fixed.query(),
        "time_range=custom&start_date=2026-01-01T11:00:00.500&end_date=2026-01-01T11:30:00.000"
    );
}

#[test]
fn durations_and_numbers_read_like_words() {
    for (seconds, expected) in [
        (0.0002, "<1 ms"),
        (0.34, "340 ms"),
        (0.9999, "1.00 s"),
        (7.481, "7.48 s"),
        (31.59, "31.6 s"),
        (59.97, "1 min"),
        (125.0, "2 min 5 s"),
        (9_540.0, "2 h 39 min"),
        (270_000.0, "3 d 3 h"),
    ] {
        assert_eq!(words::duration(seconds), expected, "{seconds}");
    }
    assert_eq!(words::percent(6, 496), "1.2 %");
    assert_eq!(words::percent(1, 10_000), "<0.1 %");
    assert_eq!(words::id("a8206c6a-efbd-ea59"), "a820…ea59");
    assert_eq!(words::task("python::shop.export_orders"), "export_orders");
    assert_eq!(words::quantile(&[1.0, 2.0, 3.0, 4.0], 0.5), Some(2.0));
    assert_eq!(words::quantile(&[], 0.5), None);
    let ticks = words::ticks(at(500), at(60_000), 7);
    assert_eq!((ticks[0], ticks.len()), (at(10_000), 6));
}
