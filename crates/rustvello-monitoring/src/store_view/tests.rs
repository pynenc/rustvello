use chrono::{Duration, TimeZone};
use rustvello_core::store_story::{KeeperPage, KeeperSpan, KeeperTrack, StateLine, StoryEvent};

use super::words::short_names;
use super::*;

const DISK: Footing = Footing::Disk;
const MEMORY: Footing = Footing::Memory;

/// Seconds after noon. The usual range here is 900 s, so 1 % of a track is 9 s and one
/// pixel about 0.8 s.
fn at(seconds: f64) -> At {
    Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap()
        + Duration::milliseconds((seconds * 1000.0) as i64)
}

fn range(from: f64, to: f64) -> TimeRange {
    TimeRange::fixed(at(from), at(to))
}

fn span(from: f64, to: Option<f64>, role: StoryRole, footing: Footing, epoch: u64) -> KeeperSpan {
    KeeperSpan {
        from: at(from),
        to: to.map(at),
        role,
        footing,
        epoch,
    }
}

fn keeper(number: usize, spans: Vec<KeeperSpan>) -> KeeperTrack {
    KeeperTrack {
        name: format!("keeper-{number}.example.org:7717"),
        host: format!("keeper-{number}.example.org"),
        pid: Some(100),
        folder: "/data".to_owned(),
        spans,
        samples: Vec::new(),
        lines: Vec::new(),
    }
}

/// A keeper that was one thing from the beginning on, and still is.
fn always(number: usize, role: StoryRole, footing: Footing) -> KeeperTrack {
    keeper(number, vec![span(0.0, None, role, footing, 4)])
}

fn event(seconds: f64, kind: StoryKind, risk: Risk) -> StoryEvent {
    StoryEvent {
        at: at(seconds),
        keeper: None,
        kind,
        risk,
        text: "Something happened.".to_owned(),
        facts: Vec::new(),
    }
}

fn story(until: f64, keepers: Vec<KeeperTrack>, events: Vec<StoryEvent>) -> StoreStory {
    StoreStory {
        store: "Celler".to_owned(),
        at: at(until),
        keepers,
        events,
        cut: false,
    }
}

/// Class, left and right of each band in tenths of a percent.
fn places(bands: &[Band]) -> Vec<(&str, i64, i64)> {
    let tenths = |percent: f64| (percent * 10.0).round() as i64;
    bands
        .iter()
        .map(|b| (b.class.as_str(), tenths(b.left), tenths(b.left + b.width)))
        .collect()
}

#[test]
fn a_silent_time_is_drawn_and_what_goes_on_ends_at_the_moment_of_the_diary() {
    let spans = vec![
        span(0.0, Some(90.0), StoryRole::Writer, DISK, 4),
        span(180.0, None, StoryRole::Copy, DISK, 5),
    ];
    let picture = picture(
        &story(450.0, vec![keeper(1, spans)], Vec::new()),
        &range(0.0, 900.0),
        &[],
    );
    assert_eq!(
        places(&picture.lanes[0].bands),
        [
            ("r-writer f-disk", 0, 100),
            ("r-away f-nothing", 100, 200),
            ("r-copy f-disk", 200, 500),
        ]
    );
    assert_eq!(picture.lanes[0].role, "copy");
    // Nobody wrote since the writer was gone.
    let shade = &picture.shades[0];
    assert_eq!(shade.class, "no-writer");
    assert!((shade.left - 10.0).abs() < 0.01 && (shade.width - 40.0).abs() < 0.01);
}

#[test]
fn what_is_outside_of_the_time_is_cut_or_left_out() {
    let spans = vec![
        span(0.0, Some(50.0), StoryRole::Starting, Footing::Nothing, 4),
        span(50.0, Some(150.0), StoryRole::Copy, DISK, 4),
        span(150.0, Some(900.0), StoryRole::Writer, DISK, 5),
    ];
    let events = vec![
        event(50.0, StoryKind::KeeperListed, Risk::None),
        event(250.0, StoryKind::OnMemory, Risk::Watch),
    ];
    let story = story(900.0, vec![keeper(1, spans)], events);
    let picture = picture(&story, &range(100.0, 200.0), &[]);
    assert_eq!(
        places(&picture.lanes[0].bands),
        [("r-copy f-disk", 0, 500), ("r-writer f-disk", 500, 1000)]
    );
    assert!(picture.signs.is_empty());
    assert!(picture.lines.is_empty());

    // A diary that ends before the time begins has nothing to draw.
    let early = super::picture(&story, &range(2_000.0, 2_900.0), &[]);
    assert!(early.lanes[0].bands.is_empty());
}

#[test]
fn a_line_leads_from_the_old_writer_to_the_new_one() {
    let two = |old_until: f64| {
        let old = vec![
            span(0.0, Some(old_until), StoryRole::Writer, DISK, 4),
            span(old_until, None, StoryRole::Copy, DISK, 5),
        ];
        let new = vec![
            span(0.0, Some(270.0), StoryRole::Copy, DISK, 4),
            span(270.0, None, StoryRole::Writer, DISK, 5),
        ];
        let keepers = vec![keeper(1, old), keeper(2, new)];
        picture(&story(900.0, keepers, Vec::new()), &range(0.0, 900.0), &[])
    };

    let after_a_gap = two(261.0);
    assert_eq!(after_a_gap.moves.len(), 1);
    let step = &after_a_gap.moves[0];
    assert_eq!(step.path(), "M29.000 11L30.000 59");
    assert!(step.goes_down());
    assert!(step.title.starts_with("keeper-2 took over from keeper-1\n"));
    assert!(step.title.ends_with("epoch 5, 9.00 s without a writer"));
    assert_eq!(after_a_gap.shades.len(), 1);

    // The old one heard only later that it is over. The line does not go back in time.
    let at_once = two(275.0);
    let step = &at_once.moves[0];
    assert_eq!(step.path(), "M30.000 11L30.000 59");
    assert!(step.title.ends_with("without a gap"));
    assert!(at_once.shades.is_empty());
}

#[test]
fn many_short_bands_become_few_that_show_the_worst() {
    // Half a second each, which is less than a pixel.
    let mut spans = vec![span(0.0, Some(100.0), StoryRole::Copy, DISK, 4)];
    for n in 0..100 {
        let from = 100.0 + f64::from(n) * 0.5;
        let footing = if n % 2 == 0 { MEMORY } else { DISK };
        spans.push(span(from, Some(from + 0.5), StoryRole::Copy, footing, 4));
    }
    spans.push(span(150.0, None, StoryRole::Copy, Footing::CatchingUp, 4));
    let picture = picture(
        &story(900.0, vec![keeper(1, spans)], Vec::new()),
        &range(0.0, 900.0),
        &[],
    );
    let bands = &picture.lanes[0].bands;
    assert!(bands.len() < 25, "{} bands", bands.len());
    let joined = &bands[1..bands.len() - 1];
    assert!(joined.iter().all(|band| band.class == "r-copy f-memory"));
    assert!(joined[0].title.contains("changes in a short time"));
    for two in bands.windows(2) {
        assert!((two[0].left + two[0].width - two[1].left).abs() < 0.001);
    }
}

#[test]
fn events_that_are_close_are_one_sign_with_the_worst_shape() {
    let events = vec![
        event(90.0, StoryKind::KeeperStopped, Risk::Watch),
        event(92.0, StoryKind::OneCopy, Risk::High),
        event(94.0, StoryKind::SnapshotMade, Risk::None),
        event(450.0, StoryKind::Reconciled, Risk::None),
        event(600.0, StoryKind::Care, Risk::None),
    ];
    let story = story(900.0, vec![always(1, StoryRole::Writer, DISK)], events);
    let page = picture(&story, &range(0.0, 900.0), &[]);

    assert_eq!(page.signs.len(), 2);
    let sign = &page.signs[0];
    assert_eq!(
        (sign.short.as_str(), sign.class.as_str()),
        ("◔ 3", "k-high")
    );
    assert_eq!(sign.keys.split(' ').count(), 3);
    assert!((sign.at - 10.0).abs() < 0.001);
    // A click opens the newest of them, which is a row of the list.
    assert!(sign.key.starts_with("snapshot_made-"));
    let rows: Vec<&str> = page.lines.iter().map(|line| line.key.as_str()).collect();
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[4], sign.keys.split(' ').next().unwrap());
    assert!(rows.contains(&sign.key.as_str()));
    // Care has a lane of its own.
    assert_eq!(page.care.len(), 1);

    // The timeline leaves out what is not important.
    let group = group(&story, &range(0.0, 900.0), &[]);
    let shorts: Vec<&str> = group.signs.iter().map(|sign| sign.short.as_str()).collect();
    assert_eq!(shorts, ["◔ 2", "✓", "∗"]);
}

#[test]
fn a_chain_of_events_does_not_become_one_long_sign() {
    // Each is close to the one before, over 5 minutes.
    let events = (0..31)
        .map(|n| event(f64::from(n) * 10.0, StoryKind::OnMemory, Risk::Watch))
        .collect();
    let story = story(900.0, vec![always(1, StoryRole::Writer, DISK)], events);
    let picture = picture(&story, &range(0.0, 900.0), &[]);
    assert_eq!(picture.signs.len(), 6);
}

#[test]
fn events_of_one_moment_have_keys_of_their_own() {
    let events = vec![
        event(90.0, StoryKind::KeeperStopped, Risk::Watch),
        event(90.0, StoryKind::OneCopy, Risk::High),
        event(90.0, StoryKind::KeeperStopped, Risk::Watch),
    ];
    let story = story(900.0, vec![always(1, StoryRole::Writer, DISK)], events);
    let picture = picture(&story, &range(0.0, 900.0), &[]);
    let keys: std::collections::HashSet<&str> =
        picture.lines.iter().map(|line| line.key.as_str()).collect();
    assert_eq!(keys.len(), 3);
}

/// Risk, short words and sentence at the moment of the diary.
fn now_of(story: &StoreStory) -> (Risk, String, String) {
    let now = now::now(&Reading::new(story, &range(0.0, 900.0))).unwrap();
    (now.risk, now.stands, now.sentence)
}

#[test]
fn the_top_line_says_what_can_go_without_a_loss() {
    use StoryRole::{Away, Copy, Writer};
    let of = |is: &[(StoryRole, Footing)]| {
        let keepers = is
            .iter()
            .enumerate()
            .map(|(n, (role, footing))| always(n + 1, *role, *footing))
            .collect();
        now_of(&story(900.0, keepers, Vec::new()))
    };

    let (risk, stands, sentence) = of(&[(Writer, DISK), (Copy, DISK), (Copy, DISK)]);
    assert_eq!((risk, stands.as_str()), (Risk::None, "on 3 disks"));
    assert_eq!(
        sentence,
        "Everything answered now is on 3 disks. Losing any one keeper loses nothing."
    );

    let (risk, stands, sentence) = of(&[(Copy, DISK), (Writer, MEMORY), (Copy, DISK)]);
    assert_eq!(
        (risk, stands.as_str()),
        (Risk::Watch, "on 2 disks, 1 in memory")
    );
    assert_eq!(
        sentence,
        "Everything answered now is on 2 disks and 1 memory. Losing keeper-2 loses nothing."
    );

    let (risk, _, sentence) = of(&[(Writer, MEMORY), (Away, Footing::Nothing)]);
    assert_eq!(risk, Risk::High);
    assert!(sentence.starts_with("New answers are only in the memory of keeper-1."));
    assert!(sentence.ends_with("keeper-2 is away."));

    let (risk, _, sentence) = of(&[(Copy, DISK), (Copy, DISK)]);
    assert_eq!(risk, Risk::High);
    assert!(sentence.starts_with("Nobody writes"));

    // One keeper is what its owner chose, and its disk is well.
    let (risk, stands, _) = of(&[(Writer, DISK)]);
    assert_eq!((risk, stands.as_str()), (Risk::None, "on 1 disk"));
}

#[test]
fn a_copy_that_lags_far_behind_is_no_place() {
    let mut late = always(2, StoryRole::Copy, DISK);
    late.samples = vec![KeeperSample {
        at: at(890.0),
        behind: 12_000,
        ..KeeperSample::default()
    }];
    let keepers = vec![always(1, StoryRole::Writer, DISK), late];
    let (risk, stands, sentence) = now_of(&story(900.0, keepers, Vec::new()));
    assert_eq!((risk, stands.as_str()), (Risk::Watch, "on 1 disk"));
    assert!(sentence.ends_with("keeper-2 misses 12000 changes and does not count yet."));
}

fn line(risk: Risk, text: &str) -> StateLine {
    StateLine {
        text: text.to_owned(),
        what_to_do: "Read the log.".to_owned(),
        risk,
    }
}

/// Three good disks. The third keeper says `lines` from the 200th second on.
fn one_says(lines: &[StateLine]) -> Vec<KeeperTrack> {
    let mut third = always(3, StoryRole::Copy, DISK);
    third.samples = [100.0, 200.0, 300.0]
        .into_iter()
        .map(|seconds| KeeperSample {
            at: at(seconds),
            lines: if seconds < 200.0 {
                Vec::new()
            } else {
                lines.to_vec()
            },
            ..KeeperSample::default()
        })
        .collect();
    third.lines = lines.to_vec();
    vec![
        always(1, StoryRole::Writer, DISK),
        always(2, StoryRole::Copy, DISK),
        third,
    ]
}

#[test]
fn what_a_keeper_says_of_itself_is_a_risk_and_ends_the_promise() {
    let lines = [
        line(Risk::Watch, "REFEREE AWAY"),
        line(Risk::High, "DAMAGE: one file"),
    ];
    let told = story(400.0, one_says(&lines), Vec::new());
    let now = now::now(&Reading::new(&told, &range(0.0, 900.0))).unwrap();
    assert_eq!(now.risk, Risk::High);
    assert_eq!(
        now.sentence,
        "Everything answered now is on 3 disks. But keeper-3 reports trouble."
    );
    let says: Vec<(&str, &str)> = now
        .says
        .iter()
        .map(|said| (said.keeper.as_str(), said.text.as_str()))
        .collect();
    assert_eq!(
        says,
        [
            ("keeper-3", "DAMAGE: one file"),
            ("keeper-3", "REFEREE AWAY")
        ]
    );
    let since = now.facts.iter().find(|fact| fact.0 == "This risk since");
    assert!(since.unwrap().1.starts_with("12:03:20"), "{since:?}");
    let (risk, words) = glance(&told).unwrap();
    assert_eq!(risk, Risk::High);
    assert!(words.ends_with("DAMAGE: one file"), "{words}");

    // It works on something that is no trouble: the promise stays.
    let calm = story(400.0, one_says(&[line(Risk::None, "STARTING")]), Vec::new());
    let (risk, _, sentence) = now_of(&calm);
    assert_eq!(risk, Risk::None);
    assert!(sentence.ends_with("Losing any one keeper loses nothing."));

    // Nobody hears it any more: its old words do not count, that it is away does.
    let mut keepers = one_says(&lines);
    keepers[2].spans = vec![
        span(0.0, Some(350.0), StoryRole::Copy, DISK, 4),
        span(350.0, None, StoryRole::Away, Footing::Nothing, 4),
    ];
    let (risk, _, sentence) = now_of(&story(400.0, keepers, Vec::new()));
    assert_eq!(risk, Risk::Watch);
    assert!(!sentence.contains("trouble"), "{sentence}");
}

#[test]
fn keepers_that_are_asked_themselves_say_whether_somebody_writes() {
    let says = |number: usize, role: StoryRole, lines: Vec<StateLine>| KeeperPage {
        name: format!("keeper-{number}.example.org:7717"),
        role,
        lines,
    };
    let stopped = || vec![line(Risk::High, "STOPPED: no answer")];
    let away = |number: usize| says(number, StoryRole::Away, stopped());

    let nobody = own(&[away(1), says(2, StoryRole::Copy, Vec::new())]);
    assert_eq!(nobody.risk_class, "k-high");
    assert!(nobody.sentence.starts_with("Nobody writes"));
    assert_eq!(nobody.keepers[0].short, "keeper-1");
    assert_eq!(nobody.keepers[0].says[0].text, "STOPPED: no answer");

    let none = own(&[away(1), away(2)]);
    assert_eq!(none.risk_class, "k-high");
    assert!(none.sentence.starts_with("No keeper answers"));

    // The way from the monitor to the writer can be what is broken.
    let one_writes = own(&[says(1, StoryRole::Writer, Vec::new()), away(2)]);
    assert_eq!(
        (one_writes.risk, one_writes.risk_class),
        ("Not known", "k-unknown")
    );
    assert!(one_writes
        .sentence
        .starts_with("keeper-1 says that it writes"));

    assert_eq!(own(&[]).risk_class, "k-unknown");
}

#[test]
fn samples_become_flush_times_and_calls_per_second() {
    let mut writer = always(1, StoryRole::Writer, DISK);
    writer.samples = (0..=120)
        .map(|n| KeeperSample {
            at: at(f64::from(n) * 5.0),
            flush_micros: Some(800),
            worst_flush_micros: Some(if n == 60 { 800_000 } else { 900 }),
            calls: 60,
            ..KeeperSample::default()
        })
        .collect();
    let picture = picture(
        &story(600.0, vec![writer], Vec::new()),
        &range(0.0, 900.0),
        &[],
    );
    let lane = &picture.lanes[0];
    let peak = lane.peak.as_ref().unwrap();
    assert_eq!(peak.text, "800 ms");
    assert!((peak.at - 100.0 / 3.0).abs() < 0.01, "{}", peak.at);
    let levels: Vec<usize> = lane.heat.iter().map(|cell| cell.level).collect();
    assert_eq!(levels, [1, 5, 1]);
    // Nothing is drawn after the moment of the diary.
    let last = lane.heat.last().unwrap();
    assert!((last.left + last.width - 200.0 / 3.0).abs() < 0.01);
    assert!(lane.refuge.is_none(), "nothing was only in memory");
    assert_eq!(picture.calls.unwrap().peak.text, "12.0/s");
}

/// Also an area that lasts until the end: an open one is not filled to its base line.
#[test]
fn every_area_is_closed() {
    let frame = Frame::new(&range(0.0, 900.0), &story(900.0, Vec::new(), Vec::new()));
    for values in [
        vec![Some(1), Some(2), None],
        vec![None, Some(1), Some(2)],
        vec![Some(1), None, Some(2)],
    ] {
        let path = flow::refuge_area(&values, 2, &frame).unwrap().path;
        assert!(path.ends_with("V100Z"), "{path}");
        assert_eq!(
            path.matches('M').count(),
            path.matches('Z').count(),
            "{path}"
        );
    }
}

#[test]
fn care_belongs_to_the_turn_of_its_runner() {
    let mut named = event(100.0, StoryKind::Care, Risk::None);
    named.facts = vec![("by".to_owned(), "runner-1".to_owned())];
    let unnamed = event(101.0, StoryKind::Care, Risk::None);
    let story = story(900.0, Vec::new(), vec![named, unnamed]);
    let count = |by: &str, from: f64, to: f64| care_between(&story, by, at(from), at(to)).len();
    assert_eq!(count("runner-1", 99.0, 102.0), 2);
    assert_eq!(count("runner-2", 99.0, 102.0), 1);
    // The clock of its machine is two seconds ahead.
    assert_eq!(count("runner-1", 97.0, 98.0), 1);
    assert_eq!(count("runner-1", 200.0, 201.0), 0);
}

#[test]
fn short_names_differ_and_say_something() {
    let short = |names: &[&str]| short_names(names).join(" ");
    assert_eq!(
        short(&["keeper-1.example.org:7717", "keeper-2.example.org:7717"]),
        "keeper-1 keeper-2"
    );
    assert_eq!(
        short(&["web.a.example.org:7717", "web.b.example.org:7717"]),
        "web.a.example.org web.b.example.org"
    );
    assert_eq!(
        short(&["10.0.0.5:7717", "10.0.0.6:7717"]),
        "10.0.0.5 10.0.0.6"
    );
    assert_eq!(
        short(&["127.0.0.1:1", "127.0.0.1:2"]),
        "127.0.0.1:1 127.0.0.1:2"
    );
}

#[test]
fn one_machine_may_have_a_short_and_a_long_name() {
    assert!(same_host("web-1", "WEB-1.example.org"));
    assert!(same_host("web-1.example.org", "web-1"));
    assert!(!same_host("web-1.example.org", "web-1.example.net"));
    assert!(!same_host("web-1", "web-10"));
    assert!(!same_host("", ""));
}

#[test]
fn a_name_cannot_end_the_data_of_the_page() {
    let mut odd = always(1, StoryRole::Writer, DISK);
    odd.name = "</script><b>:1".to_owned();
    let picture = picture(
        &story(900.0, vec![odd], Vec::new()),
        &range(0.0, 900.0),
        &[],
    );
    assert!(!picture.json().contains('<'));
}
