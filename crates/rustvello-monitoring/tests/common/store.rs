//! A store that keeps a diary, without a store: the memory backend, and a story that
//! is written by hand. The pages of the monitor cannot tell it from a real one.
//!
//! [`bad_quarter`] is a quarter of an hour in which much goes wrong and nothing is
//! lost. Use it for tests, for pictures, and to see the pages:
//!
//! `KEEP_ALIVE=1 cargo test -p rustvello-monitoring --test pages
//! the_page_tells_a_bad_quarter -- --nocapture`

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use rustvello_core::state_backend::StateBackend;
use rustvello_core::store_story::{
    Footing, KeeperPage, KeeperSample, KeeperSpan, KeeperTrack, Risk, StateLine, StoreStory,
    StoryEvent, StoryKind, StoryQuery, StoryRole,
};

/// The addresses of the keepers in [`bad_quarter`].
pub const KEEPERS: [&str; 3] = [
    "keeper-1.example.org:7717",
    "keeper-2.example.org:7717",
    "keeper-3.example.org:7717",
];
/// The runner whose turn of the atomic service moved the writer.
pub const CARED_BY: &str = "runner-web-2";
/// How long the story is, and when in it that turn was, both in seconds.
pub const QUARTER: i64 = 900;
pub const CARED_AT: i64 = 300;

/// Seconds between two samples.
const PAUSE: i64 = 5;
/// The story of the keepers begins so long before its first event.
const QUIET: i64 = 1_200;

fn span(
    start: DateTime<Utc>,
    from: i64,
    to: Option<i64>,
    is: (StoryRole, Footing, u64),
) -> KeeperSpan {
    let at = |seconds| start + Duration::seconds(seconds);
    KeeperSpan {
        from: at(from),
        to: to.map(at),
        role: is.0,
        footing: is.1,
        epoch: is.2,
    }
}

/// The disk of the first keeper, which gets slow, stops and comes back. Usual and
/// longest flush in microseconds, and the bytes that only its memory has.
fn sick_disk(second: i64) -> (Option<u64>, Option<u64>, u64) {
    let grown = |from: i64| u64::try_from(second - from).unwrap_or(0);
    match second {
        ..=149 => (Some(900), Some(1_900), 0),
        150..=191 => (
            Some(4_000 + grown(150) * 3_000),
            Some(9_000 + grown(150) * 9_500),
            0,
        ),
        // A try now and then.
        192..=619 if second % 20 == 0 => (Some(1_240_000), Some(2_400_000), grown(192) * 90_000),
        192..=619 => (None, None, grown(192) * 90_000),
        620..=664 => (Some(12_000), Some(31_000), (45 - grown(620)) * 856_000),
        _ => (Some(1_100), Some(2_300), 0),
    }
}

/// A line of a status page.
pub fn line(risk: Risk, text: &str, what_to_do: &str) -> StateLine {
    StateLine {
        text: text.to_owned(),
        what_to_do: what_to_do.to_owned(),
        risk,
    }
}

/// What the status page of a keeper says at a second of the story.
fn lines(keeper: usize, second: i64) -> Vec<StateLine> {
    match (keeper, second) {
        (0, 192..=664) => vec![line(
            Risk::Watch,
            "IN MEMORY: a flush took longer than 400 ms",
            "Look at the disk.",
        )],
        (1, 422..=521) => vec![
            line(Risk::High, "ONE COPY", "Bring the lost keeper back."),
            line(
                Risk::Watch,
                "SLOWED: 400 submits per second",
                "Bring the lost keeper back.",
            ),
        ],
        _ => Vec::new(),
    }
}

fn samples(start: DateTime<Utc>, keeper: usize) -> Vec<KeeperSample> {
    (-60..=QUARTER)
        .step_by(PAUSE as usize)
        // The process of the third one is gone.
        .filter(|second| keeper != 2 || !(421..510).contains(second))
        .map(|second| {
            let is_writer = (keeper == 0 && second <= 300) || (keeper == 1 && second > 300);
            let wave = (second / PAUSE).rem_euclid(9) as u64;
            let usual = 700 + wave * 40;
            let (flush, worst, refuge) = match keeper {
                0 => sick_disk(second),
                _ => (Some(usual), Some(usual * 2), 0),
            };
            let calls = match (is_writer, second) {
                (false, _) => 200 + wave * 4,
                (true, 421..=521) => 430 + wave * 10,
                (true, _) => 900 + wave * 25,
            };
            KeeperSample {
                at: start + Duration::seconds(second),
                flush_micros: flush,
                worst_flush_micros: worst,
                flushes: flush.map_or(0, |_| 60 + wave),
                calls,
                memory_bytes: 210_000_000 + wave * 1_500_000,
                memory_budget: 1_000_000_000,
                disk_bytes: 1_800_000_000,
                disk_free: Some(64_000_000_000 - keeper as u64 * 9_000_000_000),
                refuge_bytes: refuge,
                behind: match (keeper, second) {
                    (2, 510..=521) => 12_400,
                    _ if is_writer => 0,
                    _ => wave % 3,
                },
                waiting_calls: if second == CARED_AT { 41 } else { 0 },
                machine_free_permille: Some(412),
                lines: lines(keeper, second),
            }
        })
        .collect()
}

/// Three keepers in the quarter of an hour that ends at `end`. The disk of the writer
/// gets slow and then stops, so the store goes on in memory; the atomic service gives
/// the writing to a keeper with a good disk; a third keeper is killed and comes back;
/// at last the disk is back and has everything again.
pub fn bad_quarter(end: DateTime<Utc>) -> StoreStory {
    use Footing::{CatchingUp, Disk, Memory, Nothing};
    use StoryRole::{Copy, Standby, Starting, Writer};

    let start = end - Duration::seconds(QUARTER);
    type Told = (i64, Option<i64>, (StoryRole, Footing, u64));
    let spans = |spans: &[Told]| {
        spans
            .iter()
            .map(|(from, to, is)| span(start, *from, *to, *is))
            .collect::<Vec<_>>()
    };
    let lanes = [
        spans(&[
            (-QUIET, Some(192), (Writer, Disk, 4)),
            (192, Some(300), (Writer, Memory, 4)),
            (300, Some(620), (Copy, Memory, 5)),
            (620, Some(665), (Copy, CatchingUp, 5)),
            (665, None, (Copy, Disk, 5)),
        ]),
        spans(&[
            (-QUIET, Some(302), (Copy, Disk, 4)),
            (302, None, (Writer, Disk, 5)),
        ]),
        spans(&[
            (-QUIET, Some(302), (Copy, Disk, 4)),
            (302, Some(420), (Copy, Disk, 5)),
            (510, Some(514), (Starting, Nothing, 5)),
            (514, Some(521), (Standby, Nothing, 5)),
            (521, None, (Copy, Disk, 5)),
        ]),
    ];
    let keepers = lanes
        .into_iter()
        .zip(KEEPERS)
        .enumerate()
        .map(|(keeper, (spans, name))| KeeperTrack {
            name: name.to_owned(),
            host: format!("keeper-{}.example.org", keeper + 1),
            pid: Some([4_120, 3_977, 5_208][keeper]),
            folder: "/var/lib/shop/store".to_owned(),
            spans,
            samples: samples(start, keeper),
            // `part_of` fills it.
            lines: Vec::new(),
        })
        .collect();

    let event = |second: i64,
                 keeper: Option<usize>,
                 kind: StoryKind,
                 risk: Risk,
                 text: &str,
                 facts: &[(&str, &str)]| StoryEvent {
        at: start + Duration::seconds(second),
        keeper: keeper.map(|keeper| KEEPERS[keeper].to_owned()),
        kind,
        risk,
        text: text.to_owned(),
        facts: facts
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
    };
    let events = vec![
        event(
            40,
            Some(0),
            StoryKind::SnapshotMade,
            Risk::None,
            "The whole state is in one file of 212 MB.",
            &[("bytes", "212 MB"), ("took", "840 ms")],
        ),
        event(
            192,
            Some(0),
            StoryKind::OnMemory,
            Risk::Watch,
            "A flush took longer than 400 ms: changes go to the memory of the machine now.",
            &[("flush", "408 ms"), ("limit", "400 ms"), ("epoch", "4")],
        ),
        event(
            CARED_AT,
            Some(1),
            StoryKind::Care,
            Risk::None,
            "Moved the writer to keeper-2, whose disk is fast.",
            &[
                ("by", CARED_BY),
                ("flush_before", "1.24 s"),
                ("flush_now", "820 µs"),
            ],
        ),
        event(
            302,
            Some(1),
            StoryKind::WriterChanged,
            Risk::None,
            "keeper-2 writes now, epoch 5.",
            &[
                ("epoch", "5"),
                ("without_writer", "2.0 s"),
                ("calls_waited", "41"),
            ],
        ),
        event(
            420,
            Some(2),
            StoryKind::KeeperStopped,
            Risk::Watch,
            "Nobody hears it any more.",
            &[("last_heard", "3.0 s ago")],
        ),
        event(
            422,
            None,
            StoryKind::OneCopy,
            Risk::High,
            "Only one disk has the newest changes; 2 are wanted.",
            &[("disks", "1"), ("wanted", "2")],
        ),
        event(
            423,
            None,
            StoryKind::SubmitsSlowed,
            Risk::Watch,
            "Submits wait up to 250 ms each.",
            &[("wait", "250 ms")],
        ),
        event(
            510,
            Some(2),
            StoryKind::KeeperStarted,
            Risk::None,
            "Started again on the same folder.",
            &[("pid", "5208"), ("read_in", "310 ms")],
        ),
        event(
            521,
            Some(2),
            StoryKind::KeeperListed,
            Risk::None,
            "It has everything and counts again.",
            &[("caught_up", "12400")],
        ),
        event(
            522,
            None,
            StoryKind::CopiesBack,
            Risk::None,
            "2 disks have all changes again.",
            &[("disks", "2")],
        ),
        event(
            523,
            None,
            StoryKind::SubmitsNormal,
            Risk::None,
            "Submits do not wait any more.",
            &[("slowed_for", "1 min 40 s")],
        ),
        event(
            620,
            Some(0),
            StoryKind::DiskBack,
            Risk::Watch,
            "The disk answers again and gets 38.5 MB that it missed.",
            &[("missed", "38.5 MB"), ("on_memory_for", "7 min 8 s")],
        ),
        event(
            665,
            Some(0),
            StoryKind::Reconciled,
            Risk::None,
            "Everything is on the disk again, read back and compared.",
            &[("written", "38.5 MB"), ("took", "45 s")],
        ),
    ];

    StoreStory {
        store: "Celler".to_owned(),
        at: end,
        keepers,
        events,
        cut: false,
    }
}

/// What a store answers that is asked for a part of its diary.
fn part_of(story: &StoreStory, query: &StoryQuery) -> StoreStory {
    let is_asked = |at: DateTime<Utc>| at >= query.from && at <= query.to;
    let mut part = story.clone();
    part.events.retain(|event| is_asked(event.at));
    for keeper in &mut part.keepers {
        keeper
            .spans
            .retain(|span| span.from <= query.to && span.to.is_none_or(|to| to >= query.from));
        keeper.samples.retain(|sample| is_asked(sample.at));
        keeper.lines = keeper
            .samples
            .last()
            .map(|sample| sample.lines.clone())
            .unwrap_or_default();
    }
    part
}

/// A state backend that tells a story, and is `inner` in everything else: `counted.rs`
/// hands the calls on.
pub struct WithStory {
    pub inner: Arc<dyn StateBackend>,
    pub story: StoreStory,
    /// What its keepers say when they are asked themselves.
    pub keepers: Option<Vec<KeeperPage>>,
    /// The writer is away: nobody gets an answer about the story.
    pub away: bool,
}

impl WithStory {
    pub(super) async fn tell(&self, query: &StoryQuery) -> StoreStory {
        if self.away {
            std::future::pending::<()>().await;
        }
        part_of(&self.story, query)
    }

    /// It counts nothing.
    pub(super) fn note<T>(&self, _: &str, _: &T) {}
}
