use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use rustvello_core::store_story::{StoreStory, StoryQuery};

use super::*;
use crate::id::micros;
use crate::keeper::status::{PlaceStatus, StoreStatus};
use crate::memory::MemoryStore;
use crate::net::server::Place;
use crate::net::AdminAsk;

const SECOND: i64 = 1_000_000;

/// Clocks that a test moves.
#[derive(Default)]
struct Hand(AtomicI64);

impl Hand {
    fn at(wall: i64) -> Arc<Self> {
        Arc::new(Self(AtomicI64::new(wall)))
    }
    fn clocks(self: &Arc<Self>) -> Clocks {
        let hand = Arc::clone(self);
        Arc::new(move || {
            let wall = hand.0.load(Ordering::Relaxed);
            let steady = wall as u64;
            Moment { steady, wall }
        })
    }
    fn wait(&self, seconds: i64) {
        self.0.fetch_add(seconds * SECOND, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct Heard {
    events: Mutex<Vec<StoreEvent>>,
    gauges: Mutex<Vec<StoreGauges>>,
}

impl EventEmitter for Heard {
    fn on_store_event(&self, event: &StoreEvent) {
        self.events.lock().push(event.clone());
    }
    fn on_store_gauges(&self, gauges: &StoreGauges) {
        self.gauges.lock().push(gauges.clone());
    }
}

fn place(id: &str) -> PlaceStatus {
    PlaceStatus {
        id: id.to_owned(),
        address: format!("{id}:7717"),
        kind: "keeper".to_owned(),
        ..PlaceStatus::default()
    }
}

fn page(role: KeeperRole, places: &[&str]) -> KeeperStatus {
    KeeperStatus {
        address: "a:7717".to_owned(),
        id: "a".to_owned(),
        role,
        lines: vec![Line::Ok],
        epoch: 3,
        places: places.iter().map(|id| place(id)).collect(),
        referee: "a file".to_owned(),
        store_id: "store-1".to_owned(),
        store: StoreStatus::default(),
        ..KeeperStatus::default()
    }
}

fn in_memory(bytes: u64) -> Vec<Line> {
    vec![Line::InMemory {
        bytes,
        why: "a flush takes 4 s".to_owned(),
    }]
}

fn diary(hand: &Arc<Hand>, out: Option<Arc<dyn EventEmitter>>) -> Arc<Diary> {
    Diary::new("a:7717", Path::new("/var/lib/celler"), hand.clocks(), out)
}

fn told(diary: &Diary) -> Vec<Told> {
    let book = diary.book.lock();
    book.entries.iter().map(|(_, told)| told.clone()).collect()
}

#[test]
fn every_event_goes_out_once_and_the_footing_follows_the_lines() {
    let hand = Hand::at(1_798_000_000 * SECOND);
    let heard = Arc::new(Heard::default());
    let out: Arc<dyn EventEmitter> = Arc::<Heard>::clone(&heard);
    let diary = diary(&hand, Some(out));
    let mut now = page(KeeperRole::Writer, &["a", "b"]);
    let look = |now: &KeeperStatus| {
        hand.wait(1);
        diary.look(now, 0);
    };
    look(&now);
    look(&now);
    now.lines = in_memory(4_096);
    look(&now);
    now.lines = in_memory(9_000);
    look(&now);
    now.lines = in_memory(5_000);
    look(&now);
    // One look without the line is not the end of it.
    now.lines = vec![Line::Ok];
    look(&now);
    now.lines = in_memory(100);
    look(&now);
    now.lines = vec![Line::OneCopy];
    now.places = vec![place("a")];
    look(&now);
    look(&now);
    now.lines = vec![Line::Ok];
    look(&now);
    look(&now);

    let events = heard.events.lock();
    let kinds: Vec<StoryKind> = events.iter().map(|event| event.event.kind).collect();
    assert_eq!(
        kinds,
        [
            StoryKind::KeeperStarted,
            StoryKind::WriterChanged,
            StoryKind::OnMemory,
            StoryKind::DiskBack,
            StoryKind::OneCopy,
            StoryKind::KeeperUnlisted,
            StoryKind::Reconciled,
            StoryKind::CopiesBack,
        ]
    );
    let on_memory = &events[2];
    assert_eq!(on_memory.footing, Footing::Memory);
    assert_eq!(on_memory.event.risk, Risk::Watch, "b has everything too");
    assert_eq!(on_memory.source.store, "store-1");
    assert!(on_memory.event.facts.contains(&fact("bytes", 4_096)));
    assert_eq!(events[5].event.keeper.as_deref(), Some("b:7717"));
    assert!(events[6].event.facts.contains(&fact("most_bytes", 9_000)));
    // The diary of the store gets the same ones.
    let told = told(&diary);
    let in_diary = told.iter().filter_map(|told| match told {
        Told::Event { event, .. } => Some(event.kind),
        _ => None,
    });
    assert_eq!(in_diary.collect::<Vec<_>>(), kinds);
    let footings = told.iter().filter_map(|told| match told {
        Told::Span { footing, .. } => Some(*footing),
        _ => None,
    });
    assert_eq!(
        footings.collect::<Vec<_>>(),
        [
            Footing::Nothing,
            Footing::Disk,
            Footing::Memory,
            Footing::CatchingUp,
            Footing::Disk,
        ]
    );
    let gauges = heard.gauges.lock();
    assert_eq!(
        gauges.last().map(|gauges| gauges.footing),
        Some(Footing::Disk)
    );
    let numbers = diary.numbers();
    assert_eq!(numbers.footing, Some(0));
    assert!(numbers.events.contains(&("on_memory", 1)));
}

/// A page that was asked for before a change arrives after it.
#[test]
fn what_a_keeper_says_of_itself_stands_against_an_older_page() {
    let hand = Hand::at(1_798_000_000 * SECOND);
    let diary = diary(&hand, None);
    let old = page(KeeperRole::Writer, &["a"]);
    let spans = |diary: &Diary| {
        let told = told(diary).into_iter().filter_map(|told| match told {
            Told::Span { role, .. } => Some(role),
            _ => None,
        });
        told.collect::<Vec<_>>()
    };
    diary.look(&old, 0);
    diary.now(StoryRole::Copy, Footing::Disk, 4);
    hand.wait(1);
    diary.look(&old, 0);
    let first = [StoryRole::Starting, StoryRole::Writer, StoryRole::Copy];
    assert_eq!(spans(&diary), first);
    // A page of now, not of then: it is what it says.
    hand.wait(1);
    diary.look(&old, 0);
    assert_eq!(spans(&diary)[3..], [StoryRole::Writer]);
}

#[test]
fn a_sample_and_the_page_have_every_line_with_its_risk() {
    let hand = Hand::at(1_798_000_000 * SECOND);
    let diary = diary(&hand, None);
    let mut now = page(KeeperRole::Writer, &["a", "b"]);
    now.lines = in_memory(4_096);
    let fails = Line::OwnWorkFails {
        work: "a snapshot".to_owned(),
        why: "no room".to_owned(),
    };
    now.lines.push(fails.clone());
    diary.look(&now, 0);
    let mut samples = told(&diary).into_iter().filter_map(|told| match told {
        Told::Sample(sample) => Some(sample.lines),
        _ => None,
    });
    let lines = samples.next_back().unwrap();
    assert_eq!(lines, page_of(&now).lines);
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[1].text, fails.to_string());
    assert_eq!(lines[1].what_to_do, fails.what_to_do());
    let risks = |lines: &[StateLine]| lines.iter().map(|line| line.risk).collect::<Vec<_>>();
    assert_eq!(risks(&lines), [Risk::Watch, Risk::Watch]);
    // Nobody else has what only its memory has.
    now.places.pop();
    assert_eq!(risks(&page_of(&now).lines), [Risk::High, Risk::Watch]);
    now.lines = vec![Line::Ok];
    assert_eq!(page_of(&now).lines, []);
}

#[test]
fn an_idle_store_gets_a_sample_every_five_minutes_and_a_used_one_every_ten_seconds() {
    let hand = Hand::at(1_798_000_000 * SECOND);
    let diary = diary(&hand, None);
    let mut now = page(KeeperRole::Writer, &["a"]);
    let samples = |diary: &Diary| {
        let samples = told(diary).into_iter().filter_map(|told| match told {
            Told::Sample(sample) => Some(sample),
            _ => None,
        });
        samples.collect::<Vec<_>>()
    };
    let mut noted = 0;
    for second in 0..3_600 {
        hand.wait(1);
        diary.look(&now, 0);
        // The small write that shows that one gets through.
        if second % 10 == 0 {
            now.store.calls_answered += 1;
            now.store.flushes += 1;
            now.store.flush_micros += 900;
        }
        // Its own words are a call and a flush too.
        let written = diary.book.lock().written;
        if written > noted {
            noted = written;
            now.store.calls_answered += 1;
            now.store.flushes += 1;
            now.store.flush_micros += 900;
        }
    }
    let idle = samples(&diary);
    assert!((12..=13).contains(&idle.len()), "{} samples", idle.len());
    let (call, _) = diary.book.lock().batch((diary.clocks)()).unwrap();
    assert!(
        call.quiet_until > call.seen,
        "it says that it will be silent"
    );

    for second in 0..60 {
        hand.wait(1);
        now.store.calls_answered += 50;
        now.store.flushes += 20;
        now.store.flush_micros += 20 * 1_000;
        diary.look(&now, if second == 30 { 700_000 } else { 1_500 });
    }
    let busy = samples(&diary).split_off(idle.len());
    assert!((5..=7).contains(&busy.len()), "{} samples", busy.len());
    let worst = busy.iter().filter_map(|sample| sample.worst_flush_micros);
    assert_eq!(worst.max(), Some(700_000));
    assert_eq!(
        busy.last().and_then(|sample| sample.flush_micros),
        Some(1_000)
    );
}

/// Otherwise the Store page shows a damage up to five minutes late.
#[test]
fn a_new_state_line_is_in_a_sample_at_once_and_its_numbers_are_no_news() {
    let hand = Hand::at(1_798_000_000 * SECOND);
    let diary = diary(&hand, None);
    let mut now = page(KeeperRole::Writer, &["a", "b"]);
    // How many lines each new sample has, after some looks, one each second.
    let mut seen = 0;
    let mut look = |now: &KeeperStatus, seconds: usize| {
        for _ in 0..seconds {
            hand.wait(1);
            diary.look(now, 0);
        }
        let samples = told(&diary).into_iter().filter_map(|told| match told {
            Told::Sample(sample) => Some(sample.lines.len()),
            _ => None,
        });
        let new: Vec<usize> = samples.skip(seen).collect();
        seen += new.len();
        new
    };
    let missing = |files: u32| Line::Damage {
        what: format!("{files} files are not in this folder"),
    };
    let slow = |address: &str, takes_ms: u64| Line::SlowCopy {
        address: address.to_owned(),
        takes_ms,
        others_ms: 3,
        listed: true,
    };
    look(&now, 65);
    now.lines = vec![missing(20)];
    assert_eq!(look(&now, 1), [1]);
    for files in 1..20 {
        now.lines = vec![missing(20 - files)];
        assert!(look(&now, 1).is_empty(), "only the number is another one");
    }
    now.lines.push(slow("b:7717", 900));
    assert_eq!(look(&now, 1), [2]);
    now.lines[1] = slow("b:7717", 700);
    assert!(look(&now, 5).is_empty());
    now.lines[1] = slow("c:7717", 700);
    assert_eq!(look(&now, 1), [2], "another copy");
    now.lines = vec![Line::Ok];
    assert_eq!(look(&now, 5), [0], "the end is told too, a moment later");
    // One that comes and goes does not fill the diary.
    let mut samples = 0;
    for second in 0..30 {
        now.lines = vec![[Line::Ok, Line::RefereeAway][second % 2].clone()];
        samples += look(&now, 1).len();
    }
    assert!((1..=10).contains(&samples), "{samples} samples");
}

#[test]
fn what_nobody_takes_is_bounded_and_keeps_the_worst_and_the_newest() {
    let hand = Hand::at(1_798_000_000 * SECOND);
    let diary = diary(&hand, None);
    for n in 0..3 * MOST as i64 {
        hand.wait(10);
        let worst = if n == 5_000 { 900_000 } else { 1_000 };
        diary.sample(KeeperSample {
            at: time((diary.clocks)().wall),
            worst_flush_micros: Some(worst),
            ..KeeperSample::default()
        });
    }
    let text = "The disk is slow.".to_owned();
    diary.event(StoryKind::OnMemory, Risk::High, text, Vec::new());
    let told = told(&diary);
    assert!(told.len() <= MOST);
    assert!(matches!(told.last(), Some(Told::Event { event, .. }) if event.risk == Risk::High));
    let worst = told.iter().filter_map(|told| match told {
        Told::Sample(sample) => sample.worst_flush_micros,
        _ => None,
    });
    assert_eq!(worst.max(), Some(900_000));
}

/// A keeper that knows no writer for a while.
struct Fake {
    store: Arc<MemoryStore>,
    writes: AtomicBool,
}

#[async_trait::async_trait]
impl Served for Fake {
    fn store(&self) -> Option<[u8; 16]> {
        None
    }
    fn keeper(&self) -> [u8; 16] {
        [0; 16]
    }
    fn turn(&self, _copy: bool) -> Turn {
        if !self.writes.load(Ordering::Relaxed) {
            return Turn::Nobody("the writer is away".to_owned());
        }
        Turn::Here {
            door: Arc::<MemoryStore>::clone(&self.store),
            age_ms: None,
        }
    }
    fn place(&self) -> Option<Place> {
        None
    }
    fn status(&self) -> KeeperStatus {
        page(KeeperRole::Writer, &["a"])
    }
    fn admin(&self, _ask: AdminAsk) -> RustvelloResult<String> {
        Err(ask_again("not here"))
    }
}

async fn story(store: &Arc<MemoryStore>, from: i64) -> StoreStory {
    let link = Link::here(Arc::<MemoryStore>::clone(store), "shop");
    let query = StoryQuery::new(time(from), chrono::Utc::now());
    let story = crate::calls::story::read(&link, &query).await;
    story.unwrap().expect("a keeper told something")
}

#[tokio::test]
async fn what_happened_while_the_writer_was_away_arrives_later_with_its_true_time() {
    let begin = chrono::Utc::now().timestamp_micros() - 600 * SECOND;
    let hand = Hand::at(begin);
    let diary = diary(&hand, None);
    let fake = Arc::new(Fake {
        store: Arc::new(MemoryStore::new()),
        writes: AtomicBool::new(false),
    });
    let served: Arc<dyn Served> = Arc::<Fake>::clone(&fake);
    let gone = CancellationToken::new();
    diary.start(&served, Secret::default(), &Handle::current(), &gone);
    hand.wait(100);
    let text = "The referee does not answer.".to_owned();
    diary.event(StoryKind::RefereeAway, Risk::Watch, text, Vec::new());
    hand.wait(400);
    let sent = diary.sent.notified();
    assert!(!told(&diary).is_empty());
    fake.writes.store(true, Ordering::Relaxed);
    tokio::time::timeout(Duration::from_secs(20), sent)
        .await
        .expect("it is sent when there is a writer");
    let answer = story(&fake.store, begin).await;
    let event = answer
        .events
        .iter()
        .find(|event| event.kind == StoryKind::RefereeAway)
        .unwrap();
    assert_eq!(micros(event.at), begin + 100 * SECOND);
    assert_eq!(event.keeper.as_deref(), Some("a:7717"));
    assert_eq!(micros(answer.keepers[0].spans[0].from), begin);

    // The last words of a keeper are there when it has closed its diary.
    diary.close().await;
    let answer = story(&fake.store, begin).await;
    let last = answer.keepers[0].spans.last().unwrap();
    assert_eq!((last.role, last.to), (StoryRole::Stopped, None));
    let last = answer.events.last().unwrap();
    assert_eq!(last.kind, StoryKind::KeeperStopped);
    gone.cancel();
}

#[tokio::test]
async fn a_keeper_that_stops_on_memory_says_where_the_rest_is() {
    for (places, risk) in [(&["a"][..], Risk::High), (&["a", "b"], Risk::Watch)] {
        let hand = Hand::at(1_798_000_000 * SECOND);
        let heard = Arc::new(Heard::default());
        let out: Arc<dyn EventEmitter> = Arc::<Heard>::clone(&heard);
        let diary = diary(&hand, Some(out));
        let mut now = page(KeeperRole::Writer, places);
        diary.look(&now, 0);
        hand.wait(1);
        now.lines = in_memory(4_096);
        diary.look(&now, 0);
        diary.close().await;
        let events = heard.events.lock();
        let last = &events.last().unwrap().event;
        assert_eq!((last.kind, last.risk), (StoryKind::KeeperStopped, risk));
        assert!(last.text.contains("memory of its machine"), "{}", last.text);
    }
}
