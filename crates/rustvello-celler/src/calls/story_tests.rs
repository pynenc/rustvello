use std::sync::Arc;

use rustvello_core::store_story::{Risk, StateLine, StoryKind};

use super::*;
use crate::memory::MemoryStore;

/// A moment in 2026, at the beginning of a block.
const START: i64 = 1_798_000_080 * SECOND;

fn card(name: &str) -> Card {
    Card {
        name: name.to_owned(),
        host: "keeper-1.example.org".to_owned(),
        pid: 7,
        folder: "/var/lib/celler".to_owned(),
        life: START,
    }
}

fn event(at: i64, text: &str) -> StoryEvent {
    StoryEvent {
        at: time(at),
        keeper: Some("a:7717".to_owned()),
        kind: StoryKind::OnMemory,
        risk: Risk::Watch,
        text: text.to_owned(),
        facts: vec![("bytes".to_owned(), "4096".to_owned())],
    }
}

fn span(from: i64, role: StoryRole, footing: Footing) -> Told {
    Told::Span {
        from,
        role,
        footing,
        epoch: 1,
    }
}

fn sample(at: i64, worst: u64) -> KeeperSample {
    KeeperSample {
        at: time(at),
        flush_micros: Some(1_000),
        worst_flush_micros: Some(worst),
        flushes: 10,
        calls: 100,
        memory_bytes: 80_000_000,
        memory_budget: 1 << 30,
        disk_bytes: 300_000_000,
        disk_free: Some(90_000_000_000),
        machine_free_permille: Some(412),
        ..KeeperSample::default()
    }
}

fn batch(by: Card, seen: i64, told: Vec<Told>) -> NoteStory {
    NoteStory {
        by: Some(by),
        seen,
        quiet_until: seen,
        told,
    }
}

/// One frame of a store at `now`.
fn tell(store: &MemoryStore, now: i64, call: &NoteStory) {
    let mut engine = store.engine();
    let times = Times {
        wall: now,
        store: now,
    };
    engine.begin(None, times);
    crate::calls::upkeep::due(&mut engine).unwrap();
    engine.upkeep(|tx| note(call, tx)).unwrap();
    let _ = engine.end();
}

fn story(store: &MemoryStore, from: i64, to: i64, now: i64) -> Page {
    let engine = store.engine();
    let app = engine.state.app(STORE_APP).unwrap();
    let max_events = 500;
    let page = gather(
        app,
        &ReadStory {
            from,
            to,
            max_events,
            max_samples: 0,
        },
        now,
    );
    page.unwrap().told_at(time(now), to)
}

fn roles(page: &Page) -> Vec<(StoryRole, i64, Option<i64>)> {
    let spans = page.keepers[0].track.spans.iter();
    spans
        .map(|span| (span.role, micros(span.from), span.to.map(micros)))
        .collect()
}

fn check(store: &MemoryStore) {
    let engine = store.engine();
    engine.state.audit().unwrap();
    assert_eq!(engine.state.recount(), engine.state.hash());
}

#[test]
fn a_batch_that_is_told_twice_counts_once() {
    let store = MemoryStore::new();
    let told = vec![
        span(START, StoryRole::Writer, Footing::Disk),
        Told::Event {
            no: 1,
            event: event(START + 5, "the disk is slow"),
        },
        Told::Event {
            no: 2,
            event: event(START + 5, "the disk is slow"),
        },
        Told::Sample(sample(START + 10 * SECOND, 5_000)),
    ];
    let call = batch(card("a:7717"), START + 11 * SECOND, told);
    tell(&store, START + 11 * SECOND, &call);
    let once = store.engine().state.hash();
    tell(&store, START + 12 * SECOND, &call);
    assert_eq!(store.engine().state.hash(), once);
    let page = story(&store, START, START + 20 * SECOND, START + 20 * SECOND);
    assert_eq!(page.events.len(), 2, "two of one moment are two");
    assert_eq!(page.events[0], event(START + 5, "the disk is slow"));
    assert_eq!(roles(&page), [(StoryRole::Writer, START, None)]);
    check(&store);
}

#[test]
fn spans_have_no_gaps_and_a_silent_keeper_is_away_since_its_last_word() {
    let store = MemoryStore::new();
    let told = vec![
        span(START, StoryRole::Starting, Footing::Nothing),
        span(START + 100, StoryRole::Writer, Footing::Disk),
        span(START + 200, StoryRole::Writer, Footing::Memory),
    ];
    let seen = START + 60 * SECOND;
    tell(&store, seen, &batch(card("a:7717"), seen, told));
    let from = START + 150;
    let page = story(&store, from, seen, seen + SILENT);
    assert_eq!(
        roles(&page),
        [
            (StoryRole::Writer, START + 100, Some(START + 200)),
            (StoryRole::Writer, START + 200, None),
        ],
        "the one that began before the range is in it"
    );
    let page = story(&store, from, seen + HOUR, seen + SILENT + 1);
    assert_eq!(roles(&page)[2], (StoryRole::Away, seen, None));
    // The next process of the same keeper comes much later.
    let life = seen + HOUR;
    let next = Card {
        life,
        ..card("a:7717")
    };
    let told = vec![span(life, StoryRole::Starting, Footing::Nothing)];
    tell(&store, life, &batch(next, life, told));
    let page = story(&store, seen - 1, life, life);
    assert_eq!(
        roles(&page)[1..],
        [
            (StoryRole::Away, seen, Some(life)),
            (StoryRole::Starting, life, None),
        ]
    );
    check(&store);
}

#[tokio::test]
async fn thinned_samples_keep_the_worst_flush() {
    let store = Arc::new(MemoryStore::new());
    // Samples are kept to the millisecond.
    let now = Utc::now().timestamp_millis() * 1_000;
    let start = now - 400 * 10 * SECOND;
    let by = Card {
        life: start,
        ..card("a:7717")
    };
    let mut told = vec![span(start, StoryRole::Writer, Footing::Disk)];
    for n in 0..400 {
        let worst = if n == 123 { 900_000 } else { 2_000 };
        told.push(Told::Sample(sample(start + n * 10 * SECOND, worst)));
    }
    for part in told.chunks(BATCH) {
        tell(&store, now, &batch(by.clone(), now, part.to_vec()));
    }
    let link = Link::here(Arc::<MemoryStore>::clone(&store), "shop");
    let mut query = StoryQuery::new(time(start - HOUR), time(now));
    query.max_samples = 20;
    // On a slow disk each question waits for a flush.
    let first = ReadStory {
        from: micros(query.from),
        to: micros(query.to),
        max_events: 1,
        max_samples: 20,
    };
    let first = link.store_call(first).await.unwrap().unwrap();
    assert!(!first.samples.is_empty() && first.rest.is_none());
    let answer = read(&link, &query).await.unwrap().unwrap();
    let samples = &answer.keepers[0].samples;
    assert!((10..=20).contains(&samples.len()), "{}", samples.len());
    let worst = samples
        .iter()
        .filter_map(|sample| sample.worst_flush_micros);
    assert_eq!(worst.filter(|worst| *worst == 900_000).count(), 1);
    assert_eq!(
        samples.iter().map(|sample| sample.flushes).sum::<u64>(),
        4_000
    );
    assert!(samples.is_sorted_by_key(|sample| sample.at));
}

/// A long time comes with more than one answer, and each sample counts once.
#[tokio::test]
async fn samples_that_do_not_come_with_the_diary_come_after_it() {
    let store = Arc::new(MemoryStore::new());
    let now = Utc::now().timestamp_millis() * 1_000;
    let count = BLOCKS_WITH_IT as i64 + 20;
    let start = now - count * BLOCK;
    let by = Card {
        life: start,
        ..card("a:7717")
    };
    let mut told = vec![span(start, StoryRole::Writer, Footing::Disk)];
    told.extend((0..count).map(|n| Told::Sample(sample(start + n * BLOCK, 2_000))));
    for part in told.chunks(BATCH) {
        tell(&store, now, &batch(by.clone(), now, part.to_vec()));
    }
    let link = Link::here(Arc::<MemoryStore>::clone(&store), "shop");
    let mut query = StoryQuery::new(time(start), time(now));
    query.max_samples = 50;
    let answer = read(&link, &query).await.unwrap().unwrap();
    let samples = answer.keepers[0].samples.iter();
    let one = sample(0, 0).flushes;
    let flushes = samples.map(|sample| sample.flushes).sum::<u64>();
    assert_eq!(flushes, one * count as u64);
}

/// The writer can be away when somebody looks: the diary knows what each keeper said last.
#[tokio::test]
async fn the_last_state_of_a_keeper_is_in_its_diary() {
    let store = Arc::new(MemoryStore::new());
    let now = Utc::now().timestamp_millis() * 1_000;
    let start = now - 60 * SECOND;
    let by = Card {
        life: start,
        ..card("a:7717")
    };
    let line = |text: &str, risk| StateLine {
        text: text.to_owned(),
        what_to_do: "Look at its disk.".to_owned(),
        risk,
    };
    let slow = line("IN MEMORY: the disk is slow", Risk::Watch);
    let damage = line(&"DAMAGE ".repeat(100), Risk::High);
    let said = [vec![damage], vec![slow.clone()], vec![], vec![slow.clone()]];
    let mut told = vec![span(start, StoryRole::Writer, Footing::Memory)];
    for (n, lines) in said.iter().enumerate() {
        told.push(Told::Sample(KeeperSample {
            lines: lines.clone(),
            ..sample(start + n as i64 * 10 * SECOND, 2_000)
        }));
    }
    tell(&store, now, &batch(by, now, told));
    let link = Link::here(Arc::<MemoryStore>::clone(&store), "shop");
    let ask = |max_samples| {
        let mut query = StoryQuery::new(time(start), time(now));
        query.max_samples = max_samples;
        let link = link.clone();
        async move {
            read(&link, &query)
                .await
                .unwrap()
                .unwrap()
                .keepers
                .remove(0)
        }
    };
    let keeper = ask(600).await;
    let lines = |n: usize| &keeper.samples[n].lines;
    assert_eq!(lines(0)[0].risk, Risk::High);
    assert_eq!(lines(0)[0].text.len(), TEXT, "long texts are cut");
    assert_eq!((lines(1), lines(2)), (&said[1], &said[2]));
    assert_eq!(keeper.lines, std::slice::from_ref(&slow));
    assert_eq!(
        ask(1).await.lines,
        [slow],
        "also when samples are thinned out"
    );
    check(&store);
}

#[tokio::test]
async fn a_store_without_a_keeper_has_no_diary() {
    let link = Link::here(Arc::new(MemoryStore::new()), "shop");
    let query = StoryQuery::new(time(START), time(START + HOUR));
    assert_eq!(read(&link, &query).await.unwrap(), None);
}

/// Three keepers that tell as much as they can for three days.
#[test]
fn a_full_diary_stays_small() {
    let store = MemoryStore::new();
    let names = ["a:7717", "b:7717", "c:7717"];
    let cards: Vec<Card> = names.iter().map(|name| card(name)).collect();
    let mut now = START;
    for block in 0..(3 * 24 * 30) {
        now = START + block * BLOCK;
        for by in &cards {
            let mut told: Vec<Told> = (0..12)
                .map(|n| Told::Sample(sample(now + n * 10 * SECOND, 2_000 + n as u64)))
                .collect();
            for n in 0..5 {
                let event = event(now + n, "The disk is slow: going on in memory.");
                told.push(Told::Event { no: 0, event });
                told.push(span(now + n, StoryRole::Writer, Footing::Memory));
            }
            tell(&store, now + BLOCK, &batch(by.clone(), now + BLOCK, told));
        }
    }
    check(&store);
    let engine = store.engine();
    let app = engine.state.app(STORE_APP).unwrap();
    let (events, spans) = (app.len::<Event>(), app.len::<Span>());
    assert!((17_000..20_000).contains(&events), "{events} events");
    assert!((17_000..20_000).contains(&spans), "{spans} spans");
    let first = app.all::<Block>().next().unwrap();
    assert!(first.from >= now - KEPT - HOUR - 2 * BLOCK);
    assert!(first.from <= now - KEPT + HOUR);
    // What a row costs besides its bytes: its key, its place in the tree, and what
    // the allocator rounds up.
    let mut bytes = 0;
    app.each_row(|_, row| bytes += row.len() + 80);
    assert!(bytes < 10_000_000, "{bytes} bytes");
}

#[test]
fn keepers_with_a_new_address_each_time_do_not_pile_up() {
    let store = MemoryStore::new();
    for n in 0..300 {
        let now = START + n * SECOND;
        let by = card(&format!("127.0.0.1:{}", 40_000 + n));
        let told = vec![span(now, StoryRole::Writer, Footing::Disk)];
        tell(&store, now, &batch(by, now, told));
    }
    let engine = store.engine();
    let app = engine.state.app(STORE_APP).unwrap();
    assert!(app.len::<Keeper>() <= KEEPERS + 1);
    assert_eq!(app.len::<Span>(), app.len::<Keeper>());
    assert!(app.index().story.keepers.contains_key("127.0.0.1:40299"));
}

/// One that never came back leaves the page when its samples are gone too.
#[test]
fn a_keeper_that_is_away_for_days_is_not_shown_any_more() {
    let store = MemoryStore::new();
    let told = vec![span(START, StoryRole::Writer, Footing::Disk)];
    tell(&store, START, &batch(card("a:7717"), START, told));
    let shown = |from: i64| story(&store, from, from + HOUR, from + HOUR).keepers.len();
    assert_eq!(shown(START + KEPT), 1);
    assert_eq!(shown(START + KEPT + 1), 0);
}

#[test]
fn a_worker_tells_events_and_nothing_else() {
    let store = MemoryStore::new();
    let mut care = event(START, "moved the writer");
    care.kind = StoryKind::Care;
    care.keeper = None;
    let mut call = batch(card("a:7717"), START, Vec::new());
    call.by = None;
    call.told = vec![
        Told::Event {
            no: 1,
            event: care.clone(),
        },
        Told::Sample(sample(START, 1)),
    ];
    tell(&store, START, &call);
    let told = vec![span(START, StoryRole::Writer, Footing::Disk)];
    tell(&store, START, &batch(card("a:7717"), START, told));
    assert_eq!(story(&store, START, START, START).events, [care]);
    let engine = store.engine();
    let app = engine.state.app(STORE_APP).unwrap();
    assert_eq!(app.len::<Block>(), 0);
}
