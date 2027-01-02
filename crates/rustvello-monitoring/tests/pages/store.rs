//! The page of a store that keeps a diary, its lanes on the timeline, its mark in the
//! menu and its JSON: with a hand-written story ([`crate::common::store`]), and without one.

use std::sync::Arc;

use chrono::{DateTime, Duration, DurationRound, Utc};
use rustvello_core::store_story::{KeeperPage, Risk, StateLine, StoreStory, StoryKind, StoryRole};
use rustvello_proto::identifiers::RunnerId;

use crate::common::store::{bad_quarter, line, WithStory, CARED_AT, CARED_BY, KEEPERS, QUARTER};
use crate::common::{create_test_app, start_test_server, InProcess, TestAppSetup};

/// An app whose store tells `story`.
fn app_with(app_id: &str, story: StoreStory) -> TestAppSetup {
    let mut setup = create_test_app(app_id);
    let inner = Arc::clone(&setup.state_backend);
    setup.state_backend = Arc::new(WithStory {
        inner,
        story,
        keepers: None,
        away: false,
    });
    setup
}

/// Whole seconds, so that a time is the same in the story and in an address.
fn now() -> DateTime<Utc> {
    Utc::now().duration_trunc(Duration::seconds(1)).unwrap()
}

fn range(start: DateTime<Utc>, end: DateTime<Utc>) -> String {
    let written = |at: DateTime<Utc>| at.format("%Y-%m-%dT%H:%M:%S%.3f").to_string();
    format!(
        "time_range=custom&start_date={}&end_date={}",
        written(start),
        written(end)
    )
}

/// The first tag that has this text in it.
fn tag_with<'a>(body: &'a str, text: &str) -> &'a str {
    let at = body.find(text).unwrap_or_else(|| panic!("no {text}"));
    let start = body[..at].rfind('<').unwrap();
    let end = at + body[at..].find('>').unwrap();
    &body[start..=end]
}

/// The line of the store in the menu.
fn menu_entry(body: &str) -> &str {
    let at = body.find("data-menu-store").expect("the entry");
    let entry = &body[body[..at].rfind("<a ").unwrap()..];
    &entry[..entry.find("</a>").unwrap()]
}

fn assert_has(body: &str, texts: &[&str]) {
    for text in texts {
        assert!(body.contains(text), "no `{text}` in\n{body}");
    }
}

#[tokio::test]
async fn the_page_tells_a_bad_quarter() {
    let end = now();
    let start = end - Duration::seconds(QUARTER);
    let story = bad_quarter(end);
    let on_memory = story
        .events
        .iter()
        .find(|event| event.kind == StoryKind::OnMemory)
        .unwrap();
    let key = format!("on_memory-{}-0", on_memory.at.timestamp_micros());
    let server = start_test_server(app_with("test-store-page", story)).await;

    let body = server
        .page(&format!("/store?{}&event={key}", range(start, end)))
        .await;
    assert_has(
        &body,
        &[
            "Everything answered now is on 3 disks.",
            "keeper-2 took over from keeper-1",
            "2.00 s without a writer",
            "38.5 MB only in memory",
            "submits slowed</i>",
            "too few copies",
            "Moved the writer to keeper-2, whose disk is fast.",
            "What you can do",
        ],
    );
    for name in KEEPERS {
        assert!(tag_with(&body, &format!("data-keeper=\"{name}\"")).contains("data-lane="));
    }
    // The event of the address is open, and only that one.
    assert!(tag_with(&body, &format!("id=\"{key}\"")).ends_with(" open>"));
    let rows: Vec<&str> = body
        .split("<details ")
        .filter_map(|part| part.split('>').next())
        .filter(|tag| tag.contains("name=\"store-event\""))
        .collect();
    assert_eq!(rows.len(), 13);
    assert_eq!(rows.iter().filter(|tag| tag.ends_with(" open")).count(), 1);

    // In the middle of it, with the third keeper away.
    let middle = range(start, start + Duration::seconds(450));
    let body = server.page(&format!("/store?{middle}")).await;
    assert_has(
        &body,
        &[
            "At the end of this time:",
            "k-high\"></i>High risk</span>",
            "Everything answered now is on 1 disk and 1 memory.",
            "keeper-3 is away.",
            // And what the status pages say of it, with what to do.
            "<span>ONE COPY <span class=\"q\">Bring the lost keeper back.</span></span>",
        ],
    );

    server.finish().await;
}

/// Three good disks, and one of them has a damage: then nobody may promise that any
/// keeper can go.
#[tokio::test]
async fn a_damage_is_told_and_nothing_is_promised() {
    let mut story = bad_quarter(now());
    let last = story.keepers[2].samples.last_mut().unwrap();
    last.lines = vec![line(
        Risk::High,
        "DAMAGE: the check of one file is wrong",
        "Run `verify` on the folder.",
    )];
    let monitor = InProcess::new(vec![app_with("test-store-damage", story)]);

    let (status, body, _) = monitor.get("/store").await;
    assert_eq!(status, 200, "{body}");
    assert_has(
        &body,
        &[
            "k-high\"></i>High risk</span>",
            "Everything answered now is on 3 disks. But keeper-3 reports trouble.",
            "DAMAGE: the check of one file is wrong",
            "Run `verify` on the folder.",
        ],
    );
    assert!(!body.contains("Losing any one keeper"), "{body}");
    assert!(menu_entry(&body).contains("k-high"), "{body}");

    let path = "/store/keepers/keeper-3.example.org%3A7717/panel";
    let (status, body, _) = monitor.get(path).await;
    assert_eq!(status, 200, "{body}");
    assert_has(&body, &["What it says", "DAMAGE: the check of one file"]);
}

/// Nobody writes, so nobody can read the diary. The keepers still say what they know.
#[tokio::test(start_paused = true)]
async fn a_store_that_is_away_is_told_by_its_keepers() {
    let says = |keeper: usize, role: StoryRole, lines: Vec<StateLine>| KeeperPage {
        name: KEEPERS[keeper].to_owned(),
        role,
        lines,
    };
    let refused = line(Risk::High, "STOPPED: connection refused", "Start it again.");
    let alone = line(
        Risk::High,
        "NOTHING GETS THROUGH for 12 s: no second place answers",
        "Read the lines of the other keepers.",
    );
    let mut setup = create_test_app("test-store-away");
    setup.state_backend = Arc::new(WithStory {
        inner: Arc::clone(&setup.state_backend),
        story: bad_quarter(now()),
        keepers: Some(vec![
            says(0, StoryRole::Away, vec![refused]),
            says(1, StoryRole::Copy, vec![alone]),
            says(2, StoryRole::Copy, Vec::new()),
        ]),
        away: true,
    });
    let monitor = InProcess::new(vec![setup]);
    let limit = std::time::Duration::from_secs(2);

    let (status, body, took) = monitor.get("/store").await;
    assert_eq!(status, 200, "{body}");
    assert!(took <= limit, "/store took {took:?}");
    assert_has(
        &body,
        &[
            "The diary of the store could not be read: no answer in 1.6 s.",
            "data-refresh=\"5\"",
            "k-high\"></i>High risk</span>",
            "Nobody writes: calls to the store wait until a keeper takes over.",
            "STOPPED: connection refused",
            "NOTHING GETS THROUGH for 12 s: no second place answers",
            "Read the lines of the other keepers.",
            "says that all is well",
        ],
    );
    for name in KEEPERS {
        tag_with(&body, &format!("data-keeper=\"{name}\""));
    }

    let (status, body, took) = monitor.get("/api/store/story").await;
    assert_eq!(status, 503, "{body}");
    assert!(took <= limit, "the story took {took:?}");
    let answer: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(answer["keepers"].as_array().unwrap().len(), 3, "{body}");
    assert_eq!(answer["keepers"][1]["role"], "copy");

    // The other pages do without it.
    for path in ["/invocations/timeline", "/settings"] {
        let (status, body, took) = monitor.get(path).await;
        assert_eq!(status, 200, "{path}: {body}");
        assert!(took <= limit, "{path} took {took:?}");
    }
}

#[tokio::test]
async fn a_keeper_has_a_panel() {
    let end = now();
    let range = range(end - Duration::seconds(QUARTER), end);
    let server = start_test_server(app_with("test-store-panel", bad_quarter(end))).await;

    let keeper = "keeper-1.example.org%3A7717";
    let body = server
        .page(&format!("/store/keepers/{keeper}/panel?{range}"))
        .await;
    assert_has(
        &body,
        &[
            "data-panel-kind=\"keeper\"",
            "Copy, on its disk",
            "4120",
            "/var/lib/shop/store",
            "Everything is on the disk again",
            &format!("&amp;keeper={keeper}"),
        ],
    );
    let (status, _) = server
        .get(&format!("/store/keepers/nobody/panel?{range}"))
        .await;
    assert_eq!(status, 404);

    server.finish().await;
}

#[tokio::test]
async fn the_timeline_shows_the_store_above_the_workers() {
    let end = now();
    let range = range(end - Duration::seconds(QUARTER), end);
    let server = start_test_server(app_with("test-store-timeline", bad_quarter(end))).await;

    let body = server.page(&format!("/invocations/timeline?{range}")).await;
    let group = body.find("id=\"timeline-store\"").expect("the group");
    for name in KEEPERS {
        assert!(body[group..].contains(&format!("data-keeper=\"{name}\"")));
    }
    // Behind all rows, before the first of them.
    let shades = body.find("class=\"sv-shades\"").expect("the bands");
    assert!(shades < group);
    assert_has(&body[shades..group], &["on-memory", "no-writer"]);
    assert_has(&body[group..], &["on 3 disks", "/store?time_range=custom"]);

    server.finish().await;
}

#[tokio::test]
async fn the_menu_has_the_risk_of_now() {
    let now = now();
    // It is the 450th second of the bad quarter.
    let mut story = bad_quarter(now + Duration::seconds(QUARTER - 450));
    story.at = now;
    let server = start_test_server(app_with("test-store-menu", story)).await;
    let body = server.page("/settings").await;
    let entry = menu_entry(&body);
    assert!(entry.contains("k-high"), "{entry}");
    assert!(entry.contains("ONE COPY"), "{entry}");
    server.shutdown().await;

    let server = start_test_server(app_with("test-store-well", bad_quarter(now))).await;
    let body = server.page("/settings").await;
    let entry = menu_entry(&body);
    assert!(!entry.contains("sv-risk"), "{entry}");
    server.finish().await;
}

#[tokio::test]
async fn the_api_tells_the_story_as_it_is() {
    let end = now();
    let start = end - Duration::seconds(QUARTER);
    let server = start_test_server(app_with("test-store-api", bad_quarter(end))).await;

    let time = |at: DateTime<Utc>| at.format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let path = format!(
        "/api/store/story?from={}&to={}",
        time(start + Duration::seconds(400)),
        time(start + Duration::seconds(430))
    );
    let story: StoreStory = serde_json::from_str(&server.page(&path).await).unwrap();
    let kinds: Vec<StoryKind> = story.events.iter().map(|event| event.kind).collect();
    assert_eq!(
        kinds,
        [
            StoryKind::KeeperStopped,
            StoryKind::OneCopy,
            StoryKind::SubmitsSlowed
        ]
    );
    assert_eq!(story.keepers.len(), 3);

    let (status, body) = server.get("/api/store/story?from=yesterday").await;
    assert_eq!(status, 400);
    assert!(body.contains("`from` is no time"), "{body}");

    server.finish().await;
}

#[tokio::test]
async fn a_turn_of_the_atomic_service_says_what_it_did_for_the_store() {
    let end = now();
    let setup = app_with("test-store-care", bad_quarter(end));
    let turn = end - Duration::seconds(QUARTER - CARED_AT);
    let (from, to) = (turn - Duration::seconds(1), turn + Duration::seconds(1));
    for runner in [CARED_BY, "runner-web-1"] {
        setup
            .orchestrator
            .record_atomic_service_execution(&RunnerId::from_string(runner), from, to)
            .await
            .unwrap();
    }
    let server = start_test_server(setup).await;

    // Two had a turn at that time, one of them did it.
    let body = server.page("/atomic-service").await;
    assert_eq!(body.matches("class=\"sv-did\"").count(), 1);
    assert!(body.contains("Moved the writer to keeper-2, whose disk is fast."));

    let detail = body
        .split("href=\"")
        .filter_map(|part| part.split('"').next())
        .find(|href| href.starts_with("/atomic-service/") && href.contains(CARED_BY))
        .expect("the page of that turn")
        .replace("&amp;", "&")
        .replace("&#38;", "&");
    let body = server.page(&detail).await;
    assert_has(&body, &["Care of the store", "flush before 1.24 s"]);

    server.finish().await;
}

#[tokio::test]
async fn a_store_without_a_diary_leaves_no_trace() {
    let server = start_test_server(create_test_app("test-no-store")).await;
    for path in ["/", "/invocations/timeline", "/atomic-service", "/settings"] {
        let body = server.page(path).await;
        for trace in [
            "href=\"/store",
            "data-menu-store",
            "timeline-store",
            "\"sv-",
        ] {
            assert!(!body.contains(trace), "`{trace}` on {path}");
        }
    }
    let (status, _) = server.get("/store").await;
    assert_eq!(status, 404);
    let (status, body) = server.get("/api/store/story").await;
    assert_eq!(status, 404);
    assert!(body.contains("this store keeps no diary"), "{body}");

    server.finish().await;
}
