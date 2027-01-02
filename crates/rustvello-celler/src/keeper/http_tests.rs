//! What a keeper answers over plain HTTP.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rustvello_core::error::RustvelloResult;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

use super::decider::is_stuck;
use super::group_tests::{register, Group, PATIENCE};
use super::http::{listen, Http, CONNECTIONS};
use super::member::Event;
use super::serve::Runs;
use super::status::{KeeperRole, KeeperStatus, Line, PlaceStatus};
use super::{open, Keeper, KeeperHandle, KeeperSettings, OpenOptions, StoreSettings};

/// Everything that comes back for these bytes.
async fn send(address: &str, request: &str) -> String {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    answer
}

/// The status code and the body.
pub(super) async fn get(address: &str, path: &str) -> (u16, String) {
    let answer = send(
        address,
        &format!("GET {path} HTTP/1.1\r\nHost: keeper\r\n\r\n"),
    )
    .await;
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    let code = head.split(' ').nth(1).unwrap();
    (code.parse().unwrap(), body.to_owned())
}

/// The value of a sample, by its name with its labels.
pub(super) fn value(text: &str, sample: &str) -> Option<f64> {
    let mut lines = text.lines().filter_map(|line| line.rsplit_once(' '));
    let found = lines.find(|(name, _)| *name == sample);
    found.map(|(_, value)| value.parse().unwrap())
}

fn small() -> StoreSettings {
    StoreSettings {
        nightly_hour: None,
        log_file_bytes: 1 << 20,
        ..StoreSettings::default()
    }
}

/// A keeper without a referee.
async fn alone(folder: &TempDir) -> KeeperHandle {
    Keeper::start(KeeperSettings {
        folder: folder.path().join("store"),
        listen: "127.0.0.1:0".into(),
        metrics_listen: Some("127.0.0.1:0".into()),
        store: small(),
        ..KeeperSettings::default()
    })
    .await
    .unwrap()
}

pub(super) fn watched(keeper: &KeeperHandle) -> &str {
    keeper.metrics_address().unwrap()
}

/// Until this path is answered with 200.
pub(super) async fn until_fine(address: &str, path: &str) {
    let begin = Instant::now();
    loop {
        let (code, body) = get(address, path).await;
        if code == 200 {
            return;
        }
        assert!(begin.elapsed() < PATIENCE, "{path}: {code} {body}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_keeper_tells_its_numbers_after_some_submits() {
    let folder = TempDir::new().unwrap();
    let keeper = alone(&folder).await;
    let url = format!("celler://{}", keeper.address());
    let link = open(&url, "app", OpenOptions::default()).await.unwrap();
    for n in 0..3 {
        register(&link, n).await.unwrap();
    }
    let address = watched(&keeper);
    let answer = send(address, "GET /metrics?all=1 HTTP/1.1\r\n\r\n").await;
    assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
    assert!(
        answer.contains("\r\nContent-Type: text/plain; version=0.0.4"),
        "{answer}"
    );
    assert!(answer.contains("\r\nConnection: close\r\n"), "{answer}");

    let (code, text) = get(address, "/metrics").await;
    assert_eq!(code, 200);
    let is = |sample: &str| {
        value(&text, sample).unwrap_or_else(|| panic!("{sample} is missing: {text}"))
    };
    let version = format!("celler_info{{version=\"{}\"}}", env!("CARGO_PKG_VERSION"));
    assert_eq!(is(&version), 1.0);
    assert_eq!(is("celler_writer"), 1.0);
    assert_eq!(is("celler_places"), 1.0);
    assert_eq!(is("celler_state{line=\"OK\"}"), 1.0);
    assert_eq!(is("celler_state{line=\"ONE COPY\"}"), 0.0);
    assert_eq!(is("celler_rows{kind=\"stats\"}"), 3.0);
    assert_eq!(is("celler_set_aside_calls"), 0.0);
    assert!(is("celler_accepted_position") >= 1.0);
    assert!(is("celler_memory_budget_bytes") > 0.0);
    assert!(is("celler_flushes_total") >= 1.0);
    assert!(is("celler_flush_seconds_total") >= 0.0);
    assert!(is("celler_calls_answered_total") >= 3.0);
    assert!(is("celler_clients") >= 1.0);
    assert!(is("celler_calls_total{line=\"rest\"}") >= 3.0);
    for stage in ["queue", "decide", "accept"] {
        let calls = format!("celler_call_seconds_bucket{{stage=\"{stage}\",le=\"+Inf\"}}");
        assert!(is(&calls) >= 3.0, "{stage}");
    }
    // Neither a referee nor another keeper, and no budget for the disk.
    for unknown in [
        "celler_epoch",
        "celler_copy_behind_frames",
        "celler_disk_budget_bytes",
    ] {
        assert!(!text.contains(unknown), "{unknown}: {text}");
    }

    assert_eq!(get(address, "/livez").await, (200, "alive\n".to_owned()));
    assert_eq!(get(address, "/readyz").await, (200, "writer\n".to_owned()));
}

#[tokio::test(flavor = "multi_thread")]
async fn without_the_setting_nothing_answers_http() {
    let group = Group::new(small());
    let settings = KeeperSettings {
        referee: "none".into(),
        metrics_listen: None,
        ..group.settings(0)
    };
    let keeper = Keeper::start(settings).await.unwrap();
    assert_eq!(keeper.metrics_address(), None);
    assert_eq!(KeeperSettings::default().metrics_listen, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_requests_are_refused() {
    let folder = TempDir::new().unwrap();
    let keeper = alone(&folder).await;
    let address = watched(&keeper);
    assert_eq!(get(address, "/").await.0, 404);
    assert_eq!(get(address, "/metrics/more").await.0, 404);

    let answer = send(address, "POST /metrics HTTP/1.1\r\n\r\n").await;
    assert!(answer.starts_with("HTTP/1.1 405 "), "{answer}");
    assert!(answer.contains("\r\nAllow: GET, HEAD\r\n"), "{answer}");

    let answer = send(address, "what is this\r\n\r\n").await;
    assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");

    // The headers never end.
    let long = format!("GET /livez HTTP/1.1\r\nX-Long: {}", "x".repeat(9_000));
    let answer = send(address, &long).await;
    assert!(answer.starts_with("HTTP/1.1 431 "), "{answer}");

    let answer = send(address, "HEAD /metrics HTTP/1.1\r\n\r\n").await;
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    assert!(answer.ends_with("\r\n\r\n"), "no body: {answer}");
    assert!(!answer.contains("Content-Length: 0\r\n"), "{answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn connections_that_send_nothing_do_not_hold_up_others() {
    let folder = TempDir::new().unwrap();
    let keeper = alone(&folder).await;
    let address = watched(&keeper);
    let begin = Instant::now();
    let mut silent = Vec::new();
    for _ in 0..CONNECTIONS + 4 {
        silent.push(TcpStream::connect(address).await.unwrap());
    }
    assert_eq!(get(address, "/livez").await.0, 200);
    assert_eq!(get(address, "/metrics").await.0, 200);
    // Long before the silent ones run out of time.
    assert!(
        begin.elapsed() < Duration::from_secs(4),
        "{:?}",
        begin.elapsed()
    );
    // The oldest one had to go.
    let mut end = [0; 1];
    let ended = silent[0].read(&mut end).await;
    assert!(matches!(ended, Ok(0) | Err(_)), "{ended:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_keeper_whose_main_thread_is_gone_is_not_alive() {
    let mut group = Group::new(small());
    group.add().await;
    group.until_listed(1).await;
    let keeper = group.keepers[0].as_ref().unwrap();
    assert_eq!(get(watched(keeper), "/livez").await.0, 200);
    let life = keeper.member().life().unwrap();
    let _ = life.links.events.send(Event::Work(Box::new(|_| {
        panic!("a bug");
    })));
    drop(life);
    let begin = Instant::now();
    loop {
        let (code, body) = get(watched(keeper), "/livez").await;
        if code == 503 {
            assert!(body.contains("panicked"), "{body}");
            break;
        }
        assert!(begin.elapsed() < PATIENCE, "it still says that it is alive");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(get(watched(keeper), "/readyz").await.0, 503);
}

/// A keeper that says what the test wants.
struct Told {
    page: KeeperStatus,
    alive: AtomicBool,
}

#[async_trait]
impl Runs for Told {
    fn status(&self) -> KeeperStatus {
        self.page.clone()
    }
    fn stopped(&self) -> Option<String> {
        None
    }
    fn alive(&self) -> Result<(), String> {
        let alive = self.alive.load(Ordering::SeqCst);
        alive.then_some(()).ok_or_else(|| "it is stuck".to_owned())
    }
    async fn stop(&self) -> RustvelloResult<()> {
        Ok(())
    }
    fn abandon(&self) {}
}

#[tokio::test(flavor = "multi_thread")]
async fn probes_answer_while_the_keeper_starts_and_say_why_it_is_not_ready() {
    let gone = CancellationToken::new();
    let _end = gone.clone().drop_guard();
    let listener = listen("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let http = Http::new();
    tokio::spawn(Arc::clone(&http).run(listener, gone));

    assert_eq!(get(&address, "/livez").await.0, 200);
    assert_eq!(get(&address, "/readyz").await.0, 503);
    assert_eq!(get(&address, "/metrics").await.0, 503);

    let told = Arc::new(Told {
        page: KeeperStatus {
            id: "one".into(),
            role: KeeperRole::Copy,
            lines: vec![Line::WaitingFor {
                places: vec!["two.example.org:7717".into()],
            }],
            ..KeeperStatus::default()
        },
        alive: AtomicBool::new(true),
    });
    http.watch(Arc::<Told>::clone(&told));
    assert_eq!(get(&address, "/livez").await.0, 200);
    let (code, body) = get(&address, "/readyz").await;
    assert_eq!(code, 503);
    assert!(body.contains("WAITING FOR two.example.org:7717"), "{body}");
    assert!(body.contains("not on the list"), "{body}");
    told.alive.store(false, Ordering::SeqCst);
    let stuck = get(&address, "/livez").await;
    assert_eq!(stuck, (503, "it is stuck\n".to_owned()));
}

#[test]
fn a_keeper_takes_part_as_a_writer_that_serves_or_as_a_listed_copy() {
    let page = |role, listed: bool, line| KeeperStatus {
        id: "one".into(),
        role,
        lines: vec![line],
        places: vec![PlaceStatus {
            id: if listed { "one" } else { "two" }.into(),
            ..PlaceStatus::default()
        }],
        ..KeeperStatus::default()
    };
    let waits = || Line::WaitingFor { places: Vec::new() };
    assert!(page(KeeperRole::Writer, true, Line::Ok).takes_part());
    // It answers everything but submits.
    assert!(page(KeeperRole::Writer, true, Line::OneCopy).takes_part());
    assert!(!page(KeeperRole::Writer, true, waits()).takes_part());
    let silent = Line::NotAnswering { seconds: 7 };
    assert!(!page(KeeperRole::Writer, true, silent).takes_part());
    assert!(page(KeeperRole::Copy, true, Line::Ok).takes_part());
    assert!(!page(KeeperRole::Copy, false, Line::Ok).takes_part());
    assert!(!page(KeeperRole::Copy, true, waits()).takes_part());
    assert!(!page(KeeperRole::Starting, true, Line::Ok).takes_part());
    assert!(!page(KeeperRole::Stopped, true, Line::Ok).takes_part());
}

#[test]
fn only_a_long_silence_counts_as_stuck() {
    let minute = 60_000_000;
    assert!(!is_stuck(0, 100 * minute), "nothing was begun yet");
    assert!(!is_stuck(5 * minute, 6 * minute));
    assert!(!is_stuck(5 * minute, 4 * minute));
    assert!(is_stuck(5 * minute, 6 * minute + 1));
}

#[test]
fn every_state_line_begins_with_one_of_the_known_kinds() {
    let text = || "why".to_owned();
    let all = [
        Line::Ok,
        Line::OneCopy,
        Line::WaitingFor { places: Vec::new() },
        Line::RefereeAway,
        Line::StoreFullMemory,
        Line::StoreFullDisk,
        Line::SetAside { calls: 2 },
        Line::Damage { what: text() },
        Line::HashDifference { what: text() },
        Line::ClockOff { why: text() },
        Line::CannotServe { why: text() },
        Line::InMemory {
            bytes: 2_048,
            why: text(),
        },
        Line::LostMemory { what: text() },
        Line::Slowed {
            submits_per_second: 50,
        },
        Line::Stopped { why: text() },
        Line::Starting,
        Line::NotAnswering { seconds: 7 },
        Line::NothingGetsThrough {
            seconds: 30,
            why: text(),
        },
        Line::OwnWorkFails {
            work: "a snapshot".into(),
            why: text(),
        },
        Line::SlowCopy {
            address: "b:1".into(),
            takes_ms: 900,
            others_ms: 3,
            listed: false,
        },
        Line::SeatLost { what: text() },
    ];
    assert_eq!(all.each_ref().map(Line::kind), Line::KINDS);
    assert_eq!(all[6].to_string(), "SET ASIDE: 2 calls");
    assert_eq!(all[14].to_string(), "STOPPED: why");
    assert_eq!(all[16].to_string(), "NOT ANSWERING for 7 s");
    assert_eq!(all[18].to_string(), "OWN WORK FAILS: a snapshot: why");
    assert_eq!(
        all[19].to_string(),
        "SLOW COPY: b:1 needs 900 ms for a frame, the others 3 ms; it is off the list"
    );
    assert_eq!(all[20].to_string(), "SEAT LOST: why");
    let away = Line::NotReached { why: text() };
    assert_eq!(away.to_string(), "NOT REACHED: why");
}
