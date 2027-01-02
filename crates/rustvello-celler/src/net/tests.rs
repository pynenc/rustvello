//! A keeper, a client, and a bad connection between them.

mod crowd;
mod handed;
mod tls;

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use rustvello_core::broker::{Broker, DEFAULT_QUEUE};
use rustvello_core::error::{InfraErrorKind, RustvelloError};
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::status::InvocationStatus;
use rustvello_test_suite::whole::WholeState;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::conn::{Conn, Question};
use super::wire::{Ask, Tell, Who, WireKind};
use super::{all_statuses, keeper_status, parse_url, ClientSettings, Place, Secret};
use crate::call::{to_wire, RequestId};
use crate::calls::entries;
use crate::calls::status::{
    AddRetry, GetRetries, GetStatus, NotStarted, RegisterRun, SetStatus, Start,
};
use crate::keeper::status::KeeperRole;
use crate::keeper::{open, Keeper, KeeperHandle, KeeperSettings, OpenOptions, StoreSettings};
use crate::link::{Link, Remote, Wants};
use crate::CellerStateBackend;

const SECRET: &str = "open sesame @ 7, please";

struct Served {
    keeper: KeeperHandle,
    folder: TempDir,
}

async fn served() -> Served {
    let folder = TempDir::new().unwrap();
    std::fs::write(folder.path().join("secret"), SECRET).unwrap();
    let keeper = keeper_in(&folder).await;
    Served { keeper, folder }
}

async fn keeper_in(folder: &TempDir) -> KeeperHandle {
    keeper_with(folder, StoreSettings::default()).await
}

async fn keeper_with(folder: &TempDir, store: StoreSettings) -> KeeperHandle {
    Keeper::start(KeeperSettings {
        folder: folder.path().join("store"),
        listen: "127.0.0.1:0".into(),
        secret_file: Some(folder.path().join("secret")),
        store: StoreSettings {
            nightly_hour: None,
            log_file_bytes: 1 << 20,
            ..store
        },
        ..KeeperSettings::default()
    })
    .await
    .unwrap()
}

fn options(client: ClientSettings) -> OpenOptions {
    OpenOptions {
        client,
        secret: Some(SECRET.into()),
        ..OpenOptions::default()
    }
}

async fn link_to(address: &str) -> Link {
    let url = format!("celler://{address}");
    open(&url, "app", options(ClientSettings::default()))
        .await
        .unwrap()
}

fn run() -> InvocationId {
    InvocationId::from_string("run-1")
}

fn worker() -> RunnerId {
    RunnerId::from_string("worker-1")
}

async fn register(link: &Link) {
    let task = TaskId::new("tests", "task");
    let call = CallId::new(task.clone(), "arguments");
    link.call(RegisterRun {
        run: run(),
        task,
        call,
        runner: None,
    })
    .await
    .unwrap();
}

/// Passes bytes on between clients and one keeper, and can lose or hold them.
struct Wire {
    address: String,
    /// How many of the next answers get lost, with their connection.
    lose: Arc<AtomicUsize>,
    /// Milliseconds that each answer waits.
    delay: Arc<AtomicU64>,
    lost: Arc<AtomicUsize>,
}

impl Wire {
    async fn to(keeper: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let wire = Self {
            address: listener.local_addr().unwrap().to_string(),
            lose: Arc::default(),
            delay: Arc::default(),
            lost: Arc::default(),
        };
        let (lose, delay, lost) = (
            Arc::clone(&wire.lose),
            Arc::clone(&wire.delay),
            Arc::clone(&wire.lost),
        );
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let keeper = TcpStream::connect(&keeper).await.unwrap();
                let (lose, delay, lost) =
                    (Arc::clone(&lose), Arc::clone(&delay), Arc::clone(&lost));
                tokio::spawn(async move {
                    let (mut from_client, mut to_client) = client.into_split();
                    let (mut from_keeper, mut to_keeper) = keeper.into_split();
                    let there = tokio::spawn(async move {
                        let _ = tokio::io::copy(&mut from_client, &mut to_keeper).await;
                    });
                    let mut bytes = vec![0; 64 << 10];
                    while let Ok(n) = from_keeper.read(&mut bytes).await {
                        let less = |left: usize| left.checked_sub(1);
                        if lose
                            .try_update(Ordering::SeqCst, Ordering::SeqCst, less)
                            .is_ok()
                        {
                            lost.fetch_add(1, Ordering::SeqCst);
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(delay.load(Ordering::SeqCst)))
                            .await;
                        if n == 0 || to_client.write_all(&bytes[..n]).await.is_err() {
                            break;
                        }
                    }
                    there.abort();
                });
            }
        });
        wire
    }
}

#[tokio::test]
async fn every_call_can_be_asked_over_the_network_by_its_name() {
    let served = served().await;
    let (addresses, _) = parse_url(&format!("celler://{}", served.keeper.address())).unwrap();
    let settings = ClientSettings::default();
    let client = super::Client::connect(addresses, Secret::new(SECRET), settings)
        .await
        .unwrap();
    for entry in entries() {
        // No arguments at all: the call is known, and cannot be read.
        let nothing = vec![0xc0];
        match client.call(Some("app"), entry.name, true, nothing).await {
            Ok(_) | Err(RustvelloError::Serialization { .. }) => {}
            Err(error) => panic!("{}: {error}", entry.name),
        }
    }
    let error = client
        .call(Some("app"), "NoSuchCall", true, vec![0xc0])
        .await
        .unwrap_err();
    assert!(
        matches!(error, RustvelloError::NotSupported { .. }),
        "{error}"
    );
}

#[tokio::test]
async fn answers_errors_and_payloads_come_back_as_from_a_store_in_the_same_process() {
    let served = served().await;
    let link = link_to(served.keeper.address()).await;
    assert!(link.healthy().await);
    let error = link.call(GetStatus { run: run() }).await.unwrap_err();
    assert!(
        matches!(&error, RustvelloError::InvocationNotFound { invocation_id } if *invocation_id == run()),
        "{error}"
    );
    register(&link).await;
    let there = link.call(GetStatus { run: run() }).await.unwrap();
    assert_eq!(there.status, InvocationStatus::Registered);
    let error = link
        .call(SetStatus {
            run: run(),
            status: InvocationStatus::Success,
            runner: None,
            not_started: false,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(error, RustvelloError::InvalidStatusTransition { .. }),
        "{error}"
    );

    let bytes = Bytes::from(
        (0..3_000_000_u32)
            .map(|n| (n % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let name = crate::keeper::hex(&super::secret::sha256(&[&bytes]));
    link.put_blob(&name, bytes.clone()).await.unwrap();
    link.put_blob(&name, bytes.clone()).await.unwrap();
    assert_eq!(link.blob(&name).await.unwrap(), Some(bytes));
    assert_eq!(link.blob(&"00".repeat(32)).await.unwrap(), None);
    let error = link
        .put_blob(&"11".repeat(32), Bytes::from_static(b"something else"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("changed on its way"), "{error}");
}

#[tokio::test]
async fn a_payload_over_the_budget_of_the_disk_is_refused_on_its_way() {
    let folder = TempDir::new().unwrap();
    std::fs::write(folder.path().join("secret"), SECRET).unwrap();
    let tight = StoreSettings {
        disk_bytes: 4 << 20,
        ..StoreSettings::default()
    };
    let keeper = keeper_with(&folder, tight).await;
    let link = link_to(keeper.address()).await;
    let named = |size: usize| {
        let bytes = Bytes::from(vec![7_u8; size]);
        (crate::keeper::hex(&super::secret::sha256(&[&bytes])), bytes)
    };
    let (name, bytes) = named(8 << 20);
    let error = link.put_blob(&name, bytes).await.unwrap_err();
    assert!(error.to_string().contains("STORE FULL (disk)"), "{error}");
    assert_eq!(link.blob(&name).await.unwrap(), None);
    // The connection is still good, and what fits goes in.
    let (name, bytes) = named(10_000);
    link.put_blob(&name, bytes.clone()).await.unwrap();
    assert_eq!(link.blob(&name).await.unwrap(), Some(bytes));
}

#[tokio::test]
async fn without_the_secret_nobody_gets_in() {
    let served = served().await;
    let address = served.keeper.address();
    let begin = Instant::now();
    for (url, why) in [
        (format!("celler://{address}"), "you gave none"),
        (
            format!("celler://open%20sesame@{address}"),
            "the secret is not",
        ),
    ] {
        let Err(error) = open(&url, "app", OpenOptions::default()).await else {
            panic!("{url} was let in");
        };
        assert!(
            matches!(error, RustvelloError::Configuration { .. }),
            "{error}"
        );
        assert!(error.to_string().contains(why), "{error}");
        assert!(!error.to_string().contains("sesame"), "{error}");
    }
    assert!(
        begin.elapsed() < Duration::from_secs(5),
        "it does not try again"
    );

    let quoted = "open%20sesame%20%40%207%2C%20please";
    let url = format!("celler://{quoted}@{address}");
    open(&url, "app", OpenOptions::default()).await.unwrap();

    let error = Keeper::start(KeeperSettings {
        folder: served.folder.path().join("other"),
        listen: "0.0.0.0:0".into(),
        ..KeeperSettings::default()
    })
    .await
    .err()
    .expect("a keeper that others reach needs a secret");
    assert!(error.to_string().contains("without a secret"), "{error}");
}

#[tokio::test]
async fn a_repeat_after_a_lost_answer_is_done_once() {
    let served = served().await;
    let wire = Wire::to(served.keeper.address().to_owned()).await;
    let link = link_to(&wire.address).await;
    register(&link).await;
    for n in 1..=5 {
        wire.lose.store(1, Ordering::SeqCst);
        assert_eq!(link.call(AddRetry { run: run() }).await.unwrap(), n);
    }
    assert_eq!(wire.lost.load(Ordering::SeqCst), 5);
    let direct = link_to(served.keeper.address()).await;
    assert_eq!(direct.call(GetRetries { run: run() }).await.unwrap(), 5);
}

#[tokio::test]
async fn a_yes_to_a_start_that_comes_late_counts_as_no_and_the_store_hears_it() {
    let served = served().await;
    let wire = Wire::to(served.keeper.address().to_owned()).await;
    let settings = ClientSettings {
        start_limit_ms: 300,
        ..ClientSettings::default()
    };
    let link = open(
        &format!("celler://{}", wire.address),
        "app",
        options(settings),
    )
    .await
    .unwrap();
    register(&link).await;
    link.call(SetStatus {
        run: run(),
        status: InvocationStatus::Pending,
        runner: Some(worker()),
        not_started: false,
    })
    .await
    .unwrap();
    let start = Start {
        run: run(),
        runner: worker(),
        history: false,
        start: 7,
    };
    wire.delay.store(700, Ordering::SeqCst);
    link.call(start.clone()).await.unwrap_err();
    wire.delay.store(0, Ordering::SeqCst);

    let direct = link_to(served.keeper.address()).await;
    let begin = Instant::now();
    loop {
        let status = direct.call(GetStatus { run: run() }).await.unwrap().status;
        if status == InvocationStatus::Pending {
            break;
        }
        assert!(begin.elapsed() < Duration::from_secs(5), "{status:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The answers that are still on their way come first.
    tokio::time::sleep(Duration::from_millis(700)).await;
    let started = link.call(Start { start: 8, ..start }).await.unwrap();
    assert_eq!(started.status, InvocationStatus::Running);
}

/// A run that the worker holds and has not started, and the call that starts it.
async fn held_run(link: &Link) -> Start {
    register(link).await;
    link.call(SetStatus {
        run: run(),
        status: InvocationStatus::Pending,
        runner: Some(worker()),
        not_started: false,
    })
    .await
    .unwrap();
    Start {
        run: run(),
        runner: worker(),
        history: false,
        start: 7,
    }
}

async fn status(link: &Link) -> InvocationStatus {
    link.call(GetStatus { run: run() }).await.unwrap().status
}

async fn until_status(link: &Link, right: InvocationStatus) {
    let begin = Instant::now();
    while status(link).await != right {
        assert!(begin.elapsed() < Duration::from_secs(5), "never {right:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The clock of the client goes on by this much at once.
async fn pass(time: Duration) {
    tokio::time::pause();
    tokio::time::advance(time).await;
    tokio::time::resume();
}

#[tokio::test]
async fn a_start_without_an_answer_is_taken_back_however_long_the_store_was_away() {
    let served = served().await;
    let wire = Wire::to(served.keeper.address().to_owned()).await;
    let settings = ClientSettings {
        start_limit_ms: 200,
        ..ClientSettings::default()
    };
    let link = open(
        &format!("celler://{}", wire.address),
        "app",
        options(settings),
    )
    .await
    .unwrap();
    let direct = link_to(served.keeper.address()).await;
    let start = held_run(&link).await;
    // The store takes the start, and from then on no answer comes through.
    wire.lose.store(usize::MAX, Ordering::SeqCst);
    link.call(start).await.unwrap_err();
    until_status(&direct, InvocationStatus::Running).await;
    for _ in 0..40 {
        pass(Duration::from_secs(30)).await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(status(&direct).await, InvocationStatus::Running);
    wire.lose.store(0, Ordering::SeqCst);
    // The worker lives, so nobody else would ever take this run back.
    let begin = Instant::now();
    while status(&direct).await != InvocationStatus::Pending {
        assert!(
            begin.elapsed() < Duration::from_secs(5),
            "nobody runs it, for ever"
        );
        pass(Duration::from_secs(10)).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn a_start_that_nobody_waits_for_any_more_is_taken_back() {
    let served = served().await;
    let wire = Wire::to(served.keeper.address().to_owned()).await;
    let link = link_to(&wire.address).await;
    let direct = link_to(served.keeper.address()).await;
    let start = held_run(&link).await;
    // Only answers are slow on this wire: the store gets the start at once.
    wire.delay.store(800, Ordering::SeqCst);
    let start = Start {
        history: true,
        ..start
    };
    let given_up = tokio::time::timeout(Duration::from_millis(400), link.call(start)).await;
    assert!(given_up.is_err());
    let begin = Instant::now();
    loop {
        // The history has both steps, however late somebody looks.
        let steps = CellerStateBackend::new(direct.clone())
            .get_history(&run())
            .await;
        let steps = steps.unwrap();
        let steps: Vec<_> = steps.iter().map(|step| step.status_record.status).collect();
        if steps.ends_with(&[InvocationStatus::Running, InvocationStatus::Pending]) {
            break;
        }
        assert!(begin.elapsed() < Duration::from_secs(10), "only {steps:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A call as a client sends it, without the client.
async fn raw<C: crate::call::Call>(conn: &Conn, request: RequestId, call: &C) -> bool {
    let body = Bytes::from(to_wire(call).unwrap());
    let question = |no| Ask::Call {
        no,
        app: Some("app".into()),
        name: C::NAME.into(),
        request: Some(request),
        copy: false,
        left_ms: 5_000,
    };
    let mut question: Question = conn.ask(question, body).await.unwrap();
    matches!(question.next().await, Some((Tell::Answer { .. }, _)))
}

async fn raw_conn(address: &str, silence: Duration) -> Arc<Conn> {
    let secret = Secret::new(SECRET);
    let conn = Conn::open(
        address,
        &secret,
        Who::Client,
        Duration::from_secs(5),
        silence,
    )
    .await;
    match conn {
        Ok(conn) => conn,
        Err(_) => panic!("no connection"),
    }
}

#[tokio::test]
async fn a_late_copy_of_a_start_that_was_taken_back_does_not_start_the_run_again() {
    let served = served().await;
    let address = served.keeper.address();
    let link = link_to(address).await;
    let start = held_run(&link).await;
    let conn = raw_conn(address, Duration::from_secs(5)).await;
    let request = |no, open| RequestId {
        client: 7,
        no,
        open,
    };
    assert!(raw(&conn, request(5, 5), &start).await);
    assert_eq!(status(&link).await, InvocationStatus::Running);
    let back = NotStarted {
        run: run(),
        runner: worker(),
        history: false,
        start: start.start,
    };
    assert!(raw(&conn, request(6, 6), &back).await);
    // The same message, from a connection that was slow.
    assert!(!raw(&conn, request(5, 5), &start).await);
    assert_eq!(status(&link).await, InvocationStatus::Pending);
}

#[tokio::test]
async fn a_client_that_takes_no_answers_is_let_go() {
    let served = served().await;
    let address = served.keeper.address();
    let link = link_to(address).await;
    let bytes = Bytes::from(vec![7; 40 << 20]);
    let name = crate::keeper::hex(&super::secret::sha256(&[&bytes]));
    link.put_blob(&name, bytes).await.unwrap();
    // It shows signs of life all the time, and asks for more than fits on the way.
    let conn = raw_conn(address, Duration::from_millis(900)).await;
    let question = |no| Ask::GetFile {
        no,
        kind: WireKind::Payload,
        name,
    };
    let _never_read = conn.ask(question, Bytes::new()).await.unwrap();
    let begin = Instant::now();
    while !conn.is_gone() {
        assert!(
            begin.elapsed() < Duration::from_secs(8),
            "it is served for ever"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(link.healthy().await);
}

#[tokio::test]
async fn strangers_that_say_nothing_do_not_keep_others_out() {
    let served = served().await;
    let address = served.keeper.address();
    let mut strangers = Vec::new();
    for _ in 0..40 {
        strangers.push(TcpStream::connect(address).await.unwrap());
    }
    let begin = Instant::now();
    register(&link_to(address).await).await;
    assert!(
        begin.elapsed() < Duration::from_secs(3),
        "{:?}",
        begin.elapsed()
    );
}

#[tokio::test]
async fn an_address_that_refuses_does_not_hide_the_others() {
    let served = served().await;
    let folder = TempDir::new().unwrap();
    std::fs::write(folder.path().join("secret"), "another one").unwrap();
    let other = keeper_in(&folder).await;
    link_to(&format!("{},{}", other.address(), served.keeper.address())).await;
}

#[tokio::test]
async fn an_address_without_a_keeper_is_an_error_at_once() {
    let settings = ClientSettings::default();
    let refused = super::Client::connect(Vec::new(), Secret::none(), settings).await;
    let error = refused.err().expect("there is nobody to ask");
    assert!(
        matches!(error, RustvelloError::Configuration { .. }),
        "{error}"
    );
}

/// The machine of a keeper that is gone takes a while for each try, and there may be
/// one among the addresses for days.
#[tokio::test]
async fn a_machine_that_does_not_answer_is_not_asked_again_and_again() {
    let served = served().await;
    let wire = Wire::to(served.keeper.address().to_owned()).await;
    // It takes connections, and never says a word.
    let dead = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_address = dead.local_addr().unwrap();
    let link = link_to(&format!("{},{dead_address}", wire.address)).await;
    register(&link).await;
    let begin = Instant::now();
    for _ in 0..8 {
        // Then the client knows no writer, and tries one address after the other.
        wire.lose.store(1, Ordering::SeqCst);
        let mut calls = tokio::task::JoinSet::new();
        for _ in 0..20 {
            let link = link.clone();
            calls.spawn(async move { status(&link).await });
        }
        calls.join_all().await;
    }
    // Each time it is asked takes half a second.
    assert!(
        begin.elapsed() < Duration::from_secs(3),
        "{:?}",
        begin.elapsed()
    );
}

/// Its process may hang although its connections live.
#[tokio::test]
async fn a_writer_that_gives_no_answers_is_left_for_another_one() {
    let served = served().await;
    let address = served.keeper.address();
    register(&link_to(address).await).await;
    let wire = Wire::to(address.to_owned()).await;
    let settings = ClientSettings {
        deadline_ms: 600,
        ..ClientSettings::default()
    };
    let url = format!("celler://{},{address}", wire.address);
    let link = open(&url, "app", options(settings)).await.unwrap();
    wire.delay.store(60_000, Ordering::SeqCst);
    link.call(GetStatus { run: run() }).await.unwrap_err();
    assert_eq!(status(&link).await, InvocationStatus::Registered);
}

#[tokio::test]
async fn a_call_that_is_too_large_is_an_error_and_the_connection_stays() {
    let served = served().await;
    let conn = raw_conn(served.keeper.address(), Duration::from_secs(5)).await;
    let question = |no| Ask::Call {
        no,
        app: Some("app".into()),
        name: "RegisterRun".into(),
        request: None,
        copy: false,
        left_ms: 5_000,
    };
    let bytes = Bytes::from(vec![0; super::wire::LARGEST_CALL]);
    let error = conn.ask(question, bytes).await.err().expect("too large");
    assert!(
        matches!(error, RustvelloError::PayloadTooLarge { .. }),
        "{error}"
    );
    assert!(error.to_string().contains("64 MiB"), "{error}");
    let more: crate::keeper::status::KeeperStatus =
        super::ask_one(&conn, |no| Ask::Status { no }, &())
            .await
            .unwrap();
    assert!(more.is_ok(), "{:?}", more.lines);
}

/// `auto:` asks an older keeper to end. One that is a part of a program must not end
/// that program.
#[tokio::test]
async fn a_keeper_inside_another_program_does_not_end_it() {
    let served = served().await;
    let conn = raw_conn(served.keeper.address(), Duration::from_secs(5)).await;
    let note = "a test".to_owned();
    let error = super::ask_one::<String>(&conn, |no| Ask::End { no, note }, &())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("another program"), "{error}");
}

#[tokio::test]
async fn a_secret_is_in_no_text_about_the_options() {
    let text = format!(
        "{:?} {:?}",
        options(ClientSettings::default()),
        Secret::new(SECRET)
    );
    assert!(!text.contains("sesame"), "{text}");
}

#[tokio::test]
async fn a_client_goes_on_when_its_keeper_comes_back() {
    let mut served = served().await;
    let address = served.keeper.address().to_owned();
    let settings = ClientSettings {
        deadline_ms: 400,
        ..ClientSettings::default()
    };
    let wire_url = format!("celler://{address}");
    // Not with the short deadline: a busy disk may take longer.
    register(&link_to(&address).await).await;
    let link = open(&wire_url, "app", options(settings)).await.unwrap();
    served.keeper.stop().await.unwrap();
    let error = link.call(AddRetry { run: run() }).await.unwrap_err();
    assert!(
        matches!(
            &error,
            RustvelloError::Infrastructure {
                kind: InfraErrorKind::Timeout,
                ..
            }
        ),
        "{error}"
    );
    assert!(!link.healthy().await);

    // The same port may be taken by another test: then a new address is as good.
    served.keeper = keeper_in(&served.folder).await;
    let link = link_to(served.keeper.address()).await;
    let there = link.call(GetStatus { run: run() }).await.unwrap();
    assert_eq!(there.status, InvocationStatus::Registered);
}

#[tokio::test]
async fn work_that_becomes_available_is_told_to_clients_that_wait() {
    let served = served().await;
    let link = link_to(served.keeper.address()).await;
    register(&link).await;
    let wants = Wants {
        app: Arc::clone(link.app()),
        language: None,
        queues: vec![DEFAULT_QUEUE.to_owned()],
        runs: Vec::new(),
    };
    let seen = link.work_seen();
    let begin = Instant::now();
    link.wait(seen, &wants, Duration::from_millis(50)).await;
    assert!(
        begin.elapsed() >= Duration::from_millis(40),
        "nothing was there"
    );
    let waits = tokio::spawn({
        let link = link.clone();
        async move { link.wait(seen, &wants, Duration::from_secs(10)).await }
    });
    link.call(crate::calls::broker::RouteMany { runs: vec![run()] })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), waits)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(link.work_seen(), seen);
}

/// Every worker looks for work several times a second. The keepers must not write
/// each of these looks to their disks.
#[tokio::test]
async fn a_worker_that_finds_no_work_leaves_nothing_in_the_log() {
    let served = served().await;
    let address = served.keeper.address();
    let link = link_to(address).await;
    register(&link).await;
    let broker = crate::CellerBroker::new(link.clone());
    let url = format!("celler://{address}");
    let position = || async {
        let status = keeper_status(&url, Some(SECRET)).await.unwrap();
        status[0].store.position
    };
    // The names of the queues are known from here on.
    broker.route_invocation(&run()).await.unwrap();
    assert_eq!(broker.retrieve_invocation(None).await.unwrap(), Some(run()));
    broker.forget_invocation(&run()).await.unwrap();
    let before = position().await;
    for _ in 0..20 {
        assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
    }
    assert_eq!(position().await, before);
}

#[tokio::test]
async fn the_status_of_a_keeper_is_read_over_the_network() {
    let served = served().await;
    let address = served.keeper.address();
    let url = format!("celler://{address}");
    let all = keeper_status(&url, Some(SECRET)).await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].role, KeeperRole::Writer);
    assert!(all[0].is_ok(), "{:?}", all[0].lines);
    assert_eq!(all[0].address, address);
    keeper_status(&url, None).await.unwrap_err();
}

/// Fails if a healthy keeper is shown as lost because its name has one address more than
/// it listens at.
#[tokio::test]
async fn a_name_with_an_address_where_nobody_listens_has_one_keeper() {
    let served = served().await;
    let address = served.keeper.address();
    let port = address.rsplit(':').next().unwrap();
    let place = |address: String, name: &str| Place {
        address,
        name: Some(name.to_owned()),
    };
    let secret = Secret::new(SECRET);
    let at_most = Duration::from_secs(2);
    let both = vec![
        place(format!("[::1]:{port}"), "shop:1"),
        place(address.to_owned(), "shop:1"),
    ];
    let (all, _) = all_statuses(both, &secret, at_most, at_most).await;
    assert_eq!(all.len(), 1, "{all:?}");
    assert!(all[0].is_ok(), "{all:?}");

    let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let nobody = free.local_addr().unwrap().to_string();
    drop(free);
    let other = vec![
        place(address.to_owned(), "shop:1"),
        place(nobody, "other:1"),
    ];
    let (all, refused) = all_statuses(other, &secret, at_most, at_most).await;
    let away = all.iter().find(|status| status.role == KeeperRole::Away);
    assert_eq!(away.unwrap().address, "other:1");
    assert_eq!((all.len(), refused.is_some()), (2, true));
}

#[test]
fn an_address_names_keepers_and_a_quoted_secret() {
    let (addresses, secret) = parse_url("celler://a%40b%2Fc@one:1,two:2").unwrap();
    assert_eq!(addresses, ["one:1", "two:2"]);
    assert_eq!(secret, Secret::new("a@b/c"));
    assert!(parse_url("celler://[::1]:7717").unwrap().1.is_none());
    for wrong in [
        "celler://",
        "celler://host",
        "celler://%4@h:1",
        "celler://s@h:99999",
        "http://h:1",
    ] {
        parse_url(wrong).unwrap_err();
    }
}
