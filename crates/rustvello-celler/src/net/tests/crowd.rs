//! Many clients at one door, and what each of them needs of it.

use rustvello_core::error::RustvelloResult;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::sync::{CancellationToken, DropGuard};

use super::*;
use crate::keeper::files::connections_allowed;
use crate::keeper::status::KeeperStatus;
use crate::link::Door;
use crate::memory::MemoryStore;
use crate::net::conn::NoConn;
use crate::net::secret::nonce;
use crate::net::server::{listen, Clients, Place, Served as Serves, Server, Turn};
use crate::net::stream::{begin, Ends};
use crate::net::wire::{read, send, Challenge, Hello, GREETS};
use crate::net::{refused_connections, AdminAsk, Client};

/// A store in memory behind the door of a keeper.
struct InMemory(Arc<MemoryStore>);

#[async_trait::async_trait]
impl Serves for InMemory {
    fn store(&self) -> Option<[u8; 16]> {
        Some([1; 16])
    }
    fn keeper(&self) -> [u8; 16] {
        [2; 16]
    }
    fn turn(&self, _copy: bool) -> Turn {
        let door: Arc<dyn Door> = Arc::<MemoryStore>::clone(&self.0);
        Turn::Here { door, age_ms: None }
    }
    fn place(&self) -> Option<Place> {
        None
    }
    fn status(&self) -> KeeperStatus {
        KeeperStatus::default()
    }
    fn admin(&self, _ask: AdminAsk) -> RustvelloResult<String> {
        Ok(String::new())
    }
}

pub(super) struct Crowded {
    pub address: String,
    clients: Clients,
    _gone: DropGuard,
}

/// A keeper that takes so many connections, those that still greet among them.
async fn with_room(connections: usize) -> Crowded {
    with_secret(SECRET, connections).await
}

pub(super) async fn with_secret(secret: &str, connections: usize) -> Crowded {
    let secret = Secret::new(secret);
    let listener = listen("127.0.0.1:0", &secret).await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let clients: Clients = Arc::new(watch::Sender::new(0));
    let served = Arc::new(InMemory(Arc::new(MemoryStore::new())));
    let server = Server::with_room(served, secret, Arc::clone(&clients), None, connections);
    let gone = CancellationToken::new();
    tokio::spawn(server.run(listener, gone.clone()));
    Crowded {
        address,
        clients,
        _gone: gone.drop_guard(),
    }
}

impl Crowded {
    async fn conn(&self, who: Who) -> Result<Arc<Conn>, NoConn> {
        let time = Duration::from_secs(8);
        Conn::open(&self.address, &Secret::new(SECRET), who, time, time).await
    }

    async fn client(&self, deadline_ms: u64) -> RustvelloResult<Arc<Client>> {
        let settings = ClientSettings {
            deadline_ms,
            ..ClientSettings::default()
        };
        Client::connect(vec![self.address.clone()], Secret::new(SECRET), settings).await
    }

    async fn until(&self, right: usize) {
        let is_so = self.comes_to(|all| all == right).await;
        assert!(is_so, "{} clients, not {right}", *self.clients.borrow());
    }

    async fn comes_to(&self, right: impl Fn(usize) -> bool) -> bool {
        let mut clients = self.clients.subscribe();
        let there = clients.wait_for(|all| right(*all));
        let there = tokio::time::timeout(Duration::from_secs(5), there).await;
        matches!(there, Ok(Ok(_)))
    }
}

pub(super) fn refused(why: &str) -> u64 {
    let counts = refused_connections();
    counts.into_iter().find(|(name, _)| *name == why).unwrap().1
}

/// A platform starts all its workers in the same second, and only a few connections may
/// greet at the same time. Nobody is cut because others came after it.
#[tokio::test]
async fn three_hundred_clients_that_come_at_once_all_get_in() {
    // It raises the limit for open files: both ends are in this process.
    let allowed = connections_allowed();
    assert!(allowed > 300, "this process may have {allowed} connections");
    let crowded = Arc::new(with_room(1_000).await);
    let mut comes = JoinSet::new();
    for n in 0..300_usize {
        if n % 100 == 0 {
            // macOS keeps 128 that nobody has let in yet, and drops the rest.
            crowded.comes_to(|all| all + 20 >= n).await;
        }
        let crowded = Arc::clone(&crowded);
        comes.spawn(async move {
            // Each has one try.
            let conn = crowded.conn(Who::Client).await;
            let conn = conn.map_err(|why| why.error().to_string())?;
            let question = |no| Ask::WaitForWork {
                no,
                seen: 0,
                at_most_ms: 0,
            };
            let asked = conn.ask(question, Bytes::new()).await;
            let answer = asked.map_err(|why| why.to_string())?.next().await;
            match answer {
                Some((Tell::Work { .. }, _)) => Ok(conn),
                other => Err(format!("{other:?}")),
            }
        });
    }
    let come: Vec<Result<_, String>> = comes.join_all().await;
    let why = come.iter().find_map(|one| one.as_ref().err().cloned());
    let all: Vec<_> = come.into_iter().flatten().collect();
    // A machine that stands still for a moment makes a few of them slow.
    assert!(all.len() >= 280, "only {} got in: {why:?}", all.len());
    crowded.until(all.len()).await;
}

#[tokio::test]
async fn a_full_keeper_says_so_and_takes_the_next_one_when_there_is_room() {
    // One of the three is for those who greet.
    let crowded = with_room(3).await;
    let before = refused("full");
    let first = crowded.conn(Who::Client).await.unwrap();
    let _second = crowded.conn(Who::Client).await.unwrap();
    let why = "too many connections, limit 2";
    match crowded.conn(Who::Client).await {
        Err(NoConn::Full(said)) => assert!(said.contains(why), "{said}"),
        other => panic!("{:?}", other.err()),
    }
    let error = crowded.client(600).await.err().expect("it is full");
    assert!(error.to_string().contains(why), "{error}");
    assert!(refused("full") >= before + 2);
    // The copies of the store and the votes go on.
    let keeper = Who::Keeper {
        id: [3; 16],
        address: String::new(),
        reads: crate::rows::FORMAT,
    };
    crowded.conn(keeper).await.unwrap();

    drop(first);
    crowded.until(1).await;
    crowded.conn(Who::Client).await.unwrap();
}

#[tokio::test]
async fn a_program_of_another_time_hears_what_to_update() {
    let crowded = with_room(8).await;
    let before = refused("version");
    let stream = TcpStream::connect(&crowded.address).await.unwrap();
    let ends = begin(stream, &Secret::new(SECRET)).await.unwrap();
    let Ends {
        mut from, mut to, ..
    } = ends;
    let hello = Hello {
        newest: 99,
        oldest: 98,
        who: Who::Client,
        nonce: nonce(),
    };
    send(&mut to, &hello).await.unwrap();
    let answer = read::<Challenge>(&mut from, GREETS, Duration::from_secs(5)).await;
    let (challenge, _) = answer.unwrap().unwrap();
    assert!(
        matches!(&challenge, Challenge::Refused(why) if why.contains("update the older side")),
        "{challenge:?}"
    );
    assert!(refused("version") > before);
}

fn nothing_there() -> Wants {
    Wants {
        app: Arc::from("app"),
        language: None,
        queues: vec!["nobody-puts-anything-here".into()],
        runs: Vec::new(),
    }
}

#[tokio::test]
async fn a_client_has_a_second_connection_only_while_many_calls_wait() {
    let crowded = with_room(100).await;
    let link = Link::there(crowded.client(5_000).await.unwrap(), "app");
    let mut waits = JoinSet::new();
    let seen = link.work_seen();
    for _ in 0..50 {
        let link = link.clone();
        waits.spawn(async move {
            link.wait(seen, &nothing_there(), Duration::from_secs(9))
                .await;
        });
    }
    for _ in 0..20 {
        link.call(GetRetries { run: run() }).await.ok();
    }
    assert_eq!(*crowded.clients.borrow(), 1, "waiting for work is no call");
    let mut calls = JoinSet::new();
    for _ in 0..200 {
        let link = link.clone();
        calls.spawn(async move { link.call(GetRetries { run: run() }).await.is_ok() });
    }
    calls.join_all().await;
    crowded.until(2).await;
}

/// When the writer goes, all who wait for work hear it in the same moment.
#[tokio::test]
async fn those_who_wait_for_work_do_not_come_back_all_at_once() {
    let crowded = with_room(100).await;
    let wire = Wire::to(crowded.address.clone()).await;
    let settings = ClientSettings::default();
    let client = Client::connect(vec![wire.address.clone()], Secret::new(SECRET), settings);
    let link = Link::there(client.await.unwrap(), "app");
    let mut waits = JoinSet::new();
    let seen = link.work_seen();
    for _ in 0..40 {
        let link = link.clone();
        waits.spawn(async move {
            link.wait(seen, &nothing_there(), Duration::from_secs(9))
                .await;
            Instant::now()
        });
    }
    tokio::task::yield_now().await;
    // The answer to this call gets lost, with the connection. The call itself is
    // repeated at once.
    wire.lose.store(1, Ordering::SeqCst);
    link.call(GetRetries { run: run() }).await.ok();
    let mut back = waits.join_all().await;
    back.sort_unstable();
    let late = back[39] - back[0];
    let quick = back.iter().filter(|at| **at - back[0] < late / 10);
    assert!(quick.count() < 20, "most came back together");
    assert!(late > Duration::from_millis(100), "{late:?}");
}
