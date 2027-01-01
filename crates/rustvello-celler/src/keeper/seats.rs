//! `referee = "peers:a:7717,b:7717,c:7717"`: the seats of the referee that lives
//! in the keepers ([`rustvello_celler_repl::seats`]), over the connections that
//! keepers have anyway.
//!
//! A keeper whose address is one of these names holds that seat, whether it is on
//! the list or not. The seat answers from the first moment the keeper listens: the
//! others may need this vote before the store here is open. Its file lies in the
//! folder `seat` inside the folder of the keeper, beside the store.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::mpsc::{sync_channel, SyncSender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rustvello_celler_log::disk::{Disk, RealDisk};
use rustvello_celler_repl::seats::{
    Letter, Seat, SeatAnswer, SeatAsk, SeatTimes, SeatTransport, Seats, SeatsReferee,
};
use rustvello_celler_repl::{KeeperId, Referee};
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::gate::ask_again;
use super::settings::KeeperSettings;
use super::status::{KeeperStatus, Line};
use crate::net::conn::{Conn, NoConn};
use crate::net::server::{Clients, Place, Served, Server, Turn, SILENCE};
use crate::net::wire::{Ask, Tell, Who};
use crate::net::{AdminAsk, Secret};
use crate::rows::FORMAT;

/// How the setting begins.
const PEERS: &str = "peers:";
const FOLDER: &str = "seat";
/// Questions that wait for the disk of a seat. More are not taken: whoever asks
/// has given up the older ones by then.
const WAITING: usize = 32;

/// What a seat says, or why it is silent.
type Said = Result<SeatAnswer, String>;

fn wrong(message: String) -> RustvelloError {
    RustvelloError::Configuration { message }
}

fn seats_in(names: &str) -> RustvelloResult<Seats> {
    Seats::parse(names).map_err(|why| {
        wrong(format!(
            "the referee is `{PEERS}host:port,host:port,host:port`: {why}"
        ))
    })
}

// --- The side that asks ---

/// The referee of `peers:<names>`.
pub(crate) fn referee(names: &str, settings: &KeeperSettings) -> RustvelloResult<Arc<dyn Referee>> {
    let seats = seats_in(names)?;
    let secret = settings.secret()?;
    let address = settings.address.as_ref().unwrap_or(&settings.listen);
    let own = seats.position(address);
    let ways = seats.names().iter().enumerate().map(|(n, name)| {
        let near = (own == Some(n)).then(|| near(&settings.listen)).flatten();
        Arc::new(Way {
            address: near.unwrap_or_else(|| name.clone()),
            secret: secret.clone(),
            conn: Mutex::new(None),
        })
    });
    let ways = ways.collect();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("celler-seats")
        .enable_all()
        .build()
        .map_err(|error| RustvelloError::Infrastructure {
            kind: InfraErrorKind::Other,
            message: format!("no thread for the seats: {error}"),
            source: Some(Box::new(error)),
        })?;
    let ways = Ways {
        seats: seats.clone(),
        ways,
        runtime: Some(runtime),
    };
    let times = SeatTimes::below(settings.limit_ms);
    Ok(Arc::new(SeatsReferee::new(seats, ways, times)))
}

/// The own seat from here: a machine does not always reach itself by the name that
/// others use. `None`: the port is not known yet.
fn near(listen: &str) -> Option<String> {
    let Ok(mut at) = listen.parse::<SocketAddr>() else {
        return Some(listen.to_owned());
    };
    if at.ip().is_unspecified() {
        at.set_ip(match at.ip() {
            IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
            IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
        });
    }
    (at.port() != 0).then(|| at.to_string())
}

/// The ways to all seats, with threads of their own: whoever asks waits on its
/// thread, and may do so before the keeper runs.
struct Ways {
    seats: Seats,
    ways: Vec<Arc<Way>>,
    runtime: Option<Runtime>,
}

struct Way {
    address: String,
    secret: Secret,
    conn: Mutex<Option<Arc<Conn>>>,
}

impl SeatTransport for Ways {
    fn ask_all(
        &self,
        ask: &SeatAsk,
        at_most: Duration,
        each: &mut dyn FnMut(usize, Result<SeatAnswer, String>) -> bool,
    ) {
        let Some(runtime) = &self.runtime else {
            return;
        };
        let end = Instant::now() + at_most;
        let (to, said) = std::sync::mpsc::channel();
        for (n, way) in self.ways.iter().enumerate() {
            let letter = Letter {
                seats: self.seats.clone(),
                to: n,
                ask: ask.clone(),
            };
            let letter = Bytes::from(crate::row::encode(&letter));
            let (way, to) = (Arc::clone(way), to.clone());
            // It goes on when enough have answered: every seat should get the vote.
            runtime.spawn(async move {
                let answer = way.ask(letter, at_most).await;
                let _ = to.send((n, answer));
            });
        }
        drop(to);
        loop {
            let left = end.saturating_duration_since(Instant::now());
            let Ok((n, answer)) = said.recv_timeout(left) else {
                return;
            };
            if !each(n, answer) {
                return;
            }
        }
    }
}

impl Drop for Ways {
    fn drop(&mut self) {
        // Without waiting: this may be dropped where that is not allowed.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl Way {
    fn lock(&self) -> MutexGuard<'_, Option<Arc<Conn>>> {
        self.conn.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn ask(&self, letter: Bytes, at_most: Duration) -> Said {
        let asked = self.ask_now(letter, at_most);
        tokio::time::timeout(at_most, asked)
            .await
            .unwrap_or_else(|_| {
                // A machine that is gone does not close its connections.
                *self.lock() = None;
                Err("it does not answer in time".to_owned())
            })
    }

    async fn ask_now(&self, letter: Bytes, patience: Duration) -> Said {
        let text = |error: RustvelloError| error.to_string();
        let known = self.lock().clone().filter(|conn| !conn.is_gone());
        let conn = match known {
            Some(conn) => conn,
            None => {
                // One that asks a seat is no client, and no place either.
                let who = Who::Keeper {
                    id: KeeperId::default(),
                    address: String::new(),
                    reads: FORMAT,
                };
                let opened = Conn::open(&self.address, &self.secret, who, patience, SILENCE);
                let conn = opened.await.map_err(NoConn::error).map_err(text)?;
                *self.lock() = Some(Arc::clone(&conn));
                conn
            }
        };
        let asked = conn.ask(|no| Ask::Seat { no }, letter).await;
        match asked.map_err(text)?.next().await {
            Some((Tell::Answer { .. }, said)) => postcard::from_bytes::<Said>(&said)
                .unwrap_or_else(|error| Err(format!("its answer is not readable: {error}"))),
            Some(_) => Err("it does not know what a seat is".to_owned()),
            None => Err("the connection to it was lost".to_owned()),
        }
    }
}

// --- The side that votes ---

struct Question {
    letter: Bytes,
    at: Instant,
    back: oneshot::Sender<Bytes>,
}

/// The seat of this keeper. Its thread, and its hold on the folder, end with the
/// last of these.
#[derive(Clone)]
pub(crate) struct SeatDesk(SyncSender<Question>);

fn say(said: &Said) -> Bytes {
    Bytes::from(crate::row::encode(said))
}

/// The answer of a keeper that holds no seat.
pub(crate) fn no_seat() -> Bytes {
    say(&Err(
        "the keeper there holds no seat: its `address` has to be one of the names in `referee`"
            .to_owned(),
    ))
}

impl SeatDesk {
    /// The seat that the settings give to the keeper at `address`. `None`: it has
    /// none, and may use the referee all the same.
    pub fn of(settings: &KeeperSettings, address: &str) -> RustvelloResult<Option<Self>> {
        let Some(names) = settings.referee.strip_prefix(PEERS) else {
            return Ok(None);
        };
        let seats = seats_in(names)?;
        let Some(number) = seats.position(address) else {
            tracing::info!(%address, %seats, "this keeper holds no seat of the referee");
            return Ok(None);
        };
        let folder = settings.folder.join(FOLDER);
        let seat = Seat::new(real_disk(), folder, seats, number);
        let patience = SeatTimes::below(settings.limit_ms).answer;
        Self::start(seat, patience).map(Some)
    }

    /// One thread for the seat: a disk that hangs holds up only this one.
    fn start(mut seat: Seat, patience: Duration) -> RustvelloResult<Self> {
        let (to, questions) = sync_channel::<Question>(WAITING);
        std::thread::Builder::new()
            .name("celler-seat".into())
            .spawn(move || {
                // What is wrong with its file is in the log at once.
                let _ = seat.look();
                for question in questions {
                    // Nobody waits for it: spare the disk.
                    if question.at.elapsed() > patience || question.back.is_closed() {
                        continue;
                    }
                    let said = match postcard::from_bytes::<Letter>(&question.letter) {
                        Ok(letter) => seat.answer(&letter),
                        Err(error) => Err(format!("the question is not readable: {error}")),
                    };
                    let _ = question.back.send(say(&said));
                }
            })
            .map_err(|error| RustvelloError::Internal {
                message: format!("no thread for the seat of the referee: {error}"),
            })?;
        Ok(Self(to))
    }

    /// The answer to an [`Ask::Seat`], for the wire.
    pub async fn answer(&self, letter: Bytes) -> Bytes {
        let (back, answer) = oneshot::channel();
        let question = Question {
            letter,
            at: Instant::now(),
            back,
        };
        if self.0.try_send(question).is_err() {
            return say(&Err("the disk of this seat is busy".to_owned()));
        }
        let late = |_| say(&Err("the disk of this seat was busy".to_owned()));
        answer.await.unwrap_or_else(late)
    }
}

/// Never the refuge in memory: a vote that a power cut can take back is none.
fn real_disk() -> Arc<dyn Disk> {
    let disk = RealDisk::new();
    #[cfg(feature = "trouble")]
    let disk = rustvello_celler_log::trouble::wrap(disk);
    disk
}

// --- Before the store is open ---

/// A keeper that opens its store: only its seat answers.
struct Starts {
    address: String,
}

const STARTS: &str = "this keeper starts";

impl Served for Starts {
    fn store(&self) -> Option<[u8; 16]> {
        None
    }

    fn keeper(&self) -> KeeperId {
        [0; 16]
    }

    fn turn(&self, _copy: bool) -> Turn {
        Turn::Nobody(STARTS.into())
    }

    fn place(&self) -> Option<Place> {
        None
    }

    fn status(&self) -> KeeperStatus {
        KeeperStatus {
            address: self.address.clone(),
            lines: vec![Line::Starting],
            version: env!("CARGO_PKG_VERSION").into(),
            ..KeeperStatus::default()
        }
    }

    fn admin(&self, _ask: AdminAsk) -> RustvelloResult<String> {
        Err(ask_again(STARTS))
    }
}

/// What a keeper listens with.
pub(crate) struct Listens {
    pub listener: TcpListener,
    pub address: String,
    pub secret: Secret,
    pub clients: Clients,
}

/// Open the store with `start` while the seat answers already. The listener comes
/// back for the server of the store; the connections to the seat are made again.
pub(crate) async fn while_it_starts<T>(
    seat: Option<&SeatDesk>,
    listens: Listens,
    runtime: &Runtime,
    gone: &CancellationToken,
    start: impl std::future::Future<Output = RustvelloResult<T>> + Send,
) -> RustvelloResult<(T, TcpListener)> {
    let Listens {
        listener,
        address,
        secret,
        clients,
    } = listens;
    let Some(seat) = seat else {
        return Ok((start.await?, listener));
    };
    let ready = gone.child_token();
    let served = Arc::new(Starts { address });
    let server = Server::with_seat(served, secret, clients, Some(seat.clone()));
    let server = runtime.spawn(server.run(listener, ready.clone()));
    let started = start.await;
    ready.cancel();
    let listener = server.await.map_err(|error| RustvelloError::Internal {
        message: format!("the seat of the referee stopped listening: {error}"),
    })?;
    Ok((started?, listener))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use rustvello_celler_repl::{Record, RefereeError, Version};
    use tempfile::TempDir;
    use tokio::sync::watch;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::keeper::status::KeeperRole;
    use crate::keeper::{Keeper, KeeperHandle, StoreSettings};

    const PATIENCE: Duration = Duration::from_secs(30);

    /// A folder that goes at the end, also when a thread still writes into it.
    struct Folder(TempDir);

    impl Folder {
        fn new() -> Self {
            Self(TempDir::new().unwrap())
        }

        fn of(&self, name: &str) -> PathBuf {
            self.0.path().join(name)
        }
    }

    impl Drop for Folder {
        fn drop(&mut self) {
            let begin = Instant::now();
            while std::fs::remove_dir_all(self.0.path()).is_err()
                && self.0.path().exists()
                && begin.elapsed() < Duration::from_secs(5)
            {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    struct Running {
        gone: CancellationToken,
        server: JoinHandle<TcpListener>,
    }

    /// The seats of three keepers that have not opened their stores.
    struct Three {
        running: Vec<Option<Running>>,
        names: Vec<String>,
        folder: Folder,
    }

    impl Three {
        async fn new() -> Self {
            let mut listeners = Vec::new();
            for _ in 0..3 {
                listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
            }
            let names = listeners.iter().map(|at| at.local_addr().unwrap());
            let mut three = Self {
                running: Vec::new(),
                names: names.map(|at| at.to_string()).collect(),
                folder: Folder::new(),
            };
            for (n, listener) in listeners.into_iter().enumerate() {
                let running = three.serve(n, listener);
                three.running.push(Some(running));
            }
            three
        }

        fn settings(&self, name: &str, listen: &str) -> KeeperSettings {
            KeeperSettings {
                folder: self.folder.of(name),
                listen: listen.into(),
                referee: format!("{PEERS}{}", self.names.join(",")),
                // Far more than a busy disk needs.
                limit_ms: 30_000,
                ..KeeperSettings::default()
            }
        }

        fn serve(&self, n: usize, listener: TcpListener) -> Running {
            let address = self.names[n].clone();
            let settings = self.settings(&format!("keeper-{n}"), &address);
            let seat = SeatDesk::of(&settings, &address).unwrap();
            assert!(seat.is_some());
            let clients = Clients::new(watch::Sender::new(0));
            let served = Arc::new(Starts { address });
            let server = Server::with_seat(served, Secret::none(), clients, seat);
            let gone = CancellationToken::new();
            let server = tokio::spawn(server.run(listener, gone.clone()));
            Running { gone, server }
        }

        async fn stop(&mut self, n: usize) {
            let running = self.running[n].take().unwrap();
            running.gone.cancel();
            drop(running.server.await.unwrap());
        }

        async fn start(&mut self, n: usize) {
            let begin = Instant::now();
            let listener = loop {
                match TcpListener::bind(&self.names[n]).await {
                    Ok(listener) => break listener,
                    Err(error) => assert!(begin.elapsed() < PATIENCE, "{error}"),
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            self.running[n] = Some(self.serve(n, listener));
        }
    }

    fn record(epoch: u64) -> Record {
        Record {
            store: [1; 16],
            format: 1,
            epoch,
            writer: [2; 16],
            limit_ms: 5_000,
            list: Vec::new(),
            epochs: vec![(epoch, 1)],
            notes: Vec::new(),
            forced: false,
        }
    }

    async fn write(
        referee: &Arc<dyn Referee>,
        expect: Option<&Version>,
        epoch: u64,
    ) -> Result<Version, RefereeError> {
        let (referee, expect) = (Arc::clone(referee), expect.cloned());
        tokio::task::spawn_blocking(move || referee.write(expect.as_ref(), &record(epoch)))
            .await
            .unwrap()
    }

    async fn read(referee: &Arc<dyn Referee>) -> Result<Option<(Version, Record)>, RefereeError> {
        let referee = Arc::clone(referee);
        tokio::task::spawn_blocking(move || referee.read())
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn two_of_three_seats_go_on_and_one_alone_writes_nothing() {
        let mut three = Three::new().await;
        // A keeper without a seat asks as well.
        let settings = three.settings("keeper-4", "127.0.0.1:0");
        assert!(SeatDesk::of(&settings, "keeper-4.example.org:7717")
            .unwrap()
            .is_none());
        let referee = referee(&three.names.join(","), &settings).unwrap();
        assert_eq!(read(&referee).await, Ok(None));
        let first = write(&referee, None, 1).await.unwrap();

        three.stop(2).await;
        let second = write(&referee, Some(&first), 2).await.unwrap();
        assert_eq!(
            write(&referee, Some(&first), 9).await,
            Err(RefereeError::Changed)
        );

        three.stop(1).await;
        let alone = write(&referee, Some(&second), 3).await;
        assert!(
            matches!(alone, Err(RefereeError::Away(_) | RefereeError::Unclear(_))),
            "{alone:?}"
        );
        let looked = read(&referee).await;
        assert!(matches!(looked, Err(RefereeError::Away(_))), "{looked:?}");

        // From its disk. Its last life may hold the folder for a moment.
        three.start(1).await;
        let begin = Instant::now();
        let now = loop {
            match read(&referee).await {
                Ok(now) => break now,
                Err(error) => assert!(begin.elapsed() < PATIENCE, "{error}"),
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(now, Some((second, record(2))), "nothing was written");
    }

    #[test]
    fn the_own_seat_is_reached_on_this_machine() {
        assert_eq!(near("0.0.0.0:7717").as_deref(), Some("127.0.0.1:7717"));
        assert_eq!(near("[::]:7717").as_deref(), Some("[::1]:7717"));
        assert_eq!(near("10.0.0.7:7717").as_deref(), Some("10.0.0.7:7717"));
        assert_eq!(near("keeper-1:7717").as_deref(), Some("keeper-1:7717"));
        assert_eq!(near("0.0.0.0:0"), None);
    }

    #[test]
    fn a_wrong_set_of_seats_is_an_error_of_the_settings() {
        for names in ["", "a:7717,b:7717", "a:7717,a:7717,b:7717", "0.0.0.0:7717"] {
            let made = referee(names, &KeeperSettings::default());
            let error = made.err().expect(names).to_string();
            assert!(error.contains("peers:"), "{names}: {error}");
        }
    }

    // --- Whole keepers ---

    async fn keeper(settings: KeeperSettings) -> RustvelloResult<KeeperHandle> {
        let names = settings.referee.strip_prefix(PEERS).unwrap();
        let referee = referee(names, &settings)?;
        Keeper::start_on_disk(settings, Some(referee), real_disk()).await
    }

    /// The names have to be known before the first one listens, so a port can be
    /// taken by somebody else in between: then others are tried.
    async fn three_keepers(folder: &Folder) -> Vec<Option<KeeperHandle>> {
        let mut last = None;
        for turn in 0..10 {
            let free: Vec<_> = (0..3)
                .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
                .collect();
            let names: Vec<String> = free
                .iter()
                .map(|at| at.local_addr().unwrap().to_string())
                .collect();
            drop(free);
            let settings = |n: usize| KeeperSettings {
                folder: folder.of(&format!("{turn}-keeper-{n}")),
                listen: names[n].clone(),
                referee: format!("{PEERS}{}", names.join(",")),
                limit_ms: 500,
                silent_ms: 900,
                start_ms: 2_500,
                store: StoreSettings {
                    nightly_hour: None,
                    log_file_bytes: 1 << 20,
                    ..StoreSettings::default()
                },
                ..KeeperSettings::default()
            };
            let started = tokio::join!(
                keeper(settings(0)),
                keeper(settings(1)),
                keeper(settings(2))
            );
            match started {
                (Ok(a), Ok(b), Ok(c)) => return vec![Some(a), Some(b), Some(c)],
                (a, b, c) => last = [a.err(), b.err(), c.err()].into_iter().flatten().next(),
            }
        }
        panic!("the keepers do not start: {last:?}");
    }

    /// Until the writer has so many places and all is well, but for a seat that is lost
    /// with its keeper: the page says so soon after, or only after this has looked.
    async fn until_listed(keepers: &[Option<KeeperHandle>], places: usize) -> usize {
        let begin = Instant::now();
        loop {
            let pages: Vec<_> = keepers
                .iter()
                .map(|keeper| keeper.as_ref().map(KeeperHandle::status))
                .collect();
            let writes = pages.iter().position(|page| {
                page.as_ref().is_some_and(|page| {
                    let well = |line: &Line| matches!(line, Line::Ok | Line::SeatLost { .. });
                    page.role == KeeperRole::Writer
                        && page.places.len() == places
                        && page.lines.iter().all(well)
                })
            });
            if let Some(writer) = writes {
                return writer;
            }
            assert!(begin.elapsed() < PATIENCE, "never {places}: {pages:#?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn three_keepers_are_their_own_referee() {
        let folder = Folder::new();
        let mut keepers = three_keepers(&folder).await;
        let writer = until_listed(&keepers, 3).await;
        // The two that are left are enough to change the list, also when the one
        // that is lost was the writer.
        drop(keepers[writer].take());
        let next = until_listed(&keepers, 2).await;
        assert_ne!(writer, next);
        drop(keepers);
    }
}
