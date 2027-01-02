//! The side that listens: proves the secret, runs calls through the door, and
//! passes files and the messages of other keepers.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use rustvello_celler_log::folder::Kind as FileKind;
use rustvello_celler_repl::KeeperId;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::{BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

use super::conn::write_all;
use super::errors::WireError;
use super::handed::{Hand, Handed};
pub(crate) use super::room::Clients;
use super::room::{Present, Strangers, Why, REFUSED, STRANGERS};
use super::secret::{nonce, same, Secret};
use super::stream::{accept, is_tls, Ends, Incoming, Outgoing};
use super::wire::{
    read, send, some, Ask, Challenge, Hello, Proof, Ready, Talk, Tell, Versions, Welcome, Who,
    WireKind, GREETS, LARGEST, LARGEST_CALL, LONGEST_WAIT, PIECE,
};
use super::{AdminAsk, FileInfo, FolderInfo};
use crate::call::{from_wire, to_wire, Entry, Kind, Local, Reply, RequestId};
use crate::calls::entries;
use crate::care::machine::share;
use crate::keeper::decider::{Back, Shared};
use crate::keeper::files::{connections_allowed, from_log, StoreFiles};
use crate::keeper::folder_store::{begin_file, blocking, end_file, ship};
use crate::keeper::gate::{ask_again, is_ask_again, is_bad_read};
use crate::keeper::hex;
use crate::keeper::seats::{no_seat, SeatDesk};
use crate::keeper::status::KeeperStatus;
use crate::link::{Door, Wants};

const PATIENCE: Duration = Duration::from_secs(10);
/// Calls of one connection that are at work or wait.
const OPEN_CALLS: usize = 1_024;
const OPEN_WAITS: usize = 4_096;
/// Memory for the calls of all clients that are at work or wait (rule 25): so many
/// bytes, and at most so many hundredths of what this process may have.
const CALLS: (u64, u64) = (512 << 20, 10);
/// The same for pieces of files: on a slow disk they must not hold up the calls,
/// and signs of life among them.
const FILES: (u64, u64) = (128 << 20, 4);
/// Answers that wait for one connection that takes them slowly, KiB.
const ANSWERS_KIB: usize = 16 << 10;
const QUEUE: usize = 256;
/// Each connection takes two of them, and there may be thousands.
const BUFFER: usize = 16 << 10;
/// The other side sends something at least three times in this time.
pub(crate) const SILENCE: Duration = Duration::from_secs(6);

/// When the next piece of a file does not come for so long, whoever sent it gave up.
const STOPPED: Duration = Duration::from_secs(600);

/// The most time that a client can give a call, ms: far more than it does.
const MOST_LEFT: u64 = 24 * 3_600_000;

/// Who runs a call now.
pub(crate) enum Turn {
    Here {
        door: Arc<dyn Door>,
        /// How old the state of a copy may be.
        age_ms: Option<u64>,
    },
    /// The keeper at this address, when it is known.
    Other(Option<String>),
    /// Nobody at the moment.
    Nobody(String),
}

/// The folder that is served.
#[derive(Clone)]
pub(crate) struct Place {
    pub back: Arc<dyn Back>,
    pub files: Arc<StoreFiles>,
    pub shared: Arc<Shared>,
    /// The last position that is known to be accepted.
    pub accepted: u64,
    /// The folder is given back: work on it ends.
    pub ended: CancellationToken,
}

/// What stands behind the listening side. Every function answers at once, but
/// [`Served::status`] and [`Served::admin`], which are asked on a thread where
/// waiting is fine.
#[async_trait]
pub(crate) trait Served: Send + Sync + 'static {
    fn store(&self) -> Option<[u8; 16]>;
    fn keeper(&self) -> KeeperId;
    /// `copy`: it is a read that a copy may answer.
    fn turn(&self, copy: bool) -> Turn;
    fn place(&self) -> Option<Place>;
    fn status(&self) -> KeeperStatus;
    fn admin(&self, ask: AdminAsk) -> RustvelloResult<String>;
    /// Another keeper with the secret has connected. `reads`: the newest format of rows
    /// that it knows.
    fn met(&self, id: KeeperId, address: &str, reads: u32) {
        let _ = (id, address, reads);
    }
    /// Another keeper begins to copy files: those that come later go there too.
    fn copies(&self, id: KeeperId, address: &str) {
        let _ = (id, address);
    }
    /// A message of the keeper `from` to the folder `to`. Waits while too much
    /// of what came before is not done.
    async fn heard(&self, to: KeeperId, from: KeeperId, message: Bytes) {
        let _ = (to, from, message);
    }
}

pub(crate) struct Server {
    served: Arc<dyn Served>,
    secret: Secret,
    calls: HashMap<&'static str, &'static Entry>,
    strangers: Strangers,
    clients: Clients,
    /// The most clients at the same time.
    most: usize,
    seat: Option<SeatDesk>,
    memory: Budget,
    files_memory: Budget,
    handed: Arc<Handed>,
}

/// Memory for what came over the network, in KiB, and all that there is of it.
struct Budget(Arc<Semaphore>, u32);

impl Budget {
    fn new((wanted, hundredths): (u64, u64)) -> Self {
        let kib = u32::try_from(share(wanted, hundredths) >> 10).unwrap_or(u32::MAX);
        let kib = kib.max(1);
        Self(Arc::new(Semaphore::new(kib as usize)), kib)
    }

    /// For so many bytes, held until they are used. What is larger than all of it
    /// comes when nothing else is there.
    async fn take(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let kib = u32::try_from(bytes / 1024 + 1).unwrap_or(u32::MAX);
        let kib = kib.min(self.1);
        Arc::clone(&self.0).acquire_many_owned(kib).await.ok()
    }
}

/// Listen on `address`. Without a secret only for this machine itself.
pub(crate) async fn listen(address: &str, secret: &Secret) -> RustvelloResult<TcpListener> {
    let wrong = |message: String| RustvelloError::Configuration { message };
    let addresses: Vec<SocketAddr> = tokio::net::lookup_host(address)
        .await
        .map_err(|error| wrong(format!("cannot listen on {address}: {error}")))?
        .collect();
    if secret.is_none() && !addresses.iter().all(|at| at.ip().is_loopback()) {
        return Err(wrong(format!(
            "without a secret a keeper only listens on this machine itself, and {address} is \
             reached from others: give it a secret (a file or an environment variable)"
        )));
    }
    TcpListener::bind(&addresses[..])
        .await
        .map_err(|error| wrong(format!("cannot listen on {address}: {error}")))
}

impl Server {
    pub fn new(served: Arc<dyn Served>, secret: Secret, clients: Clients) -> Arc<Self> {
        Self::with_seat(served, secret, clients, None)
    }

    /// For a keeper that holds a seat of the referee.
    pub fn with_seat(
        served: Arc<dyn Served>,
        secret: Secret,
        clients: Clients,
        seat: Option<SeatDesk>,
    ) -> Arc<Self> {
        Self::with_room(served, secret, clients, seat, connections_allowed())
    }

    /// For at most so many connections, those that still greet among them.
    pub fn with_room(
        served: Arc<dyn Served>,
        secret: Secret,
        clients: Clients,
        seat: Option<SeatDesk>,
        connections: usize,
    ) -> Arc<Self> {
        let strangers = STRANGERS.min(connections / 4).max(1);
        Arc::new(Self {
            served,
            secret,
            calls: entries().map(|entry| (entry.name, entry)).collect(),
            strangers: Strangers::new(strangers),
            most: connections.saturating_sub(strangers).max(1),
            clients,
            seat,
            memory: Budget::new(CALLS),
            files_memory: Budget::new(FILES),
            handed: Arc::default(),
        })
    }

    /// Take connections until `gone`. The listener comes back: another server may go
    /// on with it.
    pub async fn run(
        self: Arc<Self>,
        listener: TcpListener,
        gone: CancellationToken,
    ) -> TcpListener {
        loop {
            let next = async {
                self.strangers.room().await;
                listener.accept().await
            };
            let taken = tokio::select! {
                taken = next => taken,
                () = gone.cancelled() => return listener,
            };
            match taken {
                Ok((stream, _)) => {
                    let gone = gone.child_token();
                    let stranger = self.strangers.comes(gone.clone());
                    tokio::spawn(Arc::clone(&self).connection(stream, stranger, gone));
                }
                Err(error) => {
                    // Too many open files, for example: the others go on.
                    if REFUSED.count(Why::Files) {
                        tracing::warn!(%error, "connections cannot be taken");
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    async fn connection(
        self: Arc<Self>,
        stream: TcpStream,
        stranger: u64,
        gone: CancellationToken,
    ) {
        let _ = stream.set_nodelay(true);
        let greeted = tokio::select! {
            greeted = tokio::time::timeout(PATIENCE, self.greet(stream)) => greeted,
            () = gone.cancelled() => Ok(Ok(None)),
        };
        self.strangers.is_known(stranger);
        let Ok(Ok(Some(greeted))) = greeted else {
            return;
        };
        let Greeted {
            from,
            to,
            who,
            keeper,
            protocol,
            present: _present,
        } = greeted;
        let (out, queue) = mpsc::channel(QUEUE);
        let talk = Talk {
            protocol,
            most: LARGEST,
        };
        tokio::spawn(write_all(
            to,
            queue,
            || Tell::Pong,
            talk,
            SILENCE / 3,
            gone.clone(),
        ));
        let session = Session {
            hand: Hand::new(&self.handed, stranger, gone.clone()),
            server: self,
            who,
            keeper,
            out: Out::new(out, talk),
            open: Arc::new(Semaphore::new(OPEN_CALLS)),
            waits: Arc::new(Semaphore::new(OPEN_WAITS)),
            uploads: Uploads::default(),
            gone: gone.clone(),
        };
        tokio::select! {
            () = session.run(from) => {}
            () = gone.cancelled() => {}
        }
        gone.cancel();
    }

    /// `None`: refused, and the other side was told why.
    async fn greet(&self, stream: TcpStream) -> RustvelloResult<Option<Greeted>> {
        let is_tls = some(PATIENCE, is_tls(&stream)).await?;
        let Ends { from, to, bound } = if is_tls {
            some(PATIENCE, accept(stream)).await?
        } else {
            Ends::clear(stream)
        };
        let mut from = BufReader::with_capacity(BUFFER, from);
        let mut to = BufWriter::with_capacity(BUFFER, to);
        let Some((hello, _)) = read::<Hello>(&mut from, GREETS, PATIENCE).await? else {
            return Ok(None);
        };
        // Whoever has a secret begins with TLS. The other way round the proof fails below.
        if !is_tls && !self.secret.is_none() {
            if REFUSED.count(Why::Secret) {
                tracing::warn!("a connection without a secret was refused");
            }
            let why = "this store has a secret, and you gave none".to_owned();
            send(&mut to, &Challenge::Refused(why)).await?;
            return Ok(None);
        }
        let theirs = Versions {
            oldest: hello.oldest,
            newest: hello.newest,
        };
        let protocol = match Versions::with(&hello.who).agree(theirs) {
            Ok(protocol) => protocol,
            Err(why) => {
                if REFUSED.count(Why::Version) {
                    // The other side may be a keeper that nobody looks at.
                    tracing::warn!(who = ?hello.who, "a connection was refused: {why}");
                }
                send(&mut to, &Challenge::Refused(why)).await?;
                return Ok(None);
            }
        };
        let mine = nonce();
        let go = Challenge::Go {
            protocol,
            nonce: mine,
        };
        send(&mut to, &go).await?;
        let Some((Proof(proof), _)) = read::<Proof>(&mut from, GREETS, PATIENCE).await? else {
            return Ok(None);
        };
        let who = crate::row::encode(&hello.who);
        let proves = |side: &[u8]| {
            self.secret
                .proof(&[side, &hello.nonce, &mine, &who, &bound])
        };
        if !same(&proof, &proves(b"client")) {
            if REFUSED.count(Why::Secret) {
                tracing::warn!("a connection with a wrong secret was refused");
            }
            let why = "the secret is not the one of this store".to_owned();
            send(&mut to, &Welcome::Refused(why)).await?;
            return Ok(None);
        }
        // Other keepers always get in: they bring the copies and the votes.
        let present = match &hello.who {
            Who::Client => {
                let present = Present::new(&self.clients, self.most);
                if present.is_none() {
                    let why = format!("too many connections, limit {}", self.most);
                    if REFUSED.count(Why::Full) {
                        tracing::warn!(
                            "a client was refused: {why}. Raise the limit for open files of \
                             this process (ulimit -n), or use fewer worker processes"
                        );
                    }
                    send(&mut to, &Welcome::Full(why)).await?;
                    return Ok(None);
                }
                present
            }
            Who::Keeper { .. } => None,
        };
        let keeper = self.served.keeper();
        let welcome = Welcome::Ready {
            proof: proves(b"keeper"),
            store: self.served.store(),
            keeper,
        };
        send(&mut to, &welcome).await?;
        Ok(Some(Greeted {
            from,
            to,
            who: hello.who,
            keeper,
            protocol,
            present,
        }))
    }
}

/// A connection that got in.
struct Greeted {
    from: BufReader<Incoming>,
    to: BufWriter<Outgoing>,
    who: Who,
    /// The id that it was told.
    keeper: KeeperId,
    protocol: u32,
    /// Only a client counts.
    present: Option<Present>,
}

/// The answers of one connection leave here, and the memory for those that wait
/// until the other side takes them.
#[derive(Clone)]
struct Out(mpsc::Sender<Ready>, Arc<Semaphore>, Talk);

impl Out {
    fn new(to: mpsc::Sender<Ready>, talk: Talk) -> Self {
        Self(to, Arc::new(Semaphore::new(ANSWERS_KIB)), talk)
    }

    /// `false`: the connection is gone.
    async fn tell(&self, tell: Tell, body: Bytes) -> bool {
        let kib = (body.len() / 1024 + 1).min(ANSWERS_KIB) as u32;
        let held = Arc::clone(&self.1).acquire_many_owned(kib).await.ok();
        let ready = Ready::new(&tell, body, self.2).or_else(|error| {
            let no = tell.no().unwrap_or_default();
            Ready::new(&Tell::Failed { no }, wire_error(&error), self.2)
        });
        match ready {
            Ok(mut ready) => {
                ready.held = held;
                self.0.send(ready).await.is_ok()
            }
            Err(_) => false,
        }
    }

    async fn failed(&self, no: u64, error: &RustvelloError) {
        if is_ask_again(error) {
            let why = error.to_string();
            self.tell(Tell::Again { no, why }, Bytes::new()).await;
        } else {
            self.tell(Tell::Failed { no }, wire_error(error)).await;
        }
    }

    async fn done<T: Serialize>(&self, no: u64, done: RustvelloResult<T>) {
        match done.and_then(|answer| to_wire(&answer)) {
            Ok(answer) => {
                self.tell(answer_to(no), Bytes::from(answer)).await;
            }
            Err(error) => self.failed(no, &error).await,
        }
    }

    async fn not_here(&self, no: u64, turn: Turn) {
        let tell = match turn {
            Turn::Other(writer) => Tell::NotMe { no, writer },
            Turn::Nobody(why) => Tell::Again { no, why },
            Turn::Here { .. } => return,
        };
        self.tell(tell, Bytes::new()).await;
    }
}

/// The answer to a question that is no call.
fn answer_to(no: u64) -> Tell {
    Tell::Answer {
        no,
        age_ms: None,
        memory: false,
    }
}

fn wire_error(error: &RustvelloError) -> Bytes {
    // Numbers, names and texts can always be encoded.
    Bytes::from(to_wire(&WireError::from(error)).unwrap_or_default())
}

/// A piece, whether it is the last one, and its share of the memory.
type Piece = (Bytes, bool, OwnedSemaphorePermit);

/// The files that come in over one connection, by the number of their question.
#[derive(Default)]
struct Uploads(HashMap<u64, mpsc::Sender<Piece>>);

impl Uploads {
    /// The pieces of a new file. Those that ended before their last piece came are
    /// forgotten: a connection lives as long as its client.
    fn begin(&mut self, no: u64) -> mpsc::Receiver<Piece> {
        let (to, pieces) = mpsc::channel(4);
        self.0.retain(|_, upload| !upload.is_closed());
        self.0.insert(no, to);
        pieces
    }
}

/// A call as it came.
struct Asked {
    no: u64,
    app: Option<Arc<str>>,
    name: String,
    request: Option<RequestId>,
    copy: bool,
    /// Nobody waits for its answer after this.
    late: Instant,
    body: Bytes,
}

struct Session {
    server: Arc<Server>,
    who: Who,
    /// The id that the other side was told.
    keeper: KeeperId,
    out: Out,
    open: Arc<Semaphore>,
    waits: Arc<Semaphore>,
    uploads: Uploads,
    gone: CancellationToken,
    hand: Hand,
}

impl Drop for Session {
    fn drop(&mut self) {
        let left = self.hand.ends();
        if left.is_empty() {
            return;
        }
        tracing::debug!(
            runs = left.len(),
            "a connection ended before its worker took what it was given; others get it"
        );
        // If another keeper writes now, the leases give them back.
        if let Turn::Here { door, .. } = self.server.served.turn(false) {
            for (app, back) in left {
                door.submit(Local::new(app, back).0);
            }
        }
    }
}

impl Session {
    async fn run(mut self, mut from: BufReader<Incoming>) {
        let most = match &self.who {
            Who::Client => LARGEST_CALL,
            Who::Keeper { id, address, reads } => {
                self.server.served.met(*id, address, *reads);
                LARGEST
            }
        };
        let talk = Talk { most, ..self.out.2 };
        loop {
            match read::<Ask>(&mut from, talk, SILENCE).await {
                Ok(Some((ask, body))) => self.take(ask, body).await,
                Ok(None) => return,
                Err(error) => {
                    tracing::debug!(%error, "a connection ended");
                    return;
                }
            }
        }
    }

    /// Work that ends with the connection.
    fn spawn(&self, work: impl std::future::Future<Output = ()> + Send + 'static) {
        let gone = self.gone.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = work => {}
                () = gone.cancelled() => {}
            }
        });
    }

    async fn take(&mut self, ask: Ask, body: Bytes) {
        let served = &self.server.served;
        let out = self.out.clone();
        match ask {
            // Without waiting: when much waits to be sent, that is sign enough.
            Ask::Ping => {
                if let Ok(pong) = Ready::new(&Tell::Pong, Bytes::new(), out.2) {
                    let _ = out.0.try_send(pong);
                }
            }
            Ask::Call {
                no,
                app,
                name,
                request,
                copy,
                left_ms,
            } => {
                let late = Instant::now() + Duration::from_millis(left_ms.min(MOST_LEFT));
                let asked = Asked {
                    no,
                    app: app.map(Arc::from),
                    name,
                    request,
                    copy,
                    late,
                    body,
                };
                self.call(asked).await;
            }
            Ask::WaitForWork {
                no,
                seen,
                at_most_ms,
            } => {
                let door = match served.turn(false) {
                    Turn::Here { door, .. } => door,
                    other => return out.not_here(no, other).await,
                };
                let wants = (!body.is_empty()).then(|| from_wire::<Wants>(&body));
                let wants = match wants.transpose() {
                    Ok(wants) => wants,
                    Err(error) => return out.failed(no, &error).await,
                };
                let Ok(open) = Arc::clone(&self.waits).acquire_owned().await else {
                    return;
                };
                self.spawn(async move {
                    let _open = open;
                    if let Some(wants) = wants {
                        let at_most = Duration::from_millis(at_most_ms).min(LONGEST_WAIT);
                        door.wait(seen, &wants, at_most).await;
                    }
                    let seen = door.work_seen();
                    out.tell(Tell::Work { no, seen }, Bytes::new()).await;
                });
            }
            Ask::PutFile {
                no,
                kind,
                name,
                note,
            } => self.put_file(no, kind, name, note).await,
            Ask::Piece { no, last } => {
                // Its file may have ended already: it was there, or it failed.
                if let Some(upload) = self.uploads.0.get(&no) {
                    let all = &self.server.files_memory;
                    if let Some(memory) = all.take(body.len()).await {
                        let _ = upload.send((body, last, memory)).await;
                    }
                }
                if last {
                    self.uploads.0.remove(&no);
                }
            }
            Ask::GetFile { no, kind, name } => {
                let Some(place) = served.place() else {
                    return out.failed(no, &no_folder()).await;
                };
                self.spawn(async move {
                    if let Err(error) = give_file(&out, no, &place, kind, &name).await {
                        out.failed(no, &error).await;
                    }
                });
            }
            Ask::Status { no } => {
                let served = Arc::clone(served);
                self.spawn(async move {
                    out.done(no, blocking(move || served.status()).await).await;
                });
            }
            Ask::Admin { no } => {
                let served = Arc::clone(served);
                self.spawn(async move {
                    let done = match from_wire::<AdminAsk>(&body) {
                        Ok(ask) => blocking(move || served.admin(ask))
                            .await
                            .and_then(|done| done),
                        Err(error) => Err(error),
                    };
                    out.done(no, done).await;
                });
            }
            Ask::End { no, note } => {
                out.done(no, crate::auto::end_this_process(&note)).await;
            }
            Ask::Seat { no } => {
                let seat = self.server.seat.clone();
                self.spawn(async move {
                    let said = match seat {
                        Some(seat) => seat.answer(body).await,
                        None => no_seat(),
                    };
                    out.tell(answer_to(no), said).await;
                });
            }
            Ask::Say => {
                // It was meant for the folder of the greeting (rule 1).
                if served.keeper() != self.keeper {
                    return self.gone.cancel();
                }
                if let Who::Keeper { id, .. } = &self.who {
                    served.heard(self.keeper, *id, body).await;
                }
            }
            Ask::LookAtFolder { no } => {
                // Before the look: no file may fall between the two.
                if let Who::Keeper { id, address, .. } = &self.who {
                    served.copies(*id, address);
                }
                let folder = served.place().ok_or_else(no_folder).map(|place| {
                    place.shared.is_copied();
                    let reader = place.files.reader();
                    let facts = reader.facts();
                    FolderInfo {
                        store: facts.store,
                        format: facts.format,
                        before: reader.before_first(),
                        accepted: place.accepted,
                        files: reader.files().iter().filter_map(FileInfo::of).collect(),
                    }
                });
                out.done(no, folder).await;
            }
            Ask::GetLog { no, after } => {
                let Some(place) = served.place() else {
                    return out.failed(no, &no_folder()).await;
                };
                self.spawn(async move {
                    if let Err(error) = give_log(&out, no, &place, after).await {
                        out.failed(no, &error).await;
                    }
                });
            }
        }
    }

    async fn call(&self, asked: Asked) {
        let Asked {
            no,
            app,
            name,
            request,
            copy,
            late,
            body,
        } = asked;
        let out = self.out.clone();
        let Some(entry) = self.server.calls.get(name.as_str()) else {
            let unknown = RustvelloError::NotSupported {
                backend: "this version of the Celler keeper".into(),
                method: name,
            };
            return out.failed(no, &unknown).await;
        };
        let turn = self.server.served.turn(copy && entry.kind == Kind::Read);
        let (door, age_ms) = match turn {
            Turn::Here { door, age_ms } => (door, age_ms),
            other => return out.not_here(no, other).await,
        };
        // Both hold this connection back, not the others.
        let Ok(open) = Arc::clone(&self.open).acquire_owned().await else {
            return;
        };
        let Some(memory) = self.server.memory.take(body.len()).await else {
            return;
        };
        let hand = Some(self.hand.clone());
        // It may have waited here for the calls before it.
        let left = late.saturating_duration_since(Instant::now());
        let (job, answer) = match entry.start(app, request, Some(left), hand, &body) {
            Ok(started) => started,
            Err(error) => return out.failed(no, &error).await,
        };
        drop(body);
        door.room().await;
        let asked = Instant::now();
        // Submitted here and not in the task: in the order in which they came.
        door.submit(job);
        let server = Arc::clone(&self.server);
        self.spawn(async move {
            let _held = (open, memory);
            let (reply, on_memory) = match answer.await {
                Err(_) => (Err(ask_again("the store has stopped")), false),
                Ok(Err(error)) => (Err(error), false),
                Ok(Ok(reply)) => {
                    let (reply, on_memory) = reply.ground();
                    (Ok(reply), on_memory)
                }
            };
            let answer = match reply {
                Err(error) => Err(error),
                Ok(Reply::Now(answer)) => Ok(answer),
                Ok(Reply::Ready(encode)) => encode(),
                // It reads files: a slow disk must not hold up the network.
                Ok(later) => {
                    let read = blocking(move || later.resolve(&*door.files())).await;
                    read.and_then(|answer| answer)
                }
            };
            match answer {
                Ok(answer) => {
                    // It may have waited at the gate.
                    let waited = u64::try_from(asked.elapsed().as_millis()).unwrap_or(u64::MAX);
                    let age_ms = age_ms.map(|age| age.saturating_add(waited));
                    let tell = Tell::Answer {
                        no,
                        age_ms,
                        memory: on_memory,
                    };
                    out.tell(tell, Bytes::from(answer)).await;
                }
                Err(error) if is_bad_read(&error) => {
                    if let Some(place) = server.served.place() {
                        place.shared.bad_reads.fetch_add(1, Ordering::Relaxed);
                    }
                    out.failed(no, &ask_again(error.to_string())).await;
                }
                Err(error) => out.failed(no, &error).await,
            }
        });
    }

    /// Pieces with this number follow. From a client the file goes on to every
    /// place; from a keeper it is for this folder.
    async fn put_file(&mut self, no: u64, kind: WireKind, name: String, note: Vec<u8>) {
        let out = self.out.clone();
        let to_all = self.who == Who::Client;
        if to_all {
            if kind != WireKind::Payload {
                let error = RustvelloError::Configuration {
                    message: "a client stores payload files only".into(),
                };
                return out.failed(no, &error).await;
            }
            match self.server.served.turn(false) {
                Turn::Here { .. } => {}
                other => return out.not_here(no, other).await,
            }
        }
        let Some(place) = self.server.served.place() else {
            return out.failed(no, &no_folder()).await;
        };
        let pieces = self.uploads.begin(no);
        self.spawn(async move {
            // A new file holds the folder, and the next life of this keeper waits
            // for the folder.
            let stored = tokio::select! {
                biased;
                () = place.ended.cancelled() => Err(ask_again("this keeper changes its folder")),
                stored = take_file(&place, kind.into(), &name, note, pieces, to_all) => stored,
            };
            out.done(no, stored).await;
        });
    }
}

fn no_folder() -> RustvelloError {
    ask_again("this keeper has no folder of the store yet")
}

impl From<WireKind> for FileKind {
    fn from(kind: WireKind) -> Self {
        match kind {
            WireKind::Snapshot => Self::Snapshot,
            WireKind::Payload => Self::Payload,
            WireKind::Cold => Self::Cold,
        }
    }
}

async fn take_file(
    place: &Place,
    kind: FileKind,
    name: &str,
    note: Vec<u8>,
    mut pieces: mpsc::Receiver<Piece>,
    to_all: bool,
) -> RustvelloResult<()> {
    if let Some(mut file) = begin_file(&place.back, &place.files, kind, name).await? {
        let mut sum = Sha256::new();
        let mut size = 0;
        loop {
            let next = tokio::time::timeout(STOPPED, pieces.recv()).await;
            let Some((piece, last, memory)) = next.ok().flatten() else {
                return Err(ask_again("a file did not come to its end"));
            };
            size += piece.len() as u64;
            if to_all {
                place.shared.room_for(size)?;
            }
            (file, sum) = blocking(move || {
                sum.update(&piece);
                file.write(&piece).map(|()| (file, sum))
            })
            .await?
            .map_err(from_log)?;
            drop(memory);
            if last {
                break;
            }
        }
        // Its name is its checksum: a wrong one would be found only much later.
        if kind == FileKind::Payload && hex(&sum.finalize()) != name {
            return Err(RustvelloError::payload_corrupt(format!(
                "the payload {name} was changed on its way to the store"
            )));
        }
        let file = blocking(move || file.finish().map(|()| file))
            .await?
            .map_err(from_log)?;
        end_file(&place.back, &place.files, kind, name, note, file).await?;
    }
    if to_all {
        ship(&place.back, kind, name).await?;
    }
    Ok(())
}

async fn give_file(
    out: &Out,
    no: u64,
    place: &Place,
    kind: WireKind,
    name: &str,
) -> RustvelloResult<()> {
    let reader = place.files.reader().clone();
    let named = reader.file(kind.into(), name).map_err(from_log)?;
    let Some(named) = named else {
        out.tell(Tell::NoFile { no }, Bytes::new()).await;
        return Ok(());
    };
    let mut at = 0;
    loop {
        place.shared.is_copied();
        let length = usize::try_from(named.size - at).map_or(PIECE, |left| left.min(PIECE));
        let (reader, name) = (reader.clone(), name.to_owned());
        let piece = blocking(move || reader.read_file(kind.into(), &name, at, length))
            .await?
            .map_err(from_log)?;
        at += length as u64;
        let last = at >= named.size;
        if !out.tell(Tell::Piece { no, last }, piece).await || last {
            return Ok(());
        }
    }
}

/// Frames that are read at once: up to so many, or so many bytes.
const FRAMES: usize = 256;
const FRAME_BYTES: usize = 4 << 20;

async fn give_log(out: &Out, no: u64, place: &Place, after: u64) -> RustvelloResult<()> {
    let up_to = place.accepted;
    let mut frames = place.files.reader().frames(after + 1);
    let mut at = after;
    while at < up_to {
        place.shared.is_copied();
        let read;
        (frames, read) = blocking(move || {
            let (mut read, mut bytes) = (Vec::new(), 0);
            while read.len() < FRAMES && bytes < FRAME_BYTES {
                let Some(frame) = frames.next() else { break };
                if let Ok(frame) = &frame {
                    bytes += frame.bytes().len();
                }
                read.push(frame);
            }
            (frames, read)
        })
        .await?;
        if read.is_empty() {
            return Err(ask_again("the log ends before its accepted end"));
        }
        for frame in read {
            let frame = frame.map_err(from_log)?;
            at = frame.head.position;
            if at > up_to {
                return Ok(());
            }
            let last = at == up_to;
            if !out
                .tell(Tell::Piece { no, last }, frame.bytes().clone())
                .await
            {
                return Ok(());
            }
        }
    }
    if after >= up_to {
        out.tell(Tell::Piece { no, last: true }, Bytes::new()).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fails if each upload that failed leaves an entry for as long as the connection lives.
    #[test]
    fn an_upload_that_stopped_is_forgotten_with_the_next_one() {
        let mut uploads = Uploads::default();
        let open = uploads.begin(1);
        for no in 2..100 {
            drop(uploads.begin(no));
        }
        let last = uploads.begin(100);
        let mut left: Vec<u64> = uploads.0.keys().copied().collect();
        left.sort_unstable();
        assert_eq!(left, [1, 100]);
        drop((open, last));
    }
}
