//! The client: finds the writer, keeps a few connections, and repeats what got
//! no answer, with the same request id (rules 17 and 18).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use rustvello_proto::status::InvocationStatus;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, sleep_until, timeout_at, Instant};

use super::chance::Chance;
use super::conn::{Conn, NoConn, Question};
use super::errors::WireError;
use super::looks::Place;
use super::secret::Secret;
use super::ways::{Finds, Named, Ways};
use super::wire::{Ask, Tell, WireKind, LONGEST_WAIT, PIECE};
use crate::call::{from_wire, to_wire, RequestId};
use crate::calls::status::{is_start, not_started, AnyStart};
use crate::keeper::clock::steady;
use crate::keeper::hex;
use crate::link::{Heard, Remote, Wants};

/// A client of keepers. All fields have a usual value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClientSettings {
    /// A call without an answer is repeated for so long, then it is an error.
    pub deadline_ms: u64,
    /// A worker does not start a run when the yes comes later than this after it
    /// asked. The store waits longer before it gives the run to somebody else.
    pub start_limit_ms: u64,
    /// Reads may go to copies: they can be a little behind.
    pub read_copies: bool,
    /// The most connections for calls to one keeper. There is a second one only
    /// while many calls are open on the first.
    pub connections: usize,
    /// A connection on which nothing comes for so long is given up.
    pub silence_ms: u64,
}

impl Default for ClientSettings {
    fn default() -> Self {
        Self {
            deadline_ms: 30_000,
            start_limit_ms: 10_000,
            read_copies: false,
            connections: 2,
            silence_ms: 6_000,
        }
    }
}

/// The pause before the same is tried again, growing up to the second value. Each
/// one is any time up to that: all clients miss a keeper in the same moment.
const PAUSE: (Duration, Duration) = (Duration::from_millis(10), Duration::from_millis(500));
/// The pause after a keeper had no room for one more connection.
const NO_ROOM: (Duration, Duration) = (Duration::from_millis(500), Duration::from_secs(2));
/// After a change of the writer, those who only wait for work come back spread over
/// this time. Calls come back at once.
const COME_BACK: Duration = Duration::from_millis(if cfg!(test) { 400 } else { 2_000 });
/// A keeper answers those who wait for work at most this long after their time.
const LATE: Duration = Duration::from_secs(1);
/// A payload takes at least this long per MiB before it is given up.
const PER_MIB: Duration = Duration::from_secs(2);
/// A larger call goes over the connection for files: the others do not wait for it.
const LARGE: usize = 1 << 20;
/// A change is sent again for so long at most. The store forgets a client that is silent
/// for an hour, and would do a request that comes after that a second time.
const REPEATED: Duration = Duration::from_secs(1_800);
/// The pauses between two tries to say that a run was not started.
const NOT_STARTED: (Duration, Duration) = (Duration::from_secs(1), Duration::from_secs(30));
/// The log says at most this often that answers stand on memory.
const SAID_AGAIN: Duration = Duration::from_secs(60);

/// One store, reached over the network.
pub struct Client {
    ways: Ways,
    settings: ClientSettings,
    id: Arc<str>,
    requests: Requests,
    work: AtomicU64,
    /// Which copy gets the next read.
    turn: AtomicUsize,
    chance: Chance,
    footing: Mutex<Footing>,
    /// For the work that goes on after a call.
    me: std::sync::Weak<Self>,
}

/// What the log of this process said last about the answers to its submits.
#[derive(Default)]
struct Footing {
    on_memory: bool,
    /// Not before this time it says "on memory" again.
    again: Option<Instant>,
}

impl Footing {
    /// Whether this answer is worth a line: the first one of its kind, and not for each
    /// turn of a disk that comes and goes.
    fn is_news(&mut self, on_memory: bool, now: Instant) -> bool {
        let too_soon = on_memory && self.again.is_some_and(|again| now < again);
        if on_memory == self.on_memory || too_soon {
            return false;
        }
        self.on_memory = on_memory;
        if on_memory {
            self.again = Some(now + SAID_AGAIN);
        }
        true
    }
}

/// Numbers the changing requests, so that the store knows a repeat, and knows
/// which answers it can drop (rule 17).
struct Requests {
    client: u64,
    open: Mutex<OpenRequests>,
}

#[derive(Default)]
struct OpenRequests {
    next: u64,
    open: BTreeSet<u64>,
}

/// A request that may still be repeated. When this goes, it is settled.
struct OpenRequest<'a> {
    requests: &'a Requests,
    id: RequestId,
}

impl Requests {
    fn new() -> Self {
        Self {
            client: uuid::Uuid::new_v4().as_u64_pair().1,
            open: Mutex::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, OpenRequests> {
        self.open.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open(&self) -> OpenRequest<'_> {
        let mut requests = self.lock();
        let no = requests.next;
        requests.next += 1;
        requests.open.insert(no);
        let id = RequestId {
            client: self.client,
            no,
            open: requests.open.first().copied().unwrap_or(no),
        };
        OpenRequest { requests: self, id }
    }
}

impl Drop for OpenRequest<'_> {
    fn drop(&mut self) {
        self.requests.lock().open.remove(&self.id.no);
    }
}

/// A start whose answer is not clear. When this goes, also because nobody waits
/// for the answer any more, the store hears that the run was not started.
struct Unsure<'a> {
    me: std::sync::Weak<Client>,
    /// Open for as long as the start is repeated.
    request: Option<OpenRequest<'a>>,
    app: Option<String>,
    call: Bytes,
    runtime: tokio::runtime::Handle,
}

impl Unsure<'_> {
    /// The answer is clear: there is nothing to take back.
    fn settle(mut self) {
        self.request = None;
    }
}

impl Drop for Unsure<'_> {
    fn drop(&mut self) {
        let Some(request) = self.request.take() else {
            return;
        };
        let start = request.id.no;
        // First: from now on the store may refuse a late copy of it.
        drop(request);
        if let Some((name, back)) = not_started(&self.call) {
            let (me, app) = (std::sync::Weak::clone(&self.me), self.app.take());
            self.runtime
                .spawn(say_not_started(me, app, name, Bytes::from(back), start));
        }
    }
}

/// Tell the store that a run was not started, for as long as the client lives:
/// this process gives signs of life, so nobody else takes the run back.
async fn say_not_started(
    me: std::sync::Weak<Client>,
    app: Option<String>,
    name: &'static str,
    call: Bytes,
    start: u64,
) {
    let mut pause = NOT_STARTED.0;
    while let Some(client) = me.upgrade() {
        let deadline = Instant::now() + client.deadline();
        let request = client.requests.open();
        let id = request.id;
        let told = client
            .send(deadline, app.as_deref(), name, Some(id), call.clone())
            .await;
        drop(request);
        let wait = client.chance.up_to(pause);
        match told {
            // The store refuses copies of the start that come after this one.
            Ok(_) if id.open > start => return,
            Ok(_) => {}
            Err(RustvelloError::InvocationNotFound { .. }) => return,
            Err(error) => {
                tracing::warn!(%error, "the store does not know yet that a run did not start");
            }
        }
        drop(client);
        sleep(wait).await;
        pause = (pause * 2).min(NOT_STARTED.1);
    }
}

/// The store looked at the start and refused it. Any other error may come after
/// a first try that was accepted.
fn is_refused(error: &RustvelloError) -> bool {
    matches!(
        error,
        RustvelloError::InvocationNotFound { .. }
            | RustvelloError::InvalidStatusTransition { .. }
            | RustvelloError::OwnershipViolation { .. }
            | RustvelloError::StatusRaceCondition { .. }
    )
}

/// What came of asking one keeper once.
pub(crate) enum Tried<T> {
    Answer(T),
    Error(RustvelloError),
    /// Ask the keeper at this address.
    Other(Option<String>),
    /// No answer, or "ask again".
    Lost(String),
    /// It has no room for a connection. Another keeper may have, and later it too.
    Full(String),
    /// This keeper does not get better by asking again; another one may do.
    Never(RustvelloError),
}

impl<T> From<NoConn> for Tried<T> {
    fn from(why: NoConn) -> Self {
        match why {
            NoConn::Away(why) | NoConn::Nobody(why) | NoConn::Silent(why) => Self::Lost(why),
            NoConn::Full(why) => Self::Full(why),
            why @ NoConn::Never(_) => Self::Never(why.error()),
        }
    }
}

fn gone<T>(address: &str) -> Tried<T> {
    Tried::Lost(format!("the connection to {address} was lost"))
}

impl Client {
    /// Find a keeper of the store, and learn which store it is.
    pub async fn connect(
        addresses: Vec<String>,
        secret: Secret,
        settings: ClientSettings,
    ) -> RustvelloResult<Arc<Self>> {
        if addresses.is_empty() {
            return Err(RustvelloError::Configuration {
                message: "the address of the store names no keeper".into(),
            });
        }
        let finds = Named::new(addresses);
        let addresses = finds.keepers().await?;
        Self::connect_with(Arc::new(finds), addresses, secret, settings).await
    }

    /// `addresses`: what `finds` has just said.
    pub(crate) async fn connect_with(
        finds: Arc<dyn Finds>,
        addresses: Vec<String>,
        secret: Secret,
        settings: ClientSettings,
    ) -> RustvelloResult<Arc<Self>> {
        let silence = Duration::from_millis(settings.silence_ms.max(300));
        let requests = Requests::new();
        let mut client = Self {
            ways: Ways::new(finds, addresses, secret, silence, settings.connections),
            settings,
            id: Arc::from(""),
            work: AtomicU64::new(0),
            turn: AtomicUsize::new(0),
            chance: Chance::new(requests.client),
            footing: Mutex::default(),
            requests,
            me: std::sync::Weak::new(),
        };
        let deadline = Instant::now() + client.deadline();
        // Asking for no work shows who the writer is, too.
        client
            .repeat(deadline, false, "find the store", |address| {
                client.ask_for_work(address, None)
            })
            .await?;
        let store = client.ways.store().ok_or_else(|| {
            RustvelloError::connection_err("the keeper does not say which store it has")
        })?;
        client.id = Arc::from(hex(&store));
        Ok(Arc::new_cyclic(|me| {
            client.me = std::sync::Weak::clone(me);
            client
        }))
    }

    fn deadline(&self) -> Duration {
        Duration::from_millis(self.settings.deadline_ms.max(1)).min(REPEATED)
    }

    /// Try until there is an answer or the deadline is over.
    async fn repeat<T, F>(
        &self,
        deadline: Instant,
        copy: bool,
        what: &str,
        ask: impl Fn(String) -> F,
    ) -> RustvelloResult<T>
    where
        F: std::future::Future<Output = Tried<T>>,
    {
        let mut why = "no keeper answers".to_owned();
        let mut step = PAUSE.0;
        let mut tries = 0;
        let mut hops = 0;
        let mut refused = 0;
        loop {
            let any = (copy && tries == 0).then(|| self.turn.fetch_add(1, Ordering::Relaxed));
            let address = self.ways.whom(any, tries);
            tries += 1;
            let mut pause = self.chance.up_to(step);
            match timeout_at(deadline, ask(address.clone())).await {
                Err(_) => {
                    // It may never answer again, although its connection lives: the
                    // next call asks the others first.
                    self.ways.is_silent(&address);
                    if tries == 1 {
                        why = format!("{address} does not answer");
                    }
                    break;
                }
                Ok(Tried::Answer(answer)) => {
                    if !copy {
                        self.ways.writes(address);
                    }
                    return Ok(answer);
                }
                Ok(Tried::Error(error)) => return Err(error),
                Ok(Tried::Other(Some(writer))) if writer != address => {
                    why = format!("{address} says that {writer} is the writer");
                    self.ways.is_named(writer);
                    hops += 1;
                    // Two keepers that name each other: give them time.
                    if hops % 4 != 0 {
                        continue;
                    }
                }
                Ok(Tried::Other(_)) => {
                    self.ways.is_none(&address);
                    why = format!("{address} is a copy and knows no writer");
                }
                Ok(Tried::Lost(lost)) => {
                    self.ways.is_none(&address);
                    why = lost;
                }
                Ok(Tried::Full(full)) => {
                    // It is still the writer, if it was.
                    pause = self.chance.between(NO_ROOM.0, NO_ROOM.1);
                    why = full;
                }
                Ok(Tried::Never(error)) => {
                    self.ways.is_none(&address);
                    refused += 1;
                    if refused >= self.ways.places() {
                        // Another store can have the address of a keeper that is gone.
                        if !self.ways.look_again(deadline).await.unwrap_or(false) {
                            return Err(error);
                        }
                        refused = 0;
                    }
                    why = error.to_string();
                }
            }
            // Nobody at the places that are known.
            if tries % self.ways.places() == 0 {
                if let Err(error) = self.ways.look_again(deadline).await {
                    why = error.to_string();
                }
            }
            if Instant::now() + pause >= deadline {
                break;
            }
            sleep(pause).await;
            step = (step * 2).min(PAUSE.1);
        }
        Err(RustvelloError::Infrastructure {
            kind: InfraErrorKind::Timeout,
            message: format!("the store did not answer in time ({what}): {why}"),
            source: None,
        })
    }

    async fn call_once(
        &self,
        address: String,
        question: impl FnOnce(u64) -> Ask,
        body: Bytes,
    ) -> Tried<Heard> {
        let conn = match self.ways.conn(&address, body.len() > LARGE).await {
            Ok(conn) => conn,
            Err(why) => return why.into(),
        };
        let mut question = match conn.ask(question, body).await {
            Ok(question) => question,
            Err(RustvelloError::Infrastructure { .. }) => return gone(&address),
            // Too large, for example: sending it again does not help.
            Err(error) => return Tried::Error(error),
        };
        match question.next().await {
            None => gone(&address),
            Some((tell, body)) => {
                let on_memory = matches!(tell, Tell::Answer { memory: true, .. });
                told(tell, &body).unwrap_or_else(|| {
                    Tried::Answer(Heard {
                        answer: body.to_vec(),
                        on_memory,
                    })
                })
            }
        }
    }

    /// Wait until something came after `seen` that `wants` describes. Without them
    /// this only shows that the writer is there.
    async fn ask_for_work(
        &self,
        address: String,
        wants: Option<(u64, &Wants, Duration)>,
    ) -> Tried<()> {
        let conn = match self.ways.conn(&address, false).await {
            Ok(conn) => conn,
            Err(why) => return why.into(),
        };
        let (seen, at_most) = wants.map_or((0, Duration::ZERO), |(seen, _, most)| (seen, most));
        let body = match wants.map(|(_, wants, _)| to_wire(wants)).transpose() {
            Ok(body) => Bytes::from(body.unwrap_or_default()),
            Err(error) => return Tried::Error(error),
        };
        let at_most_ms = whole_ms(at_most);
        let question = |no| Ask::WaitForWork {
            no,
            seen,
            at_most_ms,
        };
        let Ok(mut question) = conn.ask(question, body).await else {
            return gone(&address);
        };
        match question.next().await {
            None => gone(&address),
            Some((Tell::Work { seen, .. }, _)) => {
                self.work.store(seen, Ordering::Release);
                Tried::Answer(())
            }
            Some((tell, body)) => told(tell, &body).unwrap_or_else(|| gone(&address)),
        }
    }

    async fn put_once(&self, address: String, name: &str, bytes: &Bytes) -> Tried<()> {
        let conn = match self.ways.conn(&address, true).await {
            Ok(conn) => conn,
            Err(why) => return why.into(),
        };
        let note = chrono::Utc::now().timestamp_micros().to_le_bytes().to_vec();
        match put_file(&conn, WireKind::Payload, name, note, bytes).await {
            None => gone(&address),
            Some((Tell::Answer { .. }, _)) => Tried::Answer(()),
            Some((tell, body)) => told(tell, &body).unwrap_or_else(|| gone(&address)),
        }
    }

    async fn get_once(&self, address: String, name: &str) -> Tried<Option<Bytes>> {
        let conn = match self.ways.conn(&address, true).await {
            Ok(conn) => conn,
            Err(why) => return why.into(),
        };
        let question = |no| Ask::GetFile {
            no,
            kind: WireKind::Payload,
            name: name.to_owned(),
        };
        let Ok(mut question) = conn.ask(question, Bytes::new()).await else {
            return gone(&address);
        };
        let mut bytes = BytesMut::new();
        loop {
            match question.next().await {
                None => return gone(&address),
                Some((Tell::NoFile { .. }, _)) => return Tried::Answer(None),
                Some((Tell::Piece { last, .. }, piece)) => {
                    if last && bytes.is_empty() {
                        return Tried::Answer(Some(piece));
                    }
                    bytes.extend_from_slice(&piece);
                    if last {
                        return Tried::Answer(Some(bytes.freeze()));
                    }
                }
                Some((tell, body)) => return told(tell, &body).unwrap_or_else(|| gone(&address)),
            }
        }
    }

    async fn send(
        &self,
        deadline: Instant,
        app: Option<&str>,
        name: &str,
        request: Option<RequestId>,
        call: Bytes,
    ) -> RustvelloResult<Heard> {
        let copy = request.is_none() && self.settings.read_copies;
        let first = steady();
        self.repeat(deadline, copy, name, |address| {
            let question = move |no| Ask::Call {
                no,
                app: app.map(str::to_owned),
                name: name.to_owned(),
                request,
                copy,
                left_ms: whole_ms(deadline.saturating_duration_since(Instant::now())),
            };
            let late = request.and_then(|_| too_late(name, first, steady()));
            let asked = self.call_once(address, question, call.clone());
            async move {
                match late {
                    Some(late) => Tried::Error(late),
                    None => asked.await,
                }
            }
        })
        .await
    }

    /// "I start this run" (rule 18), alone or together with the claim: a yes after the
    /// limit counts as no, and the store hears that the run was not started.
    async fn start(
        &self,
        app: Option<&str>,
        name: &'static str,
        request: OpenRequest<'_>,
        call: Bytes,
    ) -> RustvelloResult<Heard> {
        let id = request.id;
        let unsure = Unsure {
            me: std::sync::Weak::clone(&self.me),
            request: Some(request),
            app: app.map(str::to_owned),
            call: call.clone(),
            runtime: tokio::runtime::Handle::current(),
        };
        let first = steady();
        let limit = Duration::from_millis(self.settings.start_limit_ms);
        let deadline = Instant::now() + limit.min(self.deadline());
        let answer = self.send(deadline, app, name, Some(id), call.clone()).await;
        // Counted with the clock that goes on while the machine sleeps.
        let late = Duration::from_micros(steady().saturating_sub(first)) > limit;
        let is_clear = match &answer {
            Ok(_) => !late,
            Err(error) => is_refused(error),
        };
        if is_clear {
            unsure.settle();
            return answer;
        }
        drop(unsure);
        answer?;
        Err(RustvelloError::StatusRaceCondition {
            invocation_id: from_wire::<AnyStart>(&call)?.run,
            previous_status: InvocationStatus::Pending,
            expected_status: InvocationStatus::Running,
            actual_status: InvocationStatus::Pending,
        })
    }
}

/// Why a change is not sent again now, when it was sent for the first time at `first`. The
/// deadline alone does not say so: its clock stands still while the machine sleeps, and the
/// one of these times ([`steady`]) goes on.
fn too_late(name: &str, first: u64, now: u64) -> Option<RustvelloError> {
    let passed = Duration::from_micros(now.saturating_sub(first));
    (passed > REPEATED).then(|| RustvelloError::Infrastructure {
        kind: InfraErrorKind::Timeout,
        message: format!(
            "the store did not answer in time ({name}): this machine slept for a while. The \
             change may have been made or not: look before you ask for it again"
        ),
        source: None,
    })
}

fn whole_ms(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

/// What every question can get instead of its answer.
pub(crate) fn told<T>(tell: Tell, body: &[u8]) -> Option<Tried<T>> {
    match tell {
        Tell::Failed { .. } => Some(Tried::Error(match from_wire::<WireError>(body) {
            Ok(error) => error.into(),
            Err(error) => error,
        })),
        Tell::Again { why, .. } => Some(Tried::Lost(why)),
        Tell::NotMe { writer, .. } => Some(Tried::Other(writer)),
        _ => None,
    }
}

/// Send a file in pieces; the answer, or `None` when the connection is gone.
async fn put_file(
    conn: &Conn,
    kind: WireKind,
    name: &str,
    note: Vec<u8>,
    bytes: &Bytes,
) -> Option<(Tell, Bytes)> {
    let mut question = begin_put(conn, kind, name, note).await?;
    let pieces = bytes.len().div_ceil(PIECE).max(1);
    for n in 0..pieces {
        // It may have the file already.
        if let Some(answer) = question.now() {
            return Some(answer);
        }
        let piece = bytes.slice(n * PIECE..bytes.len().min((n + 1) * PIECE));
        let ask = Ask::Piece {
            no: question.no,
            last: n + 1 == pieces,
        };
        conn.say(&ask, piece).await.ok()?;
    }
    question.next().await
}

pub(crate) async fn begin_put(
    conn: &Conn,
    kind: WireKind,
    name: &str,
    note: Vec<u8>,
) -> Option<Question> {
    let question = |no| Ask::PutFile {
        no,
        kind,
        name: name.to_owned(),
        note,
    };
    conn.ask(question, Bytes::new()).await.ok()
}

/// Ask one keeper one thing that is no call.
pub(crate) async fn ask_one<T: DeserializeOwned>(
    conn: &Conn,
    question: impl FnOnce(u64) -> Ask,
    body: &(impl Serialize + Sync),
) -> RustvelloResult<T> {
    let mut question = conn.ask(question, Bytes::from(to_wire(body)?)).await?;
    let lost = || RustvelloError::connection_err("the connection to the keeper was lost");
    let (tell, body) = question.next().await.ok_or_else(lost)?;
    match told::<T>(tell, &body) {
        None => from_wire(&body),
        Some(Tried::Error(error) | Tried::Never(error)) => Err(error),
        Some(Tried::Lost(why)) => Err(RustvelloError::connection_err(why)),
        Some(_) => Err(lost()),
    }
}

#[async_trait]
impl Remote for Client {
    async fn call(
        &self,
        app: Option<&str>,
        name: &'static str,
        writes: bool,
        call: Vec<u8>,
    ) -> RustvelloResult<Heard> {
        let (began, call) = (Instant::now(), Bytes::from(call));
        let answer = if is_start(name) {
            self.start(app, name, self.requests.open(), call).await
        } else {
            let open = writes.then(|| self.requests.open());
            let request = open.as_ref().map(|open| open.id);
            self.send(began + self.deadline(), app, name, request, call)
                .await
        };
        tracing::trace!(name, micros = began.elapsed().as_micros(), "a call");
        answer
    }

    fn submitted(&self, on_memory: bool) {
        let mut footing = self.footing.lock().unwrap_or_else(PoisonError::into_inner);
        if !footing.is_news(on_memory, Instant::now()) {
            return;
        }
        drop(footing);
        if on_memory {
            tracing::warn!(
                "the store takes submits while the disk of a keeper is slow or away: they stand \
                 on the memory of its machine. `rustvello celler status` says which one"
            );
        } else {
            tracing::info!("submits stand on the disks of the store again");
        }
    }

    fn store_id(&self) -> Arc<str> {
        Arc::clone(&self.id)
    }

    fn work_seen(&self) -> u64 {
        self.work.load(Ordering::Acquire)
    }

    /// A bit shorter than `at_most` in each process: those that began together do not
    /// all come back together, again and again.
    async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration) {
        if at_most.is_zero() {
            return;
        }
        let end = Instant::now() + at_most;
        let address = self.ways.whom(None, 0);
        let longest = at_most.min(LONGEST_WAIT);
        let longest = longest - self.chance.shift(longest / 10);
        let asked = self.ask_for_work(address.clone(), Some((seen, wants, longest)));
        match timeout_at(end + LATE, asked).await {
            Ok(Tried::Answer(())) => return,
            Err(_) => return self.ways.is_silent(&address),
            Ok(Tried::Other(Some(writer))) if writer != address => self.ways.is_named(writer),
            Ok(Tried::Full(_)) => {}
            Ok(_) => self.ways.is_none(&address),
        }
        // The writer changed or nobody serves, and all who waited hear so in the same
        // moment. The caller asks for work when this returns.
        let back = Instant::now() + self.chance.up_to(COME_BACK);
        sleep_until(end.min(back)).await;
    }

    async fn put_blob(&self, name: &str, bytes: Bytes) -> RustvelloResult<()> {
        let mib = u32::try_from(bytes.len() >> 20).unwrap_or(u32::MAX);
        let deadline = Instant::now() + self.deadline() + PER_MIB * mib;
        self.repeat(deadline, false, "store a payload", |address| {
            self.put_once(address, name, &bytes)
        })
        .await
    }

    async fn blob(&self, name: &str) -> RustvelloResult<Option<Bytes>> {
        // Its size is only known when it comes.
        let deadline = Instant::now() + self.deadline() * 10;
        self.repeat(deadline, false, "read a payload", |address| {
            self.get_once(address, name)
        })
        .await
    }

    async fn healthy(&self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(2);
        self.repeat(deadline, false, "look whether it lives", |address| {
            self.ask_for_work(address, None)
        })
        .await
        .is_ok()
    }

    fn keepers(&self) -> Option<(Vec<Place>, Secret)> {
        Some(self.ways.all())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_log_says_once_a_minute_at_most_that_submits_stand_on_memory() {
        let (mut footing, begin) = (Footing::default(), Instant::now());
        let steps = [
            (0, false, false),
            (1, true, true),
            (2, true, false),
            (3, false, true),
            (4, false, false),
            // It comes and goes.
            (5, true, false),
            (6, false, false),
            (61, true, true),
        ];
        for (second, on_memory, is_news) in steps {
            let now = begin + Duration::from_secs(second);
            assert_eq!(footing.is_news(on_memory, now), is_news, "second {second}");
        }
    }

    /// Fails if a laptop that slept sends a change again that the store has forgotten: it
    /// would be made twice.
    #[test]
    fn a_change_is_not_sent_again_after_a_long_sleep() {
        let first = 5_000_000;
        let after = |minutes: u64| too_late("Submit", first, first + minutes * 60_000_000);
        for minutes in [0, 1, 29] {
            assert!(after(minutes).is_none(), "{minutes} minutes");
        }
        let late = after(31).unwrap().to_string();
        assert!(late.contains("Submit") && late.contains("slept"), "{late}");
        assert!(too_late("Submit", first, 0).is_none());
    }
}
