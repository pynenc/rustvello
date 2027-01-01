//! The connections of a keeper to the others: messages in their order, log
//! frames, and files.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use rustvello_celler_log::folder::Named;
use rustvello_celler_log::{End, Frame, Reader};
use rustvello_celler_repl::{KeeperId, Message, Place, SlowPlace};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::clock::{moment, GroupClocks, Shown};
use super::files::from_log;
use super::folder_store::blocking;
use super::gate::ask_again;
use super::status::{KeeperRole, KeeperStatus};
use crate::net::conn::{Conn, NoConn};
use crate::net::server::SILENCE;
use crate::net::wire::{Ask, Tell, Who, PIECE};
use crate::net::{ask_one, begin_put, told, wire_kind, Secret, Tried};
use crate::rows::FORMAT;

/// Bytes that wait for one keeper. Above it, messages are lost: the node says
/// again what matters.
const WAITS: usize = 64 << 20;
/// The pause after a keeper was not reached.
const PAUSE: Duration = Duration::from_millis(100);
/// Frames of the log that are read at once: so many, or so many bytes.
const FRAMES: usize = 64;
const FRAME_BYTES: usize = 4 << 20;
/// Before each message: what time it is for its sender, microseconds since 1970.
const TIME: usize = 8;

enum Parcel {
    Say(Letter),
    /// The frames after `after` up to `up_to`, then what comes later.
    Log {
        reader: Reader,
        epoch: u64,
        after: End,
        up_to: u64,
        turn: u64,
    },
    /// Tell when everything before was taken by the other side.
    Flush(oneshot::Sender<()>),
    /// Ask whether it hears this keeper as the writer of this epoch.
    Look(u64),
}

/// A message on its way, with room for the time before it.
struct Letter {
    bytes: Vec<u8>,
    by_writer: bool,
}

impl Letter {
    fn of(message: &Message) -> Option<Self> {
        let bytes = postcard::to_extend(message, vec![0; TIME]).ok()?;
        Some(Self {
            bytes,
            by_writer: message.is_from_writer(),
        })
    }

    /// The bytes to send at once: later the time in them would be wrong.
    fn seal(mut self, clocks: &GroupClocks) -> Bytes {
        let now = moment();
        // The writer passes on what it takes for right, so that a copy learns whether
        // its own clock is off.
        let wall = if self.by_writer {
            clocks.time(now)
        } else {
            now.wall
        };
        self.bytes[..TIME].copy_from_slice(&wall.to_le_bytes());
        Bytes::from(self.bytes)
    }
}

/// The message in these bytes, which arrived at this steady time, and the time of its
/// sender.
pub(super) fn open_letter(bytes: &[u8], at: u64) -> postcard::Result<(Shown, Message)> {
    let (wall, message) = bytes
        .split_first_chunk::<TIME>()
        .ok_or(postcard::Error::DeserializeUnexpectedEnd)?;
    let wall = i64::from_le_bytes(*wall);
    Ok((Shown { wall, at }, postcard::from_bytes(message)?))
}

/// What the sender and the task of one line share.
#[derive(Default)]
struct Load {
    bytes: AtomicUsize,
    /// The number of the newest log request: an older one ends.
    turn: AtomicU64,
}

struct Line {
    to: mpsc::UnboundedSender<Parcel>,
    load: Arc<Load>,
}

#[derive(Default)]
struct Inner {
    addresses: HashMap<KeeperId, String>,
    /// The newest format of rows that each one reads, as it said when it connected.
    reads: HashMap<KeeperId, u32>,
    lines: HashMap<KeeperId, Line>,
    /// Connections for files, beside those for messages.
    files: HashMap<KeeperId, Arc<Conn>>,
    /// Those that do not answer, and since when.
    failing: HashMap<KeeperId, Instant>,
    /// The copies that are much slower than the others.
    slow: Vec<SlowPlace>,
    /// Those that said on a connection of this keeper that they hear it as the writer,
    /// and when.
    hear: HashMap<KeeperId, Instant>,
    /// Those that are asked so now.
    asked: HashSet<KeeperId>,
}

/// Is told of a keeper that is not there: its machine says so, or another keeper
/// has its address.
pub(crate) type Nobody = Box<dyn Fn(KeeperId) + Send + Sync>;

pub(crate) struct Peers {
    me: KeeperId,
    address: String,
    secret: Secret,
    /// The most time to reach another keeper.
    patience: Duration,
    nobody: Nobody,
    runtime: Handle,
    ended: CancellationToken,
    inner: Mutex<Inner>,
    clocks: Mutex<GroupClocks>,
}

impl Peers {
    pub fn new(
        me: KeeperId,
        address: String,
        secret: Secret,
        patience: Duration,
        nobody: Nobody,
        runtime: Handle,
        ended: CancellationToken,
    ) -> Arc<Self> {
        Arc::new(Self {
            me,
            address,
            secret,
            patience,
            nobody,
            runtime,
            ended,
            inner: Mutex::default(),
            clocks: Mutex::default(),
        })
    }

    /// The clocks of the others, as far as this keeper knows them.
    pub fn clocks(&self) -> MutexGuard<'_, GroupClocks> {
        self.clocks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Where this keeper is reached now.
    pub fn lives_at(&self, id: KeeperId, address: &str) {
        if id == self.me || address.is_empty() {
            return;
        }
        let mut inner = self.lock();
        if inner.addresses.get(&id).map(String::as_str) != Some(address) {
            inner.addresses.insert(id, address.to_owned());
        }
    }

    /// It connected, and said where it is reached and which rows it reads.
    pub fn is_at(&self, id: KeeperId, address: &str, reads: u32) {
        if id == self.me || address.is_empty() {
            return;
        }
        self.lives_at(id, address);
        let mut inner = self.lock();
        let Inner {
            addresses,
            reads: known,
            failing,
            ..
        } = &mut *inner;
        // It has a new folder: the one before is no keeper any more.
        known.retain(|other, _| addresses.get(other).map(String::as_str) != Some(address));
        known.insert(id, reads);
        failing.remove(&id);
    }

    /// Those that connected to this keeper and are not on this list: they copy the
    /// store, or want to. One that does not answer for `silent` is gone.
    pub fn not_listed(&self, list: &[Place], silent: Duration) -> Vec<KeeperId> {
        let inner = self.lock();
        let gone = |id: &KeeperId| {
            let since = inner.failing.get(id);
            since.is_some_and(|since| since.elapsed() >= silent)
        };
        let known = inner.reads.keys().copied();
        known
            .filter(|id| !gone(id) && list.iter().all(|place| place.id != *id))
            .collect()
    }

    /// Try to reach this keeper: then [`Self::not_listed`] knows whether it is there.
    pub fn look_for(self: &Arc<Self>, to: KeeperId) {
        self.pass(to, |_| Some(Parcel::Flush(oneshot::channel().0)));
    }

    /// Ask these, whose answers do not arrive, whether they hear this writer. It goes over
    /// the connection that this keeper opened, and the answer comes back on it: it shows
    /// when messages arrive in one direction only.
    pub fn ask_who_hears(self: &Arc<Self>, others: &[KeeperId], epoch: u64) {
        for to in others {
            if self.lock().asked.insert(*to) {
                self.pass(*to, |_| Some(Parcel::Look(epoch)));
            }
        }
    }

    /// Those that said within `lately` that they hear this writer.
    pub fn hear_this_one(&self, lately: Duration) -> Vec<KeeperId> {
        let mut inner = self.lock();
        inner.hear.retain(|_, at| at.elapsed() < lately);
        inner.hear.keys().copied().collect()
    }

    async fn look(&self, conn: &Conn, to: KeeperId, epoch: u64) {
        let asked = ask_one::<KeeperStatus>(conn, |no| Ask::Status { no }, &());
        let said = tokio::time::timeout(self.patience, asked).await;
        let hears = |page: KeeperStatus| {
            let writer = page.writer.as_deref() == Some(self.address.as_str());
            page.role == KeeperRole::Copy && page.epoch == epoch && writer && page.takes_part()
        };
        if said.is_ok_and(|said| said.is_ok_and(hears)) {
            self.lock().hear.insert(to, Instant::now());
        }
    }

    /// The newest format of rows that this keeper reads. `None`: it did not connect
    /// to this one yet.
    pub fn reads(&self, id: &KeeperId) -> Option<u32> {
        self.lock().reads.get(id).copied()
    }

    /// The copies that are much slower than the others, for the status.
    pub fn slow(&self) -> Vec<SlowPlace> {
        self.lock().slow.clone()
    }

    pub fn note_slow(&self, places: Vec<SlowPlace>) {
        self.lock().slow = places;
    }

    pub fn address_of(&self, id: &KeeperId) -> Option<String> {
        self.lock().addresses.get(id).cloned()
    }

    fn pass(self: &Arc<Self>, to: KeeperId, parcel: impl FnOnce(&Load) -> Option<Parcel>) {
        if self.ended.is_cancelled() {
            return;
        }
        let mut inner = self.lock();
        let line = inner.lines.entry(to).or_insert_with(|| {
            let (sender, queue) = mpsc::unbounded_channel();
            let load = Arc::new(Load::default());
            let carry = Arc::clone(self).carry(to, queue, Arc::clone(&load));
            let ended = self.ended.clone();
            self.runtime.spawn(async move {
                tokio::select! {
                    biased;
                    () = ended.cancelled() => {}
                    () = carry => {}
                }
            });
            Line { to: sender, load }
        });
        if let Some(parcel) = parcel(&line.load) {
            let _ = line.to.send(parcel);
        }
    }

    pub fn send(self: &Arc<Self>, to: KeeperId, message: &Message) {
        let Some(letter) = Letter::of(message) else {
            return;
        };
        self.pass(to, move |load| {
            if load.bytes.load(Ordering::Acquire) > WAITS {
                tracing::debug!("a message to a slow keeper is dropped");
                return None;
            }
            load.bytes.fetch_add(letter.bytes.len(), Ordering::AcqRel);
            Some(Parcel::Say(letter))
        });
    }

    /// Send a part of the log; it takes the place of one that is on its way.
    pub fn send_log(
        self: &Arc<Self>,
        to: KeeperId,
        reader: Reader,
        epoch: u64,
        after: End,
        up_to: u64,
    ) {
        self.pass(to, move |load| {
            let turn = load.turn.fetch_add(1, Ordering::AcqRel) + 1;
            Some(Parcel::Log {
                reader,
                epoch,
                after,
                up_to,
                turn,
            })
        });
    }

    /// Wait until the others have what was sent to them, but not long.
    pub fn flush(self: &Arc<Self>, at_most: Duration) {
        let to: Vec<KeeperId> = self.lock().lines.keys().copied().collect();
        let mut taken = Vec::new();
        for to in to {
            let (sender, receiver) = oneshot::channel();
            self.pass(to, move |_| Some(Parcel::Flush(sender)));
            taken.push(receiver);
        }
        let ended = self.ended.clone();
        self.runtime.block_on(async move {
            let all = async {
                for taken in taken {
                    let _ = taken.await;
                }
            };
            tokio::select! {
                biased;
                () = ended.cancelled() => {}
                _ = tokio::time::timeout(at_most, all) => {}
            }
        });
    }

    /// `told`: the last reason that is in the log, so that it is there once.
    async fn connect(&self, to: KeeperId, told: &mut Option<String>) -> Option<Arc<Conn>> {
        let address = self.address_of(&to)?;
        match self.reach(&address, to).await {
            Ok(conn) => {
                *told = None;
                Some(conn)
            }
            // Trying does not help: somebody has to change something.
            Err(NoConn::Never(why)) => {
                if told.as_ref() != Some(&why) {
                    tracing::warn!("{why}. Until then these two keepers do not work together");
                    *told = Some(why);
                }
                None
            }
            Err(error) => {
                let error = error.error();
                tracing::debug!(%error, "a keeper is not reached");
                None
            }
        }
    }

    /// A connection to this keeper, and not to another one that has its address.
    pub async fn open(&self, address: &str, to: KeeperId) -> RustvelloResult<Arc<Conn>> {
        self.reach(address, to).await.map_err(NoConn::error)
    }

    async fn reach(&self, address: &str, to: KeeperId) -> Result<Arc<Conn>, NoConn> {
        let who = Who::Keeper {
            id: self.me,
            address: self.address.clone(),
            reads: FORMAT,
        };
        let conn = match Conn::open(address, &self.secret, who, self.patience, SILENCE).await {
            Ok(conn) => conn,
            Err(error) => {
                if matches!(error, NoConn::Nobody(_)) {
                    self.is_gone(to);
                } else {
                    let mut inner = self.lock();
                    inner.failing.entry(to).or_insert_with(Instant::now);
                }
                return Err(error);
            }
        };
        self.lock().failing.remove(&to);
        if conn.keeper != to {
            // Zeros: a keeper that opens its folder. It may be the right one.
            if conn.keeper != KeeperId::default() {
                self.is_gone(to);
            }
            return Err(NoConn::Away(format!(
                "another keeper answers at {address} now"
            )));
        }
        Ok(conn)
    }

    fn is_gone(&self, id: KeeperId) {
        self.lock().reads.remove(&id);
        (self.nobody)(id);
    }

    async fn carry(
        self: Arc<Self>,
        to: KeeperId,
        mut queue: mpsc::UnboundedReceiver<Parcel>,
        load: Arc<Load>,
    ) {
        let mut conn: Option<Arc<Conn>> = None;
        let mut told = None;
        let mut not_before = Instant::now();
        while let Some(parcel) = queue.recv().await {
            if conn.as_ref().is_none_or(|conn| conn.is_gone()) {
                conn = None;
                if Instant::now() >= not_before {
                    conn = self.connect(to, &mut told).await;
                    not_before = Instant::now() + PAUSE;
                }
            }
            match parcel {
                Parcel::Say(letter) => {
                    let length = letter.bytes.len();
                    if let Some(conn) = &conn {
                        let bytes = letter.seal(&self.clocks());
                        let _ = conn.say(&Ask::Say, bytes).await;
                    }
                    load.bytes.fetch_sub(length, Ordering::AcqRel);
                }
                Parcel::Log {
                    reader,
                    epoch,
                    after,
                    up_to,
                    turn,
                } => {
                    if let Some(conn) = &conn {
                        let goes_on = || load.turn.load(Ordering::Acquire) == turn;
                        let sent = self.send_frames(conn, &reader, epoch, after, up_to, goes_on);
                        if let Err(error) = sent.await {
                            tracing::warn!(%error, "the log was not sent to its end");
                        }
                    }
                }
                Parcel::Flush(taken) => {
                    if let Some(conn) = &conn {
                        // Its answer comes after everything before it was read.
                        if let Ok(mut asked) = conn.ask(|no| Ask::Status { no }, Bytes::new()).await
                        {
                            asked.next().await;
                        }
                    }
                    let _ = taken.send(());
                }
                Parcel::Look(epoch) => {
                    let (this, conn) = (Arc::clone(&self), conn.clone());
                    let ended = self.ended.clone();
                    // Beside the messages, which must not wait for it.
                    tokio::spawn(async move {
                        if let Some(conn) = conn {
                            tokio::select! {
                                biased;
                                () = ended.cancelled() => {}
                                () = this.look(&conn, to, epoch) => {}
                            }
                        }
                        this.lock().asked.remove(&to);
                    });
                }
            }
        }
    }

    async fn send_frames(
        &self,
        conn: &Conn,
        reader: &Reader,
        epoch: u64,
        after: End,
        up_to: u64,
        goes_on: impl Fn() -> bool,
    ) -> RustvelloResult<()> {
        let mut frames = reader.frames(after.position + 1);
        loop {
            let read;
            (frames, read) = read_frames(frames, up_to).await?;
            if read.is_empty() {
                return Ok(());
            }
            for frame in read {
                if !goes_on() {
                    return Ok(());
                }
                let bytes = frame.bytes().clone();
                let Some(letter) = Letter::of(&Message::Frame { epoch, bytes }) else {
                    return Ok(());
                };
                let bytes = letter.seal(&self.clocks());
                conn.say(&Ask::Say, bytes).await?;
            }
        }
    }

    /// Put a file of the own folder into the folder of another keeper.
    pub async fn put(
        &self,
        to: KeeperId,
        address: &str,
        reader: &Reader,
        named: &Named,
    ) -> RustvelloResult<()> {
        let kind = wire_kind(named.kind)
            .ok_or_else(|| lost("a kind of file that keepers do not exchange"))?;
        let known = self.lock().files.get(&to).cloned();
        let conn = match known.filter(|conn| !conn.is_gone()) {
            Some(conn) => conn,
            None => {
                let conn = self.open(address, to).await?;
                self.lock().files.insert(to, Arc::clone(&conn));
                conn
            }
        };
        let mut question = begin_put(&conn, kind, &named.name, named.note.clone())
            .await
            .ok_or_else(|| lost("the connection to a keeper was lost"))?;
        let mut at = 0;
        loop {
            // It may have the file already.
            if let Some((tell, body)) = question.now() {
                return stored(tell, &body);
            }
            let length = usize::try_from(named.size - at).map_or(PIECE, |left| left.min(PIECE));
            let (reader, name, kind) = (reader.clone(), named.name.clone(), named.kind);
            let piece = blocking(move || reader.read_file(kind, &name, at, length))
                .await?
                .map_err(from_log)?;
            at += length as u64;
            let last = at >= named.size;
            let no = question.no;
            conn.say(&Ask::Piece { no, last }, piece).await?;
            if last {
                break;
            }
        }
        match question.next().await {
            Some((tell, body)) => stored(tell, &body),
            None => Err(lost("the connection to a keeper was lost")),
        }
    }
}

fn lost(why: &str) -> RustvelloError {
    ask_again(why)
}

fn stored(tell: Tell, body: &[u8]) -> RustvelloResult<()> {
    if matches!(tell, Tell::Answer { .. }) {
        return Ok(());
    }
    match told::<()>(tell, body) {
        Some(Tried::Error(error)) => Err(error),
        Some(Tried::Lost(why)) => Err(ask_again(why)),
        _ => Err(lost("a keeper did not take a file")),
    }
}

/// Some frames of the log, read on a thread where waiting is fine.
pub(crate) async fn read_frames<I>(mut frames: I, up_to: u64) -> RustvelloResult<(I, Vec<Frame>)>
where
    I: Iterator<Item = rustvello_celler_log::LogResult<Frame>> + Send + 'static,
{
    blocking(move || {
        let (mut read, mut bytes) = (Vec::new(), 0);
        while read.len() < FRAMES && bytes < FRAME_BYTES {
            let Some(frame) = frames.next() else { break };
            let frame = frame.map_err(from_log)?;
            if frame.head.position > up_to {
                break;
            }
            bytes += frame.bytes().len();
            read.push(frame);
        }
        Ok((frames, read))
    })
    .await?
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fails if a keeper does not learn what time it is for the one that speaks to it.
    #[test]
    fn a_message_says_what_time_it_is_for_its_sender() {
        let mut clocks = GroupClocks::default();
        let now = moment();
        let wall = now.wall - 3_600_000_000;
        clocks.referee(None);
        for id in [1, 2] {
            clocks.place(
                [id; 16],
                Shown {
                    wall,
                    at: now.steady,
                },
            );
        }
        let ask = Message::Ask { epoch: 3, at: 7 };
        for (message, right) in [(ask, wall), (Message::Refused { epoch: 3 }, now.wall)] {
            let bytes = Letter::of(&message).unwrap().seal(&clocks);
            let (shown, read) = open_letter(&bytes, 9).unwrap();
            assert_eq!((read, shown.at), (message, 9));
            let late = shown.wall - right;
            assert!((0..60_000_000).contains(&late), "{late} microseconds");
        }
        assert!(open_letter(&[1, 2, 3], 9).is_err());
    }
}
