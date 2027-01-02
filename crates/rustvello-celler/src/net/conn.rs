//! One connection to a keeper, from the side that opened it: numbered questions,
//! and answers in any order.

use std::collections::HashMap;
use std::io::ErrorKind;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use tokio::io::{AsyncWriteExt, BufReader, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_util::sync::{CancellationToken, DropGuard};

use super::secret::{nonce, same, Secret};
use super::server::SILENCE;
use super::stream::{begin, Ends, Incoming, Outgoing};
use super::wire::{
    read, send, some, Ask, Challenge, Head, Hello, Proof, Ready, Talk, Tell, Versions, Welcome,
    Who, GREETS, LARGEST, LARGEST_CALL,
};

/// Messages that wait to be written.
const QUEUE: usize = 256;
/// Answers to one question that wait to be taken: pieces of a file.
const ANSWERS: usize = 8;
const BUFFER: usize = 64 << 10;

/// Why there is no connection.
#[derive(Debug, Clone)]
pub(crate) enum NoConn {
    /// It broke, or it was closed: try again, or elsewhere.
    Away(String),
    /// The machine answers, and says that nobody listens there.
    Nobody(String),
    /// Not a word: its machine may be gone, and each try takes a while.
    Silent(String),
    /// It takes no more connections at the moment.
    Full(String),
    /// It will not get better by trying: wrong secret, wrong version.
    Never(String),
}

impl NoConn {
    pub fn error(self) -> RustvelloError {
        match self {
            Self::Away(why) | Self::Nobody(why) | Self::Silent(why) | Self::Full(why) => {
                RustvelloError::connection_err(why)
            }
            Self::Never(message) => RustvelloError::Configuration { message },
        }
    }

    fn of(address: &str, error: &std::io::Error) -> Self {
        let why = format!("no connection to {address}: {error}");
        match error.kind() {
            ErrorKind::ConnectionRefused => Self::Nobody(why),
            ErrorKind::TimedOut | ErrorKind::HostUnreachable | ErrorKind::NetworkUnreachable => {
                Self::Silent(why)
            }
            _ => Self::Away(why),
        }
    }
}

#[derive(Default)]
struct Asked {
    by_no: HashMap<u64, mpsc::Sender<(Tell, Bytes)>>,
    /// Those that nobody expects to take long: all but the waits for work.
    calls: usize,
    /// Why the connection is gone.
    closed: Option<String>,
}

#[derive(Default)]
struct Waiting(Mutex<Asked>);

impl Waiting {
    fn lock(&self) -> MutexGuard<'_, Asked> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn close(&self, why: Option<String>) {
        let mut asked = self.lock();
        let why = why.or_else(|| asked.closed.take());
        asked.closed = Some(why.unwrap_or_else(|| "it was closed".to_owned()));
        // Whoever waits sees the end of its answers.
        asked.by_no.clear();
    }
}

/// A question that was sent. Dropping it forgets the question.
pub(crate) struct Question {
    pub no: u64,
    answers: mpsc::Receiver<(Tell, Bytes)>,
    waiting: Arc<Waiting>,
    is_call: bool,
}

impl Question {
    /// The next answer; `None` when the connection is gone.
    pub async fn next(&mut self) -> Option<(Tell, Bytes)> {
        self.answers.recv().await
    }

    /// An answer that is there already.
    pub fn now(&mut self) -> Option<(Tell, Bytes)> {
        self.answers.try_recv().ok()
    }
}

impl Drop for Question {
    fn drop(&mut self) {
        let mut asked = self.waiting.lock();
        asked.by_no.remove(&self.no);
        asked.calls -= usize::from(self.is_call);
    }
}

pub(crate) struct Conn {
    out: mpsc::Sender<Ready>,
    waiting: Arc<Waiting>,
    next: AtomicU64,
    #[cfg(test)]
    breaks_after: AtomicU64,
    gone: CancellationToken,
    /// Ends both tasks with the last user.
    _end: DropGuard,
    /// How the other side reads.
    talk: Talk,
    /// The store that this keeper has, and the keeper itself.
    pub store: Option<[u8; 16]>,
    pub keeper: [u8; 16],
}

impl Conn {
    /// Connect and prove the secret, both ways.
    pub async fn open(
        address: &str,
        secret: &Secret,
        who: Who,
        patience: Duration,
        silence: Duration,
    ) -> Result<Arc<Self>, NoConn> {
        let opened = async {
            let stream = TcpStream::connect(address)
                .await
                .map_err(|error| NoConn::of(address, &error))?;
            let _ = stream.set_nodelay(true);
            let ends = begin(stream, secret).await.map_err(|error| {
                NoConn::Away(match error.kind() {
                    ErrorKind::UnexpectedEof => format!("{address} closed the connection"),
                    _ => format!("no encrypted connection to {address}: {error}"),
                })
            })?;
            Self::greet(address, ends, secret, who, silence).await
        };
        tokio::time::timeout(patience, opened)
            .await
            .unwrap_or_else(|_| Err(NoConn::Silent(format!("{address} does not answer"))))
    }

    async fn greet(
        address: &str,
        Ends { from, to, bound }: Ends,
        secret: &Secret,
        who: Who,
        silence: Duration,
    ) -> Result<Arc<Self>, NoConn> {
        let mut from = BufReader::with_capacity(BUFFER, from);
        let mut to = BufWriter::with_capacity(BUFFER, to);
        let away = |error: RustvelloError| NoConn::Away(format!("{address}: {error}"));
        let ended = || NoConn::Away(format!("{address} closed the connection"));
        let refused =
            |why: String| NoConn::Never(format!("the keeper at {address} refuses: {why}"));

        let mine = nonce();
        let said = crate::row::encode(&who);
        let versions = Versions::with(&who);
        let most = match &who {
            Who::Client => LARGEST_CALL,
            Who::Keeper { .. } => LARGEST,
        };
        let hello = Hello {
            newest: versions.newest,
            oldest: versions.oldest,
            who,
            nonce: mine,
        };
        send(&mut to, &hello).await.map_err(away)?;
        let (challenge, _) = read::<Challenge>(&mut from, GREETS, silence)
            .await
            .map_err(away)?
            .ok_or_else(ended)?;
        let (protocol, theirs) = match challenge {
            Challenge::Go { protocol, nonce } => (protocol, nonce),
            Challenge::Refused(why) => return Err(refused(why)),
        };
        let proof = Proof(secret.proof(&[b"client", &mine, &theirs, &said, &bound]));
        send(&mut to, &proof).await.map_err(away)?;
        let (welcome, _) = read::<Welcome>(&mut from, GREETS, silence)
            .await
            .map_err(away)?
            .ok_or_else(ended)?;
        let (store, keeper) = match welcome {
            Welcome::Ready {
                proof,
                store,
                keeper,
            } => {
                let right = secret.proof(&[b"keeper", &mine, &theirs, &said, &bound]);
                if !same(&proof, &right) {
                    return Err(refused("it does not know the secret itself".into()));
                }
                (store, keeper)
            }
            Welcome::Refused(why) => return Err(refused(why)),
            Welcome::Full(why) => {
                return Err(NoConn::Full(format!("the keeper at {address}: {why}")))
            }
        };

        let gone = CancellationToken::new();
        let waiting = Arc::new(Waiting::default());
        let (out, queue) = mpsc::channel(QUEUE);
        let talk = Talk { protocol, most };
        // The other side gives up a connection that is silent for longer.
        let every = silence.min(SILENCE) / 3;
        tokio::spawn(write_all(
            to,
            queue,
            || Ask::Ping,
            talk,
            every,
            gone.clone(),
        ));
        let answered = Talk {
            most: LARGEST,
            ..talk
        };
        let waits = Arc::clone(&waiting);
        tokio::spawn(answers(from, waits, answered, silence, gone.clone()));
        Ok(Arc::new(Self {
            out,
            waiting,
            next: AtomicU64::new(1),
            #[cfg(test)]
            breaks_after: AtomicU64::new(u64::MAX),
            _end: gone.clone().drop_guard(),
            gone,
            talk,
            store,
            keeper,
        }))
    }

    pub fn is_gone(&self) -> bool {
        self.gone.is_cancelled()
    }

    /// Why it is gone, for an error.
    pub fn why_gone(&self) -> String {
        let why = self.waiting.lock().closed.clone();
        why.unwrap_or_else(|| "it was closed".to_owned())
    }

    /// It is gone after this many questions.
    #[cfg(test)]
    pub fn break_after(&self, questions: u64) {
        self.breaks_after.store(questions, Ordering::Relaxed);
    }

    /// Questions without an answer; waits for work do not count.
    pub fn calls(&self) -> usize {
        self.waiting.lock().calls
    }

    /// Send a question.
    pub async fn ask(
        &self,
        question: impl FnOnce(u64) -> Ask,
        body: Bytes,
    ) -> RustvelloResult<Question> {
        let no = self.next.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        if no > self.breaks_after.load(Ordering::Relaxed) {
            self.gone.cancel();
        }
        let ask = question(no);
        let is_call = !matches!(ask, Ask::WaitForWork { .. });
        let ready = Ready::new(&ask, body, self.talk)?;
        let (to, answers) = mpsc::channel(ANSWERS);
        {
            let mut asked = self.waiting.lock();
            if let Some(why) = &asked.closed {
                return Err(lost(why));
            }
            asked.by_no.insert(no, to);
            asked.calls += usize::from(is_call);
        }
        let question = Question {
            no,
            answers,
            waiting: Arc::clone(&self.waiting),
            is_call,
        };
        self.pass(ready).await?;
        Ok(question)
    }

    /// Send something that has no answer of its own.
    pub async fn say(&self, ask: &Ask, body: Bytes) -> RustvelloResult<()> {
        self.pass(Ready::new(ask, body, self.talk)?).await
    }

    async fn pass(&self, ready: Ready) -> RustvelloResult<()> {
        tokio::select! {
            sent = self.out.send(ready) => sent.map_err(|_| lost(&self.why_gone())),
            () = self.gone.cancelled() => Err(lost(&self.why_gone())),
        }
    }
}

fn lost(why: &str) -> RustvelloError {
    RustvelloError::connection_err(format!("the connection to the store is gone: {why}"))
}

/// Hand every answer to its question.
async fn answers(
    mut from: BufReader<Incoming>,
    waiting: Arc<Waiting>,
    talk: Talk,
    silence: Duration,
    gone: CancellationToken,
) {
    /// Also when the runtime ends and drops this task.
    struct Closes(Arc<Waiting>, CancellationToken);
    impl Drop for Closes {
        fn drop(&mut self) {
            self.1.cancel();
            self.0.close(None);
        }
    }
    let closes = Closes(waiting, gone);
    loop {
        let next = tokio::select! {
            next = read::<Tell>(&mut from, talk, silence) => next,
            () = closes.1.cancelled() => return,
        };
        let (tell, body) = match next {
            Ok(Some(next)) => next,
            Ok(None) => return closes.0.close(Some("the other side ended it".to_owned())),
            Err(error) => {
                tracing::debug!(%error, "a connection to a keeper ended");
                return closes.0.close(Some(error.to_string()));
            }
        };
        let Some(no) = tell.no() else { continue };
        let to = closes.0.lock().by_no.get(&no).cloned();
        if let Some(to) = to {
            // Nobody waits any more: then it is of no use.
            let _ = to.send((tell, body)).await;
        }
    }
}

/// The other side has to take some bytes at least this often: what waits for one
/// that never reads takes memory from all.
const TAKES: Duration = Duration::from_millis(if cfg!(test) { 1_500 } else { 30_000 });
/// The last bytes of a connection have so long to leave.
const GOODBYE: Duration = Duration::from_secs(1);

/// Write what comes, several messages at once when they wait, and a sign of life
/// when nothing comes.
pub(crate) async fn write_all<H: Head>(
    mut to: BufWriter<Outgoing>,
    mut queue: mpsc::Receiver<Ready>,
    alive: fn() -> H,
    talk: Talk,
    every: Duration,
    gone: CancellationToken,
) {
    let _end = gone.clone().drop_guard();
    let work = async {
        loop {
            match tokio::time::timeout(every, queue.recv()).await {
                Ok(None) => break,
                Ok(Some(ready)) => {
                    ready.write(&mut to, TAKES).await?;
                    while let Ok(ready) = queue.try_recv() {
                        ready.write(&mut to, TAKES).await?;
                    }
                }
                Err(_) => {
                    let alive = Ready::new(&alive(), Bytes::new(), talk)?;
                    alive.write(&mut to, TAKES).await?;
                }
            }
            some(TAKES, to.flush()).await?;
        }
        RustvelloResult::Ok(())
    };
    let is_well = tokio::select! {
        done = work => done.is_ok(),
        () = gone.cancelled() => true,
    };
    // Before the goodbye: nobody waits for that.
    gone.cancel();
    if is_well {
        // TLS has a last message of its own. What still waits here gets lost.
        let _ = tokio::time::timeout(GOODBYE, to.into_inner().shutdown()).await;
    }
}
