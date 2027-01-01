//! Plain HTTP for those who watch a keeper: numbers for Prometheus, and the
//! probes of Kubernetes.
//!
//! It asks for no secret and changes nothing. One `GET` or `HEAD` for each
//! connection is all that it understands. It never runs on the threads that
//! decide calls; the status is asked for as another keeper would.

use std::collections::VecDeque;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::prometheus::CONTENT_TYPE;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::{AbortHandle, JoinSet};
use tokio_util::sync::CancellationToken;

use super::folder_store::blocking;
use super::metrics::{diary_metrics, metrics};
use super::serve::Runs;
use super::status::{KeeperRole, KeeperStatus, Line};
use super::story::Diary;

/// The request line and all headers.
const LARGEST: usize = 8 << 10;
/// How long the other side may take to send them.
const ASKS: Duration = Duration::from_secs(5);
/// The longest life of a connection.
const LIVES: Duration = Duration::from_secs(10);
pub(super) const CONNECTIONS: usize = 32;
/// Questions for the status at the same time.
const AT_ONCE: usize = 2;

const PLAIN: &str = "text/plain; charset=utf-8";
const FINE: &str = "200 OK";
const NOT_NOW: &str = "503 Service Unavailable";
const NOT_ALLOWED: &str = "405 Method Not Allowed";

pub(super) struct Http {
    /// Empty while the keeper starts: a large store takes a while to load, and
    /// nobody may take the keeper for dead meanwhile.
    keeper: OnceLock<Arc<dyn Runs>>,
    diary: OnceLock<Arc<Diary>>,
    asks: Arc<Semaphore>,
}

struct Answer {
    status: &'static str,
    kind: &'static str,
    body: String,
}

impl Answer {
    fn plain(status: &'static str, body: impl Into<String>) -> Self {
        Self {
            status,
            kind: PLAIN,
            body: body.into(),
        }
    }
}

/// What came on a connection.
enum Asked {
    Head(Vec<u8>),
    TooLong,
    Nothing,
}

pub(super) async fn listen(address: &str) -> RustvelloResult<TcpListener> {
    TcpListener::bind(address)
        .await
        .map_err(|error| RustvelloError::Configuration {
            message: format!("cannot listen on {address} (metrics_listen): {error}"),
        })
}

impl Http {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            keeper: OnceLock::new(),
            diary: OnceLock::new(),
            asks: Arc::new(Semaphore::new(AT_ONCE)),
        })
    }

    /// The keeper has started.
    pub fn watch(&self, keeper: Arc<dyn Runs>) {
        let _ = self.keeper.set(keeper);
    }

    /// Its numbers are told too.
    pub fn tell(&self, diary: Arc<Diary>) {
        let _ = self.diary.set(diary);
    }

    /// Take connections until `gone`; the open ones end with it.
    pub async fn run(self: Arc<Self>, listener: TcpListener, gone: CancellationToken) {
        let mut open = JoinSet::new();
        let mut by_age: VecDeque<AbortHandle> = VecDeque::new();
        loop {
            let taken = tokio::select! {
                taken = listener.accept() => taken,
                () = gone.cancelled() => return,
            };
            let stream = match taken {
                Ok((stream, _)) => stream,
                Err(error) => {
                    // Too many open files, for example: it may get better.
                    tracing::warn!(%error, "a connection for the metrics could not be taken");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            while open.try_join_next().is_some() {}
            by_age.retain(|one| !one.is_finished());
            if by_age.len() >= CONNECTIONS {
                // Who really asks needs a moment only, and must always get in.
                if let Some(oldest) = by_age.pop_front() {
                    oldest.abort();
                }
            }
            let http = Arc::clone(&self);
            by_age.push_back(open.spawn(async move {
                // Nobody has to hear why a connection broke.
                let _ = tokio::time::timeout(LIVES, http.connection(stream)).await;
            }));
        }
    }

    async fn connection(&self, mut stream: TcpStream) -> std::io::Result<()> {
        let asked = tokio::time::timeout(ASKS, read_head(&mut stream)).await;
        let head = match asked {
            Ok(Ok(Asked::Head(head))) => head,
            Ok(Ok(Asked::TooLong)) => {
                let status = "431 Request Header Fields Too Large";
                let answer = Answer::plain(status, "the request is too long\n");
                write(&mut stream, &answer, true).await?;
                return drain(&mut stream).await;
            }
            _ => return Ok(()),
        };
        let Some((method, path)) = request(&head) else {
            let answer = Answer::plain("400 Bad Request", "this is no HTTP/1 request\n");
            return write(&mut stream, &answer, true).await;
        };
        let answer = self.answer(method, path).await;
        write(&mut stream, &answer, method != "HEAD").await
    }

    async fn answer(&self, method: &str, path: &str) -> Answer {
        if !matches!(path, "/metrics" | "/livez" | "/readyz") {
            return Answer::plain(
                "404 Not Found",
                "there are /metrics, /livez and /readyz here\n",
            );
        }
        if !matches!(method, "GET" | "HEAD") {
            return Answer::plain(NOT_ALLOWED, "only GET and HEAD\n");
        }
        let keeper = self.keeper.get();
        if path == "/livez" {
            return match keeper.map_or(Ok(()), |keeper| keeper.alive()) {
                Ok(()) => Answer::plain(FINE, "alive\n"),
                Err(why) => Answer::plain(NOT_NOW, format!("{why}\n")),
            };
        }
        let Some(keeper) = keeper else {
            return Answer::plain(NOT_NOW, "this keeper starts\n");
        };
        let Some(page) = self.page(keeper).await else {
            return Answer::plain(NOT_NOW, "this keeper does not say how it is\n");
        };
        if path == "/metrics" {
            let mut body = metrics(&page);
            if let Some(diary) = self.diary.get() {
                body.push_str(&diary_metrics(&diary.numbers()));
            }
            return Answer {
                status: FINE,
                kind: CONTENT_TYPE,
                body,
            };
        }
        let status = if page.takes_part() { FINE } else { NOT_NOW };
        Answer::plain(status, state_text(&page))
    }

    async fn page(&self, keeper: &Arc<dyn Runs>) -> Option<KeeperStatus> {
        let turn = Arc::clone(&self.asks).acquire_owned().await.ok()?;
        let keeper = Arc::clone(keeper);
        let page = blocking(move || {
            // Until the end, also when nobody waits for the answer any more.
            let _turn = turn;
            keeper.status()
        });
        page.await.ok()
    }
}

/// The role, and each state line that is not OK.
fn state_text(page: &KeeperStatus) -> String {
    let mut text = format!("{}\n", page.role);
    if page.role == KeeperRole::Copy && !page.is_listed() {
        text.push_str("not on the list of keepers yet\n");
    }
    for line in page.lines.iter().filter(|line| **line != Line::Ok) {
        text.push_str(&format!("{line}\n"));
    }
    text
}

/// Everything up to the empty line after the headers.
async fn read_head(stream: &mut TcpStream) -> std::io::Result<Asked> {
    const END: &[u8] = b"\r\n\r\n";
    let mut head = Vec::with_capacity(1 << 10);
    let mut seen = 0_usize;
    loop {
        // The end may have come in two pieces.
        let from = seen.saturating_sub(END.len() - 1);
        let end = head[from..].windows(END.len()).position(|at| at == END);
        if let Some(end) = end.map(|at| from + at + END.len()) {
            if end > LARGEST {
                return Ok(Asked::TooLong);
            }
            head.truncate(end);
            return Ok(Asked::Head(head));
        }
        if head.len() >= LARGEST {
            return Ok(Asked::TooLong);
        }
        seen = head.len();
        if stream.read_buf(&mut head).await? == 0 {
            return Ok(Asked::Nothing);
        }
    }
}

/// Method and path of a request; `None`: it is none.
fn request(head: &[u8]) -> Option<(&str, &str)> {
    let line = head.split(|byte| *byte == b'\r').next()?;
    let mut words = std::str::from_utf8(line).ok()?.split(' ');
    let (method, target, version) = (words.next()?, words.next()?, words.next()?);
    let fits = words.next().is_none() && target.starts_with('/') && version.starts_with("HTTP/1.");
    let path = target.split('?').next().unwrap_or(target);
    fits.then_some((method, path))
}

async fn write(stream: &mut TcpStream, answer: &Answer, with_body: bool) -> std::io::Result<()> {
    let Answer { status, kind, body } = answer;
    let allow = if *status == NOT_ALLOWED {
        "Allow: GET, HEAD\r\n"
    } else {
        ""
    };
    let mut text = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n{allow}\
         Cache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    );
    if with_body {
        text.push_str(body);
    }
    stream.write_all(text.as_bytes()).await?;
    stream.shutdown().await
}

/// Take some of what is still coming: a connection that ends with unread bytes
/// is reset, and the other side would lose the answer.
async fn drain(stream: &mut TcpStream) -> std::io::Result<()> {
    let mut rest = [0; 4 << 10];
    let work = async {
        for _ in 0..64 {
            if stream.read(&mut rest).await? == 0 {
                break;
            }
        }
        std::io::Result::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(1), work)
        .await
        .unwrap_or(Ok(()))
}
