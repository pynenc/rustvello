//! What the adapters hold: a way to the store, in this process or another one.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::invocation::SavedOn;
use rustvello_proto::identifiers::{InvocationId, TaskLanguage};
use serde::{Deserialize, Serialize};

use crate::body::Files;
use crate::call::{Call, Job, Kind, Local};
use crate::calls::status::{takes_back, NotStarted};
use crate::keeper::FolderStore;
use crate::net::{Place, Secret};

/// What somebody waits for: work in one of these queues, or the end of a run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Wants {
    pub app: Arc<str>,
    /// `None`: work for any.
    pub language: Option<TaskLanguage>,
    pub queues: Vec<String>,
    /// Those whose end somebody waits for.
    pub runs: Vec<InvocationId>,
}

/// The way of every call of this process to the state (rule 11).
#[async_trait]
pub trait Door: Send + Sync {
    /// The job runs when it is its turn, after all that came before it, and
    /// answers when its frame is accepted.
    fn submit(&self, job: Box<dyn Job>);

    fn files(&self) -> Arc<dyn Files>;

    /// The same for all apps of one store, different for every store.
    fn store_id(&self) -> Arc<str>;

    /// The number to wait with: taken before the look that finds nothing.
    fn work_seen(&self) -> u64;

    /// Returns when there may be what `wants` says, also when it came after
    /// [`Self::work_seen`] was `seen`, or after `at_most`. Only a hint: the caller looks
    /// again. One run wakes one of those who wait for work.
    async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration);

    /// Store a large payload under its checksum. Returns when it is on every
    /// place; only then may a row name it (rule 25).
    async fn put_blob(&self, name: &str, bytes: Bytes) -> RustvelloResult<()>;

    /// Returns when one more call may wait for its turn: what waits to be
    /// decided is bounded (rule 25). Asked right before [`Self::submit`].
    async fn room(&self) {}

    /// Nothing of this store outlives the process.
    fn is_memory(&self) -> bool {
        false
    }

    /// Whether it still takes calls.
    fn healthy(&self) -> bool {
        true
    }
}

/// The answer to a call, as it came from another process.
#[derive(Debug)]
pub struct Heard {
    /// See [`crate::call::to_wire`].
    pub answer: Vec<u8>,
    /// See [`Job::on_memory`].
    pub on_memory: bool,
}

/// The way of a client in another process.
#[async_trait]
pub trait Remote: Send + Sync {
    /// `writes`: give the request an id, so that a repeat after a lost
    /// connection gets the first answer (rule 17).
    async fn call(
        &self,
        app: Option<&str>,
        name: &'static str,
        writes: bool,
        call: Vec<u8>,
    ) -> RustvelloResult<Heard>;

    /// A submit got its answer, and this is what it said ([`Job::on_memory`]).
    fn submitted(&self, on_memory: bool) {
        let _ = on_memory;
    }

    fn store_id(&self) -> Arc<str>;
    fn work_seen(&self) -> u64;
    /// See [`Door::wait`].
    async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration);
    async fn put_blob(&self, name: &str, bytes: Bytes) -> RustvelloResult<()>;
    async fn blob(&self, name: &str) -> RustvelloResult<Option<Bytes>>;
    async fn healthy(&self) -> bool;

    /// The addresses that are known, and what one has to know to ask there.
    fn keepers(&self) -> Option<(Vec<Place>, Secret)> {
        None
    }
}

#[derive(Clone)]
enum To {
    Here(Arc<dyn Door>),
    There(Arc<dyn Remote>),
}

/// A call whose answer nobody has yet. When it goes like that and was a start,
/// the store hears that the run was not started: its worker lives, so nobody
/// else would take the run back.
struct Unheard<'a> {
    door: &'a Arc<dyn Door>,
    app: Option<Arc<str>>,
    /// Only for a start, and only until its answer is here.
    back: Option<NotStarted>,
}

impl Drop for Unheard<'_> {
    fn drop(&mut self) {
        if let Some(back) = self.back.take() {
            let (job, _) = Local::new(self.app.take(), back);
            self.door.submit(job);
        }
    }
}

/// One app of one store. Cheap to clone; every adapter has one.
#[derive(Clone)]
pub struct Link {
    app: Arc<str>,
    to: To,
    /// The store behind the door, when it lies in a folder of this process.
    folder: Option<Arc<FolderStore>>,
}

impl Link {
    pub fn here(door: Arc<dyn Door>, app: &str) -> Self {
        Self {
            app: Arc::from(app),
            to: To::Here(door),
            folder: None,
        }
    }

    pub(crate) fn in_folder(store: Arc<FolderStore>, app: &str) -> Self {
        Self {
            folder: Some(Arc::clone(&store)),
            ..Self::here(store, app)
        }
    }

    pub fn there(remote: Arc<dyn Remote>, app: &str) -> Self {
        Self {
            app: Arc::from(app),
            to: To::There(remote),
            folder: None,
        }
    }

    pub(crate) fn folder(&self) -> Option<&Arc<FolderStore>> {
        self.folder.as_ref()
    }

    /// See [`Remote::keepers`].
    pub(crate) fn keepers(&self) -> Option<(Vec<Place>, Secret)> {
        match &self.to {
            To::Here(_) => None,
            To::There(remote) => remote.keepers(),
        }
    }

    pub fn app(&self) -> &Arc<str> {
        &self.app
    }

    pub(crate) async fn call<C: Call>(&self, call: C) -> RustvelloResult<C::Answer> {
        let (answer, _) = self.send(Some(Arc::clone(&self.app)), call).await?;
        Ok(answer)
    }

    /// A call about the store itself, not one app.
    pub(crate) async fn store_call<C: Call>(&self, call: C) -> RustvelloResult<C::Answer> {
        let (answer, _) = self.send(None, call).await?;
        Ok(answer)
    }

    /// A call that is a [`Kind::Submit`], and what its answer stands on: see
    /// [`Job::on_memory`]. `None`: this store has no disk, so it can say nothing of one.
    pub(crate) async fn submit<C: Call>(
        &self,
        call: C,
    ) -> RustvelloResult<(C::Answer, Option<SavedOn>)> {
        let (answer, on_memory) = self.send(Some(Arc::clone(&self.app)), call).await?;
        let saved_on = if on_memory {
            SavedOn::Memory
        } else {
            SavedOn::Disk
        };
        Ok((answer, (!self.is_memory()).then_some(saved_on)))
    }

    /// The answer, and for a submit whether it stands on memory.
    async fn send<C: Call>(
        &self,
        app: Option<Arc<str>>,
        call: C,
    ) -> RustvelloResult<(C::Answer, bool)> {
        match &self.to {
            To::Here(door) => {
                let back = takes_back(&call);
                let (job, answer) = Local::new(app.clone(), call);
                door.room().await;
                door.submit(job);
                let mut unheard = Unheard { door, app, back };
                let reply = answer.await;
                unheard.back = None;
                let reply = reply.map_err(|_| {
                    RustvelloError::connection_err("the store has stopped".to_owned())
                })??;
                let (reply, on_memory) = reply.ground();
                Ok((reply.resolve(&*door.files())?, on_memory))
            }
            To::There(remote) => {
                let writes = C::KIND != Kind::Read;
                let bytes = crate::call::to_wire(&call)?;
                let heard = remote.call(app.as_deref(), C::NAME, writes, bytes).await?;
                if C::KIND == Kind::Submit {
                    remote.submitted(heard.on_memory);
                }
                Ok((crate::call::from_wire(&heard.answer)?, heard.on_memory))
            }
        }
    }

    /// The same for the queue, the statuses and the states of one app of one
    /// store: then submits, claims and finishes are one step.
    pub fn domain(&self) -> Arc<str> {
        let store = match &self.to {
            To::Here(door) => door.store_id(),
            To::There(remote) => remote.store_id(),
        };
        Arc::from(format!("celler:{store}:{}", self.app))
    }

    pub fn work_seen(&self) -> u64 {
        match &self.to {
            To::Here(door) => door.work_seen(),
            To::There(remote) => remote.work_seen(),
        }
    }

    /// See [`Door::wait`].
    pub async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration) {
        match &self.to {
            To::Here(door) => door.wait(seen, wants, at_most).await,
            To::There(remote) => remote.wait(seen, wants, at_most).await,
        }
    }

    pub async fn put_blob(&self, name: &str, bytes: Bytes) -> RustvelloResult<()> {
        match &self.to {
            To::Here(door) => door.put_blob(name, bytes).await,
            To::There(remote) => remote.put_blob(name, bytes).await,
        }
    }

    pub async fn blob(&self, name: &str) -> RustvelloResult<Option<Bytes>> {
        match &self.to {
            To::Here(door) => door.files().blob(name),
            To::There(remote) => remote.blob(name).await,
        }
    }

    pub async fn healthy(&self) -> bool {
        match &self.to {
            To::Here(door) => door.healthy(),
            To::There(remote) => remote.healthy().await,
        }
    }

    /// Nothing of this store outlives the process.
    pub fn is_memory(&self) -> bool {
        match &self.to {
            To::Here(door) => door.is_memory(),
            To::There(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::{poll_fn, Future};
    use std::pin::pin;
    use std::task::Poll;

    use rustvello_proto::identifiers::{CallId, RunnerId, TaskId};
    use rustvello_proto::invocation::TraceContextCarrier;
    use rustvello_proto::status::InvocationStatus;
    use tempfile::TempDir;
    use tokio::task::coop::consume_budget;

    use super::*;
    use crate::calls::publication::ClaimAndBegin;
    use crate::calls::status::{GetStatus, RegisterRun, SetStatus, Start};
    use crate::{MemoryStore, StoreSettings};

    /// Ask, and go away before the answer can be seen.
    async fn ask_and_go<T>(asked: impl Future<Output = T>) {
        let mut asked = pin!(asked);
        poll_fn(|cx| {
            // A task without budget sees no answer, not even one that is there.
            while pin!(consume_budget()).poll(cx).is_ready() {}
            assert!(asked.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }

    /// A question can overtake the word that takes the start back.
    async fn until_pending(link: &Link, run: &InvocationId) {
        let begin = std::time::Instant::now();
        while status(link, run).await != InvocationStatus::Pending {
            assert!(begin.elapsed().as_secs() < 5, "the start stays");
            tokio::task::yield_now().await;
        }
    }

    async fn status(link: &Link, run: &InvocationId) -> InvocationStatus {
        let run = run.clone();
        link.call(GetStatus { run }).await.unwrap().status
    }

    async fn register(link: &Link, id: &str) -> InvocationId {
        let task = TaskId::new("tests", "task");
        let run = InvocationId::from(id);
        link.call(RegisterRun {
            run: run.clone(),
            call: CallId::new(task.clone(), "arguments"),
            task,
            runner: None,
        })
        .await
        .unwrap();
        run
    }

    async fn start_and_go(door: Arc<dyn Door>) {
        let link = Link::here(door, "app");
        let run = register(&link, "run-1").await;
        let runner = RunnerId::from_string("worker-1");
        link.call(SetStatus {
            run: run.clone(),
            status: InvocationStatus::Pending,
            runner: Some(runner.clone()),
            not_started: false,
        })
        .await
        .unwrap();
        let start = Start {
            run: run.clone(),
            runner: runner.clone(),
            history: true,
            start: 7,
        };
        ask_and_go(link.call(start.clone())).await;
        until_pending(&link, &run).await;
        // One whose answer was heard stays.
        link.call(Start { start: 8, ..start }).await.unwrap();
        assert_eq!(status(&link, &run).await, InvocationStatus::Running);
        // A start in one step with the claim.
        let run = register(&link, "run-2").await;
        let both = ClaimAndBegin {
            run: run.clone(),
            runner,
            delivery: 0,
            start: 9,
            retries: 0,
            incoming: TraceContextCarrier::default(),
            fresh: TraceContextCarrier::default(),
        };
        ask_and_go(link.call(both)).await;
        until_pending(&link, &run).await;
    }

    #[tokio::test]
    async fn a_start_that_nobody_waits_for_any_more_is_taken_back_in_memory() {
        start_and_go(Arc::new(MemoryStore::new())).await;
    }

    #[tokio::test]
    async fn a_start_that_nobody_waits_for_any_more_is_taken_back_in_a_folder() {
        let folder = TempDir::new().unwrap();
        let store = FolderStore::open(&folder.path().join("store"), StoreSettings::default());
        start_and_go(store.unwrap()).await;
    }
}
