//! A store in memory only: for tests, and for one process that needs no disk.
//!
//! The deciding code is the one of the durable store. There is no log, so every
//! answer leaves at once. There is no thread either: what becomes due by itself is
//! looked for by the calls, and by those who wait.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard};
use rustvello_core::error::{RustvelloError, RustvelloResult};

use crate::body::{Files, There};
use crate::call::Job;
use crate::calls::{broker, upkeep};
use crate::engine::Engine;
use crate::keeper::waiters::Waiters;
use crate::link::{Door, Wants};
use crate::state::State;
use crate::tx::Times;

/// While nothing is due, those who wait look at least this often: a call can bring
/// something that is due earlier.
const LOOK: Duration = Duration::from_millis(100);

#[derive(Default)]
struct Blobs(RwLock<HashMap<String, Bytes>>);

impl Files for Blobs {
    fn there(&self, _: &There) -> RustvelloResult<Bytes> {
        Err(RustvelloError::payload_corrupt(
            "a store in memory has no log to read from",
        ))
    }
    fn blob(&self, name: &str) -> RustvelloResult<Option<Bytes>> {
        let blobs = self.0.read().unwrap_or_else(PoisonError::into_inner);
        Ok(blobs.get(name).cloned())
    }
    fn has_blob(&self, name: &str) -> bool {
        let blobs = self.0.read().unwrap_or_else(PoisonError::into_inner);
        blobs.contains_key(name)
    }
}

pub struct MemoryStore {
    /// Held for microseconds, by every call. On macOS the lock of the standard library
    /// hands over to the thread that waits longest, with a sleep each time, which takes
    /// much longer than the calls. This one lets a running thread take it.
    engine: Mutex<Engine>,
    blobs: Arc<Blobs>,
    waiters: Waiters,
    id: Arc<str>,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStore {
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let blobs = Arc::new(Blobs::default());
        let files: Arc<dyn Files> = Arc::<Blobs>::clone(&blobs);
        Self {
            engine: Mutex::new(Engine::new(State::default(), files)),
            blobs,
            waiters: Waiters::new(),
            id: Arc::from(format!("memory-{}", NEXT.fetch_add(1, Ordering::Relaxed))),
        }
    }

    /// The engine, for tests that look inside.
    pub fn engine(&self) -> MutexGuard<'_, Engine> {
        self.engine.lock()
    }

    /// Do what is due, and then this call.
    fn run(&self, job: Option<&mut dyn Job>) -> RustvelloResult<MutexGuard<'_, Engine>> {
        let mut engine = self.engine();
        let last = engine.times();
        let wall = chrono::Utc::now().timestamp_micros().max(last.wall);
        engine.begin(None, Times { wall, store: wall });
        // Also when that fails: other apps and calls have nothing to do with it.
        let due = upkeep::due(&mut engine);
        if let Err(error) = &due {
            if engine.broken() {
                return due.map(|()| engine);
            }
            tracing::debug!(%error, "work that became due failed; it is tried again");
        }
        let ran = job.map_or(Ok(()), |job| engine.run(job));
        let signals = engine.end_without_log();
        for name in signals.unnamed_blobs {
            if !upkeep::blob_is_named(&engine.state, &name) {
                let mut blobs = self.blobs.0.write().unwrap_or_else(PoisonError::into_inner);
                blobs.remove(&name);
            }
        }
        self.waiters.signal(signals.ready);
        ran.map(|()| engine)
    }

    /// Do what is due and wake those who wait for it: how long until the next look.
    fn look(&self) -> Duration {
        let Ok(engine) = self.run(None) else {
            return LOOK;
        };
        // For who asked, found nothing, and began to wait only after the work came.
        self.waiters.nudge(&engine.state);
        let due = broker::until_due(&engine.state, engine.times());
        due.map_or(LOOK, |due| due.min(LOOK))
            .max(Duration::from_millis(5))
    }
}

#[async_trait]
impl Door for MemoryStore {
    fn submit(&self, mut job: Box<dyn Job>) {
        let ran = self.run(Some(&mut *job)).map(drop);
        if let Err(error) = ran {
            job.fail(error);
        }
        // Nobody heard the answer: that is taken back at once.
        if let Some(back) = job.finish() {
            self.submit(back);
        }
    }

    fn files(&self) -> Arc<dyn Files> {
        Arc::<Blobs>::clone(&self.blobs)
    }

    fn store_id(&self) -> Arc<str> {
        Arc::clone(&self.id)
    }

    fn is_memory(&self) -> bool {
        true
    }

    fn work_seen(&self) -> u64 {
        self.waiters.seen()
    }

    async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration) {
        let mut wait = std::pin::pin!(self.waiters.wait(seen, wants, at_most));
        // The first look comes right after it began to wait.
        let mut pause = Duration::ZERO;
        loop {
            tokio::select! {
                biased;
                () = &mut wait => return,
                () = tokio::time::sleep(pause) => pause = self.look(),
            }
        }
    }

    async fn put_blob(&self, name: &str, bytes: Bytes) -> RustvelloResult<()> {
        let mut blobs = self.blobs.0.write().unwrap_or_else(PoisonError::into_inner);
        blobs.insert(name.to_owned(), bytes);
        Ok(())
    }
}
