//! What a running task body waits for.
//!
//! A body that waits for other runs keeps its worker slot. So that the runs it
//! waits for can still start, the worker lends it one extra slot, which runs only
//! work somebody waits for. The body tells the worker with a [`WaitHandle`]:
//!
//! - everything that blocks on another run calls [`WaitHandle::begin_wait`] and
//!   keeps the [`WaitGuard`] while it waits. Dropping the guard ends the wait, so
//!   it ends on success, error, timeout and cancellation alike;
//! - the worker awaits [`WaitHandle::waiting`], and then reads
//!   [`WaitHandle::targets`] each time it looks for work.
//!
//! The handle belongs to one attempt and is part of its
//! [`AttemptSignal`](crate::context::AttemptSignal). A thread that has the
//! invocation but not the signal (a Python thread from `asyncio.to_thread`) gets
//! the handle with [`set_thread_wait_handle`].
//!
//! This is in memory only. The records in the backend, which let *other* workers
//! prefer the runs, are written by
//! [`set_waiting_for_many`](crate::orchestrator::OrchestratorBlocking::set_waiting_for_many)
//! and removed by
//! [`clear_waiting`](crate::orchestrator::OrchestratorBlocking::clear_waiting).

use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::JoinId;
use tokio::sync::Notify;

/// One thing a body waits for.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WaitTarget {
    Invocation(InvocationId),
    /// A stored join. The worker reads its members, which change as a chain
    /// moves on.
    Join(JoinId),
}

impl From<InvocationId> for WaitTarget {
    fn from(id: InvocationId) -> Self {
        Self::Invocation(id)
    }
}

impl From<JoinId> for WaitTarget {
    fn from(id: JoinId) -> Self {
        Self::Join(id)
    }
}

/// The open waits of one attempt. Clones share them.
#[derive(Clone, Default)]
pub struct WaitHandle(Arc<Shared>);

#[derive(Default)]
struct Shared {
    waits: Mutex<Waits>,
    changed: Notify,
}

#[derive(Default)]
struct Waits {
    /// Open waits by the order they began; several are open at once when a body
    /// gathers coroutines or waits in several threads.
    open: BTreeMap<u64, Vec<WaitTarget>>,
    /// Waits begun so far.
    begun: u64,
    stopped: bool,
}

impl WaitHandle {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, Waits> {
        self.0.waits.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Say that the body waits for `targets` until the guard is dropped. Never
    /// blocks. Waits are counted: the body waits while any guard lives.
    pub fn begin_wait(&self, targets: impl IntoIterator<Item = WaitTarget>) -> WaitGuard {
        let targets = targets.into_iter().collect();
        let id = {
            let mut waits = self.lock();
            waits.begun += 1;
            let id = waits.begun;
            waits.open.insert(id, targets);
            id
        };
        self.0.changed.notify_waiters();
        WaitGuard {
            handle: self.clone(),
            id,
        }
    }

    pub fn is_waiting(&self) -> bool {
        !self.lock().open.is_empty()
    }

    /// Whether the attempt waited at any time, so its records in the backend are to
    /// be cleared when it ends.
    pub fn has_waited(&self) -> bool {
        self.lock().begun > 0
    }

    /// Everything the body waits for now, each once, the oldest wait first.
    pub fn targets(&self) -> Vec<WaitTarget> {
        let waits = self.lock();
        let mut seen = HashSet::new();
        waits
            .open
            .values()
            .flatten()
            .filter(|target| seen.insert(*target))
            .cloned()
            .collect()
    }

    /// Complete when the body waits; at once if it does already.
    pub async fn waiting(&self) {
        self.until(|waits| !waits.open.is_empty()).await;
    }

    /// Complete when the body does not wait; at once if it does not now.
    pub async fn resumed(&self) {
        self.until(|waits| waits.open.is_empty()).await;
    }

    /// End all waits for good: the attempt was abandoned. Whoever polls for a
    /// result checks [`Self::is_stopped`] at every round and gives up.
    pub fn stop(&self) {
        self.lock().stopped = true;
        self.0.changed.notify_waiters();
    }

    pub fn is_stopped(&self) -> bool {
        self.lock().stopped
    }

    /// Complete when the attempt was abandoned.
    pub async fn stopped(&self) {
        self.until(|waits| waits.stopped).await;
    }

    async fn until(&self, holds: impl Fn(&Waits) -> bool) {
        loop {
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            // Listen before looking, or a change in between is missed.
            changed.as_mut().enable();
            if holds(&self.lock()) {
                return;
            }
            changed.await;
        }
    }
}

impl std::fmt::Debug for WaitHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let waits = self.lock();
        f.debug_struct("WaitHandle")
            .field("open", &waits.open)
            .field("begun", &waits.begun)
            .field("stopped", &waits.stopped)
            .finish()
    }
}

/// One open wait; dropping it ends the wait. It can move to another thread.
#[derive(Debug)]
#[must_use = "the wait ends when this is dropped"]
pub struct WaitGuard {
    handle: WaitHandle,
    id: u64,
}

impl WaitGuard {
    /// Replace what this wait is for, for example with the runs still open.
    pub fn set_targets(&self, targets: impl IntoIterator<Item = WaitTarget>) {
        let targets = targets.into_iter().collect();
        self.handle.lock().open.insert(self.id, targets);
        self.handle.0.changed.notify_waiters();
    }

    /// The handle of the attempt that waits.
    pub fn handle(&self) -> &WaitHandle {
        &self.handle
    }
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        self.handle.lock().open.remove(&self.id);
        self.handle.0.changed.notify_waiters();
    }
}

std::thread_local! {
    static THREAD_WAIT_HANDLE: RefCell<Option<WaitHandle>> = const { RefCell::new(None) };
}

/// Give this thread the handle of an attempt whose signal it does not have;
/// `None` takes it away.
pub fn set_thread_wait_handle(handle: Option<WaitHandle>) {
    THREAD_WAIT_HANDLE.with(|cell| *cell.borrow_mut() = handle);
}

/// The handle of the running attempt: that of
/// [`current_attempt_signal`](crate::context::current_attempt_signal), else the one
/// set for this thread. `None` outside a task body, where no slot is held.
pub fn current_wait_handle() -> Option<WaitHandle> {
    crate::context::current_attempt_signal()
        .map(|signal| signal.waits().clone())
        .or_else(|| THREAD_WAIT_HANDLE.with(|cell| cell.borrow().clone()))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::context::{AttemptSignal, ATTEMPT_SIGNAL};

    fn run(id: &str) -> WaitTarget {
        InvocationId::from_string(id).into()
    }

    #[test]
    fn a_wait_lasts_as_long_as_its_guard() {
        let handle = WaitHandle::new();
        assert!(!handle.is_waiting() && !handle.has_waited());
        let guard = handle.begin_wait([run("a"), run("b")]);
        assert!(handle.is_waiting());
        assert_eq!(handle.targets(), [run("a"), run("b")]);
        drop(guard);
        assert!(!handle.is_waiting());
        assert!(handle.targets().is_empty());
        assert!(handle.has_waited());
    }

    #[test]
    fn nested_waits_are_counted_and_targets_listed_once() {
        let handle = WaitHandle::new();
        let outer = handle.begin_wait([run("a"), run("b")]);
        let inner = handle.begin_wait([run("b"), run("c")]);
        assert_eq!(handle.targets(), [run("a"), run("b"), run("c")]);
        // They may end in any order.
        drop(outer);
        assert!(handle.is_waiting());
        assert_eq!(handle.targets(), [run("b"), run("c")]);
        drop(inner);
        assert!(!handle.is_waiting());
    }

    #[test]
    fn a_guard_can_narrow_its_targets() {
        let handle = WaitHandle::new();
        let guard = handle.begin_wait([run("a"), run("b")]);
        guard.set_targets([run("b")]);
        assert_eq!(handle.targets(), [run("b")]);
        guard.set_targets([]);
        assert!(handle.is_waiting(), "still waiting, for nothing known");
    }

    #[test]
    fn a_panic_ends_the_wait() {
        let handle = WaitHandle::new();
        let in_body = handle.clone();
        let body = std::thread::spawn(move || {
            let _guard = in_body.begin_wait([run("a")]);
            panic!("the body failed");
        });
        assert!(body.join().is_err());
        assert!(!handle.is_waiting());
    }

    #[test]
    fn concurrent_waits_from_many_threads_all_end() {
        let handle = WaitHandle::new();
        std::thread::scope(|scope| {
            for thread in 0..8 {
                let handle = handle.clone();
                scope.spawn(move || {
                    for round in 0..200 {
                        let target = run(&format!("{thread}-{round}"));
                        let guard = handle.begin_wait([target.clone()]);
                        assert!(handle.targets().contains(&target));
                        drop(guard);
                    }
                });
            }
        });
        assert!(!handle.is_waiting());
        assert!(handle.has_waited());
    }

    #[tokio::test]
    async fn the_runner_sees_the_wait_begin_and_end() {
        let handle = WaitHandle::new();
        handle.resumed().await;
        let runner = {
            let handle = handle.clone();
            tokio::spawn(async move {
                handle.waiting().await;
                handle.resumed().await;
            })
        };
        tokio::task::yield_now().await;
        assert!(!runner.is_finished());
        let first = handle.begin_wait([run("a")]);
        let second = handle.begin_wait([run("b")]);
        drop(first);
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(!runner.is_finished(), "the second wait is still open");
        drop(second);
        tokio::time::timeout(Duration::from_secs(5), runner)
            .await
            .expect("the runner was told")
            .unwrap();
    }

    #[tokio::test]
    async fn a_cancelled_future_ends_its_wait() {
        let handle = WaitHandle::new();
        let waits = async {
            let _guard = handle.begin_wait([run("a")]);
            std::future::pending::<()>().await;
        };
        let cancelled = tokio::time::timeout(Duration::from_millis(10), waits).await;
        assert!(cancelled.is_err());
        assert!(!handle.is_waiting() && handle.has_waited());
    }

    #[tokio::test]
    async fn abandoning_the_attempt_stops_its_waits() {
        let signal = AttemptSignal::new();
        let handle = signal.waits().clone();
        let guard = handle.begin_wait([run("a")]);
        assert!(!handle.is_stopped());
        signal.abandon();
        assert!(handle.is_stopped());
        handle.stopped().await;
        assert!(handle.is_waiting(), "the guard ends the wait, not the stop");
        drop(guard);
        assert!(!handle.is_waiting());
    }

    #[tokio::test]
    async fn the_current_handle_is_the_attempts_own_then_the_threads() {
        assert!(current_wait_handle().is_none());
        let signal = AttemptSignal::new();
        let carried = WaitHandle::new();
        set_thread_wait_handle(Some(carried.clone()));
        let _guard = ATTEMPT_SIGNAL
            .scope(signal.clone(), async {
                current_wait_handle().unwrap().begin_wait([run("a")])
            })
            .await;
        assert!(signal.waits().is_waiting() && !carried.is_waiting());
        let _other = current_wait_handle().unwrap().begin_wait([run("b")]);
        assert!(carried.is_waiting());
        set_thread_wait_handle(None);
        assert!(current_wait_handle().is_none());
    }
}
