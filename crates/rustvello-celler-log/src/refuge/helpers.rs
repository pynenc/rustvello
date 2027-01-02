//! A few threads that stand between a caller and a disk that may never answer.
//! They live as long as the refuge; only so many of them can be stuck at once.

use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::shared::lock;

type Job = Box<dyn FnOnce() + Send>;

/// Waits while `goes_on`, at most so long. Time in which the whole process stood
/// still does not count, up to a small part: a machine that slept, or a container
/// that was paused, says nothing about its disk.
pub(super) fn wait_while<'a, T>(
    news: &Condvar,
    mut state: MutexGuard<'a, T>,
    at_most: Duration,
    mut goes_on: impl FnMut(&mut T) -> bool,
) -> MutexGuard<'a, T> {
    let slice = (at_most / 8).max(Duration::from_millis(1));
    let mut waited = Duration::ZERO;
    while waited < at_most && goes_on(&mut state) {
        let begin = Instant::now();
        let woken = news.wait_timeout_while(state, slice, &mut goes_on);
        state = woken.unwrap_or_else(PoisonError::into_inner).0;
        waited += begin.elapsed().min(2 * slice);
    }
    state
}

/// An answer that somebody waits for, for some time.
pub(super) struct Ticket<T> {
    slot: Mutex<Option<T>>,
    there: Condvar,
}

impl<T> Ticket<T> {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            slot: Mutex::new(None),
            there: Condvar::new(),
        })
    }

    pub fn answer(&self, answer: T) {
        *lock(&self.slot) = Some(answer);
        self.there.notify_all();
    }

    pub fn take(&self) -> Option<T> {
        lock(&self.slot).take()
    }

    pub fn wait(&self, at_most: Duration) -> Option<T> {
        let slot = lock(&self.slot);
        wait_while(&self.there, slot, at_most, |slot| slot.is_none()).take()
    }
}

#[derive(Default)]
struct Queue {
    quick: VecDeque<Job>,
    /// Work that moves many bytes. It never takes all threads.
    bulk: VecDeque<Job>,
    bulk_running: usize,
    idle: usize,
    /// For each thread since when it does what it does; `None`: nothing.
    busy: Vec<Option<Instant>>,
    closing: bool,
}

impl Queue {
    fn next(&mut self, most_bulk: usize) -> Option<(Job, bool)> {
        if let Some(job) = self.quick.pop_front() {
            return Some((job, false));
        }
        if self.bulk_running >= most_bulk {
            return None;
        }
        let job = self.bulk.pop_front()?;
        self.bulk_running += 1;
        Some((job, true))
    }
}

struct Pool {
    name: &'static str,
    most: usize,
    most_bulk: usize,
    queue: Mutex<Queue>,
    work: Condvar,
}

pub(super) struct Helpers {
    pool: Arc<Pool>,
}

impl Helpers {
    /// Threads are made when they are needed, at most `most` of them.
    pub fn new(name: &'static str, most: usize, most_bulk: usize) -> Self {
        Self {
            pool: Arc::new(Pool {
                name,
                most,
                most_bulk,
                queue: Mutex::default(),
                work: Condvar::new(),
            }),
        }
    }

    pub fn submit(&self, bulk: bool, job: Job) {
        let mut queue = lock(&self.pool.queue);
        if bulk {
            queue.bulk.push_back(job);
        } else {
            queue.quick.push_back(job);
        }
        let waiting = queue.quick.len() + queue.bulk.len();
        if waiting > queue.idle && queue.busy.len() < self.pool.most {
            let me = queue.busy.len();
            let pool = Arc::clone(&self.pool);
            let thread = std::thread::Builder::new()
                .name(self.pool.name.to_owned())
                .spawn(move || pool.run(me));
            match thread {
                Ok(_) => queue.busy.push(None),
                Err(error) => tracing::warn!(%error, "no new thread for the disk"),
            }
        }
        drop(queue);
        self.pool.work.notify_one();
    }

    /// Runs `ask` on one of the threads. `None`: no answer in this time. Then it
    /// never begins, or it goes on and nobody hears its answer.
    pub fn ask<T: Send + 'static>(
        &self,
        bulk: bool,
        at_most: Duration,
        ask: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        let ticket = Ticket::new();
        let given_up = Arc::new(Mutex::new(false));
        let (theirs, stop) = (Arc::clone(&ticket), Arc::clone(&given_up));
        self.submit(
            bulk,
            Box::new(move || {
                if !*lock(&stop) {
                    theirs.answer(ask());
                }
            }),
        );
        let answer = ticket.wait(at_most);
        if answer.is_none() {
            *lock(&given_up) = true;
        }
        answer.or_else(|| ticket.take())
    }

    /// Every thread has been busy with one thing for longer than this.
    pub fn stuck(&self, longer_than: Duration) -> bool {
        let queue = lock(&self.pool.queue);
        queue.busy.len() == self.pool.most
            && queue
                .busy
                .iter()
                .all(|since| since.is_some_and(|since| since.elapsed() > longer_than))
    }

    /// The threads end when nothing waits any more. Nobody waits for them.
    pub fn close(&self) {
        lock(&self.pool.queue).closing = true;
        self.pool.work.notify_all();
    }
}

impl Pool {
    fn run(&self, me: usize) {
        let mut queue = lock(&self.queue);
        loop {
            if let Some((job, bulk)) = queue.next(self.most_bulk) {
                queue.busy[me] = Some(Instant::now());
                drop(queue);
                if catch_unwind(AssertUnwindSafe(job)).is_err() {
                    tracing::error!("a call of the disk panicked");
                }
                queue = lock(&self.queue);
                queue.busy[me] = None;
                queue.bulk_running -= usize::from(bulk);
                continue;
            }
            if queue.closing {
                return;
            }
            queue.idle += 1;
            queue = self
                .work
                .wait(queue)
                .unwrap_or_else(PoisonError::into_inner);
            queue.idle -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fails if a process that stood still takes the disk for a slow one.
    #[test]
    fn time_in_which_the_process_stood_still_does_not_count() {
        let (at_most, still) = (Duration::from_millis(400), Duration::from_millis(1_200));
        let (state, news, mut looks) = (Mutex::new(()), Condvar::new(), 0);
        let begin = Instant::now();
        let guard = wait_while(&news, lock(&state), at_most, |()| {
            looks += 1;
            if looks == 3 {
                // Nothing of this process runs meanwhile.
                std::thread::sleep(still);
            }
            true
        });
        drop(guard);
        let after = begin.elapsed().saturating_sub(still);
        assert!(after >= at_most / 2, "it gave up {after:?} after that");
    }

    #[test]
    fn an_answer_that_never_comes_is_waited_for_so_long() {
        let begin = Instant::now();
        let ticket = Ticket::<()>::new();
        assert!(ticket.wait(Duration::from_millis(80)).is_none());
        assert!(begin.elapsed() >= Duration::from_millis(80));
    }
}
