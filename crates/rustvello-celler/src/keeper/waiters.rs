//! Who waits for work or for the end of a run, and whom a frame wakes.
//!
//! A worker takes the number of [`Waiters::seen`], looks into its queues, finds
//! nothing, and waits with that number. As many wake as runs became ready: one run
//! must not bring forty workers to the door. A wake is only a hint. Who wakes looks
//! again, and a run that a woken one did not take is offered by [`Waiters::nudge`].

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::id::Id;
use crate::link::Wants;
use crate::rows::queue::lang;
use crate::rows::NameKind;
use crate::state::State;
use crate::tx::Ready;

/// App, queue, language ([`lang`]).
pub(crate) type Place = (Arc<str>, Arc<str>, u8);
/// App, run.
type Run = (Arc<str>, Id);
/// Gets the queue that has a run, or `None` when it wakes for another reason.
type Wake = oneshot::Sender<Option<Place>>;
type Woken = oneshot::Receiver<Option<Place>>;

/// The runs that ended share this many numbers. When two have the same one, somebody
/// looks once for nothing.
const ENDS: usize = 4_096;

#[derive(Default)]
struct Queue {
    /// By ticket: who came first wakes first.
    waiting: BTreeSet<u64>,
    /// Runs that met nobody, and the signal that brought the last of them: they are
    /// for those who looked before it and come here after it.
    left: usize,
    left_at: u64,
}

struct Waiter {
    places: Vec<Place>,
    runs: Vec<Run>,
    wake: Wake,
}

struct Inner {
    /// Goes up with every signal.
    at: u64,
    /// The first number that still counts.
    from: u64,
    tickets: u64,
    waiters: HashMap<u64, Waiter>,
    queues: HashMap<Place, Queue>,
    ends: HashMap<Run, BTreeSet<u64>>,
    /// The last signal with an end, by [`end_of`].
    ended_at: Vec<u64>,
}

pub(crate) struct Waiters(Mutex<Inner>);

impl Waiters {
    pub fn new() -> Self {
        // Clients compare this number: another keeper's, or one from before a
        // restart, must not look like one of ours.
        let begin = uuid::Uuid::new_v4().as_u64_pair().0 >> 2;
        Self(Mutex::new(Inner {
            at: begin,
            from: begin,
            tickets: 0,
            waiters: HashMap::new(),
            queues: HashMap::new(),
            ends: HashMap::new(),
            ended_at: vec![0; ENDS],
        }))
    }

    /// To be taken before the look that finds nothing.
    pub fn seen(&self) -> u64 {
        self.0.lock().at
    }

    /// Returns when there may be what the caller wants, or after `at_most`; at once
    /// when that came after `seen`, or when `seen` is from another keeper or from
    /// before the writer changed.
    pub async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration) {
        if at_most.is_zero() {
            return;
        }
        let entered = self.0.lock().enter(seen, wants);
        let Some((ticket, woken)) = entered else {
            return;
        };
        let mut waiting = Waiting {
            waiters: self,
            ticket,
            woken,
        };
        let _ = tokio::time::timeout(at_most, &mut waiting.woken).await;
    }

    /// A frame was accepted: wake one for every run that is ready, and all that wait
    /// for a run that ended.
    pub fn signal(&self, ready: Ready) {
        if ready.is_empty() {
            return;
        }
        let mut inner = self.0.lock();
        inner.at += 1;
        for lane in ready.lanes {
            inner.offer(&(lane.app, lane.queue, lane.lang), lane.runs);
        }
        for run in ready.ended {
            inner.end(&run);
        }
    }

    /// Every tick: wake somebody for the runs that are ready while others wait for
    /// them. The one that was woken for a run may be dead, or took another one.
    pub fn nudge(&self, state: &State) {
        let mut inner = self.0.lock();
        let waited: Vec<(Place, usize)> = inner
            .queues
            .iter()
            .filter(|(_, queue)| !queue.waiting.is_empty())
            .map(|(place, queue)| (place.clone(), queue.waiting.len()))
            .collect();
        for (place, waiting) in waited {
            let ready = ready_in(state, &place, waiting);
            inner.wake(&place, ready);
        }
    }

    /// The writer changed or the store stopped: everybody looks again.
    pub fn wake_all(&self) {
        let mut inner = self.0.lock();
        inner.at += 1;
        inner.from = inner.at;
        inner.queues.clear();
        inner.ends.clear();
        for (_, waiter) in inner.waiters.drain() {
            let _ = waiter.wake.send(None);
        }
    }

    /// How many wait for work in each queue. One that waits for several queues counts
    /// in all of them.
    pub fn waiting(&self) -> Vec<(Place, usize)> {
        let inner = self.0.lock();
        let queues = inner.queues.iter();
        queues
            .map(|(place, queue)| (place.clone(), queue.waiting.len()))
            .filter(|(_, waiting)| *waiting > 0)
            .collect()
    }
}

/// How many runs a worker could take there, counted up to `most`.
fn ready_in(state: &State, (app, queue, lang): &Place, most: usize) -> usize {
    let count = || {
        let app = state.app(state.app_no(app)?)?;
        let queue = app.sym(NameKind::Queue, queue)?;
        Some(app.index().queue.count_ready(queue, *lang, most))
    };
    count().unwrap_or(0)
}

fn end_of(run: &Id) -> usize {
    run.short() as usize % ENDS
}

fn places(wants: &Wants) -> Vec<Place> {
    let langs = wants
        .language
        .map_or(0..=1, |language| lang(language)..=lang(language));
    let mut places = Vec::new();
    for queue in &wants.queues {
        let queue: Arc<str> = Arc::from(queue.as_str());
        for lang in langs.clone() {
            places.push((Arc::clone(&wants.app), Arc::clone(&queue), lang));
        }
    }
    places
}

impl Inner {
    /// `None`: there may be something already.
    fn enter(&mut self, seen: u64, wants: &Wants) -> Option<(u64, Woken)> {
        if seen < self.from || seen > self.at {
            return None;
        }
        let runs: Vec<Run> = wants
            .runs
            .iter()
            .map(|run| (Arc::clone(&wants.app), Id::from(run)))
            .collect();
        if runs
            .iter()
            .any(|(_, run)| self.ended_at[end_of(run)] > seen)
        {
            return None;
        }
        let places = places(wants);
        for place in &places {
            if let Some(queue) = self.queues.get_mut(place) {
                if queue.left > 0 && queue.left_at > seen {
                    queue.left -= 1;
                    return None;
                }
            }
        }
        self.tickets += 1;
        let ticket = self.tickets;
        for place in &places {
            let queue = self.queues.entry(place.clone()).or_default();
            queue.waiting.insert(ticket);
        }
        for run in &runs {
            self.ends.entry(run.clone()).or_default().insert(ticket);
        }
        let (wake, woken) = oneshot::channel();
        let waiter = Waiter { places, runs, wake };
        self.waiters.insert(ticket, waiter);
        Some((ticket, woken))
    }

    /// Out of all lists. `None`: it was woken before.
    fn take(&mut self, ticket: u64) -> Option<Waiter> {
        let waiter = self.waiters.remove(&ticket)?;
        for place in &waiter.places {
            if let Some(queue) = self.queues.get_mut(place) {
                queue.waiting.remove(&ticket);
                if queue.waiting.is_empty() && queue.left == 0 {
                    self.queues.remove(place);
                }
            }
        }
        for run in &waiter.runs {
            if let Some(waiting) = self.ends.get_mut(run) {
                waiting.remove(&ticket);
                if waiting.is_empty() {
                    self.ends.remove(run);
                }
            }
        }
        Some(waiter)
    }

    /// Wake one for each of these runs; how many runs found nobody.
    fn wake(&mut self, place: &Place, mut runs: usize) -> usize {
        while runs > 0 {
            let queue = self.queues.get(place);
            let first = queue.and_then(|queue| queue.waiting.first().copied());
            let Some(waiter) = first.and_then(|ticket| self.take(ticket)) else {
                break;
            };
            if waiter.wake.send(Some(place.clone())).is_ok() {
                runs -= 1;
            }
        }
        runs
    }

    /// The same, and what found nobody waits for those who are on their way here.
    fn offer(&mut self, place: &Place, runs: usize) {
        let left = self.wake(place, runs);
        if left > 0 {
            let at = self.at;
            let queue = self.queues.entry(place.clone()).or_default();
            queue.left = queue.left.saturating_add(left);
            queue.left_at = at;
        }
    }

    fn end(&mut self, run: &Run) {
        self.ended_at[end_of(&run.1)] = self.at;
        for ticket in self.ends.remove(run).unwrap_or_default() {
            if let Some(waiter) = self.take(ticket) {
                let _ = waiter.wake.send(None);
            }
        }
    }
}

/// One that waits, until it hears something or goes away.
struct Waiting<'a> {
    waiters: &'a Waiters,
    ticket: u64,
    woken: Woken,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut inner = self.waiters.0.lock();
        if inner.take(self.ticket).is_some() {
            return;
        }
        // Woken for a run, and gone before it heard of it: the next one gets it.
        if let Ok(Some(place)) = self.woken.try_recv() {
            inner.offer(&place, 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use rustvello_proto::identifiers::{InvocationId, TaskLanguage};
    use tokio::task::{yield_now, JoinHandle};
    use tokio::time::Instant;

    use super::*;
    use crate::id::Sym;
    use crate::tx::Lane;

    const LONG: Duration = Duration::from_secs(10);

    fn wants(queues: &[&str], runs: &[&str]) -> Wants {
        Wants {
            app: Arc::from("app"),
            language: Some(TaskLanguage::Rust),
            queues: queues.iter().map(|&queue| queue.to_owned()).collect(),
            runs: runs.iter().map(|&run| InvocationId::from(run)).collect(),
        }
    }

    /// Runs that became ready in a queue of an app.
    fn work(app: &str, queue: &str, runs: usize) -> Ready {
        let lane = Lane {
            no: (1, Sym(1)),
            app: Arc::from(app),
            queue: Arc::from(queue),
            lang: 0,
            runs,
        };
        Ready {
            lanes: vec![lane],
            ended: Vec::new(),
        }
    }

    fn end(run: &str) -> Ready {
        Ready {
            lanes: Vec::new(),
            ended: vec![(Arc::from("app"), Id::new(run))],
        }
    }

    /// Whether it wakes before its time is over.
    fn wait(waiters: &Arc<Waiters>, seen: u64, wants: Wants) -> JoinHandle<bool> {
        let waiters = Arc::clone(waiters);
        tokio::spawn(async move {
            let began = Instant::now();
            waiters.wait(seen, &wants, LONG).await;
            began.elapsed() < LONG
        })
    }

    async fn all(waits: Vec<JoinHandle<bool>>) -> Vec<bool> {
        let mut woken = Vec::new();
        for wait in waits {
            woken.push(wait.await.unwrap());
        }
        woken
    }

    #[tokio::test(start_paused = true)]
    async fn a_run_wakes_one_worker_and_an_end_wakes_all_that_wait_for_it() {
        let waiters = Arc::new(Waiters::new());
        let seen = waiters.seen();
        let queues: [&[&str]; 5] = [&["main"], &["other", "main"], &["other"], &["main"], &[]];
        let mut waits: Vec<_> = queues
            .iter()
            .map(|queues| wait(&waiters, seen, wants(queues, &["run-1"])))
            .collect();
        waits.push(wait(&waiters, seen, wants(&["main"], &["run-2"])));
        yield_now().await;
        waiters.signal(work("app", "main", 2));
        waiters.signal(work("another", "main", 9));
        yield_now().await;
        let done: Vec<bool> = waits.iter().map(JoinHandle::is_finished).collect();
        assert_eq!(done, [true, true, false, false, false, false]);
        assert_eq!(waiters.waiting().len(), 2, "two queues still have somebody");
        waiters.signal(end("run-1"));
        assert_eq!(all(waits).await, [true, true, true, true, true, false]);
        assert!(waiters.waiting().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn what_came_between_the_look_and_the_wait_is_not_missed() {
        let waiters = Arc::new(Waiters::new());
        let seen = waiters.seen();
        waiters.signal(work("app", "main", 2));
        waiters.signal(end("run-1"));
        let waits = (0..4).map(|_| wait(&waiters, seen, wants(&["main"], &[])));
        let woken = all(waits.collect()).await;
        assert_eq!(woken, [true, true, false, false], "one for each run");
        assert!(wait(&waiters, seen, wants(&[], &["run-1"])).await.unwrap());
        // Who looked after it has seen it.
        let seen = waiters.seen();
        waiters.signal(work("app", "other", 1));
        for wants in [wants(&["main"], &[]), wants(&[], &["run-1"])] {
            assert!(!wait(&waiters, seen, wants).await.unwrap());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn one_that_goes_away_with_its_wake_passes_it_on() {
        let waiters = Arc::new(Waiters::new());
        let seen = waiters.seen();
        let gone = wait(&waiters, seen, wants(&["main"], &[]));
        let next = wait(&waiters, seen, wants(&["main"], &[]));
        yield_now().await;
        waiters.signal(work("app", "main", 1));
        gone.abort();
        assert!(gone.await.is_err());
        assert!(next.await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn a_number_from_elsewhere_or_from_before_a_change_does_not_wait() {
        let waiters = Arc::new(Waiters::new());
        let seen = waiters.seen();
        let waits = wait(&waiters, seen, wants(&["main"], &["run-1"]));
        yield_now().await;
        waiters.wake_all();
        assert!(waits.await.unwrap());
        for old in [seen, Waiters::new().seen(), 0, u64::MAX] {
            assert!(wait(&waiters, old, wants(&["main"], &[])).await.unwrap());
        }
        let now = waiters.seen();
        assert!(!wait(&waiters, now, wants(&["main"], &[])).await.unwrap());
    }
}
