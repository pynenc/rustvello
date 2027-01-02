//! Where answers wait until the frame they could have seen is accepted (rule 11).

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rustvello_celler_log::refuge::Refuge;
use rustvello_celler_log::LogError;
use rustvello_core::error::{InfraErrorKind, RustvelloError};

use super::flow::Stage;
use super::waiters::Waiters;
use crate::call::{Job, Kind};
use crate::tx::Ready;

pub(crate) const CHANGED: &str = "the store has changed its writer: ask again";
/// The answer to a submit waits at most so long for a second copy, microseconds.
/// Then its caller asks again: until then the call holds a place that others need.
const HELD: u64 = 5_000_000;
const ONE_COPY: &str =
    "ONE COPY: this work is on one keeper only; the answer waits until a second \
                        one has it: ask again";

/// A call with its answer, and when it was decided.
struct Decided {
    job: Box<dyn Job>,
    at: u64,
}

/// What waits for one frame.
#[derive(Default)]
struct Behind {
    answers: Vec<Decided>,
    ready: Ready,
}

#[derive(Default)]
struct Inner {
    /// Goes up when the memory is thrown away or the role changes: what an older
    /// one decided does not count any more.
    generation: u64,
    accepted: u64,
    /// By the position of the frame.
    waiting: BTreeMap<u64, Behind>,
    /// Answers of calls that were refused before they saw anything.
    refused: Vec<Decided>,
    /// Accepted answers to submits, while there is only one copy (rule 4), and since
    /// when they wait for that.
    submits: VecDeque<(u64, Decided)>,
    hold: bool,
    hold_submits: bool,
    stopped: Option<String>,
    /// See [`Gate::unheard`].
    unheard: Vec<Box<dyn Job>>,
}

pub(crate) struct Gate {
    inner: Mutex<Inner>,
    waiters: Waiters,
    /// Answers may leave before this time of the steady clock, microseconds.
    until: AtomicU64,
    /// Calls that got their answer.
    answered: AtomicU64,
    /// How long they waited here.
    pub accept: Stage,
    /// Where the log of this keeper goes on while its disk is away.
    refuge: Option<Arc<Refuge>>,
    /// See [`Gate::others_on_memory`].
    others: AtomicBool,
    now: Box<dyn Fn() -> u64 + Send + Sync>,
}

impl Gate {
    pub fn new(now: Box<dyn Fn() -> u64 + Send + Sync>) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            waiters: Waiters::new(),
            until: AtomicU64::new(u64::MAX),
            answered: AtomicU64::new(0),
            accept: Stage::default(),
            refuge: None,
            others: AtomicBool::new(false),
            now,
        }
    }

    /// For a folder whose disk has this refuge.
    pub fn with_refuge(self, refuge: Option<Arc<Refuge>>) -> Self {
        Self { refuge, ..self }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Those who wait for work or for the end of a run.
    pub fn waiters(&self) -> &Waiters {
        &self.waiters
    }

    /// These answers may show something of the frame at `position`, and of none after
    /// it; `ready` is what this frame makes ready. Both were decided in this
    /// `generation`.
    pub fn add(
        &self,
        generation: u64,
        position: u64,
        jobs: impl IntoIterator<Item = Box<dyn Job>>,
        ready: Ready,
    ) {
        let mut inner = self.lock();
        if let Some(why) = inner.stopped.clone() {
            drop(inner);
            fail(jobs, &why);
            return;
        }
        if inner.generation != generation {
            drop(inner);
            return fail(jobs, CHANGED);
        }
        let at = (self.now)();
        let behind = inner.waiting.entry(position).or_default();
        let decided = jobs.into_iter().map(|job| Decided { job, at });
        behind.answers.extend(decided);
        behind.ready.append(ready);
        self.release(inner);
    }

    /// This call was refused before it saw the state: its answer waits for no
    /// frame, only until this keeper is sure that it is the writer.
    pub fn refuse(&self, generation: u64, job: Box<dyn Job>) {
        let mut inner = self.lock();
        if inner.stopped.is_some() || inner.generation != generation {
            drop(inner);
            return fail([job], CHANGED);
        }
        let at = (self.now)();
        inner.refused.push(Decided { job, at });
        self.release(inner);
    }

    pub fn accepted(&self, position: u64) {
        let mut inner = self.lock();
        inner.accepted = inner.accepted.max(position);
        self.release(inner);
    }

    pub fn accepted_up_to(&self) -> u64 {
        self.lock().accepted
    }

    /// Time went on, or something changed: let go what may leave.
    pub fn look(&self) {
        self.release(self.lock());
    }

    pub fn hold(&self, hold: bool) {
        let mut inner = self.lock();
        inner.hold = hold;
        self.release(inner);
    }

    pub fn hold_submits(&self, hold: bool) {
        let mut inner = self.lock();
        inner.hold_submits = hold;
        self.release(inner);
    }

    /// Lets nothing go by itself: [`Self::look`] does.
    pub fn answers_until(&self, until: u64) {
        self.until.store(until, Ordering::Release);
    }

    pub fn waiting(&self) -> usize {
        let inner = self.lock();
        let behind = inner.waiting.values().map(|behind| behind.answers.len());
        behind.sum::<usize>() + inner.refused.len() + inner.submits.len()
    }

    /// Calls that got their answer; those that have to ask again do not count.
    pub fn answered(&self) -> u64 {
        self.answered.load(Ordering::Relaxed)
    }

    /// Whether one of the other places that confirm every frame stands on memory. Told
    /// before [`Self::accepted`] of a frame that such a place has confirmed.
    pub fn others_on_memory(&self, some: bool) {
        self.others.store(some, Ordering::Release);
    }

    /// What the answers that leave now stand on. The rule: on memory, if any place whose
    /// confirmation a frame needs has the end of its log in memory only, this keeper or
    /// another one, and also when the frame is on the disks of all the others. Else on
    /// disk, and that is never wrong: a place that stands on its disk has everything
    /// there that it ever confirmed, also what it had in memory at first.
    fn is_on_memory(&self) -> bool {
        let here = self.refuge.as_ref();
        here.is_some_and(|refuge| refuge.stands() != 0) || self.others.load(Ordering::Acquire)
    }

    /// Calls for the state thread, because nobody heard an answer.
    pub fn unheard(&self) -> Vec<Box<dyn Job>> {
        std::mem::take(&mut self.lock().unheard)
    }

    fn release(&self, mut inner: MutexGuard<'_, Inner>) {
        let mut leave = Vec::new();
        let mut late = Vec::new();
        let mut ready = Ready::default();
        // The lock is held, so the frames that are accepted now count in it. And before the
        // look at the time: who gives up the role says so first, and then forgets the others.
        let on_memory = self.is_on_memory();
        // A process that was frozen looks at the clock before it answers.
        let now = (self.now)();
        if !inner.hold && now < self.until.load(Ordering::Acquire) {
            leave.append(&mut inner.refused);
            let accepted = inner.accepted;
            while let Some(first) = inner.waiting.first_entry() {
                if *first.key() > accepted {
                    break;
                }
                let behind = first.remove();
                ready.append(behind.ready);
                for decided in behind.answers {
                    if decided.job.kind() == Kind::Submit {
                        inner.submits.push_back((now, decided));
                    } else {
                        leave.push(decided);
                    }
                }
            }
            if !inner.hold_submits {
                leave.extend(inner.submits.drain(..).map(|(_, decided)| decided));
            }
        }
        while let Some((_, decided)) = inner
            .submits
            .pop_front_if(|(since, _)| now.saturating_sub(*since) >= HELD)
        {
            late.push(decided.job);
        }
        drop(inner);
        fail(late, ONE_COPY);
        self.waiters.signal(ready);
        if leave.is_empty() {
            return;
        }
        self.answered
            .fetch_add(leave.len() as u64, Ordering::Relaxed);
        let mut unheard = Vec::new();
        for Decided { mut job, at } in leave {
            self.accept.took(now.saturating_sub(at));
            if on_memory && job.kind() == Kind::Submit {
                job.on_memory();
            }
            unheard.extend(job.finish());
        }
        if !unheard.is_empty() {
            self.lock().unheard.append(&mut unheard);
        }
    }

    /// Everything that waits gets an error. With `last`, everything later too.
    pub fn fail_all(&self, why: &str, last: bool) {
        let mut inner = self.lock();
        let mut all = std::mem::take(&mut inner.refused);
        all.extend(inner.submits.drain(..).map(|(_, decided)| decided));
        let waiting = std::mem::take(&mut inner.waiting);
        all.extend(waiting.into_values().flat_map(|behind| behind.answers));
        // They were about a memory that is gone, or whose thread has ended.
        inner.unheard.clear();
        if last {
            inner.stopped.get_or_insert_with(|| why.to_owned());
        }
        drop(inner);
        fail(all.into_iter().map(|decided| decided.job), why);
        // Whoever waits for work looks again and meets the error.
        self.waiters.wake_all();
    }

    /// From now on only answers of a new generation leave: its number. What waits
    /// gets the error "ask again".
    pub fn next_generation(&self, accepted: u64) -> u64 {
        let generation = {
            let mut inner = self.lock();
            inner.generation += 1;
            inner.accepted = accepted;
            inner.generation
        };
        self.fail_all(CHANGED, false);
        generation
    }

    pub fn stopped(&self) -> Option<String> {
        self.lock().stopped.clone()
    }
}

/// Marks an error of a call that may be asked again, with the same request id:
/// its frame was lost, or it never ran. Other connection errors are answers.
#[derive(Debug, thiserror::Error)]
#[error("ask again")]
struct AskAgain;

pub(crate) fn ask_again(why: impl Into<String>) -> RustvelloError {
    RustvelloError::Infrastructure {
        kind: InfraErrorKind::Connection,
        message: why.into(),
        source: Some(Box::new(AskAgain)),
    }
}

pub(crate) fn is_ask_again(error: &RustvelloError) -> bool {
    matches!(
        error,
        RustvelloError::Infrastructure { source: Some(source), .. } if source.is::<AskAgain>()
    )
}

/// A disk that does not give back what it has. The call changed nothing: another
/// keeper may have what it needs, or this disk a moment later.
pub(crate) fn is_bad_read(error: &RustvelloError) -> bool {
    matches!(
        error,
        RustvelloError::Infrastructure { source: Some(source), .. }
            if matches!(source.downcast_ref::<LogError>(), Some(LogError::Disk { .. }))
    )
}

pub(crate) fn fail(jobs: impl IntoIterator<Item = Box<dyn Job>>, why: &str) {
    for mut job in jobs {
        job.fail(ask_again(why));
        job.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tx::Tx;

    /// The names of the answers that left, and whether each said "ask again".
    type Left = Arc<Mutex<Vec<(&'static str, bool)>>>;

    struct Named {
        name: &'static str,
        kind: Kind,
        again: bool,
        left: Left,
        on_memory: Arc<Mutex<Vec<&'static str>>>,
        /// Nobody hears its answer: this is done then.
        unheard: Option<Box<dyn Job>>,
    }

    impl Job for Named {
        fn name(&self) -> &'static str {
            self.name
        }
        fn kind(&self) -> Kind {
            self.kind
        }
        fn app(&self) -> Option<&str> {
            None
        }
        fn decide(&mut self, _: &mut Tx<'_>) -> bool {
            true
        }
        fn fail(&mut self, error: RustvelloError) {
            self.again = is_ask_again(&error);
        }
        fn on_memory(&mut self) {
            self.on_memory.lock().unwrap().push(self.name);
        }
        fn finish(self: Box<Self>) -> Option<Box<dyn Job>> {
            self.left.lock().unwrap().push((self.name, self.again));
            self.unheard
        }
    }

    /// A gate with a clock of its own.
    struct Bench {
        gate: Gate,
        clock: Arc<AtomicU64>,
        generation: u64,
        left: Left,
        /// The answers that said that they stand on memory.
        on_memory: Arc<Mutex<Vec<&'static str>>>,
    }

    impl Bench {
        fn new() -> Self {
            let clock = Arc::new(AtomicU64::new(100));
            let now = Arc::clone(&clock);
            let gate = Gate::new(Box::new(move || now.load(Ordering::SeqCst)));
            Self {
                generation: gate.next_generation(0),
                gate,
                clock,
                left: Left::default(),
                on_memory: Arc::default(),
            }
        }

        fn job(&self, name: &'static str, kind: Kind) -> Box<Named> {
            Box::new(Named {
                name,
                kind,
                again: false,
                left: Arc::clone(&self.left),
                on_memory: Arc::clone(&self.on_memory),
                unheard: None,
            })
        }

        fn add(&self, position: u64, job: Box<dyn Job>) {
            self.gate
                .add(self.generation, position, [job], Ready::default());
        }

        /// Since the last time this was asked.
        fn left(&self) -> Vec<(&'static str, bool)> {
            std::mem::take(&mut *self.left.lock().unwrap())
        }
    }

    #[test]
    fn an_answer_leaves_with_its_frame_and_only_while_this_keeper_may_answer() {
        let bench = Bench::new();
        bench.add(2, bench.job("second", Kind::Write));
        bench.add(1, bench.job("first", Kind::Write));
        assert_eq!(bench.left(), []);
        bench.add(0, bench.job("saw nothing new", Kind::Read));
        assert_eq!(bench.left(), [("saw nothing new", false)]);
        bench.gate.accepted(2);
        assert_eq!(bench.left(), [("first", false), ("second", false)]);

        // Neither one that waits for no frame nor one that was refused.
        for hold in [true, false] {
            if hold {
                bench.gate.hold(true);
            } else {
                bench.gate.answers_until(100);
            }
            bench.add(0, bench.job("read", Kind::Read));
            let refused = bench.job("refused", Kind::Submit);
            bench.gate.refuse(bench.generation, refused);
            assert_eq!(bench.left(), [], "hold: {hold}");
            assert_eq!(bench.gate.waiting(), 2);
            bench.gate.answers_until(101);
            bench.gate.hold(false);
            assert_eq!(bench.left(), [("refused", false), ("read", false)]);
        }
        assert_eq!((bench.gate.waiting(), bench.gate.answered()), (0, 7));
    }

    #[test]
    fn a_submit_with_one_copy_is_told_to_ask_again_after_a_while() {
        let bench = Bench::new();
        bench.gate.hold_submits(true);
        bench.gate.accepted(1);
        bench.add(1, bench.job("write", Kind::Write));
        bench.add(1, bench.job("submit", Kind::Submit));
        assert_eq!(bench.left(), [("write", false)]);
        bench.clock.fetch_add(HELD - 1, Ordering::SeqCst);
        bench.add(1, bench.job("later", Kind::Submit));
        assert_eq!(bench.left(), []);
        bench.clock.fetch_add(1, Ordering::SeqCst);
        bench.gate.look();
        assert_eq!(bench.left(), [("submit", true)], "its place is free again");
        bench.gate.hold_submits(false);
        assert_eq!(bench.left(), [("later", false)]);
    }

    /// Fails if the answer to a submit says "disk" while a place has it in memory only, or
    /// "memory" for ever after.
    #[test]
    fn a_submit_says_memory_as_long_as_a_place_stands_on_it() {
        let bench = Bench::new();
        let said = || std::mem::take(&mut *bench.on_memory.lock().unwrap());
        bench.add(1, bench.job("read", Kind::Read));
        bench.add(1, bench.job("first", Kind::Submit));
        bench.gate.others_on_memory(true);
        bench.gate.accepted(1);
        assert_eq!(said(), ["first"]);
        // One that waited for a second copy until the disk was back.
        bench.gate.hold_submits(true);
        bench.add(1, bench.job("held", Kind::Submit));
        bench.gate.others_on_memory(false);
        bench.gate.hold_submits(false);
        assert_eq!(bench.left().len(), 3);
        assert!(said().is_empty());
    }

    #[test]
    fn what_nobody_heard_comes_back_unless_it_is_about_a_lost_memory() {
        let mut bench = Bench::new();
        let unheard = |bench: &Bench| {
            let mut job = bench.job("delivery", Kind::Write);
            job.unheard = Some(bench.job("give back", Kind::Write));
            job
        };
        bench.add(1, unheard(&bench));
        assert_eq!(bench.gate.unheard().len(), 0, "it has not left");
        bench.gate.accepted(1);
        let back = bench.gate.unheard();
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].name(), "give back");

        bench.add(1, unheard(&bench));
        let old = bench.generation;
        bench.generation = bench.gate.next_generation(1);
        assert_eq!(bench.gate.unheard().len(), 0);
        bench.left();
        let late = bench.job("of the old memory", Kind::Write);
        bench
            .gate
            .add(old, 1, [late as Box<dyn Job>], Ready::default());
        assert_eq!(bench.left(), [("of the old memory", true)]);
    }
}
