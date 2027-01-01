//! What a keeper process writes into the diary of the store ([`crate::calls::story`]).
//!
//! A [`Diary`] watches the status of its keeper and turns changes into spans, events
//! and samples. They wait here, a bounded number of them, until a writer takes them,
//! so what happened while nobody could write is told later, with its true time.
//! Every event also goes to the exporter of the process, once.
//!
//! Nothing of this is on the way of a call: noting is a push under a short lock.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use rustvello_core::gauges::{footing_level, risk_level, StoreGauges};
use rustvello_core::observability::{EventEmitter, StoreEvent, StoreSource};
use rustvello_core::store_story::{
    Footing, KeeperPage, KeeperSample, Risk, StateLine, StoryEvent, StoryKind, StoryRole,
};
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::clock::{Clocks, Moment};
use super::folder_store::blocking;
use super::gate::ask_again;
use super::status::{KeeperRole, KeeperStatus, Line};
use crate::calls::story::{one_for_both, Card, NoteStory, Told, BATCH};
use crate::id::time;
use crate::link::Link;
use crate::net::server::{Served, Turn};
use crate::net::{Client, ClientSettings, Secret};

/// How often the status is looked at.
const LOOK: Duration = Duration::from_secs(1);
/// The time that one sample stands for, microseconds.
const TICK: u64 = 10_000_000;
/// .. and in a store that nobody uses.
const QUIET: u64 = 300_000_000;
/// New state lines do not wait for that. But a line that comes and goes makes no more
/// than one sample in this time.
const NEWS: u64 = 3_000_000;
/// After somebody said what the keeper is, its status is not asked for so long:
/// it may still say what was before.
const HELD: u64 = 2_000_000;
/// Entries that wait here at most.
const MOST: usize = 4_096;
/// A writer that does not answer within this gets the entries again.
const PATIENCE: Duration = Duration::from_secs(30);
/// The pause before the next try, the first one and the longest.
const RETRY: Duration = Duration::from_millis(200);
const LONGEST_RETRY: Duration = Duration::from_secs(10);
/// How long the end of a keeper waits for its last entries.
const LAST_WORDS: Duration = Duration::from_millis(500);

/// All of them, to count each. `Other` is the last one.
const KINDS: [StoryKind; 20] = [
    StoryKind::KeeperStarted,
    StoryKind::KeeperStopped,
    StoryKind::KeeperListed,
    StoryKind::KeeperUnlisted,
    StoryKind::WriterChanged,
    StoryKind::OnMemory,
    StoryKind::DiskBack,
    StoryKind::Reconciled,
    StoryKind::MemoryLost,
    StoryKind::RefereeAway,
    StoryKind::RefereeBack,
    StoryKind::OneCopy,
    StoryKind::CopiesBack,
    StoryKind::SubmitsSlowed,
    StoryKind::SubmitsNormal,
    StoryKind::StoreFull,
    StoryKind::SnapshotMade,
    StoryKind::Damage,
    StoryKind::Care,
    StoryKind::Other,
];

type Facts = Vec<(String, String)>;

fn fact(name: &str, value: impl ToString) -> (String, String) {
    (name.to_owned(), value.to_string())
}

pub(crate) struct Diary {
    clocks: Clocks,
    out: Option<Arc<dyn EventEmitter>>,
    book: Mutex<Book>,
    /// There is something to send.
    news: Notify,
    /// Something was sent.
    sent: Notify,
}

/// The diary in numbers, for `/metrics`.
#[derive(Debug, Default)]
pub(super) struct Numbers {
    /// See [`footing_level`].
    pub footing: Option<u8>,
    pub risk: u8,
    pub refuge_bytes: u64,
    /// Microseconds, in the last ten seconds.
    pub worst_flush: Option<u64>,
    pub events: Vec<(&'static str, u64)>,
}

impl Diary {
    /// Before the keeper loads its folder: a start can take a while, and it is in
    /// the diary too. `name`: the address of the keeper.
    pub(crate) fn new(
        name: &str,
        folder: &Path,
        clocks: Clocks,
        out: Option<Arc<dyn EventEmitter>>,
    ) -> Arc<Self> {
        let now = clocks();
        let host = hostname::get().unwrap_or_default();
        let card = Card {
            name: name.to_owned(),
            host: host.to_string_lossy().into_owned(),
            pid: std::process::id(),
            folder: folder.display().to_string(),
            life: now.wall,
        };
        let diary = Arc::new(Self {
            clocks,
            out,
            book: Mutex::new(Book::new(card, now)),
            news: Notify::new(),
            sent: Notify::new(),
        });
        let version = fact("version", env!("CARGO_PKG_VERSION"));
        let text = "The keeper started.".to_owned();
        diary.event(StoryKind::KeeperStarted, Risk::None, text, vec![version]);
        diary
    }

    /// Watch this keeper, and send what is noted, until `gone`.
    pub(crate) fn start(
        self: &Arc<Self>,
        served: &Arc<dyn Served>,
        secret: Secret,
        runtime: &Handle,
        gone: &CancellationToken,
    ) {
        // Not to hold it: the folder is free when the last user of the keeper goes.
        let served = Arc::downgrade(served);
        let watch = Arc::clone(self).watch(Weak::clone(&served), gone.clone());
        runtime.spawn(watch);
        runtime.spawn(Arc::clone(self).send(served, secret, gone.clone()));
    }

    /// Something happened to this keeper.
    pub(crate) fn event(&self, kind: StoryKind, risk: Risk, text: String, facts: Facts) {
        self.with(|book, now| {
            let own = Some(book.card.name.clone());
            book.note(now, kind, own, risk, text, facts);
        });
    }

    /// What this keeper is from now on. It is also seen in its status, a second
    /// later; that a disk catches up is told best here.
    pub(crate) fn now(&self, role: StoryRole, footing: Footing, epoch: u64) {
        self.with(|book, now| {
            book.stand(now, role, footing, epoch);
            book.held_until = now.steady + HELD;
        });
    }

    pub(crate) fn sample(&self, sample: KeeperSample) {
        self.with(|book, _| book.push(Told::Sample(sample)));
    }

    /// The keeper is about to stop: say so, while there may still be a writer.
    pub(crate) async fn close(&self) {
        let ((role, footing, epoch), others) = {
            let book = self.book.lock();
            (book.span, book.others)
        };
        if role != StoryRole::Stopped {
            let (risk, text) = last_words(footing, others);
            self.event(StoryKind::KeeperStopped, risk, text.to_owned(), Vec::new());
        }
        self.now(StoryRole::Stopped, Footing::Nothing, epoch);
        self.book.lock().closed = true;
        let all_sent = async {
            loop {
                let sent = self.sent.notified();
                if self.book.lock().entries.is_empty() {
                    return;
                }
                sent.await;
            }
        };
        let _ = tokio::time::timeout(LAST_WORDS, all_sent).await;
    }

    pub(super) fn numbers(&self) -> Numbers {
        let book = self.book.lock();
        let names = KINDS.iter().map(|kind| {
            let name = kind.event_name();
            name.rsplit('.').next().unwrap_or(name)
        });
        Numbers {
            footing: footing_level(book.span.1),
            risk: risk_level(book.risk()),
            refuge_bytes: book.refuge_bytes(),
            worst_flush: book.last_worst,
            events: names.zip(book.counts).collect(),
        }
    }

    /// Work on the book, then hand on what came of it, without the lock.
    fn with<T>(&self, work: impl FnOnce(&mut Book, Moment) -> T) -> T {
        let now = (self.clocks)();
        let (done, out, news) = {
            let mut book = self.book.lock();
            let written = book.written;
            let done = work(&mut book, now);
            let out = std::mem::take(&mut book.out);
            (done, out, book.written > written)
        };
        if let Some(emitter) = &self.out {
            for one in &out {
                match one {
                    Out::Event(event) => emitter.on_store_event(event),
                    Out::Gauges(gauges) => emitter.on_store_gauges(gauges),
                }
            }
        }
        if news {
            self.news.notify_one();
        }
        done
    }

    fn look(&self, page: &KeeperStatus, worst_flush: u64) {
        if let Some(sample) = self.with(|book, now| book.look(now, page, worst_flush)) {
            self.sample(sample);
        }
    }

    async fn watch(self: Arc<Self>, served: Weak<dyn Served>, gone: CancellationToken) {
        let mut every = tokio::time::interval(LOOK);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = every.tick() => {}
                () = gone.cancelled() => return,
            }
            let Some(served) = served.upgrade() else {
                return;
            };
            let seen = blocking(move || {
                let worst = served
                    .place()
                    .map_or(0, |place| place.shared.take_worst_flush());
                (served.status(), worst)
            });
            if let Ok((page, worst)) = seen.await {
                self.look(&page, worst);
            }
        }
    }

    async fn send(
        self: Arc<Self>,
        served: Weak<dyn Served>,
        secret: Secret,
        gone: CancellationToken,
    ) {
        let mut way = Way {
            served,
            secret,
            client: None,
        };
        let mut pause = RETRY;
        loop {
            let batch = self.book.lock().batch((self.clocks)());
            let Some((call, last)) = batch else {
                tokio::select! {
                    () = self.news.notified() => continue,
                    () = gone.cancelled() => return,
                }
            };
            let given = tokio::select! {
                given = tokio::time::timeout(PATIENCE, way.give(call)) => given,
                () = gone.cancelled() => return,
            };
            match given {
                Ok(Ok(())) => pause = RETRY,
                // It may go well later, or with another writer.
                Err(_)
                | Ok(Err(RustvelloError::Infrastructure {
                    kind: InfraErrorKind::Connection | InfraErrorKind::Timeout,
                    ..
                })) => {
                    way.client = None;
                    tokio::select! {
                        () = tokio::time::sleep(pause) => {}
                        () = gone.cancelled() => return,
                    }
                    pause = (pause * 2).min(LONGEST_RETRY);
                    continue;
                }
                // The same entries would fail again, and hold up all others.
                Ok(Err(error)) => {
                    tracing::warn!(%error, "the store does not take a part of its diary");
                }
            }
            self.book.lock().done(last);
            self.sent.notify_waiters();
        }
    }
}

/// To the writer: this keeper, or another one over the network.
struct Way {
    served: Weak<dyn Served>,
    secret: Secret,
    client: Option<(String, Arc<Client>)>,
}

impl Way {
    async fn give(&mut self, call: NoteStory) -> RustvelloResult<()> {
        let turn = self.served.upgrade().map(|served| served.turn(false));
        let link = match turn {
            Some(Turn::Here { door, .. }) => Link::here(door, ""),
            Some(Turn::Other(Some(writer))) => Link::there(self.client(writer).await?, ""),
            _ => return Err(ask_again("nobody writes at the moment")),
        };
        link.store_call(call).await
    }

    async fn client(&mut self, writer: String) -> RustvelloResult<Arc<Client>> {
        if let Some((address, client)) = &self.client {
            if *address == writer {
                return Ok(Arc::clone(client));
            }
        }
        let settings = ClientSettings {
            deadline_ms: 5_000,
            connections: 1,
            ..ClientSettings::default()
        };
        let client = Client::connect(vec![writer.clone()], self.secret.clone(), settings).await?;
        self.client = Some((writer, Arc::clone(&client)));
        Ok(client)
    }
}

/// For the exporter.
enum Out {
    Event(StoreEvent),
    Gauges(StoreGauges),
}

/// A state line that is shown now.
struct Shown {
    line: Line,
    /// Looks in a row that did not show it.
    missing: u8,
}

/// The time in which the newest changes are in memory only.
struct Refuge {
    since: i64,
    bytes: u64,
    most: u64,
    why: String,
    /// It gets smaller: the disk catches up.
    shrinks: bool,
    over: bool,
}

/// What the status said a look before.
#[derive(Default)]
struct Before {
    role: KeeperRole,
    writer: Option<String>,
    /// Id and address.
    places: Vec<(String, String)>,
    snapshot: Option<u64>,
}

/// Since the folder was opened.
#[derive(Clone, Copy, Default)]
struct Counts {
    flushes: u64,
    flush_micros: u64,
    calls: u64,
}

/// What is noted and not sent yet, and what has to be known to see changes. It has
/// no clock and no thread.
struct Book {
    card: Card,
    /// The id of the store, once it is known.
    store: String,
    entries: VecDeque<(u64, Told)>,
    /// The number of the last entry.
    written: u64,
    out: Vec<Out>,
    counts: [u64; KINDS.len()],
    /// Role, footing and epoch, and since when.
    span: (StoryRole, Footing, u64),
    span_from: i64,
    held_until: u64,
    closed: bool,
    before: Before,
    shown: Vec<Shown>,
    refuge: Option<Refuge>,
    /// Another place confirms every change too.
    others: bool,
    /// For samples: the counts at the last one, and the worst flush since.
    counted: Counts,
    worst: u64,
    last_worst: Option<u64>,
    next_tick: u64,
    /// Ticks of a quiet store that no entry stands for yet.
    waiting: Option<KeeperSample>,
    quiet: bool,
    next_quiet: u64,
    quiet_until: i64,
    /// What the lines of the last sample are about, and when new ones may be told.
    told_lines: Vec<(&'static str, String)>,
    next_news: u64,
}

impl Book {
    fn new(card: Card, now: Moment) -> Self {
        let mut book = Self {
            card,
            store: String::new(),
            entries: VecDeque::new(),
            written: 0,
            out: Vec::new(),
            counts: [0; KINDS.len()],
            span: (StoryRole::Starting, Footing::Nothing, 0),
            span_from: now.wall,
            held_until: 0,
            closed: false,
            before: Before::default(),
            shown: Vec::new(),
            refuge: None,
            others: false,
            counted: Counts::default(),
            worst: 0,
            last_worst: None,
            next_tick: 0,
            waiting: None,
            quiet: false,
            next_quiet: 0,
            quiet_until: now.wall,
            told_lines: Vec::new(),
            next_news: 0,
        };
        book.push(Told::Span {
            from: now.wall,
            role: StoryRole::Starting,
            footing: Footing::Nothing,
            epoch: 0,
        });
        book
    }

    // --- Entries ---

    fn push(&mut self, told: Told) {
        self.written += 1;
        self.entries.push_back((self.written, told));
        if self.entries.len() > MOST {
            self.shrink();
        }
    }

    /// Nobody takes the entries for a long time: one sample for each two, then the
    /// oldest go.
    fn shrink(&mut self) {
        let mut all: Vec<Option<(u64, Told)>> = self.entries.drain(..).map(Some).collect();
        let mut first: Option<usize> = None;
        for at in 0..all.len() {
            let Some((_, Told::Sample(after))) = &all[at] else {
                continue;
            };
            let Some(one) = first.take() else {
                first = Some(at);
                continue;
            };
            let Some((_, Told::Sample(before))) = &all[one] else {
                continue;
            };
            let both = one_for_both(before, after);
            all[one] = None;
            if let Some((_, told)) = &mut all[at] {
                *told = Told::Sample(both);
            }
        }
        self.entries.extend(all.into_iter().flatten());
        while self.entries.len() > MOST / 4 * 3 {
            self.entries.pop_front();
        }
    }

    /// The oldest entries, and the number of the last of them.
    fn batch(&self, now: Moment) -> Option<(NoteStory, u64)> {
        let part = self.entries.iter().take(BATCH);
        let last = part.clone().next_back()?.0;
        let call = NoteStory {
            by: Some(self.card.clone()),
            seen: now.wall,
            quiet_until: self.quiet_until.max(now.wall),
            told: part.map(|(_, told)| told.clone()).collect(),
        };
        Some((call, last))
    }

    fn done(&mut self, last: u64) {
        while self.entries.front().is_some_and(|(no, _)| *no <= last) {
            self.entries.pop_front();
        }
    }

    fn note(
        &mut self,
        now: Moment,
        kind: StoryKind,
        keeper: Option<String>,
        risk: Risk,
        text: String,
        facts: Facts,
    ) {
        let event = StoryEvent {
            at: time(now.wall),
            keeper,
            kind,
            risk,
            text,
            facts,
        };
        let no = KINDS.iter().position(|known| *known == kind);
        self.counts[no.unwrap_or(KINDS.len() - 1)] += 1;
        self.out.push(Out::Event(StoreEvent {
            source: self.source(),
            footing: self.span.1,
            event: event.clone(),
        }));
        let no = (self.written & u64::from(u32::MAX)) as u32;
        self.push(Told::Event { no, event });
    }

    fn source(&self) -> StoreSource {
        StoreSource {
            store: self.store.clone(),
            keeper: self.card.name.clone(),
            host: self.card.host.clone(),
            pid: self.card.pid,
        }
    }

    // --- Seeing changes ---

    /// The status a moment ago, and the longest flush since the last look. A sample
    /// when it is time for one.
    fn look(&mut self, now: Moment, page: &KeeperStatus, worst_flush: u64) -> Option<KeeperSample> {
        if self.closed {
            return None;
        }
        self.store.clone_from(&page.store_id);
        self.others = page.places.len() > 1;
        self.lines(now, page);
        if now.steady >= self.held_until {
            let (role, footing) = self.standing(page);
            self.stand(now, role, footing, page.epoch);
            if self.refuge.as_ref().is_some_and(|refuge| refuge.over) {
                self.refuge = None;
            }
        }
        let snapshot = page.store.snapshot.as_ref();
        let next = Before {
            role: page.role,
            writer: page.writer.clone(),
            places: page
                .places
                .iter()
                .map(|place| (place.id.clone(), place.address.clone()))
                .collect(),
            snapshot: snapshot.map(|snapshot| snapshot.end),
        };
        let before = std::mem::replace(&mut self.before, next);
        self.list(now, page, &before);
        // One from before this process is no news.
        let made = snapshot.filter(|snapshot| snapshot.made >= self.card.life);
        if let Some(made) = made.filter(|made| before.snapshot != Some(made.end)) {
            let own = Some(self.card.name.clone());
            let text = "A snapshot of the whole state was written.".to_owned();
            let facts = vec![fact("position", made.end)];
            self.note(now, StoryKind::SnapshotMade, own, Risk::None, text, facts);
        }
        self.worst = self.worst.max(worst_flush);
        let counts = Counts {
            flushes: page.store.flushes,
            flush_micros: page.store.flush_micros,
            calls: page.store.calls_answered,
        };
        self.measure(now, page, counts)
    }

    /// Lines that came or went. One has to be missing twice: some come and go.
    fn lines(&mut self, now: Moment, page: &KeeperStatus) {
        for line in page.lines.iter().filter(|line| **line != Line::Ok) {
            if let Line::InMemory { bytes, why } = line {
                let refuge = self.refuge.get_or_insert_with(|| Refuge {
                    since: now.wall,
                    bytes: 0,
                    most: 0,
                    why: String::new(),
                    shrinks: false,
                    over: false,
                });
                refuge.shrinks |= *bytes < refuge.bytes;
                refuge.bytes = *bytes;
                refuge.most = refuge.most.max(*bytes);
                refuge.why.clone_from(why);
                refuge.over = false;
            }
            let known = self
                .shown
                .iter_mut()
                .find(|shown| shown.line.kind() == line.kind());
            if let Some(shown) = known {
                shown.line = line.clone();
                shown.missing = 0;
                continue;
            }
            self.shown.push(Shown {
                line: line.clone(),
                missing: 0,
            });
            self.begins(now, line);
        }
        let mut over = Vec::new();
        self.shown.retain_mut(|shown| {
            let kind = shown.line.kind();
            if page.lines.iter().any(|line| line.kind() == kind) {
                return true;
            }
            shown.missing += 1;
            if shown.missing < 2 {
                return true;
            }
            over.push(shown.line.clone());
            false
        });
        for line in &over {
            self.ends(now, line);
        }
    }

    fn begins(&mut self, now: Moment, line: &Line) {
        let mut keeper = Some(self.card.name.clone());
        let mut facts = Vec::new();
        let (kind, text) = match line {
            // Told when the footing changes, and by the first entry of a keeper.
            Line::Ok | Line::InMemory { .. } | Line::Starting => return,
            Line::OneCopy => {
                keeper = None;
                let text = "Only one place has the data: answers to submits wait.";
                (StoryKind::OneCopy, text.to_owned())
            }
            Line::WaitingFor { places } => {
                let text = format!("Waits for {}.", places.join(", "));
                (StoryKind::Other, text)
            }
            Line::RefereeAway => {
                let text = "The referee does not answer. Work goes on.";
                (StoryKind::RefereeAway, text.to_owned())
            }
            Line::StoreFullMemory => {
                facts.push(fact("full", "memory"));
                let text = "The memory budget is used up: new submits are refused.";
                (StoryKind::StoreFull, text.to_owned())
            }
            Line::StoreFullDisk => {
                facts.push(fact("full", "disk"));
                let text = "The disk is nearly full: new submits are refused.";
                (StoryKind::StoreFull, text.to_owned())
            }
            Line::SetAside { calls } => {
                facts.push(fact("calls", calls));
                let text =
                    "A call that failed twice, or stopped the store three times, is set aside.";
                (StoryKind::Other, text.to_owned())
            }
            Line::Damage { what } => (StoryKind::Damage, format!("Damage: {what}")),
            Line::HashDifference { what } => {
                (StoryKind::Damage, format!("The state differs: {what}"))
            }
            Line::ClockOff { why } | Line::CannotServe { why } | Line::NotReached { why } => {
                (StoryKind::Other, why.clone())
            }
            Line::LostMemory { what } => (StoryKind::MemoryLost, what.clone()),
            Line::Slowed { submits_per_second } => {
                facts.push(fact("submits_per_second", submits_per_second));
                let text = format!("At most {submits_per_second} submits per second are taken.");
                (StoryKind::SubmitsSlowed, text)
            }
            Line::Stopped { why } => {
                let text = format!("The keeper stopped by itself: {why}");
                (StoryKind::KeeperStopped, text)
            }
            Line::NotAnswering { .. } => {
                let text = "The thread that decides is silent: no call gets an answer.";
                (StoryKind::Other, text.to_owned())
            }
            Line::NothingGetsThrough { why, .. } => {
                let text = format!("A small test write does not get through: {why}");
                (StoryKind::Other, text)
            }
            Line::OwnWorkFails { work, why } => {
                facts.push(fact("work", work));
                let text = format!("The store's own work fails again and again: {work}: {why}");
                (StoryKind::Other, text)
            }
            Line::SlowCopy {
                address,
                takes_ms,
                others_ms,
                ..
            } => {
                facts.push(fact("keeper", address));
                let text = format!(
                    "{address} is much slower than the others: {takes_ms} ms for a frame, not \
                     {others_ms} ms."
                );
                (StoryKind::Other, text)
            }
            Line::SeatLost { what } => (StoryKind::Other, format!("The referee: {what}")),
        };
        let risk = risk_of(line, self.others);
        self.note(now, kind, keeper, risk, text, facts);
    }

    fn ends(&mut self, now: Moment, line: &Line) {
        let mut keeper = Some(self.card.name.clone());
        let (kind, text) = match line {
            Line::Ok
            | Line::LostMemory { .. }
            | Line::Stopped { .. }
            | Line::Starting
            | Line::NotReached { .. } => return,
            Line::InMemory { .. } => {
                if let Some(refuge) = &mut self.refuge {
                    refuge.over = true;
                }
                return;
            }
            Line::OneCopy => {
                keeper = None;
                (StoryKind::CopiesBack, "Enough places have the data again.")
            }
            Line::RefereeAway => (StoryKind::RefereeBack, "The referee answers again."),
            Line::StoreFullMemory | Line::StoreFullDisk => (
                StoryKind::SubmitsNormal,
                "There is room again: new submits are taken.",
            ),
            Line::Slowed { .. } => (StoryKind::SubmitsNormal, "All submits are taken again."),
            Line::WaitingFor { .. } => (StoryKind::Other, "It does not wait any more."),
            Line::SetAside { .. } => (StoryKind::Other, "No call is set aside any more."),
            Line::Damage { .. } | Line::HashDifference { .. } => {
                (StoryKind::Other, "The damage is not there any more.")
            }
            Line::ClockOff { .. } => (StoryKind::Other, "The clock is right again."),
            Line::CannotServe { .. } => (StoryKind::Other, "It can serve again."),
            Line::NotAnswering { .. } => (StoryKind::Other, "Calls are decided again."),
            Line::NothingGetsThrough { .. } => (StoryKind::Other, "Calls get through again."),
            Line::OwnWorkFails { .. } => (StoryKind::Other, "The store's own work goes well."),
            Line::SlowCopy { .. } => (StoryKind::Other, "No copy is much slower any more."),
            Line::SeatLost { .. } => (StoryKind::Other, "All seats of the referee vote again."),
        };
        self.note(now, kind, keeper, Risk::None, text.to_owned(), Vec::new());
    }

    /// Who writes, and who is on the list. Only the writer tells: it knows first,
    /// and each of these is told once.
    fn list(&mut self, now: Moment, page: &KeeperStatus, before: &Before) {
        if page.role != KeeperRole::Writer || page.referee.is_empty() {
            return;
        }
        let epoch = || fact("epoch", page.epoch);
        if before.role != KeeperRole::Writer {
            let own = self.card.name.clone();
            let mut facts = vec![epoch()];
            let other = before.writer.as_ref().filter(|writer| **writer != own);
            facts.extend(other.map(|writer| fact("before", writer)));
            let text = format!("{own} is the writer now.");
            self.note(
                now,
                StoryKind::WriterChanged,
                Some(own),
                Risk::None,
                text,
                facts,
            );
        }
        if before.places.is_empty() {
            return;
        }
        for place in &page.places {
            if before.places.iter().all(|(id, _)| *id != place.id) {
                let text = format!("{} is on the list now.", place.address);
                let facts = vec![epoch(), fact("kind", &place.kind)];
                let about = Some(place.address.clone());
                self.note(now, StoryKind::KeeperListed, about, Risk::None, text, facts);
            }
        }
        for (id, address) in &before.places {
            if page.places.iter().all(|place| place.id != *id) {
                let text = format!("{address} is not on the list any more.");
                let about = Some(address.clone());
                let facts = vec![epoch()];
                self.note(
                    now,
                    StoryKind::KeeperUnlisted,
                    about,
                    Risk::Watch,
                    text,
                    facts,
                );
            }
        }
    }

    fn standing(&self, page: &KeeperStatus) -> (StoryRole, Footing) {
        let role = role_of(page);
        let holds = matches!(role, StoryRole::Writer | StoryRole::Copy);
        let footing = match &self.refuge {
            _ if !holds => Footing::Nothing,
            Some(refuge) if !refuge.over => {
                if refuge.shrinks || self.span.1 == Footing::CatchingUp {
                    Footing::CatchingUp
                } else {
                    Footing::Memory
                }
            }
            _ => Footing::Disk,
        };
        (role, footing)
    }

    /// From now on it is this.
    fn stand(&mut self, now: Moment, role: StoryRole, footing: Footing, epoch: u64) {
        let new = (role, footing, epoch);
        if new == self.span {
            return;
        }
        let was = self.span.1;
        self.span = new;
        // Each has a beginning of its own, also when the clock was set back.
        let from = now.wall.max(self.span_from + 1);
        self.span_from = from;
        self.push(Told::Span {
            from,
            role,
            footing,
            epoch,
        });
        match (was, footing) {
            (Footing::Memory, Footing::CatchingUp) => self.disk_back(now),
            (Footing::Memory, Footing::Disk) => {
                self.disk_back(now);
                self.reconciled(now);
            }
            (Footing::CatchingUp, Footing::Disk) => self.reconciled(now),
            (Footing::Memory, Footing::Memory) => {}
            (_, Footing::Memory) => self.on_memory(now),
            _ => {}
        }
    }

    fn on_memory(&mut self, now: Moment) {
        let mut facts = Vec::new();
        let mut why = "the disk is slow or away".to_owned();
        if let Some(refuge) = &self.refuge {
            facts.push(fact("bytes", refuge.bytes));
            why.clone_from(&refuge.why);
        }
        facts.push(fact("why", &why));
        let own = Some(self.card.name.clone());
        let text = format!("Goes on in the memory of its machine: {why}.");
        let risk = memory_risk(self.others);
        self.note(now, StoryKind::OnMemory, own, risk, text, facts);
    }

    fn disk_back(&mut self, now: Moment) {
        let own = Some(self.card.name.clone());
        let missed = self.refuge.as_ref().map(|refuge| refuge.most);
        let facts = missed.map(|bytes| fact("bytes", bytes));
        let text = "The disk answers again and gets what it missed.".to_owned();
        let facts = facts.into_iter().collect();
        self.note(now, StoryKind::DiskBack, own, Risk::Watch, text, facts);
    }

    fn reconciled(&mut self, now: Moment) {
        let own = Some(self.card.name.clone());
        let mut facts = Vec::new();
        if let Some(refuge) = &self.refuge {
            let millis = now.wall.saturating_sub(refuge.since) / 1_000;
            facts.push(fact("took_ms", millis));
            facts.push(fact("most_bytes", refuge.most));
        }
        let text = "The disk has everything again.".to_owned();
        self.note(now, StoryKind::Reconciled, own, Risk::None, text, facts);
    }

    // --- Numbers ---

    fn refuge_bytes(&self) -> u64 {
        let refuge = self.refuge.as_ref().filter(|refuge| !refuge.over);
        refuge.map_or(0, |refuge| refuge.bytes)
    }

    /// The highest one of what is shown now.
    fn risk(&self) -> Risk {
        let lines = self.shown.iter();
        let lines = lines.map(|shown| risk_of(&shown.line, self.others)).max();
        let footing = match self.span.1 {
            Footing::Memory => memory_risk(self.others),
            Footing::CatchingUp => Risk::Watch,
            _ => Risk::None,
        };
        footing.max(lines.unwrap_or_default())
    }

    /// Every ten seconds the numbers for the exporter; a sample too, when the store
    /// is used, when it has just become quiet, or after five quiet minutes. Both at
    /// once when there are other state lines than in the last sample.
    fn measure(
        &mut self,
        now: Moment,
        page: &KeeperStatus,
        counts: Counts,
    ) -> Option<KeeperSample> {
        let shown = page.lines.iter().filter(|line| **line != Line::Ok);
        let lines: Vec<_> = shown.map(about).collect();
        let is_news = lines != self.told_lines && now.steady >= self.next_news;
        let early = now.steady < self.next_tick;
        if early && !is_news {
            return None;
        }
        self.next_tick = now.steady + TICK;
        let store = &page.store;
        let last = std::mem::replace(&mut self.counted, counts);
        // Less than before: the folder was opened again.
        let since = |new: u64, old: u64| new.checked_sub(old).unwrap_or(new);
        let flushes = since(counts.flushes, last.flushes);
        let flush_micros = since(counts.flush_micros, last.flush_micros);
        let flush_micros = flush_micros.checked_div(flushes);
        let calls = since(counts.calls, last.calls);
        let worst = std::mem::take(&mut self.worst);
        self.last_worst = (worst > 0).then_some(worst);
        let refuge_bytes = self.refuge_bytes();
        let tick = KeeperSample {
            at: time(now.wall),
            flush_micros,
            worst_flush_micros: self.last_worst,
            flushes,
            calls,
            memory_bytes: store.memory_bytes,
            memory_budget: store.memory_budget,
            disk_bytes: store.disk_bytes,
            disk_free: Some(store.disk_free).filter(|free| *free != u64::MAX),
            refuge_bytes,
            behind: page.behind,
            waiting_calls: store.calls_waiting,
            machine_free_permille: store.machine_free_permille,
            lines: state_lines(page),
        };
        self.out.push(Out::Gauges(StoreGauges {
            source: self.source(),
            measured_at: tick.at,
            footing: self.span.1,
            risk: self.risk(),
            refuge_bytes,
            flush: flush_micros.map(Duration::from_micros),
        }));
        // What the keepers note here themselves does not count as use, nor does the
        // write that only shows that one gets through.
        let own = 2 * page.places.len().max(1) as u64 + 2;
        let used = calls > own || flushes > own || refuge_bytes > 0;
        // The short time before an early one does not show that nobody uses the store.
        let busy = used || (early && !self.quiet);
        let sample = match self.waiting.take() {
            Some(before) => one_for_both(&before, &tick),
            None => tick,
        };
        let was_quiet = std::mem::replace(&mut self.quiet, !busy);
        if !busy && was_quiet && !is_news && now.steady < self.next_quiet {
            self.waiting = Some(sample);
            return None;
        }
        self.next_quiet = now.steady + QUIET;
        self.quiet_until = now.wall;
        if !busy {
            self.quiet_until += QUIET as i64;
        }
        self.told_lines = lines;
        self.next_news = now.steady + NEWS;
        Some(sample)
    }
}

fn role_of(page: &KeeperStatus) -> StoryRole {
    match page.role {
        KeeperRole::Starting => StoryRole::Starting,
        KeeperRole::Writer => StoryRole::Writer,
        KeeperRole::Copy if page.is_listed() => StoryRole::Copy,
        KeeperRole::Copy => StoryRole::Standby,
        KeeperRole::Stopped => StoryRole::Stopped,
        KeeperRole::Away => StoryRole::Away,
    }
}

/// What a keeper says now, for the monitor.
pub(crate) fn page_of(status: &KeeperStatus) -> KeeperPage {
    KeeperPage {
        name: status.address.clone(),
        role: role_of(status),
        lines: state_lines(status),
    }
}

/// The kind of a line and what it is about, without the numbers that change all the
/// time: another one is news.
fn about(line: &Line) -> (&'static str, String) {
    let what = match line {
        Line::SlowCopy { address, .. } => address.clone(),
        Line::WaitingFor { places } => places.join(", "),
        Line::OwnWorkFails { work, .. } => work.clone(),
        Line::SeatLost { what } => what.clone(),
        // It can count the files that are missing.
        Line::Damage { what } => what.chars().filter(|c| !c.is_ascii_digit()).collect(),
        _ => String::new(),
    };
    (line.kind(), what)
}

/// Its lines with their risk; `OK` is no line.
fn state_lines(status: &KeeperStatus) -> Vec<StateLine> {
    let others = status.places.len() > 1;
    let lines = status.lines.iter().filter(|line| **line != Line::Ok);
    let lines = lines.map(|line| StateLine {
        text: line.to_string(),
        what_to_do: line.what_to_do().to_owned(),
        risk: risk_of(line, others),
    });
    lines.collect()
}

fn last_words(footing: Footing, others: bool) -> (Risk, &'static str) {
    match footing {
        Footing::Memory | Footing::CatchingUp => (
            memory_risk(others),
            "The keeper stopped before its disk had everything. The rest is in the memory of \
             its machine: start it there again before the machine restarts.",
        ),
        _ => (Risk::None, "The keeper stopped."),
    }
}

/// Losing this machine now loses what only its memory has, unless others have it.
fn memory_risk(others: bool) -> Risk {
    if others {
        Risk::Watch
    } else {
        Risk::High
    }
}

fn risk_of(line: &Line, others: bool) -> Risk {
    match line {
        Line::Ok | Line::Starting => Risk::None,
        Line::InMemory { .. } => memory_risk(others),
        Line::Damage { .. }
        | Line::HashDifference { .. }
        | Line::LostMemory { .. }
        | Line::Stopped { .. }
        | Line::NotAnswering { .. }
        | Line::NothingGetsThrough { .. }
        | Line::NotReached { .. } => Risk::High,
        Line::OneCopy
        | Line::WaitingFor { .. }
        | Line::RefereeAway
        | Line::StoreFullMemory
        | Line::StoreFullDisk
        | Line::SetAside { .. }
        | Line::ClockOff { .. }
        | Line::CannotServe { .. }
        | Line::Slowed { .. }
        | Line::OwnWorkFails { .. }
        | Line::SlowCopy { .. }
        | Line::SeatLost { .. } => Risk::Watch,
    }
}

#[cfg(test)]
#[path = "story_tests.rs"]
mod tests;
