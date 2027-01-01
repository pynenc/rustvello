//! Queues: what the engine asks of a broker, and the entries themselves.
//!
//! A run is delivered with a lease. Who takes it removes the entry in the same
//! step as the change of status; an entry nobody took is ready again when the
//! lease ends.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rustvello_core::broker::{
    validate_routing, Broker, DeliveredRun, Delivery, WorkWants, DEFAULT_QUEUE,
};
use rustvello_core::error::RustvelloResult;
use rustvello_core::failpoints::grace;
use rustvello_core::publication::PublicationDomain;
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::InvocationStatus;
use tokio_util::sync::CancellationToken;

use crate::body::{Body, Files};
use crate::call;
use crate::call::Reply;
use crate::calls::cold;
use crate::calls::rate;
use crate::calls::shared::{call_dto_of, run_dto_of};
use crate::engine::Engine;
use crate::id::{Id, Sym};
use crate::link::Wants;
use crate::rows::queue::{lang, Entry, Prio, Shown};
use crate::rows::{Call, Counters, NameKind, Run, Stat};
use crate::state::{App, State};
use crate::tx::{Times, Tx};
use crate::Link;

pub(crate) const CALLS: &[crate::call::Entry] = &[
    crate::call::Entry::of::<Route>(),
    crate::call::Entry::of::<RouteMany>(),
    crate::call::Entry::of::<Deliver>(),
    crate::call::Entry::of::<DeliverWaited>(),
    crate::call::Entry::of::<DeliverNext>(),
    crate::call::Entry::of::<GiveBack>(),
    crate::call::Entry::of::<Settle>(),
    crate::call::Entry::of::<Forget>(),
    crate::call::Entry::of::<CountQueued>(),
    crate::call::Entry::of::<OldestWaiting>(),
    crate::call::Entry::of::<PurgeQueue>(),
];

/// Store time a worker has to take a run that was delivered to it.
const LEASE: Duration = Duration::from_secs(60);

/// Most rows one call or one frame touches where there can be many (rule 27).
pub(crate) const SLICE: usize = 1_000;

/// Longest wait for work: the store wakes who waits, and this is only for the case
/// that a wake is lost.
const WAIT: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------------------
// The entries
// ---------------------------------------------------------------------------

pub(crate) fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

/// Whether a worker may take a run with this status.
pub(crate) fn can_start(status: InvocationStatus) -> bool {
    matches!(
        status,
        InvocationStatus::Registered | InvocationStatus::Rerouted | InvocationStatus::Retry
    )
}

/// The status of a run whose status is kept here says that it needs no entry.
fn is_past(app: &App, run: &Id) -> bool {
    app.see::<Stat>(run)
        .is_some_and(|stat| !can_start(stat.status.status()))
}

/// Which queue, for whom, and how soon.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Way {
    pub task: Option<Sym>,
    pub lang: u8,
    pub queue: Sym,
    pub priority: Prio,
}

pub(crate) fn way(
    tx: &mut Tx<'_>,
    task: Option<&TaskId>,
    queue: &str,
    priority: f64,
) -> RustvelloResult<Way> {
    Ok(Way {
        task: task.map(|task| tx.task(task)).transpose()?,
        lang: task.map_or(0, |task| lang(task.language())),
        queue: tx.sym(NameKind::Queue, queue)?,
        priority: Prio::new(priority),
    })
}

/// An entry of this language and queue is ready now, or from the wall time `due` on.
pub(crate) fn shown_from(tx: &mut Tx<'_>, lang: u8, queue: Sym, due: i64) -> Shown {
    if due > tx.now() {
        return Shown::From(due);
    }
    tx.work_ready(lang, queue);
    Shown::Since(due)
}

/// The lease of an entry, or its delay, is over.
fn offer(tx: &mut Tx<'_>, entry: Entry) -> RustvelloResult<()> {
    if is_past(tx.app(), &entry.run) {
        return rate::remove(tx, &entry).map(drop);
    }
    tx.work_ready(entry.lang, entry.queue);
    let shown = match entry.shown {
        Shown::From(due) => Shown::Since(due),
        _ => Shown::Ready,
    };
    tx.put(Entry { shown, ..entry })
}

/// Put a run into a queue.
pub(crate) fn enqueue(
    tx: &mut Tx<'_>,
    run: Id,
    way: Way,
    delay: Option<Duration>,
) -> RustvelloResult<()> {
    let due = tx.now().saturating_add(delay.map_or(0, micros));
    let shown = shown_from(tx, way.lang, way.queue, due);
    let no = tx.next_seq()?;
    tx.put(Entry {
        no,
        run,
        task: way.task,
        lang: way.lang,
        queue: way.queue,
        priority: way.priority,
        delivered: 0,
        shown,
        line: None,
    })
}

/// All entries of a run, the oldest first.
pub(crate) fn entries_of(app: &App, run: &Id) -> Vec<Entry> {
    let short = run.short();
    app.index()
        .queue
        .by_run
        .of(short)
        .filter_map(|no| app.get::<Entry>(&no))
        .filter(|entry| entry.run == *run)
        .collect()
}

/// Remove the entries a run has in the queues of this store. In the line of a
/// rate limit the next ones are called.
pub(crate) fn dequeue(tx: &mut Tx<'_>, run: &Id) -> RustvelloResult<()> {
    for entry in entries_of(tx.app(), run) {
        if entry.is_here() {
            rate::remove(tx, &entry)?;
        }
    }
    Ok(())
}

/// Before the calls of a frame: entries whose lease or delay has ended become
/// ready, at most a slice of them. Every app gets its share of the slice.
pub(crate) fn entries_due(engine: &mut Engine) -> RustvelloResult<()> {
    let times = engine.times();
    let due: Vec<u32> = engine
        .state
        .busy_apps()
        .filter(|app| next_due(app, times).is_some())
        .map(|app| app.no)
        .collect();
    if due.is_empty() {
        return Ok(());
    }
    let share = (SLICE / due.len()).max(1);
    // One change per app: a fault in one of them holds up no other.
    let done: Vec<RustvelloResult<()>> = due
        .into_iter()
        .map(|app| engine.upkeep(|tx| offer_due(tx, app, share)))
        .collect();
    done.into_iter().collect()
}

fn offer_due(tx: &mut Tx<'_>, app: u32, share: usize) -> RustvelloResult<()> {
    tx.enter_no(app);
    let times = Times {
        wall: tx.now(),
        store: tx.store_now(),
    };
    for _ in 0..share {
        let next = next_due(tx.app(), times);
        let Some(entry) = next.and_then(|no| tx.get::<Entry>(&no)) else {
            break;
        };
        offer(tx, entry)?;
    }
    Ok(())
}

/// How long until the next lease or delay of any app ends; `None`: there is none.
pub(crate) fn until_due(state: &State, times: Times) -> Option<Duration> {
    let left = |first: Option<&(i64, u64)>, now: i64| first.map(|(at, _)| at.saturating_sub(now));
    let next = state
        .busy_apps()
        .flat_map(|app| {
            let queue = &app.index().queue;
            [
                left(queue.leased.first(), times.store),
                left(queue.delayed.first(), times.wall),
            ]
        })
        .flatten()
        .min()?;
    Some(rate::duration(next))
}

/// The entry whose lease or delay ended first.
pub(crate) fn next_due(app: &App, times: Times) -> Option<u64> {
    let queue = &app.index().queue;
    let due = |first: Option<&(i64, u64)>, now: i64| {
        first.filter(|(time, _)| *time <= now).map(|(_, no)| *no)
    };
    // Leases first: they are few, and their runs have waited long enough.
    due(queue.leased.first(), times.store).or_else(|| due(queue.delayed.first(), times.wall))
}

/// The entry number that goes next, of one task or of all.
fn next_ready(app: &App, queue: Sym, task: Option<Sym>, language: Option<u8>) -> Option<u64> {
    let index = &app.index().queue;
    let of_language = |lang: u8| {
        if task.is_none() {
            return index.first(queue, lang);
        }
        index.ready.get(&(queue, lang, task))?.first().copied()
    };
    let next = match language {
        Some(lang) => of_language(lang),
        None => [0, 1].into_iter().filter_map(of_language).min(),
    };
    next.map(|(_, no)| no)
}

fn hand_out(tx: &mut Tx<'_>, entry: Entry) -> RustvelloResult<Delivery> {
    let entry = Entry {
        delivered: entry.delivered.wrapping_add(1),
        shown: Shown::Leased(tx.store_now().saturating_add(micros(grace(LEASE)))),
        ..entry
    };
    let delivery = Delivery::new(entry.run.run(), Some(entry.delivery()));
    tx.put(entry)?;
    Ok(delivery)
}

// ---------------------------------------------------------------------------
// The calls
// ---------------------------------------------------------------------------

call! {
    /// Queue a run. One that ended is not queued again.
    Write Route {
        run: InvocationId,
        task: Option<TaskId>,
        queue: String,
        priority: f64,
        delay: Option<Duration>,
    } -> () = route
}

fn route(call: &Route, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let run = Id::from(&call.run);
    if is_past(tx.app(), &run) || cold::is_over(tx, &run)? {
        return Ok(());
    }
    cold::wake(tx, &run)?;
    let way = way(tx, call.task.as_ref(), &call.queue, call.priority)?;
    enqueue(tx, run, way, call.delay)
}

call! {
    /// Queue runs without a task in the usual queue, in this order.
    Write RouteMany { runs: Vec<InvocationId> } -> () = route_many
}

fn route_many(call: &RouteMany, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let way = way(tx, None, DEFAULT_QUEUE, 0.0)?;
    for run in &call.runs {
        let run = Id::from(run);
        if !is_past(tx.app(), &run) && !cold::is_over(tx, &run)? {
            cold::wake(tx, &run)?;
            enqueue(tx, run, way, None)?;
        }
    }
    Ok(())
}

call! {
    /// Hand out the next run of a queue.
    Write Deliver {
        queue: String,
        task: Option<TaskId>,
        language: Option<TaskLanguage>,
        /// The worker learns the number of the delivery and says when the entry can
        /// go. Else the entry of a run that has no status here goes at once.
        numbered: bool,
    } -> Option<Delivery> = deliver, asks = true
}

fn deliver(call: &Deliver, tx: &mut Tx<'_>) -> RustvelloResult<Option<Delivery>> {
    let Some(queue) = tx.app().sym(NameKind::Queue, &call.queue) else {
        return Ok(None);
    };
    let task = match &call.task {
        None => None,
        Some(task) => match tx.app().task_sym(task) {
            None => return Ok(None),
            known => known,
        },
    };
    while let Some(no) = next_ready(tx.app(), queue, task, call.language.map(lang)) {
        let Some(entry) = tx.get::<Entry>(&no) else {
            return Ok(None);
        };
        if is_past(tx.app(), &entry.run) {
            rate::remove(tx, &entry)?;
            continue;
        }
        if call.numbered || tx.has::<Stat>(&entry.run) {
            return hand_out(tx, entry).map(Some);
        }
        rate::remove(tx, &entry)?;
        return Ok(Some(Delivery::new(entry.run.run(), None)));
    }
    Ok(None)
}

call! {
    /// Hand out the first of these runs that is ready, because somebody waits.
    Write DeliverWaited {
        runs: Vec<InvocationId>,
        language: TaskLanguage,
        queues: Vec<String>,
    } -> Option<Delivery> = deliver_waited, asks = true
}

fn deliver_waited(call: &DeliverWaited, tx: &mut Tx<'_>) -> RustvelloResult<Option<Delivery>> {
    let app = tx.app();
    let queues: BTreeSet<Sym> = call
        .queues
        .iter()
        .filter_map(|queue| app.sym(NameKind::Queue, queue))
        .collect();
    let language = lang(call.language);
    let next = call
        .runs
        .iter()
        .flat_map(|run| entries_of(app, &Id::from(run)))
        .filter(|entry| {
            entry.is_ready()
                && entry.lang == language
                && queues.contains(&entry.queue)
                && !is_past(app, &entry.run)
        })
        .min_by_key(|entry| (entry.priority, entry.no));
    next.map(|entry| hand_out(tx, entry)).transpose()
}

call! {
    /// Hand out the next run for a worker, with what it needs to start it: one that
    /// somebody waits for, else the next one of the first of these queues that has any.
    Write DeliverNext {
        language: TaskLanguage,
        queues: Vec<String>,
    } -> Option<Delivery> = deliver_next, asks = true, soft = true
}

/// Where to look comes from indexes, and is not noted as seen: a worker that misses a
/// run of the open frame is woken for it, and the claim decides who has a run.
fn next_for(app: &App, language: u8, queues: &[Sym]) -> Option<u64> {
    let index = &app.index().queue;
    let waited = queues
        .iter()
        .filter_map(|queue| index.first_waited(*queue, language))
        .min();
    let next = waited.or_else(|| {
        queues
            .iter()
            .find_map(|queue| index.first(*queue, language))
    });
    next.map(|(_, no)| no)
}

fn deliver_next(call: &DeliverNext, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Option<Delivery>>> {
    let language = lang(call.language);
    let queues: Vec<Sym> = call
        .queues
        .iter()
        .filter_map(|queue| tx.peek().sym(NameKind::Queue, queue))
        .collect();
    while let Some(no) = next_for(tx.peek(), language, &queues) {
        let Some(entry) = tx.get::<Entry>(&no) else {
            break;
        };
        let stat = tx.get::<Stat>(&entry.run);
        if let Some(stat) = &stat {
            if !can_start(stat.status.status()) {
                rate::remove(tx, &entry)?;
                continue;
            }
        }
        let run = entry.run.clone();
        let delivery = hand_out(tx, entry)?;
        if let Some(number) = delivery.entry {
            tx.if_unheard(GiveBack {
                run: delivery.invocation_id.clone(),
                delivery: number,
            });
        }
        return Ok(match stat {
            Some(stat) => with_run(tx, delivery, &run, &stat),
            None => Reply::Now(Some(delivery)),
        });
    }
    Ok(Reply::Now(None))
}

/// The rows of a run that a worker needs, when all of them are in memory.
fn stored_run(tx: &Tx<'_>, run: &Id, stat: &Stat) -> Option<(InvocationDTO, Call, TaskId)> {
    let run = tx.get::<Run>(run)?;
    let call = tx.get::<Call>(&run.call)?;
    let names = tx.peek();
    let invocation = run_dto_of(&run, Some(stat), |task| names.task(task)).ok()?;
    let task = names.task(call.key.task).ok()?;
    Some((invocation, call, task))
}

/// The delivery with its run. The arguments may lie in a file, which is read when the
/// answer leaves. What is missing or damaged stays out: the worker asks for it and
/// hears what is wrong, and the queue goes on.
fn with_run(tx: &Tx<'_>, delivery: Delivery, run: &Id, stat: &Stat) -> Reply<Option<Delivery>> {
    let Some((invocation, call, task)) = stored_run(tx, run, stat) else {
        return Reply::Now(Some(delivery));
    };
    let retries = stat.retries;
    let is_here = matches!(call.arguments, Body::Here(_));
    let bring = move |files: &dyn Files| match call_dto_of(&call, task, files) {
        Ok(call) => delivery.with_run(DeliveredRun {
            invocation,
            call,
            retries,
        }),
        Err(_) => delivery,
    };
    if is_here {
        return Reply::Now(Some(bring(&**tx.files())));
    }
    Reply::later(move |files| Ok(Some(bring(files))))
}

/// The entry of a delivery, while that is the last one and nobody took the run.
fn held(tx: &Tx<'_>, run: &InvocationId, delivery: i64) -> Option<Entry> {
    let entry = tx.get::<Entry>(&Entry::no_of(delivery))?;
    let is_held = entry.run == Id::from(run)
        && entry.delivery() == delivery
        && matches!(entry.shown, Shown::Leased(_));
    is_held.then_some(entry)
}

call! {
    /// Nobody heard of this delivery: its run is ready again at once.
    Write GiveBack { run: InvocationId, delivery: i64 } -> () = give_back
}

fn give_back(call: &GiveBack, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    held(tx, &call.run, call.delivery).map_or(Ok(()), |entry| offer(tx, entry))
}

call! {
    /// The run is safe without this delivery's entry.
    Write Settle { run: InvocationId, delivery: i64 } -> () = settle
}

fn settle(call: &Settle, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    if let Some(entry) = held(tx, &call.run, call.delivery) {
        rate::remove(tx, &entry)?;
    }
    Ok(())
}

call! {
    /// Drop the entries of a run that was taken without them.
    Write Forget { run: InvocationId } -> () = forget
}

fn forget(call: &Forget, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    dequeue(tx, &Id::from(&call.run))
}

call! {
    /// Runs a worker could get now. No queue named: all of them.
    Read CountQueued { queues: Vec<String>, task: Option<TaskId> } -> u64 = count_queued
}

fn count_queued(call: &CountQueued, tx: &mut Tx<'_>) -> RustvelloResult<u64> {
    let app = tx.app();
    let queues: Vec<Option<Sym>> = if call.queues.is_empty() {
        vec![None]
    } else {
        call.queues
            .iter()
            .filter_map(|queue| app.sym(NameKind::Queue, queue))
            .map(Some)
            .collect()
    };
    let task = match &call.task {
        None => None,
        Some(task) => match app.task_sym(task) {
            None => return Ok(0),
            known => known,
        },
    };
    let ready = &app.index().queue.ready;
    let mut runs = 0;
    for queue in queues {
        let (from, to) = queue.map_or((Sym(0), Sym(u32::MAX)), |queue| (queue, queue));
        let lanes = ready.range((from, 0, None)..=(to, u8::MAX, Some(Sym(u32::MAX))));
        runs += lanes
            .filter(|((_, _, of), _)| task.is_none() || *of == task)
            .map(|(_, entries)| entries.len() as u64)
            .sum::<u64>();
    }
    Ok(runs)
}

call! {
    /// How long the oldest run that a worker could take now is in a queue.
    Read OldestWaiting { queue: String } -> Duration = oldest_waiting
}

/// Entries of one task and priority that [`oldest_waiting`] looks at. The first one is
/// the oldest, unless a delay of it has just ended.
const FEW: usize = 20;

fn oldest_waiting(call: &OldestWaiting, tx: &mut Tx<'_>) -> RustvelloResult<Duration> {
    let app = tx.app();
    let Some(queue) = app.sym(NameKind::Queue, &call.queue) else {
        return Ok(Duration::ZERO);
    };
    let since = |entry: &Entry| match entry.shown {
        Shown::Since(time) => Some(time),
        // Delivered in vain: it waits since its run has this status.
        _ => app.get::<Stat>(&entry.run).map(|stat| stat.since),
    };
    let oldest = app
        .index()
        .queue
        .firsts(queue, FEW)
        .take(SLICE)
        .filter_map(|no| app.see::<Entry>(&no).and_then(since))
        .min();
    Ok(oldest.map_or(Duration::ZERO, |oldest| {
        rate::duration(tx.now().saturating_sub(oldest))
    }))
}

/// Where a purge stands: the last entry looked at, and the last one there was
/// when it began.
type PurgedTo = (u64, u64);

call! {
    /// Remove the entries of one task or of all, a slice at a time; what to go on
    /// with. The time of the next start of a rate limit stays.
    Write PurgeQueue { task: Option<TaskId>, after: Option<PurgedTo> } -> Option<PurgedTo> = purge_queue
}

fn purge_queue(call: &PurgeQueue, tx: &mut Tx<'_>) -> RustvelloResult<Option<PurgedTo>> {
    let (after, last) = call.after.unwrap_or_else(|| {
        let counters = tx.get::<Counters>(&()).unwrap_or_default();
        (0, counters.seq)
    });
    let task = match &call.task {
        None => None,
        Some(task) => match tx.app().task_sym(task) {
            None => return Ok(None),
            known => known,
        },
    };
    if after >= last {
        return Ok(None);
    }
    let entries: Vec<Entry> = tx.app().range(after + 1..=last).take(SLICE).collect();
    let next = entries
        .last()
        .filter(|_| entries.len() == SLICE)
        .map(|entry| (entry.no, last));
    let mut lines = BTreeSet::new();
    for entry in entries {
        if entry.is_here() && (task.is_none() || entry.task == task) {
            tx.delete::<Entry>(&entry.no)?;
            lines.extend(entry.line.map(|line| line.rate));
        }
    }
    for line in lines {
        rate::recount(tx, line)?;
    }
    Ok(next)
}

// ---------------------------------------------------------------------------
// The adapter
// ---------------------------------------------------------------------------

/// Nobody has looked yet.
const NEVER: u64 = u64::MAX;

/// The queues of an app.
pub struct CellerBroker {
    link: Link,
    /// The counter of new work as it was before the last look that found nothing:
    /// work that came since then is not slept over.
    seen: AtomicU64,
}

impl CellerBroker {
    pub fn new(link: Link) -> Self {
        Self {
            link,
            seen: AtomicU64::new(NEVER),
        }
    }

    async fn next<C>(&self, call: C) -> RustvelloResult<Option<Delivery>>
    where
        C: crate::call::Call<Answer = Option<Delivery>>,
    {
        let seen = self.link.work_seen();
        let delivery = self.link.call(call).await?;
        if delivery.is_none() {
            self.seen.store(seen, Ordering::Relaxed);
        }
        Ok(delivery)
    }

    async fn take(
        &self,
        queue: &str,
        task: Option<&TaskId>,
        language: Option<TaskLanguage>,
    ) -> RustvelloResult<Option<InvocationId>> {
        validate_routing(queue, 0.0)?;
        let delivery = self
            .next(Deliver {
                queue: queue.to_owned(),
                task: task.cloned(),
                language,
                numbered: false,
            })
            .await?;
        Ok(delivery.map(|delivery| delivery.invocation_id))
    }
}

#[async_trait]
impl Broker for CellerBroker {
    fn publication_domain(&self) -> Option<PublicationDomain> {
        Some(self.link.domain())
    }

    fn backend_name(&self) -> &'static str {
        "Celler"
    }

    async fn route_invocation_with_options(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
    ) -> RustvelloResult<()> {
        validate_routing(queue_name, priority)?;
        self.link
            .call(Route {
                run: invocation_id.clone(),
                task: task_id.cloned(),
                queue: queue_name.to_owned(),
                priority,
                delay: None,
            })
            .await
    }

    fn supports_delayed_delivery(&self) -> bool {
        true
    }

    async fn route_invocation_after(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
        delay: Duration,
    ) -> RustvelloResult<()> {
        validate_routing(queue_name, priority)?;
        self.link
            .call(Route {
                run: invocation_id.clone(),
                task: task_id.cloned(),
                queue: queue_name.to_owned(),
                priority,
                delay: Some(delay),
            })
            .await
    }

    async fn retrieve_invocation_from_queue(
        &self,
        queue_name: &str,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.take(queue_name, task_id, None).await
    }

    async fn retrieve_invocation_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.take(queue_name, None, Some(language)).await
    }

    async fn deliver_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<Delivery>> {
        validate_routing(queue_name, 0.0)?;
        self.next(Deliver {
            queue: queue_name.to_owned(),
            task: None,
            language: Some(language),
            numbered: true,
        })
        .await
    }

    async fn settle(&self, invocation_id: &InvocationId, entry: i64) -> RustvelloResult<()> {
        self.link
            .call(Settle {
                run: invocation_id.clone(),
                delivery: entry,
            })
            .await
    }

    fn delivers_waited(&self) -> bool {
        true
    }

    async fn deliver_waited(
        &self,
        ids: &[InvocationId],
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        for queue in queues {
            validate_routing(queue, 0.0)?;
        }
        if ids.is_empty() || queues.is_empty() {
            return Ok(None);
        }
        self.link
            .call(DeliverWaited {
                runs: ids.to_vec(),
                language,
                queues: queues.to_vec(),
            })
            .await
    }

    fn picks_next(&self) -> bool {
        true
    }

    async fn next_delivery(
        &self,
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        for queue in queues {
            validate_routing(queue, 0.0)?;
        }
        let queues = queues.to_vec();
        self.next(DeliverNext { language, queues }).await
    }

    async fn oldest_waiting(&self, queue_name: &str) -> RustvelloResult<Option<Duration>> {
        validate_routing(queue_name, 0.0)?;
        let queue = queue_name.to_owned();
        self.link.call(OldestWaiting { queue }).await.map(Some)
    }

    async fn count_invocations_in_queues(
        &self,
        queue_names: &[String],
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<usize> {
        for queue in queue_names {
            validate_routing(queue, 0.0)?;
        }
        let runs = self
            .link
            .call(CountQueued {
                queues: queue_names.to_vec(),
                task: task_id.cloned(),
            })
            .await?;
        Ok(usize::try_from(runs).unwrap_or(usize::MAX))
    }

    async fn route_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        self.route_invocation_with_options(invocation_id, None, DEFAULT_QUEUE, 0.0)
            .await
    }

    async fn route_invocation_for_task(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
    ) -> RustvelloResult<()> {
        self.route_invocation_with_options(invocation_id, Some(task_id), DEFAULT_QUEUE, 0.0)
            .await
    }

    async fn route_invocations(&self, ids: &[InvocationId]) -> RustvelloResult<()> {
        for runs in ids.chunks(SLICE) {
            let runs = runs.to_vec();
            self.link.call(RouteMany { runs }).await?;
        }
        Ok(())
    }

    async fn retrieve_invocation(
        &self,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.take(DEFAULT_QUEUE, task_id, None).await
    }

    async fn retrieve_invocation_for_language(
        &self,
        language: TaskLanguage,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.take(DEFAULT_QUEUE, None, Some(language)).await
    }

    fn tells_of_work(&self) -> bool {
        true
    }

    async fn wait_for_work(&self, wants: &WorkWants<'_>, cancel: &CancellationToken) -> bool {
        let seen = match self.seen.load(Ordering::Relaxed) {
            NEVER => self.link.work_seen(),
            seen => seen,
        };
        let wants = Wants {
            app: Arc::clone(self.link.app()),
            language: Some(wants.language),
            queues: wants.queues.to_vec(),
            runs: Vec::new(),
        };
        tokio::select! {
            biased;
            () = cancel.cancelled() => false,
            () = self.link.wait(seen, &wants, WAIT) => true,
        }
    }

    async fn count_invocations(&self, task_id: Option<&TaskId>) -> RustvelloResult<usize> {
        self.count_invocations_in_queues(&[], task_id).await
    }

    async fn forget_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let run = invocation_id.clone();
        self.link.call(Forget { run }).await
    }

    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()> {
        let mut after = None;
        loop {
            let task = task_id.cloned();
            after = self.link.call(PurgeQueue { task, after }).await?;
            if after.is_none() {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
#[path = "queue_tests.rs"]
mod tests;
