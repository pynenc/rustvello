//! Lists of runs in pages, the newest submitted first, their counts, and what the lists
//! of the other subjects share with them.
//!
//! One call answers one page. The state thread walks an index from its end and takes the
//! rows of the lines; the files of finished runs come in after the door has opened. So a
//! page costs the same wherever it is in the list:
//!
//! - in memory: one entry of an index and two rows for each line;
//! - in files: two small reads for each line. Only files are opened that have a run of
//!   the list which is not newer than the page.
//!
//! A page can have fewer lines than it may have and still a place to go on: the call
//! stepped over so many that do not fit. The adapter then asks for the rest ([`fill`]).

use std::cmp::Reverse;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::future::Future;
use std::ops::{Bound, Range};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{Count, Page, PageSize, RunCursor, RunFilter, RunRow};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{CallId, InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;

use crate::body::Files;
use crate::call;
use crate::call::{Entry as Listed, Reply};
use crate::calls::cold;
use crate::calls::status::CellerOrchestrator;
use crate::cold::merge::{by_submit, Items, List, Merge, Source, Submit};
use crate::cold::ColdView;
use crate::id::{micros, time, Id, Sym};
use crate::rows::work::{pairs, Place};
use crate::rows::{CallKey, Run, St, Stat};
use crate::state::App;
use crate::tx::Tx;

pub(crate) const CALLS: &[Listed] = &[
    Listed::of::<ListRuns>(),
    Listed::of::<CountRuns>(),
    Listed::of::<StatusCounts>(),
    Listed::of::<FindExisting>(),
];

/// Entries of an index that one call looks at when it reads a row for each (rule 27).
pub(super) const STEPS: usize = 10_000;
/// The same when it only counts them.
pub(super) const VISITS: usize = 50_000;
/// Places that one look for an existing run goes over at most.
const PLACES: usize = if cfg!(test) { 50 } else { STEPS };
/// Lines that one call reads from files, more or less; more than a page has.
const LOOKS: usize = 2_000;

// ---------------------------------------------------------------------------
// What all lists share
// ---------------------------------------------------------------------------

/// The place of a run in the lists by submit time.
pub(super) fn submit(at: DateTime<Utc>, id: &InvocationId) -> Submit {
    (micros(at), Id::from(id))
}

/// The keys of an index by something, submit time and run: all of them, or those before
/// `before`.
pub(super) fn keys_of<P: Clone>(of: &P, before: Option<&Submit>) -> Range<(P, i64, Id)> {
    // No time is that late.
    let (at, id) = before.cloned().unwrap_or((i64::MAX, Id::first()));
    (of.clone(), i64::MIN, Id::first())..(of.clone(), at, id)
}

/// Entries of several lists as one, the largest first; so is each of the lists.
pub(super) struct Largest<I: Iterator> {
    heads: BinaryHeap<(I::Item, usize)>,
    lists: Vec<I>,
}

impl<I> Largest<I>
where
    I: Iterator,
    I::Item: Ord,
{
    pub(super) fn new(mut lists: Vec<I>) -> Self {
        let heads = lists
            .iter_mut()
            .enumerate()
            .filter_map(|(n, list)| Some((list.next()?, n)))
            .collect();
        Self { heads, lists }
    }
}

impl<I> Iterator for Largest<I>
where
    I: Iterator,
    I::Item: Ord,
{
    type Item = I::Item;
    fn next(&mut self) -> Option<I::Item> {
        let (item, n) = self.heads.pop()?;
        if let Some(next) = self.lists[n].next() {
            self.heads.push((next, n));
        }
        Some(item)
    }
}

/// What a list knows of an entry when the door opens.
pub(super) enum Kept<T> {
    /// Its rows.
    Live(T),
    /// It is in a file, and this is what the file has in the list.
    File(Bytes),
}

/// The same parts of a list with other values.
pub(super) fn with_values<'a, K: 'a, V: 'a, W: 'a>(
    sources: Vec<Source<'a, K, V>>,
    value: fn(V) -> W,
) -> Vec<Source<'a, K, W>> {
    let other = |Source { floor, open }: Source<'a, K, V>| Source {
        floor,
        open: Box::new(move || {
            Ok(open()?.map(|items| -> Items<'a, K, W> {
                Box::new(items.map(move |item| item.map(|(key, was)| (key, value(was)))))
            }))
        }),
    };
    sources.into_iter().map(other).collect()
}

/// The part of a page that lies in memory.
pub(super) struct Live<K, V> {
    lines: Vec<(K, V)>,
    /// The walk ended early at this entry: nobody knows what comes after it.
    end: Option<K>,
}

/// Walk over a list until the page is full. `line` reads the rows of an entry; `None`: it
/// does not belong to the list.
pub(super) fn walk<K: Clone, V>(
    entries: impl Iterator<Item = K>,
    size: PageSize,
    mut line: impl FnMut(&K) -> Option<V>,
) -> Live<K, V> {
    let (mut lines, mut last) = (Vec::new(), None);
    for (step, key) in entries.enumerate() {
        // The line after the page says that there is another page.
        if lines.len() == size.and_one() {
            break;
        }
        if step == STEPS {
            return Live { lines, end: last };
        }
        if let Some(line) = line(&key) {
            lines.push((key.clone(), line));
        }
        last = Some(key);
    }
    Live { lines, end: None }
}

impl<K: Ord + Clone, V> Live<K, V> {
    /// The page, with the entries of files between those of memory. `read` makes a line;
    /// `None`: the entry does not belong to the list.
    pub(super) fn page<L, C>(
        self,
        sources: Vec<Source<'_, K, V>>,
        size: PageSize,
        cursor: impl Fn(K) -> C,
        mut read: impl FnMut(&K, V) -> RustvelloResult<Option<L>>,
    ) -> RustvelloResult<Page<L, C>> {
        let Self { lines, end } = self;
        let (mut items, mut last) = (Vec::new(), None);
        for (look, entry) in Merge::new(lines, sources).enumerate() {
            let (key, kept) = entry?;
            if end.as_ref().is_some_and(|end| key > *end) {
                break;
            }
            if items.len() == size.get() || look == LOOKS {
                let next = last.map(cursor);
                return Ok(Page { items, next });
            }
            items.extend(read(&key, kept)?);
            last = Some(key);
        }
        let next = end.map(cursor);
        Ok(Page { items, next })
    }
}

/// A count that stops: at one more than anybody wants to know, or after many entries.
pub(super) struct Tally {
    found: u64,
    most: u64,
    stopped: bool,
}

impl Tally {
    pub(super) fn new(most: u64) -> Self {
        Self {
            found: 0,
            most,
            stopped: false,
        }
    }

    /// Whether counting on may change the answer.
    pub(super) fn goes_on(&self) -> bool {
        !self.stopped && self.found <= self.most
    }

    pub(super) fn add(&mut self, more: u64) {
        self.found += more;
    }

    /// Count the entries that are `true`, and look at `visits` of them at most.
    pub(super) fn walk(
        &mut self,
        entries: impl Iterator<Item = RustvelloResult<bool>>,
        visits: usize,
    ) -> RustvelloResult<()> {
        for (visit, counts) in entries.enumerate() {
            if !self.goes_on() {
                break;
            }
            if visit == visits {
                self.stopped = true;
                break;
            }
            self.found += u64::from(counts?);
        }
        Ok(())
    }

    pub(super) fn count(&self) -> Count {
        if self.stopped {
            return Count::AtLeast(self.found.min(self.most));
        }
        Count::up_to(self.found, self.most)
    }
}

/// The numbers of tasks that an index begins with, with one look for each, however many
/// entries it has. `next` finds the first number that is not before the given one.
pub(super) fn numbers(next: impl Fn(Sym) -> Option<Sym>) -> Vec<Sym> {
    let (mut found, mut from) = (Vec::new(), Some(Sym(0)));
    while let Some(number) = from.and_then(&next) {
        found.push(number);
        from = number.0.checked_add(1).map(Sym);
    }
    found
}

/// Names of tasks, for lines that are made after the door has opened.
#[derive(Default)]
pub(super) struct Names(HashMap<Sym, TaskId>);

impl Names {
    pub(super) fn add(&mut self, app: &App, task: Sym) {
        if let Entry::Vacant(place) = self.0.entry(task) {
            if let Ok(name) = app.task(task) {
                place.insert(name);
            }
        }
    }

    /// All that a run names.
    pub(super) fn add_run(&mut self, app: &App, run: &Run) {
        self.add(app, run.task);
        self.add(app, run.call.task);
        if let Some(flow) = &run.flow {
            self.add(app, flow.kind);
        }
    }

    pub(super) fn task(&self, task: Sym) -> RustvelloResult<TaskId> {
        self.0.get(&task).cloned().ok_or_else(|| {
            RustvelloError::state_backend(format!("task number {} has no name", task.0))
        })
    }
}

/// Ask for a page until it is full or the list is at its end.
pub(super) async fn fill<T, C, A>(
    size: PageSize,
    mut after: Option<C>,
    ask: impl Fn(Option<C>, PageSize) -> A,
) -> RustvelloResult<Page<T, C>>
where
    A: Future<Output = RustvelloResult<Page<T, C>>>,
{
    let mut items = Vec::new();
    loop {
        let left = PageSize::new(size.get() - items.len());
        let page = ask(after, left).await?;
        items.extend(page.items);
        after = page.next;
        if after.is_none() || items.len() >= size.get() {
            return Ok(Page { items, next: after });
        }
    }
}

// ---------------------------------------------------------------------------
// Runs
// ---------------------------------------------------------------------------

/// The list that has the runs of a filter.
enum Which {
    /// By task and status.
    Groups(Vec<(Sym, St)>),
    Call {
        /// [`CallKey::short`]. Two calls with the same 64 bits would show each other's
        /// runs; with ten million calls the chance of one such pair is 1 to 400,000.
        short: u64,
        /// In the files, when the filter takes runs that are over.
        list: Option<List>,
    },
}

impl Which {
    /// `None`: no run can fit.
    fn of(app: &App, filter: &RunFilter) -> Option<Self> {
        if let Some(call) = &filter.call {
            if filter
                .task
                .as_ref()
                .is_some_and(|task| *task != call.task_id)
            {
                return None;
            }
            let short = CallKey::new(app.task_sym(&call.task_id)?, call).short();
            let takes_ended = St::all().any(|st| st.is_final() && filter.takes(st.status()));
            return Some(Self::Call {
                short,
                list: takes_ended.then(|| List::call(short)),
            });
        }
        let task = match &filter.task {
            Some(task) => Some(app.task_sym(task)?),
            None => None,
        };
        let statuses: Vec<St> = filter.statuses.iter().map(|st| St::from(*st)).collect();
        Some(Self::Groups(cold::pairs(app, task, &statuses)))
    }

    /// Its runs in memory before `before`, the newest first.
    fn entries<'a>(
        &self,
        app: &'a App,
        before: Option<&Submit>,
    ) -> Box<dyn Iterator<Item = Reverse<Submit>> + 'a> {
        let base = &app.index().base;
        match self {
            Self::Groups(groups) => {
                let (at, id) = before.cloned().unwrap_or((i64::MAX, Id::first()));
                let lists = groups.iter().map(|&(task, status)| {
                    let first = (task, status, i64::MIN, Id::first());
                    let keys = base.by_submit.range(first..(task, status, at, id.clone()));
                    keys.rev().map(|key| (key.2, key.3.clone()))
                });
                Box::new(Largest::new(lists.collect()).map(Reverse))
            }
            Self::Call { short, .. } => {
                let keys = base.by_call.range(keys_of(short, before)).rev();
                Box::new(keys.map(|key| Reverse((key.1, key.2.clone()))))
            }
        }
    }

    fn sources<'a, T: 'a>(
        &'a self,
        view: &'a ColdView,
        files: &'a dyn Files,
        before: Option<&'a Submit>,
    ) -> Vec<Source<'a, Reverse<Submit>, Kept<T>>> {
        match self {
            Self::Groups(groups) => {
                let sources = by_submit(view, files, Some(groups), before);
                with_values(sources, |_| Kept::File(Bytes::new()))
            }
            Self::Call { list, .. } => {
                let sources = list.iter();
                let sources = sources.flat_map(|list| list.sources_down(view, files, before));
                with_values(sources.collect(), Kept::File)
            }
        }
    }
}

/// How many runs a group has, in memory and in files.
fn many(app: &App, group: &(Sym, St)) -> u64 {
    let live = app.index().base.task_status.get(group);
    live.copied().unwrap_or(0) + cold::counts(app).get(group).copied().unwrap_or(0)
}

/// The line of a run. Without `run`, its state is in another store or was removed.
fn run_row(
    stat: &Stat,
    run: Option<&Run>,
    task: impl Fn(Sym) -> RustvelloResult<TaskId>,
) -> RustvelloResult<RunRow> {
    let task_id = task(stat.task)?;
    let call_id = match (run, &stat.args) {
        (Some(run), _) => run.call.call_id(task(run.call.task)?),
        (None, Some(args)) => {
            let (task, args) = (stat.task, (**args).clone());
            CallKey { task, args }.call_id(task_id.clone())
        }
        // Only a hash of it is left.
        (None, None) => CallId::new(task_id.clone(), ""),
    };
    Ok(RunRow {
        invocation_id: stat.id.run(),
        task_id,
        call_id,
        status: stat.status.status(),
        since: time(stat.since),
        runner_id: stat.runner.as_ref().map(Id::runner),
        submitted: time(stat.created),
    })
}

pub(super) fn run_cursor(Reverse((at, id)): Reverse<Submit>) -> RunCursor {
    RunCursor::new(time(at), id.run())
}

type Runs = Page<RunRow, RunCursor>;

call! {
    /// One page of runs, the newest submitted first.
    Read ListRuns { filter: RunFilter, after: Option<RunCursor>, size: PageSize } -> Runs = list_runs
}

fn list_runs(call: &ListRuns, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Runs>> {
    let app = tx.app();
    let Some(which) = Which::of(app, &call.filter) else {
        return Ok(Reply::Now(Page::empty()));
    };
    let before = call.after.as_ref();
    let before = before.map(|after| submit(after.submitted, &after.id));
    let (filter, size) = (call.filter.clone(), call.size);
    let mut names = Names::default();
    let entries = which.entries(app, before.as_ref());
    let live = walk(entries, size, |Reverse((_, id))| {
        let stat = app.get::<Stat>(id);
        let stat = stat.filter(|stat| filter.takes(stat.status.status()))?;
        let run = app.get::<Run>(id);
        names.add(app, stat.task);
        if let Some(run) = &run {
            names.add(app, run.call.task);
        }
        Some(Kept::Live((stat, run)))
    });
    let view = ColdView::of(app);
    Ok(Reply::later(move |files| {
        let sources = which.sources(&view, files, before.as_ref());
        live.page(sources, size, run_cursor, |Reverse((_, id)), kept| {
            if let Kept::Live((stat, run)) = kept {
                return run_row(&stat, run.as_ref(), |task| names.task(task)).map(Some);
            }
            let Some(rows) = view.run(files, id)? else {
                return Ok(None);
            };
            let stat = rows.stat();
            let stat = stat.filter(|stat| filter.takes(stat.status.status()));
            stat.map(|stat| run_row(&stat, rows.get::<Run>().as_ref(), |task| rows.task(task)))
                .transpose()
        })
    }))
}

call! {
    /// How many runs fit a filter, counted no further than `most`.
    Read CountRuns { filter: RunFilter, most: u64 } -> Count = count_runs
}

fn count_runs(call: &CountRuns, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Count>> {
    let app = tx.app();
    let mut tally = Tally::new(call.most);
    let which = Which::of(app, &call.filter);
    let list = match &which {
        None => return Ok(Reply::Now(tally.count())),
        // The numbers are kept.
        Some(Which::Groups(groups)) => {
            tally.add(groups.iter().map(|group| many(app, group)).sum());
            return Ok(Reply::Now(tally.count()));
        }
        Some(Which::Call { list, .. }) => list.clone(),
    };
    let filter = call.filter.clone();
    let takes_all = filter.statuses.is_empty();
    let entries = which.iter().flat_map(|which| which.entries(app, None));
    let counts = entries.map(|Reverse((_, id))| {
        let fits = |stat: Stat| filter.takes(stat.status.status());
        Ok(takes_all || app.get::<Stat>(&id).is_some_and(fits))
    });
    tally.walk(counts, if takes_all { VISITS } else { STEPS })?;
    let view = ColdView::of(app);
    let Some(list) = list.filter(|_| tally.goes_on() && !view.is_empty()) else {
        return Ok(Reply::Now(tally.count()));
    };
    Ok(Reply::later(move |files| {
        if takes_all {
            tally.add(list.count(&view, files)? as u64);
            return Ok(tally.count());
        }
        let entries = Merge::new(Vec::new(), list.sources_down(&view, files, None));
        let counts = entries.map(|entry| {
            let (Reverse((_, id)), _) = entry?;
            let found = view.find(files, &id)?;
            Ok(found.is_some_and(|found| filter.takes(found.status.status())))
        });
        tally.walk(counts, LOOKS)?;
        Ok(tally.count())
    }))
}

call! {
    /// The runs in each status, of all tasks or of one. The numbers are kept.
    Read StatusCounts { task: Option<TaskId>, most: u64 } -> Vec<(InvocationStatus, Count)> = status_counts
}

fn status_counts(
    call: &StatusCounts,
    tx: &mut Tx<'_>,
) -> RustvelloResult<Vec<(InvocationStatus, Count)>> {
    let app = tx.app();
    let filter = RunFilter {
        task: call.task.clone(),
        ..RunFilter::default()
    };
    let mut found: BTreeMap<St, u64> = BTreeMap::new();
    if let Some(Which::Groups(groups)) = Which::of(app, &filter) {
        for group in &groups {
            *found.entry(group.1).or_default() += many(app, group);
        }
    }
    let count = |(status, found): (St, u64)| (status.status(), Count::up_to(found, call.most));
    Ok(found.into_iter().map(count).collect())
}

call! {
    /// The run of a task that was submitted first, among those in one of these statuses
    /// (none: any) that have a place with all of these arguments. Asked at each submit of
    /// a task with registration control: one look per status, or one per run that has a
    /// place with just these arguments. After the limit of a task was changed it may look
    /// at more, in several calls.
    Read FindExisting {
        task: TaskId,
        arguments: Option<SerializedArguments>,
        statuses: Vec<InvocationStatus>,
        after: Option<Id>,
    } -> Existing = find_existing
}

/// The first one so far, with the time it was submitted. And the run after which the next
/// call goes on, when this one did not look at all that may fit.
type Existing = (Option<(i64, Id)>, Option<Id>);

fn find_existing(call: &FindExisting, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Existing>> {
    let app = tx.app();
    if let Some(arguments) = &call.arguments {
        return Ok(Reply::Now(first_with_place(app, call, arguments)));
    }
    let filter = RunFilter::of_task(call.task.clone()).with_statuses(&call.statuses);
    let Some(Which::Groups(groups)) = Which::of(app, &filter) else {
        return Ok(Reply::Now((None, None)));
    };
    let runs = &app.index().base.by_submit;
    let firsts = groups.iter().filter_map(|&(task, status)| {
        let from = (task, status, i64::MIN, Id::first());
        let first = runs.range(from..).next()?;
        ((first.0, first.1) == (task, status)).then_some((first.2, &first.3))
    });
    if let Some((at, run)) = firsts.min() {
        return Ok(Reply::Now((Some((at, run.clone())), None)));
    }
    let view = ColdView::of(app);
    if view.is_empty() {
        return Ok(Reply::Now((None, None)));
    }
    // Only when somebody asks for runs that are over. Files are read from their newest
    // run on, so of several it is the newest one.
    Ok(Reply::later(move |files| {
        let sources = by_submit(&view, files, Some(&groups), None);
        let newest = Merge::new(Vec::new(), sources).next().transpose()?;
        Ok((newest.map(|(Reverse(place), _)| place), None))
    }))
}

fn first_with_place(app: &App, call: &FindExisting, arguments: &SerializedArguments) -> Existing {
    let work = &app.index().work;
    let pairs = pairs(arguments);
    let task = app.task_sym(&call.task);
    let key = task.and_then(|task| Some((task, work.key_of_places(task, &pairs)?)));
    let Some((task, (key, is_exact))) = key else {
        return (None, None);
    };
    let created = |run: &Id| {
        let stat = app.get::<Stat>(run)?;
        let status = stat.status.status();
        let is_wanted = call.statuses.is_empty() || call.statuses.contains(&status);
        let has_all = || {
            let place = app.get::<Place>(run);
            place.is_some_and(|place| pairs.iter().all(|pair| place.pairs.contains(pair)))
        };
        (is_wanted && (is_exact || has_all())).then_some(stat.created)
    };
    let from = call.after.clone().unwrap_or_else(Id::first);
    let mut runs = work
        .places
        .range((Bound::Excluded((task, key, from)), Bound::Unbounded))
        .take_while(|(of, with, _)| (*of, *with) == (task, key))
        .map(|(_, _, run)| run);
    let mut first: Option<(i64, &Id)> = None;
    let mut last = None;
    for run in runs.by_ref().take(PLACES) {
        let found = created(run).map(|at| (at, run));
        first = first.into_iter().chain(found).min();
        last = Some(run);
    }
    let next = last.filter(|_| runs.next().is_some());
    (first.map(|(at, run)| (at, run.clone())), next.cloned())
}

// ---------------------------------------------------------------------------
// The adapter
// ---------------------------------------------------------------------------

impl CellerOrchestrator {
    pub(crate) async fn page_of_runs(
        &self,
        filter: &RunFilter,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<RunRow, RunCursor>> {
        fill(size, after.cloned(), |after, size| {
            let filter = filter.clone();
            self.link.call(ListRuns {
                filter,
                after,
                size,
            })
        })
        .await
    }

    pub(crate) async fn how_many_runs(
        &self,
        filter: &RunFilter,
        most: u64,
    ) -> RustvelloResult<Count> {
        let filter = filter.clone();
        self.link.call(CountRuns { filter, most }).await
    }

    pub(crate) async fn how_many_by_status(
        &self,
        task: Option<&TaskId>,
        most: u64,
    ) -> RustvelloResult<Vec<(InvocationStatus, Count)>> {
        let task = task.cloned();
        self.link.call(StatusCounts { task, most }).await
    }

    pub(crate) async fn first_existing(
        &self,
        task: &TaskId,
        arguments: Option<&SerializedArguments>,
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Option<InvocationId>> {
        let mut first: Option<(i64, Id)> = None;
        let mut after = None;
        loop {
            let call = FindExisting {
                task: task.clone(),
                arguments: arguments.cloned(),
                statuses: statuses.to_vec(),
                after,
            };
            let (found, next) = self.link.call(call).await?;
            first = first.into_iter().chain(found).min();
            after = next;
            if after.is_none() {
                return Ok(first.map(|(_, run)| run.run()));
            }
        }
    }
}
