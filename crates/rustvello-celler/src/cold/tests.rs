//! Tests of the files of finished runs: a store with tiny files, with runs
//! leaving memory between any two calls, has to answer like one without.

// Every call has a function of the same shape, also one that cannot fail.
#![allow(clippy::unnecessary_wraps)]

use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use rustvello_celler_log::disk::Disk;
use rustvello_celler_log::folder::Kind as FileKind;
use rustvello_celler_log::sim::SimDisk;
use rustvello_celler_log::table::{Table, TableWriter};
use rustvello_celler_log::{seeds, Folder, Options};
use rustvello_core::broker::{Broker as _, DEFAULT_QUEUE};
use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::page::{Order, PageSize, RunsOf, TimeRange};
use rustvello_core::publication::{
    PublicationRoute, RuntimePublication as _, SubmissionPublication,
};
use rustvello_core::state_backend::{StateBackendCore, StateBackendQuery, StateBackendRunner};
use rustvello_core::suspension::SignalOutcome;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};
use rustvello_test_suite::whole::WholeState;
use tokio::task::JoinSet;

use super::keys::section;
use super::merge::{
    by_attempt, by_submit, by_time_down, page, List, Merge, Moment, Source, Submit,
};
use super::plan::{ColdSettings, Planner, Step};
use super::seal::{
    close_unfinished, cold_names, lowest_needed, rewrite_old, shipped, RewriteCursor, Shipment,
};
use super::write::LISTS;
use super::ColdView;
use crate::body::{sum, Files, There};
use crate::call::{mark_of, Call as _, Job, Reply};
use crate::calls::broker::CellerBroker;
use crate::calls::cold;
use crate::calls::publication::CellerPublication;
use crate::calls::removed::is_removed;
use crate::calls::runs::CellerStateBackend;
use crate::calls::store::{begin_alone, DropApp};
use crate::engine::Engine;
use crate::id::{time, Id, Sym};
use crate::keeper::clock::machine_clocks;
use crate::keeper::folder_store::FolderStore;
use crate::keeper::settings::StoreSettings;
use crate::link::{Door, Link, Wants};
use crate::row::InTables as _;
use crate::rows::cold::ColdFile;
use crate::rows::format::raise;
use crate::rows::made_up::begin_at_0;
use crate::rows::{CallKey, Carry, Hist, Run, St, Stat, FORMAT};
use crate::state::{Changes, State};
use crate::tx::{Times, Tx};

#[derive(Default)]
struct Shelf {
    bodies: RwLock<HashMap<u64, Vec<u8>>>,
    tables: RwLock<HashMap<String, Table>>,
}

impl Files for Shelf {
    fn there(&self, at: &There) -> RustvelloResult<Bytes> {
        let bodies = self.bodies.read().unwrap();
        let from = at.offset as usize;
        let bytes = bodies
            .get(&at.position)
            .and_then(|all| all.get(from..from + at.length as usize))
            .filter(|bytes| sum(bytes) == at.sum);
        bytes
            .map(Bytes::copy_from_slice)
            .ok_or_else(|| RustvelloError::payload_corrupt(format!("no text at {at:?}")))
    }
    fn blob(&self, _: &str) -> RustvelloResult<Option<Bytes>> {
        Ok(None)
    }
    fn has_blob(&self, _: &str) -> bool {
        false
    }
    fn cold(&self, name: &str) -> RustvelloResult<Option<Table>> {
        Ok(self.tables.read().unwrap().get(name).cloned())
    }
}

struct Inside {
    engine: Engine,
    position: u64,
    now: i64,
    folder: Folder,
    planner: Option<Planner>,
    shipment: Option<Shipment>,
    /// The state as the frames alone give it.
    copy: State,
    files_made: usize,
    files_dropped: usize,
}

/// A store whose finished runs leave memory after a few calls.
struct Store {
    inside: Mutex<Inside>,
    files: Arc<Shelf>,
}

const SECOND: i64 = 1_000_000;

fn tiny() -> ColdSettings {
    ColdSettings {
        after: Duration::from_secs(20),
        min_runs: 4,
        min_bytes: 1 << 20,
        max_runs: 9,
        max_bytes: 1 << 20,
        together: 3,
    }
}

fn planner(settings: ColdSettings, files: &Arc<Shelf>) -> Planner {
    let files: Arc<dyn Files> = Arc::<Shelf>::clone(files);
    Planner::with_files(settings, files)
}

impl Store {
    fn new(settings: Option<ColdSettings>) -> Arc<Self> {
        let disk = SimDisk::new(1);
        let (folder, _) =
            Folder::open(disk.boot(), Path::new("/store"), Options::default()).unwrap();
        let files = Arc::new(Shelf::default());
        let seen: Arc<dyn Files> = Arc::<Shelf>::clone(&files);
        Arc::new(Self {
            inside: Mutex::new(Inside {
                engine: Engine::new(State::default(), seen),
                position: 0,
                now: 1_700_000_000 * SECOND,
                folder,
                planner: settings.map(|settings| planner(settings, &files)),
                shipment: None,
                copy: State::default(),
                files_made: 0,
                files_dropped: 0,
            }),
            files,
        })
    }

    fn inside(&self) -> MutexGuard<'_, Inside> {
        self.inside.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn backend(self: &Arc<Self>) -> CellerStateBackend {
        CellerStateBackend::new(self.link())
    }

    fn link(self: &Arc<Self>) -> Link {
        let door: Arc<dyn Door> = Arc::<Self>::clone(self);
        Link::here(door, "app")
    }

    /// One frame.
    fn frame<T>(&self, inside: &mut Inside, work: impl FnOnce(&mut Engine) -> T) -> T {
        inside.position += 1;
        inside.now += SECOND;
        let now = Times {
            wall: inside.now,
            store: inside.now,
        };
        inside.engine.begin(Some(inside.position), now);
        let done = work(&mut inside.engine);
        let (drafted, signals) = inside.engine.end();
        if let Some(drafted) = drafted {
            let mut bodies = self.files.bodies.write().unwrap();
            bodies.insert(inside.position, drafted.bodies);
            inside.copy.apply(&drafted.changes).unwrap();
        }
        for name in signals.unnamed_cold {
            assert!(self.files.tables.write().unwrap().remove(&name).is_some());
            inside.files_dropped += 1;
        }
        done
    }

    /// What the keeper does between two frames, one small step of it.
    fn chore(&self, inside: &mut Inside, limit: usize) {
        if let Some(mut shipment) = inside.shipment.take() {
            let more = self.frame(inside, |engine| {
                engine
                    .upkeep(|tx| shipped(tx, &mut shipment, limit))
                    .unwrap()
            });
            if more {
                inside.shipment = Some(shipment);
            } else if let Some(planner) = &mut inside.planner {
                planner.done();
            }
            return;
        }
        let now = inside.now;
        let Some(planner) = &mut inside.planner else {
            return;
        };
        match planner.step(&inside.engine.state, now) {
            Step::Idle => inside.now += SECOND,
            Step::More => {}
            Step::Close => {
                self.frame(inside, |engine| engine.upkeep(close_unfinished))
                    .unwrap();
            }
            Step::Ready(plan) => {
                let name = plan.name().to_owned();
                let writer = TableWriter::new(inside.folder.new_file().unwrap());
                let (file, shipment) = plan.build(writer).unwrap();
                let folder = &mut inside.folder;
                folder
                    .adopt(file, FileKind::Cold, &name, Vec::new())
                    .unwrap();
                let file = folder.reader().open_file(FileKind::Cold, &name).unwrap();
                let table = Table::open(file).unwrap();
                self.files.tables.write().unwrap().insert(name, table);
                inside.shipment = Some(shipment);
                inside.files_made += 1;
            }
        }
    }

    fn chores(&self, steps: usize) {
        let mut inside = self.inside();
        for _ in 0..steps {
            self.chore(&mut inside, 40);
        }
    }

    /// Until a file is on every place and nothing names it yet.
    fn until_shipped(&self) {
        for _ in 0..1_000 {
            if self.inside().shipment.is_some() {
                return;
            }
            self.chores(1);
        }
        panic!("no file was made");
    }

    /// The process stops in the middle, and another one goes on.
    fn restart(&self, settings: ColdSettings) {
        let mut inside = self.inside();
        inside.shipment = None;
        inside.planner = Some(planner(settings, &self.files));
    }

    fn audit(&self) {
        let inside = self.inside();
        let state = &inside.engine.state;
        state.audit().unwrap();
        inside.copy.audit().unwrap();
        assert_eq!(state.recount(), state.hash());
        assert_eq!(inside.copy.hash(), state.hash());
    }

    /// Finished runs in files.
    fn in_files(&self) -> u32 {
        let inside = self.inside();
        let Some(app) = inside.engine.state.app(1) else {
            return 0;
        };
        ColdView::of(app)
            .files
            .values()
            .map(|file| file.states)
            .sum()
    }

    fn is_live(&self, id: &str) -> bool {
        let inside = self.inside();
        let app = inside.engine.state.app(1);
        app.is_some_and(|app| app.has::<Run>(&Id::new(id)))
    }
}

#[async_trait]
impl Door for Store {
    fn submit(&self, mut job: Box<dyn Job>) {
        let mut inside = self.inside();
        self.frame(&mut inside, |engine| engine.run(&mut *job))
            .unwrap();
        drop(inside);
        job.finish();
    }
    fn files(&self) -> Arc<dyn Files> {
        Arc::<Shelf>::clone(&self.files)
    }
    fn store_id(&self) -> Arc<str> {
        Arc::from("test")
    }
    fn work_seen(&self) -> u64 {
        0
    }
    async fn wait(&self, _: u64, _: &Wants, _: Duration) {}
    async fn put_blob(&self, _: &str, _: Bytes) -> RustvelloResult<()> {
        Ok(())
    }
}

// The orchestrator's side of a run, as short as it can be.

crate::call! {
    Write SetStat { run: Id, task: TaskId, call: CallDTO, status: u8, purge: bool } -> () = set_stat
}

fn set_stat(call: &SetStat, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    cold::wake(tx, &call.run)?;
    let task = tx.task(&call.task)?;
    let now = tx.now();
    let old = tx.get::<Stat>(&call.run);
    tx.put(Stat {
        id: call.run.clone(),
        status: St(call.status),
        since: now,
        runner: Some(Id::new("worker-1")),
        task,
        call: CallKey::new(task, &call.call.call_id).short(),
        retries: 1,
        purge_at: call.purge.then_some(now),
        held: now,
        start: 0,
        created: old.map_or(now, |old| old.created),
        args: None,
    })
}

crate::call! {
    Write DropStat { run: Id } -> () = drop_stat
}

fn drop_stat(call: &DropStat, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    if !cold::forget_status(tx, &call.run)? {
        tx.delete::<Stat>(&call.run)?;
    }
    Ok(())
}

crate::call! {
    Write DropStats {} -> () = drop_stats
}

fn drop_stats(_: &DropStats, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let ids: Vec<Id> = tx.app().all::<Stat>().map(|stat| stat.id).collect();
    for id in &ids {
        tx.delete::<Stat>(id)?;
    }
    let mut room = usize::MAX;
    cold::clear_status(tx, &mut room)
}

crate::call! {
    Read StatsOf { runs: Vec<Id> } -> Vec<(Id, u8, i64, u32)> = stats_of
}

type Shown = Vec<(Id, u8, i64, u32)>;

fn stats_of(call: &StatsOf, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Shown>> {
    let mut found: Vec<Stat> = call.runs.iter().filter_map(|id| tx.get(id)).collect();
    Ok(cold::stats(tx, call.runs.clone(), move |cold| {
        found.extend(cold);
        found.sort_by(|a, b| a.id.cmp(&b.id));
        let shown = |stat: Stat| (stat.id, stat.status.0, stat.since, stat.retries);
        Ok(found.into_iter().map(shown).collect())
    }))
}

crate::call! {
    Read StatOf { run: Id } -> Option<(u8, i64)> = stat_of
}

fn stat_of(call: &StatOf, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Option<(u8, i64)>>> {
    let shown = |stat: Stat| (stat.status.0, stat.since);
    if let Some(stat) = tx.get::<Stat>(&call.run) {
        return Ok(Reply::Now(Some(shown(stat))));
    }
    Ok(cold::later(tx, &call.run, move |run, _| {
        Ok(run.and_then(super::ColdRun::stat).map(shown))
    }))
}

crate::call! {
    Read ByTask {
        task: Option<TaskId>,
        statuses: Vec<u8>,
        before: Option<Submit>,
        take: usize,
    } -> Listed = list_tasks
}

crate::call! {
    Read ByCall {
        task: TaskId,
        call: CallDTO,
        before: Option<Submit>,
        take: usize,
    } -> Listed = list_calls
}

/// The runs of a page, and where the next one begins.
type Listed = (Vec<Id>, Option<Submit>);

fn list_tasks(call: &ByTask, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Listed>> {
    let app = tx.app();
    let statuses: Vec<St> = call.statuses.iter().map(|n| St(*n)).collect();
    let task = call
        .task
        .as_ref()
        .map(|task| app.task_sym(task).unwrap_or(Sym(0)));
    let pairs = cold::pairs(app, task, &statuses);
    let mut live: Vec<_> = (app.index().base.by_submit.iter())
        .map(|(task, status, at, id)| (Reverse((*at, id.clone())), (*task, *status)))
        .filter(|(_, pair)| pairs.contains(pair))
        .filter(|(at, _)| call.before.as_ref().is_none_or(|before| at.0 < *before))
        .collect();
    live.sort();
    let (view, before, take) = (ColdView::of(app), call.before.clone(), call.take);
    Ok(Reply::later(move |files| {
        let sources = by_submit(&view, files, Some(&pairs), before.as_ref());
        listed(live, sources, take)
    }))
}

fn list_calls(call: &ByCall, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Listed>> {
    let app = tx.app();
    let Some(task) = app.task_sym(&call.task) else {
        return Ok(Reply::Now((Vec::new(), None)));
    };
    let short = CallKey::new(task, &call.call.call_id).short();
    let mut live: Vec<_> = (app.index().base.by_call)
        .range((short, i64::MIN, Id::first())..)
        .take_while(|key| key.0 == short)
        .map(|(_, at, id)| (Reverse((*at, id.clone())), Bytes::new()))
        .filter(|(at, _)| call.before.as_ref().is_none_or(|before| at.0 < *before))
        .collect();
    live.sort();
    let (view, before, take) = (ColdView::of(app), call.before.clone(), call.take);
    Ok(Reply::later(move |files| {
        let list = List::call(short);
        let sources = list.sources_down(&view, files, before.as_ref());
        listed(live, sources, take)
    }))
}

fn listed<V>(
    live: Vec<(Reverse<Submit>, V)>,
    sources: Vec<Source<'_, Reverse<Submit>, V>>,
    take: usize,
) -> RustvelloResult<Listed> {
    let page = page(Merge::new(live, sources), 0, take)?;
    let ids = page.items.into_iter().map(|(Reverse((_, id)), _)| id);
    Ok((ids.collect(), page.more_after.map(|Reverse(at)| at)))
}

crate::call! {
    /// The history of all runs, or what a worker began to run; the newest first.
    Read Moments { worker: Option<Id>, before: Option<Moment>, take: usize } -> Told = moments
}

/// The entries of a page, and where the next one begins.
type Told = (Vec<Moment>, Option<Moment>);

fn moments(call: &Moments, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Told>> {
    let base = &tx.app().index().base;
    let times = (dice_time(2) as i64, dice_time(8) as i64);
    let mut live: Vec<(Reverse<Moment>, Option<Hist>)> = match &call.worker {
        Some(worker) => (base.attempts.iter())
            .filter(|key| key.0 == *worker)
            .map(|(_, at, seq, run)| (Reverse((*at, *seq, run.clone())), None))
            .collect(),
        None => (base.history.iter())
            .filter(|key| (times.0..=times.1).contains(&key.0))
            .map(|key| (Reverse(key.clone()), None))
            .collect(),
    };
    live.retain(|(at, _)| call.before.as_ref().is_none_or(|before| at.0 < *before));
    live.sort_by(|a, b| a.0.cmp(&b.0));
    let view = ColdView::of(tx.app());
    let Moments {
        worker,
        before,
        take,
    } = call.clone();
    Ok(Reply::later(move |files| {
        let before = before.as_ref();
        let sources = match &worker {
            Some(worker) => by_attempt(&view, files, worker, before),
            None => by_time_down(&view, files, times, before),
        };
        let page = page(Merge::new(live, sources), 0, take)?;
        let told = page.items.into_iter().map(|(Reverse(key), row)| {
            let is_its = |row: Hist| (row.when(), row.seq, row.run) == key;
            assert!(row.is_none_or(is_its), "another row stands at {key:?}");
            key
        });
        Ok((told.collect(), page.more_after.map(|Reverse(at)| at)))
    }))
}

crate::call! {
    Read Due { until: i64, take: usize } -> Vec<Id> = due
}

fn due(call: &Due, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Vec<Id>>> {
    let live = (tx.app().index().base.to_purge.iter())
        .take_while(|key| key.0 <= call.until)
        .take(call.take)
        .cloned()
        .collect();
    Ok(cold::due(tx, live, call.until, call.take, Ok))
}

crate::call! {
    Read Counted {} -> Vec<(u32, u8, u64)> = counted
}

fn counted(_: &Counted, tx: &mut Tx<'_>) -> RustvelloResult<Vec<(u32, u8, u64)>> {
    let app = tx.app();
    let live = &app.index().base.task_status;
    let of = |pair: &(Sym, St)| {
        live.get(pair).copied().unwrap_or(0) + cold::counts(app).get(pair).copied().unwrap_or(0)
    };
    let pairs = cold::pairs(app, None, &[]);
    Ok(pairs
        .iter()
        .map(|pair| (pair.0 .0, pair.1 .0, of(pair)))
        .collect())
}

/// Numbers that look random and are the same in every run.
struct Dice(u64);

impl Dice {
    fn next(&mut self, below: u64) -> u64 {
        self.0 = (self.0)
            .wrapping_mul(0x5851_f42d_4c95_7f2d)
            .wrapping_add(0x1405_7b7e_f767_814f);
        (self.0 >> 33) % below
    }
}

fn task(n: u64) -> TaskId {
    TaskId::new("shop", format!("task_{n}"))
}

fn call_of(n: u64) -> CallDTO {
    let mut arguments = SerializedArguments::new();
    let text = if n.is_multiple_of(2) {
        "x".repeat(60)
    } else {
        String::new()
    };
    arguments.insert("n", format!("{n}{text}"));
    CallDTO::new(task(n % 3), arguments)
}

/// Which names the runs have. With uuids alone the keys of a file are shorter.
#[derive(Debug, Clone, Copy)]
enum Names {
    Uuids,
    Texts,
    Both,
}

const RUNS: u64 = 40;

fn name(names: Names, n: u64) -> InvocationId {
    let uuid = uuid::Uuid::from_u128(
        u128::from(n + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835),
    );
    InvocationId::from_string(match names {
        Names::Uuids => uuid.to_string(),
        Names::Texts => format!("run-{n}"),
        Names::Both if n.is_multiple_of(3) => format!("{n}-run"),
        Names::Both => uuid.to_string(),
    })
}

fn payload(n: u64) -> Payload {
    Payload::inline(format!(
        "{n}{}",
        " ".repeat(if n.is_multiple_of(2) { 50 } else { 0 })
    ))
}

/// The answer of a call as text, so that errors are compared too.
/// All lines of a list, in pages of `$size`.
macro_rules! pages {
    ($size:expr, |$after:ident, $page_size:ident| $page:expr) => {{
        let $page_size = PageSize::new($size);
        let (mut lines, mut next) = (Vec::new(), None);
        loop {
            let $after = next.as_ref();
            match $page.await {
                Ok(page) => {
                    lines.extend(page.items);
                    next = page.next;
                    if next.is_none() {
                        break Ok(lines);
                    }
                }
                Err(error) => break Err::<_, RustvelloError>(error),
            }
        }
    }};
}

fn said<T: std::fmt::Debug>(answer: RustvelloResult<T>) -> String {
    format!("{answer:?}")
}

struct Player {
    link: Link,
    backend: CellerStateBackend,
    names: Names,
}

impl Player {
    fn new(store: &Arc<Store>, names: Names) -> Self {
        Self {
            link: store.link(),
            backend: store.backend(),
            names,
        }
    }

    /// One call of a random kind. Two players with the same dice do the same.
    async fn play(&self, dice: &mut Dice) -> String {
        let backend = &self.backend;
        let n = dice.next(RUNS);
        let id = name(self.names, n);
        let run = Id::from(&id);
        let flow = WorkflowIdentity::root(name(self.names, n % 5), task(n % 2));
        let worker = format!("worker-{}", dice.next(3));
        let wall = || i64::try_from(dice_time(n)).unwrap();
        match dice.next(40) {
            0..=8 => {
                let call = call_of(n % 7);
                let mut dto = InvocationDTO::new(id, call.task_id.clone(), call.call_id.clone());
                // Both stores hear the same time.
                dto.created_at = time(wall());
                dto.updated_at = dto.created_at;
                if !n.is_multiple_of(4) {
                    dto.parent_invocation_id = Some(name(self.names, n / 4));
                    dto.workflow = Some(flow);
                }
                said(backend.upsert_invocation(&dto, &call).await)
            }
            9..=18 => {
                let call = call_of(n % 7);
                let status = [11, 11, 12, 14, 7][dice.next(5) as usize];
                let task = call.task_id.clone();
                let purge = status != 7 && !n.is_multiple_of(3);
                said(
                    self.link
                        .call(SetStat {
                            run,
                            task,
                            call,
                            status,
                            purge,
                        })
                        .await,
                )
            }
            19..=21 => said(backend.store_result(&id, &payload(n)).await),
            22 => {
                let error = TaskError {
                    error_type: "E".into(),
                    message: "m".repeat(n as usize),
                    traceback: None,
                };
                said(backend.store_error(&id, &error).await)
            }
            23..=26 => {
                let record = InvocationStatusRecord {
                    status: InvocationStatus::Running,
                    runner_id: Some(RunnerId::from_string(worker)),
                    timestamp: time(wall()),
                };
                said(
                    backend
                        .add_history(&InvocationHistory::new(id, record, None))
                        .await,
                )
            }
            27 => {
                let carry = (dice.next(3) > 0).then(|| payload(n));
                said(backend.set_retry_carry(&id, carry.as_ref()).await)
            }
            28 | 29 => said(backend.store_workflow_run(&flow).await),
            30 => {
                let key = format!("key-{}", dice.next(3));
                said(
                    backend
                        .set_workflow_data(&flow.workflow_id, &key, &payload(n))
                        .await,
                )
            }
            31 => {
                let (old, new) = (payload(dice.next(4)), payload(n));
                let guard = ("key-1", &old);
                let flow = &flow.workflow_id;
                said(
                    backend
                        .set_workflow_data_if(flow, guard, "key-1", &new)
                        .await,
                )
            }
            32 => said(
                backend
                    .set_workflow_data(&flow.workflow_id, "key-0", &payload(n))
                    .await,
            ),
            33 | 34 => said(backend.purge_invocation(&id).await),
            35 | 36 => said(self.link.call(DropStat { run }).await),
            37 => {
                // Both parts, as the retention does it.
                self.link.call(DropStat { run }).await.unwrap();
                said(backend.purge_invocation(&id).await)
            }
            38 => match dice.next(30) {
                0 => said(backend.purge().await),
                1 => said(self.link.call(DropStats {}).await),
                _ => String::new(),
            },
            _ => {
                let owner = RunnerId::from_string("worker-1");
                let result = payload(n);
                said(backend.store_result_for_runner(&id, &result, &owner).await)
            }
        }
    }

    /// Everything that can be asked, or one in `rare` of it.
    async fn ask(&self, dice: &mut Dice, rare: u64) -> Vec<String> {
        let backend = &self.backend;
        let mut said_all = Vec::new();
        macro_rules! note {
            ($what:expr) => {
                if dice.next(rare) == 0 {
                    said_all.push(format!("line {}: {}", line!(), $what));
                }
            };
        }
        let ids: Vec<InvocationId> = (0..RUNS).map(|n| name(self.names, n)).collect();
        for id in &ids {
            let run = Id::from(id);
            note!(said(self.link.call(StatOf { run }).await));
            note!(said(backend.get_invocation(id).await));
            note!(said(backend.get_result(id).await));
            note!(said(backend.get_error(id).await));
            note!(said(backend.get_history(id).await));
            note!(said(backend.get_retry_carry(id).await));
            note!(said(backend.get_child_invocations(id).await));
        }
        for n in 0..7 {
            let call = call_of(n);
            note!(said(
                backend
                    .get_call(&call.call_id)
                    .await
                    .map(|call| call.serialized_arguments)
            ));
            if dice.next(rare) > 0 {
                continue;
            }
            let mut before = None;
            for take in [1, 2, 100] {
                let ask = ByCall {
                    task: call.task_id.clone(),
                    call: call.clone(),
                    before,
                    take,
                };
                let answer = self.link.call(ask).await.unwrap();
                said_all.push(format!("runs of a call: {answer:?}"));
                before = answer.1;
                if before.is_none() {
                    break;
                }
            }
        }
        for id in ids.iter().take(5) {
            note!(said(backend.get_workflow_invocations(id).await));
            for of in [RunsOf::Workflow(id.clone()), RunsOf::Parent(id.clone())] {
                let of = &of;
                let runs = pages!(3, |after, size| backend.list_related(of, after, size));
                note!(said(runs));
                note!(said(backend.count_related(of, 4).await));
            }
            for key in ["key-0", "key-1", "key-2"] {
                note!(said(backend.get_workflow_data(id, key).await));
            }
        }
        note!(said(backend.get_all_workflow_types().await));
        for task in [task(0), task(1), task(9)] {
            note!(said(backend.count_runs_of_type(&task, 4).await));
            let runs = pages!(2, |after, size| backend
                .list_workflow_runs(&task, after, size));
            note!(said(runs));
        }
        for worker in ["worker-0", "worker-1", "worker-2", "worker-9"] {
            let attempts = pages!(3, |after, size| backend.list_attempts(worker, after, size));
            note!(said(attempts));
            note!(said(backend.count_attempts(worker, 4).await));
            note!(said(backend.runner_is_referenced(worker).await));
        }
        let (start, end) = (time(dice_time(5) as i64), time(dice_time(30) as i64));
        for order in [Order::OldestFirst, Order::NewestFirst] {
            let range = TimeRange::new(start, end);
            let lines = pages!(4, |after, size| backend
                .history_page(range, after, size, order));
            note!(said(lines));
        }
        note!(said(
            self.link
                .call(StatsOf {
                    runs: ids.iter().map(Id::from).collect()
                })
                .await
        ));
        note!(said(self.link.call(Counted {}).await));
        for (task, statuses) in [
            (None, vec![]),
            (None, vec![11, 7]),
            (Some(task(1)), vec![]),
            (Some(task(1)), vec![12]),
            (Some(task(9)), vec![]),
        ] {
            if dice.next(rare) > 0 {
                continue;
            }
            let mut before = None;
            for take in [3, 3, 100] {
                let (task, statuses) = (task.clone(), statuses.clone());
                let ask = ByTask {
                    task,
                    statuses,
                    before,
                    take,
                };
                let answer = self.link.call(ask).await.unwrap();
                said_all.push(format!("a page: {answer:?}"));
                before = answer.1;
                if before.is_none() {
                    break;
                }
            }
        }
        for worker in [None, Some("worker-0"), Some("worker-1"), Some("worker-9")] {
            if dice.next(rare) > 0 {
                continue;
            }
            let mut before = None;
            for take in [2, 5, 100] {
                let ask = Moments {
                    worker: worker.map(Id::new),
                    before,
                    take,
                };
                let answer = self.link.call(ask).await.unwrap();
                // The number of an entry is not said: moving runs to files takes some.
                let shown: Vec<_> = answer.0.iter().map(|(at, _, run)| (at, run)).collect();
                let more = answer.1.is_some();
                said_all.push(format!("moments of {worker:?}: {shown:?}, more: {more}"));
                before = answer.1;
                if before.is_none() {
                    break;
                }
            }
        }
        for take in [1, 5, 100] {
            for until in [1_700_000_300 * SECOND, i64::MAX] {
                note!(said(self.link.call(Due { until, take }).await));
            }
        }
        said_all
    }
}

fn dice_time(n: u64) -> u64 {
    1_700_000_000_000_000 + n % 11 * 1_000_000
}

/// The same random calls against a store with tiny files and one without.
#[derive(Debug, Clone, Copy)]
struct Game {
    seed: u64,
    names: Names,
    steps: u64,
    /// After so many steps there are questions, one in `rare` of all.
    every: u64,
    rare: u64,
}

/// What two stores answer differently, and how many files one of them made and
/// dropped.
fn play(game: Game) -> (Vec<String>, usize, usize) {
    let Game { seed, names, .. } = game;
    let mut found = Vec::new();
    let (with, without) = (Store::new(Some(tiny())), Store::new(None));
    let (a, b) = (Player::new(&with, names), Player::new(&without, names));
    let (mut dice_a, mut dice_b) = (Dice(seed), Dice(seed));
    let mut chores = Dice(seed ^ 0xffff);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        for step in 1..=game.steps {
            let (left, right) = (a.play(&mut dice_a).await, b.play(&mut dice_b).await);
            if left != right {
                found.push(format!("step {step}: {left} | {right}"));
                return;
            }
            {
                let mut inside = with.inside();
                for _ in 0..chores.next(4) {
                    let limit = 1 + chores.next(30) as usize;
                    with.chore(&mut inside, limit);
                }
                // Both stores have the same clock.
                without.inside().now = inside.now;
            }
            if chores.next(150) == 0 {
                with.restart(tiny());
            }
            if step.is_multiple_of(game.every) {
                let left = a.ask(&mut dice_a, game.rare).await;
                let right = b.ask(&mut dice_b, game.rare).await;
                let other = left
                    .iter()
                    .zip(&right)
                    .filter(|(left, right)| left != right);
                found.extend(other.map(|(left, right)| format!("step {step}: {left} | {right}")));
                if !found.is_empty() {
                    return;
                }
                without.inside().now = with.inside().now;
                with.audit();
            }
        }
    });
    let inside = with.inside();
    let mut names = cold_names(&inside.engine.state);
    names.sort();
    let mut there: Vec<String> = with.files.tables.read().unwrap().keys().cloned().collect();
    there.sort();
    // A file that was built but not named yet, or whose process stopped, is
    // the business of the keeper.
    there.retain(|name| names.contains(name));
    assert_eq!(names, there);
    (found, inside.files_made, inside.files_dropped)
}

/// Each of 0, 7 and 100 has other names.
fn names_of(seed: u64) -> Names {
    [Names::Uuids, Names::Texts, Names::Both][(seed / 7 % 3) as usize]
}

fn play_all(seeds: &[u64], game: impl Fn(u64) -> Game + Sync) {
    let files = seeds::play(seeds, |seed| {
        let (found, made, dropped) = play(game(seed));
        let short = |found: &String| found.chars().take(1_500).collect::<String>();
        let found: Vec<String> = found.iter().take(8).map(short).collect();
        let found = found.join("\n");
        assert!(found.is_empty(), "with files | without:\n{found}");
        (made, dropped)
    });
    let made: usize = files.iter().map(|(made, _)| made).sum();
    let dropped: usize = files.iter().map(|(_, dropped)| dropped).sum();
    assert!(made >= 3 * seeds.len(), "only {made} files");
    assert!(dropped >= seeds.len(), "only {dropped} files went away");
}

/// Rule 22: whether a run is in memory or in a file, every answer is the same.
#[test]
fn a_run_in_a_file_answers_like_a_live_one() {
    play_all(&seeds::and_new([0, 100, 7]), |seed| Game {
        seed,
        names: names_of(seed),
        steps: 300,
        every: 20,
        rare: 15,
    });
}

#[test]
#[ignore = "takes minutes"]
fn a_run_in_a_file_answers_like_a_live_one_for_many_seeds() {
    play_all(&seeds::only_new(30), |seed| Game {
        seed,
        names: names_of(seed),
        steps: 600,
        every: 40,
        rare: 1,
    });
}

/// A store with `runs` finished runs, all older than the pause.
async fn finished(store: &Arc<Store>, runs: u64) {
    finish(store, 0..runs).await;
}

async fn finish_one(backend: &CellerStateBackend, link: &Link, n: u64) {
    let call = call_of(n);
    let id = InvocationId::from_string(format!("run-{n:03}"));
    let run = InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone());
    backend.upsert_invocation(&run, &call).await.unwrap();
    backend.store_result(&id, &payload(2 * n)).await.unwrap();
    let (run, task) = (Id::from(&id), call.task_id.clone());
    let purge = true;
    link.call(SetStat {
        run,
        task,
        call,
        status: 11,
        purge,
    })
    .await
    .unwrap();
}

async fn finish(store: &Arc<Store>, runs: std::ops::Range<u64>) {
    let (backend, link) = (store.backend(), store.link());
    for n in runs {
        finish_one(&backend, &link, n).await;
    }
    store.inside().now += 100 * SECOND;
}

#[tokio::test]
async fn finished_runs_leave_memory_and_their_files_go_with_the_last_one() {
    let store = Store::new(Some(tiny()));
    finished(&store, 18).await;
    store.chores(100);
    assert_eq!(store.in_files(), 18);
    assert_eq!(store.inside().files_made, 2);
    {
        let inside = store.inside();
        let sizes = inside.engine.state.app(1).unwrap().sizes();
        for (table, rows) in sizes {
            let live = ["runs", "stats", "calls", "history", "results"].contains(&table);
            assert!(!live || rows == 0, "{rows} rows in {table}");
        }
    }
    let backend = store.backend();
    for n in 0..18 {
        let run = InvocationId::from_string(format!("run-{n:03}"));
        assert!(backend.get_result(&run).await.unwrap().is_some());
        store
            .link()
            .call(DropStat {
                run: Id::from(&run),
            })
            .await
            .unwrap();
        assert!(
            backend.get_invocation(&run).await.is_ok(),
            "the state part stays"
        );
        backend.purge_invocation(&run).await.unwrap();
        assert!(backend.get_invocation(&run).await.is_err());
        // A purge asks for no rows again.
        assert!(!store.is_live(run.as_str()));
    }
    assert_eq!(store.inside().files_dropped, 2);
    assert!(cold_names(&store.inside().engine.state).is_empty());
    store.audit();
}

#[tokio::test]
async fn many_small_files_become_one_without_the_runs_that_were_removed() {
    let store = Store::new(Some(ColdSettings {
        together: 100,
        ..tiny()
    }));
    finished(&store, 45).await;
    store.chores(300);
    let files = |store: &Store| {
        let inside = store.inside();
        ColdView::of(inside.engine.state.app(1).unwrap())
            .files
            .len()
    };
    assert_eq!((store.in_files(), files(&store)), (45, 5));
    let backend = store.backend();
    let id = |n: u64| InvocationId::from_string(format!("run-{n:03}"));
    for n in (0..45).step_by(3) {
        backend.purge_invocation(&id(n)).await.unwrap();
        if n % 2 == 0 {
            let run = Id::from(&id(n));
            store.link().call(DropStat { run }).await.unwrap();
        }
    }
    // Some more go while the new file is being written.
    store.restart(tiny());
    store.until_shipped();
    for n in [1, 4, 7] {
        backend.purge_invocation(&id(n)).await.unwrap();
    }
    store.chores(100);
    assert!(files(&store) < 5);
    assert_eq!(store.in_files(), 27);
    for n in 0..45 {
        let gone = n % 3 == 0 || [1, 4, 7].contains(&n);
        let result = backend.get_result(&id(n)).await.unwrap();
        assert_eq!(result, (!gone).then(|| payload(2 * n)), "run {n}");
        let status = store
            .link()
            .call(StatOf {
                run: Id::from(&id(n)),
            })
            .await
            .unwrap();
        assert_eq!(status.is_some(), n % 6 > 0, "run {n}");
    }
    store.audit();
}

/// The formats of all files, and the numbers that stand with the rows in them.
fn shapes(store: &Store) -> (BTreeSet<u32>, BTreeSet<u8>) {
    let (mut formats, mut numbers) = (BTreeSet::new(), BTreeSet::new());
    for table in store.files.tables.read().unwrap().values() {
        formats.insert(u32::from_le_bytes(table.note().try_into().unwrap()));
        for run in table.range(section::RUNS, &[], &[]) {
            numbers.extend(Changes(&run.unwrap().1).map(|row| row.unwrap().table));
        }
        for list in LISTS.into_iter().filter(|list| section::has_rows(*list)) {
            let entries = table.range(list, &[], &[]);
            numbers.extend(entries.map(|entry| entry.unwrap().1[4]));
        }
    }
    (formats, numbers)
}

/// Rule 26: files of an older format are read next to new ones, and when files are put
/// together their rows get the newest shape that the store has. The older format is a
/// made-up one ([`crate::rows::made_up`]).
#[tokio::test]
async fn files_of_two_formats_are_read_and_become_one() {
    let store = Store::new(Some(ColdSettings {
        together: 100,
        ..tiny()
    }));
    {
        let mut inside = store.inside();
        inside.engine.state.apply(&begin_at_0()).unwrap();
        inside.copy.apply(&begin_at_0()).unwrap();
    }
    let (backend, link) = (store.backend(), store.link());
    let id = |n: u64| InvocationId::from_string(format!("run-{n:03}"));
    let worker = "worker-0";
    let fill = async |runs: std::ops::Range<u64>| {
        finish(&store, runs.clone()).await;
        for n in runs {
            let began = InvocationStatusRecord {
                status: InvocationStatus::Running,
                runner_id: Some(RunnerId::from_string(worker)),
                timestamp: time(dice_time(n) as i64),
            };
            let entry = InvocationHistory::new(id(n), began, None);
            backend.add_history(&entry).await.unwrap();
            let carry = payload(n);
            backend.set_retry_carry(&id(n), Some(&carry)).await.unwrap();
        }
        store.chores(100);
    };
    let shown = async |runs: std::ops::Range<u64>| {
        let mut shown = Vec::new();
        for n in runs {
            shown.push(said(backend.get_history(&id(n)).await));
            shown.push(said(backend.get_retry_carry(&id(n)).await));
            let run = Id::from(&id(n));
            shown.push(said(link.call(StatOf { run }).await));
        }
        shown
    };
    let began = async || {
        let ask = Moments {
            worker: Some(Id::new(worker)),
            before: None,
            take: 100,
        };
        link.call(ask).await.unwrap().0
    };

    fill(0..9).await;
    let first = (shown(0..9).await, began().await);
    fill(9..18).await;
    let (old, new) = ([250, 251, 252], [Stat::TABLE, Hist::TABLE, Carry::TABLE]);
    let (formats, numbers) = shapes(&store);
    assert_eq!((store.in_files(), formats), (18, BTreeSet::from([0])));
    assert!(old.iter().all(|n| numbers.contains(n)), "{numbers:?}");
    assert!(!new.iter().any(|n| numbers.contains(n)), "{numbers:?}");

    store
        .frame(&mut store.inside(), |engine| {
            engine.upkeep(|tx| raise(tx, 1))
        })
        .unwrap();
    fill(18..27).await;
    let (formats, numbers) = shapes(&store);
    assert_eq!((store.in_files(), formats), (27, BTreeSet::from([0, 1])));
    assert!(old.iter().chain(&new).all(|n| numbers.contains(n)));
    assert_eq!(shown(0..9).await, first.0);
    let all = began().await;
    assert_eq!(all.len(), 27);
    assert!(first.1.iter().all(|moment| all.contains(moment)));

    // One comes back, and the others move into one file.
    backend.store_result(&id(3), &payload(99)).await.unwrap();
    assert!(store.is_live("run-003"));
    store.audit();
    store.restart(tiny());
    store.chores(300);
    let (formats, numbers) = shapes(&store);
    assert_eq!((store.in_files(), formats), (26, BTreeSet::from([1])));
    assert!(!old.iter().any(|n| numbers.contains(n)), "{numbers:?}");
    assert_eq!(shown(0..9).await, first.0);
    assert_eq!(began().await, all);
    store.audit();
}

#[tokio::test]
async fn a_file_of_a_newer_format_says_what_to_do() {
    let store = Store::new(Some(tiny()));
    finished(&store, 4).await;
    store
        .frame(&mut store.inside(), |engine| {
            engine.upkeep(|tx| raise(tx, FORMAT + 1))
        })
        .unwrap();
    store.chores(100);
    assert_eq!(store.in_files(), 4);
    let run = InvocationId::from_string("run-001");
    let error = store.backend().get_result(&run).await.unwrap_err();
    let error = error.to_string();
    let format = format!("format {}", FORMAT + 1);
    assert!(
        error.contains(&format) && error.contains("start the newer version"),
        "{error}"
    );
}

#[tokio::test]
async fn a_change_makes_a_run_live_again() {
    let store = Store::new(Some(tiny()));
    finished(&store, 6).await;
    store.chores(100);
    assert_eq!(store.in_files(), 6);
    let run = InvocationId::from_string("run-002");
    let backend = store.backend();
    assert_eq!(backend.get_result(&run).await.unwrap(), Some(payload(4)));
    assert!(!store.is_live("run-002"), "a read changes nothing");
    backend
        .set_retry_carry(&run, Some(&payload(1)))
        .await
        .unwrap();
    assert!(store.is_live("run-002"));
    assert_eq!(store.in_files(), 5);
    assert_eq!(backend.get_result(&run).await.unwrap(), Some(payload(4)));
    assert_eq!(
        backend.get_retry_carry(&run).await.unwrap(),
        Some(payload(1))
    );
    store.audit();
}

/// A run that changes after its rows were copied stays as it is now.
#[tokio::test]
async fn a_run_that_changed_meanwhile_is_not_taken_over() {
    let store = Store::new(Some(tiny()));
    finished(&store, 6).await;
    store.until_shipped();
    let backend = store.backend();
    let run = InvocationId::from_string("run-003");
    backend.store_result(&run, &payload(99)).await.unwrap();
    store.chores(100);
    assert_eq!(store.in_files(), 5);
    assert!(store.is_live("run-003"));
    assert_eq!(backend.get_result(&run).await.unwrap(), Some(payload(99)));
    store.audit();
}

/// A process that stops while a file takes over runs leaves every run in one place.
#[tokio::test]
async fn a_file_left_half_taken_over_is_closed_and_used() {
    let store = Store::new(Some(tiny()));
    finished(&store, 8).await;
    for _ in 0..1_000 {
        if store.in_files() > 0 {
            break;
        }
        store.chore(&mut store.inside(), 12);
    }
    let taken = store.in_files();
    assert!(taken < 8, "{taken} runs in one step");
    store.restart(tiny());
    for n in 0..8 {
        let run = InvocationId::from_string(format!("run-{n:03}"));
        assert_eq!(
            store.backend().get_result(&run).await.unwrap(),
            Some(payload(2 * n))
        );
    }
    store.chores(200);
    assert_eq!(store.in_files(), 8);
    let inside = store.inside();
    let view = ColdView::of(inside.engine.state.app(1).unwrap());
    let closed = |file: &Arc<ColdFile>| file.closed;
    assert!(view.files.values().all(closed));
}

/// A run that something in memory still points to does not leave it.
#[tokio::test]
async fn a_run_that_somebody_needs_stays_live() {
    use crate::rows::work::Wait;
    let store = Store::new(Some(tiny()));
    finished(&store, 10).await;
    {
        let mut inside = store.inside();
        store
            .frame(&mut inside, |engine| {
                engine.upkeep(|tx| {
                    tx.enter_no(1);
                    tx.put(Wait {
                        on: Id::new("run-001"),
                        waiter: Id::new("someone"),
                    })
                })
            })
            .unwrap();
    }
    // A child stays with its parent that runs, and so does a member of a workflow.
    let (backend, link) = (store.backend(), store.link());
    let parent = InvocationId::from_string("run-000");
    let call = call_of(0);
    let task = call.task_id.clone();
    let mut child = InvocationDTO::new(
        InvocationId::from_string("run-005"),
        task.clone(),
        call.call_id.clone(),
    );
    child.parent_invocation_id = Some(parent.clone());
    backend.upsert_invocation(&child, &call).await.unwrap();
    let (run, purge) = (Id::from(&parent), false);
    link.call(SetStat {
        run,
        task,
        call,
        status: 7,
        purge,
    })
    .await
    .unwrap();
    store.chores(200);
    for (id, live) in [
        ("run-000", true),
        ("run-001", true),
        ("run-002", false),
        ("run-005", true),
    ] {
        assert_eq!(store.is_live(id), live, "{id}");
    }
}

/// Texts of old runs do not keep the old files of the log.
#[tokio::test]
async fn old_texts_move_to_the_end_of_the_log() {
    let store = Store::new(Some(tiny()));
    finished(&store, 16).await;
    store.chores(100);
    assert!(store.in_files() > 0);
    // Now positions are far away from the first ones.
    store.inside().position += 5_000;
    finished(&store, 18).await;
    let below = 4_096;
    let mut cursor = RewriteCursor::default();
    for round in 0.. {
        assert!(round < 10_000, "it never ends");
        let mut inside = store.inside();
        assert!(lowest_needed(&inside.engine.state).is_some());
        let more = store.frame(&mut inside, |engine| {
            engine
                .upkeep(|tx| rewrite_old(tx, below, &mut cursor, 100))
                .unwrap()
        });
        if !more {
            break;
        }
    }
    let lowest = lowest_needed(&store.inside().engine.state).unwrap();
    assert!(lowest >= below, "{lowest}");
    store
        .files
        .bodies
        .write()
        .unwrap()
        .retain(|position, _| *position >= below);
    store.chores(200);
    assert!(store.in_files() > 0);
    for n in 0..18 {
        let run = InvocationId::from_string(format!("run-{n:03}"));
        assert_eq!(
            store.backend().get_result(&run).await.unwrap(),
            Some(payload(2 * n))
        );
        let call = store.backend().get_invocation(&run).await.unwrap().call_id;
        assert!(store.backend().get_call(&call).await.is_ok());
    }
    store.audit();
}

/// Rule 13: a call that fails leaves nothing behind, also no word that a file may
/// go. This one had made the last run of the file live before it was refused.
#[tokio::test]
async fn a_refused_call_does_not_give_up_the_file_it_looked_into() {
    let store = Store::new(Some(tiny()));
    finished(&store, 4).await;
    store.chores(100);
    assert_eq!(store.in_files(), 4);
    let backend = store.backend();
    let id = |n: u64| InvocationId::from_string(format!("run-{n:03}"));
    for n in 0..3 {
        let run = Id::from(&id(n));
        store.link().call(DropStat { run }).await.unwrap();
        backend.purge_invocation(&id(n)).await.unwrap();
    }
    assert_eq!(store.in_files(), 1);
    let other = RunnerId::from_string("other");
    let refused = backend
        .store_result_for_runner(&id(3), &payload(9), &other)
        .await;
    assert!(
        matches!(refused, Err(RustvelloError::OwnershipViolation { .. })),
        "{refused:?}"
    );
    assert_eq!(store.inside().files_dropped, 0);
    assert_eq!(store.in_files(), 1);
    assert_eq!(backend.get_result(&id(3)).await.unwrap(), Some(payload(6)));
    store.audit();
}

/// Rule 22: old files of the log can go although runs leave memory all the time.
#[tokio::test]
async fn old_texts_move_while_files_of_finished_runs_are_made() {
    let store = Store::new(Some(tiny()));
    finished(&store, 16).await;
    store.chores(100);
    assert!(store.in_files() > 0);
    // Some are still on their way when it begins.
    finished(&store, 26).await;
    store.until_shipped();
    store.inside().position += 5_000;
    let below = 4_096;
    let lowest = || lowest_needed(&store.inside().engine.state).unwrap();
    // What a file takes over at the end is found by the next walk.
    for _ in 0..2 {
        let mut cursor = RewriteCursor::default();
        for round in 0.. {
            assert!(round < 2_000, "it never ends");
            let mut inside = store.inside();
            let more = store.frame(&mut inside, |engine| {
                engine
                    .upkeep(|tx| rewrite_old(tx, below, &mut cursor, 100))
                    .unwrap()
            });
            if !more {
                break;
            }
            for _ in 0..round % 7 {
                store.chore(&mut inside, 5);
            }
        }
        if lowest() >= below {
            break;
        }
        store.chores(20);
    }
    let lowest = lowest();
    assert!(lowest >= below, "{lowest}");
    store
        .files
        .bodies
        .write()
        .unwrap()
        .retain(|position, _| *position >= below);
    store.chores(300);
    for n in 0..26 {
        let run = InvocationId::from_string(format!("run-{n:03}"));
        assert_eq!(
            store.backend().get_result(&run).await.unwrap(),
            Some(payload(2 * n))
        );
    }
    store.audit();
}

/// Rule 22: a file keeps the runs whose texts are young enough.
#[tokio::test]
async fn only_runs_with_old_texts_come_back_from_a_file() {
    let store = Store::new(Some(tiny()));
    finish(&store, 0..4).await;
    let below = store.inside().position + 1;
    finish(&store, 4..9).await;
    store.chores(100);
    assert_eq!((store.in_files(), store.inside().files_made), (9, 1));
    let lowest = || lowest_needed(&store.inside().engine.state).unwrap();
    assert!(lowest() < below);
    let mut cursor = RewriteCursor::default();
    let mut slices = 0;
    while store.frame(&mut store.inside(), |engine| {
        engine
            .upkeep(|tx| rewrite_old(tx, below, &mut cursor, 100))
            .unwrap()
    }) {
        slices += 1;
        assert!(slices < 500, "it never ends");
    }
    for n in 0..9 {
        assert_eq!(store.is_live(&format!("run-{n:03}")), n < 4, "run {n}");
    }
    let lowest = view_lowest(&store);
    assert!(lowest.is_some_and(|lowest| lowest >= below), "{lowest:?}");
    assert_eq!(store.in_files(), 5);
    store.audit();
}

/// The lowest position that a file names.
fn view_lowest(store: &Store) -> Option<u64> {
    let inside = store.inside();
    let view = ColdView::of(inside.engine.state.app(1).unwrap());
    let lowest = view.files.values().filter_map(|file| file.lowest).min();
    lowest
}

/// The id of a run is noted when the last part of it goes, also from a file.
#[tokio::test]
async fn the_ids_of_runs_that_were_removed_from_files_are_known() {
    let store = Store::new(Some(tiny()));
    finished(&store, 18).await;
    store.chores(100);
    assert_eq!(store.in_files(), 18);
    let (backend, link) = (store.backend(), store.link());
    let id = |n: u64| InvocationId::from_string(format!("run-{n:03}"));
    let known = || -> Vec<u64> {
        let inside = store.inside();
        let app = inside.engine.state.app(1).unwrap();
        (0..18)
            .filter(|n| is_removed(app, &Id::from(&id(*n))))
            .collect()
    };
    backend.purge_invocation(&id(1)).await.unwrap();
    assert_eq!(known(), [0; 0]);
    link.call(DropStat {
        run: Id::from(&id(1)),
    })
    .await
    .unwrap();
    link.call(DropStat {
        run: Id::from(&id(2)),
    })
    .await
    .unwrap();
    backend.purge_invocation(&id(3)).await.unwrap();
    assert_eq!(known(), [1]);
    backend.purge().await.unwrap();
    assert_eq!(known(), [1, 2]);
    link.call(DropStats {}).await.unwrap();
    assert_eq!(known(), (0..18).collect::<Vec<_>>());
    {
        let inside = store.inside();
        assert_eq!(inside.files_made, inside.files_dropped);
    }
    store.audit();
}

/// A late call about a run that is over changes nothing: it stays in its file.
#[tokio::test]
async fn late_calls_about_a_finished_run_leave_it_in_its_file() {
    let store = Store::new(Some(tiny()));
    let link = store.link();
    let broker = CellerBroker::new(store.link());
    let publication = CellerPublication::new(store.link());
    let id = |n: u64| InvocationId::from_string(format!("run-{n}"));
    let submission = |n: u64| {
        let call = call_of(n);
        SubmissionPublication {
            invocation: InvocationDTO::new(id(n), call.task_id.clone(), call.call_id.clone()),
            call,
            runner_id: RunnerId::from_string("worker-9"),
            runner_context: None,
            workflow_root: false,
            cc_arguments: None,
            rate: None,
            route: PublicationRoute {
                queue: DEFAULT_QUEUE.to_owned(),
                priority: 0.0,
            },
        }
    };
    for n in 0..4 {
        assert!(publication.submit(submission(n)).await.unwrap());
        let (run, call) = (Id::from(&id(n)), call_of(n));
        let task = call.task_id.clone();
        let purge = false;
        link.call(SetStat {
            run,
            task,
            call,
            status: 11,
            purge,
        })
        .await
        .unwrap();
    }
    assert!(broker.retrieve_invocation(None).await.unwrap().is_none());
    store.inside().now += 100 * SECOND;
    store.chores(100);
    let live = || (0..4).filter(|n| store.is_live(id(*n).as_str())).count();
    assert_eq!((store.in_files(), live()), (4, 0));

    broker.route_invocation(&id(0)).await.unwrap();
    broker.route_invocations(&[id(0), id(1)]).await.unwrap();
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
    let answer = publication
        .send_signal(&id(2), "go", &payload(1))
        .await
        .unwrap();
    assert!(matches!(answer, SignalOutcome::Finished));
    assert!(
        !publication.submit(submission(3)).await.unwrap(),
        "the same again"
    );
    let mut other = submission(3);
    other.route.queue = "other".to_owned();
    assert!(publication.submit(other).await.is_err());
    assert_eq!((store.in_files(), live()), (4, 0));

    // With one part left the id cannot be used again either.
    link.call(DropStat {
        run: Id::from(&id(1)),
    })
    .await
    .unwrap();
    store.backend().purge_invocation(&id(2)).await.unwrap();
    for n in [1, 2] {
        assert!(publication.submit(submission(n)).await.is_err(), "run {n}");
    }
    assert_eq!(live(), 0);
    store.audit();
}

/// Every run is live or in one file, never both, and every answer is there.
async fn seen_once(store: &Arc<Store>, runs: impl Iterator<Item = u64>, when: &str) {
    let backend = store.backend();
    for n in runs {
        let id = InvocationId::from_string(format!("run-{n:03}"));
        let mut places = usize::from(store.is_live(id.as_str()));
        {
            let inside = store.inside();
            let view = ColdView::of(inside.engine.state.app(1).unwrap());
            let found = view
                .seen()
                .map(|seen| seen.find(&*store.files, &Id::from(&id)).unwrap());
            places += found.flatten().count();
        }
        assert_eq!(places, 1, "run {n} {when}");
        let result = backend.get_result(&id).await.unwrap();
        assert_eq!(result, Some(payload(2 * n)), "run {n} {when}");
        let stat = store
            .link()
            .call(StatOf { run: Id::from(&id) })
            .await
            .unwrap();
        assert_eq!(stat.map(|stat| stat.0), Some(11), "run {n} {when}");
    }
}

/// Rule 22: a process may stop between any two frames of a takeover or of a
/// merge, and changes may come in at that moment.
#[tokio::test]
async fn a_run_is_seen_once_wherever_the_process_stops() {
    let settings = || ColdSettings {
        max_runs: 4,
        ..tiny()
    };
    let mut stop = 0;
    loop {
        let store = Store::new(Some(settings()));
        finished(&store, 12).await;
        for _ in 0..stop {
            store.chore(&mut store.inside(), 9);
        }
        let is_last = {
            let inside = store.inside();
            inside.files_dropped > 0 && inside.shipment.is_none()
        };
        store.restart(settings());
        let when = format!("after {stop} steps");
        seen_once(&store, 0..12, &when).await;
        // One goes, one comes back, and it all goes on.
        let (backend, link) = (store.backend(), store.link());
        let id = |n: u64| InvocationId::from_string(format!("run-{n:03}"));
        let (gone, back) = (stop % 12, (stop + 5) % 12);
        backend.purge_invocation(&id(gone)).await.unwrap();
        link.call(DropStat {
            run: Id::from(&id(gone)),
        })
        .await
        .unwrap();
        backend
            .set_retry_carry(&id(back), Some(&payload(1)))
            .await
            .unwrap();
        store.chores(60);
        assert!(backend.get_invocation(&id(gone)).await.is_err(), "{when}");
        seen_once(&store, (0..12).filter(|n| *n != gone), &when).await;
        store.audit();
        if is_last {
            break;
        }
        stop += 1;
    }
    assert!(stop > 20, "{stop} steps");
}

/// A dropped app takes its files with it.
#[tokio::test]
async fn a_dropped_app_leaves_no_file() {
    let store = Store::new(Some(tiny()));
    finished(&store, 18).await;
    store.chores(100);
    let run = InvocationId::from_string("run-001");
    store.backend().purge_invocation(&run).await.unwrap();
    assert_eq!(store.in_files(), 17);
    loop {
        let app = "app".to_owned();
        if store.link().store_call(DropApp { app }).await.unwrap() == 0 {
            break;
        }
    }
    assert_eq!(store.in_files(), 0);
    {
        let inside = store.inside();
        assert_eq!(inside.files_made, inside.files_dropped);
    }
    store.chores(20);
    store.audit();
}

crate::call! {
    Read HowFar {} -> (u32, u32) = how_far
}

/// Runs of the newest file that have left memory, and all runs in it. Takes long enough that
/// one of many callers always waits.
fn how_far(_: &HowFar, tx: &mut Tx<'_>) -> RustvelloResult<(u32, u32)> {
    std::thread::sleep(Duration::from_micros(200));
    let view = ColdView::of(tx.app());
    let newest = view.files.values().next_back();
    Ok(newest.map_or((0, 0), |file| (file.sealed, file.runs)))
}

/// Many runs that have ended. They begin to leave memory a second later, when nobody
/// writes any more.
async fn with_finished(runs: u32, disk: Arc<dyn Disk>) -> (Arc<FolderStore>, Link) {
    let settings = StoreSettings {
        cold_runs: runs as usize,
        cold_seconds: 1,
        nightly_hour: None,
        refuge: false,
        ..StoreSettings::default()
    };
    let store = FolderStore::open_on(disk, Path::new("/store"), settings, machine_clocks());
    let store = store.unwrap();
    let door: Arc<dyn Door> = Arc::<FolderStore>::clone(&store);
    let link = Link::here(door, "app");
    let mut callers = JoinSet::new();
    for first in (0..u64::from(runs)).step_by(20) {
        let link = link.clone();
        callers.spawn(async move {
            let backend = CellerStateBackend::new(link.clone());
            for n in first..first + 20 {
                finish_one(&backend, &link, n).await;
            }
        });
    }
    callers.join_all().await;
    (store, link)
}

/// A flush can take less time than a slice of the store's own work. The next slice must
/// not go first then, or nobody gets an answer until all of it is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callers_get_answers_between_the_slices_of_long_work() {
    let (store, link) = with_finished(2_000, SimDisk::new(5).boot()).await;
    // They only ask, so no frame ends, and work has to begin all the same.
    let mut callers = JoinSet::new();
    for _ in 0..16 {
        let link = link.clone();
        callers.spawn(async move {
            let (begin, mut seen) = (Instant::now(), BTreeSet::new());
            loop {
                let (left, all) = link.call(HowFar {}).await.unwrap();
                seen.insert(left);
                if all > 0 && left == all {
                    return seen;
                }
                let waited = begin.elapsed();
                assert!(waited < Duration::from_secs(30), "{left} of {all}");
            }
        });
    }
    let seen: BTreeSet<u32> = callers.join_all().await.into_iter().flatten().collect();
    // A slice is 1,000 rows, and a run has four or more.
    assert!(seen.len() > 4, "answers only at {seen:?}");
    store.close().unwrap();
}

crate::call! {
    Write Accuse {} -> () = accuse
}
crate::call! {
    Write Suspected {} -> () = suspected
}

/// As if the process had stopped while it was at `Suspected`.
fn accuse(_: &Accuse, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let (app, call) = (Some("app"), Suspected {});
    begin_alone(tx, mark_of(app, &call), Suspected::NAME, app)
}

fn suspected(_: &Suspected, _: &mut Tx<'_>) -> RustvelloResult<()> {
    Ok(())
}

/// Nobody is served until it has run, so it must not wait for the store's own work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_that_has_to_run_alone_goes_before_the_slices_of_long_work() {
    let disk = SimDisk::new(6);
    let (store, link) = with_finished(2_000, disk.boot()).await;
    link.call(Accuse {}).await.unwrap();
    // Each slice needs a flush, and there are eight or more.
    disk.set_slow(Duration::from_millis(50));
    let begin = Instant::now();
    while link.call(HowFar {}).await.unwrap().1 == 0 {
        assert!(begin.elapsed() < Duration::from_secs(30), "nothing moves");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    link.call(Suspected {}).await.unwrap();
    let (left, all) = link.call(HowFar {}).await.unwrap();
    assert!(left < all, "it ran after all {all} had moved");
    store.close().unwrap();
}
