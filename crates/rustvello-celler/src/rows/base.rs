//! Rows that more than one subject reads and writes: runs and what belongs to them.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::{CallId, TaskId};
use rustvello_proto::status::InvocationStatus;
use serde::{Deserialize, Serialize};

use crate::body::Body;
use crate::id::{Id, Sym};
use crate::map::{Sorted, Spread, SpreadSet};
use crate::reindex;
#[cfg(test)]
use crate::row::Older;
use crate::row::{count, Packed, Row};
use crate::state::Index;

/// Task, status, since when, run.
pub type SinceKey = (Sym, St, i64, Id);

/// Indexes of the rows in this file.
#[derive(Debug, Default, PartialEq)]
pub struct BaseIndex {
    /// Only in the first app, which holds the list of apps.
    pub apps: BTreeMap<Arc<str>, u32>,
    pub names: HashMap<NameKind, HashMap<Arc<str>, Sym>>,
    pub texts: HashMap<Sym, Arc<str>>,
    pub tasks: HashMap<Sym, TaskId>,
    pub task_syms: HashMap<TaskId, Sym>,
    /// For what waits too long, and for what ended a while ago.
    pub by_task: Sorted<SinceKey>,
    /// Task, status, when it was submitted, run: the lists of runs, read from the end.
    pub by_submit: Sorted<(Sym, St, i64, Id)>,
    pub task_status: BTreeMap<(Sym, St), u64>,
    pub status: BTreeMap<St, u64>,
    /// [`CallKey::short`], when it was submitted, run. From the status rows.
    pub by_call: SpreadSet<(u64, i64, Id)>,
    /// When its retention began, run.
    pub to_purge: BTreeSet<(i64, Id)>,
    /// How many stored runs use a call, by [`CallKey::short`].
    pub call_uses: BTreeMap<u64, u64>,
    /// Parent, when it was submitted, run.
    pub by_parent: BTreeSet<(Id, i64, Id)>,
    /// [`Id::short`] of the workflow, when it was submitted, run; without the
    /// workflow's own first run.
    pub by_flow: BTreeSet<(u64, i64, Id)>,
    /// Time of a history entry, its number, run.
    pub history: Sorted<(i64, u64, Id)>,
    /// Worker, run: how many history entries of the run name the worker.
    pub by_runner: Spread<(Id, Id), u64>,
    /// Worker: how many runs it holds by their status, with or without a history.
    pub held_by: BTreeMap<Id, u64>,
    /// Worker, when it began to run the run, number of that history entry, run.
    pub attempts: Sorted<(Id, i64, u64, Id)>,
    /// Type of workflow, [`FlowRun::started`], workflow.
    pub flows_by_type: BTreeSet<(Sym, i64, Id)>,
    /// Parent runner, runner.
    pub runners_by_parent: BTreeSet<(Id, Id)>,
}

/// One store holds several apps. This row lives in app 0.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AppName {
    pub no: u32,
    pub name: Arc<str>,
}

impl Row for AppName {
    type Key = u32;
    type Kept = Self;
    fn key(&self) -> u32 {
        self.no
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        if let Some(old) = old {
            index.base.apps.remove(&old.name);
        }
        if let Some(new) = new {
            index.base.apps.insert(Arc::clone(&new.name), new.no);
        }
    }
}

/// The last number given, per app. Numbers are never used again.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Counters {
    /// History entries, queue entries, and everything else that needs an order.
    pub seq: u64,
    pub sym: u32,
}

impl Row for Counters {
    type Key = ();
    type Kept = Self;
    fn key(&self) {}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum NameKind {
    Task,
    Queue,
    /// Event codes and other short texts that many rows share.
    Word,
}

/// A name and its number. Never deleted: old rows may still use it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Name {
    pub sym: Sym,
    pub kind: NameKind,
    pub text: Arc<str>,
}

impl Row for Name {
    type Key = Sym;
    type Kept = Self;
    fn key(&self) -> Sym {
        self.sym
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        if let Some(old) = old {
            if let Some(names) = index.base.names.get_mut(&old.kind) {
                names.remove(&old.text);
                if names.is_empty() {
                    index.base.names.remove(&old.kind);
                }
            }
            index.base.texts.remove(&old.sym);
            if let Some(task) = index.base.tasks.remove(&old.sym) {
                index.base.task_syms.remove(&task);
            }
        }
        if let Some(new) = new {
            let names = index.base.names.entry(new.kind).or_default();
            names.insert(Arc::clone(&new.text), new.sym);
            index.base.texts.insert(new.sym, Arc::clone(&new.text));
            if new.kind == NameKind::Task {
                if let Some(task) = crate::state::text_task(&new.text) {
                    index.base.task_syms.insert(task.clone(), new.sym);
                    index.base.tasks.insert(new.sym, task);
                }
            }
        }
    }
}

/// A status by a number of our own, so that a new variant in the engine moves nothing.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct St(pub u8);

const STATUSES: [(InvocationStatus, u8); 14] = [
    (InvocationStatus::Registered, 1),
    (InvocationStatus::ConcurrencyControlled, 2),
    (InvocationStatus::ConcurrencyControlledFinal, 3),
    (InvocationStatus::Rerouted, 4),
    (InvocationStatus::Pending, 5),
    (InvocationStatus::PendingRecovery, 6),
    (InvocationStatus::Running, 7),
    (InvocationStatus::RunningRecovery, 8),
    (InvocationStatus::Paused, 9),
    (InvocationStatus::Killed, 10),
    (InvocationStatus::Success, 11),
    (InvocationStatus::Failed, 12),
    (InvocationStatus::Retry, 13),
    (InvocationStatus::Cancelled, 14),
];

impl St {
    pub fn status(self) -> InvocationStatus {
        // They stand in the order of their numbers, from 1.
        STATUSES
            .get(usize::from(self.0).wrapping_sub(1))
            .map_or(InvocationStatus::Failed, |(status, _)| *status)
    }

    pub fn is_final(self) -> bool {
        self.status().is_terminal()
    }

    /// Every status, for walks over an index that begins with one.
    pub fn all() -> impl Iterator<Item = Self> {
        STATUSES.iter().map(|(_, n)| Self(*n))
    }
}

impl From<InvocationStatus> for St {
    fn from(status: InvocationStatus) -> Self {
        STATUSES
            .iter()
            .find(|(known, _)| *known == status)
            .map_or(Self(0), |(_, n)| Self(*n))
    }
}

impl std::fmt::Debug for St {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.status())
    }
}

/// The part of a [`CallId`] after the task: nearly always a SHA-256.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ArgsId {
    Sha(Box<[u8; 32]>),
    Text(Arc<str>),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CallKey {
    pub task: Sym,
    pub args: ArgsId,
}

impl CallKey {
    pub fn new(task: Sym, call: &CallId) -> Self {
        Self {
            task,
            args: from_hex(&call.args_id).map_or_else(
                || ArgsId::Text(Arc::clone(&call.args_id)),
                |sha| ArgsId::Sha(Box::new(sha)),
            ),
        }
    }

    pub fn call_id(&self, task: TaskId) -> CallId {
        match &self.args {
            ArgsId::Sha(sha) => {
                use std::fmt::Write;
                let mut text = String::with_capacity(64);
                for byte in sha.iter() {
                    let _ = write!(text, "{byte:02x}");
                }
                CallId::new(task, text)
            }
            ArgsId::Text(text) => CallId::new(task, Arc::clone(text)),
        }
    }

    /// 64 bits for the indexes; compare the whole key where it matters.
    pub fn short(&self) -> u64 {
        let seed = u64::from(self.task.0);
        match &self.args {
            ArgsId::Sha(sha) => xxhash_rust::xxh3::xxh3_64_with_seed(&sha[..], seed),
            ArgsId::Text(text) => xxhash_rust::xxh3::xxh3_64_with_seed(text.as_bytes(), seed),
        }
    }
}

fn from_hex(text: &str) -> Option<[u8; 32]> {
    let text = text.as_bytes();
    if text.len() != 64 {
        return None;
    }
    let digit = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let mut sha = [0_u8; 32];
    for (n, byte) in sha.iter_mut().enumerate() {
        *byte = digit(text[2 * n])? << 4 | digit(text[2 * n + 1])?;
    }
    Some(sha)
}

/// The workflow a run belongs to.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Flow {
    pub id: Id,
    pub kind: Sym,
    pub parent: Option<Id>,
    pub depth: u32,
}

/// A run as the state backend stores it. Written once, at the submission; its
/// status is in [`Stat`] when this store has the statuses too.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Run {
    pub id: Id,
    pub task: Sym,
    pub call: CallKey,
    pub status: St,
    pub created: i64,
    pub updated: i64,
    pub parent: Option<Id>,
    pub flow: Option<Flow>,
    pub traceparent: Option<Box<str>>,
    pub tracestate: Option<Box<str>>,
    /// Hash of everything a repeated submission has to bring again.
    pub submission: Option<u128>,
}

impl Row for Run {
    type Key = Id;
    type Kept = Packed;
    const SPREAD: bool = true;
    fn key(&self) -> Id {
        self.id.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let base = &mut index.base;
        let call = |run: &Self| run.call.short();
        if old.map(call) != new.map(call) {
            if let Some(old) = old {
                count(&mut base.call_uses, call(old), false);
            }
            if let Some(new) = new {
                count(&mut base.call_uses, call(new), true);
            }
        }
        let parent = |run: &Self| Some((run.parent.clone()?, run.created, run.id.clone()));
        reindex!(base.by_parent, old.and_then(parent), new.and_then(parent));
        let flow = |run: &Self| {
            let flow = run.flow.as_ref().filter(|flow| flow.id != run.id)?;
            Some((flow.id.short(), run.created, run.id.clone()))
        };
        reindex!(base.by_flow, old.and_then(flow), new.and_then(flow));
    }
}

/// The status of a run and who holds it: what claims and finishes change.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Stat {
    pub id: Id,
    pub status: St,
    /// Time of the last change of status.
    pub since: i64,
    pub runner: Option<Id>,
    pub task: Sym,
    /// [`CallKey::short`].
    pub call: u64,
    pub retries: u32,
    /// When it was handed over to retention.
    pub purge_at: Option<i64>,
    /// Store time of the last change of status: "pending too long".
    pub held: i64,
    /// Drawn by the client for each start, 0 when not running: tells a repeat
    /// of "I start" from a second start.
    pub start: u32,
    /// When it was submitted. The same in every status of the run.
    pub created: i64,
    /// The arguments part of its call, only when the run was registered without a [`Run`]
    /// row (its state is in another store): the lists of runs name the call.
    pub args: Option<Box<ArgsId>>,
}

impl Row for Stat {
    type Key = Id;
    type Kept = Self;
    const SPREAD: bool = true;
    #[cfg(test)]
    const SINCE: u32 = 0;
    #[cfg(test)]
    const OLDER: &'static [Older<Self>] = super::made_up::STAT;
    fn key(&self) -> Id {
        self.id.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let base = &mut index.base;
        let by_task = |stat: &Self| (stat.task, stat.status, stat.since, stat.id.clone());
        reindex!(base.by_task, old.map(by_task), new.map(by_task));
        let by_submit = |stat: &Self| (stat.task, stat.status, stat.created, stat.id.clone());
        reindex!(base.by_submit, old.map(by_submit), new.map(by_submit));
        let kind = |stat: &Self| (stat.task, stat.status);
        if old.map(kind) != new.map(kind) {
            if let Some(old) = old {
                count(&mut base.task_status, kind(old), false);
                count(&mut base.status, old.status, false);
            }
            if let Some(new) = new {
                count(&mut base.task_status, kind(new), true);
                count(&mut base.status, new.status, true);
            }
        }
        let is_parked =
            |stat: &&Self| stat.status == InvocationStatus::ConcurrencyControlled.into();
        let (was, is) = (old.filter(is_parked), new.filter(is_parked));
        if was.is_some() != is.is_some() {
            if let Some(stat) = was.or(is) {
                index.work.hold_back(&stat.id, is.is_some());
            }
        }
        let call = |stat: &Self| (stat.call, stat.created, stat.id.clone());
        reindex!(base.by_call, old.map(call), new.map(call));
        let (was, is) = (old.and_then(Self::holder), new.and_then(Self::holder));
        if was != is {
            if let Some(was) = was {
                count(&mut base.held_by, was.clone(), false);
            }
            if let Some(is) = is {
                count(&mut base.held_by, is.clone(), true);
            }
        }
        let purge = |stat: &Self| Some((stat.purge_at?, stat.id.clone()));
        reindex!(base.to_purge, old.and_then(purge), new.and_then(purge));
    }
}

impl Stat {
    /// The worker that has the run now.
    fn holder(&self) -> Option<&Id> {
        let status = self.status.status();
        let nobody_has = status.is_terminal()
            || status.is_available_for_run()
            || status == InvocationStatus::ConcurrencyControlled;
        self.runner.as_ref().filter(|_| !nobody_has)
    }
}

/// The arguments of a call; several runs can share one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Call {
    pub key: CallKey,
    pub arguments: Body,
}

impl Row for Call {
    type Key = CallKey;
    type Kept = Packed;
    const SPREAD: bool = true;
    fn key(&self) -> CallKey {
        self.key.clone()
    }
    fn each_body(&mut self, with: &mut dyn FnMut(&mut Body)) {
        with(&mut self.arguments);
    }
}

/// One entry of the history of a run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Hist {
    pub run: Id,
    /// From [`Counters::seq`]: the order of writing.
    pub seq: u64,
    pub status: St,
    /// The worker in the status record.
    pub owner: Option<Id>,
    /// Time of the status record.
    pub at: i64,
    /// The worker that wrote the entry, when it is another one.
    pub writer: Option<Id>,
    pub registered_by: Option<Id>,
    /// The entry's own time, when it has one.
    pub seen: Option<i64>,
    pub note: Option<Box<str>>,
}

impl Hist {
    pub fn when(&self) -> i64 {
        self.seen.unwrap_or(self.at)
    }
    pub fn worker(&self) -> Option<&Id> {
        self.writer.as_ref().or(self.owner.as_ref())
    }
    /// The worker that began to run the run here.
    pub fn starter(&self) -> Option<&Id> {
        self.worker()
            .filter(|_| self.status == InvocationStatus::Running.into())
    }
}

impl Row for Hist {
    type Key = (Id, u64);
    type Kept = Packed;
    #[cfg(test)]
    const SINCE: u32 = 0;
    #[cfg(test)]
    const OLDER: &'static [Older<Self>] = super::made_up::HIST;
    fn key(&self) -> (Id, u64) {
        (self.run.clone(), self.seq)
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let base = &mut index.base;
        let time = |entry: &Self| (entry.when(), entry.seq, entry.run.clone());
        reindex!(base.history, old.map(time), new.map(time));
        let attempt = |entry: &Self| {
            let worker = entry.starter()?.clone();
            Some((worker, entry.when(), entry.seq, entry.run.clone()))
        };
        reindex!(base.attempts, old.and_then(attempt), new.and_then(attempt));
        let worker = |entry: &Self| Some((entry.worker()?.clone(), entry.run.clone()));
        let (old, new) = (old.and_then(worker), new.and_then(worker));
        if old != new {
            if let Some(old) = old {
                base.by_runner.count(old, false);
            }
            if let Some(new) = new {
                base.by_runner.count(new, true);
            }
        }
    }
}

/// The result of a run ([`crate::body::encode_payload`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    pub run: Id,
    pub result: Body,
}

impl Row for Outcome {
    type Key = Id;
    type Kept = Packed;
    const SPREAD: bool = true;
    fn key(&self) -> Id {
        self.run.clone()
    }
    fn each_body(&mut self, with: &mut dyn FnMut(&mut Body)) {
        with(&mut self.result);
    }
}

/// The error of a run, as the JSON text of a `TaskError`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Fault {
    pub run: Id,
    pub error: Body,
}

impl Row for Fault {
    type Key = Id;
    type Kept = Packed;
    const SPREAD: bool = true;
    fn key(&self) -> Id {
        self.run.clone()
    }
    fn each_body(&mut self, with: &mut dyn FnMut(&mut Body)) {
        with(&mut self.error);
    }
}

/// What an attempt hands to the next one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Carry {
    pub run: Id,
    pub carry: Body,
}

impl Row for Carry {
    type Key = Id;
    type Kept = Packed;
    const SPREAD: bool = true;
    #[cfg(test)]
    const SINCE: u32 = 0;
    #[cfg(test)]
    const OLDER: &'static [Older<Self>] = super::made_up::CARRY;
    fn key(&self) -> Id {
        self.run.clone()
    }
    fn each_body(&mut self, with: &mut dyn FnMut(&mut Body)) {
        with(&mut self.carry);
    }
}

/// A workflow run, for the lists of workflows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FlowRun {
    pub id: Id,
    pub kind: Sym,
    pub parent: Option<Id>,
    pub depth: u32,
    /// When the store first heard of it.
    pub started: i64,
}

impl Row for FlowRun {
    type Key = Id;
    type Kept = Packed;
    fn key(&self) -> Id {
        self.id.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let kind = |flow: &Self| (flow.kind, flow.started, flow.id.clone());
        reindex!(index.base.flows_by_type, old.map(kind), new.map(kind));
    }
}

/// One saved value of a workflow.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FlowData {
    pub flow: Id,
    pub name: Arc<str>,
    pub value: Body,
}

impl Row for FlowData {
    type Key = (Id, Arc<str>);
    type Kept = Packed;
    fn key(&self) -> (Id, Arc<str>) {
        (self.flow.clone(), Arc::clone(&self.name))
    }
    fn each_body(&mut self, with: &mut dyn FnMut(&mut Body)) {
        with(&mut self.value);
    }
}

/// A runner's context (`StoredRunnerContext` as JSON).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunnerInfo {
    pub id: Id,
    pub parent: Option<Id>,
    pub json: Box<str>,
}

impl Row for RunnerInfo {
    type Key = Id;
    type Kept = Packed;
    fn key(&self) -> Id {
        self.id.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let parent = |runner: &Self| Some((runner.parent.clone()?, runner.id.clone()));
        reindex!(
            index.base.runners_by_parent,
            old.and_then(parent),
            new.and_then(parent)
        );
    }
}

/// A status number that no program of this format writes.
pub fn known(status: St) -> RustvelloResult<()> {
    if St::all().any(|known| known == status) {
        return Ok(());
    }
    Err(RustvelloError::state_backend(format!(
        "unknown status {}",
        status.0
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::row::encode;
    use crate::state::{Change, State};

    fn put<R: Row>(state: &mut State, row: &R) {
        let mut change = Vec::new();
        Change {
            app: 1,
            table: R::TABLE,
            put: true,
            bytes: &encode(row),
        }
        .write(&mut change);
        state.apply(&change).unwrap();
        state.audit().unwrap();
    }

    fn texts<'a>(ids: impl Iterator<Item = &'a Id>) -> Vec<String> {
        ids.map(|id| format!("{id:?}")).collect()
    }

    /// The lists of runs go by the submission, whatever happened to a run since.
    #[test]
    fn a_run_keeps_its_place_in_the_lists_when_its_status_changes() {
        let mut state = State::default();
        for (run, status, since, created) in [
            ("a", 1, 10, 10),
            ("b", 1, 20, 20),
            ("c", 1, 30, 20),
            ("c", 7, 40, 20),
            ("b", 7, 50, 20),
            ("a", 7, 60, 10),
        ] {
            let stat = Stat {
                id: Id::new(run),
                status: St(status),
                since,
                runner: None,
                task: Sym(1),
                call: 9,
                retries: 0,
                purge_at: None,
                held: since,
                start: 0,
                created,
                args: None,
            };
            put(&mut state, &stat);
        }
        let base = &state.app(1).unwrap().index().base;
        let by_submit = base.by_submit.iter().rev().map(|key| &key.3);
        assert_eq!(texts(by_submit), ["c", "b", "a"]);
        let of_call = base.by_call.range(..).rev().map(|key| &key.2);
        assert_eq!(texts(of_call), ["c", "b", "a"]);
        let by_since = base.by_task.iter().map(|key| &key.3);
        assert_eq!(texts(by_since), ["c", "b", "a"]);
    }

    /// What a worker did: one entry for each time that it began to run a run.
    #[test]
    fn the_attempts_of_a_worker_are_where_it_began_to_run() {
        let mut state = State::default();
        for (seq, status, at) in [(1, 5, 10), (2, 7, 20), (3, 13, 30), (4, 7, 40), (5, 11, 50)] {
            let entry = Hist {
                run: Id::new("a"),
                seq,
                status: St(status),
                owner: Some(Id::new("w")),
                at,
                writer: None,
                registered_by: None,
                seen: None,
                note: None,
            };
            put(&mut state, &entry);
        }
        let base = &state.app(1).unwrap().index().base;
        let began: Vec<(i64, u64)> = base.attempts.iter().map(|key| (key.1, key.2)).collect();
        assert_eq!(began, [(20, 2), (40, 4)]);
    }

    #[test]
    fn every_status_has_a_number_of_its_own() {
        for status in St::all() {
            assert_eq!(St::from(status.status()), status);
        }
        let numbers: BTreeSet<u8> = STATUSES.iter().map(|(_, n)| *n).collect();
        assert_eq!(numbers.len(), STATUSES.len());
    }

    #[test]
    fn a_call_id_comes_back_as_it_was() {
        let task = TaskId::new("shop", "pay");
        for args in ["no_args", &"0f".repeat(32), &"0F".repeat(32)] {
            let call = CallId::new(task.clone(), args);
            assert_eq!(CallKey::new(Sym(3), &call).call_id(task.clone()), call);
        }
    }
}
