//! One call at work: it reads the state and puts rows.
//!
//! A put is applied at once, so the rest of the call sees it, and noted for the
//! frame. When the call fails, every put is taken back and the state hash has to
//! be the one from before.
//!
//! What it looks at is noted too: its answer waits only for the frames that
//! changed one of those rows and are not accepted yet (rule 11).

use std::cell::Cell;
use std::collections::{BTreeSet, HashSet, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::{Arc, LazyLock};

use chrono::{DateTime, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::{InvocationId, TaskId};

use crate::body::{sum, Body, Files, There, HERE};
use crate::calls::broker::GiveBack;
use crate::id::{time, Id, Sym};
use crate::row::{encode_into, Keep, New, Row};
use crate::rows::format::StoreFormat;
use crate::rows::{table_of, AppName, Counters, Name, NameKind, FIRST, FORMAT};
use crate::state::{task_text, App, Change, State, STORE_APP};

/// The two times of a frame (rule 16), microseconds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Times {
    /// Since 1970, never going back: cron, delays, rate limits, retention, display.
    pub wall: i64,
    /// The store's own time: leases, "is this worker dead", "pending too long".
    pub store: i64,
}

/// The next frame while it is being made.
#[derive(Default)]
pub struct Draft {
    /// The position the frame will have; `None` when there is no log, and then
    /// every body stays in its row.
    pub position: Option<u64>,
    changes: Vec<u8>,
    slots: Vec<Slot>,
    bodies: Vec<u8>,
    /// Memory that every call uses again: the last row and key that were written,
    /// and how to take back what the call did.
    row: Vec<u8>,
    key: Vec<u8>,
    undo: Vec<Undo>,
    undone: Vec<u8>,
    looked: Cell<Vec<u8>>,
    /// The rows that this frame changed so far, by calls that went well.
    rows: Rows,
    /// The same of the frames that are not accepted yet, the oldest first.
    flying: VecDeque<(u64, Rows)>,
}

/// What a frame changes.
#[derive(Default)]
pub struct Rows {
    /// As [`crate::row::row_hash`] gives them.
    rows: HashSet<u128, BuildHasherDefault<Hashed>>,
    /// App and table of each.
    tables: BTreeSet<(u32, u8)>,
}

/// Such memory larger than this goes back after an unusually large call.
const KEPT: usize = 1 << 20;

fn empty<T>(memory: &mut Vec<T>) {
    if memory.capacity() * size_of::<T>() > KEPT {
        *memory = Vec::new();
    } else {
        memory.clear();
    }
}

/// One change in [`Draft::changes`], and which row it is about.
struct Slot {
    row: u128,
    start: usize,
}

/// For numbers that are hashes already.
#[derive(Default)]
struct Hashed(u64);

impl Hasher for Hashed {
    fn write(&mut self, bytes: &[u8]) {
        self.0 ^= xxhash_rust::xxh3::xxh3_64(bytes);
    }
    fn write_u128(&mut self, hash: u128) {
        self.0 = hash as u64;
    }
    fn finish(&self) -> u64 {
        self.0
    }
}

/// What a frame needs from a draft.
pub struct Drafted {
    pub changes: Vec<u8>,
    pub bodies: Vec<u8>,
    /// What it changes, for [`Draft::sent`].
    pub rows: Rows,
}

impl Draft {
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Bytes so far, before repeated changes of a row are dropped.
    pub fn size(&self) -> usize {
        self.changes.len() + self.bodies.len()
    }

    pub fn body(&self, at: &There) -> Option<&[u8]> {
        if self.position != Some(at.position) {
            return None;
        }
        let start = at.offset as usize;
        self.bodies.get(start..start + at.length as usize)
    }

    /// End a frame that nobody will read: there is no log.
    pub fn forget(&mut self) {
        empty(&mut self.changes);
        empty(&mut self.slots);
        empty(&mut self.bodies);
    }

    /// The newest frame that changes something and is not accepted; 0: none.
    pub(crate) fn newest(&self) -> u64 {
        match self.position {
            Some(position) if !self.rows.rows.is_empty() => position,
            _ => self.flying.back().map_or(0, |(position, _)| *position),
        }
    }

    /// The newest such frame that changes what is asked for; 0: none.
    fn changed_at(&self, changes: impl Fn(&Rows) -> bool) -> u64 {
        if changes(&self.rows) {
            return self.position.unwrap_or_default();
        }
        let mut flying = self.flying.iter().rev();
        flying
            .find(|(_, rows)| changes(rows))
            .map_or(0, |(position, _)| *position)
    }

    /// The frame at `position` is on its way: who looks at these rows waits for it.
    pub(crate) fn sent(&mut self, position: u64, rows: Rows) {
        self.flying.push_back((position, rows));
    }

    /// Nobody has to wait for the frames up to `position` any more.
    pub(crate) fn accepted(&mut self, position: u64) {
        while self.flying.front().is_some_and(|(at, _)| *at <= position) {
            self.flying.pop_front();
        }
    }

    /// End the frame. Of several changes of one row only the last one stays.
    pub fn take(&mut self) -> Drafted {
        let changes = std::mem::take(&mut self.changes);
        let slots = std::mem::take(&mut self.slots);
        let bodies = std::mem::take(&mut self.bodies);
        let rows = std::mem::take(&mut self.rows);
        if rows.rows.len() == slots.len() {
            return Drafted {
                changes,
                bodies,
                rows,
            };
        }
        let mut seen: HashSet<u128, BuildHasherDefault<Hashed>> =
            HashSet::with_capacity_and_hasher(slots.len(), BuildHasherDefault::default());
        let last: Vec<bool> = slots
            .iter()
            .rev()
            .map(|slot| seen.insert(slot.row))
            .collect();
        let mut kept = Vec::with_capacity(changes.len());
        for (n, slot) in slots.iter().enumerate() {
            if last[slots.len() - 1 - n] {
                let end = slots.get(n + 1).map_or(changes.len(), |next| next.start);
                kept.extend_from_slice(&changes[slot.start..end]);
            }
        }
        Drafted {
            changes: kept,
            bodies,
            rows,
        }
    }
}

/// Runs that became ready in one queue for one language.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lane {
    /// The numbers behind the two names, to find the lane again quickly.
    pub(crate) no: (u32, Sym),
    pub app: Arc<str>,
    pub queue: Arc<str>,
    /// See [`crate::rows::queue::lang`].
    pub lang: u8,
    pub runs: usize,
}

/// What those who wait want to know of a frame ([`crate::keeper::waiters`]).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Ready {
    /// Runs that a worker can take now.
    pub lanes: Vec<Lane>,
    /// Runs that ended or were removed, with their app.
    pub ended: Vec<(Arc<str>, Id)>,
}

/// How much there was in a [`Ready`] before a call.
struct Mark {
    lanes: usize,
    /// In the last lane: a call may add to it.
    runs: usize,
    ended: usize,
}

impl Ready {
    pub fn is_empty(&self) -> bool {
        self.lanes.is_empty() && self.ended.is_empty()
    }

    /// The same of a later frame.
    pub fn append(&mut self, mut later: Self) {
        self.lanes.append(&mut later.lanes);
        self.ended.append(&mut later.ended);
    }

    fn mark(&self) -> Mark {
        Mark {
            lanes: self.lanes.len(),
            runs: self.lanes.last().map_or(0, |lane| lane.runs),
            ended: self.ended.len(),
        }
    }

    fn back_to(&mut self, mark: &Mark) {
        self.lanes.truncate(mark.lanes);
        if let Some(last) = self.lanes.last_mut() {
            last.runs = mark.runs;
        }
        self.ended.truncate(mark.ended);
    }
}

/// What the door has to do once the frame is accepted.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Signals {
    /// Whom to wake.
    pub ready: Ready,
    /// Payload files that no row names any more.
    pub unnamed_blobs: Vec<String>,
    /// Files of finished runs that no row names any more. They go once a
    /// snapshot covers this frame.
    pub unnamed_cold: Vec<String>,
}

/// What a read sees of an app that nobody ever wrote to.
static NOBODY: LazyLock<App> = LazyLock::new(App::default);
/// Its number: no app gets that far.
const NO_APP: u32 = u32::MAX;

/// How much there was in the frame, and the state hash, before the call.
struct Before {
    changes: usize,
    slots: usize,
    bodies: usize,
    ready: Mark,
    blobs: usize,
    cold: usize,
    hash: [u8; 16],
}

/// The change that takes one back. Its bytes are this part of [`Draft::undone`].
struct Undo {
    app: u32,
    table: u8,
    put: bool,
    bytes: std::ops::Range<usize>,
}

pub struct Tx<'a> {
    state: &'a mut State,
    draft: &'a mut Draft,
    signals: &'a mut Signals,
    files: &'a Arc<dyn Files>,
    times: Times,
    app: u32,
    writes: bool,
    before: Before,
    /// A row is being changed. Still so at the end: the change stopped halfway.
    changing: bool,
    /// The newest frame that is not accepted and changed something the call looked
    /// at; 0: none.
    seen: Cell<u64>,
    /// See [`Self::if_unheard`].
    unheard: Option<GiveBack>,
    /// See [`Self::takes`].
    taken: Option<InvocationId>,
}

impl<'a> Tx<'a> {
    pub(crate) fn new(
        state: &'a mut State,
        draft: &'a mut Draft,
        signals: &'a mut Signals,
        files: &'a Arc<dyn Files>,
        times: Times,
        writes: bool,
    ) -> Self {
        empty(&mut draft.undo);
        empty(&mut draft.undone);
        let before = Before {
            changes: draft.changes.len(),
            slots: draft.slots.len(),
            bodies: draft.bodies.len(),
            ready: signals.ready.mark(),
            blobs: signals.unnamed_blobs.len(),
            cold: signals.unnamed_cold.len(),
            hash: state.hash(),
        };
        Self {
            state,
            draft,
            signals,
            files,
            times,
            app: STORE_APP,
            writes,
            before,
            changing: false,
            seen: Cell::new(0),
            unheard: None,
            taken: None,
        }
    }

    /// Work for the app `name`; it gets a number at the first call that may change
    /// something. A read makes nothing: it may run on a copy, whose state has to
    /// stay the one of the frames.
    pub(crate) fn enter(&mut self, name: &str) -> RustvelloResult<()> {
        if let Some(no) = self.state.app_no(name) {
            self.app = STORE_APP;
            self.note::<AppName>(&no);
            self.enter_no(no);
            return Ok(());
        }
        // It may have been there a moment ago.
        self.saw_all();
        if !self.writes {
            self.app = NO_APP;
            return Ok(());
        }
        self.enter_store();
        // From the counter, so that the number of a dropped app is not used again.
        let mut counters = self.counters();
        counters.sym += 1;
        let no = counters.sym;
        self.put(counters)?;
        self.put(AppName {
            no,
            name: Arc::from(name),
        })?;
        if FORMAT > FIRST && no == 1 && !self.has::<StoreFormat>(&()) {
            // A new store begins with the newest format. One that says its format
            // already keeps it.
            self.put(StoreFormat {
                no: FORMAT,
                at: self.now(),
            })?;
        }
        self.enter_no(no);
        Ok(())
    }

    /// Work for an app that exists, by its number. After a start an app without
    /// rows of its own is not in the state yet.
    pub(crate) fn enter_no(&mut self, no: u32) {
        self.state.app_mut(no);
        self.app = no;
    }

    /// Work on the store's own rows.
    pub(crate) fn enter_store(&mut self) {
        self.state.app_mut(STORE_APP);
        self.app = STORE_APP;
    }

    // --- Reading ---

    /// All rows and indexes of the app. The answer then waits for every change that
    /// is not accepted yet, whatever it is about: a call that is asked often looks at
    /// single rows with [`Self::get`], [`Self::has`] and [`Self::see`].
    pub fn app(&self) -> &App {
        self.saw_all();
        self.peek()
    }

    /// The app, without a note that the call looked at it. Only to find out where to
    /// look (an index), and for the names of numbers. The row itself is then read
    /// with [`Self::get`]. An answer that rests on this alone may show a change that
    /// is lost a moment later: it has to be a hint that a later step decides.
    pub fn peek(&self) -> &App {
        if self.app == NO_APP {
            return &NOBODY;
        }
        self.state
            .app(self.app)
            .unwrap_or_else(|| unreachable!("the app was entered"))
    }

    /// The app, for an answer that rests only on the rows of this table and on indexes
    /// made from them alone: it waits for the newest change of any row of the table.
    pub fn table<R: Row>(&self) -> &App {
        let table = (self.app, R::TABLE);
        let at = self.draft.changed_at(|frame| frame.tables.contains(&table));
        self.seen.set(self.seen.get().max(at));
        self.peek()
    }

    /// The same as [`Self::app`] for all apps.
    pub fn state(&self) -> &State {
        self.saw_all();
        self.state
    }

    pub fn get<R: Row>(&self, key: &R::Key) -> Option<R> {
        self.note::<R>(key);
        self.peek().get(key)
    }

    pub fn has<R: Row>(&self, key: &R::Key) -> bool {
        self.note::<R>(key);
        self.peek().has::<R>(key)
    }

    /// Look at a row that is kept as itself, without a copy.
    pub fn see<R: Row<Kept = R>>(&self, key: &R::Key) -> Option<&R> {
        self.note::<R>(key);
        self.peek().see(key)
    }

    /// The call looked at everything.
    fn saw_all(&self) {
        self.seen.set(self.draft.newest());
    }

    /// The call looked at this row, also when it is not there.
    fn note<R: Row>(&self, key: &R::Key) {
        if self.seen.get() == self.draft.newest() {
            return;
        }
        let mut bytes = self.draft.looked.take();
        bytes.clear();
        encode_into(key, &mut bytes);
        self.note_row(crate::row::row_hash(self.app, R::TABLE, &bytes));
        self.draft.looked.set(bytes);
    }

    fn note_row(&self, row: u128) {
        let at = self.draft.changed_at(|frame| frame.rows.contains(&row));
        self.seen.set(self.seen.get().max(at));
    }

    /// The number of a name, if the app ever used it.
    pub fn sym_of(&self, kind: NameKind, text: &str) -> Option<Sym> {
        self.named(self.peek().sym(kind, text))
    }

    /// The number of a task, if the app ever used it.
    pub fn task_of(&self, task: &TaskId) -> Option<Sym> {
        self.named(self.peek().task_sym(task))
    }

    fn named(&self, sym: Option<Sym>) -> Option<Sym> {
        match &sym {
            Some(sym) => self.note::<Name>(sym),
            None => self.saw_all(),
        }
        sym
    }

    /// Without a note: a number that a call draws says nothing about the others that
    /// drew one before.
    fn counters(&self) -> Counters {
        self.peek().get::<Counters>(&()).unwrap_or_default()
    }

    /// Wall time in microseconds, the same for the whole frame.
    pub fn now(&self) -> i64 {
        self.times.wall
    }

    pub fn now_utc(&self) -> DateTime<Utc> {
        time(self.times.wall)
    }

    /// The store's time in microseconds: only for leases and signs of life.
    pub fn store_now(&self) -> i64 {
        self.times.store
    }

    pub fn files(&self) -> &Arc<dyn Files> {
        self.files
    }

    /// Bytes in the frame so far.
    pub(crate) fn size(&self) -> usize {
        self.draft.size()
    }

    /// Whether this call changed anything yet.
    pub(crate) fn changed(&self) -> bool {
        self.draft.changes.len() != self.before.changes
    }

    /// Read a body that the decision needs. It may come from a file, so only
    /// for small and rare things.
    pub fn read_body(&self, body: &Body) -> RustvelloResult<bytes::Bytes> {
        if let Body::There(at) = body {
            if at.position <= self.draft.newest() {
                self.seen.set(self.seen.get().max(at.position));
            }
            if let Some(bytes) = self.draft.body(at) {
                return Ok(bytes::Bytes::copy_from_slice(bytes));
            }
        }
        self.files.body(body)
    }

    // --- Writing ---

    pub fn put<R: Row>(&mut self, row: R) -> RustvelloResult<()> {
        let mut bytes = std::mem::take(&mut self.draft.row);
        bytes.clear();
        // In the shape that the store has: it may be an older one than this program knows.
        let done = match self.state.write(row, &mut bytes) {
            Ok((row, number)) => self.put_encoded(New {
                row,
                number,
                bytes: &bytes,
            }),
            Err(error) => Err(error.into()),
        };
        self.draft.row = bytes;
        done
    }

    fn put_encoded<R: Row>(&mut self, new: New<'_, R>) -> RustvelloResult<()> {
        let key = new.row.key();
        if !self.writes || R::CHECK.is_some() {
            let table = R::table(&self.peek().tables);
            if table.holds(&key, &new)? {
                self.note::<R>(&key);
                return Ok(());
            }
            self.allow(&key, table.kept(&key), Some(&new.row))?;
        }
        self.replace(key, Some(new))?;
        Ok(())
    }

    /// Whether the row was there.
    pub fn delete<R: Row>(&mut self, key: &R::Key) -> RustvelloResult<bool> {
        if !self.writes || R::CHECK.is_some() {
            let Some(old) = R::table(&self.peek().tables).kept(key) else {
                self.note::<R>(key);
                return Ok(false);
            };
            self.allow::<R>(key, Some(old), None)?;
        }
        self.replace::<R>(key.clone(), None)
    }

    /// Whether the call may make this change.
    fn allow<R: Row>(
        &self,
        key: &R::Key,
        old: Option<&R::Kept>,
        new: Option<&R>,
    ) -> RustvelloResult<()> {
        if !self.writes {
            return Err(internal(format!("a read wanted to change {}", R::NAME)));
        }
        let Some(check) = R::CHECK else {
            return Ok(());
        };
        let app = self.peek();
        old.map_or_else(
            || check(None, new, app),
            |old| old.look(|old| check(Some(old), new, app)),
        )
        .map_err(|why| {
            self.saw_all();
            internal(format!("refused change of {} {key:?}: {why}", R::NAME))
        })
    }

    /// Whether it changed anything.
    fn replace<R: Row>(&mut self, key: R::Key, new: Option<New<'_, R>>) -> RustvelloResult<bool> {
        let (app, table) = (self.app, R::TABLE);
        self.draft.key.clear();
        encode_into(&key, &mut self.draft.key);
        let row = crate::row::row_hash(app, table, &self.draft.key);
        let change = new.as_ref().map(|new| (new.number, new.bytes));
        if change.is_none() {
            // The caller hears whether it was there.
            self.note_row(row);
        }
        let draft = &mut *self.draft;
        let start = draft.undone.len();
        self.changing = true;
        let done = self.state.replace(app, key, new, &mut draft.undone)?;
        let Some(was) = done else {
            self.changing = false;
            // It is like this already, perhaps only since a moment ago.
            self.note_row(row);
            return Ok(false);
        };
        draft.slots.push(Slot {
            row,
            start: draft.changes.len(),
        });
        Change {
            app,
            table: change.map_or(table, |(number, _)| number),
            put: change.is_some(),
            bytes: change.map_or(&draft.key, |(_, bytes)| bytes),
        }
        .write(&mut draft.changes);
        if was.is_none() {
            draft.undone.extend_from_slice(&draft.key);
        }
        draft.undo.push(Undo {
            app,
            table: was.unwrap_or(table),
            put: was.is_some(),
            bytes: start..draft.undone.len(),
        });
        self.changing = false;
        Ok(true)
    }

    /// Store a text beside the rows; a short one goes into its row.
    pub fn put_body(&mut self, bytes: &[u8]) -> RustvelloResult<Body> {
        let Some(position) = self.draft.position.filter(|_| bytes.len() > HERE) else {
            return Ok(Body::Here(Arc::from(bytes)));
        };
        let offset = u32::try_from(self.draft.bodies.len());
        let length = u32::try_from(bytes.len());
        let (Ok(offset), Ok(length)) = (offset, length) else {
            return Err(internal("more than 4 GiB of texts in one frame".to_owned()));
        };
        self.draft.bodies.extend_from_slice(bytes);
        Ok(Body::There(There {
            position,
            offset,
            length,
            sum: sum(bytes),
        }))
    }

    /// The next number of this app: for orders and for names of rows.
    pub fn next_seq(&mut self) -> RustvelloResult<u64> {
        let mut counters = self.counters();
        counters.seq += 1;
        let seq = counters.seq;
        self.put(counters)?;
        Ok(seq)
    }

    /// The number of a name; a new one gets the next number.
    pub fn sym(&mut self, kind: NameKind, text: &str) -> RustvelloResult<Sym> {
        if let Some(sym) = self.sym_of(kind, text) {
            return Ok(sym);
        }
        let mut counters = self.counters();
        counters.sym += 1;
        let sym = Sym(counters.sym);
        self.put(counters)?;
        self.put(Name {
            sym,
            kind,
            text: Arc::from(text),
        })?;
        Ok(sym)
    }

    pub fn task(&mut self, task: &TaskId) -> RustvelloResult<Sym> {
        if let Some(sym) = self.task_of(task) {
            return Ok(sym);
        }
        self.sym(NameKind::Task, &task_text(task))
    }

    /// A run is ready in a queue: a worker that waits for it wakes once the frame is
    /// accepted.
    pub fn work_ready(&mut self, lang: u8, queue: Sym) {
        let no = (self.app, queue);
        if let Some(last) = self.signals.ready.lanes.last_mut() {
            if (last.no, last.lang) == (no, lang) {
                last.runs += 1;
                return;
            }
        }
        let (Some(name), Some(app)) = (self.app_name(), self.state.app(self.app)) else {
            return;
        };
        let lane = Lane {
            no,
            app: name,
            queue: app.text(queue),
            lang,
            runs: 1,
        };
        self.signals.ready.lanes.push(lane);
    }

    /// A run ended or was removed: who waits for its end wakes once the frame is
    /// accepted.
    pub fn run_ended(&mut self, run: &Id) {
        if let Some(app) = self.app_name() {
            self.signals.ready.ended.push((app, run.clone()));
        }
    }

    fn app_name(&self) -> Option<Arc<str>> {
        let apps = self.state.app(STORE_APP)?;
        let app = apps.see::<AppName>(&self.app)?;
        Some(Arc::clone(&app.name))
    }

    /// A payload file has no row any more; the door removes it unless a row
    /// names it again by then.
    pub fn blob_unnamed(&mut self, name: String) {
        self.signals.unnamed_blobs.push(name);
    }

    /// The same for a file of finished runs.
    pub fn cold_unnamed(&mut self, name: String) {
        self.signals.unnamed_cold.push(name);
    }

    /// What to do when nobody is there any more to hear the answer of this call.
    pub(crate) fn if_unheard(&mut self, back: GiveBack) {
        self.unheard = Some(back);
    }

    pub(crate) fn take_unheard(&mut self) -> Option<GiveBack> {
        self.unheard.take()
    }

    /// A worker that was given this run has taken it or left it: its connection may end.
    pub(crate) fn takes(&mut self, run: &InvocationId) {
        self.taken = Some(run.clone());
    }

    pub(crate) fn take_taken(&mut self) -> Option<InvocationId> {
        self.taken.take()
    }

    /// See the field.
    pub(crate) fn seen(&self) -> u64 {
        self.seen.get()
    }

    /// The call went well. The frame that its answer waits for; 0: for none. With
    /// `soft` it does not wait for the call's own changes ([`crate::call::Call::soft`]).
    pub(crate) fn keep(self, soft: bool) -> u64 {
        let seen = self.seen.get();
        let changed = self.changed();
        let Self { draft, before, .. } = self;
        let Some(position) = draft.position.filter(|_| changed) else {
            return seen;
        };
        let rows = draft.slots[before.slots..].iter().map(|slot| slot.row);
        draft.rows.rows.extend(rows);
        // The number may be the one of an older shape.
        let tables = draft.undo.iter();
        let tables = tables.map(|undo| (undo.app, table_of(undo.table)));
        draft.rows.tables.extend(tables);
        if soft {
            seen
        } else {
            position
        }
    }

    /// Take back everything this call did.
    pub(crate) fn roll_back(self) -> RustvelloResult<()> {
        let before = self.before;
        let mut unused = Vec::new();
        for undo in self.draft.undo.iter().rev() {
            unused.clear();
            let change = Change {
                app: undo.app,
                table: undo.table,
                put: undo.put,
                bytes: &self.draft.undone[undo.bytes.clone()],
            };
            self.state.change(change, &mut unused)?;
        }
        self.draft.changes.truncate(before.changes);
        self.draft.slots.truncate(before.slots);
        self.draft.bodies.truncate(before.bodies);
        // A file that this call found no row for has its rows back.
        self.signals.ready.back_to(&before.ready);
        self.signals.unnamed_blobs.truncate(before.blobs);
        self.signals.unnamed_cold.truncate(before.cold);
        if self.changing {
            return Err(internal("a change of a row stopped halfway".to_owned()));
        }
        if self.state.hash() == before.hash {
            return Ok(());
        }
        Err(internal(
            "HASH DIFFERENCE after a call was undone".to_owned(),
        ))
    }
}

fn internal(message: String) -> RustvelloError {
    RustvelloError::Internal { message }
}
