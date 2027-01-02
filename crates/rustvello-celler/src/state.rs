//! The whole live state: rows by app, their indexes, and the sum of their hashes.
//!
//! Only [`State::apply`] and [`crate::tx::Tx`], which goes the same way, change it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::TaskId;

use crate::body::Body;
use crate::id::Sym;
use crate::row::{count, decode, encode, encode_into, row_hash, write_row, InTables, New, Row};
use crate::rows::format::StoreFormat;
use crate::rows::{table_of, Counters, Name, NameKind, Tables, FIRST, TABLES};

/// Number of a table, and a row of it as it is written.
pub(crate) type Written = (u8, Vec<u8>);

/// Everything that follows from the rows, by subject.
#[derive(Debug, Default, PartialEq)]
pub struct Index {
    /// How many bodies the rows have in each block of [`BODY_BLOCK`] log positions
    /// ([`body_block`]): a file of the log may go when its blocks are not here.
    pub bodies: BTreeMap<u64, u64>,
    pub base: crate::rows::BaseIndex,
    pub queue: crate::rows::queue::QueueIndex,
    pub work: crate::rows::work::WorkIndex,
    pub trigger: crate::rows::trigger::TriggerIndex,
    pub store: crate::rows::store::StoreIndex,
    pub state: crate::rows::state::StateIndex,
    pub cold: crate::rows::cold::ColdIndex,
    pub story: crate::rows::story::StoryIndex,
}

/// Log positions in one block of [`Index::bodies`]. One live text holds a whole block of
/// the log, and a frame can have megabytes: a log file has to be longer than a block.
pub const BODY_BLOCK: u64 = 16;

/// The block of log positions in [`Index::bodies`].
pub fn body_block(position: u64) -> u64 {
    position / BODY_BLOCK
}

impl Index {
    /// Bring all indexes from `old` to `new`.
    pub(crate) fn change<R: Row>(&mut self, old: Option<&mut R>, new: Option<&mut R>) {
        R::index(old.as_deref(), new.as_deref(), self);
        for (row, there) in [(old, false), (new, true)] {
            if let Some(row) = row {
                row.each_body(&mut |body| {
                    if let Body::There(at) = body {
                        count(&mut self.bodies, body_block(at.position), there);
                    }
                });
            }
        }
    }
}

/// The app that holds rows of the store itself: the list of apps, files, repairs.
pub const STORE_APP: u32 = 0;

/// The rows of one app.
#[derive(Default)]
pub struct App {
    pub no: u32,
    pub(crate) tables: Tables,
    pub(crate) index: Index,
    /// How many rows it has, without [`STAYS`].
    pub(crate) rows: usize,
    /// About how much memory all its rows take.
    pub(crate) memory: u64,
}

/// The tables whose rows stay when an app is removed or has nothing to do: its names and
/// its counters.
const STAYS: [u8; 2] = [Name::TABLE, Counters::TABLE];

/// A change that this program cannot read: from a newer format, or damaged.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum Unreadable {
    #[error("unknown table {0}: written by a newer version")]
    Table(u8),
    #[error("a row of table {table} cannot be read: {message}")]
    Row {
        table: &'static str,
        message: String,
    },
    #[error("a list of changes is cut")]
    Cut,
    /// The other way round: it can be read, but others could not.
    #[error(
        "rows of the table {table} need a store of format {since}, this one has {format}: when \
         every keeper runs the new version, `rustvello celler finalize` raises it"
    )]
    Early {
        table: &'static str,
        since: u32,
        format: u32,
    },
}

impl From<Unreadable> for RustvelloError {
    fn from(error: Unreadable) -> Self {
        Self::state_backend(error.to_string())
    }
}

impl App {
    pub fn index(&self) -> &Index {
        &self.index
    }

    pub fn get<R: Row>(&self, key: &R::Key) -> Option<R> {
        R::table(&self.tables).get(key)
    }

    pub fn has<R: Row>(&self, key: &R::Key) -> bool {
        R::table(&self.tables).has(key)
    }

    /// About how much memory the rows of one table take.
    pub(crate) fn memory_of<R: Row>(&self) -> u64 {
        R::table(&self.tables).memory()
    }

    /// How many rows one table has.
    #[allow(clippy::len_without_is_empty)]
    pub fn len<R: Row>(&self) -> usize {
        R::table(&self.tables).len()
    }

    /// Rows in the order of their keys.
    pub fn range<R: Row>(
        &self,
        keys: impl std::ops::RangeBounds<R::Key>,
    ) -> impl DoubleEndedIterator<Item = R> + '_ {
        R::table(&self.tables).range(keys)
    }

    pub fn all<R: Row>(&self) -> impl DoubleEndedIterator<Item = R> + '_ {
        R::table(&self.tables).all()
    }

    /// The number of a name, if the app ever used it.
    pub fn sym(&self, kind: NameKind, text: &str) -> Option<Sym> {
        self.index.base.names.get(&kind)?.get(text).copied()
    }

    pub fn task_sym(&self, task: &TaskId) -> Option<Sym> {
        self.index.base.task_syms.get(task).copied()
    }

    pub fn text(&self, sym: Sym) -> Arc<str> {
        self.index
            .base
            .texts
            .get(&sym)
            .map_or_else(|| Arc::from(""), Arc::clone)
    }

    pub fn task(&self, sym: Sym) -> RustvelloResult<TaskId> {
        self.index.base.tasks.get(&sym).cloned().ok_or_else(|| {
            RustvelloError::state_backend(format!("task number {} has no name", sym.0))
        })
    }

    /// The first key that is not before `from`.
    pub fn next_key<R: Row>(&self, from: &R::Key) -> Option<&R::Key> {
        R::table(&self.tables).next_key(from)
    }

    /// Look at a row that is kept as itself.
    pub fn see<R: Row<Kept = R>>(&self, key: &R::Key) -> Option<&R> {
        R::table(&self.tables).kept(key)
    }

    /// Put or remove a row. The bytes of the last write of the row before it are added
    /// to `before`. The answer is the number that stood with that write, if there was
    /// one, and what the change adds to the state hash; `None` when it changes nothing.
    pub(crate) fn replace<R: Row>(
        &mut self,
        key: R::Key,
        new: Option<New<'_, R>>,
        before: &mut Vec<u8>,
    ) -> Result<Option<(Option<u8>, u128)>, Unreadable> {
        let mut sum = new
            .as_ref()
            .map_or(0, |new| row_hash(self.no, new.number, new.bytes));
        let start = before.len();
        let size = new.as_ref().map_or(0, |new| new.bytes.len());
        let index = &mut self.index;
        let table = R::table_mut(&mut self.tables);
        let (rows, memory) = (table.len(), table.memory());
        let done = table.change(key, new, before, |old, new| index.change(old, new))?;
        let Some(was) = done else {
            return Ok(None);
        };
        let old = &before[start..];
        if let Some(number) = was {
            sum = sum.wrapping_sub(row_hash(self.no, number, old));
        }
        table.weigh(size, old.len());
        self.memory = self.memory - memory + table.memory();
        if !STAYS.contains(&R::TABLE) {
            self.rows = self.rows - rows + table.len();
        }
        Ok(Some((was, sum)))
    }

    pub(crate) fn replace_encoded<R: Row>(
        &mut self,
        number: u8,
        put: bool,
        bytes: &[u8],
        before: &mut Vec<u8>,
    ) -> Result<u128, Unreadable> {
        let done = if put {
            let new = New::<R>::read(number, bytes)?;
            self.replace(new.row.key(), Some(new), before)?
        } else {
            self.replace::<R>(decode(R::NAME, bytes)?, None, before)?
        };
        Ok(done.map_or(0, |(_, sum)| sum))
    }

    pub(crate) fn before_encoded<R: Row>(
        &self,
        number: u8,
        put: bool,
        bytes: &[u8],
    ) -> Result<(Vec<u8>, Option<Written>), Unreadable> {
        let key = if put {
            New::<R>::read(number, bytes)?.row.key()
        } else {
            decode(R::NAME, bytes)?
        };
        Ok((encode(&key), R::table(&self.tables).written(&key)))
    }

    pub(crate) fn slice_encoded<R: Row>(
        &self,
        after: Option<&[u8]>,
        limit: usize,
        row: &mut dyn FnMut(u8, &[u8]),
    ) -> Result<Option<Vec<u8>>, Unreadable> {
        let after = after
            .map(|bytes| decode::<R::Key>(R::NAME, bytes))
            .transpose()?;
        Ok(R::table(&self.tables)
            .slice(after, limit, row)
            .map(|key| encode(&key)))
    }

    /// The last write of a row as a change that puts it, to the end of `into`: so it
    /// goes into a file of finished runs. Whether there is such a row.
    pub(crate) fn write_change<R: Row>(&self, key: &R::Key, into: &mut Vec<u8>) -> bool {
        let Some((table, bytes)) = R::table(&self.tables).written(key) else {
            return false;
        };
        Change {
            app: self.no,
            table,
            put: true,
            bytes: &bytes,
        }
        .write(into);
        true
    }
}

/// The name row of a task: language, module and name. A module may hold any
/// character; a name has no '.', so the last one is where it begins.
pub(crate) fn task_text(task: &TaskId) -> String {
    format!("{}\n{}.{}", task.language(), task.module(), task.name())
}

pub(crate) fn text_task(text: &str) -> Option<TaskId> {
    let (language, task) = text.split_once('\n')?;
    let (module, name) = task.rsplit_once('.')?;
    TaskId::try_for_language(language.parse().ok()?, module, name).ok()
}

/// One change as it stands in a frame or a snapshot: a whole row, or a key to delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Change<'a> {
    pub app: u32,
    /// The table, or an older shape of its rows ([`crate::row::Older`]): see
    /// [`table_of`]. A key has always the number of the table.
    pub table: u8,
    pub put: bool,
    pub bytes: &'a [u8],
}

impl Change<'_> {
    pub fn write(&self, into: &mut Vec<u8>) {
        number(into, u64::from(self.app) << 1 | u64::from(self.put));
        into.push(self.table);
        number(into, self.bytes.len() as u64);
        into.extend_from_slice(self.bytes);
    }
}

fn number(into: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        into.push(n as u8 | 0x80);
        n >>= 7;
    }
    into.push(n as u8);
}

/// The changes of a frame, in order.
pub struct Changes<'a>(pub &'a [u8]);

impl<'a> Changes<'a> {
    fn number(&mut self) -> Option<u64> {
        let mut n = 0_u64;
        for shift in (0..64).step_by(7) {
            let (byte, rest) = self.0.split_first()?;
            self.0 = rest;
            n |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(n);
            }
        }
        None
    }

    fn read(&mut self) -> Option<Change<'a>> {
        let head = self.number()?;
        let (table, rest) = self.0.split_first()?;
        self.0 = rest;
        let length = usize::try_from(self.number()?).ok()?;
        if length > self.0.len() {
            return None;
        }
        let (bytes, rest) = self.0.split_at(length);
        self.0 = rest;
        Some(Change {
            app: u32::try_from(head >> 1).ok()?,
            table: *table,
            put: head & 1 == 1,
            bytes,
        })
    }
}

impl<'a> Iterator for Changes<'a> {
    type Item = Result<Change<'a>, Unreadable>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.0.is_empty() {
            return None;
        }
        let change = self.read();
        if change.is_none() {
            self.0 = &[];
        }
        Some(change.ok_or(Unreadable::Cut))
    }
}

/// Where a walk over all rows stands ([`State::slice`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Cursor {
    app: u32,
    table: usize,
    after: Option<Vec<u8>>,
}

#[derive(Default)]
pub struct State {
    pub(crate) apps: BTreeMap<u32, App>,
    /// The apps that have rows, not only names and counters. What the store does for
    /// each frame looks at these alone: names stay for ever, so a store collects apps
    /// that nobody uses any more.
    busy: BTreeSet<u32>,
    sum: u128,
}

impl State {
    pub fn app(&self, no: u32) -> Option<&App> {
        self.apps.get(&no)
    }

    pub fn apps(&self) -> impl Iterator<Item = &App> {
        self.apps.values()
    }

    /// The apps that have rows, not only names and counters.
    pub fn busy_apps(&self) -> impl Iterator<Item = &App> {
        self.busy.iter().filter_map(|no| self.apps.get(no))
    }

    pub fn app_no(&self, name: &str) -> Option<u32> {
        self.apps
            .get(&STORE_APP)?
            .index
            .base
            .apps
            .get(name)
            .copied()
    }

    pub(crate) fn app_mut(&mut self, no: u32) -> &mut App {
        self.apps.entry(no).or_insert_with(|| App {
            no,
            ..App::default()
        })
    }

    /// Put or remove a row of an app, see [`App::replace`]. The answer is the number that
    /// stood with the last write of the row before; `None` when nothing changes.
    pub(crate) fn replace<R: Row>(
        &mut self,
        app: u32,
        key: R::Key,
        new: Option<New<'_, R>>,
        before: &mut Vec<u8>,
    ) -> Result<Option<Option<u8>>, Unreadable> {
        self.with_app(app, |app| {
            let done = app.replace(key, new, before)?;
            Ok(done.map_or((None, 0), |(was, sum)| (Some(was), sum)))
        })
    }

    /// Change rows of one app. `change` also says what it adds to the state hash.
    fn with_app<T>(
        &mut self,
        no: u32,
        change: impl FnOnce(&mut App) -> Result<(T, u128), Unreadable>,
    ) -> Result<T, Unreadable> {
        let app = self.app_mut(no);
        let was_idle = app.rows == 0;
        let (done, sum) = change(app)?;
        let is_idle = app.rows == 0;
        if is_idle && !was_idle {
            self.busy.remove(&no);
        } else if was_idle && !is_idle {
            self.busy.insert(no);
        }
        self.sum = self.sum.wrapping_add(sum);
        Ok(done)
    }

    /// The sum of the hashes of all live rows (rule 13).
    pub fn hash(&self) -> [u8; 16] {
        self.sum.to_le_bytes()
    }

    /// The format in which rows are written. No row of the store is of a newer one.
    pub fn format(&self) -> u32 {
        let format = self
            .app(STORE_APP)
            .and_then(|app| app.see::<StoreFormat>(&()));
        format.map_or(FIRST, |format| format.no)
    }

    /// Write a row in the shape that the store has ([`write_row`]).
    pub(crate) fn write<R: Row>(&self, row: R, into: &mut Vec<u8>) -> Result<(R, u8), Unreadable> {
        if R::SINCE == FIRST && R::OLDER.is_empty() {
            encode_into(&row, into);
            return Ok((row, R::TABLE));
        }
        write_row(row, self.format(), into)
    }

    /// Apply one change; the bytes of the row before it are added to `before`.
    pub(crate) fn change(
        &mut self,
        change: Change<'_>,
        before: &mut Vec<u8>,
    ) -> Result<(), Unreadable> {
        let Change {
            app,
            table,
            put,
            bytes,
        } = change;
        self.with_app(app, |app| {
            Ok(((), app.replace_bytes(table, put, bytes, before)?))
        })
    }

    /// Apply the changes of a frame or a snapshot. Applying some of them again
    /// does no harm: a change is a whole row (rule 22).
    pub fn apply(&mut self, changes: &[u8]) -> Result<(), Unreadable> {
        let mut before = Vec::new();
        for change in Changes(changes) {
            before.clear();
            self.change(change?, &mut before)?;
        }
        Ok(())
    }

    /// The hash after these changes, without applying them: what a copy checks
    /// before it confirms a frame (rule 13).
    pub fn hash_after(&self, changes: &[u8]) -> Result<[u8; 16], Unreadable> {
        // The last change of a row decides; frames hold each row once, but a
        // reader does not rely on it.
        let mut rows: HashMap<(u32, u8, Vec<u8>), u128> = HashMap::new();
        let empty = App::default();
        let mut sum = self.sum;
        for change in Changes(changes) {
            let change = change?;
            let app = self.apps.get(&change.app).unwrap_or(&empty);
            let (key, before) = app.before(change.table, change.put, change.bytes)?;
            let hash = |number: u8, bytes: &[u8]| row_hash(change.app, number, bytes);
            let new = if change.put {
                hash(change.table, change.bytes)
            } else {
                0
            };
            let old = rows
                .insert((change.app, table_of(change.table), key), new)
                .unwrap_or_else(|| before.map_or(0, |(number, bytes)| hash(number, &bytes)));
            sum = sum.wrapping_sub(old).wrapping_add(new);
        }
        Ok(sum.to_le_bytes())
    }

    /// The next rows after `cursor` as changes, about `limit` bytes; `None` when
    /// all were given. Rows may change between two calls (rule 22).
    pub fn slice(
        &self,
        mut cursor: Cursor,
        limit: usize,
        into: &mut Vec<u8>,
    ) -> Result<Option<Cursor>, Unreadable> {
        let end = into.len() + limit;
        loop {
            let Some((&no, app)) = self.apps.range(cursor.app..).next() else {
                return Ok(None);
            };
            if no != cursor.app {
                cursor = Cursor {
                    app: no,
                    ..Cursor::default()
                };
            }
            let Some((table, _)) = TABLES.get(cursor.table) else {
                let Some(next) = no.checked_add(1) else {
                    return Ok(None);
                };
                cursor = Cursor {
                    app: next,
                    ..Cursor::default()
                };
                continue;
            };
            let room = end.saturating_sub(into.len()).max(1);
            let after = app.slice(
                *table,
                cursor.after.as_deref(),
                room,
                &mut |table, bytes| {
                    Change {
                        app: no,
                        table,
                        put: true,
                        bytes,
                    }
                    .write(into);
                },
            )?;
            if after.is_none() {
                cursor.table += 1;
            }
            cursor.after = after;
            if into.len() >= end {
                return Ok(Some(cursor));
            }
        }
    }

    /// The sum counted again from all rows (rule 13: every night, at each start).
    pub fn recount(&self) -> [u8; 16] {
        let mut sum = 0_u128;
        for app in self.apps.values() {
            app.each_row(|table, bytes| {
                sum = sum.wrapping_add(row_hash(app.no, table, bytes));
            });
        }
        sum.to_le_bytes()
    }

    /// Compare every index with one made new from the rows (rule 15), and count the rows
    /// and their bytes again. Names the first app and subject that differ.
    pub fn audit(&self) -> Result<(), String> {
        for app in self.apps.values() {
            if !app.is_counted_right() || self.busy.contains(&app.no) != (app.rows > 0) {
                return Err(format!(
                    "the rows of app {}, or their bytes, were counted wrong",
                    app.no
                ));
            }
            let new = app.rebuilt_index();
            for (subject, same) in [
                ("body", new.bodies == app.index.bodies),
                ("base", new.base == app.index.base),
                ("queue", new.queue == app.index.queue),
                ("work", new.work == app.index.work),
                ("trigger", new.trigger == app.index.trigger),
                ("store", new.store == app.index.store),
                ("state", new.state == app.index.state),
                ("cold", new.cold == app.index.cold),
                ("story", new.story == app.index.story),
            ] {
                if !same {
                    return Err(format!(
                        "the {subject} indexes of app {} differ from its rows",
                        app.no
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rustvello_proto::identifiers::TaskLanguage;

    use super::*;

    #[test]
    fn every_task_has_a_text_of_its_own() {
        let languages = [TaskLanguage::Rust, TaskLanguage::Python];
        let parts = [
            ("a", "b\nc"),
            ("a\nb", "c"),
            ("a.b", "c"),
            ("a", "b"),
            (".", "\n"),
        ];
        let mut texts = std::collections::BTreeSet::new();
        for language in languages {
            for (module, name) in parts {
                let task = TaskId::for_language(language, module, name);
                let text = task_text(&task);
                assert_eq!(text_task(&text), Some(task));
                assert!(texts.insert(text));
            }
        }
    }
}
