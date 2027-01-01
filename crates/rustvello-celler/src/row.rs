//! Rows and tables: everything the store knows is a row in a table.
//!
//! A row is encoded the same way in memory, in the log and in a snapshot. The
//! state hash is the sum of the hashes of these bytes (rule 13).
//!
//! # When the shape of a row changes (rule 26)
//!
//! In the log, in snapshots and in files of finished runs a number stands with every
//! row. It says of which table the row is, and in which shape: a new shape keeps the
//! number of the table, and the shape before gets a number of its own ([`Older`]). So
//! the bytes say by themselves how they are read, next to newer ones and years later.
//!
//! In a group, two versions of the program hold the same state for a while, and
//! their hashes have to be equal. They are, because of one rule: **the hash counts the
//! bytes of the last write of a row, with the number that stood there.**
//!
//! - Nobody makes the bytes of a row new only because it knows a newer shape: no copy,
//!   no start, no snapshot. In memory a row has today's shape, and [`Table`] remembers
//!   which ones were written in an older one, so that these bytes can be made again.
//! - In which shape a row is written follows from the format of the store
//!   ([`crate::rows::format`]), which is a row that all have. It does not follow from
//!   what the program of the writer knows. The format rises when a person says so, once
//!   all can read it.

use std::borrow::Cow;
use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::hash::Hash;
use std::ops::{Bound, RangeBounds};

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::body::Body;
use crate::map::Spread;
use crate::rows::FIRST;
use crate::state::{App, Index, Unreadable};

/// One kind of row. The tables and their numbers are listed in [`crate::rows`].
pub trait Row:
    InTables + Clone + PartialEq + Debug + Serialize + DeserializeOwned + Send + Sync + 'static
{
    type Key: Ord + Hash + Clone + Debug + Serialize + DeserializeOwned + Send + Sync + 'static;
    /// How it is kept in memory: `Self` for rows that are read or changed all the
    /// time, [`Packed`] (encoded, about a third of the size) for the others.
    type Kept: Keep<Self>;

    /// For tables with a row for every run, whose keys are looked up one by one and
    /// seldom walked over: see [`Spread`].
    const SPREAD: bool = false;
    /// Refuses a change that must never be written (rule 14).
    const CHECK: Option<Check<Self>> = None;
    /// The first format that has this table.
    const SINCE: u32 = FIRST;
    /// The shapes that its rows had before, the oldest first.
    const OLDER: &'static [Older<Self>] = &[];

    fn key(&self) -> Self::Key;

    /// Bring the indexes from `old` to `new`. An index holds nothing that does
    /// not follow from the rows (rule 15): the auditor rebuilds and compares.
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let _ = (old, new, index);
    }

    /// Every [`Body`] of the row. A row that holds one must say so here: the log
    /// file with the text goes away when no row names it any more.
    fn each_body(&mut self, with: &mut dyn FnMut(&mut Body)) {
        let _ = with;
    }

    /// How many usual rows its removal costs, for calls that delete slices
    /// (rule 27): more than one when it has an index entry for each of many ids.
    fn weight(&self) -> usize {
        1
    }
}

/// The row before and after a change, and the state before it.
pub type Check<R> = fn(Option<&R>, Option<&R>, &App) -> Result<(), String>;

/// A shape that the rows of a table had in older formats. It stays here for as long
/// as a store, a backup or a file of finished runs may have such rows.
pub struct Older<R> {
    /// The number that stands with these rows. Never one that was used before.
    pub table: u8,
    /// The last format whose stores get rows of this shape.
    pub last: u32,
    read: fn(&[u8]) -> Result<R, Unreadable>,
    write: fn(&R, &mut Vec<u8>),
}

impl<R: Row> Older<R> {
    /// Rows that were written as an `O`. The two conversions are the whole change of
    /// the format. The key has to stay the same: another key is another table.
    pub const fn of<O>(table: u8, last: u32) -> Self
    where
        O: Serialize + DeserializeOwned + Into<R> + for<'a> From<&'a R>,
    {
        Self {
            table,
            last,
            read: Self::read_as::<O>,
            write: Self::write_as::<O>,
        }
    }

    fn read_as<O: DeserializeOwned + Into<R>>(bytes: &[u8]) -> Result<R, Unreadable> {
        decode::<O>(R::NAME, bytes).map(Into::into)
    }

    fn write_as<O: Serialize + for<'a> From<&'a R>>(row: &R, into: &mut Vec<u8>) {
        encode_into(&O::from(row), into);
    }

    fn with(number: u8) -> Option<&'static Self> {
        R::OLDER.iter().find(|older| older.table == number)
    }
}

/// A row to be put: its bytes, and the number that says their shape.
pub(crate) struct New<'a, R> {
    pub row: R,
    pub number: u8,
    pub bytes: &'a [u8],
}

impl<'a, R: Row> New<'a, R> {
    pub fn read(number: u8, bytes: &'a [u8]) -> Result<Self, Unreadable> {
        Ok(Self {
            row: read_row(number, bytes)?,
            number,
            bytes,
        })
    }
}

/// Read a row in the shape that the number says.
pub(crate) fn read_row<R: Row>(number: u8, bytes: &[u8]) -> Result<R, Unreadable> {
    if number == R::TABLE {
        return decode(R::NAME, bytes);
    }
    let older = Older::<R>::with(number).ok_or(Unreadable::Table(number))?;
    (older.read)(bytes)
}

/// Write a row in the shape for a store of this format, to the end of `into`. The
/// answer is the row as these bytes say it, and their number: what the older shape
/// has no field for is lost here, and not later when a copy reads it.
pub(crate) fn write_row<R: Row>(
    row: R,
    format: u32,
    into: &mut Vec<u8>,
) -> Result<(R, u8), Unreadable> {
    if format < R::SINCE {
        return Err(Unreadable::Early {
            table: R::NAME,
            since: R::SINCE,
            format,
        });
    }
    let Some(older) = R::OLDER.iter().find(|older| format <= older.last) else {
        encode_into(&row, into);
        return Ok((row, R::TABLE));
    };
    let start = into.len();
    (older.write)(&row, into);
    Ok(((older.read)(&into[start..])?, older.table))
}

/// A row in the newest shape that a store of this format has, and its number. `None`:
/// it has it already.
pub(crate) fn in_newest_shape<R: Row>(
    number: u8,
    bytes: &[u8],
    format: u32,
) -> Result<Option<(u8, Vec<u8>)>, Unreadable> {
    let older = R::OLDER.iter().find(|older| format <= older.last);
    if older.map_or(R::TABLE, |older| older.table) == number {
        return Ok(None);
    }
    let mut into = Vec::with_capacity(bytes.len());
    let (_, number) = write_row(read_row::<R>(number, bytes)?, format, &mut into)?;
    Ok(Some((number, into)))
}

/// The bytes of a row in today's shape: for memory, and for people.
pub(crate) fn in_todays_shape<R: Row>(
    number: u8,
    bytes: &[u8],
) -> Result<Cow<'_, [u8]>, Unreadable> {
    if number == R::TABLE {
        return Ok(Cow::Borrowed(bytes));
    }
    read_row::<R>(number, bytes).map(|row| Cow::Owned(encode(&row)))
}

/// Read a value of which `bytes` have to be the whole encoding. More than it needs
/// is no harmless end but a field that this program does not know.
pub(crate) fn decode<T: DeserializeOwned>(
    table: &'static str,
    bytes: &[u8],
) -> Result<T, Unreadable> {
    let unreadable = |message: String| Unreadable::Row { table, message };
    match postcard::take_from_bytes(bytes) {
        Ok((value, [])) => Ok(value),
        Ok((_, more)) => Err(unreadable(format!(
            "it goes on for {} bytes: a newer version wrote it",
            more.len()
        ))),
        Err(error) => Err(unreadable(error.to_string())),
    }
}

/// Written by the list in [`crate::rows`].
pub trait InTables: Sized {
    const TABLE: u8;
    const NAME: &'static str;
    fn table(tables: &crate::rows::Tables) -> &Table<Self>
    where
        Self: Row;
    fn table_mut(tables: &mut crate::rows::Tables) -> &mut Table<Self>
    where
        Self: Row;
}

pub trait Keep<R>: Send + Sync {
    fn keep(row: R, bytes: &[u8]) -> Self;
    fn row(&self) -> R;
    /// Look at the row where it is kept, without a copy when it is kept as itself.
    fn look<T>(&self, with: impl FnOnce(&R) -> T) -> T;
    /// The same for [`Row::each_body`], which wants to change it.
    fn look_mut<T>(&mut self, with: impl FnOnce(&mut R) -> T) -> T;
    /// Whether it is the row `row`, whose encoding in today's shape is `bytes`.
    fn is(&self, row: &R, bytes: &[u8]) -> bool;
    /// Add its encoding in today's shape to `into`.
    fn write(&self, into: &mut Vec<u8>);
}

impl<R: Row> Keep<R> for R {
    fn keep(row: R, _: &[u8]) -> Self {
        row
    }
    fn row(&self) -> R {
        self.clone()
    }
    fn look<T>(&self, with: impl FnOnce(&R) -> T) -> T {
        with(self)
    }
    fn look_mut<T>(&mut self, with: impl FnOnce(&mut R) -> T) -> T {
        with(self)
    }
    fn is(&self, row: &R, _: &[u8]) -> bool {
        self == row
    }
    fn write(&self, into: &mut Vec<u8>) {
        encode_into(self, into);
    }
}

/// A row as its bytes in today's shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Packed(Box<[u8]>);

impl<R: Row> Keep<R> for Packed {
    fn keep(_: R, bytes: &[u8]) -> Self {
        Self(bytes.into())
    }
    fn row(&self) -> R {
        postcard::from_bytes(&self.0)
            .unwrap_or_else(|error| unreachable!("bytes that were a row: {error}"))
    }
    fn look<T>(&self, with: impl FnOnce(&R) -> T) -> T {
        with(&Keep::<R>::row(self))
    }
    fn look_mut<T>(&mut self, with: impl FnOnce(&mut R) -> T) -> T {
        with(&mut Keep::<R>::row(self))
    }
    fn is(&self, _: &R, bytes: &[u8]) -> bool {
        *self.0 == *bytes
    }
    fn write(&self, into: &mut Vec<u8>) {
        into.extend_from_slice(&self.0);
    }
}

/// What a row takes in memory besides its bytes: keys, trees, index entries.
const ROW_COSTS: u64 = 160;

pub struct Table<R: Row> {
    rows: Rows<R::Key, R::Kept>,
    /// The bytes of the last writes of all rows, counted as rows come and go.
    bytes: u64,
    /// The rows whose last write had an older shape, with the number of that shape.
    older: BTreeMap<R::Key, u8>,
}

enum Rows<K, V> {
    Tree(BTreeMap<K, V>),
    Spread(Spread<K, V>),
}

impl<R: Row> Default for Table<R> {
    fn default() -> Self {
        let rows = if R::SPREAD {
            Rows::Spread(Spread::default())
        } else {
            Rows::Tree(BTreeMap::new())
        };
        Self {
            rows,
            bytes: 0,
            older: BTreeMap::new(),
        }
    }
}

/// A walk over one of two kinds of tables.
enum Walk<A, B> {
    Tree(A),
    Spread(B),
}

impl<A: Iterator, B: Iterator<Item = A::Item>> Iterator for Walk<A, B> {
    type Item = A::Item;
    fn next(&mut self) -> Option<A::Item> {
        match self {
            Self::Tree(rows) => rows.next(),
            Self::Spread(rows) => rows.next(),
        }
    }
}

impl<A: DoubleEndedIterator, B: DoubleEndedIterator<Item = A::Item>> DoubleEndedIterator
    for Walk<A, B>
{
    fn next_back(&mut self) -> Option<A::Item> {
        match self {
            Self::Tree(rows) => rows.next_back(),
            Self::Spread(rows) => rows.next_back(),
        }
    }
}

impl<R: Row> Table<R> {
    pub fn get(&self, key: &R::Key) -> Option<R> {
        self.kept(key).map(Keep::row)
    }

    pub fn has(&self, key: &R::Key) -> bool {
        self.kept(key).is_some()
    }

    pub fn len(&self) -> usize {
        match &self.rows {
            Rows::Tree(rows) => rows.len(),
            Rows::Spread(rows) => rows.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// About how much memory the rows take. Rows that are read all the time are kept
    /// as structs, twice as large as their bytes.
    pub(crate) fn memory(&self) -> u64 {
        self.len() as u64 * ROW_COSTS + 2 * self.bytes
    }

    /// [`Self::change`] put a row of `came` bytes in the place of one of `went` bytes.
    pub(crate) fn weigh(&mut self, came: usize, went: usize) {
        self.bytes = (self.bytes + came as u64).saturating_sub(went as u64);
    }

    /// Whether the bytes were counted right.
    pub(crate) fn is_counted_right(&self) -> bool {
        let mut bytes = 0;
        self.slice(None, usize::MAX, |_, row| bytes += row.len() as u64);
        bytes == self.bytes
    }

    fn walk(
        &self,
        keys: impl RangeBounds<R::Key>,
    ) -> impl DoubleEndedIterator<Item = (&R::Key, &R::Kept)> + '_ {
        match &self.rows {
            Rows::Tree(rows) => Walk::Tree(rows.range(keys)),
            Rows::Spread(rows) => Walk::Spread(rows.range(keys)),
        }
    }

    /// Rows in the order of their keys.
    pub fn range(&self, keys: impl RangeBounds<R::Key>) -> impl DoubleEndedIterator<Item = R> + '_ {
        self.walk(keys).map(|(_, kept)| kept.row())
    }

    pub fn all(&self) -> impl DoubleEndedIterator<Item = R> + '_ {
        self.walk(..).map(|(_, kept)| kept.row())
    }

    /// The first key that is not before `from`.
    pub fn next_key(&self, from: &R::Key) -> Option<&R::Key> {
        let after = (Bound::Included(from.clone()), Bound::Unbounded);
        let next = self.walk(after).next();
        next.map(|(key, _)| key)
    }

    /// The row as it is kept.
    pub(crate) fn kept(&self, key: &R::Key) -> Option<&R::Kept> {
        match &self.rows {
            Rows::Tree(rows) => rows.get(key),
            Rows::Spread(rows) => rows.get(key),
        }
    }

    /// The number that stood with the last write of a row.
    fn number(&self, key: &R::Key) -> u8 {
        self.older.get(key).copied().unwrap_or(R::TABLE)
    }

    /// Whether the last write of this row was just `new`.
    pub(crate) fn holds(&self, key: &R::Key, new: &New<'_, R>) -> Result<bool, Unreadable> {
        let kept = self.kept(key).filter(|_| self.number(key) == new.number);
        let Some(old) = kept else {
            return Ok(false);
        };
        Ok(old.is(&new.row, &in_todays_shape::<R>(new.number, new.bytes)?))
    }

    /// The bytes of the last write of a row, and the number that stood with them.
    pub(crate) fn written(&self, key: &R::Key) -> Option<(u8, Vec<u8>)> {
        let (kept, number) = (self.kept(key)?, self.number(key));
        let mut bytes = Vec::new();
        write_kept::<R>(kept, number, &mut bytes);
        Some((number, bytes))
    }

    /// Put a row, or remove one; `None` when nothing is to be done. The answer is the
    /// number that stood with the last write of the row before, if there was one. The
    /// bytes of that write are added to `before`, and `index` gets to see that row and
    /// the new one.
    pub(crate) fn change(
        &mut self,
        key: R::Key,
        new: Option<New<'_, R>>,
        before: &mut Vec<u8>,
        index: impl FnOnce(Option<&mut R>, Option<&mut R>),
    ) -> Result<Option<Option<u8>>, Unreadable> {
        let was = self.number(&key);
        let Some(new) = new else {
            let old = match &mut self.rows {
                Rows::Tree(rows) => rows.remove(&key),
                Rows::Spread(rows) => rows.remove(&key),
            };
            let Some(mut old) = old else {
                return Ok(None);
            };
            self.older.remove(&key);
            write_kept::<R>(&old, was, before);
            old.look_mut(|old| index(Some(old), None));
            return Ok(Some(Some(was)));
        };
        let bytes = in_todays_shape::<R>(new.number, new.bytes)?;
        let (mut row, number) = (new.row, new.number);
        if number != R::TABLE {
            self.older.insert(key.clone(), number);
        } else if was != R::TABLE {
            self.older.remove(&key);
        }
        match &mut self.rows {
            Rows::Tree(rows) => match rows.entry(key) {
                Entry::Occupied(mut place) => {
                    let old = place.get_mut();
                    return Ok(exchange(old, was, (row, number, &*bytes), before, index));
                }
                Entry::Vacant(place) => {
                    index(None, Some(&mut row));
                    place.insert(R::Kept::keep(row, &bytes));
                }
            },
            Rows::Spread(rows) => {
                let place = rows.find(&key);
                if let Some(old) = rows.at(place) {
                    return Ok(exchange(old, was, (row, number, &*bytes), before, index));
                }
                index(None, Some(&mut row));
                rows.put(place, key, R::Kept::keep(row, &bytes));
            }
        }
        Ok(Some(None))
    }

    /// The next rows after `after`, each with the number and the bytes of its last
    /// write, until `limit` bytes are reached.
    pub(crate) fn slice(
        &self,
        after: Option<R::Key>,
        limit: usize,
        mut row: impl FnMut(u8, &[u8]),
    ) -> Option<R::Key> {
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut size = 0;
        let mut last = None;
        let mut bytes = Vec::new();
        for (key, kept) in self.walk((from, Bound::Unbounded)) {
            let number = self.number(key);
            bytes.clear();
            write_kept::<R>(kept, number, &mut bytes);
            size += bytes.len();
            row(number, &bytes);
            if size >= limit {
                last = Some(key.clone());
                break;
            }
        }
        last
    }
}

/// Add the bytes of the last write of a row to `into`.
fn write_kept<R: Row>(kept: &R::Kept, number: u8, into: &mut Vec<u8>) {
    match Older::<R>::with(number) {
        None => kept.write(into),
        Some(older) => kept.look(|row| (older.write)(row, into)),
    }
}

/// One row for another, as [`Table::change`] does it. `new`: the row, its number and
/// its bytes in today's shape.
fn exchange<R: Row>(
    old: &mut R::Kept,
    was: u8,
    (mut row, number, bytes): (R, u8, &[u8]),
    before: &mut Vec<u8>,
    index: impl FnOnce(Option<&mut R>, Option<&mut R>),
) -> Option<Option<u8>> {
    if was == number && old.is(&row, bytes) {
        return None;
    }
    write_kept::<R>(old, was, before);
    old.look_mut(|old| index(Some(old), Some(&mut row)));
    *old = R::Kept::keep(row, bytes);
    Some(Some(was))
}

/// The one encoding of rows and keys: compact, and the same bytes for the same value.
pub fn encode<T: Serialize + ?Sized>(value: &T) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(64);
    encode_into(value, &mut bytes);
    bytes
}

/// [`encode`] at the end of `into`, which has its memory already.
pub fn encode_into<T: Serialize + ?Sized>(value: &T, into: &mut Vec<u8>) {
    postcard::serialize_with_flavor(value, AtEnd(into))
        .unwrap_or_else(|error| unreachable!("rows can be encoded: {error}"));
}

struct AtEnd<'a>(&'a mut Vec<u8>);

impl postcard::ser_flavors::Flavor for AtEnd<'_> {
    type Output = ();
    #[inline]
    fn try_push(&mut self, byte: u8) -> postcard::Result<()> {
        self.0.push(byte);
        Ok(())
    }
    #[inline]
    fn try_extend(&mut self, bytes: &[u8]) -> postcard::Result<()> {
        self.0.extend_from_slice(bytes);
        Ok(())
    }
    fn finalize(self) -> postcard::Result<()> {
        Ok(())
    }
}

/// The hash of one live row, for the sum over all of them.
pub fn row_hash(app: u32, table: u8, bytes: &[u8]) -> u128 {
    xxhash_rust::xxh3::xxh3_128_with_seed(bytes, u64::from(app) << 8 | u64::from(table))
}

/// Move an entry of an ordered or hashed set index; nothing to do when it stays.
#[macro_export]
#[doc(hidden)]
macro_rules! reindex {
    ($set:expr, $old:expr, $new:expr) => {{
        let (old, new) = ($old, $new);
        if old != new {
            if let Some(old) = old {
                $set.remove(&old);
            }
            if let Some(new) = new {
                $set.insert(new);
            }
        }
    }};
}

/// Change a counter kept in a map; an entry at zero goes away.
pub fn count<K: Ord>(map: &mut BTreeMap<K, u64>, key: K, up: bool) {
    let n = map.entry(key);
    match n {
        std::collections::btree_map::Entry::Vacant(entry) => {
            if up {
                entry.insert(1);
            }
        }
        std::collections::btree_map::Entry::Occupied(mut entry) => {
            if up {
                *entry.get_mut() += 1;
            } else if *entry.get() <= 1 {
                entry.remove();
            } else {
                *entry.get_mut() -= 1;
            }
        }
    }
}
