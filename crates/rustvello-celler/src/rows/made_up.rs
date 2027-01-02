//! A format 0 that never was: older shapes of three rows. With it the tests go the
//! whole way that a real step to format 2 will go: they start a store at 0, read and
//! write it with this program, and raise it to 1.

use rustvello_core::error::RustvelloResult;
use serde::{Deserialize, Serialize};

use super::format::{raise, StoreFormat};
use super::store::Canary;
use super::{table_of, Carry, Hist, St, Stat, TABLES};
use crate::body::Body;
use crate::id::{Id, Sym};
use crate::memory::MemoryStore;
use crate::row::{encode, row_hash, write_row, InTables, Older, Row};
use crate::state::{Change, Changes, Cursor, State, Unreadable, STORE_APP};
use crate::tx::Times;

/// No real table gets a number from here on.
pub(crate) const NUMBERS: u8 = 250;
pub(crate) const STAT: &[Older<Stat>] = &[Older::of::<StatV0>(250, 0)];
pub(crate) const HIST: &[Older<Hist>] = &[Older::of::<HistV0>(251, 0)];
pub(crate) const CARRY: &[Older<Carry>] = &[Older::of::<CarryV0>(252, 0)];

/// Without the time of the submission and the arguments.
#[derive(Serialize, Deserialize)]
pub(crate) struct StatV0 {
    id: Id,
    status: St,
    since: i64,
    runner: Option<Id>,
    task: Sym,
    call: u64,
    retries: u32,
    purge_at: Option<i64>,
    held: i64,
    start: u32,
}

impl From<StatV0> for Stat {
    fn from(old: StatV0) -> Self {
        Self {
            id: old.id,
            status: old.status,
            since: old.since,
            runner: old.runner,
            task: old.task,
            call: old.call,
            retries: old.retries,
            purge_at: old.purge_at,
            held: old.held,
            start: old.start,
            // The best that is known.
            created: old.since,
            args: None,
        }
    }
}

impl From<&Stat> for StatV0 {
    fn from(new: &Stat) -> Self {
        let new = new.clone();
        Self {
            id: new.id,
            status: new.status,
            since: new.since,
            runner: new.runner,
            task: new.task,
            call: new.call,
            retries: new.retries,
            purge_at: new.purge_at,
            held: new.held,
            start: new.start,
        }
    }
}

/// Without a note. Rows of this kind stand in the lists of a file too.
#[derive(Serialize, Deserialize)]
pub(crate) struct HistV0 {
    run: Id,
    seq: u64,
    status: St,
    owner: Option<Id>,
    at: i64,
    writer: Option<Id>,
    registered_by: Option<Id>,
    seen: Option<i64>,
}

impl From<HistV0> for Hist {
    fn from(old: HistV0) -> Self {
        Self {
            run: old.run,
            seq: old.seq,
            status: old.status,
            owner: old.owner,
            at: old.at,
            writer: old.writer,
            registered_by: old.registered_by,
            seen: old.seen,
            note: None,
        }
    }
}

impl From<&Hist> for HistV0 {
    fn from(new: &Hist) -> Self {
        let new = new.clone();
        Self {
            run: new.run,
            seq: new.seq,
            status: new.status,
            owner: new.owner,
            at: new.at,
            writer: new.writer,
            registered_by: new.registered_by,
            seen: new.seen,
        }
    }
}

/// The other way round. A row that is kept as its bytes, and with a text.
#[derive(Serialize, Deserialize)]
pub(crate) struct CarryV0 {
    carry: Body,
    run: Id,
}

impl From<CarryV0> for Carry {
    fn from(old: CarryV0) -> Self {
        Self {
            run: old.run,
            carry: old.carry,
        }
    }
}

impl From<&Carry> for CarryV0 {
    fn from(new: &Carry) -> Self {
        Self {
            run: new.run.clone(),
            carry: new.carry.clone(),
        }
    }
}

/// The change that makes a new store one of format 0. Only a frame can say that: no
/// call gets below format 1.
pub(crate) fn begin_at_0() -> Vec<u8> {
    let format = encode(&StoreFormat { no: 0, at: 0 });
    change(STORE_APP, StoreFormat::TABLE, Some(&format), &[])
}

/// One change as a frame has it: the bytes of a row, or a key to delete.
fn change(app: u32, table: u8, row: Option<&[u8]>, key: &[u8]) -> Vec<u8> {
    let mut change = Vec::new();
    Change {
        app,
        table,
        put: row.is_some(),
        bytes: row.unwrap_or(key),
    }
    .write(&mut change);
    change
}

/// Put a row in the shape of a format.
fn put<R: Row>(row: R, format: u32) -> Vec<u8> {
    let mut bytes = Vec::new();
    let (_, table) = write_row(row, format, &mut bytes).unwrap();
    change(1, table, Some(&bytes), &[])
}

fn delete<R: Row>(key: &R::Key) -> Vec<u8> {
    change(1, R::TABLE, None, &encode(key))
}

fn stat(run: u64, since: i64) -> Stat {
    Stat {
        id: Id::new(&format!("run-{run}")),
        status: St(11),
        since,
        runner: Some(Id::new("w")),
        task: Sym(3),
        call: run,
        retries: 1,
        purge_at: None,
        held: since,
        start: 0,
        created: since - 5,
        args: None,
    }
}

fn carry(run: u64, text: &str) -> Carry {
    Carry {
        run: Id::new(&format!("run-{run}")),
        carry: Body::Here(std::sync::Arc::from(text.as_bytes())),
    }
}

/// The numbers of the changes, in their order.
fn numbers(changes: &[u8]) -> Vec<u8> {
    Changes(changes)
        .map(|change| change.unwrap().table)
        .collect()
}

/// Two programs in a group have to work out the same hash. It is worked out here from
/// the log alone, as the last write of every row, without a word about shapes.
#[test]
fn the_state_hash_follows_from_the_last_write_of_every_row() {
    let mut dice = 7_u64;
    let mut next = |below: u64| {
        dice = dice
            .wrapping_mul(0x5851_f42d_4c95_7f2d)
            .wrapping_add(0x1405_7b7e_f767_814f);
        (dice >> 33) % below
    };
    let mut state = State::default();
    let mut last = std::collections::BTreeMap::new();
    for step in 0..400 {
        let (run, format) = (next(6), u32::from(next(3) > 0));
        let (id, since) = (Id::new(&format!("run-{run}")), 100 + next(3) as i64);
        let change = match next(5) {
            0 => delete::<Stat>(&id),
            1 => delete::<Carry>(&id),
            2 => put(carry(run, &since.to_string()), format),
            _ => put(stat(run, since), format),
        };
        let after = state.hash_after(&change).unwrap();
        state.apply(&change).unwrap();
        let one = Changes(&change).next().unwrap().unwrap();
        let row = (table_of(one.table), id);
        if one.put {
            last.insert(row, row_hash(1, one.table, one.bytes));
        } else {
            last.remove(&row);
        }
        let sum = last.values().fold(0_u128, |sum, n| sum.wrapping_add(*n));
        assert_eq!(state.hash(), sum.to_le_bytes(), "step {step}");
        assert_eq!((after, state.recount()), (state.hash(), state.hash()));
        state.audit().unwrap();
    }
    // A snapshot holds the rows as they were written, and one more start changes nothing.
    let mut snapshot = Vec::new();
    let mut cursor = Some(Cursor::default());
    while let Some(from) = cursor {
        cursor = state.slice(from, 64, &mut snapshot).unwrap();
    }
    let used = numbers(&snapshot);
    for number in [250, Stat::TABLE, 252, Carry::TABLE] {
        assert!(used.contains(&number), "no row of shape {number}: {used:?}");
    }
    let mut again = State::default();
    again.apply(&snapshot).unwrap();
    assert_eq!(again.hash(), state.hash());
    let mut copied = Vec::new();
    let end = again.slice(Cursor::default(), 1 << 20, &mut copied);
    assert_eq!(end, Ok(None));
    assert_eq!(copied, snapshot);
}

#[test]
fn a_store_writes_its_own_format_until_a_person_raises_it() {
    let store = MemoryStore::new();
    let mut engine = store.engine();
    let mut copy = State::default();
    engine.state.apply(&begin_at_0()).unwrap();
    copy.apply(&begin_at_0()).unwrap();
    let row = stat(1, 100);
    let id = row.id.clone();

    engine.begin(Some(1), Times::default());
    engine
        .upkeep(|tx| {
            tx.enter_no(1);
            tx.put(row.clone())?;
            tx.put(carry(1, "a"))
        })
        .unwrap();
    // A field that the store does not have yet is not in memory either.
    let seen = engine.state.app(1).unwrap().get::<Stat>(&id).unwrap();
    assert_eq!((seen.created, row.created), (100, 95));
    // What a failed call takes back is the old row in its old shape.
    let hash = engine.state.hash();
    engine
        .upkeep(|tx| -> RustvelloResult<()> {
            raise(tx, 1)?;
            tx.enter_no(1);
            tx.put(row.clone())?;
            tx.delete::<Carry>(&id)?;
            Err(Unreadable::Cut.into())
        })
        .unwrap_err();
    assert_eq!((engine.state.hash(), engine.state.recount()), (hash, hash));
    let changes = engine.end().0.unwrap().changes;
    assert_eq!(numbers(&changes), [250, 252]);
    copy.apply(&changes).unwrap();

    engine.begin(Some(2), Times::default());
    engine.upkeep(|tx| raise(tx, 1)).unwrap();
    engine
        .upkeep(|tx| {
            tx.enter_no(1);
            tx.put(row.clone())
        })
        .unwrap();
    let changes = engine.end().0.unwrap().changes;
    // The step is one row; the others get their new shape when they change.
    assert_eq!(numbers(&changes), [StoreFormat::TABLE, Stat::TABLE]);
    copy.apply(&changes).unwrap();
    let app = engine.state.app(1).unwrap();
    assert_eq!(app.get::<Stat>(&id), Some(row));
    assert_eq!(app.get::<Carry>(&id), Some(carry(1, "a")));
    assert_eq!(copy.hash(), engine.state.hash());
}

#[test]
fn a_row_of_a_newer_version_is_refused_and_not_half_read() {
    let mut bytes = encode(&stat(1, 100));
    let write = |table: u8, bytes: &[u8]| {
        let change = change(1, table, Some(bytes), &[]);
        State::default().apply(&change)
    };
    write(Stat::TABLE, &bytes).unwrap();
    let unknown = (1..NUMBERS).find(|n| table_of(*n) == 0).unwrap();
    assert_eq!(write(unknown, &bytes), Err(Unreadable::Table(unknown)));
    // A field more at the end.
    bytes.push(0);
    let error = write(Stat::TABLE, &bytes).unwrap_err().to_string();
    assert!(
        error.contains("stats") && error.contains("newer"),
        "{error}"
    );
}

#[test]
fn a_new_table_waits_for_the_step() {
    let error = write_row(Canary { at: 1 }, 0, &mut Vec::new()).unwrap_err();
    let error = error.to_string();
    assert!(
        error.contains("canary") && error.contains("finalize"),
        "{error}"
    );
}

#[test]
fn every_shape_has_a_number_of_its_own() {
    for (table, name) in TABLES {
        assert_eq!(table_of(*table), *table, "{name}");
        assert!(*table < NUMBERS, "{name}");
    }
    let tables = [Stat::TABLE, Hist::TABLE, Carry::TABLE];
    assert_eq!([250, 251, 252].map(table_of), tables);
    assert_eq!([0, 255].map(table_of), [0, 0]);
}
