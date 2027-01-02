//! Writing a file of finished runs. Runs on a thread of its own.

use rustvello_celler_log::folder::NewFile;
use rustvello_celler_log::table::TableWriter;
use rustvello_celler_log::LogError;
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use xxhash_rust::xxh3::xxh3_128;

use super::keys::{self, section, Known};
use crate::body::Body;
use crate::id::Id;
use crate::row::{read_row, InTables};
use crate::rows::cold::ColdFile;
use crate::rows::{row_bodies, table_of, FlowRun, Hist, Run, Stat};
use crate::state::{Change, Changes, Unreadable};

/// All rows of one run, as changes.
pub(crate) struct Taken {
    pub(crate) id: Id,
    pub(crate) rows: Vec<u8>,
}

/// Entries of one section, collected without memory of their own for each.
#[derive(Default)]
struct Lines {
    bytes: Vec<u8>,
    /// Begin of the key, begin and end of the value.
    places: Vec<(u32, u32, u32)>,
}

impl Lines {
    fn add(&mut self, key: &[u8], n: u32, rest: &[&[u8]]) -> RustvelloResult<()> {
        let begin = self.bytes.len();
        self.bytes.extend_from_slice(key);
        let value = self.bytes.len();
        self.bytes.extend_from_slice(&n.to_be_bytes());
        for part in rest {
            self.bytes.extend_from_slice(part);
        }
        let place = |at: usize| u32::try_from(at).ok();
        let places = place(begin).zip(place(value)).zip(place(self.bytes.len()));
        let ((begin, value), end) =
            places.ok_or_else(|| failed(&"more than 4 GiB of keys for one file"))?;
        self.places.push((begin, value, end));
        Ok(())
    }

    fn write(mut self, section: u8, filter: bool, table: &mut TableWriter) -> RustvelloResult<()> {
        let bytes = &self.bytes;
        let key = |place: &(u32, u32, u32)| &bytes[place.0 as usize..place.1 as usize];
        self.places.sort_by(|a, b| key(a).cmp(key(b)));
        // A worker can stand in the history of a run many times.
        self.places.dedup_by(|a, b| key(a) == key(b));
        table.section(section, filter).map_err(from_log)?;
        for place in &self.places {
            let value = &bytes[place.1 as usize..place.2 as usize];
            table.add(key(place), value).map_err(from_log)?;
        }
        Ok(())
    }
}

/// The sections with an entry per run and list, in the order of the file.
pub(crate) const LISTS: [u8; 10] = [
    section::TASKS,
    section::CALLS,
    section::FLOWS,
    section::PARENTS,
    section::WORKERS,
    section::ATTEMPTS,
    section::HISTORY,
    section::TYPES,
    section::PURGES,
    section::USES,
];

/// A finished file, what its row will say, and the hash of each run's rows.
pub(crate) struct Written {
    pub(crate) file: NewFile,
    pub(crate) row: ColdFile,
    pub(crate) runs: Vec<(Id, u128)>,
}

pub(crate) fn rows_hash(rows: &[u8]) -> u128 {
    xxh3_128(rows)
}

/// `format`: the one of the store. No row in the file is of a newer one.
pub(crate) fn write(
    name: &str,
    format: u32,
    mut runs: Vec<Taken>,
    mut table: TableWriter,
) -> RustvelloResult<Written> {
    runs.sort_by(|a, b| a.id.cmp(&b.id));
    runs.dedup_by(|a, b| a.id == b.id);
    let uuids = runs.iter().all(|run| matches!(run.id, Id::Uuid(_)));
    let mut file = Making {
        row: ColdFile {
            no: 0,
            name: name.into(),
            hash: [0; 16],
            size: 0,
            runs: u32::try_from(runs.len()).map_err(|_| failed(&"too many runs for one file"))?,
            sealed: 0,
            closed: false,
            uuids,
            created: (i64::MAX, i64::MIN),
            history: None,
            purge_from: None,
            lowest: None,
            states: 0,
            counts: Vec::new(),
            flows: Vec::new(),
        },
        ids: Lines::default(),
        has: Lines::default(),
        lists: LISTS.map(|section| (section, Lines::default())),
        key: Vec::new(),
    };
    let mut hashes = Vec::with_capacity(runs.len());
    table.section(section::RUNS, false).map_err(from_log)?;
    for (n, run) in (0..).zip(runs) {
        file.run(n, &run)?;
        table
            .add(&u32::to_be_bytes(n), &run.rows)
            .map_err(from_log)?;
        hashes.push((run.id, rows_hash(&run.rows)));
    }
    file.ids.write(section::IDS, true, &mut table)?;
    for (section, lines) in file.lists {
        lines.write(section, false, &mut table)?;
    }
    file.has.write(section::HAS, true, &mut table)?;
    let done = table.finish(&format.to_le_bytes()).map_err(from_log)?;
    let mut row = file.row;
    row.hash = done.hash();
    row.size = done.size();
    Ok(Written {
        file: done,
        row,
        runs: hashes,
    })
}

struct Making {
    row: ColdFile,
    ids: Lines,
    has: Lines,
    lists: [(u8, Lines); LISTS.len()],
    /// The key that is being put together.
    key: Vec<u8>,
}

impl Making {
    /// An entry of a list: what the list is about, what orders it, the id, and the
    /// row when it is one of [`section::has_rows`].
    fn entry(
        &mut self,
        section: u8,
        prefix: &[u8],
        order: &[u8],
        (n, id): (u32, &Id),
        row: Option<&Change<'_>>,
    ) -> RustvelloResult<()> {
        self.key.clear();
        self.key.extend_from_slice(prefix);
        self.key.extend_from_slice(order);
        keys::put_id(self.row.uuids, &mut self.key, id);
        let lines = self.lists.iter_mut().find(|(number, _)| *number == section);
        if let Some((_, lines)) = lines {
            match row {
                Some(row) => lines.add(&self.key, n, &[&[row.table], row.bytes])?,
                None => lines.add(&self.key, n, &[])?,
            }
        }
        if !prefix.is_empty() {
            self.has.add(&keys::has(section, prefix), 0, &[])?;
        }
        Ok(())
    }

    /// An entry of a list of runs by the time in one of their rows.
    fn submitted(
        &mut self,
        section: u8,
        prefix: &[u8],
        at: i64,
        of: (u32, &Id),
        row: Option<&Change<'_>>,
    ) -> RustvelloResult<()> {
        let (first, last) = self.row.created;
        self.row.created = (first.min(at), last.max(at));
        self.entry(section, prefix, &keys::time(at), of, row)
    }

    fn run(&mut self, n: u32, run: &Taken) -> RustvelloResult<()> {
        let of = (n, &run.id);
        let changes = Changes(&run.rows).collect::<Result<Vec<_>, _>>()?;
        let stat = changes
            .iter()
            .find(|row| table_of(row.table) == Stat::TABLE);
        let stat = stat.ok_or_else(|| failed(&"a run without a status"))?;
        let stat: Stat = read_row(stat.table, stat.bytes)?;
        let mut kind = None;
        for change in &changes {
            let (table, bytes) = (change.table, change.bytes);
            self.lowest(table, bytes)?;
            match table_of(table) {
                Run::TABLE => {
                    let row: Run = read_row(table, bytes)?;
                    let at = row.created;
                    if let Some(parent) = &row.parent {
                        let parent = keys::short_text(parent);
                        self.submitted(section::PARENTS, &parent, at, of, None)?;
                    }
                    if let Some(flow) = &row.flow {
                        let flow = flow.id.short().to_be_bytes();
                        self.submitted(section::FLOWS, &flow, at, of, None)?;
                    }
                    let call = row.call.short();
                    if call != stat.call {
                        self.submitted(section::USES, &call.to_be_bytes(), at, of, None)?;
                    }
                }
                FlowRun::TABLE => {
                    let row: FlowRun = read_row(table, bytes)?;
                    let prefix = row.kind.0.to_be_bytes();
                    self.submitted(section::TYPES, &prefix, row.started, of, Some(change))?;
                    kind = Some(row.kind);
                }
                Hist::TABLE => {
                    let row: Hist = read_row(table, bytes)?;
                    let at = row.when();
                    let (first, last) = self.row.history.unwrap_or((at, at));
                    self.row.history = Some((first.min(at), last.max(at)));
                    let order = [keys::time(at), row.seq.to_be_bytes()].concat();
                    self.entry(section::HISTORY, &[], &order, of, Some(change))?;
                    if let Some(worker) = row.starter() {
                        let worker = keys::short_text(worker);
                        self.entry(section::ATTEMPTS, &worker, &order, of, Some(change))?;
                    }
                    if let Some(worker) = row.worker() {
                        let worker = keys::short_text(worker);
                        self.submitted(section::WORKERS, &worker, stat.created, of, None)?;
                    }
                }
                _ => {}
            }
        }
        let mut group = stat.task.0.to_be_bytes().to_vec();
        group.push(stat.status.0);
        self.submitted(section::TASKS, &group, stat.created, of, None)?;
        let call = stat.call.to_be_bytes();
        self.submitted(section::CALLS, &call, stat.created, of, None)?;
        if let Some(at) = stat.purge_at {
            self.entry(section::PURGES, &[], &keys::time(at), of, None)?;
            self.row.purge_from = Some(self.row.purge_from.map_or(at, |first| first.min(at)));
        }

        self.key.clear();
        keys::put_id(self.row.uuids, &mut self.key, &run.id);
        self.has.add(&keys::has_id(&self.key), 0, &[])?;
        let known = keys::write_known(&Known {
            n,
            task: stat.task,
            status: stat.status,
            kind,
        });
        self.ids.add(&self.key, n, &[&known[4..]])
    }

    fn lowest(&mut self, table: u8, bytes: &[u8]) -> Result<(), Unreadable> {
        let lowest = &mut self.row.lowest;
        row_bodies(table, bytes, &mut |body| {
            if let Body::There(at) = body {
                *lowest = Some(lowest.map_or(at.position, |low| low.min(at.position)));
            }
        })
    }
}

pub(crate) fn failed(what: &dyn std::fmt::Display) -> RustvelloError {
    RustvelloError::state_backend(format!("a file of finished runs cannot be written: {what}"))
}

pub(crate) fn from_log(error: LogError) -> RustvelloError {
    RustvelloError::Infrastructure {
        kind: InfraErrorKind::Other,
        message: format!("a file of finished runs cannot be written: {error}"),
        source: Some(Box::new(error)),
    }
}
