//! Finished runs in sorted files (rule 22).
//!
//! The live state has to fit into memory, so runs that ended a while ago leave
//! it. A file holds the complete rows of many runs and the keys of every list
//! that a run is in. Long texts stay in the log: the rows only name them.
//!
//! A read takes the [`ColdView`] along: what the files held at its position.
//!
//! A file says at its end the format of the store that wrote it, and none of its rows
//! is newer. It is read next to files of other formats for as long as it lives: with
//! every row stands the number of its shape ([`crate::row::Older`]).

pub(crate) mod compact;
pub(crate) mod keys;
pub(crate) mod merge;
pub(crate) mod plan;
pub(crate) mod seal;
#[cfg(test)]
mod tests;
pub(crate) mod write;

use std::collections::BTreeMap;
use std::sync::Arc;

pub use plan::ColdSettings;

use bytes::Bytes;
use rustvello_celler_log::table::{Filters, Table};
use rustvello_celler_log::LogError;
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::TaskId;

use crate::body::Files;
use crate::id::{Id, Sym};
use crate::row::{read_row, InTables, Row};
use crate::rows::cold::{Bits, ColdFile, PIECE};
use crate::rows::{table_of, FlowRun, Name, Run, St, Stat, FORMAT};
use crate::state::{text_task, App, Changes};
use keys::{number, section};

/// The two parts of a run. The orchestrator part and the state part of a store
/// remove their own, one after the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Part {
    /// Everything but the status.
    State,
    /// The status.
    Control,
}

impl Part {
    pub(crate) fn other(self) -> Self {
        match self {
            Self::State => Self::Control,
            Self::Control => Self::State,
        }
    }
}

pub(crate) type Pieces = BTreeMap<u32, [Bits; 2]>;

/// The files of one app and what still counts of them.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ColdView {
    pub(crate) files: BTreeMap<u64, Arc<ColdFile>>,
    pub(crate) gone: BTreeMap<u64, Arc<Pieces>>,
}

/// One file and what still counts of it.
#[derive(Debug, Clone)]
pub(crate) struct Seen {
    pub(crate) file: Arc<ColdFile>,
    gone: Option<Arc<Pieces>>,
}

/// Where a run is, and what is known of it without reading its rows.
#[derive(Debug, Clone)]
pub(crate) struct Found {
    pub(crate) seen: Seen,
    pub(crate) n: u32,
    pub(crate) task: Sym,
    pub(crate) status: St,
    /// Its type, when it is a workflow run.
    pub(crate) kind: Option<Sym>,
}

/// The rows of one finished run.
#[derive(Debug, Clone, Default)]
pub struct ColdRun {
    /// The number of its table and shape, and the row, as a snapshot would hold them.
    pub rows: Vec<(u8, Bytes)>,
}

impl ColdRun {
    /// The row of a kind of which a run has one.
    pub fn get<R: Row>(&self) -> Option<R> {
        self.all().into_iter().next()
    }

    pub fn all<R: Row>(&self) -> Vec<R> {
        self.rows
            .iter()
            .filter(|(table, _)| table_of(*table) == R::TABLE)
            .filter_map(|(table, bytes)| read_row(*table, bytes).ok())
            .collect()
    }

    pub(crate) fn stat(&self) -> Option<Stat> {
        self.get()
    }

    /// Its id, from the rows that still count.
    pub(crate) fn id(&self) -> Option<Id> {
        let stat = self.stat().map(|stat| stat.id);
        stat.or_else(|| Some(self.get::<Run>()?.id))
    }

    /// The names of its tasks are among its rows.
    pub(crate) fn task(&self, sym: Sym) -> RustvelloResult<TaskId> {
        self.all::<Name>()
            .iter()
            .find(|name| name.sym == sym)
            .and_then(|name| text_task(&name.text))
            .ok_or_else(|| {
                RustvelloError::state_backend(format!("task number {} has no name", sym.0))
            })
    }
}

pub(crate) fn damaged(name: &str, what: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Infrastructure {
        kind: InfraErrorKind::DataCorruption,
        message: format!("DAMAGE in the file {name} of finished runs: {what}"),
        source: None,
    }
}

/// Marks an error about a file that is not in this folder. Another keeper may
/// have it.
#[derive(Debug, thiserror::Error)]
#[error("not in this folder")]
struct Missing;

pub(crate) fn missing(name: &str) -> RustvelloError {
    let mut error = damaged(name, "it is missing");
    if let RustvelloError::Infrastructure { source, .. } = &mut error {
        *source = Some(Box::new(Missing));
    }
    error
}

pub(crate) fn is_missing(error: &RustvelloError) -> bool {
    matches!(
        error,
        RustvelloError::Infrastructure { source: Some(source), .. } if source.is::<Missing>()
    )
}

pub(crate) fn from_log(name: &str, error: LogError) -> RustvelloError {
    match error {
        LogError::Damage { message, .. } => damaged(name, message),
        error => RustvelloError::Infrastructure {
            kind: InfraErrorKind::Other,
            message: format!("the file {name} of finished runs cannot be read: {error}"),
            source: Some(Box::new(error)),
        },
    }
}

impl Seen {
    pub(crate) fn shows(&self, part: Part, n: u32) -> bool {
        let counts = match part {
            Part::State => self.file.states > 0,
            Part::Control => !self.file.counts.is_empty(),
        };
        counts
            && n < self.file.sealed
            && !self.gone.as_ref().is_some_and(|pieces| {
                pieces
                    .get(&(n / PIECE))
                    .is_some_and(|bits| has(&bits[part as usize], n))
            })
    }

    /// The runs of which only this part still counts.
    pub(crate) fn last_parts(&self, part: Part) -> impl Iterator<Item = u32> + '_ {
        let gone = move |part: Part, word: u32| {
            let is_empty = match part {
                Part::State => self.file.states == 0,
                Part::Control => self.file.counts.is_empty(),
            };
            let bits = |pieces: &Arc<Pieces>| {
                let bits = pieces.get(&(word * 64 / PIECE))?;
                Some(bits[part as usize][(word * 64 % PIECE / 64) as usize])
            };
            let some = self.gone.as_ref().and_then(bits).unwrap_or_default();
            if is_empty {
                u64::MAX
            } else {
                some
            }
        };
        (0..self.file.sealed.div_ceil(64))
            .flat_map(move |word| {
                let left = !gone(part, word) & gone(part.other(), word);
                (0..if left == 0 { 0 } else { 64 })
                    .filter(move |n| left >> n & 1 == 1)
                    .map(move |n| word * 64 + n)
            })
            .take_while(|n| *n < self.file.sealed)
    }

    /// Every run in the file counts, so nobody has to look at each one.
    pub(crate) fn is_whole(&self, part: Part) -> bool {
        let file = &self.file;
        file.runs
            == match part {
                Part::State => file.states,
                Part::Control => file.counts.iter().map(|(_, _, n)| n).sum(),
            }
    }

    pub(crate) fn table(&self, files: &dyn Files) -> RustvelloResult<Table> {
        let table = files
            .cold(&self.file.name)?
            .ok_or_else(|| missing(&self.file.name))?;
        self.can_read(table.note())?;
        Ok(table)
    }

    /// Whether the file can have a key, without opening it.
    pub(crate) fn filters(&self, files: &dyn Files) -> RustvelloResult<Filters> {
        let filters = files
            .cold_filters(&self.file.name)?
            .ok_or_else(|| missing(&self.file.name))?;
        self.can_read(filters.note())?;
        Ok(filters)
    }

    /// `note`: what stands at the end of the file, the format of its store.
    fn can_read(&self, note: &[u8]) -> RustvelloResult<()> {
        match note.try_into().map(u32::from_le_bytes) {
            Ok(format) if format <= FORMAT => Ok(()),
            Ok(format) => Err(RustvelloError::state_backend(format!(
                "the file {} of finished runs has rows of format {format}, and this program \
                 reads up to {FORMAT}: start the newer version of the keeper again",
                self.file.name
            ))),
            Err(_) => Err(self.damaged("it does not say its format")),
        }
    }

    pub(crate) fn damaged(&self, what: impl std::fmt::Display) -> RustvelloError {
        damaged(&self.file.name, what)
    }

    /// The rows of run `n` that still count.
    pub(crate) fn rows(&self, table: &Table, n: u32) -> RustvelloResult<ColdRun> {
        let bytes = table
            .get(section::RUNS, &n.to_be_bytes())
            .map_err(|error| from_log(&self.file.name, error))?
            .ok_or_else(|| self.damaged(format!("run number {n} is missing")))?;
        self.read(n, &bytes)
    }

    /// The place of a run whose rows were read.
    pub(crate) fn found(&self, n: u32, run: &ColdRun) -> Found {
        let stat = run.stat();
        Found {
            seen: self.clone(),
            n,
            task: stat.as_ref().map_or(Sym(0), |stat| stat.task),
            status: stat.map_or(St(0), |stat| stat.status),
            kind: run.get::<FlowRun>().map(|flow| flow.kind),
        }
    }

    fn read(&self, n: u32, bytes: &Bytes) -> RustvelloResult<ColdRun> {
        let (state, control) = (self.shows(Part::State, n), self.shows(Part::Control, n));
        let mut run = ColdRun::default();
        for change in Changes(bytes) {
            let change = change.map_err(|error| self.damaged(error))?;
            let counts = if table_of(change.table) == Stat::TABLE {
                control
            } else {
                state
            };
            if counts {
                run.rows.push((change.table, bytes.slice_ref(change.bytes)));
            }
        }
        Ok(run)
    }

    fn find(&self, files: &dyn Files, id: &Id) -> RustvelloResult<Option<Found>> {
        let Some(key) = keys::whole_id(self.file.uuids, id) else {
            return Ok(None);
        };
        let filters = self.filters(files)?;
        // Two filters with bits of their own: one missing run in ten thousand
        // is looked for in vain.
        if !filters.may_have(section::IDS, &key)
            || !filters.may_have(section::HAS, &keys::has_id(&key))
        {
            return Ok(None);
        }
        let entry = files.cold_value(&self.file.name, section::IDS, &key)?;
        let Some(entry) = entry else {
            return Ok(None);
        };
        let known = keys::read_known(&entry).ok_or_else(|| self.damaged("an id is cut"))?;
        let found = Found {
            seen: self.clone(),
            n: known.n,
            task: known.task,
            status: known.status,
            kind: known.kind,
        };
        Ok(found.counts().then_some(found))
    }
}

pub(crate) fn has(bits: &Bits, n: u32) -> bool {
    bits[(n % PIECE / 64) as usize] >> (n % 64) & 1 == 1
}

impl Found {
    pub(crate) fn shows(&self, part: Part) -> bool {
        self.seen.shows(part, self.n)
    }

    fn counts(&self) -> bool {
        self.shows(Part::State) || self.shows(Part::Control)
    }

    pub(crate) fn rows(&self, files: &dyn Files) -> RustvelloResult<ColdRun> {
        self.seen.rows(&self.seen.table(files)?, self.n)
    }
}

impl ColdView {
    pub fn of(app: &App) -> Arc<Self> {
        Arc::clone(&app.index().cold.view)
    }

    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    /// The newest file first: most look-ups are for young runs.
    pub(crate) fn seen(&self) -> impl Iterator<Item = Seen> + '_ {
        self.files.iter().rev().map(|(no, file)| Seen {
            file: Arc::clone(file),
            gone: self.gone.get(no).cloned(),
        })
    }

    pub(crate) fn find(&self, files: &dyn Files, id: &Id) -> RustvelloResult<Option<Found>> {
        for seen in self.seen() {
            if let Some(found) = seen.find(files, id)? {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    /// The rows of a run, if it is in a file.
    pub fn run(&self, files: &dyn Files, id: &Id) -> RustvelloResult<Option<ColdRun>> {
        self.find(files, id)?
            .map(|found| found.rows(files))
            .transpose()
    }

    /// Every run that counts, file by file, in the order of their ids.
    pub fn each_run(
        &self,
        files: &dyn Files,
        with: &mut dyn FnMut(ColdRun) -> RustvelloResult<()>,
    ) -> RustvelloResult<()> {
        for seen in self.seen() {
            let table = seen.table(files)?;
            for pair in table.range(section::RUNS, &[], &[]) {
                let (key, bytes) = pair.map_err(|error| from_log(&seen.file.name, error))?;
                let n = number(&key).ok_or_else(|| seen.damaged("a number is cut"))?;
                if seen.shows(Part::State, n) || seen.shows(Part::Control, n) {
                    with(seen.read(n, &bytes)?)?;
                }
            }
        }
        Ok(())
    }

    /// A run that uses this call; the rows of the call are among its rows.
    pub(crate) fn run_with_call(
        &self,
        files: &dyn Files,
        call: &crate::rows::CallKey,
    ) -> RustvelloResult<Option<ColdRun>> {
        let lists = merge::List::with_call(call.short());
        for seen in self.seen() {
            for list in &lists {
                let entries = list.entries(&seen, files, None)?;
                for entry in entries.into_iter().flatten() {
                    let (_, n, _) = entry?;
                    let run = seen.rows(&seen.table(files)?, n)?;
                    if run.get::<Run>().is_some_and(|run| run.call == *call) {
                        return Ok(Some(run));
                    }
                }
            }
        }
        Ok(None)
    }
}
