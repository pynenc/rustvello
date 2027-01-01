//! Rows of the files that hold finished runs ([`crate::cold`]).

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::cold::ColdView;
use crate::id::Sym;
use crate::row::{Check, Packed, Row};
use crate::rows::St;
use crate::state::{App, Index};

/// Indexes of the rows in this file.
#[derive(Debug, Default, PartialEq)]
pub struct ColdIndex {
    /// The files and what is gone from them; a read takes it along.
    pub view: Arc<ColdView>,
    /// Runs in files, by task and status.
    pub status: BTreeMap<(Sym, St), u64>,
    /// Workflow runs in files, by type.
    pub flows: BTreeMap<Sym, u64>,
    /// Files that still take over runs.
    pub open: u64,
}

/// A file with finished runs of one app. Its runs have numbers, in the order of
/// their ids.
///
/// The live rows of a run go away in the same frame that makes the run count
/// here, so at every position a run is found once.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColdFile {
    /// From [`crate::rows::Counters::seq`].
    pub no: u64,
    pub name: Arc<str>,
    pub hash: [u8; 16],
    pub size: u64,
    /// Runs in the file.
    pub runs: u32,
    /// The runs below this number count, unless a [`ColdGone`] says otherwise.
    /// The others are still live rows.
    pub sealed: u32,
    /// No more runs will be taken over.
    pub closed: bool,
    /// Every id in it is a uuid and takes 16 bytes in its keys.
    pub uuids: bool,
    /// The first and the last time in the keys of its lists: when its runs were
    /// submitted.
    pub created: (i64, i64),
    /// The same for the entries of their histories.
    pub history: Option<(i64, i64)>,
    /// When the retention of the first run began.
    pub purge_from: Option<i64>,
    /// No text of its runs lies before this log position. It rises when the
    /// runs with older texts have left the file.
    pub lowest: Option<u64>,
    /// Runs whose state part (everything but the status) counts.
    pub states: u32,
    /// Runs whose status counts, by task and status.
    pub counts: Vec<(Sym, St, u32)>,
    /// Workflow runs that count, by type.
    pub flows: Vec<(Sym, u32)>,
}

impl ColdFile {
    /// Nothing in it counts, and nothing will.
    pub fn is_spent(&self) -> bool {
        self.closed && self.states == 0 && self.counts.is_empty()
    }
}

impl ColdFile {
    /// What must never be written.
    fn check(old: Option<&Self>, new: Option<&Self>, _: &App) -> Result<(), String> {
        let Some(new) = new else {
            return Ok(());
        };
        if new.sealed > new.runs || new.states > new.sealed {
            return Err("it counts more runs than it has".to_owned());
        }
        let Some(old) = old else {
            return Ok(());
        };
        if old.sealed > new.sealed || (old.closed && *new != same(old, new)) {
            return Err("a file never gives a run back, and a closed one takes none".to_owned());
        }
        let lowest = |file: &Self| file.lowest.unwrap_or(u64::MAX);
        if lowest(old) > lowest(new) {
            return Err("a file gets no older texts".to_owned());
        }
        Ok(())
    }
}

impl Row for ColdFile {
    type Key = u64;
    type Kept = Packed;
    const CHECK: Option<Check<Self>> = Some(Self::check);
    fn key(&self) -> u64 {
        self.no
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let cold = &mut index.cold;
        let view = Arc::make_mut(&mut cold.view);
        if let Some(old) = old {
            view.files.remove(&old.no);
            for (task, status, n) in &old.counts {
                less(&mut cold.status, (*task, *status), *n);
            }
            for (kind, n) in &old.flows {
                less(&mut cold.flows, *kind, *n);
            }
            cold.open -= u64::from(!old.closed);
        }
        if let Some(new) = new {
            view.files.insert(new.no, Arc::new(new.clone()));
            for (task, status, n) in &new.counts {
                *cold.status.entry((*task, *status)).or_default() += u64::from(*n);
            }
            for (kind, n) in &new.flows {
                *cold.flows.entry(*kind).or_default() += u64::from(*n);
            }
            cold.open += u64::from(!new.closed);
        }
    }
}

/// `old` with the fields that may still change when it is closed.
fn same(old: &ColdFile, new: &ColdFile) -> ColdFile {
    ColdFile {
        states: new.states,
        counts: new.counts.clone(),
        flows: new.flows.clone(),
        lowest: new.lowest,
        ..old.clone()
    }
}

fn less<K: Ord>(map: &mut BTreeMap<K, u64>, key: K, n: u32) {
    if let std::collections::btree_map::Entry::Occupied(mut entry) = map.entry(key) {
        *entry.get_mut() = entry.get().saturating_sub(u64::from(n));
        if *entry.get() == 0 {
            entry.remove();
        }
    }
}

/// One bit per run.
pub type Bits = [u64; 8];
/// Runs in one [`ColdGone`].
pub const PIECE: u32 = 512;

/// Runs of a file that do not count any more: they were removed, or are live
/// rows again.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColdGone {
    pub file: u64,
    /// It is about the [`PIECE`] runs from this number times `PIECE` on.
    pub piece: u32,
    /// Gone is everything but the status.
    pub state: Bits,
    /// Gone is the status.
    pub control: Bits,
}

impl Row for ColdGone {
    type Key = (u64, u32);
    type Kept = Packed;
    fn key(&self) -> (u64, u32) {
        (self.file, self.piece)
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let gone = &mut Arc::make_mut(&mut index.cold.view).gone;
        if let Some(old) = old {
            if let Some(pieces) = gone.get_mut(&old.file) {
                let pieces = Arc::make_mut(pieces);
                pieces.remove(&old.piece);
                if pieces.is_empty() {
                    gone.remove(&old.file);
                }
            }
        }
        if let Some(new) = new {
            let pieces = Arc::make_mut(gone.entry(new.file).or_default());
            pieces.insert(new.piece, [new.state, new.control]);
        }
    }
}
