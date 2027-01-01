//! Several files of finished runs become one.
//!
//! Every look-up of a run that is in no file asks the filters of all files, so
//! they must stay few: about [`MANY`], for up to [`MANY`] / 2 times [`LARGEST`] runs.
//! Runs that do not count any more stay behind.
//!
//! The files may be of different formats: every row says its shape. In the new file
//! all rows have the newest shape that the store allows, so that older ones die out.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use rustvello_celler_log::folder::NewFile;
use rustvello_celler_log::table::{Table, TableWriter};
use rustvello_core::error::RustvelloResult;

use super::keys::{number, section};
use super::merge::{Items, Merge, Source};
use super::write::{failed, from_log as unwritten, LISTS};
use super::{from_log, has, ColdSettings, ColdView, Part, Pieces, Seen};
use crate::body::Files;
use crate::rows::cold::{ColdFile, PIECE};
use crate::rows::newest_shape;
use crate::state::{App, Change, Changes, Unreadable};

/// Files of one app. When it has more, fewer than usual of them become one.
const MANY: usize = 100;
/// Runs in the largest file made in this way, for an app with so few runs that its files
/// stay below [`MANY`] with it.
const MOST_RUNS: u64 = 1_000_000;
/// The same for an app with very many runs. To make a file takes about 30 bytes of memory
/// for each of its runs.
const LARGEST: u64 = 20_000_000;
/// A file joins others up to this many times its size, so that a run is written
/// again only a few times in its life.
const ALIKE: u32 = 8;
/// The same when only two or three files become one: that has to happen more often.
const ALIKE_FEW: u32 = 2;
/// Stands for a run that stayed behind.
pub(crate) const LEFT: u32 = u32::MAX;

/// Runs in the largest file of an app with so many runs: half of [`MANY`] such files hold
/// all of them.
fn largest(runs: u64) -> u64 {
    (runs / (MANY as u64 / 2)).clamp(MOST_RUNS, LARGEST)
}

/// Which files become one: the smallest ones that are about as large as each other.
/// `sizes`: their runs, the smallest first. `most`: runs in the new file. Files below
/// `small` count as alike.
fn pick(sizes: &[u32], together: usize, small: u32, most: u64, many: bool) -> Option<Range<usize>> {
    let fits = |files: &[u32], alike: u32| {
        let sum: u64 = files.iter().map(|size| u64::from(*size)).sum();
        let first = files.first().copied().unwrap_or(0).max(small);
        let last = files.last().copied().unwrap_or(0);
        last <= first.saturating_mul(alike) && sum <= most
    };
    let few = [(3, ALIKE_FEW), (2, ALIKE_FEW)];
    let few = few.into_iter().filter(|_| many);
    std::iter::once((together, ALIKE))
        .chain(few)
        .find_map(|(count, alike)| {
            let at = sizes.windows(count).position(|files| fits(files, alike))?;
            Some(at..at + count)
        })
}

/// Files that are worth to be put together: about as large as each other.
pub(crate) fn candidates(app: &App, settings: &ColdSettings) -> Option<Vec<Seen>> {
    let small = u32::try_from(settings.min_runs).unwrap_or(u32::MAX);
    let size = |seen: &Seen| {
        let statuses: u32 = seen.file.counts.iter().map(|(_, _, n)| n).sum();
        statuses.max(seen.file.states)
    };
    let view = ColdView::of(app);
    let most = largest(view.seen().map(|seen| u64::from(size(&seen))).sum());
    let many = view.files.len() > MANY;
    for uuids in [true, false] {
        // Keys can only be copied between files that write ids in the same way.
        let mut files: Vec<(u32, Seen)> = view
            .seen()
            .filter(|seen| seen.file.closed && seen.file.uuids == uuids)
            .map(|seen| (size(&seen), seen))
            .collect();
        files.sort_by_key(|(size, seen)| (*size, seen.file.no));
        let sizes: Vec<u32> = files.iter().map(|(size, _)| *size).collect();
        if let Some(these) = pick(&sizes, settings.together.max(2), small, most, many) {
            return Some(files.drain(these).map(|(_, seen)| seen).collect());
        }
    }
    None
}

/// A file whose runs moved to another one.
pub(crate) struct Origin {
    pub(crate) no: u64,
    /// What was gone from it when the new file was written.
    pub(crate) gone: Option<Arc<Pieces>>,
    /// The new number of each of its runs, or [`LEFT`].
    pub(crate) moved: Vec<u32>,
}

/// The new file, its row, which parts of its runs were gone from the start, and
/// where they came from.
pub(crate) struct Compacted {
    pub(crate) file: NewFile,
    pub(crate) row: ColdFile,
    pub(crate) gone: Pieces,
    pub(crate) origins: Vec<Origin>,
}

type Opened = (Seen, Table);

/// `format`: the one of the store.
pub(crate) fn compact(
    name: &str,
    format: u32,
    sources: Vec<Seen>,
    files: &dyn Files,
    mut table: TableWriter,
) -> RustvelloResult<Compacted> {
    let sources: Vec<Opened> = sources
        .into_iter()
        .map(|seen| {
            let table = seen.table(files)?;
            Ok((seen, table))
        })
        .collect::<RustvelloResult<_>>()?;
    let (moved, gone) = copy_runs(&sources, format, &mut table)?;
    let runs = moved.iter().flatten().filter(|n| **n != LEFT).count();
    table
        .section_for(section::IDS, runs as u64)
        .map_err(unwritten)?;
    copy_list(&sources, section::IDS, format, &moved, &mut table)?;
    for section in LISTS {
        table.section(section, false).map_err(unwritten)?;
        copy_list(&sources, section, format, &moved, &mut table)?;
    }
    let most = sources.iter().map(|(_, table)| table.len(section::HAS));
    table
        .section_for(section::HAS, most.sum())
        .map_err(unwritten)?;
    let mut last = None;
    for entry in all(&sources, section::HAS) {
        let ((key, _), value) = entry?;
        if last.as_ref() != Some(&key) {
            table.add(&key, &value).map_err(unwritten)?;
            last = Some(key);
        }
    }
    let file = table.finish(&format.to_le_bytes()).map_err(unwritten)?;
    let row = ColdFile {
        name: name.into(),
        hash: file.hash(),
        size: file.size(),
        runs: u32::try_from(runs).map_err(|_| failed(&"too many runs for one file"))?,
        ..summary(&sources)
    };
    let origins = sources.into_iter().zip(moved);
    Ok(Compacted {
        file,
        row,
        gone,
        origins: origins
            .map(|((seen, _), moved)| Origin {
                no: seen.file.no,
                gone: seen.gone,
                moved,
            })
            .collect(),
    })
}

/// What the row of the new file says of all runs together. The counters come
/// when it takes the place of the others.
fn summary(sources: &[Opened]) -> ColdFile {
    let files = || sources.iter().map(|(seen, _)| &seen.file);
    ColdFile {
        no: 0,
        name: "".into(),
        hash: [0; 16],
        size: 0,
        runs: 0,
        sealed: 0,
        closed: true,
        uuids: files().all(|file| file.uuids),
        created: files().fold((i64::MAX, i64::MIN), |all, file| {
            (all.0.min(file.created.0), all.1.max(file.created.1))
        }),
        history: files()
            .filter_map(|file| file.history)
            .reduce(|all, one| (all.0.min(one.0), all.1.max(one.1))),
        purge_from: files().filter_map(|file| file.purge_from).min(),
        lowest: files().filter_map(|file| file.lowest).min(),
        states: 0,
        counts: Vec::new(),
        flows: Vec::new(),
    }
}

/// All entries of one section of all files, in the order of their keys, and the
/// number of the file each comes from.
fn all(sources: &[Opened], section: u8) -> Merge<'_, (Bytes, usize), Bytes> {
    let parts = sources.iter().enumerate().map(|(n, (seen, table))| Source {
        floor: None,
        open: Box::new(move || {
            let pairs = table.range(section, &[], &[]).map(move |pair| {
                let (key, value) = pair.map_err(|error| from_log(&seen.file.name, error))?;
                Ok(((key, n), value))
            });
            let pairs: Items<'_, _, _> = Box::new(pairs);
            Ok(Some(pairs))
        }),
    });
    Merge::new(Vec::new(), parts.collect())
}

/// Copy the rows of the runs that count, in the order of their ids. Answers the
/// new number of every run of every file.
fn copy_runs(
    sources: &[Opened],
    format: u32,
    table: &mut TableWriter,
) -> RustvelloResult<(Vec<Vec<u32>>, Pieces)> {
    let mut moved: Vec<Vec<u32>> = sources
        .iter()
        .map(|(seen, _)| vec![LEFT; seen.file.runs as usize])
        .collect();
    let mut gone: Pieces = BTreeMap::new();
    // The rows of a file are in the order of its ids: one pass over each.
    let mut rows: Vec<_> = sources
        .iter()
        .map(|(_, table)| table.range(section::RUNS, &[], &[]))
        .collect();
    let mut next = 0;
    table.section(section::RUNS, false).map_err(unwritten)?;
    for entry in all(sources, section::IDS) {
        let ((_, source), value) = entry?;
        let seen = &sources[source].0;
        let n = number(&value).ok_or_else(|| seen.damaged("a number is cut"))?;
        let parts = [Part::State, Part::Control].map(|part| seen.shows(part, n));
        if parts == [false, false] {
            continue;
        }
        let bytes = loop {
            let pair = rows[source].next();
            let pair = pair.ok_or_else(|| seen.damaged(format!("run number {n} is missing")))?;
            let (key, bytes) = pair.map_err(|error| from_log(&seen.file.name, error))?;
            if number(&key) == Some(n) {
                break bytes;
            }
        };
        let new = renewed(&bytes, format).map_err(|error| seen.damaged(error))?;
        table
            .add(&u32::to_be_bytes(next), new.as_deref().unwrap_or(&bytes))
            .map_err(unwritten)?;
        for (part, shows) in parts.into_iter().enumerate() {
            if !shows {
                mark(&mut gone, part, next);
            }
        }
        *place(&mut moved[source], n).ok_or_else(|| seen.damaged("a number is too large"))? = next;
        next += 1;
    }
    Ok((moved, gone))
}

/// The rows of a run in the newest shapes for a store of this format; `None`: all of
/// them have it.
fn renewed(rows: &[u8], format: u32) -> Result<Option<Vec<u8>>, Unreadable> {
    let mut new = Vec::new();
    let mut is_new = false;
    for change in Changes(rows) {
        let change = change?;
        let row = newest_shape(change.table, change.bytes, format)?;
        is_new |= row.is_some();
        let (table, bytes) = match &row {
            Some((table, bytes)) => (*table, bytes.as_slice()),
            None => (change.table, change.bytes),
        };
        Change {
            table,
            bytes,
            ..change
        }
        .write(&mut new);
    }
    Ok(is_new.then_some(new))
}

fn place(moved: &mut [u32], n: u32) -> Option<&mut u32> {
    moved.get_mut(n as usize)
}

/// Into the section that has just begun.
fn copy_list(
    sources: &[Opened],
    section: u8,
    format: u32,
    moved: &[Vec<u32>],
    table: &mut TableWriter,
) -> RustvelloResult<()> {
    let mut new = Vec::new();
    for entry in all(sources, section) {
        let ((key, source), value) = entry?;
        let seen = &sources[source].0;
        let n = number(&value).and_then(|n| moved[source].get(n as usize));
        let n = *n.ok_or_else(|| seen.damaged("a number is too large"))?;
        if n == LEFT {
            continue;
        }
        new.clear();
        new.extend_from_slice(&n.to_be_bytes());
        let rest = &value[4..];
        let row = rest
            .split_first()
            .filter(|_| section::has_rows(section))
            .map(|(table, bytes)| newest_shape(*table, bytes, format))
            .transpose()
            .map_err(|error| seen.damaged(error))?
            .flatten();
        if let Some((table, bytes)) = row {
            new.push(table);
            new.extend_from_slice(&bytes);
        } else {
            new.extend_from_slice(rest);
        }
        table.add(&key, &new).map_err(unwritten)?;
    }
    Ok(())
}

pub(crate) fn mark(gone: &mut Pieces, part: usize, n: u32) {
    let bits = &mut gone.entry(n / PIECE).or_default()[part];
    bits[(n % PIECE / 64) as usize] |= 1 << (n % 64);
}

impl Origin {
    /// Runs that lost this part since the new file was written, by their new
    /// numbers. `file`: as it is now.
    pub(crate) fn lost(&self, file: &ColdFile, now: Option<&Arc<Pieces>>, part: Part) -> Vec<u32> {
        let empty = match part {
            Part::State => file.states == 0,
            Part::Control => file.counts.is_empty(),
        };
        let moved = |n: u32| self.moved.get(n as usize).copied();
        if empty {
            return (self.moved.iter().copied())
                .filter(|n| *n != LEFT)
                .collect();
        }
        let before = |piece: &u32| self.gone.as_ref().and_then(|gone| gone.get(piece));
        let mut lost = Vec::new();
        for (piece, bits) in now.into_iter().flat_map(|now| now.iter()) {
            let (bits, before) = (&bits[part as usize], before(piece));
            for n in 0..PIECE {
                if has(bits, n) && !before.is_some_and(|before| has(&before[part as usize], n)) {
                    lost.extend(moved(piece * PIECE + n).filter(|n| *n != LEFT));
                }
            }
        }
        lost
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every submit asks the filters of all files. Fails if their number grows with the
    /// runs, or if a run is written again many times to keep it small.
    #[test]
    fn an_app_with_very_many_runs_has_about_a_hundred_files() {
        const NEW: u32 = 100_000;
        let mut files: Vec<u32> = Vec::new();
        let (mut all, mut written) = (0_u64, 0_u64);
        while all < 300_000_000 {
            let at = files.partition_point(|size| *size < NEW);
            files.insert(at, NEW);
            all += u64::from(NEW);
            let next = |files: &[u32]| pick(files, 6, 20_000, largest(all), files.len() > MANY);
            while let Some(these) = next(&files) {
                let size: u32 = files.drain(these).sum();
                assert!(u64::from(size) <= LARGEST);
                written += u64::from(size);
                files.insert(files.partition_point(|other| *other < size), size);
            }
            assert!(files.len() <= MANY, "{} files of {all} runs", files.len());
        }
        assert!(written < 4 * all, "{written} written again for {all} runs");
        assert_eq!(largest(10_000_000), MOST_RUNS, "most stores are smaller");
        assert_eq!(largest(u64::MAX), LARGEST);
    }
}
