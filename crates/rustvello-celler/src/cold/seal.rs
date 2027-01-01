//! The changes around the files of finished runs: a run leaves its live rows,
//! comes back, or is removed; a file comes and goes.

use std::collections::VecDeque;
use std::ops::Bound;
use std::sync::Arc;

use rustvello_core::error::RustvelloResult;

use super::compact::{mark, Origin};
use super::write::rows_hash;
use super::{has, ColdRun, ColdView, Found, Part, Pieces, Seen};
use crate::body::Body;
use crate::calls::removed::note;
use crate::id::{Id, Sym};
use crate::row::{decode, encode, Row};
use crate::rows::cold::{Bits, ColdFile, ColdGone, PIECE};
use crate::rows::state::JoinHead;
use crate::rows::store::Intent;
use crate::rows::trigger::Note;
use crate::rows::work::{Parked, Place};
use crate::rows::{
    rewrite_table, row_bodies, Call, Carry, Fault, FlowData, FlowRun, Hist, Name, Outcome, Run, St,
    Stat, TABLES,
};
use crate::state::{body_block, App, State, Unreadable, BODY_BLOCK};
use crate::tx::Tx;

/// A run with this many rows stays in memory.
const ROWS: usize = 2_000;
/// So does one with more bytes in its rows.
const BYTES: usize = 1 << 20;

/// All rows of a run as changes, and what the counters of a file need.
pub(crate) struct Rows {
    pub(crate) bytes: Vec<u8>,
    count: usize,
    task: Sym,
    status: St,
    kind: Option<Sym>,
}

/// The rows of a run that may leave memory, each as it was written last: so the hash
/// over them is the same in every keeper. `None`: it stays.
pub(crate) fn leaving(app: &App, id: &Id) -> Option<Rows> {
    let stat = app.get::<Stat>(id)?;
    let run = app.get::<Run>(id);
    if !stat.status.is_final() || is_needed(app, id, run.as_ref()) {
        return None;
    }
    let mut rows = Rows {
        bytes: Vec::with_capacity(512),
        count: 0,
        task: stat.task,
        status: stat.status,
        kind: None,
    };
    let mut names = vec![stat.task];
    rows.put::<Stat>(app, id);
    if let Some(run) = &run {
        rows.put::<Run>(app, id);
        names.extend([run.task, run.call.task]);
        names.extend(run.flow.as_ref().map(|flow| flow.kind));
        rows.put::<Call>(app, &run.call);
    }
    rows.put::<Outcome>(app, id);
    rows.put::<Fault>(app, id);
    rows.put::<Carry>(app, id);
    if let Some(flow) = app.get::<FlowRun>(id) {
        rows.kind = Some(flow.kind);
        names.push(flow.kind);
        rows.put::<FlowRun>(app, id);
    }
    for entry in history(app, id).take(ROWS) {
        rows.put::<Hist>(app, &entry.key());
    }
    for data in flow_data(app, id).take(ROWS) {
        rows.put::<FlowData>(app, &data.key());
    }
    if rows.count >= ROWS || rows.bytes.len() > BYTES {
        return None;
    }
    // A file can be read without the live rows: it has the names of the tasks.
    names.sort_unstable();
    names.dedup();
    for name in &names {
        rows.put::<Name>(app, name);
    }
    Some(rows)
}

impl Rows {
    /// Add a row, if it is there.
    fn put<R: Row>(&mut self, app: &App, key: &R::Key) {
        self.count += usize::from(app.write_change::<R>(key, &mut self.bytes));
    }
}

fn history<'a>(app: &'a App, id: &Id) -> impl Iterator<Item = Hist> + 'a {
    app.range::<Hist>((id.clone(), 0)..=(id.clone(), u64::MAX))
}

fn flow_data<'a>(app: &'a App, id: &Id) -> impl Iterator<Item = FlowData> + 'a {
    let flow = id.clone();
    app.range::<FlowData>((id.clone(), Arc::from(""))..)
        .take_while(move |data| data.flow == flow)
}

/// Whether anything in memory still points to the run.
fn is_needed(app: &App, id: &Id, run: Option<&Run>) -> bool {
    let index = app.index();
    let short = id.short();
    let mut queued = index.queue.by_run.of(short);
    let mut waits = index.work.waits_of.range((id.clone(), Id::first())..);
    let running = |id: &Id| {
        app.get::<Stat>(id)
            .is_some_and(|stat| !stat.status.is_final())
    };
    queued.next().is_some()
        || waits.next().is_some_and(|(waiter, _)| waiter == id)
        || index.work.waited_for.contains_key(id)
        || app.has::<Place>(id)
        || app.has::<Parked>(id)
        || app.has::<Intent>(id)
        || run.is_some_and(|run| {
            run.parent.as_ref().is_some_and(running)
                || run.flow.as_ref().is_some_and(|flow| running(&flow.id))
        })
        || in_open_join(app, id)
        || has_notes(app, id)
}

fn in_open_join(app: &App, id: &Id) -> bool {
    app.index()
        .state
        .joins_by_key
        .range((id.clone(), i64::MIN, Id::first(), 0)..)
        .take_while(|entry| entry.0 == *id)
        .any(|(_, _, join, _)| {
            app.get::<JoinHead>(join)
                .is_some_and(|join| join.phase.is_open())
        })
}

/// The triggers have not seen all of its changes of status. Their notes are
/// named `run:status:number`.
fn has_notes(app: &App, id: &Id) -> bool {
    if app.len::<Note>() == 0 {
        return false;
    }
    let from: Arc<str> = Arc::from(format!("{id}:"));
    let next = app.range::<Note>(Arc::clone(&from)..).next();
    next.is_some_and(|note| note.id.starts_with(&*from))
}

/// A file on its way into the state: which runs it holds, and what their rows
/// were when they were copied.
pub(crate) struct Shipment {
    app: u32,
    row: ColdFile,
    load: Load,
    no: Option<u64>,
}

enum Load {
    /// Runs that are live, and the hash of the rows that were copied.
    Live(Vec<(Id, u128)>),
    /// Runs of other files, which this one replaces.
    Files(Pieces, Vec<Origin>),
}

impl Shipment {
    pub(crate) fn new(app: u32, row: ColdFile, runs: Vec<(Id, u128)>) -> Self {
        Self {
            app,
            row,
            load: Load::Live(runs),
            no: None,
        }
    }

    pub(crate) fn of_files(app: u32, row: ColdFile, gone: Pieces, origins: Vec<Origin>) -> Self {
        Self {
            app,
            row,
            load: Load::Files(gone, origins),
            no: None,
        }
    }
}

/// The file is on every place: name it, then let its runs count there and
/// delete their live rows, about `limit` rows at a time. `true`: call it again.
pub(crate) fn shipped(
    tx: &mut Tx<'_>,
    shipment: &mut Shipment,
    limit: usize,
) -> RustvelloResult<bool> {
    tx.enter_no(shipment.app);
    let runs = match &shipment.load {
        Load::Live(runs) => runs,
        Load::Files(gone, origins) => {
            replace(tx, &shipment.row, gone.clone(), origins)?;
            return Ok(false);
        }
    };
    let Some(no) = shipment.no else {
        let no = tx.next_seq()?;
        tx.put(ColdFile {
            no,
            ..shipment.row.clone()
        })?;
        shipment.no = Some(no);
        return Ok(true);
    };
    // It is closed when the app was emptied meanwhile.
    let Some(mut file) = tx.get::<ColdFile>(&no).filter(|file| !file.closed) else {
        return Ok(false);
    };
    let mut done = 0;
    while done < limit.max(1) {
        let Some((id, hash)) = runs.get(file.sealed as usize) else {
            break;
        };
        let rows = leaving(tx.app(), id).filter(|rows| rows_hash(&rows.bytes) == *hash);
        if let Some(rows) = rows {
            delete_rows(tx, id)?;
            done += rows.count;
            file.states += 1;
            count_in(&mut file, &rows);
        } else {
            // It changed since it was copied: it stays live.
            let mut gone = piece(tx, no, file.sealed);
            set(&mut gone.state, file.sealed);
            set(&mut gone.control, file.sealed);
            tx.put(gone)?;
            done += 1;
        }
        file.sealed += 1;
    }
    file.closed = file.sealed == file.runs;
    let closed = file.closed;
    keep(tx, file)?;
    Ok(!closed)
}

fn count_in(file: &mut ColdFile, rows: &Rows) {
    add_status(file, (rows.task, rows.status, 1));
    if let Some(kind) = rows.kind {
        add_flow(file, (kind, 1));
    }
}

fn add_status(file: &mut ColdFile, new: (Sym, St, u32)) {
    match (file.counts.iter_mut()).find(|n| (n.0, n.1) == (new.0, new.1)) {
        Some(count) => count.2 += new.2,
        None => file.counts.push(new),
    }
}

fn add_flow(file: &mut ColdFile, new: (Sym, u32)) {
    match file.flows.iter_mut().find(|n| n.0 == new.0) {
        Some(count) => count.1 += new.1,
        None => file.flows.push(new),
    }
}

/// In one step: a file with the runs of others takes their place. What was
/// removed since it was written is gone from it too.
fn replace(
    tx: &mut Tx<'_>,
    row: &ColdFile,
    mut gone: Pieces,
    origins: &[Origin],
) -> RustvelloResult<()> {
    let view = ColdView::of(tx.app());
    let mut file = row.clone();
    file.no = tx.next_seq()?;
    file.sealed = file.runs;
    // Runs with old texts may have left the others since it was written.
    file.lowest = None;
    for origin in origins {
        let Some(old) = view.files.get(&origin.no) else {
            // All its runs are gone, and with it the list of which. The files
            // that are left are put together another time.
            tx.cold_unnamed(row.name.to_string());
            return Ok(());
        };
        for part in [Part::State, Part::Control] {
            for n in origin.lost(old, view.gone.get(&origin.no), part) {
                mark(&mut gone, part as usize, n);
            }
        }
        file.lowest = file.lowest.into_iter().chain(old.lowest).min();
        file.states += old.states;
        for count in &old.counts {
            add_status(&mut file, *count);
        }
        for count in &old.flows {
            add_flow(&mut file, *count);
        }
    }
    for origin in origins {
        if let Some(old) = view.files.get(&origin.no) {
            drop_file(tx, old)?;
        }
    }
    for (piece, [state, control]) in gone {
        tx.put(ColdGone {
            file: file.no,
            piece,
            state,
            control,
        })?;
    }
    tx.put(file)
}

/// The live rows of a run that is in a file now.
fn delete_rows(tx: &mut Tx<'_>, id: &Id) -> RustvelloResult<()> {
    let entries: Vec<_> = history(tx.app(), id).map(|row| row.key()).collect();
    for key in &entries {
        tx.delete::<Hist>(key)?;
    }
    let data: Vec<_> = flow_data(tx.app(), id).map(|row| row.key()).collect();
    for key in &data {
        tx.delete::<FlowData>(key)?;
    }
    tx.delete::<Outcome>(id)?;
    tx.delete::<Fault>(id)?;
    tx.delete::<Carry>(id)?;
    tx.delete::<FlowRun>(id)?;
    delete_run(tx, id)?;
    tx.delete::<Stat>(id)?;
    Ok(())
}

/// The run, and its call when nobody else uses it.
pub(crate) fn delete_run(tx: &mut Tx<'_>, id: &Id) -> RustvelloResult<()> {
    let Some(run) = tx.get::<Run>(id) else {
        return Ok(());
    };
    tx.delete::<Run>(id)?;
    if !(tx.app().index().base.call_uses).contains_key(&run.call.short()) {
        tx.delete::<Call>(&run.call)?;
    }
    Ok(())
}

/// Store the row of a file, or drop the file when nothing in it counts.
fn keep(tx: &mut Tx<'_>, file: ColdFile) -> RustvelloResult<()> {
    if file.is_spent() {
        return drop_file(tx, &file);
    }
    tx.put(file)
}

fn drop_file(tx: &mut Tx<'_>, file: &ColdFile) -> RustvelloResult<()> {
    let view = ColdView::of(tx.app());
    if let Some(pieces) = view.gone.get(&file.no) {
        for piece in pieces.keys() {
            tx.delete::<ColdGone>(&(file.no, *piece))?;
        }
    }
    tx.delete::<ColdFile>(&file.no)?;
    tx.cold_unnamed(file.name.to_string());
    Ok(())
}

fn piece(tx: &Tx<'_>, file: u64, n: u32) -> ColdGone {
    let piece = n / PIECE;
    tx.get::<ColdGone>(&(file, piece)).unwrap_or(ColdGone {
        file,
        piece,
        state: [0; 8],
        control: [0; 8],
    })
}

fn set(bits: &mut Bits, n: u32) {
    bits[(n % PIECE / 64) as usize] |= 1 << (n % 64);
}

/// These parts of a run do not count any more in its file.
pub(crate) fn mark_gone(tx: &mut Tx<'_>, found: &Found, parts: &[Part]) -> RustvelloResult<()> {
    let no = found.seen.file.no;
    let Some(mut file) = tx.get::<ColdFile>(&no) else {
        return Ok(());
    };
    let n = found.n;
    let mut gone = piece(tx, no, n);
    for part in parts {
        if !found.shows(*part) {
            continue;
        }
        let bits = match part {
            Part::State => {
                file.states = file.states.saturating_sub(1);
                for count in &mut file.flows {
                    count.1 -= u32::from(Some(count.0) == found.kind);
                }
                file.flows.retain(|count| count.1 > 0);
                &mut gone.state
            }
            Part::Control => {
                for count in &mut file.counts {
                    count.2 -= u32::from((count.0, count.1) == (found.task, found.status));
                }
                file.counts.retain(|count| count.2 > 0);
                &mut gone.control
            }
        };
        debug_assert!(!has(bits, n), "it was gone already");
        set(bits, n);
    }
    tx.put(gone)?;
    keep(tx, file)
}

/// Make a run live again, before something changes it. Its texts from before
/// `below` are written again; 0: they stay where they are.
pub(crate) fn bring_back(
    tx: &mut Tx<'_>,
    found: &Found,
    run: &ColdRun,
    below: u64,
) -> RustvelloResult<()> {
    fn put_all<R: Row>(tx: &mut Tx<'_>, run: &ColdRun, below: u64) -> RustvelloResult<usize> {
        let rows = run.all::<R>();
        let count = rows.len();
        for row in rows {
            let row = renewed(tx, row, below)?;
            tx.put(row)?;
        }
        Ok(count)
    }
    mark_gone(tx, found, &[Part::State, Part::Control])?;
    let mut count = run.all::<Name>().len();
    if let Some(call) = run.get::<Call>() {
        count += 1;
        // Another run may have brought the same call since.
        if !tx.has::<Call>(&call.key) {
            let call = renewed(tx, call, below)?;
            tx.put(call)?;
        }
    }
    count += put_all::<Run>(tx, run, below)?;
    count += put_all::<Stat>(tx, run, below)?;
    count += put_all::<Outcome>(tx, run, below)?;
    count += put_all::<Fault>(tx, run, below)?;
    count += put_all::<Carry>(tx, run, below)?;
    count += put_all::<FlowRun>(tx, run, below)?;
    count += put_all::<Hist>(tx, run, below)?;
    count += put_all::<FlowData>(tx, run, below)?;
    if count == run.rows.len() {
        return Ok(());
    }
    // The change is taken back, and the run stays where it is.
    Err(found.seen.damaged("a row cannot be read"))
}

/// A run that is read from its file takes the room of so many rows in a slice.
const READ: usize = 20;

/// One part of all runs in files is removed, as long as there is room. A file
/// that is on its way takes no more runs: the others are removed as live rows.
pub(crate) fn clear(tx: &mut Tx<'_>, part: Part, room: &mut usize) -> RustvelloResult<()> {
    let view = ColdView::of(tx.app());
    for seen in view.seen() {
        if *room == 0 {
            return Ok(());
        }
        if let Err(error) = clear_last(tx, &seen, part, room) {
            // The ids of its runs cannot be noted, but it can go.
            tracing::warn!(%error, "a file of finished runs is removed without a look at its runs");
        }
        let Some(old) = tx.get::<ColdFile>(&seen.file.no).filter(|_| *room > 0) else {
            continue;
        };
        let mut file = old.clone();
        file.closed = true;
        match part {
            Part::State => {
                file.states = 0;
                file.flows.clear();
            }
            Part::Control => file.counts.clear(),
        }
        if file != old {
            *room = room.saturating_sub(1 + (file.runs / PIECE) as usize);
            keep(tx, file)?;
        }
    }
    Ok(())
}

/// Runs of which nothing is left without this part: their ids are noted.
fn clear_last(tx: &mut Tx<'_>, seen: &Seen, part: Part, room: &mut usize) -> RustvelloResult<()> {
    let last: Vec<u32> = seen.last_parts(part).take(room.div_ceil(READ)).collect();
    if last.is_empty() {
        return Ok(());
    }
    let files = Arc::clone(tx.files());
    let table = seen.table(&*files)?;
    for n in last {
        let run = seen.rows(&table, n)?;
        *room = room.saturating_sub(READ);
        mark_gone(tx, &seen.found(n, &run), &[part])?;
        if let Some(id) = run.id() {
            note(tx, &id)?;
        }
    }
    Ok(())
}

/// The files of an app that is dropped, as long as there is room. They go whole:
/// nobody asks for one of its runs again.
pub(crate) fn drop_files(tx: &mut Tx<'_>, room: &mut usize) -> RustvelloResult<()> {
    let view = ColdView::of(tx.app());
    for file in view.files.values() {
        if *room == 0 {
            break;
        }
        *room = room.saturating_sub(1 + (file.runs / PIECE) as usize);
        drop_file(tx, file)?;
    }
    Ok(())
}

/// Files that a stopped process left half taken over take no more runs; what
/// they have counts.
pub(crate) fn close_unfinished(tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let apps: Vec<u32> = tx
        .state()
        .apps()
        .filter(|app| app.index().cold.open > 0)
        .map(|app| app.no)
        .collect();
    for app in apps {
        tx.enter_no(app);
        let view = ColdView::of(tx.app());
        for file in view.files.values().filter(|file| !file.closed) {
            let mut file = ColdFile::clone(file);
            file.closed = true;
            keep(tx, file)?;
        }
    }
    Ok(())
}

/// Every file that a row names.
pub(crate) fn cold_names(state: &State) -> Vec<String> {
    state
        .apps()
        .flat_map(|app| app.index().cold.view.files.values())
        .map(|file| file.name.to_string())
        .collect()
}

/// No row and no file of finished runs names a text in the log before this
/// position. `None`: none names any text.
pub(crate) fn lowest_needed(state: &State) -> Option<u64> {
    state
        .apps()
        .flat_map(|app| {
            let index = app.index();
            let live = index.bodies.keys().next().map(|block| block * BODY_BLOCK);
            let files = index.cold.view.files.values();
            live.into_iter().chain(files.filter_map(|file| file.lowest))
        })
        .min()
}

/// Rows that one call of [`rewrite_old`] looks at (rule 27).
const LOOKS: usize = 5_000;

/// How far [`rewrite_old`] came.
#[derive(Debug, Default)]
pub(crate) struct RewriteCursor {
    app: u32,
    /// File, and the next run in it.
    run: (u64, u32),
    /// The lowest position of a text of the runs that stay in that file.
    lowest: Option<u64>,
    /// No file of the app names an old text any more.
    files_done: bool,
    table: usize,
    after: Option<Vec<u8>>,
}

/// Write texts that lie before `below` again at the end of the log, about
/// `limit` bytes at a time, so that old log files can go. `true`: call it again.
///
/// Finished runs with such texts come back to memory for that; the next file
/// takes them over.
pub(crate) fn rewrite_old(
    tx: &mut Tx<'_>,
    below: u64,
    cursor: &mut RewriteCursor,
    limit: usize,
) -> RustvelloResult<bool> {
    let mut apps = tx.state().apps().map(|app| app.no);
    let Some(app) = apps.find(|no| *no >= cursor.app) else {
        return Ok(false);
    };
    drop(apps);
    if app != cursor.app {
        *cursor = RewriteCursor {
            app,
            ..RewriteCursor::default()
        };
    }
    tx.enter_no(app);
    let mut room = limit.max(1);
    if !cursor.files_done {
        cursor.files_done = !bring_old_back(tx, below, cursor, &mut room)?;
        return Ok(true);
    }
    let first = tx.app().index().bodies.keys().next().copied();
    let old = first.is_some_and(|block| block <= body_block(below));
    if let Some((table, _)) = TABLES.get(cursor.table).filter(|_| old) {
        cursor.after = rewrite_table(tx, *table, cursor.after.take(), below, &mut room)?;
        cursor.table += usize::from(cursor.after.is_none());
    } else if old_file(&ColdView::of(tx.app()), below).is_some() {
        // Runs with old texts left memory meanwhile.
        *cursor = RewriteCursor {
            app,
            ..RewriteCursor::default()
        };
    } else {
        *cursor = RewriteCursor {
            app: app.saturating_add(1),
            ..RewriteCursor::default()
        };
    }
    Ok(true)
}

fn old_file(view: &ColdView, below: u64) -> Option<Seen> {
    view.seen()
        .find(|seen| seen.file.closed && seen.file.lowest.is_some_and(|low| low < below))
}

/// Some runs of the first file that names an old text. `false`: there is none.
/// Their old texts are written again at once: a run may leave memory before the
/// walk over the live rows gets to it.
///
/// The other runs stay where they are. If all came back, this would never end:
/// files are put together meanwhile, and one with a single old text makes the
/// whole new one old.
fn bring_old_back(
    tx: &mut Tx<'_>,
    below: u64,
    cursor: &mut RewriteCursor,
    room: &mut usize,
) -> RustvelloResult<bool> {
    let Some(seen) = old_file(&ColdView::of(tx.app()), below) else {
        return Ok(false);
    };
    if cursor.run.0 != seen.file.no {
        cursor.run = (seen.file.no, 0);
        cursor.lowest = None;
    }
    let files = Arc::clone(tx.files());
    let table = seen.table(&*files)?;
    while *room > 0 && cursor.run.1 < seen.file.sealed {
        let n = cursor.run.1;
        cursor.run.1 += 1;
        if !seen.shows(Part::State, n) && !seen.shows(Part::Control, n) {
            continue;
        }
        let run = seen.rows(&table, n)?;
        let lowest = lowest_text(&run).map_err(|error| seen.damaged(error))?;
        if lowest.is_some_and(|lowest| lowest < below) {
            let before = tx.size();
            bring_back(tx, &seen.found(n, &run), &run, below)?;
            *room = room.saturating_sub((tx.size() - before).max(1));
        } else {
            cursor.lowest = cursor.lowest.into_iter().chain(lowest).min();
            let bytes: usize = run.rows.iter().map(|(_, bytes)| bytes.len()).sum();
            *room = room.saturating_sub(bytes);
        }
    }
    if cursor.run.1 >= seen.file.sealed {
        if let Some(mut file) = tx.get::<ColdFile>(&seen.file.no) {
            file.lowest = cursor.lowest;
            tx.put(file)?;
        }
    }
    Ok(true)
}

/// The lowest log position in which a text of this run lies.
fn lowest_text(run: &ColdRun) -> Result<Option<u64>, Unreadable> {
    let mut lowest: Option<u64> = None;
    for (table, bytes) in &run.rows {
        row_bodies(*table, bytes, &mut |body| {
            if let Body::There(at) = body {
                lowest = lowest.into_iter().chain([at.position]).min();
            }
        })?;
    }
    Ok(lowest)
}

/// Write the old texts of some rows of one table again. The key to go on after.
pub(crate) fn rewrite<R: Row>(
    tx: &mut Tx<'_>,
    after: Option<Vec<u8>>,
    below: u64,
    room: &mut usize,
) -> RustvelloResult<Option<Vec<u8>>> {
    let from = match after {
        None => Bound::Unbounded,
        Some(key) => Bound::Excluded(decode::<R::Key>(R::NAME, &key)?),
    };
    let mut old = Vec::new();
    let mut last = None;
    for (n, mut row) in (1..).zip(tx.app().range::<R>((from, Bound::Unbounded))) {
        let mut size = 0;
        row.each_body(&mut |body| match body {
            Body::There(at) if at.position < below => size += (at.length as usize).max(1),
            _ => {}
        });
        *room = room.saturating_sub(size);
        let end = *room == 0 || n == LOOKS;
        if end {
            last = Some(encode(&row.key()));
        }
        if size > 0 {
            old.push(row);
        }
        if end {
            break;
        }
    }
    for row in old {
        let row = renewed(tx, row, below)?;
        tx.put(row)?;
    }
    Ok(last)
}

/// The same row, with its texts from before `below` written again.
fn renewed<R: Row>(tx: &mut Tx<'_>, mut row: R, below: u64) -> RustvelloResult<R> {
    let is_old = |body: &Body| matches!(body, Body::There(at) if at.position < below);
    let mut old = VecDeque::new();
    row.each_body(&mut |body| old.extend(is_old(body).then(|| body.clone())));
    let mut new = VecDeque::with_capacity(old.len());
    for body in old {
        let bytes = tx.read_body(&body)?;
        new.push_back(tx.put_body(&bytes)?);
    }
    row.each_body(&mut |body| {
        if is_old(body) {
            if let Some(new) = new.pop_front() {
                *body = new;
            }
        }
    });
    Ok(row)
}
