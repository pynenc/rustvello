//! What calls do with finished runs that left memory ([`crate::cold`]).
//!
//! A call that changes a run brings it back first ([`wake`]) and works on live
//! rows. A read answers from the live rows, or takes the view of the files along
//! and reads them after the door has opened. A store without files pays one look.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rustvello_core::error::RustvelloResult;

pub(crate) use crate::cold::plan::{Plan, Planner, Step};
pub(crate) use crate::cold::seal::{
    close_unfinished, cold_names, drop_files, lowest_needed, rewrite_old, shipped, RewriteCursor,
    Shipment,
};

use super::removed::note;
use crate::body::Files;
use crate::call::{Entry, Reply};
use crate::cold::merge::{by_purge, page, Merge};
use crate::cold::seal::{bring_back, clear, mark_gone};
use crate::cold::{ColdRun, ColdView, Found, Part};
use crate::id::{Id, Sym};
use crate::rows::cold::{ColdFile, ColdGone};
use crate::rows::{Run, St, Stat};
use crate::state::App;
use crate::tx::Tx;

/// No calls of its own.
pub(crate) const CALLS: &[Entry] = &[];

/// The files, when a run that has no live rows may be in one. The answer about a live
/// run waits for changes of its own two rows only; one about a run in a file waits
/// for the files too.
pub(super) fn files_for(tx: &Tx<'_>, id: &Id) -> Option<Arc<ColdView>> {
    // Live rows say everything there is to say of the run.
    if tx.has::<Stat>(id) || tx.has::<Run>(id) {
        return None;
    }
    let view = view(tx);
    (!view.is_empty()).then_some(view)
}

/// The files of finished runs, for an answer that rests on them. Only these two tables
/// say what is in them.
pub(super) fn view(tx: &Tx<'_>) -> Arc<ColdView> {
    tx.table::<ColdGone>();
    ColdView::of(tx.table::<ColdFile>())
}

/// Look a run up in the files. On the state thread: the filters of all files,
/// and for a run that is there two small reads.
fn find(tx: &Tx<'_>, id: &Id) -> RustvelloResult<Option<Found>> {
    files_for(tx, id).map_or(Ok(None), |view| view.find(&**tx.files(), id))
}

/// Before a call changes something about a run, or asks whether it exists: a
/// run in a file is live again afterwards. Whether it was in a file.
pub(crate) fn wake(tx: &mut Tx<'_>, id: &Id) -> RustvelloResult<bool> {
    let Some(found) = find(tx, id)? else {
        return Ok(false);
    };
    let run = found.rows(&**tx.files())?;
    bring_back(tx, &found, &run, 0)?;
    Ok(true)
}

/// Whether a run in a file is over: a call that has nothing to do then asks
/// this first, and the run stays where it is.
pub(crate) fn is_over(tx: &Tx<'_>, id: &Id) -> RustvelloResult<bool> {
    Ok(find(tx, id)?.is_some_and(|found| found.shows(Part::Control)))
}

/// The rows of a run in a file, for a call that changes nothing about it.
pub(crate) fn peek(tx: &Tx<'_>, id: &Id) -> RustvelloResult<Option<ColdRun>> {
    find(tx, id)?
        .map(|found| found.rows(&**tx.files()))
        .transpose()
}

/// Remove the status of a run that is in a file. `false`: it is in none.
pub(crate) fn forget_status(tx: &mut Tx<'_>, id: &Id) -> RustvelloResult<bool> {
    forget(tx, id, Part::Control)
}

/// The same for everything but the status.
pub(super) fn forget_state(tx: &mut Tx<'_>, id: &Id) -> RustvelloResult<bool> {
    forget(tx, id, Part::State)
}

fn forget(tx: &mut Tx<'_>, id: &Id, part: Part) -> RustvelloResult<bool> {
    let Some(found) = find(tx, id)? else {
        return Ok(false);
    };
    mark_gone(tx, &found, &[part])?;
    if !found.shows(part.other()) {
        note(tx, id)?;
    }
    Ok(true)
}

/// Remove the statuses of all runs in files, as long as there is room.
pub(crate) fn clear_status(tx: &mut Tx<'_>, room: &mut usize) -> RustvelloResult<()> {
    clear(tx, Part::Control, room)
}

/// The same for everything but the statuses.
pub(super) fn clear_state(tx: &mut Tx<'_>, room: &mut usize) -> RustvelloResult<()> {
    clear(tx, Part::State, room)
}

/// How many runs in files have a task and a status, as `base.task_status` says
/// it of the live ones.
pub(crate) fn counts(app: &App) -> &BTreeMap<(Sym, St), u64> {
    &app.index().cold.status
}

/// The tasks and statuses that any run has, live or not, in their order. `task`:
/// only this one; `statuses`: only these, none means all.
pub(crate) fn pairs(app: &App, task: Option<Sym>, statuses: &[St]) -> Vec<(Sym, St)> {
    let live = app.index().base.task_status.keys();
    let all: BTreeSet<(Sym, St)> = live
        .chain(counts(app).keys())
        .filter(|(of, status)| {
            task.is_none_or(|task| task == *of)
                && (statuses.is_empty() || statuses.contains(status))
        })
        .copied()
        .collect();
    all.into_iter().collect()
}

/// Answer a read about one run that may be in a file: `None` when it is not.
pub(crate) fn later<A: 'static>(
    tx: &Tx<'_>,
    id: &Id,
    answer: impl FnOnce(Option<&ColdRun>, &dyn Files) -> RustvelloResult<A> + Send + 'static,
) -> Reply<A> {
    let view = files_for(tx, id);
    let id = id.clone();
    Reply::later(move |files| {
        let run = match view {
            Some(view) => view.run(files, &id)?,
            None => None,
        };
        answer(run.as_ref(), files)
    })
}

/// The status rows of those of `ids` that are in files.
pub(crate) fn stats<A: 'static>(
    tx: &Tx<'_>,
    mut ids: Vec<Id>,
    answer: impl FnOnce(Vec<Stat>) -> RustvelloResult<A> + Send + 'static,
) -> Reply<A> {
    let view = view(tx);
    if view.is_empty() {
        ids.clear();
    }
    ids.retain(|id| !tx.has::<Stat>(id) && !tx.has::<Run>(id));
    Reply::later(move |files| {
        let mut found = Vec::new();
        for id in &ids {
            if let Some(run) = view.run(files, id)? {
                found.extend(run.stat());
            }
        }
        answer(found)
    })
}

/// Runs whose retention began up to `until`, the first one first. `live`: the
/// first `limit` live ones with that time.
pub(crate) fn due<A: 'static>(
    tx: &Tx<'_>,
    live: Vec<(i64, Id)>,
    until: i64,
    limit: usize,
    answer: impl FnOnce(Vec<Id>) -> RustvelloResult<A> + Send + 'static,
) -> Reply<A> {
    let view = ColdView::of(tx.app());
    Reply::later(move |files| {
        let sources = by_purge(&view, files, until);
        let live = live.into_iter().map(|key| (key, ())).collect();
        let page = page(Merge::new(live, sources), 0, limit)?;
        answer(page.items.into_iter().map(|((_, id), ())| id).collect())
    })
}
