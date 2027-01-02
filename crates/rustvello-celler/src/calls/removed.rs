//! Ids of runs that were removed: a late repeat of their submission is refused,
//! or it would run the task again.
//!
//! Stricter than SQLite, which keeps the ids only when it removes everything:
//! there the repeat of a run that was removed alone creates it once more.

use rustvello_core::error::RustvelloResult;

use crate::id::Id;
use crate::rows::work::Removed;
use crate::state::App;
use crate::tx::Tx;

/// An id is refused for 7 days after its run was removed; microseconds of wall time.
pub(super) const KEPT: i64 = 7 * 86_400 * 1_000_000;

/// The last thing kept about a run goes: from now on its id is refused.
pub(crate) fn note(tx: &mut Tx<'_>, run: &Id) -> RustvelloResult<()> {
    if let Some(no) = number(tx.app(), run) {
        tx.delete::<Removed>(&no)?;
    }
    let no = tx.next_seq()?;
    let at = tx.now();
    tx.put(Removed {
        no,
        at,
        run: run.clone(),
    })
}

/// Whether a run with this id was removed, as far as the store remembers.
pub(crate) fn is_removed(app: &App, run: &Id) -> bool {
    number(app, run).is_some()
}

fn number(app: &App, run: &Id) -> Option<u64> {
    let short = run.short();
    app.index()
        .work
        .removed
        .range((short, 0)..=(short, u64::MAX))
        .map(|(_, no)| *no)
        .find(|no| app.get::<Removed>(no).is_some_and(|row| row.run == *run))
}

// --- Their share of the memory (shares.rs) ---

pub(super) fn memory(app: &App) -> u64 {
    app.memory_of::<Removed>()
}

/// When the oldest one was removed.
pub(super) fn oldest(app: &App) -> Option<i64> {
    app.all::<Removed>().next().map(|row| row.at)
}

/// Forget the oldest id, if its run was removed before `before`. How many went.
pub(super) fn forget_oldest(tx: &mut Tx<'_>, before: i64) -> RustvelloResult<usize> {
    let first = tx.app().all::<Removed>().next();
    let Some(row) = first.filter(|row| row.at < before) else {
        return Ok(0);
    };
    tx.delete::<Removed>(&row.no)?;
    Ok(1)
}
