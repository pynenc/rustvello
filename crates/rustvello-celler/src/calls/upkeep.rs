//! What the store does by itself: things that became due since the last frame.

use rustvello_core::error::RustvelloResult;

use crate::engine::Engine;
use crate::rows::store::from_hex;
use crate::state::{App, State};

/// Before the calls of a frame: everything whose time has come, at most a slice
/// of it (rule 27). Costs one look per app that has rows when nothing is due. One that
/// fails does not keep the others from their work.
pub(crate) fn due(engine: &mut Engine) -> RustvelloResult<()> {
    let times = engine.times();
    let is_due = |app: &App| {
        super::broker::next_due(app, times).is_some()
            || super::workers::next_gone(app, times).is_some()
            || super::shares::has_old(app, times)
            || super::repeat::has_old(app, times)
            || super::store::has_old_failure(app, times)
            || super::story::has_old(app, times)
    };
    if !super::shares::is_over(engine) && !engine.state.busy_apps().any(is_due) {
        return Ok(());
    }
    let done = [
        super::broker::entries_due(engine),
        super::workers::forget_gone(engine),
        super::shares::forget(engine),
        super::repeat::drop_old(engine),
        super::store::forget_failures(engine),
        super::story::forget_old(engine),
    ];
    done.into_iter().collect()
}

/// Whether any row still names the payload file. A name that no payload can have
/// belongs to somebody else: it counts as named, so the file stays.
pub(crate) fn blob_is_named(state: &State, name: &str) -> bool {
    from_hex(name).is_none_or(|file| {
        state
            .apps()
            .any(|app| app.index().store.files.contains_key(&file))
    })
}
