//! What a store remembers of work that is over: how long, and in how much memory.
//!
//! These rows do not go with the runs that they are about, so they would grow with the age
//! of a store, and a store that is full of them refuses new work. Each kind has a share of
//! the memory for rows, all apps together. When it has more, its oldest rows go first. What
//! is still open always stays, and counts:
//!
//! | rows | time | share |
//! | --- | --- | --- |
//! | ids of removed runs | 7 days | a sixteenth |
//! | joins that are over | a day | a sixteenth, with the open joins |
//! | events, trigger runs, used conditions | as the settings say | an eighth |

use std::cmp::Reverse;

use rustvello_core::error::RustvelloResult;

use super::broker::SLICE;
use super::{joins, removed, triggers};
use crate::engine::Engine;
use crate::state::{App, State};
use crate::tx::{Times, Tx};

/// The smallest share, bytes: about a thousand small rows. So a store with a tiny budget
/// remembers what happened a moment ago.
pub(crate) const LEAST: u64 = 256 << 10;

struct Share {
    /// 16: a sixteenth of the memory for rows.
    part: u64,
    /// The rows go after this time, microseconds.
    kept: i64,
    /// What the rows of an app take.
    memory: fn(&App) -> u64,
    /// The time of the oldest row that may go.
    oldest: fn(&App) -> Option<i64>,
    /// Remove the oldest one from before a time, and say how many rows went. 0: there is
    /// none that may go.
    forget: fn(&mut Tx<'_>, i64) -> RustvelloResult<usize>,
}

static SHARES: [Share; 3] = [
    Share {
        part: 16,
        kept: removed::KEPT,
        memory: removed::memory,
        oldest: removed::oldest,
        forget: removed::forget_oldest,
    },
    Share {
        part: 16,
        kept: joins::KEPT,
        memory: joins::memory,
        oldest: joins::oldest,
        forget: joins::forget_oldest,
    },
    Share {
        part: 8,
        // The workers ask for it: `TriggerStore::forget_events`.
        kept: i64::MAX,
        memory: triggers::memory,
        oldest: |_| None,
        forget: triggers::forget_oldest,
    },
];

impl Share {
    /// How much more than its share it has.
    fn over(&self, state: &State, budget: u64) -> u64 {
        let all: u64 = state.busy_apps().map(self.memory).sum();
        all.saturating_sub((budget / self.part).max(LEAST))
    }

    fn has_old(&self, app: &App, times: Times) -> bool {
        (self.oldest)(app).is_some_and(|at| at < self.end(times))
    }

    /// What is from before this time is old.
    fn end(&self, times: Times) -> i64 {
        times.wall.saturating_sub(self.kept)
    }

    /// Remove what is old or too much, a slice per frame.
    fn forget(&self, engine: &mut Engine) -> RustvelloResult<()> {
        let times = engine.times();
        let mut over = self.over(&engine.state, engine.rows_budget);
        let mut apps: Vec<(u64, u32)> = engine
            .state
            .busy_apps()
            .filter(|app| over > 0 || self.has_old(app, times))
            .map(|app| ((self.memory)(app), app.no))
            .collect();
        if apps.is_empty() {
            return Ok(());
        }
        // The app that has the most makes room first.
        apps.sort_unstable_by_key(|app| Reverse(*app));
        engine.upkeep(|tx| {
            let mut room = SLICE;
            for (_, app) in apps {
                tx.enter_no(app);
                while room > 0 {
                    let before = (self.memory)(tx.app());
                    let end = if over > 0 { i64::MAX } else { self.end(times) };
                    let gone = (self.forget)(tx, end)?;
                    if gone == 0 {
                        break;
                    }
                    room = room.saturating_sub(gone);
                    over = over.saturating_sub(before.saturating_sub((self.memory)(tx.app())));
                }
            }
            Ok(())
        })
    }
}

/// Whether an app has rows whose time is over.
pub(super) fn has_old(app: &App, times: Times) -> bool {
    SHARES.iter().any(|share| share.has_old(app, times))
}

/// Whether some kind of rows has more than its share.
pub(super) fn is_over(engine: &Engine) -> bool {
    let over = |share: &Share| share.over(&engine.state, engine.rows_budget) > 0;
    SHARES.iter().any(over)
}

/// Before the calls of a frame: what is old or too much goes.
pub(super) fn forget(engine: &mut Engine) -> RustvelloResult<()> {
    // One change per kind: a fault in one holds up no other.
    let done: Vec<RustvelloResult<()>> = SHARES.iter().map(|share| share.forget(engine)).collect();
    done.into_iter().collect()
}
