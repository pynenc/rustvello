//! Of the idle slots of one worker, one asks the store for work.

use std::future::Future;

use tokio::sync::{Mutex, MutexGuard, Notify};

/// For a store that cannot tell of new work and has to be asked again and again. If each
/// idle slot did that, an idle worker with 50 slots would cost a database 50 times as much
/// as one with a single slot.
#[derive(Default)]
pub(crate) struct Lookout {
    /// Who has it rests and then looks, for all.
    turn: Mutex<()>,
    /// There may be more work where some was found: look now.
    more: Notify,
}

/// The right to look for work. Keep it until the look is over, so that a slow store is
/// not asked by more and more slots.
pub(crate) struct Turn<'a> {
    _only: Option<MutexGuard<'a, ()>>,
}

impl Turn<'_> {
    /// For a slot that the store itself wakes.
    pub(crate) fn own() -> Self {
        Self { _only: None }
    }
}

impl Lookout {
    /// Wait until this slot is to look: after `rest`, when it is its turn, or at once when
    /// another one has found work. `None` when `rest` says that there is no next look.
    pub(crate) async fn wait(&self, rest: impl Future<Output = bool>) -> Option<Turn<'_>> {
        let rested = async {
            let only = Some(self.turn.lock().await);
            rest.await.then_some(Turn { _only: only })
        };
        tokio::select! {
            turn = rested => turn,
            () = self.more.notified() => Some(Turn::own()),
        }
    }

    /// A slot found work after a wait. Two others look now, and each that finds some calls
    /// two more: after a burst all slots are at work in a few steps, and a single run costs
    /// two looks for nothing.
    pub(crate) fn found(&self) {
        self.more.notify_one();
        self.more.notify_one();
    }
}
