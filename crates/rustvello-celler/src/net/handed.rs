//! Runs that went to a worker over a connection, and that no worker has taken yet.
//!
//! A worker that dies between the two would keep its run from all others until the lease
//! of the queue entry ends. But its connection ends at once, and then the run goes back to
//! its queue. A worker that lives and only lost its connection can still take the run, if
//! no other one was faster.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use rustvello_proto::identifiers::InvocationId;
use tokio_util::sync::CancellationToken;

use crate::calls::broker::{GiveBack, LEASE};

/// Fewer are not looked through for old ones.
const FEW: usize = 1_024;

/// Of all connections of a keeper: a worker may take its run over another one than it got
/// it from.
#[derive(Default)]
pub(crate) struct Handed(Mutex<Runs>);

#[derive(Default)]
struct Runs {
    runs: HashMap<InvocationId, Given>,
    /// With so many, those go whose lease is over.
    many: usize,
}

struct Given {
    to: u64,
    at: Instant,
    app: Option<Arc<str>>,
    back: GiveBack,
}

impl Handed {
    fn lock(&self) -> MutexGuard<'_, Runs> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The side of one connection.
#[derive(Clone)]
pub(crate) struct Hand {
    all: Arc<Handed>,
    no: u64,
    gone: CancellationToken,
}

impl Hand {
    pub(crate) fn new(all: &Arc<Handed>, no: u64, gone: CancellationToken) -> Self {
        Self {
            all: Arc::clone(all),
            no,
            gone,
        }
    }

    /// The answer with this run leaves. `false`: the connection has ended.
    pub(crate) fn gives(&self, app: Option<Arc<str>>, back: GiveBack) -> bool {
        let mut all = self.all.lock();
        if self.gone.is_cancelled() {
            return false;
        }
        if all.runs.len() >= all.many.max(FEW) {
            all.runs.retain(|_, given| given.at.elapsed() < LEASE);
            all.many = 2 * all.runs.len();
        }
        let given = Given {
            to: self.no,
            at: Instant::now(),
            app,
            back,
        };
        all.runs.insert(given.back.run.clone(), given);
        true
    }

    /// A worker took this run, or nobody has to any more.
    pub(crate) fn forgets(&self, run: &InvocationId) {
        self.all.lock().runs.remove(run);
    }

    /// The connection ends. What it was given and nobody has taken, while that is not
    /// offered to others anyway.
    pub(crate) fn ends(&self) -> Vec<(Option<Arc<str>>, GiveBack)> {
        // Before the look: no run may come after it.
        self.gone.cancel();
        let mut all = self.all.lock();
        let left = all.runs.extract_if(|_, given| given.to == self.no);
        left.filter(|(_, given)| given.at.elapsed() < LEASE)
            .map(|(_, given)| (given.app, given.back))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn back(n: usize) -> GiveBack {
        GiveBack {
            run: InvocationId::from_string(format!("run-{n}")),
            delivery: 1,
        }
    }

    #[test]
    fn each_connection_gives_back_what_nobody_has_taken() {
        let all = Arc::<Handed>::default();
        let [a, b] = [1, 2].map(|no| Hand::new(&all, no, CancellationToken::new()));
        for n in 0..3 {
            assert!(a.gives(None, back(n)));
        }
        assert!(b.gives(None, back(3)));
        // Over another connection than it came from.
        b.forgets(&back(1).run);
        let mut left: Vec<_> = a.ends().into_iter().map(|(_, back)| back.run).collect();
        left.sort_unstable();
        assert_eq!(left, [back(0).run, back(2).run]);
        assert!(!a.gives(None, back(4)), "nobody would give it back");
        assert_eq!(b.ends().len(), 1);
        assert_eq!(all.lock().runs.len(), 0);
    }

    #[test]
    fn runs_whose_lease_is_over_do_not_pile_up() {
        let all = Arc::<Handed>::default();
        let hand = Hand::new(&all, 1, CancellationToken::new());
        for n in 0..FEW {
            assert!(hand.gives(None, back(n)));
        }
        let old = Instant::now().checked_sub(LEASE).unwrap();
        for given in all.lock().runs.values_mut().skip(10) {
            given.at = old;
        }
        assert!(hand.gives(None, back(FEW)));
        assert_eq!(all.lock().runs.len(), 11);

        for given in all.lock().runs.values_mut().skip(4) {
            given.at = old;
        }
        assert_eq!(hand.ends().len(), 4);
        assert_eq!(all.lock().runs.len(), 0);
    }
}
