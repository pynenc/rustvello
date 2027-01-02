//! Who gets in: how many clients there may be, how many may greet at the same time, and
//! the count of those who did not get in.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::{watch, Notify};
use tokio_util::sync::CancellationToken;

/// Connections that have not proved the secret yet.
pub(super) const STRANGERS: usize = if cfg!(test) { 16 } else { 256 };
/// Who knows the secret has greeted long before this time is over. An older greeting
/// goes when others wait to come in.
const YOUNG: Duration = Duration::from_millis(if cfg!(test) { 200 } else { 1_000 });
/// At most one warning in this time about connections that do not get in for the same
/// reason.
const WARN: Duration = Duration::from_secs(10);

/// Why a connection did not get in.
#[derive(Debug, Clone, Copy)]
pub(super) enum Why {
    /// There were as many clients as this process can have.
    Full,
    /// It had another secret, or none.
    Secret,
    /// There is no version that both sides know.
    Version,
    /// It did not greet in time while others waited.
    Slow,
    /// The system had no file handle for it.
    Files,
}

const WHYS: [&str; 5] = ["full", "secret", "version", "slow", "files"];

/// Counts them. For the whole process: a keeper can have one server after the other.
pub(super) struct Refused {
    counts: [AtomicU64; WHYS.len()],
    warned: Mutex<[Option<Instant>; WHYS.len()]>,
}

pub(super) static REFUSED: Refused = Refused {
    counts: [const { AtomicU64::new(0) }; WHYS.len()],
    warned: Mutex::new([None; WHYS.len()]),
};

impl Refused {
    /// One more. `true`: it is time to tell people about this reason again.
    pub fn count(&self, why: Why) -> bool {
        self.counts[why as usize].fetch_add(1, Ordering::Relaxed);
        let mut warned = self.warned.lock().unwrap_or_else(PoisonError::into_inner);
        let last = &mut warned[why as usize];
        let is_due = last.is_none_or(|at| at.elapsed() >= WARN);
        if is_due {
            *last = Some(Instant::now());
        }
        is_due
    }

    pub fn counts(&self) -> [(&'static str, u64); WHYS.len()] {
        std::array::from_fn(|n| (WHYS[n], self.counts[n].load(Ordering::Relaxed)))
    }
}

/// Since when each of them greets, by their numbers, so the oldest one is first.
type Greeting = BTreeMap<u64, (Instant, CancellationToken)>;

/// The connections that have not proved the secret yet, and the number of the next
/// one.
pub(super) struct Strangers {
    inner: Mutex<(Greeting, u64)>,
    most: usize,
    /// One has greeted, or gone.
    left: Notify,
}

impl Strangers {
    pub fn new(most: usize) -> Self {
        Self {
            inner: Mutex::default(),
            most,
            left: Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, (Greeting, u64)> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns when one more may come: there is room, or the oldest one had its time
    /// and goes. Meanwhile the others wait in the line of the system. Nobody who is
    /// quick is cut, however many come at once, and nobody who is silent keeps them out.
    pub async fn room(&self) {
        loop {
            let left = {
                let mut inner = self.lock();
                if inner.0.len() < self.most {
                    return;
                }
                let age = inner
                    .0
                    .first_key_value()
                    .map(|(_, (came, _))| came.elapsed());
                let left = YOUNG.saturating_sub(age.unwrap_or(YOUNG));
                if left.is_zero() {
                    if let Some((_, (_, oldest))) = inner.0.pop_first() {
                        oldest.cancel();
                        REFUSED.count(Why::Slow);
                    }
                    return;
                }
                left
            };
            tokio::select! {
                () = self.left.notified() => {}
                () = tokio::time::sleep(left) => {}
            }
        }
    }

    pub fn comes(&self, gone: CancellationToken) -> u64 {
        let mut inner = self.lock();
        let (all, next) = &mut *inner;
        let no = *next;
        *next += 1;
        all.insert(no, (Instant::now(), gone));
        no
    }

    pub fn is_known(&self, no: u64) {
        self.lock().0.remove(&no);
        self.left.notify_one();
    }
}

/// How many clients are connected; other keepers do not count.
pub(crate) type Clients = Arc<watch::Sender<usize>>;

/// One of them, until its connection ends.
pub(super) struct Present(Clients);

impl Present {
    /// `None`: there are as many as may be.
    pub fn new(clients: &Clients, most: usize) -> Option<Self> {
        let comes = |all: &mut usize| {
            let has_room = *all < most;
            *all += usize::from(has_room);
            has_room
        };
        clients
            .send_if_modified(comes)
            .then(|| Self(Arc::clone(clients)))
    }
}

impl Drop for Present {
    fn drop(&mut self) {
        self.0.send_modify(|all| *all -= 1);
    }
}
