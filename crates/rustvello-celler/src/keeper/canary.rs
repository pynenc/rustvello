//! A small write that the keeper which writes makes again and again, on the way of
//! every call: through the door and the state thread into the log of every place, and
//! back to who asked. When it does not come back, no other call does, whatever the
//! rest of the status says.

use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;

use super::clock::steady;
use super::status::{CanaryStatus, KeeperStatus, Line};
use crate::calls::store::TryWrite;
use crate::link::Link;
use crate::net::server::{Served, Turn};

const EVERY: Duration = Duration::from_secs(10);
/// Longer than this and it counts as one that did not get through.
const PATIENCE: Duration = Duration::from_secs(10);
/// So many in a row are a state line. One may meet a change of the writer.
const MISSES: u32 = 2;

#[derive(Default)]
struct Inner {
    /// When one worked last, else when this keeper began to write; steady
    /// microseconds. `None`: it does not write.
    since: Option<u64>,
    /// Of the last one that worked.
    took: Option<u64>,
    /// In a row, and why the last one did not work.
    missed: u32,
    why: String,
}

#[derive(Default)]
pub(crate) struct Canary(Mutex<Inner>);

impl Canary {
    /// Until `gone`, or until nobody is served any more.
    pub async fn run(self: Arc<Self>, served: Weak<dyn Served>, gone: CancellationToken) {
        loop {
            tokio::select! {
                () = tokio::time::sleep(EVERY) => {}
                () = gone.cancelled() => return,
            }
            let Some(turn) = served.upgrade().map(|served| served.turn(false)) else {
                return;
            };
            let Turn::Here { door, age_ms: None } = turn else {
                self.rests();
                continue;
            };
            let begin = steady();
            self.begins(begin);
            let link = Link::here(door, "");
            let tried = tokio::select! {
                tried = tokio::time::timeout(PATIENCE, link.store_call(TryWrite {})) => tried,
                () = gone.cancelled() => return,
            };
            match tried {
                Ok(Ok(())) => self.worked(begin, steady()),
                Ok(Err(error)) => self.misses(error.to_string()),
                Err(_) => self.misses(format!("no answer within {} s", PATIENCE.as_secs())),
            }
        }
    }

    /// This keeper does not write.
    fn rests(&self) {
        *self.0.lock() = Inner::default();
    }

    /// It writes, perhaps only since now.
    fn begins(&self, now: u64) {
        self.0.lock().since.get_or_insert(now);
    }

    fn worked(&self, begin: u64, end: u64) {
        *self.0.lock() = Inner {
            since: Some(end),
            took: Some(end.saturating_sub(begin)),
            ..Inner::default()
        };
    }

    fn misses(&self, why: String) {
        let mut inner = self.0.lock();
        inner.missed += 1;
        inner.why = why;
    }

    /// Put it on the status page. `now`: steady microseconds.
    pub fn show(&self, page: &mut KeeperStatus, now: u64) {
        let inner = self.0.lock();
        let Some(since) = inner.since else {
            return;
        };
        let age = now.saturating_sub(since);
        page.canary = Some(CanaryStatus {
            took_micros: inner.took,
            age_ms: age / 1_000,
        });
        if inner.missed >= MISSES {
            page.lines.retain(|line| *line != Line::Ok);
            page.lines.push(Line::NothingGetsThrough {
                seconds: age / 1_000_000,
                why: inner.why.clone(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: u64 = 1_000_000;

    fn page(canary: &Canary, now: u64) -> KeeperStatus {
        let mut page = KeeperStatus {
            lines: vec![Line::Ok],
            ..KeeperStatus::default()
        };
        canary.show(&mut page, now);
        page
    }

    #[test]
    fn it_tells_when_nothing_gets_through_and_only_while_this_keeper_writes() {
        let canary = Canary::default();
        assert_eq!(page(&canary, SECOND).canary, None);
        canary.begins(10 * SECOND);
        canary.worked(10 * SECOND, 10 * SECOND + 700);
        let good = page(&canary, 12 * SECOND + 700);
        assert_eq!(good.lines, [Line::Ok]);
        let seen = CanaryStatus {
            took_micros: Some(700),
            age_ms: 2_000,
        };
        assert_eq!(good.canary, Some(seen));

        canary.begins(20 * SECOND);
        canary.misses("away".into());
        assert_eq!(page(&canary, 30 * SECOND).lines, [Line::Ok], "only once");
        canary.misses("no answer".into());
        let line = Line::NothingGetsThrough {
            seconds: 30,
            why: "no answer".into(),
        };
        assert_eq!(page(&canary, 40 * SECOND + 700).lines, [line]);

        canary.worked(50 * SECOND, 50 * SECOND);
        assert_eq!(page(&canary, 50 * SECOND).lines, [Line::Ok]);
        canary.misses("away".into());
        canary.misses("away".into());
        canary.rests();
        let copy = page(&canary, 90 * SECOND);
        assert_eq!((copy.lines, copy.canary), (vec![Line::Ok], None));
    }
}
