//! The same work for many runs, several of them at a time.
//!
//! What maintenance does for one run is some calls to the store, and nearly all of their
//! time is the way there and back. One after the other, the thousand runs that a fast
//! scale down leaves behind would take minutes, while the workers wait for them.

use std::future::Future;

use futures_util::stream::FuturesOrdered;
use futures_util::StreamExt;
use tokio::sync::Semaphore;

/// So many at a time.
pub(super) const AT_ONCE: usize = 16;

/// The places of one worker for this, shared by all its services: they run side by side,
/// and its runs and heartbeats need the connections too.
pub(super) struct AtOnce {
    places: Semaphore,
    most: usize,
}

impl AtOnce {
    /// `room`: how many calls the store has room for, if it says so.
    pub(super) fn new(room: Option<usize>) -> Self {
        let most = room.map_or(AT_ONCE, |room| room.clamp(1, AT_ONCE));
        Self {
            places: Semaphore::new(most),
            most,
        }
    }

    /// Do `work` for each of the items and return what came out, in their order. They
    /// end in any order. `work` must not come here again: it would wait for its own place.
    ///
    /// Nothing runs on after the caller is dropped: a runner that stops leaves the rest as
    /// a killed one would, and the next pass takes it up.
    pub(super) async fn each<'a, T, W: Future>(
        &self,
        items: &'a [T],
        work: impl Fn(&'a T) -> W,
    ) -> Vec<W::Output> {
        let work = |item| {
            let work = work(item);
            async move {
                // It is never closed.
                let _place = self.places.acquire().await;
                work.await
            }
        };
        let (first, later) = items.split_at(items.len().min(self.most));
        let mut later = later.iter();
        let mut open: FuturesOrdered<_> = first.iter().map(&work).collect();
        let mut done = Vec::with_capacity(items.len());
        while let Some(one) = open.next().await {
            done.push(one);
            open.extend(later.next().map(work));
        }
        done
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::time::Duration;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn many_at_a_time_and_the_answers_in_order() {
        for (room, places) in [
            (None, AT_ONCE),
            (Some(5), 5),
            (Some(0), 1),
            (Some(99), AT_ONCE),
        ] {
            let at_once = AtOnce::new(room);
            let (open, most) = (Cell::new(0), Cell::new(0));
            let began = tokio::time::Instant::now();
            let items: Vec<u64> = (0..40).collect();
            let work = |n: &u64| {
                let (open, most) = (&open, &most);
                let n = *n;
                async move {
                    open.set(open.get() + 1);
                    most.set(most.get().max(open.get()));
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    open.set(open.get() - 1);
                    n
                }
            };
            // Two services have the same places.
            let (done, too) = tokio::join!(at_once.each(&items, work), at_once.each(&items, work));
            assert_eq!((&done, &too), (&items, &items));
            assert_eq!(most.get(), places);
            let turns = 80_u64.div_ceil(places as u64);
            assert_eq!(began.elapsed(), Duration::from_secs(turns));
            assert!(at_once.each(&[0_u8; 0], |_| async {}).await.is_empty());
        }
    }
}
