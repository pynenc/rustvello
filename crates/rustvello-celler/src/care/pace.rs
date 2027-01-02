//! New submits, taken no faster than so many runs per second.
//!
//! Only on the state thread of the writer, and only for submits from outside. One
//! of a running task passes: its parent may wait for it, and the work that is
//! there could not end. A submit that has to wait is not refused; it lies here,
//! and no thread waits with it.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU32, Ordering};

use crate::call::Job;

/// Nobody is slowed to less than this per second.
pub(crate) const LEAST: u32 = 10;
/// No submit waits longer than this, microseconds: its caller would give up.
const LONGEST: u64 = 10_000_000;
/// What was not used in this time is still free, microseconds.
const SPARE: u64 = 100_000;
/// More than this do not wait here. A client has a limited number of open calls,
/// and its claims need one too.
const MOST: usize = 1_000;

/// The pace that the keeper has set, for any thread. See [`super::own`].
#[derive(Debug, Default)]
pub(crate) struct Pace {
    /// Runs per second; 0: as fast as they come.
    per_second: AtomicU32,
}

impl Pace {
    /// Whether that is another pace than before.
    pub fn set(&self, per_second: Option<u32>) -> bool {
        let per_second = per_second.map_or(0, |most| most.max(LEAST));
        self.per_second.swap(per_second, Ordering::Relaxed) != per_second
    }

    pub fn now(&self) -> Option<u32> {
        match self.per_second.load(Ordering::Relaxed) {
            0 => None,
            most => Some(most),
        }
    }
}

/// The submits that wait for their time, oldest first.
#[derive(Default)]
pub(crate) struct Brake {
    /// When the next run may come in, steady microseconds.
    free_at: u64,
    waiting: VecDeque<(u64, Box<dyn Job>)>,
}

impl Brake {
    /// Gives the job back when it may go on now; else it waits here.
    pub fn hold(
        &mut self,
        job: Box<dyn Job>,
        runs: u32,
        per_second: u32,
        now: u64,
    ) -> Option<Box<dyn Job>> {
        if self.waiting.len() >= MOST {
            return Some(job);
        }
        let at = self.free_at.max(now.saturating_sub(SPARE));
        let takes = u64::from(runs) * 1_000_000 / u64::from(per_second.max(1));
        self.free_at = at.saturating_add(takes).min(now + LONGEST);
        if at <= now && self.waiting.is_empty() {
            return Some(job);
        }
        self.waiting.push_back((at, job));
        None
    }

    /// The next one whose time has come. Without a pace that is every one.
    pub fn due(&mut self, now: u64, is_paced: bool) -> Option<Box<dyn Job>> {
        let next = self
            .waiting
            .pop_front_if(|(at, _)| !is_paced || *at <= now)?;
        Some(next.1)
    }

    pub fn next_at(&self) -> Option<u64> {
        self.waiting.front().map(|(at, _)| *at)
    }

    pub fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    pub fn len(&self) -> usize {
        self.waiting.len()
    }

    /// All of them, and nothing is slowed any more.
    pub fn let_go(&mut self) -> Vec<Box<dyn Job>> {
        self.free_at = 0;
        self.waiting.drain(..).map(|(_, job)| job).collect()
    }
}

#[cfg(test)]
mod tests {
    use rustvello_core::error::RustvelloError;

    use super::*;
    use crate::call::Kind;
    use crate::tx::Tx;

    struct One;

    impl Job for One {
        fn name(&self) -> &'static str {
            "One"
        }
        fn kind(&self) -> Kind {
            Kind::Submit
        }
        fn app(&self) -> Option<&str> {
            None
        }
        fn decide(&mut self, _: &mut Tx<'_>) -> bool {
            true
        }
        fn fail(&mut self, _: RustvelloError) {}
        fn finish(self: Box<Self>) -> Option<Box<dyn Job>> {
            None
        }
    }

    const BEGIN: u64 = 1_000_000_000;

    #[test]
    fn the_promised_number_comes_through() {
        let mut brake = Brake::default();
        let mut through = 0;
        // Five seconds, in which 200 come each second and 50 may.
        for step in 0..1_000 {
            let now = BEGIN + step * 5_000;
            while brake.due(now, true).is_some() {
                through += 1;
            }
            through += usize::from(brake.hold(Box::new(One), 1, 50, now).is_some());
        }
        assert!((250..=256).contains(&through), "{through}");
        assert_eq!(through + brake.len(), 1_000, "none is lost");
        // Without a pace all go at once.
        while brake.due(BEGIN, false).is_some() {
            through += 1;
        }
        assert_eq!(through, 1_000);
    }

    #[test]
    fn nobody_waits_longer_than_a_caller_has_patience() {
        let mut brake = Brake::default();
        for _ in 0..MOST {
            brake.hold(Box::new(One), 1_000_000, LEAST, BEGIN);
        }
        while brake.due(BEGIN + LONGEST, true).is_some() {}
        assert!(brake.is_empty());
    }

    #[test]
    fn no_pace_is_slower_than_the_least() {
        let pace = Pace::default();
        assert_eq!(pace.now(), None);
        assert!(pace.set(Some(0)));
        assert_eq!(pace.now(), Some(LEAST));
        assert!(!pace.set(Some(LEAST)));
        assert!(pace.set(None));
        assert_eq!(pace.now(), None);
    }
}
