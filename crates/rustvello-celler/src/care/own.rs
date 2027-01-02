//! What a keeper does for itself in its own second, without a runner and without other
//! keepers: it slows submits before its memory is full, makes its cache small on a full
//! machine, gives memory back after a peak, and writes a snapshot in a quiet time.
//!
//! No clock and no store here: a table can test it.

use super::decide::over;
use super::pace::LEAST;

const SECOND: u64 = 1_000_000;
/// It looks this often, microseconds.
const EVERY: u64 = 10 * SECOND;

/// Percent of the memory budget where submits are slowed, and where that ends.
const SLOW_FROM: u64 = 80;
const SLOW_UNTIL: u64 = 60;
/// Submits are never slowed to less than this part of what came in before, nor to
/// less than [`LEAST`] per second.
const LEAST_PART: u32 = 10;

/// Thousandths of the memory: below, the cache gets small; above, it is as usual again.
const TIGHT: u16 = 100;
const ROOMY: u16 = 250;
const SMALL_CACHE: u64 = 8 << 20;

/// After a peak: the live state is at most half of what it was, and this much smaller.
const PEAK: u64 = 64 << 20;

/// Calls per second that count as few.
const FEW_CALLS: u64 = 50;
/// Percent of the log that makes a snapshot due: from there on a quiet time is used.
const SOON: u64 = 50;
const SNAPSHOT_PAUSE: u64 = 1_800 * SECOND;

/// The store as it is now. The counters only go up.
#[derive(Debug, Clone, Default)]
pub(crate) struct Seen {
    /// Only the writer takes submits.
    pub is_writer: bool,
    pub memory_bytes: u64,
    pub memory_budget: u64,
    pub free_permille: Option<u16>,
    /// Runs that submits brought, and calls that were answered.
    pub submits: u64,
    pub calls: u64,
    /// The disk works and has room.
    pub has_disk: bool,
    /// The log since the last snapshot was begun, what makes the next one due, and how
    /// long ago that was.
    pub log_bytes: u64,
    pub snapshot_log_bytes: u64,
    pub snapshot_age: u64,
}

/// What has to be so from now on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Does {
    /// The most submits per second; `None`: all of them.
    pub pace: Option<u32>,
    /// The size of the cache; `None`: as in the settings.
    pub cache: Option<u64>,
    /// The system gets the memory that a peak has left.
    pub give_back: bool,
    pub snapshot: bool,
}

#[derive(Debug, Clone, Copy)]
struct Looked {
    at: u64,
    submits: u64,
    calls: u64,
}

#[derive(Debug, Clone, Copy)]
struct Slowed {
    per_second: u32,
    /// What came in each second before it was slowed: the least follows from it.
    lately: u32,
    /// The live state at the look before.
    memory_bytes: u64,
}

/// What the look before left.
#[derive(Debug, Default)]
pub(crate) struct Own {
    looked: Option<Looked>,
    slowed: Option<Slowed>,
    is_cache_small: bool,
    /// The largest live state since memory was given back.
    most_bytes: u64,
}

impl Own {
    /// `now`: steady microseconds. `None`: it is not time to look yet.
    pub fn look(&mut self, now: u64, seen: &Seen) -> Option<Does> {
        if self.looked.is_some_and(|last| now < last.at + EVERY) {
            return None;
        }
        let last = self.looked.replace(Looked {
            at: now,
            submits: seen.submits,
            calls: seen.calls,
        });
        let each_second = |count: u64, before: u64, at: u64| {
            let micros = now.saturating_sub(at).max(1);
            let more = u128::from(count.saturating_sub(before)) * u128::from(SECOND);
            u64::try_from(more / u128::from(micros)).unwrap_or(u64::MAX)
        };
        // What came in is only known from the second look on.
        let submits = last.map(|last| each_second(seen.submits, last.submits, last.at));
        let calls = last.map(|last| each_second(seen.calls, last.calls, last.at));
        self.slowed = self.slow(seen, submits);
        if let Some(free) = seen.free_permille {
            self.is_cache_small = free < TIGHT || (self.is_cache_small && free <= ROOMY);
        }
        self.most_bytes = self.most_bytes.max(seen.memory_bytes);
        let gone = self.most_bytes - seen.memory_bytes;
        let give_back = gone >= PEAK && gone >= seen.memory_bytes;
        if give_back {
            self.most_bytes = seen.memory_bytes;
        }
        Some(Does {
            pace: self.slowed.map(|slowed| slowed.per_second),
            cache: self.is_cache_small.then_some(SMALL_CACHE),
            give_back,
            snapshot: seen.has_disk
                && seen.snapshot_log_bytes > 0
                && over(seen.log_bytes, seen.snapshot_log_bytes, SOON)
                && seen.snapshot_age >= SNAPSHOT_PAUSE
                && calls.is_some_and(|calls| calls < FEW_CALLS),
        })
    }

    fn slow(&self, seen: &Seen, submits: Option<u64>) -> Option<Slowed> {
        let (bytes, budget) = (seen.memory_bytes, seen.memory_budget);
        if !seen.is_writer || budget == 0 || !over(bytes, budget, SLOW_UNTIL) {
            return None;
        }
        let is_full = over(bytes, budget, SLOW_FROM);
        let least = |lately: u32| lately.div_ceil(LEAST_PART).max(LEAST);
        let Some(slowed) = self.slowed else {
            let lately = u32::try_from(submits.filter(|_| is_full)?).unwrap_or(u32::MAX);
            let per_second = (lately / 2).max(least(lately));
            return (per_second < lately).then_some(Slowed {
                per_second,
                lately,
                memory_bytes: bytes,
            });
        };
        let still_grows = is_full && bytes > slowed.memory_bytes;
        let per_second = if still_grows {
            (slowed.per_second / 2).max(least(slowed.lately))
        } else {
            slowed.per_second
        };
        Some(Slowed {
            per_second,
            memory_bytes: bytes,
            ..slowed
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;

    /// A keeper that writes, with a budget of 1,000 MiB, looked at every ten seconds.
    struct World {
        now: u64,
        own: Own,
        seen: Seen,
        /// Per second.
        submits: u64,
        calls: u64,
    }

    impl World {
        fn new() -> Self {
            Self {
                now: 1_000 * SECOND,
                own: Own::default(),
                seen: Seen {
                    is_writer: true,
                    memory_budget: 1_000 * MIB,
                    has_disk: true,
                    snapshot_log_bytes: 1_000 * MIB,
                    snapshot_age: SNAPSHOT_PAUSE,
                    ..Seen::default()
                },
                submits: 0,
                calls: 1_000,
            }
        }

        fn look(&mut self) -> Does {
            let does = self.own.look(self.now, &self.seen).unwrap();
            assert_eq!(self.own.look(self.now, &self.seen), None, "just now");
            self.now += EVERY;
            self.seen.submits += self.submits * EVERY / SECOND;
            self.seen.calls += self.calls * EVERY / SECOND;
            does
        }

        fn pace_at(&mut self, mebibytes: u64) -> Option<u32> {
            self.seen.memory_bytes = mebibytes * MIB;
            self.look().pace
        }
    }

    #[test]
    fn submits_are_slowed_before_the_memory_is_full_and_taken_again_after() {
        let mut world = World::new();
        world.submits = 1_000;
        assert_eq!(world.pace_at(790), None);
        assert_eq!(world.pace_at(790), None);
        assert_eq!(world.pace_at(810), Some(500));
        // It still grows: slower and slower, but a tenth always comes in.
        let more = [820, 830, 840, 850].map(|at| world.pace_at(at));
        assert_eq!(more, [Some(250), Some(125), Some(100), Some(100)]);
        // Between the two limits it stays as it is.
        assert_eq!(world.pace_at(700), Some(100));
        assert_eq!(world.pace_at(590), None);
        // A copy takes no submits.
        world.seen.is_writer = false;
        assert_eq!(world.pace_at(900), None);
    }

    #[test]
    fn a_few_submits_are_never_slowed() {
        let mut world = World::new();
        world.submits = u64::from(LEAST);
        for _ in 0..10 {
            assert_eq!(world.pace_at(1_000), None);
        }
    }

    #[test]
    fn a_cache_gets_small_on_a_full_machine_and_is_given_back() {
        let mut world = World::new();
        let is_small = [300, 90, 110, 250, 251, 300].map(|free| {
            world.seen.free_permille = Some(free);
            world.look().cache.is_some()
        });
        assert_eq!(is_small, [false, true, true, true, false, false]);
    }

    #[test]
    fn memory_is_given_back_once_after_each_peak() {
        let mut world = World::new();
        let gives = [100, 400, 210, 200, 190, 10, 60, 5].map(|mebibytes| {
            world.seen.memory_bytes = mebibytes * MIB;
            world.look().give_back
        });
        // The last peak was too small to be worth it.
        assert_eq!(
            gives,
            [false, false, false, true, false, true, false, false]
        );
    }

    #[test]
    fn a_quiet_time_is_used_for_a_snapshot() {
        type Change = fn(&mut World);
        let cases: [(&str, bool, Change); 5] = [
            ("nothing speaks against it", true, |_| ()),
            ("there are many calls", false, |world| world.calls = 1_000),
            ("one was made just now", false, |world| {
                world.seen.snapshot_age = 0;
            }),
            ("little has changed", false, |world| {
                world.seen.log_bytes = 400 * MIB;
            }),
            ("the disk has trouble", false, |world| {
                world.seen.has_disk = false;
            }),
        ];
        for (what, is_made, change) in cases {
            let mut world = World::new();
            world.seen.log_bytes = 600 * MIB;
            world.calls = 3;
            change(&mut world);
            assert!(!world.look().snapshot, "how many calls come is not known");
            assert_eq!(world.look().snapshot, is_made, "{what}");
        }
    }
}
