//! Chance for pauses. When a keeper goes away, all its clients notice it in the
//! same moment; without chance they also come back in the same moment, again and
//! again.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// The step of the SplitMix64 generator.
const STEP: u64 = 0x9e37_79b9_7f4a_7c15;

/// The same seed gives the same pauses.
pub(crate) struct Chance {
    state: AtomicU64,
    /// Between 0 and 1, and always the same for this process.
    own: f64,
}

fn mixed(state: u64) -> u64 {
    let mut mixed = state;
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^ (mixed >> 31)
}

/// A number from 0 to just under 1.
fn part(random: u64) -> f64 {
    (random >> 11) as f64 / (1_u64 << 53) as f64
}

impl Chance {
    pub fn new(seed: u64) -> Self {
        Self {
            state: AtomicU64::new(seed),
            own: part(mixed(!seed)),
        }
    }

    /// Any time from nothing to `most`.
    pub fn up_to(&self, most: Duration) -> Duration {
        let state = self.state.fetch_add(STEP, Ordering::Relaxed);
        most.mul_f64(part(mixed(state.wrapping_add(STEP))))
    }

    pub fn between(&self, least: Duration, most: Duration) -> Duration {
        least + self.up_to(most.saturating_sub(least))
    }

    /// The same part of `most` each time, and another one in another process: it
    /// moves what a process does at regular times away from the others.
    pub fn shift(&self, most: Duration) -> Duration {
        most.mul_f64(self.own)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MOST: Duration = Duration::from_secs(2);

    /// A thousand processes that miss the same keeper: every tenth of the time gets
    /// its share of them, and none comes later than the longest pause.
    #[test]
    fn those_who_leave_together_come_back_spread_over_the_whole_time() {
        for pause in [Chance::up_to, Chance::shift] {
            let mut tenths = [0; 10];
            for seed in 0..1_000 {
                let part = pause(&Chance::new(seed), MOST).as_secs_f64() / MOST.as_secs_f64();
                tenths[(part * 10.0) as usize] += 1;
            }
            assert!(
                tenths.iter().all(|&share| (50..=170).contains(&share)),
                "{tenths:?}"
            );
        }
    }

    #[test]
    fn a_seed_gives_the_same_pauses_again_and_a_process_keeps_its_shift() {
        let pauses = |seed| {
            let chance = Chance::new(seed);
            [(); 5].map(|()| chance.up_to(MOST))
        };
        assert_eq!(pauses(7), pauses(7));
        assert_ne!(pauses(7), pauses(8));
        let chance = Chance::new(7);
        let shift = chance.shift(MOST);
        let least = Duration::from_millis(500);
        for _ in 0..100 {
            assert!((least..=MOST).contains(&chance.between(least, MOST)));
            assert_eq!(chance.shift(MOST), shift);
        }
    }
}
