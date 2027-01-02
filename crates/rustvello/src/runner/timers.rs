//! When the repeated work of a process comes.
//!
//! A thousand processes that start together, or lose their store together, must not
//! knock at its door together ever after. So each process has a shift of its own, and
//! pauses after an error have a random part.

use std::time::Duration;

use rustvello_proto::identifiers::RunnerId;
use uuid::Uuid;

/// The part of `every` that this process waits before the first time: always the same
/// for one process, and spread evenly over many.
pub(crate) fn shift(runner_id: &RunnerId, every: Duration) -> Duration {
    let mixed = Uuid::new_v5(&Uuid::NAMESPACE_OID, runner_id.as_str().as_bytes());
    let (high, _) = mixed.as_u64_pair();
    every.mul_f64(high as f64 / u64::MAX as f64)
}

/// A pause after an error: between half of `full` and all of it.
pub(crate) fn uneven(full: Duration) -> Duration {
    full.mul_f64(0.5 + rand::random::<f64>() / 2.0)
}

/// The pause after so many errors in a row: longer each time, up to five seconds.
pub(crate) fn after_errors(in_a_row: u32) -> Duration {
    uneven(Duration::from_millis(
        (100_u64 << in_a_row.min(6)).min(5_000),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_processes_spread_over_the_whole_period() {
        let every = Duration::from_secs(60);
        let mut tenths = [0; 10];
        for number in 0..1000 {
            let runner = RunnerId::from_string(format!("runner-{number}"));
            let shift = shift(&runner, every);
            assert_eq!(shift, super::shift(&runner, every), "the same each time");
            tenths[(shift.as_secs() / 6).min(9) as usize] += 1;
        }
        // 100 each, if chance were fair.
        assert!(tenths.iter().all(|n| (50..150).contains(n)), "{tenths:?}");
    }

    #[test]
    fn pauses_after_an_error_differ_and_stay_in_their_bounds() {
        let full = Duration::from_secs(4);
        let pauses: Vec<Duration> = (0..100).map(|_| uneven(full)).collect();
        assert!(pauses.iter().all(|p| (full / 2..=full).contains(p)));
        assert!(pauses.iter().any(|p| *p != pauses[0]));
    }
}
