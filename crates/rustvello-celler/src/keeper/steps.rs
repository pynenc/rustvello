//! What the thread that decides is at. It takes one step after the other, so nobody gets
//! an answer during a long one: the log and two numbers say which step that was.

use std::time::Duration;

use super::flow::Flow;

/// A shorter one is not worth a word, µs.
pub(crate) const LONG: u64 = 100_000;
/// The log tells of them once in this time, unless one is longer than the last one, µs.
const QUIET: u64 = 60_000_000;
/// The time at work is read so often, µs: each call would cost more than some steps.
const READ: u64 = 10_000;

/// Waiting for the next message is no work.
pub(crate) const RESTS: &str = "nothing";
/// Taking the calls that came, and what the other threads say.
pub(crate) const TAKES: &str = "messages";
pub(crate) const FRAME: &str = "a frame";
/// What another thread found out, or a question of it.
pub(crate) const RESULT: &str = "a result";
pub(crate) const SECOND: &str = "the look of each second";
pub(crate) const AUDIT: &str = "a check of the sums";
pub(crate) const SWEEP: &str = "unnamed files";

/// What this thread has computed until now. A step that took much longer waited: for the
/// processor, for memory, for a disk.
#[cfg(unix)]
fn at_work() -> Option<Duration> {
    use rustix::time::{clock_gettime, ClockId};
    Duration::try_from(clock_gettime(ClockId::ThreadCPUTime)).ok()
}

/// Not known on other systems: the log leaves it out.
#[cfg(not(unix))]
fn at_work() -> Option<Duration> {
    None
}

pub(crate) struct Steps {
    what: &'static str,
    since: u64,
    worked: Option<Duration>,
    read_at: u64,
    /// The last one that the log told of: when, and how long.
    told: Option<(u64, u64)>,
}

impl Steps {
    pub fn new() -> Self {
        Self {
            what: RESTS,
            since: 0,
            worked: None,
            read_at: 0,
            told: None,
        }
    }

    /// The step before is over, and this one begins `now`.
    pub fn begins(&mut self, what: &'static str, now: u64, flow: &Flow) {
        let took = now.saturating_sub(self.since);
        if took >= LONG && self.what != RESTS {
            flow.long_step(self.what, took);
            self.tell(took, now);
        }
        if now.saturating_sub(self.read_at) >= READ {
            self.worked = at_work();
            self.read_at = now;
        }
        (self.what, self.since) = (what, now);
    }

    fn tell(&mut self, took: u64, now: u64) {
        let is_known =
            |(at, longest): (u64, u64)| now.saturating_sub(at) < QUIET && took <= longest;
        if self.told.is_some_and(is_known) {
            return;
        }
        self.told = Some((now, took));
        let worked = at_work().zip(self.worked);
        let worked = worked.map(|(now, then)| now.saturating_sub(then).as_millis() as u64);
        tracing::warn!(
            step = self.what,
            ms = took / 1_000,
            worked_ms = worked.map(|worked| worked.min(took / 1_000)),
            "a long step: nobody got an answer meanwhile"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_steps_are_counted_by_what_they_were() {
        let (flow, mut steps) = (Flow::default(), Steps::new());
        let mut now = 5_000_000;
        for (what, took) in [
            ("Route", LONG - 1),
            ("a frame", LONG),
            (RESTS, 9 * LONG),
            ("a frame", 2 * LONG),
            ("Route", 3 * LONG),
        ] {
            steps.begins(what, now, &flow);
            now += took;
        }
        steps.begins(RESTS, now, &flow);
        let long = flow.long_steps();
        let long: Vec<_> = long
            .iter()
            .map(|step| (step.step.as_str(), step.times, step.micros))
            .collect();
        assert_eq!(long, [("Route", 1, 3 * LONG), ("a frame", 2, 3 * LONG)]);
    }
}
