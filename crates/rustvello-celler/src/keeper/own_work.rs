//! The store's own work that goes wrong: snapshots, sleeps that are over, old files.
//!
//! It is tried again by itself, so one failure is no news. From the second one in a
//! row a state line and a number tell of it, and the log at most once a minute.

use std::collections::BTreeMap;
use std::fmt::Display;

use parking_lot::Mutex;

use super::status::Line;

/// The log says it again after so long, microseconds.
const AGAIN: u64 = 60_000_000;

struct Failing {
    why: String,
    /// In a row.
    times: u64,
    /// Steady microseconds.
    logged: u64,
}

#[derive(Default)]
pub(crate) struct OwnWork(Mutex<BTreeMap<&'static str, Failing>>);

impl OwnWork {
    /// Whether the log says so now.
    pub fn fails(&self, work: &'static str, why: &dyn Display, now: u64) -> bool {
        let mut all = self.0.lock();
        let is_new = !all.contains_key(work);
        let failing = all.entry(work).or_insert_with(|| Failing {
            why: String::new(),
            times: 0,
            logged: now,
        });
        failing.times += 1;
        failing.why = why.to_string();
        if !is_new && now.saturating_sub(failing.logged) < AGAIN {
            return false;
        }
        failing.logged = now;
        tracing::error!(work, times = failing.times, %why, "own work fails; it is tried again");
        true
    }

    pub fn goes_well(&self, work: &'static str) {
        let was = self.0.lock().remove(work);
        if let Some(was) = was.filter(|was| was.times > 1) {
            tracing::info!(work, times = was.times, "own work goes well again");
        }
    }

    pub fn lines(&self) -> Vec<Line> {
        let all = self.0.lock();
        let failing = all.iter().filter(|(_, failing)| failing.times > 1);
        failing
            .map(|(work, failing)| Line::OwnWorkFails {
                work: (*work).to_owned(),
                why: failing.why.clone(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_shows_from_the_second_failure_and_the_log_says_it_once_a_minute() {
        const WORK: &str = "the snapshot";
        let own = OwnWork::default();
        assert!(own.fails(WORK, &"no room", 5));
        assert_eq!(own.lines(), [], "it may go well the next time");
        let logged = (1..=600).filter(|n| own.fails(WORK, &"no room", 5 + n * 1_000_000));
        assert_eq!(logged.count(), 10, "ten minutes");
        let line = Line::OwnWorkFails {
            work: WORK.into(),
            why: "no room".into(),
        };
        assert_eq!(own.lines(), [line]);
        own.goes_well("something else");
        assert_eq!(own.lines().len(), 1);
        own.goes_well(WORK);
        assert_eq!(own.lines(), []);
    }
}
