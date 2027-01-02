//! Where the calls are, and where their time goes: numbers for people who ask why a
//! store is slow. They count from the start of the process.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use super::status::{FlowStatus, LongSteps, QueueWaiting, StageStatus};
use crate::call::Importance;

/// The upper ends of the steps of [`Stage`], microseconds. What takes longer is in a
/// last step without an end.
pub(crate) const STEPS: [u64; 8] = [
    100, 1_000, 5_000, 20_000, 100_000, 500_000, 2_000_000, 10_000_000,
];

/// How long one part of the way of a call takes.
#[derive(Default)]
pub(crate) struct Stage {
    micros: AtomicU64,
    /// How many ended in each step.
    calls: [AtomicU64; STEPS.len() + 1],
}

impl Stage {
    pub fn took(&self, micros: u64) {
        self.micros.fetch_add(micros, Ordering::Relaxed);
        let step = STEPS.iter().position(|end| micros <= *end);
        self.calls[step.unwrap_or(STEPS.len())].fetch_add(1, Ordering::Relaxed);
    }

    fn status(&self, name: &str) -> StageStatus {
        let calls = self.calls.iter();
        StageStatus {
            stage: name.to_owned(),
            micros: self.micros.load(Ordering::Relaxed),
            calls: calls.map(|calls| calls.load(Ordering::Relaxed)).collect(),
        }
    }
}

#[derive(Default)]
pub(crate) struct Flow {
    /// Calls that were taken out of each line.
    taken: [AtomicU64; 3],
    /// Of those, the ones that nobody waited for any more.
    dropped: AtomicU64,
    /// Callers that wait because too many calls wait already.
    pub outside: AtomicU64,
    /// In its line.
    queue: Stage,
    pub decide: Stage,
    /// How often, and for how long in all; see [`super::steps`].
    long_steps: Mutex<BTreeMap<&'static str, (u64, u64)>>,
}

impl Flow {
    pub fn taken(&self, line: Importance, waited: u64) {
        self.taken[line as usize].fetch_add(1, Ordering::Relaxed);
        self.queue.took(waited);
    }

    pub fn dropped(&self) {
        self.dropped.fetch_add(1, Ordering::Relaxed);
    }

    pub fn long_step(&self, step: &'static str, micros: u64) {
        let steps = self.long_steps.lock();
        let mut steps = steps.unwrap_or_else(PoisonError::into_inner);
        let (times, all) = steps.entry(step).or_default();
        (*times, *all) = (*times + 1, *all + micros);
    }

    pub fn long_steps(&self) -> Vec<LongSteps> {
        let steps = self.long_steps.lock();
        let steps = steps.unwrap_or_else(PoisonError::into_inner);
        let steps = steps.iter().map(|(step, (times, micros))| LongSteps {
            step: (*step).to_owned(),
            times: *times,
            micros: *micros,
        });
        steps.collect()
    }

    /// `accept`: from the decision until the answer leaves.
    pub fn status(&self, accept: &Stage, workers_waiting: Vec<QueueWaiting>) -> FlowStatus {
        let names = ["ends", "claims", "rest"];
        let taken = names.iter().zip(&self.taken);
        FlowStatus {
            calls: taken
                .map(|(name, calls)| ((*name).to_owned(), calls.load(Ordering::Relaxed)))
                .collect(),
            dropped: self.dropped.load(Ordering::Relaxed),
            callers_waiting: self.outside.load(Ordering::Relaxed),
            stages: vec![
                self.queue.status("queue"),
                self.decide.status("decide"),
                accept.status("accept"),
            ],
            long_steps: self.long_steps(),
            workers_waiting,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_time_counts_in_the_step_that_it_fits_in() {
        let stage = Stage::default();
        for micros in [0, 100, 101, 10_000_000, 10_000_001] {
            stage.took(micros);
        }
        let status = stage.status("queue");
        assert_eq!(status.calls, [2, 1, 0, 0, 0, 0, 0, 1, 1]);
        assert_eq!(status.micros, 20_000_202);
    }
}
