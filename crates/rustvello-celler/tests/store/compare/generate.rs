//! The next call of a random application: mostly what a program would do in the
//! place its runs are in, sometimes what it should not.

use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use super::names::{self, As, JOINS, QUEUES, RUNNERS, RUNS, TASKS};
use super::step::{Change, Entry, Step};
use crate::common::Dice;

pub struct Generator {
    dice: Dice,
    /// The next run that was never submitted.
    fresh: usize,
    made: usize,
}

/// What the generator knows of a run: its status and the worker that has it.
pub type Known = [Option<(InvocationStatus, Option<usize>)>; RUNS];

impl Generator {
    pub fn new(seed: u64) -> Self {
        Self {
            dice: Dice::new(seed),
            fresh: 0,
            made: 0,
        }
    }

    fn worker(&mut self) -> usize {
        self.dice.below(RUNNERS)
    }

    /// One of the runs that exist, mostly.
    fn run(&mut self) -> usize {
        if self.dice.one_in_hundred(3) {
            return names::STRANGER;
        }
        self.dice.below(self.fresh.clamp(1, RUNS))
    }

    fn some(&mut self, most: usize, of: usize) -> Vec<usize> {
        let mut some: Vec<usize> = Vec::new();
        for _ in 0..=self.dice.below(most) {
            let next = self.dice.below(of);
            if !some.contains(&next) {
                some.push(next);
            }
        }
        some
    }

    fn maybe(&mut self, percent: usize, of: usize) -> Option<usize> {
        self.dice
            .one_in_hundred(percent)
            .then(|| self.dice.below(of))
    }

    pub fn next(&mut self, known: &Known) -> Step {
        self.made += 1;
        if self.fresh < 3 {
            return self.submit();
        }
        match self.dice.below(100) {
            0..=9 => self.submit(),
            10..=17 => self.deliver(),
            18..=62 => self.advance(known),
            63..=69 => self.limits(),
            70..=73 => self.waits(),
            74..=81 => self.records(),
            82..=86 => self.joins(),
            87..=93 => self.triggers(),
            94..=95 => self.payloads(),
            96..=97 => self.rates(),
            _ => self.purge(known),
        }
    }

    fn submit(&mut self) -> Step {
        let left = RUNS - self.fresh.min(RUNS);
        if left == 0 || (self.fresh > 0 && self.dice.one_in_hundred(12)) {
            return self.submit_again(left > 0);
        }
        let first = self.fresh;
        if self.dice.one_in_hundred(12) {
            self.fresh += 1;
            let by = self.maybe(50, RUNNERS);
            return Step::Register { run: first, by };
        }
        let count = 1 + self.dice.below(left.min(4));
        self.fresh += count;
        Step::Submit((first..first + count).map(|run| (run, As::First)).collect())
    }

    /// The same once more, or something else under the same id.
    fn submit_again(&mut self, with_new: bool) -> Step {
        let how = *self.dice.pick(&[
            As::First,
            As::First,
            As::First,
            As::OtherQueue,
            As::OtherArguments,
            As::OtherParent,
            As::WrongCall,
            As::NoQueue,
        ]);
        let mut works = vec![(self.run(), how)];
        if with_new && self.dice.one_in_hundred(50) {
            // Refused as a whole when the old one is: then the new one stays new.
            works.insert(0, (self.fresh, As::First));
            if how == As::First {
                self.fresh += 1;
            }
        }
        Step::Submit(works)
    }

    fn deliver(&mut self) -> Step {
        let python = self.dice.one_in_hundred(20);
        let queue = self.dice.below(QUEUES.len());
        match self.dice.below(12) {
            0 => Step::Deliver { queue, python },
            1 => Step::Retrieve {
                queue: self.maybe(60, QUEUES.len()),
                task: self.maybe(50, TASKS),
                most: 1 + self.dice.below(3),
            },
            2 | 3 => {
                let mut runs = self.some(4, self.fresh.clamp(1, RUNS));
                runs.push(names::STRANGER);
                Step::DeliverWaited {
                    runs,
                    python,
                    queues: self.some(3, QUEUES.len()),
                }
            }
            4..=7 => Step::Next {
                queues: self.some(3, QUEUES.len()),
                python,
                worker: self.worker(),
                begins: self.dice.one_in_hundred(50),
            },
            _ => Step::Take {
                queue,
                python,
                worker: self.worker(),
            },
        }
    }

    /// The next step in the life of one run.
    fn advance(&mut self, known: &Known) -> Step {
        let run = self.run();
        let (status, owner) = match known.get(run).copied().flatten() {
            Some((status, owner)) => (Some(status), owner),
            None => (None, None),
        };
        // Nearly always the worker that has the run.
        let other = self.worker();
        let worker = owner
            .filter(|_| !self.dice.one_in_hundred(8))
            .unwrap_or(other);
        let purge = self.dice.one_in_hundred(70);
        let change = |change| Step::Change {
            run,
            worker,
            change,
            purge,
        };
        if self.dice.one_in_hundred(6) {
            let to = *self.dice.pick(ALL_STATUSES);
            // Programs park a run instead, which takes it out of its queue and its
            // line. With the status alone SQLite leaves it there, and a run that
            // nobody may take holds up the others of its rate limit.
            if to != InvocationStatus::ConcurrencyControlled {
                return change(Change::To(to));
            }
        }
        let value = self.dice.below(12);
        let signal = Step::Signal {
            run,
            signal: self.dice.below(names::SIGNALS.len()),
            value,
        };
        let claim = |entry| Step::Claim { run, worker, entry };
        let at = self.made;
        match status {
            None => signal,
            Some(InvocationStatus::Registered | InvocationStatus::Rerouted) => {
                match self.dice.below(12) {
                    0..=3 => claim(Entry::None),
                    4 => claim(Entry::Handed),
                    5 => claim(Entry::Unknown),
                    6 => Step::ClaimAlone { run, worker },
                    7 => change(Change::To(InvocationStatus::Cancelled)),
                    8 => Step::Route {
                        run,
                        task: !self.dice.one_in_hundred(20),
                        later: value.is_multiple_of(2),
                    },
                    _ => change(Change::Park { limit: 1, at }),
                }
            }
            Some(InvocationStatus::Pending) => match self.dice.below(11) {
                0..=6 => change(Change::To(InvocationStatus::Running)),
                10 => change(Change::GiveUp {
                    running: false,
                    stale_after: [0, 3600][value % 2],
                    error: value,
                }),
                7 => change(Change::Recover {
                    running: false,
                    stale_after: [0, 3600][value % 2],
                }),
                8 => change(Change::Reroute),
                _ => Step::SetStatus {
                    run,
                    status: InvocationStatus::Running,
                    worker: Some(worker),
                },
            },
            Some(InvocationStatus::Running) => self.end_attempt(run, worker, purge, signal),
            Some(InvocationStatus::Retry) => match self.dice.below(8) {
                0..=2 => signal,
                3 | 4 => claim(Entry::Handed),
                5 => claim(Entry::None),
                6 => change(Change::Park { limit: 1, at }),
                _ => change(Change::To(InvocationStatus::Pending)),
            },
            Some(InvocationStatus::ConcurrencyControlled) => match self.dice.below(4) {
                0 => change(Change::To(InvocationStatus::Cancelled)),
                1 => change(Change::Reroute),
                2 => Step::WakeAlone { run },
                _ => Step::Wake {
                    task: names::task_of(run),
                    worker,
                },
            },
            Some(status) if status.is_terminal() => match self.dice.below(6) {
                0 => signal,
                1 => claim(Entry::Handed),
                2 => change(Change::Success(value)),
                3 => Step::Route {
                    run,
                    task: true,
                    later: false,
                },
                4 => Step::Schedule { run },
                _ => Step::Retire { run },
            },
            Some(_) => change(Change::Reroute),
        }
    }

    /// What a worker does with a run it executes.
    fn end_attempt(&mut self, run: usize, worker: usize, purge: bool, signal: Step) -> Step {
        let error = self.maybe(70, 6);
        let value = self.dice.below(12);
        let later = self.dice.one_in_hundred(50);
        let change = |change| Step::Change {
            run,
            worker,
            change,
            purge,
        };
        match self.dice.below(21) {
            20 => change(Change::GiveUp {
                running: true,
                stale_after: [0, 0, 3600][value % 3],
                error: value,
            }),
            0..=3 => Step::Begin {
                run,
                worker,
                retries: u32::from(later),
                traced: value.is_multiple_of(2),
            },
            4..=7 => change(Change::Success(value)),
            8 | 9 => change(Change::Failure(value)),
            10 | 11 => change(Change::Retry { error }),
            12 => change(Change::RetryLater { error }),
            13 => change(Change::Sleep { later }),
            14 | 15 => change(Change::AwaitSignal {
                signal: value % names::SIGNALS.len(),
                later,
            }),
            16 => signal,
            17 => change(Change::Recover {
                running: true,
                stale_after: [0, 0, 3600][value % 3],
            }),
            18 => Step::Result {
                run,
                by: Some(worker),
                value,
            },
            _ => Step::SetStatus {
                run,
                status: *self.dice.pick(&[
                    InvocationStatus::Success,
                    InvocationStatus::Failed,
                    InvocationStatus::Retry,
                    InvocationStatus::Cancelled,
                ]),
                worker: Some(worker),
            },
        }
    }

    fn limits(&mut self) -> Step {
        let run = self.run();
        // Zero places are a setting too.
        let limit = u32::from(self.dice.one_in_hundred(90)) + u32::from(run.is_multiple_of(2));
        match self.dice.below(10) {
            0..=4 => Step::Acquire { run, limit },
            5 => Step::Index { run },
            6 => Step::GiveBack { run },
            7 => Step::ParkAlone {
                run,
                limit: 1,
                at: self.made,
            },
            8 => Step::WakeAlone { run },
            _ => Step::Unpark { run },
        }
    }

    fn waits(&mut self) -> Step {
        let run = self.run();
        match self.dice.below(6) {
            0..=3 => Step::Wait {
                run,
                on: self.some(4, self.fresh.clamp(1, RUNS)),
            },
            4 => Step::StopWaiting { run },
            _ => Step::Release { run },
        }
    }

    fn records(&mut self) -> Step {
        let (run, worker) = (self.run(), self.worker());
        let value = self.dice.below(14);
        let key = self.dice.below(names::DATA_KEYS.len());
        match self.dice.below(21) {
            0 | 1 => Step::Beat {
                workers: self.some(3, RUNNERS),
                services: value.is_multiple_of(2),
            },
            18 => Step::Leave {
                workers: self.some(2, RUNNERS),
            },
            19 | 20 => Step::TakeTurn {
                worker,
                service: value % names::SERVICES.len(),
            },
            2 => Step::Service {
                worker,
                at: self.made,
            },
            3 => Step::Context {
                worker,
                parent: self.maybe(50, RUNNERS),
            },
            4 => Step::ForgetContext { worker },
            5 => Step::Result {
                run,
                by: None,
                value,
            },
            6 => Step::Error {
                run,
                by: self.maybe(50, RUNNERS),
                value,
            },
            7 | 8 => Step::History {
                run,
                at: value,
                worker,
            },
            9 => Step::Carry {
                run,
                value: self.maybe(70, 14),
            },
            10 => Step::Flow { run },
            11 | 12 => Step::Data { run, key, value },
            13 => Step::DataIf {
                run,
                guard: self.dice.below(names::DATA_KEYS.len()),
                held: self.dice.below(14),
                key,
                value,
            },
            14 | 15 => Step::AppInfo {
                app: value % 2,
                value,
            },
            _ => Step::CountRetry { run },
        }
    }

    fn joins(&mut self) -> Step {
        let join = self.dice.below(JOINS);
        match self.dice.below(10) {
            0..=2 => Step::Join { join },
            3 | 4 => Step::MemberDone {
                join,
                run: (join * 3 + self.dice.below(4)).min(RUNS),
            },
            5 | 6 => Step::ClaimJoin {
                join,
                stale_after: [0, 3600][self.dice.below(2)],
            },
            7 => Step::FinishJoin {
                join,
                failed: self.maybe(40, RUNS),
            },
            8 => Step::CancelPart {
                join,
                step: self.dice.below(3),
            },
            _ => Step::ForgetJoins { run: self.run() },
        }
    }

    fn triggers(&mut self) -> Step {
        let valid = self.dice.below(names::VALIDS);
        let run = self.dice.below(names::TRIGGER_RUNS);
        match self.dice.below(21) {
            0..=2 => Step::Condition {
                condition: self.dice.below(names::CONDITIONS),
            },
            3 | 4 => Step::Trigger {
                trigger: self.dice.below(names::TRIGGERS),
            },
            5 => Step::DropTriggers {
                task: self.dice.below(TASKS),
            },
            6..=8 => Step::Valid { valid },
            9 => Step::Consume {
                valid: self.some(3, names::VALIDS),
            },
            10 => Step::ForgetConsumed {
                all: self.dice.one_in_hundred(50),
            },
            11 | 12 => Step::Note {
                note: self.dice.below(names::NOTES),
            },
            13 => Step::DropNote {
                note: self.dice.below(names::NOTES),
            },
            14 | 15 => Step::Cron {
                condition: [3, 7][self.dice.below(2)],
                at: self.dice.below(4),
                last: self.maybe(60, 4),
            },
            16 => Step::ClaimTriggerRun { run },
            17 => Step::ClaimTriggerRuns {
                runs: self.some(3, names::TRIGGER_RUNS),
                consumed: self.some(3, names::VALIDS),
            },
            18 => Step::TriggerRun {
                run,
                done: self.dice.one_in_hundred(50),
            },
            19 => Step::ForgetEvents {
                before: self.dice.below(names::EVENTS),
            },
            _ => Step::Event {
                event: self.dice.below(names::EVENTS),
            },
        }
    }

    fn payloads(&mut self) -> Step {
        let by = self.run();
        // The largest one takes milliseconds to hash in every look.
        let most = names::PAYLOADS - usize::from(!self.dice.one_in_hundred(5));
        match self.dice.below(8) {
            0..=2 => Step::Put {
                payload: self.dice.below(most),
            },
            3..=5 => Step::Hold {
                by,
                payloads: self.some(3, most),
            },
            6 => Step::LetGo { by },
            _ => Step::Sweep {
                all: self.dice.one_in_hundred(70),
            },
        }
    }

    fn rates(&mut self) -> Step {
        let key = self.dice.below(names::RATE_KEYS);
        match self.dice.below(8) {
            0..=3 => Step::Age {
                key,
                hours: 1 + u32::from(self.dice.one_in_hundred(30)),
            },
            4 | 5 => Step::Repair {
                key,
                policy: Some(0),
            },
            6 => Step::Repair { key, policy: None },
            _ => Step::ForgetIdle { hours: 1 },
        }
    }

    fn purge(&mut self, known: &Known) -> Step {
        match self.dice.below(12) {
            0 | 1 => Step::PurgeDue,
            2 => Step::PurgeQueue {
                task: self.maybe(80, TASKS),
            },
            3 if self.dice.one_in_hundred(25) => Step::PurgeAll,
            _ => {
                let ended =
                    |run: &usize| known[*run].is_some_and(|(status, _)| status.is_terminal());
                Step::Retire {
                    run: (0..RUNS).find(ended).unwrap_or(0),
                }
            }
        }
    }
}
