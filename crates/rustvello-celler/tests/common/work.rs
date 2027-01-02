//! An application at work, and the book of what it was told.
//!
//! Workers submit, take, finish and save as programs do. What a worker was
//! answered goes into the [`Book`] as one line of text, so that it can come from
//! another process. Whatever is killed meanwhile, the book has to be right.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rustvello_core::error::RustvelloResult;
use rustvello_core::publication::{PublicationChange, PublicationRoute, SubmissionPublication};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier, WorkflowIdentity};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};
use rustvello_test_suite::whole::{WholeControl, WholeState};

use super::{Backends, Dice};

pub const QUEUE: &str = "critical";
/// Marks a line of the book among other output.
const MARK: &str = "@book";

pub fn route() -> PublicationRoute {
    PublicationRoute {
        queue: QUEUE.into(),
        priority: 8.0,
    }
}

/// A run without arguments and without a workflow, as most are.
pub fn plain() -> SubmissionPublication {
    let mut plain = submission();
    plain.invocation.workflow = None;
    plain.workflow_root = false;
    plain
}

/// A run without arguments that starts a workflow.
pub fn submission() -> SubmissionPublication {
    let call = CallDTO::new(TaskId::new("shop", "work"), SerializedArguments::new());
    let id = InvocationId::new();
    SubmissionPublication {
        invocation: InvocationDTO::with_workflow(
            id.clone(),
            call.task_id.clone(),
            call.call_id.clone(),
            None,
            WorkflowIdentity::sub_workflow(id, call.task_id.clone(), InvocationId::new()),
        ),
        call,
        runner_id: RunnerId::from_string("caller"),
        runner_context: None,
        workflow_root: true,
        cc_arguments: None,
        rate: None,
        route: route(),
    }
}

/// What the workers were answered.
#[derive(Debug, Default)]
pub struct Book {
    pub submitted: BTreeSet<String>,
    /// The result that the worker of a run was told is stored.
    pub finished: BTreeMap<String, String>,
    pub saved: BTreeMap<String, String>,
    /// Steps that a worker began to save after the last one that it was told is
    /// saved: they may be there.
    saving: BTreeMap<String, Vec<String>>,
    /// Two workers were both told that they finished the run.
    pub twice: Vec<String>,
    /// Calls that got an error, and may have happened all the same.
    pub unknown: usize,
}

impl Book {
    /// Read a line that a [`Worker`] wrote. Other lines are left out.
    pub fn read(&mut self, line: &str) {
        let words: Vec<&str> = line.split_whitespace().collect();
        // A test program may have written something before it on the same line.
        let Some(at) = words.iter().position(|word| *word == MARK) else {
            return;
        };
        match words[at + 1..] {
            ["submitted", id] => {
                self.submitted.insert(id.to_owned());
            }
            ["finished", id, value] => {
                let before = self.finished.insert(id.to_owned(), value.to_owned());
                if before.is_some_and(|before| before != value) {
                    self.twice.push(id.to_owned());
                }
            }
            ["saving", id, value] => {
                let values = self.saving.entry(id.to_owned()).or_default();
                values.push(value.to_owned());
            }
            ["saved", id, value] => {
                self.saving.remove(id);
                self.saved.insert(id.to_owned(), value.to_owned());
            }
            ["unknown"] => self.unknown += 1,
            _ => panic!("no line of the book: {line}"),
        }
    }

    /// What the store has now is what the workers were told.
    pub async fn check(&self, on: &Backends) {
        assert!(self.twice.is_empty(), "finished twice: {:?}", self.twice);
        for id in &self.submitted {
            let run = InvocationId::from_string(id.as_str());
            let known = on.control.get_invocation_status(&run).await;
            assert!(known.is_ok(), "the submitted run {id} is lost: {known:?}");
            on.state.get_invocation(&run).await.unwrap();
        }
        for (id, value) in &self.finished {
            let run = InvocationId::from_string(id.as_str());
            let record = on.control.get_invocation_status(&run).await.unwrap();
            assert_eq!(record.status, InvocationStatus::Success, "{id}");
            let result = on.state.get_result(&run).await.unwrap();
            assert_eq!(result, Some(Payload::from(value.as_str())), "{id}");
        }
        for (id, value) in &self.saved {
            let run = InvocationId::from_string(id.as_str());
            let saved = on.state.get_workflow_data(&run, "step").await.unwrap();
            let later = self.saving.get(id).into_iter().flatten();
            let is_known = std::iter::once(value)
                .chain(later)
                .any(|value| saved == Some(Payload::from(value.as_str())));
            assert!(is_known, "{id}: {value} is saved, {saved:?} is there");
        }
    }

    /// Bring every run to its end, as workers that come after all others are
    /// gone. `later` puts the clock of the store forward.
    pub async fn finish_all(&mut self, on: &Backends, later: impl Fn(Duration)) {
        /// Seconds: longer than a delivery is reserved for who took it.
        const LEASE: usize = 70;
        let open: Vec<InvocationStatus> = ALL_STATUSES
            .iter()
            .copied()
            .filter(|status| !status.is_terminal())
            .collect();
        let mut worker = Worker::new(on.clone(), "last", 1);
        let mut quiet = 0;
        while on
            .control
            .count_invocations(None, Some(&open))
            .await
            .unwrap()
            > 0
        {
            worker.recover("").await.unwrap();
            let mut lines = Vec::new();
            let took = worker.take(&mut |line| lines.push(line), true).await;
            lines.iter().for_each(|line| self.read(line));
            if took.unwrap() {
                quiet = 0;
            } else {
                quiet += 1;
                assert!(quiet < LEASE, "a run is neither queued nor with a worker");
                later(Duration::from_secs(1));
            }
        }
        for id in &self.submitted {
            let run = InvocationId::from_string(id.as_str());
            let history = on.state.get_history(&run).await.unwrap();
            let ends = history
                .iter()
                .filter(|entry| entry.status_record.status == InvocationStatus::Success)
                .count();
            assert_eq!(ends, 1, "{id} finished {ends} times");
        }
    }
}

/// One worker of the application, which is a caller too.
pub struct Worker {
    on: Backends,
    name: String,
    id: RunnerId,
    dice: Dice,
    values: usize,
}

impl Worker {
    /// Names of one round begin alike.
    pub fn new(on: Backends, name: &str, seed: u64) -> Self {
        Self {
            on,
            id: RunnerId::from_string(name),
            name: name.to_owned(),
            dice: Dice::new(seed),
            values: 0,
        }
    }

    /// One turn of work. `round`: workers whose names begin with it are alive.
    /// `note` writes a line into the book, after the answer.
    pub async fn turn(&mut self, round: &str, note: &mut impl FnMut(String)) {
        let done = match self.dice.below(10) {
            0..=3 => self.submit(note).await,
            4..=8 => {
                let to_the_end = !self.dice.one_in_hundred(15);
                self.take(note, to_the_end).await.map(drop)
            }
            _ => self.recover(round).await,
        };
        if let Err(error) = done {
            eprintln!("a call without an answer: {error}");
            note(format!("{MARK} unknown"));
        }
    }

    async fn submit(&mut self, note: &mut impl FnMut(String)) -> RustvelloResult<()> {
        let block: Vec<_> = (0..=self.dice.below(4)).map(|_| submission()).collect();
        let ids: Vec<_> = block
            .iter()
            .map(|submission| submission.invocation.invocation_id.clone())
            .collect();
        self.on.publication.submit_block(block).await?;
        for id in ids {
            note(format!("{MARK} submitted {id}"));
        }
        Ok(())
    }

    /// Take the next run. False: there is none.
    async fn take(
        &mut self,
        note: &mut impl FnMut(String),
        to_the_end: bool,
    ) -> RustvelloResult<bool> {
        let broker = &self.on.broker;
        let delivery = broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, QUEUE)
            .await?;
        let Some(delivery) = delivery else {
            return Ok(false);
        };
        let (id, entry) = (delivery.invocation_id, delivery.entry.unwrap());
        let publication = &self.on.publication;
        // Another worker may have been faster, or this one's lease is over.
        let claim = publication.claim_delivered(&id, &self.id, entry).await;
        if !matches!(claim, Ok(Some(_))) || !to_the_end && self.dice.one_in_hundred(50) {
            return Ok(true);
        }
        let running = PublicationChange::Status(InvocationStatus::Running);
        publication.change(&id, &self.id, running, false).await?;
        let trace = TraceContextCarrier::default();
        publication
            .begin_execution(&id, &self.id, 0, &trace)
            .await?;
        self.values += 1;
        let value = format!("\"{}/{}\"", self.name, self.values);
        if self.dice.one_in_hundred(30) {
            note(format!("{MARK} saving {id} {value}"));
            let step = Payload::from(value.as_str());
            self.on.state.set_workflow_data(&id, "step", &step).await?;
            note(format!("{MARK} saved {id} {value}"));
        }
        if !to_the_end {
            // This worker forgets the run, as one that dies.
            return Ok(true);
        }
        let change = if self.dice.one_in_hundred(20) {
            PublicationChange::Retry {
                route: route(),
                error: None,
            }
        } else {
            PublicationChange::Success(Payload::from(value.as_str()))
        };
        let finished = matches!(change, PublicationChange::Success(_));
        publication.change(&id, &self.id, change, false).await?;
        if finished {
            note(format!("{MARK} finished {id} {value}"));
        }
        Ok(true)
    }

    /// Give back the runs of workers that are gone.
    async fn recover(&mut self, round: &str) -> RustvelloResult<()> {
        let control = &self.on.control;
        for (running, status) in [
            (false, InvocationStatus::PendingRecovery),
            (true, InvocationStatus::RunningRecovery),
        ] {
            let silent = if running {
                control.get_stale_running_invocations(0).await?
            } else {
                control.get_stale_pending_invocations(0).await?
            };
            for id in silent {
                let record = control.get_invocation_status(&id).await?;
                let alive = record
                    .runner_id
                    .is_some_and(|owner| !round.is_empty() && owner.as_str().starts_with(round));
                if alive {
                    continue;
                }
                let change = PublicationChange::Recover {
                    status,
                    stale_after_seconds: 0,
                    route: route(),
                };
                // Another worker may have done it, or the run went on.
                let _ = self
                    .on
                    .publication
                    .change(&id, &self.id, change, false)
                    .await;
            }
        }
        Ok(())
    }
}
