//! One call to a backend, as data, and what it answered.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use chrono::{TimeDelta, Utc};
use rustvello_core::broker::Delivery;
use rustvello_core::error::RustvelloResult;
use rustvello_core::execution::get_execution_identity;
use rustvello_core::publication::{PublicationChange, SuspendPublication};
use rustvello_core::suspension::{signal_key, WaitKind, Waiting};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskLanguage};
use rustvello_proto::invocation::ExecutionAttemptIdentity;
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, TraceContextCarrier};
use rustvello_proto::join::JoinState;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus, InvocationStatusRecord};
use rustvello_test_suite::whole::WholeControl;
use serde_json::{json, Value};

use super::look;
use super::names::{self, As, HOUR, QUEUES};
use super::say::Say;
use crate::common::Backends;

/// Which queue entry a worker names when it claims.
#[derive(Debug, Clone, Copy)]
pub enum Entry {
    /// The one the last delivery of the run handed out.
    Handed,
    /// One that never was.
    Unknown,
    /// None: somebody waits for the run.
    None,
}

#[derive(Debug, Clone, Copy)]
pub enum Change {
    To(InvocationStatus),
    Retry {
        error: Option<usize>,
    },
    RetryLater {
        error: Option<usize>,
    },
    Sleep {
        later: bool,
    },
    AwaitSignal {
        signal: usize,
        later: bool,
    },
    Reroute,
    Park {
        limit: u32,
        at: usize,
    },
    Recover {
        running: bool,
        stale_after: u64,
    },
    GiveUp {
        running: bool,
        stale_after: u64,
        error: usize,
    },
    Success(usize),
    Failure(usize),
}

/// Runs, workers, joins and so on are numbers of [`names`].
#[derive(Debug, Clone)]
pub enum Step {
    Submit(Vec<(usize, As)>),
    /// The way in without a publication: three calls.
    Register {
        run: usize,
        by: Option<usize>,
    },
    Route {
        run: usize,
        task: bool,
        later: bool,
    },

    Deliver {
        queue: usize,
        python: bool,
    },
    /// Deliver and claim, as a worker does.
    Take {
        queue: usize,
        python: bool,
        worker: usize,
    },
    Retrieve {
        queue: Option<usize>,
        task: Option<usize>,
        most: usize,
    },
    DeliverWaited {
        runs: Vec<usize>,
        python: bool,
        queues: Vec<usize>,
    },
    /// What a worker asks for all its queues at once; then it claims the run, and may
    /// begin it in the same step.
    Next {
        queues: Vec<usize>,
        python: bool,
        worker: usize,
        begins: bool,
    },
    Claim {
        run: usize,
        worker: usize,
        entry: Entry,
    },
    /// The same past the publication.
    ClaimAlone {
        run: usize,
        worker: usize,
    },

    Begin {
        run: usize,
        worker: usize,
        retries: u32,
        traced: bool,
    },
    Change {
        run: usize,
        worker: usize,
        change: Change,
        purge: bool,
    },
    SetStatus {
        run: usize,
        status: InvocationStatus,
        worker: Option<usize>,
    },
    Signal {
        run: usize,
        signal: usize,
        value: usize,
    },
    CountRetry {
        run: usize,
    },

    Wake {
        task: usize,
        worker: usize,
    },
    Acquire {
        run: usize,
        limit: u32,
    },
    Index {
        run: usize,
    },
    GiveBack {
        run: usize,
    },
    ParkAlone {
        run: usize,
        limit: u32,
        at: usize,
    },
    WakeAlone {
        run: usize,
    },
    Unpark {
        run: usize,
    },

    Wait {
        run: usize,
        on: Vec<usize>,
    },
    StopWaiting {
        run: usize,
    },
    Release {
        run: usize,
    },

    Beat {
        workers: Vec<usize>,
        services: bool,
    },
    Leave {
        workers: Vec<usize>,
    },
    TakeTurn {
        worker: usize,
        service: usize,
    },
    Service {
        worker: usize,
        at: usize,
    },
    Context {
        worker: usize,
        parent: Option<usize>,
    },
    ForgetContext {
        worker: usize,
    },

    Result {
        run: usize,
        by: Option<usize>,
        value: usize,
    },
    Error {
        run: usize,
        by: Option<usize>,
        value: usize,
    },
    History {
        run: usize,
        at: usize,
        worker: usize,
    },
    Carry {
        run: usize,
        value: Option<usize>,
    },
    Flow {
        run: usize,
    },
    Data {
        run: usize,
        key: usize,
        value: usize,
    },
    DataIf {
        run: usize,
        guard: usize,
        held: usize,
        key: usize,
        value: usize,
    },
    AppInfo {
        app: usize,
        value: usize,
    },

    Join {
        join: usize,
    },
    MemberDone {
        join: usize,
        run: usize,
    },
    ClaimJoin {
        join: usize,
        stale_after: u64,
    },
    FinishJoin {
        join: usize,
        failed: Option<usize>,
    },
    CancelPart {
        join: usize,
        step: usize,
    },
    ForgetJoins {
        run: usize,
    },

    Condition {
        condition: usize,
    },
    Trigger {
        trigger: usize,
    },
    DropTriggers {
        task: usize,
    },
    Valid {
        valid: usize,
    },
    Consume {
        valid: Vec<usize>,
    },
    ForgetConsumed {
        all: bool,
    },
    ForgetEvents {
        before: usize,
    },
    Note {
        note: usize,
    },
    DropNote {
        note: usize,
    },
    Cron {
        condition: usize,
        at: usize,
        last: Option<usize>,
    },
    ClaimTriggerRun {
        run: usize,
    },
    ClaimTriggerRuns {
        runs: Vec<usize>,
        consumed: Vec<usize>,
    },
    TriggerRun {
        run: usize,
        done: bool,
    },
    Event {
        event: usize,
    },

    Put {
        payload: usize,
    },
    Hold {
        by: usize,
        payloads: Vec<usize>,
    },
    LetGo {
        by: usize,
    },
    Sweep {
        all: bool,
    },

    /// An hour or two pass for one key of a rate limit.
    Age {
        key: usize,
        hours: u32,
    },
    Repair {
        key: usize,
        policy: Option<usize>,
    },
    ForgetIdle {
        hours: u32,
    },

    Schedule {
        run: usize,
    },
    /// What the retention pass does with one finished run.
    Retire {
        run: usize,
    },
    /// The retention pass of a caller that keeps its own state.
    PurgeDue,
    PurgeQueue {
        task: Option<usize>,
    },
    PurgeAll,

    /// The store stops and starts again, after a power cut or not. Nothing that
    /// was answered may be gone.
    Restart {
        cut: bool,
    },
    /// Everything a monitor can ask.
    Look,
    /// Every queue to its end.
    Drain,
}

/// One backend in a comparison, and what its callers remember.
pub struct Side {
    pub on: Backends,
    say: Say,
    /// The entry each run was last handed out with.
    handed: HashMap<usize, i64>,
    /// Runs that were handed out, and not claimed since.
    out: HashSet<usize>,
    /// A run of a rate limit may have become due.
    called: Option<Instant>,
    /// Runs that were removed one by one. This store refuses their ids for some
    /// days, so that a late repeat does not run them again; SQLite forgets them.
    gone: HashSet<usize>,
    /// The store was started, and changed no run since.
    started: bool,
}

fn language(python: bool) -> TaskLanguage {
    if python {
        TaskLanguage::Python
    } else {
        TaskLanguage::Rust
    }
}

fn runs(all: &[usize]) -> Vec<InvocationId> {
    all.iter().map(|n| names::run(*n)).collect()
}

fn workers(all: &[usize]) -> Vec<RunnerId> {
    all.iter().map(|n| names::runner(*n)).collect()
}

fn queues(all: &[usize]) -> Vec<String> {
    all.iter().map(|n| QUEUES[*n].to_owned()).collect()
}

/// The ids of the spans are random.
fn attempt(identity: &ExecutionAttemptIdentity) -> Value {
    json!({
        "attempt": identity.attempt,
        "traced": !identity.execution_trace_context.is_empty(),
        "previous": !identity.previous_attempt_trace_context.is_empty(),
    })
}

fn recovery(running: bool) -> InvocationStatus {
    if running {
        InvocationStatus::RunningRecovery
    } else {
        InvocationStatus::PendingRecovery
    }
}

pub fn limit(limit: u32) -> TaskConfig {
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(limit);
    config
}

impl Side {
    pub fn new(on: Backends, say: Say) -> Self {
        Self {
            on,
            say,
            handed: HashMap::new(),
            out: HashSet::new(),
            called: None,
            gone: HashSet::new(),
            started: false,
        }
    }

    async fn status(&self, run: usize) -> Option<InvocationStatus> {
        let record = self
            .on
            .control
            .get_invocation_status(&names::run(run))
            .await;
        record.ok().map(|record| record.status)
    }

    async fn has_given_a_sign(&self, worker: usize) -> bool {
        let ever = look::EVER.as_secs();
        let workers = self.on.control.get_active_runner_ids(ever).await;
        workers.is_ok_and(|all| all.contains(&names::runner(worker)))
    }

    /// A backend may round a not-before time up to the next millisecond.
    async fn wait_for_called(&self) {
        const ROUNDING: Duration = Duration::from_millis(2);
        if let Some(rest) = self
            .called
            .and_then(|at| ROUNDING.checked_sub(at.elapsed()))
        {
            tokio::time::sleep(rest).await;
        }
    }

    fn hand(&mut self, delivery: &RustvelloResult<Option<Delivery>>) -> Option<usize> {
        let delivery = delivery.as_ref().ok()?.as_ref()?;
        let run = names::run_no(&delivery.invocation_id)?;
        self.out.insert(run);
        if let Some(entry) = delivery.entry {
            self.handed.insert(run, entry);
        }
        Some(run)
    }

    /// Whether a worker was handed a run of this rate limit and has not claimed it.
    async fn is_one_out(&self, key: usize) -> bool {
        for run in &self.out {
            let is_of_key = names::rate(*run).is_some_and(|rate| rate.key == names::rate_key(key));
            if is_of_key
                && self
                    .status(*run)
                    .await
                    .is_some_and(|is| is.is_available_for_run())
            {
                return true;
            }
        }
        false
    }

    async fn claim(&mut self, run: usize, worker: usize, entry: Entry) -> Value {
        let claimed = self.ask_to_claim(run, worker, entry).await;
        if self.status(run).await == Some(InvocationStatus::Pending) {
            self.out.remove(&run);
        }
        claimed
    }

    async fn ask_to_claim(&mut self, run: usize, worker: usize, entry: Entry) -> Value {
        let (id, worker) = (names::run(run), names::runner(worker));
        let entry = match entry {
            Entry::Handed => Some(self.handed.get(&run).copied().unwrap_or(i64::MAX)),
            Entry::Unknown => Some(i64::MAX),
            Entry::None => None,
        };
        let publication = &self.on.publication;
        if let Some(rate) = names::rate(run) {
            self.called = Some(Instant::now());
            let claim = publication.claim_rated(&id, &worker, entry, &rate).await;
            return self.say.answer(claim);
        }
        let claim = match entry {
            Some(entry) => publication.claim_delivered(&id, &worker, entry).await,
            None => publication.claim_not_started(&id, &worker).await,
        };
        self.say.answer(claim)
    }

    /// Whether somebody waits for a run that waits itself or that its rate limit has
    /// called. SQLite leaves such a run at its place in the queue, this store hands it out
    /// before others: neither does harm.
    async fn is_the_next_one_open(&self) -> bool {
        let control = &self.on.control;
        let first = control.get_waited_for(1000).await.unwrap_or_default();
        for run in 0..names::RUNS {
            let id = names::run(run);
            let status = self.status(run).await;
            if status.is_some_and(|is| is.is_available_for_run())
                && !first.contains(&id)
                && control.has_waiters(&id).await.unwrap_or(false)
            {
                return true;
            }
        }
        false
    }

    /// Claim and begin in one step, as a worker does for a task without limits.
    async fn begin(&mut self, run: usize, worker: usize) -> Value {
        let entry = self.handed.get(&run).copied().unwrap_or(i64::MAX);
        let trace = TraceContextCarrier::default();
        let publication = &self.on.publication;
        let begun = publication
            .claim_and_begin(&names::run(run), &names::runner(worker), entry, 0, &trace)
            .await;
        if begun.is_ok() {
            self.out.remove(&run);
        }
        self.say.answer(
            begun.map(|begun| begun.map(|(record, identity)| json!([record, attempt(&identity)]))),
        )
    }

    async fn change(&mut self, run: usize, change: Change) -> PublicationChange {
        let id = names::run(run);
        let route = names::route(run);
        let suspend = |kind, name: &str, attempt, later, signal_key| {
            let waiting = Waiting {
                kind,
                name: name.to_owned(),
                until: (kind == WaitKind::Sleep).then(|| names::day(7)),
                since: names::day(6),
                attempt,
            };
            PublicationChange::Suspend(SuspendPublication {
                route: names::route(run),
                delay: if later { HOUR } else { Duration::ZERO },
                waiting: waiting.encode().unwrap(),
                signal_key,
            })
        };
        let attempt = match change {
            Change::Sleep { .. } | Change::AwaitSignal { .. } => {
                let identity = get_execution_identity(self.on.state.as_ref(), &id).await;
                identity
                    .ok()
                    .flatten()
                    .map_or(0, |identity| identity.attempt)
            }
            _ => 0,
        };
        match change {
            Change::To(status) => PublicationChange::Status(status),
            Change::Retry { error } => PublicationChange::Retry {
                route,
                error: error.map(names::error),
            },
            Change::RetryLater { error } => PublicationChange::DelayedRetry {
                route,
                delay: HOUR,
                error: error.map(names::error),
            },
            Change::Sleep { later } => suspend(WaitKind::Sleep, "nap", attempt, later, None),
            Change::AwaitSignal { signal, later } => {
                let name = names::SIGNALS[signal];
                let key = Some(signal_key(name));
                suspend(WaitKind::Signal, name, attempt, later, key)
            }
            Change::Reroute => PublicationChange::Reroute(route),
            Change::Park { limit, at } => PublicationChange::Park(names::parked(run, limit, at)),
            Change::Recover {
                running,
                stale_after,
            } => PublicationChange::Recover {
                status: recovery(running),
                stale_after_seconds: stale_after,
                route,
            },
            Change::GiveUp {
                running,
                stale_after,
                error,
            } => PublicationChange::GiveUp {
                status: recovery(running),
                stale_after_seconds: stale_after,
                error: names::error(error),
            },
            Change::Success(value) => PublicationChange::Success(names::payload(value)),
            Change::Failure(value) => PublicationChange::Failure(names::error(value)),
        }
    }

    pub async fn apply(&mut self, step: &Step) -> Value {
        let say = self.say;
        let on = self.on.clone();
        match step {
            Step::Submit(works) => {
                self.called = Some(Instant::now());
                let block = works
                    .iter()
                    .filter(|(run, _)| !self.gone.contains(run))
                    .map(|(run, how)| names::submission(*run, *how))
                    .collect();
                say.answer(on.publication.submit_block(block).await)
            }
            Step::Register { run, by } => {
                if self.status(*run).await.is_some() {
                    return json!("known");
                }
                let submission = names::submission(*run, As::First);
                let id = names::run(*run);
                let by = by.map(names::runner);
                let record = on
                    .control
                    .register_invocation_with_id(&id, &submission.call, by.as_ref())
                    .await;
                let mut invocation: InvocationDTO = submission.invocation;
                invocation.created_at = names::day(1);
                // The time of the last change, which was the call before.
                invocation.updated_at = Utc::now();
                let stored = on.state.upsert_invocation(&invocation, &submission.call);
                json!([say.answer(record), say.answer(stored.await)])
            }
            Step::Route { run, task, later } => {
                let id = names::run(*run);
                let route = names::route(*run);
                // A run that was queued without its task and then joins a rate line is
                // never called again in SQLite, and cannot be ended there.
                let with_task = *task || names::rate(*run).is_some();
                let of = with_task.then(|| names::task(names::task_of(*run)));
                let (queue, priority) = (route.queue.as_str(), route.priority);
                say.answer(if *later {
                    on.broker
                        .route_invocation_after(&id, of.as_ref(), queue, priority, HOUR)
                        .await
                } else {
                    on.broker
                        .route_invocation_with_options(&id, of.as_ref(), queue, priority)
                        .await
                })
            }

            Step::Deliver { queue, python } => {
                self.wait_for_called().await;
                let queue = QUEUES[*queue];
                let delivery = on
                    .broker
                    .deliver_for_language_from_queue(language(*python), queue)
                    .await;
                self.hand(&delivery);
                say.answer(delivery)
            }
            Step::Take {
                queue,
                python,
                worker,
            } => {
                self.wait_for_called().await;
                let queue = QUEUES[*queue];
                let delivery = on
                    .broker
                    .deliver_for_language_from_queue(language(*python), queue)
                    .await;
                let run = self.hand(&delivery);
                let delivered = say.answer(delivery);
                match run {
                    Some(run) => json!([delivered, self.claim(run, *worker, Entry::Handed).await]),
                    None => delivered,
                }
            }
            Step::Retrieve { queue, task, most } => {
                self.wait_for_called().await;
                let task = task.map(names::task);
                let retrieved = match queue {
                    Some(queue) => on
                        .broker
                        .retrieve_invocation_from_queue(QUEUES[*queue], task.as_ref())
                        .await
                        .map(|run| run.into_iter().collect()),
                    None => on.broker.retrieve_invocations(*most, task.as_ref()).await,
                };
                let runs = retrieved.iter().flatten();
                self.out.extend(runs.filter_map(names::run_no));
                say.answer(retrieved)
            }
            Step::DeliverWaited {
                runs: waited,
                python,
                queues: served,
            } => {
                self.wait_for_called().await;
                let delivery = on
                    .broker
                    .deliver_waited(&runs(waited), language(*python), &queues(served))
                    .await;
                self.hand(&delivery);
                say.answer(delivery)
            }
            Step::Next { .. } if self.is_the_next_one_open().await => json!("open"),
            Step::Next {
                queues: served,
                python,
                worker,
                begins,
            } => {
                self.wait_for_called().await;
                let delivery = on
                    .broker
                    .next_delivery(language(*python), &queues(served))
                    .await;
                let run = self.hand(&delivery);
                let delivered = say.answer(delivery);
                match run {
                    Some(run) if *begins && !names::has_limits(run) => {
                        json!([delivered, self.begin(run, *worker).await])
                    }
                    Some(run) => json!([delivered, self.claim(run, *worker, Entry::Handed).await]),
                    None => delivered,
                }
            }
            Step::Claim { run, worker, entry } => self.claim(*run, *worker, *entry).await,
            Step::ClaimAlone { run, worker } => say.answer(
                on.control
                    .claim_not_started(&names::run(*run), &names::runner(*worker))
                    .await,
            ),

            Step::Begin {
                run,
                worker,
                retries,
                traced,
            } => {
                let (id, worker) = (names::run(*run), names::runner(*worker));
                let trace = if *traced {
                    names::trace(*run)
                } else {
                    TraceContextCarrier::default()
                };
                let identity = on
                    .publication
                    .begin_execution(&id, &worker, *retries, &trace)
                    .await;
                say.answer(identity.map(|identity| attempt(&identity)))
            }
            Step::Change {
                run,
                worker,
                change,
                purge,
            } => {
                let change = self.change(*run, *change).await;
                self.called = Some(Instant::now());
                let (id, worker) = (names::run(*run), names::runner(*worker));
                let ask = || on.publication.change(&id, &worker, change.clone(), *purge);
                let mut answer = ask().await;
                // The time of this store stands still while it is off: at its first
                // moment nothing is older than its last one.
                let at_once = change.recovery().is_some_and(|(_, older)| older == 0);
                if std::mem::take(&mut self.started) && at_once && matches!(answer, Ok(None)) {
                    // Calls that come close together have one time.
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    answer = ask().await;
                }
                say.answer(answer)
            }
            Step::SetStatus {
                run,
                status,
                worker,
            } => {
                let worker = worker.map(names::runner);
                self.called = Some(Instant::now());
                say.answer(
                    on.control
                        .set_invocation_status(&names::run(*run), *status, worker.as_ref())
                        .await,
                )
            }
            // SQLite then takes the run back from the worker that was just handed it, and
            // hands it out a second time.
            Step::Signal { run, .. }
                if self.out.contains(run)
                    && self.status(*run).await == Some(InvocationStatus::Retry) =>
            {
                json!("the run is handed out")
            }
            Step::Signal { run, signal, value } => say.answer(
                on.publication
                    .send_signal(
                        &names::run(*run),
                        names::SIGNALS[*signal],
                        &names::payload(*value),
                    )
                    .await,
            ),
            // SQLite counts the retries of runs that it does not know, too.
            Step::CountRetry { run } if self.status(*run).await.is_none() => json!("unknown"),
            Step::CountRetry { run } => say.answer(
                on.control
                    .increment_invocation_retries(&names::run(*run))
                    .await,
            ),

            Step::Wake { task, worker } => say.set(
                on.publication
                    .wake_parked(&names::task(*task), &names::runner(*worker))
                    .await,
            ),
            // A worker takes a place only for a run that it has. SQLite refuses to
            // store a run that took one before.
            Step::Acquire { run, .. } | Step::Index { run }
                if self.status(*run).await.is_none() =>
            {
                json!("unknown")
            }
            Step::Acquire { run, limit: most } => {
                let task = names::task(names::task_of(*run));
                let by = names::limited_by(*run);
                say.answer(
                    on.control
                        .try_acquire_concurrency_slot(
                            &names::run(*run),
                            &task,
                            &limit(*most),
                            by.as_ref(),
                        )
                        .await,
                )
            }
            Step::Index { run } => {
                let task = names::task(names::task_of(*run));
                let by = names::limited_by(*run);
                say.answer(
                    on.control
                        .index_for_concurrency_control(&names::run(*run), &task, by.as_ref())
                        .await,
                )
            }
            Step::GiveBack { run } => say.answer(
                on.control
                    .remove_from_concurrency_index(&names::run(*run))
                    .await,
            ),
            Step::ParkAlone { run, limit, at } => say.answer(
                on.control
                    .park_invocation(&names::parked(*run, *limit, *at))
                    .await,
            ),
            Step::WakeAlone { run } => {
                let parked = names::parked(*run, 1, 0);
                say.answer(
                    on.control
                        .wake_next_parked(&parked.task_id, &parked.cc_key)
                        .await,
                )
            }
            Step::Unpark { run } => {
                say.answer(on.control.remove_parked_invocation(&names::run(*run)).await)
            }

            Step::Wait { run, on: waited } => say.answer(match waited.as_slice() {
                [one] => {
                    on.control
                        .set_waiting_for(&names::run(*run), &names::run(*one))
                        .await
                }
                many => {
                    on.control
                        .set_waiting_for_many(&names::run(*run), &runs(many))
                        .await
                }
            }),
            Step::StopWaiting { run } => {
                say.answer(on.control.clear_waiting(&names::run(*run)).await)
            }
            Step::Release { run } => say.set(on.control.release_waiters(&names::run(*run)).await),

            Step::Beat {
                workers: all,
                services,
            } => say.answer(
                on.control
                    .register_heartbeats(&workers(all), *services)
                    .await,
            ),
            Step::Leave { workers: all } => say.answer(on.control.leave(&workers(all)).await),
            // Held for longer than a case runs.
            Step::TakeTurn { worker, service } => say.answer(
                on.control
                    .take_turn(names::SERVICES[*service], &names::runner(*worker), HOUR)
                    .await,
            ),
            // SQLite takes the times of a worker that never gave a sign as its signs.
            Step::Service { worker, .. } if !self.has_given_a_sign(*worker).await => {
                json!("unknown")
            }
            Step::Service { worker, at } => say.answer(
                on.control
                    .record_atomic_service_execution(
                        &names::runner(*worker),
                        names::day(*at),
                        names::day(*at + 1),
                    )
                    .await,
            ),
            Step::Context { worker, parent } => {
                let context = names::context(*worker, *parent);
                say.answer(on.state.store_runner_context(&context).await)
            }
            Step::ForgetContext { worker } => {
                let worker = names::runner(*worker);
                say.answer(on.state.remove_runner_context(worker.as_str()).await)
            }

            // Both refuse it, SQLite with an error of the database.
            Step::Result {
                run, by: Some(_), ..
            }
            | Step::Error {
                run, by: Some(_), ..
            } if self.status(*run).await.is_none() => {
                json!("unknown")
            }
            Step::Result { run, by, value } => {
                let (id, value) = (names::run(*run), names::payload(*value));
                say.answer(match by {
                    Some(by) => {
                        on.state
                            .store_result_for_runner(&id, &value, &names::runner(*by))
                            .await
                    }
                    None => on.state.store_result(&id, &value).await,
                })
            }
            Step::Error { run, by, value } => {
                let (id, value) = (names::run(*run), names::error(*value));
                say.answer(match by {
                    Some(by) => {
                        on.state
                            .store_error_for_runner(&id, &value, &names::runner(*by))
                            .await
                    }
                    None => on.state.store_error(&id, &value).await,
                })
            }
            Step::History { run, at, worker } => {
                let mut record = InvocationStatusRecord::new(
                    InvocationStatus::Running,
                    Some(names::runner(*worker)),
                );
                record.timestamp = names::day(*at);
                let mut entry = InvocationHistory::new(names::run(*run), record, None)
                    .with_runner(names::runner(*worker));
                entry.message = at.is_multiple_of(2).then(|| format!("by hand {at}"));
                entry.history_timestamp = at.is_multiple_of(3).then(|| names::day(*at + 1));
                say.answer(on.state.add_history(&entry).await)
            }
            Step::Carry { run, value } => {
                let carry = value.map(names::payload);
                say.answer(
                    on.state
                        .set_retry_carry(&names::run(*run), carry.as_ref())
                        .await,
                )
            }
            Step::Flow { run } => {
                let flow = names::submission(*run, As::First).invocation.workflow;
                match flow {
                    Some(flow) => say.answer(on.state.store_workflow_run(&flow).await),
                    None => Value::Null,
                }
            }
            Step::Data { run, key, value } => say.answer(
                on.state
                    .set_workflow_data(
                        &names::run(*run),
                        names::DATA_KEYS[*key],
                        &names::payload(*value),
                    )
                    .await,
            ),
            Step::DataIf {
                run,
                guard,
                held,
                key,
                value,
            } => say.answer(
                on.state
                    .set_workflow_data_if(
                        &names::run(*run),
                        (names::DATA_KEYS[*guard], &names::payload(*held)),
                        names::DATA_KEYS[*key],
                        &names::payload(*value),
                    )
                    .await,
            ),
            Step::AppInfo { app, value } => say.answer(
                on.state
                    .store_app_info(&format!("app-{app}"), &names::text(*value))
                    .await,
            ),

            Step::Join { join } => say.answer(on.state.create_join(&names::join(*join)).await),
            Step::MemberDone { join, run } => say.answer(
                on.state
                    .record_join_member_final(&names::join_id(*join), &names::run(*run))
                    .await,
            ),
            Step::ClaimJoin { join, stale_after } => say.answer(
                on.state
                    .claim_join(&names::join_id(*join), *stale_after)
                    .await,
            ),
            Step::FinishJoin { join, failed } => {
                let state = if failed.is_some() {
                    JoinState::Failed
                } else {
                    JoinState::Completed
                };
                let failed = failed.map(names::run);
                say.answer(
                    on.state
                        .finish_join(&names::join_id(*join), state, failed.as_ref())
                        .await,
                )
            }
            Step::CancelPart { join, step } => {
                let steps = names::join(*join);
                let steps = steps.steps();
                let (step, _) = &steps[*step % steps.len()];
                say.answer(
                    on.state
                        .cancel_join_step(&names::join_id(*join), step)
                        .await,
                )
            }
            Step::ForgetJoins { run } => {
                say.answer(on.state.remove_finished_joins_of(&names::run(*run)).await)
            }

            Step::Condition { condition } => say.answer(
                on.triggers
                    .register_condition(&names::condition(*condition))
                    .await,
            ),
            Step::Trigger { trigger } => say.answer(
                on.triggers
                    .register_trigger(&names::trigger(*trigger))
                    .await,
            ),
            Step::DropTriggers { task } => say.answer(
                on.triggers
                    .remove_triggers_for_task(&names::task(*task))
                    .await,
            ),
            Step::Valid { valid } => say.answer(
                on.triggers
                    .record_valid_condition(&names::valid(*valid))
                    .await,
            ),
            Step::Consume { valid } => {
                say.answer(on.triggers.clear_valid_conditions(&valid_ids(valid)).await)
            }
            Step::ForgetConsumed { all } => {
                let before = Utc::now() + TimeDelta::hours(if *all { 1 } else { -1 });
                say.answer(on.triggers.forget_consumed_conditions(before).await)
            }
            Step::ForgetEvents { before } => {
                // All of them: which ones a smaller number takes is up to the store.
                let before = names::day(*before);
                say.answer(on.triggers.forget_events(before, 1000).await)
            }
            Step::Note { note } => say.answer(on.triggers.note_report(&names::note(*note)).await),
            Step::DropNote { note } => {
                let note = names::note(*note).note_id;
                say.answer(on.triggers.clear_report(&note).await)
            }
            Step::Cron {
                condition,
                at,
                last,
            } => say.answer(
                on.triggers
                    .store_cron_execution(
                        &names::condition(*condition).condition_id(),
                        names::day(*at),
                        last.map(names::day),
                    )
                    .await,
            ),
            Step::ClaimTriggerRun { run } => say.answer(
                on.triggers
                    .claim_trigger_run(&names::trigger_run_id(*run))
                    .await,
            ),
            Step::ClaimTriggerRuns { runs, consumed } => {
                let runs: Vec<_> = runs
                    .iter()
                    .map(|run| names::trigger_run(*run, false))
                    .collect();
                say.answer(
                    on.triggers
                        .claim_trigger_runs_with_records(&runs, &valid_ids(consumed))
                        .await,
                )
            }
            Step::TriggerRun { run, done } => say.answer(
                on.triggers
                    .store_trigger_run(&names::trigger_run(*run, *done))
                    .await,
            ),
            Step::Event { event } => {
                say.answer(on.triggers.store_event(&names::event(*event)).await)
            }

            Step::Put { payload } => {
                let (meta, bytes) = names::stored(*payload);
                say.answer(on.payloads.put(&meta, &bytes).await)
            }
            Step::Hold { by, payloads } => {
                let digests: Vec<String> = payloads
                    .iter()
                    .map(|payload| names::stored(*payload).0.digest)
                    .collect();
                say.answer(on.payloads.hold(names::run(*by).as_str(), &digests).await)
            }
            Step::LetGo { by } => say.answer(on.payloads.release(names::run(*by).as_str()).await),
            Step::Sweep { all } => {
                let before = Utc::now() + TimeDelta::hours(if *all { 1 } else { -1 });
                say.answer(on.payloads.sweep(before).await)
            }

            Step::Age { key, hours } => {
                self.called = Some(Instant::now());
                let key = names::rate_key(*key);
                say.answer(on.rates.age_for_testing(&key, HOUR * *hours).await)
            }
            Step::Repair { key, policy } => {
                self.called = Some(Instant::now());
                // SQLite then takes a run back from the worker that was just handed
                // it, and hands it out twice. The claim still lets one start it.
                if policy.is_some() && self.is_one_out(*key).await {
                    return json!("a run is handed out");
                }
                let key = names::rate_key(*key);
                // In SQLite a key that a repair makes never gets its label.
                match on.rates.get_rate_limit(&key).await {
                    Ok(None) => json!("no line"),
                    _ => {
                        let policy = policy.map(names::policy);
                        say.answer(on.rates.repair_line(&key, policy).await)
                    }
                }
            }
            Step::ForgetIdle { hours } => {
                say.answer(on.rates.forget_idle(HOUR * *hours, 100).await)
            }

            Step::Schedule { run } => {
                say.answer(on.control.schedule_auto_purge(&names::run(*run)).await)
            }
            Step::Retire { run } => match self.status(*run).await {
                Some(status) if status.is_terminal() => {
                    self.called = Some(Instant::now());
                    self.gone.insert(*run);
                    let id = names::run(*run);
                    json!([
                        say.answer(on.state.purge_invocation(&id).await),
                        say.answer(on.state.remove_finished_joins_of(&id).await),
                        say.answer(on.control.remove_invocation(&id).await),
                        say.answer(on.payloads.release(id.as_str()).await),
                    ])
                }
                _ => json!("kept"),
            },
            Step::PurgeDue => {
                self.called = Some(Instant::now());
                let due = on.control.due_for_purge(Utc::now(), 500).await;
                for run in due.iter().flatten() {
                    self.gone
                        .extend((0..=names::RUNS).find(|n| names::run(*n) == *run));
                    if let Err(error) = on.state.purge_invocation(run).await {
                        return super::say::said_error(&error);
                    }
                }
                json!([
                    say.answer(due),
                    say.answer(on.control.run_auto_purge(0).await)
                ])
            }
            Step::PurgeQueue { task } => {
                let task = task.map(names::task);
                say.answer(on.broker.purge(task.as_ref()).await)
            }
            Step::PurgeAll => {
                json!([
                    say.answer(on.broker.purge(None).await),
                    say.answer(on.control.purge().await),
                    say.answer(on.state.purge().await),
                    say.answer(on.triggers.purge().await),
                    say.answer(on.payloads.purge().await),
                ])
            }

            Step::Restart { .. } => {
                self.started = true;
                Value::Null
            }
            Step::Look => look::everything(&on, &say).await,
            Step::Drain => {
                self.wait_for_called().await;
                let mut all = serde_json::Map::new();
                for queue in QUEUES {
                    for language in TaskLanguage::ALL {
                        let mut handed = Vec::new();
                        // A run can be queued more than once.
                        for _ in 0..names::RUNS * 20 {
                            let next = on
                                .broker
                                .deliver_for_language_from_queue(language, queue)
                                .await;
                            let end = !matches!(next, Ok(Some(_)));
                            handed.push(say.answer(next));
                            if end {
                                break;
                            }
                        }
                        all.insert(format!("{queue} {language}"), handed.into());
                    }
                }
                all.into()
            }
        }
    }
}

fn valid_ids(all: &[usize]) -> Vec<String> {
    all.iter()
        .map(|n| names::valid(*n).valid_condition_id)
        .collect()
}
