//! A machine stops in the middle of any of its disk calls and starts again. What
//! was answered is there, and what was not answered is whole or did not happen.
//!
//! Each test does a few calls on a store whose disk is simulated: the machine
//! stops in the first disk call, then in the second one, and so on until the work
//! gets through. What was not synced is then lost, or half there.

use std::time::Duration;

use crate::common::layouts::{small, Machine};
use crate::common::Backends;
use crate::compare::names::{self, As, HOUR};
use rustvello_celler::StoreSettings;
use rustvello_core::broker::Delivery;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::PageSize;
use rustvello_core::publication::{PublicationChange, SuspendPublication};
use rustvello_core::rate::RatedClaim;
use rustvello_core::suspension::{signal_key, SignalOutcome, WaitKind, Waiting, WAITING_KEY};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskLanguage};
use rustvello_proto::invocation::TraceContextCarrier;
use rustvello_proto::join::JoinState;
use rustvello_proto::status::InvocationStatus;
use rustvello_test_suite::whole::{WholeState, WholeTriggers};

/// `work` notes in `D` what it was told; `check` gets it after the restart.
///
/// Once with a machine that loses all, and once with one that only loses its disk:
/// then the work gets through, and the next start finds it in the shared memory.
async fn at_every_step<D: Default>(
    work: impl AsyncFn(&Backends, &mut D) -> RustvelloResult<()>,
    check: impl AsyncFn(&Machine, D),
) {
    every_step(Machine::new, &work, &check).await;
    every_step(Machine::with_memory, &work, &check).await;
}

async fn every_step<D: Default>(
    machine: impl Fn(u64, StoreSettings) -> Machine,
    work: &impl AsyncFn(&Backends, &mut D) -> RustvelloResult<()>,
    check: &impl AsyncFn(&Machine, D),
) {
    const MOST: u64 = 2_000;
    for calls in 0..MOST {
        let machine = machine(calls, small());
        machine.start_at_last();
        machine.disk.stop_after(calls);
        let mut done = D::default();
        let ended = work(&machine.backends(), &mut done).await;
        let stopped = machine.disk.has_stopped();
        assert!(stopped || ended.is_ok(), "{ended:?}");
        machine.power_cut();
        // The next start can be cut short as well.
        machine.disk.stop_after(calls * 7 % 60);
        let _ = machine.start();
        machine.power_cut();
        machine.start_at_last();
        assert_eq!(machine.faults(), None, "stopped in call {calls}");
        check(&machine, done).await;
        assert_eq!(machine.faults(), None, "stopped in call {calls}");
        if !stopped {
            return;
        }
    }
    panic!("the work does not get through in {MOST} calls");
}

fn first() -> RunnerId {
    names::runner(0)
}

fn second() -> RunnerId {
    names::runner(1)
}

async fn deliver(on: &Backends, queue: &str) -> RustvelloResult<Option<Delivery>> {
    on.broker
        .deliver_for_language_from_queue(TaskLanguage::Rust, queue)
        .await
}

/// Right after a start the store first answers the calls that wait, then looks at
/// what is due: the first deliveries may find nothing.
async fn deliver_what_is_due(on: &Backends, queue: &str) -> Option<InvocationId> {
    for _ in 0..200 {
        if let Some(delivery) = deliver(on, queue).await.unwrap() {
            return Some(delivery.invocation_id);
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    None
}

async fn status(on: &Backends, id: &InvocationId) -> Option<InvocationStatus> {
    match on.control.get_invocation_status(id).await {
        Ok(record) => Some(record.status),
        Err(RustvelloError::InvocationNotFound { .. }) => None,
        Err(error) => panic!("{error}"),
    }
}

/// Take a run from the queue, start it, and begin an attempt.
async fn start(on: &Backends, id: &InvocationId, worker: &RunnerId) -> RustvelloResult<()> {
    let queue = names::route(0).queue;
    let delivery = deliver(on, &queue).await?.expect("the run is queued");
    assert_eq!(delivery.invocation_id, *id);
    let entry = delivery.entry.unwrap();
    on.publication.claim_delivered(id, worker, entry).await?;
    run(on, id, worker).await
}

async fn run(on: &Backends, id: &InvocationId, worker: &RunnerId) -> RustvelloResult<()> {
    change(on, id, worker, InvocationStatus::Running).await?;
    let trace = TraceContextCarrier::default();
    let begun = on.publication.begin_execution(id, worker, 0, &trace).await;
    begun.map(drop)
}

async fn change(
    on: &Backends,
    id: &InvocationId,
    worker: &RunnerId,
    status: InvocationStatus,
) -> RustvelloResult<()> {
    let change = PublicationChange::Status(status);
    let changed = on.publication.change(id, worker, change, false).await;
    changed.map(drop)
}

async fn succeed(
    on: &Backends,
    id: &InvocationId,
    worker: &RunnerId,
    value: usize,
) -> RustvelloResult<()> {
    let change = PublicationChange::Success(names::payload(value));
    let changed = on.publication.change(id, worker, change, false).await;
    changed.map(drop)
}

/// Give a run of a worker that is gone back to the queue.
async fn recover(machine: &Machine, id: &InvocationId, was: InvocationStatus) {
    let on = machine.backends();
    let recovery = if was == InvocationStatus::Running {
        InvocationStatus::RunningRecovery
    } else {
        InvocationStatus::PendingRecovery
    };
    for _ in 0..100 {
        machine.later(Duration::from_millis(10));
        let change = PublicationChange::Recover {
            status: recovery,
            stale_after_seconds: 0,
            route: names::route(0),
        };
        let recovered = on.publication.change(id, &second(), change, false).await;
        if recovered.unwrap().is_some() {
            return;
        }
    }
    panic!("{id} is not given back");
}

/// Another worker finds the run and brings it to its end, whatever happened to it.
async fn carry_on(machine: &Machine, id: &InvocationId, value: usize) {
    let on = machine.backends();
    let was = status(&on, id).await.expect("the run is known");
    if matches!(was, InvocationStatus::Pending | InvocationStatus::Running) {
        recover(machine, id, was).await;
    }
    // Who took it from the queue before may still hold the entry.
    const LEASE: usize = 70;
    let queue = names::route(0).queue;
    for _ in 0..LEASE {
        if let Some(delivery) = deliver(&on, &queue).await.unwrap() {
            assert_eq!(delivery.invocation_id, *id);
            let entry = delivery.entry.unwrap();
            let claim = on.publication.claim_delivered(id, &second(), entry).await;
            claim.unwrap().unwrap();
            run(&on, id, &second()).await.unwrap();
            succeed(&on, id, &second(), value).await.unwrap();
            return;
        }
        machine.later(Duration::from_secs(1));
    }
    panic!("{id} is lost: {was:?}, and never delivered again");
}

async fn successes(on: &Backends, id: &InvocationId) -> usize {
    let history = on.state.get_history(id).await.unwrap();
    history
        .iter()
        .filter(|entry| entry.status_record.status == InvocationStatus::Success)
        .count()
}

#[tokio::test]
async fn no_step_of_a_run_is_lost_or_half_done() {
    let id = names::run(0);
    let worker = first();
    at_every_step(
        async |on: &Backends, done: &mut usize| {
            let submission = names::submission(0, As::First);
            on.publication.submit(submission).await?;
            *done = 1;
            let queue = names::route(0).queue;
            let entry = deliver(on, &queue).await?.unwrap().entry.unwrap();
            let claim = on.publication.claim_delivered(&id, &worker, entry).await;
            claim?.unwrap();
            *done = 2;
            change(on, &id, &worker, InvocationStatus::Running).await?;
            *done = 3;
            succeed(on, &id, &worker, 3).await?;
            *done = 4;
            Ok(())
        },
        async |machine: &Machine, done: usize| {
            let on = machine.backends();
            let is = match status(&on, &id).await {
                None => 0,
                Some(InvocationStatus::Registered) => 1,
                Some(InvocationStatus::Pending) => 2,
                Some(InvocationStatus::Running) => 3,
                Some(InvocationStatus::Success) => 4,
                Some(other) => panic!("{other:?}"),
            };
            assert!(is == done || is == done + 1, "told {done}, found {is}");
            let history = on.state.get_history(&id).await.unwrap();
            assert_eq!(history.len(), is, "one entry per step");
            let result = on.state.get_result(&id).await;
            if is == 0 {
                assert!(on.state.get_invocation(&id).await.is_err());
                assert_eq!(on.broker.count_invocations(None).await.unwrap(), 0);
                return;
            }
            let expected = (is == 4).then(|| names::payload(3));
            assert_eq!(result.unwrap(), expected);
            on.state.get_invocation(&id).await.unwrap();
            // The same submission again finds the run.
            let again = names::submission(0, As::First);
            assert!(!on.publication.submit(again).await.unwrap());
            if is < 4 {
                carry_on(machine, &id, 5).await;
            }
            assert_eq!(successes(&on, &id).await, 1);
            assert!(deliver(&on, "default").await.unwrap().is_none());
        },
    )
    .await;
}

#[tokio::test]
async fn a_block_of_submits_is_there_whole_or_not_at_all() {
    let runs = [0, 1, 3, 4, 5];
    at_every_step(
        async |on: &Backends, done: &mut bool| {
            let block = runs.map(|run| names::submission(run, As::First)).to_vec();
            on.publication.submit_block(block).await?;
            *done = true;
            Ok(())
        },
        async |machine: &Machine, done: bool| {
            let on = machine.backends();
            let mut there = 0;
            for run in runs {
                there += usize::from(status(&on, &names::run(run)).await.is_some());
            }
            assert!(there == runs.len() || (there == 0 && !done), "{there} of 5");
            assert_eq!(on.broker.count_invocations(None).await.unwrap(), there);
        },
    )
    .await;
}

#[tokio::test]
async fn a_late_worker_changes_nothing_after_the_run_was_given_to_another() {
    #[derive(Default)]
    struct Done {
        started: bool,
        recovered: bool,
        finished: bool,
    }
    let id = names::run(0);
    at_every_step(
        async |on: &Backends, done: &mut Done| {
            let submission = names::submission(0, As::First);
            on.publication.submit(submission).await?;
            start(on, &id, &first()).await?;
            done.started = true;
            tokio::time::sleep(Duration::from_millis(2)).await;
            let recover = PublicationChange::Recover {
                status: InvocationStatus::RunningRecovery,
                stale_after_seconds: 0,
                route: names::route(0),
            };
            let recovered = on
                .publication
                .change(&id, &second(), recover, false)
                .await?;
            recovered.expect("the first worker was silent");
            done.recovered = true;
            start(on, &id, &second()).await?;
            succeed(on, &id, &second(), 5).await?;
            done.finished = true;
            Ok(())
        },
        async |machine: &Machine, done: Done| {
            let on = machine.backends();
            if !done.started {
                return;
            }
            // The first worker wakes up and wants to finish.
            let late = succeed(&on, &id, &first(), 3).await;
            if done.recovered {
                let error = late.unwrap_err();
                assert!(
                    matches!(
                        error,
                        RustvelloError::OwnershipViolation { .. }
                            | RustvelloError::InvalidStatusTransition { .. }
                    ),
                    "{error:?}"
                );
                if !done.finished && status(&on, &id).await != Some(InvocationStatus::Success) {
                    carry_on(machine, &id, 5).await;
                }
                let result = on.state.get_result(&id).await.unwrap();
                assert_eq!(result, Some(names::payload(5)));
            } else if late.is_err() {
                carry_on(machine, &id, 5).await;
            }
            assert_eq!(successes(&on, &id).await, 1);
        },
    )
    .await;
}

#[tokio::test]
async fn a_delayed_retry_is_queued_once_and_for_its_time() {
    let id = names::run(0);
    at_every_step(
        async |on: &Backends, done: &mut bool| {
            let submission = names::submission(0, As::First);
            on.publication.submit(submission).await?;
            start(on, &id, &first()).await?;
            let retry = PublicationChange::DelayedRetry {
                route: names::route(0),
                delay: HOUR,
                error: Some(names::error(1)),
            };
            on.publication.change(&id, &first(), retry, false).await?;
            *done = true;
            Ok(())
        },
        async |machine: &Machine, done: bool| {
            let on = machine.backends();
            let is = status(&on, &id).await;
            if is != Some(InvocationStatus::Retry) {
                assert!(!done, "{is:?}");
                let retries = on.control.get_invocation_retries(&id).await;
                assert_eq!(retries.unwrap_or(0), 0, "a retry counts with its status");
                return;
            }
            assert_eq!(on.control.get_invocation_retries(&id).await.unwrap(), 1);
            assert!(deliver(&on, "default").await.unwrap().is_none(), "not yet");
            // The hour passes while the store is down.
            machine.close().unwrap();
            machine.later(HOUR);
            machine.start_at_last();
            let on = machine.backends();
            assert_eq!(deliver_what_is_due(&on, "default").await, Some(id.clone()));
            assert!(deliver(&on, "default").await.unwrap().is_none(), "once");
        },
    )
    .await;
}

#[tokio::test]
async fn a_saved_step_of_a_workflow_is_there() {
    const STEPS: usize = 6;
    let id = names::run(0);
    let key = |step: usize| format!("step-{step}");
    at_every_step(
        async |on: &Backends, done: &mut usize| {
            for step in 0..STEPS {
                let value = names::payload(step);
                on.state.set_workflow_data(&id, &key(step), &value).await?;
                *done += 1;
            }
            Ok(())
        },
        async |machine: &Machine, done: usize| {
            let on = machine.backends();
            let mut there = 0;
            for step in 0..STEPS {
                let saved = on.state.get_workflow_data(&id, &key(step)).await.unwrap();
                if let Some(saved) = saved {
                    assert_eq!(saved, names::payload(step));
                    assert_eq!(there, step, "a step without the one before it");
                    there += 1;
                }
            }
            assert!(there == done || there == done + 1, "told {done}: {there}");
        },
    )
    .await;
}

#[tokio::test]
async fn a_sleep_of_a_workflow_ends_once_and_not_before_its_time() {
    let id = names::run(0);
    let sleep = || {
        let waiting = Waiting {
            kind: WaitKind::Sleep,
            name: "an hour".to_owned(),
            until: Some(names::day(1)),
            since: names::day(0),
            attempt: 0,
        };
        PublicationChange::Suspend(SuspendPublication {
            route: names::route(0),
            delay: HOUR,
            waiting: waiting.encode().unwrap(),
            signal_key: None,
        })
    };
    at_every_step(
        async |on: &Backends, done: &mut bool| {
            let submission = names::submission(0, As::First);
            on.publication.submit(submission).await?;
            start(on, &id, &first()).await?;
            on.publication.change(&id, &first(), sleep(), false).await?;
            *done = true;
            Ok(())
        },
        async |machine: &Machine, done: bool| {
            let on = machine.backends();
            let is = status(&on, &id).await;
            let waiting = on.state.get_workflow_data(&id, WAITING_KEY).await.unwrap();
            assert_eq!(waiting.is_some(), is == Some(InvocationStatus::Retry));
            if waiting.is_none() {
                assert!(!done, "the sleep is lost: {is:?}");
                return;
            }
            assert!(deliver(&on, "default").await.unwrap().is_none(), "not yet");
            // The hour passes while the store is down.
            machine.close().unwrap();
            machine.later(HOUR);
            machine.start_at_last();
            let on = machine.backends();
            assert_eq!(deliver_what_is_due(&on, "default").await, Some(id.clone()));
            assert!(deliver(&on, "default").await.unwrap().is_none(), "once");
        },
    )
    .await;
}

fn wait_for_paid(attempt: u32) -> PublicationChange {
    let waiting = Waiting {
        kind: WaitKind::Signal,
        name: "paid".to_owned(),
        until: None,
        since: names::day(0),
        attempt,
    };
    PublicationChange::Suspend(SuspendPublication {
        route: names::route(0),
        delay: HOUR,
        waiting: waiting.encode().unwrap(),
        signal_key: Some(signal_key("paid")),
    })
}

#[tokio::test]
async fn a_signal_is_stored_and_wakes_its_wait_or_neither() {
    #[derive(Default)]
    struct Done {
        waits: bool,
        sent: bool,
    }
    let id = names::run(0);
    let send = async |on: &Backends, value: usize| {
        let value = names::payload(value);
        on.publication.send_signal(&id, "paid", &value).await
    };
    at_every_step(
        async |on: &Backends, done: &mut Done| {
            let submission = names::submission(0, As::First);
            on.publication.submit(submission).await?;
            start(on, &id, &first()).await?;
            on.publication
                .change(&id, &first(), wait_for_paid(0), false)
                .await?;
            done.waits = true;
            assert_eq!(send(on, 3).await?, SignalOutcome::Accepted);
            done.sent = true;
            Ok(())
        },
        async |machine: &Machine, done: Done| {
            let on = machine.backends();
            if status(&on, &id).await != Some(InvocationStatus::Retry) {
                assert!(!done.waits);
                return;
            }
            let key = signal_key("paid");
            let stored = on.state.get_workflow_data(&id, &key).await.unwrap();
            assert!(stored.is_some() || !done.sent, "the signal is lost");
            let due = deliver(&on, "default").await.unwrap();
            assert_eq!(due.is_some(), stored.is_some(), "stored and awake");
            // Its sender was not told and sends it again.
            let again = send(&on, 3).await.unwrap();
            if stored.is_some() {
                assert_eq!(again, SignalOutcome::AlreadySent);
            } else {
                assert_eq!(again, SignalOutcome::Accepted);
                let due = deliver(&on, "default").await.unwrap();
                assert_eq!(due.unwrap().invocation_id, id);
            }
            assert!(deliver(&on, "default").await.unwrap().is_none(), "once");
        },
    )
    .await;
}

#[tokio::test]
async fn a_rate_limit_counts_every_start_and_loses_no_run() {
    let rate = |run: usize| {
        let mut rate = names::rate(run).unwrap();
        rate.policy = names::policy(1);
        rate
    };
    // Two runs of one key.
    let runs = [2, 5];
    let start = async |on: &Backends, run: usize, worker: &RunnerId| -> RustvelloResult<bool> {
        let id = names::run(run);
        let claim = on
            .publication
            .claim_rated(&id, worker, None, &rate(run))
            .await?;
        Ok(matches!(claim, Some(RatedClaim::Started { .. })))
    };
    at_every_step(
        async |on: &Backends, done: &mut (usize, bool)| {
            for run in runs {
                let mut submission = names::submission(run, As::First);
                submission.rate = Some(rate(run));
                on.publication.submit(submission).await?;
                done.0 += 1;
            }
            assert!(start(on, runs[0], &first()).await?);
            done.1 = true;
            assert!(!start(on, runs[1], &first()).await?);
            Ok(())
        },
        async |machine: &Machine, (submitted, started): (usize, bool)| {
            let on = machine.backends();
            let ids = runs.map(names::run);
            let is = [status(&on, &ids[0]).await, status(&on, &ids[1]).await];
            let known = is.iter().flatten().count();
            assert!(known == submitted || known == submitted + 1, "{is:?}");
            let pending = Some(InvocationStatus::Pending);
            assert!(!started || is[0] == pending, "{is:?}");
            // Whoever is not started is in the line; one start an hour.
            let waits = on.rates.rate_waits(&ids).await.unwrap();
            let runs_started = is.iter().filter(|status| **status == pending).count();
            assert_eq!(waits.len(), known - runs_started);
            let mut starts = runs_started;
            for (run, status) in runs.into_iter().zip(is) {
                if status == Some(InvocationStatus::Registered) {
                    starts += usize::from(start(&on, run, &second()).await.unwrap());
                }
            }
            assert_eq!(starts, known.min(1), "{is:?}");
        },
    )
    .await;
}

#[tokio::test]
async fn a_trigger_fires_once() {
    #[derive(Default)]
    struct Done {
        noted: bool,
        fired: bool,
        finished: bool,
    }
    let record = names::trigger_run(0, false);
    let valid = names::valid(1);
    let consumed = [valid.valid_condition_id.clone()];
    at_every_step(
        async |on: &Backends, done: &mut Done| {
            on.triggers.record_valid_condition(&valid).await?;
            done.noted = true;
            let fired = on
                .triggers
                .claim_trigger_runs_with_records(std::slice::from_ref(&record), &consumed)
                .await?;
            assert_eq!(fired, [true]);
            done.fired = true;
            let finished = names::trigger_run(0, true);
            on.triggers.store_trigger_run(&finished).await?;
            done.finished = true;
            Ok(())
        },
        async |machine: &Machine, done: Done| {
            let on = machine.backends();
            let store = &on.triggers;
            let stored = store.get_trigger_run(&record.trigger_run_id).await;
            let stored = stored.unwrap();
            let open = store.get_valid_conditions().await.unwrap();
            assert!(stored.is_some() || !done.fired, "the firing is lost");
            if stored.is_some() {
                assert!(open.is_empty(), "consumed with the firing");
            } else {
                assert!(!open.is_empty() || !done.noted, "the condition is lost");
            }
            // The process that comes next looks at the same condition.
            let again = store
                .claim_trigger_runs_with_records(std::slice::from_ref(&record), &consumed)
                .await
                .unwrap();
            assert_eq!(again, [stored.is_none()], "fired once");
            // And it sees what was fired and not yet submitted.
            let pending = store.pending_trigger_runs(None, PageSize::new(10)).await;
            let submitted = stored.is_some_and(|run| run.triggered_invocation_id.is_some());
            assert_eq!(pending.unwrap().items.is_empty(), submitted);
            assert!(submitted || !done.finished);
        },
    )
    .await;
}

#[tokio::test]
async fn a_join_starts_its_next_step_once() {
    let join = names::join(0);
    let members = [names::run(0), names::run(1)];
    at_every_step(
        async |on: &Backends, done: &mut (usize, bool)| {
            on.state.create_join(&join).await?;
            for member in &members {
                on.state
                    .record_join_member_final(&join.join_id, member)
                    .await?;
                done.0 += 1;
            }
            assert!(on.state.claim_join(&join.join_id, 3600).await?.is_some());
            done.1 = true;
            Ok(())
        },
        async |machine: &Machine, (finished, claimed): (usize, bool)| {
            let on = machine.backends();
            let Some(stored) = on.state.get_join(&join.join_id).await.unwrap() else {
                assert_eq!(finished, 0, "the join is lost");
                return;
            };
            let known = stored.finished.len();
            assert!(known == finished || known == finished + 1, "{known}");
            for member in &members {
                on.state
                    .record_join_member_final(&join.join_id, member)
                    .await
                    .unwrap();
            }
            let again = on.state.claim_join(&join.join_id, 3600).await.unwrap();
            assert!(!claimed || again.is_none(), "claimed twice");
            let stored = on.state.get_join(&join.join_id).await.unwrap().unwrap();
            assert_eq!(stored.state, JoinState::Claimed);
        },
    )
    .await;
}

#[tokio::test]
async fn a_payload_that_a_row_names_is_there() {
    // Larger than what a frame takes in itself.
    let (meta, bytes) = names::stored(5);
    let id = names::run(0);
    at_every_step(
        async |on: &Backends, done: &mut bool| {
            on.payloads.put(&meta, &bytes).await?;
            on.payloads
                .hold(id.as_str(), std::slice::from_ref(&meta.digest))
                .await?;
            *done = true;
            Ok(())
        },
        async |machine: &Machine, done: bool| {
            let on = machine.backends();
            let known = on.payloads.meta(&meta.digest).await.unwrap();
            assert!(known.is_some() || !done, "the payload is lost");
            if known.is_some() {
                let stored = on.payloads.get(&meta.digest).await.unwrap();
                assert!(stored.bytes[..] == bytes[..], "other bytes");
            }
        },
    )
    .await;
}
