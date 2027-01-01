//! The short way of a run: delivered with all that its worker needs, claimed and
//! begun in one step.

use rustvello_core::state_backend::StateBackendCore;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::body::Body;
use crate::call::{to_wire, Local};
use crate::calls::broker::{DeliverNext, GiveBack};
use crate::calls::entries;
use crate::calls::publication::{Change, Claim, ClaimAndBegin, Private};
use crate::calls::runs::CellerStateBackend;
use crate::id::Id;
use crate::net::handed::Hand;
use crate::rows::work::Wait;
use crate::rows::{Call, FlowData, Run};

fn trace(span: &str) -> TraceContextCarrier {
    TraceContextCarrier {
        traceparent: Some(format!("00-{}-{}-01", "a".repeat(32), span.repeat(16))),
        tracestate: None,
    }
}

fn claim_and_begin(run: &InvocationId, delivery: &Delivery, start: u32) -> ClaimAndBegin {
    ClaimAndBegin {
        run: run.clone(),
        runner: worker(0),
        delivery: delivery.entry.unwrap(),
        start,
        retries: 0,
        incoming: TraceContextCarrier::default(),
        fresh: trace("1"),
    }
}

fn is_refused<T>(result: &RustvelloResult<T>) -> bool {
    let error = result.as_ref().err();
    error.is_some_and(|error| matches!(error, RustvelloError::InvalidStatusTransition { .. }))
}

#[tokio::test]
async fn who_is_waited_for_goes_first_and_then_the_queues_in_the_order_of_the_worker() {
    let shop = shop();
    for n in 0..6 {
        let mut submission = submission(n, "pay");
        submission.route.queue = ["fast", "slow"][n % 2].to_owned();
        submission.route.priority = [0.0, 0.0, 9.0, 0.0, 0.0, 2.0][n];
        shop.submit(submission).await;
    }
    let waited = [3, 4, 5].map(run_id);
    let control = &shop.control;
    let noted = control.set_waiting_for_many(&run_id(9), &waited).await;
    noted.unwrap();
    let queues = ["slow", "fast"].map(str::to_owned);
    let next = async || {
        let next = shop.broker.next_delivery(TaskLanguage::Rust, &queues).await;
        next.unwrap()
    };
    for expected in [5, 3, 4, 1, 2, 0].map(run_id) {
        let delivery = next().await.unwrap();
        assert_eq!(delivery.invocation_id, expected);
        let run = delivery.run.unwrap();
        assert_eq!(run.invocation.invocation_id, expected);
        assert_eq!(run.invocation.call_id, run.call.call_id);
        assert_eq!((run.call.task_id, run.retries), (task("pay"), 0));
    }
    // To look for nothing changes nothing.
    let hash = || shop.store.engine().state.hash();
    let before = hash();
    assert_eq!(next().await, None);
    assert_eq!(hash(), before);
}

#[tokio::test]
async fn a_delivery_that_nobody_heard_of_is_ready_again_at_once() {
    let shop = shop();
    let id = shop.submit(submission(1, "pay")).await;
    let ask = DeliverNext {
        language: TaskLanguage::Rust,
        queues: vec!["main".to_owned()],
    };
    let (job, answer) = Local::new(Some(Arc::from("app")), ask);
    drop(answer);
    shop.store.take_asked();
    shop.store.submit(job);
    assert_eq!(shop.store.take_asked(), ["DeliverNext", "GiveBack"]);

    let first = shop.next().await.unwrap();
    assert_eq!(first.invocation_id, id);
    // One that is late takes nothing away from the next worker.
    shop.store.pass_store(61);
    let second = shop.next().await.unwrap();
    let back = |of: &Delivery| GiveBack {
        run: id.clone(),
        delivery: of.entry.unwrap(),
    };
    shop.link.call(back(&first)).await.unwrap();
    assert_eq!(shop.next().await, None);
    shop.link
        .call(claim_and_begin(&id, &second, 7))
        .await
        .unwrap();
    shop.link.call(back(&second)).await.unwrap();
    assert_eq!(shop.next().await, None);
}

/// The worker asks for it again and hears what is wrong; the queue goes on.
#[tokio::test]
async fn a_run_whose_arguments_cannot_be_read_does_not_stop_its_queue() {
    let shop = shop();
    for n in 0..2 {
        let mut submission = submission(n, "pay");
        submission.call = CallDTO::new(task("pay"), arguments(n));
        submission.invocation.call_id = submission.call.call_id.clone();
        shop.submit(submission).await;
    }
    shop.store.upkeep(|tx| {
        let run = tx.get::<Run>(&Id::from(&run_id(0))).unwrap();
        let call = tx.get::<Call>(&run.call).unwrap();
        let nowhere = There {
            position: 1,
            offset: 0,
            length: 50,
            sum: 0,
        };
        let arguments = Body::There(nowhere);
        tx.put(Call { arguments, ..call })
    });
    let bad = shop.next().await.unwrap();
    assert_eq!((bad.invocation_id, bad.run), (run_id(0), None));
    let good = shop.next().await.unwrap().run.unwrap();
    assert_eq!(good.call.serialized_arguments, arguments(1));
}

#[tokio::test]
async fn claim_and_begin_does_what_the_three_steps_do() {
    let (long, short) = (shop(), shop());
    let times = long.store.times();
    short.store.wall.store(times.wall, Ordering::Relaxed);
    short.store.store.store(times.store, Ordering::Relaxed);
    let submission = submission(1, "pay");
    let id = long.submit(submission.clone()).await;
    short.submit(submission).await;
    let mut answers = Vec::new();
    for (shop, is_short) in [(&long, false), (&short, true)] {
        let delivery = shop.next().await.unwrap();
        shop.store.pass(1);
        let call = claim_and_begin(&id, &delivery, 7);
        if is_short {
            answers.push(shop.link.call(call).await.unwrap());
            continue;
        }
        let (run, runner) = (id.clone(), worker(0));
        let claim = Claim {
            run: run.clone(),
            runner: runner.clone(),
            delivery: delivery.entry,
        };
        shop.link.call(claim).await.unwrap();
        let start = Start {
            run: run.clone(),
            runner: runner.clone(),
            history: true,
            start: 7,
        };
        let record = shop.link.call(start).await.unwrap();
        let begin = BeginExecution {
            run,
            runner,
            retries: 0,
            incoming: call.incoming,
            fresh: call.fresh,
        };
        answers.push((record, shop.link.call(begin).await.unwrap()));
    }
    assert_eq!(answers[0], answers[1]);
    let rows = |shop: &Shop| {
        shop.store.look(|app| {
            let stats: Vec<_> = app.all::<Stat>().collect();
            let history: Vec<_> = app.all::<Hist>().collect();
            let data: Vec<_> = app.all::<FlowData>().collect();
            (stats, history, data, app.len::<Entry>())
        })
    };
    let is = rows(&short);
    assert_eq!(is, rows(&long));
    assert_eq!((is.1.len(), is.3), (3, 0));
}

#[tokio::test]
async fn a_repeated_claim_and_begin_gets_the_same_yes_and_a_late_one_is_refused() {
    let shop = shop();
    let id = shop.submit(submission(1, "pay")).await;
    let delivery = shop.next().await.unwrap();
    let begin = |delivery: &Delivery, start| claim_and_begin(&id, delivery, start);
    let first = shop.link.call(begin(&delivery, 7)).await.unwrap();
    let hash = || shop.store.engine().state.hash();
    let before = hash();
    shop.store.pass(1);
    let again = shop.link.call(begin(&delivery, 7)).await.unwrap();
    assert_eq!(again, first);
    let other = shop.link.call(begin(&delivery, 8)).await;
    assert!(is_refused(&other), "{other:?}");
    assert_eq!(hash(), before);

    // A retry has a new entry: the first delivery does not count for it.
    let retry = PublicationChange::Retry {
        route: route(0.0),
        error: None,
    };
    shop.change(&id, &worker(0), retry).await.unwrap();
    let late = shop.link.call(begin(&delivery, 9)).await;
    assert!(is_refused(&late), "{late:?}");
    let delivery = shop.next().await.unwrap();
    assert_eq!(delivery.run.as_ref().unwrap().retries, 1);
    let call = ClaimAndBegin {
        fresh: trace("2"),
        ..begin(&delivery, 10)
    };
    let (record, identity) = shop.link.call(call.clone()).await.unwrap();
    assert_eq!(record.status, InvocationStatus::Running);
    assert_eq!(record.runner_id, Some(worker(0)));
    assert_eq!(identity.attempt, 1);

    // The yes came too late: the run is pending, and overdue.
    let (name, bytes) = not_started(&crate::call::to_wire(&call).unwrap()).unwrap();
    assert_eq!(name, "NotStarted");
    let back: NotStarted = crate::call::from_wire(&bytes).unwrap();
    assert!(shop.link.call(back).await.unwrap());
    let overdue = shop.control.get_stale_pending_invocations(86_400).await;
    assert_eq!(overdue.unwrap(), [id]);
}

#[tokio::test]
async fn a_run_is_given_up_only_while_it_is_lost() {
    let shop = shop();
    let id = shop.submit(submission(1, "pay")).await;
    let next = shop.submit(submission(2, "pay")).await;
    let (control, publication) = (&shop.control, &shop.publication);
    let (pay, key, config) = (task("pay"), arguments(1), one_place());
    let place = control.try_acquire_concurrency_slot(&id, &pay, &config, Some(&key));
    assert!(place.await.unwrap());
    let parked = ParkedInvocation::new(next.clone(), pay.clone(), Some(&key), 1, "main", 0.0);
    let park = PublicationChange::Park(parked);
    shop.change(&next, &worker(0), park).await.unwrap();
    control.set_waiting_for(&run_id(3), &id).await.unwrap();
    control.register_heartbeat(&worker(0), true).await.unwrap();
    shop.start(&id, &worker(0)).await;

    let error = TaskError {
        error_type: "Lost".to_owned(),
        message: "recovered too often".to_owned(),
        traceback: None,
    };
    let give_up = async |status| {
        let change = PublicationChange::GiveUp {
            status,
            stale_after_seconds: 60,
            error: error.clone(),
        };
        let done = publication.change(&id, &worker(1), change, false).await;
        done.unwrap().map(|record| record.status)
    };
    let hash = || shop.store.engine().state.hash();
    let before = hash();
    assert_eq!(give_up(InvocationStatus::RunningRecovery).await, None);
    shop.store.pass_store(61);
    // Somebody started it since it was found as pending for too long.
    assert_eq!(give_up(InvocationStatus::PendingRecovery).await, None);
    assert_eq!(hash(), before);

    let failed = Some(InvocationStatus::Failed);
    assert_eq!(give_up(InvocationStatus::RunningRecovery).await, failed);
    let state = CellerStateBackend::new(shop.link.clone());
    let kept = state.get_error(&id).await.unwrap().unwrap();
    assert_eq!(kept.message, error.message);
    shop.store.look(|app| {
        let history = app.all::<Hist>().filter(|entry| entry.run == Id::from(&id));
        let statuses: Vec<_> = history.map(|entry| entry.status.status()).collect();
        assert_eq!(
            statuses[statuses.len() - 2..],
            [InvocationStatus::RunningRecovery, InvocationStatus::Failed]
        );
        assert_eq!(app.len::<Wait>(), 0);
    });
    let woken = shop.next().await.unwrap();
    assert_eq!(woken.invocation_id, next, "its place is free");
    assert_eq!(give_up(InvocationStatus::RunningRecovery).await, None);
}

#[tokio::test]
async fn the_oldest_run_counts_from_when_a_worker_could_take_it() {
    let shop = shop();
    let oldest = async || {
        let oldest = shop.broker.oldest_waiting("main").await.unwrap();
        oldest.unwrap().as_secs()
    };
    assert_eq!(oldest().await, 0, "there is no such queue yet");
    let id = shop.submit(submission(1, "pay")).await;
    let (delayed, delay) = (run_id(2), Duration::from_secs(30));
    let broker = &shop.broker;
    let later = broker.route_invocation_after(&delayed, None, "main", 0.0, delay);
    later.await.unwrap();
    shop.store.pass(10);
    assert_eq!(oldest().await, 10);
    assert_eq!(shop.next().await.unwrap().invocation_id, id);
    assert_eq!(oldest().await, 0, "one is with a worker, one has a delay");
    shop.store.pass(25);
    assert_eq!(oldest().await, 5, "since its delay is over");
    // The worker of the first one never came back.
    shop.store.pass(40);
    assert_eq!(oldest().await, 75);
}

/// The connection of a worker gives back at its end what it was given and nobody took. A run
/// that its limit refused is not among it: of these there can be 100,000.
#[tokio::test]
async fn a_run_that_its_limit_refuses_leaves_the_hand_of_its_connection() {
    let shop = shop();
    let hand = Hand::new(&Arc::default(), 1, CancellationToken::new());
    let send = async |name: &str, call: Vec<u8>| {
        let entry = entries().find(|entry| entry.name == name).unwrap();
        let hand = Some(hand.clone());
        let (job, answer) = entry
            .start(Some("app".into()), None, None, hand, &call)
            .unwrap();
        shop.store.submit(job);
        assert!(answer.await.unwrap().is_ok(), "{name}");
    };
    let parked = ParkedInvocation::new(run_id(2), task("pay"), None, 1, "main", 0.0);
    let refusals = [
        Some(PublicationChange::Status(
            InvocationStatus::ConcurrencyControlledFinal,
        )),
        None,
        Some(PublicationChange::Park(parked)),
    ];
    for (n, refusal) in refusals.into_iter().enumerate() {
        let run = shop.submit(submission(n, "pay")).await;
        let next = DeliverNext {
            language: TaskLanguage::Rust,
            queues: vec!["main".to_owned()],
        };
        send("DeliverNext", to_wire(&next).unwrap()).await;
        let Some(change) = refusal else { continue };
        let change = Change {
            run,
            runner: worker(0),
            change: Private(change),
            auto_purge: false,
        };
        send("Change", to_wire(&change).unwrap()).await;
    }
    let left: Vec<_> = hand.ends().into_iter().map(|(_, back)| back.run).collect();
    assert_eq!(left, [run_id(1)]);
}
