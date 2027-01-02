//! What one step costs, and who has to wait for whom.

use super::*;
use crate::calls::broker::SLICE;
use crate::rows::work::Wait;

/// A step that ends a run does not get longer with the runs that waited for it.
#[tokio::test]
async fn a_run_that_very_many_wait_for_ends_in_a_bounded_step() {
    let shop = shop();
    shop.store.audits.store(false, Ordering::Relaxed);
    let id = shop.submit(submission(0, "pay")).await;
    shop.start(&id, &worker(0)).await;
    for n in 1..=2_500 {
        shop.control.set_waiting_for(&run_id(n), &id).await.unwrap();
    }
    let success = PublicationChange::Success("1".into());
    shop.change(&id, &worker(0), success).await.unwrap();
    let left = shop.store.look(App::len::<Wait>);
    assert!((1..=1_500).contains(&left), "{left}");
    assert_eq!(shop.control.release_waiters(&id).await.unwrap().len(), left);
    shop.store.look(|app| assert_eq!(app.len::<Wait>(), 0));
    check(&shop.store.engine().state);
}

/// Another app does not wait until thousands of runs of the first one are ready,
/// and a run that a dead worker had does not wait for those with a delay.
#[tokio::test]
async fn very_many_runs_that_are_due_at_once_hold_up_nobody_else() {
    let shop = shop();
    shop.store.audits.store(false, Ordering::Relaxed);
    let other = CellerBroker::new(Link::here(Arc::<Clocked>::clone(&shop.store), "other"));
    let (second, minute) = (Duration::from_secs(1), Duration::from_secs(60));
    let left = shop.submit(submission(9_999, "pay")).await;
    assert_eq!(shop.deliver().await.unwrap().invocation_id, left);
    for n in 0..3_000 {
        let id = run_id(n);
        let queued = shop
            .broker
            .route_invocation_after(&id, None, "main", 0.0, second);
        queued.await.unwrap();
    }
    let id = run_id(1);
    let queued = other.route_invocation_after(&id, None, "main", 0.0, minute);
    queued.await.unwrap();
    shop.store.pass(61);
    // One frame, one slice.
    assert_eq!(other.count_invocations(None).await.unwrap(), 1);
    let waited = [left.clone()];
    let queues = ["main".to_owned()];
    let broker = &shop.broker;
    let next = broker
        .deliver_waited(&waited, TaskLanguage::Rust, &queues)
        .await;
    assert_eq!(next.unwrap().unwrap().invocation_id, left);
    for _ in 0..3 {
        shop.broker.count_invocations(None).await.unwrap();
    }
    assert_eq!(shop.broker.count_invocations(None).await.unwrap(), 3_000);
}

/// Fails if each pass begins again with the oldest workers: when stored runs name a slice
/// of them, those behind would stay for ever. Or if one pass looks at all of them.
#[tokio::test]
async fn old_workers_that_runs_name_do_not_hide_those_behind_them() {
    let shop = shop();
    shop.store.audits.store(false, Ordering::Relaxed);
    for n in 0..SLICE {
        let mut submission = submission(n, "pay");
        submission.runner_id = worker(n);
        shop.submit(submission).await;
    }
    let named: Vec<RunnerId> = (0..SLICE).map(worker).collect();
    let control = &shop.control;
    control.register_heartbeats(&named, true).await.unwrap();
    shop.store.pass(1);
    let last = worker(SLICE);
    control.register_heartbeat(&last, true).await.unwrap();
    shop.store.pass(7_200);
    let mut gone = Vec::new();
    for _ in 0..3 {
        shop.store.take_asked();
        let forgotten = control.forget_runners(Duration::from_secs(3_600), 100);
        gone.push(forgotten.await.unwrap());
        let asked = shop.store.take_asked();
        assert!(asked.len() <= 3, "{asked:?}");
    }
    assert_eq!(gone, [0, 1, 0]);
    let left = shop.store.look(App::len::<Worker>);
    assert_eq!(left, SLICE);
}

/// Every idle worker asks which runs somebody waits for: those that a limit makes
/// wait are neither offered nor stepped over.
#[tokio::test]
async fn runs_that_a_limit_holds_back_are_not_offered_first() {
    let shop = shop();
    let parent = shop.submit(submission(99, "pay")).await;
    for n in 0..4 {
        let mut submission = submission(n, "rated");
        submission.rate = Some(rate(0, "1/s"));
        shop.submit(submission).await;
    }
    for n in 4..8 {
        shop.submit(submission(n, "pay")).await;
    }
    let all: Vec<_> = (0..8).map(run_id).collect();
    let wait = shop.control.set_waiting_for_many(&parent, &all);
    wait.await.unwrap();
    let offered = async || shop.control.get_waited_for(10).await.unwrap();
    assert_eq!(offered().await, all[4..]);
    let limit = arguments(1);
    let (holder, pay) = (run_id(8), task("pay"));
    let control = &shop.control;
    let has_place = control
        .try_acquire_concurrency_slot(&holder, &pay, &one_place(), Some(&limit))
        .await;
    assert!(has_place.unwrap());
    for n in 4..6 {
        let parked = ParkedInvocation::new(run_id(n), pay.clone(), Some(&limit), 1, "main", 0.0);
        let park = PublicationChange::Park(parked);
        shop.change(&run_id(n), &worker(0), park).await.unwrap();
    }
    assert_eq!(offered().await, all[6..]);
    let steps = shop.store.look(|app| app.index().work.wanted.len());
    assert_eq!(steps, 2);
    // Without the limit they are offered at once, and a free place offers one.
    let key = rate(0, "1/s").key;
    shop.rates.repair_line(&key, None).await.unwrap();
    control
        .remove_from_concurrency_index(&holder)
        .await
        .unwrap();
    let woken = shop.publication.wake_parked(&pay, &worker(0)).await;
    assert_eq!(woken.unwrap(), [run_id(4)]);
    let is = offered().await;
    assert_eq!(
        is.iter().map(number).collect::<Vec<_>>(),
        [0, 1, 2, 3, 4, 6, 7]
    );
}
