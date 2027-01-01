//! Places, parked runs and rate limits in unusual orders.

use rustvello_core::orchestrator::PLACE_GRACE;
use rustvello_test_suite::whole::WholeControl;

use super::*;

const LIMITED: &str = "limited";

fn parked(id: &InvocationId, arguments: &SerializedArguments, limit: u32) -> ParkedInvocation {
    let (task, id) = (task(LIMITED), id.clone());
    ParkedInvocation::new(id, task, Some(arguments), limit, "main", 0.0)
}

impl Shop {
    async fn has_place(&self, id: &InvocationId, arguments: &SerializedArguments) -> bool {
        self.control
            .try_acquire_concurrency_slot(id, &task(LIMITED), &one_place(), Some(arguments))
            .await
            .unwrap()
    }

    async fn park(&self, id: &InvocationId, arguments: &SerializedArguments) {
        let park = PublicationChange::Park(parked(id, arguments, 1));
        self.change(id, &worker(0), park).await.unwrap();
    }

    /// What maintenance does about places.
    async fn sweep_places(&self) -> usize {
        let released = self.control.release_stale_places(PLACE_GRACE, 100).await;
        let publication = &self.publication;
        for task in released.unwrap() {
            publication.wake_parked(&task, &worker(0)).await.unwrap();
        }
        self.store.look(App::len::<Place>)
    }
}

/// Runs that are found by their arguments have a place since their submission. Two
/// of them refuse each other: one has to give up its place for the other.
#[tokio::test]
async fn runs_with_a_place_since_their_submission_do_not_wait_for_each_other_for_ever() {
    let shop = shop();
    let arguments = arguments(1);
    for n in 0..2 {
        let mut submission = submission(n, LIMITED);
        submission.cc_arguments = Some(arguments.clone());
        shop.submit(submission).await;
    }
    for _ in 0..2 {
        let id = shop.deliver().await.unwrap().invocation_id;
        assert!(!shop.has_place(&id, &arguments).await);
        shop.park(&id, &arguments).await;
    }
    assert!(shop.deliver().await.is_none());
    shop.store.pass(61);
    assert_eq!(shop.sweep_places().await, 1);
    let next = shop.deliver().await.unwrap().invocation_id;
    assert_eq!(next, run_id(0));
    assert!(shop.has_place(&next, &arguments).await);
}

/// Fails if a look for an existing run goes over the places that share only one of its
/// arguments, or gives up after many and says that there is none. One call goes over 50
/// places here.
#[tokio::test]
async fn an_existing_run_is_found_among_many_that_share_its_arguments() {
    let shop = shop();
    shop.store.audits.store(false, Ordering::Relaxed);
    let of = |customer: usize, day: usize| {
        let mut arguments = arguments(customer);
        arguments.insert("day", day.to_string());
        arguments
    };
    let submit = async |n: usize, arguments: SerializedArguments| {
        let mut submission = submission(n, LIMITED);
        submission.cc_arguments = Some(arguments);
        shop.submit(submission).await;
    };
    // The run that is there, and how many calls it took.
    let find = async |arguments: SerializedArguments| {
        shop.store.take_asked();
        let (task, registered) = (task(LIMITED), [InvocationStatus::Registered]);
        let found = shop
            .control
            .find_existing(&task, Some(&arguments), &registered)
            .await;
        (found.unwrap(), shop.store.take_asked().len())
    };
    for n in 0..60 {
        submit(n, of(1, 0)).await;
        submit(100 + n, of(0, 1)).await;
    }
    assert_eq!(find(of(1, 1)).await, (None, 1));
    submit(200, of(1, 1)).await;
    assert_eq!(find(of(1, 1)).await, (Some(run_id(200)), 1));
    // The oldest of many has the largest id.
    submit(999, of(2, 2)).await;
    shop.store.pass(1);
    for n in 300..360 {
        submit(n, of(2, 2)).await;
    }
    assert_eq!(find(of(2, 2)).await, (Some(run_id(999)), 2));
    // A place with other arguments, from before the limit was changed.
    submit(400, arguments(3)).await;
    assert_eq!(find(of(1, 1)).await, (Some(run_id(200)), 2));
    assert_eq!(find(of(2, 2)).await, (Some(run_id(999)), 2));
    check(&shop.store.engine().state);
}

#[tokio::test]
async fn a_status_that_ends_an_attempt_gives_up_its_place() {
    let shop = shop();
    let arguments = arguments(1);
    let id = shop.submit(submission(0, LIMITED)).await;
    assert!(shop.has_place(&id, &arguments).await);
    shop.start(&id, &worker(0)).await;
    shop.store.pass(61);
    assert_eq!(shop.sweep_places().await, 1);
    let retry = PublicationChange::Status(InvocationStatus::Retry);
    shop.change(&id, &worker(0), retry).await.unwrap();
    assert_eq!(shop.sweep_places().await, 0);
}

/// A finish wakes parked runs in its own step: one that cannot be woken must not
/// get in.
#[tokio::test]
async fn a_run_that_could_not_be_queued_again_is_not_parked() {
    let shop = shop();
    let arguments = arguments(1);
    for n in 0..3 {
        shop.submit(submission(n, LIMITED)).await;
        shop.deliver().await.unwrap();
    }
    assert!(shop.has_place(&run_id(0), &arguments).await);
    shop.start(&run_id(0), &worker(0)).await;
    for (priority, queue) in [(f64::NAN, "main"), (f64::INFINITY, "main"), (0.0, "")] {
        let mut parked = parked(&run_id(1), &arguments, 1);
        parked.priority = priority;
        parked.queue = queue.to_owned();
        let park = PublicationChange::Park(parked.clone());
        let refused = shop.change(&run_id(1), &worker(0), park).await;
        assert!(refused.is_err(), "{priority} {queue}");
        let refused = shop.control.park_invocation(&parked).await;
        assert!(refused.is_err(), "{priority} {queue}");
    }
    shop.park(&run_id(2), &arguments).await;
    let success = PublicationChange::Success("1".into());
    shop.change(&run_id(0), &worker(0), success).await.unwrap();
    assert_eq!(shop.deliver().await.unwrap().invocation_id, run_id(2));
}

/// A worker that was away longer than dead workers may be silent comes back and
/// starts a run before its next sign of life: the run is in good hands.
#[tokio::test]
async fn a_start_is_a_sign_of_life() {
    let shop = shop();
    let id = shop.submit(submission(0, "pay")).await;
    let control = &shop.control;
    control.register_heartbeat(&worker(0), true).await.unwrap();
    shop.store.pass(61);
    shop.start(&id, &worker(0)).await;
    let stale = control.get_stale_running_invocations(60).await.unwrap();
    assert!(stale.is_empty());
    let recover = || PublicationChange::Recover {
        status: InvocationStatus::RunningRecovery,
        stale_after_seconds: 60,
        route: route(0.0),
    };
    shop.change(&id, &worker(1), recover()).await.unwrap();
    assert_eq!(shop.status(&id).await, InvocationStatus::Running);
    shop.store.pass(61);
    let stale = control.get_stale_running_invocations(60).await.unwrap();
    assert_eq!(stale, std::slice::from_ref(&id));
    shop.change(&id, &worker(1), recover()).await.unwrap();
    assert_eq!(shop.status(&id).await, InvocationStatus::Rerouted);
}

/// The runs of a key start by its limit also when nobody uses the limit any more,
/// when it is changed, and when it is taken away.
#[tokio::test]
async fn a_limit_that_changes_while_runs_wait_loses_none_of_them() {
    let shop = shop();
    let key = rate(0, "1/s").key;
    for n in 0..12 {
        let mut submission = submission(n, "rated");
        submission.rate = Some(rate(0, "1/h"));
        shop.submit(submission).await;
    }
    let ready = async || shop.broker.count_invocations(None).await.unwrap();
    assert_eq!(ready().await, 1);
    let claim = async |limit: &str| {
        let delivery = shop.deliver().await?;
        let id = delivery.invocation_id;
        let (rate, worker) = (rate(0, limit), worker(0));
        let publication = &shop.publication;
        let claim = publication.claim_rated(&id, &worker, delivery.entry, &rate);
        let is_started = matches!(claim.await.unwrap(), Some(RatedClaim::Started { .. }));
        Some((number(&id), is_started))
    };
    assert_eq!(claim("1/h").await, Some((0, true)));
    shop.store.pass(10);
    assert_eq!(claim("1/h").await, None);
    // A shorter period counts from now on, not only after the hour.
    let policy = |limit| Some(rate(0, limit).policy);
    shop.rates.repair_line(&key, policy("1/s")).await.unwrap();
    let mut started = Vec::new();
    for _ in 0..3 {
        shop.store.pass(1);
        started.extend(claim("1/s").await);
    }
    assert_eq!(started, [(1, true), (2, true), (3, true)]);
    shop.rates.repair_line(&key, None).await.unwrap();
    assert_eq!(ready().await, 8);
    assert!(shop.rates.lines(None, 10).await.unwrap().is_empty());
    // A worker that still knows the limit puts them back in the line, in order.
    let mut waits = 0;
    while let Some((_, is_started)) = claim("1/h").await {
        waits += usize::from(!is_started);
    }
    assert!(waits >= 6, "{waits}");
    let view = shop.rates.get_rate_limit(&key).await.unwrap().unwrap();
    assert_eq!(view.waiting, 8);
}

/// A repair does not take a run back from the worker that was just handed it, and
/// forgets it no more than before: it comes again when the lease ends.
#[tokio::test]
async fn a_repaired_line_leaves_a_delivered_run_with_its_worker() {
    let shop = shop();
    let request = rate(0, "1/s");
    let mut submission = submission(0, "rated");
    submission.rate = Some(request.clone());
    let id = shop.submit(submission).await;
    let (waited, queues) = ([id.clone()], ["main".to_owned()]);
    let first = shop
        .broker
        .deliver_waited(&waited, TaskLanguage::Rust, &queues)
        .await;
    assert_eq!(first.unwrap().unwrap().invocation_id, id);
    let repaired = shop.rates.repair_line(&request.key, Some(request.policy));
    repaired.await.unwrap();
    assert!(shop.deliver().await.is_none(), "a worker has it");
    shop.store.pass(59);
    let repaired = shop.rates.repair_line(&request.key, Some(request.policy));
    repaired.await.unwrap();
    assert!(shop.deliver().await.is_none(), "a worker has it");
    shop.store.pass(2);
    let again = shop.deliver().await.unwrap();
    assert_eq!(again.invocation_id, id);
    let claim = shop
        .publication
        .claim_rated(&id, &worker(0), again.entry, &request)
        .await;
    assert!(matches!(claim.unwrap(), Some(RatedClaim::Started { .. })));
}
