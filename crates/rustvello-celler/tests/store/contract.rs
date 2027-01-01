//! What every backend promises beside the shared suite: the tests that SQLite has
//! for itself and that are not about SQL, run on both.

use std::time::Duration;

use crate::common::Backends;
use chrono::Utc;
use rustvello_core::broker::Delivery;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_core::page::{Count, PageSize, WorkflowRun};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, SubmissionPublication, SuspendPublication,
};
use rustvello_core::rate::{RateKey, RateRequest, RatedClaim};
use rustvello_core::suspension::{get_waiting, signal_key, SignalOutcome, WaitKind, Waiting};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier, WorkflowIdentity};
use rustvello_proto::payload::Payload;
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus, InvocationStatusRecord};
use rustvello_test_suite::whole::{WholeControl, WholeState};

const HOUR: Duration = Duration::from_secs(3600);

/// Every test below, on every layout.
macro_rules! contract {
    ($($name:ident),* $(,)?) => {
        contract!(@layout sqlite, crate::common::sqlite(), $($name),*);
        contract!(@layout memory, crate::common::layouts::memory().await.shop(), $($name),*);
        contract!(@layout folder, crate::common::layouts::folder().await.shop(), $($name),*);
        contract!(@layout network, crate::common::layouts::network().await.shop(), $($name),*);
    };
    (@layout $layout:ident, $open:expr, $($name:ident),*) => {
        mod $layout {
            $(
                #[tokio::test]
                async fn $name() {
                    let is_celler = stringify!($layout) != "sqlite";
                    super::$name(super::App::new($open, is_celler)).await;
                }
            )*
        }
    };
}

contract!(
    a_replay_with_other_content_or_of_a_removed_run_is_refused,
    a_purge_of_one_part_cannot_acknowledge_a_replay,
    an_empty_argument_list_is_one_key_of_a_limit,
    a_run_that_asks_twice_keeps_its_one_place_and_zero_places_admit_nobody,
    a_late_claim_does_not_start_the_retry_before_its_delay,
    a_late_queue_entry_does_not_revive_a_finished_run,
    only_the_worker_that_claimed_a_run_starts_it,
    a_suspended_workflow_is_queued_for_later_and_uses_no_retry,
    a_signal_sent_before_the_wait_makes_it_due_at_once,
    the_first_signal_wakes_the_wait_and_keeps_its_value,
    a_signal_wakes_only_the_wait_that_asks_for_it,
    a_signal_does_not_shorten_the_backoff_of_a_retry,
    a_signal_to_a_finished_or_unknown_workflow_stores_nothing,
    only_the_owner_of_the_run_suspends_it,
    a_suspended_workflow_gives_its_place_to_a_parked_run,
    a_changed_key_moves_the_run_to_its_new_line,
    a_second_queue_entry_is_dropped,
    a_run_queued_without_its_task_gets_its_turn_in_the_line,
    a_purge_empties_the_lines,
    a_repair_drops_ended_runs,
    a_running_run_is_stale_by_its_workers_heartbeat_or_by_its_own_time,
    a_fresh_pending_run_is_not_stale,
    workflow_run_pages_and_deep_links_share_order,
);

fn worker() -> RunnerId {
    RunnerId::from_string("worker")
}

fn route() -> PublicationRoute {
    PublicationRoute {
        queue: "critical".into(),
        priority: 8.0,
    }
}

fn submission() -> SubmissionPublication {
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

fn one_place(places: u32) -> TaskConfig {
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(places);
    config
}

/// One an hour, so nothing gets due during a test.
fn hourly(key: &str) -> RateRequest {
    RateRequest::new(
        RateKey::new(submission().call.task_id, key),
        "",
        RatePolicy::new("1/h".parse().unwrap(), Some(1)).unwrap(),
        route(),
    )
}

fn wait_for(kind: WaitKind, name: &str, attempt: u32) -> SuspendPublication {
    let waiting = Waiting {
        kind,
        name: name.to_owned(),
        until: None,
        since: Utc::now(),
        attempt,
    };
    SuspendPublication {
        route: route(),
        delay: HOUR,
        waiting: waiting.encode().unwrap(),
        signal_key: (kind == WaitKind::Signal).then(|| signal_key(name)),
    }
}

struct App {
    on: Backends,
    /// For the promises that SQLite does not keep.
    is_celler: bool,
}

impl App {
    fn new(on: Backends, is_celler: bool) -> Self {
        Self { on, is_celler }
    }

    async fn submit(&self, submission: SubmissionPublication) -> InvocationId {
        let id = submission.invocation.invocation_id.clone();
        assert!(self.on.publication.submit(submission).await.unwrap());
        id
    }

    async fn submit_rated(&self, rate: &RateRequest) -> InvocationId {
        self.submit(SubmissionPublication {
            rate: Some(rate.clone()),
            ..submission()
        })
        .await
    }

    /// A run in its first attempt, and the number of that attempt.
    async fn running(&self) -> (InvocationId, u32) {
        let id = self.submit(submission()).await;
        let attempt = self.start(&id).await;
        (id, attempt)
    }

    async fn start(&self, id: &InvocationId) -> u32 {
        for status in [InvocationStatus::Pending, InvocationStatus::Running] {
            self.change(id, PublicationChange::Status(status))
                .await
                .unwrap();
        }
        self.on
            .publication
            .begin_execution(id, &worker(), 0, &TraceContextCarrier::default())
            .await
            .unwrap()
            .attempt
    }

    async fn change(
        &self,
        id: &InvocationId,
        change: PublicationChange,
    ) -> RustvelloResult<Option<InvocationStatusRecord>> {
        self.on
            .publication
            .change(id, &worker(), change, false)
            .await
    }

    async fn suspend(&self, id: &InvocationId, suspend: SuspendPublication) {
        self.change(id, PublicationChange::Suspend(suspend))
            .await
            .unwrap();
    }

    async fn signal(&self, id: &InvocationId, value: &str) -> SignalOutcome {
        self.on
            .publication
            .send_signal(id, "approval", &value.into())
            .await
            .unwrap()
    }

    async fn deliver(&self) -> Option<Delivery> {
        self.on
            .broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, "critical")
            .await
            .unwrap()
    }

    /// What a worker that polls now gets.
    async fn next(&self) -> Option<InvocationId> {
        self.deliver().await.map(|delivery| delivery.invocation_id)
    }

    async fn status(&self, id: &InvocationId) -> InvocationStatus {
        let record = self.on.control.get_invocation_status(id).await.unwrap();
        record.status
    }

    async fn retries(&self, id: &InvocationId) -> u32 {
        self.on.control.get_invocation_retries(id).await.unwrap()
    }

    /// Whether the run started.
    async fn claim_rated(&self, id: &InvocationId, entry: Option<i64>, rate: &RateRequest) -> bool {
        let claim = self
            .on
            .publication
            .claim_rated(id, &worker(), entry, rate)
            .await
            .unwrap();
        matches!(claim, Some(RatedClaim::Started { .. }))
    }

    /// How many runs are in the line of a key.
    async fn line(&self, rate: &RateRequest) -> u64 {
        let view = self.on.rates.get_rate_limit(&rate.key).await.unwrap();
        view.map_or(0, |view| view.waiting)
    }

    /// Those of `ids` that were called and only wait for their moment.
    async fn called(&self, ids: &[InvocationId]) -> Vec<InvocationId> {
        let waits = self.on.rates.rate_waits(ids).await.unwrap();
        let called = waits.into_iter().filter(|wait| wait.due.is_some());
        called.map(|wait| wait.invocation_id).collect()
    }

    /// What a suspension or a signal may write.
    async fn rows(&self, id: &InvocationId) -> Vec<String> {
        let (state, control) = (&self.on.state, &self.on.control);
        vec![
            format!("{:?}", control.get_invocation_status(id).await),
            format!("{:?}", control.get_invocation_retries(id).await),
            format!("{:?}", state.get_history(id).await),
            format!(
                "{:?}",
                state.get_workflow_data(id, &signal_key("approval")).await
            ),
            format!(
                "{:?}",
                state
                    .get_workflow_data(id, rustvello_core::suspension::WAITING_KEY)
                    .await
            ),
            format!("{:?}", self.on.broker.count_invocations(None).await),
        ]
    }
}

async fn a_replay_with_other_content_or_of_a_removed_run_is_refused(app: App) {
    let publication = &app.on.publication;
    let first = submission();
    let id = app.submit(first.clone()).await;
    assert!(
        !publication.submit(first.clone()).await.unwrap(),
        "the same again is the same run"
    );
    let mut changed = first.clone();
    changed.route.queue = "different".into();
    assert!(publication.submit(changed).await.is_err());
    let mut changed = first.clone();
    changed.invocation.workflow.as_mut().unwrap().parent_id = None;
    assert!(publication.submit(changed).await.is_err());

    app.on.control.remove_invocation(&id).await.unwrap();
    // The history is still there: a replay must not inherit it.
    let refused = publication.submit(first.clone()).await.unwrap_err();
    assert!(refused.to_string().contains("use a fresh ID"), "{refused}");
    app.on.state.purge_invocation(&id).await.unwrap();
    // Nothing of the run is left. A late repeat must not run the task again.
    // SQLite forgets the id here and takes it.
    if app.is_celler {
        let refused = publication.submit(first).await.unwrap_err();
        assert!(refused.to_string().contains("use a fresh ID"), "{refused}");
    } else {
        assert!(publication.submit(first).await.unwrap());
    }
    assert!(
        publication.submit(submission()).await.unwrap(),
        "a fresh id"
    );
}

async fn a_purge_of_one_part_cannot_acknowledge_a_replay(app: App) {
    let first = submission();
    app.submit(first.clone()).await;
    app.on.control.purge().await.unwrap();
    let refused = app
        .on
        .publication
        .submit(first.clone())
        .await
        .unwrap_err()
        .to_string();
    assert!(refused.contains("use a fresh ID"), "{refused}");

    let second = submission();
    app.submit(second.clone()).await;
    app.on.state.purge().await.unwrap();
    let refused = app.on.publication.submit(second).await.unwrap_err();
    assert!(refused.to_string().contains("use a fresh ID"), "{refused}");
    app.submit(submission()).await;
}

async fn an_empty_argument_list_is_one_key_of_a_limit(app: App) {
    let arguments = SerializedArguments::new();
    let mut first = submission();
    first.cc_arguments = Some(arguments.clone());
    let task = first.call.task_id.clone();
    let id = app.submit(first).await;
    let found = app
        .on
        .control
        .get_existing_invocations(&task, Some(&arguments), &[InvocationStatus::Registered])
        .await
        .unwrap();
    assert_eq!(found, [id]);
}

async fn a_run_that_asks_twice_keeps_its_one_place_and_zero_places_admit_nobody(app: App) {
    let control = &app.on.control;
    let task = submission().call.task_id;
    let (id, other) = (InvocationId::new(), InvocationId::new());
    let ask = |id: InvocationId, places| {
        let (task, config) = (task.clone(), one_place(places));
        async move {
            control
                .try_acquire_concurrency_slot(&id, &task, &config, None)
                .await
                .unwrap()
        }
    };
    assert!(ask(id.clone(), 1).await);
    assert!(ask(id.clone(), 1).await);
    assert!(!ask(other, 1).await);
    assert!(!ask(id, 0).await);
}

/// A worker got the task from the queue and is slow to take it. Meanwhile another
/// one ran it past the queue and it failed: the slow one must not start the retry.
async fn a_late_claim_does_not_start_the_retry_before_its_delay(app: App) {
    let publication = &app.on.publication;
    let id = app.submit(submission()).await;
    let slow = RunnerId::new();
    let late = app.deliver().await.unwrap();
    assert_eq!(late.invocation_id, id);
    publication.claim_not_started(&id, &worker()).await.unwrap();
    let delay = Duration::from_millis(300);
    for change in [
        PublicationChange::Status(InvocationStatus::Running),
        PublicationChange::DelayedRetry {
            route: route(),
            delay,
            error: None,
        },
    ] {
        app.change(&id, change).await.unwrap();
    }

    let refused = publication
        .claim_delivered(&id, &slow, late.entry.unwrap())
        .await;
    assert!(
        matches!(refused, Err(RustvelloError::InvalidStatusTransition { .. })),
        "{refused:?}"
    );
    assert_eq!(app.status(&id).await, InvocationStatus::Retry);
    assert!(app.deliver().await.is_none(), "the retry is not due");

    tokio::time::sleep(delay + Duration::from_millis(50)).await;
    let due = app.deliver().await.unwrap();
    let record = publication
        .claim_delivered(&id, &slow, due.entry.unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.status, InvocationStatus::Pending);
}

async fn a_late_queue_entry_does_not_revive_a_finished_run(app: App) {
    let first = submission();
    let task = first.call.task_id.clone();
    let id = app.submit(first).await;
    app.start(&id).await;
    app.change(&id, PublicationChange::Success("1".into()))
        .await
        .unwrap();
    let broker = &app.on.broker;
    broker
        .route_invocation_with_options(&id, Some(&task), "critical", 1.0)
        .await
        .unwrap();
    assert_eq!(app.next().await, None);
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
}

async fn only_the_worker_that_claimed_a_run_starts_it(app: App) {
    let id = app.submit(submission()).await;
    app.deliver().await.unwrap();
    app.change(&id, PublicationChange::Status(InvocationStatus::Pending))
        .await
        .unwrap();
    let old = RunnerId::new();
    let start = || PublicationChange::Status(InvocationStatus::Running);
    let refused = app.on.publication.change(&id, &old, start(), false).await;
    assert!(matches!(
        refused,
        Err(RustvelloError::OwnershipViolation { .. })
    ));
    let record = app.on.control.get_invocation_status(&id).await.unwrap();
    assert_eq!(record.status, InvocationStatus::Pending);
    assert_eq!(record.runner_id, Some(worker()));
    app.change(&id, start()).await.unwrap();
}

async fn a_suspended_workflow_is_queued_for_later_and_uses_no_retry(app: App) {
    let (id, attempt) = app.running().await;
    assert!(app.on.publication.suspends_in_transaction());
    app.suspend(&id, wait_for(WaitKind::Sleep, "trial", attempt))
        .await;

    assert_eq!(app.status(&id).await, InvocationStatus::Retry);
    assert_eq!(app.retries(&id).await, 0);
    let history = app.on.state.get_history(&id).await.unwrap();
    assert_eq!(history.len(), 4);
    let last = &history.last().unwrap().status_record;
    assert_eq!(last.status, InvocationStatus::Retry);
    let waiting = get_waiting(app.on.state.as_ref(), &id, InvocationStatus::Retry)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((waiting.name.as_str(), waiting.attempt), ("trial", attempt));
    assert_eq!(app.next().await, None);
}

async fn a_signal_sent_before_the_wait_makes_it_due_at_once(app: App) {
    let (id, attempt) = app.running().await;
    assert_eq!(app.signal(&id, "1").await, SignalOutcome::Accepted);
    assert_eq!(app.status(&id).await, InvocationStatus::Running);
    assert_eq!(app.next().await, None);
    app.suspend(&id, wait_for(WaitKind::Signal, "approval", attempt))
        .await;
    assert_eq!(app.next().await, Some(id));
}

async fn the_first_signal_wakes_the_wait_and_keeps_its_value(app: App) {
    let (id, attempt) = app.running().await;
    app.suspend(&id, wait_for(WaitKind::Signal, "approval", attempt))
        .await;
    assert_eq!(app.next().await, None);
    assert_eq!(app.signal(&id, "1").await, SignalOutcome::Accepted);
    assert_eq!(app.signal(&id, "2").await, SignalOutcome::AlreadySent);
    let stored = app
        .on
        .state
        .get_workflow_data(&id, &signal_key("approval"))
        .await
        .unwrap();
    assert_eq!(stored, Some(Payload::from("1")));
    assert_eq!(app.next().await, Some(id.clone()));
    assert_eq!(app.next().await, None, "queued once");
    assert_eq!(app.status(&id).await, InvocationStatus::Retry);
}

async fn a_signal_wakes_only_the_wait_that_asks_for_it(app: App) {
    for (kind, name) in [
        (WaitKind::Signal, "payment"),
        // A sleep may have the name of a signal.
        (WaitKind::Sleep, "approval"),
    ] {
        let (id, attempt) = app.running().await;
        app.suspend(&id, wait_for(kind, name, attempt)).await;
        assert_eq!(app.signal(&id, "1").await, SignalOutcome::Accepted);
        assert_eq!(app.next().await, None, "{kind:?} {name}");
    }
}

async fn a_signal_does_not_shorten_the_backoff_of_a_retry(app: App) {
    let (id, attempt) = app.running().await;
    let mut wait = wait_for(WaitKind::Signal, "approval", attempt);
    wait.delay = Duration::ZERO;
    app.suspend(&id, wait).await;
    // The wait of the first attempt stays stored while the second one fails.
    let second = app.start(&id).await;
    assert!(second > attempt);
    let retry = PublicationChange::DelayedRetry {
        route: route(),
        delay: HOUR,
        error: None,
    };
    app.change(&id, retry).await.unwrap();
    assert_eq!(app.signal(&id, "1").await, SignalOutcome::Accepted);
    assert_eq!(app.next().await, None);
    assert_eq!(app.retries(&id).await, 1);
}

async fn a_signal_to_a_finished_or_unknown_workflow_stores_nothing(app: App) {
    let (id, _) = app.running().await;
    app.change(&id, PublicationChange::Success("1".into()))
        .await
        .unwrap();
    let before = app.rows(&id).await;
    assert_eq!(app.signal(&id, "1").await, SignalOutcome::Finished);
    assert_eq!(app.rows(&id).await, before);

    let unknown = InvocationId::new();
    let before = app.rows(&unknown).await;
    let refused = app
        .on
        .publication
        .send_signal(&unknown, "approval", &"1".into())
        .await;
    assert!(matches!(
        refused,
        Err(RustvelloError::InvocationNotFound { invocation_id }) if invocation_id == unknown
    ));
    assert_eq!(app.rows(&unknown).await, before);
}

async fn only_the_owner_of_the_run_suspends_it(app: App) {
    let (id, attempt) = app.running().await;
    let suspend = || PublicationChange::Suspend(wait_for(WaitKind::Signal, "approval", attempt));
    let before = app.rows(&id).await;
    let other = RunnerId::from_string("replaced");
    let refused = app
        .on
        .publication
        .change(&id, &other, suspend(), false)
        .await;
    assert!(matches!(
        refused,
        Err(RustvelloError::OwnershipViolation { .. })
    ));
    assert_eq!(app.rows(&id).await, before);

    let recover = PublicationChange::Recover {
        status: InvocationStatus::RunningRecovery,
        stale_after_seconds: 0,
        route: route(),
    };
    app.change(&id, recover).await.unwrap().unwrap();
    let before = app.rows(&id).await;
    let refused = app.change(&id, suspend()).await;
    assert!(refused.is_err(), "recovered meanwhile");
    assert_eq!(app.rows(&id).await, before);
}

async fn a_suspended_workflow_gives_its_place_to_a_parked_run(app: App) {
    let mut first = submission();
    first.cc_arguments = Some(SerializedArguments::new());
    let first = app.submit(first).await;
    let attempt = app.start(&first).await;
    let second = submission();
    let task = second.call.task_id.clone();
    let parked = app.submit(second).await;
    let record = ParkedInvocation::new(parked.clone(), task, None, 1, "critical", 8.0);
    app.change(&parked, PublicationChange::Park(record))
        .await
        .unwrap();
    assert_eq!(app.next().await, None);

    app.suspend(&first, wait_for(WaitKind::Sleep, "trial", attempt))
        .await;
    assert_eq!(app.next().await, Some(parked));
}

/// Runs whose task got other key arguments leave the old line, which goes on.
async fn a_changed_key_moves_the_run_to_its_new_line(app: App) {
    let (old, new) = (hourly("old"), hourly("new"));
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(app.submit_rated(&old).await);
    }
    let called = app.deliver().await.unwrap();
    assert_eq!(called.invocation_id, ids[0]);
    assert!(app.claim_rated(&ids[0], called.entry, &new).await);
    assert_eq!(app.line(&old).await, 2);
    assert_eq!(app.line(&new).await, 0);
    assert_eq!(app.called(&ids).await, [ids[1].clone()], "the line goes on");

    // A waiting one, and the new key has no start left.
    assert!(!app.claim_rated(&ids[2], None, &new).await);
    assert_eq!(app.line(&old).await, 1);
    assert_eq!(app.line(&new).await, 1);
    let waits = app.on.rates.rate_waits(&ids).await.unwrap();
    let keys: Vec<_> = waits.iter().map(|wait| wait.key.key.as_str()).collect();
    assert_eq!(keys, ["old", "new"]);
}

/// A run queued twice is in the line once.
async fn a_second_queue_entry_is_dropped(app: App) {
    let rate = hourly("");
    let ids = [app.submit_rated(&rate).await, app.submit_rated(&rate).await];
    for id in &ids {
        app.on
            .broker
            .route_invocation_with_options(id, Some(&rate.key.task_id), "critical", 9.0)
            .await
            .unwrap();
    }
    for id in &ids {
        let delivery = app.deliver().await.unwrap();
        assert_eq!(delivery.invocation_id, *id);
        let started = app.claim_rated(id, delivery.entry, &rate).await;
        assert_eq!(started, *id == ids[0]);
    }
    assert_eq!(app.line(&rate).await, 1);
    assert_eq!(app.next().await, None);
}

async fn a_run_queued_without_its_task_gets_its_turn_in_the_line(app: App) {
    // SQLite never calls such a run, and an attempt to end it fails.
    if !app.is_celler {
        return;
    }
    let rate = hourly("");
    let broker = &app.on.broker;
    let id = app.submit(submission()).await;
    broker.purge(Some(&rate.key.task_id)).await.unwrap();
    let queued = broker.route_invocation_with_options(&id, None, "critical", 8.0);
    queued.await.unwrap();

    let first = app.submit_rated(&rate).await;
    assert!(!app.claim_rated(&id, None, &rate).await);
    assert_eq!(app.line(&rate).await, 2, "the called one counts too");
    assert_eq!(app.next().await, Some(first.clone()));
    assert_eq!(app.next().await, None, "its turn has not come");
    let cancel = || PublicationChange::Status(InvocationStatus::Cancelled);
    app.change(&first, cancel()).await.unwrap();
    assert_eq!(app.next().await, Some(id.clone()));
    app.change(&id, cancel()).await.unwrap();
    assert!(app.on.rates.lines(None, 10).await.unwrap().is_empty());
}

async fn a_purge_empties_the_lines(app: App) {
    let rate = hourly("");
    let rates = &app.on.rates;
    for _ in 0..3 {
        app.submit_rated(&rate).await;
    }
    let first = app.deliver().await.unwrap();
    assert!(
        app.claim_rated(&first.invocation_id, first.entry, &rate)
            .await
    );
    app.on.broker.purge(Some(&rate.key.task_id)).await.unwrap();
    assert!(rates.lines(None, 10).await.unwrap().is_empty());
    let view = rates.get_rate_limit(&rate.key).await.unwrap().unwrap();
    assert_eq!(view.remaining, 0, "a purge allows no extra start");

    let left = app.submit_rated(&rate).await;
    app.submit_rated(&rate).await;
    app.on.control.remove_invocation(&left).await.unwrap();
    assert_eq!(app.line(&rate).await, 1);
    app.on.control.purge().await.unwrap();
    assert!(rates.get_rate_limit(&rate.key).await.unwrap().is_none());
    assert_eq!(app.on.broker.count_invocations(None).await.unwrap(), 0);
}

/// Maintenance drops runs that ended without leaving the line, and calls the next.
async fn a_repair_drops_ended_runs(app: App) {
    let rate = hourly("");
    let mut ids = Vec::new();
    for _ in 0..4 {
        ids.push(app.submit_rated(&rate).await);
    }
    for id in [&ids[0], &ids[2]] {
        // Past the publication: the line does not hear of it.
        app.on
            .control
            .set_invocation_status(id, InvocationStatus::Cancelled, None)
            .await
            .unwrap();
    }
    let repair = app.on.rates.repair_line(&rate.key, Some(rate.policy));
    repair.await.unwrap();
    assert_eq!(app.line(&rate).await, 2);
    assert_eq!(app.called(&ids).await, [ids[1].clone()]);
    let next = app.deliver().await.unwrap();
    assert_eq!(next.invocation_id, ids[1]);
    assert!(app.claim_rated(&ids[1], next.entry, &rate).await);
}

async fn a_running_run_is_stale_by_its_workers_heartbeat_or_by_its_own_time(app: App) {
    let control = &app.on.control;
    let (id, _) = app.running().await;
    // A worker that has just started has no heartbeat yet and is not dead.
    let stale = control.get_stale_running_invocations(60).await.unwrap();
    assert!(stale.is_empty(), "{stale:?}");
    tokio::time::sleep(Duration::from_millis(20)).await;
    let stale = control.get_stale_running_invocations(0).await.unwrap();
    assert_eq!(stale, std::slice::from_ref(&id));
    control.register_heartbeat(&worker(), false).await.unwrap();
    let stale = control.get_stale_running_invocations(60).await.unwrap();
    assert!(stale.is_empty(), "{stale:?}");

    // And a recovery that comes too early takes nothing away.
    let recover = |stale_after_seconds| PublicationChange::Recover {
        status: InvocationStatus::RunningRecovery,
        stale_after_seconds,
        route: route(),
    };
    assert!(app.change(&id, recover(60)).await.unwrap().is_none());
    assert_eq!(app.status(&id).await, InvocationStatus::Running);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(app.change(&id, recover(0)).await.unwrap().is_some());
    assert_eq!(app.next().await, Some(id));
}

async fn a_fresh_pending_run_is_not_stale(app: App) {
    let control = &app.on.control;
    let id = app.submit(submission()).await;
    app.change(&id, PublicationChange::Status(InvocationStatus::Pending))
        .await
        .unwrap();
    let stale = control.get_stale_pending_invocations(60).await.unwrap();
    assert!(stale.is_empty(), "{stale:?}");
    tokio::time::sleep(Duration::from_millis(20)).await;
    let stale = control.get_stale_pending_invocations(0).await.unwrap();
    assert_eq!(stale, [id]);
}

async fn workflow_run_pages_and_deep_links_share_order(app: App) {
    let state = &app.on.state;
    let task = TaskId::new("shop", "paged_workflow");
    for number in 0..32 {
        let id = InvocationId::from_string(format!("run-{number:03}"));
        state
            .store_workflow_run(&WorkflowIdentity::root(id, task.clone()))
            .await
            .unwrap();
    }
    let (mut ids, mut after) = (Vec::new(), None);
    loop {
        let page = state.list_workflow_runs(&task, after.as_ref(), PageSize::new(10));
        let page = page.await.unwrap();
        // A link to a page holds the last line before it.
        let last = page.items.last().map(WorkflowRun::cursor);
        assert!(page.next.is_none() || page.next == last);
        ids.extend(page.items.into_iter().map(|run| run.workflow.workflow_id));
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    let newest_first = (0..32).rev().map(|number| format!("run-{number:03}"));
    assert_eq!(
        ids,
        newest_first
            .map(InvocationId::from_string)
            .collect::<Vec<_>>()
    );
    let count = state.count_runs_of_type(&task, 100).await.unwrap();
    assert_eq!(count, Count::Exact(32));
}
