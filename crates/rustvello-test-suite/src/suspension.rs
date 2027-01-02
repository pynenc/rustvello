//! Shared tests of waiting workflows and their signals, for a publication that
//! [suspends in a transaction](RuntimePublication::suspends_in_transaction).
//!
//! What ends a wait is the queue, so most tests ask what a worker that polls now
//! gets. Waits that must not end during a test last an hour.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rustvello_core::broker::Delivery;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
    SuspendPublication,
};
use rustvello_core::suspension::{
    get_waiting, signal_key, SignalOutcome, WaitKind, Waiting, WAITING_KEY,
};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskLanguage};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier, WorkflowIdentity};
use rustvello_proto::payload::Payload;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};
use tokio::time::Instant;

use crate::helpers::test_task_id;
use crate::lifecycle::BackendTriple;
use crate::whole::WholeState;

const HOUR: Duration = Duration::from_secs(3600);

/// A delay that a test waits for.
const SHORT: Duration = Duration::from_secs(1);

/// How long a test waits for what must happen.
const DEADLINE: Duration = Duration::from_secs(60);

const POLL: Duration = Duration::from_millis(50);

const QUEUE: &str = "critical";

/// The signal that the tests send.
const SIGNAL: &str = "approval";

fn worker() -> RunnerId {
    RunnerId::from_string("worker")
}

fn route() -> PublicationRoute {
    PublicationRoute {
        queue: QUEUE.to_owned(),
        priority: 8.0,
    }
}

fn wait_for(kind: WaitKind, name: &str, attempt: u32, delay: Duration) -> SuspendPublication {
    let waiting = Waiting {
        kind,
        name: name.to_owned(),
        until: None,
        since: Utc::now(),
        attempt,
    };
    SuspendPublication {
        route: route(),
        delay,
        waiting: waiting.encode().unwrap(),
        signal_key: (kind == WaitKind::Signal).then(|| signal_key(name)),
    }
}

fn retry_after(delay: Duration) -> PublicationChange {
    PublicationChange::DelayedRetry {
        route: route(),
        delay,
        error: None,
    }
}

/// The backends, and one worker.
struct App<'a> {
    on: &'a BackendTriple,
    publication: Arc<dyn RuntimePublication>,
}

impl<'a> App<'a> {
    fn new(on: &'a BackendTriple) -> Self {
        let publication = on
            .orchestrator
            .runtime_publication()
            .expect("the orchestrator has a publication");
        assert!(publication.suspends_in_transaction());
        Self { on, publication }
    }

    /// A workflow that was not started.
    async fn submit(&self) -> InvocationId {
        let call = CallDTO::new(test_task_id("waits"), SerializedArguments::new());
        let id = InvocationId::new();
        let workflow =
            WorkflowIdentity::sub_workflow(id.clone(), call.task_id.clone(), InvocationId::new());
        let submission = SubmissionPublication {
            invocation: InvocationDTO::with_workflow(
                id.clone(),
                call.task_id.clone(),
                call.call_id.clone(),
                None,
                workflow,
            ),
            call,
            runner_id: RunnerId::from_string("caller"),
            runner_context: None,
            workflow_root: true,
            cc_arguments: None,
            rate: None,
            route: route(),
        };
        assert!(self.publication.submit(submission).await.unwrap());
        id
    }

    /// A workflow in its first attempt, and the number of that attempt.
    async fn running(&self) -> (InvocationId, u32) {
        let id = self.submit().await;
        let attempt = self.start(&id).await;
        (id, attempt)
    }

    /// Start the workflow, which must be due.
    async fn start(&self, id: &InvocationId) -> u32 {
        let delivery = self.deliver().await.expect("the workflow is due");
        assert_eq!(delivery.invocation_id, *id);
        let record = self.claim(&worker(), &delivery).await.unwrap();
        assert_eq!(record.status, InvocationStatus::Pending);
        self.change(id, PublicationChange::Status(InvocationStatus::Running))
            .await;
        self.publication
            .begin_execution(id, &worker(), 0, &TraceContextCarrier::default())
            .await
            .unwrap()
            .attempt
    }

    async fn deliver(&self) -> Option<Delivery> {
        self.on
            .broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, QUEUE)
            .await
            .unwrap()
    }

    /// Take what the queue handed out, by its entry if the broker tells it.
    async fn claim(
        &self,
        runner: &RunnerId,
        delivery: &Delivery,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let id = &delivery.invocation_id;
        let record = if let Some(entry) = delivery.entry {
            self.publication.claim_delivered(id, runner, entry).await?
        } else {
            let pending = PublicationChange::Status(InvocationStatus::Pending);
            self.publication.change(id, runner, pending, false).await?
        };
        Ok(record.expect("the claim was made"))
    }

    /// What a worker that polls now gets.
    async fn next(&self) -> Option<InvocationId> {
        self.deliver().await.map(|delivery| delivery.invocation_id)
    }

    /// Poll until something is due.
    async fn next_due(&self) -> Delivery {
        let deadline = Instant::now() + DEADLINE;
        loop {
            if let Some(delivery) = self.deliver().await {
                return delivery;
            }
            assert!(Instant::now() < deadline, "nothing got due");
            tokio::time::sleep(POLL).await;
        }
    }

    /// A change by the worker that has the run; it must be possible.
    async fn change(&self, id: &InvocationId, change: PublicationChange) {
        self.publication
            .change(id, &worker(), change, false)
            .await
            .unwrap()
            .expect("the change was made");
    }

    async fn suspend(&self, id: &InvocationId, wait: SuspendPublication) {
        self.change(id, PublicationChange::Suspend(wait)).await;
    }

    /// A run that one worker got from the queue and did not take, while the other
    /// ran it past the queue and it failed; it is tried again after `delay`.
    async fn failed_past_the_queue(&self, delay: Duration) -> (InvocationId, Delivery) {
        let id = self.submit().await;
        let late = self.deliver().await.expect("the run is due");
        assert_eq!(late.invocation_id, id);
        self.publication
            .claim_not_started(&id, &worker())
            .await
            .unwrap()
            .expect("the claim was made");
        self.change(&id, PublicationChange::Status(InvocationStatus::Running))
            .await;
        self.change(&id, retry_after(delay)).await;
        (id, late)
    }

    async fn signal(&self, id: &InvocationId, value: &str) -> SignalOutcome {
        self.publication
            .send_signal(id, SIGNAL, &value.into())
            .await
            .unwrap()
    }

    async fn status(&self, id: &InvocationId) -> InvocationStatus {
        let record = self.on.orchestrator.get_invocation_status(id).await;
        record.unwrap().status
    }

    async fn retries(&self, id: &InvocationId) -> u32 {
        let retries = self.on.orchestrator.get_invocation_retries(id).await;
        retries.unwrap()
    }

    /// Everything a suspension or a signal may write.
    async fn stored(&self, id: &InvocationId) -> Vec<String> {
        let (control, state) = (&self.on.orchestrator, &self.on.state_backend);
        vec![
            format!("{:?}", control.get_invocation_status(id).await),
            format!("{:?}", control.get_invocation_retries(id).await),
            format!("{:?}", state.get_history(id).await),
            format!(
                "{:?}",
                state.get_workflow_data(id, &signal_key(SIGNAL)).await
            ),
            format!("{:?}", state.get_workflow_data(id, WAITING_KEY).await),
            format!("{:?}", self.on.broker.count_invocations(None).await),
        ]
    }
}

/// A wait ends the attempt: the status, the history, what it waits for and the
/// queue entry are written, and no retry is used.
pub async fn test_suspended_workflow_is_queued_for_later(b: &BackendTriple) {
    let app = App::new(b);
    let (id, attempt) = app.running().await;
    app.suspend(&id, wait_for(WaitKind::Sleep, "trial", attempt, HOUR))
        .await;

    assert_eq!(app.status(&id).await, InvocationStatus::Retry);
    assert_eq!(app.retries(&id).await, 0);
    let history = b.state_backend.get_history(&id).await.unwrap();
    let statuses: Vec<_> = history
        .iter()
        .map(|entry| entry.status_record.status)
        .collect();
    let expected = [
        InvocationStatus::Registered,
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Retry,
    ];
    assert_eq!(statuses, expected);
    let waiting = get_waiting(b.state_backend.as_ref(), &id, InvocationStatus::Retry)
        .await
        .unwrap()
        .expect("what it waits for is stored");
    assert_eq!(waiting.kind, WaitKind::Sleep);
    assert_eq!((waiting.name.as_str(), waiting.attempt), ("trial", attempt));
    assert_eq!(app.next().await, None);
}

/// The wait ends by itself: not early, and once.
pub async fn test_suspended_workflow_is_due_after_its_delay(b: &BackendTriple) {
    let app = App::new(b);
    let (id, attempt) = app.running().await;
    let asked = Instant::now();
    app.suspend(&id, wait_for(WaitKind::Sleep, "trial", attempt, SHORT))
        .await;
    let delivery = app.next_due().await;
    // Backends store milliseconds.
    let waited = asked.elapsed() + Duration::from_millis(1);
    assert!(waited >= SHORT, "delivered after {waited:?}");
    assert_eq!(delivery.invocation_id, id);
    assert_eq!(app.next().await, None, "queued once");
    let record = app.claim(&worker(), &delivery).await.unwrap();
    assert_eq!(record.status, InvocationStatus::Pending);
}

/// A signal that is there before its wait is not missed.
pub async fn test_signal_before_the_wait(b: &BackendTriple) {
    let app = App::new(b);
    let (id, attempt) = app.running().await;
    assert_eq!(app.signal(&id, "1").await, SignalOutcome::Accepted);
    assert_eq!(app.status(&id).await, InvocationStatus::Running);
    assert_eq!(app.next().await, None);
    app.suspend(&id, wait_for(WaitKind::Signal, SIGNAL, attempt, HOUR))
        .await;
    assert_eq!(app.next().await, Some(id));
}

/// The first signal wakes the workflow and counts; a second one changes nothing.
pub async fn test_first_signal_wakes_the_wait(b: &BackendTriple) {
    let app = App::new(b);
    let (id, attempt) = app.running().await;
    app.suspend(&id, wait_for(WaitKind::Signal, SIGNAL, attempt, HOUR))
        .await;
    assert_eq!(app.next().await, None);
    assert_eq!(app.signal(&id, "1").await, SignalOutcome::Accepted);
    assert_eq!(app.signal(&id, "2").await, SignalOutcome::AlreadySent);
    let stored = b
        .state_backend
        .get_workflow_data(&id, &signal_key(SIGNAL))
        .await
        .unwrap();
    assert_eq!(stored, Some(Payload::from("1")));
    assert_eq!(app.status(&id).await, InvocationStatus::Retry);
    assert_eq!(app.next().await, Some(id));
    assert_eq!(app.next().await, None, "queued once");
}

/// A signal with another name, or with the name of a sleep, wakes nobody.
pub async fn test_signal_wakes_only_its_wait(b: &BackendTriple) {
    let app = App::new(b);
    for (kind, name) in [(WaitKind::Signal, "payment"), (WaitKind::Sleep, SIGNAL)] {
        let (id, attempt) = app.running().await;
        app.suspend(&id, wait_for(kind, name, attempt, HOUR)).await;
        assert_eq!(app.signal(&id, "1").await, SignalOutcome::Accepted);
        assert_eq!(app.next().await, None, "{kind:?} {name}");
    }
}

/// A signal for a wait that is over does not end the delay of a later retry.
pub async fn test_signal_does_not_shorten_a_backoff(b: &BackendTriple) {
    let app = App::new(b);
    let (id, attempt) = app.running().await;
    // The wait of the first attempt stays stored while the second one fails.
    let wait = wait_for(WaitKind::Signal, SIGNAL, attempt, Duration::ZERO);
    app.suspend(&id, wait).await;
    assert!(app.start(&id).await > attempt);
    app.change(&id, retry_after(HOUR)).await;
    assert_eq!(app.signal(&id, "1").await, SignalOutcome::Accepted);
    assert_eq!(app.next().await, None);
    assert_eq!(app.retries(&id).await, 1);
}

/// Such a signal has nobody to wake, and leaves nothing behind.
pub async fn test_signal_to_a_finished_or_unknown_workflow(b: &BackendTriple) {
    let app = App::new(b);
    let (id, _) = app.running().await;
    app.change(&id, PublicationChange::Success("1".into()))
        .await;
    let before = app.stored(&id).await;
    assert_eq!(app.signal(&id, "1").await, SignalOutcome::Finished);
    assert_eq!(app.stored(&id).await, before);

    let unknown = InvocationId::new();
    let before = app.stored(&unknown).await;
    let refused = app
        .publication
        .send_signal(&unknown, SIGNAL, &"1".into())
        .await;
    assert!(
        matches!(
            &refused,
            Err(RustvelloError::InvocationNotFound { invocation_id }) if *invocation_id == unknown
        ),
        "{refused:?}"
    );
    assert_eq!(app.stored(&unknown).await, before);
}

/// A worker that lost the run cannot suspend it, and its try writes nothing.
pub async fn test_only_the_owner_suspends(b: &BackendTriple) {
    let app = App::new(b);
    let (id, attempt) = app.running().await;
    let suspend = || PublicationChange::Suspend(wait_for(WaitKind::Signal, SIGNAL, attempt, HOUR));
    let before = app.stored(&id).await;
    let other = RunnerId::from_string("replaced");
    let refused = app.publication.change(&id, &other, suspend(), false).await;
    assert!(
        matches!(refused, Err(RustvelloError::OwnershipViolation { .. })),
        "{refused:?}"
    );
    assert_eq!(app.stored(&id).await, before);

    let recovery = RunnerId::from_string("recovery");
    let deadline = Instant::now() + DEADLINE;
    loop {
        let recover = PublicationChange::Recover {
            status: InvocationStatus::RunningRecovery,
            stale_after_seconds: 0,
            route: route(),
        };
        let recovered = app.publication.change(&id, &recovery, recover, false).await;
        if recovered.unwrap().is_some() {
            break;
        }
        // It counts as lost from the next tick of the clock.
        assert!(Instant::now() < deadline, "not recovered");
        tokio::time::sleep(POLL).await;
    }
    let before = app.stored(&id).await;
    let refused = app
        .publication
        .change(&id, &worker(), suspend(), false)
        .await;
    assert!(refused.is_err(), "recovered meanwhile: {refused:?}");
    assert_eq!(app.stored(&id).await, before);
}

/// A worker got the run from the queue and is slow to take it. Meanwhile another
/// one ran it past the queue and it failed: the slow one must not start the retry
/// before its delay.
pub async fn test_late_claim_does_not_start_a_retry_early(b: &BackendTriple) {
    let app = App::new(b);
    assert!(app.publication.supports_delayed_retry());
    let slow = RunnerId::from_string("slow");
    let (id, late) = app.failed_past_the_queue(HOUR).await;
    let before = app.stored(&id).await;
    let refused = app.claim(&slow, &late).await;
    assert!(
        matches!(refused, Err(RustvelloError::InvalidStatusTransition { .. })),
        "{refused:?}"
    );
    let refused = app.publication.claim_not_started(&id, &slow).await;
    assert!(
        matches!(refused, Err(RustvelloError::InvalidStatusTransition { .. })),
        "{refused:?}"
    );
    assert_eq!(app.stored(&id).await, before);
    assert_eq!(app.status(&id).await, InvocationStatus::Retry);
    assert_eq!(app.retries(&id).await, 1);
    let history = b.state_backend.get_history(&id).await.unwrap();
    let last = history.last().map(|entry| entry.status_record.status);
    assert_eq!(last, Some(InvocationStatus::Retry));
    assert_eq!(app.next().await, None, "the retry is not due");

    let asked = Instant::now();
    let (id, _) = app.failed_past_the_queue(SHORT).await;
    let due = app.next_due().await;
    let waited = asked.elapsed() + Duration::from_millis(1);
    assert!(waited >= SHORT, "delivered after {waited:?}");
    assert_eq!(due.invocation_id, id);
    let record = app.claim(&slow, &due).await.unwrap();
    assert_eq!(record.status, InvocationStatus::Pending);
}

/// Tests of a publication that
/// [suspends in a transaction](RuntimePublication::suspends_in_transaction).
///
/// `$setup` yields `(guard, `[`BackendTriple`]`)` with an empty database for each
/// test, and may use `.await`. The guard lives as long as the test; `()` if there
/// is none. With `ignored:` the tests are `#[ignore = "requires Docker"]`.
///
/// ```rust,ignore
/// mod suspension_suite {
///     use super::*;
///     rustvello_test_suite::suspension_suite!(((), make_triple()));
///     // or, with a container: suspension_suite!(ignored: make_triple().await);
/// }
/// ```
#[macro_export]
macro_rules! suspension_suite {
    (ignored: $setup:expr) => {
        $crate::__suspension_tests!([ignore = "requires Docker"] $setup);
    };
    ($setup:expr) => {
        $crate::__suspension_tests!([] $setup);
    };
}

/// The tests of [`suspension_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __suspension_tests {
    ($attr:tt $setup:expr) => {
        $crate::__suite_tests!($attr $setup, triple {
            suite_suspension_is_queued_for_later: $crate::suspension::test_suspended_workflow_is_queued_for_later(&triple),
            suite_suspension_is_due_after_its_delay: $crate::suspension::test_suspended_workflow_is_due_after_its_delay(&triple),
            suite_suspension_signal_before_the_wait: $crate::suspension::test_signal_before_the_wait(&triple),
            suite_suspension_first_signal_wakes: $crate::suspension::test_first_signal_wakes_the_wait(&triple),
            suite_suspension_signal_wakes_only_its_wait: $crate::suspension::test_signal_wakes_only_its_wait(&triple),
            suite_suspension_signal_leaves_a_backoff: $crate::suspension::test_signal_does_not_shorten_a_backoff(&triple),
            suite_suspension_signal_to_nobody: $crate::suspension::test_signal_to_a_finished_or_unknown_workflow(&triple),
            suite_suspension_only_by_the_owner: $crate::suspension::test_only_the_owner_suspends(&triple),
            suite_suspension_late_claim: $crate::suspension::test_late_claim_does_not_start_a_retry_early(&triple),
        });
    };
}
