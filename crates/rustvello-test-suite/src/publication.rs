//! Shared tests of what a publication ([`RuntimePublication`]) does in one step, so that
//! nobody can come in between: it gives up a run only while that is lost, and one worker
//! takes and begins a delivered run.

use std::sync::Arc;
use std::time::Duration;

use rustvello_core::broker::Delivery;
use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskLanguage};
use rustvello_proto::invocation::{ExecutionAttemptIdentity, InvocationDTO, TraceContextCarrier};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus, InvocationStatusRecord};
use tokio::time::Instant;

use crate::helpers::test_task_id;
use crate::lifecycle::BackendTriple;
use crate::whole::WholeState;

/// Longer than any test, in seconds and as a delay.
const HOUR_SECONDS: u64 = 3600;
const HOUR: Duration = Duration::from_secs(HOUR_SECONDS);

/// How long a test waits for what must happen.
const DEADLINE: Duration = Duration::from_secs(60);

const QUEUE: &str = "critical";

const TASK: &str = "one_step";

fn route() -> PublicationRoute {
    PublicationRoute {
        queue: QUEUE.to_owned(),
        priority: 0.0,
    }
}

fn give_up(status: InvocationStatus, stale_after_seconds: u64) -> PublicationChange {
    PublicationChange::GiveUp {
        status,
        stale_after_seconds,
        error: TaskError {
            error_type: "LostTooOften".to_owned(),
            message: "its worker was lost each time".to_owned(),
            traceback: None,
        },
    }
}

/// The backends and their publication.
struct App<'a> {
    on: &'a BackendTriple,
    publication: Arc<dyn RuntimePublication>,
}

impl<'a> App<'a> {
    fn new(on: &'a BackendTriple) -> Self {
        let publication = on.orchestrator.runtime_publication();
        Self {
            on,
            publication: publication.expect("the orchestrator has a publication"),
        }
    }

    /// A run that its queue handed out, and its entry there.
    async fn delivered(&self) -> (InvocationId, i64) {
        let call = CallDTO::new(test_task_id(TASK), SerializedArguments::new());
        let id = InvocationId::new();
        let submission = SubmissionPublication {
            invocation: InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone()),
            call,
            runner_id: RunnerId::from("client"),
            runner_context: None,
            workflow_root: false,
            cc_arguments: None,
            rate: None,
            route: route(),
        };
        assert!(self.publication.submit(submission).await.unwrap());
        let entry = self.next_entry(&id).await;
        (id, entry)
    }

    async fn deliver(&self) -> Option<Delivery> {
        self.on
            .broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, QUEUE)
            .await
            .unwrap()
    }

    /// The queue hands out this run now.
    async fn next_entry(&self, id: &InvocationId) -> i64 {
        let delivery = self.deliver().await.expect("the run is due");
        assert_eq!(delivery.invocation_id, *id);
        delivery.entry.expect("the queue tells its entry")
    }

    async fn change(
        &self,
        worker: &str,
        id: &InvocationId,
        change: PublicationChange,
    ) -> Option<InvocationStatusRecord> {
        self.publication
            .change(id, &RunnerId::from(worker), change, false)
            .await
            .unwrap()
    }

    async fn set(&self, worker: &str, id: &InvocationId, status: InvocationStatus) {
        let change = PublicationChange::Status(status);
        assert!(self.change(worker, id, change).await.is_some());
    }

    /// A change of a lost run. It counts as lost from the next tick of the clock.
    async fn once_lost(
        &self,
        id: &InvocationId,
        change: PublicationChange,
    ) -> InvocationStatusRecord {
        let deadline = Instant::now() + DEADLINE;
        loop {
            if let Some(record) = self.change("recovery", id, change.clone()).await {
                return record;
            }
            assert!(Instant::now() < deadline, "it never counted as lost");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn begin(
        &self,
        worker: &str,
        id: &InvocationId,
        entry: i64,
        retries: u32,
    ) -> RustvelloResult<(InvocationStatusRecord, ExecutionAttemptIdentity)> {
        let begun = self
            .publication
            .claim_and_begin(
                id,
                &RunnerId::from(worker),
                entry,
                retries,
                &TraceContextCarrier::default(),
            )
            .await?;
        Ok(begun.expect("this publication takes and begins in one step"))
    }

    async fn history(&self, id: &InvocationId) -> Vec<(InvocationStatus, Option<String>)> {
        let history = self.on.state_backend.get_history(id).await.unwrap();
        let records = history.into_iter().map(|entry| entry.status_record);
        records
            .map(|record| (record.status, record.runner_id.map(|id| id.to_string())))
            .collect()
    }

    /// Everything that a change of a run may write.
    async fn stored(&self, id: &InvocationId) -> Vec<String> {
        let (control, state) = (&self.on.orchestrator, &self.on.state_backend);
        vec![
            format!("{:?}", control.get_invocation_status(id).await),
            format!("{:?}", control.get_invocation_retries(id).await),
            format!("{:?}", state.get_history(id).await),
            format!("{:?}", state.get_error(id).await),
            format!("{:?}", self.on.broker.count_invocations(None).await),
        ]
    }
}

fn is_lost_race<T>(answer: &RustvelloResult<T>) -> bool {
    matches!(answer, Err(RustvelloError::InvalidStatusTransition { .. }))
}

/// A run that was lost too often fails, and leaves behind what any failed run does.
pub async fn test_give_up_ends_a_lost_run(b: &BackendTriple) {
    use InvocationStatus::{
        Failed, Pending, PendingRecovery, Registered, Running, RunningRecovery,
    };

    let app = App::new(b);
    let task = test_task_id(TASK);
    let mut limit = TaskConfig::default();
    limit.concurrency_control = ConcurrencyControlType::Task;
    limit.running_concurrency = Some(1);
    for (taken, recovery) in [
        (vec![Pending], PendingRecovery),
        (vec![Pending, Running], RunningRecovery),
    ] {
        let (id, _) = app.delivered().await;
        // The first lost run gave its place back, or this one gets none.
        assert!(b
            .orchestrator
            .try_acquire_concurrency_slot(&id, &task, &limit, None)
            .await
            .unwrap());
        b.orchestrator
            .set_waiting_for(&InvocationId::new(), &id)
            .await
            .unwrap();
        for status in &taken {
            app.set("lost", &id, *status).await;
        }

        let record = app.once_lost(&id, give_up(recovery, 0)).await;
        assert_eq!(record.status, Failed);
        let stored = b.orchestrator.get_invocation_status(&id).await.unwrap();
        assert_eq!(stored.status, Failed);
        let statuses: Vec<_> = app.history(&id).await.iter().map(|line| line.0).collect();
        let expected = [vec![Registered], taken, vec![recovery, Failed]].concat();
        assert_eq!(statuses, expected);
        let error = b.state_backend.get_error(&id).await.unwrap();
        assert_eq!(error.unwrap().error_type, "LostTooOften");
        assert!(!b.orchestrator.has_waiters(&id).await.unwrap());
        assert!(app.deliver().await.is_none(), "nobody runs it again");
    }
}

/// Between the look at a lost run and its end somebody else can recover it, and a living
/// worker takes it. That run goes on.
pub async fn test_give_up_leaves_a_run_that_was_taken(b: &BackendTriple) {
    use InvocationStatus::{Pending, PendingRecovery, Running, RunningRecovery};

    let app = App::new(b);
    let (id, _) = app.delivered().await;
    app.set("lost", &id, Pending).await;
    let recover = PublicationChange::Recover {
        status: PendingRecovery,
        stale_after_seconds: 0,
        route: route(),
    };
    app.once_lost(&id, recover).await;
    app.next_entry(&id).await;
    app.set("alive", &id, Pending).await;
    let before = app.stored(&id).await;
    let late = give_up(PendingRecovery, HOUR_SECONDS);
    assert_eq!(app.change("recovery", &id, late).await, None);
    assert_eq!(app.stored(&id).await, before, "taken just now");

    app.set("alive", &id, Running).await;
    let alive = RunnerId::from("alive");
    b.orchestrator
        .register_heartbeat(&alive, true)
        .await
        .unwrap();
    let before = app.stored(&id).await;
    for late in [
        give_up(PendingRecovery, 0),
        give_up(RunningRecovery, HOUR_SECONDS),
    ] {
        assert_eq!(app.change("recovery", &id, late).await, None);
        assert_eq!(app.stored(&id).await, before, "its worker is alive");
    }
}

/// Of two workers one gets the run. It is then as after the single steps: both statuses
/// are in the history, the queue entry is gone, and the attempts are counted.
pub async fn test_claim_and_begin_has_one_winner(b: &BackendTriple) {
    use InvocationStatus::{Pending, Registered, Running};

    let app = App::new(b);
    let (id, entry) = app.delivered().await;
    let (first, second) = tokio::join!(
        app.begin("worker-1", &id, entry, 0),
        app.begin("worker-2", &id, entry, 0),
    );
    let (winner, won, lost) = match (first, second) {
        (Ok(won), lost) => ("worker-1", won, lost),
        (lost, Ok(won)) => ("worker-2", won, lost),
        (first, second) => panic!("nobody got the run: {first:?}, {second:?}"),
    };
    assert!(is_lost_race(&lost), "{lost:?}");
    let (record, attempt) = won;
    let stored = b.orchestrator.get_invocation_status(&id).await.unwrap();
    for record in [&record, &stored] {
        assert_eq!(record.status, Running);
        assert_eq!(record.runner_id, Some(RunnerId::from(winner)));
    }
    let history = app.history(&id).await;
    let by_winner = |status| (status, Some(winner.to_owned()));
    assert_eq!(history[0].0, Registered);
    assert_eq!(history[1..], [Pending, Running].map(by_winner));
    assert_eq!(b.broker.count_invocations(None).await.unwrap(), 0);

    let retry = PublicationChange::Retry {
        route: route(),
        error: None,
    };
    assert!(app.change(winner, &id, retry).await.is_some());
    let entry = app.next_entry(&id).await;
    let (_, next) = app.begin("worker-3", &id, entry, 1).await.unwrap();
    assert_eq!(next.attempt, attempt.attempt + 1);
    assert_eq!(
        next.previous_attempt_trace_context,
        attempt.execution_trace_context
    );
}

/// A worker is slow to take what it got. Meanwhile another one ran it past the queue and
/// it failed: the retry has an entry of its own, whose delay counts.
pub async fn test_claim_and_begin_only_by_the_current_entry(b: &BackendTriple) {
    use InvocationStatus::Running;

    let app = App::new(b);
    for delay in [None, Some(HOUR)] {
        let (id, late) = app.delivered().await;
        let claimed = app
            .publication
            .claim_not_started(&id, &RunnerId::from("fast"))
            .await;
        assert!(claimed.unwrap().is_some());
        app.set("fast", &id, Running).await;
        let retry = match delay {
            None => PublicationChange::Retry {
                route: route(),
                error: None,
            },
            Some(delay) => PublicationChange::DelayedRetry {
                route: route(),
                delay,
                error: None,
            },
        };
        assert!(app.change("fast", &id, retry).await.is_some());

        let before = app.stored(&id).await;
        let refused = app.begin("slow", &id, late, 1).await;
        assert!(is_lost_race(&refused), "{delay:?}: {refused:?}");
        assert_eq!(app.stored(&id).await, before, "{delay:?}");
        if delay.is_none() {
            let entry = app.next_entry(&id).await;
            let (record, _) = app.begin("slow", &id, entry, 1).await.unwrap();
            assert_eq!(record.status, Running);
        }
        assert!(app.deliver().await.is_none(), "{delay:?}: nothing is due");
    }
}

/// Tests of the changes that a publication makes in one step.
///
/// `$setup` yields `(guard, `[`BackendTriple`]`)` with an empty database for each
/// test, and may use `.await`. With `ignored:` the tests are
/// `#[ignore = "requires Docker"]`.
///
/// ```rust,ignore
/// mod publication_suite {
///     use super::*;
///     rustvello_test_suite::publication_suite!(((), make_triple()));
///     // or, with a container: publication_suite!(ignored: make_triple().await);
/// }
/// ```
#[macro_export]
macro_rules! publication_suite {
    (ignored: $setup:expr) => {
        $crate::__publication_tests!([ignore = "requires Docker"] $setup);
    };
    ($setup:expr) => {
        $crate::__publication_tests!([] $setup);
    };
}

/// The tests of [`publication_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __publication_tests {
    ($attr:tt $setup:expr) => {
        $crate::__suite_tests!($attr $setup, triple {
            suite_publication_give_up_ends_a_lost_run: $crate::publication::test_give_up_ends_a_lost_run(&triple),
            suite_publication_give_up_leaves_a_taken_run: $crate::publication::test_give_up_leaves_a_run_that_was_taken(&triple),
            suite_publication_one_worker_begins: $crate::publication::test_claim_and_begin_has_one_winner(&triple),
            suite_publication_begin_by_the_current_entry: $crate::publication::test_claim_and_begin_only_by_the_current_entry(&triple),
        });
    };
}
