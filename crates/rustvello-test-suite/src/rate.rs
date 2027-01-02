//! Shared tests of rate limits ([`rustvello_core::rate`]).
//!
//! The same scenarios run against both kinds of stores: a publication that takes
//! the starts itself ([`rate_publication_suite!`](crate::rate_publication_suite))
//! and a [`RateLimitStore`] beside a separate queue
//! ([`rate_store_suite!`](crate::rate_store_suite)). [`Line`] hides the difference.
//!
//! No test sleeps. Limits are per hour or minute, so nothing gets due by itself,
//! and [`RateLimitStore::age_for_testing`] moves the stored times into the past.
//! Where the not-before time of a queue entry and the lease of its delivery are
//! one stored time, both move.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use rustvello_core::broker::{Broker, Delivery};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::history_note::HistoryNote;
use rustvello_core::orchestrator::{InvocationControlBackend, ParkedInvocation};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
};
use rustvello_core::rate::{
    waited_since, RateAnswer, RateCall, RateKey, RateLimitQuery, RateLimitStore, RateLimitView,
    RateRequest, RateWait, RatedClaim, MAX_RATE_PAGE, RATE_CALL_LOST_AFTER, RATE_IDLE,
};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskLanguage};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::payload::Payload;
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use crate::helpers::test_task_id;
use crate::lifecycle::BackendTriple;
use crate::whole::WholeState;

const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3600);
const DAY: Duration = Duration::from_secs(86_400);

/// The gap of a limit `1/h`, and a second against rounding.
const GAP: Duration = Duration::from_secs(3601);

/// Queues the tests use; workers look at them in this order.
const QUEUES: [&str; 2] = ["default", "critical"];

/// A backend may store a not-before time rounded up to the millisecond.
const ROUNDING_MS: i64 = 2;

// ---------------------------------------------------------------------------
// The backend under test
// ---------------------------------------------------------------------------

/// A backend with its runs, and what an app and its workers do with them.
pub struct Line {
    backends: BackendTriple,
    store: Arc<dyn RateLimitStore>,
    /// `None`: the store takes the starts, and the queue is `Run::due`.
    publication: Option<Arc<dyn RuntimePublication>>,
    runner: RunnerId,
    /// Oldest first.
    runs: Mutex<Vec<Run>>,
}

struct Run {
    id: InvocationId,
    request: RateRequest,
    /// Not-before time of its queue entry; `None`: not queued. Only used
    /// without a publication.
    due: Option<DateTime<Utc>>,
}

impl Line {
    fn open(
        backends: BackendTriple,
        publication: Option<Arc<dyn RuntimePublication>>,
    ) -> Arc<Self> {
        let store = backends
            .orchestrator
            .rate_limits()
            .expect("the orchestrator has a rate limit store");
        Arc::new(Self {
            backends,
            store,
            publication,
            runner: RunnerId::from_string("rate-suite-worker"),
            runs: Mutex::default(),
        })
    }

    /// The starts are taken by the publication of the orchestrator.
    pub fn with_publication(backends: BackendTriple) -> Arc<Self> {
        let publication = backends
            .orchestrator
            .runtime_publication()
            .expect("the orchestrator has a publication");
        assert!(publication.limits_rates(), "the publication limits rates");
        Self::open(backends, Some(publication))
    }

    /// The starts are taken by the store, whether there is a publication or not.
    /// The broker of `backends` is not used.
    pub fn with_store(backends: BackendTriple) -> Arc<Self> {
        Self::open(backends, None)
    }

    fn orchestrator(&self) -> &dyn InvocationControlBackend {
        self.backends.orchestrator.as_ref()
    }

    fn broker(&self) -> &dyn Broker {
        self.backends.broker.as_ref()
    }

    fn publication(&self) -> &dyn RuntimePublication {
        self.publication
            .as_deref()
            .expect("only in the publication suite")
    }

    fn remember(&self, id: &InvocationId, request: &RateRequest, due: Option<DateTime<Utc>>) {
        self.runs.lock().unwrap().push(Run {
            id: id.clone(),
            request: request.clone(),
            due,
        });
    }

    fn with_run<T>(&self, id: &InvocationId, f: impl FnOnce(&mut Run) -> T) -> T {
        let mut runs = self.runs.lock().unwrap();
        f(runs
            .iter_mut()
            .find(|run| run.id == *id)
            .expect("a run of this test"))
    }

    fn request_of(&self, id: &InvocationId) -> RateRequest {
        self.with_run(id, |run| run.request.clone())
    }

    /// Queue what the store called.
    fn queue(&self, calls: Vec<RateCall>) {
        for call in calls {
            self.with_run(&call.invocation_id, |run| {
                assert_eq!(call.task_id, run.request.key.task_id);
                assert_eq!(call.route, run.request.route, "queue and priority are kept");
                // A real queue has every message, so the earliest one counts.
                let due = Utc::now() + call.delay;
                run.due = Some(run.due.map_or(due, |other| other.min(due)));
            });
        }
    }

    /// Register a run without its place in the line; for the store suite.
    async fn register(&self, request: &RateRequest) -> InvocationId {
        let call = CallDTO::new(request.key.task_id.clone(), SerializedArguments::new());
        let id = self
            .orchestrator()
            .register_invocation(&call)
            .await
            .unwrap();
        let invocation = InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone());
        self.backends
            .state_backend
            .upsert_invocation(&invocation, &call)
            .await
            .unwrap();
        id
    }

    /// Submit `count` runs together; the ids are in their order.
    async fn submit(&self, request: &RateRequest, count: usize) -> Vec<InvocationId> {
        self.submit_all(&vec![request.clone(); count]).await
    }

    async fn submit_all(&self, requests: &[RateRequest]) -> Vec<InvocationId> {
        let mut ids = Vec::with_capacity(requests.len());
        if let Some(publication) = &self.publication {
            let submissions: Vec<_> = requests
                .iter()
                .map(|request| submission(request, true))
                .collect();
            for (submission, request) in submissions.iter().zip(requests) {
                self.remember(&submission.invocation.invocation_id, request, None);
                ids.push(submission.invocation.invocation_id.clone());
            }
            let created = publication.submit_block(submissions).await.unwrap();
            assert_eq!(created, vec![true; requests.len()]);
        } else {
            for request in requests {
                let id = self.register(request).await;
                self.remember(&id, request, None);
                self.queue(self.store.join_line(&id, request).await.unwrap());
                ids.push(id);
            }
        }
        ids
    }

    /// A run with a plain queue entry, as an older version submits it.
    async fn submit_newcomer(&self, request: &RateRequest) -> InvocationId {
        if let Some(publication) = &self.publication {
            let submission = submission(request, false);
            let id = submission.invocation.invocation_id.clone();
            assert!(publication.submit(submission).await.unwrap());
            self.remember(&id, request, None);
            id
        } else {
            let id = self.register(request).await;
            self.remember(&id, request, Some(Utc::now()));
            id
        }
    }

    /// The next entry a worker is offered, and its queue.
    async fn deliver(&self) -> Option<(Delivery, &'static str)> {
        for queue in QUEUES {
            let delivery = if self.publication.is_some() {
                self.broker()
                    .deliver_for_language_from_queue(TaskLanguage::Rust, queue)
                    .await
                    .unwrap()
            } else {
                self.deliver_called(queue)
            };
            if let Some(delivery) = delivery {
                return Some((delivery, queue));
            }
        }
        None
    }

    fn deliver_called(&self, queue: &str) -> Option<Delivery> {
        let now = Utc::now();
        let mut runs = self.runs.lock().unwrap();
        let mut next: Option<&mut Run> = None;
        for run in runs.iter_mut() {
            let due = run.request.route.queue == queue && run.due.is_some_and(|due| due <= now);
            let goes_first = next
                .as_ref()
                .is_none_or(|next| run.request.route.priority > next.request.route.priority);
            if due && goes_first {
                next = Some(run);
            }
        }
        let run = next?;
        run.due = None;
        Some(Delivery::new(run.id.clone(), None))
    }

    /// A worker takes the run. Without an entry it was offered because somebody
    /// waits for it.
    async fn claim(&self, id: &InvocationId, entry: Option<i64>) -> RustvelloResult<RatedClaim> {
        let request = self.request_of(id);
        if let Some(publication) = &self.publication {
            let claim = publication
                .claim_rated(id, &self.runner, entry, &request)
                .await?;
            return Ok(claim.expect("claim_rated is supported"));
        }
        match self.store.take_start(id, &request).await? {
            RateAnswer::Start { waited, calls } => {
                self.queue(calls);
                let record = self
                    .orchestrator()
                    .set_invocation_status(id, InvocationStatus::Pending, Some(&self.runner))
                    .await?;
                Ok(RatedClaim::started(record, waited))
            }
            RateAnswer::Wait { calls } => {
                self.queue(calls);
                Ok(RatedClaim::waiting(None))
            }
        }
    }

    /// Workers take everything that is due; returns what started, in order.
    async fn run_due(&self) -> Vec<InvocationId> {
        let mut started = Vec::new();
        let mut refused = HashSet::new();
        while let Some((delivery, _)) = self.deliver().await {
            let id = delivery.invocation_id;
            if is_started(&self.claim(&id, delivery.entry).await.unwrap()) {
                started.push(id);
            } else {
                assert!(
                    refused.insert(id),
                    "a refused run is offered before its time"
                );
            }
        }
        started
    }

    /// Let `by` pass for the key of `request`.
    async fn age(&self, request: &RateRequest, by: Duration) {
        self.store.age_for_testing(&request.key, by).await.unwrap();
        for run in self.runs.lock().unwrap().iter_mut() {
            if run.request.key == request.key {
                run.due = run.due.map(|due| due - by);
            }
        }
    }

    async fn set_status(&self, id: &InvocationId, status: InvocationStatus) {
        if let Some(publication) = &self.publication {
            let change = PublicationChange::Status(status);
            self.change(publication.as_ref(), id, change).await;
        } else {
            self.orchestrator()
                .set_invocation_status(id, status, Some(&self.runner))
                .await
                .unwrap();
        }
    }

    async fn change(
        &self,
        publication: &dyn RuntimePublication,
        id: &InvocationId,
        change: PublicationChange,
    ) {
        publication
            .change(id, &self.runner, change, false)
            .await
            .unwrap()
            .expect("the change was made");
    }

    /// End the run without a start: cancelled or dropped.
    async fn leave(&self, id: &InvocationId, status: InvocationStatus) {
        self.set_status(id, status).await;
        if self.publication.is_none() {
            self.with_run(id, |run| run.due = None);
            self.queue(self.store.leave_line(id).await.unwrap());
        }
    }

    async fn cancel(&self, id: &InvocationId) {
        self.leave(id, InvocationStatus::Cancelled).await;
    }

    /// End a run that a worker has.
    async fn finish(&self, id: &InvocationId) {
        self.set_status(id, InvocationStatus::Running).await;
        if let Some(publication) = &self.publication {
            let success = PublicationChange::Success(Payload::inline("null"));
            self.change(publication.as_ref(), id, success).await;
        } else {
            self.set_status(id, InvocationStatus::Success).await;
        }
    }

    /// A run that a worker has fails and is queued again.
    async fn retry(&self, id: &InvocationId) {
        self.set_status(id, InvocationStatus::Running).await;
        if let Some(publication) = &self.publication {
            let retry = PublicationChange::Retry {
                route: self.request_of(id).route,
                error: None,
            };
            self.change(publication.as_ref(), id, retry).await;
        } else {
            self.set_status(id, InvocationStatus::Retry).await;
            self.with_run(id, |run| run.due = Some(Utc::now()));
        }
    }

    /// A worker that knows nothing of the limit takes and ends the next run.
    async fn run_on_older_worker(&self) -> Option<InvocationId> {
        let (delivery, _) = self.deliver().await?;
        let id = delivery.invocation_id;
        let claimed = match (&self.publication, delivery.entry) {
            (Some(publication), Some(entry)) => publication
                .claim_delivered(&id, &self.runner, entry)
                .await
                .unwrap()
                .is_some(),
            _ => false,
        };
        if !claimed {
            self.set_status(&id, InvocationStatus::Pending).await;
        }
        self.finish(&id).await;
        Some(id)
    }

    /// What the maintenance pass does for one key.
    async fn repair(&self, request: &RateRequest, policy: Option<RatePolicy>) -> Vec<RateCall> {
        let calls = self.store.repair_line(&request.key, policy).await.unwrap();
        if self.publication.is_some() {
            assert_eq!(calls, [], "a store that owns the queue queues itself");
        }
        self.queue(calls.clone());
        calls
    }

    async fn lines(&self) -> Vec<RateKey> {
        self.store.lines(None, 1000).await.unwrap()
    }

    async fn view(&self, request: &RateRequest) -> RateLimitView {
        self.store
            .get_rate_limit(&request.key)
            .await
            .unwrap()
            .expect("the key is known")
    }

    /// Starts counted for the key. Over all periods, so that a test does not
    /// depend on when a period begins.
    async fn counted_starts(&self, request: &RateRequest) -> u64 {
        self.view(request)
            .await
            .starts
            .iter()
            .map(|w| w.starts)
            .sum()
    }

    /// Those of `ids` that stand in a line, in the order of `ids`.
    async fn waits(&self, ids: &[InvocationId]) -> Vec<RateWait> {
        let waits = self.store.rate_waits(ids).await.unwrap();
        let mut ordered = Vec::with_capacity(waits.len());
        for id in ids {
            ordered.extend(
                waits
                    .iter()
                    .filter(|wait| wait.invocation_id == *id)
                    .cloned(),
            );
        }
        assert_eq!(ordered.len(), waits.len(), "each asked run once: {waits:?}");
        ordered
    }

    /// Of `ids`, those in a line and whether they are called.
    async fn line_of(&self, ids: &[InvocationId]) -> Vec<(InvocationId, bool)> {
        self.waits(ids)
            .await
            .into_iter()
            .map(|wait| (wait.invocation_id, wait.due.is_some()))
            .collect()
    }

    async fn due(&self, id: &InvocationId) -> DateTime<Utc> {
        let waits = self.waits(std::slice::from_ref(id)).await;
        waits
            .first()
            .and_then(|wait| wait.due)
            .unwrap_or_else(|| panic!("the run is called: {waits:?}"))
    }
}

fn is_started(claim: &RatedClaim) -> bool {
    matches!(claim, RatedClaim::Started { .. })
}

/// `limit` as a user writes it, for the task `task`; an empty `key` is a limit on
/// the whole task.
fn request(task: &str, key: &str, limit: &str, burst: u32) -> RateRequest {
    let label = if key.is_empty() {
        String::new()
    } else {
        format!("{{customer_id: {key}}}")
    };
    RateRequest::new(
        RateKey::new(test_task_id(task), key),
        label,
        policy(limit, burst),
        PublicationRoute {
            queue: QUEUES[0].to_owned(),
            priority: 0.0,
        },
    )
}

fn policy(limit: &str, burst: u32) -> RatePolicy {
    RatePolicy::new(limit.parse().unwrap(), Some(burst)).unwrap()
}

fn with_priority(request: &RateRequest, priority: f64) -> RateRequest {
    let mut request = request.clone();
    request.route.priority = priority;
    request
}

fn submission(request: &RateRequest, in_line: bool) -> SubmissionPublication {
    let call = CallDTO::new(request.key.task_id.clone(), SerializedArguments::new());
    SubmissionPublication {
        invocation: InvocationDTO::new(
            InvocationId::new(),
            call.task_id.clone(),
            call.call_id.clone(),
        ),
        call,
        runner_id: RunnerId::from_string("rate-suite-client"),
        runner_context: None,
        workflow_root: false,
        cc_arguments: None,
        route: request.route.clone(),
        rate: in_line.then(|| request.clone()),
    }
}

#[track_caller]
fn assert_same_time(actual: DateTime<Utc>, expected: DateTime<Utc>) {
    let late = (actual - expected).num_milliseconds();
    assert!(
        actual >= expected && late <= ROUNDING_MS,
        "{actual} is not {expected}"
    );
}

// ---------------------------------------------------------------------------
// Both kinds of stores
// ---------------------------------------------------------------------------

/// A quiet key lets its burst start at once, then one run per gap, exactly when
/// the monitor says. A long quiet time brings the burst back, not more.
pub async fn test_burst_then_one_per_gap(line: Arc<Line>) {
    let limit = request("burst", "", "1/h", 3);
    let ids = line.submit(&limit, 5).await;
    let called: Vec<_> = line.line_of(&ids).await.iter().map(|(_, c)| *c).collect();
    assert_eq!(called, [true, true, true, false, false]);

    assert_eq!(line.run_due().await, ids[..3]);
    let view = line.view(&limit).await;
    assert_eq!((view.remaining, view.waiting), (0, 2));
    assert_eq!(line.counted_starts(&limit).await, 3);
    assert_same_time(line.due(&ids[3]).await, view.next_start.unwrap());
    assert_same_time(line.due(&ids[4]).await, view.last_start.unwrap());

    line.age(&limit, 30 * MINUTE).await;
    assert_eq!(line.run_due().await, [], "half a gap is not enough");
    line.age(&limit, 31 * MINUTE).await;
    assert_eq!(line.run_due().await, ids[3..4]);
    line.age(&limit, GAP).await;
    assert_eq!(line.run_due().await, ids[4..]);
    assert_eq!(line.view(&limit).await.waiting, 0);

    line.age(&limit, DAY).await;
    assert_eq!(line.view(&limit).await.remaining, 3);
    let later = line.submit(&limit, 5).await;
    assert_eq!(line.run_due().await, later[..3]);
}

/// No period, wherever it begins, sees more than N + burst - 1 starts, and the
/// first one sees all of them: nothing starts early, nothing late.
pub async fn test_no_period_exceeds_the_bound(line: Arc<Line>) {
    for (task, text, quota, burst) in [("bound_3", "6/h", 6, 3), ("bound_1", "4/h", 4, 1)] {
        let limit = request(task, "", text, burst);
        let ids = line.submit(&limit, 20).await;
        // Half a gap, and a second against rounding.
        let step = HOUR / (2 * quota) + Duration::from_secs(1);
        let mut starts = Vec::new();
        for index in 0..24_u32 {
            // Runs of the other limit may be due too.
            let due = line.run_due().await;
            let started = due.iter().filter(|id| ids.contains(id)).count();
            starts.extend(std::iter::repeat_n(index, started));
            assert_eq!(starts.len() as u32, burst + index / 2, "{text} at {index}");
            line.age(&limit, step).await;
        }
        let most = (quota + burst - 1) as usize;
        let in_period = |first: usize| {
            starts[first..]
                .iter()
                .filter(|index| step * (**index - starts[first]) < HOUR)
                .count()
        };
        assert_eq!(in_period(0), most, "{text}");
        let busiest = (0..starts.len()).map(in_period).max();
        assert!(busiest <= Some(most), "{text}: {starts:?}");
        assert_eq!(line.counted_starts(&limit).await, starts.len() as u64);
    }
}

/// Waiting runs start by priority, then oldest first, and keep queue and
/// priority.
pub async fn test_order_is_priority_then_age(line: Arc<Line>) {
    let limit = request("order", "", "1/h", 1);
    let mut high = with_priority(&limit, 5.0);
    high.route.queue = QUEUES[1].to_owned();
    // Called at once, so the later high priority does not pass it.
    let first = line.submit(&limit, 1).await.remove(0);
    let rest = line
        .submit_all(&[limit.clone(), high.clone(), limit.clone(), high.clone()])
        .await;
    let expected = [&first, &rest[1], &rest[3], &rest[0], &rest[2]];
    for id in expected {
        let (delivery, queue) = line.deliver().await.expect("one run is due");
        assert_eq!(delivery.invocation_id, *id);
        assert_eq!(queue, line.request_of(id).route.queue);
        assert!(is_started(&line.claim(id, delivery.entry).await.unwrap()));
        assert!(line.deliver().await.is_none(), "one at a time");
        line.age(&limit, GAP).await;
    }
    assert_eq!(line.lines().await, []);
}

/// A retry is a start like any other, and goes behind the runs that wait.
pub async fn test_retry_goes_behind_the_line(line: Arc<Line>) {
    let limit = request("retry", "", "1/h", 1);
    let ids = line.submit(&limit, 3).await;
    assert_eq!(line.run_due().await, ids[..1]);
    line.retry(&ids[0]).await;
    assert_eq!(line.run_due().await, []);
    assert_eq!(line.view(&limit).await.waiting, 3);
    for expected in [&ids[1], &ids[2], &ids[0]] {
        line.age(&limit, GAP).await;
        assert_eq!(line.run_due().await, std::slice::from_ref(expected));
    }
    assert_eq!(line.counted_starts(&limit).await, 4);

    // Without a line a retry starts as soon as the limit allows it.
    line.age(&limit, DAY).await;
    line.retry(&ids[0]).await;
    assert_eq!(line.run_due().await, ids[..1]);
}

/// Every key has its own limit, also the empty key of two tasks.
pub async fn test_keys_do_not_share_a_limit(line: Arc<Line>) {
    let limits = [
        request("keys", "k1", "1/h", 1),
        request("keys", "k2", "1/h", 1),
        request("whole_a", "", "1/h", 1),
        request("whole_b", "", "1/h", 1),
    ];
    let mut ids = Vec::new();
    for limit in &limits {
        ids.push(line.submit(limit, 2).await);
    }
    let first: HashSet<_> = ids.iter().map(|ids| ids[0].clone()).collect();
    let started = line.run_due().await;
    assert_eq!(started.len(), limits.len());
    assert_eq!(started.into_iter().collect::<HashSet<_>>(), first);

    line.age(&limits[0], GAP).await;
    assert_eq!(line.run_due().await, ids[0][1..], "time passed for one key");
    for (limit, waiting) in limits.iter().zip([0, 1, 1, 1]) {
        assert_eq!(line.view(limit).await.waiting, waiting, "{:?}", limit.key);
    }
}

/// A cancelled run costs no start, and the next one takes its turn at once.
pub async fn test_cancel_a_called_run(line: Arc<Line>) {
    let limit = request("cancel", "", "1/h", 1);
    let ids = line.submit(&limit, 6).await;
    // Called and due now: the next is due now too.
    line.cancel(&ids[0]).await;
    assert_eq!(line.run_due().await, ids[1..2]);
    assert_eq!(line.counted_starts(&limit).await, 1);

    // Called and due later: the next is due at the same time.
    let due = line.view(&limit).await.next_start.unwrap();
    line.cancel(&ids[2]).await;
    assert_same_time(line.due(&ids[3]).await, due);

    // Waiting: the others stay as they are.
    line.cancel(&ids[4]).await;
    let expected = [(ids[3].clone(), true), (ids[5].clone(), false)];
    assert_eq!(line.line_of(&ids).await, expected);
    for expected in [&ids[3], &ids[5]] {
        line.age(&limit, GAP).await;
        assert_eq!(line.run_due().await, std::slice::from_ref(expected));
    }
    assert_eq!(line.counted_starts(&limit).await, 3);
    assert_eq!(line.view(&limit).await.waiting, 0);
}

/// Without its limit a task gets every waiting run back, due now.
pub async fn test_a_removed_limit_releases_the_line(line: Arc<Line>) {
    let limit = request("removed", "", "1/h", 1);
    let ids = line.submit(&limit, 5).await;
    assert_eq!(line.run_due().await, ids[..1]);
    for _ in 0..10 {
        if !line.lines().await.contains(&limit.key) {
            break;
        }
        line.repair(&limit, None).await;
    }
    assert_eq!(line.lines().await, []);
    assert_eq!(line.waits(&ids).await, []);
    let mut released = HashSet::new();
    while let Some(id) = line.run_on_older_worker().await {
        assert!(released.insert(id), "a run was queued twice");
    }
    assert_eq!(released, ids[1..].iter().cloned().collect());
}

/// `next_at` far ahead of the clock, as after the clock went back, or after the
/// limit was raised. It is cut to one burst from now, and the cut value is stored:
/// computed anew each time, it would move along with the clock.
pub async fn test_a_clock_that_went_back(line: Arc<Line>) {
    let slow = request("clock", "", "1/d", 5);
    assert_eq!(line.submit(&slow, 5).await, line.run_due().await);
    // `next_at` is five days ahead now.
    let limit = request("clock", "", "1/h", 1);
    let id = line.submit(&limit, 1).await.remove(0);
    assert!(!is_started(&line.claim(&id, None).await.unwrap()));
    line.age(&limit, 61 * MINUTE).await;
    assert_eq!(line.run_due().await, [id]);

    // A run that was called before: its repair brings it forward, and stores the
    // cut value too, so it starts the first time it is offered.
    let slow = request("clock_repair", "", "1/d", 1);
    let ids = line.submit(&slow, 2).await;
    assert_eq!(line.run_due().await, ids[..1]);
    let limit = request("clock_repair", "", "1/h", 1);
    line.with_run(&ids[1], |run| run.request = limit.clone());
    line.repair(&limit, Some(limit.policy)).await;
    line.age(&limit, 30 * MINUTE).await;
    assert_eq!(line.run_due().await, []);
    line.age(&limit, 31 * MINUTE).await;
    assert_eq!(line.run_due().await, ids[1..]);
}

/// Workers that decide at the same moment never exceed the burst, and those that
/// were refused all start later, one per gap.
pub async fn test_twenty_claims_at_once(line: Arc<Line>) {
    for (task, burst) in [("race_1", 1), ("race_5", 5)] {
        let limit = request(task, "", "1/h", burst);
        let mut ids = Vec::new();
        for _ in 0..20 {
            ids.push(line.submit_newcomer(&limit).await);
        }
        let mut claims = tokio::task::JoinSet::new();
        for _ in 0..20 {
            let (delivery, _) = line.deliver().await.expect("all are offered");
            let line = Arc::clone(&line);
            claims.spawn(async move {
                let id = delivery.invocation_id;
                let claim = line.claim(&id, delivery.entry).await.unwrap();
                (id, is_started(&claim))
            });
        }
        let mut started = HashSet::new();
        while let Some(claim) = claims.join_next().await {
            let (id, starts) = claim.unwrap();
            if starts {
                started.insert(id);
            }
        }
        assert_eq!(started.len(), burst as usize);
        assert_eq!(line.counted_starts(&limit).await, u64::from(burst));
        let in_line = line.line_of(&ids).await;
        assert_eq!(in_line.len(), 20 - burst as usize);
        let called = in_line.iter().filter(|(_, called)| *called).count();
        assert_eq!(called, burst as usize);

        // No start in between is lost, whoever reserved which place first.
        let waits = line.store.rate_waits(&ids).await.unwrap();
        let mut due: Vec<_> = waits.iter().filter_map(|wait| wait.due).collect();
        due.sort();
        for (earlier, later) in due.iter().zip(&due[1..]) {
            let gap = (*later - *earlier).num_milliseconds();
            assert!((gap - 3_600_000).abs() <= ROUNDING_MS, "a hole: {due:#?}");
        }

        for _ in burst..20 {
            line.age(&limit, GAP).await;
            let next = line.run_due().await;
            assert_eq!(next.len(), 1, "one per gap");
            started.extend(next);
        }
        assert_eq!(started, ids.into_iter().collect());
        assert_eq!(line.view(&limit).await.waiting, 0);
    }
}

/// The claim of a called run before its time is refused and changes nothing: it
/// keeps its turn.
pub async fn test_a_called_run_keeps_its_turn(line: Arc<Line>) {
    let limit = request("early", "", "1/h", 1);
    let ids = line.submit(&limit, 3).await;
    assert_eq!(line.run_due().await, ids[..1]);
    let due = line.due(&ids[1]).await;
    for id in &ids[1..] {
        assert!(!is_started(&line.claim(id, None).await.unwrap()));
    }
    let expected = [(ids[1].clone(), true), (ids[2].clone(), false)];
    assert_eq!(line.line_of(&ids).await, expected);
    let moved = (line.due(&ids[1]).await - due).num_milliseconds().abs();
    assert!(moved <= ROUNDING_MS, "due moved by {moved} ms");
    line.age(&limit, GAP).await;
    assert_eq!(line.run_due().await, ids[1..2]);
}

/// The line goes on after an older worker, which does not know the limit, took
/// the called run. Repeating the repair changes nothing.
pub async fn test_repair_after_an_older_worker(line: Arc<Line>) {
    let limit = request("older_worker", "", "1/h", 1);
    let ids = line.submit(&limit, 4).await;
    assert_eq!(line.run_on_older_worker().await.as_ref(), Some(&ids[0]));
    line.repair(&limit, Some(limit.policy)).await;
    let expected = [
        (ids[1].clone(), true),
        (ids[2].clone(), false),
        (ids[3].clone(), false),
    ];
    assert_eq!(line.line_of(&ids).await, expected);
    assert_eq!(line.view(&limit).await.waiting, 3);

    assert_eq!(line.run_due().await, ids[1..2]);
    let due = line.due(&ids[2]).await;
    for _ in 0..2 {
        assert_eq!(line.repair(&limit, Some(limit.policy)).await, []);
    }
    assert_eq!(line.due(&ids[2]).await, due);
    assert_eq!(line.view(&limit).await.waiting, 2);
    for expected in &ids[2..] {
        line.age(&limit, GAP).await;
        assert_eq!(line.run_due().await, std::slice::from_ref(expected));
    }
}

/// Submissions, refusals, retries, cancels, older workers and repairs mixed:
/// every run starts or is cancelled, and none starts twice.
pub async fn test_no_run_is_lost(line: Arc<Line>) {
    let limit = request("never_lost", "", "1/m", 2);
    let mut ids: Vec<InvocationId> = Vec::new();
    let mut ended = HashSet::new();
    let mut retried = HashSet::new();
    for step in 0..100 {
        if step < 3 {
            ids.extend(line.submit(&limit, 8).await);
        }
        if step % 5 == 1 {
            if let Some((id, _)) = line.line_of(&ids).await.pop() {
                line.cancel(&id).await;
                assert!(ended.insert(id));
            }
        }
        if step % 7 == 3 {
            if let Some(id) = line.run_on_older_worker().await {
                assert!(ended.insert(id));
            }
            line.repair(&limit, Some(limit.policy)).await;
        }
        for id in line.run_due().await {
            if retried.len() < 4 && retried.insert(id.clone()) {
                line.retry(&id).await;
            } else {
                line.finish(&id).await;
                assert!(ended.insert(id), "a run started twice");
            }
        }
        if step >= 3 && ended.len() == ids.len() {
            break;
        }
        line.age(&limit, Duration::from_secs(61)).await;
    }
    assert_eq!(ended.len(), 24, "still open: {:?}", line.waits(&ids).await);
    assert_eq!(retried.len(), 4);
    assert_eq!(line.view(&limit).await.waiting, 0);
    assert_eq!(line.lines().await, []);
}

/// A run in a line is not offered because somebody waits for it: it comes from
/// its queue when it is called.
pub async fn test_waited_for_skips_the_line(line: Arc<Line>) {
    let limit = request("waited_for", "", "1/h", 1);
    let mut waited = line.submit(&limit, 2).await;
    let other = request("not_limited", "", "1/h", 1);
    let plain = line.submit_newcomer(&other).await;
    let waiter = line.submit_newcomer(&other).await;
    waited.push(plain.clone());
    let orchestrator = line.orchestrator();
    orchestrator
        .set_waiting_for_many(&waiter, &waited)
        .await
        .unwrap();
    assert_eq!(orchestrator.get_waited_for(10).await.unwrap(), [plain]);
}

/// Keys with a line, in pages; the runs in it; and the lines per task.
pub async fn test_lines_and_their_runs(line: Arc<Line>) {
    let done = request("lines_a", "k0", "1/h", 1);
    line.submit(&done, 1).await;
    assert_eq!(line.run_due().await.len(), 1);
    assert_eq!(line.lines().await, [], "nothing waits");
    assert_eq!(line.store.waiting_by_task(10).await.unwrap(), []);

    let limits = [
        request("lines_a", "k1", "1/h", 1),
        request("lines_a", "k2", "1/h", 1),
        request("lines_b", "", "1/h", 1),
    ];
    // Not in the order of the keys.
    let last = line.submit(&limits[2], 1).await;
    let second = line.submit(&limits[1], 1).await;
    let first = line.submit(&limits[0], 3).await;
    let keys: Vec<_> = limits.iter().map(|limit| limit.key.clone()).collect();
    assert_eq!(line.lines().await, keys);
    let store = &line.store;
    assert_eq!(store.lines(None, 2).await.unwrap(), keys[..2]);
    assert_eq!(store.lines(Some(&keys[0]), 1).await.unwrap(), keys[1..2]);
    assert_eq!(store.lines(Some(&keys[2]), 9).await.unwrap(), []);

    let tasks = [(keys[0].task_id.clone(), 4), (keys[2].task_id.clone(), 1)];
    assert_eq!(store.waiting_by_task(10).await.unwrap(), tasks);
    assert_eq!(store.waiting_by_task(1).await.unwrap(), tasks[..1]);

    let mut asked = [first, second, last].concat();
    asked.push(InvocationId::new());
    let waits = line.waits(&asked).await;
    assert_eq!(waits.len(), 5, "the unknown run is left out");
    for wait in &waits[..3] {
        assert_eq!((&wait.key, wait.policy), (&keys[0], limits[0].policy));
        let age = (Utc::now() - wait.since).num_seconds().abs();
        assert!(age < 60, "joined {age} s ago");
    }
    let called: Vec<_> = waits.iter().map(|wait| wait.due.is_some()).collect();
    assert_eq!(called, [true, false, false, true, true]);
    assert_eq!(line.waits(&[]).await, []);
}

/// The list for the monitor: longest lines first, in pages, without the starts of
/// each period; one key comes with them.
pub async fn test_pages_of_limits(line: Arc<Line>) {
    let quiet = request("page_a", "k0", "10/m", 2);
    line.submit(&quiet, 1).await;
    assert_eq!(line.run_due().await.len(), 1);
    let short = request("page_a", "k1", "1/h", 1);
    line.submit(&short, 1).await;
    let long = request("page_b", "", "1/h", 1);
    line.submit(&long, 3).await;

    let page = |task: Option<&RateRequest>, limit, offset| {
        let query = RateLimitQuery {
            task_id: task.map(|request| request.key.task_id.clone()),
            limit,
            offset,
        };
        let store = Arc::clone(&line.store);
        async move {
            let page = store.list_rate_limits(&query).await.unwrap();
            assert!(page.rate_limits.iter().all(|view| view.starts.is_empty()));
            let lines: Vec<_> = page
                .rate_limits
                .iter()
                .map(|view| (view.partition_key.clone(), view.waiting))
                .collect();
            (lines, page.has_more)
        }
    };
    let row = |key: &str, waiting| (key.to_owned(), waiting);
    let all = vec![row("", 3), row("k1", 1), row("k0", 0)];
    assert_eq!(page(None, MAX_RATE_PAGE, 0).await, (all.clone(), false));
    assert_eq!(page(None, 2, 0).await, (all[..2].to_vec(), true));
    assert_eq!(page(None, 2, 2).await, (all[2..].to_vec(), false));
    let of_a = page(Some(&quiet), MAX_RATE_PAGE, 0).await;
    assert_eq!(of_a, (all[1..].to_vec(), false));

    let view = line.view(&quiet).await;
    assert_eq!(view.task_id, quiet.key.task_id.to_string());
    assert_eq!(view.label, "{customer_id: k0}");
    assert_eq!(view.limit, "10/m");
    assert_eq!((view.quota, view.window, view.burst), (10, 60, 2));
    assert_eq!((view.next_start, view.last_start), (None, None));
    assert_eq!(line.counted_starts(&quiet).await, 1);
    let unknown = RateKey::new(quiet.key.task_id.clone(), "k9");
    assert!(line.store.get_rate_limit(&unknown).await.unwrap().is_none());
}

/// An idle key is forgotten, a key with a line never. A forgotten key is free.
pub async fn test_forget_idle_keys(line: Arc<Line>) {
    let idle = request("idle", "", "1/h", 1);
    line.submit(&idle, 1).await;
    assert_eq!(line.run_due().await.len(), 1);
    let busy = request("busy", "", "1/h", 1);
    let ids = line.submit(&busy, 2).await;

    line.store.forget_idle(RATE_IDLE, 100).await.unwrap();
    line.view(&idle).await;
    for limit in [&idle, &busy] {
        line.age(limit, 3 * HOUR).await;
    }
    assert!(line.store.forget_idle(RATE_IDLE, 100).await.unwrap() >= 1);
    assert!(line
        .store
        .get_rate_limit(&idle.key)
        .await
        .unwrap()
        .is_none());
    assert_eq!(line.view(&busy).await.waiting, 2);
    assert_eq!(line.run_due().await, ids[..1]);

    let again = line.submit(&idle, 1).await;
    assert_eq!(line.run_due().await, again);
}

// ---------------------------------------------------------------------------
// Only a publication
// ---------------------------------------------------------------------------

/// A refusal leaves status, history and concurrency place as they are; the start
/// writes how long the run waited.
pub async fn test_a_refusal_writes_no_status(line: Arc<Line>) {
    let limit = request("refusal", "k0", "1/h", 1);
    let ids = line.submit(&limit, 3).await;
    assert_eq!(line.run_due().await, ids[..1]);
    let id = &ids[1];
    let mut one_place = TaskConfig::default();
    one_place.concurrency_control = ConcurrencyControlType::Task;
    one_place.running_concurrency = Some(1);
    let place = |id: InvocationId| {
        let (line, config) = (Arc::clone(&line), one_place.clone());
        async move {
            line.orchestrator()
                .try_acquire_concurrency_slot(
                    &id,
                    &test_task_id("refusal"),
                    &config,
                    Some(&SerializedArguments::new()),
                )
                .await
                .unwrap()
        }
    };
    assert!(place(id.clone()).await);

    let due = line.due(id).await;
    for (id, expected) in [(id, Some(due)), (&ids[2], None)] {
        match line.claim(id, None).await.unwrap() {
            RatedClaim::Waiting { due, .. } => {
                assert_eq!(due.is_some(), expected.is_some());
                if let (Some(due), Some(expected)) = (due, expected) {
                    let apart = (due - expected).num_milliseconds().abs();
                    assert!(apart <= ROUNDING_MS, "{due} is not {expected}");
                }
            }
            claim => panic!("over the limit: {claim:?}"),
        }
        let record = line.orchestrator().get_invocation_status(id).await.unwrap();
        assert_eq!(record.status, InvocationStatus::Registered);
        let history = line.backends.state_backend.get_history(id).await.unwrap();
        assert_eq!(history.len(), 1, "{history:?}");
    }
    assert!(
        !place(ids[2].clone()).await,
        "the refused run has the place"
    );

    line.age(&limit, GAP).await;
    let wait = line.waits(std::slice::from_ref(id)).await.remove(0);
    assert_eq!(wait.key_words().as_deref(), Some("customer k0"));
    let (delivery, _) = line.deliver().await.expect("the run is due");
    assert_eq!(delivery.invocation_id, *id);
    match line.claim(id, delivery.entry).await.unwrap() {
        RatedClaim::Started { record, waited, .. } => {
            assert_eq!(record.status, InvocationStatus::Pending);
            assert_eq!(record.runner_id.as_ref(), Some(&line.runner));
            assert!(waited >= Some(HOUR), "{waited:?}");
        }
        claim => panic!("the run is due: {claim:?}"),
    }
    let history = line.backends.state_backend.get_history(id).await.unwrap();
    let pending = history
        .iter()
        .find(|entry| entry.status_record.status == InvocationStatus::Pending)
        .expect("the start is in the history");
    let note = pending.message.as_deref().and_then(HistoryNote::parse);
    let Some(HistoryNote::Rated { since, key }) = note else {
        panic!("no wait in {pending:?}");
    };
    assert_eq!(key, wait.key_words(), "the wait keeps its name");
    let apart = (since - wait.since).num_milliseconds().abs();
    assert!(apart <= ROUNDING_MS, "{since} is not {}", wait.since);
}

/// A run that never stood in the line starts without a wait.
pub async fn test_a_newcomer_did_not_wait(line: Arc<Line>) {
    let limit = request("newcomer", "", "1/h", 1);
    let id = line.submit_newcomer(&limit).await;
    let (delivery, _) = line.deliver().await.unwrap();
    match line.claim(&id, delivery.entry).await.unwrap() {
        RatedClaim::Started { waited, .. } => assert_eq!(waited, None),
        claim => panic!("nothing is before it: {claim:?}"),
    }
    let history = line.backends.state_backend.get_history(&id).await.unwrap();
    let waits = history
        .iter()
        .filter_map(|entry| waited_since(entry.message.as_deref()?))
        .count();
    assert_eq!(waits, 0);
}

/// Several workers claim one run: one gets it, the others lose the race.
pub async fn test_one_run_claimed_by_many(line: Arc<Line>) {
    // The burst covers them all, so only the status keeps them apart.
    let limit = request("one_run", "", "1/h", 8);
    let id = line.submit(&limit, 1).await.remove(0);
    let (delivery, _) = line.deliver().await.unwrap();
    let mut claims = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let (line, limit, delivery) = (Arc::clone(&line), limit.clone(), delivery.clone());
        claims.spawn(async move {
            line.publication()
                .claim_rated(
                    &delivery.invocation_id,
                    &RunnerId::new(),
                    delivery.entry,
                    &limit,
                )
                .await
        });
    }
    let mut started = 0;
    while let Some(claim) = claims.join_next().await {
        match claim.unwrap() {
            Ok(Some(RatedClaim::Started { .. })) => started += 1,
            Err(RustvelloError::InvalidStatusTransition { .. }) => {}
            other => panic!("neither the winner nor a lost race: {other:?}"),
        }
    }
    assert_eq!(started, 1);
    // A lost race may waste a start where there is no transaction.
    assert!((1..=8).contains(&line.counted_starts(&limit).await));
    assert_eq!(line.waits(&[id]).await, []);
    assert!(line.deliver().await.is_none());
}

/// Runs that wait for their rate are not counted as queued, and are not
/// delivered because somebody waits for them.
pub async fn test_waiting_runs_are_not_queued(line: Arc<Line>) {
    let limit = request("counts", "", "1/h", 1);
    let ids = line.submit(&limit, 5).await;
    let queues = [QUEUES[0].to_owned()];
    let broker = line.broker();
    let queued = broker.count_invocations_in_queues(&queues, None).await;
    assert_eq!(queued.unwrap(), 1, "only the called run");
    assert_eq!(broker.count_invocations(None).await.unwrap(), 1);
    if broker.delivers_waited() {
        let delivery = broker
            .deliver_waited(&ids[1..], TaskLanguage::Rust, &queues)
            .await
            .unwrap();
        assert_eq!(delivery, None);
    }
    assert_eq!(line.run_due().await, ids[..1]);
}

/// Submitting the same runs again changes nothing, before and after the start.
pub async fn test_a_replay_joins_once(line: Arc<Line>) {
    let limit = request("replay", "", "1/h", 1);
    let block: Vec<_> = (0..3).map(|_| submission(&limit, true)).collect();
    let ids: Vec<_> = block
        .iter()
        .map(|submission| submission.invocation.invocation_id.clone())
        .collect();
    for id in &ids {
        line.remember(id, &limit, None);
    }
    let publication = line.publication();
    assert_eq!(
        publication.submit_block(block.clone()).await.unwrap(),
        [true; 3]
    );
    assert_eq!(
        publication.submit_block(block.clone()).await.unwrap(),
        [false; 3]
    );
    assert_eq!(line.view(&limit).await.waiting, 3);
    assert_eq!(line.run_due().await, ids[..1]);
    assert!(!publication.submit(block[0].clone()).await.unwrap());
    let expected = [(ids[1].clone(), true), (ids[2].clone(), false)];
    assert_eq!(line.line_of(&ids).await, expected);
    assert_eq!(line.view(&limit).await.waiting, 2);
}

/// A worker that dies between delivery and claim costs a delay, not the run.
pub async fn test_a_delivery_without_a_claim_comes_back(line: Arc<Line>) {
    let limit = request("lease", "", "1/h", 1);
    let ids = line.submit(&limit, 2).await;
    let (delivery, _) = line.deliver().await.unwrap();
    assert_eq!(delivery.invocation_id, ids[0]);
    assert!(line.deliver().await.is_none(), "leased, and the next waits");
    line.age(&limit, GAP).await;
    assert_eq!(line.run_due().await, ids[..1]);
    line.age(&limit, GAP).await;
    assert_eq!(line.run_due().await, ids[1..]);
}

/// Runs that the concurrency limit drops or parks leave the line, and the next
/// one is called. A parked run that wakes goes behind the line.
pub async fn test_dropped_and_parked_runs_leave_the_line(line: Arc<Line>) {
    let limit = request("parked", "", "1/h", 1);
    let task = limit.key.task_id.clone();
    let ids = line.submit(&limit, 4).await;
    assert_eq!(line.run_due().await, ids[..1]);
    let mut one_place = TaskConfig::default();
    one_place.concurrency_control = ConcurrencyControlType::Task;
    one_place.running_concurrency = Some(1);
    assert!(line
        .orchestrator()
        .try_acquire_concurrency_slot(
            &ids[0],
            &task,
            &one_place,
            Some(&SerializedArguments::new())
        )
        .await
        .unwrap());

    line.leave(&ids[1], InvocationStatus::ConcurrencyControlledFinal)
        .await;
    let expected = [(ids[2].clone(), true), (ids[3].clone(), false)];
    assert_eq!(line.line_of(&ids).await, expected);

    let parked = ParkedInvocation::new(ids[2].clone(), task.clone(), None, 1, QUEUES[0], 0.0);
    line.change(line.publication(), &ids[2], PublicationChange::Park(parked))
        .await;
    assert_eq!(line.line_of(&ids).await, [(ids[3].clone(), true)]);
    assert_eq!(line.view(&limit).await.waiting, 1);

    if line.publication().wakes_parked_in_transaction() {
        line.finish(&ids[0]).await;
        assert_eq!(line.run_due().await, [], "the woken run is refused");
        for expected in [&ids[3], &ids[2]] {
            line.age(&limit, GAP).await;
            assert_eq!(line.run_due().await, std::slice::from_ref(expected));
        }
    }
}

// ---------------------------------------------------------------------------
// Only a store beside a queue
// ---------------------------------------------------------------------------

/// A called run whose queue entry got lost is called again, but not too soon.
pub async fn test_a_lost_call_is_repeated(line: Arc<Line>) {
    let limit = request("lost_call", "", "1/h", 1);
    let ids = line.submit(&limit, 2).await;
    assert!(
        line.deliver().await.is_some(),
        "taken, then the worker dies"
    );
    assert_eq!(line.repair(&limit, Some(limit.policy)).await, []);
    line.age(&limit, RATE_CALL_LOST_AFTER + Duration::from_secs(1))
        .await;
    let calls = line.repair(&limit, Some(limit.policy)).await;
    let called: Vec<_> = calls.iter().map(|call| &call.invocation_id).collect();
    assert_eq!(called, [&ids[0]]);
    assert_eq!(line.run_due().await, ids[..1]);
}

/// A run that waits is offered all the same when somebody waits for it. It does not start
/// before its turn, also while a start is free for the run that was called.
pub async fn test_a_waiting_run_keeps_its_place(line: Arc<Line>) {
    let limit = request("offered_early", "", "1/h", 1);
    let ids = line.submit(&limit, 2).await;
    for _ in 0..2 {
        let answer = line.store.take_start(&ids[1], &limit).await.unwrap();
        let RateAnswer::Wait { calls } = answer else {
            panic!("it started before the run that was called");
        };
        assert!(calls.iter().all(|call| call.invocation_id != ids[1]));
    }
    assert_eq!(line.view(&limit).await.waiting, 2);
    assert_eq!(line.run_due().await, ids[..1]);
    line.cancel(&ids[1]).await;
    assert_eq!(line.view(&limit).await.waiting, 0, "it stood there once");
}

/// Joining twice and leaving without a place in a line do nothing.
pub async fn test_join_and_leave_are_idempotent(line: Arc<Line>) {
    let limit = request("idempotent", "", "1/h", 1);
    let ids = line.submit(&limit, 2).await;
    for id in &ids {
        assert_eq!(line.store.join_line(id, &limit).await.unwrap(), []);
    }
    assert_eq!(line.view(&limit).await.waiting, 2);
    let unknown = InvocationId::new();
    assert_eq!(line.store.leave_line(&unknown).await.unwrap(), []);
    line.cancel(&ids[1]).await;
    assert_eq!(line.store.leave_line(&ids[1]).await.unwrap(), []);
    assert_eq!(line.view(&limit).await.waiting, 1);
    assert_eq!(line.run_due().await, ids[..1]);
    assert_eq!(line.store.leave_line(&ids[0]).await.unwrap(), []);
    assert_eq!(line.counted_starts(&limit).await, 1);
}

// ---------------------------------------------------------------------------
// Macros
// ---------------------------------------------------------------------------

/// Tests of a backend whose publication
/// [limits rates](rustvello_core::publication::RuntimePublication::limits_rates):
/// `claim_rated`, the line in `submit_block` and `change`, and the
/// [`RateLimitStore`](rustvello_core::rate::RateLimitStore) without its first
/// three methods, but with `age_for_testing`.
///
/// `$setup` yields `(guard, `[`BackendTriple`](crate::lifecycle::BackendTriple)`)`
/// with an empty database for each test, and may use `.await`. The guard lives as
/// long as the test, for example a container or a temporary directory; `()` if
/// there is none. With `ignored:` the tests are `#[ignore = "requires Docker"]`.
///
/// ```rust,ignore
/// mod rate_suite {
///     use super::*;
///     rustvello_test_suite::rate_publication_suite!(((), make_triple()));
/// }
///
/// // `async fn make_triple() -> (Guard, BackendTriple)`
/// mod rate_suite {
///     use super::*;
///     rustvello_test_suite::rate_publication_suite!(ignored: make_triple().await);
/// }
/// ```
#[macro_export]
macro_rules! rate_publication_suite {
    (ignored: $setup:expr) => {
        $crate::__rate_publication_tests!([ignore = "requires Docker"] $setup);
    };
    ($setup:expr) => {
        $crate::__rate_publication_tests!([] $setup);
    };
}

/// Tests of a [`RateLimitStore`](rustvello_core::rate::RateLimitStore) that takes
/// the starts itself, beside a queue it does not own. All its methods are needed,
/// with `age_for_testing`; the queue is played by the tests.
///
/// `$setup` is as in [`rate_publication_suite!`]; its broker is not used. A backend
/// that has a publication too can run both suites.
///
/// ```rust,ignore
/// mod rate_suite {
///     use super::*;
///     rustvello_test_suite::rate_store_suite!(((), make_triple()));
///     // or, with a container: rate_store_suite!(ignored: make_triple().await);
/// }
/// ```
#[macro_export]
macro_rules! rate_store_suite {
    (ignored: $setup:expr) => {
        $crate::__rate_store_tests!([ignore = "requires Docker"] $setup);
    };
    ($setup:expr) => {
        $crate::__rate_store_tests!([] $setup);
    };
}

/// The tests of [`rate_publication_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __rate_publication_tests {
    ([$($attr:meta)?] $setup:expr) => {
        $crate::__rate_tests!([$($attr)?] $setup, with_publication);
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_refusal_writes_no_status, b => $crate::rate::test_a_refusal_writes_no_status($crate::rate::Line::with_publication(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_newcomer_did_not_wait, b => $crate::rate::test_a_newcomer_did_not_wait($crate::rate::Line::with_publication(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_one_run_claimed_by_many, b => $crate::rate::test_one_run_claimed_by_many($crate::rate::Line::with_publication(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_waiting_runs_are_not_queued, b => $crate::rate::test_waiting_runs_are_not_queued($crate::rate::Line::with_publication(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_replay_joins_once, b => $crate::rate::test_a_replay_joins_once($crate::rate::Line::with_publication(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_delivery_without_a_claim, b => $crate::rate::test_a_delivery_without_a_claim_comes_back($crate::rate::Line::with_publication(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_dropped_and_parked, b => $crate::rate::test_dropped_and_parked_runs_leave_the_line($crate::rate::Line::with_publication(b)));
    };
}

/// The tests of [`rate_store_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __rate_store_tests {
    ([$($attr:meta)?] $setup:expr) => {
        $crate::__rate_tests!([$($attr)?] $setup, with_store);
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_lost_call_is_repeated, b => $crate::rate::test_a_lost_call_is_repeated($crate::rate::Line::with_store(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_waiting_run_keeps_its_place, b => $crate::rate::test_a_waiting_run_keeps_its_place($crate::rate::Line::with_store(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_join_and_leave_are_idempotent, b => $crate::rate::test_join_and_leave_are_idempotent($crate::rate::Line::with_store(b)));
    };
}

/// The tests both rate suites share; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __rate_tests {
    ([$($attr:meta)?] $setup:expr, $kind:ident) => {
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_burst_then_one_per_gap, b => $crate::rate::test_burst_then_one_per_gap($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_no_period_exceeds_the_bound, b => $crate::rate::test_no_period_exceeds_the_bound($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_order, b => $crate::rate::test_order_is_priority_then_age($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_retry_goes_behind_the_line, b => $crate::rate::test_retry_goes_behind_the_line($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_keys_do_not_share, b => $crate::rate::test_keys_do_not_share_a_limit($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_cancel_a_called_run, b => $crate::rate::test_cancel_a_called_run($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_removed_limit, b => $crate::rate::test_a_removed_limit_releases_the_line($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_clock_that_went_back, b => $crate::rate::test_a_clock_that_went_back($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_twenty_claims_at_once, b => $crate::rate::test_twenty_claims_at_once($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_called_run_keeps_its_turn, b => $crate::rate::test_a_called_run_keeps_its_turn($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_repair_after_an_older_worker, b => $crate::rate::test_repair_after_an_older_worker($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_no_run_is_lost, b => $crate::rate::test_no_run_is_lost($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_waited_for_skips_the_line, b => $crate::rate::test_waited_for_skips_the_line($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_lines_and_their_runs, b => $crate::rate::test_lines_and_their_runs($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_pages_of_limits, b => $crate::rate::test_pages_of_limits($crate::rate::Line::$kind(b)));
        $crate::__suite_test!([$($attr)?] $setup, suite_rate_forget_idle_keys, b => $crate::rate::test_forget_idle_keys($crate::rate::Line::$kind(b)));
    };
}
