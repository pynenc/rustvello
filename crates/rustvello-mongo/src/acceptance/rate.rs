//! Rate limits: plans, dues, kills and concurrent changes of one line.

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use mongodb::bson::{doc, DateTime, Document};
use rustvello_core::broker::Broker;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::OrchestratorStatus;
use rustvello_core::publication::{PublicationChange, SubmissionPublication};
use rustvello_core::rate::{
    RateKey, RateLimitQuery, RateLimitStore, RateRequest, RateState, RatedClaim, RATE_QUEUE,
};
use rustvello_proto::identifiers::{InvocationId, TaskLanguage};
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::InvocationStatusRecord;
use rustvello_test_suite::lifecycle::BackendTriple;

use super::kills::kill_at;
use super::{owner, profile, replacement, statements, Fixture, Status};
use crate::orchestrator::rate::{line_of, waiting_entry, Joining, Runs, LIMITS_COL, LINE, RATED};
use crate::orchestrator::serialize_record;

const KEY: &str = "customer-1";
const CANCEL: PublicationChange = PublicationChange::Status(Status::Cancelled);

/// The gap of a limit `1/h`, and a second against rounding.
const GAP: Duration = Duration::from_secs(3601);

mod suite {
    use super::*;

    async fn make_triple() -> ((), BackendTriple) {
        let f = Fixture::new().await;
        let triple = BackendTriple {
            broker: Arc::new(f.broker),
            orchestrator: Arc::new(f.control),
            state_backend: Arc::new(f.state),
        };
        ((), triple)
    }

    rustvello_test_suite::rate_publication_suite!(ignored: make_triple().await);
}

fn policy(limit: &str, burst: u32) -> RatePolicy {
    RatePolicy::new(limit.parse().unwrap(), Some(burst)).unwrap()
}

impl Fixture {
    fn request(&self, key: &str, policy: RatePolicy) -> RateRequest {
        RateRequest::new(RateKey::new(self.task(), key), key, policy, self.route())
    }

    /// One start an hour.
    fn hourly(&self) -> RateRequest {
        self.request(KEY, policy("1/h", 1))
    }

    fn limited(&self, id: &InvocationId, request: RateRequest) -> SubmissionPublication {
        let mut submission = self.submission_of(id.clone());
        submission.rate = Some(request);
        submission
    }

    pub(super) async fn submit_rated(&self) -> RustvelloResult<bool> {
        let submission = self.limited(&self.id, self.hourly());
        self.publication().submit(submission).await
    }

    pub(super) async fn claim_rated(
        &self,
        id: &InvocationId,
        entry: Option<i64>,
    ) -> RustvelloResult<RatedClaim> {
        let claim = self
            .publication()
            .claim_rated(id, &owner(), entry, &self.hourly())
            .await?;
        Ok(claim.expect("claim_rated is supported"))
    }

    /// Submit `count` runs of one key, the fixture's own one first.
    pub(super) async fn submit_line(&self, count: usize) -> Vec<InvocationId> {
        let mut ids = vec![self.id.clone()];
        ids.resize_with(count, InvocationId::new);
        let block = ids
            .iter()
            .map(|id| self.limited(id, self.hourly()))
            .collect();
        self.publication().submit_block(block).await.unwrap();
        ids
    }

    fn rates(&self) -> Arc<dyn RateLimitStore> {
        self.control.rate_limits().unwrap()
    }

    async fn repair(&self) {
        let request = self.hourly();
        let rates = self.rates();
        let calls = rates.repair_line(&request.key, Some(request.policy));
        assert_eq!(calls.await.unwrap(), [], "the queue has them already");
    }

    /// Called and waiting runs of a key: as counted, then as queued.
    async fn counters(&self, key: &str) -> [i64; 4] {
        let line = line_of(&RateKey::new(self.task(), key));
        let limits = self.collection(LIMITS_COL).await;
        let stored = limits.find_one(doc! { "_id": &line }).await.unwrap();
        let counted = |field: &str| {
            stored
                .as_ref()
                .map_or(0, |key| key.get_i64(field).expect(field))
        };
        let called = doc! { LINE: &line, "queue_name": { "$ne": RATE_QUEUE } };
        let waiting = doc! { LINE: &line, "queue_name": RATE_QUEUE };
        [
            counted("called"),
            counted("waiting"),
            self.count("broker_queue", called).await as i64,
            self.count("broker_queue", waiting).await as i64,
        ]
    }

    /// A worker takes everything that is due. Returns how many runs started.
    async fn start_due(&self) -> usize {
        let mut started = 0;
        while let Some(delivery) = self.deliver().await {
            let claim = self.claim_rated(&delivery.invocation_id, delivery.entry);
            if matches!(claim.await.unwrap(), RatedClaim::Started { .. }) {
                started += 1;
            }
        }
        started
    }
}

/// With 100,000 waiting runs, in one line or in 1,000, no statement reads them
/// all. Only a repair counts them, from the index. Everything runs twice, because
/// the server keeps a plan that did well.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn no_statement_reads_the_whole_line() {
    const RUNS: usize = 100_000;
    const MOST_DOCUMENTS: i64 = 4_000;
    const MOST_KEYS: i64 = 6_000;
    for keys in [1, 1_000] {
        let f = Fixture::new().await;
        let requests: Vec<RateRequest> = (0..keys)
            .map(|key| f.request(&format!("k{key}"), policy("1000/s", 1)))
            .collect();
        let registered = InvocationStatusRecord::new(Status::Registered, None);
        let record = serialize_record(&registered).unwrap();
        let ids: Vec<_> = (0..RUNS).map(|_| InvocationId::new()).collect();
        let of_run = |run: usize| &requests[run % keys];
        let mut run = 0;
        for some in ids.chunks(10_000) {
            let (mut entries, mut statuses) = (Vec::new(), Vec::new());
            for id in some {
                entries.push(waiting_entry(Runs::Queue, id, of_run(run), 0));
                statuses.push(doc! {
                    "_id": id.as_str(),
                    "task_id": f.task().to_string(),
                    "status_name": Status::Registered.to_string(),
                    "record": &record,
                    RATED: true,
                });
                run += 1;
            }
            let queue = f.collection("broker_queue").await;
            queue.insert_many(entries).await.unwrap();
            let status = f.collection("orch_status").await;
            status.insert_many(statuses).await.unwrap();
        }
        let joining: Vec<_> = (0..RUNS).map(|run| Some(of_run(run))).collect();
        let joining = Joining::raise(&f.pool, &joining).await.unwrap();
        joining.settle(&f.pool, &vec![true; RUNS]).await;

        let (publication, rates) = (f.publication(), f.rates());
        let first = &requests[0];
        let line = line_of(&first.key);
        let mut log: Vec<(&str, Vec<Document>)> = Vec::new();
        for _ in 0..2 {
            let new = f.limited(&InvocationId::new(), first.clone());
            log.push((
                "submit",
                profile(&f, async || {
                    publication.submit(new).await.unwrap();
                })
                .await,
            ));
            let called = f
                .collection("broker_queue")
                .await
                .find_one(doc! { LINE: &line, "queue_name": { "$ne": RATE_QUEUE } })
                .await
                .unwrap()
                .expect("one is called");
            let called = InvocationId::from_string(called.get_str("invocation_id").unwrap());
            log.push((
                "claim",
                profile(&f, async || {
                    publication
                        .claim_rated(&called, &owner(), None, first)
                        .await
                        .unwrap();
                })
                .await,
            ));
            log.push((
                "deliver waited",
                profile(&f, async || {
                    f.broker
                        .deliver_waited(&ids[..500], TaskLanguage::Rust, &[f.route().queue])
                        .await
                        .unwrap();
                })
                .await,
            ));
            // Not `ids[1_000]`: with 1,000 keys it is the first key's second run,
            // which the second claim starts.
            log.push((
                "waits",
                profile(&f, async || {
                    let waits = rates.rate_waits(&ids[1_001..1_501]).await.unwrap();
                    assert_eq!(waits.len(), 500);
                })
                .await,
            ));
            log.push((
                "lines",
                profile(&f, async || {
                    let lines = rates.lines(None, 64).await.unwrap();
                    assert_eq!(lines.len(), keys.min(64));
                })
                .await,
            ));
            log.push((
                "list",
                profile(&f, async || {
                    let query = RateLimitQuery::default();
                    rates.list_rate_limits(&query).await.unwrap();
                })
                .await,
            ));
            log.push((
                "one key",
                profile(&f, async || {
                    rates.get_rate_limit(&first.key).await.unwrap().unwrap();
                })
                .await,
            ));
            log.push((
                "by task",
                profile(&f, async || {
                    rates.waiting_by_task(10).await.unwrap();
                })
                .await,
            ));
            log.push((
                "forget idle",
                profile(&f, async || {
                    rates.forget_idle(GAP, 1_000).await.unwrap();
                })
                .await,
            ));
            log.push((
                "repair",
                profile(&f, async || {
                    let calls = rates.repair_line(&first.key, Some(first.policy));
                    calls.await.unwrap();
                })
                .await,
            ));
        }
        let mut wrong = Vec::new();
        for (name, statements) in &log {
            assert!(!statements.is_empty(), "{name}: the profiler saw nothing");
            for statement in statements {
                let read = |field: &str| match statement.get(field) {
                    Some(mongodb::bson::Bson::Int64(count)) => *count,
                    Some(mongodb::bson::Bson::Int32(count)) => i64::from(*count),
                    _ => 0,
                };
                let (documents, index_keys) = (read("docsExamined"), read("keysExamined"));
                let plan = statement.get_str("planSummary").unwrap_or_default();
                if plan.contains("COLLSCAN")
                    || documents > MOST_DOCUMENTS
                    || (index_keys > MOST_KEYS && *name != "repair")
                {
                    let command = statement.get("command");
                    wrong.push(format!(
                        "{name}, {keys} keys: {plan}, {documents} documents, \
                         {index_keys} index keys: {command:?}"
                    ));
                }
            }
        }
        f.pool.db().await.unwrap().drop().await.unwrap();
        assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    }
}

/// Catches a statement added to a start or a refusal, whatever the line.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_start_and_a_refusal_take_few_statements() {
    let f = Fixture::new().await;
    f.submit_line(5).await;
    let start = statements(&f, async || {
        let claim = f.claim_rated(&f.id, None).await.unwrap();
        assert!(matches!(claim, RatedClaim::Started { .. }), "{claim:?}");
    })
    .await;
    let newcomer = f.submission_of(InvocationId::new());
    let id = newcomer.invocation.invocation_id.clone();
    f.publication().submit(newcomer).await.unwrap();
    let refusal = statements(&f, async || {
        let claim = f.claim_rated(&id, None).await.unwrap();
        assert!(matches!(claim, RatedClaim::Waiting { .. }), "{claim:?}");
    })
    .await;
    println!("STATEMENTS rated start={start} refusal={refusal}");
    assert!((3..=10).contains(&start), "start: {start}");
    assert!((3..=6).contains(&refusal), "refusal: {refusal}");
}

/// The updates call runs for the same times as the shared algorithm.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn the_calls_are_those_of_the_algorithm() {
    let f = Fixture::new().await;
    let request = f.request(KEY, policy("1/h", 3));
    let submit = async |count: usize| {
        let block = (0..count)
            .map(|_| f.limited(&InvocationId::new(), request.clone()))
            .collect();
        f.publication().submit_block(block).await.unwrap();
    };
    submit(1).await;
    let now = chrono::Utc::now().timestamp_micros();
    let next_at = now + 5 * request.policy.gap_us() / 2;
    let limits = f.collection(LIMITS_COL).await;
    limits
        .update_one(
            doc! { "_id": line_of(&request.key) },
            doc! { "$set": { "next_at": next_at } },
        )
        .await
        .unwrap();
    submit(4).await;
    let state = RateState {
        next_at,
        called: 1,
        waiting: 4,
    };
    let queue = f.collection("broker_queue").await;
    let called: Vec<Document> = queue
        .find(doc! { "queue_name": { "$ne": RATE_QUEUE } })
        .sort(doc! { "_id": 1 })
        .skip(1)
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    let due: Vec<i64> = called
        .iter()
        .map(|entry| entry.get_datetime("not_before").unwrap().timestamp_millis())
        .collect();
    let expected: Vec<i64> = state
        .next_calls(request.policy, now)
        .iter()
        .map(|due| due.div_euclid(1000) + i64::from(due.rem_euclid(1000) > 0))
        .collect();
    assert_eq!(due, expected);
    assert_eq!(due.len(), 2);
    assert_eq!(f.counters(KEY).await, [3, 2, 3, 2]);
}

/// A worker of an older version deletes the entry it was called for and nothing
/// else; the repair goes on with the line, and repeating it changes nothing.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_repair_goes_on_after_an_entry_was_only_deleted() {
    let f = Fixture::new().await;
    f.submit_line(3).await;
    let queue = f.collection("broker_queue").await;
    let own = doc! { "invocation_id": f.id.as_str() };
    queue.delete_one(own).await.unwrap();
    assert_eq!(f.counters(KEY).await, [1, 2, 0, 2]);
    for _ in 0..2 {
        f.repair().await;
        assert_eq!(f.counters(KEY).await, [1, 1, 1, 1]);
    }
}

/// A repair between counting a submission and committing it lowers the counters
/// again. Catches a line that is then found by its counters alone: its run would
/// wait for ever.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_repair_in_the_middle_of_a_submission_loses_nothing() {
    let f = Fixture::new().await;
    let request = f.hourly();
    let joining = Joining::raise(&f.pool, &[Some(&request)]).await.unwrap();
    assert_eq!(f.counters(KEY).await, [0, 1, 0, 0]);
    f.repair().await;
    assert_eq!(f.counters(KEY).await, [0, 0, 0, 0]);

    // What the transaction commits, as far as the line needs it.
    let entry = waiting_entry(Runs::Queue, &f.id, &request, 0);
    let queue = f.collection("broker_queue").await;
    queue.insert_one(entry).await.unwrap();
    let status = doc! {
        "_id": f.id.as_str(),
        "status_name": Status::Registered.to_string(),
        RATED: true,
    };
    let statuses = f.collection("orch_status").await;
    statuses.insert_one(status).await.unwrap();
    joining.settle(&f.pool, &[true]).await;
    assert_eq!(f.counters(KEY).await, [0, 0, 0, 1], "nobody called it");

    assert_eq!(f.rates().lines(None, 10).await.unwrap(), [request.key]);
    f.repair().await;
    assert_eq!(f.counters(KEY).await, [1, 0, 1, 0]);
}

/// The key of a run can change between its submit and its start: it leaves the
/// old line, and both lines go on.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_run_called_in_another_line_changes_to_its_own() {
    let f = Fixture::new().await;
    let old = f.request("before", policy("1/h", 1));
    let block = vec![
        f.limited(&f.id, old.clone()),
        f.limited(&InvocationId::new(), old),
        f.limited(&InvocationId::new(), f.hourly()),
    ];
    f.publication().submit_block(block).await.unwrap();
    // The other line has a run: this one goes behind it.
    let claim = f.claim_rated(&f.id, None).await.unwrap();
    assert!(
        matches!(claim, RatedClaim::Waiting { due: None, .. }),
        "{claim:?}"
    );
    assert_eq!(f.counters("before").await, [1, 0, 1, 0]);
    assert_eq!(f.counters(KEY).await, [1, 1, 1, 1]);
}

/// A transaction of a dead worker hides the first waiting run. Catches a line that
/// stops until the server ends that transaction.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_blocked_run_is_passed_over() {
    let f = Fixture::new().await;
    let ids = f.submit_line(3).await;
    let client = f.pool.client().await.unwrap();
    let mut session = client.start_session().await.unwrap();
    session.start_transaction().await.unwrap();
    f.collection("broker_queue")
        .await
        .delete_one(doc! { "invocation_id": ids[1].as_str() })
        .session(&mut session)
        .await
        .unwrap();

    f.change(CANCEL).await;
    let waits = f.rates().rate_waits(&ids).await.unwrap();
    let called: Vec<_> = waits
        .iter()
        .filter(|wait| wait.due.is_some())
        .map(|wait| &wait.invocation_id)
        .collect();
    assert_eq!(called, [&ids[2]]);
    // The server may have ended it already.
    let _ = session.abort_transaction().await;
    assert_eq!(f.counters(KEY).await, [1, 1, 1, 1]);
}

/// Another task ended or took the run first: the only error allowed here.
fn is_done_or_lost<T>(result: &RustvelloResult<T>) -> bool {
    matches!(
        result,
        Ok(_)
            | Err(RustvelloError::InvalidStatusTransition { .. }
                | RustvelloError::OwnershipViolation { .. })
    )
}

/// Everything at once on two keys. Catches a counter that is raised or lowered
/// twice or never, and a next run that everybody thinks somebody else has called.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn after_many_changes_at_once_the_counters_are_right_and_the_first_are_called() {
    const BURST: u32 = 3;
    let f = Arc::new(Fixture::new().await);
    let policy = policy("200/s", BURST);
    let mut running = tokio::task::JoinSet::new();
    for worker in 0..4_usize {
        let f = Arc::clone(&f);
        running.spawn(async move {
            for round in 0..15 {
                let ids: Vec<_> = (0..6).map(|_| InvocationId::new()).collect();
                let block = ids
                    .iter()
                    .enumerate()
                    .map(|(n, id)| {
                        let key = ["a", "b"][(worker + n) % 2];
                        f.limited(id, f.request(key, policy))
                    })
                    .collect();
                f.publication().submit_block(block).await.unwrap();
                let id = &ids[round % ids.len()];
                let cancelled = f.publication().change(id, &owner(), CANCEL, false).await;
                assert!(is_done_or_lost(&cancelled), "{cancelled:?}");
            }
        });
    }
    for _ in 0..6 {
        let f = Arc::clone(&f);
        running.spawn(async move {
            for _ in 0..60 {
                let Some(delivery) = f.deliver().await else {
                    tokio::task::yield_now().await;
                    continue;
                };
                let id = &delivery.invocation_id;
                let asked = std::slice::from_ref(id);
                let waits = f.rates().rate_waits(asked).await.unwrap();
                let Some(wait) = waits.first() else {
                    continue; // cancelled meanwhile
                };
                let request = f.request(&wait.key.key, policy);
                let publication = f.publication();
                let claim = publication
                    .claim_rated(id, &owner(), delivery.entry, &request)
                    .await;
                assert!(is_done_or_lost(&claim), "{claim:?}");
                if matches!(claim, Ok(Some(RatedClaim::Started { .. }))) {
                    for change in [
                        PublicationChange::Status(Status::Running),
                        PublicationChange::Success("1".into()),
                    ] {
                        let changed = publication.change(id, &owner(), change, false).await;
                        assert!(is_done_or_lost(&changed), "{changed:?}");
                    }
                }
            }
        });
    }
    while let Some(done) = running.join_next().await {
        done.unwrap();
    }
    for key in ["a", "b"] {
        let [called, waiting, queued_called, queued_waiting] = f.counters(key).await;
        assert_eq!((called, waiting), (queued_called, queued_waiting), "{key}");
        let first = i64::from(BURST).min(called + waiting);
        assert_eq!(called, first, "{key}: not called");
    }
}

/// A process killed at any step of a claim, a cancel or a submission. Catches a
/// run that is lost or starts twice, more than one wasted start, and a line that
/// does not go on after its repair.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_kill_at_any_step_leaves_a_line_that_goes_on() {
    let points = [
        ("claim_rated", "claim_rated.before_begin"),
        ("claim_rated", "claim_rated.spent"),
        ("claim_rated", "status.PENDING.status"),
        ("claim_rated", "status.PENDING.queue"),
        ("claim_rated", "status.PENDING.after_commit"),
        ("claim_rated", "rate.reserved"),
        ("claim_rated", "rate.called"),
        ("cancel_rated", "status.CANCELLED.before_commit"),
        ("cancel_rated", "status.CANCELLED.after_commit"),
        ("cancel_rated", "rate.reserved"),
        ("cancel_rated", "rate.called"),
        ("submit_rated", "submit.line"),
        ("submit_rated", "submit.before_commit"),
        ("submit_rated", "submit.after_commit"),
        ("submit_rated", "rate.reserved"),
        ("submit_rated", "rate.called"),
    ];
    let base = Fixture::new().await;
    futures_util::stream::iter(points)
        .for_each_concurrent(6, |(role, point)| {
            let f = base.another();
            async move { check_kill(&f, role, point).await }
        })
        .await;
}

async fn check_kill(f: &Fixture, role: &str, point: &str) {
    let what = format!("{role} at {point}");
    if role != "submit_rated" {
        f.submit_line(3).await;
    }
    kill_at(f, role, point).await;

    let runs = match role {
        "claim_rated" => {
            let taken = !point.starts_with("claim_rated.");
            let status = f.status().await;
            assert_eq!(status == Status::Pending, taken, "{what}: {status}");
            if taken {
                let recovery = f.recovery(Status::PendingRecovery, 0);
                f.change_as(&replacement(), recovery).await;
            }
            3
        }
        "cancel_rated" => {
            if point.ends_with("before_commit") {
                f.change(CANCEL).await;
            }
            assert_eq!(f.status().await, Status::Cancelled, "{what}");
            2
        }
        _ => {
            // The client sends it again, not knowing how far it got.
            let created = f.submit_rated().await.unwrap();
            let committed = !matches!(point, "submit.line" | "submit.before_commit");
            assert_eq!(created, !committed, "{what}");
            1
        }
    };
    f.repair().await;
    let [called, waiting, queued_called, queued_waiting] = f.counters(KEY).await;
    assert_eq!((called, waiting), (queued_called, queued_waiting), "{what}");
    assert_eq!(called, 1, "{what}: nobody is called");

    let key = f.hourly().key;
    for run in 0..runs {
        f.rates().age_for_testing(&key, GAP).await.unwrap();
        assert_eq!(f.start_due().await, 1, "{what}: run {run}");
    }
    f.rates().age_for_testing(&key, GAP).await.unwrap();
    assert_eq!(f.start_due().await, 0, "{what}: started twice");
    assert_eq!(f.counters(KEY).await, [0; 4], "{what}");
}

/// A signal wakes a workflow whose time has come only if its entry is its own: one
/// in the line keeps its turn.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_signal_does_not_pass_the_line() {
    let f = Fixture::new().await;
    f.seed_running().await;
    let attempt = f.begin(&owner()).await.attempt;
    f.change(f.suspension(attempt)).await;
    let ahead = f.limited(&InvocationId::new(), f.hourly());
    f.publication().submit(ahead).await.unwrap();
    // Its deadline came, and the limit refuses it.
    f.make_due().await;
    let entry = f.deliver_own().await;
    let claim = f.claim_rated(&f.id, entry).await.unwrap();
    assert!(matches!(claim, RatedClaim::Waiting { .. }), "{claim:?}");
    let value = "1".into();
    let sent = f.publication();
    sent.send_signal(&f.id, "go", &value).await.unwrap();
    assert_eq!(f.due().await, 0, "it passed the line");
    assert_eq!(f.counters(KEY).await, [1, 1, 1, 1]);
}

impl Fixture {
    /// Let a worker get the run itself, whatever else is queued.
    async fn deliver_own(&self) -> Option<i64> {
        let others = doc! {
            "invocation_id": { "$ne": self.id.as_str() },
            "not_before": { "$lte": DateTime::now() },
        };
        let own = std::slice::from_ref(&self.id);
        assert_eq!(self.count("broker_queue", others).await, 1);
        self.broker
            .deliver_waited(own, TaskLanguage::Rust, &[self.route().queue])
            .await
            .unwrap()
            .expect("the run is due")
            .entry
    }
}
