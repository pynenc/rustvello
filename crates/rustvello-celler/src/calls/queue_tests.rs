//! The queue, the steps of a run and the lists, on a store whose clocks a test
//! moves. After every call each index is compared with one made from the rows.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use rustvello_celler_log::seeds;
use rustvello_core::broker::{Broker, Delivery};
use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::orchestrator::{
    OrchestratorBlocking, OrchestratorConcurrency, OrchestratorQuery, OrchestratorRecovery,
    OrchestratorStatus, ParkedInvocation,
};
use rustvello_core::page::RunFilter;
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
    SuspendPublication,
};
use rustvello_core::rate::{RateKey, RateLimitStore, RateRequest, RatedClaim};
use rustvello_core::suspension::{signal_key, WaitKind, Waiting};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier, WorkflowIdentity};
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};
use rustvello_test_suite::whole::WholeControl;

use crate::body::{Files, There};
use crate::call::Job;
use crate::calls::broker::{can_start, CellerBroker};
use crate::calls::publication::{BeginExecution, CellerPublication};
use crate::calls::rate::CellerRates;
use crate::calls::status::{not_started, CellerOrchestrator, NotStarted, RegisterRun, Start};
use crate::engine::Engine;
use crate::keeper::waiters::Waiters;
use crate::link::{Door, Link, Wants};
use crate::rows::queue::{Entry, Rate};
use crate::rows::work::{Parked, Place, Worker};
use crate::rows::{Hist, St, Stat};
use crate::state::{App, State};
use crate::tx::{Times, Tx};

#[path = "queue_tests/bounds.rs"]
mod bounds;
#[path = "queue_tests/elsewhere.rs"]
mod elsewhere;
#[path = "queue_tests/limits.rs"]
mod limits;
#[path = "queue_tests/next.rs"]
mod next;
#[path = "queue_tests/order.rs"]
mod order;
#[path = "queue_tests/removed.rs"]
mod removed;
#[path = "queue_tests/shares.rs"]
mod shares;
#[path = "queue_tests/storm.rs"]
mod storm;
#[path = "queue_tests/waiting.rs"]
mod waiting;
#[path = "queue_tests/weeks.rs"]
mod weeks;

const SECOND: i64 = 1_000_000;

/// The names of the large values are all that is kept of them.
#[derive(Default)]
struct Names(Mutex<HashSet<String>>);
impl Files for Names {
    fn there(&self, _: &There) -> RustvelloResult<Bytes> {
        Err(RustvelloError::payload_corrupt("there is no log"))
    }
    fn blob(&self, _: &str) -> RustvelloResult<Option<Bytes>> {
        Ok(None)
    }
    fn has_blob(&self, name: &str) -> bool {
        self.0.lock().unwrap().contains(name)
    }
}

/// A store in memory with clocks of its own.
struct Clocked {
    files: Arc<Names>,
    engine: Mutex<Engine>,
    wall: AtomicI64,
    store: AtomicI64,
    waiters: Waiters,
    /// The names of all calls since the last [`Clocked::take_asked`].
    asked: Mutex<Vec<&'static str>>,
    /// Compare the indexes after every call.
    audits: AtomicBool,
}

impl Clocked {
    fn engine(&self) -> MutexGuard<'_, Engine> {
        self.engine.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn pass(&self, seconds: i64) {
        self.pass_wall(seconds);
        self.pass_store(seconds);
    }

    fn pass_wall(&self, seconds: i64) {
        self.wall.fetch_add(seconds * SECOND, Ordering::Relaxed);
    }

    fn pass_store(&self, seconds: i64) {
        self.store.fetch_add(seconds * SECOND, Ordering::Relaxed);
    }

    fn times(&self) -> Times {
        Times {
            wall: self.wall.load(Ordering::Relaxed),
            store: self.store.load(Ordering::Relaxed),
        }
    }

    fn take_asked(&self) -> Vec<&'static str> {
        std::mem::take(&mut *self.asked.lock().unwrap())
    }

    /// What the writer does ten times a second.
    fn tick(&self) {
        let mut engine = self.engine();
        engine.begin(None, self.times());
        crate::calls::upkeep::due(&mut engine).unwrap();
        let (_, signals) = engine.end();
        self.waiters.signal(signals.ready);
        self.waiters.nudge(&engine.state);
    }

    /// A frame with work of the store's own on the app.
    fn upkeep<T>(&self, work: impl FnOnce(&mut Tx<'_>) -> RustvelloResult<T>) -> T {
        let mut engine = self.engine();
        engine.begin(None, self.times());
        let done = engine.upkeep(|tx| {
            tx.enter("app")?;
            work(tx)
        });
        engine.end();
        done.unwrap()
    }

    fn look<T>(&self, with: impl FnOnce(&App) -> T) -> T {
        let engine = self.engine();
        let no = engine.state.app_no("app").unwrap();
        with(engine.state.app(no).unwrap())
    }
}

#[async_trait::async_trait]
impl Door for Clocked {
    fn submit(&self, mut job: Box<dyn Job>) {
        self.asked.lock().unwrap().push(job.name());
        let mut engine = self.engine();
        engine.begin(None, self.times());
        crate::calls::upkeep::due(&mut engine).unwrap();
        engine.run(&mut *job).unwrap();
        let (_, signals) = engine.end();
        if self.audits.load(Ordering::Relaxed) {
            check(&engine.state);
        }
        drop(engine);
        self.waiters.signal(signals.ready);
        if let Some(back) = job.finish() {
            self.submit(back);
        }
    }
    fn files(&self) -> Arc<dyn Files> {
        Arc::<Names>::clone(&self.files)
    }
    fn store_id(&self) -> Arc<str> {
        Arc::from("clocked")
    }
    fn work_seen(&self) -> u64 {
        self.waiters.seen()
    }
    async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration) {
        self.waiters.wait(seen, wants, at_most).await;
    }
    async fn put_blob(&self, name: &str, _: Bytes) -> RustvelloResult<()> {
        self.files.0.lock().unwrap().insert(name.to_owned());
        Ok(())
    }
}

fn check(state: &State) {
    state.audit().unwrap();
    assert_eq!(state.recount(), state.hash());
    for app in state.apps() {
        let lines = &app.index().queue.lines;
        for rate in app.all::<Rate>() {
            let line = lines.get(&rate.no);
            let is = line.map_or((0, 0), |line| (line.called.len(), line.waiting.len()));
            let counted = (rate.called as usize, rate.waiting as usize);
            assert_eq!(counted, is, "the counters of a line are its runs");
        }
        for entry in app.all::<Entry>().filter(Entry::is_here) {
            if let Some(stat) = app.get::<Stat>(&entry.run) {
                assert!(
                    can_start(stat.status.status()),
                    "{:?} is queued in {:?}",
                    stat.id,
                    stat.status
                );
            }
        }
    }
}

struct Shop {
    store: Arc<Clocked>,
    link: Link,
    broker: CellerBroker,
    control: CellerOrchestrator,
    publication: CellerPublication,
    rates: CellerRates,
}

fn shop() -> Shop {
    let now = Utc::now().timestamp_micros();
    let files = Arc::new(Names::default());
    let engine = Engine::new(State::default(), Arc::<Names>::clone(&files));
    let store = Arc::new(Clocked {
        files,
        engine: Mutex::new(engine),
        wall: AtomicI64::new(now),
        // Another clock altogether: a mix-up of the two shows at once.
        store: AtomicI64::new(now / 3),
        waiters: Waiters::new(),
        asked: Mutex::default(),
        audits: AtomicBool::new(true),
    });
    let link = Link::here(Arc::<Clocked>::clone(&store), "app");
    Shop {
        store,
        broker: CellerBroker::new(link.clone()),
        control: CellerOrchestrator::new(link.clone()),
        publication: CellerPublication::new(link.clone()),
        rates: CellerRates::new(link.clone()),
        link,
    }
}

fn run_id(n: usize) -> InvocationId {
    InvocationId::from_string(format!("run-{n:05}"))
}

fn worker(n: usize) -> RunnerId {
    RunnerId::from_string(format!("worker-{n}"))
}

fn task(name: &str) -> TaskId {
    TaskId::new("shop", name)
}

fn route(priority: f64) -> PublicationRoute {
    PublicationRoute {
        queue: "main".to_owned(),
        priority,
    }
}

fn arguments(customer: usize) -> SerializedArguments {
    let mut arguments = SerializedArguments::new();
    arguments.insert("customer", customer.to_string());
    arguments
}

fn submission(n: usize, name: &str) -> SubmissionPublication {
    let call = CallDTO::new(task(name), SerializedArguments::new());
    let id = run_id(n);
    SubmissionPublication {
        invocation: InvocationDTO::with_workflow(
            id.clone(),
            call.task_id.clone(),
            call.call_id.clone(),
            None,
            WorkflowIdentity::root(id, call.task_id.clone()),
        ),
        call,
        runner_id: worker(9),
        runner_context: None,
        workflow_root: true,
        cc_arguments: None,
        rate: None,
        route: route(0.0),
    }
}

fn rate(key: usize, limit: &str) -> RateRequest {
    RateRequest::new(
        RateKey::new(task("rated"), format!("key-{key}")),
        "",
        RatePolicy::new(limit.parse().unwrap(), Some(1)).unwrap(),
        route(0.0),
    )
}

fn one_place() -> TaskConfig {
    let mut config = TaskConfig::default();
    config.concurrency_control = ConcurrencyControlType::Task;
    config.running_concurrency = Some(1);
    config
}

impl Shop {
    async fn submit(&self, submission: SubmissionPublication) -> InvocationId {
        let id = submission.invocation.invocation_id.clone();
        assert!(self.publication.submit(submission).await.unwrap());
        id
    }

    async fn deliver(&self) -> Option<Delivery> {
        self.broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, "main")
            .await
            .unwrap()
    }

    /// The next run for a worker, with all that it needs.
    async fn next(&self) -> Option<Delivery> {
        let queues = ["main".to_owned()];
        let next = self.broker.next_delivery(TaskLanguage::Rust, &queues).await;
        next.unwrap()
    }

    async fn change(
        &self,
        id: &InvocationId,
        worker: &RunnerId,
        change: PublicationChange,
    ) -> RustvelloResult<()> {
        let changed = self.publication.change(id, worker, change, false).await;
        changed.map(drop)
    }

    async fn start(&self, id: &InvocationId, worker: &RunnerId) {
        let publication = &self.publication;
        publication.claim_not_started(id, worker).await.unwrap();
        let running = PublicationChange::Status(InvocationStatus::Running);
        self.change(id, worker, running).await.unwrap();
    }

    async fn status(&self, id: &InvocationId) -> InvocationStatus {
        self.control.get_invocation_status(id).await.unwrap().status
    }

    async fn list(&self, limit: usize, offset: usize) -> Vec<InvocationId> {
        self.control
            .runs(&RunFilter::default())
            .await
            .unwrap()
            .into_iter()
            .skip(offset)
            .take(limit)
            .collect()
    }
}

#[test]
fn a_run_is_queued_exactly_as_long_as_a_worker_may_take_it() {
    for status in St::all().map(St::status) {
        assert_eq!(can_start(status), status.is_available_for_run(), "{status}");
    }
}

#[tokio::test]
async fn a_delivery_that_no_worker_took_comes_again_when_its_lease_ends() {
    let shop = shop();
    let id = shop.submit(submission(1, "pay")).await;
    let first = shop.deliver().await.unwrap();
    assert_eq!(first.invocation_id, id);
    shop.store.pass_wall(3_600);
    assert!(shop.deliver().await.is_none(), "leases are in store time");
    shop.store.pass_store(59);
    assert!(shop.deliver().await.is_none());
    shop.store.pass_store(2);
    let second = shop.deliver().await.unwrap();
    assert_eq!(second.invocation_id, id);
    assert_ne!(first.entry, second.entry);

    // The worker of the first delivery is late: the second one stays.
    let (first, second) = (first.entry.unwrap(), second.entry.unwrap());
    shop.broker.settle(&id, first).await.unwrap();
    shop.store.look(|app| assert_eq!(app.len::<Entry>(), 1));
    shop.broker.settle(&id, second).await.unwrap();
    shop.store.look(|app| assert_eq!(app.len::<Entry>(), 0));
}

#[tokio::test]
async fn a_delayed_retry_is_not_delivered_before_its_delay_elapses() {
    let shop = shop();
    let id = shop.submit(submission(1, "pay")).await;
    shop.start(&id, &worker(0)).await;
    let retry = PublicationChange::DelayedRetry {
        route: route(0.0),
        delay: Duration::from_secs(30),
        error: None,
    };
    shop.change(&id, &worker(0), retry).await.unwrap();
    let work = shop.store.work_seen();
    shop.store.pass_store(3_600);
    shop.store.pass_wall(29);
    assert!(shop.deliver().await.is_none(), "delays are in wall time");
    assert_eq!(shop.store.work_seen(), work);
    shop.store.pass_wall(1);
    assert_eq!(shop.broker.count_invocations(None).await.unwrap(), 1);
    assert!(shop.store.work_seen() > work, "waiting workers are woken");
    assert_eq!(shop.deliver().await.unwrap().invocation_id, id);
}

#[tokio::test]
async fn the_highest_priority_goes_first_and_then_the_oldest() {
    let shop = shop();
    let priorities = [0.0, 5.0, -1.5, 5.0, 0.25, -0.0];
    for (n, priority) in priorities.into_iter().enumerate() {
        let mut submission = submission(n, ["pay", "ship"][n % 2]);
        submission.route = route(priority);
        shop.submit(submission).await;
    }
    let mut order = Vec::new();
    while let Some(delivery) = shop.deliver().await {
        order.push(delivery.invocation_id);
    }
    assert_eq!(order, [1, 3, 4, 0, 5, 2].map(run_id));
}

#[tokio::test]
async fn a_repeated_start_gets_the_same_yes_and_another_one_is_refused() {
    let shop = shop();
    let id = shop.submit(submission(1, "pay")).await;
    let claimed = shop.publication.claim_not_started(&id, &worker(0)).await;
    claimed.unwrap();
    let start = |start| Start {
        run: id.clone(),
        runner: worker(0),
        history: true,
        start,
    };
    let first = shop.link.call(start(7)).await.unwrap();
    shop.store.pass(1);
    let again = shop.link.call(start(7)).await.unwrap();
    assert_eq!(first.timestamp, again.timestamp);
    shop.store.look(|app| assert_eq!(app.len::<Hist>(), 3));
    let other = shop.link.call(start(8)).await;
    let refused = matches!(other, Err(RustvelloError::InvalidStatusTransition { .. }));
    assert!(refused, "{other:?}");
}

#[tokio::test]
async fn a_start_whose_yes_came_too_late_is_pending_and_overdue() {
    let shop = shop();
    let id = shop.submit(submission(1, "pay")).await;
    let claimed = shop.publication.claim_not_started(&id, &worker(0)).await;
    claimed.unwrap();
    let start = |start| Start {
        run: id.clone(),
        runner: worker(0),
        history: true,
        start,
    };
    shop.link.call(start(7)).await.unwrap();
    let back = |of: &Start| -> NotStarted {
        let (name, bytes) = not_started(&crate::call::to_wire(of).unwrap()).unwrap();
        assert_eq!(name, "NotStarted");
        crate::call::from_wire(&bytes).unwrap()
    };
    assert!(!shop.link.call(back(&start(8))).await.unwrap());
    assert_eq!(shop.status(&id).await, InvocationStatus::Running);
    assert!(shop.link.call(back(&start(7))).await.unwrap());
    assert!(!shop.link.call(back(&start(7))).await.unwrap());
    let overdue = shop.control.get_stale_pending_invocations(86_400).await;
    assert_eq!(overdue.unwrap(), std::slice::from_ref(&id));

    let recover = PublicationChange::Recover {
        status: InvocationStatus::PendingRecovery,
        stale_after_seconds: 86_400,
        route: route(0.0),
    };
    shop.change(&id, &worker(1), recover).await.unwrap();
    assert_eq!(shop.deliver().await.unwrap().invocation_id, id);
    assert!(not_started(b"nonsense").is_none());
}

#[tokio::test]
async fn whether_a_worker_is_dead_is_decided_in_store_time() {
    let shop = shop();
    let id = shop.submit(submission(1, "pay")).await;
    let control = &shop.control;
    control.register_heartbeat(&worker(0), true).await.unwrap();
    shop.start(&id, &worker(0)).await;
    let stale = async || control.get_stale_running_invocations(60).await.unwrap();
    let active = async || control.get_active_runner_ids(60).await.unwrap();
    shop.store.pass_wall(86_400);
    assert_eq!((stale().await, active().await), (vec![], vec![worker(0)]));
    shop.store.pass_store(61);
    assert_eq!((stale().await, active().await), (vec![id], vec![]));
    control.register_heartbeat(&worker(0), true).await.unwrap();
    assert_eq!((stale().await, active().await), (vec![], vec![worker(0)]));
    shop.store.pass_store(31 * 86_400);
    active().await;
    shop.store
        .look(|app| assert_eq!(app.len::<Worker>(), 0, "forgotten"));
}

#[tokio::test]
async fn only_a_heartbeat_makes_a_worker_alive_and_200_services_are_kept() {
    let shop = shop();
    let control = &shop.control;
    control.register_heartbeat(&worker(1), true).await.unwrap();
    let start = |n: i64| chrono::DateTime::from_timestamp(1_000 + n, 0).unwrap();
    for n in 0..205 {
        // The second one is unknown.
        let runner = worker(1 + n as usize % 2);
        let done = control.record_atomic_service_execution(&runner, start(n), start(n + 1));
        done.await.unwrap();
    }
    let active = control.get_active_runners(60, None).await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].last_service_start, Some(start(204)));
    let timeline = control.get_atomic_service_timeline().await.unwrap();
    assert_eq!(timeline.len(), 200);
    assert_eq!(
        (timeline[0].start, timeline[199].start),
        (start(204), start(5))
    );
}

#[tokio::test]
async fn a_repeat_of_begin_execution_gets_the_attempt_it_has() {
    let shop = shop();
    let id = shop.submit(submission(1, "pay")).await;
    shop.start(&id, &worker(0)).await;
    let trace = |trace: &str, span: &str| TraceContextCarrier {
        traceparent: Some(format!("00-{}-{}-01", trace.repeat(32), span.repeat(16))),
        tracestate: None,
    };
    let begin = |fresh: TraceContextCarrier| BeginExecution {
        run: id.clone(),
        runner: worker(0),
        retries: 0,
        incoming: TraceContextCarrier::default(),
        fresh,
    };
    let first = shop.link.call(begin(trace("a", "1"))).await.unwrap();
    assert_eq!(first.attempt, 0);
    let again = shop.link.call(begin(trace("a", "1"))).await.unwrap();
    assert_eq!(again, first);
    let second = shop.link.call(begin(trace("b", "2"))).await.unwrap();
    assert_eq!(second.attempt, 1);
    assert_eq!(second.execution_trace_context, trace("a", "2"));
    assert_eq!(
        second.previous_attempt_trace_context,
        first.execution_trace_context
    );
}

#[tokio::test]
async fn a_block_is_stored_as_a_whole_and_its_repeat_changes_nothing() {
    let shop = shop();
    shop.submit(submission(9_999, "pay")).await;
    let hash = || shop.store.engine().state.hash();
    let before = hash();
    let block: Vec<SubmissionPublication> = (0..500).map(|n| submission(n, "pay")).collect();
    let mut bad = block.clone();
    bad[499].route.queue.clear();
    assert!(shop.publication.submit_block(bad).await.is_err());
    assert_eq!(hash(), before);

    let created = shop.publication.submit_block(block.clone()).await.unwrap();
    assert_eq!(created, vec![true; 500]);
    let after = hash();
    let again = shop.publication.submit_block(block).await.unwrap();
    assert_eq!(again, vec![false; 500]);
    assert_eq!(hash(), after);
}

#[tokio::test]
async fn a_freed_place_wakes_the_run_that_waited_longest_for_it() {
    let shop = shop();
    let config = one_place();
    // More keys than a release looks at: 40 customers, each with one run that
    // works and two that wait.
    for n in 0..120 {
        let id = shop.submit(submission(n, "pay")).await;
        shop.deliver().await.unwrap();
        let arguments = arguments(n % 40);
        let has_place = shop
            .control
            .try_acquire_concurrency_slot(&id, &task("pay"), &config, Some(&arguments))
            .await
            .unwrap();
        assert_eq!(has_place, n < 40);
        if has_place {
            shop.start(&id, &worker(0)).await;
            continue;
        }
        let mut parked =
            ParkedInvocation::new(id.clone(), task("pay"), Some(&arguments), 1, "main", 0.0);
        // All at the same time: the order is the one of parking.
        parked.parked_at = chrono::DateTime::UNIX_EPOCH;
        let park = PublicationChange::Park(parked);
        shop.change(&id, &worker(0), park).await.unwrap();
    }
    assert!(shop.deliver().await.is_none());
    for (ends, next) in [(7, 47), (47, 87)] {
        if ends == 47 {
            shop.start(&run_id(47), &worker(0)).await;
        }
        let success = PublicationChange::Success("1".into());
        let ended = shop.change(&run_id(ends), &worker(0), success).await;
        ended.unwrap();
        assert_eq!(shop.deliver().await.unwrap().invocation_id, run_id(next));
        assert!(shop.deliver().await.is_none(), "one place, one run");
    }
}

#[tokio::test]
async fn a_list_in_slices_has_every_run_once() {
    let shop = shop();
    shop.store.audits.store(false, Ordering::Relaxed);
    for n in 0..2_500 {
        let call = CallDTO::new(task(["pay", "ship"][n % 2]), SerializedArguments::new());
        shop.link
            .call(RegisterRun {
                run: run_id(n),
                task: call.task_id,
                call: call.call_id,
                runner: None,
            })
            .await
            .unwrap();
    }
    for n in 0..100 {
        let claimed = shop.control.claim_not_started(&run_id(n), &worker(0)).await;
        claimed.unwrap();
    }
    let all: HashSet<InvocationId> = (0..2_500).map(run_id).collect();
    let list = shop.list(usize::MAX, 0).await;
    assert_eq!(list.len(), 2_500);
    assert_eq!(list.iter().cloned().collect::<HashSet<_>>(), all);
    let mut pages = Vec::new();
    while pages.len() < 2_500 {
        let page = shop.list(700, pages.len()).await;
        assert!(!page.is_empty());
        pages.extend(page);
    }
    assert_eq!(pages, list);
    assert!(shop.list(10, 2_500).await.is_empty());

    let control = &shop.control;
    let of_call = CallDTO::new(task("pay"), SerializedArguments::new()).call_id;
    let of_call = control.get_invocations_by_call(&of_call).await.unwrap();
    assert_eq!(of_call.len(), 1_250);
    let of_task = control.get_invocations_by_task(&task("pay")).await;
    assert_eq!(of_task.unwrap().iter().collect::<HashSet<_>>().len(), 1_250);
    let pending = [InvocationStatus::Pending];
    let ship = task("ship");
    let count = control.count_invocations(Some(&ship), Some(&pending)).await;
    assert_eq!(count.unwrap(), 50);
    let some = [2_400, 3, 9_999, 1].map(run_id);
    let found = control.filter_by_status(&some, &pending).await.unwrap();
    assert_eq!(found, [3, 1].map(run_id));

    control.purge().await.unwrap();
    shop.store.look(|app| assert_eq!(app.len::<Stat>(), 0));
    check(&shop.store.engine().state);
}

#[tokio::test]
async fn a_run_waited_for_is_listed_until_it_waits_itself() {
    let shop = shop();
    for n in 0..5 {
        shop.submit(submission(n, "pay")).await;
    }
    let control = &shop.control;
    for (waiter, on) in [(0, 3), (3, 4)] {
        let noted = control.set_waiting_for(&run_id(waiter), &run_id(on)).await;
        noted.unwrap();
    }
    assert_eq!(control.get_waited_for(10).await.unwrap(), [run_id(4)]);
    let queues = ["main".to_owned()];
    let next = shop
        .broker
        .deliver_waited(&[run_id(4)], TaskLanguage::Rust, &queues)
        .await
        .unwrap();
    assert_eq!(next.unwrap().invocation_id, run_id(4));
    control.clear_waiting(&run_id(3)).await.unwrap();
    assert_eq!(control.get_waited_for(10).await.unwrap(), [run_id(3)]);
}

// ---------------------------------------------------------------------------
// Everything at once
// ---------------------------------------------------------------------------

/// Numbers that look random and are the same in every run.
struct Dice(u64);
impl Dice {
    fn next(&mut self, below: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(0x5851_f42d_4c95_7f2d)
            .wrapping_add(0x1405_7b7e_f767_814f);
        (self.0 >> 33) as usize % below
    }
}

/// Workers, submissions, signals, maintenance and clocks in a random order.
struct Mix {
    shop: Shop,
    dice: Dice,
    submitted: usize,
    running: Vec<(InvocationId, RunnerId)>,
}

fn number(id: &InvocationId) -> usize {
    id.as_str().trim_start_matches("run-").parse().unwrap()
}

/// 0: without limits, 1: with a rate limit, 2: with a concurrency limit.
fn kind_of(id: &InvocationId) -> usize {
    number(id) % 3
}

fn customer_of(id: &InvocationId) -> usize {
    number(id) / 3 % 2
}

impl Mix {
    async fn submit(&mut self) {
        let mut block = Vec::new();
        for _ in 0..=self.dice.next(3) {
            let id = run_id(self.submitted);
            let name = ["plain", "rated", "limited"][kind_of(&id)];
            let mut submission = submission(self.submitted, name);
            submission.route = route(self.dice.next(3) as f64);
            if kind_of(&id) == 1 {
                submission.rate = Some(rate(customer_of(&id), "1/s"));
            }
            block.push(submission);
            self.submitted += 1;
        }
        self.shop.publication.submit_block(block).await.unwrap();
    }

    async fn work(&mut self) {
        let worker = worker(self.dice.next(3));
        let (control, publication) = (&self.shop.control, &self.shop.publication);
        control.register_heartbeat(&worker, true).await.unwrap();
        let is_new_way = self.dice.next(2) == 0;
        let delivery = if is_new_way {
            self.shop.next().await
        } else {
            self.shop.deliver().await
        };
        let Some(delivery) = delivery else {
            return;
        };
        if self.dice.next(10) == 0 {
            // The worker dies with the delivery in its hands.
            return;
        }
        let id = delivery.invocation_id;
        if kind_of(&id) == 2 {
            let (task, arguments) = (task("limited"), arguments(customer_of(&id)));
            let has_place = control
                .try_acquire_concurrency_slot(&id, &task, &one_place(), Some(&arguments))
                .await
                .unwrap();
            if !has_place {
                let parked =
                    ParkedInvocation::new(id.clone(), task, Some(&arguments), 1, "main", 1.0);
                let park = PublicationChange::Park(parked);
                self.shop.change(&id, &worker, park).await.unwrap();
                return;
            }
            if self.dice.next(10) == 0 {
                // It dies with a place, before the claim.
                return;
            }
        }
        let trace = TraceContextCarrier::default();
        if kind_of(&id) == 0 && is_new_way {
            let entry = delivery.entry.unwrap();
            let begun = publication.claim_and_begin(&id, &worker, entry, 0, &trace);
            assert!(begun.await.unwrap().is_some());
            self.running.push((id, worker));
            return;
        }
        if kind_of(&id) == 1 {
            let rate = rate(customer_of(&id), "1/s");
            let claim = publication
                .claim_rated(&id, &worker, delivery.entry, &rate)
                .await;
            if !matches!(claim.unwrap(), Some(RatedClaim::Started { .. })) {
                return;
            }
        } else {
            let entry = delivery.entry.unwrap();
            let claimed = publication.claim_delivered(&id, &worker, entry).await;
            claimed.unwrap();
        }
        if self.dice.next(10) == 0 {
            // It dies before the start.
            return;
        }
        let start = PublicationChange::Status(InvocationStatus::Running);
        self.shop.change(&id, &worker, start).await.unwrap();
        let begun = publication.begin_execution(&id, &worker, 0, &trace).await;
        begun.unwrap();
        self.running.push((id, worker));
    }

    /// End an attempt. Its run may have been taken away from the worker.
    async fn end(&mut self, always_well: bool) {
        if self.running.is_empty() {
            return;
        }
        let n = self.dice.next(self.running.len());
        let (id, worker) = self.running.swap_remove(n);
        let route = route(1.0);
        let change = match self.dice.next(if always_well { 1 } else { 6 }) {
            0 | 1 => PublicationChange::Success("1".into()),
            2 => PublicationChange::Failure(TaskError {
                error_type: "Refused".to_owned(),
                message: "no".to_owned(),
                traceback: None,
            }),
            3 => PublicationChange::Retry { route, error: None },
            4 => PublicationChange::DelayedRetry {
                route,
                delay: Duration::from_secs(20),
                error: None,
            },
            _ => {
                let waiting = Waiting {
                    kind: WaitKind::Signal,
                    name: "paid".to_owned(),
                    until: None,
                    since: Utc::now(),
                    attempt: 0,
                };
                PublicationChange::Suspend(SuspendPublication {
                    route,
                    delay: Duration::from_secs(40),
                    waiting: waiting.encode().unwrap(),
                    signal_key: Some(signal_key("paid")),
                })
            }
        };
        match self.shop.change(&id, &worker, change).await {
            Ok(())
            | Err(
                RustvelloError::OwnershipViolation { .. }
                | RustvelloError::InvalidStatusTransition { .. },
            ) => {}
            Err(error) => panic!("{error}"),
        }
    }

    async fn maintain(&mut self) {
        let control = &self.shop.control;
        let pending = control.get_stale_pending_invocations(30).await.unwrap();
        let running = control.get_stale_running_invocations(30).await.unwrap();
        let ways = [
            (pending, InvocationStatus::PendingRecovery),
            (running, InvocationStatus::RunningRecovery),
        ];
        for (runs, status) in ways {
            for id in runs {
                let recover = PublicationChange::Recover {
                    status,
                    stale_after_seconds: 30,
                    route: route(1.0),
                };
                self.shop.change(&id, &worker(0), recover).await.unwrap();
            }
        }
        let rates = &self.shop.rates;
        for key in rates.lines(None, 100).await.unwrap() {
            let policy = rate(0, "1/s").policy;
            rates.repair_line(&key, Some(policy)).await.unwrap();
        }
        let hour = Duration::from_secs(3_600);
        rates.forget_idle(hour, 100).await.unwrap();
        let grace = Duration::from_secs(60);
        control.release_stale_places(grace, 100).await.unwrap();
        let publication = &self.shop.publication;
        let woken = publication.wake_parked(&task("limited"), &worker(0)).await;
        let nobody: [InvocationId; 0] = [];
        assert_eq!(woken.unwrap(), nobody, "a release wakes in its own step");
    }

    async fn step(&mut self) {
        match self.dice.next(12) {
            0 | 1 => self.submit().await,
            2..=5 => self.work().await,
            6 | 7 => self.end(false).await,
            8 => {
                let n = self.dice.next(self.submitted + 1);
                let publication = &self.shop.publication;
                let sent = publication
                    .send_signal(&run_id(n), "paid", &"1".into())
                    .await;
                assert_eq!(sent.is_err(), n == self.submitted, "{sent:?}");
            }
            9 => self.maintain().await,
            _ => self.shop.store.pass(self.dice.next(25) as i64),
        }
        self.nothing_is_lost();
    }

    /// Who may run is queued once; who waits for a place is parked, and the
    /// place is taken.
    fn nothing_is_lost(&self) {
        self.shop.store.look(|app| {
            for stat in app.all::<Stat>() {
                let status = stat.status.status();
                let queued = crate::calls::broker::entries_of(app, &stat.id).len();
                assert_eq!(queued, usize::from(can_start(status)), "{stat:?}");
                let is_parked = status == InvocationStatus::ConcurrencyControlled;
                assert_eq!(app.has::<Parked>(&stat.id), is_parked, "{stat:?}");
                if status.is_terminal() {
                    assert!(!app.has::<Place>(&stat.id), "{stat:?}");
                }
            }
            let work = &app.index().work;
            assert!(
                work.places_whole.values().all(|places| *places <= 1),
                "one place for each customer"
            );
            for (task, place, key) in work.parked_with.keys() {
                let is_taken = work.places_whole.contains_key(&(*task, *place));
                assert!(is_taken, "runs wait for the free place {key}");
            }
        });
    }

    fn open_runs(&self) -> u64 {
        self.shop.store.look(|app| {
            let counts: &BTreeMap<St, u64> = &app.index().base.status;
            let open = counts.iter().filter(|(status, _)| !status.is_final());
            open.map(|(_, runs)| *runs).sum()
        })
    }
}

/// `steps` in a random order, then on until every run is at its end. The indexes
/// are compared after every fifth step: that takes most of the time.
async fn any_order(seed: u64, steps: usize) {
    let mut mix = Mix {
        shop: shop(),
        dice: Dice(seed),
        submitted: 0,
        running: Vec::new(),
    };
    mix.shop.store.audits.store(false, Ordering::Relaxed);
    mix.submit().await;
    for step in 0..steps {
        mix.step().await;
        if step % 5 == 0 {
            check(&mix.shop.store.engine().state);
        }
    }
    for round in 0..3_000 {
        if mix.open_runs() == 0 {
            break;
        }
        mix.work().await;
        mix.end(true).await;
        mix.shop.store.pass(2);
        if round % 5 == 0 {
            mix.maintain().await;
            mix.nothing_is_lost();
        }
        if round % 50 == 0 {
            check(&mix.shop.store.engine().state);
        }
    }
    assert_eq!(mix.open_runs(), 0, "seed {seed}");
    check(&mix.shop.store.engine().state);
    mix.shop.store.look(|app| {
        assert_eq!(app.len::<Stat>(), mix.submitted);
        assert_eq!(app.len::<Entry>(), 0);
        assert_eq!(app.len::<Place>(), 0);
    });
}

/// Each seed in a runtime of its own.
fn in_threads<F: Future<Output = ()>>(seeds: &[u64], play: impl Fn(u64) -> F + Sync) {
    seeds::play(seeds, |seed| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        runtime.unwrap().block_on(play(seed));
    });
}

#[test]
fn in_any_order_of_steps_no_run_is_lost_and_every_count_is_right() {
    in_threads(&seeds::and_new(1..=3), |seed| any_order(seed, 120));
}

#[test]
#[ignore = "takes a minute"]
fn in_very_many_orders_of_steps_no_run_is_lost() {
    in_threads(&seeds::only_new(100), |seed| any_order(seed, 300));
}
