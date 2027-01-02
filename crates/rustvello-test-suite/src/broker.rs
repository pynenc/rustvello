//! Shared broker test definitions.
//!
//! Each function tests a specific behavior of the [`Broker`] trait.
//! Backend crates call these with their concrete implementation.

use std::time::Duration;

use chrono::Utc;
use rustvello_core::broker::{Broker, MAX_WAITED_IDS};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};
use tokio::time::Instant;

use crate::helpers::{generate_invocation_ids, test_foreign_task_id, test_task_id};

/// Route an invocation and retrieve it.
pub async fn test_route_and_retrieve(broker: &dyn Broker) {
    let inv = InvocationId::new();
    broker.route_invocation(&inv).await.unwrap();
    let got = broker.retrieve_invocation(None).await.unwrap();
    assert_eq!(got, Some(inv));
}

/// Retrieve from an empty broker returns None.
pub async fn test_retrieve_empty(broker: &dyn Broker) {
    let got = broker.retrieve_invocation(None).await.unwrap();
    assert_eq!(got, None);
}

/// Invocations are retrieved in FIFO order.
pub async fn test_fifo_ordering(broker: &dyn Broker) {
    let ids = generate_invocation_ids(5);
    for id in &ids {
        broker.route_invocation(id).await.unwrap();
    }
    for expected in &ids {
        let got = broker.retrieve_invocation(None).await.unwrap();
        assert_eq!(got.as_ref(), Some(expected));
    }
    assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
}

/// All entries of a forgotten invocation go, also a delayed one, and no other.
///
/// Not part of the suite macros: a broker may keep the default, which does
/// nothing.
pub async fn test_forget_invocation(broker: &dyn Broker) {
    let task = test_task_id("forgotten");
    let forgotten = InvocationId::new();
    let kept = InvocationId::new();
    let delay = Duration::from_millis(300);
    for id in [&forgotten, &kept] {
        broker.route_invocation_for_task(id, &task).await.unwrap();
    }
    broker
        .route_invocation_after(&forgotten, Some(&task), "default", 0.0, delay)
        .await
        .unwrap();
    broker.forget_invocation(&forgotten).await.unwrap();
    assert_eq!(broker.retrieve_invocation(None).await.unwrap(), Some(kept));
    // Queued later with the same delay: when it is due, the forgotten entry was too.
    let witness = route_later(broker, &task, "default", 0.0, delay).await;
    let next = retrieve_when_due(broker, "default", Some(&task)).await;
    assert_eq!(next, Some(witness));
    assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
}

/// What a tool needs that copies a store: where each run is queued, in which order, and
/// until when it waits.
///
/// Not part of the suite macros: a broker may keep the default, which cannot tell.
pub async fn test_queued_runs(broker: &dyn Broker) {
    let task = test_task_id("queued");
    let mut ids = Vec::new();
    for (queue, priority) in [("default", 0.0), ("media", -2.5), ("default", 7.0)] {
        let id = InvocationId::new();
        broker
            .route_invocation_with_options(&id, Some(&task), queue, priority)
            .await
            .unwrap();
        ids.push(id);
    }
    let before = Utc::now();
    ids.push(route_later(broker, &task, "default", 1.5, HOUR).await);
    // One that no queue has is left out.
    ids.push(InvocationId::new());

    let mut runs = broker.queued_runs(&ids).await.unwrap().unwrap();
    runs.sort_by(|left, right| left.place.cmp(&right.place));
    let found: Vec<_> = runs
        .iter()
        .map(|run| (&run.invocation_id, run.queue.as_str(), run.priority))
        .collect();
    let expected = [
        (&ids[0], "default", 0.0),
        (&ids[1], "media", -2.5),
        (&ids[2], "default", 7.0),
        (&ids[3], "default", 1.5),
    ];
    assert_eq!(found, expected);
    assert!(runs[..3].iter().all(|run| run.due.is_none()), "{runs:?}");
    let wait = (runs[3].due.unwrap() - before).num_seconds();
    assert!((3_500..=3_700).contains(&wait), "{wait} s");
    assert_eq!(broker.queued_runs(&[]).await.unwrap(), Some(Vec::new()));
}

/// Logical queues are isolated and priorities apply only within one queue.
pub async fn test_named_queues_and_priorities(broker: &dyn Broker) {
    let task = test_task_id("priority_task");
    let low = InvocationId::new();
    let high_first = InvocationId::new();
    let high_second = InvocationId::new();
    let report = InvocationId::new();

    broker
        .route_invocation_with_options(&low, Some(&task), "payments", -99.5)
        .await
        .unwrap();
    broker
        .route_invocation_with_options(&high_first, Some(&task), "payments", 99.25)
        .await
        .unwrap();
    broker
        .route_invocation_with_options(&high_second, Some(&task), "payments", 99.25)
        .await
        .unwrap();
    broker
        .route_invocation_with_options(&report, Some(&task), "reports", 100.0)
        .await
        .unwrap();

    assert_eq!(
        broker
            .count_invocations_in_queues(&["payments".to_owned()], None)
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        broker
            .retrieve_invocation_from_queue("payments", None)
            .await
            .unwrap(),
        Some(high_first)
    );
    assert_eq!(
        broker
            .retrieve_invocation_from_queue("payments", None)
            .await
            .unwrap(),
        Some(high_second)
    );
    assert_eq!(
        broker
            .retrieve_invocation_from_queue("payments", None)
            .await
            .unwrap(),
        Some(low)
    );
    assert_eq!(
        broker
            .retrieve_invocation_from_queue("reports", None)
            .await
            .unwrap(),
        Some(report)
    );
}

/// Invalid routing values fail before anything reaches backend storage.
pub async fn test_queue_priority_validation(broker: &dyn Broker) {
    let invocation_id = InvocationId::new();
    for priority in [-100.1, 100.1, f64::INFINITY, f64::NAN] {
        assert!(broker
            .route_invocation_with_options(&invocation_id, None, "default", priority)
            .await
            .is_err());
    }
    assert!(broker
        .route_invocation_with_options(&invocation_id, None, "invalid queue", 0.0)
        .await
        .is_err());
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
}

/// Per-task queue isolation: tasks don't interfere with each other, and who asks for
/// no task gets the work of any.
pub async fn test_per_task_isolation(broker: &dyn Broker) {
    let task_a = test_task_id("task_a");
    let task_b = test_task_id("task_b");
    let [inv_a, inv_b, last_b] = [(); 3].map(|()| InvocationId::new());
    for (id, task) in [(&inv_a, &task_a), (&inv_b, &task_b), (&last_b, &task_b)] {
        broker.route_invocation_for_task(id, task).await.unwrap();
    }

    let got_a = broker.retrieve_invocation(Some(&task_a)).await.unwrap();
    assert_eq!(got_a, Some(inv_a));
    assert_eq!(broker.count_invocations(Some(&task_b)).await.unwrap(), 2);
    assert_eq!(broker.count_invocations(None).await.unwrap(), 2);

    let got_b = broker.retrieve_invocation(Some(&task_b)).await.unwrap();
    assert_eq!(got_b, Some(inv_b));
    let got_any = broker.retrieve_invocation(None).await.unwrap();
    assert_eq!(got_any, Some(last_b));
}

/// Count invocations accurately.
pub async fn test_count_invocations(broker: &dyn Broker) {
    let task = test_task_id("count_task");
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);

    let ids = generate_invocation_ids(3);
    for id in &ids {
        broker.route_invocation(id).await.unwrap();
    }
    broker
        .route_invocation_for_task(&InvocationId::new(), &task)
        .await
        .unwrap();
    assert_eq!(broker.count_invocations(None).await.unwrap(), 4);
    assert_eq!(broker.count_invocations(Some(&task)).await.unwrap(), 1);
}

/// Count per-task invocations.
pub async fn test_count_per_task(broker: &dyn Broker) {
    let task_a = test_task_id("task_a");
    let task_b = test_task_id("task_b");

    for _ in 0..3 {
        broker
            .route_invocation_for_task(&InvocationId::new(), &task_a)
            .await
            .unwrap();
    }
    for _ in 0..2 {
        broker
            .route_invocation_for_task(&InvocationId::new(), &task_b)
            .await
            .unwrap();
    }

    assert_eq!(broker.count_invocations(Some(&task_a)).await.unwrap(), 3);
    assert_eq!(broker.count_invocations(Some(&task_b)).await.unwrap(), 2);
}

/// Purge clears all invocations.
pub async fn test_purge_all(broker: &dyn Broker) {
    let ids = generate_invocation_ids(5);
    for id in &ids {
        broker.route_invocation(id).await.unwrap();
    }
    broker
        .route_invocation_for_task(&InvocationId::new(), &test_task_id("purge_task"))
        .await
        .unwrap();
    broker.purge(None).await.unwrap();
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
    assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
}

/// Purge per-task only removes that task's invocations.
pub async fn test_purge_per_task(broker: &dyn Broker) {
    let task_a = test_task_id("task_a");
    let task_b = test_task_id("task_b");

    broker
        .route_invocation_for_task(&InvocationId::new(), &task_a)
        .await
        .unwrap();
    broker
        .route_invocation_for_task(&InvocationId::new(), &task_b)
        .await
        .unwrap();

    broker.purge(Some(&task_a)).await.unwrap();
    assert_eq!(broker.count_invocations(Some(&task_a)).await.unwrap(), 0);
    assert_eq!(broker.count_invocations(Some(&task_b)).await.unwrap(), 1);
    assert_eq!(broker.count_invocations(None).await.unwrap(), 1);
}

/// Batch route multiple invocations at once.
pub async fn test_batch_route(broker: &dyn Broker) {
    let ids = generate_invocation_ids(5);
    broker.route_invocations(&ids).await.unwrap();
    assert_eq!(broker.count_invocations(None).await.unwrap(), 5);
}

/// Route tasks for different runtimes and retrieve each by language.
pub async fn test_language_routing(broker: &dyn Broker) {
    let py_task = test_foreign_task_id(rustvello_proto::identifiers::TaskLanguage::Python, "train");
    let rust_task = test_task_id("add");
    let py_inv = InvocationId::new();
    let rust_inv = InvocationId::new();

    broker
        .route_invocation_for_task(&py_inv, &py_task)
        .await
        .unwrap();
    broker
        .route_invocation_for_task(&rust_inv, &rust_task)
        .await
        .unwrap();

    // Python worker retrieves only python tasks
    for expected in [Some(py_inv), None] {
        let got = broker
            .retrieve_invocation_for_language(TaskLanguage::Python)
            .await
            .unwrap();
        assert_eq!(got, expected);
    }

    // Rust worker retrieves only Rust tasks.
    let got = broker
        .retrieve_invocation_for_language(rustvello_proto::identifiers::TaskLanguage::Rust)
        .await
        .unwrap();
    assert_eq!(got, Some(rust_inv));
}

/// Legacy task-less queue items default to the Rust execution lane.
pub async fn test_global_queue_language_fallback(broker: &dyn Broker) {
    let inv = InvocationId::new();
    broker.route_invocation(&inv).await.unwrap();

    // The compatibility API predates language-qualified TaskIds and defaults to Rust.
    let got = broker
        .retrieve_invocation_for_language(rustvello_proto::identifiers::TaskLanguage::Python)
        .await
        .unwrap();
    assert_eq!(got, None);

    let got = broker
        .retrieve_invocation_for_language(rustvello_proto::identifiers::TaskLanguage::Rust)
        .await
        .unwrap();
    assert_eq!(got, Some(inv));
}

/// Delay used by the delayed-delivery suites. One second is the smallest
/// delay bucket of the RabbitMQ broker, so every backend delivers it on time.
const DELAY: Duration = Duration::from_secs(1);

/// A delay that no test waits for.
const HOUR: Duration = Duration::from_secs(3600);

/// How long a suite waits for a delayed entry before failing. Generous, so a
/// slow test server does not make the suites flaky.
const DELIVERY_DEADLINE: Duration = Duration::from_secs(60);

const POLL: Duration = Duration::from_millis(50);

fn assert_supports_delayed_delivery(broker: &dyn Broker) {
    assert!(
        broker.supports_delayed_delivery(),
        "the {} broker must provide durable delayed delivery",
        broker.backend_name()
    );
}

/// Queue a new invocation that is due after `delay`.
async fn route_later(
    broker: &dyn Broker,
    task: &TaskId,
    queue: &str,
    priority: f64,
    delay: Duration,
) -> InvocationId {
    let id = InvocationId::new();
    broker
        .route_invocation_after(&id, Some(task), queue, priority, delay)
        .await
        .unwrap();
    id
}

/// Poll a queue until it delivers an entry or the deadline passes.
async fn retrieve_when_due(
    broker: &dyn Broker,
    queue_name: &str,
    task_id: Option<&TaskId>,
) -> Option<InvocationId> {
    let deadline = Instant::now() + DELIVERY_DEADLINE;
    loop {
        let got = broker
            .retrieve_invocation_from_queue(queue_name, task_id)
            .await
            .unwrap();
        if got.is_some() || Instant::now() >= deadline {
            return got;
        }
        tokio::time::sleep(POLL).await;
    }
}

/// Poll the queue depth until it reaches `expected` or the deadline passes.
async fn wait_for_count(broker: &dyn Broker, queue_name: &str, expected: usize) -> usize {
    let deadline = Instant::now() + DELIVERY_DEADLINE;
    loop {
        let count = broker
            .count_invocations_in_queues(&queues(&[queue_name]), None)
            .await
            .unwrap();
        if count >= expected || Instant::now() >= deadline {
            return count;
        }
        tokio::time::sleep(POLL).await;
    }
}

/// An entry that is not due is hidden from every way to retrieve and to count,
/// for workers of every language; a ready one beside it is not.
pub async fn test_delayed_delivery_invisible_until_due(broker: &dyn Broker) {
    assert_supports_delayed_delivery(broker);
    let task = test_task_id("delayed_hidden");
    let python = test_foreign_task_id(TaskLanguage::Python, "delayed_hidden");
    route_later(broker, &task, "default", 5.0, HOUR).await;
    route_later(broker, &python, "default", 5.0, HOUR).await;

    assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
    for task in [&task, &python] {
        assert_eq!(broker.retrieve_invocation(Some(task)).await.unwrap(), None);
        assert_eq!(broker.count_invocations(Some(task)).await.unwrap(), 0);
    }
    for language in [TaskLanguage::Rust, TaskLanguage::Python] {
        assert_eq!(
            broker
                .retrieve_invocation_for_language(language)
                .await
                .unwrap(),
            None,
            "{language}"
        );
    }
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);

    let ready = route(broker, &task, "default", 0.0).await;
    assert_eq!(broker.count_invocations(None).await.unwrap(), 1);
    assert_eq!(broker.count_invocations(Some(&task)).await.unwrap(), 1);
    assert_eq!(
        broker
            .count_invocations_in_queues(&queues(&["default"]), Some(&task))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        broker.retrieve_invocations(10, None).await.unwrap(),
        vec![ready]
    );
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
}

/// Never early; once due, an entry is like any other: it counts, priority (then
/// age) decides the order, each worker gets only its language, and it is delivered
/// once. What a purge took, of one task or of all, never comes back.
///
/// One test, so that a backend waits only once for the delay.
pub async fn test_delayed_delivery_once_due(broker: &dyn Broker) {
    assert_supports_delayed_delivery(broker);
    let gone = test_task_id("delayed_gone");
    let kept = test_task_id("delayed_kept");
    let python = test_foreign_task_id(TaskLanguage::Python, "delayed_kept");

    route_later(broker, &kept, "default", 0.0, DELAY).await;
    route_later(broker, &kept, "reports", 0.0, DELAY).await;
    broker.purge(None).await.unwrap();

    route_later(broker, &gone, "default", 0.0, DELAY).await;
    let first = route_later(broker, &kept, "default", 0.0, DELAY).await;
    let report = route_later(broker, &kept, "reports", 0.0, DELAY).await;
    broker.purge(Some(&gone)).await.unwrap();
    let train = route_later(broker, &python, "default", 0.0, DELAY).await;

    let routed_at = Instant::now();
    let low = route_later(broker, &kept, "payments", -50.0, DELAY).await;
    let high_first = route_later(broker, &kept, "payments", 50.0, DELAY).await;
    let high_second = route_later(broker, &kept, "payments", 50.0, DELAY).await;

    assert!(wait_for_count(broker, "payments", 1).await > 0);
    // Some backends keep whole milliseconds and cut the rest off.
    let waited = routed_at.elapsed() + Duration::from_millis(1);
    assert!(waited >= DELAY, "due after {waited:?}, before {DELAY:?}");

    // The queues were filled in this order, what was purged first of all.
    assert_eq!(wait_for_count(broker, "payments", 3).await, 3);
    assert_eq!(wait_for_count(broker, "reports", 1).await, 1);
    assert_eq!(wait_for_count(broker, "default", 2).await, 2);
    assert_eq!(broker.count_invocations(Some(&gone)).await.unwrap(), 0);
    assert_eq!(broker.count_invocations(Some(&kept)).await.unwrap(), 5);
    assert_eq!(broker.count_invocations(Some(&python)).await.unwrap(), 1);

    for (language, expected) in [
        (TaskLanguage::Rust, Some(first)),
        (TaskLanguage::Rust, None),
        (TaskLanguage::Python, Some(train)),
        (TaskLanguage::Python, None),
    ] {
        let got = broker
            .retrieve_invocation_for_language(language)
            .await
            .unwrap();
        assert_eq!(got, expected, "{language}");
    }
    for expected in [Some(high_first), Some(high_second), Some(low), None] {
        let got = broker
            .retrieve_invocation_from_queue("payments", Some(&kept))
            .await
            .unwrap();
        assert_eq!(got, expected);
    }
    for expected in [Some(report), None] {
        let got = broker
            .retrieve_invocation_from_queue("reports", None)
            .await
            .unwrap();
        assert_eq!(got, expected);
    }
    // Delivered once: nothing is left behind, even a moment later.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(broker.count_invocations(None).await.unwrap(), 0);
}

/// Macro to generate all broker suite tests for a given setup expression.
///
/// # Example
///
/// ```rust,ignore
/// use rustvello_test_suite::broker_suite;
/// use rustvello_mem::broker::MemBroker;
///
/// broker_suite!(MemBroker::new());
/// ```
#[macro_export]
macro_rules! broker_suite {
    ($setup:expr) => {
        $crate::__broker_tests!([]((), $setup));
    };
}

/// Async-setup variant of [`broker_suite!`] for backends that require
/// asynchronous initialisation (e.g. testcontainers).
///
/// `$setup` is an *async* expression that returns `(_guard, backend)` where
/// `_guard` keeps the container alive and `backend` implements [`Broker`].
///
/// Every generated test is annotated with `#[ignore = "requires Docker"]`
/// so `cargo test` skips them by default.  Run with:
///
/// ```bash
/// cargo test -- --ignored          # only Docker tests
/// cargo test -- --include-ignored  # all tests
/// ```
///
/// # Example
///
/// ```rust,ignore
/// async fn make_redis_broker() -> (impl Drop, RedisBroker) {
///     let (c, uri) = redis_uri().await;
///     (c, RedisBroker::new(make_pool(&uri)))
/// }
///
/// mod broker_suite {
///     use super::*;
///     rustvello_test_suite::async_broker_suite!(make_redis_broker());
/// }
/// ```
#[macro_export]
macro_rules! async_broker_suite {
    ($setup:expr) => {
        $crate::__broker_tests!([ignore = "requires Docker"] $setup.await);
    };
}

/// The tests of [`broker_suite!`] and [`async_broker_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __broker_tests {
    ($attr:tt $setup:expr) => {
        $crate::__suite_tests!($attr $setup, broker {
            suite_broker_route_and_retrieve: $crate::broker::test_route_and_retrieve(&broker),
            suite_broker_retrieve_empty: $crate::broker::test_retrieve_empty(&broker),
            suite_broker_fifo_ordering: $crate::broker::test_fifo_ordering(&broker),
            suite_broker_named_queues_and_priorities: $crate::broker::test_named_queues_and_priorities(&broker),
            suite_broker_queue_priority_validation: $crate::broker::test_queue_priority_validation(&broker),
            suite_broker_per_task_isolation: $crate::broker::test_per_task_isolation(&broker),
            suite_broker_count_invocations: $crate::broker::test_count_invocations(&broker),
            suite_broker_count_per_task: $crate::broker::test_count_per_task(&broker),
            suite_broker_purge_all: $crate::broker::test_purge_all(&broker),
            suite_broker_purge_per_task: $crate::broker::test_purge_per_task(&broker),
            suite_broker_batch_route: $crate::broker::test_batch_route(&broker),
            suite_broker_language_routing: $crate::broker::test_language_routing(&broker),
            suite_broker_global_queue_language_fallback: $crate::broker::test_global_queue_language_fallback(&broker),
            suite_broker_delayed_delivery_invisible_until_due: $crate::broker::test_delayed_delivery_invisible_until_due(&broker),
            suite_broker_delayed_delivery_once_due: $crate::broker::test_delayed_delivery_once_due(&broker),
        });
    };
}

// ---------------------------------------------------------------------------
// Runs that somebody waits for
// ---------------------------------------------------------------------------

fn queues(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

async fn route(broker: &dyn Broker, task: &TaskId, queue: &str, priority: f64) -> InvocationId {
    let id = InvocationId::new();
    broker
        .route_invocation_with_options(&id, Some(task), queue, priority)
        .await
        .unwrap();
    id
}

async fn deliver_waited(
    broker: &dyn Broker,
    ids: &[InvocationId],
    language: TaskLanguage,
    names: &[&str],
) -> Option<InvocationId> {
    let delivery = broker
        .deliver_waited(ids, language, &queues(names))
        .await
        .unwrap();
    delivery.map(|delivery| delivery.invocation_id)
}

/// The backend says it can pick one entry, and tells the entry as the normal
/// delivery does.
pub async fn test_waited_delivery_capability(broker: &dyn Broker) {
    assert!(
        broker.delivers_waited(),
        "the {} broker must deliver runs by id",
        broker.backend_name()
    );
    let task = test_task_id("waited_entry");
    let normal = route(broker, &task, "default", 0.0).await;
    let delivery = broker
        .deliver_for_language_from_queue(TaskLanguage::Rust, "default")
        .await
        .unwrap()
        .expect("the entry is due");
    assert_eq!(delivery.invocation_id, normal);
    let waited = route(broker, &task, "default", 0.0).await;
    let picked = broker
        .deliver_waited(
            std::slice::from_ref(&waited),
            TaskLanguage::Rust,
            &queues(&["default"]),
        )
        .await
        .unwrap()
        .expect("the entry is due");
    assert_eq!(picked.invocation_id, waited);
    assert_eq!(picked.entry.is_some(), delivery.entry.is_some());
    assert!(picked.entry.is_none() || picked.entry != delivery.entry);
}

/// Of the asked ids the first by priority, then age, whatever their order, and
/// never another entry.
pub async fn test_waited_delivery_order(broker: &dyn Broker) {
    let task = test_task_id("waited_order");
    let old = route(broker, &task, "default", 0.0).await;
    let new = route(broker, &task, "default", 0.0).await;
    let high = route(broker, &task, "default", 5.0).await;
    let not_asked = route(broker, &task, "default", 9.0).await;
    let asked = [new.clone(), high.clone(), InvocationId::new(), old.clone()];
    for expected in [Some(high), Some(old), Some(new), None] {
        let got = deliver_waited(broker, &asked, TaskLanguage::Rust, &["default"]).await;
        assert_eq!(got, expected);
    }
    assert_eq!(
        broker
            .retrieve_invocation_from_queue("default", None)
            .await
            .unwrap(),
        Some(not_asked)
    );
}

/// A delayed entry is not due, and one that a worker has is not delivered again,
/// whichever way it was delivered first.
pub async fn test_waited_delivery_only_when_due(broker: &dyn Broker) {
    let task = test_task_id("waited_due");
    let delayed = InvocationId::new();
    broker
        .route_invocation_after(&delayed, Some(&task), "default", 0.0, HOUR)
        .await
        .unwrap();
    let taken = route(broker, &task, "default", 0.0).await;
    let normal = broker
        .retrieve_invocation_for_language_from_queue(TaskLanguage::Rust, "default")
        .await
        .unwrap();
    assert_eq!(normal.as_ref(), Some(&taken));
    let ids = [delayed, taken];
    let got = deliver_waited(broker, &ids, TaskLanguage::Rust, &["default"]).await;
    assert_eq!(got, None);

    let waited = route(broker, &task, "default", 0.0).await;
    let ids = std::slice::from_ref(&waited);
    let got = deliver_waited(broker, ids, TaskLanguage::Rust, &["default"]).await;
    assert_eq!(got.as_ref(), Some(&waited));
    let normal = broker
        .retrieve_invocation_for_language_from_queue(TaskLanguage::Rust, "default")
        .await
        .unwrap();
    assert_eq!(normal, None);
}

/// Only from the worker's queues, which are equal here.
pub async fn test_waited_delivery_queues(broker: &dyn Broker) {
    let task = test_task_id("waited_queues");
    let first = route(broker, &task, "default", 0.0).await;
    let high = route(broker, &task, "reports", 5.0).await;
    let foreign = route(broker, &task, "payments", 9.0).await;
    let ids = [first.clone(), high.clone(), foreign.clone()];
    let mine = ["default", "reports"];
    for expected in [Some(high), Some(first), None] {
        let got = deliver_waited(broker, &ids, TaskLanguage::Rust, &mine).await;
        assert_eq!(got, expected);
    }
    let got = deliver_waited(broker, &ids, TaskLanguage::Rust, &["payments"]).await;
    assert_eq!(got, Some(foreign));
}

/// Only work for the worker's language; an entry without a task is Rust work.
pub async fn test_waited_delivery_language(broker: &dyn Broker) {
    let python = test_foreign_task_id(TaskLanguage::Python, "waited_language");
    let train = route(broker, &python, "default", 5.0).await;
    let add = route(broker, &test_task_id("waited_language"), "default", 1.0).await;
    let without_task = InvocationId::new();
    broker.route_invocation(&without_task).await.unwrap();
    let ids = [train.clone(), add.clone(), without_task.clone()];
    for (language, expected) in [
        (TaskLanguage::Rust, Some(add)),
        (TaskLanguage::Rust, Some(without_task)),
        (TaskLanguage::Rust, None),
        (TaskLanguage::Python, Some(train)),
        (TaskLanguage::Python, None),
    ] {
        let got = deliver_waited(broker, &ids, language, &["default"]).await;
        assert_eq!(got, expected, "{language}");
    }
}

/// Nothing asked gives nothing, and a full block of ids works.
pub async fn test_waited_delivery_block(broker: &dyn Broker) {
    let task = test_task_id("waited_block");
    let id = route(broker, &task, "default", 0.0).await;
    let got = deliver_waited(broker, &[], TaskLanguage::Rust, &["default"]).await;
    assert_eq!(got, None);
    let got = deliver_waited(broker, std::slice::from_ref(&id), TaskLanguage::Rust, &[]).await;
    assert_eq!(got, None);
    let mut ids = generate_invocation_ids(MAX_WAITED_IDS - 1);
    ids.push(id.clone());
    let got = deliver_waited(broker, &ids, TaskLanguage::Rust, &["default"]).await;
    assert_eq!(got, Some(id));
}

/// Workers that ask at the same moment get different runs.
pub async fn test_waited_delivery_at_once(broker: &dyn Broker) {
    let task = test_task_id("waited_at_once");
    let mut ids = Vec::new();
    for _ in 0..2 {
        ids.push(route(broker, &task, "default", 0.0).await);
    }
    let ask = || deliver_waited(broker, &ids, TaskLanguage::Rust, &["default"]);
    // An answer may be empty while another worker holds the entry, but no run
    // is delivered twice, and none stays behind.
    let (a, b, c) = tokio::join!(ask(), ask(), ask());
    let mut got: Vec<_> = [a, b, c].into_iter().flatten().collect();
    while let Some(id) = ask().await {
        got.push(id);
    }
    assert_eq!(got.len(), 2, "{got:?}");
    assert_ne!(got[0], got[1]);
}

/// Tests of [`Broker::deliver_waited`], for brokers whose
/// [`delivers_waited`](Broker::delivers_waited) is true. Beside [`broker_suite!`],
/// not in it, because a broker need not have it.
///
/// `$setup` yields `(guard, broker)` with an empty queue for each test, and may
/// use `.await`; the guard is `()` if nothing has to live as long as the test.
/// With `ignored:` the tests are `#[ignore = "requires Docker"]`.
///
/// ```rust,ignore
/// mod waited_delivery_suite {
///     use super::*;
///     rustvello_test_suite::waited_delivery_suite!(((), MemBroker::new()));
///     // or, with a container: waited_delivery_suite!(ignored: make_broker().await);
/// }
/// ```
#[macro_export]
macro_rules! waited_delivery_suite {
    (ignored: $setup:expr) => {
        $crate::__waited_delivery_tests!([ignore = "requires Docker"] $setup);
    };
    ($setup:expr) => {
        $crate::__waited_delivery_tests!([] $setup);
    };
}

/// The tests of [`waited_delivery_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __waited_delivery_tests {
    ([$($attr:meta)?] $setup:expr) => {
        $crate::__suite_test!([$($attr)?] $setup, suite_waited_delivery_capability, b => $crate::broker::test_waited_delivery_capability(&b));
        $crate::__suite_test!([$($attr)?] $setup, suite_waited_delivery_order, b => $crate::broker::test_waited_delivery_order(&b));
        $crate::__suite_test!([$($attr)?] $setup, suite_waited_delivery_only_when_due, b => $crate::broker::test_waited_delivery_only_when_due(&b));
        $crate::__suite_test!([$($attr)?] $setup, suite_waited_delivery_queues, b => $crate::broker::test_waited_delivery_queues(&b));
        $crate::__suite_test!([$($attr)?] $setup, suite_waited_delivery_language, b => $crate::broker::test_waited_delivery_language(&b));
        $crate::__suite_test!([$($attr)?] $setup, suite_waited_delivery_block, b => $crate::broker::test_waited_delivery_block(&b));
        $crate::__suite_test!([$($attr)?] $setup, suite_waited_delivery_at_once, b => $crate::broker::test_waited_delivery_at_once(&b));
    };
}
