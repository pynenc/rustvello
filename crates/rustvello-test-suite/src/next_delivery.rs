//! Shared tests of [`Broker::next_delivery`]: a worker asks once and gets what is next for
//! it, with all it needs to start. And of [`Broker::next_deliveries`], which does that for
//! several slots of a worker.
//!
//! A broker that does not do this must say so ([`Broker::picks_next`]); workers then ask
//! in the old way, which the broker suites test.

use std::time::Duration;

use rustvello_core::broker::{Broker, Delivery};
use rustvello_core::error::RustvelloError;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};
use rustvello_proto::invocation::InvocationDTO;

use crate::helpers::{test_foreign_task_id, test_task_id};
use crate::lifecycle::BackendTriple;

const HOUR: Duration = Duration::from_secs(3600);

/// Whether the broker can. If not, it also says so when it is asked all the same.
async fn picks_next(broker: &dyn Broker) -> bool {
    if broker.picks_next() {
        return true;
    }
    let refused = broker.next_delivery(TaskLanguage::Rust, &[]).await;
    assert!(
        matches!(refused, Err(RustvelloError::NotSupported { .. })),
        "{refused:?}"
    );
    false
}

fn call_of(task: &TaskId) -> CallDTO {
    let mut args = SerializedArguments::new();
    args.insert("n", "1");
    CallDTO::new(task.clone(), args)
}

/// A stored run that is queued now, or after `delay`.
async fn queue(
    b: &BackendTriple,
    task: &TaskId,
    queue: &str,
    priority: f64,
    delay: Option<Duration>,
) -> InvocationId {
    let call = call_of(task);
    let id = InvocationId::new();
    let run = InvocationDTO::new(id.clone(), call.task_id.clone(), call.call_id.clone());
    b.orchestrator
        .register_invocation_with_id(&id, &call, None)
        .await
        .unwrap();
    b.state_backend
        .upsert_invocation(&run, &call)
        .await
        .unwrap();
    let queued = match delay {
        None => {
            b.broker
                .route_invocation_with_options(&id, Some(task), queue, priority)
                .await
        }
        Some(delay) => {
            b.broker
                .route_invocation_after(&id, Some(task), queue, priority, delay)
                .await
        }
    };
    queued.unwrap();
    id
}

async fn next(b: &BackendTriple, language: TaskLanguage, queues: &[&str]) -> Option<Delivery> {
    let queues: Vec<String> = queues.iter().map(|name| (*name).to_owned()).collect();
    b.broker.next_delivery(language, &queues).await.unwrap()
}

async fn next_id(b: &BackendTriple, queues: &[&str]) -> Option<InvocationId> {
    let delivery = next(b, TaskLanguage::Rust, queues).await;
    delivery.map(|delivery| delivery.invocation_id)
}

/// The run comes with its call and its retries, once, and with its queue entry where the
/// broker tells it.
pub async fn test_next_delivery_carries_the_run(b: &BackendTriple) {
    if !picks_next(b.broker.as_ref()).await {
        return;
    }
    let task = test_task_id("carried");
    let normal = queue(b, &task, "default", 0.0, None).await;
    let known = b
        .broker
        .deliver_for_language_from_queue(TaskLanguage::Rust, "default")
        .await
        .unwrap()
        .expect("the entry is due");
    assert_eq!(known.invocation_id, normal);

    let id = queue(b, &task, "default", 0.0, None).await;
    for _ in 0..2 {
        b.orchestrator
            .increment_invocation_retries(&id)
            .await
            .unwrap();
    }
    let delivery = next(b, TaskLanguage::Rust, &["default"]).await;
    let delivery = delivery.expect("the entry is due");
    assert_eq!(delivery.invocation_id, id);
    assert_eq!(delivery.entry.is_some(), known.entry.is_some());
    let run = delivery.run.expect("the run comes with it");
    assert_eq!(run.invocation.invocation_id, id);
    assert_eq!(run.invocation.task_id, task);
    assert_eq!(run.call, call_of(&task));
    assert_eq!(run.retries, 2);
    assert_eq!(next_id(b, &["default"]).await, None, "delivered once");
}

/// First the runs that somebody waits for, of all queues of this worker together, by
/// priority, then age. Then the others, queue after queue.
pub async fn test_next_delivery_prefers_waited_runs(b: &BackendTriple) {
    if !picks_next(b.broker.as_ref()).await {
        return;
    }
    let task = &test_task_id("preferred");
    let add = |name: &'static str, priority| queue(b, task, name, priority, None);
    let plain = add("default", 0.0).await;
    let high = add("default", 5.0).await;
    let report = add("reports", 9.0).await;
    let waited_old = add("reports", 0.0).await;
    let waited_new = add("default", 0.0).await;
    let waited_high = add("default", 1.0).await;
    let foreign = add("payments", 9.0).await;
    let waited = [
        waited_new.clone(),
        waited_high.clone(),
        foreign.clone(),
        waited_old.clone(),
    ];
    b.orchestrator
        .set_waiting_for_many(&InvocationId::new(), &waited)
        .await
        .unwrap();

    for (expected, why) in [
        (Some(waited_high), "somebody waits for it"),
        (Some(waited_old), "waited for, the oldest"),
        (Some(waited_new), "waited for"),
        (Some(high), "the first queue, by priority"),
        (Some(plain), "the first queue"),
        (Some(report), "the second queue"),
        (None, "the last one is in a queue of others"),
    ] {
        assert_eq!(next_id(b, &["default", "reports"]).await, expected, "{why}");
    }
    assert_eq!(next_id(b, &["payments"]).await, Some(foreign));
}

/// Never a delayed run, one in another language or in a queue that was not asked for;
/// also when somebody waits for it.
pub async fn test_next_delivery_only_what_is_due(b: &BackendTriple) {
    if !picks_next(b.broker.as_ref()).await {
        return;
    }
    let task = test_task_id("due");
    let python = test_foreign_task_id(TaskLanguage::Python, "due");
    let delayed = queue(b, &task, "default", 9.0, Some(HOUR)).await;
    let train = queue(b, &python, "default", 9.0, None).await;
    b.orchestrator
        .set_waiting_for_many(&InvocationId::new(), &[delayed, train.clone()])
        .await
        .unwrap();
    assert_eq!(next_id(b, &["default"]).await, None);

    let add = queue(b, &task, "default", 0.0, None).await;
    assert_eq!(next_id(b, &[]).await, None);
    assert_eq!(next_id(b, &["reports"]).await, None);
    assert_eq!(next_id(b, &["reports", "default"]).await, Some(add));
    let found = next(b, TaskLanguage::Python, &["default"]).await;
    assert_eq!(found.map(|delivery| delivery.invocation_id), Some(train));
    assert_eq!(next_id(b, &["default"]).await, None);
}

/// Many at once are the same runs in the same order as one after the other, each with its
/// call. A broker may give fewer than asked for, but none only if there are none.
pub async fn test_next_deliveries_are_the_next_ones_in_order(b: &BackendTriple) {
    if !picks_next(b.broker.as_ref()).await {
        return;
    }
    let task = &test_task_id("together");
    let python = &test_foreign_task_id(TaskLanguage::Python, "together");
    let add = |name: &'static str, priority| queue(b, task, name, priority, None);
    let report = add("reports", 9.0).await;
    let plain = add("default", 0.0).await;
    let high = add("default", 5.0).await;
    let waited_old = add("reports", 0.0).await;
    let waited_high = add("default", 1.0).await;
    let last = add("reports", 0.0).await;
    let delayed = queue(b, task, "default", 9.0, Some(HOUR)).await;
    let foreign = queue(b, python, "default", 9.0, None).await;
    let waited = [
        waited_old.clone(),
        waited_high.clone(),
        delayed,
        foreign.clone(),
    ];
    b.orchestrator
        .set_waiting_for_many(&InvocationId::new(), &waited)
        .await
        .unwrap();

    let queues = ["default".to_owned(), "reports".to_owned()];
    let ask = async |language, most| {
        let found = b.broker.next_deliveries(language, &queues, most).await;
        let found = found.unwrap();
        assert!(found.len() <= most, "{} of {most}", found.len());
        found
    };
    assert!(ask(TaskLanguage::Rust, 0).await.is_empty());
    let mut found = Vec::new();
    loop {
        let next = ask(TaskLanguage::Rust, 4).await;
        if next.is_empty() {
            break;
        }
        found.extend(next);
    }
    for delivery in &found {
        let run = delivery.run.as_ref().expect("the run comes with it");
        assert_eq!(run.invocation.invocation_id, delivery.invocation_id);
        assert_eq!(run.call, call_of(task));
    }
    let ids: Vec<InvocationId> = found
        .iter()
        .map(|delivery| delivery.invocation_id.clone())
        .collect();
    let first = waited_high.clone();
    assert_eq!(ids, [waited_high, waited_old, high, plain, report, last]);
    let others = ask(TaskLanguage::Python, 4).await;
    assert_eq!(others.len(), 1);
    assert_eq!(others[0].invocation_id, foreign);

    if b.broker.delivers_many() {
        // One that no slot takes comes again at once.
        let entry = found[0].entry.expect("the entry comes with it");
        b.broker.give_back(&first, entry).await.unwrap();
        let again = ask(TaskLanguage::Rust, 4).await;
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].invocation_id, first);
    }
}

/// Tests of [`Broker::next_delivery`] and [`Broker::next_deliveries`].
///
/// `$setup` yields `(guard, `[`BackendTriple`]`)` with an empty database for each
/// test, and may use `.await`. With `ignored:` the tests are
/// `#[ignore = "requires Docker"]`.
///
/// ```rust,ignore
/// mod next_delivery_suite {
///     use super::*;
///     rustvello_test_suite::next_delivery_suite!(((), make_triple()));
///     // or, with a container: next_delivery_suite!(ignored: make_triple().await);
/// }
/// ```
#[macro_export]
macro_rules! next_delivery_suite {
    (ignored: $setup:expr) => {
        $crate::__next_delivery_tests!([ignore = "requires Docker"] $setup);
    };
    ($setup:expr) => {
        $crate::__next_delivery_tests!([] $setup);
    };
}

/// The tests of [`next_delivery_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __next_delivery_tests {
    ($attr:tt $setup:expr) => {
        $crate::__suite_tests!($attr $setup, triple {
            suite_next_delivery_carries_the_run: $crate::next_delivery::test_next_delivery_carries_the_run(&triple),
            suite_next_delivery_prefers_waited_runs: $crate::next_delivery::test_next_delivery_prefers_waited_runs(&triple),
            suite_next_delivery_only_what_is_due: $crate::next_delivery::test_next_delivery_only_what_is_due(&triple),
            suite_next_deliveries_are_the_next_ones_in_order: $crate::next_delivery::test_next_deliveries_are_the_next_ones_in_order(&triple),
        });
    };
}
