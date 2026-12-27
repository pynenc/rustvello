//! Shared tests of the notes of runs about to be queued
//! ([`rustvello_core::queue_intent`]).

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, SubsecRound, Utc};
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::queue_intent::{QueueIntent, QueueIntents};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::InvocationId;

use crate::helpers::test_task_id;
use crate::lifecycle::BackendTriple;

/// The backend under test, which must keep notes.
fn intents(control: &dyn InvocationControlBackend) -> Arc<dyn QueueIntents> {
    control.queue_intents().expect("the backend keeps notes")
}

/// A note written at `noted_at`. Milliseconds: a backend need not keep more.
fn noted_at(noted_at: DateTime<Utc>, delay: Duration) -> QueueIntent {
    let new = QueueIntent::new(
        InvocationId::new(),
        test_task_id("intent"),
        "critical",
        2.5,
        delay,
    );
    QueueIntent::stored(
        new.invocation_id,
        new.task_id,
        (new.queue, new.priority),
        new.due.map(|due| due.trunc_subsecs(3)),
        new.token,
        noted_at.trunc_subsecs(3),
    )
}

fn minutes_ago(minutes: i64) -> DateTime<Utc> {
    Utc::now() - chrono::Duration::minutes(minutes)
}

fn ids(intents: &[QueueIntent]) -> Vec<&str> {
    intents.iter().map(|i| i.invocation_id.as_str()).collect()
}

/// A note comes back as it was written, once it is old enough.
pub async fn test_a_note_round_trips(b: BackendTriple) {
    let store = intents(b.orchestrator.as_ref());
    let at_once = noted_at(minutes_ago(3), Duration::ZERO);
    let delayed = noted_at(minutes_ago(2), Duration::from_secs(3600));
    for intent in [&delayed, &at_once] {
        store.note(intent).await.unwrap();
    }
    let open = store.open(Utc::now(), None, 10).await.unwrap();
    assert_eq!(open, [at_once.clone(), delayed], "oldest first");
    assert!(open[0].delay().is_zero());
    assert!(open[1].delay() > Duration::from_secs(3500));

    let old = store.open(minutes_ago(2) - chrono::Duration::seconds(30), None, 10);
    assert_eq!(old.await.unwrap(), [at_once], "the later one is too new");
}

/// Two notes written in the same millisecond must not hide each other.
pub async fn test_pages_of_notes(b: BackendTriple) {
    let store = intents(b.orchestrator.as_ref());
    let at = minutes_ago(5);
    let mut all = Vec::new();
    for n in 0..5 {
        let intent = noted_at(at + chrono::Duration::seconds(n / 2), Duration::ZERO);
        store.note(&intent).await.unwrap();
        all.push(intent);
    }
    all.sort_by_key(|i| (i.noted_at, i.invocation_id.as_str().to_owned()));
    let mut read = Vec::new();
    let mut after = None;
    loop {
        let page = store.open(Utc::now(), after, 2).await.unwrap();
        let Some(last) = page.last() else { break };
        after = Some((last.noted_at, last.invocation_id.clone()));
        read.extend(page);
    }
    assert_eq!(read, all);
}

/// A slow process drops only its own note.
pub async fn test_only_its_own_note_is_dropped(b: BackendTriple) {
    let store = intents(b.orchestrator.as_ref());
    let first = noted_at(minutes_ago(3), Duration::ZERO);
    let second = QueueIntent::stored(
        first.invocation_id.clone(),
        first.task_id.clone(),
        ("default".to_owned(), 0.0),
        None,
        first.token.wrapping_add(1),
        minutes_ago(2).trunc_subsecs(3),
    );
    store.note(&first).await.unwrap();
    store.note(&second).await.unwrap();
    store
        .clear(&first.invocation_id, first.token)
        .await
        .unwrap();
    let open = store.open(Utc::now(), None, 10).await.unwrap();
    assert_eq!(
        open,
        std::slice::from_ref(&second),
        "one note per run, the last one"
    );
    store
        .clear(&second.invocation_id, second.token)
        .await
        .unwrap();
    assert!(store.open(Utc::now(), None, 10).await.unwrap().is_empty());
    // Nothing there: not an error.
    store
        .clear(&second.invocation_id, second.token)
        .await
        .unwrap();
}

/// Of many processes that see the same note, one takes it over.
pub async fn test_one_process_takes_a_note_over(b: BackendTriple) {
    let store = intents(b.orchestrator.as_ref());
    let intent = noted_at(minutes_ago(3), Duration::ZERO);
    store.note(&intent).await.unwrap();
    let mut tries = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let (store, intent) = (Arc::clone(&store), intent.clone());
        tries.spawn(async move {
            store
                .take_over(intent.token, &intent.renewed())
                .await
                .unwrap()
        });
    }
    let won = tries
        .join_all()
        .await
        .into_iter()
        .filter(|won| *won)
        .count();
    assert_eq!(won, 1);
    let old = store.open(minutes_ago(1), None, 10).await.unwrap();
    assert!(old.is_empty(), "taken over just now: {:?}", ids(&old));
    let open = store.open(Utc::now(), None, 10).await.unwrap();
    assert_eq!(ids(&open), [intent.invocation_id.as_str()]);

    let gone = noted_at(minutes_ago(3), Duration::ZERO);
    let taken = store.take_over(gone.token, &gone.renewed()).await.unwrap();
    assert!(!taken, "there is no such note");
}

/// The note goes with the other records of its run.
pub async fn test_notes_are_purged(b: BackendTriple) {
    let store = intents(b.orchestrator.as_ref());
    let mut kept = Vec::new();
    for _ in 0..2 {
        let intent = noted_at(minutes_ago(3), Duration::ZERO);
        b.orchestrator
            .register_invocation_with_id(
                &intent.invocation_id,
                &CallDTO::new(intent.task_id.clone(), SerializedArguments::new()),
                None,
            )
            .await
            .unwrap();
        store.note(&intent).await.unwrap();
        kept.push(intent);
    }
    b.orchestrator
        .remove_invocation(&kept[0].invocation_id)
        .await
        .unwrap();
    let open = store.open(Utc::now(), None, 10).await.unwrap();
    assert_eq!(ids(&open), [kept[1].invocation_id.as_str()]);
    b.orchestrator.purge().await.unwrap();
    assert!(store.open(Utc::now(), None, 10).await.unwrap().is_empty());
}

/// Tests of a backend that keeps notes. `$setup` is as in
/// [`rate_store_suite!`](crate::rate_store_suite); its broker and state backend are
/// not used.
#[macro_export]
macro_rules! queue_intent_suite {
    (ignored: $setup:expr) => {
        $crate::__queue_intent_tests!([ignore = "requires Docker"] $setup);
    };
    ($setup:expr) => {
        $crate::__queue_intent_tests!([] $setup);
    };
}

/// The tests of [`queue_intent_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __queue_intent_tests {
    ([$($attr:meta)?] $setup:expr) => {
        $crate::__suite_test!([$($attr)?] $setup, suite_intent_round_trip, b => $crate::queue_intent::test_a_note_round_trips(b));
        $crate::__suite_test!([$($attr)?] $setup, suite_intent_pages, b => $crate::queue_intent::test_pages_of_notes(b));
        $crate::__suite_test!([$($attr)?] $setup, suite_intent_own_note, b => $crate::queue_intent::test_only_its_own_note_is_dropped(b));
        $crate::__suite_test!([$($attr)?] $setup, suite_intent_take_over, b => $crate::queue_intent::test_one_process_takes_a_note_over(b));
        $crate::__suite_test!([$($attr)?] $setup, suite_intent_purge, b => $crate::queue_intent::test_notes_are_purged(b));
    };
}
