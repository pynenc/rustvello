//! Slots that look for a run at the same time share one question, and no run is lost
//! between them.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::join_all;
use rustvello_core::broker::{Broker, Delivery};
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use rustvello_mem::broker::MemBroker;
use rustvello_mem::orchestrator::MemOrchestrator;
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};
use tokio::time::{sleep, timeout, Instant};

use super::claim_tests::{fixture, Fixture};
use super::test_store::{forward, Breaks, Calls, HANGS};

const RUST: TaskLanguage = TaskLanguage::Rust;
const PYTHON: TaskLanguage = TaskLanguage::Python;

/// Half of the time that a question takes.
const HALF: Duration = Duration::from_millis(500);

/// A queue that hands out many runs at once. Its run `n` has the entry `n`.
#[derive(Default)]
struct ManyBroker {
    mem: MemBroker,
    calls: Calls,
    due: Mutex<BTreeMap<i64, TaskLanguage>>,
    /// Of each question the language, the first queue, and how many runs it is for.
    asked: Mutex<Vec<(TaskLanguage, String, usize)>>,
}

forward!(Broker for ManyBroker {
    route_invocation_with_options(id: [&InvocationId], task_id: [Option<&TaskId>], queue: [&str], priority: [f64]) -> [()];
    retrieve_invocation_from_queue(queue: [&str], task_id: [Option<&TaskId>]) -> [Option<InvocationId>];
    retrieve_invocation_for_language_from_queue(language: [TaskLanguage], queue: [&str]) -> [Option<InvocationId>];
    count_invocations_in_queues(queues: [&[String]], task_id: [Option<&TaskId>]) -> [usize];
    route_invocation(id: [&InvocationId]) -> [()];
    route_invocation_for_task(id: [&InvocationId], task_id: [&TaskId]) -> [()];
    retrieve_invocation(task_id: [Option<&TaskId>]) -> [Option<InvocationId>];
    retrieve_invocation_for_language(language: [TaskLanguage]) -> [Option<InvocationId>];
    count_invocations(task_id: [Option<&TaskId>]) -> [usize];
    purge(task_id: [Option<&TaskId>]) -> [()];
} {
    fn picks_next(&self) -> bool {
        true
    }

    fn delivers_many(&self) -> bool {
        true
    }

    async fn next_deliveries(
        &self,
        language: TaskLanguage,
        queues: &[String],
        most: usize,
    ) -> RustvelloResult<Vec<Delivery>> {
        let question = (language, queues[0].clone(), most);
        self.asked.lock().unwrap().push(question);
        self.calls.goes("next_deliveries").await?;
        let mut due = self.due.lock().unwrap();
        let fitting = due.iter().filter(|(_, of)| **of == language);
        let next: Vec<i64> = fitting.map(|(entry, _)| *entry).take(most).collect();
        for entry in &next {
            due.remove(entry);
        }
        Ok(next.into_iter().map(|entry| Delivery::new(run(entry), Some(entry))).collect())
    }

    async fn give_back(&self, id: &InvocationId, entry: i64) -> RustvelloResult<()> {
        assert_eq!(*id, run(entry));
        self.due.lock().unwrap().insert(entry, RUST);
        Ok(())
    }
});

impl ManyBroker {
    /// For how many runs each question was since the last time this was asked.
    fn take_asked(&self) -> Vec<usize> {
        let asked = std::mem::take(&mut *self.asked.lock().unwrap());
        asked.into_iter().map(|(_, _, most)| most).collect()
    }

    fn first_due(&self) -> Option<i64> {
        self.due.lock().unwrap().keys().next().copied()
    }
}

fn run(entry: i64) -> InvocationId {
    InvocationId::from_string(format!("run-{entry}"))
}

/// A process whose queue has the runs 1 to `runs`, and takes a second for each answer.
fn process(runs: i64) -> (Fixture, Arc<ManyBroker>) {
    let broker = Arc::new(ManyBroker::default());
    broker.calls.set_far(true);
    let due = (1..=runs).map(|entry| (entry, RUST));
    broker.due.lock().unwrap().extend(due);
    let control = Arc::new(MemOrchestrator::new());
    (fixture(control, Arc::clone(&broker) as _), broker)
}

/// One look of one slot, and the entry that it got.
async fn look(f: &Fixture, language: TaskLanguage) -> RustvelloResult<Option<i64>> {
    let claimed = f
        .orchestrator
        .claim_next(&f.config, &f.catalog, language, || false)
        .await?;
    Ok(claimed.and_then(|candidate| candidate.entry))
}

/// So many slots look at once. What they got, in the order in which they came.
async fn looks(f: &Fixture, slots: usize) -> Vec<Option<i64>> {
    let found = join_all((0..slots).map(|_| look(f, RUST))).await;
    found.into_iter().map(Result::unwrap).collect()
}

#[tokio::test(start_paused = true)]
async fn slots_that_look_at_once_get_different_runs_with_one_question() {
    let (f, broker) = process(20);
    let expected: Vec<Option<i64>> = (1..=8).map(Some).collect();
    assert_eq!(looks(&f, 8).await, expected);
    assert_eq!(broker.take_asked(), [8]);
}

/// Nothing is fetched for a slot that is not there yet.
#[tokio::test(start_paused = true)]
async fn slots_that_come_during_a_question_share_the_next_one() {
    let (f, broker) = process(20);
    let late = async {
        sleep(HALF).await;
        looks(&f, 7).await
    };
    let (first, late) = tokio::join!(looks(&f, 1), late);
    assert_eq!(first, [Some(1)]);
    let expected: Vec<Option<i64>> = (2..=8).map(Some).collect();
    assert_eq!(late, expected);
    assert_eq!(broker.take_asked(), [1, 7]);
}

#[tokio::test(start_paused = true)]
async fn an_empty_answer_ends_all_looks() {
    let (f, broker) = process(3);
    let mut expected: Vec<Option<i64>> = vec![Some(1), Some(2), Some(3)];
    expected.resize(8, None);
    assert_eq!(looks(&f, 8).await, expected);
    // The first answer was short, which does not say that there is no more.
    assert_eq!(broker.take_asked(), [8, 5]);

    assert_eq!(looks(&f, 8).await, [None::<i64>; 8]);
    assert_eq!(broker.take_asked(), [8]);
}

#[tokio::test(start_paused = true)]
async fn the_run_of_a_slot_that_left_goes_to_the_next_one_or_back() {
    let (f, broker) = process(9);
    let (first, left, last) = tokio::join!(
        look(&f, RUST),
        timeout(HALF, look(&f, RUST)),
        look(&f, RUST)
    );
    assert!(left.is_err());
    assert_eq!([first.unwrap(), last.unwrap()], [Some(1), Some(2)]);
    assert_eq!(broker.take_asked(), [3]);
    sleep(HALF).await;
    assert_eq!(broker.first_due(), Some(3));
}

/// It had its answer, and was dropped before it could look at it.
#[tokio::test(start_paused = true)]
async fn a_run_that_was_handed_out_and_not_taken_is_not_lost() {
    let (f, broker) = process(9);
    let mut left = Box::pin(look(&f, RUST));
    assert!(timeout(HALF, &mut left).await.is_err());
    sleep(HALF * 2).await;
    assert_eq!(broker.first_due(), Some(2));
    drop(left);
    sleep(HALF).await;
    assert_eq!(broker.first_due(), Some(1));

    let mut left = Box::pin(look(&f, RUST));
    assert!(timeout(HALF, &mut left).await.is_err());
    sleep(HALF * 2).await;
    broker.take_asked();
    let waits = async {
        sleep(HALF / 2).await;
        look(&f, RUST).await
    };
    let leaves = async {
        sleep(HALF).await;
        drop(left);
    };
    // The question of the first one is on its way when the other one comes.
    let (asks, waits, ()) = tokio::join!(look(&f, RUST), waits, leaves);
    assert_eq!([asks.unwrap(), waits.unwrap()], [Some(2), Some(1)]);
    assert_eq!(broker.take_asked(), [1]);
}

#[tokio::test(start_paused = true)]
async fn a_question_goes_on_without_the_slot_that_began_it() {
    let (f, broker) = process(9);
    let next = async {
        sleep(HALF / 2).await;
        look(&f, RUST).await
    };
    let (began, next) = tokio::join!(timeout(HALF, look(&f, RUST)), next);
    assert!(began.is_err());
    assert_eq!(next.unwrap(), Some(1));
    assert_eq!(broker.take_asked(), [1]);

    // Nobody is there any more.
    assert!(timeout(HALF, look(&f, RUST)).await.is_err());
    sleep(HALF * 2).await;
    assert_eq!(broker.first_due(), Some(2));
    assert_eq!(looks(&f, 1).await, [Some(2)]);
}

#[tokio::test(start_paused = true)]
async fn all_slots_hear_of_an_error() {
    let (f, broker) = process(9);
    for (breaks, expected) in [
        (Breaks::NoAnswer, InfraErrorKind::Connection),
        (Breaks::Panic, InfraErrorKind::Other),
    ] {
        broker.calls.set_broken("next_deliveries", breaks);
        for found in join_all((0..3).map(|_| look(&f, RUST))).await {
            assert!(
                matches!(&found, Err(RustvelloError::Infrastructure { kind, .. }) if *kind == expected),
                "{found:?}"
            );
        }
        assert_eq!(broker.take_asked(), [3]);
    }
    broker.calls.set_broken("nothing", Breaks::NoAnswer);
    assert_eq!(looks(&f, 1).await, [Some(1)]);
}

/// One connection is dead: who asked on it waits, and nobody else.
#[tokio::test(start_paused = true)]
async fn a_question_that_hangs_does_not_stop_the_other_slots() {
    let (f, broker) = process(9);
    broker
        .calls
        .set_broken("next_deliveries", Breaks::FirstHangs);
    let began = Instant::now();
    let others = async {
        sleep(HALF).await;
        let found = looks(&f, 2).await;
        (found, began.elapsed())
    };
    let (hung, (others, took)) = tokio::join!(looks(&f, 1), others);
    assert_eq!(others, [Some(1), Some(2)]);
    assert!(took < HANGS / 10, "{took:?}");
    // Its answer still counts when it comes.
    assert_eq!(hung, [Some(3)]);
    assert!(began.elapsed() >= HANGS);
    assert_eq!(broker.take_asked(), [1, 2]);
    assert_eq!(looks(&f, 1).await, [Some(4)]);
}

#[tokio::test(start_paused = true)]
async fn slots_of_different_languages_do_not_share_a_question() {
    let (f, broker) = process(2);
    broker
        .due
        .lock()
        .unwrap()
        .extend([(3, PYTHON), (4, PYTHON)]);
    let found = join_all([RUST, PYTHON, RUST, PYTHON].map(|language| look(&f, language))).await;
    let found: Vec<_> = found.into_iter().map(Result::unwrap).collect();
    assert_eq!(found, [Some(1), Some(3), Some(2), Some(4)]);
    let asked: Vec<_> = broker.asked.lock().unwrap().clone();
    let default = || "default".to_owned();
    assert_eq!(asked, [(RUST, default(), 2), (PYTHON, default(), 2)]);
}

/// Fails if each slot moves the turn of the queues on: two slots and two queues would always
/// begin with the same one.
#[tokio::test(start_paused = true)]
async fn the_queues_take_turns_by_question() {
    let (mut f, broker) = process(40);
    f.config.broker_queues = vec!["default".to_owned(), "mail".to_owned()];
    for _ in 0..20 {
        looks(&f, 2).await;
    }
    let asked = broker.asked.lock().unwrap();
    for queue in &f.config.broker_queues {
        assert!(asked.iter().any(|(_, first, _)| first == queue), "{queue}");
    }
}
