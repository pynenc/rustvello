//! Two workers at the same moment. Each race runs many times; what it checks holds
//! whoever is first.

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::future::join_all;
use futures_util::StreamExt;
use rustvello_core::error::RustvelloError;
use rustvello_core::execution::IDENTITY_KEY;
use rustvello_core::orchestrator::{OrchestratorConcurrency, OrchestratorStatus};
use rustvello_core::publication::PublicationChange;
use rustvello_core::state_backend::StateBackendQuery;
use rustvello_core::suspension::SignalOutcome;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::payload::Payload;

use super::{new_db, one_place, owner, replica_set, standalone, Fixture, Status};

const ROUNDS: usize = 60;

/// Run `race` with a new run each time, ten at once.
async fn repeat<F: Future<Output = ()>>(race: impl Fn(Fixture, usize) -> F) {
    let base = Fixture::new().await;
    futures_util::stream::iter(0..ROUNDS)
        .for_each_concurrent(10, |round| race(base.another(), round))
        .await;
}

/// Catches a signal that is stored after the workflow looked for it and before it
/// is seen to wait: the workflow would sleep until its deadline.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_signal_is_never_missed_by_a_workflow_that_starts_to_wait() {
    repeat(|f, round| async move {
        f.seed_running().await;
        let attempt = f.begin(&owner()).await.attempt;
        let publication = f.publication();
        let value = Payload::from("1");
        let suspend = f.change(f.suspension(attempt));
        let signal = publication.send_signal(&f.id, "go", &value);
        // Take turns in who is asked first.
        let outcome = if round % 2 == 0 {
            tokio::join!(suspend, signal).1
        } else {
            tokio::join!(signal, suspend).0
        };
        assert_eq!(outcome.unwrap(), SignalOutcome::Accepted);
        assert_eq!(f.status().await, Status::Retry);
        assert_eq!(f.due().await, 1, "the workflow missed its signal");
        f.run_to_the_end("signal and suspend").await;
    })
    .await;
}

/// Catches a run that parks just after the last place became free, when nobody
/// will wake it any more, and one that two workers wake together.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_run_that_parks_while_the_place_becomes_free_is_woken_once() {
    repeat(|f, round| async move {
        f.submit().await;
        let holder = InvocationId::new();
        assert!(f.take(&holder).await);
        let park = async {
            f.change(PublicationChange::Park(f.parked())).await;
            f.wake().await
        };
        let release = async {
            f.leave(&holder).await;
            f.wake().await
        };
        let (one, two) = if round % 2 == 0 {
            tokio::join!(park, release)
        } else {
            tokio::join!(release, park)
        };
        assert_eq!(one + two, 1, "woken");
        assert_eq!(f.status().await, Status::Rerouted);
        assert_eq!(f.queued().await, 1);
        assert!(!f.place_is_free().await, "it was woken without its place");
        f.run_to_the_end("park and release").await;
    })
    .await;
}

/// Catches a step that an old attempt saves after the new one looked for it: the
/// new attempt would do the step a second time, and both would count as saved.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_new_attempt_sees_every_step_that_was_saved() {
    repeat(|f, round| async move {
        f.seed_running().await;
        f.begin(&owner()).await;
        let old = f.state.get_workflow_data(&f.id, IDENTITY_KEY);
        let old = old.await.unwrap().unwrap();
        let value = Payload::from("1");
        let save = f
            .state
            .set_workflow_data_if(&f.id, (IDENTITY_KEY, &old), "step", &value);
        let next = async {
            f.begin(&owner()).await;
            f.state.get_workflow_data(&f.id, "step").await.unwrap()
        };
        let (saved, seen) = if round % 2 == 0 {
            tokio::join!(save, next)
        } else {
            let (seen, saved) = tokio::join!(next, save);
            (saved, seen)
        };
        assert_eq!(saved.unwrap(), seen.is_some(), "saved, but not seen");
        let stored = f.state.get_workflow_data(&f.id, "step").await.unwrap();
        assert_eq!(stored, seen, "saved after the new attempt began");
    })
    .await;
}

/// Catches a claim that reads the status and writes it in two steps.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn one_of_many_workers_gets_a_run() {
    repeat(|f, _| async move {
        f.submit().await;
        let entry = f.deliver().await.unwrap().entry.unwrap();
        let (f, publication) = (&f, f.publication());
        let claims = (0..6).map(|n| {
            let (publication, runner) = (&publication, RunnerId::from_string(format!("w{n}")));
            async move {
                // From the queue, and past it because somebody waits for the run.
                let claim = if n % 2 == 0 {
                    publication.claim_delivered(&f.id, &runner, entry).await
                } else {
                    publication.claim_not_started(&f.id, &runner).await
                };
                match claim {
                    Ok(record) => record.unwrap().runner_id == Some(runner),
                    Err(RustvelloError::InvalidStatusTransition { .. }) => false,
                    Err(error) => panic!("{error}"),
                }
            }
        });
        let winners = join_all(claims).await.into_iter().filter(|won| *won);
        assert_eq!(winners.count(), 1);
        assert_eq!(f.history().await, [Status::Registered, Status::Pending]);
        assert_eq!(f.queued().await, 0);
    })
    .await;
}

/// Two clients send the same runs, in opposite orders. Catches a block that is
/// stored twice, or that fails because the other one was faster.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn two_equal_blocks_at_once_store_each_run_once() {
    repeat(|f, _| async move {
        let mut backwards = f.block();
        backwards.reverse();
        let publication = f.publication();
        let (one, two) = tokio::join!(
            publication.submit_block(f.block()),
            publication.submit_block(backwards),
        );
        let new = [one.unwrap(), two.unwrap()].concat();
        assert_eq!(new.iter().filter(|new| **new).count(), 3);
        for _ in 0..3 {
            assert!(f.deliver().await.is_some());
        }
        assert!(f.deliver().await.is_none(), "queued twice");
    })
    .await;
}

/// Limit 2, eight workers. Catches a place that is counted and taken in two steps.
/// It runs on a standalone server too: the limit needs no transaction.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn no_more_runs_than_the_limit_have_a_place() {
    for uri in [replica_set(), standalone()] {
        let f = Fixture::open(uri, new_db(), InvocationId::new()).await;
        let mut two_places = one_place();
        two_places.running_concurrency = Some(2);
        let (inside, most, taken) = (
            AtomicUsize::new(0),
            AtomicUsize::new(0),
            AtomicUsize::new(0),
        );
        join_all((0..8).map(|_| async {
            for _ in 0..40 {
                let run = InvocationId::new();
                let got = f
                    .control
                    .try_acquire_concurrency_slot(&run, &f.task(), &two_places, None)
                    .await
                    .unwrap();
                if got {
                    let now = inside.fetch_add(1, Ordering::SeqCst) + 1;
                    most.fetch_max(now, Ordering::SeqCst);
                    taken.fetch_add(1, Ordering::SeqCst);
                    // Others ask while this one is inside.
                    f.status_of_nothing().await;
                    inside.fetch_sub(1, Ordering::SeqCst);
                    f.leave(&run).await;
                }
            }
        }))
        .await;
        assert_eq!(most.into_inner(), 2);
        // The first two got one, and later ones after them.
        assert!(taken.into_inner() > 2);
    }
}

impl Fixture {
    /// A round trip that changes nothing.
    async fn status_of_nothing(&self) {
        let nobody = InvocationId::new();
        assert!(self.control.get_invocation_status(&nobody).await.is_err());
    }
}
