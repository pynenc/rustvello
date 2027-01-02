//! How long a runner that is told to stop still waits for its store.
//!
//! A store that does not answer holds each call until the time limit of that call,
//! and a runner makes several in a row. So the runner limits them together, from the
//! moment it is told. Work that is left half-way is what a killed process leaves:
//! recovery takes it up again.

use std::future::Future;
use std::time::Duration;

use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use tokio::sync::watch;
use tokio::time::Instant;

/// For what a runner begins or keeps up: claims, recovery, triggers.
const BEGIN: Duration = Duration::from_secs(5);
/// For what comes when that is over, like the goodbye after the last body.
const LATER: Duration = Duration::from_secs(2);
/// For the outcome of a body that ended: enough for a database that changes its
/// writer, and less than the 30 s that Kubernetes gives a pod by default.
const SAVE: Duration = Duration::from_secs(20);

/// Hears that the runner is told to stop, and when.
#[derive(Clone)]
pub(crate) struct Stopping(watch::Receiver<Option<Instant>>);

/// Where the execution of a run is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    /// The body has not begun.
    Begins,
    /// The body runs: it may take as long as it needs.
    Runs,
    /// The body ended, and its outcome is being saved.
    Saves,
}

impl Phase {
    fn patience(self) -> Option<Duration> {
        match self {
            Self::Begins => Some(BEGIN),
            Self::Runs => None,
            Self::Saves => Some(SAVE),
        }
    }
}

impl Stopping {
    pub(crate) fn new(told: watch::Receiver<Option<Instant>>) -> Self {
        Self(told)
    }

    async fn told(&self) -> Instant {
        let mut told = self.0.clone();
        let at = told.wait_for(Option::is_some).await.ok().and_then(|at| *at);
        match at {
            Some(at) => at,
            // A runner that is gone tells nobody.
            None => std::future::pending().await,
        }
    }

    /// Do `work`, but not for much longer once the runner is told to stop. `None`: it
    /// was left where it was.
    pub(crate) async fn unless_stopped<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        let began = Instant::now();
        tokio::select! {
            biased;
            done = work => Some(done),
            () = async {
                let told = self.told().await;
                tokio::time::sleep_until((told + BEGIN).max(began + LATER)).await;
            } => None,
        }
    }

    /// Execute a run that tells its `phase`. A body is never left because of this, only
    /// the calls to the store before and after it.
    pub(crate) async fn limit(
        &self,
        phase: &watch::Sender<Phase>,
        execution: impl Future<Output = RustvelloResult<()>>,
    ) -> RustvelloResult<()> {
        let mut phase = phase.subscribe();
        tokio::select! {
            // First, so that a phase it has just left is not counted.
            biased;
            outcome = execution => outcome,
            at = async {
                self.told().await;
                loop {
                    let now = *phase.borrow_and_update();
                    let too_long = async {
                        match now.patience() {
                            Some(patience) => tokio::time::sleep(patience).await,
                            None => std::future::pending().await,
                        }
                    };
                    tokio::select! {
                        biased;
                        Ok(()) = phase.changed() => {}
                        () = too_long => break now,
                    }
                }
            } => Err(RustvelloError::Infrastructure {
                kind: InfraErrorKind::Timeout,
                message: match at {
                    Phase::Saves => "the runner stops and the store did not take the outcome of \
                                     the run in time: recovery runs it again",
                    _ => "the runner stops and the store did not answer in time: recovery takes \
                          the run up again",
                }
                .to_owned(),
                source: None,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runner() -> (watch::Sender<Option<Instant>>, Stopping) {
        let (tell, told) = watch::channel(None);
        (tell, Stopping::new(told))
    }

    #[tokio::test(start_paused = true)]
    async fn work_that_hangs_is_left_only_after_the_runner_is_told_to_stop() {
        let (tell, stopping) = runner();
        let began = Instant::now();
        let hangs = stopping.unless_stopped(std::future::pending::<()>());
        let stop = async {
            tokio::time::sleep(Duration::from_secs(100)).await;
            tell.send_replace(Some(Instant::now()));
        };
        let (left, ()) = tokio::join!(hangs, stop);
        assert_eq!(left, None);
        assert_eq!(began.elapsed(), Duration::from_secs(100) + BEGIN);
        // Told before, and quick enough.
        let quick = async { tokio::time::sleep(BEGIN / 2).await };
        assert_eq!(
            stopping.unless_stopped(quick).await,
            None,
            "it came too late"
        );
        let quick = async { tokio::time::sleep(LATER / 2).await };
        assert_eq!(stopping.unless_stopped(quick).await, Some(()));
    }

    /// Fails if a runner that makes several calls to a store that does not answer waits
    /// for each of them as long as for one.
    #[tokio::test(start_paused = true)]
    async fn the_calls_of_a_runner_that_stops_have_one_time_together() {
        let (tell, stopping) = runner();
        let began = Instant::now();
        tell.send_replace(Some(began));
        for _ in 0..3 {
            let hangs = std::future::pending::<()>();
            assert_eq!(stopping.unless_stopped(hangs).await, None);
        }
        assert_eq!(began.elapsed(), BEGIN + 2 * LATER);
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_may_take_its_time_but_saving_its_outcome_may_not() {
        let (tell, stopping) = runner();
        tell.send_replace(Some(Instant::now()));
        let phase = watch::channel(Phase::Begins).0;
        let body = Duration::from_secs(1_000);
        let began = Instant::now();
        let hangs = async {
            tokio::time::sleep(BEGIN / 2).await;
            phase.send_replace(Phase::Runs);
            tokio::time::sleep(body).await;
            phase.send_replace(Phase::Saves);
            std::future::pending().await
        };
        let error = stopping.limit(&phase, hangs).await.unwrap_err();
        assert!(error.to_string().contains("outcome"), "{error}");
        assert_eq!(began.elapsed(), BEGIN / 2 + body + SAVE);
    }

    #[tokio::test(start_paused = true)]
    async fn a_run_that_cannot_begin_is_left() {
        let (tell, stopping) = runner();
        tell.send_replace(Some(Instant::now()));
        let phase = watch::channel(Phase::Begins).0;
        let began = Instant::now();
        let hangs = std::future::pending();
        assert!(stopping.limit(&phase, hangs).await.is_err());
        assert_eq!(began.elapsed(), BEGIN);
    }
}
