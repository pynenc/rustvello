//! The outbox of the triggers: claimed runs whose invocation is not submitted yet.
//!
//! It can hold many runs that nobody takes out, for example of a task that only another
//! program has, or that exists no more. So a round reads some pages and goes past what
//! it cannot submit, and the next round goes on where this one stopped: every run has
//! its turn, and the error of one run stops no other.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::failpoints;
use rustvello_core::page::{PageSize, TriggerRunCursor};
use rustvello_core::publication::PublicationRoute;
use rustvello_proto::config::AppConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::trigger::TriggerRunRecord;

use crate::runner::failure_log::FailureLog;
use crate::task_catalog::TaskCatalog;

use super::at_once::AT_ONCE;
use super::triggers::{json_value_to_serialized_args, SKIPPED_TASK_RUNNING};
use super::Orchestrator;

/// What a round looks at, at most.
const RUNS_PER_PAGE: usize = 500;
const PAGES_PER_ROUND: usize = 10;

/// A round that submitted this many ends with its page: events and schedules wait for it.
const SUBMITTED_PER_ROUND: usize = 1000;

/// So many runs without an answer, and none with one: the store is away, not the run bad.
const UNANSWERED_RUNS: usize = 3;

/// A younger run of a task that this worker does not know is no news: a worker that has
/// the task submits it in its next round.
const UNKNOWN_AFTER_SECONDS: i64 = 600;

/// Tasks that the warning names.
const TASKS_SHOWN: usize = 10;

pub(super) struct Outbox {
    look: tokio::sync::Mutex<Look>,
    /// Held from the question whether the last run of a task is over to the submit of the
    /// next one: of two runs of a trigger with `skip_if_running`, the second sees the first.
    only_one: tokio::sync::Mutex<()>,
    failures: FailureLog,
}

impl Default for Outbox {
    fn default() -> Self {
        Self {
            look: tokio::sync::Mutex::default(),
            only_one: tokio::sync::Mutex::default(),
            failures: FailureLog::new("submitting a run of a trigger"),
        }
    }
}

/// Where the last round stopped, and what it saw on this way through the outbox.
#[derive(Default)]
struct Look {
    /// `None`: the next round begins at the oldest run.
    after: Option<TriggerRunCursor>,
    /// Old runs of each task that this worker does not know.
    unknown: HashMap<TaskId, usize>,
    /// Those of these tasks that a warning named.
    warned: HashSet<TaskId>,
}

impl Look {
    fn passes(&mut self, run: &TriggerRunRecord, now: DateTime<Utc>) {
        if run.claimed_at < now - Duration::seconds(UNKNOWN_AFTER_SECONDS) {
            *self.unknown.entry(run.task_id.clone()).or_default() += 1;
        }
    }

    /// At the end of the outbox. Returns a warning when a task is new in it.
    fn ends(&mut self) -> Option<String> {
        let unknown = std::mem::take(&mut self.unknown);
        self.warned.retain(|task| unknown.contains_key(task));
        let known = self.warned.len();
        self.warned.extend(unknown.keys().cloned());
        (self.warned.len() > known).then(|| warning(&unknown))
    }
}

fn warning(unknown: &HashMap<TaskId, usize>) -> String {
    let runs: usize = unknown.values().sum();
    let mut tasks: Vec<String> = unknown
        .iter()
        .map(|(task, runs)| format!("{task} ({runs})"))
        .collect();
    tasks.sort();
    let more = match tasks.len().saturating_sub(TASKS_SHOWN) {
        0 => String::new(),
        more => format!(" and {more} more"),
    };
    tasks.truncate(TASKS_SHOWN);
    format!(
        "{runs} claimed run(s) of triggers wait for tasks that this worker does not know: \
         {}{more}. They start when a worker that has the task runs, and wait until then",
        tasks.join(", ")
    )
}

fn is_unanswered(error: &RustvelloError) -> bool {
    matches!(error, RustvelloError::Infrastructure { kind, .. } if kind.is_retriable())
}

impl Orchestrator {
    /// Submit the claimed runs, the oldest first, and return their invocations. An error
    /// of one run is logged, and it stays for a later round; it is the answer only when
    /// nothing was submitted.
    pub(super) async fn submit_claimed_runs(
        &self,
        runner_id: &RunnerId,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let Some(tm) = &self.backends.trigger_manager else {
            return Ok(Vec::new());
        };
        let routes = task_catalog.all_routing(app_config);
        let now = Utc::now();
        let mut look = self.outbox.look.lock().await;
        let mut submitted = Vec::new();
        let mut first_error = None;
        let mut unanswered = 0;
        'round: for _ in 0..PAGES_PER_ROUND {
            let page = tm
                .store()
                .pending_trigger_runs(look.after.as_ref(), PageSize::new(RUNS_PER_PAGE))
                .await?;
            for part in page.items.chunks(AT_ONCE) {
                let mut some = Vec::with_capacity(part.len());
                for run in part {
                    match routes.get(&run.task_id) {
                        Some((queue, priority)) => some.push((run, queue, *priority)),
                        None => look.passes(run, now),
                    }
                }
                if some.is_empty() {
                    continue;
                }
                let outcomes = self
                    .at_once
                    .each(&some, |(run, queue, priority)| {
                        let route = PublicationRoute {
                            queue: (*queue).clone(),
                            priority: *priority,
                        };
                        self.submit_claimed_run(run, route, runner_id, app_config, task_catalog)
                    })
                    .await;
                let is_answer = |one: &RustvelloResult<_>| !one.as_ref().is_err_and(is_unanswered);
                if outcomes.iter().any(is_answer) {
                    unanswered = 0;
                } else {
                    unanswered += outcomes.len();
                }
                for ((run, ..), outcome) in some.iter().zip(outcomes) {
                    match outcome {
                        Ok(invocation_id) => submitted.extend(invocation_id),
                        Err(error) => {
                            let run_id = &run.trigger_run_id;
                            self.outbox.failures.failed(&format!("{run_id}: {error}"));
                            first_error.get_or_insert(error);
                        }
                    }
                }
                if unanswered >= UNANSWERED_RUNS {
                    // After these, so that no run can hold up the others.
                    look.after = part.last().map(|run| {
                        TriggerRunCursor::new(run.claimed_at, run.trigger_run_id.clone())
                    });
                    break 'round;
                }
            }
            look.after = page.next;
            if look.after.is_none() {
                if let Some(warning) = look.ends() {
                    tracing::warn!("{warning}");
                }
                break;
            }
            if submitted.len() >= SUBMITTED_PER_ROUND {
                break;
            }
        }
        match first_error {
            Some(error) if submitted.is_empty() => Err(error),
            Some(_) => Ok(submitted),
            None => {
                self.outbox.failures.succeeded();
                Ok(submitted)
            }
        }
    }

    /// `None`: there is nothing to submit, and the run is done.
    async fn submit_claimed_run(
        &self,
        run: &TriggerRunRecord,
        route: PublicationRoute,
        runner_id: &RunnerId,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
    ) -> RustvelloResult<Option<InvocationId>> {
        let (Some(tm), Some(invocation_id)) =
            (&self.backends.trigger_manager, &run.planned_invocation_id)
        else {
            return Ok(None);
        };
        let trigger = tm.store().get_trigger(&run.trigger_id).await?;
        let alone = match trigger {
            Some(trigger) if trigger.skip_if_running => Some(self.outbox.only_one.lock().await),
            _ => None,
        };
        let is_skipped = alone.is_some()
            && self
                .trigger_run_is_skipped(run, invocation_id, app_config, task_catalog)
                .await?;
        if is_skipped {
            tracing::info!(
                trigger_run_id = %run.trigger_run_id,
                task_id = %run.task_id,
                "trigger run skipped: the last run of the task is not over (skip_if_running)"
            );
            tm.skip_trigger_run(&run.trigger_run_id, SKIPPED_TASK_RUNNING)
                .await?;
            return Ok(None);
        }
        let arguments = json_value_to_serialized_args(&run.arguments);
        let rate = self.catalog_rate_request(app_config, task_catalog, &run.task_id, &arguments)?;
        let publication = self.publication()?;
        self.publish_trigger_run(
            run,
            invocation_id,
            runner_id,
            route,
            rate,
            publication.as_ref(),
        )
        .await?;
        drop(alone);
        failpoints::boundary("trigger.published", invocation_id.as_str()).await?;
        tm.complete_trigger_run(&run.trigger_run_id, invocation_id)
            .await?;
        failpoints::boundary("trigger.completed", invocation_id.as_str()).await?;
        Ok(Some(invocation_id.clone()))
    }
}

#[cfg(all(test, feature = "mem"))]
mod tests {
    use std::sync::Arc;

    use rustvello_core::orchestrator::OrchestratorStatus;
    use rustvello_core::trigger::{TriggerManager, TriggerStore};
    use rustvello_mem::trigger::MemTriggerStore;
    use rustvello_proto::config::TaskConfig;
    use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};
    use rustvello_proto::trigger::{
        TriggerDefinitionDTO, TriggerDefinitionId, TriggerLogic, TriggerRunId,
    };
    use rustvello_test_suite::whole::WholeTriggers;

    use super::super::test_store::{stores, Stores};
    use super::*;

    struct Fixture {
        orchestrator: Orchestrator,
        triggers: Arc<MemTriggerStore>,
        stores: Stores,
        catalog: TaskCatalog,
    }

    impl Fixture {
        fn new() -> Self {
            let stores = stores(false);
            let triggers = Arc::new(MemTriggerStore::new());
            let orchestrator = Orchestrator::for_runner(
                Arc::clone(&stores.control) as _,
                Arc::clone(&stores.state) as _,
                Arc::clone(&stores.broker) as _,
                Some(TriggerManager::new(Arc::clone(&triggers) as _)),
                None,
                0.0,
            );
            let mut catalog = TaskCatalog::new();
            catalog
                .register_task(
                    known(),
                    TaskConfig::default(),
                    Arc::new(|_| Ok("null".to_owned())),
                )
                .unwrap();
            Self {
                orchestrator,
                triggers,
                stores,
                catalog,
            }
        }

        /// Claimed `age` seconds ago; returns the invocation it will have.
        async fn claimed(&self, name: &str, task_id: TaskId, age: i64) -> InvocationId {
            let run = claimed(name, task_id, age);
            self.triggers.store_trigger_run(&run).await.unwrap();
            run.planned_invocation_id.unwrap()
        }

        async fn round(&self) -> RustvelloResult<Vec<InvocationId>> {
            self.orchestrator
                .trigger_loop_iteration(&RunnerId::new(), &AppConfig::default(), &self.catalog)
                .await
        }
    }

    fn known() -> TaskId {
        TaskId::new("shop", "known")
    }

    fn gone() -> TaskId {
        TaskId::new("shop", "gone")
    }

    fn claimed(name: &str, task_id: TaskId, age: i64) -> TriggerRunRecord {
        TriggerRunRecord {
            trigger_run_id: TriggerRunId::from(name),
            trigger_id: TriggerDefinitionId::from("trigger"),
            task_id,
            logic: TriggerLogic::Or,
            arguments: serde_json::json!({}),
            participants: Vec::new(),
            claimed_at: Utc::now() - Duration::seconds(age),
            executed_at: None,
            planned_invocation_id: Some(InvocationId::new()),
            triggered_invocation_id: None,
            atomic_service_run_id: None,
            atomic_service_runner_id: None,
            skipped_reason: None,
        }
    }

    #[tokio::test]
    async fn runs_of_unknown_tasks_hold_up_no_other() {
        let outbox = Fixture::new();
        for number in 0..1_200 {
            outbox
                .claimed(&format!("old-{number}"), gone(), 9_000)
                .await;
        }
        let young = outbox.claimed("young", known(), 1).await;
        assert_eq!(outbox.round().await.unwrap(), [young]);
        let waiting = outbox.triggers.get_pending_trigger_runs().await.unwrap();
        assert_eq!(waiting.len(), 1_200, "they wait for a worker with the task");
    }

    /// More than a round reads: the next one goes on where it stopped, and one after the
    /// last run begins again.
    #[tokio::test]
    async fn every_run_has_its_turn() {
        let outbox = Fixture::new();
        for number in 0..RUNS_PER_PAGE * PAGES_PER_ROUND {
            outbox
                .claimed(&format!("old-{number}"), gone(), 9_000)
                .await;
        }
        let young = outbox.claimed("young", known(), 1).await;
        assert!(outbox.round().await.unwrap().is_empty());
        assert_eq!(outbox.round().await.unwrap(), [young]);
        let first = outbox.claimed("the first", known(), 9_999).await;
        assert_eq!(outbox.round().await.unwrap(), [first]);
    }

    #[tokio::test]
    async fn the_error_of_one_run_stops_no_other() {
        let outbox = Fixture::new();
        let bad = outbox.claimed("bad", known(), 20).await;
        let good = outbox.claimed("good", known(), 10).await;
        let unreadable = &outbox.stores.control.unreadable;
        unreadable.lock().unwrap().insert(bad.clone());
        assert_eq!(outbox.round().await.unwrap(), [good]);
        outbox.round().await.expect_err("only the bad one is left");
        unreadable.lock().unwrap().clear();
        assert_eq!(outbox.round().await.unwrap(), [bad]);
        assert!(outbox.round().await.unwrap().is_empty());
    }

    /// Fails if the runs of a flood of events are submitted one after the other.
    #[tokio::test(start_paused = true)]
    async fn many_runs_are_submitted_at_once() {
        let outbox = Fixture::new();
        for number in 0..40 {
            outbox.claimed(&format!("run-{number}"), known(), 1).await;
        }
        let calls = &outbox.stores.calls;
        let submitted = calls.are_made_at_once(outbox.round()).await;
        assert_eq!(submitted.unwrap().len(), 40);
    }

    /// Fails if two runs of a trigger that skips start together, if one that waits in the
    /// queue does not count, or if one that is over does. For a task without a limit and
    /// for one whose limit goes by its arguments.
    #[tokio::test(start_paused = true)]
    async fn of_many_runs_of_a_trigger_that_skips_one_starts() {
        for mode in [
            ConcurrencyControlType::Unlimited,
            ConcurrencyControlType::Argument,
        ] {
            let mut outbox = Fixture::new();
            let task_id = TaskId::new("shop", "skips");
            let mut config = TaskConfig::default();
            config.concurrency_control = mode;
            let body = Arc::new(|_| Ok("null".to_owned()));
            outbox
                .catalog
                .register_task(task_id.clone(), config, body)
                .unwrap();
            let trigger = TriggerDefinitionDTO {
                trigger_id: TriggerDefinitionId::from("trigger"),
                task_id: task_id.clone(),
                condition_ids: Vec::new(),
                logic: TriggerLogic::Or,
                argument_template: None,
                skip_if_running: true,
            };
            outbox.triggers.register_trigger(&trigger).await.unwrap();
            let claim = async |from: usize| {
                for number in from..from + 5 {
                    outbox
                        .claimed(&format!("run-{number}"), task_id.clone(), 1)
                        .await;
                }
            };
            claim(0).await;
            outbox.stores.calls.set_far(true);
            let first = outbox.round().await.unwrap();
            assert_eq!(first.len(), 1, "{mode:?}");
            outbox.stores.calls.set_far(false);

            let (control, runner) = (&outbox.stores.control.mem, RunnerId::new());
            use InvocationStatus::{Pending, Running, Success};
            for (now, started) in [(Pending, 0), (Running, 0), (Success, 1)] {
                let taken = control.set_invocation_status(&first[0], now, Some(&runner));
                taken.await.unwrap();
                claim(now as usize * 10).await;
                let round = outbox.round().await.unwrap();
                assert_eq!(round.len(), started, "{mode:?}, the first is {now:?}");
            }
            assert!(outbox.round().await.unwrap().is_empty(), "all are settled");
        }
    }

    #[test]
    fn a_warning_names_each_unknown_task_once() {
        let now = Utc::now();
        let mut look = Look::default();
        let trip = |look: &mut Look, runs: &[(&str, i64)]| {
            for (task, age) in runs {
                look.passes(&claimed("run", TaskId::new("shop", *task), *age), now);
            }
            look.ends()
        };
        let first = trip(
            &mut look,
            &[("ship", 9_000), ("ship", 9_000), ("bill", 9_000)],
        )
        .unwrap();
        assert!(first.starts_with("3 claimed run(s)"), "{first}");
        assert!(
            first.contains("rust::shop.bill (1), rust::shop.ship (2)."),
            "{first}"
        );
        // The same again is no news, and a young run soon has a worker.
        assert_eq!(trip(&mut look, &[("ship", 9_000), ("pack", 5)]), None);
        assert!(trip(&mut look, &[("ship", 9_000), ("pack", 9_000)]).is_some());
    }
}
