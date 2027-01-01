//! What a real Redis reads for one question, when very much waits: nothing that grows with
//! it, and never all of it in one script.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rustvello_core::broker::{Broker, DEFAULT_QUEUE};
use rustvello_core::orchestrator::{
    OrchestratorBlocking, OrchestratorConcurrency, OrchestratorQuery, OrchestratorRecovery,
    OrchestratorStatus, ParkedInvocation,
};
use rustvello_core::page::{ActiveRunnerFilter, Count, PageSize, RunFilter};
use rustvello_core::publication::{
    PublicationChange, PublicationRoute, RuntimePublication, SubmissionPublication,
};
use rustvello_core::trigger::TriggerStore;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus as Status};
use rustvello_proto::trigger::{TriggerDefinitionId, TriggerLogic, TriggerRunId, TriggerRunRecord};
use rustvello_redis::prelude::*;
use rustvello_test_suite::whole::WholeControl;

use super::{new_app, own_redis, redis_uri, Guard};

/// More commands than any single question may need.
const FEW: u64 = 45;

/// One script looks at 1,000 lines.
const MORE_THAN_A_SCRIPT: usize = 1_001;

fn task(name: &str) -> TaskId {
    TaskId::new("bounds", name)
}

fn customer(number: usize) -> SerializedArguments {
    let mut args = SerializedArguments::new();
    args.insert("customer", number.to_string());
    args
}

fn worker() -> RunnerId {
    RunnerId::from_string("worker")
}

/// Parked with the customer `number`, one at a time.
fn parked(id: InvocationId, task: &TaskId, number: usize) -> ParkedInvocation {
    let args = customer(number);
    ParkedInvocation::new(id, task.clone(), Some(&args), 1, DEFAULT_QUEUE, 0.1)
}

fn trigger_run(number: usize, pending: bool) -> TriggerRunRecord {
    let started = InvocationId::new();
    TriggerRunRecord {
        trigger_run_id: TriggerRunId::from(format!("run-{number}")),
        trigger_id: TriggerDefinitionId::from("trigger"),
        task_id: task("triggered"),
        logic: TriggerLogic::Or,
        arguments: serde_json::json!({}),
        participants: Vec::new(),
        claimed_at: Utc::now(),
        executed_at: None,
        triggered_invocation_id: (!pending).then(|| started.clone()),
        planned_invocation_id: Some(started),
        atomic_service_run_id: None,
        atomic_service_runner_id: None,
        skipped_reason: None,
    }
}

struct Fixture {
    _container: Guard,
    pool: Arc<RedisPool>,
    broker: RedisBroker,
    orchestrator: RedisOrchestrator,
    publication: Arc<dyn RuntimePublication>,
}

impl Fixture {
    fn on((container, uri): (Guard, String)) -> Self {
        let options = RedisOptions {
            operation_timeout_ms: 10_000,
            ..RedisOptions::default()
        };
        let pool = RedisPool::new_with_options(&uri, &new_app(), options).unwrap();
        let pool = Arc::new(pool);
        let orchestrator = RedisOrchestrator::new(Arc::clone(&pool));
        Self {
            _container: container,
            broker: RedisBroker::new(Arc::clone(&pool)),
            publication: orchestrator.runtime_publication().unwrap(),
            orchestrator,
            pool,
        }
    }

    /// Submit a run whose customer counts for the limits of its task from now on.
    async fn submit(&self, id: InvocationId, task: &TaskId, args: &SerializedArguments) {
        let call = CallDTO::new(task.clone(), args.clone());
        let submission = SubmissionPublication {
            invocation: InvocationDTO::new(id, task.clone(), call.call_id.clone()),
            call,
            runner_id: RunnerId::from_string("submitter"),
            runner_context: None,
            workflow_root: false,
            cc_arguments: Some(args.clone()),
            rate: None,
            route: PublicationRoute {
                queue: DEFAULT_QUEUE.to_owned(),
                priority: 0.0,
            },
        };
        assert!(self.publication.submit(submission).await.unwrap());
    }

    async fn change(&self, id: &InvocationId, change: PublicationChange) {
        self.publication
            .change(id, &worker(), change, false)
            .await
            .unwrap()
            .expect("the change was made");
    }

    /// Run a script with the prefix of the app as its only argument.
    async fn seed(&self, script: &str) {
        let mut conn = self.pool.conn().await.unwrap();
        redis::Script::new(script)
            .arg(self.pool.prefix())
            .invoke_async::<()>(&mut conn)
            .await
            .unwrap();
    }

    /// Commands that the server ran until now, those inside scripts too.
    async fn commands(&self) -> u64 {
        let mut conn = self.pool.conn().await.unwrap();
        let info: String = redis::cmd("INFO")
            .arg("commandstats")
            .query_async(&mut conn)
            .await
            .unwrap();
        info.lines()
            .filter_map(|line| line.split_once(":calls="))
            .filter_map(|(_, rest)| rest.split(',').next()?.parse::<u64>().ok())
            .sum()
    }

    async fn assert_few_since(&self, before: u64, what: &str) {
        let spent = self.commands().await - before;
        assert!(spent <= FEW, "{what} took {spent} commands");
    }
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn what_waits_costs_a_question_nothing() {
    const WAITING: usize = 300;
    let f = Fixture::on(own_redis().await);

    let python = TaskId::for_language(TaskLanguage::Python, "bounds", "other");
    for _ in 0..WAITING {
        f.broker
            .route_invocation_with_options(&InvocationId::new(), Some(&python), DEFAULT_QUEUE, 0.0)
            .await
            .unwrap();
    }
    let queues = [DEFAULT_QUEUE.to_owned()];
    let before = f.commands().await;
    let polled = f.broker.next_delivery(TaskLanguage::Rust, &queues).await;
    assert!(polled.unwrap().is_none());
    let taken = f
        .broker
        .retrieve_invocation_for_language(TaskLanguage::Rust)
        .await;
    assert_eq!(taken.unwrap(), None);
    f.assert_few_since(before, "a poll beside runs of another language")
        .await;

    let limited = task("limited");
    let args = customer(1);
    let ids: Vec<InvocationId> = (0..WAITING).map(|_| InvocationId::new()).collect();
    for id in &ids {
        f.submit(id.clone(), &limited, &args).await;
    }
    let mut one_at_a_time = TaskConfig::default();
    one_at_a_time.concurrency_control = ConcurrencyControlType::Argument;
    one_at_a_time.running_concurrency = Some(1);
    let before = f.commands().await;
    let first = f
        .orchestrator
        .find_existing(&limited, Some(&args), &[Status::Registered])
        .await;
    assert_eq!(first.unwrap().as_ref(), ids.first());
    let has_place = f
        .orchestrator
        .try_acquire_concurrency_slot(&ids[1], &limited, &one_at_a_time, Some(&args))
        .await;
    assert!(!has_place.unwrap());
    f.assert_few_since(before, "a limit with many runs of one customer")
        .await;

    let triggers = RedisTriggerStore::new(Arc::clone(&f.pool));
    for number in 0..=WAITING {
        let run = trigger_run(number, number < WAITING);
        triggers.store_trigger_run(&run).await.unwrap();
    }
    let later = Utc::now() + chrono::Duration::seconds(60);
    let before = f.commands().await;
    assert_eq!(triggers.forget_events(later, 10).await.unwrap(), 1);
    f.assert_few_since(before, "forgetting behind many pending trigger runs")
        .await;
}

/// The parked runs of the other keys are unknown here, so whoever looks at such a key
/// removes it.
#[tokio::test]
#[ignore = "requires Docker"]
async fn an_end_looks_at_other_keys_only_if_they_are_few() {
    let f = Fixture::on(redis_uri().await);
    for (name, others, left) in [("many", 20, 20), ("few", 3, 0)] {
        let task = task(name);
        let (first, second) = (InvocationId::new(), InvocationId::new());
        for id in [&first, &second] {
            f.submit(id.clone(), &task, &customer(0)).await;
        }
        f.change(
            &second,
            PublicationChange::Park(parked(second.clone(), &task, 0)),
        )
        .await;
        for number in 1..=others {
            let unknown = parked(InvocationId::new(), &task, number);
            f.orchestrator.park_invocation(&unknown).await.unwrap();
        }

        f.change(&first, PublicationChange::Status(Status::Cancelled))
            .await;
        let woken = f.orchestrator.get_invocation_status(&second).await;
        assert_eq!(woken.unwrap().status, Status::Rerouted, "{name}");
        let keys = f.orchestrator.get_parked_keys(Some(&task)).await.unwrap();
        assert_eq!(keys.len(), left, "{name}");
    }
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn what_is_behind_a_thousand_others_is_found() {
    let f = Fixture::on(redis_uri().await);
    let numbered = |n: usize| format!("a{n:04}");

    // A run that waits for nobody any more, behind those that it waited for.
    let waited = InvocationId::from_string("z");
    f.submit(waited.clone(), &task("waited"), &customer(1))
        .await;
    let ended: Vec<InvocationId> = (1..=MORE_THAN_A_SCRIPT)
        .map(|n| InvocationId::from_string(numbered(n)))
        .collect();
    f.orchestrator
        .set_waiting_for_many(&waited, &ended)
        .await
        .unwrap();
    f.orchestrator
        .set_waiting_for(&InvocationId::from_string("waiter"), &waited)
        .await
        .unwrap();
    f.seed(
        r"
        for n = 1, 1001 do
            redis.call('DEL', ARGV[1] .. 'orch:waiters:' .. string.format('a%04d', n))
        end
        ",
    )
    .await;
    let found = f.orchestrator.get_waited_for(10).await.unwrap();
    assert_eq!(found, [waited]);

    // A worker behind killed ones.
    let killed: Vec<RunnerId> = (1..=MORE_THAN_A_SCRIPT)
        .map(|n| RunnerId::from_string(numbered(n)))
        .collect();
    f.orchestrator
        .register_heartbeats(&killed, false)
        .await
        .unwrap();
    f.seed("redis.call('DEL', ARGV[1] .. 'orch:heartbeats:0')")
        .await;
    f.orchestrator
        .register_heartbeat(&worker(), true)
        .await
        .unwrap();
    let alive = ActiveRunnerFilter {
        seen_within: Duration::from_secs(60),
        can_run_atomic_service: None,
    };
    let page = f
        .orchestrator
        .list_active_runners(&alive, None, PageSize::new(1))
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].runner_id, worker());
    assert_eq!(page.next, None);

    // A run of one task behind those of another, all of which are due only now.
    let (many, rare) = (task("many"), task("rare"));
    let queue = "long";
    for _ in 0..MORE_THAN_A_SCRIPT {
        f.broker
            .route_invocation_after(
                &InvocationId::new(),
                Some(&many),
                queue,
                1.0,
                Duration::ZERO,
            )
            .await
            .unwrap();
    }
    let last = InvocationId::new();
    f.broker
        .route_invocation_with_options(&last, Some(&rare), queue, 0.0)
        .await
        .unwrap();
    let queues = [queue.to_owned()];
    for (task, count) in [
        (None, MORE_THAN_A_SCRIPT + 1),
        (Some(&many), MORE_THAN_A_SCRIPT),
        (Some(&rare), 1),
    ] {
        let found = f.broker.count_invocations_in_queues(&queues, task).await;
        assert_eq!(found.unwrap(), count, "{task:?}");
    }
    let found = f
        .broker
        .retrieve_invocation_from_queue(queue, Some(&rare))
        .await;
    assert_eq!(found.unwrap(), Some(last));
    let gone = f
        .broker
        .retrieve_invocation_from_queue(queue, Some(&rare))
        .await;
    assert_eq!(gone.unwrap(), None);
}

/// A task without arguments has one call for all its runs.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_count_of_a_call_says_when_it_stopped() {
    let f = Fixture::on(redis_uri().await);
    let call = CallDTO::new(task("plain"), SerializedArguments::new()).call_id;
    f.seed(&format!(
        r#"
        local p = ARGV[1]
        for n = 1, 10001 do
            local id = string.format('run-%05d', n)
            redis.call('HSET', p .. 'orch:run:' .. id, 'task', '{task}', 'call', '{call}')
            redis.call('SET', p .. 'orch:status:' .. id,
                '{{"status":"Registered","runner_id":null,"timestamp":"2026-01-02T03:04:05Z"}}')
            redis.call('ZADD', p .. 'orch:by_call:{call}', n, id)
        end
        "#,
        task = task("plain"),
    ))
    .await;
    for (status, count) in [
        (Status::Registered, Count::AtLeast(5)),
        (Status::Failed, Count::AtLeast(0)),
    ] {
        let filter = RunFilter::of_call(call.clone()).with_statuses(&[status]);
        let found = f.orchestrator.count_runs(&filter, 5).await.unwrap();
        assert_eq!(found, count, "{status:?}");
    }
}

/// The record of a parked run is changed as a text: its priority stays exact, and an
/// argument with the name of the limit stays as it is.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_raised_limit_changes_nothing_else() {
    let f = Fixture::on(redis_uri().await);
    let task = task("raised");
    let mut args = SerializedArguments::new();
    args.insert("limit", "1");
    let park = |priority: f64| {
        let id = InvocationId::new();
        ParkedInvocation::new(id, task.clone(), Some(&args), 1, DEFAULT_QUEUE, priority)
    };
    let (first, mut second) = (park(0.1 + 0.2), park(1.0 / 3.0));
    second.parked_at += chrono::Duration::seconds(1);
    for run in [&first, &second] {
        f.orchestrator.park_invocation(run).await.unwrap();
    }
    let stored = async || {
        f.orchestrator
            .get_parked_invocations(&task, &first.cc_key)
            .await
            .unwrap()
    };
    let raise = async |limit, most| {
        f.orchestrator
            .raise_parked_limit(&task, &first.cc_key, limit, most)
            .await
            .unwrap()
    };
    let mut expected = stored().await;
    assert_eq!(expected.len(), 2);
    assert_eq!(raise(9, 0).await, 0, "nobody is to be looked at");
    assert_eq!(raise(3, 1).await, 1);
    assert_eq!(raise(3, 1).await, 0, "it has this limit");
    assert_eq!(raise(2, 2).await, 1, "a larger limit stays");

    expected[0].limit = 3;
    expected[1].limit = 2;
    assert_eq!(stored().await, expected);

    let ids = [second.invocation_id, InvocationId::new()];
    let among = f.orchestrator.parked_among(&ids).await.unwrap();
    assert_eq!(among, ids[..1]);
}
