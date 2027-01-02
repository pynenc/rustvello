//! Saved steps: a finished step is not run again, and changed code is refused.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_core::context::INVOCATION_CTX;
use rustvello_core::error::TaskError;
use rustvello_core::execution::begin_execution;
use rustvello_core::state_backend::StateBackend;

/// What each step function did, per workflow argument.
static EFFECTS: Mutex<Option<HashMap<String, Vec<String>>>> = Mutex::new(None);
static APP: OnceLock<Arc<RustvelloApp>> = OnceLock::new();

fn effect(case: &str, what: impl Into<String>) {
    let mut effects = EFFECTS.lock().unwrap();
    let cases = effects.get_or_insert_with(HashMap::new);
    cases.entry(case.to_owned()).or_default().push(what.into());
}

fn effects(case: &str) -> Vec<String> {
    let effects = EFFECTS.lock().unwrap();
    effects
        .as_ref()
        .and_then(|cases| cases.get(case).cloned())
        .unwrap_or_default()
}

fn fail<T>(message: &str) -> RustvelloResult<T> {
    Err(RustvelloError::Internal {
        message: message.into(),
    })
}

fn attempt() -> u32 {
    get_invocation_context().unwrap().num_retries
}

fn unique(name: &str) -> String {
    format!("{name}-{}", InvocationId::new())
}

async fn memory_app(name: &str) -> RustvelloApp {
    Rustvello::builder()
        .app_id(name)
        .auto_discover_tasks()
        .build()
        .await
        .unwrap()
}

/// Run everything queued, and return the workflow's result or stored error.
async fn run(app: RustvelloApp, id: &InvocationId) -> Result<String, TaskError> {
    let state = app.state_backend();
    drain(app.into_runner(), state, id).await
}

async fn drain(
    runner: TaskRunner,
    state: Arc<dyn StateBackend>,
    id: &InvocationId,
) -> Result<String, TaskError> {
    let runner = runner.with_num_workers(1);
    while runner.run_one().await.unwrap() {}
    match state.get_result(id).await.unwrap() {
        Some(result) => Ok(result.as_inline().unwrap().to_owned()),
        None => Err(state.get_error(id).await.unwrap().expect("no outcome")),
    }
}

#[rustvello::workflow(max_retries = 2)]
fn charge_then_fail(case: String) -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let payment: String = root.step("charge", |step| {
        effect(&case, step.key());
        Ok(format!("paid in attempt {}", attempt()))
    })?;
    // A helper that resolves its own root continues the count.
    let receipt: u32 = WorkflowRoot::current()?.step("receipt", |step| {
        effect(&case, step.name());
        Ok(attempt())
    })?;
    if attempt() < 2 {
        return fail("after both steps");
    }
    Ok(format!("{payment}, receipt {receipt}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saved_step_is_not_run_again() {
    let app = memory_app("steps-once").await;
    let case = unique("once");
    let params = ChargeThenFailParams { case: case.clone() };
    let handle = app
        .submit_call(&ChargeThenFailTask::new(), params)
        .await
        .unwrap();
    let id = handle.invocation_id().clone();
    let result = run(app, &id).await.unwrap();
    assert_eq!(result, "\"paid in attempt 0, receipt 0\"");
    assert_eq!(effects(&case), [format!("{id}:step:1"), "receipt".into()]);
}

#[rustvello::workflow(max_retries = 1)]
async fn retries_inside(case: String) -> RustvelloResult<Vec<String>> {
    let root = WorkflowRoot::current()?;
    let mut results = Vec::new();
    for tries in 0..3 {
        let step = root.step_async("flaky", |step| {
            effect(&case, step.key());
            async move {
                if tries < 2 {
                    return fail("not yet");
                }
                Ok(format!("try {tries}"))
            }
        });
        if let Ok(value) = step.await {
            results.push(value);
        }
    }
    if attempt() == 0 {
        return fail("after the step");
    }
    Ok(results)
}

/// The body calls the failed step again: same place, same key, and the next
/// attempt finds the one result.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_step_keeps_its_place_and_key() {
    let app = memory_app("steps-flaky").await;
    let case = unique("flaky");
    let params = RetriesInsideParams { case: case.clone() };
    let handle = app
        .submit_call(&RetriesInsideTask::new(), params)
        .await
        .unwrap();
    let id = handle.invocation_id().clone();
    let _ = run(app, &id).await;
    let key = format!("{id}:step:1");
    assert_eq!(effects(&case)[..3], [key.clone(), key.clone(), key]);
}

#[rustvello::workflow]
async fn concurrent(case: String) -> RustvelloResult<(String, String, String)> {
    let root = WorkflowRoot::current()?;
    let slow = root.step_async("slow", |step| {
        effect(&case, step.key());
        async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            Ok(step.key())
        }
    });
    let quick = root.step_async("quick", |step| async move { Ok(step.key()) });
    let (quick, slow) = tokio::try_join!(quick, slow)?;
    let last = root
        .step_async("last", |step| async move { Ok(step.key()) })
        .await?;
    Ok((slow, quick, last))
}

#[rustvello::workflow(max_retries = 1)]
async fn failures_beside_others(case: String) -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let charge = |customer: u32, works: bool| {
        let case = case.clone();
        root.step_with_input_async("charge", &customer, move |step| {
            effect(&case, format!("{customer} {}", step.key()));
            async move {
                if works {
                    Ok(customer)
                } else {
                    fail("timed out")
                }
            }
        })
    };
    let first = attempt() == 0;
    // Both take their place before either runs; the first fails.
    let (one, two) = tokio::join!(charge(1, false), charge(2, true));
    if first {
        assert!(one.is_err() && two.is_ok());
        charge(3, true).await?;
        charge(1, true).await?;
        return fail("after the steps");
    }
    Ok(format!("{} {}", one?, two?))
}

/// A failed step called again after others keeps its key, and no other step
/// gets it: the outside system may already have seen it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_step_never_lends_its_key() {
    let app = memory_app("steps-lend").await;
    let case = unique("lend");
    let params = FailuresBesideOthersParams { case: case.clone() };
    let handle = app
        .submit_call(&FailuresBesideOthersTask::new(), params)
        .await
        .unwrap();
    let id = handle.invocation_id().clone();
    assert_eq!(run(app, &id).await.unwrap(), "\"1 2\"");
    let expected = [(1, 1), (2, 2), (3, 3), (1, 1)]
        .map(|(customer, place)| format!("{customer} {id}:step:{place}"));
    assert_eq!(effects(&case), expected);
}

/// Places follow the order of the calls, not the order of the polls.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_steps_take_places_in_call_order() {
    let app = memory_app("steps-join").await;
    let params = ConcurrentParams {
        case: unique("join"),
    };
    let handle = app
        .submit_call(&ConcurrentTask::new(), params)
        .await
        .unwrap();
    let id = handle.invocation_id().clone();
    let result = run(app, &id).await.unwrap();
    let keys: Vec<String> = serde_json::from_str(&result).unwrap();
    assert_eq!(keys, [1, 2, 3].map(|place| format!("{id}:step:{place}")));
}

/// `change` picks what the second attempt does differently.
#[rustvello::workflow(max_retries = 3)]
fn changed_code(case: String, change: String) -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    effect(&case, "body");
    let second = attempt() > 0;
    let amount = if second && change == "input" { 20 } else { 10 };
    let name = if second && change == "name" {
        "refund"
    } else {
        "charge"
    };
    let paid: u32 = root.step_with_input(name, &amount, |_| {
        effect(&case, name);
        Ok(amount)
    })?;
    if !second {
        return fail("after the step");
    }
    Ok(paid.to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn changed_steps_fail_the_workflow_without_a_retry() {
    for (change, asked) in [
        ("name", "step \"refund\""),
        ("input", "step \"charge\" with other arguments"),
    ] {
        let app = memory_app("steps-changed").await;
        let case = unique(change);
        let params = ChangedCodeParams {
            case: case.clone(),
            change: change.into(),
        };
        let handle = app
            .submit_call(&ChangedCodeTask::new(), params)
            .await
            .unwrap();
        let id = handle.invocation_id().clone();
        let error = run(app, &id).await.unwrap_err();
        assert_eq!(error.error_type, "WorkflowStepMismatch");
        let expected = format!("saved step \"charge\", now asked for {asked}");
        assert!(error.message.ends_with(&expected), "{}", error.message);
        // Two bodies out of four allowed attempts, one effect.
        assert_eq!(effects(&case), ["body", "charge", "body"]);
    }
}

#[rustvello::workflow]
fn nested(case: String) -> RustvelloResult<Vec<String>> {
    let root = WorkflowRoot::current()?;
    let errors: Vec<String> = root.step("outer", |_| {
        effect(&case, "outer");
        let inner: RustvelloResult<u32> = root.step("inner", |_| Ok(1));
        let uuid = WorkflowRoot::current()?.uuid();
        Ok(vec![
            inner.unwrap_err().to_string(),
            uuid.unwrap_err().to_string(),
        ])
    })?;
    root.uuid_works_after()?;
    Ok(errors)
}

trait AfterStep {
    fn uuid_works_after(&self) -> RustvelloResult<()>;
}
impl AfterStep for WorkflowRoot {
    fn uuid_works_after(&self) -> RustvelloResult<()> {
        WorkflowRoot::current()?.uuid().map(drop)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_step_cannot_use_the_root() {
    let app = memory_app("steps-nested").await;
    let params = NestedParams {
        case: unique("nested"),
    };
    let handle = app.submit_call(&NestedTask::new(), params).await.unwrap();
    let id = handle.invocation_id().clone();
    let errors: Vec<String> = serde_json::from_str(&run(app, &id).await.unwrap()).unwrap();
    assert_eq!(errors.len(), 2);
    for error in errors {
        assert!(error.contains("inside step \"outer\""), "{error}");
    }
}

/// An attempt that was replaced while its step ran cannot save the result.
async fn replaced_attempt_cannot_save(app: &RustvelloApp) {
    let state = app.state_backend();
    let id = InvocationId::new();
    let trace = TraceContextCarrier::default();
    let root_of = async || {
        let identity = begin_execution(state.as_ref(), &id, 0, &trace)
            .await
            .unwrap();
        let task_id = TaskId::new("tests", "workflow");
        let context = InvocationContext {
            invocation_id: id.clone(),
            task_id: task_id.clone(),
            workflow: Some(WorkflowIdentity::root(id.clone(), task_id)),
            is_workflow_defining: true,
            state_backend: Some(app.state_backend()),
            payloads: None,
            parent_invocation_id: None,
            num_retries: 0,
            trace_context: identity.execution_trace_context,
            steps: Default::default(),
        };
        INVOCATION_CTX
            .scope(context, async { WorkflowRoot::current().unwrap() })
            .await
    };
    let old = root_of().await;
    let mut new = None;
    let late: RustvelloResult<String> = old
        .step_async("charge", |_| async {
            new = Some(root_of().await);
            Ok("old".into())
        })
        .await;
    assert!(matches!(
        late,
        Err(RustvelloError::WorkflowAttemptReplaced { .. })
    ));
    // Its next step stops before the effect.
    let next: RustvelloResult<String> = old
        .step_async("charge", |_| async {
            panic!("a replaced attempt ran a step")
        })
        .await;
    assert!(matches!(
        next,
        Err(RustvelloError::WorkflowAttemptReplaced { .. })
    ));
    let result: String = new
        .unwrap()
        .step_async("charge", |_| async { Ok("new".into()) })
        .await
        .unwrap();
    assert_eq!(result, "new");
}

#[tokio::test]
async fn memory_replaced_attempt_cannot_save() {
    replaced_attempt_cannot_save(&memory_app("steps-replaced").await).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_replaced_attempt_cannot_save() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("steps.db");
    let builder = Rustvello::builder().app_id("steps");
    let app = builder
        .sqlite(path.to_str().unwrap(), "steps")
        .build()
        .await
        .unwrap();
    replaced_attempt_cannot_save(&app).await;
}

#[cfg(feature = "celler")]
#[tokio::test]
async fn celler_replaced_attempt_cannot_save() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("steps.celler");
    let builder = Rustvello::builder().app_id("steps");
    let app = builder
        .celler(folder.to_str().unwrap(), "steps")
        .build()
        .await
        .unwrap();
    replaced_attempt_cannot_save(&app).await;
}

/// A MongoDB app on the replica set of `make test-fault-mongo`.
#[cfg(feature = "mongodb")]
fn mongodb_builder(name: &str) -> rustvello::builder::RustvelloBuilder {
    let uri = std::env::var("RUSTVELLO_MONGODB_URI").expect("RUSTVELLO_MONGODB_URI");
    let app_id = format!("{name}{}", std::process::id());
    Rustvello::builder()
        .app_id(app_id.clone())
        .auto_discover_tasks()
        .mongodb(&uri, "rvtest", &app_id)
}

/// Fails if a save does not look at the attempt. A save at the same moment as a
/// new attempt is in the races of `rustvello-mongo/src/acceptance.rs`.
#[cfg(feature = "mongodb")]
#[tokio::test]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set)"]
async fn mongodb_replaced_attempt_cannot_save() {
    let app = mongodb_builder("steps").build().await.unwrap();
    app.require_crash_consistent_publication().unwrap();
    replaced_attempt_cannot_save(&app).await;
}

/// With its queue in RabbitMQ a replica set does without the publication.
/// Fails if such an app is refused, or if a change still writes its queue entry
/// to MongoDB, where no worker looks.
#[cfg(all(feature = "mongodb", feature = "rabbitmq"))]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs RUSTVELLO_MONGODB_URI (disposable replica set) and RUSTVELLO_RABBITMQ_URI"]
async fn mongodb_with_rabbitmq_retries_and_keeps_its_steps() {
    let rabbitmq = std::env::var("RUSTVELLO_RABBITMQ_URI").expect("RUSTVELLO_RABBITMQ_URI");
    let app = mongodb_builder("rabbit")
        .rabbitmq(&rabbitmq, &unique("rabbit"))
        .build()
        .await
        .unwrap();
    assert!(app.require_crash_consistent_publication().is_err());
    let case = unique("rabbit");
    let params = ChargeThenFailParams { case: case.clone() };
    let handle = app
        .submit_call(&ChargeThenFailTask::new(), params)
        .await
        .unwrap();
    let id = handle.invocation_id().clone();
    let state = app.state_backend();
    let runner = app.into_runner().with_num_workers(1);
    // RabbitMQ may need a moment before it hands out what it confirmed.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let result = loop {
        while runner.run_one().await.unwrap() {}
        if let Some(result) = state.get_result(&id).await.unwrap() {
            break result;
        }
        assert!(std::time::Instant::now() < deadline, "not finished");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    assert_eq!(result.as_inline(), Some("\"paid in attempt 0, receipt 0\""));
    assert_eq!(effects(&case), [format!("{id}:step:1"), "receipt".into()]);
}

#[rustvello::task]
fn ship(order: String) -> String {
    effect(&order, "shipped");
    format!("parcel for {order}")
}

#[rustvello::workflow(max_retries = 1)]
async fn ships(order: String) -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let app = APP.get().expect("app");
    let params = ShipParams {
        order: order.clone(),
    };
    let child = app
        .submit_step(&root, "ship", &ShipTask::new(), params)
        .await?;
    effect(&order, child.invocation_id().to_string());
    if attempt() == 0 {
        return fail("after the submit");
    }
    Ok(child.invocation_id().to_string())
}

/// The memory backend has no atomic publication; SQLite runs the same path in
/// the kill tests.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_step_returns_the_same_child() {
    let app = Arc::new(memory_app("steps-child").await);
    let order = unique("order");
    let params = ShipsParams {
        order: order.clone(),
    };
    let handle = app.submit_call(&ShipsTask::new(), params).await.unwrap();
    let id = handle.invocation_id().clone();
    assert!(APP.set(Arc::clone(&app)).is_ok());
    // The body submits through `app`, so the runner shares its backends.
    let runner = TaskRunner::new(
        app.config.app_id.clone(),
        app.config.clone(),
        app.broker(),
        app.orchestrator(),
        app.state_backend(),
        Arc::new(app.task_registry().clone()),
        None,
    );
    let child = drain(runner, app.state_backend(), &id).await.unwrap();
    let child = child.replace('"', "");
    let mut done = effects(&order);
    done.sort();
    let mut expected = vec![child.clone(), child, "shipped".to_owned()];
    expected.sort();
    assert_eq!(done, expected);
}

#[rustvello::workflow(max_retries = 1)]
fn large(case: String) -> RustvelloResult<usize> {
    let rows: String = WorkflowRoot::current()?.step("load", |_| {
        effect(&case, "load");
        Ok("row\n".repeat(200_000))
    })?;
    if attempt() == 0 {
        return fail("after the load");
    }
    Ok(rows.len())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_result_goes_through_the_payload_store() {
    let app = memory_app("steps-large").await;
    let state = app.state_backend();
    let case = unique("large");
    let params = LargeParams { case: case.clone() };
    let handle = app.submit_call(&LargeTask::new(), params).await.unwrap();
    let id = handle.invocation_id().clone();
    assert_eq!(run(app, &id).await.unwrap(), "800000");
    assert_eq!(effects(&case), ["load"]);
    let stored = state.get_workflow_data(&id, "step:1").await.unwrap();
    assert!(stored.unwrap().is_stored());
}
