//! Integration tests for Phase 7: task auto-discovery, TaskModule, and builder integration.

use std::sync::Arc;

use rustvello::prelude::*;
use rustvello_core::error::RustvelloResult;
use rustvello_core::task::{TaskModule, TaskRegistry};

// ---------------------------------------------------------------------------
// Tasks registered via #[rustvello::task] — auto-submitted to inventory
// ---------------------------------------------------------------------------

#[rustvello::task]
fn disc_add(a: i32, b: i32) -> i32 {
    a + b
}

#[rustvello::task(module = "discovery")]
fn disc_greet(name: String) -> String {
    format!("Hi, {name}!")
}

#[rustvello::task]
fn disc_noop() -> String {
    "done".to_string()
}

// ---------------------------------------------------------------------------
// TaskModule implementation
// ---------------------------------------------------------------------------

struct MathModule;

impl TaskModule for MathModule {
    fn name(&self) -> &str {
        "math"
    }

    fn register(&self, registry: &mut TaskRegistry) -> RustvelloResult<()> {
        // Register the disc_add task (already defined above via macro)
        registry.register_typed(DiscAddTask::new())?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn auto_discover_finds_inventory_tasks() {
    // Build with auto_discover_tasks — should find all #[rustvello::task] in this binary
    let app = Rustvello::builder()
        .app_id("discover-test")
        .auto_discover_tasks()
        .build()
        .await
        .unwrap();

    // The tasks defined in THIS file should be discovered
    let tid_add = TaskId::in_module(module_path!(), "disc_add");
    let tid_greet = TaskId::new("discovery", "disc_greet");
    let tid_noop = TaskId::in_module(module_path!(), "disc_noop");
    // A task in a module of the crate has a name that can be written and read again.
    assert_eq!(tid_add.to_string(), "rust::stores.discovery_tests.disc_add");
    assert_eq!(tid_add.to_string().parse(), Ok(tid_add.clone()));

    assert!(
        app.get_task(&tid_add).is_some(),
        "disc_add should be auto-discovered"
    );
    assert!(
        app.get_task(&tid_greet).is_some(),
        "disc_greet should be auto-discovered"
    );
    assert!(
        app.get_task(&tid_noop).is_some(),
        "disc_noop should be auto-discovered"
    );
}

#[tokio::test]
async fn auto_discover_tasks_are_executable() {
    let app = Rustvello::builder()
        .app_id("exec-test")
        .auto_discover_tasks()
        .build()
        .await
        .unwrap();

    let tid = TaskId::in_module(module_path!(), "disc_add");
    let task = app.get_task(&tid).expect("disc_add should exist");

    // Execute via DynTask interface with serialized arguments
    use rustvello_proto::call::SerializedArguments;
    let mut args = std::collections::BTreeMap::new();
    args.insert("a".to_string(), "3".to_string());
    args.insert("b".to_string(), "7".to_string());
    let serialized = SerializedArguments::from_inline(args);

    let result = task.execute(&serialized).unwrap();
    assert_eq!(result, "10");
}

#[tokio::test]
async fn auto_discover_noop_task_executable() {
    let app = Rustvello::builder()
        .app_id("noop-test")
        .auto_discover_tasks()
        .build()
        .await
        .unwrap();

    let tid = TaskId::in_module(module_path!(), "disc_noop");
    let task = app.get_task(&tid).expect("disc_noop should exist");

    use rustvello_proto::call::SerializedArguments;
    let mut args = std::collections::BTreeMap::new();
    args.insert("__args__".to_string(), "null".to_string());
    let serialized = SerializedArguments::from_inline(args);
    let result = task.execute(&serialized).unwrap();
    assert_eq!(result, "\"done\"");
}

#[tokio::test]
async fn builder_without_auto_discover_has_no_tasks() {
    let app = Rustvello::builder()
        .app_id("no-discover-test")
        .build()
        .await
        .unwrap();

    // Without auto_discover_tasks(), no tasks should be registered
    let tid = TaskId::in_module(module_path!(), "disc_add");
    assert!(app.get_task(&tid).is_none());
}

#[test]
fn task_module_registration() {
    let mut registry = TaskRegistry::new();
    let module = MathModule;

    assert_eq!(module.name(), "math");
    module.register(&mut registry).unwrap();

    let tid = TaskId::in_module(module_path!(), "disc_add");
    assert!(registry.get_dyn(&tid).is_some());
}

#[tokio::test]
async fn builder_with_task_module() {
    let app = Rustvello::builder()
        .app_id("module-test")
        .task_module(Box::new(MathModule))
        .build()
        .await
        .unwrap();

    let tid = TaskId::in_module(module_path!(), "disc_add");
    assert!(
        app.get_task(&tid).is_some(),
        "Task from MathModule should be registered"
    );
}

/// A worker takes only from the queues that its app was configured with, and runs the
/// tasks that its app knows.
#[tokio::test]
async fn into_runner_hands_over_the_config_and_the_tasks() {
    let app = Rustvello::builder()
        .app_id("runner-test")
        .auto_discover_tasks()
        .build()
        .await
        .unwrap();
    let mut config = app.config.clone();
    config.runner_queues = vec!["elsewhere".to_owned()];
    let mut elsewhere = RustvelloApp::with_backends(
        config,
        app.broker(),
        app.orchestrator(),
        app.state_backend(),
        Arc::clone(app.payloads()),
    );
    elsewhere.register(DiscNoopTask::new()).unwrap();
    let run = app.submit_call(&DiscNoopTask::new(), ()).await.unwrap();

    assert!(!elsewhere.into_runner().run_one().await.unwrap());
    assert_eq!(run.status().await.unwrap(), InvocationStatus::Registered);
    assert!(app.into_runner().run_one().await.unwrap());
    assert_eq!(run.result().await.unwrap(), "done");
}
