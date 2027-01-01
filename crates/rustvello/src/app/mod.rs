mod delegation;
mod joins;
mod rate;
#[cfg(all(test, feature = "mem"))]
mod rate_tests;
mod submission;
mod test_mode;

pub use joins::{JoinStepSpec, Steps, WhenAll};
pub use test_mode::MockCalls;

use std::sync::Arc;

use rustvello_core::broker::Broker;
use rustvello_core::error::RustvelloResult;
use rustvello_core::observability::{CompositeEmitter, EventEmitter, EventLevel};
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::payload::PayloadManager;
use rustvello_core::state_backend::StateBackend;
use rustvello_core::task::{DynTask, ForeignTask, Task, TaskFn, TaskRegistry};
use rustvello_core::trigger::TriggerManager;
use rustvello_proto::config::{AppConfig, TaskConfig};
use rustvello_proto::identifiers::TaskId;

use crate::orchestration::Orchestrator;
use crate::task_catalog::TaskCatalog;
use crate::task_config::TaskConfigOverride;

// ---------------------------------------------------------------------------
// TaskEntry — compile-time task registration via inventory
// ---------------------------------------------------------------------------

/// An auto-discovered task entry submitted by `#[rustvello::task]`.
///
/// Collected at link-time by the `inventory` crate. The builder's
/// `auto_discover_tasks()` method iterates all submitted entries
/// and registers them with the application's task registry.
///
/// This is the Rust equivalent of pynenc's entry_points-based plugin
/// discovery — but resolved at compile time with zero runtime cost.
///
/// The entry stores a plain function pointer (`register_fn`) that
/// creates and registers the task. Function pointers are const-constructible,
/// so they can be placed in a static context by `inventory::submit!`.
pub struct TaskEntry {
    pub register_fn: fn(&mut TaskRegistry) -> RustvelloResult<()>,
}

inventory::collect!(TaskEntry);

/// The central Rustvello application.
///
/// Owns all subsystems (broker, orchestrator, state backend, task registry)
/// and coordinates task registration, invocation, and execution.
///
/// Mirrors pynenc's `Pynenc` class. A clone has the same stores, and settings and
/// tasks of its own.
#[derive(Clone)]
pub struct RustvelloApp {
    pub config: AppConfig,
    task_catalog: TaskCatalog,
    pub(crate) orchestrator: Orchestrator,
    test_mode: Arc<test_mode::TestMode>,
}

impl std::fmt::Debug for RustvelloApp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RustvelloApp")
            .field("config", &self.config)
            .field("tasks", &self.task_catalog.registry().task_ids().len())
            .finish_non_exhaustive()
    }
}

impl RustvelloApp {
    /// Create a new app with the given config and default in-memory backends.
    #[cfg(feature = "mem")]
    pub fn new(config: AppConfig) -> Self {
        let control = rustvello_mem::orchestrator::MemOrchestrator::new();
        let runs = rustvello_mem::state_backend::MemStateBackend::new();
        let broker: Arc<dyn Broker> =
            Arc::new(rustvello_mem::broker::MemBroker::beside(&control, &runs));
        let invocation_control: Arc<dyn InvocationControlBackend> = Arc::new(control);
        let state_backend: Arc<dyn StateBackend> = Arc::new(runs);
        let payloads = Arc::new(PayloadManager::new(
            Arc::new(rustvello_mem::payload_store::MemPayloadStore::new()),
            rustvello_proto::config::PayloadConfig::default(),
        ));
        let orchestrator = Orchestrator::new(
            invocation_control,
            state_backend,
            broker,
            payloads,
            None,
            config.auto_final_invocation_purge_hours,
        );
        Self {
            config,
            task_catalog: TaskCatalog::new(),
            orchestrator,
            test_mode: Arc::default(),
        }
    }

    /// Create a new app with custom backend implementations.
    pub fn with_backends(
        config: AppConfig,
        broker: Arc<dyn Broker>,
        invocation_control: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        payloads: Arc<PayloadManager>,
    ) -> Self {
        Self::with_backends_and_triggers(
            config,
            broker,
            invocation_control,
            state_backend,
            payloads,
            None,
        )
    }

    /// Create a new app with custom backend implementations including trigger manager.
    pub fn with_backends_and_triggers(
        config: AppConfig,
        broker: Arc<dyn Broker>,
        invocation_control: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        payloads: Arc<PayloadManager>,
        trigger_manager: Option<TriggerManager>,
    ) -> Self {
        let orchestrator = Orchestrator::new(
            invocation_control,
            state_backend,
            broker,
            payloads,
            trigger_manager,
            config.auto_final_invocation_purge_hours,
        );
        Self {
            config,
            task_catalog: TaskCatalog::new(),
            orchestrator,
            test_mode: Arc::default(),
        }
    }

    /// Register a task with this application.
    pub fn register_task(
        &mut self,
        task_id: TaskId,
        config: TaskConfig,
        func: TaskFn,
    ) -> RustvelloResult<()> {
        self.task_catalog.register_task(task_id, config, func)
    }

    /// Remove a registered task; returns whether it existed.
    pub fn unregister_task(&mut self, task_id: &TaskId) -> bool {
        self.task_catalog.registry_mut().unregister(task_id)
    }

    /// Register a task implemented by another language runtime.
    ///
    /// The task can be submitted by this app and routed through the shared
    /// backend, but it is intentionally not executable by this runner.
    pub fn register_foreign_task(
        &mut self,
        task_id: TaskId,
        config: TaskConfig,
    ) -> RustvelloResult<()> {
        self.task_catalog.register_foreign_task(task_id, config)
    }

    // -----------------------------------------------------------------------
    // Typed task API — registration & config resolution
    // -----------------------------------------------------------------------

    /// Register a typed task implementing the [`Task`] trait.
    ///
    /// Resolves the final `TaskConfig` by merging:
    /// 1. Macro defaults from `task.config()`
    /// 2. Global task defaults (TOML [task_defaults] or env `RUSTVELLO__TASK__KEY`)
    /// 3. Per-task overrides (TOML [tasks.<name>] or env `RUSTVELLO__TASK__<NAME>__KEY`)
    ///
    /// This is the preferred way to register tasks.
    pub fn register<T: Task>(&mut self, task: T) -> RustvelloResult<()> {
        self.task_catalog.register(task)
    }

    /// Register a typed task proxy implemented by another runtime.
    pub fn register_foreign<F: ForeignTask>(&mut self, task: F) -> RustvelloResult<()> {
        self.task_catalog.register_foreign(task)
    }

    /// Set per-task config overrides (called from builder or tests).
    pub fn set_task_config_overrides(
        &mut self,
        overrides: std::collections::HashMap<String, TaskConfigOverride>,
        defaults: TaskConfigOverride,
    ) {
        self.task_catalog.set_config_overrides(overrides, defaults);
    }

    /// Resolve the effective config for a task, applying overrides.
    pub fn resolve_task_config(&self, task_id: &TaskId, base: &TaskConfig) -> TaskConfig {
        self.task_catalog
            .resolve_config(&self.config, task_id, base)
    }

    /// Get a type-erased task from the registry by ID.
    pub fn get_task(&self, task_id: &TaskId) -> Option<Arc<dyn DynTask>> {
        self.task_catalog.get(task_id)
    }

    /// Read-only access to registered task definitions.
    pub fn task_registry(&self) -> &TaskRegistry {
        self.task_catalog.registry()
    }

    /// Mutable registry access for compile-time discovery and task modules.
    pub fn task_registry_mut(&mut self) -> &mut TaskRegistry {
        self.task_catalog.registry_mut()
    }

    // -----------------------------------------------------------------------
    // Backend accessors
    // -----------------------------------------------------------------------

    /// Get shared references to backends (for runner construction).
    pub fn broker(&self) -> Arc<dyn Broker> {
        self.orchestrator.broker()
    }

    pub fn orchestrator(&self) -> Arc<dyn InvocationControlBackend> {
        self.orchestrator.invocation_control()
    }

    pub fn state_backend(&self) -> Arc<dyn StateBackend> {
        self.orchestrator.state_backend()
    }

    /// The payload layer: where large arguments and results are stored.
    pub fn payloads(&self) -> &Arc<PayloadManager> {
        self.orchestrator.payloads()
    }

    /// Get a reference to the trigger manager (if configured).
    pub fn trigger_manager(&self) -> Option<&TriggerManager> {
        self.orchestrator.trigger_manager()
    }

    /// Set the trigger manager.
    pub fn set_trigger_manager(&mut self, manager: TriggerManager) {
        self.orchestrator.set_trigger_manager(manager);
    }

    /// Attach a context-bearing lifecycle event sink to submissions and runners.
    pub fn with_event_emitter(
        mut self,
        level: EventLevel,
        emitter: impl EventEmitter + 'static,
    ) -> Self {
        self.add_shared_event_emitter(level, Arc::new(emitter));
        self
    }

    /// Attach a shared lifecycle sink without consuming the application.
    pub fn add_shared_event_emitter(&mut self, level: EventLevel, emitter: Arc<dyn EventEmitter>) {
        let mut composite = CompositeEmitter::new();
        composite.add_shared_sink(
            EventLevel::DistributedTracing,
            self.orchestrator.event_emitter(),
        );
        composite.add_shared_sink(level, emitter);
        self.orchestrator.set_event_emitter(Arc::new(composite));
    }

    /// Purge all data from all backends (orchestrator, broker, state backend,
    /// payload store).
    ///
    /// Equivalent to pynenc's `Pynenc.purge()`.
    pub async fn purge(&self) -> RustvelloResult<()> {
        self.orchestrator.purge().await
    }

    /// Consume the app and return a `TaskRunner` ready to process invocations.
    pub fn into_runner(self) -> crate::runner::TaskRunner {
        let crate::orchestration::RunnerPorts {
            broker,
            payloads,
            invocation_control,
            state_backend,
            trigger_manager,
            event_emitter,
        } = self.orchestrator.into_runner_ports();
        crate::runner::TaskRunner::new_with_catalog(
            self.config.app_id.clone(),
            self.config,
            broker,
            invocation_control,
            state_backend,
            Arc::new(self.task_catalog),
            trigger_manager,
        )
        .with_shared_event_emitter(event_emitter)
        .with_payloads(payloads)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_core::error::RustvelloError;
    use rustvello_core::observability::{TaskLifecycleEvent, TaskLifecycleKind};
    use rustvello_proto::call::SerializedArguments;
    use rustvello_proto::identifiers::InvocationId;
    use rustvello_proto::invocation::TraceContextCarrier;
    use rustvello_proto::status::InvocationStatus;
    use std::sync::Mutex;

    #[derive(Clone, Default)]
    struct RecordingEmitter(Arc<Mutex<Vec<TaskLifecycleEvent>>>);

    impl EventEmitter for RecordingEmitter {
        fn on_task_lifecycle(&self, event: &TaskLifecycleEvent) {
            self.0.lock().unwrap().push(event.clone());
        }
    }

    fn make_app() -> RustvelloApp {
        let mut app = RustvelloApp::new(AppConfig::new("test-app"));
        app.register_task(
            TaskId::new("test", "double"),
            TaskConfig::default(),
            Arc::new(|args_json: String| {
                let args: std::collections::BTreeMap<String, String> =
                    serde_json::from_str(&args_json).map_err(|e| {
                        RustvelloError::Serialization {
                            message: e.to_string(),
                        }
                    })?;
                let x: i64 = args.get("x").and_then(|v| v.parse().ok()).unwrap_or(0);
                serde_json::to_string(&(x * 2)).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })
            }),
        )
        .unwrap();
        app
    }

    #[tokio::test]
    async fn test_submit_and_status() {
        let app = make_app();
        let mut args = SerializedArguments::new();
        args.insert("x", "21");

        let inv_id = app
            .submit(&TaskId::new("test", "double"), args)
            .await
            .unwrap();

        let status = app.get_status(&inv_id).await.unwrap();
        assert_eq!(status, InvocationStatus::Registered);
    }

    #[tokio::test]
    async fn submission_emits_context_after_successful_routing() {
        let recording = RecordingEmitter::default();
        let events = Arc::clone(&recording.0);
        let app = make_app().with_event_emitter(EventLevel::TaskLifecycle, recording);

        let invocation_id = app
            .submit(&TaskId::new("test", "double"), SerializedArguments::new())
            .await
            .unwrap();

        let events = events.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert!(matches!(events[0].kind, TaskLifecycleKind::Submitted));
        assert_eq!(events[0].context.invocation_id, invocation_id);
        assert_eq!(events[0].context.app_id.as_ref(), "test-app");
        assert_eq!(events[0].context.queue.as_ref(), "default");
        assert_eq!(events[0].context.attempt, 0);
    }

    #[tokio::test]
    async fn submission_persists_and_emits_explicit_w3c_context() {
        let recording = RecordingEmitter::default();
        let events = Arc::clone(&recording.0);
        let app = make_app().with_event_emitter(EventLevel::TaskLifecycle, recording);
        let trace_context = TraceContextCarrier {
            traceparent: Some(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_string(),
            ),
            tracestate: Some("example=test".to_string()),
        };

        let invocation_id = app
            .submit_with_trace_context(
                &TaskId::new("test", "double"),
                SerializedArguments::new(),
                Some(trace_context.clone()),
            )
            .await
            .unwrap();

        let stored = app
            .state_backend()
            .get_invocation(&invocation_id)
            .await
            .unwrap();
        assert_eq!(stored.trace_context, trace_context);
        assert_eq!(
            events.lock().unwrap()[0].context.trace_context,
            trace_context
        );
    }

    #[tokio::test]
    async fn child_submission_inherits_parent_w3c_context() {
        use rustvello_core::context::{InvocationContext, INVOCATION_CTX};

        let app = make_app();
        let trace_context = TraceContextCarrier {
            traceparent: Some(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_string(),
            ),
            tracestate: None,
        };
        let parent = InvocationContext {
            steps: Default::default(),
            invocation_id: InvocationId::new(),
            task_id: TaskId::new("test", "parent"),
            workflow: None,
            is_workflow_defining: false,
            state_backend: Some(app.state_backend()),
            payloads: Some(Arc::clone(app.payloads())),
            parent_invocation_id: None,
            num_retries: 0,
            trace_context: trace_context.clone(),
        };

        let invocation_id = INVOCATION_CTX
            .scope(parent, async {
                app.submit(&TaskId::new("test", "double"), SerializedArguments::new())
                    .await
            })
            .await
            .unwrap();

        assert_eq!(
            app.state_backend()
                .get_invocation(&invocation_id)
                .await
                .unwrap()
                .trace_context,
            trace_context
        );
    }

    #[tokio::test]
    async fn child_submission_prefers_active_w3c_context_over_persisted_parent() {
        use rustvello_core::context::{InvocationContext, INVOCATION_CTX};
        use rustvello_core::observability::extract_w3c_trace_context;

        let app = make_app();
        let persisted = TraceContextCarrier {
            traceparent: Some(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_string(),
            ),
            tracestate: None,
        };
        let active = TraceContextCarrier {
            traceparent: Some(
                "00-80e1afed08e019fc1110464cfa66635c-7a085853722dc6d2-01".to_string(),
            ),
            tracestate: Some("example=child".to_string()),
        };
        let parent = InvocationContext {
            steps: Default::default(),
            invocation_id: InvocationId::new(),
            task_id: TaskId::new("test", "parent"),
            workflow: None,
            is_workflow_defining: false,
            state_backend: Some(app.state_backend()),
            payloads: Some(Arc::clone(app.payloads())),
            parent_invocation_id: None,
            num_retries: 0,
            trace_context: persisted,
        };

        let invocation_id = INVOCATION_CTX
            .scope(parent, async {
                let _guard = extract_w3c_trace_context(&active).attach();
                app.submit(&TaskId::new("test", "double"), SerializedArguments::new())
                    .await
            })
            .await
            .unwrap();

        assert_eq!(
            app.state_backend()
                .get_invocation(&invocation_id)
                .await
                .unwrap()
                .trace_context,
            active
        );
    }

    #[tokio::test]
    async fn test_submit_unregistered_task() {
        let app = make_app();
        let args = SerializedArguments::new();

        let result = app.submit(&TaskId::new("nonexistent", "task"), args).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_submit_sync() {
        let app = make_app();
        let mut args = SerializedArguments::new();
        args.insert("x", "21");

        let result = app
            .submit_sync(&TaskId::new("test", "double"), args)
            .await
            .unwrap();
        assert_eq!(result, "42");
    }

    #[tokio::test]
    async fn test_submit_sync_unregistered() {
        let app = make_app();
        let args = SerializedArguments::new();
        let result = app.submit_sync(&TaskId::new("no", "such"), args).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_get_result() {
        let app = make_app();
        let mut args = SerializedArguments::new();
        args.insert("x", "21");

        let inv_id = app
            .submit(&TaskId::new("test", "double"), args)
            .await
            .unwrap();

        // Result not yet available (task not executed)
        let result = app.get_result(&inv_id).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn large_argument_and_result_go_through_the_payload_store() {
        use rustvello_proto::identifiers::RunnerId;

        let app = make_app();
        let large = format!("\"{}\"", "x".repeat(200 * 1024));
        let mut args = SerializedArguments::new();
        args.insert("x", large.clone());
        let inv_id = app
            .submit(&TaskId::new("test", "double"), args)
            .await
            .unwrap();

        let invocation = app.state_backend().get_invocation(&inv_id).await.unwrap();
        let call = app
            .state_backend()
            .get_call(&invocation.call_id)
            .await
            .unwrap();
        assert!(call.serialized_arguments.has_stored());
        let opened = app
            .payloads()
            .open_arguments(&call.serialized_arguments)
            .await
            .unwrap();
        assert_eq!(opened["x"], large);

        let runner = RunnerId::new();
        for status in [InvocationStatus::Pending, InvocationStatus::Running] {
            app.set_invocation_status(&inv_id, status, &runner)
                .await
                .unwrap();
        }
        app.set_invocation_result(&inv_id, &large, &runner)
            .await
            .unwrap();
        let stored = app.state_backend().get_result(&inv_id).await.unwrap();
        assert!(stored.is_some_and(|p| p.is_stored()));
        assert_eq!(app.get_result(&inv_id).await.unwrap(), Some(large));
    }

    #[tokio::test]
    async fn test_backend_accessors() {
        let app = make_app();
        // Just verify they return without panicking
        let _broker = app.broker();
        let _orch = app.orchestrator();
        let _sb = app.state_backend();
    }
}
