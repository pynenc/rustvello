//! Core traits and types for the Rustvello distributed task system.
//!
//! This crate defines the abstract interfaces that all backend implementations
//! must satisfy:
//! - [`Broker`] — message routing between producers and runners
//! - [`InvocationControlBackend`] — atomic invocation control-state persistence
//! - [`StateBackend`] — persistence of invocations and results
//! - [`Runner`] — task execution engine
//! - [`PayloadStore`] — storage for large values (arguments, results), used
//!   through [`payload::PayloadManager`]
//!
//! See `rustvello-mem` for in-memory implementations (testing),
//! `rustvello-sqlite` for SQLite (single-host production),
//! `rustvello-redis` for Redis, `rustvello-postgres` for PostgreSQL,
//! `rustvello-mongo` / `rustvello-mongo3` for MongoDB,
//! `rustvello-rabbitmq` for RabbitMQ, and `rustvello-celler` for the optional
//! store of our own.

pub mod broker;
pub mod call;
pub mod context;
pub mod error;
pub mod execution;
pub mod failpoints;
pub mod gauges;
pub mod guarantees;
pub mod history_note;
pub mod invocation;
pub mod join;
#[cfg(test)]
mod list_rule;
pub mod logging;
pub mod middleware;
pub mod observability;
pub mod orchestrator;
pub mod page;
pub mod payload;
pub mod prometheus;
pub mod publication;
pub mod purge;
pub mod queue_intent;
pub mod rate;
pub mod reconnectable;
pub mod runner;
pub mod serializer;
pub mod state_backend;
pub mod steps;
pub mod store_story;
pub mod suspension;
pub mod task;
pub mod trigger;
pub mod waiting;
pub mod workflow;

pub mod prelude {
    pub use crate::broker::Broker;
    pub use crate::call::Call;
    pub use crate::context::{
        current_attempt_signal, get_invocation_context, get_runner_context, AttemptSignal,
        InvocationContext, RunnerContext,
    };
    pub use crate::error::{Retry, RustvelloError, RustvelloResult};
    pub use crate::gauges::{measure_app_gauges, AppGauges, QueueGauges};
    pub use crate::invocation::{Invocation, InvocationHandle, SavedOn, SyncInvocation};
    pub use crate::observability::{
        capture_w3c_trace_context, extract_w3c_trace_context, is_valid_w3c_trace_context,
        AsyncExportConfig, AsyncExportStats, BoundedAsyncEmitter, CompositeEmitter, EventEmitter,
        EventLevel, LifecycleEvent, LifecycleExporter, NoopEmitter, RateLimitEvent, RateLimitKind,
        TaskAttemptContext, TaskLifecycleEvent, TaskLifecycleKind, TraceContextCarrier,
        WorkerLifecycleEvent, WorkerLifecycleKind, WorkerTelemetryContext, WorkflowLifecycleEvent,
        WorkflowLifecycleKind, WorkflowOutcome, LIFECYCLE_CONTEXT_VERSION,
    };
    pub use crate::orchestrator::{
        InvocationControlBackend, OrchestratorBlocking, OrchestratorConcurrency, OrchestratorQuery,
        OrchestratorRecovery, OrchestratorStatus, ParkedInvocation,
    };
    pub use crate::payload::{PayloadManager, PayloadStore};
    pub use crate::rate::{RateLimitPage, RateLimitQuery, RateLimitStore, RateLimitView};
    pub use crate::runner::Runner;
    pub use crate::serializer::{SerdeSerializer, Serializer};
    pub use crate::state_backend::{StateBackend, StateBackendJoin};
    pub use crate::steps::CurrentStep;
    pub use crate::task::{
        block_on_task_future, CrossLanguageSafe, DynTask, ForeignTask, ForeignTaskProxy, Task,
        TaskDefinition, TaskFuture, TaskModule, TaskRegistry,
    };
    pub use crate::trigger::{TriggerManager, TriggerStore};
    pub use crate::workflow::WorkflowRoot;
    pub use rustvello_proto::prelude::*;
}
