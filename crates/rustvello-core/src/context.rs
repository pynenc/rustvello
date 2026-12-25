//! Execution context for tasks running inside a rustvello runner.
//!
//! Provides `tokio::task_local!` context so that a running task can discover
//! its own invocation identity, workflow membership, and the runner that
//! is executing it.  This mirrors pynenc's `context.py` module.
//!
//! # Usage
//!
//! The [`TaskRunner`] sets both contexts before executing a task:
//!
//! ```rust,ignore
//! use rustvello_core::context::*;
//!
//! INVOCATION_CTX.scope(inv_ctx, RUNNER_CTX.scope(run_ctx, async {
//!     // inside here, get_invocation_context() returns Some(...)
//!     let ctx = get_invocation_context().unwrap();
//! })).await;
//! ```
//!
//! When a task calls `app.call()` inside its body, the app layer reads
//! the current `InvocationContext` to determine parent/workflow inheritance.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use rustvello_proto::identifiers::{ExecutorKind, InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{TraceContextCarrier, WorkflowIdentity};
use serde::{Deserialize, Serialize};

use crate::state_backend::StateBackend;
use crate::waiting::WaitHandle;

/// Get a numeric thread identifier. Uses `ThreadId`'s debug representation
/// since `as_u64()` is nightly-only (`thread_id_value` feature).
/// If the `Debug` format changes in future Rust releases, falls back to 0.
fn current_thread_id() -> u64 {
    let id = std::thread::current().id();
    let debug = format!("{id:?}");
    // ThreadId debug format is "ThreadId(N)" — extract N.
    // This has been stable since Rust 1.0 and is unlikely to change,
    // but we fall back to 0 if parsing fails.
    debug
        .trim_start_matches("ThreadId(")
        .trim_end_matches(')')
        .parse()
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// InvocationContext — set per-invocation by the runner
// ---------------------------------------------------------------------------

/// Context for the currently executing invocation.
///
/// Stored in a `tokio::task_local!` variable so any code running inside the
/// task's future can retrieve it without passing references through the
/// call stack.
#[derive(Clone)]
pub struct InvocationContext {
    /// The invocation being executed.
    pub invocation_id: InvocationId,
    /// The task that is being executed.
    pub task_id: TaskId,
    /// The workflow this invocation belongs to, if any.
    pub workflow: Option<WorkflowIdentity>,
    /// Whether this invocation defines the workflow identity.
    pub is_workflow_defining: bool,
    /// Persistence used by root-scoped deterministic workflow operations.
    pub state_backend: Option<Arc<dyn StateBackend>>,
    /// Opens stored payloads (retry carry, workflow values). `None` only
    /// outside a runner (tests); inline values need no manager.
    pub payloads: Option<Arc<crate::payload::PayloadManager>>,
    /// The parent invocation that spawned this one (None for top-level).
    pub parent_invocation_id: Option<InvocationId>,
    /// The current retry attempt number (0 for first attempt).
    pub num_retries: u32,
    /// Persisted execution span identity inherited by child submissions.
    pub trace_context: TraceContextCarrier,
    /// Counts the saved steps this attempt asked for. Every copy of the
    /// context shares it; a new attempt starts from `Default`.
    pub steps: crate::steps::StepCounter,
}

impl InvocationContext {
    /// The value the previous attempt handed over with
    /// [`Retry::carry`](crate::error::Retry::carry), or `None` when no
    /// `Retry` set one. Read from the state backend, so it survives a crash
    /// of the worker; a synchronous task can read it with
    /// `tokio::runtime::Handle::current().block_on(ctx.retry_carry())`.
    pub async fn retry_carry(&self) -> crate::error::RustvelloResult<Option<serde_json::Value>> {
        let Some(state_backend) = &self.state_backend else {
            return Ok(None);
        };
        let carry = crate::state_backend::StateBackendCore::get_retry_carry(
            state_backend.as_ref(),
            &self.invocation_id,
        )
        .await?;
        let Some(carry) = carry else {
            return Ok(None);
        };
        let text = crate::payload::open_with(self.payloads.as_deref(), &carry).await?;
        serde_json::from_str(&text).map(Some).map_err(|error| {
            crate::error::RustvelloError::Serialization {
                message: format!("stored retry carry is not JSON: {error}"),
            }
        })
    }
}

impl std::fmt::Debug for InvocationContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InvocationContext")
            .field("invocation_id", &self.invocation_id)
            .field("task_id", &self.task_id)
            .field("workflow", &self.workflow)
            .field("is_workflow_defining", &self.is_workflow_defining)
            .field("parent_invocation_id", &self.parent_invocation_id)
            .field("num_retries", &self.num_retries)
            .field("trace_context", &self.trace_context)
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// RunnerContext — set per-runner by the runner's main loop
// ---------------------------------------------------------------------------

/// Context identifying the runner that is executing the current task.
///
/// Mirrors pynenc's `RunnerContext` with hierarchical parent chain,
/// process/host metadata, and JSON serialization for monitoring.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunnerContext {
    /// The runner's unique identifier.
    pub runner_id: RunnerId,
    /// The class/type name of the runner (e.g. "PersistentTokioRunner", "ExternalRunner").
    ///
    /// Set at runner creation time so monitoring and recovery can distinguish
    /// runner types without introspecting the `app_id`.
    pub runner_cls: Arc<str>,
    /// Runtime language this runner executes.
    pub runner_language: TaskLanguage,
    /// Local executor family used by this runner or worker.
    #[serde(default)]
    pub executor_kind: ExecutorKind,
    /// The application identifier (shared via `Arc` to avoid per-invocation clones).
    #[serde(
        serialize_with = "serialize_arc_str",
        deserialize_with = "deserialize_arc_str"
    )]
    pub app_id: Arc<str>,
    /// Process ID of the runner.
    pub pid: u32,
    /// Hostname where the runner is executing.
    pub hostname: String,
    /// Thread ID (or tokio task ID) of the current execution.
    pub thread_id: u64,
    /// Optional parent context (for hierarchical runner relationships).
    pub parent_ctx: Option<Box<RunnerContext>>,
}

fn serialize_arc_str<S: serde::Serializer>(v: &Arc<str>, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(v)
}

fn deserialize_arc_str<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Arc<str>, D::Error> {
    let s = String::deserialize(d)?;
    Ok(Arc::from(s.as_str()))
}

impl RunnerContext {
    /// Create a new `RunnerContext` capturing current process/host metadata.
    pub fn new(runner_id: RunnerId, app_id: Arc<str>, runner_cls: impl Into<Arc<str>>) -> Self {
        Self::new_with_language(runner_id, app_id, runner_cls, TaskLanguage::Rust)
    }

    /// Create a new `RunnerContext` with an explicit runtime language.
    pub fn new_with_language(
        runner_id: RunnerId,
        app_id: Arc<str>,
        runner_cls: impl Into<Arc<str>>,
        runner_language: TaskLanguage,
    ) -> Self {
        let executor_kind = match runner_language {
            TaskLanguage::Rust => ExecutorKind::Tokio,
            TaskLanguage::Python => ExecutorKind::Python,
        };
        Self::new_with_runtime(
            runner_id,
            app_id,
            runner_cls,
            runner_language,
            executor_kind,
        )
    }

    /// Create a runner context with explicit language and executor identity.
    pub fn new_with_runtime(
        runner_id: RunnerId,
        app_id: Arc<str>,
        runner_cls: impl Into<Arc<str>>,
        runner_language: TaskLanguage,
        executor_kind: ExecutorKind,
    ) -> Self {
        Self {
            runner_id,
            runner_cls: runner_cls.into(),
            runner_language,
            executor_kind,
            app_id,
            pid: std::process::id(),
            hostname: Self::get_hostname(),
            thread_id: current_thread_id(),
            parent_ctx: None,
        }
    }

    /// Create a child context with this context as the parent.
    ///
    /// The child inherits the parent's `runner_cls` — use this for worker tasks
    /// that run under the same runner type as the parent.
    pub fn new_child(&self, runner_id: RunnerId) -> Self {
        self.new_child_with_cls(runner_id, Arc::clone(&self.runner_cls))
    }

    /// Create a child context with an explicit worker class.
    pub fn new_child_with_cls(&self, runner_id: RunnerId, runner_cls: impl Into<Arc<str>>) -> Self {
        Self {
            runner_id,
            runner_cls: runner_cls.into(),
            runner_language: self.runner_language,
            executor_kind: self.executor_kind,
            app_id: Arc::clone(&self.app_id),
            pid: std::process::id(),
            hostname: self.hostname.clone(),
            thread_id: current_thread_id(),
            parent_ctx: Some(Box::new(self.clone())),
        }
    }

    /// Get the root runner_id by traversing up the parent chain.
    pub fn root_runner_id(&self) -> &RunnerId {
        match &self.parent_ctx {
            Some(parent) => parent.root_runner_id(),
            None => &self.runner_id,
        }
    }

    /// Create an external runner context (hostname-pid identity).
    ///
    /// Used when code runs outside any runner (scripts, CLI, tests).
    /// Matches pynenc's `ExternalRunner.get_default_external_runner_context()`.
    pub fn external() -> Self {
        let hostname = Self::get_hostname();
        let pid = std::process::id();
        let runner_id = RunnerId::from_string(format!("{hostname}-{pid}"));
        Self {
            runner_id,
            runner_cls: Arc::from("ExternalRunner"),
            runner_language: TaskLanguage::Rust,
            executor_kind: ExecutorKind::Tokio,
            app_id: Arc::from("external"),
            pid,
            hostname,
            thread_id: current_thread_id(),
            parent_ctx: None,
        }
    }

    pub(crate) fn get_hostname() -> String {
        hostname::get().map_or_else(
            |_| "unknown".to_string(),
            |h| h.to_string_lossy().into_owned(),
        )
    }
}

// ---------------------------------------------------------------------------
// task_local storage
// ---------------------------------------------------------------------------

tokio::task_local! {
    /// The invocation context for the currently running task.
    pub static INVOCATION_CTX: InvocationContext;
    /// The runner context for the current execution environment.
    pub static RUNNER_CTX: RunnerContext;
}

// ---------------------------------------------------------------------------
// Thread-local fallbacks for spawn_blocking / rayon
// ---------------------------------------------------------------------------

// `tokio::task_local!` does NOT cross `spawn_blocking` boundaries.
// To ensure child-task submissions from blocking tasks still capture the
// parent worker's runner identity, we mirror pynenc's `threading.local()`
// approach: a `std::thread_local!` that is set by each runner before
// entering `spawn_blocking` and is cleared afterwards.
std::thread_local! {
    static THREAD_RUNNER_CTX: std::cell::RefCell<Option<RunnerContext>> =
        const { std::cell::RefCell::new(None) };
    static THREAD_INVOCATION_CTX: std::cell::RefCell<Option<InvocationContext>> =
        const { std::cell::RefCell::new(None) };
}

/// Set the thread-local runner context (for use before `spawn_blocking`).
pub fn set_thread_runner_context(ctx: RunnerContext) {
    THREAD_RUNNER_CTX.with(|cell| {
        *cell.borrow_mut() = Some(ctx);
    });
}

/// Clear the thread-local runner context.
pub fn clear_thread_runner_context() {
    THREAD_RUNNER_CTX.with(|cell| {
        *cell.borrow_mut() = None;
    });
}

/// Set the thread-local invocation context (for use before `spawn_blocking`).
pub fn set_thread_invocation_context(ctx: InvocationContext) {
    THREAD_INVOCATION_CTX.with(|cell| {
        *cell.borrow_mut() = Some(ctx);
    });
}

/// Clear the thread-local invocation context.
pub fn clear_thread_invocation_context() {
    THREAD_INVOCATION_CTX.with(|cell| {
        *cell.borrow_mut() = None;
    });
}

/// Get the current invocation context, if running inside a task.
///
/// Resolution order:
/// 1. tokio `INVOCATION_CTX` task_local (async task execution path)
/// 2. `std::thread_local` fallback (spawn_blocking / rayon path)
///
/// Returns `None` when called outside a runner-managed task execution
/// (e.g. from a test or from top-level application code).
pub fn get_invocation_context() -> Option<InvocationContext> {
    // 1. Try tokio task-local
    if let Ok(ctx) = INVOCATION_CTX.try_with(Clone::clone) {
        return Some(ctx);
    }
    // 2. Try thread-local fallback (spawn_blocking / rayon)
    THREAD_INVOCATION_CTX.with(|cell| cell.borrow().clone())
}

/// Access the current invocation context by reference, avoiding a clone
/// when the tokio task-local is available.
///
/// Returns `None` when called outside a runner-managed task execution.
pub fn with_invocation_context<F, R>(f: F) -> Option<R>
where
    F: FnOnce(&InvocationContext) -> R,
{
    get_invocation_context().as_ref().map(f)
}

/// Get the current runner context, if set.
pub fn get_runner_context() -> Option<RunnerContext> {
    RUNNER_CTX.try_with(Clone::clone).ok()
}

/// Access the current runner context by reference, avoiding a clone.
pub fn with_runner_context<F, R>(f: F) -> Option<R>
where
    F: FnOnce(&RunnerContext) -> R,
{
    RUNNER_CTX.try_with(f).ok()
}

/// Get the runner ID for the current execution context.
///
/// Mirrors pynenc's `get_or_create_runner_context()` — **never returns None**.
///
/// Resolution order:
/// 1. tokio `RUNNER_CTX` task_local (set by runner during async task execution)
/// 2. `std::thread_local` fallback (set for `spawn_blocking` tasks)
/// 3. External runner identity: `"{hostname}-{pid}"` (matches pynenc's `ExternalRunner`)
pub fn get_or_create_runner_id() -> RunnerId {
    // 1. Try tokio task-local (async task execution path)
    if let Some(rid) = with_runner_context(|ctx| ctx.runner_id.clone()) {
        return rid;
    }

    // 2. Try thread-local fallback (spawn_blocking path)
    if let Some(rid) =
        THREAD_RUNNER_CTX.with(|cell| cell.borrow().as_ref().map(|ctx| ctx.runner_id.clone()))
    {
        return rid;
    }

    // 3. External runner identity (top-level submission from non-runner code)
    external_runner_id()
}

/// Get the full runner context for the current execution.
///
/// Same resolution as [`get_or_create_runner_id`] but returns the full context.
pub fn get_or_create_runner_context() -> RunnerContext {
    // 1. Try tokio task-local
    if let Ok(ctx) = RUNNER_CTX.try_with(Clone::clone) {
        return ctx;
    }

    // 2. Try thread-local fallback
    if let Some(ctx) = THREAD_RUNNER_CTX.with(|cell| cell.borrow().clone()) {
        return ctx;
    }

    // 3. External runner context
    RunnerContext::external()
}

/// Carry the caller's invocation and runner contexts into `future`.
///
/// Task-locals do not follow a future onto another thread or runtime, and the
/// thread-local fallback is only visible on the thread that set it. This
/// captures whichever context is current (task-local first, then thread-local)
/// and re-establishes it as task-locals around `future`, so the contexts
/// survive every `.await` wherever the future is polled.
pub fn scope_current_contexts<'a, T: 'a>(
    future: std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>> {
    let runner = RUNNER_CTX
        .try_with(Clone::clone)
        .ok()
        .or_else(|| THREAD_RUNNER_CTX.with(|cell| cell.borrow().clone()));
    let future = match runner {
        Some(runner) => Box::pin(RUNNER_CTX.scope(runner, future)),
        None => future,
    };
    match get_invocation_context() {
        Some(invocation) => Box::pin(INVOCATION_CTX.scope(invocation, future)),
        None => future,
    }
}

// ---------------------------------------------------------------------------
// AttemptSignal — the attempt reached its deadline, or the runner abandoned it
// ---------------------------------------------------------------------------

type AbandonHook = Box<dyn FnOnce() + Send>;

/// What the runner tells the body of one running attempt.
///
/// Two moments matter:
///
/// 1. **Timed out**: the attempt reached its execution deadline. The runner
///    raises [`AttemptSignal::time_out`]; executors turn it into an exception
///    inside the body (a `TaskTimeoutError` in a Python thread or worker
///    process, a cancelled Python coroutine). Rust bodies watch it with
///    [`AttemptSignal::is_past_deadline`] or [`AttemptSignal::deadline_reached`].
///    A body that stops and returns within the task's grace period keeps its
///    outcome.
/// 2. **Abandoned**: the grace period also ran out, or the invocation was
///    cancelled. The runner drops the attempt (native async Rust bodies are
///    aborted, worker processes killed) and discards its result. Code it
///    cannot preempt (a synchronous body on a blocking thread, a coroutine on
///    a foreign event loop) can poll [`AttemptSignal::is_abandoned`] or
///    register [`AttemptSignal::on_abandon`] to stop cooperatively.
///
/// The other way round, the body tells the runner through [`AttemptSignal::waits`]
/// which runs it waits for.
#[derive(Clone, Default)]
pub struct AttemptSignal(Arc<AttemptSignalInner>);

#[derive(Default)]
struct AttemptSignalInner {
    deadline: Option<Instant>,
    timed_out: AtomicBool,
    timeout_hooks: Mutex<Vec<AbandonHook>>,
    abandoned: AtomicBool,
    hooks: Mutex<Vec<AbandonHook>>,
    waits: WaitHandle,
}

/// Run `hook` once when `flag` is raised; at once if it already is.
fn register_hook(flag: &AtomicBool, hooks: &Mutex<Vec<AbandonHook>>, hook: AbandonHook) {
    let mut pending = hooks.lock().unwrap_or_else(PoisonError::into_inner);
    if flag.load(Ordering::Acquire) {
        drop(pending);
        hook();
    } else {
        pending.push(hook);
    }
}

/// Raise `flag` and run the hooks registered so far (each once).
fn raise_flag(flag: &AtomicBool, hooks: &Mutex<Vec<AbandonHook>>) {
    let pending = {
        let mut pending = hooks.lock().unwrap_or_else(PoisonError::into_inner);
        flag.store(true, Ordering::Release);
        std::mem::take(&mut *pending)
    };
    for hook in pending {
        hook();
    }
}

impl AttemptSignal {
    /// A signal without a deadline that has not been raised.
    pub fn new() -> Self {
        Self::default()
    }

    /// A signal for an attempt that must stop at `deadline` (`None`: no deadline).
    pub fn with_deadline(deadline: Option<Instant>) -> Self {
        Self(Arc::new(AttemptSignalInner {
            deadline,
            ..AttemptSignalInner::default()
        }))
    }

    /// The attempt's execution deadline, if the task has a `timeout`.
    pub fn deadline(&self) -> Option<Instant> {
        self.0.deadline
    }

    /// Whether the deadline has passed (cheap: for loops in blocking bodies).
    pub fn is_past_deadline(&self) -> bool {
        self.is_timed_out() || self.0.deadline.is_some_and(|at| Instant::now() >= at)
    }

    /// Complete when the deadline passes; never without a deadline.
    ///
    /// For async Rust bodies: `tokio::select!` on it to clean up and return
    /// within the grace period. Needs a Tokio runtime.
    pub async fn deadline_reached(&self) {
        match self.0.deadline {
            Some(at) => tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await,
            None => std::future::pending().await,
        }
    }

    /// Whether the runner has raised the timeout of this attempt.
    pub fn is_timed_out(&self) -> bool {
        self.0.timed_out.load(Ordering::Acquire)
    }

    /// Run `hook` once when the runner raises the timeout; at once if it already did.
    ///
    /// Hooks run on a blocking thread of the runner and must not block for
    /// long. The body may already have returned when a hook runs.
    pub fn on_timeout<F: FnOnce() + Send + 'static>(&self, hook: F) {
        register_hook(&self.0.timed_out, &self.0.timeout_hooks, Box::new(hook));
    }

    /// Mark the attempt timed out and run the timeout hooks (once).
    pub fn time_out(&self) {
        raise_flag(&self.0.timed_out, &self.0.timeout_hooks);
    }

    /// What the body waits for now; see [`crate::waiting`].
    pub fn waits(&self) -> &WaitHandle {
        &self.0.waits
    }

    /// Whether the runner has abandoned this attempt.
    pub fn is_abandoned(&self) -> bool {
        self.0.abandoned.load(Ordering::Acquire)
    }

    /// Run `hook` once when the attempt is abandoned; at once if it already was.
    ///
    /// Hooks run on the thread that raises the signal (a blocking thread in the
    /// runner), so they must not block for long.
    pub fn on_abandon<F: FnOnce() + Send + 'static>(&self, hook: F) {
        register_hook(&self.0.abandoned, &self.0.hooks, Box::new(hook));
    }

    /// Mark the attempt abandoned, stop its waits and run the registered hooks
    /// (once).
    pub fn abandon(&self) {
        self.0.waits.stop();
        raise_flag(&self.0.abandoned, &self.0.hooks);
    }
}

impl std::fmt::Debug for AttemptSignal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AttemptSignal")
            .field("deadline", &self.deadline())
            .field("timed_out", &self.is_timed_out())
            .field("abandoned", &self.is_abandoned())
            .finish_non_exhaustive()
    }
}

tokio::task_local! {
    /// The signal of the attempt being executed.
    pub static ATTEMPT_SIGNAL: AttemptSignal;
}

std::thread_local! {
    static THREAD_ATTEMPT_SIGNAL: std::cell::RefCell<Option<AttemptSignal>> =
        const { std::cell::RefCell::new(None) };
}

/// Set the thread-local attempt signal (for use in `spawn_blocking` / rayon).
pub fn set_thread_attempt_signal(signal: Option<AttemptSignal>) {
    THREAD_ATTEMPT_SIGNAL.with(|cell| {
        *cell.borrow_mut() = signal;
    });
}

/// Clear the thread-local attempt signal.
pub fn clear_thread_attempt_signal() {
    set_thread_attempt_signal(None);
}

/// The signal of the running attempt (deadline, timeout, abandon), if called inside one.
///
/// Resolution order matches [`get_invocation_context`]: the task-local first,
/// then the thread-local set for blocking and Rayon threads.
pub fn current_attempt_signal() -> Option<AttemptSignal> {
    if let Ok(signal) = ATTEMPT_SIGNAL.try_with(Clone::clone) {
        return Some(signal);
    }
    THREAD_ATTEMPT_SIGNAL.with(|cell| cell.borrow().clone())
}

/// Build a stable external runner ID: `"{hostname}-{pid}"`.
///
/// Matches pynenc's `ExternalRunner` which uses hostname-pid since external
/// processes are not managed by the framework.
fn external_runner_id() -> RunnerId {
    let hostname = RunnerContext::get_hostname();
    let pid = std::process::id();
    RunnerId::from_string(format!("{hostname}-{pid}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_invocation_ctx() -> InvocationContext {
        let inv_id = InvocationId::from_string("inv-1");
        let task_id = TaskId::new("mod", "my_task");
        InvocationContext {
            steps: Default::default(),
            invocation_id: inv_id.clone(),
            task_id: task_id.clone(),
            workflow: Some(WorkflowIdentity::root(inv_id, task_id)),
            is_workflow_defining: true,
            state_backend: None,
            payloads: None,
            parent_invocation_id: None,
            num_retries: 0,
            trace_context: Default::default(),
        }
    }

    fn sample_runner_ctx() -> RunnerContext {
        RunnerContext::new(
            RunnerId::from_string("runner-1"),
            Arc::from("test-app"),
            "TestRunner",
        )
    }

    #[tokio::test]
    async fn context_not_set_outside_scope() {
        assert!(get_invocation_context().is_none());
        assert!(get_runner_context().is_none());
    }

    #[tokio::test]
    async fn invocation_context_set_get() {
        let ctx = sample_invocation_ctx();
        INVOCATION_CTX
            .scope(ctx.clone(), async {
                let got = get_invocation_context().unwrap();
                assert_eq!(got.invocation_id, ctx.invocation_id);
                assert_eq!(got.task_id, ctx.task_id);
                assert!(got.parent_invocation_id.is_none());
            })
            .await;
    }

    #[tokio::test]
    async fn runner_context_set_get() {
        let ctx = sample_runner_ctx();
        RUNNER_CTX
            .scope(ctx, async {
                let got = get_runner_context().unwrap();
                assert_eq!(got.runner_id, RunnerId::from_string("runner-1"));
                assert_eq!(&*got.app_id, "test-app");
            })
            .await;
    }

    #[tokio::test]
    async fn nested_invocation_scopes() {
        let outer = sample_invocation_ctx();
        let inner = InvocationContext {
            steps: Default::default(),
            invocation_id: InvocationId::from_string("inv-inner"),
            task_id: TaskId::new("mod", "inner_task"),
            workflow: outer.workflow.clone(),
            is_workflow_defining: false,
            state_backend: outer.state_backend.clone(),
            payloads: None,
            parent_invocation_id: Some(outer.invocation_id.clone()),
            num_retries: 0,
            trace_context: Default::default(),
        };

        INVOCATION_CTX
            .scope(outer.clone(), async {
                // Outer context visible
                assert_eq!(
                    get_invocation_context().unwrap().invocation_id.as_str(),
                    "inv-1"
                );

                // Inner scope overrides
                INVOCATION_CTX
                    .scope(inner, async {
                        let ctx = get_invocation_context().unwrap();
                        assert_eq!(ctx.invocation_id.as_str(), "inv-inner");
                        assert_eq!(ctx.parent_invocation_id.as_ref().unwrap().as_str(), "inv-1");
                    })
                    .await;

                // Outer context restored
                assert_eq!(
                    get_invocation_context().unwrap().invocation_id.as_str(),
                    "inv-1"
                );
            })
            .await;
    }

    #[tokio::test]
    async fn both_contexts_together() {
        let inv_ctx = sample_invocation_ctx();
        let run_ctx = sample_runner_ctx();

        INVOCATION_CTX
            .scope(
                inv_ctx,
                RUNNER_CTX.scope(run_ctx, async {
                    assert!(get_invocation_context().is_some());
                    assert!(get_runner_context().is_some());
                }),
            )
            .await;

        // Outside both scopes
        assert!(get_invocation_context().is_none());
        assert!(get_runner_context().is_none());
    }

    #[test]
    fn attempt_signal_runs_hooks_once_including_late_ones() {
        use std::sync::atomic::AtomicUsize;

        let signal = AttemptSignal::new();
        let fired = Arc::new(AtomicUsize::new(0));
        let hook = |fired: &Arc<AtomicUsize>| {
            let fired = Arc::clone(fired);
            move || {
                fired.fetch_add(1, Ordering::SeqCst);
            }
        };
        signal.on_abandon(hook(&fired));
        assert!(!signal.is_abandoned());
        assert_eq!(fired.load(Ordering::SeqCst), 0);

        signal.clone().abandon();
        assert!(signal.is_abandoned());
        assert_eq!(fired.load(Ordering::SeqCst), 1);
        signal.abandon();
        assert_eq!(fired.load(Ordering::SeqCst), 1, "hooks run once");

        // Registered after the fact: runs immediately.
        signal.on_abandon(hook(&fired));
        assert_eq!(fired.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn attempt_signal_timeout_is_separate_from_abandon() {
        use std::sync::atomic::AtomicUsize;

        let signal = AttemptSignal::with_deadline(Some(Instant::now()));
        assert!(signal.is_past_deadline(), "a deadline of now has passed");
        assert!(!signal.is_timed_out());
        let fired = Arc::new(AtomicUsize::new(0));
        signal.on_timeout({
            let fired = Arc::clone(&fired);
            move || {
                fired.fetch_add(1, Ordering::SeqCst);
            }
        });
        signal.time_out();
        signal.time_out();
        assert_eq!(fired.load(Ordering::SeqCst), 1, "timeout hooks run once");
        assert!(signal.is_timed_out());
        assert!(
            !signal.is_abandoned(),
            "a timeout does not abandon the attempt"
        );

        let no_deadline = AttemptSignal::new();
        assert_eq!(no_deadline.deadline(), None);
        assert!(!no_deadline.is_past_deadline());
        let later =
            AttemptSignal::with_deadline(Some(Instant::now() + std::time::Duration::from_secs(60)));
        assert!(!later.is_past_deadline());
    }

    #[tokio::test]
    async fn deadline_reached_completes_at_the_deadline() {
        let at = Instant::now() + std::time::Duration::from_millis(30);
        let signal = AttemptSignal::with_deadline(Some(at));
        signal.deadline_reached().await;
        assert!(Instant::now() >= at);
        let none = AttemptSignal::new();
        let waited = tokio::time::timeout(
            std::time::Duration::from_millis(20),
            none.deadline_reached(),
        )
        .await;
        assert!(waited.is_err(), "no deadline: never completes");
    }

    #[tokio::test]
    async fn attempt_signal_resolves_task_local_then_thread_local() {
        assert!(current_attempt_signal().is_none());
        let signal = AttemptSignal::new();
        ATTEMPT_SIGNAL
            .scope(signal.clone(), async {
                current_attempt_signal().unwrap().abandon();
            })
            .await;
        assert!(signal.is_abandoned());

        let thread_signal = AttemptSignal::new();
        let seen = std::thread::spawn({
            let thread_signal = thread_signal.clone();
            move || {
                set_thread_attempt_signal(Some(thread_signal));
                let seen = current_attempt_signal().is_some();
                clear_thread_attempt_signal();
                seen && current_attempt_signal().is_none()
            }
        })
        .join()
        .unwrap();
        assert!(seen);
    }
}
