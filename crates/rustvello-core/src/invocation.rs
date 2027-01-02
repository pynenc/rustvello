//! Invocation types for tracking task execution.
//!
//! Three types form a unified invocation model:
//!
//! - [`InvocationHandle`] — distributed execution handle (status via backends)
//! - [`SyncInvocation`] — sync execution result (status in-memory)
//! - [`Invocation`] — unified enum combining both

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use serde::de::DeserializeOwned;

use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::status::InvocationStatus;

use crate::context::get_invocation_context;
use crate::error::{RustvelloError, RustvelloResult, TaskError};
use crate::orchestrator::InvocationControlBackend;
use crate::state_backend::StateBackend;
use crate::waiting::current_wait_handle;

/// The first pause of [`InvocationHandle::wait`] between two looks.
const FIRST_PAUSE: Duration = Duration::from_millis(50);

/// What a store had a run on when it said that the run is submitted:
/// [`InvocationHandle::saved_on`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SavedOn {
    /// On the disk of every place of the store: it outlives a power cut of all machines.
    Disk,
    /// The disk of at least one place was slow or away, and the run is in the memory of
    /// that machine. It outlives the end of every process of the store, but it may be
    /// lost when the machine loses its power before its disk has everything.
    Memory,
}

impl SavedOn {
    /// `"disk"` or `"memory"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disk => "disk",
            Self::Memory => "memory",
        }
    }
}

impl std::fmt::Display for SavedOn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A run that was submitted, without the types of its task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Submitted {
    pub invocation_id: InvocationId,
    /// See [`InvocationHandle::saved_on`].
    pub saved_on: Option<SavedOn>,
}

/// Handle to a submitted invocation with typed result access.
///
/// Mirrors pynenc's `BaseInvocation` hierarchy. Provides:
/// - Status checking (non-blocking)
/// - Typed result retrieval (blocking or polling)
/// - Access to the invocation identity
///
/// # Example
///
/// ```rust,no_run
/// use rustvello_core::invocation::InvocationHandle;
///
/// // After submitting a task:
/// // let handle: InvocationHandle<i32> = app.submit(&my_task, params).await?;
/// // let status = handle.status().await?;
/// // let result: i32 = handle.result().await?;
/// ```
pub struct InvocationHandle<R: DeserializeOwned = String> {
    invocation_id: InvocationId,
    source: Source,
    saved_on: Option<SavedOn>,
    _result_type: PhantomData<R>,
}

/// Where a handle finds the state of its run.
#[derive(Clone)]
enum Source {
    Stored(Stored),
    /// It ran in synchronous dev mode: the result as JSON, or the error.
    Finished(Arc<Result<String, TaskError>>),
}

#[derive(Clone)]
struct Stored {
    orchestrator: Arc<dyn InvocationControlBackend>,
    state_backend: Arc<dyn StateBackend>,
    payloads: Arc<crate::payload::PayloadManager>,
}

impl<R: DeserializeOwned> InvocationHandle<R> {
    /// Create a new handle from raw parts.
    pub fn new(
        invocation_id: InvocationId,
        orchestrator: Arc<dyn InvocationControlBackend>,
        state_backend: Arc<dyn StateBackend>,
        payloads: Arc<crate::payload::PayloadManager>,
    ) -> Self {
        Self {
            invocation_id,
            source: Source::Stored(Stored {
                orchestrator,
                state_backend,
                payloads,
            }),
            saved_on: None,
            _result_type: PhantomData,
        }
    }

    /// The handle that a submit returns: see [`Self::saved_on`].
    pub fn with_saved_on(self, saved_on: Option<SavedOn>) -> Self {
        Self { saved_on, ..self }
    }

    /// A handle to a run that has ended and that no backend knows, as in
    /// synchronous dev mode: its result as JSON, or its error.
    pub fn finished(invocation_id: InvocationId, outcome: Arc<Result<String, TaskError>>) -> Self {
        Self {
            invocation_id,
            source: Source::Finished(outcome),
            saved_on: None,
            _result_type: PhantomData,
        }
    }

    /// Get the invocation's unique identifier.
    pub fn invocation_id(&self) -> &InvocationId {
        &self.invocation_id
    }

    /// What the store had this run on when it answered the submit. Celler goes on while a disk
    /// is slow or away, and says [`SavedOn::Memory`] then.
    ///
    /// It does not change later on this handle: what is true now is in `rustvello
    /// celler status` and on the store page of the monitor. `None`: the backend does not
    /// tell, or this handle does not come from a submit, as that of a step of `then`.
    pub fn saved_on(&self) -> Option<SavedOn> {
        self.saved_on
    }

    /// Get the current status of this invocation. A step of `then` or
    /// `when_all` is `Pending` until the runs before it have ended.
    pub async fn status(&self) -> RustvelloResult<InvocationStatus> {
        let stored = match &self.source {
            Source::Stored(stored) => stored,
            Source::Finished(outcome) => {
                return Ok(match **outcome {
                    Ok(_) => InvocationStatus::Success,
                    Err(_) => InvocationStatus::Failed,
                })
            }
        };
        match stored
            .orchestrator
            .get_invocation_status(&self.invocation_id)
            .await
        {
            Ok(record) => Ok(record.status),
            Err(error) => {
                crate::join::status_before_start(&*stored.state_backend, &self.invocation_id, error)
                    .await
            }
        }
    }

    /// The same invocation with its result read as `T`.
    pub fn typed<T: DeserializeOwned>(self) -> InvocationHandle<T> {
        InvocationHandle {
            invocation_id: self.invocation_id,
            source: self.source,
            saved_on: self.saved_on,
            _result_type: PhantomData,
        }
    }

    /// Check if the invocation has finished (success or failure).
    pub async fn is_done(&self) -> RustvelloResult<bool> {
        Ok(self.status().await?.is_terminal())
    }

    /// Get the typed result of a completed invocation.
    ///
    /// Returns an error if the invocation is not yet complete or failed.
    pub async fn result(&self) -> RustvelloResult<R> {
        let parse = |raw: &str| {
            serde_json::from_str(raw).map_err(|e| RustvelloError::Serialization {
                message: e.to_string(),
            })
        };
        let stored = match &self.source {
            Source::Stored(stored) => stored,
            Source::Finished(outcome) => {
                return match &**outcome {
                    Ok(raw) => parse(raw),
                    Err(error) => Err(RustvelloError::runner_err(error.to_string())),
                }
            }
        };
        let status = self.status().await?;
        match status {
            InvocationStatus::Success => {
                let raw = stored
                    .state_backend
                    .get_result(&self.invocation_id)
                    .await?
                    .ok_or_else(|| RustvelloError::Internal {
                        message: format!(
                            "invocation {} has SUCCESS status but no stored result",
                            self.invocation_id
                        ),
                    })?;
                parse(&stored.payloads.open_shared(&raw).await?)
            }
            InvocationStatus::Failed => {
                let err = stored.state_backend.get_error(&self.invocation_id).await?;
                Err(RustvelloError::runner_err(err.map_or_else(
                    || "unknown error".to_string(),
                    |e| e.to_string(),
                )))
            }
            InvocationStatus::Cancelled => Err(RustvelloError::InvocationCancelled {
                invocation_id: self.invocation_id.clone(),
            }),
            other => Err(RustvelloError::Internal {
                message: format!(
                    "invocation {} is not finished (status: {})",
                    self.invocation_id, other
                ),
            }),
        }
    }

    /// Wait for the invocation to complete. A store that can say when it ended is
    /// asked at least each `poll_interval`; any other one more often at first, then at
    /// that interval.
    ///
    /// Returns the typed result once the invocation reaches a terminal state.
    ///
    /// Inside a task body the worker is told of the wait ([`crate::waiting`]), so
    /// that the invocation can run although the body keeps its slot. The wait ends
    /// with an error when the body's attempt is abandoned (timeout, cancellation).
    /// A body that waits for its own invocation gets an error at once.
    pub async fn wait(&self, poll_interval: Duration) -> RustvelloResult<R> {
        let waiter = get_invocation_context().map(|context| context.invocation_id);
        if waiter.as_ref() == Some(&self.invocation_id) {
            return Err(RustvelloError::runner_err(format!(
                "invocation {} waits for itself, which would never end",
                self.invocation_id
            )));
        }
        // Finished already: no slot is lent for it and nothing is recorded.
        if self.is_done().await? {
            return self.result().await;
        }
        let waits = current_wait_handle();
        let _guard = waits
            .as_ref()
            .map(|waits| waits.begin_wait([self.invocation_id.clone()]));
        if let (Some(waiter), Source::Stored(stored)) = (&waiter, &self.source) {
            stored
                .orchestrator
                .set_waiting_for(waiter, &self.invocation_id)
                .await?;
        }
        let mut pause = FIRST_PAUSE.min(poll_interval);
        loop {
            match &waits {
                Some(waits) => {
                    // Whichever comes first: the end of the run, or of the attempt.
                    tokio::select! {
                        () = waits.stopped() => {}
                        () = self.may_have_ended(pause) => {}
                    }
                    if waits.is_stopped() {
                        return Err(RustvelloError::runner_err(format!(
                            "stopped waiting for invocation {}: the attempt that waited was abandoned",
                            self.invocation_id
                        )));
                    }
                }
                None => self.may_have_ended(pause).await,
            }
            if self.is_done().await? {
                return self.result().await;
            }
            pause = pause.saturating_mul(2).min(poll_interval);
        }
    }

    /// Returns when the store says that the run may have ended, or after `at_most`.
    async fn may_have_ended(&self, at_most: Duration) {
        let begin = tokio::time::Instant::now();
        if let Source::Stored(stored) = &self.source {
            let ids = std::slice::from_ref(&self.invocation_id);
            if stored.orchestrator.wait_for_end(ids, at_most).await.is_ok() {
                return;
            }
        }
        tokio::time::sleep_until(begin + at_most).await;
    }

    /// Wait for the invocation to complete with a timeout.
    ///
    /// Returns `Err(Timeout)` if the invocation does not complete within the given duration.
    pub async fn wait_timeout(
        &self,
        timeout: Duration,
        poll_interval: Duration,
    ) -> RustvelloResult<R> {
        tokio::time::timeout(timeout, self.wait(poll_interval))
            .await
            .map_err(|_| {
                RustvelloError::runner_err(format!(
                    "timeout waiting for invocation {}",
                    self.invocation_id
                ))
            })?
    }

    /// Erase the result type, returning a handle that yields raw JSON strings.
    pub fn into_untyped(self) -> InvocationHandle<String> {
        self.typed()
    }
}

impl<R: DeserializeOwned> From<&InvocationHandle<R>> for InvocationId {
    fn from(handle: &InvocationHandle<R>) -> Self {
        handle.invocation_id.clone()
    }
}

impl<R: DeserializeOwned> From<&Invocation<R>> for InvocationId {
    fn from(invocation: &Invocation<R>) -> Self {
        invocation.invocation_id().clone()
    }
}

impl<R: DeserializeOwned> std::fmt::Debug for InvocationHandle<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InvocationHandle")
            .field("invocation_id", &self.invocation_id)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// SyncInvocation — mirrors pynenc's ConcurrentInvocation
// ---------------------------------------------------------------------------

/// Synchronous invocation result — created when `dev_mode_force_sync = true`.
///
/// Mirrors pynenc's `ConcurrentInvocation`. The task has already been executed
/// (with retries if configured); this wrapper provides the same interface as
/// [`InvocationHandle`] for unified API usage via [`Invocation`].
///
/// No backend interaction — status and result are held in memory.
pub struct SyncInvocation<R> {
    invocation_id: InvocationId,
    status: InvocationStatus,
    result: Result<R, RustvelloError>,
}

impl<R> SyncInvocation<R> {
    /// Create a successful sync invocation.
    pub fn success(invocation_id: InvocationId, result: R) -> Self {
        Self {
            invocation_id,
            status: InvocationStatus::Success,
            result: Ok(result),
        }
    }

    /// Create a failed sync invocation.
    pub fn failed(invocation_id: InvocationId, error: RustvelloError) -> Self {
        Self {
            invocation_id,
            status: InvocationStatus::Failed,
            result: Err(error),
        }
    }

    /// Get the invocation's unique identifier.
    pub fn invocation_id(&self) -> &InvocationId {
        &self.invocation_id
    }

    /// Get the status (always terminal for sync invocations).
    pub fn status(&self) -> InvocationStatus {
        self.status
    }

    /// Check if done (always true for sync invocations).
    pub fn is_done(&self) -> bool {
        true
    }
}

impl<R> std::fmt::Debug for SyncInvocation<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncInvocation")
            .field("invocation_id", &self.invocation_id)
            .field("status", &self.status)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Invocation<R> — unified enum for both execution paths
// ---------------------------------------------------------------------------

/// Unified invocation type — same API for sync and distributed execution.
///
/// Created by `app.call()`. The caller doesn't need to know whether the task
/// was executed synchronously or routed through the broker.
///
/// Matches pynenc's pattern where `Task._call()` returns either a
/// `ConcurrentInvocation` or `DistributedInvocation` through a common
/// `BaseInvocation` interface.
#[non_exhaustive]
pub enum Invocation<R: DeserializeOwned> {
    /// Sync execution (dev mode). Result is already computed.
    Sync(SyncInvocation<R>),
    /// Distributed execution. Result available after runner processes it.
    Distributed(InvocationHandle<R>),
}

impl<R: DeserializeOwned> Invocation<R> {
    /// Get the invocation's unique identifier.
    pub fn invocation_id(&self) -> &InvocationId {
        match self {
            Self::Sync(s) => s.invocation_id(),
            Self::Distributed(d) => d.invocation_id(),
        }
    }

    /// See [`InvocationHandle::saved_on`]. `None` for a run in synchronous dev mode.
    pub fn saved_on(&self) -> Option<SavedOn> {
        match self {
            Self::Sync(_) => None,
            Self::Distributed(d) => d.saved_on(),
        }
    }

    /// Get the current status of this invocation.
    pub async fn status(&self) -> RustvelloResult<InvocationStatus> {
        match self {
            Self::Sync(s) => Ok(s.status()),
            Self::Distributed(d) => d.status().await,
        }
    }

    /// Check if the invocation has finished (success or failure).
    pub async fn is_done(&self) -> RustvelloResult<bool> {
        match self {
            Self::Sync(s) => Ok(s.is_done()),
            Self::Distributed(d) => d.is_done().await,
        }
    }

    /// Get the typed result.
    ///
    /// For sync invocations, returns immediately.
    /// For distributed invocations, may fail if not yet complete.
    pub async fn result(self) -> RustvelloResult<R> {
        match self {
            Self::Sync(s) => s.result,
            Self::Distributed(d) => d.result().await,
        }
    }

    /// Wait for the invocation to complete, polling at the given interval.
    pub async fn wait(self, poll_interval: Duration) -> RustvelloResult<R> {
        match self {
            Self::Sync(s) => s.result,
            Self::Distributed(d) => d.wait(poll_interval).await,
        }
    }

    /// Wait with a timeout.
    pub async fn wait_timeout(
        self,
        timeout: Duration,
        poll_interval: Duration,
    ) -> RustvelloResult<R> {
        match self {
            Self::Sync(s) => s.result,
            Self::Distributed(d) => d.wait_timeout(timeout, poll_interval).await,
        }
    }

    /// Returns `true` if this is a sync invocation.
    pub fn is_sync(&self) -> bool {
        matches!(self, Self::Sync(_))
    }

    /// Returns `true` if this is a distributed invocation.
    pub fn is_distributed(&self) -> bool {
        matches!(self, Self::Distributed(_))
    }
}

impl<R: DeserializeOwned> std::fmt::Debug for Invocation<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sync(s) => f.debug_tuple("Invocation::Sync").field(s).finish(),
            Self::Distributed(d) => f.debug_tuple("Invocation::Distributed").field(d).finish(),
        }
    }
}
