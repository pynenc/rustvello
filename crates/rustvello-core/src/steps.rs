//! Saved steps: named pieces of a workflow that run once.
//!
//! A step's result is stored next to the workflow's other values. When the
//! workflow body runs again (a retry, or a recovery after its worker died),
//! a saved step returns its stored result instead of running.
//!
//! - **Order.** Each step takes the next position of its attempt when it is
//!   called. The stored record at that position must carry the same name, kind
//!   and input; otherwise the code changed and the step fails with
//!   [`RustvelloError::WorkflowStepMismatch`].
//! - **Failure.** A step that is not saved frees its position for the same
//!   step only: same name and same input. A body that catches the error and
//!   calls the step again gets the same position, and so the same key; any
//!   other step gets a new one, because a key that may have reached the
//!   outside system must never be given to a different effect.
//! - **Ownership.** Every attempt stores its own identity before the body runs
//!   ([`crate::execution`]). A step is written only while that identity is
//!   still the stored one, so an attempt that was replaced cannot save.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::{ExecutionAttemptIdentity, TraceContextCarrier};
use rustvello_proto::payload::Payload;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{RustvelloError, RustvelloResult};
use crate::execution::IDENTITY_KEY;
use crate::workflow::{current_runtime_handle, WorkflowRoot};

/// Longest step name, in bytes.
pub const MAX_STEP_NAME: usize = 200;

/// The positions one workflow attempt has given to its steps. Shared by every
/// [`WorkflowRoot`] of the attempt, so a helper that resolves its own root
/// continues the count instead of starting again.
#[derive(Debug, Clone, Default)]
pub struct StepCounter(Arc<Mutex<Places>>);

#[derive(Debug, Default)]
struct Places {
    last: u64,
    /// Places of steps that ended without being saved.
    free: Vec<FreePlace>,
}

#[derive(Debug)]
struct FreePlace {
    position: u64,
    name: Arc<str>,
    input: Option<String>,
}

impl StepCounter {
    /// The place this same step had before, or the next new one.
    fn take(&self, name: &str, input: Option<&str>) -> u64 {
        let mut places = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let before = (0..places.free.len())
            .filter(|&i| {
                let place = &places.free[i];
                &*place.name == name && place.input.as_deref() == input
            })
            .min_by_key(|&i| places.free[i].position);
        if let Some(i) = before {
            return places.free.swap_remove(i).position;
        }
        places.last += 1;
        places.last
    }

    fn give_back(&self, place: FreePlace) {
        let mut places = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        places.free.push(place);
    }
}

/// The step whose function is running, as that function sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CurrentStep {
    name: Arc<str>,
    key: String,
}

impl CurrentStep {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The same text on every attempt of this step. Give it to the outside
    /// system as its idempotency key: a step killed after its effect and
    /// before its save runs again.
    pub fn key(&self) -> String {
        self.key.clone()
    }
}

tokio::task_local! {
    static CURRENT_STEP: CurrentStep;
}

/// Fail when called from inside a step: the step's function is skipped once its
/// result is saved, so anything it numbered would shift what follows.
pub(crate) fn require_outside_step() -> RustvelloResult<()> {
    CURRENT_STEP
        .try_with(|step| {
            Err(RustvelloError::WorkflowStepNested {
                step: step.name.to_string(),
            })
        })
        .unwrap_or(Ok(()))
}

/// The place of one step in its workflow, taken when the step is called.
/// Dropped before the step is saved, it is free for the same step again.
#[derive(Debug)]
pub struct StepSlot {
    name: Arc<str>,
    /// SHA-256 of the input, when the caller gave one.
    input: Option<String>,
    position: u64,
    counter: StepCounter,
    saved: bool,
}

impl Drop for StepSlot {
    fn drop(&mut self) {
        if !self.saved {
            self.counter.give_back(FreePlace {
                position: self.position,
                name: Arc::clone(&self.name),
                input: self.input.take(),
            });
        }
    }
}

impl StepSlot {
    fn storage_key(&self) -> String {
        format!("step:{}", self.position)
    }
}

/// What [`WorkflowRoot::begin_step`] found.
#[derive(Debug)]
pub enum StepStart {
    /// Finished before; its result as JSON.
    Saved(String),
    /// Not saved: run it, then give the result to [`WorkflowRoot::save_step`].
    Run(Box<PendingStep>),
}

/// A step that is running.
#[derive(Debug)]
pub struct PendingStep {
    slot: StepSlot,
    header: StepHeader,
    attempt: StoredAttempt,
    current: CurrentStep,
}

impl PendingStep {
    pub fn current(&self) -> &CurrentStep {
        &self.current
    }
}

/// The child task of a step, from [`WorkflowRoot::begin_child`].
#[derive(Debug, Clone)]
pub struct ChildStep {
    pub invocation_id: InvocationId,
    /// Trace context of the first submission; a repeated one must reuse it.
    pub trace_context: TraceContextCarrier,
    /// Whether an earlier attempt saved it, and so may have submitted it.
    pub saved: bool,
}

/// This attempt's identity exactly as stored: the condition of every save.
#[derive(Debug)]
struct StoredAttempt(Payload);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StepKind {
    Function,
    Task,
}

/// First line of a stored step. The result follows on the next line as it was
/// serialized, so a large one is neither parsed nor escaped again.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StepHeader {
    name: String,
    kind: StepKind,
    /// SHA-256 of the input, when the caller gave one to check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    invocation_id: Option<InvocationId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trace_context: Option<TraceContextCarrier>,
}

impl StepHeader {
    fn describe(&self) -> String {
        match self.kind {
            StepKind::Function => format!("step {:?}", self.name),
            StepKind::Task => format!("task step {:?}", self.name),
        }
    }

    fn encode(&self, result: &str) -> RustvelloResult<String> {
        let header = serde_json::to_string(self).map_err(serialization)?;
        Ok(format!("{header}\n{result}"))
    }

    fn decode(text: &str) -> RustvelloResult<(Self, &str)> {
        let (header, result) = text.split_once('\n').unwrap_or((text, ""));
        Ok((serde_json::from_str(header).map_err(serialization)?, result))
    }

    /// Whether `self`, asked for now, is the `saved` step of that position.
    fn check(&self, saved: &Self, slot: &StepSlot, workflow: &InvocationId) -> RustvelloResult<()> {
        let same_input = match (&self.input, &saved.input) {
            (Some(now), Some(before)) => now == before,
            _ => true,
        };
        let same_step = self.name == saved.name && self.kind == saved.kind;
        if same_step && same_input {
            return Ok(());
        }
        let mut asked = self.describe();
        if same_step {
            asked.push_str(match self.kind {
                StepKind::Function => " with other arguments",
                StepKind::Task => " with another task or other arguments",
            });
        }
        Err(RustvelloError::WorkflowStepMismatch {
            workflow_id: workflow.clone(),
            position: slot.position,
            saved: saved.describe(),
            asked,
        })
    }
}

fn serialization(error: serde_json::Error) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("workflow step: {error}"),
    }
}

fn hash(text: &str) -> String {
    hex(&Sha256::digest(text.as_bytes()))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// Named stop for the process-kill tests; nothing in normal builds.
async fn boundary(step: &str, point: &str) -> RustvelloResult<()> {
    if crate::failpoints::enabled() {
        crate::failpoints::boundary(&format!("step.{step}.{point}"), step).await?;
    }
    Ok(())
}

impl WorkflowRoot {
    /// Run `run` as the step `name` and save its result, or return the result
    /// an earlier attempt saved without running it. For synchronous workflow
    /// functions; use [`Self::step_async`] in an `async fn`.
    ///
    /// ```ignore
    /// let payment: String = root.step("charge", |step| charge(&order, step.key()))?;
    /// ```
    ///
    /// An error is returned as it is and not saved: the next attempt runs the
    /// step again. A step of the same name called after that error counts as
    /// the same step and gets the same key, so give each effect of a loop its
    /// own name, or its input with [`Self::step_with_input`].
    pub fn step<T, F>(&self, name: &str, run: F) -> RustvelloResult<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce(CurrentStep) -> RustvelloResult<T>,
    {
        self.step_blocking(name, None, run)
    }

    /// [`Self::step`] that also checks `input`: when it differs from the saved
    /// step's, the call fails with [`RustvelloError::WorkflowStepMismatch`].
    pub fn step_with_input<I, T, F>(&self, name: &str, input: &I, run: F) -> RustvelloResult<T>
    where
        I: Serialize + ?Sized,
        T: Serialize + DeserializeOwned,
        F: FnOnce(CurrentStep) -> RustvelloResult<T>,
    {
        let input = serde_json::to_string(input).map_err(serialization)?;
        self.step_blocking(name, Some(input), run)
    }

    fn step_blocking<T, F>(&self, name: &str, input: Option<String>, run: F) -> RustvelloResult<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce(CurrentStep) -> RustvelloResult<T>,
    {
        let slot = self.step_slot(name, input.as_deref())?;
        let handle = current_runtime_handle()?;
        match handle.block_on(self.begin_step(slot))? {
            StepStart::Saved(result) => serde_json::from_str(&result).map_err(serialization),
            StepStart::Run(step) => {
                let current = step.current.clone();
                let value = CURRENT_STEP.sync_scope(current.clone(), || run(current))?;
                let result = serde_json::to_string(&value).map_err(serialization)?;
                handle.block_on(self.save_step(*step, &result))?;
                Ok(value)
            }
        }
    }

    /// Async variant of [`Self::step`]. The step takes its place when this is
    /// called, not when it is first polled, so steps may run concurrently
    /// (`tokio::join!`) as long as they are created in the same order.
    pub fn step_async<'a, T, F, Fut>(
        &'a self,
        name: &str,
        run: F,
    ) -> impl Future<Output = RustvelloResult<T>> + use<'a, T, F, Fut>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce(CurrentStep) -> Fut,
        Fut: Future<Output = RustvelloResult<T>>,
    {
        self.step_future(self.step_slot(name, None), run)
    }

    /// Async variant of [`Self::step_with_input`].
    pub fn step_with_input_async<'a, I, T, F, Fut>(
        &'a self,
        name: &str,
        input: &I,
        run: F,
    ) -> impl Future<Output = RustvelloResult<T>> + use<'a, I, T, F, Fut>
    where
        I: Serialize,
        T: Serialize + DeserializeOwned,
        F: FnOnce(CurrentStep) -> Fut,
        Fut: Future<Output = RustvelloResult<T>>,
    {
        let slot = serde_json::to_string(input)
            .map_err(serialization)
            .and_then(|input| self.step_slot(name, Some(&input)));
        self.step_future(slot, run)
    }

    async fn step_future<T, F, Fut>(
        &self,
        slot: RustvelloResult<StepSlot>,
        run: F,
    ) -> RustvelloResult<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce(CurrentStep) -> Fut,
        Fut: Future<Output = RustvelloResult<T>>,
    {
        match self.begin_step(slot?).await? {
            StepStart::Saved(result) => serde_json::from_str(&result).map_err(serialization),
            StepStart::Run(step) => {
                let current = step.current.clone();
                let value = CURRENT_STEP
                    .scope(current.clone(), async move { run(current).await })
                    .await?;
                let result = serde_json::to_string(&value).map_err(serialization)?;
                self.save_step(*step, &result).await?;
                Ok(value)
            }
        }
    }

    /// Take the next place in the workflow for a step called `name`, or the
    /// place this step had when it failed. `input` tells calls with the same
    /// name apart and is compared with the saved step's, when both have one.
    ///
    /// This and the methods below are the pieces of [`Self::step`], for
    /// language bindings and for the app's `submit_step`.
    pub fn step_slot(&self, name: &str, input: Option<&str>) -> RustvelloResult<StepSlot> {
        require_outside_step()?;
        if name.is_empty() || name.len() > MAX_STEP_NAME || name.chars().any(char::is_control) {
            return Err(RustvelloError::Configuration {
                message: format!(
                    "a step name needs 1 to {MAX_STEP_NAME} bytes and no control characters, got {name:?}"
                ),
            });
        }
        let input = input.map(hash);
        Ok(StepSlot {
            name: Arc::from(name),
            position: self.steps.take(name, input.as_deref()),
            input,
            counter: self.steps.clone(),
            saved: false,
        })
    }

    /// Look the step up.
    pub async fn begin_step(&self, mut slot: StepSlot) -> RustvelloResult<StepStart> {
        let header = StepHeader {
            name: slot.name.to_string(),
            kind: StepKind::Function,
            input: slot.input.clone(),
            invocation_id: None,
            trace_context: None,
        };
        if let Some(text) = self.saved_step(&slot).await? {
            let (saved, result) = StepHeader::decode(&text)?;
            header.check(&saved, &slot, self.workflow_id())?;
            slot.saved = true;
            return Ok(StepStart::Saved(result.to_owned()));
        }
        // An attempt that was replaced stops here, before the effect.
        let attempt = self.stored_attempt().await?;
        boundary(&slot.name, "before_run").await?;
        let current = CurrentStep {
            name: Arc::clone(&slot.name),
            key: format!("{}:step:{}", self.workflow_id(), slot.position),
        };
        Ok(StepStart::Run(Box::new(PendingStep {
            slot,
            header,
            attempt,
            current,
        })))
    }

    /// Save the result (JSON) of a step this attempt ran.
    pub async fn save_step(&self, mut step: PendingStep, result: &str) -> RustvelloResult<()> {
        boundary(&step.slot.name, "before_save").await?;
        self.write_step(&step.slot, &step.header, &step.attempt, result)
            .await?;
        step.slot.saved = true;
        boundary(&step.slot.name, "after_save").await
    }

    /// Fix the invocation id of a child task before it is submitted, so that
    /// every attempt submits the same child.
    pub async fn begin_child(
        &self,
        mut slot: StepSlot,
        call: &CallDTO,
        trace_context: TraceContextCarrier,
    ) -> RustvelloResult<ChildStep> {
        let header = StepHeader {
            name: slot.name.to_string(),
            kind: StepKind::Task,
            input: Some(call_hash(call)?),
            invocation_id: Some(InvocationId::new()),
            trace_context: Some(trace_context),
        };
        if let Some(text) = self.saved_step(&slot).await? {
            let (saved, _) = StepHeader::decode(&text)?;
            header.check(&saved, &slot, self.workflow_id())?;
            slot.saved = true;
            return child(saved, true);
        }
        let attempt = self.stored_attempt().await?;
        self.write_step(&slot, &header, &attempt, "").await?;
        slot.saved = true;
        boundary(&slot.name, "child_saved").await?;
        child(header, false)
    }

    async fn saved_step(&self, slot: &StepSlot) -> RustvelloResult<Option<String>> {
        let stored = self
            .state_backend()
            .get_workflow_data(self.workflow_id(), &slot.storage_key())
            .await?;
        match stored {
            Some(value) => crate::payload::open_with(self.payloads(), &value)
                .await
                .map(Some),
            None => Ok(None),
        }
    }

    async fn stored_attempt(&self) -> RustvelloResult<StoredAttempt> {
        let stored = self
            .state_backend()
            .get_workflow_data(self.workflow_id(), IDENTITY_KEY)
            .await?
            .ok_or(RustvelloError::WorkflowContextUnavailable)?;
        let identity: ExecutionAttemptIdentity =
            serde_json::from_str(crate::payload::expect_inline(&stored, IDENTITY_KEY)?)
                .map_err(serialization)?;
        if identity.execution_trace_context != self.trace_context {
            return Err(self.replaced());
        }
        Ok(StoredAttempt(stored))
    }

    async fn write_step(
        &self,
        slot: &StepSlot,
        header: &StepHeader,
        attempt: &StoredAttempt,
        result: &str,
    ) -> RustvelloResult<()> {
        let text = header.encode(result)?;
        let what = format!("result of workflow step {:?}", slot.name);
        let sealed = match self.payloads() {
            Some(payloads) => {
                payloads
                    .seal_for(self.workflow_id().as_str(), &what, text)
                    .await?
            }
            None => Payload::Inline(text),
        };
        let written = self
            .state_backend()
            .set_workflow_data_if(
                self.workflow_id(),
                (IDENTITY_KEY, &attempt.0),
                &slot.storage_key(),
                &sealed,
            )
            .await?;
        if written {
            Ok(())
        } else {
            Err(self.replaced())
        }
    }

    fn replaced(&self) -> RustvelloError {
        RustvelloError::WorkflowAttemptReplaced {
            workflow_id: self.workflow_id().clone(),
        }
    }
}

fn child(header: StepHeader, saved: bool) -> RustvelloResult<ChildStep> {
    let invocation_id = header
        .invocation_id
        .ok_or_else(|| RustvelloError::state_backend("saved task step has no invocation id"))?;
    Ok(ChildStep {
        invocation_id,
        trace_context: header.trace_context.unwrap_or_default(),
        saved,
    })
}

fn call_hash(call: &CallDTO) -> RustvelloResult<String> {
    let arguments: &SerializedArguments = &call.serialized_arguments;
    let arguments = serde_json::to_string(arguments).map_err(serialization)?;
    Ok(hash(&format!("{}\n{arguments}", call.task_id)))
}
