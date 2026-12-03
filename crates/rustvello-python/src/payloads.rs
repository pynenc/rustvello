//! Payload helpers shared by the Python wrappers.
//!
//! Python passes and receives plain strings. Each state backend wrapper owns
//! a [`PayloadManager`] over its backend's payload store: values at or above
//! the inline threshold are stored there, and reads return the opened text.

use std::sync::Arc;

use rustvello_core::error::RustvelloResult;
use rustvello_core::payload::{PayloadManager, PayloadStore};
use rustvello_core::state_backend::StateBackend;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::PayloadConfig;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::{InvocationDTO, WorkflowIdentity};
use rustvello_proto::payload::{digest_of, Codec, Payload, PayloadRef};

/// Payload settings from optional Python arguments (`None` keeps the default).
pub(crate) fn payload_config(
    inline_threshold: Option<usize>,
    max_payload_size: Option<usize>,
) -> PayloadConfig {
    let mut config = PayloadConfig::default();
    if let Some(bytes) = inline_threshold {
        config = config.with_inline_threshold(bytes);
    }
    if let Some(bytes) = max_payload_size {
        config = config.with_max_payload_size(bytes);
    }
    config
}

/// A shared manager over `store`.
pub(crate) fn manager<S: PayloadStore + 'static>(
    store: S,
    config: PayloadConfig,
) -> Arc<PayloadManager> {
    Arc::new(PayloadManager::new(Arc::new(store), config))
}

/// Seal the call's arguments, write the invocation, then hold its payloads.
pub(crate) async fn upsert_invocation<B: StateBackend + ?Sized>(
    backend: &B,
    payloads: &PayloadManager,
    invocation: &InvocationDTO,
    call: CallDTO,
    workflow: Option<&WorkflowIdentity>,
) -> RustvelloResult<()> {
    let call = payloads.seal_call(call).await?;
    backend.upsert_invocation(invocation, &call).await?;
    payloads
        .hold_call(invocation.invocation_id.as_str(), &call)
        .await?;
    if let Some(workflow) = workflow {
        backend.store_workflow_run(workflow).await?;
    }
    Ok(())
}

/// Seal a result, store it, then hold it by its invocation.
pub(crate) async fn store_result<B: StateBackend + ?Sized>(
    backend: &B,
    payloads: &PayloadManager,
    invocation_id: &InvocationId,
    result: &str,
) -> RustvelloResult<()> {
    let what = format!("result of invocation {invocation_id}");
    let payload = payloads.seal(&what, result.to_owned()).await?;
    backend.store_result(invocation_id, &payload).await?;
    payloads
        .hold(invocation_id.as_str(), std::iter::once(&payload))
        .await
}

/// Seal a workflow value, store it, then hold it by the workflow root.
pub(crate) async fn set_workflow_data<B: StateBackend + ?Sized>(
    backend: &B,
    payloads: &PayloadManager,
    workflow_id: &InvocationId,
    key: &str,
    value: &str,
) -> RustvelloResult<()> {
    let what = format!("workflow data {key:?} of workflow {workflow_id}");
    let payload = payloads.seal(&what, value.to_owned()).await?;
    backend
        .set_workflow_data(workflow_id, key, &payload)
        .await?;
    payloads
        .hold(workflow_id.as_str(), std::iter::once(&payload))
        .await
}

/// The opened text of an optional payload.
pub(crate) async fn open_optional(
    payloads: &PayloadManager,
    payload: Option<Payload>,
) -> RustvelloResult<Option<String>> {
    match payload {
        Some(payload) => Ok(Some(payloads.open(&payload).await?)),
        None => Ok(None),
    }
}

/// A call with every argument opened (what Python reads).
pub(crate) async fn open_call(
    payloads: &PayloadManager,
    call: CallDTO,
) -> RustvelloResult<CallDTO> {
    if !call.serialized_arguments.has_stored() {
        return Ok(call);
    }
    let opened = payloads.open_arguments(&call.serialized_arguments).await?;
    Ok(CallDTO {
        call_id: call.call_id,
        task_id: call.task_id,
        serialized_arguments: SerializedArguments::from_inline(opened),
    })
}

/// Trigger-context arguments from Python strings. A value at or above
/// `inline_threshold` is described by its digest only (filters never match
/// it); the call that carries it stored the same bytes under that digest.
pub(crate) fn context_arguments(
    arguments: std::collections::BTreeMap<String, String>,
    inline_threshold: usize,
) -> std::collections::BTreeMap<String, Payload> {
    arguments
        .into_iter()
        .map(|(name, text)| {
            let payload = if text.len() < inline_threshold {
                Payload::Inline(text)
            } else {
                Payload::Stored(PayloadRef {
                    digest: digest_of(text.as_bytes()),
                    size: text.len() as u64,
                    stored_size: text.len() as u64,
                    codec: Codec::None,
                })
            };
            (name, payload)
        })
        .collect()
}
