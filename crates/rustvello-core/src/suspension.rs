//! Workflows that wait without a worker: durable sleep and signals.
//!
//! A wait is a saved step ([`crate::steps`]). When it is not over yet, the
//! attempt ends and the invocation goes back to its queue with a due time; its
//! stored status is `Retry`, but it uses up no retry. When the entry is due, or
//! a signal arrives, the body runs again and passes the finished wait.
//!
//! What the workflow waits for is stored under [`WAITING_KEY`] with the attempt
//! that asked for it. It is current while that attempt is the last one and the
//! status is `Retry`, so nothing has to clear it when the workflow goes on.
//!
//! A signal is stored under [`signal_key`]. The first one with a name wins; one
//! sent before the wait is found by the wait.

use std::time::Duration;

use chrono::{DateTime, Utc};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::ExecutionAttemptIdentity;
use rustvello_proto::payload::Payload;
use rustvello_proto::status::InvocationStatus;
use serde::{Deserialize, Serialize};

use crate::error::{RustvelloError, RustvelloResult};
use crate::execution::{get_execution_identity, IDENTITY_KEY};
use crate::state_backend::StateBackend;

/// Workflow data key of what the workflow waits for.
pub const WAITING_KEY: &str = "rustvello.waiting.v1";

/// A wait without a deadline looks again after this long, so a wake-up lost
/// by a best-effort backend only delays the workflow.
pub const RECHECK: Duration = Duration::from_secs(24 * 3600);

/// Workflow data key of the signal `name`.
pub fn signal_key(name: &str) -> String {
    format!("signal:{name}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WaitKind {
    Sleep,
    Signal,
}

/// What a suspended workflow waits for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Waiting {
    pub kind: WaitKind,
    /// Name of the sleep or of the signal.
    pub name: String,
    /// End of the sleep, or the deadline of the signal if it has one.
    pub until: Option<DateTime<Utc>>,
    pub since: DateTime<Utc>,
    /// The attempt that asked for it.
    pub attempt: u32,
}

impl Waiting {
    pub fn encode(&self) -> RustvelloResult<Payload> {
        serde_json::to_string(self)
            .map(Payload::Inline)
            .map_err(|error| RustvelloError::Serialization {
                message: error.to_string(),
            })
    }

    /// The stored `waiting` value, if it belongs to the attempt in `identity`
    /// and the invocation has `status`. Both are read as stored.
    pub fn current(
        status: InvocationStatus,
        identity: Option<&Payload>,
        waiting: Option<&Payload>,
    ) -> RustvelloResult<Option<Self>> {
        let (InvocationStatus::Retry, Some(identity), Some(waiting)) = (status, identity, waiting)
        else {
            return Ok(None);
        };
        let identity: ExecutionAttemptIdentity = decode(identity, IDENTITY_KEY)?;
        let waiting: Self = decode(waiting, WAITING_KEY)?;
        Ok((waiting.attempt == identity.attempt).then_some(waiting))
    }

    /// Whether the signal `name` ends this wait.
    pub fn is_for_signal(&self, name: &str) -> bool {
        self.kind == WaitKind::Signal && self.name == name
    }
}

fn decode<T: serde::de::DeserializeOwned>(value: &Payload, key: &str) -> RustvelloResult<T> {
    serde_json::from_str(crate::payload::expect_inline(value, key)?).map_err(|error| {
        RustvelloError::Serialization {
            message: format!("{key}: {error}"),
        }
    })
}

/// What the invocation waits for now; `None` when it is not suspended.
pub async fn get_waiting(
    backend: &dyn StateBackend,
    invocation_id: &InvocationId,
    status: InvocationStatus,
) -> RustvelloResult<Option<Waiting>> {
    if status != InvocationStatus::Retry {
        return Ok(None);
    }
    let Some(value) = backend
        .get_workflow_data(invocation_id, WAITING_KEY)
        .await?
    else {
        return Ok(None);
    };
    let waiting: Waiting = decode(&value, WAITING_KEY)?;
    let identity = get_execution_identity(backend, invocation_id).await?;
    Ok(identity
        .is_some_and(|identity| identity.attempt == waiting.attempt)
        .then_some(waiting))
}

/// What happened to a signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum SignalOutcome {
    /// Stored; a workflow waiting for it is queued to run now.
    Accepted,
    /// A signal with this name was stored before. That one counts.
    AlreadySent,
    /// The workflow has ended; nothing was stored.
    Finished,
}
