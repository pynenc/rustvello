//! Runs that must be in a queue, noted before their status says so.
//!
//! Where the status and the queue change in one transaction
//! ([`crate::publication`]) none of this is used. Elsewhere a process can die
//! after it wrote `REGISTERED`, `REROUTED` or `RETRY` and before it queued the
//! run, and nobody would ever look for that run. So the orchestrator
//!
//! 1. notes what it is about to queue ([`QueueIntents::note`]),
//! 2. writes the status,
//! 3. queues the run,
//! 4. drops the note ([`QueueIntents::clear`]).
//!
//! Maintenance reads the notes that are still there after [`INTENT_GRACE`] and
//! queues those runs again. A second queue entry does no harm: only one worker can
//! take a run.

use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_proto::identifiers::{InvocationId, TaskId};

use crate::error::RustvelloResult;

/// How old a note must be before maintenance acts on it. Steps 2 to 4 take
/// milliseconds; a slower process only causes a second queue entry.
pub const INTENT_GRACE: Duration = Duration::from_secs(60);

/// What has to be queued. An invocation has at most one: a new one replaces it.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct QueueIntent {
    pub invocation_id: InvocationId,
    pub task_id: TaskId,
    pub queue: String,
    pub priority: f64,
    /// The run must not start before. `None`: at once.
    pub due: Option<DateTime<Utc>>,
    /// Random, new for each note, so that a slow process never drops the note of a
    /// later one.
    pub token: i64,
    pub noted_at: DateTime<Utc>,
}

impl QueueIntent {
    pub fn new(
        invocation_id: InvocationId,
        task_id: TaskId,
        queue: impl Into<String>,
        priority: f64,
        delay: Duration,
    ) -> Self {
        let now = Utc::now();
        let due = (!delay.is_zero())
            .then(|| chrono::Duration::from_std(delay).ok())
            .flatten()
            .and_then(|delay| now.checked_add_signed(delay));
        Self {
            invocation_id,
            task_id,
            queue: queue.into(),
            priority,
            due,
            token: new_token(),
            noted_at: now,
        }
    }

    /// An intent as a backend stored it.
    pub fn stored(
        invocation_id: InvocationId,
        task_id: TaskId,
        route: (String, f64),
        due: Option<DateTime<Utc>>,
        token: i64,
        noted_at: DateTime<Utc>,
    ) -> Self {
        Self {
            invocation_id,
            task_id,
            queue: route.0,
            priority: route.1,
            due,
            token,
            noted_at,
        }
    }

    /// How long the queue has to hide the run from now on.
    pub fn delay(&self) -> Duration {
        self.due
            .and_then(|due| (due - Utc::now()).to_std().ok())
            .unwrap_or_default()
    }

    /// The same intent noted now, for a process that takes it over.
    #[must_use]
    pub fn renewed(&self) -> Self {
        Self {
            token: new_token(),
            noted_at: Utc::now(),
            ..self.clone()
        }
    }
}

/// A random number a database stores as a signed 64-bit integer.
fn new_token() -> i64 {
    uuid::Uuid::new_v4().as_u64_pair().1.cast_signed()
}

/// Where the notes are kept: beside the statuses, with the same durability.
///
/// [`OrchestratorStatus::remove_invocation`](crate::orchestrator::OrchestratorStatus::remove_invocation)
/// and [`purge`](crate::orchestrator::OrchestratorStatus::purge) drop them too.
#[async_trait]
pub trait QueueIntents: Send + Sync {
    /// Store the note, in place of any other of this invocation.
    async fn note(&self, intent: &QueueIntent) -> RustvelloResult<()>;

    /// Drop the note, only while it has this token.
    async fn clear(&self, invocation_id: &InvocationId, token: i64) -> RustvelloResult<()>;

    /// Put `new` in place of the note with `token`, in one atomic step. `false`
    /// when that note is gone, or another process took it over.
    async fn take_over(&self, token: i64, new: &QueueIntent) -> RustvelloResult<bool>;

    /// The notes written at or before `noted_before`, oldest first, at most `limit`,
    /// after `after` when given: the `(noted_at, invocation_id)` of the last one of
    /// the page before.
    async fn open(
        &self,
        noted_before: DateTime<Utc>,
        after: Option<(DateTime<Utc>, InvocationId)>,
        limit: usize,
    ) -> RustvelloResult<Vec<QueueIntent>>;
}
