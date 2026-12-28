use async_trait::async_trait;
use tokio_util::sync::CancellationToken;
use tracing::instrument;

use rustvello_proto::config::{MAX_PRIORITY, MIN_PRIORITY};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::error::RustvelloError;
use crate::error::RustvelloResult;

pub const DEFAULT_QUEUE: &str = "default";

/// Most ids one [`Broker::deliver_waited`] call gets. A caller with more asks
/// again with the next ones.
pub const MAX_WAITED_IDS: usize = 500;

/// Validate backend-independent queue and priority values.
pub fn validate_routing(queue_name: &str, priority: f64) -> RustvelloResult<()> {
    if queue_name.is_empty()
        || !queue_name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
    {
        return Err(RustvelloError::Configuration {
            message: format!("invalid queue name {queue_name:?}; expected [A-Za-z0-9_.-]+"),
        });
    }
    if !priority.is_finite() || !(MIN_PRIORITY..=MAX_PRIORITY).contains(&priority) {
        return Err(RustvelloError::Configuration {
            message: format!(
                "priority must be a finite float between {MIN_PRIORITY} and {MAX_PRIORITY}"
            ),
        });
    }
    Ok(())
}

/// What a queue handed to a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Delivery {
    pub invocation_id: InvocationId,
    /// The queue entry it came from. Work queued again gets a new entry, so a
    /// worker that is late with its claim can be told apart; see
    /// [`RuntimePublication::claim_delivered`](crate::publication::RuntimePublication::claim_delivered).
    /// `None` when the backend does not tell.
    pub entry: Option<i64>,
}

impl Delivery {
    pub fn new(invocation_id: InvocationId, entry: Option<i64>) -> Self {
        Self {
            invocation_id,
            entry,
        }
    }
}

/// Message broker interface for routing invocations to runners.
///
/// Mirrors pynenc's `BaseBroker`. The broker is a queue that accepts
/// invocations from the orchestrator and delivers them to runners.
///
/// ## Cross-language routing
///
/// Every task carries a [`TaskLanguage`] in its [`TaskId`]. Workers only
/// retrieve invocations for their own language via
/// [`retrieve_invocation_for_language`].
#[async_trait]
pub trait Broker: Send + Sync {
    fn publication_domain(&self) -> Option<crate::publication::PublicationDomain> {
        None
    }

    /// Human-readable name of this broker implementation.
    fn backend_name(&self) -> &'static str {
        "Unknown"
    }

    /// Queue an invocation with independent task, logical queue, and priority routing.
    async fn route_invocation_with_options(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
    ) -> RustvelloResult<()>;

    /// Whether [`Self::route_invocation_after`] stores the delay durably in
    /// the broker, so a delayed delivery survives a worker restart.
    ///
    /// Every built-in broker returns `true`. A broker returning `false` keeps
    /// the default implementation, which fails; Rustvello's runners then
    /// refuse to start, because a retry delay could not be stored.
    fn supports_delayed_delivery(&self) -> bool {
        false
    }

    /// Whether a delayed entry can arrive much later than asked, because the
    /// broker rounds delays up. A long wait is then cut into shorter ones.
    fn rounds_delays_up(&self) -> bool {
        false
    }

    /// Queue an invocation that must not be delivered before `delay` has
    /// elapsed.
    ///
    /// The not-before time is persisted with the queued entry and measured
    /// on the broker's clock where the backend has one (database time, or
    /// the message TTL in RabbitMQ), else on the routing worker's clock, so
    /// a worker crash or restart during the delay neither loses nor
    /// duplicates the delivery. Delayed entries are invisible to retrieval
    /// and to queue counts until they are due.
    async fn route_invocation_after(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
        delay: std::time::Duration,
    ) -> RustvelloResult<()> {
        let _ = (invocation_id, task_id, queue_name, priority, delay);
        Err(RustvelloError::NotSupported {
            backend: "broker".to_owned(),
            method: "route_invocation_after (durable delayed delivery)".to_owned(),
        })
    }

    /// Retrieve from one logical queue, optionally filtered by task.
    async fn retrieve_invocation_from_queue(
        &self,
        queue_name: &str,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>>;

    /// Retrieve from one logical queue for a language worker.
    async fn retrieve_invocation_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<InvocationId>>;

    /// [`Self::retrieve_invocation_for_language_from_queue`], and which entry
    /// was handed out.
    async fn deliver_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<Delivery>> {
        let id = self
            .retrieve_invocation_for_language_from_queue(language, queue_name)
            .await?;
        Ok(id.map(|id| Delivery::new(id, None)))
    }

    /// Remove the entry `entry` that [`Self::deliver_for_language_from_queue`] or
    /// [`Self::deliver_waited`] handed out. Called when the run is safe without it:
    /// taken (`PENDING` is stored), parked, in the line of a rate limit, finished,
    /// or gone.
    ///
    /// Until then the broker keeps the entry hidden, and hands it out again after
    /// about a minute, so a worker killed before it took the run loses nothing.
    /// An entry that is no longer there, or that was handed out again, is not an
    /// error and nothing is removed.
    ///
    /// Only called when the backends do not publish in one transaction. The default
    /// does nothing, for brokers that hand out no entry ([`Delivery::entry`]).
    async fn settle(&self, invocation_id: &InvocationId, entry: i64) -> RustvelloResult<()> {
        let _ = (invocation_id, entry);
        Ok(())
    }

    /// Whether [`Self::deliver_waited`] works. When `false` (a broker that cannot
    /// pick one entry), a run somebody waits for is taken by its id past the
    /// queue, and only while no worker has started it.
    fn delivers_waited(&self) -> bool {
        false
    }

    /// Deliver one of the runs `ids`, because somebody waits for them: the first
    /// entry by priority, then age, that is due, belongs to one of `queues`, and
    /// is work for `language`. The queues are equal here, whatever their order.
    ///
    /// Exactly [`Self::deliver_for_language_from_queue`] in all else: one atomic
    /// step, the same lease or removal, and the entry in the answer where the
    /// backend tells. An entry that is delayed, leased to another worker, or in
    /// the line of a rate limit ([`crate::rate`]) is not due. `None` when nothing
    /// fits; other entries are never touched. The cost depends on the number of
    /// `ids`, not on the length of the queues; callers pass at most
    /// [`MAX_WAITED_IDS`].
    async fn deliver_waited(
        &self,
        ids: &[InvocationId],
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        let _ = (ids, language, queues);
        Ok(None)
    }

    /// Count invocations in the selected logical queues.
    async fn count_invocations_in_queues(
        &self,
        queue_names: &[String],
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<usize>;

    /// Queue an invocation for processing by a runner.
    ///
    /// When the task ID is unknown at the call site this selects the global
    /// queue. Callers with a task ID must use
    /// [`route_invocation_for_task`] to preserve routing identity.
    async fn route_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()>;

    /// Queue an invocation for processing, with the task ID for per-task routing.
    ///
    /// Backends must preserve the task identity so task-filtered retrieval
    /// remains correct. A global-only queue is not a complete implementation.
    async fn route_invocation_for_task(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
    ) -> RustvelloResult<()>;

    /// Queue multiple invocations at once (batch optimization).
    #[instrument(skip(self, ids), fields(count = ids.len()))]
    async fn route_invocations(&self, ids: &[InvocationId]) -> RustvelloResult<()> {
        for id in ids {
            self.route_invocation(id).await?;
        }
        Ok(())
    }

    /// Retrieve the next invocation to process.
    /// Returns `None` if the queue is empty.
    async fn retrieve_invocation(
        &self,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>>;

    /// Retrieve the next invocation for a specific language worker.
    ///
    /// Returns invocations routed to the given language partition. Worker paths
    /// must never scan, consume, or requeue another language's work.
    ///
    /// The legacy [`route_invocation`] method has no task identity and is treated
    /// as Rust work. Mixed-language application paths must route with a `TaskId`.
    async fn retrieve_invocation_for_language(
        &self,
        language: TaskLanguage,
    ) -> RustvelloResult<Option<InvocationId>>;

    /// Retrieve up to `max` invocations at once (batch optimization).
    ///
    /// Default implementation calls [`retrieve_invocation`] in a loop.
    /// Backends should override for a single lock acquisition.
    #[instrument(skip(self))]
    async fn retrieve_invocations(
        &self,
        max: usize,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let capped = max.min(10_000);
        let mut results = Vec::with_capacity(capped);
        for _ in 0..capped {
            match self.retrieve_invocation(task_id).await? {
                Some(id) => results.push(id),
                None => break,
            }
        }
        Ok(results)
    }

    /// Block until work is available or cancellation is requested.
    ///
    /// Returns `true` if work may be available, `false` if cancelled.
    /// Default implementation sleeps for 100ms. Backends with notification
    /// support (e.g. `MemBroker`) should override with zero-cost waiting.
    async fn wait_for_work(&self, cancel: &CancellationToken) -> bool {
        tokio::select! {
            _ = cancel.cancelled() => false,
            _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => true,
        }
    }

    /// Count queued invocations, optionally filtered by task.
    async fn count_invocations(&self, task_id: Option<&TaskId>) -> RustvelloResult<usize>;

    /// Drop the queue entries of an invocation that a worker took without them,
    /// because somebody waits for it. An entry left behind would start a later
    /// retry of it before the retry's delay is over.
    ///
    /// Only called when the backends do not publish in one transaction; those
    /// that do replace the entry with the retry's own. The default does nothing,
    /// for brokers that cannot remove a single entry.
    async fn forget_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let _ = invocation_id;
        Ok(())
    }

    /// Remove all queued invocations.
    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()>;
}
