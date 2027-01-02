use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use tracing::instrument;

use rustvello_proto::call::CallDTO;
use rustvello_proto::config::{MAX_PRIORITY, MIN_PRIORITY};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};
use rustvello_proto::invocation::InvocationDTO;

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

/// What a worker needs to start a run, read together with its delivery.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DeliveredRun {
    pub invocation: InvocationDTO,
    pub call: CallDTO,
    /// Retries so far.
    pub retries: u32,
}

/// What a queue handed to a worker.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct Delivery {
    pub invocation_id: InvocationId,
    /// The queue entry it came from. Work queued again gets a new entry, so a
    /// worker that is late with its claim can be told apart; see
    /// [`RuntimePublication::claim_delivered`](crate::publication::RuntimePublication::claim_delivered).
    /// `None` when the backend does not tell.
    pub entry: Option<i64>,
    /// The run itself, from a store that has it at hand. `None`: the worker reads it.
    pub run: Option<Box<DeliveredRun>>,
}

impl Delivery {
    pub fn new(invocation_id: InvocationId, entry: Option<i64>) -> Self {
        Self {
            invocation_id,
            entry,
            run: None,
        }
    }

    pub fn with_run(mut self, run: DeliveredRun) -> Self {
        self.run = Some(Box::new(run));
        self
    }
}

/// A run in a queue, as a tool needs it that copies a store.
#[derive(Debug, Clone, PartialEq)]
pub struct QueuedRun {
    pub invocation_id: InvocationId,
    /// Of two runs in one queue with one priority, the one with the smaller text is
    /// handed out first.
    pub place: String,
    pub queue: String,
    pub priority: f64,
    /// `None`: a worker may take it now.
    pub due: Option<DateTime<Utc>>,
}

/// The work that a worker can take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkWants<'a> {
    pub language: TaskLanguage,
    /// In the order in which the worker asks them.
    pub queues: &'a [String],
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

    /// The worker that got the entry `entry` does not take the run: it is due again at
    /// once, in its old place. Called right after the delivery, also when the backends
    /// publish in one transaction.
    ///
    /// An entry that is no longer there is not an error. The default does nothing: the
    /// run comes again when its time as in [`Self::settle`] is over.
    async fn give_back(&self, invocation_id: &InvocationId, entry: i64) -> RustvelloResult<()> {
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

    /// Whether [`Self::next_delivery`] works.
    fn picks_next(&self) -> bool {
        false
    }

    /// The next run for a worker, in one call: one that somebody waits for in any of
    /// `queues`, by priority, then age; else the first entry of the first of `queues`
    /// that has one.
    ///
    /// Exactly [`Self::deliver_for_language_from_queue`] in all else. The cost does
    /// not depend on how many runs somebody waits for, nor on how many of them this
    /// worker cannot take. Such a store also tells the run ([`Delivery::run`]) if it
    /// has it.
    async fn next_delivery(
        &self,
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        let _ = (language, queues);
        Err(RustvelloError::NotSupported {
            backend: self.backend_name().to_owned(),
            method: "next_delivery".to_owned(),
        })
    }

    /// Whether one [`Self::next_deliveries`] for many runs costs the store less than a
    /// [`Self::next_delivery`] for each. The slots of a process that look at the same time
    /// then share one question.
    ///
    /// Only for a broker that keeps what it hands out and does [`Self::give_back`]: a slot
    /// can be gone when the answer comes.
    fn delivers_many(&self) -> bool {
        false
    }

    /// The next runs, at most `most`, in the order in which as many calls of
    /// [`Self::next_delivery`] would hand them out, and each by its rules.
    ///
    /// An empty answer says that there is nothing now. One with fewer than `most` does
    /// not: a broker may limit what it hands out at once, and the caller asks again. The
    /// default hands out one.
    async fn next_deliveries(
        &self,
        language: TaskLanguage,
        queues: &[String],
        most: usize,
    ) -> RustvelloResult<Vec<Delivery>> {
        if most == 0 {
            return Ok(Vec::new());
        }
        let next = self.next_delivery(language, queues).await?;
        Ok(next.into_iter().collect())
    }

    /// Count invocations in the selected logical queues.
    async fn count_invocations_in_queues(
        &self,
        queue_names: &[String],
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<usize>;

    /// How long the oldest run that a worker could take now is in `queue_name`, for
    /// [`crate::gauges`]. Zero when there is none.
    ///
    /// It is asked every few seconds, so a backend answers only when it can tell
    /// without searching its queue table; `None`, the default, says that it cannot.
    async fn oldest_waiting(
        &self,
        queue_name: &str,
    ) -> RustvelloResult<Option<std::time::Duration>> {
        let _ = queue_name;
        Ok(None)
    }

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

    /// Whether [`Self::wait_for_work`] ends by itself when work comes, also work
    /// whose delay is over. A worker then waits long; else it asks every
    /// `idle_sleep_ms`.
    fn tells_of_work(&self) -> bool {
        false
    }

    /// Block until there may be work that fits `wants`, or cancellation is requested.
    ///
    /// Returns `true` if work may be available, `false` if cancelled. It may also
    /// return without work: the worker looks and waits again. Work that came between
    /// the last look of the worker and this call must not be missed for long.
    ///
    /// The default only ends with the cancellation: a worker stops waiting after
    /// `idle_sleep_ms` by itself. A backend that can notify wakes about as many
    /// waiting workers as runs came, not all of them.
    async fn wait_for_work(&self, wants: &WorkWants<'_>, cancel: &CancellationToken) -> bool {
        let _ = wants;
        cancel.cancelled().await;
        false
    }

    /// Whether the queue answers: one cheap question, for health probes. The default
    /// counts a queue that nobody uses.
    async fn ping(&self) -> RustvelloResult<()> {
        let nobody = ["health-check".to_owned()];
        self.count_invocations_in_queues(&nobody, None)
            .await
            .map(drop)
    }

    /// Count queued invocations, optionally filtered by task.
    async fn count_invocations(&self, task_id: Option<&TaskId>) -> RustvelloResult<usize>;

    /// Those of `ids`, at most [`MAX_BATCH_IDS`](crate::page::MAX_BATCH_IDS), that are in
    /// a queue, in any order. For a tool that copies a store. `None`, the default, says
    /// that this broker cannot tell.
    async fn queued_runs(&self, ids: &[InvocationId]) -> RustvelloResult<Option<Vec<QueuedRun>>> {
        let _ = ids;
        Ok(None)
    }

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
