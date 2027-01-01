use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tracing::instrument;

use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus, InvocationStatusRecord};

use crate::error::{RustvelloError, RustvelloResult};
use crate::page::{
    ActiveRunnerFilter, Count, Order, Page, PageSize, RunCursor, RunFilter, RunRow, SinceCursor,
    StaleRun, TurnCursor,
};

/// A recorded execution of the atomic global service by a specific runner.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AtomicServiceExecution {
    pub runner_id: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

impl AtomicServiceExecution {
    pub fn duration_secs(&self) -> f64 {
        (self.end - self.start).num_milliseconds() as f64 / 1000.0
    }
}

/// Information about an active runner, including heartbeat and atomic service metadata.
///
/// All timestamps use wall-clock `DateTime<Utc>` so the struct can cross
/// FFI boundaries and be serialized/persisted by any backend.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveRunnerInfo {
    pub runner_id: RunnerId,
    pub creation_time: DateTime<Utc>,
    pub last_heartbeat: DateTime<Utc>,
    pub can_run_atomic_service: bool,
    /// Wall-clock time of the last atomic service execution start.
    pub last_service_start: Option<DateTime<Utc>>,
    /// Wall-clock time of the last atomic service execution end.
    pub last_service_end: Option<DateTime<Utc>>,
}

/// Persistence port for atomic invocation-control state.
///
/// Mirrors pynenc's `BaseOrchestrator`. Responsible for:
/// - Registering invocation control state and indexes
/// - Managing status transitions (atomic state machine)
/// - Concurrency control and execution ownership
/// - Blocking control (waiting for results)
/// - Runner heartbeats, recovery, and global-service coordination
///
/// This backend does not publish broker messages or persist invocation
/// payloads, results, or history. Cross-backend use cases are sequenced by the
/// concrete orchestrator in the `rustvello` crate.
///
/// This is a composite trait combining five sub-traits:
/// - [`OrchestratorStatus`] — registration, status, retries, cleanup
/// - [`OrchestratorConcurrency`] — concurrency control indexing
/// - [`OrchestratorBlocking`] — waiting/release for blocking invocations
/// - [`OrchestratorQuery`] — listing, filtering, pagination
/// - [`OrchestratorRecovery`] — heartbeats, stale detection, atomic service
///
/// Implementations should implement the sub-traits directly.
/// This supertrait is auto-implemented via a blanket impl.
pub trait InvocationControlBackend:
    OrchestratorStatus
    + OrchestratorConcurrency
    + OrchestratorBlocking
    + OrchestratorQuery
    + OrchestratorRecovery
{
}

impl<
        T: OrchestratorStatus
            + OrchestratorConcurrency
            + OrchestratorBlocking
            + OrchestratorQuery
            + OrchestratorRecovery,
    > InvocationControlBackend for T
{
}

// ===========================================================================
// OrchestratorStatus — registration, status transitions, retries, cleanup
// ===========================================================================

/// Fail unless `status` is one that no worker has taken yet; the check of
/// [`OrchestratorStatus::claim_not_started`].
pub fn require_not_started(
    invocation_id: &InvocationId,
    status: InvocationStatus,
) -> RustvelloResult<()> {
    if matches!(
        status,
        InvocationStatus::Registered | InvocationStatus::Rerouted
    ) {
        return Ok(());
    }
    Err(claim_refused(invocation_id, status))
}

/// The error for a worker that lost the race for an invocation.
pub fn claim_refused(invocation_id: &InvocationId, status: InvocationStatus) -> RustvelloError {
    RustvelloError::InvalidStatusTransition {
        invocation_id: invocation_id.clone(),
        from_status: status,
        to_status: InvocationStatus::Pending,
        allowed_statuses: status.valid_transitions().to_vec(),
    }
}

/// Invocation lifecycle and status management.
///
/// Handles registration, status transitions, retry tracking, and cleanup
/// (purge / auto-purge).
#[async_trait]
pub trait OrchestratorStatus: Send + Sync {
    /// How many calls the upkeep of one worker may have open at a time, when the store
    /// has only some connections and its runs and heartbeats need them as well. `None`:
    /// as many as it likes, which are few.
    fn room_for_upkeep(&self) -> Option<usize> {
        None
    }

    fn runtime_publication(
        &self,
    ) -> Option<std::sync::Arc<dyn crate::publication::RuntimePublication>> {
        None
    }

    /// Rate limits outside the claim ([`crate::rate`]). `None`: the backend has
    /// none, and a runner refuses to start with a task that has a rate limit.
    ///
    /// The runner also refuses when the backend has a publication that does
    /// not [limit rates](crate::publication::RuntimePublication::limits_rates).
    fn rate_limits(&self) -> Option<std::sync::Arc<dyn crate::rate::RateLimitStore>> {
        None
    }

    /// Notes of the runs about to be queued, for backends that do not change the
    /// status and the queue in one transaction; see [`crate::queue_intent`].
    /// `None`: a process that dies between the two can leave a run in no queue.
    fn queue_intents(&self) -> Option<std::sync::Arc<dyn crate::queue_intent::QueueIntents>> {
        None
    }

    /// Backend profile in the guarantee matrix ([`crate::guarantees`]).
    ///
    /// A backend whose promises depend on the server names the row of the mode it
    /// found when it connected, and keeps it for the life of the process: MongoDB is
    /// [`MONGODB`](crate::guarantees::MONGODB) on a replica set and
    /// [`MONGODB_STANDALONE`](crate::guarantees::MONGODB_STANDALONE) otherwise.
    fn guarantee_profile(&self) -> Option<&'static str> {
        None
    }

    // --- Invocation registration ---

    /// Register a new invocation for the given call.
    /// Sets initial status to `Registered`.
    async fn register_invocation(&self, call: &CallDTO) -> RustvelloResult<InvocationId>;

    /// Register an invocation with a pre-existing ID and call.
    ///
    /// Used when the invocation ID is generated externally (e.g., by a
    /// language framework such as pynenc). Sets initial status to
    /// `Registered` and indexes by task and call for later queries.
    async fn register_invocation_with_id(
        &self,
        invocation_id: &InvocationId,
        call: &CallDTO,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord>;

    // --- Retry tracking ---

    /// Increment the retry counter for an invocation. Returns the new count.
    async fn increment_invocation_retries(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<u32>;

    /// Get the current retry count for an invocation.
    async fn get_invocation_retries(&self, invocation_id: &InvocationId) -> RustvelloResult<u32>;

    /// Remove every control record of an invocation: status, task and call
    /// indexes, retries, concurrency index, waiters, queued delivery and its
    /// purge-schedule entry (removed last). Idempotent.
    ///
    /// Used by the retention purge (see [`crate::purge`]); the state records
    /// are removed by [`crate::state_backend::StateBackendCore::purge_invocation`].
    async fn remove_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()>;

    // --- Status management ---

    /// Get the current status of an invocation.
    async fn get_invocation_status(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<InvocationStatusRecord>;

    /// Atomically transition an invocation to a new status.
    /// Validates the transition against the state machine.
    /// `runner_id` is required for Running/RunningRecovery transitions.
    async fn set_invocation_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord>;

    /// Take an invocation that somebody waits for past its queue: set `Pending`,
    /// but only if no worker has started it. Otherwise the error is
    /// `InvalidStatusTransition`; in particular a retry, whose delay is known
    /// only to its queue entry, is never taken this way.
    ///
    /// Backends that can should check and write in one step. The default checks
    /// first, so a retry stored between the two could still start early.
    async fn claim_not_started(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let status = self.get_invocation_status(invocation_id).await?.status;
        require_not_started(invocation_id, status)?;
        self.set_invocation_status(invocation_id, InvocationStatus::Pending, Some(runner_id))
            .await
    }

    /// Return when one of `ids` may have ended, or after `at_most`. Only a hint: the
    /// caller reads the statuses itself, and calls this again. A run that ended before
    /// the call, or that is unknown, ends the wait at once where the backend can tell.
    ///
    /// The default sleeps, at most 250 ms.
    async fn wait_for_end(
        &self,
        ids: &[InvocationId],
        at_most: std::time::Duration,
    ) -> RustvelloResult<()> {
        let _ = ids;
        tokio::time::sleep(at_most.min(std::time::Duration::from_millis(250))).await;
        Ok(())
    }

    // --- Introspection ---

    /// Whether the store answers: one read by key, for health probes.
    async fn ping(&self) -> RustvelloResult<()> {
        let nobody = InvocationId::from_string("health-check");
        match self.get_invocation_status(&nobody).await {
            Ok(_) | Err(RustvelloError::InvocationNotFound { .. }) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Human-readable name of the orchestrator backend (e.g. "In-Memory", "SQLite").
    fn backend_name(&self) -> &'static str {
        "Unknown"
    }

    /// Key-value statistics about this orchestrator's current state.
    ///
    /// Each entry is a `(label, value)` pair for display. Implementations
    /// should return counts, sizes, or any relevant runtime metrics.
    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        Vec::new()
    }

    // --- Cleanup ---

    /// Remove all orchestrator data (invocations, statuses, CC index, etc.).
    ///
    /// Used in tests and monitoring dashboard "purge" action.
    /// Mirrors pynenc's `BaseOrchestrator.purge`.
    async fn purge(&self) -> RustvelloResult<()>;

    // --- Auto-purge ---

    /// Mark an invocation for future auto-purge.
    ///
    /// Stores `(invocation_id, now)` — the timestamp when the invocation
    /// became eligible for purging. The actual purge decision happens in
    /// `run_auto_purge`, which uses the *current* max-age configuration.
    async fn schedule_auto_purge(&self, invocation_id: &InvocationId) -> RustvelloResult<()>;

    /// The oldest scheduled invocations whose schedule time is at or before
    /// `older_than`, oldest first, at most `limit`. Read-only.
    ///
    /// Backends answer from an index of the schedule by time, so the cost
    /// depends on `limit`, not on how many invocations are stored.
    async fn due_for_purge(
        &self,
        older_than: DateTime<Utc>,
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>>;

    /// Remove the control records of one batch of scheduled invocations older
    /// than `max_age_secs`. Returns the IDs removed.
    ///
    /// Control records only, for callers that purge their own state (the
    /// Pynenc bridge). Scheduling is the caller's statement that the
    /// invocation is done (Pynenc schedules on a final status), so every due
    /// entry is removed. Rustvello's own retention pass, which also removes
    /// state, checks the status again and keeps unfinished invocations.
    async fn run_auto_purge(&self, max_age_secs: u64) -> RustvelloResult<Vec<InvocationId>> {
        let Some(cutoff) = crate::purge::purge_cutoff(max_age_secs) else {
            return Ok(Vec::new());
        };
        let mut purged = Vec::new();
        for invocation_id in self
            .due_for_purge(cutoff, crate::purge::PURGE_BATCH_SIZE)
            .await?
        {
            self.remove_invocation(&invocation_id).await?;
            purged.push(invocation_id);
        }
        Ok(purged)
    }
}

// ===========================================================================
// OrchestratorConcurrency — concurrency control indexing and slot acquisition
// ===========================================================================

/// Most parked runs one wake call routes for one concurrency key.
pub const MAX_WAKES_PER_KEY: usize = 256;

/// A run refused by its task's concurrency limit and parked until a run of
/// the same concurrency key frees its place (`on_concurrency_limit = wait`).
///
/// The record carries what a wake needs without the task's code: the
/// arguments the limit counts, the limit, and the route back to the queue.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParkedInvocation {
    pub invocation_id: InvocationId,
    pub task_id: TaskId,
    /// [`SerializedArguments::cc_key`] of `cc_args`: empty for task-level control.
    pub cc_key: String,
    /// Arguments the concurrency check counts (empty for task-level control).
    pub cc_args: SerializedArguments,
    /// The task's `running_concurrency` when the run was parked.
    pub limit: u32,
    pub queue: String,
    pub priority: f64,
    /// Arrival order: parked runs of one key wake oldest first.
    pub parked_at: DateTime<Utc>,
}

impl ParkedInvocation {
    /// Build a parked record stamped now.
    pub fn new(
        invocation_id: InvocationId,
        task_id: TaskId,
        cc_args: Option<&SerializedArguments>,
        limit: u32,
        queue: impl Into<String>,
        priority: f64,
    ) -> Self {
        let cc_args = cc_args.cloned().unwrap_or_default();
        Self {
            invocation_id,
            task_id,
            cc_key: SerializedArguments::cc_key(Some(&cc_args)),
            cc_args,
            limit,
            queue: queue.into(),
            priority,
            parked_at: Utc::now(),
        }
    }

    pub fn cursor(&self) -> SinceCursor {
        SinceCursor::new(self.parked_at, self.invocation_id.clone())
    }
}

/// How long a place may be held by a run that is not `Pending` or `Running` before
/// [`OrchestratorConcurrency::release_stale_places`] may take it back.
pub const PLACE_GRACE: std::time::Duration = std::time::Duration::from_secs(60);

/// Concurrency control operations.
///
/// Manages the concurrency index that tracks which invocations are currently
/// using concurrency-controlled slots.
#[async_trait]
pub trait OrchestratorConcurrency: Send + Sync {
    /// Check if a new invocation is authorized to run given concurrency constraints.
    ///
    /// Returns `true` if the invocation can proceed, `false` if it should be
    /// held back or rejected. Mirrors pynenc's
    /// `is_candidate_to_run_by_concurrency_control` (checks **Pending + Running**
    /// invocations). Pynenc also has a stricter `is_authorize_to_run_by_concurrency_control`
    /// (Running only, used as a safety-net in `DistributedInvocation.run()`); the Rust
    /// runner replaces that with ownership claims + CC indexing before execution.
    async fn check_running_concurrency(
        &self,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool>;

    /// Index an invocation's arguments for concurrency control tracking.
    ///
    /// Called after creating a new invocation so future CC checks can find it.
    async fn index_for_concurrency_control(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<()>;

    /// Remove an invocation from the concurrency control index.
    ///
    /// Called when an invocation reaches a terminal state.
    async fn remove_from_concurrency_index(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()>;

    /// Atomically check concurrency and index if under the limit.
    ///
    /// Returns `true` if the slot was acquired (invocation indexed),
    /// `false` if the task is already at its concurrency limit.
    ///
    /// The default implementation is a compatibility fallback. Production
    /// backends must override it with one atomic check-and-index operation;
    /// runner correctness relies on the index representing reserved slots.
    #[instrument(skip(self, task_config, cc_args), fields(%invocation_id, %task_id))]
    async fn try_acquire_concurrency_slot(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        if self
            .check_running_concurrency(task_id, task_config, cc_args)
            .await?
        {
            self.index_for_concurrency_control(invocation_id, task_id, cc_args)
                .await?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Give back places lost in a crash, at most `limit`, and return the tasks they
    /// belong to, each once; the caller then wakes parked runs of those tasks. Part
    /// of every maintenance pass.
    ///
    /// Only for backends that give a place back in a step of its own, after the end
    /// of the attempt is saved. The default finds nothing: where both are one
    /// transaction, no place gets lost.
    ///
    /// A place is stale when it was taken or confirmed `held_for` or longer ago, on
    /// the database's clock, and its run then has a final status, is `Retry` or
    /// `ConcurrencyControlled`, or does not exist. The others keep theirs: a run
    /// that is `Registered` or `Rerouted` still has its queue entry and uses its
    /// place when it is delivered, and one in the line of a rate limit
    /// ([`crate::rate`]) keeps it in any status.
    ///
    /// Read the time first, then the status, then remove the place only if it was
    /// not confirmed since (compare its time or a counter). A worker so slow that
    /// [`PLACE_GRACE`] passes between taking the place and `Pending` must confirm
    /// it after `Pending`, with [`Self::try_acquire_concurrency_slot`], which also
    /// renews a place the run has; if that is refused, the run goes back to its
    /// queue. So the limit holds also then.
    async fn release_stale_places(
        &self,
        held_for: std::time::Duration,
        limit: usize,
    ) -> RustvelloResult<Vec<TaskId>> {
        let _ = (held_for, limit);
        Ok(Vec::new())
    }

    /// Park a refused run until a place of its key frees up.
    ///
    /// Idempotent: a run already parked keeps its place in the order. The
    /// caller has already set the run to `ConcurrencyControlled` and removed
    /// it from the broker queue.
    async fn park_invocation(&self, parked: &ParkedInvocation) -> RustvelloResult<()>;

    /// Reserve a free place of `(task_id, cc_key)` for its oldest parked run.
    ///
    /// Drops parked entries whose run is no longer `ConcurrencyControlled`
    /// (cancelled, purged, already woken). When the reservations of the key,
    /// not counting the candidate's own, are under the parked limit, indexes
    /// the candidate (as [`Self::try_acquire_concurrency_slot`] does), removes
    /// it from the parked set and returns it; the caller then sets it to
    /// `Rerouted` and queues it. Returns `None` when nothing is parked or the
    /// key is full.
    async fn wake_next_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Option<ParkedInvocation>>;

    /// Whether a run of this task is parked. Asked after each run of a task with a
    /// limit, so the cost does not depend on how many are.
    async fn has_parked(&self, task_id: &TaskId) -> RustvelloResult<bool>;

    /// One page of the keys that have parked runs, by the task id as text, then the
    /// key. The last line is the cursor. For the sweep.
    async fn parked_keys(
        &self,
        task_id: Option<&TaskId>,
        after: Option<&(TaskId, String)>,
        size: PageSize,
    ) -> RustvelloResult<Page<(TaskId, String), (TaskId, String)>>;

    /// The run of this key that was parked first.
    async fn oldest_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Option<ParkedInvocation>> {
        let page = self
            .list_parked(task_id, cc_key, None, PageSize::new(1))
            .await?;
        Ok(page.items.into_iter().next())
    }

    /// One page of the parked runs of a key, oldest first.
    async fn list_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<ParkedInvocation, SinceCursor>>;

    /// Those of `ids` that are parked, in any order. At most
    /// [`MAX_BATCH_IDS`](crate::page::MAX_BATCH_IDS) ids. The sweep parks the others again.
    ///
    /// The default leaves all of them out. That is right too, and only slower: to park a
    /// run that is parked changes nothing.
    async fn parked_among(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<InvocationId>> {
        let _ = ids;
        Ok(Vec::new())
    }

    /// The limit of a task was raised: give this one to the `most` oldest parked runs of
    /// the key that have a smaller one. Returns how many.
    ///
    /// One bounded statement: it looks only among the `most` oldest of the key. A run with
    /// an equal or larger limit stays as it is.
    async fn raise_parked_limit(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        limit: u32,
        most: usize,
    ) -> RustvelloResult<usize>;

    /// Remove a run from the parked set (cancellation). Returns whether it was parked.
    async fn remove_parked_invocation(&self, invocation_id: &InvocationId)
        -> RustvelloResult<bool>;
}

/// [`OrchestratorConcurrency::wake_next_parked`] for backends without one
/// atomic wake operation: the reservation itself is the backend's atomic
/// [`OrchestratorConcurrency::try_acquire_concurrency_slot`].
///
/// Two wakers may reserve for the same candidate; only one of them moves it
/// out of `ConcurrencyControlled`, so the run is still queued once.
#[allow(clippy::field_reassign_with_default)]
pub async fn reserve_oldest_parked<O>(
    orchestrator: &O,
    task_id: &TaskId,
    cc_key: &str,
) -> RustvelloResult<Option<ParkedInvocation>>
where
    O: OrchestratorConcurrency + OrchestratorStatus + ?Sized,
{
    for _ in 0..MAX_WAKES_PER_KEY {
        let Some(candidate) = orchestrator.oldest_parked(task_id, cc_key).await? else {
            return Ok(None);
        };
        let waiting = matches!(
            orchestrator.get_invocation_status(&candidate.invocation_id).await,
            Ok(record) if record.status == InvocationStatus::ConcurrencyControlled
        );
        if !waiting {
            orchestrator
                .remove_parked_invocation(&candidate.invocation_id)
                .await?;
            continue;
        }
        let mut config = TaskConfig::default();
        config.concurrency_control = ConcurrencyControlType::Task;
        config.running_concurrency = Some(candidate.limit);
        if !orchestrator
            .try_acquire_concurrency_slot(
                &candidate.invocation_id,
                task_id,
                &config,
                Some(&candidate.cc_args),
            )
            .await?
        {
            return Ok(None);
        }
        orchestrator
            .remove_parked_invocation(&candidate.invocation_id)
            .await?;
        return Ok(Some(candidate));
    }
    Ok(None)
}

// ===========================================================================
// OrchestratorBlocking — waiting and release for blocking invocations
// ===========================================================================

/// Most runs one [`OrchestratorBlocking::set_waiting_for_many`] statement records.
pub const MAX_WAITING_BLOCK: usize = 500;

/// Blocking control operations.
///
/// Manages the waiting graph: which invocations are waiting on other
/// invocations to complete before they can proceed.
#[async_trait]
pub trait OrchestratorBlocking: Send + Sync {
    /// Mark that `waiter` is waiting for `waited_on` to complete.
    async fn set_waiting_for(
        &self,
        waiter: &InvocationId,
        waited_on: &InvocationId,
    ) -> RustvelloResult<()>;

    /// Record that `waiter` waits for every one of `waited_on`, with one statement
    /// per [`MAX_WAITING_BLOCK`] of them. Pairs already recorded stay; the order and
    /// repeats do not matter; an empty slice does nothing.
    ///
    /// Not atomic as a whole: the records only give the runs priority.
    async fn set_waiting_for_many(
        &self,
        waiter: &InvocationId,
        waited_on: &[InvocationId],
    ) -> RustvelloResult<()> {
        for id in waited_on {
            self.set_waiting_for(waiter, id).await?;
        }
        Ok(())
    }

    /// Remove everything `waiter` waits for, in one statement. Idempotent. Called
    /// once when an attempt that waited has ended, and when such an attempt is
    /// recovered from a dead worker.
    ///
    /// The default does nothing: the records then stay until the runs waited for
    /// end, which only gives those runs priority.
    async fn clear_waiting(&self, waiter: &InvocationId) -> RustvelloResult<()> {
        let _ = waiter;
        Ok(())
    }

    /// Whether somebody waits for this run.
    async fn has_waiters(&self, waited_on: &InvocationId) -> RustvelloResult<bool>;

    /// One page of the runs that wait for `waited_on`, by id. The last line is the
    /// cursor.
    async fn list_waiters(
        &self,
        waited_on: &InvocationId,
        after: Option<&InvocationId>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationId, InvocationId>>;

    /// Nobody waits for `completed` any more: it has ended. Idempotent.
    async fn clear_waiters(&self, completed: &InvocationId) -> RustvelloResult<()>;
}

// ===========================================================================
// OrchestratorQuery — listing, filtering, pagination
// ===========================================================================

/// Query operations for finding and filtering invocations.
#[async_trait]
pub trait OrchestratorQuery: OrchestratorStatus {
    /// One page of runs, the last submitted first. Runs of the same moment: the larger
    /// id first. A run that changes its status while somebody reads page after page is
    /// neither shown twice nor missed, as long as it fits the filter all the time.
    async fn list_runs(
        &self,
        filter: &RunFilter,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<RunRow, RunCursor>>;

    /// How many runs fit, counted no further than `most`
    /// (usually [`COUNT_MOST`](crate::page::COUNT_MOST)).
    async fn count_runs(&self, filter: &RunFilter, most: u64) -> RustvelloResult<Count>;

    /// The runs in each status, of all tasks or of one, each counted no further than
    /// `most`, in one statement. A status without runs may be left out.
    async fn count_by_status(
        &self,
        task: Option<&TaskId>,
        most: u64,
    ) -> RustvelloResult<Vec<(InvocationStatus, Count)>>;

    /// How many runs are `Running`, for [`crate::gauges`]. It is asked every few
    /// seconds, and there are no more of them than slots. `None`: this store would have
    /// to read every run for it.
    async fn count_running(&self) -> RustvelloResult<Option<usize>> {
        let running = RunFilter {
            statuses: vec![InvocationStatus::Running],
            ..RunFilter::default()
        };
        let count = self.count_runs(&running, 1_000_000).await?;
        Ok(Some(usize::try_from(count.number()).unwrap_or(usize::MAX)))
    }

    /// Filter a set of invocation IDs by status.
    ///
    /// Returns only the invocation IDs whose current status matches any status in the filter.
    /// Mirrors pynenc's `BaseOrchestrator.filter_by_status`.
    #[instrument(skip(self, invocation_ids, statuses), fields(count = invocation_ids.len()))]
    async fn filter_by_status(
        &self,
        invocation_ids: &[InvocationId],
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Vec<InvocationId>> {
        // Default: check each invocation individually
        let mut result = Vec::new();
        for inv_id in invocation_ids {
            if let Ok(record) = self.get_invocation_status(inv_id).await {
                if statuses.contains(&record.status) {
                    result.push(inv_id.clone());
                }
            }
        }
        Ok(result)
    }

    /// Get invocations that are blocking other invocations but are not blocked themselves.
    ///
    /// Returns up to `max_num` invocations that have waiters and are not started
    /// yet (`Registered` or `Rerouted`). One in `Retry` is not among them: its
    /// delay is known only to the queue, which delivers it when it is due.
    /// Mirrors pynenc's `BaseBlockingControl.get_blocking_invocations`.
    async fn get_blocking_invocations(&self, max_num: usize) -> RustvelloResult<Vec<InvocationId>>;

    /// Runs that somebody waits for and that a worker could take: `Registered`,
    /// `Rerouted` or `Retry`, and not waiting for another run themselves. At most
    /// `limit`, in one statement.
    ///
    /// The order is fixed (by id), so that a larger `limit` returns the same runs
    /// and more. The caller checks language, queue and due time: it passes them to
    /// [`Broker::deliver_waited`](crate::broker::Broker::deliver_waited), or takes
    /// by id only those that are not in `Retry`. A run in the line of a rate limit
    /// ([`crate::rate`]) is left out: it comes from its queue when it is called.
    ///
    /// The default is [`Self::get_blocking_invocations`], without those in `Retry`.
    async fn get_waited_for(&self, limit: usize) -> RustvelloResult<Vec<InvocationId>> {
        self.get_blocking_invocations(limit).await
    }

    /// The status of each of `invocation_ids`, in any order; unknown ones are
    /// left out. A waiting body calls this at every poll, so backends answer with
    /// one statement per 500 ids; the default reads one after the other.
    async fn get_invocation_statuses(
        &self,
        invocation_ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, InvocationStatus)>> {
        let mut statuses = Vec::with_capacity(invocation_ids.len());
        for id in invocation_ids {
            match self.get_invocation_status(id).await {
                Ok(record) => statuses.push((id.clone(), record.status)),
                Err(RustvelloError::InvocationNotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(statuses)
    }

    /// The run submitted first among those of a task that are in one of `statuses` (any
    /// status when empty) and, with `cc_args`, were indexed with these arguments. Asked
    /// at each submit of a task with registration control, so the cost does not depend
    /// on how many there are.
    ///
    /// The search and the new submission are two operations, so two callers at the same
    /// moment can both submit. The default returns any of them.
    async fn find_existing(
        &self,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Option<InvocationId>>;
}

/// One page of the turns of the atomic service from all of them: for a store that keeps
/// few.
pub fn page_of_turns(
    turns: impl IntoIterator<Item = AtomicServiceExecution>,
    runner_id: Option<&RunnerId>,
    after: Option<&TurnCursor>,
    size: PageSize,
) -> Page<AtomicServiceExecution, TurnCursor> {
    let turns = turns
        .into_iter()
        .filter(|turn| runner_id.is_none_or(|id| turn.runner_id == id.as_str()));
    let place = |turn: &AtomicServiceExecution| {
        TurnCursor::new(turn.start, RunnerId::from(turn.runner_id.as_str()))
    };
    Page::pick(turns, after, size, Order::NewestFirst, place)
}

// ===========================================================================
// OrchestratorRecovery — heartbeats, stale detection, runner info
// ===========================================================================

/// Recovery and heartbeat operations for distributed runner management.
#[async_trait]
pub trait OrchestratorRecovery: Send + Sync {
    /// Register a heartbeat for a runner, indicating it is still alive.
    ///
    /// `can_run_atomic_service` marks whether this runner is eligible to run
    /// shared atomic services (recovery, triggers). Parent/main runners
    /// typically pass `true`; child workers pass `false`.
    async fn register_heartbeat(
        &self,
        runner_id: &RunnerId,
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()>;

    /// One sign of life for a worker and all its slots, `can_run_atomic_service` as in
    /// [`Self::register_heartbeat`] for all of them: one statement.
    async fn register_heartbeats(
        &self,
        runner_ids: &[RunnerId],
        can_run_atomic_service: bool,
    ) -> RustvelloResult<()> {
        for runner_id in runner_ids {
            self.register_heartbeat(runner_id, can_run_atomic_service)
                .await?;
        }
        Ok(())
    }

    /// Goodbye at an orderly stop: the signs of life of these runners are removed, and
    /// the turns they hold ([`Self::take_turn`]) are free at once. Idempotent.
    ///
    /// The default does nothing: they are then forgotten when their time is over.
    async fn leave(&self, runner_ids: &[RunnerId]) -> RustvelloResult<()> {
        let _ = runner_ids;
        Ok(())
    }

    /// Forget runners without a sign of life for `older` that no stored run names, with
    /// their contexts where this store has them too; at most `most`, the oldest first.
    /// Returns how many. Part of every maintenance pass.
    ///
    /// The default forgets nobody.
    async fn forget_runners(
        &self,
        older: std::time::Duration,
        most: usize,
    ) -> RustvelloResult<usize> {
        let _ = (older, most);
        Ok(0)
    }

    /// "I do `service` for `hold`, unless somebody else holds it." One row per service,
    /// checked and written in one step, on the store's clock. Asking again while
    /// holding it makes it longer, counted from now. Returns whether `runner_id` has
    /// the turn now.
    async fn take_turn(
        &self,
        service: &str,
        runner_id: &RunnerId,
        hold: std::time::Duration,
    ) -> RustvelloResult<bool>;

    /// One page of the runs that need a recovery, those longest in their status first:
    ///
    /// - `Pending`, `PendingRecovery` and `RunningRecovery`: in this status for more
    ///   than `older`;
    /// - `Running`: the last sign of life of the runner that has it is older than
    ///   `older`, or there is none and the run is `Running` for that long.
    ///
    /// The answer is a hint: whoever recovers a run looks again in the same step as the
    /// change.
    async fn stale_runs(
        &self,
        status: InvocationStatus,
        older: std::time::Duration,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<StaleRun, SinceCursor>>;

    /// One page of the runners with a recent sign of life, by id. The last id is the
    /// cursor.
    async fn list_active_runners(
        &self,
        filter: &ActiveRunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ActiveRunnerInfo, RunnerId>>;

    /// The last sign of life of each of these workers and slots, in any order, however old
    /// it is. Who has no record is left out. At most
    /// [`MAX_BATCH_IDS`](crate::page::MAX_BATCH_IDS) ids. The cost does not depend on how
    /// many others there are.
    async fn signs_of_life(
        &self,
        runner_ids: &[RunnerId],
    ) -> RustvelloResult<Vec<ActiveRunnerInfo>>;

    /// How many runners gave a heartbeat within `timeout_seconds`, without the
    /// workers inside them, for [`crate::gauges`]. It counts; it does not load them.
    /// `None`, the default, says that the backend does not keep the two apart.
    async fn count_active_runners(&self, timeout_seconds: u64) -> RustvelloResult<Option<usize>> {
        let _ = timeout_seconds;
        Ok(None)
    }

    // --- Atomic service coordination ---

    /// Record that this runner executed the atomic global service.
    ///
    /// Called by the runner after recovery + trigger evaluation completes.
    async fn record_atomic_service_execution(
        &self,
        runner_id: &RunnerId,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> RustvelloResult<()>;

    /// One page of the turns of the atomic service, of all runners or of one, the last
    /// one first.
    async fn service_turns(
        &self,
        runner_id: Option<&RunnerId>,
        after: Option<&TurnCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<AtomicServiceExecution, TurnCursor>>;
}
