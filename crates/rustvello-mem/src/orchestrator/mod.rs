mod blocking;
mod concurrency;
mod intents;
mod query;
mod rate;
mod recovery;
mod status;

#[cfg(test)]
mod tests;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;

use chrono::{DateTime, Utc};

use rustvello_core::orchestrator::{AtomicServiceExecution, ParkedInvocation};
use rustvello_core::page::RunCursor;
use rustvello_core::queue_intent::QueueIntent;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

/// A run in one of these can be taken by a worker.
pub(crate) const NOT_STARTED: [InvocationStatus; 3] = [
    InvocationStatus::Registered,
    InvocationStatus::Rerouted,
    InvocationStatus::Retry,
];

/// In-memory orchestrator implementation.
///
/// Manages invocation lifecycle with atomic status transitions.
/// All state is held in process memory.
pub struct OrchestratorState {
    pub invocations: HashMap<Arc<str>, InvocationDTO>,
    pub status_records: HashMap<Arc<str>, InvocationStatusRecord>,
    /// Every run of `invocations`, in the order in which they were submitted.
    pub(crate) by_submit: BTreeSet<RunCursor>,
    /// task_id string -> set of invocation_id strings
    pub(crate) task_invocations: HashMap<String, HashSet<Arc<str>>>,
    /// call_id string -> set of invocation_id strings
    pub(crate) call_invocations: HashMap<String, HashSet<Arc<str>>>,
    /// waiter_id -> set of waited_on_ids. No set in here or in `waiters` is empty.
    pub(crate) waiting_for: HashMap<Arc<str>, HashSet<Arc<str>>>,
    /// waited_on_id -> set of waiter_ids
    pub(crate) waiters: HashMap<Arc<str>, HashSet<Arc<str>>>,
    /// Concurrency control index: (task_id, arg_key, arg_value) -> set of invocation_ids
    /// Each argument pair is indexed individually (matching pynenc's per-pair design).
    pub(crate) cc_index: HashMap<(String, String, String), HashSet<Arc<str>>>,
    /// Reverse lookup: invocation_id -> list of (task_id, arg_key, arg_value) tuples
    pub(crate) cc_reverse: HashMap<Arc<str>, Vec<(String, String, String)>>,
    /// Retry counters: invocation_id -> retry count
    pub(crate) retries: HashMap<Arc<str>, u32>,
    /// Runner heartbeats: runner_id -> last heartbeat time
    pub(crate) heartbeats: HashMap<Arc<str>, DateTime<Utc>>,
    /// Runner creation times: runner_id -> first seen time
    pub(crate) runner_created: HashMap<Arc<str>, DateTime<Utc>>,
    /// Atomic service eligibility per runner
    pub(crate) runner_atomic_eligible: HashMap<Arc<str>, bool>,
    /// Last atomic service execution start time per runner
    pub(crate) runner_last_service_start: HashMap<Arc<str>, DateTime<Utc>>,
    /// Last atomic service execution end time per runner
    pub(crate) runner_last_service_end: HashMap<Arc<str>, DateTime<Utc>>,
    /// Who has the turn of each service, and until when.
    pub(crate) turns: HashMap<String, (Arc<str>, Instant)>,
    /// Full atomic service execution timeline (up to 200 most recent)
    pub(crate) atomic_timeline: Vec<AtomicServiceExecution>,
    /// Auto-purge schedule: invocation_id -> scheduled_at timestamp
    pub(crate) auto_purge_queue: HashMap<Arc<str>, DateTime<Utc>>,
    /// Parked runs per (task, concurrency key), oldest first.
    pub(crate) parked: HashMap<(TaskId, String), Vec<ParkedInvocation>>,
    /// Reverse lookup: parked invocation_id -> its (task, concurrency key).
    pub(crate) parked_by_id: HashMap<Arc<str>, (TaskId, String)>,
    /// The same schedule ordered by time, so a purge pass reads only due entries.
    pub(crate) auto_purge_by_time: BTreeSet<(DateTime<Utc>, Arc<str>)>,
    /// Rate limits and the runs in their lines.
    pub(crate) rates: rate::RateLines,
    /// Notes of runs about to be queued.
    pub(crate) intents: HashMap<Arc<str>, QueueIntent>,
}

/// Remove `member` from the set of `key`, and the set with its last member.
fn remove_edge(edges: &mut HashMap<Arc<str>, HashSet<Arc<str>>>, key: &str, member: &str) {
    if let Some(members) = edges.get_mut(key) {
        members.remove(member);
        if members.is_empty() {
            edges.remove(key);
        }
    }
}

impl OrchestratorState {
    /// Whether a worker should take this run before others: somebody waits for it, it
    /// has one of `statuses`, waits for nothing itself and is in no line of a rate limit.
    pub(crate) fn is_waited_for(&self, id: &str, statuses: &[InvocationStatus]) -> bool {
        self.waiters.contains_key(id)
            && !self.waiting_for.contains_key(id)
            && !self.rates.has(id)
            && self
                .status_records
                .get(id)
                .is_some_and(|record| statuses.contains(&record.status))
    }

    /// Everything the store knows of a runner by its signs of life.
    pub(crate) fn forget_runner(&mut self, runner_id: &str) {
        self.heartbeats.remove(runner_id);
        self.runner_created.remove(runner_id);
        self.runner_atomic_eligible.remove(runner_id);
        self.runner_last_service_start.remove(runner_id);
        self.runner_last_service_end.remove(runner_id);
        self.turns.retain(|_, (holder, _)| **holder != *runner_id);
    }

    pub(crate) fn add_waiting(&mut self, waiter: &Arc<str>, waited_on: &InvocationId) {
        let waited_on: Arc<str> = Arc::from(waited_on.as_str());
        self.waiters
            .entry(Arc::clone(&waited_on))
            .or_default()
            .insert(Arc::clone(waiter));
        self.waiting_for
            .entry(Arc::clone(waiter))
            .or_default()
            .insert(waited_on);
    }

    /// Remove everything `waiter` waits for.
    pub(crate) fn clear_waiting(&mut self, waiter: &str) {
        for waited_on in self.waiting_for.remove(waiter).unwrap_or_default() {
            remove_edge(&mut self.waiters, &waited_on, waiter);
        }
    }

    /// Remove everyone who waits for `waited_on`; returns them.
    pub(crate) fn release_waiters(&mut self, waited_on: &str) -> HashSet<Arc<str>> {
        let waiters = self.waiters.remove(waited_on).unwrap_or_default();
        for waiter in &waiters {
            remove_edge(&mut self.waiting_for, waiter, waited_on);
        }
        waiters
    }

    /// Remove one run from the parked set; returns whether it was parked.
    pub(crate) fn unpark(&mut self, invocation_id: &str) -> bool {
        let Some(key) = self.parked_by_id.remove(invocation_id) else {
            return false;
        };
        if let Some(entries) = self.parked.get_mut(&key) {
            entries.retain(|p| p.invocation_id.as_str() != invocation_id);
            if entries.is_empty() {
                self.parked.remove(&key);
            }
        }
        true
    }

    /// Remove one invocation from the purge schedule.
    pub(crate) fn unschedule_purge(&mut self, invocation_id: &str) {
        if let Some(at) = self.auto_purge_queue.remove(invocation_id) {
            self.auto_purge_by_time
                .remove(&(at, Arc::from(invocation_id)));
        }
    }
}

pub struct MemOrchestrator {
    /// Internal state. Use query/mutation methods instead of direct access.
    /// Shared with the rate limit store.
    pub(crate) state: Arc<Mutex<OrchestratorState>>,
    /// Told after every run that ends or is removed.
    pub(crate) ended: Notify,
}

impl MemOrchestrator {
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(OrchestratorState {
                invocations: HashMap::with_capacity(64),
                status_records: HashMap::with_capacity(64),
                by_submit: BTreeSet::new(),
                task_invocations: HashMap::with_capacity(8),
                call_invocations: HashMap::with_capacity(64),
                waiting_for: HashMap::new(),
                waiters: HashMap::new(),
                cc_index: HashMap::with_capacity(64),
                cc_reverse: HashMap::with_capacity(64),
                retries: HashMap::new(),
                heartbeats: HashMap::with_capacity(4),
                runner_created: HashMap::with_capacity(4),
                runner_atomic_eligible: HashMap::with_capacity(4),
                runner_last_service_start: HashMap::with_capacity(4),
                runner_last_service_end: HashMap::with_capacity(4),
                turns: HashMap::new(),
                atomic_timeline: Vec::new(),
                auto_purge_queue: HashMap::new(),
                parked: HashMap::new(),
                parked_by_id: HashMap::new(),
                auto_purge_by_time: BTreeSet::new(),
                rates: rate::RateLines::default(),
                intents: HashMap::new(),
            })),
            ended: Notify::new(),
        }
    }
}

impl Default for MemOrchestrator {
    fn default() -> Self {
        Self::new()
    }
}

impl MemOrchestrator {
    /// Backdate the status record timestamp for a given invocation.
    ///
    /// Used in integration tests to simulate stale invocations for recovery
    /// testing. Not intended for use in production code.
    pub async fn backdate_status_for_testing(
        &self,
        inv_id: &InvocationId,
        offset: chrono::Duration,
    ) {
        let mut state = self.state.lock().await;
        if let Some(record) = state.status_records.get_mut(inv_id.as_str()) {
            record.timestamp = chrono::Utc::now() - offset;
        }
    }
}
