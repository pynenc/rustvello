use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::task::Poll;

use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use async_trait::async_trait;
use tracing::instrument;

use rustvello_core::broker::{
    validate_routing, Broker, DeliveredRun, Delivery, WorkWants, DEFAULT_QUEUE,
};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::orchestrator::{MemOrchestrator, OrchestratorState, NOT_STARTED};
use crate::state_backend::{BackendState, MemStateBackend};

/// In-memory broker with a global queue and per-task queues.
///
/// Not suitable for production — all data is lost on process exit.
/// Useful for unit tests and local development.
///
/// # Queue semantics
///
/// - [`route_invocation`]: pushes to the global queue (task ID unknown at call site).
/// - [`route_invocation_for_task`]: pushes to a task-specific queue; used by callers
///   that know the task ID (e.g. `RustvelloApp::submit_call`).
/// - [`retrieve_invocation`] with `None`: drains the global queue first, then falls
///   back to any non-empty task queue (round-robin); ensures that invocations routed
///   via the task-aware path are also visible to runners that poll without a filter.
/// - [`retrieve_invocation`] with `Some(task_id)`: drains only the task-specific queue.
///
/// # Notify-based wakeup
///
/// Workers can call [`wait_for_work`] instead of polling with sleep: each queue has
/// a bell per language. A run that comes wakes one of the workers that can take it.
///
/// # Beside the other two stores
///
/// [`MemBroker::beside`] also looks into them: [`next_delivery`] then hands out the
/// runs somebody waits for first, each with its call.
///
/// [`next_delivery`]: Broker::next_delivery
pub struct MemBroker {
    queue: Mutex<Queue>,
    stores: Option<Stores>,
}

struct Stores {
    control: Arc<Mutex<OrchestratorState>>,
    runs: Arc<Mutex<BackendState>>,
}

#[derive(Clone)]
struct QueuedInvocation {
    invocation_id: InvocationId,
    task_id: Option<TaskId>,
    queue_name: String,
    priority: f64,
    queued_at: Instant,
    /// Delayed delivery: invisible to retrieval until this instant.
    not_before: Option<Instant>,
}

impl QueuedInvocation {
    fn is_due(&self, now: Instant) -> bool {
        self.not_before.is_none_or(|at| at <= now)
    }

    /// An entry without a task is Rust work.
    fn language(&self) -> TaskLanguage {
        self.task_id
            .as_ref()
            .map_or(TaskLanguage::Rust, TaskId::language)
    }

    fn is_for(&self, language: TaskLanguage) -> bool {
        self.language() == language
    }
}

/// The entries by age. Those of one run are found without reading the others.
#[derive(Default)]
struct Queue {
    entries: BTreeMap<u64, QueuedInvocation>,
    by_invocation: HashMap<InvocationId, Vec<u64>>,
    next: u64,
    /// Those that a worker has ever listened to.
    bells: HashMap<(TaskLanguage, String), Arc<Notify>>,
}

impl Queue {
    fn push(&mut self, item: QueuedInvocation) {
        if let Some(bell) = self.bells.get(&(item.language(), item.queue_name.clone())) {
            match item.not_before {
                None => bell.notify_one(),
                // No bell rings when its time comes: all set their clocks to it.
                Some(_) => bell.notify_waiters(),
            }
        }
        self.by_invocation
            .entry(item.invocation_id.clone())
            .or_default()
            .push(self.next);
        self.entries.insert(self.next, item);
        self.next += 1;
    }

    fn bells_of(&mut self, wants: &WorkWants<'_>) -> Vec<Arc<Notify>> {
        let mut bells = Vec::with_capacity(wants.queues.len());
        for name in wants.queues {
            let bell = self.bells.entry((wants.language, name.clone()));
            bells.push(Arc::clone(bell.or_default()));
        }
        bells
    }

    /// When the first entry that fits can be taken; a time that is over: now.
    fn first_due(&self, wants: &WorkWants<'_>) -> Option<Instant> {
        let now = Instant::now();
        let mut first: Option<Instant> = None;
        for item in self.entries.values() {
            if !item.is_for(wants.language) || !wants.queues.contains(&item.queue_name) {
                continue;
            }
            match item.not_before.filter(|at| *at > now) {
                None => return Some(now),
                Some(at) => first = Some(first.map_or(at, |first| first.min(at))),
            }
        }
        first
    }

    fn remove(&mut self, entry: u64) -> Option<InvocationId> {
        let id = self.entries.remove(&entry)?.invocation_id;
        if let Some(entries) = self.by_invocation.get_mut(&id) {
            entries.retain(|other| *other != entry);
            if entries.is_empty() {
                self.by_invocation.remove(&id);
            }
        }
        Some(id)
    }

    /// Take the first due entry that `fits`, by priority, then age.
    fn take(&mut self, fits: impl Fn(&QueuedInvocation) -> bool) -> Option<InvocationId> {
        let entry = first(self.entries.iter().map(|(at, item)| (*at, item)), fits)?;
        self.remove(entry)
    }

    /// The same, among the entries of `ids`.
    fn take_one_of(
        &mut self,
        ids: &[InvocationId],
        fits: impl Fn(&QueuedInvocation) -> bool,
    ) -> Option<InvocationId> {
        let entries = ids
            .iter()
            .filter_map(|id| self.by_invocation.get(id))
            .flatten()
            .filter_map(|at| Some((*at, self.entries.get(at)?)));
        let entry = first(entries, fits)?;
        self.remove(entry)
    }
}

fn first<'a>(
    entries: impl Iterator<Item = (u64, &'a QueuedInvocation)>,
    fits: impl Fn(&QueuedInvocation) -> bool,
) -> Option<u64> {
    let now = Instant::now();
    entries
        .filter(|(_, item)| item.is_due(now) && fits(item))
        .max_by(|(left_at, left), (right_at, right)| {
            left.priority
                .total_cmp(&right.priority)
                .then_with(|| right_at.cmp(left_at))
        })
        .map(|(at, _)| at)
}

impl MemBroker {
    pub fn new() -> Self {
        Self {
            queue: Mutex::new(Queue::default()),
            stores: None,
        }
    }

    /// The queue of these two stores.
    pub fn beside(control: &MemOrchestrator, runs: &MemStateBackend) -> Self {
        Self {
            queue: Mutex::new(Queue::default()),
            stores: Some(Stores {
                control: Arc::clone(&control.state),
                runs: Arc::clone(&runs.state),
            }),
        }
    }
}

impl Default for MemBroker {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Broker for MemBroker {
    fn backend_name(&self) -> &'static str {
        "In-Memory"
    }

    #[instrument(skip(self), fields(%invocation_id, queue = queue_name, priority))]
    async fn route_invocation_with_options(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
    ) -> RustvelloResult<()> {
        validate_routing(queue_name, priority)?;
        self.queue.lock().await.push(QueuedInvocation {
            invocation_id: invocation_id.clone(),
            task_id: task_id.cloned(),
            queue_name: queue_name.to_owned(),
            priority,
            queued_at: Instant::now(),
            not_before: None,
        });
        Ok(())
    }

    /// Delayed entries live in the same process-local queue: they survive a
    /// worker (runner) restart inside the process, not a process exit.
    fn supports_delayed_delivery(&self) -> bool {
        true
    }

    async fn route_invocation_after(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
        delay: std::time::Duration,
    ) -> RustvelloResult<()> {
        validate_routing(queue_name, priority)?;
        self.queue.lock().await.push(QueuedInvocation {
            invocation_id: invocation_id.clone(),
            task_id: task_id.cloned(),
            queue_name: queue_name.to_owned(),
            priority,
            queued_at: Instant::now(),
            not_before: Some(Instant::now() + delay),
        });
        Ok(())
    }

    async fn route_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        self.route_invocation_with_options(invocation_id, None, DEFAULT_QUEUE, 0.0)
            .await
    }

    async fn route_invocation_for_task(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
    ) -> RustvelloResult<()> {
        self.route_invocation_with_options(invocation_id, Some(task_id), DEFAULT_QUEUE, 0.0)
            .await
    }

    async fn retrieve_invocation_from_queue(
        &self,
        queue_name: &str,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        validate_routing(queue_name, 0.0)?;
        Ok(self.queue.lock().await.take(|item| {
            item.queue_name == queue_name
                && task_id.is_none_or(|task_id| item.task_id.as_ref() == Some(task_id))
        }))
    }

    async fn retrieve_invocation(
        &self,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.retrieve_invocation_from_queue(DEFAULT_QUEUE, task_id)
            .await
    }

    async fn retrieve_invocation_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<InvocationId>> {
        validate_routing(queue_name, 0.0)?;
        Ok(self
            .queue
            .lock()
            .await
            .take(|item| item.queue_name == queue_name && item.is_for(language)))
    }

    fn picks_next(&self) -> bool {
        self.stores.is_some()
    }

    async fn next_delivery(
        &self,
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        let Some(stores) = &self.stores else {
            return Err(RustvelloError::NotSupported {
                backend: self.backend_name().to_owned(),
                method: "next_delivery".to_owned(),
            });
        };
        for queue_name in queues {
            validate_routing(queue_name, 0.0)?;
        }
        let taken = {
            // Both at once, and only here, so nobody can hold them the other way round.
            let control = stores.control.lock().await;
            let mut queue = self.queue.lock().await;
            let waited = if control.waiters.is_empty() {
                None
            } else {
                queue.take(|item| {
                    item.is_for(language)
                        && queues.contains(&item.queue_name)
                        && control.is_waited_for(item.invocation_id.as_str(), &NOT_STARTED)
                })
            };
            let id = waited.or_else(|| {
                queues.iter().find_map(|name| {
                    queue.take(|item| item.queue_name == *name && item.is_for(language))
                })
            });
            id.map(|id| {
                let retries = control.retries.get(id.as_str()).copied().unwrap_or(0);
                (id, retries)
            })
        };
        let Some((id, retries)) = taken else {
            return Ok(None);
        };
        let run = stores.runs.lock().await.run_with_call(&id);
        let delivery = Delivery::new(id, None);
        Ok(Some(match run {
            Some((invocation, call)) => delivery.with_run(DeliveredRun {
                invocation,
                call,
                retries,
            }),
            None => delivery,
        }))
    }

    fn delivers_waited(&self) -> bool {
        true
    }

    async fn deliver_waited(
        &self,
        ids: &[InvocationId],
        language: TaskLanguage,
        queues: &[String],
    ) -> RustvelloResult<Option<Delivery>> {
        for queue_name in queues {
            validate_routing(queue_name, 0.0)?;
        }
        let taken = self.queue.lock().await.take_one_of(ids, |item| {
            queues.contains(&item.queue_name) && item.is_for(language)
        });
        Ok(taken.map(|id| Delivery::new(id, None)))
    }

    async fn retrieve_invocation_for_language(
        &self,
        language: TaskLanguage,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.retrieve_invocation_for_language_from_queue(language, DEFAULT_QUEUE)
            .await
    }

    async fn count_invocations_in_queues(
        &self,
        queue_names: &[String],
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<usize> {
        for queue_name in queue_names {
            validate_routing(queue_name, 0.0)?;
        }
        let queue = self.queue.lock().await;
        let now = Instant::now();
        Ok(queue
            .entries
            .values()
            .filter(|item| {
                item.is_due(now)
                    && (queue_names.is_empty() || queue_names.contains(&item.queue_name))
                    && task_id.is_none_or(|task_id| item.task_id.as_ref() == Some(task_id))
            })
            .count())
    }

    async fn count_invocations(&self, task_id: Option<&TaskId>) -> RustvelloResult<usize> {
        self.count_invocations_in_queues(&[], task_id).await
    }

    /// A delayed run waits from the moment it is due.
    async fn oldest_waiting(
        &self,
        queue_name: &str,
    ) -> RustvelloResult<Option<std::time::Duration>> {
        let queue = self.queue.lock().await;
        let now = Instant::now();
        let since = queue
            .entries
            .values()
            .filter(|item| item.is_due(now) && item.queue_name == queue_name)
            .map(|item| item.not_before.unwrap_or(item.queued_at))
            .min();
        let oldest = since.map_or(std::time::Duration::ZERO, |at| now - at);
        Ok(Some(oldest))
    }

    async fn forget_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let mut queue = self.queue.lock().await;
        for entry in queue
            .by_invocation
            .remove(invocation_id)
            .unwrap_or_default()
        {
            queue.entries.remove(&entry);
        }
        Ok(())
    }

    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()> {
        let mut queue = self.queue.lock().await;
        let purged: Vec<u64> = queue
            .entries
            .iter()
            .filter(|(_, item)| task_id.is_none_or(|id| item.task_id.as_ref() == Some(id)))
            .map(|(entry, _)| *entry)
            .collect();
        for entry in purged {
            queue.remove(entry);
        }
        Ok(())
    }

    fn tells_of_work(&self) -> bool {
        true
    }

    async fn wait_for_work(&self, wants: &WorkWants<'_>, cancel: &CancellationToken) -> bool {
        let bells = self.queue.lock().await.bells_of(wants);
        loop {
            // Listen first, then look: no run falls between the two.
            let mut rings: Vec<_> = bells.iter().map(|bell| Box::pin(bell.notified())).collect();
            let first = self.queue.lock().await.first_due(wants);
            if first.is_some_and(|at| at <= Instant::now()) {
                return !cancel.is_cancelled();
            }
            let due = async {
                match first {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            // A ring that is heard and not used goes on to another worker when it is
            // dropped: `Notify` does that.
            let rung = std::future::poll_fn(|cx| {
                if rings
                    .iter_mut()
                    .any(|ring| ring.as_mut().poll(cx).is_ready())
                {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            });
            tokio::select! {
                () = cancel.cancelled() => return false,
                () = due => return true,
                () = rung => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn default_queue() -> [String; 1] {
        [DEFAULT_QUEUE.to_owned()]
    }

    fn rust(queues: &[String]) -> WorkWants<'_> {
        WorkWants {
            language: TaskLanguage::Rust,
            queues,
        }
    }

    /// Polls each of these once, and tells which have an answer.
    async fn answered<F: Future<Output = bool>>(waits: &mut [std::pin::Pin<Box<F>>]) -> Vec<bool> {
        std::future::poll_fn(|cx| {
            let answers = waits
                .iter_mut()
                .map(|wait| wait.as_mut().poll(cx).is_ready());
            Poll::Ready(answers.collect())
        })
        .await
    }

    /// One run wakes one worker, and no worker of another queue or language.
    #[tokio::test]
    async fn a_run_wakes_one_worker_that_can_take_it() {
        let broker = MemBroker::new();
        let cancel = CancellationToken::new();
        let (default, mail) = (default_queue(), ["mail".to_owned()]);
        let python = WorkWants {
            language: TaskLanguage::Python,
            queues: &default,
        };
        let wants = [rust(&mail), python, rust(&default), rust(&default)];
        let mut waits: Vec<_> = wants
            .iter()
            .map(|wants| Box::pin(broker.wait_for_work(wants, &cancel)))
            .collect();
        assert_eq!(answered(&mut waits).await, [false; 4]);

        broker.route_invocation(&InvocationId::new()).await.unwrap();
        assert_eq!(answered(&mut waits).await, [false, false, true, false]);
    }

    /// A worker that gives up at the moment its bell rings does not take the ring with it.
    #[tokio::test]
    async fn a_ring_nobody_used_wakes_the_next_worker() {
        let broker = MemBroker::new();
        let cancel = CancellationToken::new();
        let queues = default_queue();
        let wants = rust(&queues);
        let wait = || Box::pin(broker.wait_for_work(&wants, &cancel));
        let mut waits = vec![wait(), wait()];
        assert_eq!(answered(&mut waits).await, [false, false]);
        broker.route_invocation(&InvocationId::new()).await.unwrap();
        drop(waits.remove(0));
        assert_eq!(answered(&mut waits).await, [true]);
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_ends_only_for_work_that_is_still_there() {
        let broker = MemBroker::new();
        let cancel = CancellationToken::new();
        let queues = default_queue();
        let wants = rust(&queues);
        let wait = |time| tokio::time::timeout(time, broker.wait_for_work(&wants, &cancel));
        broker.route_invocation(&InvocationId::new()).await.unwrap();
        assert_eq!(wait(Duration::ZERO).await, Ok(true), "came before the wait");
        broker.retrieve_invocation(None).await.unwrap().unwrap();
        assert!(wait(Duration::from_secs(60)).await.is_err(), "taken");
        cancel.cancel();
        assert_eq!(wait(Duration::from_secs(60)).await, Ok(false));
    }

    #[tokio::test(start_paused = true)]
    async fn the_oldest_waiting_run_is_measured_from_when_it_is_due() {
        let seconds = std::time::Duration::from_secs;
        let broker = MemBroker::new();
        let oldest = || async { broker.oldest_waiting(DEFAULT_QUEUE).await.unwrap() };
        assert_eq!(oldest().await, Some(seconds(0)));

        broker
            .route_invocation_after(&InvocationId::new(), None, DEFAULT_QUEUE, 0.0, seconds(30))
            .await
            .unwrap();
        broker
            .route_invocation_with_options(&InvocationId::new(), None, "mail", 0.0)
            .await
            .unwrap();
        tokio::time::advance(seconds(20)).await;
        assert_eq!(oldest().await, Some(seconds(0)), "not due, or elsewhere");
        broker.route_invocation(&InvocationId::new()).await.unwrap();
        tokio::time::advance(seconds(15)).await;
        assert_eq!(oldest().await, Some(seconds(15)));
        broker.purge(None).await.unwrap();
        assert_eq!(oldest().await, Some(seconds(0)));
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_delivery_is_invisible_until_due_and_delivered_once() {
        let broker = MemBroker::new();
        assert!(broker.supports_delayed_delivery());
        let id = InvocationId::new();
        let task = TaskId::new("mem", "delayed");
        broker
            .route_invocation_after(
                &id,
                Some(&task),
                DEFAULT_QUEUE,
                0.0,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
        assert_eq!(broker.count_invocations(None).await.unwrap(), 0);

        // wait_for_work wakes at the due time without any new routing.
        let cancel = CancellationToken::new();
        let start = Instant::now();
        assert!(broker.wait_for_work(&rust(&default_queue()), &cancel).await);
        assert!(start.elapsed() >= std::time::Duration::from_secs(5));

        assert_eq!(
            broker
                .retrieve_invocation_for_language(TaskLanguage::Rust)
                .await
                .unwrap(),
            Some(id)
        );
        assert_eq!(broker.retrieve_invocation(None).await.unwrap(), None);
    }
}
