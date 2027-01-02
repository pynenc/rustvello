//! Invocation dispatch and concurrency admission.
//!
//! Runs that somebody waits for go first. They come from their queue entry too
//! ([`Broker::deliver_waited`](rustvello_core::broker::Broker::deliver_waited)),
//! so a wrong queue, a delay and a lease count for them as for any other run. A
//! broker that cannot pick one entry has them taken by their id, and only while no
//! worker has started them.
//!
//! A store that has its queue at hand picks the next run itself, waited for or not, and
//! hands out the run with it
//! ([`Broker::next_delivery`](rustvello_core::broker::Broker::next_delivery)): one call
//! in place of six. If it can do that for many at once, the slots of this process ask
//! together: see `fetching.rs`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use rustvello_core::broker::{DeliveredRun, Delivery, MAX_WAITED_IDS};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::failpoints;
use rustvello_core::orchestrator::{claim_refused, require_not_started, PLACE_GRACE};
use rustvello_core::rate::RateRequest;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::{AppConfig, QueueSelectionStrategy, TaskConfig};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use super::{rate, Orchestrator};
use crate::task_catalog::TaskCatalog;

/// Waited-for runs a claim asks for first. While the answer is full and this
/// worker can take none of them, it asks for [`WAITED_GROWTH`] times more.
pub(super) const WAITED_FIRST: usize = 64;
const WAITED_GROWTH: usize = 16;
/// Where the growth ends. The runs beyond are found when their turn comes in
/// their queue.
const MAX_WAITED: usize = WAITED_FIRST * WAITED_GROWTH * WAITED_GROWTH;
/// The same for runs taken by id, which cost one read each.
const MAX_WAITED_BY_ID: usize = WAITED_FIRST * WAITED_GROWTH;
/// How long this process does not repeat a costly look that found nothing.
const WAITED_LOOK_PAUSE: Duration = Duration::from_secs(1);
/// Refused runs after which a look ends, so that other idle slots can help.
const MAX_REFUSED: usize = 8;
static NEXT_QUEUE_INDEX: AtomicUsize = AtomicUsize::new(0);

/// An invocation admitted for a worker, which still has to take it.
pub(crate) struct Candidate {
    pub invocation_id: InvocationId,
    /// Offered because somebody waits for it, not delivered by its queue.
    pub skips_queue: bool,
    /// The queue entry it was delivered as, on backends that tell.
    pub entry: Option<i64>,
    /// The run itself, if its queue handed it out too.
    pub run: Option<Box<DeliveredRun>>,
    /// It may only be taken while no worker has started it. Set for one that
    /// skips its queue, and for a queue entry seen before its first start:
    /// neither may start a retry, which has an entry of its own.
    pub not_started: bool,
    /// The place it got under a concurrency limit.
    pub place: Option<Box<HeldPlace>>,
    /// The rate limit of its task, which decides when the worker takes it.
    pub rate: Option<Box<RateRequest>>,
}

/// What one look for work brought.
pub(crate) enum Look {
    Run(Candidate),
    /// The queues have nothing that this worker may take.
    Nothing,
    /// Only runs whose limit is reached. They have left their queue, and behind them there
    /// may be others that can start: look again at once.
    OnlyRefused,
}

/// A concurrency place, with what is needed to ask for it again.
pub(crate) struct HeldPlace {
    /// Just before the place was asked for, so never later than the backend's time.
    pub(super) asked_at: Instant,
    task_id: TaskId,
    config: TaskConfig,
    cc_arguments: Option<SerializedArguments>,
}

/// What a run got from the limits of its task, for its [`Candidate`].
#[derive(Default)]
struct Admitted {
    place: Option<Box<HeldPlace>>,
    rate: Option<Box<RateRequest>>,
}

/// Whether the concurrency limit of its task lets a run start.
enum Admission {
    Admitted(Admitted),
    /// Not now. The run is dropped, parked, or somebody else has it.
    Refused,
}

/// When this process last looked at many waited-for runs and could take none.
#[derive(Default)]
pub(super) struct WaitedLook(Mutex<Option<Instant>>);

impl WaitedLook {
    fn is_resting(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some_and(|last| last.elapsed() < WAITED_LOOK_PAUSE)
    }

    fn rest(&self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
    }
}

impl Orchestrator {
    /// [`Self::look_for_run`] past all runs whose limit is reached, until `has_to_stop`. It
    /// ends, because each of them leaves its queue, but there can be thousands.
    pub(crate) async fn claim_next(
        &self,
        config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_language: TaskLanguage,
        has_to_stop: impl Fn() -> bool,
    ) -> RustvelloResult<Option<Candidate>> {
        loop {
            let look = self.look_for_run(config, task_catalog, runner_language);
            match look.await? {
                Look::Run(candidate) => return Ok(Some(candidate)),
                Look::Nothing => return Ok(None),
                Look::OnlyRefused if has_to_stop() => return Ok(None),
                Look::OnlyRefused => {}
            }
        }
    }

    /// Claim an invocation eligible for this runner's immutable language: one
    /// that somebody waits for, else the next of the queues.
    ///
    /// The broker lookup, concurrency admission, rejection, and rerouting are
    /// one orchestration use case. The returned invocation is admitted but is
    /// not owned until the worker performs its atomic Pending transition.
    pub(crate) async fn look_for_run(
        &self,
        config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_language: TaskLanguage,
    ) -> RustvelloResult<Look> {
        if !self.backends.broker.picks_next() {
            let waited = self
                .claim_waited_by_any(config, task_catalog, runner_language)
                .await?;
            if let Some(candidate) = waited {
                return Ok(Look::Run(candidate));
            }
        }
        for _ in 0..MAX_REFUSED {
            let Some(delivery) = self.next_delivery(config, runner_language).await? else {
                return Ok(Look::Nothing);
            };
            if let Some(candidate) = self.admit_delivery(config, task_catalog, delivery).await? {
                return Ok(Look::Run(candidate));
            }
        }
        Ok(Look::OnlyRefused)
    }

    /// The next entry of the queues: in one call if the broker picks it, which other slots
    /// may share, else one queue after the other.
    async fn next_delivery(
        &self,
        config: &AppConfig,
        runner_language: TaskLanguage,
    ) -> RustvelloResult<Option<Delivery>> {
        let broker = &self.backends.broker;
        if broker.delivers_many() {
            return self.fetcher.next(broker, runner_language, config).await;
        }
        let queues = queue_names_for_retrieval(config);
        if broker.picks_next() {
            return broker.next_delivery(runner_language, &queues).await;
        }
        for queue in &queues {
            let delivery = broker
                .deliver_for_language_from_queue(runner_language, queue)
                .await?;
            if delivery.is_some() {
                return Ok(delivery);
            }
        }
        Ok(None)
    }

    /// Claim work for the slot lent to a body that waits for `own`: one of those
    /// runs, and, unless `own_only`, else any run that somebody waits for. Never
    /// new work.
    pub(crate) async fn claim_waited(
        &self,
        config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_language: TaskLanguage,
        own: &[InvocationId],
        own_only: bool,
    ) -> RustvelloResult<Option<Candidate>> {
        let candidate = self
            .claim_one_of(config, task_catalog, runner_language, own)
            .await?;
        if candidate.is_some() || own_only {
            return Ok(candidate);
        }
        self.claim_waited_by_any(config, task_catalog, runner_language)
            .await
    }

    /// Claim a run that somebody in the app waits for, by the records in the
    /// backend. One query when there is none.
    async fn claim_waited_by_any(
        &self,
        config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_language: TaskLanguage,
    ) -> RustvelloResult<Option<Candidate>> {
        let by_id = !self.backends.broker.delivers_waited();
        let most = match (by_id, self.waited_look.is_resting()) {
            (true, true) => return Ok(None),
            (true, false) => MAX_WAITED_BY_ID,
            (false, true) => WAITED_FIRST,
            (false, false) => MAX_WAITED,
        };
        let mut asked = HashSet::new();
        let mut limit = WAITED_FIRST;
        loop {
            let waited = match self.backends.invocation_control.get_waited_for(limit).await {
                Ok(waited) => waited,
                Err(error) => {
                    tracing::warn!(%error, "query for waited-for runs failed; using broker queues");
                    return Ok(None);
                }
            };
            if waited.is_empty() {
                return Ok(None);
            }
            let full = waited.len() >= limit;
            let new: Vec<InvocationId> = waited
                .into_iter()
                .filter(|id| asked.insert(id.clone()))
                .collect();
            let candidate = self
                .claim_one_of(config, task_catalog, runner_language, &new)
                .await?;
            if candidate.is_some() {
                return Ok(candidate);
            }
            if !full || limit >= most {
                if by_id || limit > WAITED_FIRST {
                    self.waited_look.rest();
                }
                return Ok(None);
            }
            limit *= WAITED_GROWTH;
        }
    }

    /// Claim one of the runs `ids`, which somebody waits for, if this worker may
    /// run it now.
    async fn claim_one_of(
        &self,
        config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_language: TaskLanguage,
        ids: &[InvocationId],
    ) -> RustvelloResult<Option<Candidate>> {
        let queues = served_queues(config);
        for ids in ids.chunks(MAX_WAITED_IDS) {
            if !self.backends.broker.delivers_waited() {
                let candidate = self
                    .claim_by_id(config, task_catalog, runner_language, ids)
                    .await?;
                if candidate.is_some() {
                    return Ok(candidate);
                }
                continue;
            }
            for _ in 0..MAX_REFUSED {
                let Some(delivery) = self
                    .backends
                    .broker
                    .deliver_waited(ids, runner_language, queues)
                    .await?
                else {
                    break;
                };
                if let Some(candidate) = self.admit_delivery(config, task_catalog, delivery).await?
                {
                    return Ok(Some(candidate));
                }
            }
        }
        Ok(None)
    }

    /// [`Self::claim_one_of`] past the queue, for a broker that cannot pick one
    /// entry. A task unknown here is left to its queue: this process cannot tell
    /// which one that is.
    async fn claim_by_id(
        &self,
        config: &AppConfig,
        task_catalog: &TaskCatalog,
        runner_language: TaskLanguage,
        ids: &[InvocationId],
    ) -> RustvelloResult<Option<Candidate>> {
        let queues = served_queues(config);
        let statuses = self
            .backends
            .invocation_control
            .get_invocation_statuses(ids)
            .await?;
        // Read with the first run that has a rate limit.
        let mut not_due: Option<HashSet<InvocationId>> = None;
        for (invocation_id, status) in statuses {
            if require_not_started(&invocation_id, status).is_err() {
                continue;
            }
            let Ok(invocation) = self
                .backends
                .state_backend
                .get_invocation(&invocation_id)
                .await
            else {
                continue;
            };
            if invocation.task_id.language() != runner_language {
                continue;
            }
            let Some(task) = task_catalog.get(&invocation.task_id) else {
                continue;
            };
            let task_config =
                task_catalog.resolve_config(config, &invocation.task_id, task.config());
            if !queues.contains(&task_config.queue) {
                continue;
            }
            if task_config.rate_limit.is_some() {
                // Offered at every poll, it would only take a concurrency place.
                if not_due.is_none() {
                    not_due = Some(self.waiting_for_rate(ids).await?);
                }
                if not_due
                    .as_ref()
                    .is_some_and(|ids| ids.contains(&invocation_id))
                {
                    continue;
                }
            }
            if let Admission::Admitted(admitted) = self
                .admit_invocation(config, task_catalog, &invocation, None)
                .await?
            {
                tracing::debug!(%invocation_id, "prioritizing invocation with waiters");
                return Ok(Some(Candidate {
                    invocation_id,
                    skips_queue: true,
                    entry: None,
                    run: None,
                    not_started: true,
                    place: admitted.place,
                    rate: admitted.rate,
                }));
            }
        }
        Ok(None)
    }

    /// The candidate for what a queue handed out, or `None` when the concurrency
    /// limit refused it.
    async fn admit_delivery(
        &self,
        config: &AppConfig,
        task_catalog: &TaskCatalog,
        delivery: Delivery,
    ) -> RustvelloResult<Option<Candidate>> {
        let Delivery {
            invocation_id,
            entry,
            run,
            ..
        } = delivery;
        failpoints::boundary("take.delivered", invocation_id.as_str()).await?;
        // In a transaction the claim itself refuses, by the entry, a retry that is
        // not due.
        let by_entry = entry.is_some() && self.publication()?.is_some();
        let not_started = !by_entry && self.is_not_started(&invocation_id).await?;
        let admission = match run.as_deref() {
            Some(DeliveredRun {
                invocation, call, ..
            }) => {
                self.admit_invocation(config, task_catalog, invocation, Some(call))
                    .await?
            }
            None => {
                self.admit_candidate(config, task_catalog, &invocation_id)
                    .await?
            }
        };
        let Admission::Admitted(admitted) = admission else {
            failpoints::boundary("take.refused", invocation_id.as_str()).await?;
            self.settle(&invocation_id, entry).await;
            return Ok(None);
        };
        Ok(Some(Candidate {
            invocation_id,
            skips_queue: false,
            entry,
            run,
            not_started,
            place: admitted.place,
            rate: admitted.rate,
        }))
    }

    /// Whether no worker has started the invocation yet.
    async fn is_not_started(&self, invocation_id: &InvocationId) -> RustvelloResult<bool> {
        match self
            .backends
            .invocation_control
            .get_invocation_status(invocation_id)
            .await
        {
            Ok(record) => Ok(require_not_started(invocation_id, record.status).is_ok()),
            Err(RustvelloError::InvocationNotFound { .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn admit_candidate(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Admission> {
        match self
            .backends
            .state_backend
            .get_invocation(invocation_id)
            .await
        {
            Ok(invocation) => {
                self.admit_invocation(app_config, task_catalog, &invocation, None)
                    .await
            }
            Err(_) => Ok(Admission::Admitted(Admitted::default())),
        }
    }

    /// `call` is read when it is not given and the limits need it.
    async fn admit_invocation(
        &self,
        app_config: &AppConfig,
        task_catalog: &TaskCatalog,
        invocation: &InvocationDTO,
        call: Option<&CallDTO>,
    ) -> RustvelloResult<Admission> {
        let invocation_id = &invocation.invocation_id;
        let task = match task_catalog.get(&invocation.task_id) {
            Some(task) => task,
            None => return Ok(Admission::Admitted(Admitted::default())),
        };
        // Resolved: TOML and environment overrides apply to admission too.
        let config = task_catalog.resolve_config(app_config, &invocation.task_id, task.config());
        let needs_place = config.concurrency_control != ConcurrencyControlType::Unlimited;
        if !needs_place && config.rate_limit.is_none() {
            return Ok(Admission::Admitted(Admitted::default()));
        }
        if needs_place {
            // A second entry of a run that is already going (a wake-up by a signal
            // leaves the delayed one behind) must not take or free its place.
            let status = self
                .backends
                .invocation_control
                .get_invocation_status(invocation_id)
                .await?;
            if !status.status.is_available_for_run() {
                return Ok(Admission::Refused);
            }
        }

        let arguments = if !needs_place && !rate::needs_arguments(&config) {
            SerializedArguments::new()
        } else if let Some(call) = call {
            call.serialized_arguments.clone()
        } else {
            match self
                .backends
                .state_backend
                .get_call(&invocation.call_id)
                .await
            {
                Ok(call) => call.serialized_arguments,
                Err(error) if config.rate_limit.is_some() => return Err(error),
                Err(_) => return Ok(Admission::Admitted(Admitted::default())),
            }
        };
        let rate = self
            .rate_request(&invocation.task_id, &config, app_config.into(), &arguments)?
            .map(Box::new);
        if !needs_place {
            return Ok(Admission::Admitted(Admitted { place: None, rate }));
        }
        let cc_arguments = crate::task_config::concurrency_arguments(
            config.concurrency_control,
            &config.key_arguments,
            &arguments,
        );
        let asked_at = Instant::now();
        if self
            .backends
            .invocation_control
            .try_acquire_concurrency_slot(
                invocation_id,
                &invocation.task_id,
                &config,
                cc_arguments.as_ref(),
            )
            .await?
        {
            let place = HeldPlace {
                asked_at,
                task_id: invocation.task_id.clone(),
                config,
                cc_arguments,
            };
            return Ok(Admission::Admitted(Admitted {
                place: Some(Box::new(place)),
                rate,
            }));
        }

        self.refuse_for_concurrency(
            invocation_id,
            &invocation.task_id,
            &config,
            cc_arguments.as_ref(),
            None,
        )
        .await?;
        Ok(Admission::Refused)
    }

    /// Confirm the place of a run that is `Pending` now. Only a claim slower than
    /// [`PLACE_GRACE`] has to: until then nobody takes the place back. If it is
    /// gone and the limit is reached, the run returns to its queue and the claim
    /// counts as lost.
    pub(super) async fn confirm_place(
        &self,
        candidate: &Candidate,
        runner_id: &RunnerId,
    ) -> RustvelloResult<()> {
        let Some(place) = candidate
            .place
            .as_deref()
            .filter(|place| place.asked_at.elapsed() >= failpoints::grace(PLACE_GRACE))
        else {
            return Ok(());
        };
        let invocation_id = &candidate.invocation_id;
        if self
            .backends
            .invocation_control
            .try_acquire_concurrency_slot(
                invocation_id,
                &place.task_id,
                &place.config,
                place.cc_arguments.as_ref(),
            )
            .await?
        {
            return Ok(());
        }
        tracing::warn!(
            %invocation_id,
            "the claim took so long that its concurrency place was given away; back to the queue"
        );
        let route = (place.config.queue.clone(), place.config.priority);
        self.reroute_invocations(
            std::slice::from_ref(invocation_id),
            runner_id,
            &HashMap::from([(invocation_id.clone(), route)]),
        )
        .await?;
        // `Pending`, not `Rerouted`: the caller must not free a place, because the
        // next worker may have taken one for this run already.
        Err(claim_refused(invocation_id, InvocationStatus::Pending))
    }
}

/// The queues this worker takes work from.
pub(crate) fn served_queues(config: &AppConfig) -> &[String] {
    if config.runner_queues.is_empty() {
        &config.broker_queues
    } else {
        &config.runner_queues
    }
}

pub(crate) fn queue_names_for_retrieval(config: &AppConfig) -> Vec<String> {
    in_order(served_queues(config), config.queue_selection_strategy)
}

/// The queues in the order in which one question takes from them.
pub(super) fn in_order(served: &[String], strategy: QueueSelectionStrategy) -> Vec<String> {
    use rand::seq::SliceRandom;

    let mut queues = served.to_vec();
    match strategy {
        QueueSelectionStrategy::Ordered => {}
        QueueSelectionStrategy::RoundRobin if !queues.is_empty() => {
            let start = NEXT_QUEUE_INDEX.fetch_add(1, Ordering::Relaxed) % queues.len();
            queues.rotate_left(start);
        }
        QueueSelectionStrategy::Random => queues.shuffle(&mut rand::rng()),
        _ => {}
    }
    queues
}
