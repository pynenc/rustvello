//! Reads a [`RunWindow`] from the stores, with a bound on every read.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Utc};
use futures_util::{stream, StreamExt};
use rustvello_core::error::RustvelloResult;
use rustvello_core::history_note::HistoryNote;
use rustvello_core::rate::RateWait;
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatus;

use super::model::{
    build_segments, state_of, Activity, LifeContext, Outcome, Run, RunIdentity, RunState,
    RunWindow, Slot, Worker, WorkerState,
};
use super::range::TimeRange;
use crate::navigation::TimeWindow;
use crate::state::AppState;
use crate::AppInstance;

/// Most history entries read for one page.
const MAX_ENTRIES: usize = 60_000;
/// Most runs whose whole history is read one by one.
const MAX_SINGLE_READS: usize = 1_000;
/// Entries before the range that are read too, to know runs that began earlier.
const LOOK_BACK: Duration = Duration::minutes(15);
/// Reads at the same time.
const PARALLEL: usize = 32;
/// A worker without a sign of life for longer than this has no record worth asking for.
const RECORDS_SECONDS: u64 = 30 * 24 * 3600;
const LENT_WORKER_CLS: &str = "LentWorker";
/// Entries of each cache before it is emptied.
const CACHE_SIZE: usize = 50_000;

const OPEN: &[InvocationStatus] = &[
    InvocationStatus::Running,
    InvocationStatus::Pending,
    InvocationStatus::Registered,
    InvocationStatus::Rerouted,
    InvocationStatus::Retry,
    InvocationStatus::ConcurrencyControlled,
    InvocationStatus::PendingRecovery,
    InvocationStatus::RunningRecovery,
    InvocationStatus::Paused,
];

type ByAppAndId<T> = Mutex<HashMap<(String, String), Arc<T>>>;

/// What never changes once it is written, so that a page that refreshes reads it once.
#[derive(Default)]
pub(crate) struct RunCache {
    identities: ByAppAndId<RunIdentity>,
    contexts: ByAppAndId<StoredRunnerContext>,
}

fn cached<T>(cache: &ByAppAndId<T>, app: &str, id: &str) -> Option<Arc<T>> {
    let cache = cache.lock().ok()?;
    cache.get(&(app.to_owned(), id.to_owned())).cloned()
}

fn remember<T>(cache: &ByAppAndId<T>, app: &str, id: &str, value: &Arc<T>) {
    if let Ok(mut cache) = cache.lock() {
        if cache.len() >= CACHE_SIZE {
            cache.clear();
        }
        cache.insert((app.to_owned(), id.to_owned()), Arc::clone(value));
    }
}

/// The note of a history entry, if it has one.
pub fn history_note(entry: &InvocationHistory) -> Option<HistoryNote> {
    HistoryNote::parse(entry.message.as_deref()?)
}

fn time_of(entry: &InvocationHistory) -> DateTime<Utc> {
    entry.status_record.timestamp
}

/// The runs and workers of `range`.
pub async fn load(
    state: &AppState,
    app: &AppInstance,
    range: &TimeRange,
) -> RustvelloResult<RunWindow> {
    let (entries, cut_at) = read_entries(app, range).await?;
    let mut histories: HashMap<InvocationId, Vec<InvocationHistory>> = HashMap::new();
    for entry in entries {
        histories
            .entry(entry.invocation_id.clone())
            .or_default()
            .push(entry);
    }

    // Runs that began before what was read, and open runs without any entry in it.
    let mut incomplete: Vec<InvocationId> = histories
        .iter()
        .filter(|(_, entries)| {
            entries
                .first()
                .is_none_or(|first| first.status_record.status != InvocationStatus::Registered)
        })
        .map(|(id, _)| id.clone())
        .collect();
    let mut more_open = 0;
    if range.is_live() {
        let mut seen: HashSet<InvocationId> = incomplete.iter().cloned().collect();
        for status in OPEN {
            for id in app
                .orchestrator
                .get_invocations_by_status(*status, None)
                .await?
            {
                if !histories.contains_key(&id) && seen.insert(id.clone()) {
                    incomplete.push(id);
                }
            }
        }
        more_open = incomplete.len().saturating_sub(MAX_SINGLE_READS);
    }
    incomplete.truncate(MAX_SINGLE_READS);
    let store = &app.state_backend;
    let mut read = stream::iter(incomplete.into_iter().map(|id| async move {
        let history = store.get_history(&id).await;
        (id, history)
    }))
    .buffer_unordered(PARALLEL);
    while let Some((id, history)) = read.next().await {
        histories.insert(id, history?);
    }
    drop(read);

    for history in histories.values_mut() {
        history.retain(|entry| time_of(entry) <= range.end);
        // Entries of one moment keep the order in which they were stored.
        history.sort_by_key(time_of);
    }
    let from = cut_at.unwrap_or(range.start);
    histories.retain(|_, history| {
        history
            .last()
            .is_some_and(|last| !last.status_record.status.is_terminal() || time_of(last) >= from)
    });
    build(state, app, range, histories, cut_at, more_open).await
}

/// One run from its whole history, with the workers that had it. `None` when
/// there is no such run. The range of the window is the life of the run.
pub async fn load_run(
    state: &AppState,
    app: &AppInstance,
    id: &InvocationId,
) -> RustvelloResult<Option<RunWindow>> {
    let mut history = app.state_backend.get_history(id).await?;
    history.sort_by_key(time_of);
    let (Some(first), Some(last)) = (history.first(), history.last()) else {
        return Ok(None);
    };
    let ended = last.status_record.status.is_terminal();
    let end = if ended { time_of(last) } else { Utc::now() };
    let mut range = TimeRange::fixed(time_of(first), end.max(time_of(first)));
    if !ended {
        // What it waits for now may be asked.
        range.preset = Some(super::DEFAULT_RANGE.to_owned());
    }
    let histories = HashMap::from([(id.clone(), history)]);
    let mut window = build(state, app, &range, histories, None, 0).await?;
    window.range.preset = None;
    Ok((!window.runs.is_empty()).then_some(window))
}

/// Most runs read for one explicit list of ids.
const MAX_LISTED: usize = 5_000;

/// The time that shows the whole life of one run, with a little room around it.
/// `None` when nothing is stored about it. See [`life`].
pub async fn life_of(app: &AppInstance, id: &InvocationId) -> RustvelloResult<Option<TimeRange>> {
    Ok(life(&read_histories(app, vec![id.clone()]).await?))
}

/// The runs of a list of ids, whether or not they are in the index of a range.
///
/// Without a range, the window shows their whole lives, and the answer is `None`
/// when nothing is stored about any of them. `more_open` counts the ids that were
/// left out because the list is too long.
pub async fn load_ids(
    state: &AppState,
    app: &AppInstance,
    mut ids: Vec<InvocationId>,
    range: Option<&TimeRange>,
) -> RustvelloResult<Option<RunWindow>> {
    let left_out = ids.len().saturating_sub(MAX_LISTED);
    ids.truncate(MAX_LISTED);
    let mut histories = read_histories(app, ids).await?;
    let Some(range) = range.cloned().or_else(|| life(&histories)) else {
        return Ok(None);
    };
    for history in histories.values_mut() {
        history.retain(|entry| time_of(entry) <= range.end);
        history.sort_by_key(time_of);
    }
    histories.retain(|_, history| {
        history.last().is_some_and(|last| {
            !last.status_record.status.is_terminal() || time_of(last) >= range.start
        })
    });
    let window = build(state, app, &range, histories, None, left_out).await?;
    Ok(Some(window))
}

async fn read_histories(
    app: &AppInstance,
    ids: Vec<InvocationId>,
) -> RustvelloResult<HashMap<InvocationId, Vec<InvocationHistory>>> {
    let store = &app.state_backend;
    let mut read = stream::iter(ids.into_iter().map(|id| async move {
        let history = store.get_history(&id).await;
        (id, history)
    }))
    .buffer_unordered(PARALLEL);
    let mut histories = HashMap::new();
    while let Some((id, history)) = read.next().await {
        histories.insert(id, history?);
    }
    Ok(histories)
}

/// From the first to the last entry of all these runs, or to now while one of them
/// is open. Such a range counts as live (it has a preset), so that a load may ask
/// what the runs wait for now; its dates are still what the page shows.
fn life(histories: &HashMap<InvocationId, Vec<InvocationHistory>>) -> Option<TimeRange> {
    let first = histories.values().flatten().map(time_of).min()?;
    let last = histories.values().flatten().map(time_of).max()?;
    let open = histories.values().any(|history| {
        history
            .iter()
            .max_by_key(|entry| time_of(entry))
            .is_some_and(|last| !last.status_record.status.is_terminal())
    });
    let now = Utc::now().max(last);
    let fitted = TimeWindow::fit_default(first, if open { now } else { last });
    // The room at the right does not reach into the future.
    let mut range = TimeRange::fixed(fitted.start, fitted.end.min(now));
    if open {
        range.preset = Some(super::DEFAULT_RANGE.to_owned());
    }
    Some(range)
}

/// The entries of the range and a little before it, oldest first. When there are
/// too many, the newest part of the range and where it begins.
async fn read_entries(
    app: &AppInstance,
    range: &TimeRange,
) -> RustvelloResult<(Vec<InvocationHistory>, Option<DateTime<Utc>>)> {
    let whole = range.end - range.start;
    let mut start = range.start - whole.min(LOOK_BACK);
    loop {
        // One more than allowed, to see that there are more.
        let entries = app
            .state_backend
            .get_history_in_timerange(start, range.end, MAX_ENTRIES + 1, 0)
            .await?;
        if entries.len() <= MAX_ENTRIES {
            let cut_at = (start > range.start).then_some(start);
            return Ok((entries, cut_at));
        }
        let left = range.end - start;
        if left < Duration::milliseconds(200) {
            return Ok((entries, Some(start)));
        }
        start = if start < range.start {
            range.start
        } else {
            range.end - left / 4
        };
    }
}

async fn build(
    state: &AppState,
    app: &AppInstance,
    range: &TimeRange,
    histories: HashMap<InvocationId, Vec<InvocationHistory>>,
    cut_at: Option<DateTime<Utc>>,
    more_open: usize,
) -> RustvelloResult<RunWindow> {
    let ids: Vec<InvocationId> = histories.keys().cloned().collect();
    let waits_for_rate: Vec<InvocationId> = histories
        .iter()
        .filter(|(_, history)| {
            range.is_live()
                && history.last().is_some_and(|last| {
                    matches!(
                        last.status_record.status,
                        InvocationStatus::Registered
                            | InvocationStatus::Rerouted
                            | InvocationStatus::Retry
                    )
                })
        })
        .map(|(id, _)| id.clone())
        .collect();
    let (identities, rate_waits, records) = tokio::join!(
        load_identities(state, app, &ids),
        crate::routes::rate_limits::load_rate_waits(app, &waits_for_rate),
        app.orchestrator.get_active_runners(RECORDS_SECONDS, None),
    );
    let rate_waits: HashMap<InvocationId, RateWait> = rate_waits
        .into_iter()
        .map(|wait| (wait.invocation_id.clone(), wait))
        .collect();
    let mut last_seen: HashMap<String, DateTime<Utc>> = records
        .unwrap_or_default()
        .into_iter()
        .map(|record| (record.runner_id.to_string(), record.last_heartbeat))
        .collect();
    // What a worker wrote after its last heartbeat is a sign of life too.
    for entry in histories.values().flatten() {
        let record = &entry.status_record;
        let by_worker = matches!(
            record.status,
            InvocationStatus::Pending
                | InvocationStatus::Running
                | InvocationStatus::Success
                | InvocationStatus::Failed
                | InvocationStatus::Retry
        );
        let slot = record.runner_id.as_ref().or(entry.runner_id.as_ref());
        if let (true, Some(slot)) = (by_worker, slot) {
            if let Some(seen) = last_seen.get_mut(&slot.to_string()) {
                *seen = (*seen).max(record.timestamp);
            }
        }
    }
    let queues: HashMap<String, String> = app
        .task_configs
        .iter()
        .map(|(task, config)| (task.to_string(), config.queue.clone()))
        .collect();

    let mut runs = Vec::with_capacity(histories.len());
    for (id, history) in histories {
        let Some(identity) = identities.get(&id) else {
            // Purged between the two reads.
            continue;
        };
        let rate_wait = rate_waits.get(&id);
        let segments = build_segments(
            &history,
            &LifeContext {
                now: range.end,
                queue: queues.get(&identity.task_id).map(String::as_str),
                rate_wait,
                last_seen: &last_seen,
                dead_after: app.config.runner_dead_after_seconds,
            },
        );
        runs.push(finish_run(
            id.to_string(),
            Arc::clone(identity),
            history,
            segments,
            rate_wait.cloned(),
        ));
    }
    runs.sort_by(|a, b| (a.submitted, &a.id).cmp(&(b.submitted, &b.id)));

    let (workers, slot_worker) = load_workers(state, app, range, &runs, &last_seen).await;
    Ok(RunWindow {
        range: range.clone(),
        runs,
        workers,
        cut_at,
        more_open,
        slot_worker,
    })
}

pub(super) fn finish_run(
    id: String,
    identity: Arc<RunIdentity>,
    history: Vec<InvocationHistory>,
    segments: Vec<super::Segment>,
    rate_wait: Option<RateWait>,
) -> Run {
    let count = |wanted: &[InvocationStatus]| {
        history
            .iter()
            .filter(|entry| wanted.contains(&entry.status_record.status))
            .count()
    };
    let state = state_of(&history, &segments);
    let last = history.last().map(time_of).unwrap_or_default();
    let since = match (&state, segments.last()) {
        (RunState::Waiting(_), Some(segment)) => segment.start,
        _ => last,
    };
    Run {
        id,
        identity,
        attempts: super::model::attempts(&history),
        recovered: count(&[
            InvocationStatus::RunningRecovery,
            InvocationStatus::PendingRecovery,
        ]),
        submitted: history.first().map(time_of).unwrap_or_default(),
        since,
        state,
        segments,
        history,
        rate_wait,
    }
}

async fn load_identities(
    state: &AppState,
    app: &AppInstance,
    ids: &[InvocationId],
) -> HashMap<InvocationId, Arc<RunIdentity>> {
    let cache = &state.run_cache().identities;
    let mut found = HashMap::with_capacity(ids.len());
    let mut missing = Vec::new();
    for id in ids {
        match cached(cache, &app.app_id, id.as_str()) {
            Some(identity) => {
                found.insert(id.clone(), identity);
            }
            None => missing.push(id.clone()),
        }
    }
    let store = &app.state_backend;
    let mut read = stream::iter(missing.into_iter().map(|id| async move {
        let run = store.get_invocation(&id).await.ok();
        (id, run)
    }))
    .buffer_unordered(PARALLEL);
    while let Some((id, run)) = read.next().await {
        let Some(run) = run else { continue };
        let identity = Arc::new(RunIdentity {
            task_id: run.task_id.to_string(),
            call_id: run.call_id.to_string(),
            parent: run.parent_invocation_id.map(|id| id.to_string()),
            workflow: run.workflow.map(|workflow| {
                (
                    workflow.workflow_id.to_string(),
                    workflow.workflow_type.to_string(),
                )
            }),
        });
        remember(cache, &app.app_id, id.as_str(), &identity);
        found.insert(id, identity);
    }
    found
}

/// The stored context of each runner id, from the cache or the store.
async fn load_contexts(
    state: &AppState,
    app: &AppInstance,
    ids: HashSet<String>,
) -> HashMap<String, Arc<StoredRunnerContext>> {
    let cache = &state.run_cache().contexts;
    let mut found = HashMap::new();
    let mut missing = Vec::new();
    for id in ids {
        match cached(cache, &app.app_id, &id) {
            Some(context) => {
                found.insert(id, context);
            }
            None => missing.push(id),
        }
    }
    let store = &app.state_backend;
    let mut read = stream::iter(missing.into_iter().map(|id| async move {
        let context = store.get_runner_context(&id).await.ok().flatten();
        (id, context)
    }))
    .buffer_unordered(PARALLEL);
    while let Some((id, context)) = read.next().await {
        if let Some(context) = context {
            let context = Arc::new(context);
            remember(cache, &app.app_id, &id, &context);
            found.insert(id, context);
        }
    }
    found
}

/// The worker processes that had runs in the range, and those that answer now.
async fn load_workers(
    state: &AppState,
    app: &AppInstance,
    range: &TimeRange,
    runs: &[Run],
    last_seen: &HashMap<String, DateTime<Utc>>,
) -> (Vec<Worker>, HashMap<String, usize>) {
    struct Use {
        first: DateTime<Utc>,
        runs: usize,
        cut_off: usize,
    }
    let dead_after =
        Duration::seconds(i64::try_from(app.config.runner_dead_after_seconds).unwrap_or(86_400));
    let mut used: HashMap<String, Use> = HashMap::new();
    for run in runs {
        for segment in &run.segments {
            let (Some(slot), Activity::Runs(outcome)) = (&segment.slot, &segment.activity) else {
                continue;
            };
            if segment.end < range.start {
                continue;
            }
            let entry = used.entry(slot.clone()).or_insert(Use {
                first: segment.start,
                runs: 0,
                cut_off: 0,
            });
            entry.first = entry.first.min(segment.start);
            entry.runs += 1;
            entry.cut_off += usize::from(*outcome == Outcome::CutOff);
        }
    }
    let mut ids: HashSet<String> = used.keys().cloned().collect();
    // Idle workers count too: "2 of 3 answer" must not leave out the third.
    ids.extend(
        last_seen
            .iter()
            .filter(|(_, seen)| **seen >= range.start && **seen <= range.end + dead_after)
            .map(|(id, _)| id.clone()),
    );
    let contexts = load_contexts(state, app, ids.clone()).await;
    let parents: HashSet<String> = contexts
        .values()
        .filter_map(|context| context.parent_runner_id.clone())
        .filter(|parent| !contexts.contains_key(parent))
        .collect();
    let mut all = load_contexts(state, app, parents).await;
    all.extend(contexts);

    let mut by_process: HashMap<String, Vec<(DateTime<Utc>, Slot, usize)>> = HashMap::new();
    for id in ids {
        let context = all.get(&id);
        let parent = context.and_then(|context| context.parent_runner_id.clone());
        let use_of = used.get(&id);
        let is_process = parent.is_none();
        let slots = by_process
            .entry(parent.unwrap_or_else(|| id.clone()))
            .or_default();
        // A process without work of its own is no slot, its workers are.
        if is_process && use_of.is_none() {
            continue;
        }
        slots.push((
            use_of.map_or(range.end, |used| used.first),
            Slot {
                lent: context.is_some_and(|context| context.runner_cls == LENT_WORKER_CLS),
                runs: use_of.map_or(0, |used| used.runs),
                id,
            },
            use_of.map_or(0, |used| used.cut_off),
        ));
    }

    let mut workers: Vec<Worker> = Vec::new();
    for (id, mut slots) in by_process {
        let context = all.get(&id).or_else(|| all.get(&slots.first()?.1.id));
        slots.sort_by(|a, b| (a.1.lent, a.0, &a.1.id).cmp(&(b.1.lent, b.0, &b.1.id)));
        let cut_off: usize = slots.iter().map(|(_, _, cut_off)| cut_off).sum();
        let seen = std::iter::once(&id)
            .chain(slots.iter().map(|(_, slot, _)| &slot.id))
            .filter_map(|id| last_seen.get(id))
            .max()
            .copied();
        let worker_state = match seen {
            Some(seen) if seen + dead_after >= range.end => WorkerState::Answers,
            _ if cut_off > 0 => WorkerState::Died,
            Some(_) => WorkerState::Silent,
            None => WorkerState::Unknown,
        };
        // A caller that only submits is no worker.
        if slots.is_empty() && context.is_none_or(|context| context.runner_cls == "ExternalRunner")
        {
            continue;
        }
        workers.push(Worker {
            host: context.map_or_else(String::new, |context| context.hostname.clone()),
            pid: context.map_or(0, |context| context.pid),
            language: context
                .map_or_else(String::new, |context| context.runner_language.to_string()),
            runs: slots.iter().map(|(_, slot, _)| slot.runs).sum(),
            slots: slots.into_iter().map(|(_, slot, _)| slot).collect(),
            last_seen: seen,
            state: worker_state,
            cut_off,
            id,
        });
    }
    workers.sort_by(|a, b| (&a.host, a.pid, &a.id).cmp(&(&b.host, b.pid, &b.id)));
    let slot_worker = workers
        .iter()
        .enumerate()
        .flat_map(|(index, worker)| {
            std::iter::once((worker.id.clone(), index)).chain(
                worker
                    .slots
                    .iter()
                    .map(move |slot| (slot.id.clone(), index)),
            )
        })
        .collect();
    (workers, slot_worker)
}

impl AppInstance {
    /// The options of a task, when the monitor was started with them.
    pub fn task_config(&self, task_id: &str) -> Option<&rustvello_proto::config::TaskConfig> {
        let (_, config) = self
            .task_configs
            .iter()
            .find(|(task, _): &(&TaskId, _)| task.to_string() == task_id)?;
        Some(config)
    }
}
