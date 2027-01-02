//! Turns stored histories into a [`RunWindow`], and reads the histories of chosen runs.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::history_note::HistoryNote;
use rustvello_core::page::{PageSize, MAX_BATCH_IDS};
use rustvello_core::rate::RateWait;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::status::InvocationStatus;

use super::model::{
    attempts, build_segments, state_of, LifeContext, Run, RunIdentity, RunState, RunWindow,
};
use super::range::TimeRange;
use super::workers::{last_seen, load_workers, Whose};
use crate::navigation::TimeWindow;
use crate::routes::rate_limits::load_rate_waits;
use crate::state::AppState;
use crate::util::history::read_ends;
use crate::AppInstance;

/// States read of each run in a list, the last ones: more fit into no line. The page of
/// one run reads more.
pub(super) const LAST_ENTRIES: usize = 50;
/// Most runs read for one explicit list of ids.
const MAX_LISTED: usize = 1_000;

/// The note of a history entry, if it has one.
pub fn history_note(entry: &InvocationHistory) -> Option<HistoryNote> {
    HistoryNote::parse(entry.message.as_deref()?)
}

pub(super) fn time_of(entry: &InvocationHistory) -> DateTime<Utc> {
    entry.status_record.timestamp
}

/// One run as far as it was read.
pub(super) struct ReadRun {
    pub id: InvocationId,
    pub identity: Arc<RunIdentity>,
    /// When its record was made.
    pub created: DateTime<Utc>,
    /// Oldest first, and never empty.
    pub history: Vec<InvocationHistory>,
    /// As [`Run::gap`].
    pub gap: Option<usize>,
}

impl ReadRun {
    fn new(stored: &InvocationDTO, history: Vec<InvocationHistory>, gap: Option<usize>) -> Self {
        Self {
            id: stored.invocation_id.clone(),
            identity: Arc::new(RunIdentity::of(stored)),
            created: stored.created_at,
            history,
            gap,
        }
    }

    fn submitted(&self) -> DateTime<Utc> {
        match self.history.first() {
            Some(first) if self.gap != Some(0) => time_of(first),
            Some(first) => time_of(first).min(self.created),
            None => self.created,
        }
    }

    fn last_status(&self) -> Option<InvocationStatus> {
        self.history.last().map(|last| last.status_record.status)
    }

    fn is_open(&self) -> bool {
        self.last_status().is_none_or(|last| !last.is_terminal())
    }
}

/// One run with its first and its last states, and the workers that had it. `None` when
/// there is no such run. The range of the window is the life of the run.
pub async fn load_run(
    state: &AppState,
    app: &AppInstance,
    id: &InvocationId,
) -> RustvelloResult<Option<RunWindow>> {
    let store = &app.state_backend;
    let (history, stored) = tokio::join!(
        read_ends(store.as_ref(), id),
        store.get_invocations(std::slice::from_ref(id)),
    );
    let history = history?;
    let stored = stored?;
    let (Some(stored), Some(first), Some(last)) = (
        stored.first(),
        history.entries.first(),
        history.entries.last(),
    ) else {
        return Ok(None);
    };
    let ended = last.status_record.status.is_terminal();
    let end = if ended { time_of(last) } else { Utc::now() };
    let mut range = TimeRange::fixed(time_of(first), end.max(time_of(first)));
    if !ended {
        // What it waits for now may be asked.
        range.preset = Some(super::DEFAULT_RANGE.to_owned());
    }
    let run = ReadRun::new(stored, history.entries, history.gap);
    let mut window = build(state, app, &range, vec![run], Whose::TheseRuns).await;
    window.range.preset = None;
    Ok(Some(window))
}

/// The time that shows the whole life of one run, with a little room around it.
/// `None` when nothing is stored about it. See [`life`].
pub async fn life_of(app: &AppInstance, id: &InvocationId) -> RustvelloResult<Option<TimeRange>> {
    Ok(life(&read_runs(app, std::slice::from_ref(id)).await?))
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
    let mut runs = read_runs(app, &ids).await?;
    let Some(range) = range.cloned().or_else(|| life(&runs)) else {
        return Ok(None);
    };
    for run in &mut runs {
        run.history.retain(|entry| time_of(entry) <= range.end);
    }
    runs.retain(|run| {
        let last = run.history.last();
        last.is_some_and(|last| run.is_open() || time_of(last) >= range.start)
    });
    let window = build(state, app, &range, runs, Whose::TheseRuns).await;
    Ok(Some(RunWindow {
        more_open: left_out,
        ..window
    }))
}

/// Those of `ids` that exist, each with its last states.
async fn read_runs(app: &AppInstance, ids: &[InvocationId]) -> RustvelloResult<Vec<ReadRun>> {
    let store = &app.state_backend;
    let most = PageSize::new(LAST_ENTRIES);
    let mut runs = Vec::with_capacity(ids.len());
    for ids in ids.chunks(MAX_BATCH_IDS) {
        let (histories, stored) =
            tokio::join!(store.get_histories(ids, most), store.get_invocations(ids));
        let mut histories: HashMap<InvocationId, Vec<InvocationHistory>> =
            histories?.into_iter().collect();
        for stored in stored? {
            let Some(mut history) = histories.remove(&stored.invocation_id) else {
                continue;
            };
            // Entries of one moment keep the order in which they were stored.
            history.sort_by_key(time_of);
            let begins = history
                .first()
                .is_some_and(|first| first.status_record.status == InvocationStatus::Registered);
            let gap = (!begins && history.len() >= most.get()).then_some(0);
            runs.push(ReadRun::new(&stored, history, gap));
        }
    }
    Ok(runs)
}

/// From the first to the last entry of all these runs, or to now while one of them
/// is open. Such a range counts as live (it has a preset), so that a load may ask
/// what the runs wait for now; its dates are still what the page shows.
fn life(runs: &[ReadRun]) -> Option<TimeRange> {
    let first = runs.iter().map(ReadRun::submitted).min()?;
    let last = runs
        .iter()
        .filter_map(|run| run.history.last())
        .map(time_of)
        .max()?;
    let open = runs.iter().any(ReadRun::is_open);
    let now = Utc::now().max(last);
    let fitted = TimeWindow::fit_default(first, if open { now } else { last });
    // The room at the right does not reach into the future.
    let mut range = TimeRange::fixed(fitted.start, fitted.end.min(now));
    if open {
        range.preset = Some(super::DEFAULT_RANGE.to_owned());
    }
    Some(range)
}

/// The window of these runs as of the end of `range`.
pub(super) async fn build(
    state: &AppState,
    app: &AppInstance,
    range: &TimeRange,
    read: Vec<ReadRun>,
    whose: Whose,
) -> RunWindow {
    use InvocationStatus as S;
    let waits_for_rate: Vec<InvocationId> = read
        .iter()
        .filter(|run| {
            range.is_live()
                && matches!(
                    run.last_status(),
                    Some(S::Registered | S::Rerouted | S::Retry)
                )
        })
        .map(|run| run.id.clone())
        .collect();
    let (rate_waits, last_seen) = tokio::join!(
        load_rate_waits(app, &waits_for_rate),
        last_seen(state, app, range, &read, whose),
    );
    let mut rate_waits: HashMap<InvocationId, RateWait> = rate_waits
        .into_iter()
        .map(|wait| (wait.invocation_id.clone(), wait))
        .collect();
    let queues: HashMap<String, String> = app
        .task_configs
        .iter()
        .map(|(task, config)| (task.to_string(), config.queue.clone()))
        .collect();

    let mut runs = Vec::with_capacity(read.len());
    for run in read {
        let submitted = run.submitted();
        let rate_wait = rate_waits.remove(&run.id);
        let segments = build_segments(
            &run.history,
            &LifeContext {
                now: range.end,
                queue: queues.get(&run.identity.task_id).map(String::as_str),
                rate_wait: rate_wait.as_ref(),
                last_seen: &last_seen,
                dead_after: app.config.runner_dead_after_seconds,
                gap: run.gap,
            },
        );
        let id = run.id.to_string();
        runs.push(Run {
            submitted,
            ..finish_run(id, run.identity, run.history, run.gap, segments, rate_wait)
        });
    }
    runs.sort_by(|a, b| (a.submitted, &a.id).cmp(&(b.submitted, &b.id)));

    let (workers, slot_worker) = load_workers(state, app, range, &runs, &last_seen).await;
    RunWindow {
        range: range.clone(),
        runs,
        workers,
        cut_at: None,
        more_open: 0,
        slot_worker,
    }
}

pub(super) fn finish_run(
    id: String,
    identity: Arc<RunIdentity>,
    history: Vec<InvocationHistory>,
    gap: Option<usize>,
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
        attempts: attempts(&history, gap),
        recovered: count(&[
            InvocationStatus::RunningRecovery,
            InvocationStatus::PendingRecovery,
        ]),
        submitted: history.first().map(time_of).unwrap_or_default(),
        since,
        state,
        segments,
        history,
        gap,
        rate_wait,
    }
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
