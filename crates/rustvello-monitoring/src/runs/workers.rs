//! The workers of a window: their slots, their runs, their last sign of life.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::ActiveRunnerInfo;
use rustvello_core::page::{ActiveRunnerFilter, Page, PageSize, MAX_BATCH_IDS};
use rustvello_proto::identifiers::RunnerId;
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatus;

use super::load::ReadRun;
use super::model::{Activity, Outcome, Run, Slot, Worker, WorkerState};
use super::range::TimeRange;
use crate::state::AppState;
use crate::AppInstance;

/// A worker without a sign of life for longer than this has no record worth asking for.
const RECORDS: std::time::Duration = std::time::Duration::from_secs(30 * 24 * 3600);
const LENT_WORKER_CLS: &str = "LentWorker";
/// Records read for the workers of some runs, before those are asked for by their ids.
const FIRST_LOOK: usize = 100;

/// Whose signs of life a window needs.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Whose {
    /// Of all workers: a page of a time range says how many of them answer.
    Everybody,
    /// Of those that had these runs, and whether anybody answers at all.
    TheseRuns,
}

/// The last sign of life of each worker and slot with a record.
pub(super) async fn last_seen(
    state: &AppState,
    app: &AppInstance,
    range: &TimeRange,
    runs: &[ReadRun],
    whose: Whose,
) -> HashMap<String, DateTime<Utc>> {
    let signs = signs_of_life(state, app, range, runs, whose)
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%error, "cannot read the signs of life of the workers");
            Signs::default()
        });
    let mut seen = signs.seen;
    if signs.others_are_silent {
        // A slot that still has a run and gave no sign since: it is dead since its last
        // entry at the latest.
        for (slot, last) in taken_slots(runs) {
            seen.entry(slot.to_string())
                .or_insert(last.status_record.timestamp);
        }
    }
    // What a worker wrote after its last heartbeat is a sign of life too.
    for entry in runs.iter().flat_map(|run| &run.history) {
        let record = &entry.status_record;
        let by_worker = matches!(
            record.status,
            InvocationStatus::Pending
                | InvocationStatus::Running
                | InvocationStatus::Success
                | InvocationStatus::Failed
                | InvocationStatus::Retry
        );
        if let (true, Some(slot)) = (by_worker, slot_of(entry)) {
            if let Some(seen) = seen.get_mut(slot.as_str()) {
                *seen = (*seen).max(record.timestamp);
            }
        }
    }
    seen
}

/// As in the segments of a run.
fn slot_of(entry: &InvocationHistory) -> Option<&RunnerId> {
    let by_status = entry.status_record.runner_id.as_ref();
    by_status.or(entry.runner_id.as_ref())
}

/// The slots that have one of these runs, as far as its history says, with the last entry.
fn taken_slots(runs: &[ReadRun]) -> impl Iterator<Item = (&RunnerId, &InvocationHistory)> {
    runs.iter().filter_map(|run| {
        let last = run.history.last()?;
        let is_taken = matches!(
            last.status_record.status,
            InvocationStatus::Pending | InvocationStatus::Running
        );
        Some((slot_of(last).filter(|_| is_taken)?, last))
    })
}

#[derive(Default)]
struct Signs {
    seen: HashMap<String, DateTime<Utc>>,
    /// Who is not in `seen` gave no sign in the range or after it.
    others_are_silent: bool,
}

/// All records when they fit into one page. Otherwise those that are needed: of the slots
/// of these runs, or one page of workers and one of slots, both since the range began, and
/// the slots that still have a run when those pages are not all.
async fn signs_of_life(
    state: &AppState,
    app: &AppInstance,
    range: &TimeRange,
    runs: &[ReadRun],
    whose: Whose,
) -> RustvelloResult<Signs> {
    let size = match whose {
        Whose::Everybody => PageSize::MAX,
        Whose::TheseRuns => PageSize::new(FIRST_LOOK),
    };
    let all = list(app, RECORDS, None, size).await?;
    if all.next.is_none() {
        return Ok(Signs {
            seen: times(all.items),
            others_are_silent: false,
        });
    }
    let dead_after = std::time::Duration::from_secs(app.config.runner_dead_after_seconds);
    if whose == Whose::TheseRuns {
        let slots: HashSet<String> = runs
            .iter()
            .flat_map(|run| &run.history)
            .filter_map(slot_of)
            .map(ToString::to_string)
            .collect();
        return signs_of(state, app, slots, dead_after).await;
    }
    let since = (Utc::now() - range.start).to_std().unwrap_or_default() + dead_after;
    let (workers, slots) = tokio::try_join!(
        list(app, since, Some(true), PageSize::MAX),
        list(app, since, Some(false), PageSize::MAX)
    )?;
    let others_are_silent = workers.next.is_none() && slots.next.is_none();
    let mut seen = times(workers.items.into_iter().chain(slots.items));
    if !others_are_silent {
        // Else a run whose slot is on no page would look as if it still ran.
        let missing = taken_slots(runs)
            .map(|(slot, _)| slot.to_string())
            .filter(|slot| !seen.contains_key(slot))
            .collect();
        seen.extend(times(signs_by_id(app, missing).await?));
    }
    Ok(Signs {
        seen,
        others_are_silent,
    })
}

/// Of these slots and their workers, and of some that answer now.
async fn signs_of(
    state: &AppState,
    app: &AppInstance,
    slots: HashSet<String>,
    dead_after: std::time::Duration,
) -> RustvelloResult<Signs> {
    let contexts = state.run_cache().contexts(app, slots.clone()).await;
    let mut ids = slots;
    ids.extend(
        contexts
            .values()
            .filter_map(|context| context.parent_runner_id.clone()),
    );
    let (answering, asked) = tokio::try_join!(
        list(app, dead_after, None, PageSize::new(FIRST_LOOK)),
        signs_by_id(app, ids),
    )?;
    Ok(Signs {
        seen: times(answering.items.into_iter().chain(asked)),
        others_are_silent: false,
    })
}

async fn signs_by_id(
    app: &AppInstance,
    ids: HashSet<String>,
) -> RustvelloResult<Vec<ActiveRunnerInfo>> {
    let ids: Vec<RunnerId> = ids.into_iter().map(RunnerId::from).collect();
    let mut signs = Vec::new();
    for some in ids.chunks(MAX_BATCH_IDS) {
        signs.extend(app.orchestrator.signs_of_life(some).await?);
    }
    Ok(signs)
}

async fn list(
    app: &AppInstance,
    seen_within: std::time::Duration,
    can_run_atomic_service: Option<bool>,
    size: PageSize,
) -> RustvelloResult<Page<ActiveRunnerInfo, RunnerId>> {
    let filter = ActiveRunnerFilter {
        seen_within,
        can_run_atomic_service,
    };
    app.orchestrator
        .list_active_runners(&filter, None, size)
        .await
}

fn times(records: impl IntoIterator<Item = ActiveRunnerInfo>) -> HashMap<String, DateTime<Utc>> {
    records
        .into_iter()
        .map(|record| (record.runner_id.to_string(), record.last_heartbeat))
        .collect()
}

/// The worker processes that had runs in the range, and those that answer now.
pub(super) async fn load_workers(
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
    let contexts = state.run_cache().contexts(app, ids.clone()).await;
    let parents: HashSet<String> = contexts
        .values()
        .filter_map(|context| context.parent_runner_id.clone())
        .filter(|parent| !contexts.contains_key(parent))
        .collect();
    let mut all = state.run_cache().contexts(app, parents).await;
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

#[cfg(test)]
mod tests {
    use rustvello_proto::identifiers::InvocationId;

    use super::super::shared::tests::{app, run_at, state_of, submit};
    use super::super::{load, load_ids, RangeParams, Segment};
    use super::*;

    /// Its slot is not among the first records of a store with many workers.
    #[tokio::test]
    async fn the_worker_of_one_run_is_found_among_many() {
        use InvocationStatus as S;
        let app = app("shop");
        let now = Utc::now();
        let idle = (0..=FIRST_LOOK).map(|number| format!("idle-{number:03}"));
        for id in idle.chain(["slot-1".to_owned()]) {
            let sign = RunnerId::from(id);
            let alive = app.orchestrator.register_heartbeat(&sign, true);
            alive.await.unwrap();
        }
        submit(&app, "a", now - Duration::seconds(9)).await;
        let begun = [S::Pending, S::Running];
        run_at(&app, "a", "slot-1", now - Duration::seconds(8), &begun).await;

        let ids = vec![InvocationId::from("a")];
        let window = load_ids(&state_of(&[&app]), &app, ids, None).await.unwrap();
        let workers = window.unwrap().workers;
        let its = workers.iter().find(|worker| worker.id == "slot-1");
        assert_eq!(its.map(|worker| worker.state), Some(WorkerState::Answers));
    }

    /// The records come in pages. A dead slot that is on none of them must not look as if
    /// it still had its run.
    #[tokio::test]
    async fn a_dead_slot_is_known_among_more_than_a_page_of_them() {
        use InvocationStatus as S;
        let mut app = app("shop");
        app.config.runner_dead_after_seconds = 0;
        let others = (0..PageSize::MAX.get()).map(|number| format!("slot-{number:04}"));
        for id in others.chain(["slot-last".to_owned()]) {
            let sign = RunnerId::from(id);
            let alive = app.orchestrator.register_heartbeat(&sign, false);
            alive.await.unwrap();
        }
        let now = Utc::now();
        submit(&app, "a", now - Duration::seconds(9)).await;
        let begun = [S::Pending, S::Running];
        run_at(&app, "a", "slot-last", now - Duration::seconds(8), &begun).await;

        let range = TimeRange::parse(&RangeParams::default(), Utc::now());
        let window = load(&state_of(&[&app]), &app, &range).await.unwrap();
        let segments = &window.runs[0].segments;
        let cut_off = Activity::Runs(Outcome::CutOff);
        let is_cut_off = |segment: &Segment| segment.activity == cut_off;
        assert!(segments.iter().any(is_cut_off), "{segments:?}");
    }
}
