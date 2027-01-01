//! The windows of all time ranges, shared by everybody who looks at them.
//!
//! An open page asks again every few seconds, and ten tabs ask ten times. So the server
//! keeps one window per application and range: a look reads only the entries that came
//! since the last one, and tabs that ask at the same time share one read. What a window
//! holds has a limit too: [`MAX_ENTRIES`] of the history, the newest ones. When there are
//! more, the window says from when it is complete.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use chrono::{DateTime, Duration, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{self, Order, PageSize, RunFilter, COUNT_MOST, MAX_BATCH_IDS};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatus;

use super::load::{build, time_of, ReadRun, LAST_ENTRIES};
use super::model::{RunIdentity, RunWindow};
use super::overview::{count_of, RUNNING_STATUSES, WAITING_STATUSES};
use super::range::TimeRange;
use super::workers::Whose;
use crate::state::AppState;
use crate::util::time_range::parse_time_range;
use crate::util::workers::load_contexts;
use crate::AppInstance;

/// Most history entries of one window.
const MAX_ENTRIES: usize = 5_000;
/// Most runs that wait now, and most that run now, of one window.
const MAX_OPEN: usize = 500;
/// Most runs whose beginning is read in one look.
const MAX_BEGINNINGS: usize = 1_000;
/// Entries before a range of the past that are read too, to know runs that began earlier.
/// A range that ends now knows them from the list of open runs.
const LOOK_BACK: Duration = Duration::minutes(15);
/// Workers write the time of their own clock, so an entry can come late by this much.
const OVERLAP: Duration = Duration::seconds(30);
/// A window this young answers without a read.
const FRESH: std::time::Duration = std::time::Duration::from_secs(1);
/// Then a window is read from its beginning again: entries that came very late are in
/// it, and runs that somebody deleted are not.
const START_OVER: std::time::Duration = std::time::Duration::from_secs(300);
/// A window that nobody looked at for so long is dropped.
const UNUSED: std::time::Duration = std::time::Duration::from_secs(300);
const MAX_WINDOWS: usize = 16;
const MAX_CONTEXTS: usize = 10_000;

/// Locked during a read: who comes meanwhile waits and takes what it found.
type SharedWindow = Arc<tokio::sync::Mutex<Option<Kept>>>;

#[derive(Default)]
pub(crate) struct RunCache {
    /// By the id of the application and [`key_of`].
    windows: Mutex<HashMap<(String, String), Held>>,
    /// Contexts of workers by the ids of the application and the worker.
    contexts: Mutex<HashMap<(String, String), Arc<StoredRunnerContext>>>,
}

struct Held {
    used: Instant,
    window: SharedWindow,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl RunCache {
    /// After a button of this monitor changed runs, nobody shall see the old ones.
    pub(crate) fn clear(&self) {
        lock(&self.windows).clear();
        lock(&self.contexts).clear();
    }

    fn window(&self, app_id: &str, range: &TimeRange) -> SharedWindow {
        let now = Instant::now();
        let mut windows = lock(&self.windows);
        windows.retain(|_, held| now.duration_since(held.used) < UNUSED);
        let key = (app_id.to_owned(), key_of(range));
        if windows.len() >= MAX_WINDOWS && !windows.contains_key(&key) {
            let oldest = windows
                .iter()
                .min_by_key(|(_, held)| held.used)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                windows.remove(&oldest);
            }
        }
        let held = windows.entry(key).or_insert_with(|| Held {
            used: now,
            window: SharedWindow::default(),
        });
        held.used = now;
        Arc::clone(&held.window)
    }

    /// The stored contexts of these workers. They never change, so each is read once.
    pub(super) async fn contexts(
        &self,
        app: &AppInstance,
        ids: HashSet<String>,
    ) -> HashMap<String, Arc<StoredRunnerContext>> {
        let mut found = HashMap::with_capacity(ids.len());
        let mut missing = HashSet::new();
        {
            let known = lock(&self.contexts);
            for id in ids {
                let key = (app.app_id.clone(), id);
                match known.get(&key) {
                    Some(context) => {
                        found.insert(key.1, Arc::clone(context));
                    }
                    None => {
                        missing.insert(key.1);
                    }
                }
            }
        }
        if missing.is_empty() {
            return found;
        }
        let read = load_contexts(app, missing).await;
        let mut known = lock(&self.contexts);
        if known.len() + read.len() > MAX_CONTEXTS {
            known.clear();
        }
        for (id, context) in read {
            let context = Arc::new(context);
            known.insert((app.app_id.clone(), id.clone()), Arc::clone(&context));
            found.insert(id, context);
        }
        found
    }
}

/// `last 5 min` is one window that moves with the clock. Any other range is its own.
fn key_of(range: &TimeRange) -> String {
    let length = range.preset.as_deref().and_then(parse_time_range);
    if length == Some(range.end - range.start) {
        range.query()
    } else {
        let end = match range.preset {
            None => range.end.to_rfc3339(),
            Some(_) => String::new(),
        };
        format!("{} to {end}", range.start.to_rfc3339())
    }
}

/// The runs and workers of `range`: at most one second old, or read now.
pub async fn load(
    state: &AppState,
    app: &AppInstance,
    range: &TimeRange,
) -> RustvelloResult<RunWindow> {
    let shared = state.run_cache().window(&app.app_id, range);
    let mut shared = shared.lock().await;
    // Taken out until the read is done: after an error, or when the person left, the
    // next look starts from the beginning.
    let old = shared
        .take()
        .filter(|old| old.known.began.elapsed() < START_OVER);
    let kept = match old {
        Some(old) if old.is_settled || old.read.elapsed() < FRESH => old,
        old => Kept::read(state, app, range, old.map(|old| old.known)).await?,
    };
    let window = kept.window.clone();
    *shared = Some(kept);
    Ok(window)
}

struct Kept {
    known: Known,
    window: RunWindow,
    read: Instant,
    /// The range ended long enough ago: nothing new will come.
    is_settled: bool,
}

impl Kept {
    async fn read(
        state: &AppState,
        app: &AppInstance,
        range: &TimeRange,
        old: Option<Known>,
    ) -> RustvelloResult<Self> {
        let is_settled = !range.is_live() && range.end + OVERLAP < Utc::now();
        let known = Known::read(app, range, old).await?;
        let more_open = if range.is_live() {
            known.count_left_out(app).await?
        } else {
            0
        };
        let window = build(state, app, range, known.runs(), Whose::Everybody).await;
        Ok(Self {
            window: RunWindow {
                cut_at: known.cut_at,
                more_open,
                ..window
            },
            known,
            read: Instant::now(),
            is_settled,
        })
    }
}

/// What was read for a window, so that the next look reads only what is new.
struct Known {
    runs: HashMap<InvocationId, KnownRun>,
    /// There were too many entries: complete from here on.
    cut_at: Option<DateTime<Utc>>,
    /// Some open runs were left out.
    more_open: bool,
    /// Time and run of the newest entry.
    newest: Option<(DateTime<Utc>, InvocationId)>,
    began: Instant,
}

#[derive(Default)]
struct KnownRun {
    /// In the order of [`written`].
    history: Vec<InvocationHistory>,
    /// The store was asked for its beginning.
    was_asked: bool,
    /// Its history has no entry before the first one here.
    is_whole: bool,
    /// With the time at which its record was made.
    identity: Option<(Arc<RunIdentity>, DateTime<Utc>)>,
}

impl KnownRun {
    /// Nearly always it is the newest one, or one that is known already.
    fn add(&mut self, entry: InvocationHistory) {
        let at = written(&entry);
        let before = self.history.iter().rposition(|known| written(known) <= at);
        let place = before.map_or(0, |before| before + 1);
        let is_known = self.history[..place]
            .iter()
            .rev()
            .take_while(|known| written(known) == at)
            .any(|known| known.status_record.status == entry.status_record.status);
        if !is_known {
            self.history.insert(place, entry);
        }
    }

    fn has_beginning(&self) -> bool {
        let first = self.history.first();
        self.is_whole
            || first.is_some_and(|first| first.status_record.status == InvocationStatus::Registered)
    }

    /// A run without an entry comes from the list of open runs.
    fn is_open(&self) -> bool {
        let last = self.history.last();
        last.is_none_or(|last| !last.status_record.status.is_terminal())
    }
}

/// The time by which stores order the entries of all runs.
fn written(entry: &InvocationHistory) -> DateTime<Utc> {
    entry
        .history_timestamp
        .unwrap_or(entry.status_record.timestamp)
}

impl Known {
    async fn read(
        app: &AppInstance,
        range: &TimeRange,
        old: Option<Self>,
    ) -> RustvelloResult<Self> {
        let begin = if range.is_live() {
            range.start
        } else {
            range.start - (range.end - range.start).min(LOOK_BACK)
        };
        let since = match old.as_ref().and_then(|old| old.newest.as_ref()) {
            Some((newest, _)) => (*newest - OVERLAP).max(begin),
            None => begin,
        };
        let mut found = newest_entries(app, since, range.end).await?;
        // With more new entries than a window holds, these are the whole window.
        let old = old.filter(|old| found.cut_at.is_none() && old.goes_on(&found.entries, begin));
        let mut known = match old {
            Some(old) => old,
            None => {
                if since > begin && found.cut_at.is_none() {
                    found = newest_entries(app, begin, range.end).await?;
                }
                Self::with_open_runs(app, range).await?
            }
        };
        known.cut_at = found.cut_at.or(known.cut_at);
        for entry in found.entries.into_iter().rev() {
            known.add(entry);
        }
        known.trim(range);
        known.read_beginnings(app, range.end).await?;
        known.read_identities(app).await?;
        Ok(known)
    }

    /// Runs that began before the range and wrote nothing in it are only in this list.
    async fn with_open_runs(app: &AppInstance, range: &TimeRange) -> RustvelloResult<Self> {
        let mut known = Self {
            runs: HashMap::new(),
            cut_at: None,
            more_open: false,
            newest: None,
            began: Instant::now(),
        };
        if range.is_live() {
            for statuses in [RUNNING_STATUSES, WAITING_STATUSES] {
                let filter = RunFilter::default().with_statuses(statuses);
                let size = PageSize::new(MAX_OPEN);
                let open = app.orchestrator.list_runs(&filter, None, size).await?;
                known.more_open |= open.next.is_some();
                let runs = open.items.into_iter();
                known
                    .runs
                    .extend(runs.map(|run| (run.invocation_id, KnownRun::default())));
            }
        }
        Ok(known)
    }

    /// Whether the newest entry of the last look is still there. When it is not, somebody
    /// deleted runs.
    fn goes_on(&self, found: &[InvocationHistory], begin: DateTime<Utc>) -> bool {
        self.newest.as_ref().is_none_or(|(at, id)| {
            *at < begin
                || found
                    .iter()
                    .any(|entry| written(entry) == *at && entry.invocation_id == *id)
        })
    }

    fn add(&mut self, entry: InvocationHistory) {
        let at = written(&entry);
        if self.newest.as_ref().is_none_or(|(newest, _)| *newest < at) {
            self.newest = Some((at, entry.invocation_id.clone()));
        }
        let run = self.runs.entry(entry.invocation_id.clone()).or_default();
        run.add(entry);
    }

    /// Keep the entries that a window may have, the runs that ended in it and all open
    /// ones.
    fn trim(&mut self, range: &TimeRange) {
        self.cut_at = self.cut_at.filter(|at| *at > range.start);
        let from = self.cut_at.unwrap_or(range.start);
        let mut times: Vec<DateTime<Utc>> = self
            .runs
            .values()
            .flat_map(|run| &run.history)
            .map(written)
            .filter(|at| *at >= from)
            .collect();
        if times.len() > MAX_ENTRIES {
            times.sort_unstable();
            self.cut_at = Some(times[times.len() - MAX_ENTRIES]);
        }
        let from = self.cut_at.unwrap_or(range.start);
        self.runs.retain(|_, run| {
            run.is_open() || run.history.last().is_some_and(|last| time_of(last) >= from)
        });
    }

    async fn read_beginnings(
        &mut self,
        app: &AppInstance,
        end: DateTime<Utc>,
    ) -> RustvelloResult<()> {
        // Open runs first: without their beginning some would not be shown at all.
        let mut missing: Vec<(bool, InvocationId)> = self
            .runs
            .iter()
            .filter(|(_, run)| !run.was_asked && !run.has_beginning())
            .map(|(id, run)| (!run.is_open(), id.clone()))
            .collect();
        missing.sort_unstable();
        if missing.len() > MAX_BEGINNINGS {
            // The others come with the next look.
            missing.truncate(MAX_BEGINNINGS);
            self.more_open = true;
        }
        let missing: Vec<InvocationId> = missing.into_iter().map(|(_, id)| id).collect();
        for ids in missing.chunks(MAX_BATCH_IDS) {
            let size = PageSize::new(LAST_ENTRIES);
            let found = app.state_backend.get_histories(ids, size).await?;
            for (id, mut history) in found {
                let Some(run) = self.runs.get_mut(&id) else {
                    continue;
                };
                run.is_whole = history.len() < size.get();
                history.retain(|entry| written(entry) <= end);
                for entry in std::mem::replace(&mut run.history, history) {
                    run.add(entry);
                }
            }
            for id in ids {
                if let Some(run) = self.runs.get_mut(id) {
                    run.was_asked = true;
                }
            }
        }
        Ok(())
    }

    async fn read_identities(&mut self, app: &AppInstance) -> RustvelloResult<()> {
        let missing: Vec<InvocationId> = self
            .runs
            .iter()
            .filter(|(_, run)| run.identity.is_none())
            .map(|(id, _)| id.clone())
            .collect();
        for ids in missing.chunks(MAX_BATCH_IDS) {
            for stored in app.state_backend.get_invocations(ids).await? {
                if let Some(run) = self.runs.get_mut(&stored.invocation_id) {
                    let identity = Arc::new(RunIdentity::of(&stored));
                    run.identity = Some((identity, stored.created_at));
                }
            }
        }
        // Deleted between the two reads.
        self.runs.retain(|_, run| run.identity.is_some());
        Ok(())
    }

    /// How many open runs are not in the window, at least.
    async fn count_left_out(&self, app: &AppInstance) -> RustvelloResult<usize> {
        if !self.more_open {
            return Ok(0);
        }
        let counts = app.orchestrator.count_by_status(None, COUNT_MOST).await?;
        let open = count_of(&counts, RUNNING_STATUSES).number()
            + count_of(&counts, WAITING_STATUSES).number();
        let read = self
            .runs
            .values()
            .filter(|run| run.is_open() && !run.history.is_empty())
            .count();
        Ok(usize::try_from(open)
            .unwrap_or(usize::MAX)
            .saturating_sub(read))
    }

    fn runs(&self) -> Vec<ReadRun> {
        self.runs
            .iter()
            .filter(|(_, run)| !run.history.is_empty())
            .filter_map(|(id, run)| {
                let (identity, created) = run.identity.as_ref()?;
                let mut history = run.history.clone();
                // Entries of one moment keep the order in which they were stored.
                history.sort_by_key(time_of);
                Some(ReadRun {
                    id: id.clone(),
                    identity: Arc::clone(identity),
                    created: *created,
                    history,
                    gap: (!run.has_beginning()).then_some(0),
                })
            })
            .collect()
    }
}

struct Found {
    /// Newest first.
    entries: Vec<InvocationHistory>,
    /// There are more before this one.
    cut_at: Option<DateTime<Utc>>,
}

/// The newest entries from `start` to `end`, at most as many as a window may have.
async fn newest_entries(
    app: &AppInstance,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> RustvelloResult<Found> {
    let range = page::TimeRange::new(start, end);
    let mut entries: Vec<InvocationHistory> = Vec::new();
    let mut after = None;
    loop {
        let size = PageSize::new(MAX_ENTRIES - entries.len());
        let page = app
            .state_backend
            .history_page(range, after.as_ref(), size, Order::NewestFirst)
            .await?;
        entries.extend(page.items);
        after = page.next;
        if after.is_none() || entries.len() >= MAX_ENTRIES {
            break;
        }
    }
    let cut_at = after.and(entries.last()).map(written);
    Ok(Found { entries, cut_at })
}

#[cfg(test)]
pub(super) mod tests {
    use rustvello_core::payload::PayloadManager;
    use rustvello_mem::broker::MemBroker;
    use rustvello_mem::orchestrator::MemOrchestrator;
    use rustvello_mem::payload_store::MemPayloadStore;
    use rustvello_mem::state_backend::MemStateBackend;
    use rustvello_proto::call::{CallDTO, SerializedArguments};
    use rustvello_proto::config::{AppConfig, PayloadConfig};
    use rustvello_proto::identifiers::{RunnerId, TaskId};
    use rustvello_proto::invocation::InvocationDTO;
    use rustvello_proto::status::{InvocationStatus as S, InvocationStatusRecord};

    use super::*;
    use crate::runs::{RangeParams, RunState, WorkerState};

    pub(in crate::runs) fn app(app_id: &str) -> AppInstance {
        let payloads = Arc::new(MemPayloadStore::new());
        AppInstance {
            app_id: app_id.to_owned(),
            config: AppConfig::new(app_id),
            broker: Arc::new(MemBroker::new()),
            orchestrator: Arc::new(MemOrchestrator::new()),
            state_backend: Arc::new(MemStateBackend::new()),
            trigger_store: None,
            payloads: Arc::new(PayloadManager::new(payloads, PayloadConfig::default())),
            task_ids: Vec::new(),
            task_configs: HashMap::new(),
        }
    }

    pub(in crate::runs) fn state_of(apps: &[&AppInstance]) -> AppState {
        let by_id = apps.iter().map(|app| (app.app_id.clone(), (*app).clone()));
        AppState::new(by_id.collect(), &apps[0].app_id).unwrap()
    }

    fn last(preset: &str, now: DateTime<Utc>) -> TimeRange {
        let params = RangeParams {
            time_range: Some(preset.to_owned()),
            ..RangeParams::default()
        };
        TimeRange::parse(&params, now)
    }

    async fn write(app: &AppInstance, id: &str, status: S, slot: Option<&str>, at: DateTime<Utc>) {
        let mut record = InvocationStatusRecord::new(status, slot.map(RunnerId::from));
        record.timestamp = at;
        let entry = InvocationHistory::new(InvocationId::from(id), record, None);
        app.state_backend.add_history(&entry).await.unwrap();
    }

    pub(in crate::runs) async fn submit(app: &AppInstance, id: &str, at: DateTime<Utc>) {
        let task = TaskId::new("shop", "pay");
        let call = CallDTO::new(task.clone(), SerializedArguments::new());
        let id = InvocationId::from(id);
        let mut run = InvocationDTO::new(id.clone(), task, call.call_id.clone());
        run.created_at = at;
        app.state_backend
            .upsert_invocation(&run, &call)
            .await
            .unwrap();
        app.orchestrator
            .register_invocation_with_id(&id, &call, None)
            .await
            .unwrap();
        write(app, id.as_str(), S::Registered, None, at).await;
    }

    /// The run gets these statuses from a slot, all at one time.
    pub(in crate::runs) async fn run_at(
        app: &AppInstance,
        id: &str,
        slot: &str,
        at: DateTime<Utc>,
        statuses: &[S],
    ) {
        let runner = RunnerId::from(slot);
        for status in statuses {
            app.orchestrator
                .set_invocation_status(&InvocationId::from(id), *status, Some(&runner))
                .await
                .unwrap();
            write(app, id, *status, Some(slot), at).await;
        }
    }

    /// `run-a 3`: the runs with the number of their states, by id.
    fn told(known: &Known) -> Vec<String> {
        let runs = known.runs();
        let mut told: Vec<String> = runs
            .iter()
            .map(|run| format!("{} {}", run.id, run.history.len()))
            .collect();
        told.sort_unstable();
        told
    }

    #[test]
    fn a_range_that_moves_with_the_clock_is_one_window() {
        let now = Utc::now();
        let later = now + Duration::seconds(10);
        assert_eq!(key_of(&last("5m", now)), key_of(&last("5m", later)));
        assert_ne!(key_of(&last("5m", now)), key_of(&last("1h", now)));
        let fixed = |end| key_of(&TimeRange::fixed(now - Duration::hours(1), end));
        assert_ne!(fixed(now), fixed(later));
        assert_eq!(fixed(now), fixed(now));
    }

    /// One server can show several apps, and all of them have a "last 15 min".
    #[tokio::test]
    async fn two_apps_never_share_a_window() {
        let (one, two) = (app("one"), app("two"));
        let now = Utc::now();
        submit(&one, "a", now - Duration::seconds(1)).await;
        let state = state_of(&[&one, &two]);
        let range = last("15m", now);
        let of_one = load(&state, &one, &range).await.unwrap();
        let of_two = load(&state, &two, &range).await.unwrap();
        assert_eq!((of_one.runs.len(), of_two.runs.len()), (1, 0));
    }

    /// `late` shows what is read: it is stored after the first look, with a time long before
    /// it. Only a look that starts over can see it.
    #[tokio::test]
    async fn a_second_look_reads_only_what_is_new() {
        let app = app("shop");
        let now = Utc::now();
        let ago = |seconds| now - Duration::seconds(seconds);
        let range = last("15m", now);
        submit(&app, "first", ago(40)).await;
        let known = Known::read(&app, &range, None).await.unwrap();
        assert_eq!(told(&known), ["first 1"]);

        submit(&app, "late", ago(300)).await;
        submit(&app, "new", ago(20)).await;
        run_at(&app, "first", "slot-1", ago(10), &[S::Pending, S::Running]).await;
        let known = Known::read(&app, &range, Some(known)).await.unwrap();
        assert_eq!(told(&known), ["first 3", "new 1"], "no entry is twice");
        let known = Known::read(&app, &range, None).await.unwrap();
        assert_eq!(told(&known), ["first 3", "late 1", "new 1"]);
    }

    /// A button of the monitor deletes runs, or runs one again: the next look starts over.
    #[tokio::test]
    async fn a_cleared_window_is_read_again() {
        let app = app("shop");
        let now = Utc::now();
        let state = state_of(&[&app]);
        let range = last("15m", now);
        submit(&app, "first", now - Duration::seconds(40)).await;
        load(&state, &app, &range).await.unwrap();
        submit(&app, "late", now - Duration::seconds(300)).await;
        state.run_cache().clear();
        assert_eq!(load(&state, &app, &range).await.unwrap().runs.len(), 2);
    }

    /// Somebody else deleted what the last look had: its runs must not stay.
    #[tokio::test]
    async fn runs_that_are_gone_are_not_kept() {
        let (before, after) = (app("shop"), app("shop"));
        let now = Utc::now();
        let range = last("15m", now);
        submit(&before, "old", now - Duration::seconds(40)).await;
        submit(&after, "new", now - Duration::seconds(5)).await;
        let known = Known::read(&before, &range, None).await.unwrap();
        let known = Known::read(&after, &range, Some(known)).await.unwrap();
        assert_eq!(told(&known), ["new 1"]);
    }

    #[tokio::test]
    async fn a_window_with_too_many_entries_says_from_when_it_is_complete() {
        let app = app("shop");
        let now = Utc::now();
        let range = last("15m", now);
        let first = now - Duration::seconds(800);
        let at = |entry: usize| first + Duration::milliseconds(100 * entry as i64);
        submit(&app, "busy", now - Duration::hours(1)).await;
        let states = MAX_ENTRIES + 100;
        for entry in 0..states {
            let status = if entry % 2 == 0 { S::Running } else { S::Retry };
            write(&app, "busy", status, Some("slot-1"), at(entry)).await;
        }
        let known = Known::read(&app, &range, None).await.unwrap();
        assert_eq!(known.cut_at, Some(at(100)));
        let runs = known.runs();
        assert_eq!(
            (runs.len(), runs[0].gap),
            (1, Some(0)),
            "its beginning is missing"
        );

        write(&app, "busy", S::Running, Some("slot-1"), at(states)).await;
        let known = Known::read(&app, &range, Some(known)).await.unwrap();
        assert_eq!(known.cut_at, Some(at(101)), "the window moves on");
    }

    /// What a person sees who opens "last 5 min" while two workers are busy.
    #[tokio::test]
    async fn a_run_that_began_long_before_the_range_is_in_it() {
        let app = app("shop");
        let now = Utc::now();
        let ago = |minutes| now - Duration::minutes(minutes);
        for slot in ["slot-1", "slot-2"] {
            let context = StoredRunnerContext::current(slot, "TokioRunner");
            let stored = app.state_backend.store_runner_context(&context);
            stored.await.unwrap();
            let sign = RunnerId::from(slot);
            let alive = app.orchestrator.register_heartbeat(&sign, true);
            alive.await.unwrap();
        }
        submit(&app, "long", ago(60)).await;
        run_at(&app, "long", "slot-1", ago(59), &[S::Pending, S::Running]).await;
        submit(&app, "short", ago(30)).await;
        run_at(&app, "short", "slot-2", ago(29), &[S::Pending, S::Running]).await;
        run_at(&app, "short", "slot-2", ago(2), &[S::Success]).await;
        submit(&app, "over", ago(30)).await;
        let whole = [S::Pending, S::Running, S::Success];
        run_at(&app, "over", "slot-2", ago(20), &whole).await;

        let range = last("5m", now);
        let window = load(&state_of(&[&app]), &app, &range).await.unwrap();
        let ids: Vec<&str> = window.runs.iter().map(|run| run.id.as_str()).collect();
        assert_eq!(ids, ["long", "short"]);
        let long = &window.runs[0];
        assert_eq!((&long.state, long.attempts), (&RunState::Running, 1));
        let bar = long.segments.last().unwrap();
        assert_eq!((bar.start, bar.end), (ago(59), now), "over the whole range");
        assert_eq!(window.runs[1].submitted, ago(30));
        let states: Vec<WorkerState> = window.workers.iter().map(|one| one.state).collect();
        assert_eq!(states, [WorkerState::Answers, WorkerState::Answers]);
        assert_eq!((window.cut_at, window.more_open), (None, 0));
    }
}
