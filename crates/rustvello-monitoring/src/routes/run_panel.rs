//! One run in the column at the right of the list: what a person asks first about it.

use std::collections::{BTreeSet, HashSet};

use chrono::Duration;
use rustvello_core::page::{Count, PageSize, RunsOf, TriggerRunFilter, COUNT_MOST};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::config::ArgumentPrintMode;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatus;

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::routes::calls::{full_time, path_part};
use crate::routes::invocations::{load_steps_around, StepsAround};
use crate::routes::payloads::PayloadView;
use crate::runs::overview::Arguments;
use crate::runs::table::{self, Bar, Remark};
use crate::runs::task_stats::{option_list, option_words};
use crate::runs::texts::{error_texts, read_texts};
use crate::runs::why::{Facts, Origin};
use crate::runs::words::{self, seconds_between};
use crate::runs::{self, why, Run, RunState, RunWindow};
use crate::state::AppState;
use crate::view::count_words;
use crate::AppInstance;

/// Entries of the history, brothers and children in the column.
const PANEL_HISTORY: usize = 40;
const PANEL_FAMILY: usize = 12;
/// Characters of one value. The run page has all of it.
const PANEL_VALUE: usize = 2_000;
/// The class of a program that submits runs and works on none.
const EXTERNAL_RUNNER: &str = "ExternalRunner";

/// The column at the right: a run, or why there is none.
pub(super) struct PanelPlace {
    pub id: String,
    pub close_url: String,
    pub run: Option<RunPanel>,
    pub problem: String,
}

pub(super) struct RunPanel {
    pub id: String,
    pub id_short: String,
    pub task: String,
    pub task_id: String,
    pub state: &'static str,
    pub class: &'static str,
    pub remark: Remark,
    pub took: String,
    /// Empty when it did not wait, or did not run.
    pub waited: String,
    pub ran: String,
    pub attempts: String,
    pub worker: Option<WorkerName>,
    pub bars: Vec<Bar>,
    pub from: String,
    pub to: String,
    pub history: Vec<HistoryLine>,
    pub states: String,
    pub earlier: usize,
    pub arguments: Vec<(String, PayloadView)>,
    /// In place of the arguments: there are none, they are hidden or not readable.
    pub arguments_note: String,
    pub result: Option<PayloadView>,
    pub result_note: String,
    pub error: Option<String>,
    pub origin: OriginView,
    pub workflow: Option<WorkflowName>,
    pub family: Vec<FamilyLine>,
    /// How many others there are; empty when these are all.
    pub more_family: String,
    pub options: Option<Vec<(&'static str, String)>>,
    /// The options that are not the usual ones.
    pub option_words: String,
    pub timeline_url: String,
}

/// A worker process as the panel names it.
#[derive(Clone)]
pub(super) struct WorkerName {
    /// `web-1 · 3826`
    pub name: String,
    pub title: String,
    /// The id of its page and of its lane in the timeline; a client has none.
    pub id: Option<String>,
}

impl WorkerName {
    fn of_slot(window: &RunWindow, slot: &str) -> Self {
        match window.worker_of_slot(slot) {
            Some(worker) => Self {
                name: worker.name(),
                title: format!("{}, worker {}, slot {slot}", worker.name(), worker.id),
                id: Some(worker.id.clone()),
            },
            None => Self {
                name: words::id(slot),
                title: format!("{slot}: no record of this worker"),
                id: Some(slot.to_owned()),
            },
        }
    }

    /// Who submitted a run, when it is no worker of the window.
    fn of_caller(context: &StoredRunnerContext) -> Self {
        let name = format!("{} · {}", context.hostname, context.pid);
        let is_client = context.runner_cls == EXTERNAL_RUNNER;
        let worker = context
            .parent_runner_id
            .as_ref()
            .unwrap_or(&context.runner_id);
        Self {
            title: if is_client {
                format!("{name}, a client: {}", context.runner_id)
            } else {
                format!("{name}, worker {worker}, slot {}", context.runner_id)
            },
            id: (!is_client).then(|| worker.clone()),
            name,
        }
    }
}

pub(super) struct WorkflowName {
    pub id: String,
    pub id_short: String,
    pub task: String,
    pub task_id: String,
    /// This run is the first one of it.
    pub is_root: bool,
}

/// What started the run. At most one of the four is given.
#[derive(Default)]
pub(super) struct OriginView {
    pub parent: Option<ParentView>,
    /// Ids of the runs before a step, with their short form.
    pub steps: Vec<(String, String)>,
    pub more_steps: usize,
    pub trigger: Option<TriggerView>,
    pub client: Option<WorkerName>,
}

pub(super) struct ParentView {
    pub id: String,
    pub id_short: String,
    /// Its task, state and class, when it is still stored.
    pub known: Option<(String, &'static str, &'static str)>,
}

pub(super) struct TriggerView {
    pub url: String,
    pub id: String,
    pub id_short: String,
    /// Events and runs that met its conditions, with their short form.
    pub events: Vec<(String, String)>,
    pub runs: Vec<(String, String)>,
}

pub(super) struct HistoryLine {
    pub word: &'static str,
    pub class: &'static str,
    /// The stored name.
    pub stored: String,
    /// `08:26:28`, its milliseconds `.884`, and the whole time.
    pub at: String,
    pub ms: String,
    pub at_full: String,
    pub lasted: String,
    /// Percent of the longest one.
    pub width: String,
    pub worker: Option<WorkerName>,
    pub slot: String,
    /// Why it got the state; empty when nothing is known.
    pub reason: String,
    /// The reason says nothing new: a narrow panel leaves it out.
    pub plain: bool,
}

pub(super) struct FamilyLine {
    pub id: String,
    /// 0 for the parent, 1 for its children, 2 for the children of this run.
    pub depth: usize,
    pub this: bool,
    pub task: String,
    pub arguments: Arguments,
    pub state: &'static str,
    pub class: &'static str,
    pub took: String,
}

/// `close_url` is the list without the column.
pub(super) async fn load_panel(
    state: &AppState,
    app: &AppInstance,
    id: &str,
    close_url: String,
) -> PanelPlace {
    let (run, problem) = match runs::load_run(state, app, &InvocationId::from(id)).await {
        Ok(Some(window)) => (read_panel(state, app, &window, id).await, String::new()),
        Ok(None) => (None, String::new()),
        Err(error) => (None, format!("The run could not be read: {error}")),
    };
    PanelPlace {
        id: id.to_owned(),
        close_url,
        problem: if run.is_none() && problem.is_empty() {
            "There is no run with this id.".to_owned()
        } else {
            problem
        },
        run,
    }
}

/// How long a run took, or how long ago it was submitted.
fn took(run: &Run, window: &RunWindow) -> String {
    let end = run.ended().unwrap_or(window.as_of());
    words::duration(seconds_between(run.submitted, end))
}

impl OriginView {
    /// The same for the text of the first state. `before`: runs that a step waited for.
    fn kind(&self, before: usize) -> Origin {
        if before > 0 {
            Origin::Steps(before)
        } else if self.parent.is_some() {
            Origin::Run
        } else if self.client.is_some() {
            Origin::Outside
        } else {
            Origin::Unknown
        }
    }
}

/// The slot that wrote an entry, or the client.
fn slot_of(entry: &InvocationHistory) -> Option<&str> {
    let slot = entry.status_record.runner_id.as_ref();
    slot.or(entry.runner_id.as_ref()).map(RunnerId::as_str)
}

/// The client or the older worker that submitted a run, when the window has no
/// worker for it.
async fn read_caller(
    app: &AppInstance,
    window: &RunWindow,
    run: &Run,
) -> Option<StoredRunnerContext> {
    let slot = run.history.first().and_then(slot_of)?;
    if window.worker_of_slot(slot).is_some() {
        return None;
    }
    app.state_backend
        .get_runner_context(slot)
        .await
        .ok()
        .flatten()
}

/// The trigger run that started a run, with what met its conditions.
async fn read_trigger(app: &AppInstance, run: &Run) -> Option<TriggerView> {
    let filter = TriggerRunFilter {
        started: Some(InvocationId::from(run.id.as_str())),
        // It is claimed right before it submits the run.
        start: Some(run.submitted - Duration::minutes(10)),
        end: Some(run.submitted + Duration::minutes(1)),
        ..TriggerRunFilter::default()
    };
    let store = app.trigger_store.as_ref()?;
    let found = store
        .list_trigger_runs(&filter, None, PageSize::new(1))
        .await
        .map_err(|error| tracing::warn!(%error, "cannot read what triggered a run"))
        .ok()?;
    let trigger = found.items.into_iter().next()?;
    let id = trigger.trigger_run_id.to_string();
    let named = |ids: BTreeSet<String>| -> Vec<(String, String)> {
        ids.into_iter()
            .take(PANEL_FAMILY)
            .map(|id| {
                let short = words::id(&id);
                (id, short)
            })
            .collect()
    };
    let events = trigger.participants.iter();
    let events = events.filter_map(|participant| participant.event_id.clone());
    let runs = trigger.participants.iter();
    let runs = runs.filter_map(|participant| participant.source_invocation_id.as_ref());
    Some(TriggerView {
        url: format!("/trigger-runs/{}", path_part(&id)),
        id_short: words::id(&id),
        events: named(events.collect()),
        runs: named(runs.map(ToString::to_string).collect()),
        id,
    })
}

/// What started the run. The trigger runs are only read when nothing else is known:
/// a store may have to look through all of them.
async fn read_origin(
    app: &AppInstance,
    run: &Run,
    steps: StepsAround,
    family: &[FamilyLine],
    caller: Option<&WorkerName>,
) -> OriginView {
    if !steps.before.is_empty() {
        return OriginView {
            more_steps: steps.more_before,
            steps: steps
                .before
                .into_iter()
                .map(|id| {
                    let short = words::id(&id);
                    (id, short)
                })
                .collect(),
            ..OriginView::default()
        };
    }
    if let Some(parent) = &run.identity.parent {
        let stored = family.iter().find(|line| line.id == *parent);
        return OriginView {
            parent: Some(ParentView {
                id: parent.clone(),
                id_short: words::id(parent),
                known: stored.map(|line| (line.task.clone(), line.state, line.class)),
            }),
            ..OriginView::default()
        };
    }
    if let Some(client) = caller.filter(|caller| caller.id.is_none()) {
        return OriginView {
            client: Some(client.clone()),
            ..OriginView::default()
        };
    }
    OriginView {
        trigger: read_trigger(app, run).await,
        ..OriginView::default()
    }
}

async fn read_panel(
    state: &AppState,
    app: &AppInstance,
    window: &RunWindow,
    id: &str,
) -> Option<RunPanel> {
    let run = window.run(id)?;
    let typed = InvocationId::from(id);
    let failed = run.state == RunState::Failed;
    let ((arguments, arguments_note), result, error, (family, more_family), steps, caller) = tokio::join!(
        read_values(app, &run.identity.call_id),
        app.state_backend.get_result(&typed),
        async { error_texts(app, &[run]).await.remove(id) },
        read_family(state, app, run),
        load_steps_around(app, &typed),
        read_caller(app, window, run),
    );
    let caller = caller.as_ref().map(WorkerName::of_caller);
    let before = steps.before.len() + steps.more_before;
    let origin = read_origin(app, run, steps, &family, caller.as_ref()).await;
    let (result, result_note) = match result {
        Ok(Some(payload)) => (Some(PayloadView::of(&payload, PANEL_VALUE)), String::new()),
        Ok(None) if run.state == RunState::Done => (None, "No result is stored.".to_owned()),
        Ok(None) => (None, String::new()),
        Err(error) => (None, format!("The result could not be read: {error}")),
    };
    let options = app.task_config(run.task_id());
    let remark = Remark::of(run, window, options, error.as_deref());
    let took = took(run, window);
    let end = window.as_of();
    let timeline = TimeWindow::fit_default(run.submitted, end);
    let app_recoveries = app.config.max_invocation_recoveries;
    let process = |slot: &str| window.slot_name(slot);
    let facts = Facts {
        worker: &process,
        dead_after: app.config.runner_dead_after_seconds as f64,
        origin: origin.kind(before),
        waiting: None,
        config: options,
        max_recoveries: options.and_then(|options| {
            options
                .max_recoveries
                .or_else(|| (app_recoveries > 0).then_some(app_recoveries))
        }),
        result_size: result.as_ref().map(|result| result.size),
        error_type: error
            .as_deref()
            .and_then(|error| error.split_once(": "))
            .map(|(kind, _)| kind),
    };
    let some_time = |seconds: f64| {
        if seconds < 0.001 {
            String::new()
        } else {
            words::duration(seconds)
        }
    };
    Some(RunPanel {
        id: run.id.clone(),
        id_short: words::id(&run.id),
        task: run.task().to_owned(),
        task_id: run.task_id().to_owned(),
        state: run.state.word(),
        class: run.state.class(),
        // The whole error stands below.
        remark: if failed { Remark::default() } else { remark },
        took: if run.state.is_final() {
            format!("took {took}")
        } else {
            format!("submitted {took} ago")
        },
        waited: some_time(run.waited()),
        ran: some_time(run.ran()),
        attempts: if run.gap.is_some() {
            format!(
                "at least {}",
                attempts_in_words(run.attempts, run.recovered)
            )
        } else {
            attempts_in_words(run.attempts, run.recovered)
        },
        // Nobody has a run that waits.
        worker: run
            .last_slot()
            .filter(|_| !matches!(run.state, RunState::Waiting(_)))
            .map(|slot| WorkerName::of_slot(window, slot)),
        bars: table::bars(&run.segments, run.submitted, end),
        from: words::clock_ms(run.submitted, end),
        to: words::clock_ms(end, end),
        history: history_lines(run, window, &facts, caller.as_ref()),
        states: if run.gap.is_some() {
            format!("more than {} states", run.history.len())
        } else {
            words::count(run.history.len(), "state", "states")
        },
        earlier: run.history.len().saturating_sub(PANEL_HISTORY),
        arguments,
        arguments_note,
        result,
        result_note,
        error,
        origin,
        workflow: run
            .identity
            .workflow
            .as_ref()
            .map(|(workflow, task)| WorkflowName {
                id: workflow.clone(),
                id_short: words::id(workflow),
                task: words::task(task).to_owned(),
                task_id: task.clone(),
                is_root: *workflow == run.id,
            }),
        family,
        more_family,
        options: options.map(|options| option_list(options, &app.config)),
        option_words: options
            .map(option_words)
            .filter(|words| words != "–")
            .unwrap_or_else(|| "the usual ones".to_owned()),
        timeline_url: MonitoringLink::new(MonitoringDestination::Timeline)
            .with_scope(
                MonitoringScope::default()
                    .with_invocation(id)
                    .with_time(timeline),
            )
            .with_selected_invocation(id)
            .href(),
    })
}

/// `5 attempts, 1 after a dead worker`; empty for a run that never ran.
fn attempts_in_words(attempts: usize, recovered: usize) -> String {
    match (attempts, recovered) {
        (0, _) => String::new(),
        (_, 0) => words::count(attempts, "attempt", "attempts"),
        _ => format!(
            "{}, {recovered} after a dead worker",
            words::count(attempts, "attempt", "attempts")
        ),
    }
}

fn history_lines(
    run: &Run,
    window: &RunWindow,
    facts: &Facts<'_>,
    caller: Option<&WorkerName>,
) -> Vec<HistoryLine> {
    let time_of = |entry: &InvocationHistory| entry.status_record.timestamp;
    let now = window.as_of();
    let lasted: Vec<f64> = run
        .history
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            if run.gap == Some(index + 1) {
                // What came next was not read.
                return 0.0;
            }
            let next = run.history.get(index + 1).map_or(now, time_of);
            seconds_between(time_of(entry), next).max(0.0)
        })
        .collect();
    let longest = lasted.iter().copied().fold(0.0, f64::max);
    let last = run.history.len().saturating_sub(1);
    run.history
        .iter()
        .enumerate()
        .skip(run.history.len().saturating_sub(PANEL_HISTORY))
        .map(|(index, entry)| {
            let status = entry.status_record.status;
            // A workflow that sleeps has the stored status of a failed attempt.
            let word = if why::is_wait(run, index, None) {
                "Waiting"
            } else {
                words::status(status)
            };
            let ended = index == last && run.state.is_final();
            let slot = slot_of(entry);
            let worker = slot.map(|slot| match caller {
                Some(caller) if index == 0 => caller.clone(),
                _ => WorkerName::of_slot(window, slot),
            });
            let mut reason = table::state_reason(run, index, facts);
            if index == 0 && facts.origin == Origin::Run {
                // Its name stands under "What started it".
                reason = reason.replacen("started by", "started by another run", 1);
            }
            HistoryLine {
                word,
                class: words::status_class(status),
                stored: format!("{status:?}"),
                at: words::clock(time_of(entry), now),
                ms: time_of(entry).format("%.3f").to_string(),
                at_full: full_time(time_of(entry)),
                lasted: if ended {
                    "end".to_owned()
                } else {
                    words::duration(lasted[index])
                },
                width: table::percent(if ended || longest <= 0.0 {
                    0.0
                } else {
                    lasted[index] / longest * 100.0
                }),
                worker,
                slot: slot.unwrap_or_default().to_owned(),
                plain: says_nothing_new(status, &reason),
                reason,
            }
        })
        .collect()
}

/// Whether the state, its time and the other parts of the panel already say it.
fn says_nothing_new(status: InvocationStatus, reason: &str) -> bool {
    match status {
        InvocationStatus::Registered | InvocationStatus::Success => true,
        InvocationStatus::Pending => !reason.starts_with("waited"),
        InvocationStatus::Running => !reason.contains(", "),
        _ => reason.is_empty(),
    }
}

/// The arguments one by one, or a note in their place.
async fn read_values(app: &AppInstance, call_id: &str) -> (Vec<(String, PayloadView)>, String) {
    let problem = |reason: String| {
        let note = format!("The arguments could not be read: {reason}");
        (Vec::new(), note)
    };
    let id = match call_id.parse::<CallId>() {
        Ok(id) => id,
        Err(error) => return problem(error.to_string()),
    };
    let arguments = match app.state_backend.get_call(&id).await {
        Ok(call) => call.serialized_arguments,
        Err(error) => return problem(error.to_string()),
    };
    if arguments.0.is_empty() {
        return (Vec::new(), "none".to_owned());
    }
    let mode = app.config.argument_print_mode;
    match mode {
        ArgumentPrintMode::Full | ArgumentPrintMode::Truncated => (
            arguments
                .0
                .iter()
                .map(|(name, value)| (name.clone(), PayloadView::of(value, PANEL_VALUE)))
                .collect(),
            String::new(),
        ),
        // The app hides the values.
        _ => (Vec::new(), arguments.display(mode, 0)),
    }
}

/// The last children of a run, and how many it has.
async fn children_of(app: &AppInstance, id: InvocationId) -> (Vec<InvocationId>, Count) {
    let of = RunsOf::Parent(id);
    let store = &app.state_backend;
    // One more than is shown: this run can be among its brothers.
    let size = PageSize::new(PANEL_FAMILY + 1);
    let read = tokio::try_join!(
        store.list_related(&of, None, size),
        store.count_related(&of, COUNT_MOST),
    );
    match read {
        Ok((page, count)) => {
            let ids = page.items.into_iter().map(|run| run.invocation_id);
            (ids.collect(), count)
        }
        Err(error) => {
            tracing::warn!(%error, "cannot read the children of a run");
            (Vec::new(), Count::Exact(0))
        }
    }
}

/// The parent, its last children beside this run, and the last children of this run. Then
/// how many more there are, empty when these are all.
async fn read_family(state: &AppState, app: &AppInstance, run: &Run) -> (Vec<FamilyLine>, String) {
    let this = InvocationId::from(run.id.as_str());
    let parent = run.identity.parent.as_deref().map(InvocationId::from);
    let ((children, own), (brothers, others)) =
        tokio::join!(children_of(app, this.clone()), async {
            match parent.clone() {
                Some(parent) => children_of(app, parent).await,
                None => (Vec::new(), Count::Exact(0)),
            }
        });
    if parent.is_none() && children.is_empty() {
        return (Vec::new(), String::new());
    }
    let brothers: Vec<InvocationId> = brothers
        .into_iter()
        .filter(|id| *id != this)
        .take(PANEL_FAMILY)
        .collect();
    let children: HashSet<String> = children
        .iter()
        .take(PANEL_FAMILY)
        .map(ToString::to_string)
        .collect();
    // This run is one of the children of its parent.
    let shown = brothers.len() + children.len() + usize::from(parent.is_some());
    let more = more_words(&[own, others], shown);

    let mut ids = vec![this];
    ids.extend(parent);
    ids.extend(brothers);
    ids.extend(children.iter().map(|id| InvocationId::from(id.as_str())));
    let window = match runs::load_ids(state, app, ids, None).await {
        Ok(Some(window)) => window,
        Ok(None) => return (Vec::new(), more),
        Err(error) => {
            tracing::warn!(%error, "cannot read the family of a run");
            return (Vec::new(), more);
        }
    };
    let members: Vec<&Run> = window.runs.iter().collect();
    let mut texts = read_texts(app, &members).await;
    let mut line = |member: &Run, depth: usize| FamilyLine {
        id: member.id.clone(),
        depth,
        this: member.id == run.id,
        task: member.task().to_owned(),
        arguments: texts.remove(&member.id).unwrap_or_default().arguments,
        state: member.state.word(),
        class: member.state.class(),
        took: took(member, &window),
    };
    // The window has them in the order of their submission.
    let mut lines = Vec::new();
    let parent_id = run.identity.parent.as_deref();
    for member in &window.runs {
        if Some(member.id.as_str()) == parent_id {
            lines.insert(0, line(member, 0));
        } else if member.id == run.id {
            lines.push(line(member, 1));
            for child in window.runs.iter().filter(|run| children.contains(&run.id)) {
                lines.push(line(child, 2));
            }
        } else if !children.contains(&member.id) {
            lines.push(line(member, 1));
        }
    }
    (lines, more)
}

/// How many of these are not among the `shown` ones; empty for none.
fn more_words(counts: &[Count], shown: usize) -> String {
    let all: u64 = counts.iter().copied().map(Count::number).sum();
    let left = all.saturating_sub(shown as u64);
    if counts
        .iter()
        .any(|count| matches!(count, Count::AtLeast(_)))
    {
        count_words(Count::AtLeast(left))
    } else if left > 0 {
        count_words(Count::Exact(left))
    } else {
        String::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run that nobody is known to have started must not name another run.
    #[test]
    fn the_origin_is_what_is_known_and_no_more() {
        assert_eq!(OriginView::default().kind(0), Origin::Unknown);
        assert_eq!(OriginView::default().kind(2), Origin::Steps(2));
        let client = OriginView {
            client: Some(WorkerName {
                name: "web-1 · 4711".to_owned(),
                title: String::new(),
                id: None,
            }),
            ..OriginView::default()
        };
        assert_eq!(client.kind(0), Origin::Outside);
        let parent = OriginView {
            parent: Some(ParentView {
                id: "a".to_owned(),
                id_short: "a".to_owned(),
                known: None,
            }),
            ..OriginView::default()
        };
        assert_eq!(parent.kind(0), Origin::Run);
    }

    #[test]
    fn a_large_family_is_counted_without_the_shown_ones() {
        assert_eq!(more_words(&[Count::Exact(3), Count::Exact(1)], 4), "");
        assert_eq!(more_words(&[Count::Exact(1_300)], 12), "1,288");
        let many = [Count::AtLeast(10_000), Count::Exact(0)];
        assert_eq!(more_words(&many, 12), "9,988+");
    }

    #[test]
    fn attempts_name_the_dead_worker_and_plain_reasons_are_known() {
        assert_eq!(attempts_in_words(0, 1), "");
        assert_eq!(attempts_in_words(1, 0), "1 attempt");
        assert_eq!(attempts_in_words(5, 1), "5 attempts, 1 after a dead worker");

        use InvocationStatus as S;
        assert!(says_nothing_new(S::Pending, "left queue media after 3 ms"));
        assert!(!says_nothing_new(
            S::Pending,
            "waited 2 min for its rate limit"
        ));
        assert!(says_nothing_new(S::Running, "attempt 1"));
        assert!(!says_nothing_new(
            S::Running,
            "attempt 1, cut off: its worker died"
        ));
        assert!(!says_nothing_new(
            S::Failed,
            "attempt 2 of 2 failed, none left"
        ));
    }

    #[test]
    fn a_caller_is_a_client_or_the_worker_above_its_slot() {
        let mut context: StoredRunnerContext = serde_json::from_value(serde_json::json!({
            "runner_cls": EXTERNAL_RUNNER,
            "runner_id": "slot-1",
            "pid": 4711,
            "hostname": "web-1",
            "thread_id": 1,
            "started_at": "2026-01-01T12:00:00Z",
            "parent_runner_id": null,
            "parent_runner_cls": null,
        }))
        .unwrap();
        let client = WorkerName::of_caller(&context);
        assert_eq!(client.name, "web-1 · 4711");
        assert!(client.id.is_none());
        context.runner_cls = "PythonWorker".to_owned();
        context.parent_runner_id = Some("worker-1".to_owned());
        let worker = WorkerName::of_caller(&context);
        assert_eq!(worker.id.as_deref(), Some("worker-1"));
    }
}
