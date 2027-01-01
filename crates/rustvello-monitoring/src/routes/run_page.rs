//! The page of one run: its whole life on one screen.
//!
//! The states and their bars come from [`crate::runs`], the words beside a state from
//! [`crate::runs::why`]. Large values stay references: nothing is loaded from the
//! payload store here.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use askama::Template;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Duration, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::history_note::HistoryNote;
use rustvello_core::page::{Count, Page, PageSize, RunCursor, RunsOf, COUNT_MOST};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_core::suspension::Waiting;
use rustvello_proto::call::CallDTO;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{CallId, InvocationId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory};
use rustvello_proto::payload::{human_size, Payload};
use rustvello_proto::rate::RateLimitBy;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::routes::calls::full_time;
use crate::routes::invocations::{
    load_steps_around, load_waits_for, route_of, NextStep, StepsAround, WaitsFor,
};
use crate::routes::payloads::PayloadView;
use crate::routes::rate_limits::{limit_in_words, load_run_rate_wait, RunRateWait};
use crate::runs::table::state_reason;
use crate::runs::why::{self, planned, Facts, Origin};
use crate::runs::{
    self, begins_attempt, history_note, words, Activity, Run, RunIdentity, RunState, RunWindow,
    Segment, WaitReason,
};
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::util::waiting::{count_retries, load_waiting, waiting_text};
use crate::util::workers::{load_contexts, runner_of};
use crate::view::count_words;
use crate::AppInstance;

/// Parent, siblings and children on the page, this run included.
const MAX_FAMILY: usize = 50;
/// Runs named in "waits for".
const MAX_WAITED: usize = 10;
/// Characters of a value in a line; the rest unfolds.
const VALUE_CHARS: usize = 160;
/// Characters of the arguments beside the name of a relative.
const ARGUMENTS_CHARS: usize = 60;
/// Percent of a bar below which two pieces cannot be told apart.
const FINEST: f64 = 0.1;
/// Percent of the life bar that one character of a label needs, at its smallest width.
const LABEL_CHAR: f64 = 0.62;
/// Times below the life bar, at equal distances.
const MARKS: i32 = 7;
const EXTERNAL_RUNNER: &str = "ExternalRunner";

// ---------------------------------------------------------------------------
// What the template shows
// ---------------------------------------------------------------------------

#[derive(Template)]
#[template(path = "invocations/detail.html")]
struct RunPage {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    id: String,
    /// Why there is no run to show.
    problem: Option<String>,
    run: Option<RunView>,
}

struct RunView {
    id: String,
    short: String,
    task: String,
    task_id: String,
    state: &'static str,
    state_class: &'static str,
    /// The stored name of the state.
    stored: String,
    fact: String,
    timeline_url: String,
    /// Another place in the queue would start it.
    can_rerun: bool,
    /// It goes on, so the page reads it again.
    is_open: bool,
    /// What could not be read.
    problems: Vec<String>,
    life: Option<Life>,
    history_fact: String,
    rows: Vec<StateRow>,
    family: Family,
    waits: Vec<WaitLine>,
    waited: Vec<RunLink>,
    waited_more: usize,
    steps: Steps,
    error: Option<ErrorView>,
    arguments: Option<Vec<Value>>,
    result: Option<Value>,
    carry: Option<Value>,
    options: Option<Vec<(&'static str, String)>>,
    call: Option<CallLink>,
    workflow: Option<WorkflowLink>,
}

/// One bar for the whole life.
struct Life {
    labels: Vec<Mark>,
    bars: Vec<Bar>,
    times: Vec<Mark>,
}

struct Mark {
    left: String,
    text: String,
    /// `first` and `last` stay inside the bar, the others are centred.
    edge: &'static str,
}

struct Bar {
    left: String,
    width: String,
    class: &'static str,
    title: String,
}

struct StateRow {
    /// States were left out before this one.
    gap: bool,
    /// Empty after a gap: nobody counted what is in it.
    number: String,
    word: &'static str,
    class: &'static str,
    stored: String,
    time: String,
    /// The whole date and time.
    time_full: String,
    /// Empty when the next state is not on the page.
    stayed: String,
    /// Percent of the longest stay; the last state of a run that ended has none.
    bar: Option<String>,
    /// A new attempt begins here.
    begins: bool,
    worker: Option<WorkerCell>,
    why: String,
    /// The whole note, when the text is shorter.
    why_title: String,
    started_by: Option<RunLink>,
}

struct WorkerCell {
    id: String,
    short: String,
    host: String,
    place: String,
    title: String,
    /// The slot and its thread, for the title of the short id.
    slot: String,
    /// A caller has no page of its own.
    has_page: bool,
}

struct RunLink {
    id: String,
    short: String,
    task: String,
    note: String,
}

struct WaitLine {
    text: String,
    link: Option<(&'static str, String)>,
}

struct Steps {
    before_word: &'static str,
    before: Vec<RunLink>,
    more_before: usize,
    next: Vec<RunLink>,
    more_next: bool,
}

struct Family {
    fact: String,
    rows: Vec<FamilyRow>,
    /// Text and address of the runs that are not shown.
    rest: Vec<(String, String)>,
}

struct FamilyRow {
    link: RunLink,
    task_id: String,
    arguments: String,
    state: &'static str,
    state_class: &'static str,
    took: String,
    bars: Vec<Bar>,
    depth: usize,
    is_this: bool,
}

struct ErrorView {
    kind: String,
    message: String,
    /// Words for its length, and the text.
    traceback: Option<(String, String)>,
    from: String,
    others_url: String,
}

struct Value {
    name: String,
    text: String,
    /// The whole text when `text` is cut.
    full: Option<String>,
    /// Loads a stored value.
    link: Option<String>,
    size: String,
}

struct CallLink {
    id: String,
    short: String,
    url: String,
}

struct WorkflowLink {
    id: String,
    short: String,
    task: String,
    task_id: String,
    /// This run defines it.
    is_root: bool,
    timeline_url: String,
}

// ---------------------------------------------------------------------------
// Handler and reads
// ---------------------------------------------------------------------------

/// `/invocations/{id}`
pub async fn detail(
    State(state): State<AppState>,
    Path(inv_id): Path<String>,
) -> AppResult<Response> {
    let app = get_active_app(&state)?;
    let id = InvocationId::from_string(inv_id.as_str());
    let (status, problem, run) = match read(&state, &app, id).await {
        Ok(Some(found)) => (
            StatusCode::OK,
            None,
            Some(found.view(&app, state.read_only())),
        ),
        Ok(None) => (StatusCode::NOT_FOUND, Some(not_found(&app, &inv_id)), None),
        Err(error) => {
            tracing::error!(%error, invocation_id = %inv_id, "run page: cannot read the run");
            let problem = format!("The run {inv_id} could not be read: {error}");
            (StatusCode::INTERNAL_SERVER_ERROR, Some(problem), None)
        }
    };
    let page = RunPage {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "invocations",
        id: inv_id,
        problem,
        run,
    };
    let mut response = HtmlTemplate(page).into_response();
    // A page that cannot be rendered keeps its own error.
    if response.status() == StatusCode::OK {
        *response.status_mut() = status;
    }
    Ok(response)
}

fn not_found(app: &AppInstance, id: &str) -> String {
    let hours = app.config.auto_final_invocation_purge_hours;
    let kept = if hours > 0.0 {
        format!(
            " Finished runs are removed after {}.",
            planned(hours * 3600.0)
        )
    } else {
        String::new()
    };
    format!("There is no run {id} in the app {}.{kept}", app.app_id)
}

/// Everything read for one page.
struct Found {
    id: InvocationId,
    status: InvocationStatus,
    /// `None` without a stored history.
    window: Option<RunWindow>,
    /// `None` for a step that did not start: only its join is stored.
    identity: Option<Arc<RunIdentity>>,
    around: StepsAround,
    waiting: Option<Waiting>,
    waits_for: Option<WaitsFor>,
    rate_wait: Option<RunRateWait>,
    retries: usize,
    result: Option<Payload>,
    error: Option<TaskError>,
    carry: Option<Payload>,
    call: Option<CallDTO>,
    contexts: HashMap<String, StoredRunnerContext>,
    relatives: Relatives,
    problems: Vec<String>,
}

async fn read(
    state: &AppState,
    app: &AppInstance,
    id: InvocationId,
) -> RustvelloResult<Option<Found>> {
    let (window, around) =
        tokio::join!(runs::load_run(state, app, &id), load_steps_around(app, &id));
    let window = window?;
    let run = window.as_ref().and_then(|window| window.runs.first());
    let stored = if run.is_some() {
        None
    } else {
        match app.state_backend.get_invocation(&id).await {
            Ok(stored) => Some(stored),
            Err(RustvelloError::InvocationNotFound { .. }) => None,
            Err(error) => return Err(error),
        }
    };
    let last = run.and_then(|run| run.history.last());
    let status = match (last, &stored) {
        (Some(last), _) => last.status_record.status,
        (None, Some(stored)) => app
            .orchestrator
            .get_invocation_status(&id)
            .await
            .map_or(stored.status, |record| record.status),
        (None, None) if around.task_id.is_some() => InvocationStatus::Pending,
        (None, None) => return Ok(None),
    };
    let identity = run
        .map(|run| Arc::clone(&run.identity))
        .or_else(|| stored.map(|stored| Arc::new(RunIdentity::of(&stored))));
    let history = run.map(|run| run.history.as_slice()).unwrap_or_default();
    let call_id = identity
        .as_ref()
        .and_then(|identity| identity.call_id.parse::<CallId>().ok());
    let gap = run.and_then(|run| run.gap);
    let runner_ids: HashSet<String> = history.iter().filter_map(runner_of).collect();
    let parent = identity
        .as_ref()
        .and_then(|identity| identity.parent.clone());

    let store = &app.state_backend;
    let (waiting, waits_for, rate_wait, retries, result, error, carry, call, contexts, relatives) = tokio::join!(
        load_waiting(app, &id, status),
        load_waits_for(app, &id, status),
        load_run_rate_wait(app, &id, status),
        count_retries(app, &id, history, gap),
        store.get_result(&id),
        store.get_error(&id),
        store.get_retry_carry(&id),
        load_call(app, call_id.as_ref()),
        load_contexts(app, runner_ids),
        load_relatives(state, app, &id, parent),
    );
    let mut problems = Vec::new();
    let result = or_problem(&mut problems, "The result", result);
    let error = or_problem(&mut problems, "The error", error);
    let carry = or_problem(&mut problems, "The value for the next attempt", carry);
    let call = or_problem(&mut problems, "The arguments", call);
    let relatives = or_problem(&mut problems, "Parent and children", relatives);
    Ok(Some(Found {
        id,
        status,
        window,
        identity,
        around,
        waiting,
        waits_for,
        rate_wait,
        retries,
        result,
        error,
        carry,
        call,
        contexts,
        relatives,
        problems,
    }))
}

/// A part that cannot be read is named on the page, the rest is still shown.
fn or_problem<T: Default>(problems: &mut Vec<String>, what: &str, read: RustvelloResult<T>) -> T {
    match read {
        Ok(value) => value,
        // A step that did not start has nothing stored yet.
        Err(RustvelloError::InvocationNotFound { .. }) => T::default(),
        Err(error) => {
            problems.push(format!("{what} could not be read: {error}"));
            T::default()
        }
    }
}

async fn load_call(app: &AppInstance, id: Option<&CallId>) -> RustvelloResult<Option<CallDTO>> {
    match id {
        Some(id) => app.state_backend.get_call(id).await.map(Some),
        None => Ok(None),
    }
}

/// The parent, the runs it started, and the runs this one started.
#[derive(Default)]
struct Relatives {
    parent: Option<String>,
    /// Shown runs that this one started.
    children: HashSet<String>,
    /// All runs that this one started, and all that its parent started. `None` when all
    /// of them are on the page.
    all_children: Option<Count>,
    all_siblings: Option<Count>,
    window: Option<RunWindow>,
    /// Arguments in a few words, by run.
    arguments: HashMap<String, String>,
}

async fn load_relatives(
    state: &AppState,
    app: &AppInstance,
    id: &InvocationId,
    parent: Option<String>,
) -> RustvelloResult<Relatives> {
    let store = &app.state_backend;
    let parent_id = parent.as_deref().map(InvocationId::from_string);
    let room = MAX_FAMILY - 2;
    let of_this = RunsOf::Parent(id.clone());
    let (siblings, children) = tokio::join!(
        async {
            match &parent_id {
                Some(parent) => load_siblings(app, id, parent, room).await,
                None => Ok((Vec::new(), None)),
            }
        },
        store.list_related(&of_this, None, PageSize::new(room)),
    );
    let ((siblings, all_siblings), children) = (siblings?, children?);
    if parent_id.is_none() && children.items.is_empty() {
        return Ok(Relatives::default());
    }
    let all_children = if children.next.is_some() {
        Some(store.count_related(&of_this, COUNT_MOST).await?)
    } else {
        None
    };
    let children = ids_of(children);
    let (sibling_count, child_count) = (siblings.len(), children.len());
    let (mut ids, children) = nearest(id, siblings, children, room);
    // Those that were read and found no room are missing on the page too.
    let all_siblings = all_siblings
        .or_else(|| (ids.len() < sibling_count).then_some(Count::Exact(sibling_count as u64)));
    let all_children = all_children
        .or_else(|| (children.len() < child_count).then_some(Count::Exact(child_count as u64)));
    if !ids.contains(id) {
        ids.push(id.clone());
    }
    ids.extend(children.iter().cloned());
    ids.extend(parent_id);
    let window = runs::load_ids(state, app, ids, None).await?;
    let arguments = load_arguments(app, window.as_ref()).await;
    Ok(Relatives {
        parent,
        children: children.iter().map(ToString::to_string).collect(),
        all_children,
        all_siblings,
        window,
        arguments,
    })
}

/// The runs that `parent` started: the last ones, or `id` and those before it when it is
/// not among them. With their number when there are more.
async fn load_siblings(
    app: &AppInstance,
    id: &InvocationId,
    parent: &InvocationId,
    room: usize,
) -> RustvelloResult<(Vec<InvocationId>, Option<Count>)> {
    let store = &app.state_backend;
    let of_parent = RunsOf::Parent(parent.clone());
    let size = PageSize::new(room);
    let last = store.list_related(&of_parent, None, size).await?;
    if last.next.is_none() {
        return Ok((ids_of(last), None));
    }
    let all = store.count_related(&of_parent, COUNT_MOST).await?;
    let last = ids_of(last);
    if last.contains(id) {
        return Ok((last, Some(all)));
    }
    let this = store.get_invocation(id).await?;
    let place = RunCursor::new(this.created_at, this.invocation_id);
    let before = store.list_related(&of_parent, Some(&place), size).await?;
    let mut ids = vec![id.clone()];
    ids.extend(ids_of(before));
    Ok((ids, Some(all)))
}

fn ids_of(page: Page<InvocationDTO, RunCursor>) -> Vec<InvocationId> {
    let runs = page.items.into_iter();
    runs.map(|run| run.invocation_id).collect()
}

/// The arguments of each run in `window`, by run. The page is shown without those that
/// cannot be read.
async fn load_arguments(app: &AppInstance, window: Option<&RunWindow>) -> HashMap<String, String> {
    let runs = window.map(|window| window.runs.as_slice());
    let runs = runs.unwrap_or_default();
    // Runs with the same arguments share a call.
    let ids: HashSet<&str> = runs
        .iter()
        .map(|run| run.identity.call_id.as_str())
        .collect();
    let ids: Vec<CallId> = ids.into_iter().filter_map(|id| id.parse().ok()).collect();
    let calls = match app.state_backend.get_calls(&ids).await {
        Ok(calls) => calls,
        Err(error) => {
            tracing::warn!(%error, "run page: cannot read the arguments of the relatives");
            return HashMap::new();
        }
    };
    let calls: HashMap<String, String> = calls
        .iter()
        .map(|call| (call.call_id.to_string(), arguments_in_words(call)))
        .collect();
    runs.iter()
        .filter_map(|run| Some((run.id.clone(), calls.get(&run.identity.call_id)?.clone())))
        .collect()
}

/// At most `room` of both lists: the siblings beside `id`, and the first children.
/// A short list leaves its room to the other one.
fn nearest(
    id: &InvocationId,
    mut siblings: Vec<InvocationId>,
    mut children: Vec<InvocationId>,
    room: usize,
) -> (Vec<InvocationId>, Vec<InvocationId>) {
    let for_children = (room / 2).max(room.saturating_sub(siblings.len().max(1)));
    children.truncate(for_children);
    let for_siblings = siblings.len().min(room - children.len());
    let place = siblings
        .iter()
        .position(|sibling| sibling == id)
        .unwrap_or(0);
    let from = place
        .saturating_sub(for_siblings / 2)
        .min(siblings.len() - for_siblings);
    siblings.drain(..from);
    siblings.truncate(for_siblings);
    (siblings, children)
}

/// `2026-11, south`
fn arguments_in_words(call: &CallDTO) -> String {
    let values: Vec<String> = call
        .serialized_arguments
        .0
        .values()
        .map(|value| value.preview(ARGUMENTS_CHARS).trim_matches('"').to_owned())
        .collect();
    cut(&values.join(", "), ARGUMENTS_CHARS)
}

fn cut(text: &str, chars: usize) -> String {
    match text.char_indices().nth(chars) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

// ---------------------------------------------------------------------------
// From what was read to what is shown
// ---------------------------------------------------------------------------

impl Found {
    fn run(&self) -> Option<&Run> {
        self.window.as_ref()?.runs.first()
    }

    /// The last status, for people.
    fn state(&self) -> (&'static str, &'static str) {
        match self.run() {
            Some(run) => (run.state.word(), run.state.class()),
            None if self.identity.is_none() => ("Not started", "s-wait"),
            None => (words::status(self.status), words::status_class(self.status)),
        }
    }

    fn view(mut self, app: &AppInstance, read_only: bool) -> RunView {
        let problems = std::mem::take(&mut self.problems);
        let id = self.id.to_string();
        let task_id = self
            .identity
            .as_ref()
            .map(|identity| identity.task_id.clone())
            .or_else(|| self.around.task_id.clone())
            .unwrap_or_default();
        let time = self
            .window
            .as_ref()
            .map(|window| TimeWindow::fit_default(window.range.start, window.range.end));
        let config = app.task_config(&task_id);
        let origin = self.origin();
        let (state, state_class) = self.state();
        let (waited, waited_more) = self.waited();
        RunView {
            short: words::id(&id),
            task: words::task(&task_id).to_owned(),
            state,
            state_class,
            stored: format!("{:?}", self.status),
            fact: self.fact(),
            timeline_url: self.timeline_url(time),
            can_rerun: !read_only
                && self.identity.is_some()
                && self.status.is_available_for_run()
                && route_of(app, &task_id).is_some(),
            is_open: !self.status.is_terminal(),
            problems,
            life: self.life(),
            history_fact: self.history_fact(),
            rows: self.rows(app, config, origin),
            family: self.family(origin),
            waits: self.waits(),
            waited,
            waited_more,
            steps: self.steps(),
            error: self.error_view(&task_id),
            arguments: self.call.as_ref().map(|call| {
                let arguments = call.serialized_arguments.0.iter();
                arguments
                    .map(|(name, value)| value_of(name, value))
                    .collect()
            }),
            result: self.result.as_ref().map(|value| value_of("result", value)),
            carry: self.carry.as_ref().map(|value| value_of("carry", value)),
            options: config.map(|config| options_in_words(config, app)),
            call: self.identity.as_ref().map(|identity| CallLink {
                short: call_in_short(&identity.call_id),
                url: call_url(&identity.call_id),
                id: identity.call_id.clone(),
            }),
            workflow: self.workflow(time),
            task_id,
            id,
        }
    }

    /// What stands beside the state in the head of the page.
    fn fact(&self) -> String {
        let (Some(run), Some(window)) = (self.run(), self.window.as_ref()) else {
            return if self.identity.is_some() {
                "no history of its states is stored".to_owned()
            } else {
                "it starts when the runs before it have ended".to_owned()
            };
        };
        // What was left out of a long history is not counted.
        let at_least = if run.gap.is_some() { "at least " } else { "" };
        let ran = match run.attempts {
            0 => "never ran".to_owned(),
            attempts => format!(
                "ran {at_least}{} in {at_least}{}",
                words::duration(run.ran()),
                words::count(attempts, "attempt", "attempts")
            ),
        };
        if let Some(ended) = run.ended() {
            let took = words::seconds_between(run.submitted, ended);
            return format!("took {}, {ran}", words::duration(took));
        }
        let age = words::seconds_between(run.submitted, window.as_of());
        let now = run.segments.last().map_or_else(String::new, |segment| {
            let name = |slot: &str| window.slot_name(slot);
            let now = Words {
                name: &name,
                waiting: self.waiting.as_ref(),
                is_now: true,
            };
            let attempt = run.gap.is_none().then_some(run.attempts);
            format!("{}, ", now.of(segment, attempt))
        });
        format!("{now}submitted {} ago", words::duration(age))
    }

    fn timeline_url(&self, time: Option<TimeWindow>) -> String {
        let mut scope = MonitoringScope::default().with_invocation(self.id.as_str());
        scope.time = time;
        MonitoringLink::new(MonitoringDestination::Timeline)
            .with_scope(scope)
            .with_selected_invocation(self.id.as_str())
            .href()
    }

    fn life(&self) -> Option<Life> {
        let (run, window) = (self.run()?, self.window.as_ref()?);
        let (start, end) = (window.range.start, window.range.end);
        let name = |slot: &str| window.slot_name(slot);
        let mut labels = Vec::new();
        let last = run.segments.len().saturating_sub(1);
        let attempts = attempt_numbers(run);
        for (index, (segment, attempt)) in run.segments.iter().zip(attempts).enumerate() {
            let Some((left, width)) = segment.place(start, end) else {
                continue;
            };
            // Cheap to know: most pieces of a long history are too narrow for any label.
            if width < 10.0 * LABEL_CHAR {
                continue;
            }
            let text = Words {
                name: &name,
                waiting: self.waiting.as_ref(),
                is_now: index == last && !run.state.is_final(),
            }
            .of(segment, attempt);
            if width >= text.chars().count() as f64 * LABEL_CHAR {
                labels.push(Mark {
                    left: percent(left),
                    text,
                    edge: "first",
                });
            }
        }
        Some(Life {
            labels,
            bars: bars(run, start, end, &name, self.waiting.as_ref()),
            times: times(start, end),
        })
    }

    fn history_fact(&self) -> String {
        let Some(run) = self.run() else {
            return String::new();
        };
        let retries = if self.retries > 0 {
            format!(", {}", words::count(self.retries, "retry", "retries"))
        } else {
            String::new()
        };
        let lasted = match (run.history.first(), run.history.last()) {
            (Some(first), Some(last)) => words::seconds_between(time_of(first), time_of(last)),
            _ => 0.0,
        };
        let states = match run.gap {
            Some(gap) => format!(
                "the first {gap} and the last {} states",
                run.history.len() - gap
            ),
            None => words::count(run.history.len(), "state", "states"),
        };
        format!(
            "{states} in {}{retries}, {}, UTC",
            words::duration(lasted),
            run.submitted.format("%-d %b %Y")
        )
    }

    fn origin(&self) -> Origin {
        let before = self.around.before.len() + self.around.more_before;
        if before > 0 {
            return Origin::Steps(before);
        }
        let parent = self
            .identity
            .as_ref()
            .and_then(|identity| identity.parent.as_ref());
        if parent.is_some() {
            return Origin::Run;
        }
        let caller = self
            .run()
            .and_then(|run| runner_of(run.history.first()?))
            .and_then(|runner| self.contexts.get(&runner));
        match caller {
            Some(caller) if caller.runner_cls == EXTERNAL_RUNNER => Origin::Outside,
            _ => Origin::Unknown,
        }
    }

    fn rows(
        &self,
        app: &AppInstance,
        config: Option<&TaskConfig>,
        origin: Origin,
    ) -> Vec<StateRow> {
        let (Some(run), Some(window)) = (self.run(), self.window.as_ref()) else {
            return Vec::new();
        };
        let name = |slot: &str| window.slot_name(slot);
        let app_recoveries = app.config.max_invocation_recoveries;
        let facts = Facts {
            worker: &name,
            dead_after: app.config.runner_dead_after_seconds as f64,
            origin,
            waiting: self.waiting.as_ref(),
            config,
            max_recoveries: config.and_then(|config| {
                config
                    .max_recoveries
                    .or_else(|| (app_recoveries > 0).then_some(app_recoveries))
            }),
            result_size: self.result.as_ref().map(Payload::size),
            error_type: self.error.as_ref().map(|error| error.error_type.as_str()),
        };
        // How long it was in a state; `None` before a gap, where the next one is unknown.
        let stay = |index: usize| {
            if run.gap == Some(index + 1) {
                return None;
            }
            let end = run.history.get(index + 1).map_or(window.as_of(), time_of);
            Some(words::seconds_between(time_of(&run.history[index]), end))
        };
        let count = run.history.len();
        let longest = (0..count).filter_map(stay).fold(0.0, f64::max);
        (0..count)
            .map(|index| {
                let entry = &run.history[index];
                let status = entry.status_record.status;
                let is_last = index + 1 == count;
                let (stayed, bar) = match stay(index) {
                    _ if is_last && run.state.is_final() => ("end".to_owned(), None),
                    Some(seconds) => {
                        let share = if longest > 0.0 {
                            seconds / longest * 100.0
                        } else {
                            0.0
                        };
                        (words::duration(seconds), Some(percent(share)))
                    }
                    None => (String::new(), None),
                };
                let is_after_gap = run.gap == Some(index);
                let why = state_reason(run, index, &facts);
                StateRow {
                    gap: is_after_gap,
                    number: if run.gap.is_some_and(|gap| index >= gap) {
                        String::new()
                    } else {
                        (index + 1).to_string()
                    },
                    word: self.word_of(run, index),
                    class: words::status_class(status),
                    stored: format!("{status:?}"),
                    time: words::clock_ms(time_of(entry), run.submitted),
                    time_full: full_time(time_of(entry)),
                    stayed,
                    bar,
                    begins: status == InvocationStatus::Running
                        && index > 0
                        && !is_after_gap
                        && why::attempt(run, index) > why::attempt(run, index - 1),
                    worker: runner_of(entry).map(|id| self.worker_cell(id)),
                    why_title: entry.message.clone().unwrap_or_else(|| why.clone()),
                    why,
                    started_by: (index == 0 && origin == Origin::Run)
                        .then(|| self.parent_link())
                        .flatten(),
                }
            })
            .collect()
    }

    /// A sleep and a wait for a signal are stored as `Retry`, but nothing failed.
    fn word_of(&self, run: &Run, index: usize) -> &'static str {
        let entry = &run.history[index];
        let status = entry.status_record.status;
        let is_wait = status == InvocationStatus::Retry
            && (why::is_wait(run, index, self.waiting.as_ref())
                || (self.retries == 0 && history_note(entry).is_none()));
        if is_wait {
            "Waiting"
        } else {
            words::status(status)
        }
    }

    fn worker_cell(&self, id: String) -> WorkerCell {
        let short = words::id(&id);
        let Some(context) = self.contexts.get(&id) else {
            return WorkerCell {
                title: format!("{id}: no record of this worker"),
                host: String::new(),
                place: String::new(),
                slot: format!("Slot {id}"),
                has_page: true,
                short,
                id,
            };
        };
        let is_caller = context.runner_cls == EXTERNAL_RUNNER;
        let place = if is_caller {
            format!("· {}, the caller", context.pid)
        } else {
            format!("· {}", context.pid)
        };
        let parent = context
            .parent_runner_id
            .as_ref()
            .map_or_else(String::new, |parent| {
                let kind = context.parent_runner_cls.as_deref().unwrap_or("worker");
                format!(", part of {kind} {parent}")
            });
        WorkerCell {
            title: format!(
                "{}, {}, {id}{parent}",
                context.runner_cls, context.runner_language
            ),
            host: context.hostname.clone(),
            place,
            slot: format!("Slot {id}, thread {}", context.thread_id),
            has_page: !is_caller,
            short,
            id,
        }
    }

    fn parent_link(&self) -> Option<RunLink> {
        let parent = self.identity.as_ref()?.parent.clone()?;
        let task = self
            .relatives
            .window
            .as_ref()
            .and_then(|window| window.run(&parent))
            .map_or_else(String::new, |run| run.task().to_owned());
        Some(run_link(parent, task, String::new()))
    }

    fn family(&self, origin: Origin) -> Family {
        let window = self.relatives.window.as_ref();
        let Some(window) = window.filter(|window| !window.runs.is_empty()) else {
            let fact = match origin {
                Origin::Outside => "none: it was called from outside a task and started no runs",
                _ if self.identity.is_none() => "none: it did not start yet",
                _ => "none: no run started it, and it started no runs",
            };
            return Family {
                fact: fact.to_owned(),
                rows: Vec::new(),
                rest: Vec::new(),
            };
        };
        let end_of = |run: &Run| run.ended().unwrap_or_else(|| window.as_of());
        let start = window.runs.iter().map(|run| run.submitted).min();
        let end = window.runs.iter().map(&end_of).max();
        let (start, end) = (
            start.unwrap_or(window.range.start),
            end.unwrap_or(window.range.end),
        );
        let row = |run: &Run, depth: usize| FamilyRow {
            link: run_link(run.id.clone(), run.task().to_owned(), String::new()),
            task_id: run.task_id().to_owned(),
            arguments: self
                .relatives
                .arguments
                .get(&run.id)
                .cloned()
                .unwrap_or_default(),
            state: run.state.word(),
            state_class: run.state.class(),
            took: words::duration(words::seconds_between(run.submitted, end_of(run))),
            bars: bars(run, start, end, &|slot: &str| window.slot_name(slot), None),
            depth,
            is_this: run.id == self.id.as_str(),
        };
        let parent = self
            .relatives
            .parent
            .as_deref()
            .and_then(|parent| window.run(parent));
        let depth = usize::from(parent.is_some());
        let mut rows: Vec<FamilyRow> = parent.map(|parent| row(parent, 0)).into_iter().collect();
        let is_child = |run: &&Run| self.relatives.children.contains(&run.id);
        for run in &window.runs {
            if parent.is_some_and(|parent| parent.id == run.id) || is_child(&run) {
                continue;
            }
            rows.push(row(run, depth));
            if run.id == self.id.as_str() {
                let children = window.runs.iter().filter(is_child);
                rows.extend(children.map(|child| row(child, depth + 1)));
            }
        }
        let workflow = self
            .identity
            .as_ref()
            .and_then(|identity| identity.workflow.as_ref());
        let of_workflow = workflow.map_or_else(String::new, |(_, task)| {
            format!("workflow {}, ", words::task(task))
        });
        let shown = words::count(rows.len(), "run", "runs");
        let is_child = |row: &&FamilyRow| self.relatives.children.contains(&row.link.id);
        let children = rows.iter().filter(is_child).count();
        // The parent stands first.
        let siblings = rows.len() - children - depth;
        let rest = [
            (
                self.relatives.all_children,
                children,
                Some(self.id.as_str()),
            ),
            (
                self.relatives.all_siblings,
                siblings,
                self.relatives.parent.as_deref(),
            ),
        ];
        let rest: Vec<(String, String)> = rest
            .into_iter()
            .filter_map(|(all, shown, parent)| {
                let (all, parent) = (count_words(all?), parent?);
                let whose = if parent == self.id.as_str() {
                    "this run"
                } else {
                    "its parent"
                };
                let text = format!("{shown} of the {all} runs that {whose} started. See all");
                Some((text, runs_of(parent)))
            })
            .collect();
        let count = if rest.is_empty() {
            shown
        } else {
            format!("the nearest {shown}")
        };
        Family {
            fact: format!(
                "{of_workflow}{count}, bars share one axis: {} to {}",
                words::clock_ms(start, start),
                words::clock_ms(end, start)
            ),
            rows,
            rest,
        }
    }

    /// What it waits for now.
    fn waits(&self) -> Vec<WaitLine> {
        let now = Utc::now();
        let mut lines = Vec::new();
        if let Some(waiting) = &self.waiting {
            lines.push(WaitLine {
                text: waiting_text(waiting, now),
                link: None,
            });
        }
        if let Some(wait) = &self.rate_wait {
            lines.push(WaitLine {
                text: wait.text(now),
                link: Some(("See the limit", wait.url())),
            });
        }
        if let Some(waits_for) = &self.waits_for {
            let at_least = if waits_for.complete { "" } else { "at least " };
            let runs = words::count(waits_for.runs.len(), "run", "runs");
            lines.push(WaitLine {
                text: format!("Waits for {at_least}{runs}"),
                link: None,
            });
        }
        let run = self.run().filter(|_| lines.is_empty());
        if let Some((run, RunState::Waiting(reason))) = run.map(|run| (run, &run.state)) {
            lines.push(waiting_line(run, reason));
        }
        lines
    }

    /// The first runs that a body waits for, and how many more there are.
    fn waited(&self) -> (Vec<RunLink>, usize) {
        let Some(waits_for) = &self.waits_for else {
            return (Vec::new(), 0);
        };
        let shown = waits_for.runs.iter().take(MAX_WAITED);
        (
            shown
                .map(|id| {
                    let run = self
                        .relatives
                        .window
                        .as_ref()
                        .and_then(|window| window.run(id));
                    let task = run.map_or_else(String::new, |run| run.task().to_owned());
                    run_link(id.clone(), task, String::new())
                })
                .collect(),
            waits_for.runs.len().saturating_sub(MAX_WAITED),
        )
    }

    fn steps(&self) -> Steps {
        let before = self.around.before.iter();
        Steps {
            before_word: if self.identity.is_some() {
                "Started after"
            } else {
                "Starts after"
            },
            before: before
                .map(|id| run_link(id.clone(), String::new(), String::new()))
                .collect(),
            more_before: self.around.more_before,
            next: self.around.next.iter().map(next_link).collect(),
            more_next: self.around.more_next,
        }
    }

    fn error_view(&self, task_id: &str) -> Option<ErrorView> {
        let error = self.error.as_ref()?;
        let failed = self.run().and_then(|run| {
            let last = run.history.last()?;
            (last.status_record.status == InvocationStatus::Failed).then(|| {
                let attempt = if run.gap.is_some() {
                    "the last attempt".to_owned()
                } else {
                    format!("attempt {}", run.attempts)
                };
                format!(
                    "from {attempt}, at {}",
                    words::clock_ms(time_of(last), run.submitted)
                )
            })
        });
        let scope = MonitoringScope {
            task_id: Some(task_id.to_owned()),
            statuses: vec!["Failed".to_owned()],
            ..MonitoringScope::default()
        };
        Some(ErrorView {
            kind: error.error_type.clone(),
            message: error.message.clone(),
            traceback: error
                .traceback
                .as_ref()
                .filter(|traceback| !traceback.trim().is_empty())
                .map(|traceback| {
                    let lines = traceback.lines().count();
                    (words::count(lines, "line", "lines"), traceback.clone())
                }),
            from: failed.unwrap_or_else(|| "the last error that is stored".to_owned()),
            others_url: MonitoringLink::new(MonitoringDestination::InvocationList)
                .with_scope(scope)
                .href(),
        })
    }

    fn workflow(&self, time: Option<TimeWindow>) -> Option<WorkflowLink> {
        let (id, task_id) = self.identity.as_ref()?.workflow.as_ref()?;
        let mut scope = MonitoringScope::default().with_workflow(task_id.clone(), id.clone());
        scope.time = time;
        Some(WorkflowLink {
            short: words::id(id),
            task: words::task(task_id).to_owned(),
            task_id: task_id.clone(),
            is_root: id == self.id.as_str(),
            timeline_url: MonitoringLink::new(MonitoringDestination::Timeline)
                .with_scope(scope)
                .href(),
            id: id.clone(),
        })
    }
}

fn time_of(entry: &InvocationHistory) -> DateTime<Utc> {
    entry.status_record.timestamp
}

fn percent(value: f64) -> String {
    format!("{value:.2}")
}

fn run_link(id: String, task: String, note: String) -> RunLink {
    RunLink {
        short: words::id(&id),
        id,
        task,
        note,
    }
}

fn next_link(step: &NextStep) -> RunLink {
    let note = match (step.status, step.others_open) {
        (Some(status), _) => words::status(status).to_owned(),
        (None, 0) => "not started".to_owned(),
        (None, 1) => "not started, waits for 1 other run too".to_owned(),
        (None, others) => format!("not started, waits for {others} other runs too"),
    };
    run_link(
        step.invocation_id.clone(),
        words::task(&step.task_id).to_owned(),
        note,
    )
}

/// The list of the runs that `parent` started.
fn runs_of(parent: &str) -> String {
    let query: String = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("parent", parent)
        .finish();
    format!("/invocations?{query}")
}

/// For a wait that is only known from the history.
fn waiting_line(run: &Run, reason: &WaitReason) -> WaitLine {
    let since = words::clock(run.since, run.submitted);
    let (text, link) = match reason {
        WaitReason::Queue(queue) => (
            format!("In queue {queue} since {since}, for a free slot of a worker that reads it"),
            Some(("See the queues", "/broker".to_owned())),
        ),
        WaitReason::RateLimit(_) => (format!("For its rate limit since {since}"), None),
        WaitReason::Place => (
            format!("For a place under its concurrency limit since {since}"),
            None,
        ),
        WaitReason::Sleep(name) => (format!("Sleeps since {since}, {name}"), None),
        WaitReason::Signal(name) => (format!("For signal {name} since {since}"), None),
        WaitReason::NextAttempt => {
            let next = match run.history.last().and_then(history_note) {
                Some(HistoryNote::NextAttempt { at: Some(at), .. }) => {
                    format!(" at {}", words::clock(at, run.submitted))
                }
                _ => String::new(),
            };
            (format!("For its next attempt{next}"), None)
        }
    };
    WaitLine { text, link }
}

/// Words for a stretch of a life: the labels and the titles of the bars.
struct Words<'a> {
    name: &'a dyn Fn(&str) -> String,
    /// What it waits for now, for a history without notes.
    waiting: Option<&'a Waiting>,
    /// The stretch still goes on.
    is_now: bool,
}

impl Words<'_> {
    /// `attempt` is the number of the last attempt that began, when it is known.
    fn of(&self, segment: &Segment, attempt: Option<usize>) -> String {
        let seconds = segment.seconds();
        let lasted = if self.is_now {
            format!("{} so far", words::duration(seconds))
        } else {
            words::duration(seconds)
        };
        let slot = segment
            .slot
            .as_deref()
            .map_or_else(|| "a worker".to_owned(), self.name);
        match &segment.activity {
            Activity::Waits(reason) => self.of_wait(reason, seconds, &lasted),
            Activity::Taken => format!("taken by {slot}, {lasted}"),
            Activity::Runs(_) => {
                let attempt = attempt.map_or_else(
                    || "an attempt".to_owned(),
                    |attempt| format!("attempt {attempt}"),
                );
                format!("{attempt} on {slot}, {lasted}")
            }
            Activity::Silent if self.is_now => format!("no sign of life from {slot}, {lasted}"),
            Activity::Silent => format!("worker died, noticed after {lasted}"),
        }
    }

    fn of_wait(&self, reason: &WaitReason, seconds: f64, lasted: &str) -> String {
        match reason {
            WaitReason::Queue(queue) => format!("waits in queue {queue}, {lasted}"),
            WaitReason::RateLimit(Some(key)) if !key.is_empty() => {
                format!("waits for its rate limit, {key}, {lasted}")
            }
            WaitReason::RateLimit(_) => format!("waits for its rate limit, {lasted}"),
            WaitReason::Place => format!("waits for a free place, {lasted}"),
            WaitReason::Sleep(name) => format!("sleeps, {name}, {lasted}"),
            WaitReason::Signal(name) => format!("waits for signal {name}, {lasted}"),
            WaitReason::NextAttempt if self.is_now => {
                match self.waiting.map(HistoryNote::suspended) {
                    Some(HistoryNote::Sleep { name, .. }) => format!("sleeps, {name}, {lasted}"),
                    Some(HistoryNote::Signal { name, .. }) => {
                        format!("waits for signal {name}, {lasted}")
                    }
                    _ => format!("waits for its next attempt, {lasted}"),
                }
            }
            WaitReason::NextAttempt => format!("retry in {}", planned(seconds)),
        }
    }
}

/// The number of the last attempt that began, for each segment. `None` after a gap in the
/// history: nobody counted the attempts in it.
fn attempt_numbers(run: &Run) -> Vec<Option<usize>> {
    let gap = run.gap.and_then(|gap| run.history.get(gap)).map(time_of);
    let mut attempt = 0;
    (0..run.segments.len())
        .map(|index| {
            attempt += usize::from(begins_attempt(&run.segments, index));
            let is_counted = gap.is_none_or(|gap| run.segments[index].start < gap);
            is_counted.then_some(attempt)
        })
        .collect()
}

/// The life of `run` on an axis from `start` to `end`. Pieces that cannot be told
/// apart become one; a failed attempt stays visible in it.
fn bars(
    run: &Run,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    name: &dyn Fn(&str) -> String,
    waiting: Option<&Waiting>,
) -> Vec<Bar> {
    let last = run.segments.len().saturating_sub(1);
    let mut bars: Vec<Bar> = Vec::new();
    let mut drawn_from = f64::NEG_INFINITY;
    let attempts = attempt_numbers(run);
    for (index, (segment, attempt)) in run.segments.iter().zip(attempts).enumerate() {
        let Some((left, width)) = segment.place(start, end) else {
            continue;
        };
        let class = segment.class();
        let is_hidden = left + width - drawn_from < FINEST;
        if is_hidden && class != "b-fail" {
            continue;
        }
        let words = Words {
            name,
            waiting,
            is_now: index == last && !run.state.is_final(),
        };
        let bar = Bar {
            left: percent(left),
            width: percent(width),
            class,
            title: words.of(segment, attempt),
        };
        if is_hidden {
            bars.pop();
        } else {
            drawn_from = left;
        }
        bars.push(bar);
    }
    bars
}

fn times(start: DateTime<Utc>, end: DateTime<Utc>) -> Vec<Mark> {
    let span = end - start;
    (0..MARKS)
        .map(|index| {
            let at = start + span / (MARKS - 1) * index;
            Mark {
                left: percent(f64::from(index) * 100.0 / f64::from(MARKS - 1)),
                text: if span > Duration::minutes(10) {
                    words::clock(at, start)
                } else {
                    words::clock_ms(at, start)
                },
                edge: match index {
                    0 => "first",
                    _ if index == MARKS - 1 => "last",
                    _ => "",
                },
            }
        })
        .collect()
}

fn value_of(name: &str, payload: &Payload) -> Value {
    let view = PayloadView::of(payload, usize::MAX);
    let text = cut(&view.text, VALUE_CHARS);
    Value {
        name: name.to_owned(),
        full: (text != view.text).then_some(view.text),
        text,
        link: view.link,
        size: human_size(view.size),
    }
}

/// The end of a call id: its task stands elsewhere on the page.
fn call_in_short(call_id: &str) -> String {
    words::id(call_id.rsplit(':').next().unwrap_or(call_id))
}

fn call_url(call_id: &str) -> String {
    let query: String = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("call_id_key", call_id)
        .finish();
    format!("/calls?{query}")
}

/// The options that explain what the run did.
fn options_in_words(config: &TaskConfig, app: &AppInstance) -> Vec<(&'static str, String)> {
    let milliseconds = |ms: u64| planned(ms as f64 / 1000.0);
    let mut options = vec![
        ("Queue", config.queue.clone()),
        ("Retries", retries_in_words(config)),
    ];
    if config.max_retries > 0 {
        let pause = if config.retry_delay_ms == 0 {
            "none".to_owned()
        } else {
            let first = milliseconds(config.retry_delay_ms);
            let growth = if config.retry_backoff == 2.0 {
                ", then twice as long each time".to_owned()
            } else if config.retry_backoff > 1.0 {
                format!(", then {} times as long each time", config.retry_backoff)
            } else {
                String::new()
            };
            let most = if growth.is_empty() {
                String::new()
            } else {
                format!(", at most {}", milliseconds(config.retry_max_delay_ms))
            };
            format!("{first}{growth}{most}")
        };
        options.push(("Pause", pause));
    }
    let recoveries = match (config.max_recoveries, app.config.max_invocation_recoveries) {
        (Some(0), _) => "none, it runs at most once".to_owned(),
        (None, 0) => "no limit".to_owned(),
        (Some(most), _) | (None, most) => format!("at most {most}"),
    };
    options.push(("Recoveries", recoveries));
    let time_limit = config.timeout_ms.map_or_else(
        || "none".to_owned(),
        |limit| format!("{} for each attempt", milliseconds(limit)),
    );
    options.push(("Time limit", time_limit));
    options.push(("At once", places_in_words(config)));
    let rate_limit = config.rate_limit.map_or_else(
        || "none".to_owned(),
        |limit| {
            let limit = limit_in_words(limit);
            if config.rate_limit_by == RateLimitBy::Keys {
                format!("{limit} for each {}", config.key_arguments.join(", "))
            } else {
                limit
            }
        },
    );
    options.push(("Rate limit", rate_limit));
    options
}

fn retries_in_words(config: &TaskConfig) -> String {
    if config.max_retries > 0 && !config.retry_for_errors.is_empty() {
        format!(
            "{}, only for {}",
            config.max_retries,
            config.retry_for_errors.join(", ")
        )
    } else {
        config.max_retries.to_string()
    }
}

fn places_in_words(config: &TaskConfig) -> String {
    let most = config.running_concurrency.unwrap_or(1);
    match config.concurrency_control {
        ConcurrencyControlType::Unlimited => "no limit".to_owned(),
        ConcurrencyControlType::Task => format!("at most {most}"),
        ConcurrencyControlType::Argument if !config.key_arguments.is_empty() => {
            format!(
                "at most {most} for each {}",
                config.key_arguments.join(", ")
            )
        }
        _ => format!("at most {most} with the same arguments"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(names: std::ops::Range<usize>) -> Vec<InvocationId> {
        names
            .map(|name| InvocationId::from_string(name.to_string()))
            .collect()
    }

    #[test]
    fn a_large_family_shows_the_runs_beside_this_one() {
        let this = InvocationId::from_string("500");
        let (siblings, children) = nearest(&this, ids(0..1_000), ids(2_000..3_000), 48);
        assert_eq!((siblings.len(), children.len()), (24, 24));
        assert!(siblings.contains(&this));
        assert_eq!(siblings[0].as_str(), "488");

        let last = InvocationId::from_string("99");
        let (siblings, children) = nearest(&last, ids(0..100), ids(200..203), 48);
        assert_eq!((siblings.len(), children.len()), (45, 3));
        assert_eq!(siblings.last(), Some(&last));

        // Called from outside: all the room is for its children.
        let (siblings, children) = nearest(&last, Vec::new(), ids(200..300), 48);
        assert_eq!((siblings.len(), children.len()), (0, 47));
    }

    #[test]
    fn options_read_like_sentences() {
        let mut config = TaskConfig::default();
        assert_eq!(retries_in_words(&config), "0");
        assert_eq!(places_in_words(&config), "no limit");
        config.max_retries = 3;
        config.retry_for_errors = vec!["ConnectionError".to_owned()];
        assert_eq!(retries_in_words(&config), "3, only for ConnectionError");
        config.concurrency_control = ConcurrencyControlType::Argument;
        config.running_concurrency = Some(2);
        assert_eq!(
            places_in_words(&config),
            "at most 2 with the same arguments"
        );
        config.key_arguments = vec!["customer_id".to_owned()];
        assert_eq!(places_in_words(&config), "at most 2 for each customer_id");
    }

    #[test]
    fn a_long_value_unfolds_and_a_call_id_is_short() {
        let value = value_of("order", &Payload::inline("7"));
        assert_eq!((value.text.as_str(), value.full), ("7", None));
        let value = value_of("order", &Payload::inline("é".repeat(200)));
        assert_eq!(value.text.chars().count(), VALUE_CHARS + 1);
        assert_eq!(value.full.map(|full| full.chars().count()), Some(200));
        assert_eq!(call_in_short("rust::shop.sync:22a0123484f6"), "22a0…84f6");
        assert_eq!(
            call_url("rust::shop.sync:1"),
            "/calls?call_id_key=rust%3A%3Ashop.sync%3A1"
        );
    }

    #[test]
    fn the_times_below_a_bar_cover_it() {
        let start = DateTime::from_timestamp(1_767_225_600, 0).unwrap();
        let marks = times(start, start + Duration::milliseconds(60));
        assert_eq!(marks.len(), 7);
        assert_eq!(
            (marks[0].text.as_str(), marks[0].edge),
            ("00:00:00.000", "first")
        );
        assert_eq!(
            (marks[6].text.as_str(), marks[6].edge),
            ("00:00:00.060", "last")
        );
        assert_eq!(marks[3].left, "50.00");
    }
}
