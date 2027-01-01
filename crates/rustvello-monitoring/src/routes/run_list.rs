//! The list of runs, `/invocations`, and the column at its right with one run.

use std::collections::{BTreeSet, HashMap};

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Router;
use chrono::Utc;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{self, Count, PageSize, RunCursor, RunsOf, COUNT_MOST};
use rustvello_proto::identifiers::{CallId, InvocationId, TaskId};
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use crate::query::CursorRequest;
use crate::routes::run_panel::{load_panel, PanelPlace};
use crate::runs::overview::{count_of, Arguments};
use crate::runs::table::{
    self, Graph, GroupRow, LineKind, Order, PageOf, RunFilter, RunRow, Section, Tab,
};
use crate::runs::texts::read_texts;
use crate::runs::{self, words, RangeParams, Run, RunWindow, TimeRange, PRESETS};
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, render_error, AppResult, HtmlTemplate};
use crate::view::{at_least, count_words, stopped_early};
use crate::AppInstance;

/// Children of a run, or members of a workflow, read for one page.
const RELATED_RUNS: usize = 200;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(list))
        .route("/{inv_id}/panel", axum::routing::get(panel))
}

// ---------------------------------------------------------------------------
// The address
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize, Default)]
struct RunListQuery {
    #[serde(flatten)]
    range: RangeParams,
    /// The tab, see [`Tab::value`].
    state: Option<String>,
    /// Stored status names with commas between them, as older links have them.
    status: Option<String>,
    /// `history`: a run counts when it ever had the status.
    status_mode: Option<String>,
    task_id: Option<String>,
    workflow_type: Option<String>,
    #[serde(alias = "workflow")]
    workflow_id: Option<String>,
    /// Only the runs that this run submitted.
    parent: Option<String>,
    call_id: Option<String>,
    runner_ids: Option<String>,
    /// Exactly these runs.
    inv_ids: Option<String>,
    /// `new` for the newest first.
    order: Option<String>,
    /// The key of the waiting line that shows its runs.
    group: Option<String>,
    /// The run in the column at the right.
    open: Option<String>,
    page: Option<usize>,
    limit: Option<usize>,
    /// The place in the list of all stored runs, or of the children or the workflow,
    /// after which the page begins. Without it the list is that of the time range.
    after: Option<String>,
}

/// An empty field of the form means nothing.
fn given(value: Option<&String>) -> Option<&str> {
    value
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
}

/// Ids with commas or spaces between them, each once.
fn listed(value: Option<&String>) -> Vec<String> {
    let ids: BTreeSet<&str> = given(value)
        .unwrap_or_default()
        .split(|c: char| c == ',' || c.is_whitespace())
        .filter(|id| !id.is_empty())
        .collect();
    ids.into_iter().map(str::to_owned).collect()
}

impl RunListQuery {
    /// Every parameter that is part of what the list shows, without the page and
    /// the open run.
    fn pairs(&self) -> Vec<(&'static str, String)> {
        let limit = self.limit.map(|limit| limit.to_string());
        let after = self.place().map(str::to_owned);
        [
            ("time_range", self.range.time_range.as_ref()),
            ("start_date", self.range.start_date.as_ref()),
            ("end_date", self.range.end_date.as_ref()),
            ("state", self.state.as_ref()),
            ("status", self.status.as_ref()),
            ("status_mode", self.status_mode.as_ref()),
            ("task_id", self.task_id.as_ref()),
            ("workflow_type", self.workflow_type.as_ref()),
            ("workflow_id", self.workflow_id.as_ref()),
            ("parent", self.parent.as_ref()),
            ("call_id", self.call_id.as_ref()),
            ("runner_ids", self.runner_ids.as_ref()),
            ("inv_ids", self.inv_ids.as_ref()),
            ("order", self.order.as_ref()),
            ("group", self.group.as_ref()),
            ("limit", limit.as_ref()),
            ("after", after.as_ref()),
        ]
        .into_iter()
        .filter_map(|(name, value)| Some((name, given(value)?.to_owned())))
        .collect()
    }

    /// The address of this list with some parameters changed (`None` removes one).
    fn address(&self, changes: &[(&'static str, Option<&str>)]) -> String {
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        for (name, value) in self.pairs() {
            if !changes.iter().any(|(changed, _)| *changed == name) {
                query.append_pair(name, &value);
            }
        }
        for (name, value) in changes {
            if let Some(value) = value {
                query.append_pair(name, value);
            }
        }
        let query = query.finish();
        if query.is_empty() {
            "/invocations".to_owned()
        } else {
            format!("/invocations?{query}")
        }
    }

    /// This page of the list, without the column of a run.
    fn list_url(&self) -> String {
        let page = self.page.map(|page| page.to_string());
        self.address(&[("page", page.as_deref())])
    }

    /// The page of the runs that were submitted before `place`. `None` when there is none,
    /// or when they cannot be looked for.
    async fn older_url(
        &self,
        app: &AppInstance,
        loaded: &Loaded,
        place: &RunCursor,
    ) -> Option<String> {
        if matches!(loaded.chosen, Chosen::Time) {
            let (filter, is_all) = self.stored_filter();
            if !is_all || !is_any_before(app, &filter, place).await {
                return None;
            }
        }
        let place = place.to_string();
        Some(self.address(&[
            ("time_range", None),
            ("start_date", None),
            ("end_date", None),
            ("group", None),
            ("after", Some(place.as_str())),
        ]))
    }

    fn has_range(&self) -> bool {
        given(self.range.time_range.as_ref()).is_some()
    }

    /// `after`, unless a time range or ids say which runs are meant.
    fn place(&self) -> Option<&str> {
        given(self.after.as_ref())
            .filter(|_| !self.has_range() && given(self.inv_ids.as_ref()).is_none())
    }

    /// The run or the workflow whose runs are listed whenever they ran.
    fn related_to(&self) -> Option<RunsOf> {
        if self.has_range() {
            return None;
        }
        let parent = given(self.parent.as_ref()).map(|id| RunsOf::Parent(InvocationId::from(id)));
        parent.or_else(|| {
            given(self.workflow_id.as_ref()).map(|id| RunsOf::Workflow(InvocationId::from(id)))
        })
    }

    fn at_any_time(&self) -> bool {
        given(self.status_mode.as_ref()) == Some("history")
    }

    /// The statuses of `status`; names that do not exist are left out.
    fn statuses(&self) -> Option<Vec<InvocationStatus>> {
        let names = listed(self.status.as_ref());
        (!names.is_empty()).then(|| {
            names
                .iter()
                .filter_map(|name| table::status_named(name))
                .collect()
        })
    }

    /// The tab that an old status name stands for.
    fn tab_of_status(&self) -> Option<Tab> {
        if self.at_any_time() || given(self.state.as_ref()).is_some() {
            return None;
        }
        Tab::of_statuses(&self.statuses()?)
    }

    fn tab(&self) -> Tab {
        given(self.state.as_ref())
            .and_then(Tab::from_value)
            .or_else(|| self.tab_of_status())
            .unwrap_or(Tab::All)
    }

    fn filter(&self) -> RunFilter {
        let text = |value: &Option<String>| given(value.as_ref()).map(str::to_owned);
        RunFilter {
            task_id: text(&self.task_id),
            workflow_type: text(&self.workflow_type),
            workflow_id: text(&self.workflow_id),
            parent: text(&self.parent),
            call_id: text(&self.call_id),
            runner_ids: listed(self.runner_ids.as_ref()),
            statuses: if self.tab_of_status().is_some() {
                None
            } else {
                self.statuses()
            },
            at_any_time: self.at_any_time(),
        }
    }

    /// The filters and the tab as a store can look for them, and whether that is all of
    /// them.
    fn stored_filter(&self) -> (page::RunFilter, bool) {
        let filter = self.filter();
        let task = filter.task_id.as_deref().map(str::parse::<TaskId>);
        let call = filter.call_id.as_deref().map(str::parse::<CallId>);
        let of_tab = match self.tab() {
            Tab::All => Some(&[] as &[InvocationStatus]),
            tab => tab.statuses(),
        };
        let statuses = match (of_tab, &filter.statuses) {
            (Some(of_tab), None) => Some(of_tab.to_vec()),
            // An empty list means every status to a store.
            (Some([]), Some(wanted)) => Some(wanted.clone()).filter(|wanted| !wanted.is_empty()),
            _ => None,
        };
        let is_all = !matches!(task, Some(Err(_)))
            && !matches!(call, Some(Err(_)))
            && statuses.is_some()
            && filter.workflow_type.is_none()
            && filter.workflow_id.is_none()
            && filter.parent.is_none()
            && filter.runner_ids.is_empty()
            && !filter.at_any_time;
        let stored = page::RunFilter {
            task: task.and_then(Result::ok),
            call: call.and_then(Result::ok),
            statuses: statuses.unwrap_or_default(),
        };
        (stored, is_all)
    }

    fn order(&self) -> Order {
        if given(self.order.as_ref()) == Some("new") {
            Order::Newest
        } else {
            Order::LookFirst
        }
    }

    fn lines_per_page(&self) -> usize {
        self.limit
            .unwrap_or(table::MAX_LINES)
            .clamp(1, table::MAX_LINES)
    }

    /// The filters as words, each with the address without it.
    fn filter_words(&self) -> Vec<FilterWord> {
        let mut words = Vec::new();
        let mut push = |label, value: String, title: String, names: &[&'static str]| {
            let mut changes: Vec<(&'static str, Option<&str>)> = vec![("group", None)];
            changes.extend(names.iter().map(|name| (*name, None)));
            words.push(FilterWord {
                label,
                value,
                title,
                remove_url: self.address(&changes),
            });
        };
        let ids = listed(self.inv_ids.as_ref());
        if !ids.is_empty() {
            let count = words::count(ids.len(), "id", "ids");
            push("Runs", count, ids.join(", "), &["inv_ids"]);
        }
        if let Some(task) = given(self.task_id.as_ref()) {
            let name = words::task(task).to_owned();
            push("Task", name, task.to_owned(), &["task_id"]);
        }
        if let (Some(status), None) = (given(self.status.as_ref()), self.tab_of_status()) {
            let stored = listed(self.status.as_ref());
            let known: Vec<String> = stored
                .iter()
                .map(|name| {
                    table::status_named(name).map_or_else(
                        || format!("{name} (no such status)"),
                        |status| words::status(status).to_owned(),
                    )
                })
                .collect();
            let label = if self.at_any_time() {
                "Was once"
            } else {
                "Last status"
            };
            push(
                label,
                known.join(" or "),
                status.to_owned(),
                &["status", "status_mode"],
            );
        }
        if let Some(task) = given(self.workflow_type.as_ref()) {
            let name = words::task(task).to_owned();
            push("Workflow task", name, task.to_owned(), &["workflow_type"]);
        }
        if let Some(id) = given(self.workflow_id.as_ref()) {
            push("Workflow", words::id(id), id.to_owned(), &["workflow_id"]);
        }
        if let Some(id) = given(self.parent.as_ref()) {
            push("Started by", words::id(id), id.to_owned(), &["parent"]);
        }
        if let Some(id) = given(self.call_id.as_ref()) {
            push(
                "Call",
                words::cut_middle(id, 12),
                id.to_owned(),
                &["call_id"],
            );
        }
        let workers = listed(self.runner_ids.as_ref());
        if !workers.is_empty() {
            let names: Vec<String> = workers.iter().map(|id| words::id(id)).collect();
            push(
                "Worker",
                names.join(", "),
                workers.join(", "),
                &["runner_ids"],
            );
        }
        words
    }
}

// ---------------------------------------------------------------------------
// The page
// ---------------------------------------------------------------------------

/// A link with its words.
pub(super) struct Choice {
    pub words: String,
    pub url: String,
    pub on: bool,
}

struct FilterWord {
    label: &'static str,
    value: String,
    title: String,
    remove_url: String,
}

struct TabView {
    word: &'static str,
    class: Option<&'static str>,
    recovered: bool,
    /// Empty when nobody counted them.
    count: String,
    url: String,
    on: bool,
}

/// One value of a `<select>`.
struct Pick {
    value: String,
    words: String,
    on: bool,
}

struct FilterForm {
    /// Parameters that the form does not show and must not lose.
    hidden: Vec<(&'static str, String)>,
    tasks: Vec<Pick>,
    workflow_types: Vec<Pick>,
    workflow_id: String,
    statuses: Vec<Pick>,
    at_any_time: bool,
    limits: Vec<Pick>,
}

struct RunLine {
    row: RunRow,
    arguments: Arguments,
    /// It is in the column at the right.
    open: bool,
    /// It belongs to the waiting line above it.
    member: bool,
}

struct GroupLine {
    row: GroupRow,
    url: String,
}

/// A line of the table: exactly one of the three.
#[derive(Default)]
struct ListLine {
    heading: Option<String>,
    run: Option<RunLine>,
    group: Option<GroupLine>,
}

#[derive(Template)]
#[template(path = "invocations/list.html")]
#[allow(dead_code)]
struct RunListTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    range: TimeRange,
    /// Whether the page asks again every few seconds.
    live: bool,
    fact: String,
    notes: Vec<String>,
    tabs: Vec<TabView>,
    orders: Vec<Choice>,
    order_words: String,
    filters: Vec<FilterWord>,
    form: FilterForm,
    graph: Graph,
    lines: Vec<ListLine>,
    page_words: String,
    previous_url: Option<String>,
    next_url: Option<String>,
    /// From a page of older runs back to the first one.
    newest_url: Option<String>,
    /// The runs that were submitted before those of this list.
    older_url: Option<String>,
    timeline_url: String,
    /// Why there is no line.
    empty: String,
    larger: Vec<Choice>,
    panel: Option<PanelPlace>,
}

/// The runs the page is about, and what to say about how they were chosen.
struct Loaded {
    window: RunWindow,
    /// The time of the page: the asked one, or the lives of the asked runs.
    range: TimeRange,
    chosen: Chosen,
    notes: Vec<String>,
    /// Where the older runs begin that the page did not read.
    older: Option<RunCursor>,
}

/// How the runs of the page were chosen.
enum Chosen {
    /// The time range.
    Time,
    Ids,
    /// The children of a run, or a workflow, whenever they ran: in words, and how many
    /// there are.
    Related(&'static str, Count),
    /// One page of all stored runs, whenever they ran.
    Stored(StoredRuns),
}

/// What the store said about all runs with the filters of the page.
struct StoredRuns {
    all: Count,
    /// The runs in each status, for the tabs. A store does not count those of one call.
    by_status: Option<Vec<(InvocationStatus, Count)>>,
    /// The store looked for all filters, so nothing is left to choose from its answer.
    is_filtered: bool,
    /// It stopped before the page was full.
    stopped: bool,
}

/// Longer ranges than this one, for a page that found nothing.
pub(super) fn larger_ranges(
    range: &TimeRange,
    url: impl Fn(&'static str) -> String,
) -> Vec<Choice> {
    let at = range
        .preset
        .as_deref()
        .and_then(|preset| PRESETS.iter().position(|(value, _)| *value == preset));
    let longer = at.map_or(PRESETS, |at| &PRESETS[at + 1..]);
    // Enough to choose from, always with the longest.
    let step = longer.len().div_ceil(4).max(1);
    longer
        .iter()
        .rev()
        .step_by(step)
        .map(|&(value, words)| Choice {
            words: words.to_owned(),
            url: url(value),
            on: false,
        })
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect()
}

/// `in the last 15 min`, `from 08:26:18 to 08:27:30 UTC, 27 Dec`.
pub(super) fn range_words(range: &TimeRange) -> String {
    if range.is_live() {
        format!("in the {}", range.label())
    } else {
        format!("from {}", range.label())
    }
}

pub(super) fn unreadable(error: &RustvelloError) -> Response {
    tracing::error!(%error, "cannot read the runs of the page");
    render_error(
        StatusCode::INTERNAL_SERVER_ERROR,
        &format!("The runs could not be read: {error}"),
    )
}

/// What a window left out, in words.
pub(super) fn window_notes(window: &RunWindow) -> Vec<String> {
    let mut notes = Vec::new();
    if let Some(cut_at) = window.cut_at {
        notes.push(format!(
            "Too much happened in this time range to show all of it. The page is complete from {} UTC; there is more before.",
            words::clock(cut_at, window.as_of())
        ));
    }
    if window.more_open > 0 {
        notes.push(format!(
            "At least {} not shown: there are too many to read at once.",
            words::count(window.more_open, "more run is", "more runs are")
        ));
    }
    notes
}

async fn load(
    state: &AppState,
    app: &AppInstance,
    query: &RunListQuery,
    request: &CursorRequest<RunCursor>,
) -> RustvelloResult<Loaded> {
    let asked = TimeRange::parse(&query.range, Utc::now());
    let ids: Vec<InvocationId> = listed(query.inv_ids.as_ref())
        .into_iter()
        .map(InvocationId::from)
        .collect();
    if !ids.is_empty() {
        // Without a range these are whole lives; with one, the states at its end.
        let range = query.has_range().then_some(&asked);
        let wanted = ids.len();
        let window = runs::load_ids(state, app, ids, range).await?;
        let mut loaded = chosen(window, &asked, range.is_some(), Chosen::Ids);
        let missing = wanted.saturating_sub(loaded.window.runs.len() + loaded.window.more_open);
        if missing > 0 {
            let or_older = if range.is_some() {
                " or ended before this time range"
            } else {
                ""
            };
            loaded.notes.push(format!(
                "{} of the {wanted} asked for {} not stored{or_older}.",
                missing,
                if missing == 1 { "is" } else { "are" }
            ));
        }
        return Ok(loaded);
    }
    if let Some(of) = query.related_to() {
        let related = load_related(state, app, &of, request.after.as_ref(), &asked).await?;
        // Nothing found: perhaps a part of the id of a workflow, which only a range can
        // answer.
        let is_part = matches!(of, RunsOf::Workflow(_)) && request.after.is_none();
        if !is_part || !related.window.runs.is_empty() {
            return Ok(related);
        }
    } else if request.after.is_some() {
        return load_stored(state, app, query, request, &asked).await;
    }
    let window = runs::load(state, app, &asked).await?;
    Ok(Loaded {
        notes: window_notes(&window),
        range: asked,
        older: Some(RunCursor::new(
            window.counted_from(),
            InvocationId::from(""),
        )),
        window,
        chosen: Chosen::Time,
    })
}

/// The last submitted children of a run or members of a workflow, or those before `after`.
async fn load_related(
    state: &AppState,
    app: &AppInstance,
    of: &RunsOf,
    after: Option<&RunCursor>,
    asked: &TimeRange,
) -> RustvelloResult<Loaded> {
    let store = &app.state_backend;
    let (found, all) = tokio::try_join!(
        store.list_related(of, after, PageSize::new(RELATED_RUNS)),
        store.count_related(of, COUNT_MOST),
    )?;
    let ids: Vec<InvocationId> = found
        .items
        .into_iter()
        .map(|run| run.invocation_id)
        .collect();
    let read = ids.len();
    let window = runs::load_ids(state, app, ids, None).await?;
    let what = match of {
        RunsOf::Parent(_) => "started by one run",
        RunsOf::Workflow(_) => "of one workflow",
    };
    let mut loaded = chosen(window, asked, false, Chosen::Related(what, all));
    let there_are = format!("There are {} of these runs.", count_words(all));
    if found.next.is_some() {
        loaded.notes.push(format!(
            "{there_are} This page has {read} of them; the link Older leads to those submitted before."
        ));
    } else if after.is_some() {
        loaded.notes.push(format!(
            "{there_are} This page has the {read} submitted first."
        ));
    }
    loaded.older = found.next;
    Ok(loaded)
}

/// One page of all stored runs with these filters, the last submitted first.
async fn load_stored(
    state: &AppState,
    app: &AppInstance,
    query: &RunListQuery,
    request: &CursorRequest<RunCursor>,
    asked: &TimeRange,
) -> RustvelloResult<Loaded> {
    let (filter, is_filtered) = query.stored_filter();
    let store = &app.orchestrator;
    let (found, (all, by_status)) = tokio::try_join!(
        store.list_runs(&filter, request.after.as_ref(), request.size),
        async {
            if filter.call.is_some() {
                let all = store.count_runs(&filter, COUNT_MOST).await?;
                return Ok::<_, RustvelloError>((all, None));
            }
            let counts = store
                .count_by_status(filter.task.as_ref(), COUNT_MOST)
                .await?;
            let wanted = if filter.statuses.is_empty() {
                ALL_STATUSES
            } else {
                filter.statuses.as_slice()
            };
            Ok((count_of(&counts, wanted), Some(counts)))
        },
    )?;
    let stopped = stopped_early(&found, request.size);
    let ids: Vec<InvocationId> = found
        .items
        .into_iter()
        .map(|run| run.invocation_id)
        .collect();
    let read = ids.len();
    let window = runs::load_ids(state, app, ids, None).await?;
    let stored = StoredRuns {
        all: at_least(all, read),
        by_status,
        is_filtered,
        stopped,
    };
    let mut loaded = chosen(window, asked, false, Chosen::Stored(stored));
    let missing = read.saturating_sub(loaded.window.runs.len());
    if missing > 0 {
        loaded.notes.push(format!(
            "{} of this page left no history, so the table does not show them.",
            words::count(missing, "run", "runs")
        ));
    }
    if stopped && read > 0 {
        loaded.notes.push(
            "The store looked through many runs that do not fit the filters, and stopped before this page was full. The link Older goes on."
                .to_owned(),
        );
    }
    if !is_filtered {
        loaded.notes.push(
            "Among all stored runs only a task, a call and a last status can be looked for. The other filters choose from the runs of this page."
                .to_owned(),
        );
    }
    loaded.older = found.next;
    Ok(loaded)
}

/// Whether a stored run with these filters was submitted before `place`, as far as the
/// store looked: when it stopped without one, the page of older runs goes on.
async fn is_any_before(app: &AppInstance, filter: &page::RunFilter, place: &RunCursor) -> bool {
    let one = PageSize::new(1);
    match app.orchestrator.list_runs(filter, Some(place), one).await {
        Ok(found) => !found.items.is_empty() || found.next.is_some(),
        Err(error) => {
            tracing::warn!(%error, "cannot look for older runs");
            false
        }
    }
}

/// A window of chosen runs. Its own range counts as live while a run is open, but
/// it is not the last 15 minutes, so the page shows its dates.
fn chosen(window: Option<RunWindow>, asked: &TimeRange, in_range: bool, chosen: Chosen) -> Loaded {
    let window = window.unwrap_or_else(|| RunWindow {
        range: asked.clone(),
        runs: Vec::new(),
        workers: Vec::new(),
        cut_at: None,
        more_open: 0,
        slot_worker: HashMap::new(),
    });
    Loaded {
        range: if in_range || window.runs.is_empty() {
            asked.clone()
        } else {
            TimeRange::fixed(window.range.start, window.range.end)
        },
        notes: window_notes(&window),
        window,
        chosen,
        older: None,
    }
}

async fn list(
    State(state): State<AppState>,
    Query(query): Query<RunListQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let request = CursorRequest::<RunCursor>::read(query.place(), Some(query.lines_per_page()))?;
    let open = given(query.open.as_ref()).map(str::to_owned);
    let (loaded, panel) = tokio::join!(load(&state, &app, &query, &request), async {
        match &open {
            Some(id) => Some(load_panel(&state, &app, id, query.list_url()).await),
            None => None,
        }
    });
    let mut loaded = loaded.map_err(|error| unreadable(&error))?;
    let older = loaded.older.take();
    let window = &loaded.window;
    let stored = match &loaded.chosen {
        Chosen::Stored(stored) => Some(stored),
        _ => None,
    };

    let filter = query.filter();
    // What the store has chosen stays: a run may have changed its state since.
    let is_chosen = stored.is_some_and(|stored| stored.is_filtered);
    let kept: Vec<&Run> = window
        .runs
        .iter()
        .filter(|run| is_chosen || filter.keeps(run, window))
        .collect();
    let tab = query.tab();
    let in_tab: Vec<&Run> = kept
        .iter()
        .copied()
        .filter(|run| is_chosen || tab.has(run))
        .collect();
    let order = if stored.is_some() {
        Order::Newest
    } else {
        query.order()
    };
    let all_lines = table::lines(&in_tab, order, given(query.group.as_ref()));
    let page = PageOf::new(
        all_lines.len(),
        query.page.unwrap_or(1),
        query.lines_per_page(),
    );
    let shown = &all_lines[page.start..page.end];

    let on_lines: Vec<&Run> = shown
        .iter()
        .filter_map(|line| match &line.kind {
            LineKind::Run(run) | LineKind::Member(run) => Some(*run),
            LineKind::Group(_) => None,
        })
        .collect();
    let older_url = match older {
        Some(place) if page.page == page.pages => query.older_url(&app, &loaded, &place).await,
        _ => None,
    };
    let mut texts = read_texts(&app, &on_lines).await;
    let lines_of_runs = on_lines.len();

    // Opening a waiting line stays on its page.
    let this_page = (page.page > 1).then(|| page.page.to_string());
    let mut lines = Vec::with_capacity(shown.len() + 4);
    let mut section: Option<Section> = None;
    for line in shown {
        if line.section != section {
            section = line.section;
            lines.extend(section.map(|section| ListLine {
                heading: Some(section.heading(&in_tab)),
                ..ListLine::default()
            }));
        }
        lines.push(match &line.kind {
            LineKind::Run(run) | LineKind::Member(run) => {
                let texts = texts.remove(&run.id).unwrap_or_default();
                let options = app.task_config(run.task_id());
                ListLine {
                    run: Some(RunLine {
                        row: RunRow::new(run, window, options, texts.error.as_deref()),
                        arguments: texts.arguments,
                        open: open.as_deref() == Some(run.id.as_str()),
                        member: matches!(line.kind, LineKind::Member(_)),
                    }),
                    ..ListLine::default()
                }
            }
            LineKind::Group(group) => {
                let task = group.runs.first().map_or("", |run| run.task_id());
                let other = (!group.open).then_some(group.key.as_str());
                ListLine {
                    group: GroupRow::new(group, window, app.task_config(task)).map(|row| {
                        GroupLine {
                            row,
                            url: query.address(&[("group", other), ("page", this_page.as_deref())]),
                        }
                    }),
                    ..ListLine::default()
                }
            }
        });
    }

    let filters = query.filter_words();
    let narrowed = !filters.is_empty();
    let page_url = |number: usize| {
        let number = number.to_string();
        query.address(&[("page", Some(number.as_str()))])
    };
    let order_choice = |words: &str, value: Option<&str>, this: Order| Choice {
        words: words.to_owned(),
        url: query.address(&[("order", value), ("group", None), ("after", None)]),
        on: order == this,
    };
    let orders = vec![
        order_choice("needs a look first", None, Order::LookFirst),
        order_choice("newest first", Some("new"), Order::Newest),
    ];
    let mut larger = larger_ranges(&loaded.range, |value| {
        query.address(&[
            ("time_range", Some(value)),
            ("start_date", None),
            ("end_date", None),
            ("after", None),
        ])
    });
    larger.extend(older_url.iter().map(|url| Choice {
        words: "older runs".to_owned(),
        url: url.clone(),
        on: false,
    }));
    let count_in = |tab: Tab| match stored {
        Some(stored) => Some(count_of(stored.by_status.as_ref()?, tab.statuses()?)),
        None => {
            let count = kept.iter().filter(|run| tab.has(run)).count();
            Some(Count::Exact(count as u64))
        }
    };
    Ok(HtmlTemplate(RunListTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "invocations",
        live: window.range.is_live(),
        fact: fact(&loaded, kept.len(), narrowed),
        tabs: tabs(&query, tab, stored.is_some(), count_in),
        order_words: orders
            .iter()
            .find(|choice| choice.on)
            .map(|choice| choice.words.clone())
            .unwrap_or_default(),
        orders,
        form: filter_form(&query, &app, window),
        filters,
        graph: Graph::new(&kept, &window.range),
        lines,
        page_words: match stored {
            Some(stored) => format!(
                "{} of {}",
                words::count(lines_of_runs, "line", "lines"),
                count_words(stored.all)
            ),
            None => page.text(),
        },
        newest_url: query.place().map(|_| query.address(&[("after", None)])),
        older_url,
        previous_url: (page.page > 1).then(|| page_url(page.page - 1)),
        next_url: (page.page < page.pages).then(|| page_url(page.page + 1)),
        timeline_url: timeline_url(&query, &loaded, tab, shown),
        empty: empty_words(&loaded, kept.len(), tab, narrowed),
        larger,
        panel,
        notes: loaded.notes,
        range: loaded.range,
    }))
}

/// The short fact beside the title.
fn fact(loaded: &Loaded, kept: usize, narrowed: bool) -> String {
    let all = loaded.window.runs.len();
    match &loaded.chosen {
        Chosen::Ids => format!("{kept} chosen by id"),
        Chosen::Related(what, count) if *count == Count::Exact(kept as u64) => {
            format!("{kept} {what}, whenever they ran")
        }
        Chosen::Related(what, count) => {
            format!(
                "{kept} of {} {what}, whenever they ran",
                count_words(*count)
            )
        }
        Chosen::Stored(stored) if !stored.is_filtered => {
            format!("{kept} of {all} on this page, whenever they ran")
        }
        Chosen::Stored(stored) => format!("{} stored, whenever they ran", count_words(stored.all)),
        Chosen::Time if narrowed => format!("{kept} of {all} in this time range"),
        Chosen::Time => format!("{all} in this time range"),
    }
}

fn empty_words(loaded: &Loaded, kept: usize, tab: Tab, narrowed: bool) -> String {
    let time = range_words(&loaded.range);
    let word = tab.word().to_lowercase();
    if kept > 0 {
        return format!(
            "{} {time}, none of them {word}.",
            words::count(kept, "run", "runs")
        );
    }
    match &loaded.chosen {
        Chosen::Ids => "None of the chosen runs is stored in this time.".to_owned(),
        Chosen::Related(..) => "No such run is stored any more.".to_owned(),
        Chosen::Stored(stored) if stored.stopped => {
            "The store looked through many runs without one that fits the filters, and stopped."
                .to_owned()
        }
        Chosen::Stored(_) if narrowed => "No older run with these filters is stored.".to_owned(),
        Chosen::Stored(_) => "No older run is stored.".to_owned(),
        Chosen::Time if narrowed => format!("No run with these filters {time}."),
        Chosen::Time => format!("No run {time}."),
    }
}

/// `count`: the runs of a tab, `None` when nobody counted them. `is_stored`: the page
/// shows all stored runs, which nobody can search for recovered ones.
fn tabs(
    query: &RunListQuery,
    selected: Tab,
    is_stored: bool,
    count: impl Fn(Tab) -> Option<Count>,
) -> Vec<TabView> {
    let from_status = query.tab_of_status().is_some();
    Tab::EVERY
        .into_iter()
        .filter(|tab| *tab == selected || !is_stored || *tab != Tab::Recovered)
        .filter_map(|tab| {
            let count = count(tab);
            if count == Some(Count::Exact(0)) && !tab.always() && tab != selected {
                return None;
            }
            let value = (tab != Tab::All).then(|| tab.value());
            let mut changes = vec![("state", value), ("group", None)];
            if from_status {
                // The tab replaces the old name that selected it.
                changes.extend([("status", None), ("status_mode", None)]);
            }
            Some(TabView {
                word: tab.word(),
                class: tab.class(),
                recovered: tab == Tab::Recovered,
                count: count.map(count_words).unwrap_or_default(),
                url: query.address(&changes),
                on: tab == selected,
            })
        })
        .collect()
}

fn filter_form(query: &RunListQuery, app: &AppInstance, window: &RunWindow) -> FilterForm {
    const KEPT: &[&str] = &[
        "time_range",
        "start_date",
        "end_date",
        "inv_ids",
        "runner_ids",
        "parent",
        "call_id",
        "order",
        "after",
    ];
    // What is selected now stays in the list, also when nothing has it any more.
    let tasks = |mut ids: BTreeSet<String>, selected: Option<&str>| -> Vec<Pick> {
        ids.extend(selected.map(str::to_owned));
        ids.into_iter()
            .map(|id| Pick {
                on: selected == Some(id.as_str()),
                words: id.clone(),
                value: id,
            })
            .collect()
    };
    let known = app.task_ids.iter().map(ToString::to_string);
    let with_runs = window.runs.iter().map(|run| run.task_id().to_owned());
    let workflow_types = window
        .runs
        .iter()
        .filter_map(|run| Some(run.identity.workflow.as_ref()?.1.clone()))
        .collect();
    let selected = query.statuses().unwrap_or_default();
    let mut statuses: Vec<Pick> = ALL_STATUSES
        .iter()
        .map(|status| Pick {
            value: format!("{status:?}"),
            words: words::status(*status).to_owned(),
            on: selected == [*status],
        })
        .collect();
    if selected.len() > 1 {
        let words: Vec<&str> = selected
            .iter()
            .map(|status| words::status(*status))
            .collect();
        statuses.insert(
            0,
            Pick {
                value: query.status.clone().unwrap_or_default(),
                words: words.join(" or "),
                on: true,
            },
        );
    }
    FilterForm {
        hidden: query
            .pairs()
            .into_iter()
            .filter(|(name, _)| KEPT.contains(name))
            .collect(),
        tasks: tasks(
            known.chain(with_runs).collect(),
            given(query.task_id.as_ref()),
        ),
        workflow_types: tasks(workflow_types, given(query.workflow_type.as_ref())),
        workflow_id: given(query.workflow_id.as_ref())
            .unwrap_or_default()
            .to_owned(),
        statuses,
        at_any_time: query.at_any_time(),
        limits: [25, 50, table::MAX_LINES]
            .into_iter()
            .map(|limit| Pick {
                value: limit.to_string(),
                words: format!("{limit} lines"),
                on: query.lines_per_page() == limit,
            })
            .collect(),
    }
}

/// The timeline of the same time and filters. What the timeline has no filter for
/// goes along as the ids of the shown runs.
fn timeline_url(
    query: &RunListQuery,
    loaded: &Loaded,
    tab: Tab,
    shown: &[table::Line<'_>],
) -> String {
    let mut pairs = url::form_urlencoded::Serializer::new(String::new());
    for (name, value) in [
        ("task_id", &query.task_id),
        ("workflow_type", &query.workflow_type),
        ("workflow_id", &query.workflow_id),
        ("runner_ids", &query.runner_ids),
    ] {
        if let Some(value) = given(value.as_ref()) {
            pairs.append_pair(name, value);
        }
    }
    let by_id = matches!(loaded.chosen, Chosen::Ids | Chosen::Stored(_))
        || tab != Tab::All
        || given(query.parent.as_ref()).is_some()
        || given(query.status.as_ref()).is_some()
        || given(query.call_id.as_ref()).is_some();
    if by_id {
        let ids: BTreeSet<&str> = shown
            .iter()
            .flat_map(|line| match &line.kind {
                LineKind::Run(run) | LineKind::Member(run) => std::slice::from_ref(run),
                LineKind::Group(group) => group.runs.as_slice(),
            })
            .map(|run| run.id.as_str())
            .take(table::MAX_LINES)
            .collect();
        if !ids.is_empty() {
            let ids: Vec<&str> = ids.into_iter().collect();
            pairs.append_pair("inv_ids", &ids.join(","));
        }
    }
    let filters = pairs.finish();
    let and = if filters.is_empty() { "" } else { "&" };
    format!(
        "/invocations/timeline?{}{and}{filters}",
        loaded.range.query()
    )
}

// ---------------------------------------------------------------------------
// One run at the right
// ---------------------------------------------------------------------------

#[derive(Template)]
#[template(path = "invocations/partials/run_panel.html")]
struct PanelTemplate {
    panel: PanelPlace,
}

/// The column alone, for the script that opens a run without a new page.
async fn panel(
    State(state): State<AppState>,
    Path(inv_id): Path<String>,
    Query(query): Query<RunListQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let panel = load_panel(&state, &app, &inv_id, query.list_url()).await;
    let status = if panel.run.is_some() {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok((status, HtmlTemplate(PanelTemplate { panel })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(text: &str) -> RunListQuery {
        let uri = format!("http://localhost/invocations?{text}")
            .parse()
            .unwrap();
        Query::<RunListQuery>::try_from_uri(&uri).unwrap().0
    }

    #[test]
    fn an_old_status_link_selects_its_tab_and_other_names_stay_a_filter() {
        let failed = query("status=Failed&time_range=1h");
        assert_eq!(failed.tab(), Tab::Failed);
        assert!(failed.filter().statuses.is_none() && failed.filter_words().is_empty());

        let taken = query("status=Pending");
        assert_eq!(taken.tab(), Tab::All);
        assert_eq!(
            taken.filter().statuses,
            Some(vec![InvocationStatus::Pending])
        );
        assert_eq!(taken.filter_words()[0].value, "Pending");
        assert_eq!(taken.filter_words()[0].remove_url, "/invocations");

        let once = query("status=Running&status_mode=history&state=failed");
        assert_eq!(once.tab(), Tab::Failed);
        assert!(once.filter().at_any_time && once.filter().statuses.is_some());

        // A name that does not exist finds nothing, and says so.
        let bogus = query("status=Bogus");
        assert_eq!(bogus.filter().statuses, Some(Vec::new()));
        assert!(bogus.filter_words()[0].value.contains("no such status"));
    }

    #[test]
    fn the_address_keeps_what_is_not_changed_and_drops_page_and_open_run() {
        let query = query("task_id=python%3A%3Ashop.pay&page=3&open=x&limit=25&state=&order=new");
        assert_eq!(query.lines_per_page(), 25);
        assert_eq!(query.order(), Order::Newest);
        assert_eq!(
            query.address(&[("order", None), ("page", Some("4"))]),
            "/invocations?task_id=python%3A%3Ashop.pay&limit=25&page=4"
        );
        assert_eq!(super::RunListQuery::default().address(&[]), "/invocations");
        assert_eq!(super::RunListQuery::default().lines_per_page(), 100);
    }

    /// What a store cannot look for must not be left out in silence.
    #[test]
    fn a_store_is_asked_for_the_filters_that_it_knows() {
        use InvocationStatus as S;
        let of = |text: &str| query(text).stored_filter();
        let (filter, is_all) = of("task_id=python%3A%3Ashop.pay&state=failed");
        assert_eq!(filter.task.unwrap().to_string(), "python::shop.pay");
        assert_eq!(
            (filter.statuses, is_all),
            (vec![S::Failed, S::Killed], true)
        );
        assert_eq!(of("status=Pending").0.statuses, [S::Pending]);
        assert_eq!(of(""), (page::RunFilter::default(), true));
        for text in [
            "workflow_id=flow",
            "parent=run",
            "runner_ids=worker",
            "state=recovered",
            "state=failed&status=Pending",
            "status=Running&status_mode=history",
            "status=Bogus",
            "task_id=nonsense",
        ] {
            assert!(!of(text).1, "{text}");
        }
    }

    /// A time range or ids say which runs are meant; a place in all runs would not fit.
    #[test]
    fn a_place_counts_only_in_all_stored_runs() {
        assert_eq!(query("after=5_a&task_id=x").place(), Some("5_a"));
        for text in ["after=5_a&time_range=1h", "after=5_a&inv_ids=b", "after="] {
            assert_eq!(query(text).place(), None, "{text}");
        }
        let children = query("parent=run").related_to();
        assert_eq!(children, Some(RunsOf::Parent(InvocationId::from("run"))));
        let members = query("workflow=flow").related_to();
        assert_eq!(members, Some(RunsOf::Workflow(InvocationId::from("flow"))));
        assert_eq!(query("parent=run&time_range=1h").related_to(), None);
    }

    #[test]
    fn ids_are_read_with_commas_and_spaces_each_once() {
        let text = "b, a\nb\tc".to_owned();
        assert_eq!(listed(Some(&text)), ["a", "b", "c"]);
        assert!(listed(Some(&" ,\n".to_owned())).is_empty());
    }

    /// A store looks through so many runs for one page, and not through all.
    #[test]
    fn an_empty_page_says_when_the_store_has_not_seen_all() {
        let asked = TimeRange::parse(&RangeParams::default(), Utc::now());
        let words = |stopped: bool| {
            let stored = StoredRuns {
                all: Count::Exact(0),
                by_status: None,
                is_filtered: true,
                stopped,
            };
            let loaded = chosen(None, &asked, false, Chosen::Stored(stored));
            empty_words(&loaded, 0, Tab::All, true)
        };
        assert_eq!(words(false), "No older run with these filters is stored.");
        assert!(words(true).ends_with("and stopped."), "{}", words(true));
    }

    #[test]
    fn an_empty_page_offers_only_longer_ranges() {
        let words = |preset: &str| -> Vec<String> {
            let params = RangeParams {
                time_range: Some(preset.to_owned()),
                ..RangeParams::default()
            };
            larger_ranges(&TimeRange::parse(&params, Utc::now()), str::to_owned)
                .into_iter()
                .map(|choice| choice.url)
                .collect()
        };
        assert_eq!(words("15m"), ["3h", "1d", "1w"]);
        assert_eq!(words("3d"), ["1w"]);
        assert!(words("1w").is_empty());
    }
}
