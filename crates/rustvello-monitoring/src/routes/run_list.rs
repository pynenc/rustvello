//! The list of runs, `/invocations`, and the column at its right with one run.

use std::collections::{BTreeSet, HashMap, HashSet};

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Router;
use chrono::{Duration, Utc};
use futures_util::{stream, StreamExt};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::config::ArgumentPrintMode;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};
use rustvello_proto::trigger::TriggerRunQuery;

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::routes::calls::{full_time, path_part};
use crate::routes::invocations::{load_steps_around, StepsAround};
use crate::routes::payloads::PayloadView;
use crate::runs::overview::{self, Arguments};
use crate::runs::table::{
    self, Bar, Graph, GroupRow, LineKind, Order, PageOf, Remark, RunFilter, RunRow, Section, Tab,
};
use crate::runs::task_stats::{option_list, option_words};
use crate::runs::why::{Facts, Origin};
use crate::runs::words::{self, seconds_between};
use crate::runs::{self, why, RangeParams, Run, RunState, RunWindow, TimeRange, PRESETS};
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, render_error, AppResult, HtmlTemplate};
use crate::AppInstance;

/// Reads at the same time.
const PARALLEL: usize = 32;
/// Most runs of one workflow that are read when no time range is given.
const MAX_WORKFLOW_RUNS: usize = 2_000;
/// Entries of the history, brothers and children in the column of one run.
const PANEL_HISTORY: usize = 40;
const PANEL_FAMILY: usize = 12;
/// Characters of one value in the column of one run. The run page has all of it.
const PANEL_VALUE: usize = 2_000;
/// The class of a program that submits runs and works on none.
const EXTERNAL_RUNNER: &str = "ExternalRunner";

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
    workflow_id: Option<String>,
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
            ("call_id", self.call_id.as_ref()),
            ("runner_ids", self.runner_ids.as_ref()),
            ("inv_ids", self.inv_ids.as_ref()),
            ("order", self.order.as_ref()),
            ("group", self.group.as_ref()),
            ("limit", limit.as_ref()),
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

    fn has_range(&self) -> bool {
        given(self.range.time_range.as_ref()).is_some()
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
    count: usize,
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
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Chosen {
    Time,
    Ids,
    Workflow,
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
            "Too much happened in this time range to count all of it: only what happened after {} UTC is counted.",
            words::clock(cut_at, window.as_of())
        ));
    }
    if window.more_open > 0 {
        notes.push(format!(
            "{} not shown: there are too many to read at once.",
            words::count(window.more_open, "more run is", "more runs are")
        ));
    }
    notes
}

async fn load(
    state: &AppState,
    app: &AppInstance,
    query: &RunListQuery,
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
    if let (Some(workflow), false) = (given(query.workflow_id.as_ref()), query.has_range()) {
        let id = InvocationId::from(workflow);
        let (ids, all) = app
            .state_backend
            .get_workflow_invocations_page(&id, MAX_WORKFLOW_RUNS, 0)
            .await?;
        // Nothing found: perhaps a part of an id, which only a range can answer.
        if !ids.is_empty() {
            let left_out = all.saturating_sub(ids.len());
            let window = runs::load_ids(state, app, ids, None).await?;
            let mut loaded = chosen(window, &asked, false, Chosen::Workflow);
            if left_out > 0 {
                loaded.notes.push(format!(
                    "This workflow has {all} runs and {left_out} of them are not shown. Choose a time range to see the others."
                ));
            }
            return Ok(loaded);
        }
    }
    let window = runs::load(state, app, &asked).await?;
    Ok(Loaded {
        notes: window_notes(&window),
        range: asked,
        window,
        chosen: Chosen::Time,
    })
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
    }
}

async fn list(
    State(state): State<AppState>,
    Query(query): Query<RunListQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let open = given(query.open.as_ref()).map(str::to_owned);
    let (loaded, panel) = tokio::join!(load(&state, &app, &query), async {
        match &open {
            Some(id) => Some(load_panel(&state, &app, &query, id).await),
            None => None,
        }
    });
    let loaded = loaded.map_err(|error| unreadable(&error))?;
    let window = &loaded.window;

    let filter = query.filter();
    let kept: Vec<&Run> = window
        .runs
        .iter()
        .filter(|run| filter.keeps(run, window))
        .collect();
    let tab = query.tab();
    let in_tab: Vec<&Run> = kept.iter().copied().filter(|run| tab.has(run)).collect();
    let all_lines = table::lines(&in_tab, query.order(), given(query.group.as_ref()));
    let page = PageOf::new(
        all_lines.len(),
        query.page.unwrap_or(1),
        query.lines_per_page(),
    );
    let shown = &all_lines[page.start..page.end];

    let wanted: Vec<Wanted> = shown
        .iter()
        .filter_map(|line| match &line.kind {
            LineKind::Run(run) | LineKind::Member(run) => Some(Wanted::of(run)),
            LineKind::Group(_) => None,
        })
        .collect();
    let mut texts = read_texts(&app, wanted).await;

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
    let order = query.order();
    let order_choice = |words: &str, value: Option<&str>, this: Order| Choice {
        words: words.to_owned(),
        url: query.address(&[("order", value), ("group", None)]),
        on: order == this,
    };
    let orders = vec![
        order_choice("needs a look first", None, Order::LookFirst),
        order_choice("newest first", Some("new"), Order::Newest),
    ];
    Ok(HtmlTemplate(RunListTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "invocations",
        live: window.range.is_live(),
        fact: fact(&loaded, kept.len(), narrowed),
        tabs: tabs(&query, &kept, tab),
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
        page_words: page.text(),
        previous_url: (page.page > 1).then(|| page_url(page.page - 1)),
        next_url: (page.page < page.pages).then(|| page_url(page.page + 1)),
        timeline_url: timeline_url(&query, &loaded, tab, shown),
        empty: empty_words(&loaded, kept.len(), tab, narrowed),
        larger: larger_ranges(&loaded.range, |value| {
            query.address(&[
                ("time_range", Some(value)),
                ("start_date", None),
                ("end_date", None),
            ])
        }),
        panel,
        notes: loaded.notes,
        range: loaded.range,
    }))
}

/// The short fact beside the title.
fn fact(loaded: &Loaded, kept: usize, narrowed: bool) -> String {
    let all = loaded.window.runs.len();
    match loaded.chosen {
        Chosen::Ids => format!("{kept} chosen by id"),
        Chosen::Workflow => format!("{kept} of one workflow, whenever they ran"),
        Chosen::Time if narrowed => format!("{kept} of {all} in this time range"),
        Chosen::Time => format!("{all} in this time range"),
    }
}

fn empty_words(loaded: &Loaded, kept: usize, tab: Tab, narrowed: bool) -> String {
    let time = range_words(&loaded.range);
    let word = tab.word().to_lowercase();
    if kept > 0 {
        format!(
            "{} {time}, none of them {word}.",
            words::count(kept, "run", "runs")
        )
    } else if loaded.chosen != Chosen::Time {
        "None of the chosen runs is stored in this time.".to_owned()
    } else if narrowed {
        format!("No run with these filters {time}.")
    } else {
        format!("No run {time}.")
    }
}

fn tabs(query: &RunListQuery, kept: &[&Run], selected: Tab) -> Vec<TabView> {
    let from_status = query.tab_of_status().is_some();
    Tab::EVERY
        .into_iter()
        .filter_map(|tab| {
            let count = kept.iter().filter(|run| tab.has(run)).count();
            if count == 0 && !tab.always() && tab != selected {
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
                count,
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
        "call_id",
        "order",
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
    let by_id = loaded.chosen == Chosen::Ids
        || tab != Tab::All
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
// Texts that the window does not have
// ---------------------------------------------------------------------------

/// A run whose arguments (and error) the page shows.
struct Wanted {
    id: String,
    call_id: String,
    failed: bool,
}

impl Wanted {
    fn of(run: &Run) -> Self {
        Self {
            id: run.id.clone(),
            call_id: run.identity.call_id.clone(),
            failed: run.state == RunState::Failed,
        }
    }
}

#[derive(Default)]
struct Texts {
    arguments: Arguments,
    error: Option<String>,
}

async fn read_texts(app: &AppInstance, wanted: Vec<Wanted>) -> HashMap<String, Texts> {
    stream::iter(wanted.into_iter().map(|run| async move {
        let (arguments, error) = tokio::join!(read_arguments(app, &run.call_id), async {
            if run.failed {
                read_error(app, &run.id).await
            } else {
                None
            }
        });
        (run.id, Texts { arguments, error })
    }))
    .buffered(PARALLEL)
    .collect()
    .await
}

async fn read_arguments(app: &AppInstance, call_id: &str) -> Arguments {
    let problem = |reason: String| Arguments {
        short: "not readable".to_owned(),
        full: format!("The arguments could not be read: {reason}"),
        values: Vec::new(),
    };
    let id = match call_id.parse::<CallId>() {
        Ok(id) => id,
        Err(error) => return problem(error.to_string()),
    };
    match app.state_backend.get_call(&id).await {
        Ok(call) => overview::arguments(
            &call.serialized_arguments,
            app.config.argument_print_mode,
            app.config.truncate_arguments_length,
        ),
        Err(error) => problem(error.to_string()),
    }
}

/// The stored error, or why it could not be read; `None` when there is none.
async fn read_error(app: &AppInstance, id: &str) -> Option<String> {
    match app.state_backend.get_error(&InvocationId::from(id)).await {
        Ok(error) => error.map(|error| error.to_string()),
        Err(error) => Some(format!("The error could not be read: {error}")),
    }
}

// ---------------------------------------------------------------------------
// One run at the right
// ---------------------------------------------------------------------------

/// The column at the right: a run, or why there is none.
struct PanelPlace {
    id: String,
    close_url: String,
    run: Option<RunPanel>,
    problem: String,
}

struct RunPanel {
    id: String,
    id_short: String,
    task: String,
    task_id: String,
    state: &'static str,
    class: &'static str,
    remark: Remark,
    took: String,
    /// Empty when it did not wait, or did not run.
    waited: String,
    ran: String,
    attempts: String,
    worker: Option<WorkerName>,
    bars: Vec<Bar>,
    from: String,
    to: String,
    history: Vec<HistoryLine>,
    states: String,
    earlier: usize,
    arguments: Vec<(String, PayloadView)>,
    /// In place of the arguments: there are none, they are hidden or not readable.
    arguments_note: String,
    result: Option<PayloadView>,
    result_note: String,
    error: Option<String>,
    origin: OriginView,
    workflow: Option<WorkflowName>,
    family: Vec<FamilyLine>,
    more_family: usize,
    options: Option<Vec<(&'static str, String)>>,
    /// The options that are not the usual ones.
    option_words: String,
    timeline_url: String,
}

/// A worker process as the panel names it.
#[derive(Clone)]
struct WorkerName {
    /// `web-1 · 3826`
    name: String,
    title: String,
    /// The id of its page and of its lane in the timeline; a client has none.
    id: Option<String>,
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

struct WorkflowName {
    id: String,
    id_short: String,
    task: String,
    task_id: String,
    /// This run is the first one of it.
    is_root: bool,
}

/// What started the run. At most one of the four is given.
#[derive(Default)]
struct OriginView {
    parent: Option<ParentView>,
    /// Ids of the runs before a step, with their short form.
    steps: Vec<(String, String)>,
    more_steps: usize,
    trigger: Option<TriggerView>,
    client: Option<WorkerName>,
}

struct ParentView {
    id: String,
    id_short: String,
    /// Its task, state and class, when it is still stored.
    known: Option<(String, &'static str, &'static str)>,
}

struct TriggerView {
    url: String,
    id: String,
    id_short: String,
    /// Events and runs that met its conditions, with their short form.
    events: Vec<(String, String)>,
    runs: Vec<(String, String)>,
}

struct HistoryLine {
    word: &'static str,
    class: &'static str,
    /// The stored name.
    stored: String,
    /// `08:26:28`, its milliseconds `.884`, and the whole time.
    at: String,
    ms: String,
    at_full: String,
    lasted: String,
    /// Percent of the longest one.
    width: String,
    worker: Option<WorkerName>,
    slot: String,
    /// Why it got the state; empty when nothing is known.
    reason: String,
    /// The reason says nothing new: a narrow panel leaves it out.
    plain: bool,
}

struct FamilyLine {
    id: String,
    /// 0 for the parent, 1 for its children, 2 for the children of this run.
    depth: usize,
    this: bool,
    task: String,
    arguments: Arguments,
    state: &'static str,
    class: &'static str,
    took: String,
}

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
    let panel = load_panel(&state, &app, &query, &inv_id).await;
    let status = if panel.run.is_some() {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok((status, HtmlTemplate(PanelTemplate { panel })))
}

async fn load_panel(
    state: &AppState,
    app: &AppInstance,
    query: &RunListQuery,
    id: &str,
) -> PanelPlace {
    let (run, problem) = match runs::load_run(state, app, &InvocationId::from(id)).await {
        Ok(Some(window)) => (read_panel(state, app, &window, id).await, String::new()),
        Ok(None) => (None, String::new()),
        Err(error) => (None, format!("The run could not be read: {error}")),
    };
    PanelPlace {
        id: id.to_owned(),
        close_url: query.address(&[("page", query.page.map(|page| page.to_string()).as_deref())]),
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
    let query = TriggerRunQuery {
        triggered_invocation_id: Some(InvocationId::from(run.id.as_str())),
        // It is claimed right before it submits the run.
        start: Some(run.submitted - Duration::minutes(10)),
        end: Some(run.submitted + Duration::minutes(1)),
        limit: Some(1),
        ..TriggerRunQuery::default()
    };
    let store = app.trigger_store.as_ref()?;
    let found = store.get_trigger_runs(&query).await.unwrap_or_default();
    let trigger = found.into_iter().next()?;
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
        async {
            if failed {
                read_error(app, id).await
            } else {
                None
            }
        },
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
        origin: if before > 0 {
            Origin::Steps(before)
        } else if origin.parent.is_some() {
            Origin::Run
        } else if origin.client.is_some() {
            Origin::Outside
        } else {
            Origin::Unknown
        },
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
        attempts: attempts_in_words(run.attempts, run.recovered),
        // Nobody has a run that waits.
        worker: run
            .last_slot()
            .filter(|_| !matches!(run.state, RunState::Waiting(_)))
            .map(|slot| WorkerName::of_slot(window, slot)),
        bars: table::bars(&run.segments, run.submitted, end),
        from: words::clock_ms(run.submitted, end),
        to: words::clock_ms(end, end),
        history: history_lines(run, window, &facts, caller.as_ref()),
        states: words::count(run.history.len(), "state", "states"),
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

/// The parent, its children around this run, and the children of this run.
async fn read_family(state: &AppState, app: &AppInstance, run: &Run) -> (Vec<FamilyLine>, usize) {
    let children_of = |id: InvocationId| async move {
        app.state_backend
            .get_child_invocations(&id)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(%error, invocation_id = %id, "cannot read the children of a run");
                Vec::new()
            })
    };
    let this = InvocationId::from(run.id.as_str());
    let parent = run.identity.parent.as_deref().map(InvocationId::from);
    let (children, brothers) = tokio::join!(children_of(this.clone()), async {
        match parent.clone() {
            Some(parent) => children_of(parent).await,
            None => Vec::new(),
        }
    });
    if parent.is_none() && children.is_empty() {
        return (Vec::new(), 0);
    }
    let all = children.len() + brothers.iter().filter(|id| **id != this).count();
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
    let more = all - brothers.len() - children.len();

    let mut ids = vec![this];
    ids.extend(parent);
    ids.extend(brothers);
    ids.extend(children.iter().map(|id| InvocationId::from(id.as_str())));
    let window = match runs::load_ids(state, app, ids, None).await {
        Ok(Some(window)) => window,
        Ok(None) => return (Vec::new(), all),
        Err(error) => {
            tracing::warn!(%error, "cannot read the family of a run");
            return (Vec::new(), all);
        }
    };
    let mut texts = read_texts(app, window.runs.iter().map(Wanted::of).collect()).await;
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

    #[test]
    fn ids_are_read_with_commas_and_spaces_each_once() {
        let text = "b, a\nb\tc".to_owned();
        assert_eq!(listed(Some(&text)), ["a", "b", "c"]);
        assert!(listed(Some(&" ,\n".to_owned())).is_empty());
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
