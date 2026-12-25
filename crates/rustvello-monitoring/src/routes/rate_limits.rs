//! Rate limits: which hold work back, how full each is, how long its line is and
//! when its last run starts.
//!
//! Everything is read through the rate limit store, in pages: it answers from one
//! row per key and never reads the waiting runs. The other pages take their part
//! about rate limits from here too.

use askama::Template;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::Router;
use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloError;
use rustvello_core::publication::MAX_SUBMIT_BLOCK;
use rustvello_core::rate::{
    waited_since, RateKey, RateLimitQuery, RateLimitView, RateWait, MAX_RATE_PAGE, RATE_PAGE,
};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::rate::RateLimit;
use rustvello_proto::status::InvocationStatus;

use crate::query::{PageRequest, TotalCount};
use crate::state::AppState;
use crate::svg::rate_chart;
use crate::util::formatting::format_duration_secs;
use crate::util::view_helpers::{get_active_app, render_error, AppResult, HtmlTemplate};
use crate::view::{FilterSummaryItem, PaginationView};
use crate::AppInstance;

const PATH: &str = "/rate-limits";
const KEY_PATH: &str = "/rate-limits/key";

/// Tasks whose lines are added up for the totals.
const MAX_WAITING_TASKS: usize = 100;
/// Tasks shown as bars above the table.
const SHOWN_WAITING_TASKS: usize = 8;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(overview))
        .route("/refresh", axum::routing::get(overview_refresh))
        .route("/key", axum::routing::get(key_page))
        .route("/key/refresh", axum::routing::get(key_refresh))
}

// ---------------------------------------------------------------------------
// Words
// ---------------------------------------------------------------------------

/// `10 per minute`.
fn limit_in_words(limit: RateLimit) -> String {
    format!(
        "{} per {}",
        grouped(limit.quota().into()),
        limit.period().name()
    )
}

/// `100,000`.
fn grouped(count: u64) -> String {
    let digits = count.to_string();
    let mut text = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

fn runs(count: u64) -> String {
    let runs = if count == 1 { "run" } else { "runs" };
    format!("{} {runs}", grouped(count))
}

fn utc(time: DateTime<Utc>) -> String {
    time.format("%Y-%m-%d %H:%M:%S UTC").to_string()
}

/// A time to come, as people read it (`in 1m 30s`) and in full.
struct Moment {
    relative: String,
    utc: String,
}

impl Moment {
    fn new(time: DateTime<Utc>, now: DateTime<Utc>) -> Self {
        let seconds = (time - now).num_milliseconds() as f64 / 1000.0;
        let relative = if seconds < 0.05 {
            "now".to_owned()
        } else if seconds < 172_800.0 {
            format!("in {}", format_duration_secs(seconds))
        } else {
            let hours = (seconds / 3600.0) as i64;
            format!("in {}d {}h", hours / 24, hours % 24)
        };
        Self {
            relative,
            utc: utc(time),
        }
    }
}

/// Whether a limit holds work back: the first thing the page has to tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pressure {
    /// More runs stand in line than may start now.
    HoldsBack,
    /// The limit lets every run in line start: they wait for a worker.
    Ready,
    /// Nothing waits, but the next run would have to.
    AtLimit,
    Free,
}

impl Pressure {
    fn of(view: &RateLimitView) -> Self {
        let remaining = u64::from(view.remaining);
        if view.waiting > remaining {
            Self::HoldsBack
        } else if view.waiting > 0 {
            Self::Ready
        } else if remaining == 0 {
            Self::AtLimit
        } else {
            Self::Free
        }
    }

    fn text(self) -> &'static str {
        match self {
            Self::HoldsBack => "Holds back work",
            Self::Ready => "Ready to start",
            Self::AtLimit => "At its limit",
            Self::Free => "Free",
        }
    }

    fn title(self) -> &'static str {
        match self {
            Self::HoldsBack => "Runs stand in line until the limit lets them start",
            Self::Ready => "The limit lets these runs start: they wait for a worker",
            Self::AtLimit => "No run waits, but the next one would have to",
            Self::Free => "A run can start now",
        }
    }

    fn icon(self) -> &'static str {
        match self {
            Self::HoldsBack => "hourglass_top",
            Self::Ready => "play_circle",
            Self::AtLimit => "pause_circle",
            Self::Free => "check_circle",
        }
    }

    fn class(self) -> &'static str {
        match self {
            Self::HoldsBack => "rate-state-holds",
            Self::Ready => "rate-state-ready",
            Self::AtLimit => "rate-state-limit",
            Self::Free => "rate-state-free",
        }
    }
}

fn percent(part: u64, whole: u64) -> u64 {
    (part.saturating_mul(100) / whole.max(1)).min(100)
}

/// A bar that is not empty is never drawn as empty.
fn visible_percent(part: u64, whole: u64) -> u64 {
    percent(part, whole).max(u64::from(part > 0))
}

fn limit_url(path: &str, task_id: &str, key: Option<&str>) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("task_id", task_id);
    if let Some(key) = key.filter(|key| !key.is_empty()) {
        query.append_pair("key", key);
    }
    format!("{path}?{}", query.finish())
}

// ---------------------------------------------------------------------------
// Runs in line by task: this page, the queue page, `/api/queues`
// ---------------------------------------------------------------------------

pub(crate) struct WaitingTask {
    pub task_id: String,
    pub waiting: u64,
    pub url: String,
    /// Of the longest line.
    pub percent: u64,
}

impl WaitingTask {
    pub fn count(&self) -> String {
        grouped(self.waiting)
    }
}

/// The lines of the tasks, the longest first.
pub(crate) struct WaitingTasks {
    pub tasks: Vec<WaitingTask>,
    pub total: u64,
    /// Whether these are all tasks with a line.
    pub complete: bool,
}

impl WaitingTasks {
    fn new(mut lines: Vec<(TaskId, u64)>) -> Self {
        let complete = lines.len() <= MAX_WAITING_TASKS;
        lines.truncate(MAX_WAITING_TASKS);
        let longest = lines.first().map_or(0, |(_, waiting)| *waiting);
        Self {
            total: lines.iter().map(|(_, waiting)| waiting).sum(),
            complete,
            tasks: lines
                .into_iter()
                .map(|(task_id, waiting)| {
                    let task_id = task_id.to_string();
                    WaitingTask {
                        url: limit_url(PATH, &task_id, None),
                        percent: visible_percent(waiting, longest),
                        task_id,
                        waiting,
                    }
                })
                .collect(),
        }
    }

    /// `at least 12,000 runs`.
    pub fn text(&self) -> String {
        let at_least = if self.complete { "" } else { "at least " };
        format!("{at_least}{}", runs(self.total))
    }

    /// `waits` or `wait`, to go after [`Self::text`].
    pub fn verb(&self) -> &'static str {
        if self.total == 1 {
            "waits"
        } else {
            "wait"
        }
    }

    fn shown(&self) -> &[WaitingTask] {
        &self.tasks[..self.tasks.len().min(SHOWN_WAITING_TASKS)]
    }

    fn not_shown(&self) -> usize {
        self.tasks.len().saturating_sub(SHOWN_WAITING_TASKS)
    }

    pub fn json(&self) -> serde_json::Value {
        let tasks: serde_json::Map<_, _> = self
            .tasks
            .iter()
            .map(|task| (task.task_id.clone(), task.waiting.into()))
            .collect();
        serde_json::json!({ "total": self.total, "complete": self.complete, "tasks": tasks })
    }
}

/// `None` when the backend has no rate limits or did not answer.
pub(crate) async fn load_waiting_tasks(app: &AppInstance) -> Option<WaitingTasks> {
    let store = app.orchestrator.rate_limits()?;
    match store.waiting_by_task(MAX_WAITING_TASKS + 1).await {
        Ok(lines) => Some(WaitingTasks::new(lines)),
        Err(error) => {
            tracing::warn!(%error, "cannot read the lines of the rate limits");
            None
        }
    }
}

// ---------------------------------------------------------------------------
// Waits of single runs: the run page and the timeline
// ---------------------------------------------------------------------------

/// Whether a run with this status can stand in the line of a rate limit.
pub(crate) fn can_wait_for_rate(status: InvocationStatus) -> bool {
    !status.is_terminal()
        && !matches!(
            status,
            InvocationStatus::Pending | InvocationStatus::Running
        )
}

/// Those of `ids` that wait for their rate limit now; one statement for up to
/// [`MAX_SUBMIT_BLOCK`] ids.
pub(crate) async fn load_rate_waits(app: &AppInstance, ids: &[InvocationId]) -> Vec<RateWait> {
    if ids.is_empty() {
        return Vec::new();
    }
    let Some(store) = app.orchestrator.rate_limits() else {
        return Vec::new();
    };
    let mut waits = Vec::new();
    for block in ids.chunks(MAX_SUBMIT_BLOCK) {
        match store.rate_waits(block).await {
            Ok(found) => waits.extend(found),
            Err(error) => {
                tracing::warn!(%error, "cannot read which runs wait for their rate limit");
                break;
            }
        }
    }
    waits
}

/// Why one run does not start yet, with the state of its limit.
pub(crate) struct RunRateWait {
    wait: RateWait,
    limit: Option<RateLimitView>,
}

impl RunRateWait {
    /// One line for the run page.
    pub fn text(&self, now: DateTime<Utc>) -> String {
        let limit = limit_in_words(self.wait.policy.limit());
        let since = utc(self.wait.since);
        match self.wait.due {
            Some(due) if due <= now => format!(
                "Its rate limit ({limit}) lets it start since {}; waiting for a worker",
                utc(due)
            ),
            Some(due) => format!(
                "Waits for its rate limit ({limit}), since {since}. Next to start, at {}",
                utc(due)
            ),
            None => format!(
                "Waits for its rate limit ({limit}), since {since}{}",
                self.line_text()
            ),
        }
    }

    fn line_text(&self) -> String {
        let Some((limit, last)) = self
            .limit
            .as_ref()
            .and_then(|limit| Some((limit, limit.last_start?)))
        else {
            return String::new();
        };
        format!(
            ". {} in line; the last one starts at about {}",
            runs(limit.waiting),
            utc(last)
        )
    }

    pub fn url(&self) -> String {
        let key = &self.wait.key;
        limit_url(KEY_PATH, &key.task_id.to_string(), Some(&key.key))
    }

    /// The `rate_wait` object of the JSON API.
    pub fn json(&self) -> serde_json::Value {
        let limit = self.limit.as_ref();
        serde_json::json!({
            "task_id": self.wait.key.task_id.to_string(),
            "partition_key": self.wait.key.key,
            "label": limit.map(|limit| &limit.label),
            "limit": self.wait.policy.limit().to_string(),
            "burst": self.wait.policy.burst(),
            "since": self.wait.since.to_rfc3339(),
            "due": self.wait.due.map(|due| due.to_rfc3339()),
            "runs_in_line": limit.map(|limit| limit.waiting),
            "last_start": limit.and_then(|limit| limit.last_start).map(|last| last.to_rfc3339()),
        })
    }
}

/// Why this run does not start yet, if its rate limit is the reason. Reads
/// nothing for a run that is taken or over.
pub(crate) async fn load_run_rate_wait(
    app: &AppInstance,
    invocation_id: &InvocationId,
    status: InvocationStatus,
) -> Option<RunRateWait> {
    if !can_wait_for_rate(status) {
        return None;
    }
    let wait = load_rate_waits(app, std::slice::from_ref(invocation_id))
        .await
        .pop()?;
    let limit = app
        .orchestrator
        .rate_limits()?
        .get_rate_limit(&wait.key)
        .await
        .unwrap_or_default();
    Some(RunRateWait { wait, limit })
}

/// The history message of a run that waited, in words; any other as it is.
pub(crate) fn history_message(message: &str, started: DateTime<Utc>) -> String {
    let Some(since) = waited_since(message) else {
        return message.to_owned();
    };
    let seconds = (started - since).num_milliseconds().max(0) as f64 / 1000.0;
    format!(
        "Waited {} for its rate limit, since {}",
        format_duration_secs(seconds),
        utc(since)
    )
}

// ---------------------------------------------------------------------------
// All limits
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize, Default)]
pub(crate) struct RateLimitsQuery {
    /// Canonical task id; omitted means every task.
    task_id: Option<String>,
    page: Option<usize>,
    limit: Option<usize>,
    /// Only for `/api/rate-limits`, in place of `page`.
    offset: Option<usize>,
}

/// One key, ready to be shown.
struct LimitRow {
    task_id: String,
    label: String,
    partition_key: String,
    url: String,
    pressure: Pressure,
    limit: String,
    quota: String,
    burst: u32,
    used: String,
    used_percent: u64,
    remaining: u32,
    reset: Moment,
    waiting: u64,
    line: String,
    /// Of the longest line on the page.
    line_percent: u64,
    next_start: Option<Moment>,
    last_start: Option<Moment>,
}

impl LimitRow {
    fn new(view: &RateLimitView, longest: u64, now: DateTime<Utc>) -> Self {
        let moment = |time| Moment::new(time, now);
        Self {
            url: limit_url(KEY_PATH, &view.task_id, Some(&view.partition_key)),
            task_id: view.task_id.clone(),
            label: view.label.clone(),
            partition_key: view.partition_key.clone(),
            pressure: Pressure::of(view),
            limit: view
                .limit
                .parse::<RateLimit>()
                .map_or_else(|_| view.limit.clone(), limit_in_words),
            quota: grouped(view.quota.into()),
            burst: view.burst,
            used: grouped(view.used),
            used_percent: visible_percent(view.used, view.quota.into()),
            remaining: view.remaining,
            reset: moment(view.reset),
            waiting: view.waiting,
            line: grouped(view.waiting),
            line_percent: visible_percent(view.waiting, longest),
            next_start: view.next_start.map(moment),
            last_start: view.last_start.map(moment),
        }
    }
}

struct Overview {
    /// Whether the backend has rate limits at all.
    supported: bool,
    waiting: Option<WaitingTasks>,
    rows: Vec<LimitRow>,
    read_at: String,
}

#[derive(Template)]
#[template(path = "rate_limits/overview.html")]
#[allow(dead_code)]
struct OverviewTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    refresh_url: String,
    filter_summary: Vec<FilterSummaryItem>,
    content: Overview,
    pagination: PaginationView,
    pagination_path: &'static str,
    pagination_query: String,
}

#[derive(Template)]
#[template(path = "rate_limits/partials/overview_content.html")]
struct OverviewPartial {
    content: Overview,
    pagination: PaginationView,
    pagination_path: &'static str,
    pagination_query: String,
}

fn parse_task(raw: Option<&str>) -> Result<Option<TaskId>, String> {
    raw.filter(|raw| !raw.is_empty())
        .map(|raw| {
            raw.parse::<TaskId>()
                .map_err(|error| format!("invalid task_id {raw:?}: {error}"))
        })
        .transpose()
}

fn bad_request(message: String) -> Response {
    render_error(StatusCode::BAD_REQUEST, &message)
}

fn unavailable(error: &RustvelloError) -> Response {
    render_error(StatusCode::SERVICE_UNAVAILABLE, &error.to_string())
}

/// What the links to the other pages keep.
fn page_query(task_id: Option<&TaskId>, limit: usize) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    if let Some(task_id) = task_id {
        query.append_pair("task_id", &task_id.to_string());
    }
    query.append_pair("limit", &limit.to_string());
    query.finish()
}

async fn load_overview(app: &AppInstance, query: &RateLimitsQuery) -> AppResult<OverviewPartial> {
    let task_id = parse_task(query.task_id.as_deref()).map_err(bad_request)?;
    let request = PageRequest::new(
        query.page,
        Some(query.limit.unwrap_or(RATE_PAGE).min(MAX_RATE_PAGE)),
    );
    let pagination_query = page_query(task_id.as_ref(), request.limit);

    let now = Utc::now();
    let mut content = Overview {
        supported: false,
        waiting: None,
        rows: Vec::new(),
        read_at: now.format("%H:%M:%S UTC").to_string(),
    };
    let mut has_next = false;
    if let Some(store) = app.orchestrator.rate_limits() {
        let page = store
            .list_rate_limits(&RateLimitQuery {
                task_id,
                limit: request.limit,
                offset: request.offset(),
            })
            .await
            .map_err(|error| unavailable(&error))?;
        // The longest lines come first.
        let longest = page.rate_limits.first().map_or(0, |view| view.waiting);
        content.supported = true;
        content.rows = page
            .rate_limits
            .iter()
            .map(|view| LimitRow::new(view, longest, now))
            .collect();
        content.waiting = load_waiting_tasks(app).await;
        has_next = page.has_more;
    }
    Ok(OverviewPartial {
        content,
        pagination: PaginationView::new(request, TotalCount::Unknown, has_next),
        pagination_path: PATH,
        pagination_query,
    })
}

async fn overview(
    State(state): State<AppState>,
    Query(query): Query<RateLimitsQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let partial = load_overview(&app, &query).await?;
    let filter_summary = query
        .task_id
        .filter(|task_id| !task_id.is_empty())
        .map(|task_id| FilterSummaryItem {
            label: "Task".to_owned(),
            value: task_id,
            remove_url: PATH.to_owned(),
            removable: true,
        })
        .into_iter()
        .collect();
    Ok(HtmlTemplate(OverviewTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "rate_limits",
        refresh_url: format!(
            "{PATH}/refresh?{}&page={}",
            partial.pagination_query, partial.pagination.page
        ),
        filter_summary,
        content: partial.content,
        pagination: partial.pagination,
        pagination_path: partial.pagination_path,
        pagination_query: partial.pagination_query,
    }))
}

async fn overview_refresh(
    State(state): State<AppState>,
    Query(query): Query<RateLimitsQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    Ok(HtmlTemplate(load_overview(&app, &query).await?))
}

// ---------------------------------------------------------------------------
// One limit
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize, Default)]
pub(crate) struct RateKeyQuery {
    task_id: Option<String>,
    /// The partition key; omitted for a limit on the whole task.
    key: Option<String>,
}

impl RateKeyQuery {
    fn key(&self) -> Result<RateKey, String> {
        let task_id = parse_task(self.task_id.as_deref())?.ok_or("task_id is missing")?;
        Ok(RateKey::new(task_id, self.key.clone().unwrap_or_default()))
    }
}

struct WindowRow {
    start: String,
    starts: String,
}

struct KeyContent {
    row: LimitRow,
    starts_chart: String,
    line_chart: Option<String>,
    /// Newest first.
    windows: Vec<WindowRow>,
    read_at: String,
}

#[derive(Template)]
#[template(path = "rate_limits/key.html")]
#[allow(dead_code)]
struct KeyTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    refresh_url: String,
    task_url: String,
    content: KeyContent,
}

#[derive(Template)]
#[template(path = "rate_limits/partials/key_content.html")]
struct KeyPartial {
    content: KeyContent,
}

const UNKNOWN_KEY: &str =
    "Nothing is stored for this rate limit: no run used it lately, or the key is wrong";

async fn load_key(app: &AppInstance, key: &RateKey) -> AppResult<KeyContent> {
    let not_found = || render_error(StatusCode::NOT_FOUND, UNKNOWN_KEY);
    let view = app
        .orchestrator
        .rate_limits()
        .ok_or_else(not_found)?
        .get_rate_limit(key)
        .await
        .map_err(|error| unavailable(&error))?
        .ok_or_else(not_found)?;
    let now = Utc::now();
    let format = rate_chart::window_format(view.window);
    Ok(KeyContent {
        row: LimitRow::new(&view, view.waiting, now),
        starts_chart: rate_chart::render_starts(&view),
        line_chart: rate_chart::render_line(&view, now),
        windows: view
            .starts
            .iter()
            .rev()
            .map(|window| WindowRow {
                start: window.start.format(format).to_string(),
                starts: grouped(window.starts),
            })
            .collect(),
        read_at: now.format("%H:%M:%S UTC").to_string(),
    })
}

async fn key_page(
    State(state): State<AppState>,
    Query(query): Query<RateKeyQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let key = query.key().map_err(bad_request)?;
    let task_id = key.task_id.to_string();
    Ok(HtmlTemplate(KeyTemplate {
        content: load_key(&app, &key).await?,
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "rate_limits",
        refresh_url: limit_url("/rate-limits/key/refresh", &task_id, Some(&key.key)),
        task_url: limit_url(PATH, &task_id, None),
    }))
}

async fn key_refresh(
    State(state): State<AppState>,
    Query(query): Query<RateKeyQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let key = query.key().map_err(bad_request)?;
    Ok(HtmlTemplate(KeyPartial {
        content: load_key(&app, &key).await?,
    }))
}

// ---------------------------------------------------------------------------
// JSON
// ---------------------------------------------------------------------------

fn json_error(status: StatusCode, message: &str) -> Response {
    (status, Json(serde_json::json!({ "error": message }))).into_response()
}

/// `/api/rate-limits`: one page of limits, the longest lines first.
pub(crate) async fn api_list(
    State(state): State<AppState>,
    Query(query): Query<RateLimitsQuery>,
) -> AppResult<Response> {
    let app = get_active_app(&state)?;
    let task_id = parse_task(query.task_id.as_deref())
        .map_err(|message| json_error(StatusCode::BAD_REQUEST, &message))?;
    let request = RateLimitQuery {
        task_id,
        limit: query.limit.unwrap_or(RATE_PAGE).clamp(1, MAX_RATE_PAGE),
        offset: query.offset.unwrap_or(0),
    };
    let store = app.orchestrator.rate_limits();
    let supported = store.is_some();
    let (rate_limits, has_more) = match store {
        Some(store) => {
            let page = store
                .list_rate_limits(&request)
                .await
                .map_err(|error| json_error(StatusCode::SERVICE_UNAVAILABLE, &error.to_string()))?;
            (page.rate_limits, page.has_more)
        }
        None => (Vec::new(), false),
    };
    Ok(Json(serde_json::json!({
        "app_id": app.app_id,
        "supported": supported,
        "task_id": request.task_id.as_ref().map(ToString::to_string),
        "limit": request.limit,
        "offset": request.offset,
        "count": rate_limits.len(),
        "has_more": has_more,
        "rate_limits": rate_limits,
    }))
    .into_response())
}

/// `/api/rate-limits/key`: one limit with its starts per window.
pub(crate) async fn api_key(
    State(state): State<AppState>,
    Query(query): Query<RateKeyQuery>,
) -> AppResult<Response> {
    let app = get_active_app(&state)?;
    let key = query
        .key()
        .map_err(|message| json_error(StatusCode::BAD_REQUEST, &message))?;
    let view = match app.orchestrator.rate_limits() {
        Some(store) => store
            .get_rate_limit(&key)
            .await
            .map_err(|error| json_error(StatusCode::SERVICE_UNAVAILABLE, &error.to_string()))?,
        None => None,
    };
    let view = view.ok_or_else(|| json_error(StatusCode::NOT_FOUND, UNKNOWN_KEY))?;
    Ok(Json(serde_json::json!({ "app_id": app.app_id, "rate_limit": view })).into_response())
}

#[cfg(test)]
mod tests {
    use rustvello_core::rate::{RateRow, RateState};
    use rustvello_proto::rate::RatePolicy;

    use super::*;

    const SECOND: i64 = 1_000_000;
    const T0: i64 = 1_800_000_000 * SECOND;

    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp_micros(T0).unwrap()
    }

    fn policy() -> RatePolicy {
        RatePolicy::new("10/m".parse().unwrap(), Some(3)).unwrap()
    }

    fn view(next_in: i64, line: u64) -> RateLimitView {
        let row = RateRow {
            key: RateKey::new(TaskId::new("shop", "send"), "k&1"),
            label: "{customer_id: 42}".to_owned(),
            policy: policy(),
            state: RateState {
                next_at: T0 + next_in * SECOND,
                called: 0,
                waiting: line,
            },
            counted: vec![(T0, 7)],
        };
        RateLimitView::new(row, T0, false)
    }

    #[test]
    fn says_if_a_limit_holds_work_back() {
        // A burst of 3 and a gap of 6 s: 18 s ahead, all three are used.
        for (next_in, line, expected) in [
            (18, 5, Pressure::HoldsBack),
            (0, 5, Pressure::HoldsBack),
            (0, 3, Pressure::Ready),
            (18, 0, Pressure::AtLimit),
            (0, 0, Pressure::Free),
        ] {
            assert_eq!(
                Pressure::of(&view(next_in, line)),
                expected,
                "{next_in} {line}"
            );
        }
    }

    #[test]
    fn a_row_reads_in_words() {
        let row = LimitRow::new(&view(18, 100_000), 200_000, now());
        assert_eq!(row.limit, "10 per minute");
        assert_eq!((row.used.as_str(), row.used_percent), ("7", 70));
        assert_eq!((row.line.as_str(), row.line_percent), ("100,000", 50));
        assert_eq!(row.next_start.unwrap().relative, "in 6.0s");
        // 99,999 gaps of 6 s after the first start.
        assert_eq!(row.last_start.unwrap().relative, "in 6d 22h");
        assert_eq!(
            row.url,
            "/rate-limits/key?task_id=rust%3A%3Ashop.send&key=k%261"
        );
    }

    #[test]
    fn small_parts_stay_visible_and_full_ones_inside() {
        assert_eq!(visible_percent(0, 100_000), 0);
        assert_eq!(visible_percent(1, 100_000), 1);
        assert_eq!(visible_percent(12, 10), 100);
        assert_eq!(visible_percent(0, 0), 0);
    }

    #[test]
    fn numbers_are_grouped() {
        for (count, text) in [
            (0, "0"),
            (999, "999"),
            (1_000, "1,000"),
            (1_234_567, "1,234,567"),
        ] {
            assert_eq!(grouped(count), text);
        }
        assert_eq!(runs(1), "1 run");
    }

    #[test]
    fn totals_say_when_they_are_not_complete() {
        let lines = |count: usize| {
            (0..count)
                .map(|index| (TaskId::new("shop", format!("task_{index}")), 10))
                .collect::<Vec<_>>()
        };
        assert_eq!(WaitingTasks::new(lines(2)).text(), "20 runs");
        let many = WaitingTasks::new(lines(MAX_WAITING_TASKS + 1));
        assert_eq!(many.text(), "at least 1,000 runs");
        assert_eq!(many.shown().len(), SHOWN_WAITING_TASKS);
        assert_eq!(many.not_shown(), MAX_WAITING_TASKS - SHOWN_WAITING_TASKS);
    }

    #[test]
    fn a_run_says_why_it_waits_and_when_it_starts() {
        let wait = |due: Option<i64>| RunRateWait {
            wait: RateWait::new(
                InvocationId::from_string("run-1"),
                RateKey::new(TaskId::new("shop", "send"), "k1"),
                policy(),
                now(),
                due.map(|seconds| now() + chrono::Duration::seconds(seconds)),
            ),
            limit: Some(view(18, 5)),
        };
        assert_eq!(
            wait(Some(6)).text(now()),
            "Waits for its rate limit (10 per minute), since 2027-01-15 08:00:00 UTC. \
             Next to start, at 2027-01-15 08:00:06 UTC"
        );
        assert!(wait(Some(-1)).text(now()).ends_with("waiting for a worker"));
        assert!(wait(None)
            .text(now())
            .ends_with("5 runs in line; the last one starts at about 2027-01-15 08:00:30 UTC"));
    }

    #[test]
    fn only_a_run_without_a_worker_can_wait() {
        for status in [InvocationStatus::Registered, InvocationStatus::Retry] {
            assert!(can_wait_for_rate(status));
        }
        for status in [
            InvocationStatus::Pending,
            InvocationStatus::Running,
            InvocationStatus::Success,
        ] {
            assert!(!can_wait_for_rate(status));
        }
    }

    #[test]
    fn the_history_tells_how_long_a_run_waited() {
        let since = now() - chrono::Duration::seconds(90);
        let message = rustvello_core::rate::waited_message(since);
        assert_eq!(
            history_message(&message, now()),
            "Waited 1m 30s for its rate limit, since 2027-01-15 07:58:30 UTC"
        );
        assert_eq!(history_message("retried", now()), "retried");
    }
}
