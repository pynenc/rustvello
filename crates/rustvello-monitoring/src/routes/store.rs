//! The page of a store that looks after itself, its part in the timeline and in the
//! menu, and its diary as JSON.
//!
//! Only some stores keep a diary. For the others there is no page, and nothing of it
//! on the other pages.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use askama::Template;
use axum::body::Body;
use axum::extract::{Path, Query, Request, State};
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Json, Response};
use axum::Router;
use chrono::{DateTime, Duration, Utc};
use rustvello_core::page::{PageSize, TurnCursor};
use rustvello_core::store_story::{KeeperPage, Risk, StoreStory, StoryQuery};
use rustvello_proto::identifiers::RunnerId;

use crate::health::within;
use crate::navigation::parse_datetime;
use crate::routes::runners::{answering, process_name, read_contexts};
use crate::runs::{words, RangeParams, TimeRange};
use crate::state::AppState;
use crate::store_view::{self, Own, Panel, Picture};
use crate::timeline;
use crate::util::view_helpers::{get_active_app, render_error, AppResult, HtmlTemplate};
use crate::AppInstance;

const PATH: &str = "/store";
/// The diary is read at least so far back from the end of a range: something that
/// has not ended, like a referee that is away, can have begun before the range.
const LOOK_BACK: Duration = Duration::hours(1);
/// Samples of each keeper in the range itself, and at most in one answer.
const SAMPLES: f64 = 600.0;
const MOST_SAMPLES: f64 = 2_400.0;
/// A store in trouble may not answer. A page says so instead of waiting for it, and is
/// there within two seconds, [`MENU_PATIENCE`] included.
const PATIENCE: std::time::Duration = std::time::Duration::from_millis(1_600);
/// When the diary did not come by then, each keeper is asked itself.
const HEAD_START: std::time::Duration = std::time::Duration::from_millis(100);
/// Turns of the atomic service in the picture: the last ones of its time.
const TURNS: usize = 500;
/// The mark in the menu is on every page, so it must not cost time on every page.
const MENU_FRESH: std::time::Duration = std::time::Duration::from_secs(5);
const MENU_PATIENCE: std::time::Duration = std::time::Duration::from_millis(300);
/// After so many questions without an answer the menu does not show the old mark.
const MENU_MISSES: usize = 2;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(page))
        .route("/keepers/{name}", axum::routing::get(keeper))
        .route("/keepers/{name}/panel", axum::routing::get(panel))
}

/// The query for a range: with what began before it, and with samples enough.
fn query_for(start: DateTime<Utc>, end: DateTime<Utc>) -> StoryQuery {
    let from = start.min(end - LOOK_BACK);
    let seconds = |from: DateTime<Utc>| (end - from).num_milliseconds().max(1) as f64;
    let samples = (SAMPLES * seconds(from) / seconds(start)).min(MOST_SAMPLES);
    StoryQuery {
        max_samples: samples as usize,
        ..StoryQuery::new(from, end)
    }
}

/// The diary for a range; `None` when this store keeps none.
pub(crate) async fn read_story(
    app: &AppInstance,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<Option<StoreStory>, String> {
    let query = query_for(start, end);
    within(PATIENCE, app.state_backend.store_story(&query)).await
}

enum Answer {
    Diary(StoreStory),
    /// This store keeps none.
    Nothing,
    /// Why the diary does not come, and what each keeper says when it is asked itself.
    Away(String, Vec<KeeperPage>),
}

async fn ask(app: &AppInstance, query: &StoryQuery) -> Answer {
    let store = &app.state_backend;
    let story = within(PATIENCE, store.store_story(query));
    // The diary is nearly always there before they are asked.
    let keepers = async {
        tokio::time::sleep(HEAD_START).await;
        within(PATIENCE - HEAD_START, store.store_keepers()).await
    };
    tokio::pin!(story, keepers);
    let mut said = None;
    let told = loop {
        tokio::select! {
            told = &mut story => break told,
            pages = &mut keepers, if said.is_none() => said = Some(pages),
        }
    };
    let why = match told {
        Ok(Some(story)) => return Answer::Diary(story),
        Ok(None) => return Answer::Nothing,
        Err(why) => why,
    };
    let pages = match said {
        Some(pages) => pages,
        None => keepers.await,
    };
    let pages = pages.unwrap_or_else(|error| {
        tracing::warn!(%error, "cannot ask the keepers of the store");
        None
    });
    Answer::Away(why, pages.unwrap_or_default())
}

fn no_diary() -> Response {
    render_error(
        StatusCode::NOT_FOUND,
        "This store keeps no diary. A database server has its own tools to look at it.",
    )
}

#[derive(serde::Deserialize, Default)]
pub struct StoreQuery {
    #[serde(flatten)]
    pub range: RangeParams,
    /// The event whose row is open.
    pub event: Option<String>,
}

#[derive(Template)]
#[template(path = "store/index.html")]
struct StoreTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    range: TimeRange,
    /// Whether the end of the range is now.
    live: bool,
    picture: Result<Picture, Away>,
    event: String,
    timeline_url: String,
    zoom_in: Option<String>,
    zoom_out: Option<String>,
    /// The page with the usual time; `None` when it shows it already.
    reset: Option<&'static str>,
}

/// What the page shows while the diary cannot be read.
struct Away {
    why: String,
    own: Own,
}

async fn page(
    State(state): State<AppState>,
    Query(query): Query<StoreQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let now = Utc::now();
    let range = TimeRange::parse(&query.range, now);
    let story = query_for(range.start, range.end);
    // Turns are listed from the last one on: this is the place after the range.
    let end = TurnCursor::new(
        range.end + Duration::milliseconds(1),
        RunnerId::from_string(""),
    );
    let turns = PageSize::new(TURNS);
    let turns = app.orchestrator.service_turns(None, Some(&end), turns);
    let (answer, turns) = tokio::join!(ask(&app, &story), within(PATIENCE, turns));
    let picture = match answer {
        Answer::Nothing => return Err(no_diary()),
        Answer::Diary(story) => {
            let turns = turns.map(|page| page.items).unwrap_or_default();
            Ok(store_view::picture(&story, &range, &turns))
        }
        Answer::Away(why, pages) => Err(Away {
            why,
            own: store_view::own(&pages),
        }),
    };
    let zoom =
        |wider| timeline::zoom(&range, wider, now).map(|range| format!("{PATH}?{}", range.query()));
    Ok(HtmlTemplate(StoreTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "store",
        live: range.is_live(),
        picture,
        event: query.event.unwrap_or_default(),
        timeline_url: format!("/invocations/timeline?{}", range.query()),
        zoom_in: zoom(false),
        zoom_out: zoom(true),
        reset: query.range.time_range.is_some().then_some(PATH),
        range,
    }))
}

/// The address of one keeper is the page of the store with its panel open.
async fn keeper(Path(name): Path<String>, Query(params): Query<RangeParams>) -> Response {
    let range = TimeRange::parse(&params, Utc::now());
    let name: String = url::form_urlencoded::byte_serialize(name.as_bytes()).collect();
    axum::response::Redirect::to(&format!("{PATH}?{}&keeper={name}", range.query())).into_response()
}

#[derive(Template)]
#[template(path = "store/partials/keeper_panel.html")]
struct KeeperPanelTemplate {
    panel: Panel,
    /// Id and name of the workers on its machine.
    mates: Vec<(String, String)>,
    /// Its name as a part of an address.
    encoded: String,
}

async fn panel(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(params): Query<RangeParams>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let range = TimeRange::parse(&params, Utc::now());
    let story = read_story(&app, range.start, range.end)
        .await
        .map_err(|error| {
            let message = format!(
                "The diary of the store could not be read: {error}. The page of the store \
                 has what each keeper says itself."
            );
            render_error(StatusCode::SERVICE_UNAVAILABLE, &message)
        })?
        .ok_or_else(no_diary)?;
    let panel = store_view::keeper_panel(&story, &range, &name).ok_or_else(|| {
        render_error(
            StatusCode::NOT_FOUND,
            "The diary of the store does not know this keeper in this time.",
        )
    })?;
    let mates = workers_at(&app, &panel.host).await;
    Ok(HtmlTemplate(KeeperPanelTemplate {
        encoded: url::form_urlencoded::byte_serialize(name.as_bytes()).collect(),
        mates,
        panel,
    }))
}

/// The worker processes on a machine that give signs of life.
async fn workers_at(app: &AppInstance, host: &str) -> Vec<(String, String)> {
    // Slots do not run the atomic service: they are not asked for.
    let workers = answering(app, Some(true));
    let active = app
        .orchestrator
        .list_active_runners(&workers, None, PageSize::MAX)
        .await
        .map(|page| page.items)
        .unwrap_or_default();
    let ids = active.iter().map(|r| r.runner_id.to_string()).collect();
    let mut mates: Vec<(String, String)> = read_contexts(app, ids)
        .await
        .into_iter()
        .filter(|(_, context)| {
            context.parent_runner_id.is_none() && store_view::same_host(&context.hostname, host)
        })
        .map(|(id, context)| {
            let name = process_name(Some(&context), &id);
            (id, name)
        })
        .collect();
    mates.sort_by(|a, b| a.1.cmp(&b.1));
    mates
}

#[derive(serde::Deserialize, Default)]
pub(crate) struct StoryParams {
    from: Option<String>,
    to: Option<String>,
}

fn api_error(status: StatusCode, message: &str) -> Response {
    (status, Json(serde_json::json!({ "error": message }))).into_response()
}

/// `/api/store/story?from&to`: the diary as the store tells it.
pub(crate) async fn api_story(
    State(state): State<AppState>,
    Query(params): Query<StoryParams>,
) -> AppResult<Response> {
    let app = get_active_app(&state)?;
    let moment = |name: &str, value: &Option<String>| match value {
        None => Ok(None),
        Some(value) => parse_datetime(value).map(Some).ok_or_else(|| {
            let message = format!("`{name}` is no time: use RFC 3339, 2026-01-31T10:00:00Z");
            api_error(StatusCode::BAD_REQUEST, &message)
        }),
    };
    let to = moment("to", &params.to)?.unwrap_or_else(Utc::now);
    let from = moment("from", &params.from)?.unwrap_or(to - Duration::minutes(15));
    if from >= to {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "`from` must be before `to`",
        ));
    }
    let query = StoryQuery::new(from, to);
    Ok(match ask(&app, &query).await {
        Answer::Diary(story) => Json(story).into_response(),
        Answer::Nothing => api_error(StatusCode::NOT_FOUND, "this store keeps no diary"),
        Answer::Away(why, keepers) => {
            let error = format!("the diary of the store could not be read: {why}");
            let body = serde_json::json!({ "error": error, "keepers": keepers });
            (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
        }
    })
}

// ---------------------------------------------------------------------------
// The menu
// ---------------------------------------------------------------------------

/// The line of the store in the menu.
#[derive(Debug, Clone)]
pub(crate) struct MenuLine {
    /// Empty without a risk.
    pub risk_class: &'static str,
    pub title: String,
}

tokio::task_local! {
    /// Set around each request for a page, so that `base.html` has it on every page
    /// and no page has to know of it.
    static MENU: Option<MenuLine>;
}

/// What `base.html` asks for. `None`: this store keeps no diary.
pub(crate) fn menu_line() -> Option<MenuLine> {
    MENU.try_with(Clone::clone).ok().flatten()
}

/// The last line of an app.
#[derive(Clone)]
struct Kept {
    line: Option<MenuLine>,
    read: Instant,
    /// When the store answered last, or was asked first.
    known: DateTime<Utc>,
    /// Questions without an answer since then.
    misses: usize,
}

impl Kept {
    /// What to show when the store did not answer again. One miss can be chance. After
    /// more of them the old mark would say what nobody knows.
    fn missed(before: Option<Self>, now: DateTime<Utc>) -> Self {
        let mut kept = before.unwrap_or(Self {
            line: None,
            read: Instant::now(),
            known: now,
            misses: 0,
        });
        kept.read = Instant::now();
        kept.misses += 1;
        if kept.misses >= MENU_MISSES {
            let since = words::clock(kept.known, now);
            kept.line = Some(MenuLine {
                risk_class: "k-unknown",
                title: format!("Store. Not known since {since} UTC: it does not answer."),
            });
        }
        kept
    }
}

#[derive(Clone)]
pub(crate) struct Menu {
    state: AppState,
    /// Of each app.
    lines: Arc<Mutex<HashMap<String, Kept>>>,
}

impl Menu {
    pub fn new(state: AppState) -> Self {
        Self {
            state,
            lines: Arc::default(),
        }
    }

    async fn line(&self) -> Option<MenuLine> {
        let app = self.state.active_app().ok()?;
        let kept = self
            .lines
            .lock()
            .ok()
            .and_then(|lines| lines.get(&app.app_id).cloned());
        if let Some(kept) = &kept {
            if kept.read.elapsed() < MENU_FRESH {
                return kept.line.clone();
            }
        }
        let now = Utc::now();
        let query = StoryQuery {
            max_events: 200,
            max_samples: 1,
            ..StoryQuery::new(now - LOOK_BACK, now)
        };
        let story = app.state_backend.store_story(&query);
        let kept = match within(MENU_PATIENCE, story).await {
            Ok(story) => Kept {
                line: story.map(|story| menu_line_of(&story)),
                read: Instant::now(),
                known: now,
                misses: 0,
            },
            Err(_) => Kept::missed(kept, now),
        };
        let line = kept.line.clone();
        if let Ok(mut lines) = self.lines.lock() {
            lines.insert(app.app_id, kept);
        }
        line
    }
}

fn menu_line_of(story: &StoreStory) -> MenuLine {
    match store_view::glance(story) {
        Some((risk, words)) if risk != Risk::None => MenuLine {
            risk_class: store_view::risk_class(risk),
            title: format!("Store. {words}"),
        },
        _ => MenuLine {
            risk_class: "",
            title: "Store".to_owned(),
        },
    }
}

/// Whether the answer has the menu in it.
fn is_page(request: &Request<Body>) -> bool {
    let path = request.uri().path();
    let is_other = ["/static/", "/api/", "/metrics", "/health"]
        .iter()
        .any(|start| path.starts_with(start));
    request.method() == Method::GET && !is_other && !path.ends_with("/panel")
}

pub(crate) async fn with_menu(
    State(menu): State<Menu>,
    request: Request<Body>,
    next: Next,
) -> Response {
    if !is_page(&request) {
        return next.run(request).await;
    }
    let line = menu.line().await;
    MENU.scope(line, next.run(request)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_short_range_gets_as_many_samples_as_a_long_one() {
        let end = Utc::now();
        let query = query_for(end - Duration::minutes(15), end);
        assert_eq!(query.from, end - LOOK_BACK);
        assert_eq!(query.max_samples, 2_400);
        let query = query_for(end - Duration::hours(12), end);
        assert_eq!(query.from, end - Duration::hours(12));
        assert_eq!(query.max_samples, 600);
    }

    #[test]
    fn one_miss_keeps_the_mark_and_the_next_one_says_that_it_is_not_known() {
        // 30 s after midnight.
        let now = DateTime::from_timestamp(1_767_225_630, 0).unwrap();
        let calm = Kept {
            line: Some(MenuLine {
                risk_class: "",
                title: "Store".to_owned(),
            }),
            read: Instant::now(),
            known: now - Duration::seconds(6),
            misses: 0,
        };
        let once = Kept::missed(Some(calm), now);
        assert_eq!(once.line.as_ref().unwrap().title, "Store");
        let twice = Kept::missed(Some(once), now + Duration::seconds(5));
        let line = twice.line.unwrap();
        assert_eq!(line.risk_class, "k-unknown");
        assert!(line.title.contains("since 00:00:24 UTC"), "{}", line.title);
        assert!(Kept::missed(None, now).line.is_none(), "it was never known");
    }

    #[test]
    fn without_a_request_there_is_no_line_in_the_menu() {
        assert!(menu_line().is_none());
    }
}
