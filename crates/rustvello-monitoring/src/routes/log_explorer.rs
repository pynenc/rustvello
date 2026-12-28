//! The page that links pasted log lines to runs, workers and tasks.

use askama::Template;
use axum::extract::{Query, State};
use axum::response::IntoResponse;
use axum::Router;

use crate::histogram::parse_categories;
use crate::log_explorer::analysis::{analyse, Analysis};
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};

/// The pasted text: `log` in an address, `log` or `log_text` in a form.
#[derive(serde::Deserialize, Default)]
pub struct LogQuery {
    pub log: Option<String>,
    pub log_text: Option<String>,
    pub histogram_status: Option<String>,
}

#[derive(Template)]
#[template(path = "log_explorer/index.html")]
struct LogExplorerTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    log_text: String,
    analysis: Option<Analysis>,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(from_address))
        .route("/analyze", axum::routing::post(from_form))
}

/// `/log-explorer?log=…`: for links to one run or a few lines.
async fn from_address(
    State(state): State<AppState>,
    Query(query): Query<LogQuery>,
) -> AppResult<impl IntoResponse> {
    page(&state, query).await
}

/// The form. It posts, because a log is long and does not belong in an address,
/// where browsers and proxies keep it.
async fn from_form(
    State(state): State<AppState>,
    axum::Form(form): axum::Form<LogQuery>,
) -> AppResult<impl IntoResponse> {
    page(&state, form).await
}

async fn page(state: &AppState, query: LogQuery) -> AppResult<HtmlTemplate<LogExplorerTemplate>> {
    let app = get_active_app(state)?;
    let categories = parse_categories(query.histogram_status.as_deref());
    let log_text = query.log.or(query.log_text).unwrap_or_default();
    let analysis = if log_text.trim().is_empty() {
        None
    } else {
        Some(analyse(&app, &log_text, categories).await)
    };
    Ok(HtmlTemplate(LogExplorerTemplate {
        app_id: app.app_id,
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "log_explorer",
        log_text,
        analysis,
    }))
}
