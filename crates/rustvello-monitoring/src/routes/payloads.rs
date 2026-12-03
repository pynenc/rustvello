//! Payload store views: where large arguments and results are kept.
//!
//! Lists and details show only a preview (size, digest); the full text of a
//! stored value is loaded only by `GET /payloads/{digest}`.

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::Router;
use serde::Deserialize;

use rustvello_proto::payload::{human_size, Payload};

use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};

#[derive(Template)]
#[template(path = "payloads/overview.html")]
#[allow(dead_code)]
struct PayloadsOverviewTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    backend_name: &'static str,
    usage_stats: Vec<(&'static str, String)>,
    inline_threshold: String,
    max_payload_size: String,
    cache_bytes: String,
    compression_level: i32,
    sweep_grace_secs: u64,
    swept: Option<usize>,
    read_only: bool,
}

#[derive(Debug, Deserialize)]
struct OverviewQuery {
    swept: Option<usize>,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", axum::routing::get(overview))
        .route("/purge", axum::routing::post(purge))
        .route("/sweep", axum::routing::post(sweep))
        .route("/{digest}", axum::routing::get(content))
}

async fn overview(
    State(state): State<AppState>,
    Query(query): Query<OverviewQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let payloads = &app.payloads;
    let config = payloads.config();
    Ok(HtmlTemplate(PayloadsOverviewTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "payloads",
        backend_name: payloads.backend_name(),
        usage_stats: payloads.usage_stats().await,
        inline_threshold: human_size(config.inline_threshold as u64),
        max_payload_size: human_size(config.max_payload_size as u64),
        cache_bytes: human_size(config.cache_bytes as u64),
        compression_level: config.compression_level,
        sweep_grace_secs: config.sweep_grace_secs,
        swept: query.swept,
        read_only: state.read_only(),
    }))
}

async fn purge(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    if let Err(e) = app.payloads.purge().await {
        tracing::error!(error = %e, "payload store purge failed");
    }
    Ok(axum::response::Redirect::to("/payloads"))
}

async fn sweep(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let swept = match app.payloads.sweep().await {
        Ok(count) => count,
        Err(e) => {
            tracing::error!(error = %e, "payload store sweep failed");
            0
        }
    };
    Ok(axum::response::Redirect::to(&format!(
        "/payloads?swept={swept}"
    )))
}

/// The full text of one stored value, as `text/plain`.
async fn content(
    State(state): State<AppState>,
    Path(digest): Path<String>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let meta = match app.payloads.meta(&digest).await {
        Ok(Some(meta)) => meta,
        Ok(None) => {
            return Ok(
                (StatusCode::NOT_FOUND, format!("no stored payload {digest}")).into_response(),
            )
        }
        Err(e) => {
            return Ok((StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response());
        }
    };
    // Content-addressed values are checked against their digest; a value a
    // client stored under its own key (pynenc's client data) is read by key.
    let is_digest = digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit());
    let text = if is_digest {
        app.payloads.open(&Payload::Stored(meta)).await
    } else {
        app.payloads.get_keyed(&digest).await
    };
    match text {
        Ok(text) => {
            Ok(([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], text).into_response())
        }
        Err(e) => Ok((StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()),
    }
}

/// How a payload appears in a page: inline text as is, a stored one as a
/// preview with a link that loads it on request.
#[derive(Debug, Clone, serde::Serialize)]
pub struct PayloadView {
    /// Inline text (possibly cut) or the stored value's preview.
    pub text: String,
    /// `/payloads/{digest}` for a stored value.
    pub link: Option<String>,
    /// Size in bytes of the full value.
    pub size: u64,
}

impl PayloadView {
    /// View of `payload`; inline text longer than `max_chars` is cut.
    pub fn of(payload: &Payload, max_chars: usize) -> Self {
        Self {
            text: payload.preview(max_chars),
            link: payload
                .as_stored()
                .map(|reference| payload_link(&reference.digest)),
            size: payload.size(),
        }
    }
}

/// Link to the full text of a stored value.
pub fn payload_link(digest: &str) -> String {
    format!("/payloads/{digest}")
}

/// A payload for a JSON API: inline JSON text parsed (kept as a string when
/// it is not JSON), a stored one as `{"stored_payload": {size, digest, ...,
/// link}}` without loading it.
pub fn payload_json(payload: &Payload) -> serde_json::Value {
    match payload {
        Payload::Inline(text) => {
            serde_json::from_str(text).unwrap_or_else(|_| serde_json::Value::String(text.clone()))
        }
        Payload::Stored(reference) => serde_json::json!({
            "stored_payload": {
                "size": reference.size,
                "stored_size": reference.stored_size,
                "codec": reference.codec.as_str(),
                "digest": reference.digest,
                "preview": payload.preview(0),
                "link": payload_link(&reference.digest),
            }
        }),
    }
}
