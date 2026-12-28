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

use crate::routes::runners::Setting;
use crate::routes::state_backend::stat_words;
use crate::runs::overview::length;
use crate::state::AppState;
use crate::util::formatting::thousands;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};

/// A number of the store, with a line about it.
struct Tile {
    label: String,
    value: String,
    detail: String,
}

#[derive(Template)]
#[template(path = "payloads/overview.html")]
struct PayloadsOverviewTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    tiles: Vec<Tile>,
    facts: Vec<Setting>,
    inline_threshold: String,
    sweep_grace: String,
    /// `3 unused payloads were deleted.` after a sweep.
    swept: Option<String>,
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
    let inline_threshold = human_size(config.inline_threshold as u64);
    let sweep_grace = length(config.sweep_grace_secs as f64);
    let mut tiles = store_tiles(&payloads.usage_stats().await);
    tiles.push(Tile {
        label: "Kept here from".to_owned(),
        value: inline_threshold.clone(),
        detail: "smaller values stay in the record of the run".to_owned(),
    });
    tiles.push(Tile {
        label: "Largest allowed".to_owned(),
        value: human_size(config.max_payload_size as u64),
        detail: "a larger value is an error".to_owned(),
    });
    Ok(HtmlTemplate(PayloadsOverviewTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "payloads",
        tiles,
        facts: vec![
            ("Store", payloads.backend_name().to_owned(), "payload store"),
            (
                "Compression",
                format!("zstd level {}", config.compression_level),
                "compression_level",
            ),
            (
                "Cache per process",
                human_size(config.cache_bytes as u64),
                "cache_bytes",
            ),
            (
                "Unused values are deleted after",
                sweep_grace.clone(),
                "sweep_grace_secs",
            ),
        ],
        inline_threshold,
        sweep_grace,
        swept: query.swept.map(|count| match count {
            0 => "No payload was unused, so none was deleted.".to_owned(),
            1 => "1 unused payload was deleted.".to_owned(),
            _ => format!("{} unused payloads were deleted.", thousands(count)),
        }),
        read_only: state.read_only(),
    }))
}

/// The counts of the store. One that a store adds later is shown as it is named.
fn store_tiles(stats: &[(&'static str, String)]) -> Vec<Tile> {
    let number = |name: &str| {
        stats
            .iter()
            .find(|(label, _)| *label == name)
            .and_then(|(_, value)| value.parse::<u64>().ok())
    };
    let stored = number("payloads").unwrap_or(0);
    stats
        .iter()
        .map(|(label, value)| match (*label, value.parse::<u64>()) {
            ("payloads", Ok(count)) => Tile {
                label: "Stored payloads".to_owned(),
                value: thousands(usize::try_from(count).unwrap_or(usize::MAX)),
                detail: if count == 0 {
                    "no value was large enough".to_owned()
                } else {
                    "arguments, results and workflow data".to_owned()
                },
            },
            ("stored_bytes", Ok(bytes)) => Tile {
                label: "Stored size".to_owned(),
                value: human_size(bytes),
                detail: match bytes.checked_div(stored) {
                    Some(average) => format!("compressed, {} on average", human_size(average)),
                    None => "compressed".to_owned(),
                },
            },
            _ => {
                let (label, value) = stat_words(label, value);
                Tile {
                    label,
                    value,
                    detail: "from the store".to_owned(),
                }
            }
        })
        .collect()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_store_is_told_in_sizes_a_person_reads() {
        let stats = [
            ("payloads", "1200".to_owned()),
            ("stored_bytes", "2400000".to_owned()),
        ];
        let tiles = store_tiles(&stats);
        assert_eq!(tiles[0].value, "1,200");
        assert_eq!(tiles[1].value, "2.4 MB");
        assert_eq!(tiles[1].detail, "compressed, 2.0 KB on average");

        let stats = [
            ("payloads", "0".to_owned()),
            ("stored_bytes", "0".to_owned()),
        ];
        assert_eq!(store_tiles(&stats)[1].value, "0 B");
        assert_eq!(store_tiles(&stats)[1].detail, "compressed");
        assert!(store_tiles(&[]).is_empty());
    }
}
