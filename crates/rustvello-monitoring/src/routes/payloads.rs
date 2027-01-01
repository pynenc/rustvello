//! Payload store views: where large arguments and results are kept.
//!
//! Lists and details show only a preview (size, digest); the text of a stored value is
//! loaded only by `GET /payloads/{digest}`, and more than [`SHOWN`] of it only by
//! `GET /payloads/{digest}?whole=true`.

use std::convert::Infallible;
use std::sync::Arc;

use askama::Template;
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::Router;
use futures_util::{stream, Stream};
use serde::Deserialize;

use rustvello_proto::payload::{human_size, Payload};

use crate::routes::runners::Setting;
use crate::routes::state_backend::{stat_words, stats_in_time};
use crate::runs::overview::length;
use crate::state::AppState;
use crate::util::formatting::thousands;
use crate::util::view_helpers::{get_active_app, not_done, AppResult, HtmlTemplate};

/// Bytes of a value that a browser shows. A larger one is a download.
const SHOWN: usize = 1 << 20;
/// Bytes of a download that are copied at a time.
const PART: usize = 64 << 10;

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
    /// The store did not count what it holds in time.
    uncounted: bool,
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
    let stats = stats_in_time(payloads.usage_stats()).await;
    let uncounted = stats.is_none();
    let mut tiles = store_tiles(&stats.unwrap_or_default());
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
        uncounted,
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

async fn purge(State(state): State<AppState>) -> AppResult<Redirect> {
    let app = get_active_app(&state)?;
    let purged = app.payloads.purge().await;
    purged.map_err(|error| not_done("The payloads were not purged, or not all of them", &error))?;
    Ok(Redirect::to("/payloads"))
}

async fn sweep(State(state): State<AppState>) -> AppResult<Redirect> {
    let app = get_active_app(&state)?;
    let swept = app.payloads.sweep().await;
    let swept = swept.map_err(|error| not_done("The sweep did not come to its end", &error))?;
    Ok(Redirect::to(&format!("/payloads?swept={swept}")))
}

#[derive(Debug, Deserialize)]
struct ContentQuery {
    #[serde(default)]
    whole: bool,
}

/// The text of one stored value, as `text/plain`: the first [`SHOWN`] bytes, or all of
/// it as a download.
async fn content(
    State(state): State<AppState>,
    Path(digest): Path<String>,
    Query(query): Query<ContentQuery>,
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
        app.payloads.open_shared(&Payload::Stored(meta)).await
    } else {
        app.payloads.get_keyed(&digest).await.map(Arc::<str>::from)
    };
    match text {
        Ok(text) if query.whole => Ok(download(text)),
        Ok(text) => {
            let link = format!("{}?whole=true", payload_link(&digest));
            let shown = beginning(&text, SHOWN, &link);
            Ok(([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], shown).into_response())
        }
        Err(e) => Ok((StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()),
    }
}

/// `text`, or its first `most` bytes and a last line that says where all of it is.
fn beginning(text: &str, most: usize, link: &str) -> String {
    if text.len() <= most {
        return text.to_owned();
    }
    let mut end = most;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!(
        "{}\n\n[Cut here: these are the first {} of {}. Download all of it from {link}]\n",
        &text[..end],
        human_size(end as u64),
        human_size(text.len() as u64),
    )
}

fn download(text: Arc<str>) -> Response {
    let headers = [
        (header::CONTENT_TYPE, "text/plain; charset=utf-8".to_owned()),
        (header::CONTENT_LENGTH, text.len().to_string()),
        (
            header::CONTENT_DISPOSITION,
            "attachment; filename=\"payload.txt\"".to_owned(),
        ),
    ];
    (headers, Body::from_stream(parts(text))).into_response()
}

/// The bytes of `text`, some at a time: a second whole copy is never in memory.
fn parts(text: Arc<str>) -> impl Stream<Item = Result<Bytes, Infallible>> {
    stream::unfold((text, 0_usize), |(text, from)| async move {
        let rest = text
            .as_bytes()
            .get(from..)
            .filter(|rest| !rest.is_empty())?;
        let part = Bytes::copy_from_slice(&rest[..rest.len().min(PART)]);
        let next = from + part.len();
        Some((Ok(part), (text, next)))
    })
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
    use futures_util::StreamExt;

    use super::*;

    #[tokio::test]
    async fn a_large_value_is_cut_and_says_where_all_of_it_is() {
        let text = "aé".repeat(PART);
        assert_eq!(beginning("whole", 5, "/x"), "whole");
        // The cut would be inside of a letter.
        let cut = beginning(&text, 5, "/payloads/1?whole=true");
        assert!(
            cut.starts_with("aéa\n\n[Cut here: these are the first 4 B of "),
            "{cut}"
        );
        assert!(cut.contains("from /payloads/1?whole=true]"));

        let parts: Vec<_> = parts(Arc::from(text.as_str())).collect().await;
        assert_eq!(parts.len(), 3);
        let bytes: Vec<u8> = parts.into_iter().flat_map(Result::unwrap).collect();
        assert_eq!(bytes, text.as_bytes());
    }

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
