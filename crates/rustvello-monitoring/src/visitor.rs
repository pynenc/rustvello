//! Which app a visitor looks at, when one monitor serves several.
//!
//! The choice is a cookie of their browser, so nobody changes what somebody else sees. A
//! form also names the app that its page is about: a button never changes another app,
//! also when its visitor went to that one in a second tab.

use axum::extract::{Path, Request, State};
use axum::http::{header, HeaderMap, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::{IntoResponse, Redirect, Response};
use url::form_urlencoded;

use crate::routes::calls::path_part;
use crate::state::AppState;
use crate::util::view_helpers::render_error;

const COOKIE: &str = "rustvello_app";

tokio::task_local! {
    /// Set around each request, so that [`AppState::active_app`] is the app of its visitor.
    static CHOSEN: Option<String>;
}

/// The app that the visitor of this request chose. It may be one that is gone.
pub(crate) fn chosen() -> Option<String> {
    CHOSEN.try_with(Clone::clone).ok().flatten()
}

pub(crate) async fn with_app(request: Request, next: Next) -> Response {
    let chosen = value_of(request.headers());
    CHOSEN.scope(chosen, next.run(request)).await
}

fn value_of(headers: &HeaderMap) -> Option<String> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|cookies| cookies.to_str().ok())
        .flat_map(|cookies| cookies.split(';'))
        .filter_map(|cookie| form_urlencoded::parse(cookie.trim().as_bytes()).next())
        .find(|(name, _)| name == COOKIE)
        .map(|(_, value)| value.into_owned())
}

/// `/switch-app/{app_id}`: from now on this browser shows that app.
pub(crate) async fn switch_app(
    State(state): State<AppState>,
    Path(app_id): Path<String>,
) -> Response {
    if !state.has_app(&app_id) {
        let text = format!("This monitor has no app {app_id}.");
        return render_error(StatusCode::NOT_FOUND, &text);
    }
    let value: String = form_urlencoded::byte_serialize(app_id.as_bytes()).collect();
    // `Lax`: a page of another site cannot set it with a picture or a frame.
    let cookie = format!("{COOKIE}={value}; Path=/; HttpOnly; SameSite=Lax");
    ([(header::SET_COOKIE, cookie)], Redirect::to("/")).into_response()
}

/// A request that changes something names its app, `/broker/purge?app=shop`, and that is
/// the app that its visitor looks at. Otherwise the error is the answer.
pub(crate) fn check_named_app(state: &AppState, address: &Uri) -> Result<(), Response> {
    let shown = state.active_app_id();
    let query = address.query().unwrap_or_default();
    let named = form_urlencoded::parse(query.as_bytes())
        .find(|(name, _)| name == "app")
        .map(|(_, value)| value);
    let (status, text) = match named {
        Some(named) if named == shown => return Ok(()),
        Some(named) => (
            StatusCode::CONFLICT,
            format!(
                "Nothing was changed. This button is for the app {named}, but this browser \
                 now shows the app {shown}. Open {named} in the menu and press it there."
            ),
        ),
        None => (
            StatusCode::BAD_REQUEST,
            format!(
                "Nothing was changed. The address must name the app: {}?app={}",
                address.path(),
                path_part(&shown)
            ),
        ),
    };
    Err(render_error(status, &text))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cookie_is_found_among_others() {
        let of = |lines: &[&str]| {
            let mut headers = HeaderMap::new();
            for line in lines {
                headers.append(header::COOKIE, line.parse().unwrap());
            }
            value_of(&headers)
        };
        assert_eq!(of(&[]), None);
        assert_eq!(of(&["theme=dark; other_rustvello_app=x"]), None);
        let found = of(&["theme=dark", "a=1; rustvello_app=my+shop%2C+%C3%BC; b=2"]);
        assert_eq!(found.as_deref(), Some("my shop, ü"));
        assert_eq!(chosen(), None, "outside a request");
    }
}
