//! The family tree of a run as a picture: `/invocations/{id}/family-tree`.

use axum::extract::{Path, Query, State};
use axum::response::{Html, IntoResponse};
use rustvello_proto::identifiers::InvocationId;

use crate::family_tree::{build_family_tree, render_family_tree_svg};
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult};

const NOTHING: &str = "<svg><text x=\"10\" y=\"20\" font-size=\"14\" fill=\"#999\">\
                       No family tree data available</text></svg>";

#[derive(serde::Deserialize, Default)]
pub(super) struct FamilyTreeQuery {
    /// Runs to show more children of, with commas; one that is there twice gets two
    /// pages more.
    expand: Option<String>,
}

pub(super) async fn picture(
    State(state): State<AppState>,
    Path(inv_id): Path<String>,
    Query(query): Query<FamilyTreeQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let id = InvocationId::from_string(inv_id.as_str());
    let expand: Vec<String> = query
        .expand
        .map(|ids| ids.split(',').map(str::to_owned).collect())
        .unwrap_or_default();
    let tree = build_family_tree(&id, &app.state_backend, &expand).await;
    Ok(Html(tree.map_or_else(
        || NOTHING.to_owned(),
        |root| render_family_tree_svg(&root, Some(&inv_id)),
    )))
}
