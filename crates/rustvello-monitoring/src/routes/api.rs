//! Discoverable machine-facing monitoring API: capabilities, health, runners,
//! invocations by status, queue depths and the effective configuration.
//!
//! Every route here returns JSON. Agents and scripts read these instead of the
//! HTML pages; `/api/capabilities` lists them.

use std::collections::HashMap;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::Router;
use rustvello_core::error::RustvelloError;
use rustvello_core::guarantees::{CELLER, CELLER_MEMORY, MONGODB, MONGODB_STANDALONE};
use rustvello_core::page::{RunCursor, RunFilter, MAX_BATCH_IDS};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::ALL_STATUSES;

use crate::health::health_report;
use crate::query::{CursorRequest, DEFAULT_PAGE_SIZE, PAGE_SIZES};
use crate::routes::rate_limits::{self, load_waiting_tasks};
use crate::routes::runners::{answering, page_by_id, runner_rows, RunnersQuery};
use crate::routes::store;
use crate::runs::table::status_named;
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult};

/// Largest `limit` of a list. What belongs to its lines is then one more read.
const MAX_API_LIMIT: usize = MAX_BATCH_IDS;

pub(crate) fn json_error(status: StatusCode, error: &str) -> Response {
    (status, Json(serde_json::json!({ "error": error }))).into_response()
}

/// The store did not answer, or not with what was asked for.
pub(crate) fn store_error(error: &RustvelloError) -> Response {
    json_error(StatusCode::SERVICE_UNAVAILABLE, &error.to_string())
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/capabilities", axum::routing::get(capabilities))
        .route("/health", axum::routing::get(health))
        .route("/runners", axum::routing::get(runners))
        .route("/invocations", axum::routing::get(invocations))
        .route("/queues", axum::routing::get(queues))
        .route("/rate-limits", axum::routing::get(rate_limits::api_list))
        .route("/rate-limits/key", axum::routing::get(rate_limits::api_key))
        .route("/store/story", axum::routing::get(store::api_story))
        .route("/config", axum::routing::get(config))
}

async fn capabilities(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    // The names that `status` takes and that the answers have.
    let statuses = ALL_STATUSES.iter().map(|status| format!("{status:?}"));
    let statuses: Vec<String> = statuses.collect();
    Ok(axum::response::Json(serde_json::json!({
        "schema_version": 1,
        "app_id": app.app_id,
        "applications": state.app_ids().unwrap_or_default(),
        "read_only": state.read_only(),
        "pagination": {
            "default_page_size": DEFAULT_PAGE_SIZE,
            "page_sizes": PAGE_SIZES,
            "maximum_page_size": 200,
            "next_page": "a JSON list has `next`: pass it as `after` for the page that follows; null on the last page. A page can have fewer lines than the limit, or none, and still a `next`: go on until it is null. No list takes an offset, except the ones of the rate limits",
        },
        "health": {
            "path": "/health",
            "api": "/api/health",
            "status_codes": "200 when every backend answers, 503 otherwise; the body is the same per-component report",
            "cli": "python -m rustvello.doctor module:app --json",
        },
        "json": {
            "runners": "/api/runners",
            "runners_next_page": "/api/runners?limit={limit}&after={next}",
            "invocations": "/api/invocations?status={status}&task_id={task_id}&limit={limit}&after={next}",
            "invocation_statuses": statuses,
            "queues": "/api/queues",
            "rate_limits": "/api/rate-limits?task_id={task_id}&limit={limit}&offset={offset}",
            "rate_limit": "/api/rate-limits/key?task_id={task_id}&key={partition_key}",
            "store_story": "/api/store/story?from={rfc3339}&to={rfc3339} (404 when the store keeps no diary)",
            "config": "/api/config",
        },
        "metrics": {
            "path": "/metrics",
            "format": "Prometheus text format 0.0.4",
            "applications": "every application of this monitor, told apart by the label app_id",
        },
        "investigation": {
            "invocation": "/invocations/{invocation_id}/investigation",
            "invocation_record": "/invocations/{invocation_id}/api",
            "invocation_history": "/invocations/{invocation_id}/history?limit={limit}",
            "invocation_history_pages": "an object: history (states, oldest first, 200 of them, at most 1000 with `limit`) and next (the address of the page that follows, or null)",
            "long_history": "`invocation` has the first 20 and the last 200 states of a longer history; history_gap_at is the place in `history` where the others are missing, or null",
            "waiting": "`invocation` and `invocation_record` have a `waiting` object while a workflow sleeps or waits for a signal, else null: kind (sleep or signal), name, until (RFC3339 or null), since; its status is Retry",
            "waits_for": "`invocation` and `invocation_record` have a `waits_for` object while a running task waits for its child runs, else null: runs (ids) and complete (false when it has more open child runs than were checked)",
            "rate_wait": "`invocation` and `invocation_record` have a `rate_wait` object while a run stands in the line of its rate limit, else null: limit, partition_key, since, due (null until it is among the next to start), runs_in_line, last_start; its status does not change",
            "cli": "rustvello investigate <invocation-id> --app-id <app-id> --db-path <sqlite-db> --format json",
        },
        "lists": {
            "invocations": "/invocations?limit={limit}&after={next}",
            "tasks": "/tasks",
            "workflows": "/workflows?limit={limit}&after={next}",
            "workflow_runs": "/workflows/{workflow_type}?limit={limit}&after={next}",
            "runners": "/runners?limit={limit}&after={next}",
            "rate_limits": "/rate-limits?task_id={task_id}&page={page}&limit={limit}",
            "events": "/events?limit={limit}&after={next}",
            "atomic_service": "/atomic-service?limit={limit}&after={next}",
        },
        "timeline": {
            "path": "/invocations/timeline",
            "filters": [
                "time_range", "start_date", "end_date", "task_id",
                "workflow_type", "workflow_id", "inv_ids", "runner_ids",
                "selected", "limit", "histogram_status"
            ],
            "timestamps": "RFC3339; positive offsets must be percent-encoded",
            "selection_target_fill": 0.82,
        },
        "guarantees": guarantees(&app),
        "notes": [
            "Use the investigation endpoint first when an invocation id is known.",
            "Registration runner and execution worker can differ.",
            "HTML list endpoints are bounded but are intended for humans; /api/* and the investigation endpoints return JSON."
        ]
    })))
}

/// Same report and status codes as `/health`, under the `/api` prefix.
async fn health(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let report = health_report(&app).await;
    let status = if report.is_ok() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    Ok((status, Json(report)))
}

/// Active runners and the workers inside them by id, with class, language, host, pid
/// and heartbeat age. `workers` counts the runners alone, on all pages.
async fn runners(
    State(state): State<AppState>,
    Query(query): Query<RunnersQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let request = page_by_id(query.after, query.limit, MAX_API_LIMIT);
    let all = answering(&app, None);
    let (page, workers) = tokio::try_join!(
        app.orchestrator
            .list_active_runners(&all, request.after.as_ref(), request.size),
        app.orchestrator
            .count_active_runners(app.config.runner_dead_after_seconds),
    )
    .map_err(|error| store_error(&error))?;
    let next = page.next.map(|next| next.to_string());
    let rows = runner_rows(&app, page.items).await;
    Ok(Json(serde_json::json!({
        "app_id": app.app_id,
        "dead_after_seconds": app.config.runner_dead_after_seconds,
        "heartbeat_interval_seconds": app.config.heartbeat_interval_seconds,
        "workers": workers,
        "limit": request.size.get(),
        "count": rows.len(),
        "runners": rows,
        "next": next,
    })))
}

#[derive(serde::Deserialize, Default)]
pub struct InvocationsQuery {
    /// Status name, for example `Failed`; omitted means every status.
    pub status: Option<String>,
    /// Canonical task id, for example `python::orders.process`.
    pub task_id: Option<String>,
    pub limit: Option<usize>,
    /// The `next` of the page before.
    pub after: Option<String>,
}

/// Invocations as compact JSON records, the last one submitted first, at most
/// `MAX_API_LIMIT` in one answer.
async fn invocations(
    State(state): State<AppState>,
    Query(query): Query<InvocationsQuery>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let bad = |error: String| json_error(StatusCode::BAD_REQUEST, &error);
    let mut filter = RunFilter::default();
    if let Some(raw) = query.status.as_deref().filter(|raw| !raw.is_empty()) {
        let status = status_named(raw).ok_or_else(|| {
            bad(format!(
                "unknown status {raw:?}; /api/capabilities lists them"
            ))
        })?;
        filter.statuses.push(status);
    }
    if let Some(raw) = query.task_id.as_deref().filter(|raw| !raw.is_empty()) {
        let task = raw
            .parse::<TaskId>()
            .map_err(|error| bad(format!("invalid task_id {raw:?}: {error}")))?;
        filter.task = Some(task);
    }
    let limit = query.limit.unwrap_or(DEFAULT_PAGE_SIZE).min(MAX_API_LIMIT);
    let request = CursorRequest::<RunCursor>::parse(query.after.as_deref(), Some(limit))
        .map_err(|error| bad(error.to_string()))?;
    let page = app
        .orchestrator
        .list_runs(&filter, request.after.as_ref(), request.size)
        .await
        .map_err(|error| store_error(&error))?;
    let ids: Vec<InvocationId> = page
        .items
        .iter()
        .map(|run| run.invocation_id.clone())
        .collect();
    let stored = app
        .state_backend
        .get_invocations(&ids)
        .await
        .map_err(|error| store_error(&error))?;
    let stored: HashMap<_, _> = stored
        .into_iter()
        .map(|run| (run.invocation_id.clone(), run))
        .collect();
    let records: Vec<serde_json::Value> = page
        .items
        .iter()
        .map(|run| {
            let id = &run.invocation_id;
            let stored = stored.get(id);
            let parent = stored.and_then(|stored| stored.parent_invocation_id.as_ref());
            serde_json::json!({
                "invocation_id": id.to_string(),
                "status": format!("{:?}", run.status),
                "investigation": format!("/invocations/{id}/investigation"),
                "task_id": run.task_id.to_string(),
                "created_at": run.submitted.to_rfc3339(),
                "updated_at": stored.map(|stored| stored.updated_at.to_rfc3339()),
                "parent_invocation_id": parent.map(ToString::to_string),
            })
        })
        .collect();
    Ok(Json(serde_json::json!({
        "app_id": app.app_id,
        "status": query.status,
        "task_id": query.task_id,
        "limit": request.size.get(),
        "count": records.len(),
        "invocations": records,
        "next": page.next.map(|next| next.to_string()),
    })))
}

/// Queued invocations per declared broker queue, and those that stand in the line
/// of a rate limit. The few called for their next start count in both.
async fn queues(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let mut depths = serde_json::Map::new();
    for queue in &app.config.broker_queues {
        let names = std::slice::from_ref(queue);
        let depth = app.broker.count_invocations_in_queues(names, None).await;
        let depth = depth.map_err(|error| {
            let answer = serde_json::json!({ "error": error.to_string(), "queue": queue });
            (StatusCode::SERVICE_UNAVAILABLE, Json(answer)).into_response()
        })?;
        depths.insert(queue.clone(), serde_json::json!(depth));
    }
    let total = app.broker.count_invocations(None).await;
    let total = total.map_err(|error| store_error(&error))?;
    let rate_limited = load_waiting_tasks(&app).await;
    Ok(Json(serde_json::json!({
        "app_id": app.app_id,
        "queues": depths,
        "total": total,
        "rate_limited": rate_limited.map(|waiting| waiting.json()),
        "runner_queues": app.config.runner_queues,
    }))
    .into_response())
}

/// The effective `AppConfig` of the active app plus the backend
/// implementations, so a deployment can be confirmed from a script.
async fn config(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    Ok(Json(serde_json::json!({
        "app_id": app.app_id,
        "read_only": state.read_only(),
        "implementations": {
            "broker": app.broker.backend_name(),
            "orchestrator": app.orchestrator.backend_name(),
            "state_backend": app.state_backend.backend_name(),
            "payload_store": app.payloads.backend_name(),
        },
        "tasks": app.task_ids.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "retention": crate::health::Retention::from_config(&app.config),
        "config": app.config,
    })))
}

/// The row that holds for this app. MongoDB with transactions, but with the queue
/// in another broker, promises no more than a standalone server. No row describes
/// Celler with the queue elsewhere.
fn effective_profile(
    declared: Option<&'static str>,
    atomic_publication: bool,
) -> Option<&'static str> {
    match declared {
        Some(MONGODB) if !atomic_publication => Some(MONGODB_STANDALONE),
        Some(CELLER | CELLER_MEMORY) if !atomic_publication => None,
        other => other,
    }
}

/// Declared guarantees of the active app's backend plus the full matrix.
fn guarantees(app: &crate::AppInstance) -> serde_json::Value {
    let publication = app.orchestrator.runtime_publication().map(|p| p.domain());
    let atomic_publication = publication.is_some_and(|domain| {
        app.broker.publication_domain().as_ref() == Some(&domain)
            && app.state_backend.publication_domain().as_ref() == Some(&domain)
    });
    let profile = effective_profile(app.orchestrator.guarantee_profile(), atomic_publication);
    serde_json::json!({
        "schema_version": 1,
        "documentation": "docs/guarantees.md",
        "active": {
            "profile": profile,
            "declared": profile.and_then(rustvello_core::guarantees::backend_guarantees),
            "effective_atomic_publication": atomic_publication,
            "atomic_trigger_claims": app.trigger_store.as_ref().map(|store| store.atomic_trigger_claims()),
        },
        "matrix": rustvello_core::guarantees::guarantee_matrix(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advertised_page_sizes_match_public_contract() {
        assert_eq!(PAGE_SIZES, [25, 50, 100, 200]);
        assert!(PAGE_SIZES.contains(&DEFAULT_PAGE_SIZE));
    }

    #[test]
    fn celler_with_another_broker_shows_no_row() {
        assert_eq!(effective_profile(Some(CELLER), true), Some(CELLER));
        assert_eq!(effective_profile(Some(CELLER), false), None);
    }

    #[test]
    fn mongodb_with_another_broker_shows_the_standalone_row() {
        assert_eq!(effective_profile(Some(MONGODB), true), Some(MONGODB));
        assert_eq!(
            effective_profile(Some(MONGODB), false),
            Some(MONGODB_STANDALONE)
        );
        for other in [Some("postgres"), Some(MONGODB_STANDALONE), None] {
            assert_eq!(effective_profile(other, false), other);
        }
    }
}
