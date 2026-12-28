//! The JSON answers and the actions of one run. Its pages are in `run_list`,
//! `run_page` and `timeline`.

use axum::extract::{Path, State};
use axum::response::IntoResponse;
use axum::Router;

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::routes::payloads::payload_json;
use crate::routes::rate_limits::{load_run_rate_wait, RunRateWait};
use crate::routes::run_page;
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult};
use crate::util::waiting::{count_retries, load_waiting, waiting_json};

use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::JoinRecord;
use rustvello_proto::status::InvocationStatus;

/// Open child runs checked for one page: each costs a query.
const MAX_CHECKED_CHILDREN: usize = 50;

/// The runs a running task body waits for.
pub(super) struct WaitsFor {
    pub(super) runs: Vec<String>,
    /// Whether every open child run was checked.
    pub(super) complete: bool,
}

impl WaitsFor {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({ "runs": self.runs, "complete": self.complete })
    }
}

/// The child runs that this run waits for now. The backends answer who waits for a
/// run, not the reverse, so the open children are asked one by one. Reads nothing
/// unless `status` is `Running`.
pub(super) async fn load_waits_for(
    app: &crate::AppInstance,
    invocation_id: &InvocationId,
    status: InvocationStatus,
) -> Option<WaitsFor> {
    if status != InvocationStatus::Running {
        return None;
    }
    let children = app
        .state_backend
        .get_child_invocations(invocation_id)
        .await
        .unwrap_or_default();
    if children.is_empty() {
        return None;
    }
    let mut open: Vec<InvocationId> = app
        .orchestrator
        .get_invocation_statuses(&children)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|(_, status)| !status.is_terminal())
        .map(|(id, _)| id)
        .collect();
    open.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    let mut runs = Vec::new();
    for child in open.iter().take(MAX_CHECKED_CHILDREN) {
        let waiters = app
            .orchestrator
            .get_waiters(child)
            .await
            .unwrap_or_default();
        if waiters.contains(invocation_id) {
            runs.push(child.to_string());
        }
    }
    (!runs.is_empty()).then_some(WaitsFor {
        runs,
        complete: open.len() <= MAX_CHECKED_CHILDREN,
    })
}

/// Runs or steps shown on one page on each side of a run.
const MAX_AROUND: usize = 50;

/// What `then` and `when_all` put before and after a run.
#[derive(Default)]
pub(super) struct StepsAround {
    /// The task of this run, when it is a step.
    pub(super) task_id: Option<String>,
    /// The runs whose results it got, in order.
    pub(super) before: Vec<String>,
    pub(super) more_before: usize,
    /// The steps that start after it.
    pub(super) next: Vec<NextStep>,
    pub(super) more_next: usize,
}

pub(super) struct NextStep {
    pub(super) invocation_id: String,
    pub(super) task_id: String,
    /// `None` until it starts.
    pub(super) status: Option<InvocationStatus>,
    /// How many other runs it waits for too, and still.
    pub(super) others_open: usize,
}

impl StepsAround {
    fn json(&self) -> serde_json::Value {
        let next = self.next.iter().map(|step| {
            serde_json::json!({
                "invocation_id": step.invocation_id,
                "task_id": step.task_id,
                "status": step.status.map(|status| format!("{status:?}")),
            })
        });
        serde_json::json!({
            "before": self.before,
            "more_before": self.more_before,
            "next": next.collect::<Vec<_>>(),
            "more_next": self.more_next,
        })
    }
}

pub(super) async fn load_steps_around(
    app: &crate::AppInstance,
    invocation_id: &InvocationId,
) -> StepsAround {
    let state = &app.state_backend;
    let mut around = StepsAround::default();
    let key = JoinRecord::step_key(invocation_id);
    // A later step is also in the index of the joins before its own.
    for join_id in state.get_member_joins(&key).await.unwrap_or_default() {
        let Ok(Some(join)) = state.get_join(&join_id).await else {
            continue;
        };
        let steps = join.steps();
        let Some(place) = steps.iter().position(|(id, _)| id == invocation_id) else {
            continue;
        };
        around.task_id = Some(steps[place].1.task_id.to_string());
        around.next = steps
            .get(place + 1)
            .map(|(id, step)| NextStep {
                invocation_id: id.to_string(),
                task_id: step.task_id.to_string(),
                status: None,
                others_open: 0,
            })
            .into_iter()
            .collect();
        if place > 0 {
            around.before = vec![steps[place - 1].0.to_string()];
            continue;
        }
        around.more_before = join.members.len().saturating_sub(MAX_AROUND);
        let shown = join.members.iter().take(MAX_AROUND);
        around.before = shown.map(ToString::to_string).collect();
        break;
    }
    let joins = state
        .get_member_joins(invocation_id)
        .await
        .unwrap_or_default();
    around.more_next = joins.len().saturating_sub(MAX_AROUND);
    for join_id in joins.iter().take(MAX_AROUND) {
        let Ok(Some(join)) = state.get_join(join_id).await else {
            continue;
        };
        let step = join.callback_invocation_id();
        around
            .next
            .retain(|next| next.invocation_id != step.as_str());
        let status = app.orchestrator.get_invocation_status(&step).await;
        let others = join
            .members
            .iter()
            .filter(|member| *member != invocation_id);
        around.next.push(NextStep {
            invocation_id: step.to_string(),
            task_id: join.callback.task_id.to_string(),
            status: status.ok().map(|record| record.status),
            others_open: others
                .filter(|member| !join.finished.contains(member))
                .count(),
        });
    }
    around
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/timeline",
            axum::routing::get(crate::routes::timeline::timeline),
        )
        .route(
            "/{inv_id}/family-tree",
            axum::routing::get(family_tree::family_tree_handler),
        )
        .route("/{inv_id}/history", axum::routing::get(history_json))
        .route("/{inv_id}/api", axum::routing::get(api_json))
        .route(
            "/{inv_id}/investigation",
            axum::routing::get(invocation_investigation_json),
        )
        .route("/{inv_id}/rerun", axum::routing::post(rerun))
        .route("/{inv_id}", axum::routing::get(run_page::detail))
}

async fn history_json(
    State(state): State<AppState>,
    Path(inv_id): Path<String>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let inv_id_typed = rustvello_proto::identifiers::InvocationId::from_string(inv_id.as_str());
    let history = app
        .state_backend
        .get_history(&inv_id_typed)
        .await
        .unwrap_or_default();

    // Batch-fetch runner contexts for all unique runner IDs in the history
    let mut runner_contexts = std::collections::HashMap::new();
    for h in &history {
        let rid = h.runner_id.as_ref().or(h.status_record.runner_id.as_ref());
        if let Some(r) = rid {
            let key = r.to_string();
            if let std::collections::hash_map::Entry::Vacant(e) = runner_contexts.entry(key) {
                if let Ok(Some(ctx)) = app.state_backend.get_runner_context(e.key()).await {
                    e.insert(ctx);
                }
            }
        }
    }

    let entries: Vec<serde_json::Value> = history
        .iter()
        .map(|h| {
            let rid = h
                .runner_id
                .as_ref()
                .or(h.status_record.runner_id.as_ref())
                .map(std::string::ToString::to_string);
            let runner_info = rid
                .as_ref()
                .and_then(|r| runner_contexts.get(r))
                .map(|ctx| {
                    serde_json::json!({
                        "runner_cls": ctx.runner_cls,
                        "runner_language": ctx.runner_language,
                        "executor_kind": ctx.executor_kind,
                        "hostname": ctx.hostname,
                        "pid": ctx.pid,
                        "thread_id": ctx.thread_id,
                        "parent_runner_cls": ctx.parent_runner_cls,
                        "parent_runner_id": ctx.parent_runner_id,
                    })
                });
            serde_json::json!({
                "status": format!("{:?}", h.status_record.status),
                "timestamp": h.status_record.timestamp.to_rfc3339(),
                "message": h.message,
                "runner_id": rid,
                "runner_info": runner_info,
            })
        })
        .collect();
    Ok(axum::response::Json(entries))
}

async fn api_json(
    State(state): State<AppState>,
    Path(inv_id): Path<String>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let inv_id_typed = rustvello_proto::identifiers::InvocationId::from_string(inv_id.as_str());
    Ok(
        match app.state_backend.get_invocation(&inv_id_typed).await {
            Ok(inv) => {
                // Use latest status from history if available
                let history = app
                    .state_backend
                    .get_history(&inv_id_typed)
                    .await
                    .unwrap_or_default();
                let status = history
                    .last()
                    .map_or(inv.status, |last| last.status_record.status);
                let waiting = load_waiting(&app, &inv_id_typed, status).await;
                let waits_for = load_waits_for(&app, &inv_id_typed, status).await;
                let rate_wait = load_run_rate_wait(&app, &inv_id_typed, status).await;
                let retries = count_retries(&app, &inv_id_typed, &history).await;
                let task_language = inv.task_id.language().to_string();
                axum::response::Json(serde_json::json!({
                    "invocation_id": inv.invocation_id.to_string(),
                    "task_id": inv.task_id.to_string(),
                    "task_language": task_language,
                    "call_id": inv.call_id.to_string(),
                    "status": format!("{status:?}"),
                    "waiting": waiting.as_ref().map(waiting_json),
                    "waits_for": waits_for.as_ref().map(WaitsFor::json),
                    "rate_wait": rate_wait.as_ref().map(RunRateWait::json),
                    "retries": retries,
                    "created_at": inv.created_at.to_rfc3339(),
                    "updated_at": inv.updated_at.to_rfc3339(),
                    "parent_invocation_id": inv.parent_invocation_id.as_ref().map(std::string::ToString::to_string),
                    "is_workflow_defining": inv.is_workflow_defining(),
                    "workflow": inv.workflow.as_ref().map(|w| serde_json::json!({
                        "workflow_type": w.workflow_type.to_string(),
                        "workflow_id": w.workflow_id.to_string(),
                        "parent_id": w.parent_id.as_ref().map(std::string::ToString::to_string),
                        "depth": w.depth,
                    })),
                }))
                .into_response()
            }
            Err(e) => {
                tracing::debug!(error = %e, invocation_id = %inv_id, "invocation not found");
                (
                    axum::http::StatusCode::NOT_FOUND,
                    axum::response::Json(serde_json::json!({"error": "Invocation not found"})),
                )
                    .into_response()
            }
        },
    )
}

/// Characters of a stored traceback kept in the investigation report (its end).
const INVESTIGATION_TRACEBACK_CHARS: usize = 4000;

/// A single, agent-friendly provenance view for diagnosing an invocation.
///
/// This intentionally composes existing backend information into one bounded
/// JSON response so automated debugging does not have to scrape the HTML
/// timeline or reconcile runner IDs by hand.
async fn invocation_investigation_json(
    State(state): State<AppState>,
    Path(inv_id): Path<String>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let invocation_id = rustvello_proto::identifiers::InvocationId::from_string(inv_id.as_str());
    let invocation = match app.state_backend.get_invocation(&invocation_id).await {
        Ok(invocation) => invocation,
        Err(_) => {
            let around = load_steps_around(&app, &invocation_id).await;
            if let Some(task_id) = &around.task_id {
                return Ok(axum::response::Json(serde_json::json!({
                    "invocation": {
                        "id": inv_id,
                        "task_id": task_id,
                        "status": format!("{:?}", InvocationStatus::Pending),
                    },
                    "steps": around.json(),
                }))
                .into_response());
            }
            return Ok((
                axum::http::StatusCode::NOT_FOUND,
                axum::response::Json(serde_json::json!({"error": "Invocation not found"})),
            )
                .into_response());
        }
    };
    let history = app
        .state_backend
        .get_history(&invocation_id)
        .await
        .unwrap_or_default();
    let mut contexts = std::collections::HashMap::new();
    for entry in &history {
        if let Some(runner_id) = entry
            .runner_id
            .as_ref()
            .or(entry.status_record.runner_id.as_ref())
        {
            let runner_id = runner_id.to_string();
            if let std::collections::hash_map::Entry::Vacant(entry) =
                contexts.entry(runner_id.clone())
            {
                if let Ok(Some(context)) = app.state_backend.get_runner_context(&runner_id).await {
                    entry.insert(context);
                }
            }
        }
    }

    let registered = history
        .iter()
        .find(|entry| entry.status_record.status == InvocationStatus::Registered);
    let registration_runner_id = registered.and_then(|entry| {
        entry
            .runner_id
            .as_ref()
            .or(entry.status_record.runner_id.as_ref())
            .map(std::string::ToString::to_string)
    });
    let registration_time = registered.map(|entry| entry.status_record.timestamp);
    let atomic_execution = if let (Some(runner_id), Some(timestamp)) =
        (registration_runner_id.as_ref(), registration_time)
    {
        app.orchestrator
            .get_atomic_service_timeline()
            .await
            .unwrap_or_default()
            .into_iter()
            .find(|execution| {
                execution.runner_id == *runner_id
                    && execution.start <= timestamp
                    && timestamp <= execution.end
            })
    } else {
        None
    };

    let trigger_runs =
        if let (Some(store), Some(timestamp)) = (&app.trigger_store, registration_time) {
            store
            .get_trigger_runs(&rustvello_proto::trigger::TriggerRunQuery {
                start: Some(timestamp - chrono::Duration::milliseconds(5)),
                end: Some(timestamp + chrono::Duration::milliseconds(5)),
                limit: Some(50),
                ..rustvello_proto::trigger::TriggerRunQuery::default()
            })
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|run| {
                run.triggered_invocation_id
                    .as_ref()
                    .is_some_and(|triggered| triggered == &invocation_id)
            })
            .map(|run| {
                serde_json::json!({
                    "task_id": run.task_id.to_string(),
                    "claimed_at": run.claimed_at.to_rfc3339(),
                    "triggered_invocation_id": run.triggered_invocation_id.map(|id| id.to_string()),
                })
            })
            .collect::<Vec<_>>()
        } else {
            Vec::new()
        };

    let history_rows = &history;
    let history = history_rows
        .iter()
        .map(|entry| {
            let runner_id = entry
                .runner_id
                .as_ref()
                .or(entry.status_record.runner_id.as_ref())
                .map(std::string::ToString::to_string);
            let context = runner_id.as_ref().and_then(|id| contexts.get(id));
            serde_json::json!({
                "status": format!("{:?}", entry.status_record.status),
                "timestamp": entry.status_record.timestamp.to_rfc3339(),
                "message": entry.message,
                "runner_id": runner_id,
                "runner": context.map(|context| serde_json::json!({
                    "class": context.runner_cls,
                    "language": context.runner_language.to_string(),
                    "executor": context.executor_kind.to_string(),
                    "hostname": context.hostname,
                    "pid": context.pid,
                    "thread_id": context.thread_id,
                    "parent_runner_id": context.parent_runner_id,
                    "parent_runner_class": context.parent_runner_cls,
                })),
                "registered_by_invocation_id": entry.registered_by_inv_id.as_ref().map(std::string::ToString::to_string),
            })
        })
        .collect::<Vec<_>>();
    // Current status: the latest history row, as `/invocations/{id}/api` reports it.
    let status = history_rows
        .last()
        .map_or(invocation.status, |last| last.status_record.status);
    let waiting = load_waiting(&app, &invocation_id, status).await;
    let waits_for = load_waits_for(&app, &invocation_id, status).await;
    let rate_wait = load_run_rate_wait(&app, &invocation_id, status).await;
    // Stored error of a failed attempt (bounded: the traceback keeps its last lines).
    let error = app
        .state_backend
        .get_error(&invocation_id)
        .await
        .ok()
        .flatten()
        .map(|error| {
            let traceback = error.traceback.map(|traceback| {
                let start = traceback
                    .char_indices()
                    .rev()
                    .nth(INVESTIGATION_TRACEBACK_CHARS)
                    .map_or(0, |(index, _)| index);
                traceback[start..].to_owned()
            });
            serde_json::json!({
                "error_type": error.error_type,
                "message": error.message,
                "traceback": traceback,
            })
        });
    // Value the last `Retry` handed to the next attempt (JSON), if any.
    // Stored values appear as a reference with a link; never loaded here.
    let retry_carry = app
        .state_backend
        .get_retry_carry(&invocation_id)
        .await
        .ok()
        .flatten()
        .map(|carry| payload_json(&carry));
    let result = app
        .state_backend
        .get_result(&invocation_id)
        .await
        .ok()
        .flatten()
        .map(|result| payload_json(&result));
    let arguments = app
        .state_backend
        .get_call(&invocation.call_id)
        .await
        .ok()
        .map(|call| {
            call.serialized_arguments
                .0
                .iter()
                .map(|(name, value)| (name.clone(), payload_json(value)))
                .collect::<serde_json::Map<_, _>>()
        });
    let around = load_steps_around(&app, &invocation_id).await;
    let mut timeline_scope = MonitoringScope::default().with_invocation(inv_id.clone());
    if let Some(timestamp) = registration_time {
        timeline_scope = timeline_scope.with_time(TimeWindow::fit_default(timestamp, timestamp));
    }
    let timeline_url = MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(timeline_scope)
        .with_selected_invocation(inv_id.clone())
        .href();

    Ok(axum::response::Json(serde_json::json!({
        "invocation": {
            "id": invocation.invocation_id.to_string(),
            "task_id": invocation.task_id.to_string(),
            "call_id": invocation.call_id.to_string(),
            "status": format!("{status:?}"),
            "parent_invocation_id": invocation.parent_invocation_id.as_ref().map(std::string::ToString::to_string),
            "workflow": invocation.workflow.as_ref().map(|workflow| serde_json::json!({
                "workflow_id": workflow.workflow_id.to_string(),
                "workflow_type": workflow.workflow_type.to_string(),
                "parent_id": workflow.parent_id.as_ref().map(std::string::ToString::to_string),
            })),
        },
        "steps": around.json(),
        "waiting": waiting.as_ref().map(waiting_json),
        "waits_for": waits_for.as_ref().map(WaitsFor::json),
        "rate_wait": rate_wait.as_ref().map(RunRateWait::json),
        "arguments": arguments,
        "result": result,
        "error": error,
        "retry_carry": retry_carry,
        "registration": {
            "timestamp": registration_time.map(|time| time.to_rfc3339()),
            "runner_id": registration_runner_id,
            "runner": registration_runner_id.as_ref().and_then(|id| contexts.get(id)).map(|context| serde_json::json!({
                "class": context.runner_cls,
                "language": context.runner_language.to_string(),
                "executor": context.executor_kind.to_string(),
                "hostname": context.hostname,
                "pid": context.pid,
            })),
            "atomic_service_execution": atomic_execution.as_ref().map(|execution| serde_json::json!({
                "runner_id": execution.runner_id,
                "start": execution.start.to_rfc3339(),
                "end": execution.end.to_rfc3339(),
                "duration_seconds": execution.duration_secs(),
            })),
            "trigger_runs": trigger_runs,
        },
        "history": history,
        "integrity": {
            "has_registered_event": registered.is_some(),
            "registration_runner_known": registration_runner_id.as_ref().is_some_and(|id| contexts.contains_key(id)),
            "registration_in_atomic_service_window": atomic_execution.is_some(),
        },
        "links": {
            "detail": format!("/invocations/{inv_id}"),
            "timeline": timeline_url,
            "history": format!("/invocations/{inv_id}/history"),
        },
    }))
    .into_response())
}

async fn rerun(
    State(state): State<AppState>,
    Path(inv_id): Path<String>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;

    // Validate and sanitize the redirect parameter (S-W04)
    let sanitized_inv_id: String = inv_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .collect();

    let inv_id_typed = rustvello_proto::identifiers::InvocationId::from_string(inv_id.as_str());
    Ok(
        match app.state_backend.get_invocation(&inv_id_typed).await {
            Ok(inv) => {
                let call = app.state_backend.get_call(&inv.call_id).await;
                if let Ok(_call) = call {
                    // Monitoring does not own the task registry, so it cannot
                    // reconstruct per-task queue configuration. Preserve the
                    // task identity at minimum; the broker uses its default
                    // queue for this generic rerun path.
                    if let Err(e) = app
                        .broker
                        .route_invocation_for_task(&inv.invocation_id, &inv.task_id)
                        .await
                    {
                        tracing::error!(error = %e, invocation_id = %inv.invocation_id, "rerun route failed");
                    }
                }
                axum::response::Redirect::to(&format!("/invocations/{sanitized_inv_id}"))
            }
            Err(_) => {
                tracing::warn!(invocation_id = %inv_id, "rerun: invocation not found");
                axum::response::Redirect::to(&format!("/invocations/{sanitized_inv_id}"))
            }
        },
    )
}

// Family tree sub-module
mod family_tree {
    use axum::extract::{Path, Query, State};
    use axum::response::IntoResponse;

    use crate::state::AppState;
    use crate::util::view_helpers::AppResult;

    #[derive(serde::Deserialize, Default)]
    pub struct FamilyTreeQuery {
        pub expand: Option<String>,
    }

    pub async fn family_tree_handler(
        State(state): State<AppState>,
        Path(inv_id): Path<String>,
        Query(query): Query<FamilyTreeQuery>,
    ) -> AppResult<impl IntoResponse> {
        let app = crate::util::view_helpers::get_active_app(&state)?;
        let inv_id_typed = rustvello_proto::identifiers::InvocationId::from_string(inv_id.as_str());

        let expand_ids: Vec<String> = query
            .expand
            .map(|s| s.split(',').map(str::to_owned).collect())
            .unwrap_or_default();

        let tree = crate::family_tree::build_family_tree(
            &inv_id_typed,
            &app.orchestrator,
            &app.state_backend,
            &expand_ids,
        )
        .await;

        let svg = match tree {
            Some(root) => crate::family_tree::render_family_tree_svg(&root, Some(&inv_id)),
            None => "<svg><text x=\"10\" y=\"20\" font-size=\"14\" fill=\"#999\">No family tree data available</text></svg>".to_owned(),
        };

        Ok(axum::response::Html(svg))
    }
}
