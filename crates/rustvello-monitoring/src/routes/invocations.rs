//! The JSON answers and the actions of one run. Its pages are in `run_list`,
//! `run_page` and `timeline`.

use std::collections::{HashMap, HashSet};

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Redirect, Response};
use axum::Router;
use chrono::{DateTime, Duration, Utc};
use futures_util::{stream, StreamExt};
use rustvello_core::error::RustvelloError;
use rustvello_core::orchestrator::AtomicServiceExecution;
use rustvello_core::page::{HistoryCursor, Order, PageSize, RunsOf, TriggerRunFilter, TurnCursor};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::config::DEFAULT_PRIORITY;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::join::{JoinId, JoinRecord};
use rustvello_proto::status::InvocationStatus;

use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope, TimeWindow};
use crate::query::CursorRequest;
use crate::routes::calls::path_part;
use crate::routes::payloads::payload_json;
use crate::routes::rate_limits::{load_run_rate_wait, RunRateWait};
use crate::routes::{family_tree, run_page};
use crate::runs::words;
use crate::state::AppState;
use crate::util::history::read_ends;
use crate::util::view_helpers::{get_active_app, not_done, render_error, AppResult};
use crate::util::waiting::{count_retries, load_waiting, waiting_json};
use crate::util::workers::{load_contexts, runner_of};
use crate::view::PaginationView;
use crate::AppInstance;

/// Children looked at to find those that a run waits for, the last submitted first.
const MAX_CHILDREN: usize = 200;
/// Open ones among them that are asked who waits for them: each costs a query.
const MAX_CHECKED_CHILDREN: usize = 20;
/// Runs read that wait for one child. It is nearly always one, the parent.
const MAX_WAITERS: usize = 50;
/// Reads at the same time.
const PARALLEL: usize = 16;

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
    app: &AppInstance,
    invocation_id: &InvocationId,
    status: InvocationStatus,
) -> Option<WaitsFor> {
    if status != InvocationStatus::Running {
        return None;
    }
    let of = RunsOf::Parent(invocation_id.clone());
    let children = app
        .state_backend
        .list_related(&of, None, PageSize::new(MAX_CHILDREN))
        .await
        .inspect_err(|error| tracing::warn!(%error, %invocation_id, "cannot read the children"))
        .ok()?;
    if children.items.is_empty() {
        return None;
    }
    let ids: Vec<InvocationId> = children
        .items
        .into_iter()
        .map(|child| child.invocation_id)
        .collect();
    let ended: HashSet<InvocationId> = app
        .orchestrator
        .get_invocation_statuses(&ids)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|(_, status)| status.is_terminal())
        .map(|(id, _)| id)
        .collect();
    let mut open = ids;
    open.retain(|id| !ended.contains(id));
    let mut complete = children.next.is_none() && open.len() <= MAX_CHECKED_CHILDREN;
    open.truncate(MAX_CHECKED_CHILDREN);

    let answers: Vec<(InvocationId, Option<bool>)> = stream::iter(open)
        .map(|child| is_waited_by(app, child, invocation_id))
        .buffered(PARALLEL)
        .collect()
        .await;
    let mut runs = Vec::new();
    for (child, is_waited) in answers {
        match is_waited {
            Some(true) => runs.push(child.to_string()),
            Some(false) => {}
            None => complete = false,
        }
    }
    runs.sort();
    (!runs.is_empty()).then_some(WaitsFor { runs, complete })
}

/// Whether `waiter` waits for `child`; `None` when the store does not say it in one page.
async fn is_waited_by(
    app: &AppInstance,
    child: InvocationId,
    waiter: &InvocationId,
) -> (InvocationId, Option<bool>) {
    let size = PageSize::new(MAX_WAITERS);
    let waiters = app.orchestrator.list_waiters(&child, None, size).await;
    let answer = match waiters {
        Ok(page) if page.items.contains(waiter) => Some(true),
        Ok(page) => page.next.is_none().then_some(false),
        Err(_) => None,
    };
    (child, answer)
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
    pub(super) more_next: bool,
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
    app: &AppInstance,
    invocation_id: &InvocationId,
) -> StepsAround {
    let state = &app.state_backend;
    let mut around = StepsAround::default();
    let key = JoinRecord::step_key(invocation_id);
    let (starting, after) = tokio::join!(
        state.first_member_joins(&key, MAX_AROUND),
        state.first_member_joins(invocation_id, MAX_AROUND + 1)
    );
    let (starting, after) = (starting.unwrap_or_default(), after.unwrap_or_default());
    around.more_next = after.len() > MAX_AROUND;
    let (starting, after) = tokio::join!(load_joins(app, starting), load_joins(app, after));

    // A later step is also in the index of the joins before its own.
    for join in starting {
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

    let steps: Vec<InvocationId> = after
        .iter()
        .map(JoinRecord::callback_invocation_id)
        .collect();
    let statuses: HashMap<InvocationId, InvocationStatus> = if steps.is_empty() {
        HashMap::new()
    } else {
        let statuses = app.orchestrator.get_invocation_statuses(&steps).await;
        statuses.unwrap_or_default().into_iter().collect()
    };
    for (join, step) in after.into_iter().zip(steps) {
        around
            .next
            .retain(|next| next.invocation_id != step.as_str());
        let finished: HashSet<&InvocationId> = join.finished.iter().collect();
        let others = join
            .members
            .iter()
            .filter(|member| *member != invocation_id);
        around.next.push(NextStep {
            invocation_id: step.to_string(),
            task_id: join.callback.task_id.to_string(),
            status: statuses.get(&step).copied(),
            others_open: others.filter(|member| !finished.contains(member)).count(),
        });
    }
    around
}

/// The first of these joins, in their order.
async fn load_joins(app: &AppInstance, ids: Vec<JoinId>) -> Vec<JoinRecord> {
    let store = &app.state_backend;
    let joins: Vec<Option<JoinRecord>> = stream::iter(ids.into_iter().take(MAX_AROUND))
        .map(|id| async move { store.get_join(&id).await.ok().flatten() })
        .buffered(PARALLEL)
        .collect()
        .await;
    joins.into_iter().flatten().collect()
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/timeline",
            axum::routing::get(crate::routes::timeline::timeline),
        )
        .route(
            "/{inv_id}/family-tree",
            axum::routing::get(family_tree::picture),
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

/// States in one answer of `/history`, when the address does not say.
const HISTORY_PAGE: usize = 200;

#[derive(serde::Deserialize, Default)]
struct HistoryQuery {
    after: Option<String>,
    limit: Option<usize>,
}

/// An answer that is an error, for programs.
fn json_error(status: StatusCode, error: &str) -> Response {
    (status, Json(serde_json::json!({ "error": error }))).into_response()
}

/// The states of a run, oldest first. `next` is the address of the states after these.
async fn history_json(
    State(state): State<AppState>,
    Path(inv_id): Path<String>,
    Query(query): Query<HistoryQuery>,
) -> AppResult<Response> {
    let app = get_active_app(&state)?;
    let limit = query.limit.unwrap_or(HISTORY_PAGE);
    let request = match CursorRequest::<HistoryCursor>::parse(query.after.as_deref(), Some(limit)) {
        Ok(request) => request,
        Err(error) => return Ok(json_error(StatusCode::BAD_REQUEST, &error.to_string())),
    };
    let id = InvocationId::from_string(inv_id.as_str());
    let read = app.state_backend.list_history(
        &id,
        request.after.as_ref(),
        request.size,
        Order::OldestFirst,
    );
    let page = match read.await {
        Ok(page) => page,
        Err(error) => {
            tracing::error!(%error, invocation_id = %inv_id, "cannot read the history of a run");
            let error = format!("The history could not be read: {error}");
            return Ok(json_error(StatusCode::INTERNAL_SERVER_ERROR, &error));
        }
    };
    let contexts = load_contexts(&app, page.items.iter().filter_map(runner_of).collect()).await;

    let entries: Vec<serde_json::Value> = page
        .items
        .iter()
        .map(|entry| {
            let runner_id = runner_of(entry);
            let context = runner_id.as_ref().and_then(|id| contexts.get(id));
            serde_json::json!({
                "status": format!("{:?}", entry.status_record.status),
                "timestamp": entry.status_record.timestamp.to_rfc3339(),
                "message": entry.message,
                "runner_id": runner_id,
                "runner_info": context.map(|context| serde_json::json!({
                    "runner_cls": context.runner_cls,
                    "runner_language": context.runner_language,
                    "executor_kind": context.executor_kind,
                    "hostname": context.hostname,
                    "pid": context.pid,
                    "thread_id": context.thread_id,
                    "parent_runner_cls": context.parent_runner_cls,
                    "parent_runner_id": context.parent_runner_id,
                })),
            })
        })
        .collect();
    let address = format!("/invocations/{inv_id}/history?limit={}", request.size.get());
    let next = PaginationView::new(&address, &request, page.next.as_ref()).next;
    let body = serde_json::json!({ "history": entries, "next": next });
    Ok(Json(body).into_response())
}

async fn api_json(
    State(state): State<AppState>,
    Path(inv_id): Path<String>,
) -> AppResult<Response> {
    let app = get_active_app(&state)?;
    let id = InvocationId::from_string(inv_id.as_str());
    let inv = match app.state_backend.get_invocation(&id).await {
        Ok(inv) => inv,
        Err(error) => {
            tracing::debug!(%error, invocation_id = %inv_id, "invocation not found");
            return Ok(json_error(StatusCode::NOT_FOUND, "Invocation not found"));
        }
    };
    let history = read_ends(app.state_backend.as_ref(), &id)
        .await
        .unwrap_or_default();
    // The record of the run may be older than its last state.
    let status = history
        .entries
        .last()
        .map_or(inv.status, |last| last.status_record.status);
    let (waiting, waits_for, rate_wait, retries) = tokio::join!(
        load_waiting(&app, &id, status),
        load_waits_for(&app, &id, status),
        load_run_rate_wait(&app, &id, status),
        count_retries(&app, &id, &history.entries, history.gap),
    );
    Ok(Json(serde_json::json!({
        "invocation_id": inv.invocation_id.to_string(),
        "task_id": inv.task_id.to_string(),
        "task_language": inv.task_id.language().to_string(),
        "call_id": inv.call_id.to_string(),
        "status": format!("{status:?}"),
        "waiting": waiting.as_ref().map(waiting_json),
        "waits_for": waits_for.as_ref().map(WaitsFor::json),
        "rate_wait": rate_wait.as_ref().map(RunRateWait::json),
        "retries": retries,
        "created_at": inv.created_at.to_rfc3339(),
        "updated_at": inv.updated_at.to_rfc3339(),
        "parent_invocation_id": inv.parent_invocation_id.as_ref().map(ToString::to_string),
        "is_workflow_defining": inv.is_workflow_defining(),
        "workflow": inv.workflow.as_ref().map(|w| serde_json::json!({
            "workflow_type": w.workflow_type.to_string(),
            "workflow_id": w.workflow_id.to_string(),
            "parent_id": w.parent_id.as_ref().map(ToString::to_string),
            "depth": w.depth,
        })),
    }))
    .into_response())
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
) -> AppResult<Response> {
    let app = get_active_app(&state)?;
    let invocation_id = InvocationId::from_string(inv_id.as_str());
    let Ok(invocation) = app.state_backend.get_invocation(&invocation_id).await else {
        let around = load_steps_around(&app, &invocation_id).await;
        let Some(task_id) = &around.task_id else {
            return Ok(json_error(StatusCode::NOT_FOUND, "Invocation not found"));
        };
        return Ok(Json(serde_json::json!({
            "invocation": {
                "id": inv_id,
                "task_id": task_id,
                "status": format!("{:?}", InvocationStatus::Pending),
            },
            "steps": around.json(),
        }))
        .into_response());
    };
    let store = &app.state_backend;
    let history = read_ends(store.as_ref(), &invocation_id)
        .await
        .unwrap_or_default();
    let states = &history.entries;
    // Current status: the latest history row, as `/invocations/{id}/api` reports it.
    let status = states
        .last()
        .map_or(invocation.status, |last| last.status_record.status);
    let registered = states
        .iter()
        .find(|entry| entry.status_record.status == InvocationStatus::Registered);
    let registration_runner_id = registered.and_then(runner_of);
    let registration_time = registered.map(|entry| entry.status_record.timestamp);

    let (contexts, turn, trigger_runs, waiting, waits_for, rate_wait, around) = tokio::join!(
        load_contexts(&app, states.iter().filter_map(runner_of).collect()),
        async {
            match (&registration_runner_id, registration_time) {
                (Some(runner_id), Some(at)) => turn_at(&app, runner_id, at).await,
                _ => None,
            }
        },
        load_trigger_runs(&app, &invocation_id),
        load_waiting(&app, &invocation_id, status),
        load_waits_for(&app, &invocation_id, status),
        load_run_rate_wait(&app, &invocation_id, status),
        load_steps_around(&app, &invocation_id),
    );
    let (error, carry, result, call) = tokio::join!(
        store.get_error(&invocation_id),
        store.get_retry_carry(&invocation_id),
        store.get_result(&invocation_id),
        store.get_call(&invocation.call_id),
    );
    // Stored error of a failed attempt (bounded: the traceback keeps its last lines).
    let error = error.ok().flatten().map(|error| {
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
    // Stored values appear as a reference with a link; never loaded here. The carry is
    // what the last `Retry` handed to the next attempt (JSON), if any.
    let retry_carry = carry.ok().flatten().map(|carry| payload_json(&carry));
    let result = result.ok().flatten().map(|result| payload_json(&result));
    let arguments = call.ok().map(|call| {
        call.serialized_arguments
            .0
            .iter()
            .map(|(name, value)| (name.clone(), payload_json(value)))
            .collect::<serde_json::Map<_, _>>()
    });
    let mut timeline_scope = MonitoringScope::default().with_invocation(inv_id.clone());
    if let Some(timestamp) = registration_time {
        timeline_scope = timeline_scope.with_time(TimeWindow::fit_default(timestamp, timestamp));
    }
    let timeline_url = MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(timeline_scope)
        .with_selected_invocation(inv_id.clone())
        .href();
    let registration_runner = registration_runner_id
        .as_ref()
        .and_then(|id| contexts.get(id));

    Ok(Json(serde_json::json!({
        "invocation": {
            "id": invocation.invocation_id.to_string(),
            "task_id": invocation.task_id.to_string(),
            "call_id": invocation.call_id.to_string(),
            "status": format!("{status:?}"),
            "parent_invocation_id": invocation.parent_invocation_id.as_ref().map(ToString::to_string),
            "workflow": invocation.workflow.as_ref().map(|workflow| serde_json::json!({
                "workflow_id": workflow.workflow_id.to_string(),
                "workflow_type": workflow.workflow_type.to_string(),
                "parent_id": workflow.parent_id.as_ref().map(ToString::to_string),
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
            "runner": registration_runner.map(|context| serde_json::json!({
                "class": context.runner_cls,
                "language": context.runner_language.to_string(),
                "executor": context.executor_kind.to_string(),
                "hostname": context.hostname,
                "pid": context.pid,
            })),
            "atomic_service_execution": turn.as_ref().map(|turn| serde_json::json!({
                "runner_id": turn.runner_id,
                "start": turn.start.to_rfc3339(),
                "end": turn.end.to_rfc3339(),
                "duration_seconds": turn.duration_secs(),
            })),
            "trigger_runs": trigger_runs,
        },
        "history": states
            .iter()
            .map(|entry| state_json(entry, &contexts))
            .collect::<Vec<_>>(),
        // Of a long history only the first and the last states are here. This is the
        // place in `history` where the others are missing; `links.history` has them all.
        "history_gap_at": history.gap,
        "integrity": {
            "has_registered_event": registered.is_some(),
            "registration_runner_known": registration_runner.is_some(),
            "registration_in_atomic_service_window": turn.is_some(),
        },
        "links": {
            "detail": format!("/invocations/{inv_id}"),
            "timeline": timeline_url,
            "history": format!("/invocations/{inv_id}/history"),
        },
    }))
    .into_response())
}

fn state_json(
    entry: &InvocationHistory,
    contexts: &HashMap<String, StoredRunnerContext>,
) -> serde_json::Value {
    let runner_id = runner_of(entry);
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
        "registered_by_invocation_id": entry.registered_by_inv_id.as_ref().map(ToString::to_string),
    })
}

/// The turn of the atomic service that a worker had at this time.
async fn turn_at(
    app: &AppInstance,
    runner_id: &str,
    at: DateTime<Utc>,
) -> Option<AtomicServiceExecution> {
    let runner = RunnerId::from_string(runner_id);
    // The turns before a moment after it: one that began right then counts too.
    let after = TurnCursor::new(at + Duration::milliseconds(1), runner.clone());
    let turns = app
        .orchestrator
        .service_turns(Some(&runner), Some(&after), PageSize::new(2))
        .await
        .ok()?;
    let mut turns = turns.items.into_iter();
    turns.find(|turn| turn.start <= at && at <= turn.end)
}

/// The trigger runs that started a run. There is one, or none.
async fn load_trigger_runs(
    app: &AppInstance,
    invocation_id: &InvocationId,
) -> Vec<serde_json::Value> {
    let Some(store) = &app.trigger_store else {
        return Vec::new();
    };
    let filter = TriggerRunFilter {
        started: Some(invocation_id.clone()),
        ..TriggerRunFilter::default()
    };
    let runs = store
        .list_trigger_runs(&filter, None, PageSize::new(10))
        .await;
    let Ok(runs) = runs else {
        return Vec::new();
    };
    let json = |run: rustvello_proto::trigger::TriggerRunRecord| {
        serde_json::json!({
            "task_id": run.task_id.to_string(),
            "claimed_at": run.claimed_at.to_rfc3339(),
            "triggered_invocation_id": run.triggered_invocation_id.map(|id| id.to_string()),
        })
    };
    runs.items.into_iter().map(json).collect()
}

/// Queue and priority of the runs of a task. `None`: the app did not tell this monitor the
/// options of the task, and has more than one queue.
pub(super) fn route_of(app: &AppInstance, task_id: &str) -> Option<(String, f64)> {
    if let Some(options) = app.task_config(task_id) {
        return Some((options.queue.clone(), options.priority));
    }
    match app.config.broker_queues.as_slice() {
        [only] => Some((only.clone(), DEFAULT_PRIORITY)),
        _ => None,
    }
}

/// Puts a run that waits into the queue of its task again, for one that lost its place. A
/// run that is taken or has ended would be dropped by the next worker without a word.
async fn rerun(State(state): State<AppState>, Path(inv_id): Path<String>) -> AppResult<Redirect> {
    let app = get_active_app(&state)?;
    let page = Redirect::to(&format!("/invocations/{}", path_part(&inv_id)));
    let id = InvocationId::from_string(inv_id.as_str());
    let refused = |why: String| {
        let text = format!("The run was not put into a queue. {why}");
        render_error(StatusCode::CONFLICT, &text)
    };
    let failed = |error: RustvelloError| not_done("The run was not put into its queue", &error);

    let found = tokio::try_join!(
        app.state_backend.get_invocation(&id),
        app.orchestrator.get_invocation_status(&id),
    );
    let (run, status) = match found {
        Ok((run, record)) => (run, record.status),
        // The page says that there is no such run.
        Err(RustvelloError::InvocationNotFound { .. }) => return Ok(page),
        Err(error) => return Err(failed(error)),
    };
    if !status.is_available_for_run() {
        let status = words::status(status);
        return Err(refused(format!(
            "Its status is now {status}, and no worker takes such a run."
        )));
    }
    let task = run.task_id.to_string();
    let Some((queue, priority)) = route_of(&app, &task) else {
        return Err(refused(format!(
            "This monitor does not know the queue of the task {task}. Start it from the app \
             that has the task."
        )));
    };
    app.broker
        .route_invocation_with_options(&id, Some(&run.task_id), &queue, priority)
        .await
        .map_err(failed)?;
    Ok(page)
}
