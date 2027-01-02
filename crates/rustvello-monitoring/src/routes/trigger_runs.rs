//! Trigger-run monitoring detail view.

use askama::Template;
use axum::extract::{Path, State};
use axum::response::IntoResponse;
use axum::Router;
use chrono::Utc;

use rustvello_proto::trigger::{TriggerLogic, TriggerRunId, TriggerRunParticipant};

use crate::routes::calls::{full_time, path_part, run_lines, RunLine};
use crate::routes::runners::unread;
use crate::runs::words;
use crate::state::AppState;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};

struct ParticipantRow {
    context_type: String,
    condition_id: String,
    valid_condition_id: String,
    /// `event` or `run`; nothing for a schedule.
    source_kind: &'static str,
    source_id: String,
    source_short: String,
    source_url: String,
    context_summary: String,
}

impl ParticipantRow {
    fn new(participant: TriggerRunParticipant) -> Self {
        let source = match (participant.event_id, participant.source_invocation_id) {
            (Some(id), _) => Some(("event", format!("/events/{}", path_part(&id)), id)),
            (None, Some(id)) => Some(("run", format!("/invocations/{id}"), id.to_string())),
            (None, None) => None,
        };
        let (source_kind, source_url, source_id) = source.unwrap_or_default();
        Self {
            context_type: participant.context_type,
            condition_id: participant.condition_id.to_string(),
            valid_condition_id: participant.valid_condition_id,
            source_kind,
            source_short: words::id(&source_id),
            source_id,
            source_url,
            context_summary: participant.context_summary,
        }
    }
}

/// The record as the page shows it.
struct TriggerRunView {
    trigger_id: String,
    task: String,
    task_id: String,
    logic: &'static str,
    arguments: String,
    claimed: String,
    claimed_full: String,
    executed: Option<String>,
    executed_full: String,
    skipped: Option<String>,
    planned_id: Option<String>,
    service_run_id: Option<String>,
    service_worker_id: Option<String>,
    participants: Vec<ParticipantRow>,
}

#[derive(Template)]
#[template(path = "trigger_runs/detail.html")]
struct TriggerRunDetailTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    trigger_run_id: String,
    fact: String,
    run: Option<TriggerRunView>,
    lines: Vec<RunLine>,
}

pub fn router() -> Router<AppState> {
    Router::new().route("/{run_id}", axum::routing::get(detail))
}

async fn detail(
    State(state): State<AppState>,
    Path(run_id): Path<String>,
) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let record = if let Some(store) = &app.trigger_store {
        store
            .get_trigger_run(&TriggerRunId::from(run_id.clone()))
            .await
            .map_err(|error| unread("This trigger run", &error))?
    } else {
        None
    };
    let started = record
        .as_ref()
        .and_then(|record| record.triggered_invocation_id.clone());
    let lines = run_lines(&state, &app, started.into_iter().collect()).await;
    let run = record.map(|record| {
        let task_id = record.task_id.to_string();
        let now = Utc::now();
        TriggerRunView {
            trigger_id: record.trigger_id.to_string(),
            task: words::task(&task_id).to_owned(),
            logic: logic_words(record.logic),
            arguments: serde_json::to_string_pretty(&record.arguments).unwrap_or_default(),
            claimed: words::clock(record.claimed_at, now),
            claimed_full: full_time(record.claimed_at),
            executed: record.executed_at.map(|at| {
                let after = words::seconds_between(record.claimed_at, at).max(0.0);
                format!(
                    "{}, {} after it was claimed",
                    words::clock(at, now),
                    words::duration(after)
                )
            }),
            executed_full: record.executed_at.map_or_else(String::new, full_time),
            // Only of interest while no run was started.
            planned_id: record
                .planned_invocation_id
                .filter(|_| record.triggered_invocation_id.is_none())
                .map(|id| id.to_string()),
            skipped: record.skipped_reason,
            service_run_id: record.atomic_service_run_id,
            service_worker_id: record.atomic_service_runner_id.map(|id| id.to_string()),
            participants: record
                .participants
                .into_iter()
                .map(ParticipantRow::new)
                .collect(),
            task_id,
        }
    });
    let fact = run.as_ref().map_or_else(String::new, |run| {
        if run.skipped.is_some() {
            format!("of {}, skipped", run.task)
        } else if lines.is_empty() {
            format!("of {}, not started yet", run.task)
        } else {
            format!("started {}", run.task)
        }
    });

    Ok(HtmlTemplate(TriggerRunDetailTemplate {
        app_id: app.app_id,
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "events",
        trigger_run_id: run_id,
        fact,
        run,
        lines,
    }))
}

fn logic_words(logic: TriggerLogic) -> &'static str {
    match logic {
        TriggerLogic::And => "all conditions (AND)",
        TriggerLogic::Or => "any condition (OR)",
        _ => "another logic",
    }
}
