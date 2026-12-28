//! The settings of the app as the monitor knows them, in units a person reads, and
//! the storage behind each component.

use askama::Template;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::Router;
use rustvello_proto::config::{
    AppConfig, ArgumentPrintMode, LogFormat, QueueSelectionStrategy, DEFAULT_QUEUE,
};

use crate::health::{health_report, HealthReport};
use crate::runs::overview::length;
use crate::state::AppState;
use crate::util::formatting::cron_to_human;
use crate::util::view_helpers::{get_active_app, AppResult, HtmlTemplate};
use crate::AppInstance;

struct ComponentRow {
    name: &'static str,
    href: &'static str,
    backend: String,
    /// Its own error text when it refused a read.
    error: Option<String>,
}

struct Setting {
    name: &'static str,
    value: String,
    /// Name of the option, to find it in the documentation.
    option: &'static str,
}

struct Group {
    title: &'static str,
    settings: Vec<Setting>,
}

#[derive(Template)]
#[template(path = "settings.html")]
struct SettingsTemplate {
    app_id: String,
    app_ids: Vec<String>,
    nav_path: &'static str,
    components: Vec<ComponentRow>,
    /// The groups at the left and at the right.
    sides: [Vec<Group>; 2],
    read_only: bool,
    tasks: usize,
    version: &'static str,
}

pub fn router() -> Router<AppState> {
    Router::new().route("/", axum::routing::get(settings))
}

async fn settings(State(state): State<AppState>) -> AppResult<impl IntoResponse> {
    let app = get_active_app(&state)?;
    let health = health_report(&app).await;
    Ok(HtmlTemplate(SettingsTemplate {
        app_id: app.app_id.clone(),
        app_ids: state.app_ids().unwrap_or_default(),
        nav_path: "settings",
        components: components(&app, &health),
        sides: sides(groups(&app.config)),
        read_only: state.read_only(),
        tasks: app.task_ids.len(),
        version: env!("CARGO_PKG_VERSION"),
    }))
}

fn components(app: &AppInstance, health: &HealthReport) -> Vec<ComponentRow> {
    let row = |name, href, key: &str, backend: &str| ComponentRow {
        name,
        href,
        backend: backend.to_owned(),
        error: health
            .components
            .get(key)
            .and_then(|component| component.error.clone()),
    };
    let mut rows = vec![
        row("Queues", "/broker", "broker", app.broker.backend_name()),
        row(
            "Orchestrator",
            "/orchestrator",
            "orchestrator",
            app.orchestrator.backend_name(),
        ),
        row(
            "State backend",
            "/state-backend",
            "state_backend",
            app.state_backend.backend_name(),
        ),
        row(
            "Payloads",
            "/payloads",
            "payload_store",
            app.payloads.backend_name(),
        ),
    ];
    if app.trigger_store.is_some() {
        // A trigger store has no name of its own to show.
        rows.push(row("Triggers", "/events", "trigger_store", "–"));
    }
    rows
}

/// `deleted after 7 d`, or `kept for ever`.
pub(crate) fn retention_words(hours: f64) -> String {
    if hours.is_finite() && hours > 0.0 {
        format!("deleted after {}", length(hours * 3600.0))
    } else {
        "kept for ever".to_owned()
    }
}

fn on_off(value: bool) -> String {
    let word = if value { "on" } else { "off" };
    word.to_owned()
}

/// A time in seconds; `zero` when it is 0.
fn seconds(value: f64, zero: &str) -> String {
    if value > 0.0 {
        length(value)
    } else {
        zero.to_owned()
    }
}

fn cron(expression: &str) -> String {
    if expression.trim().is_empty() {
        "off".to_owned()
    } else {
        cron_to_human(expression)
    }
}

fn list(values: &[String], none: &str) -> String {
    if values.is_empty() {
        none.to_owned()
    } else {
        values.join(", ")
    }
}

/// Two columns of about the same height: the components stand above the left one,
/// the facts about the monitor above the right one.
fn sides(groups: Vec<Group>) -> [Vec<Group>; 2] {
    let (left, right) = groups
        .into_iter()
        .partition(|group| ["Workers", "Logs"].contains(&group.title));
    [left, right]
}

fn groups(config: &AppConfig) -> Vec<Group> {
    let set = |name, option, value| Setting {
        name,
        value,
        option,
    };
    vec![
        Group {
            title: "Workers",
            settings: worker_settings(config),
        },
        Group {
            title: "Runs",
            settings: vec![
                set(
                    "Finished runs",
                    "auto_final_invocation_purge_hours",
                    retention_words(config.auto_final_invocation_purge_hours),
                ),
                set(
                    "Runs in the calling process, without a worker",
                    "dev_mode_force_sync",
                    on_off(config.dev_mode_force_sync),
                ),
                set(
                    "Blocking control, for runs that wait for others",
                    "blocking_control",
                    on_off(config.blocking_control),
                ),
                set(
                    "Status kept in memory for",
                    "cached_status_time_seconds",
                    seconds(config.cached_status_time_seconds, "always read again"),
                ),
            ],
        },
        Group {
            title: "Queues",
            settings: vec![
                set(
                    "Queues",
                    "broker_queues",
                    list(&config.broker_queues, DEFAULT_QUEUE),
                ),
                set(
                    "Workers read",
                    "runner_queues",
                    list(&config.runner_queues, "all queues"),
                ),
                set(
                    "Next queue",
                    "queue_selection_strategy",
                    match config.queue_selection_strategy {
                        QueueSelectionStrategy::RoundRobin => "one after the other".to_owned(),
                        QueueSelectionStrategy::Ordered => "in the order above".to_owned(),
                        QueueSelectionStrategy::Random => "at random".to_owned(),
                        other => format!("{other:?}"),
                    },
                ),
                set(
                    "Priority rules",
                    "priority_rules",
                    list(
                        &config
                            .priority_rules
                            .iter()
                            .map(|rule| format!("{} = {}", rule.task_id, rule.priority))
                            .collect::<Vec<_>>(),
                        "none",
                    ),
                ),
            ],
        },
        Group {
            title: "Triggers and shared services",
            settings: service_settings(config),
        },
        Group {
            title: "Logs",
            settings: log_settings(config),
        },
    ]
}

fn worker_settings(config: &AppConfig) -> Vec<Setting> {
    let set = |name, option, value| Setting {
        name,
        value,
        option,
    };
    vec![
        set(
            "Sign of life every",
            "heartbeat_interval_seconds",
            length(config.heartbeat_interval_seconds as f64),
        ),
        set(
            "Counts as dead after",
            "runner_dead_after_seconds",
            format!(
                "{} of silence",
                length(config.runner_dead_after_seconds as f64)
            ),
        ),
        set(
            "A taken run must start within",
            "max_pending_seconds",
            length(config.max_pending_seconds as f64),
        ),
        set(
            "Looks for lost runs every",
            "recovery_check_interval_seconds",
            length(config.recovery_check_interval_seconds as f64),
        ),
        set(
            "Recoveries of one run",
            "max_invocation_recoveries",
            if config.max_invocation_recoveries == 0 {
                "no limit".to_owned()
            } else {
                format!("at most {}", config.max_invocation_recoveries)
            },
        ),
        set(
            "Looks for a cancellation every",
            "cancellation_check_interval_seconds",
            seconds(config.cancellation_check_interval_seconds, "off"),
        ),
        set(
            "Extra slots for runs that others wait for",
            "max_lent_slots",
            match config.max_lent_slots {
                None => "256 with threads, 4 per worker process".to_owned(),
                Some(0) => "none".to_owned(),
                Some(most) => format!("at most {most}"),
            },
        ),
    ]
}

fn service_settings(config: &AppConfig) -> Vec<Setting> {
    let set = |name, option, value| Setting {
        name,
        value,
        option,
    };
    let minutes = |value: f64| seconds(value * 60.0, "0 s");
    vec![
        set(
            "Scheduler",
            "enable_scheduler",
            on_off(config.enable_scheduler),
        ),
        set(
            "Scheduler looks every",
            "scheduler_interval_seconds",
            length(config.scheduler_interval_seconds as f64),
        ),
        set(
            "Shared services, one round in",
            "atomic_service_interval_minutes",
            minutes(config.atomic_service_interval_minutes),
        ),
        set(
            "Pause between two workers",
            "atomic_service_spread_margin_minutes",
            minutes(config.atomic_service_spread_margin_minutes),
        ),
        set(
            "A worker checks its turn every",
            "atomic_service_check_interval_minutes",
            minutes(config.atomic_service_check_interval_minutes),
        ),
        set(
            "Recovers taken runs",
            "recover_pending_cron",
            cron(&config.recover_pending_cron),
        ),
        set(
            "Recovers runs of dead workers",
            "recover_running_cron",
            cron(&config.recover_running_cron),
        ),
    ]
}

fn log_settings(config: &AppConfig) -> Vec<Setting> {
    let set = |name, option, value| Setting {
        name,
        value,
        option,
    };
    vec![
        set("Level", "logging_level", config.logging_level.clone()),
        set(
            "Format",
            "log_format",
            match config.log_format {
                LogFormat::Text => "text".to_owned(),
                LogFormat::Json => "JSON".to_owned(),
                other => format!("{other:?}"),
            },
        ),
        set(
            "Colours",
            "log_use_colors",
            config
                .log_use_colors
                .map_or_else(|| "in a terminal".to_owned(), on_off),
        ),
        set(
            "Short names and ids",
            "compact_log_context",
            on_off(config.compact_log_context),
        ),
        set(
            "Arguments in logs",
            "print_arguments",
            on_off(config.print_arguments),
        ),
        set(
            "Arguments are shown",
            "argument_print_mode",
            match config.argument_print_mode {
                ArgumentPrintMode::Full => "whole".to_owned(),
                ArgumentPrintMode::Keys => "only their names".to_owned(),
                ArgumentPrintMode::Truncated => {
                    format!("cut after {} characters", config.truncate_arguments_length)
                }
                ArgumentPrintMode::Hidden => "not at all".to_owned(),
                other => format!("{other:?}"),
            },
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(config: &AppConfig, option: &str) -> String {
        groups(config)
            .into_iter()
            .flat_map(|group| group.settings)
            .find(|setting| setting.option == option)
            .unwrap_or_else(|| panic!("no {option}"))
            .value
    }

    #[test]
    fn both_sides_are_about_as_long() {
        let [left, right] = sides(groups(&AppConfig::new("shop")));
        let rows = |side: &[Group]| -> usize { side.iter().map(|g| g.settings.len()).sum() };
        // Five components at the left, three facts at the right.
        assert!((rows(&left) + 5).abs_diff(rows(&right) + 3) <= 1);
    }

    #[test]
    fn values_have_readable_units() {
        let mut config = AppConfig::new("shop");
        config.runner_dead_after_seconds = 16;
        config.atomic_service_check_interval_minutes = 0.05;
        config.atomic_service_interval_minutes = 1.0 / 3.0;
        for (option, expected) in [
            ("runner_dead_after_seconds", "16 s of silence"),
            ("heartbeat_interval_seconds", "30 s"),
            ("max_pending_seconds", "5 min"),
            ("atomic_service_check_interval_minutes", "3 s"),
            ("atomic_service_interval_minutes", "20 s"),
            ("auto_final_invocation_purge_hours", "deleted after 7 d"),
            ("recover_running_cron", "every 15 min"),
            ("max_invocation_recoveries", "at most 3"),
            ("runner_queues", "all queues"),
            ("argument_print_mode", "cut after 32 characters"),
        ] {
            assert_eq!(value(&config, option), expected, "{option}");
        }
        config.auto_final_invocation_purge_hours = 0.0;
        config.cancellation_check_interval_seconds = 0.0;
        config.recover_pending_cron = String::new();
        assert_eq!(
            value(&config, "auto_final_invocation_purge_hours"),
            "kept for ever"
        );
        assert_eq!(value(&config, "cancellation_check_interval_seconds"), "off");
        assert_eq!(value(&config, "recover_pending_cron"), "off");
    }
}
