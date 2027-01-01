//! Per-component health report shared by `/health`, the Python `App.health()`
//! helper and the `rustvello.doctor` command.
//!
//! Every check is a real read, so a backend that rejects the monitor's credentials
//! fails here with the backend's own error text instead of a silent "0 runners"
//! dashboard. Probes ask all the time: each component is asked for one key, all of them
//! at once, and one that does not answer in time counts as away.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::future::Future;
use std::time::Duration;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::page::{ActiveRunnerFilter, PageSize};
use serde::Serialize;

use crate::AppInstance;

/// How long a probe waits for the components.
const PROBE_PATIENCE: Duration = Duration::from_secs(2);
/// The same when a monitor starts, or a person asks: the first connection to a store,
/// or a keeper that takes over, may need longer.
const START_PATIENCE: Duration = Duration::from_secs(30);

/// The answer of a store, or why there is none after `limit`.
pub(crate) async fn within<T>(
    limit: Duration,
    answer: impl Future<Output = RustvelloResult<T>>,
) -> Result<T, String> {
    match tokio::time::timeout(limit, answer).await {
        Ok(answer) => answer.map_err(|error| error.to_string()),
        Err(_) => Err(format!("no answer in {} s", limit.as_secs_f64())),
    }
}

/// Health of one backend component.
#[derive(Debug, Clone, Serialize)]
pub struct ComponentHealth {
    /// `"ok"` or `"error"`.
    pub status: &'static str,
    /// Backend implementation name, for example `MongoDB 3.6` or `SQLite`.
    pub implementation: String,
    /// The backend's own error text when the check failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl ComponentHealth {
    fn ok(implementation: impl Into<String>) -> Self {
        Self {
            status: "ok",
            implementation: implementation.into(),
            error: None,
        }
    }

    fn error(implementation: impl Into<String>, error: impl Display) -> Self {
        Self {
            status: "error",
            implementation: implementation.into(),
            error: Some(error.to_string()),
        }
    }

    fn from_result<T>(implementation: &str, result: &Result<T, String>) -> Self {
        match result {
            Ok(_) => Self::ok(implementation),
            Err(error) => Self::error(implementation, error),
        }
    }

    pub fn is_ok(&self) -> bool {
        self.status == "ok"
    }
}

/// Active runners as seen through orchestrator heartbeats.
#[derive(Debug, Clone, Serialize)]
pub struct RunnerSummary {
    /// Runners with a heartbeat younger than `dead_after_seconds`, not the workers
    /// inside them.
    pub active: usize,
    /// Heartbeat age after which a runner counts as dead.
    pub dead_after_seconds: u64,
}

/// How long finished invocations are kept (`auto_final_invocation_purge_hours`).
#[derive(Debug, Clone, Serialize)]
pub struct Retention {
    /// Hours after which finished invocations are purged; `0` keeps them.
    pub purge_hours: f64,
    /// `"after 168 h"`, or `"off"` when finished invocations are kept forever.
    pub purge: String,
}

impl Retention {
    pub fn from_config(config: &rustvello_proto::config::AppConfig) -> Self {
        let hours = config.auto_final_invocation_purge_hours;
        let purge = if hours.is_finite() && hours > 0.0 {
            format!("after {hours} h")
        } else {
            "off".to_owned()
        };
        Self {
            purge_hours: hours,
            purge,
        }
    }
}

/// The whole report; `status` is `"ok"` only when every component answered.
#[derive(Debug, Clone, Serialize)]
pub struct HealthReport {
    pub status: &'static str,
    pub app_id: String,
    pub components: BTreeMap<&'static str, ComponentHealth>,
    pub runners: RunnerSummary,
    /// Queued invocations per declared broker queue. Only in [`full_health_report`]: a
    /// store counts them one by one, and a probe must not wait for that.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub queues: BTreeMap<String, usize>,
    /// How long finished invocations are kept.
    pub retention: Retention,
    /// Human-readable problems: component errors first, then warnings such as
    /// "no active runners".
    pub problems: Vec<String>,
}

impl HealthReport {
    /// Every component answered. Having no runners is a warning, not an error.
    pub fn is_ok(&self) -> bool {
        self.status == "ok"
    }

    /// `is_ok()` and at least one runner is alive.
    pub fn is_serving(&self) -> bool {
        self.is_ok() && self.runners.active > 0
    }

    /// Write down how a component is. A second look at one wins only with an error.
    fn add(&mut self, component: &'static str, health: ComponentHealth) {
        let known = self.components.get(component);
        if let Some(error) = &health.error {
            if known.is_none_or(ComponentHealth::is_ok) {
                self.problems.push(format!("{component}: {error}"));
            }
            self.status = "error";
        } else if known.is_some() {
            return;
        }
        self.components.insert(component, health);
    }
}

/// Ask every component of `app` for one key, and how many runners are alive.
pub async fn health_report(app: &AppInstance) -> HealthReport {
    report(app, PROBE_PATIENCE).await
}

/// [`health_report`] with the length of every queue, and with more patience: for the
/// start of a monitor, `App.health()` and `rustvello.doctor`.
pub async fn full_health_report(app: &AppInstance) -> HealthReport {
    let mut report = report(app, START_PATIENCE).await;
    for queue in &app.config.broker_queues {
        let count = app
            .broker
            .count_invocations_in_queues(std::slice::from_ref(queue), None);
        match within(START_PATIENCE, count).await {
            Ok(depth) => {
                report.queues.insert(queue.clone(), depth);
            }
            Err(error) => {
                let name = app.broker.backend_name();
                report.add("broker", ComponentHealth::error(name, error));
                break;
            }
        }
    }
    report
}

/// Runners with a recent heartbeat, without the workers inside them.
pub(crate) async fn count_runners(
    orchestrator: &dyn InvocationControlBackend,
    dead_after_seconds: u64,
) -> RustvelloResult<usize> {
    if let Some(count) = orchestrator
        .count_active_runners(dead_after_seconds)
        .await?
    {
        return Ok(count);
    }
    let filter = ActiveRunnerFilter {
        seen_within: Duration::from_secs(dead_after_seconds),
        can_run_atomic_service: Some(true),
    };
    let page = orchestrator
        .list_active_runners(&filter, None, PageSize::MAX)
        .await?;
    Ok(page.items.len())
}

async fn report(app: &AppInstance, patience: Duration) -> HealthReport {
    let dead_after_seconds = app.config.runner_dead_after_seconds;
    let count = count_runners(app.orchestrator.as_ref(), dead_after_seconds);
    let (broker, orchestrator, runners, state, payloads, triggers) = tokio::join!(
        within(patience, app.broker.ping()),
        within(patience, app.orchestrator.ping()),
        within(patience, count),
        within(patience, app.state_backend.ping()),
        // A digest that does not exist: a real read that finds nothing.
        within(patience, app.payloads.meta("health-check")),
        async {
            match &app.trigger_store {
                Some(store) => Some(within(patience, store.ping()).await),
                None => None,
            }
        },
    );

    let mut report = HealthReport {
        status: "ok",
        app_id: app.app_id.clone(),
        components: BTreeMap::new(),
        runners: RunnerSummary {
            active: runners.as_ref().map_or(0, |active| *active),
            dead_after_seconds,
        },
        queues: BTreeMap::new(),
        retention: Retention::from_config(&app.config),
        problems: Vec::new(),
    };
    let known = ComponentHealth::from_result(app.broker.backend_name(), &broker);
    report.add("broker", known);
    let answers = orchestrator.and(runners);
    let known = ComponentHealth::from_result(app.orchestrator.backend_name(), &answers);
    report.add("orchestrator", known);
    let known = ComponentHealth::from_result(app.state_backend.backend_name(), &state);
    report.add("state_backend", known);
    let known = ComponentHealth::from_result(app.payloads.backend_name(), &payloads);
    report.add("payload_store", known);
    if let Some(triggers) = triggers {
        let known = ComponentHealth::from_result("Trigger store", &triggers);
        report.add("trigger_store", known);
    }
    if report.is_ok() && report.runners.active == 0 {
        report.problems.push(format!(
            "no active runners (no heartbeat in the last {dead_after_seconds}s)"
        ));
    }
    report
}
