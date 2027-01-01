//! Route modules for the monitoring dashboard.

pub mod api;
pub mod atomic_service;
pub mod broker;
pub mod calls;
pub mod events;
pub mod family_tree;
pub mod home;
pub mod invocations;
pub mod log_explorer;
pub mod metrics;
pub mod orchestrator;
pub mod payloads;
pub mod rate_limits;
pub mod run_list;
pub mod run_page;
mod run_panel;
pub mod runners;
pub mod settings;
pub mod state_backend;
pub mod store;
pub mod tasks;
pub mod timeline;
pub mod trigger_runs;
pub mod workflows;

use axum::Router;

use crate::state::AppState;

/// Compose all sub-routers into the main application router.
pub fn router() -> Router<AppState> {
    Router::new()
        .merge(home::router())
        .merge(metrics::router())
        .nest("/api", api::router())
        .nest("/broker", broker::router())
        .nest("/orchestrator", orchestrator::router())
        .nest("/atomic-service", atomic_service::router())
        .nest("/state-backend", state_backend::router())
        .nest("/store", store::router())
        .nest("/payloads", payloads::router())
        .nest("/settings", settings::router())
        .nest("/rate-limits", rate_limits::router())
        .nest("/tasks", tasks::router())
        .nest("/runners", runners::router())
        .nest(
            "/invocations",
            invocations::router().merge(run_list::router()),
        )
        .nest("/calls", calls::router())
        .nest("/workflows", workflows::router())
        .nest("/events", events::router())
        .nest("/trigger-runs", trigger_runs::router())
        .nest("/log-explorer", log_explorer::router())
}
