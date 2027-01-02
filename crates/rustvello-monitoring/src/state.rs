//! Application state shared across all request handlers.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use rustvello_core::error::{RustvelloError, RustvelloResult};

use crate::{visitor, AppInstance};

/// Shared application state accessible from Axum handlers via `State<AppState>`.
#[derive(Clone)]
pub struct AppState {
    /// By id.
    apps: Arc<BTreeMap<String, AppInstance>>,
    /// The app of a visitor who chose none.
    selected: Arc<str>,
    workflow_histories: Arc<std::sync::Mutex<WorkflowHistoryCache>>,
    run_cache: Arc<crate::runs::RunCache>,
    metrics_cache: Arc<crate::routes::metrics::MetricsCache>,
    read_only: bool,
}

type WorkflowHistoryCache =
    HashMap<(String, String), (std::time::Instant, Arc<WorkflowHistorySnapshot>)>;

pub(crate) struct WorkflowHistorySnapshot {
    pub entries: Vec<crate::histogram::HistogramEntry>,
    pub truncated: bool,
}

impl AppState {
    /// For these apps. A visitor who did not choose another one sees `selected`.
    pub fn new(apps: HashMap<String, AppInstance>, selected: &str) -> RustvelloResult<Self> {
        if !apps.contains_key(selected) {
            return Err(RustvelloError::Configuration {
                message: format!("selected app '{selected}' not found in apps list"),
            });
        }
        Ok(Self {
            workflow_histories: Arc::default(),
            run_cache: Arc::default(),
            metrics_cache: Arc::default(),
            apps: Arc::new(apps.into_iter().collect()),
            selected: selected.into(),
            read_only: false,
        })
    }

    /// Refuse every request that changes data (purge, sweep, run again) and hide the
    /// buttons for it.
    #[must_use]
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Whether this monitor refuses writes.
    pub fn read_only(&self) -> bool {
        self.read_only
    }

    pub(crate) fn run_cache(&self) -> &crate::runs::RunCache {
        &self.run_cache
    }

    pub(crate) fn metrics_cache(&self) -> &crate::routes::metrics::MetricsCache {
        &self.metrics_cache
    }

    pub(crate) fn workflow_history(
        &self,
        app_id: &str,
        workflow_id: &str,
    ) -> Option<Arc<WorkflowHistorySnapshot>> {
        let cache = self.workflow_histories.lock().ok()?;
        let (loaded, snapshot) = cache.get(&(app_id.to_owned(), workflow_id.to_owned()))?;
        (loaded.elapsed() < std::time::Duration::from_secs(2)).then(|| Arc::clone(snapshot))
    }

    pub(crate) fn cache_workflow_history(
        &self,
        app_id: &str,
        workflow_id: &str,
        snapshot: Arc<WorkflowHistorySnapshot>,
    ) {
        let Ok(mut cache) = self.workflow_histories.lock() else {
            return;
        };
        cache.retain(|_, (loaded, _)| loaded.elapsed() < std::time::Duration::from_secs(2));
        if cache.len() >= 10 {
            if let Some(oldest) = cache
                .iter()
                .min_by_key(|(_, (loaded, _))| *loaded)
                .map(|(key, _)| key.clone())
            {
                cache.remove(&oldest);
            }
        }
        cache.insert(
            (app_id.to_owned(), workflow_id.to_owned()),
            (std::time::Instant::now(), snapshot),
        );
    }

    /// The app that the visitor of this request looks at: the one that they chose, as long
    /// as this monitor has it.
    pub fn active_app(&self) -> RustvelloResult<AppInstance> {
        let id = self.active_app_id();
        self.apps
            .get(&id)
            .cloned()
            .ok_or_else(|| RustvelloError::Internal {
                message: format!("this monitor has no app {id}"),
            })
    }

    pub(crate) fn active_app_id(&self) -> String {
        visitor::chosen()
            .filter(|id| self.has_app(id))
            .unwrap_or_else(|| self.selected.to_string())
    }

    pub(crate) fn has_app(&self, app_id: &str) -> bool {
        self.apps.contains_key(app_id)
    }

    /// The ids of all apps, in their order.
    pub fn app_ids(&self) -> RustvelloResult<Vec<String>> {
        Ok(self.apps.keys().cloned().collect())
    }

    /// Every app, by id.
    pub(crate) fn apps(&self) -> impl Iterator<Item = &AppInstance> {
        self.apps.values()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workflow_cache_is_bounded_isolated_and_expires() {
        let state = AppState {
            apps: Arc::default(),
            selected: "".into(),
            workflow_histories: Arc::default(),
            run_cache: Arc::default(),
            metrics_cache: Arc::default(),
            read_only: false,
        };
        let snapshot = Arc::new(WorkflowHistorySnapshot {
            entries: Vec::new(),
            truncated: false,
        });
        state.cache_workflow_history("app-a", "run", Arc::clone(&snapshot));
        assert!(state.workflow_history("app-a", "run").is_some());
        assert!(state.workflow_history("app-b", "run").is_none());
        state
            .workflow_histories
            .lock()
            .unwrap()
            .get_mut(&("app-a".into(), "run".into()))
            .unwrap()
            .0 -= std::time::Duration::from_secs(3);
        assert!(state.workflow_history("app-a", "run").is_none());
        for id in 0..20 {
            state.cache_workflow_history("app-a", &id.to_string(), Arc::clone(&snapshot));
        }
        assert_eq!(state.workflow_histories.lock().unwrap().len(), 10);
    }
}
