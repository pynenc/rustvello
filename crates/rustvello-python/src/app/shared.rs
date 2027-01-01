//! The application behind a Python `Rustvello` object, used by many threads at once.

use std::sync::{Arc, PoisonError, RwLock};

use rustvello::app::RustvelloApp;

/// A call works with the application it found, and holds no lock while the store works.
/// So no thread waits for the call of another one, also not when the store does not
/// answer, or when a third thread registers a task meanwhile.
pub(crate) struct SharedApp(RwLock<Arc<RustvelloApp>>);

impl SharedApp {
    pub(super) fn new(app: RustvelloApp) -> Self {
        Self(RwLock::new(Arc::new(app)))
    }

    pub(crate) fn get(&self) -> Arc<RustvelloApp> {
        Arc::clone(&self.0.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Change the settings or the tasks. Calls on their way go on with the old ones.
    pub(super) fn change<T>(&self, change: impl FnOnce(&mut RustvelloApp) -> T) -> T {
        let mut app = self.0.write().unwrap_or_else(PoisonError::into_inner);
        // Copied only while a call uses it.
        change(Arc::make_mut(&mut app))
    }
}

#[cfg(test)]
mod tests {
    use rustvello_proto::config::AppConfig;

    use super::*;

    #[test]
    fn a_call_on_its_way_holds_up_neither_a_change_nor_another_call() {
        let app = SharedApp::new(RustvelloApp::new(AppConfig::default()));
        let on_its_way = app.get();
        app.change(|app| app.config.dev_mode_force_sync = true);
        assert!(app.get().config.dev_mode_force_sync);
        assert!(!on_its_way.config.dev_mode_force_sync);
    }
}
