//! Application-level task registration and configuration resolution.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::task::{DynTask, ForeignTask, Task, TaskDefinition, TaskFn, TaskRegistry};
use rustvello_proto::config::{AppConfig, TaskConfig};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::rate::RatePolicy;
use uuid::Uuid;

use crate::task_config::{apply_task_env_overrides, TaskConfigOverride};

/// Owns task definitions and resolves their effective runtime configuration.
///
/// The catalog deliberately knows nothing about brokers, invocation state, or
/// runners. Foreign declarations live here because they are task metadata;
/// whether a task is executable is decided by the language-specific registry
/// installed in a runner.
pub struct TaskCatalog {
    registry: TaskRegistry,
    task_config_overrides: HashMap<String, TaskConfigOverride>,
    task_defaults_override: TaskConfigOverride,
    env_override_cache: Mutex<HashMap<String, Arc<TaskConfigOverride>>>,
}

impl Clone for TaskCatalog {
    fn clone(&self) -> Self {
        Self {
            registry: self.registry.clone(),
            task_config_overrides: self.task_config_overrides.clone(),
            task_defaults_override: self.task_defaults_override.clone(),
            env_override_cache: Mutex::new(
                self.env_override_cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone(),
            ),
        }
    }
}

impl Default for TaskCatalog {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for TaskCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskCatalog")
            .field("tasks", &self.registry.task_ids().len())
            .finish_non_exhaustive()
    }
}

impl TaskCatalog {
    pub fn new() -> Self {
        Self {
            registry: TaskRegistry::new(),
            task_config_overrides: HashMap::new(),
            task_defaults_override: TaskConfigOverride::default(),
            env_override_cache: Mutex::new(HashMap::new()),
        }
    }

    pub fn from_registry(registry: TaskRegistry) -> Self {
        Self {
            registry,
            task_config_overrides: HashMap::new(),
            task_defaults_override: TaskConfigOverride::default(),
            env_override_cache: Mutex::new(HashMap::new()),
        }
    }

    pub fn registry(&self) -> &TaskRegistry {
        &self.registry
    }

    pub fn registry_mut(&mut self) -> &mut TaskRegistry {
        &mut self.registry
    }

    pub fn into_registry(self) -> TaskRegistry {
        self.registry
    }

    pub fn register_task(
        &mut self,
        task_id: TaskId,
        config: TaskConfig,
        func: TaskFn,
    ) -> RustvelloResult<()> {
        self.registry
            .register(TaskDefinition::new(task_id, config, func))
    }

    pub fn register_foreign_task(
        &mut self,
        task_id: TaskId,
        config: TaskConfig,
    ) -> RustvelloResult<()> {
        self.registry.register_task_proxy(task_id, config)
    }

    pub fn register<T: Task>(&mut self, task: T) -> RustvelloResult<()> {
        self.registry.register_typed(task)
    }

    pub fn register_foreign<F: ForeignTask>(&mut self, task: F) -> RustvelloResult<()> {
        self.registry.register_foreign(task)
    }

    pub fn get(&self, task_id: &TaskId) -> Option<Arc<dyn DynTask>> {
        self.registry.get_dyn(task_id)
    }

    pub fn contains(&self, task_id: &TaskId) -> bool {
        self.registry.contains(task_id)
    }

    /// The same in every process that knows the same tasks.
    pub(crate) fn fingerprint(&self) -> Uuid {
        let mut tasks: Vec<String> = self
            .registry
            .task_ids()
            .into_iter()
            .map(ToString::to_string)
            .collect();
        tasks.sort_unstable();
        Uuid::new_v5(&Uuid::NAMESPACE_OID, tasks.join("\n").as_bytes())
    }

    pub fn set_config_overrides(
        &mut self,
        overrides: HashMap<String, TaskConfigOverride>,
        defaults: TaskConfigOverride,
    ) {
        self.task_config_overrides = overrides;
        self.task_defaults_override = defaults;
        self.env_override_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    pub fn resolve_config(
        &self,
        app_config: &AppConfig,
        task_id: &TaskId,
        base: &TaskConfig,
    ) -> TaskConfig {
        let mut config = base.clone();
        self.task_defaults_override.apply_to(&mut config);

        if let Some(per_task) = self.task_config_overrides.get(task_id.name()) {
            per_task.apply_to(&mut config);
        }

        self.get_or_load_env_override(task_id.name())
            .apply_to(&mut config);

        config.priority = app_config
            .priority_rules
            .iter()
            .filter(|rule| {
                glob::Pattern::new(&rule.task_id)
                    .is_ok_and(|pattern| pattern.matches(&task_id.to_string()))
            })
            .map(|rule| rule.priority)
            .max_by(f64::total_cmp)
            .unwrap_or(config.priority);

        config
    }

    pub fn routing_for(&self, app_config: &AppConfig, task_id: &TaskId) -> Option<(String, f64)> {
        self.get(task_id).map(|task| {
            let config = self.resolve_config(app_config, task_id, task.config());
            (config.queue, config.priority)
        })
    }

    /// Recoveries allowed for an invocation of `task_id` after its worker
    /// died, or `None` for no limit.
    ///
    /// The task's `max_recoveries` (with TOML and environment overrides)
    /// wins, also for a task this runner only declares (a foreign task);
    /// otherwise the app's `max_invocation_recoveries` applies, where `0`
    /// means no limit. A task unknown here still gets its TOML and
    /// environment overrides, then the app value.
    pub fn recovery_limit(&self, app_config: &AppConfig, task_id: &TaskId) -> Option<u32> {
        let config = match self.get(task_id) {
            Some(task) => self.resolve_config(app_config, task_id, task.config()),
            None => self.resolve_config(app_config, task_id, &TaskConfig::default()),
        };
        match config.max_recoveries {
            Some(limit) => Some(limit),
            None if app_config.max_invocation_recoveries == 0 => None,
            None => Some(app_config.max_invocation_recoveries),
        }
    }

    /// The registered tasks that have a rate limit, with TOML and environment
    /// overrides, by task id.
    ///
    /// Called once when a runner starts, which must not go on after an error: a
    /// bad value in TOML or the environment is not applied, so the task would run
    /// without the limit somebody asked for. Later the resolved config is enough
    /// ([`TaskConfig::rate_policy`]).
    pub fn rate_limits(
        &self,
        app_config: &AppConfig,
    ) -> RustvelloResult<Vec<(TaskId, RatePolicy)>> {
        let refused = |message: String| RustvelloError::Configuration { message };
        if let Some(error) = self.task_defaults_override.rate_errors.first() {
            return Err(refused(format!("[task_defaults]: {error}")));
        }
        let mut limits = Vec::new();
        for task_id in self.registry.task_ids() {
            let Some(task) = self.get(task_id) else {
                continue;
            };
            let name = task_id.name();
            let per_task = self.task_config_overrides.get(name);
            if let Some(error) = per_task.and_then(|o| o.rate_errors.first()) {
                return Err(refused(format!("[tasks.{name}]: {error}")));
            }
            if let Some(error) = self.get_or_load_env_override(name).rate_errors.first() {
                return Err(refused(format!("{}*: {error}", env_prefix(name))));
            }
            let policy = self
                .resolve_config(app_config, task_id, task.config())
                .rate_policy()
                .map_err(|error| refused(format!("task {task_id}: {error}")))?;
            limits.extend(policy.map(|policy| (task_id.clone(), policy)));
        }
        limits.sort_by_cached_key(|(task_id, _)| task_id.to_string());
        Ok(limits)
    }

    pub fn all_routing(&self, app_config: &AppConfig) -> HashMap<TaskId, (String, f64)> {
        self.registry
            .task_ids()
            .into_iter()
            .filter_map(|task_id| {
                self.routing_for(app_config, task_id)
                    .map(|route| (task_id.clone(), route))
            })
            .collect()
    }

    fn get_or_load_env_override(&self, task_name: &str) -> Arc<TaskConfigOverride> {
        let mut cache = self
            .env_override_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(cached) = cache.get(task_name) {
            return Arc::clone(cached);
        }

        let env_prefix = env_prefix(task_name);
        let mut config = TaskConfig::default();
        let base = TaskConfig::default();
        apply_task_env_overrides(&env_prefix, &mut config);
        let mut env_override = TaskConfigOverride {
            queue: (config.queue != base.queue).then_some(config.queue),
            priority: (config.priority != base.priority).then_some(config.priority),
            max_retries: (config.max_retries != base.max_retries).then_some(config.max_retries),
            concurrency_control: (config.concurrency_control != base.concurrency_control)
                .then_some(config.concurrency_control),
            running_concurrency: (config.running_concurrency != base.running_concurrency)
                .then_some(config.running_concurrency),
            key_arguments: None,
            retry_for_errors: None,
            is_workflow_task: (config.is_workflow_task != base.is_workflow_task)
                .then_some(config.is_workflow_task),
            blocking: (config.blocking != base.blocking).then_some(config.blocking),
            retry_delay_ms: (config.retry_delay_ms != base.retry_delay_ms)
                .then_some(config.retry_delay_ms),
            retry_max_delay_ms: (config.retry_max_delay_ms != base.retry_max_delay_ms)
                .then_some(config.retry_max_delay_ms),
            retry_backoff: (config.retry_backoff != base.retry_backoff)
                .then_some(config.retry_backoff),
            retry_jitter: (config.retry_jitter != base.retry_jitter).then_some(config.retry_jitter),
            timeout_ms: (config.timeout_ms != base.timeout_ms).then_some(config.timeout_ms),
            retry_on_timeout: (config.retry_on_timeout != base.retry_on_timeout)
                .then_some(config.retry_on_timeout),
            timeout_grace_ms: (config.timeout_grace_ms != base.timeout_grace_ms)
                .then_some(config.timeout_grace_ms),
            max_recoveries: (config.max_recoveries != base.max_recoveries)
                .then_some(config.max_recoveries),
            on_concurrency_limit: (config.on_concurrency_limit != base.on_concurrency_limit)
                .then_some(config.on_concurrency_limit),
            ..Default::default()
        };
        // Read as an override, not as a changed config: an empty value removes the
        // limit, which a comparison with the default config would not see.
        env_override.read_rate_options(|name| {
            std::env::var(format!("{env_prefix}{}", name.to_uppercase())).ok()
        });
        let env_override = Arc::new(env_override);
        cache.insert(task_name.to_owned(), Arc::clone(&env_override));
        env_override
    }
}

/// Start of the environment variables that override the options of one task.
fn env_prefix(task_name: &str) -> String {
    format!("RUSTVELLO__TASK__{}__", task_name.to_uppercase())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_proto::identifiers::TaskLanguage;

    fn app(max_invocation_recoveries: u32) -> AppConfig {
        let mut config = AppConfig::default();
        config.max_invocation_recoveries = max_invocation_recoveries;
        config
    }

    #[test]
    fn recovery_limit_prefers_the_task_value() {
        let mut catalog = TaskCatalog::new();
        let mut config = TaskConfig::default();
        config.max_recoveries = Some(0);
        let task_id = TaskId::new("jobs", "charge");
        catalog
            .register_task(
                task_id.clone(),
                config,
                Arc::new(|_args: String| Ok("1".to_owned())),
            )
            .unwrap();
        assert_eq!(catalog.recovery_limit(&app(3), &task_id), Some(0));
        assert_eq!(catalog.recovery_limit(&app(0), &task_id), Some(0));
    }

    #[test]
    fn recovery_limit_reads_foreign_task_declarations() {
        let mut catalog = TaskCatalog::new();
        let mut config = TaskConfig::default();
        config.max_recoveries = Some(2);
        let task_id = TaskId::try_for_language(TaskLanguage::Python, "jobs", "py_charge").unwrap();
        catalog
            .register_foreign_task(task_id.clone(), config)
            .unwrap();
        assert_eq!(catalog.recovery_limit(&app(7), &task_id), Some(2));
    }

    #[test]
    fn recovery_limit_falls_back_to_the_app_value() {
        let catalog = TaskCatalog::new();
        let unknown = TaskId::new("jobs", "unknown");
        assert_eq!(catalog.recovery_limit(&app(3), &unknown), Some(3));
        assert_eq!(catalog.recovery_limit(&app(0), &unknown), None);
    }

    #[test]
    fn recovery_limit_applies_overrides_to_unknown_tasks() {
        let mut catalog = TaskCatalog::new();
        let mut overrides = HashMap::new();
        overrides.insert(
            "unknown_elsewhere".to_owned(),
            TaskConfigOverride {
                max_recoveries: Some(Some(1)),
                ..Default::default()
            },
        );
        catalog.set_config_overrides(overrides, TaskConfigOverride::default());
        let task_id = TaskId::new("jobs", "unknown_elsewhere");
        assert_eq!(catalog.recovery_limit(&app(5), &task_id), Some(1));
    }

    /// A catalog with one task that has the limit `10/m` in code.
    fn limited(name: &str) -> (TaskCatalog, TaskId) {
        let mut catalog = TaskCatalog::new();
        let mut config = TaskConfig::default();
        config.rate_limit = Some("10/m".parse().unwrap());
        let task_id = TaskId::new("rates", name);
        catalog
            .register_task(
                task_id.clone(),
                config,
                Arc::new(|_args: String| Ok("1".to_owned())),
            )
            .unwrap();
        (catalog, task_id)
    }

    fn limit_texts(catalog: &TaskCatalog) -> Vec<String> {
        let limits = catalog.rate_limits(&AppConfig::default()).unwrap();
        limits
            .iter()
            .map(|(_, policy)| policy.limit().to_string())
            .collect()
    }

    /// Environment variables of one test; its task name is used by no other test.
    struct Env(Vec<String>);

    impl Env {
        fn set(task: &str, values: &[(&str, &str)]) -> Self {
            let names = values.iter().map(|(option, value)| {
                let name = format!("{}{option}", env_prefix(task));
                std::env::set_var(&name, value);
                name
            });
            Self(names.collect())
        }
    }

    impl Drop for Env {
        fn drop(&mut self) {
            for name in &self.0 {
                std::env::remove_var(name);
            }
        }
    }

    #[test]
    fn toml_changes_and_removes_a_rate_limit() {
        for (text, expected) in [("5/h", vec!["5/h"]), ("", vec![])] {
            let (mut catalog, task_id) = limited("toml_rate");
            assert_eq!(limit_texts(&catalog), ["10/m"]);
            let mut per_task = TaskConfigOverride::default();
            per_task.read_rate_options(|name| (name == "rate_limit").then(|| text.to_owned()));
            let overrides = HashMap::from([(task_id.name().to_owned(), per_task)]);
            catalog.set_config_overrides(overrides, TaskConfigOverride::default());
            assert_eq!(limit_texts(&catalog), expected);
        }
    }

    #[test]
    fn the_environment_overrides_an_option_of_one_task() {
        let _env = Env::set("env_retries", &[("MAX_RETRIES", "7")]);
        let catalog = TaskCatalog::new();
        let base = TaskConfig::default();
        for (name, retries) in [("env_retries", 7), ("env_no_retries", base.max_retries)] {
            let task_id = TaskId::new("jobs", name);
            let resolved = catalog.resolve_config(&AppConfig::default(), &task_id, &base);
            assert_eq!(resolved.max_retries, retries, "{name}");
        }
    }

    #[test]
    fn the_environment_sets_all_rate_options() {
        let (catalog, _) = limited("env_rate_set");
        let _env = Env::set(
            "env_rate_set",
            &[("RATE_LIMIT", "100/s"), ("RATE_LIMIT_BURST", "7")],
        );
        let limits = catalog.rate_limits(&AppConfig::default()).unwrap();
        assert_eq!(limits[0].1.limit().to_string(), "100/s");
        assert_eq!(limits[0].1.burst(), 7);
    }

    #[test]
    fn an_empty_environment_value_removes_the_rate_limit() {
        let (catalog, _) = limited("env_rate_removed");
        let _env = Env::set("env_rate_removed", &[("RATE_LIMIT", "")]);
        assert!(limit_texts(&catalog).is_empty());
    }

    #[test]
    fn a_bad_rate_option_is_an_error_that_names_its_place() {
        let (catalog, _) = limited("env_rate_bad");
        let _env = Env::set("env_rate_bad", &[("RATE_LIMIT", "0/m")]);
        let error = catalog.rate_limits(&AppConfig::default()).unwrap_err();
        let error = error.to_string();
        assert!(error.contains("RUSTVELLO__TASK__ENV_RATE_BAD__"), "{error}");
        assert!(error.contains("0/m"), "{error}");

        // Valid alone, but "keys" needs key_arguments.
        let (catalog, _) = limited("env_rate_keys");
        let _env = Env::set("env_rate_keys", &[("RATE_LIMIT_BY", "keys")]);
        let error = catalog.rate_limits(&AppConfig::default()).unwrap_err();
        assert!(error.to_string().contains("key_arguments"), "{error}");

        let (mut catalog, _) = limited("defaults_rate_bad");
        let mut defaults = TaskConfigOverride::default();
        defaults.read_rate_options(|name| (name == "rate_limit_burst").then(|| "0".to_owned()));
        catalog.set_config_overrides(HashMap::new(), defaults);
        let error = catalog.rate_limits(&AppConfig::default()).unwrap_err();
        assert!(error.to_string().contains("[task_defaults]"), "{error}");
    }
}
