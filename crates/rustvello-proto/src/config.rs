use cistell_core::Config;
use serde::{Deserialize, Serialize};

use crate::rate::{RateLimit, RateLimitBy, RateLimitError, RatePolicy};
use crate::status::ConcurrencyControlType;

pub const DEFAULT_QUEUE: &str = "default";
pub const MIN_PRIORITY: f64 = -100.0;
pub const MAX_PRIORITY: f64 = 100.0;
pub const DEFAULT_PRIORITY: f64 = 0.0;

/// Broker priority override matched against a task ID with shell-style wildcards.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BrokerPriorityRule {
    pub task_id: String,
    pub priority: f64,
}

impl std::str::FromStr for BrokerPriorityRule {
    type Err = ConfigParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (task_id, priority) = value.rsplit_once('=').ok_or_else(|| {
            ConfigParseError(format!(
                "invalid broker priority rule {value:?}; expected task-pattern=priority"
            ))
        })?;
        let priority = priority
            .parse::<f64>()
            .map_err(|_| ConfigParseError(format!("invalid priority in broker rule {value:?}")))?;
        if task_id.is_empty()
            || !priority.is_finite()
            || !(MIN_PRIORITY..=MAX_PRIORITY).contains(&priority)
        {
            return Err(ConfigParseError(format!(
                "invalid broker priority rule {value:?}; priority must be between {MIN_PRIORITY} and {MAX_PRIORITY}"
            )));
        }
        Ok(Self {
            task_id: task_id.to_owned(),
            priority,
        })
    }
}

/// Error type for parsing config enum variants from strings.
#[derive(Debug)]
pub struct ConfigParseError(pub String);

impl std::fmt::Display for ConfigParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ConfigParseError {}

/// Log output format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[derive(Default)]
pub enum LogFormat {
    /// Human-readable text with optional ANSI colors.
    #[default]
    Text,
    /// Structured JSON (one object per line).
    Json,
}

impl std::str::FromStr for LogFormat {
    type Err = ConfigParseError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            _ => Err(ConfigParseError(format!("invalid LogFormat: {s}"))),
        }
    }
}

/// Controls how task arguments are displayed in logs and monitoring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[derive(Default)]
pub enum ArgumentPrintMode {
    /// Show complete argument values.
    Full,
    /// Show only argument names (keys).
    Keys,
    /// Show truncated argument values (up to `truncate_arguments_length`).
    #[default]
    Truncated,
    /// Hide all argument values.
    Hidden,
}

/// Strategy used by runners when consuming multiple logical queues.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[derive(Default)]
pub enum QueueSelectionStrategy {
    #[default]
    RoundRobin,
    Ordered,
    Random,
}

impl std::str::FromStr for QueueSelectionStrategy {
    type Err = ConfigParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "round_robin" => Ok(Self::RoundRobin),
            "ordered" => Ok(Self::Ordered),
            "random" => Ok(Self::Random),
            _ => Err(ConfigParseError(format!(
                "invalid QueueSelectionStrategy: {value}"
            ))),
        }
    }
}

impl std::str::FromStr for ArgumentPrintMode {
    type Err = ConfigParseError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "full" => Ok(Self::Full),
            "keys" => Ok(Self::Keys),
            "truncated" => Ok(Self::Truncated),
            "hidden" => Ok(Self::Hidden),
            _ => Err(ConfigParseError(format!("invalid ArgumentPrintMode: {s}"))),
        }
    }
}

/// Randomization applied to the exponential retry delay.
///
/// `d` is the capped exponential delay `min(max, initial * multiplier^n)`.
/// The default is [`RetryJitter::Equal`]: it keeps a floor of half the
/// computed delay (so a configured delay is never collapsed to zero) while
/// still spreading simultaneous retries of many failed invocations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RetryJitter {
    /// Exactly `d` (deterministic; useful for tests).
    None,
    /// Uniform in `[0, d]` ("full jitter").
    Full,
    /// `d / 2` plus uniform in `[0, d / 2]` ("equal jitter").
    #[default]
    Equal,
}

impl std::str::FromStr for RetryJitter {
    type Err = ConfigParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "full" => Ok(Self::Full),
            "equal" => Ok(Self::Equal),
            _ => Err(ConfigParseError(format!(
                "invalid RetryJitter: {value}; expected none, full or equal"
            ))),
        }
    }
}

impl std::fmt::Display for RetryJitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::None => "none",
            Self::Full => "full",
            Self::Equal => "equal",
        })
    }
}

/// What a run does when the task's concurrency limit refuses it.
///
/// The limit counts the task's own `PENDING` and `RUNNING` runs (per
/// concurrency key when `concurrency_control` is `Argument`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OnConcurrencyLimit {
    /// Drop the run: it ends as `ConcurrencyControlledFinal`.
    #[default]
    Skip,
    /// Park the run (`ConcurrencyControlled`) and queue it again, in arrival
    /// order, when a run of the same key frees its place.
    Wait,
}

impl std::str::FromStr for OnConcurrencyLimit {
    type Err = ConfigParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "skip" => Ok(Self::Skip),
            "wait" => Ok(Self::Wait),
            _ => Err(ConfigParseError(format!(
                "invalid OnConcurrencyLimit: {value}; expected skip or wait"
            ))),
        }
    }
}

impl std::fmt::Display for OnConcurrencyLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Skip => "skip",
            Self::Wait => "wait",
        })
    }
}

/// Error type recorded when an attempt exceeds its execution deadline.
pub const TASK_TIMEOUT_ERROR: &str = "TaskTimeoutError";

/// Default grace period after the execution deadline (10 seconds).
pub const DEFAULT_TIMEOUT_GRACE_MS: u64 = 10_000;

/// Default cap of the exponential retry delay (5 minutes).
pub const DEFAULT_RETRY_MAX_DELAY_MS: u64 = 300_000;

/// Default growth factor of the retry delay between attempts.
pub const DEFAULT_RETRY_BACKOFF: f64 = 2.0;

fn default_retry_max_delay_ms() -> u64 {
    DEFAULT_RETRY_MAX_DELAY_MS
}

fn default_retry_backoff() -> f64 {
    DEFAULT_RETRY_BACKOFF
}

fn default_timeout_grace_ms() -> u64 {
    DEFAULT_TIMEOUT_GRACE_MS
}

fn default_true() -> bool {
    true
}

/// Per-task configuration options.
///
/// Mirrors pynenc's `ConfigTask` with settings for retries, concurrency,
/// and execution behavior.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TaskConfig {
    /// Logical broker queue used for this task.
    pub queue: String,
    /// Broker priority within the task queue. Higher values run first.
    pub priority: f64,
    /// Maximum number of retry attempts (0 = no retries)
    pub max_retries: u32,
    /// Error type names that trigger a retry, matched exactly against the
    /// error's type (and, for a Python exception, its parent classes).
    /// Empty means every error retries while `max_retries` allows.
    pub retry_for_errors: Vec<String>,
    /// Concurrency control strategy for running invocations
    pub concurrency_control: ConcurrencyControlType,
    /// Maximum number of concurrent invocations (when using Task concurrency)
    pub running_concurrency: Option<u32>,
    /// Whether to cache results for identical arguments
    pub cache_results: bool,
    /// Parameter names used as concurrency keys (when using Task concurrency)
    pub key_arguments: Vec<String>,
    /// Argument names to exclude from cache key computation
    pub disable_cache_args: Vec<String>,
    /// Raise an error when a call with matching key args but different
    /// non-key args is registered (prevents silent overwrites)
    pub on_diff_non_key_args_raise: bool,
    /// Batch size for `parallelize()` — how many calls to submit at once
    pub parallel_batch_size: usize,
    /// Whether this task explicitly defines a workflow or sub-workflow root.
    #[serde(default, alias = "force_new_workflow")]
    pub is_workflow_task: bool,
    /// Whether to run this task on a blocking thread (`tokio::task::spawn_blocking`).
    /// Use for CPU-bound or synchronous I/O tasks that could starve the async executor.
    pub blocking: bool,
    /// Delay before the first retry, in milliseconds. `0` (default) routes
    /// the retry immediately, exactly as before retry backoff existed.
    #[serde(default)]
    pub retry_delay_ms: u64,
    /// Upper bound of the retry delay before jitter, in milliseconds.
    #[serde(default = "default_retry_max_delay_ms")]
    pub retry_max_delay_ms: u64,
    /// Growth factor applied per retry: `retry_delay_ms * retry_backoff^n`.
    /// Values below 1.0 (or non-finite) are treated as 1.0.
    #[serde(default = "default_retry_backoff")]
    pub retry_backoff: f64,
    /// Randomization of the computed delay.
    #[serde(default)]
    pub retry_jitter: RetryJitter,
    /// Execution deadline of one attempt, in milliseconds. `None` (default)
    /// means no deadline. At the deadline the timeout is raised inside the
    /// body; see `timeout_grace_ms` for what happens if it keeps running.
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Whether a timed-out attempt may be retried (subject to `max_retries`
    /// and `retry_for_errors`). `false` makes a timeout terminal.
    #[serde(default = "default_true")]
    pub retry_on_timeout: bool,
    /// How long a body may keep running after the timeout was raised inside
    /// it, in milliseconds (default 10 000). A body still running then is
    /// abandoned (thread), dropped (async) or killed (worker process), and the
    /// attempt fails with [`TASK_TIMEOUT_ERROR`]. `0` abandons it at once.
    #[serde(default = "default_timeout_grace_ms")]
    pub timeout_grace_ms: u64,
    /// How many times an invocation of this task may be recovered after its
    /// worker died, replacing the app's `max_invocation_recoveries`. `Some(0)`
    /// never recovers: the run fails with `RecoveryLimitExceeded`, so the body
    /// runs at most once. `None` (default) uses the app value.
    #[serde(default)]
    pub max_recoveries: Option<u32>,
    /// What a run refused by the concurrency limit does: [`OnConcurrencyLimit::Skip`]
    /// (default) drops it as `ConcurrencyControlledFinal`;
    /// [`OnConcurrencyLimit::Wait`] parks it until a place frees up.
    #[serde(default)]
    pub on_concurrency_limit: OnConcurrencyLimit,
    /// Most starts per period, counted over all workers, for example `10/m`.
    /// A run over the limit waits without a worker. `None` (default): no limit.
    #[serde(default)]
    pub rate_limit: Option<RateLimit>,
    /// Whether the task has one limit, or one per value of `key_arguments`.
    /// Has no effect without `rate_limit`.
    #[serde(default)]
    pub rate_limit_by: RateLimitBy,
    /// Starts allowed at once after a quiet time, 1 to 1000. `None` (default):
    /// one second's worth, at least 1. Has no effect without `rate_limit`.
    #[serde(default)]
    pub rate_limit_burst: Option<u32>,
}

impl TaskConfig {
    /// The checked rate limit; `Ok(None)` when the task has none.
    ///
    /// The three options are checked together here and nowhere else. Call it on
    /// the resolved config (after TOML and environment overrides), when the task
    /// is registered and when a runner starts.
    pub fn rate_policy(&self) -> Result<Option<RatePolicy>, RateLimitError> {
        let Some(limit) = self.rate_limit else {
            return Ok(None);
        };
        if self.rate_limit_by == RateLimitBy::Keys {
            if self.key_arguments.is_empty() {
                return Err(RateLimitError::KeysWithoutArguments);
            }
            if self.concurrency_control == ConcurrencyControlType::Task {
                return Err(RateLimitError::KeysWithTaskConcurrency);
            }
        }
        RatePolicy::new(limit, self.rate_limit_burst).map(Some)
    }

    /// Delay before retry number `retry_count + 1` (`retry_count` retries
    /// already happened).
    ///
    /// `random_unit` must be uniform in `[0, 1)`; it is taken as a parameter
    /// so the policy stays deterministic and testable. Returns zero when
    /// `retry_delay_ms` is zero.
    pub fn retry_delay(&self, retry_count: u32, random_unit: f64) -> std::time::Duration {
        if self.retry_delay_ms == 0 {
            return std::time::Duration::ZERO;
        }
        let factor = if self.retry_backoff.is_finite() && self.retry_backoff >= 1.0 {
            self.retry_backoff
        } else {
            1.0
        };
        let cap = self.retry_max_delay_ms.max(1) as f64;
        let exponent = i32::try_from(retry_count).unwrap_or(i32::MAX);
        let base = (self.retry_delay_ms as f64 * factor.powi(exponent)).min(cap);
        let unit = if random_unit.is_finite() {
            random_unit.clamp(0.0, 1.0)
        } else {
            0.0
        };
        let millis = match self.retry_jitter {
            RetryJitter::None => base,
            RetryJitter::Full => base * unit,
            RetryJitter::Equal => base / 2.0 + (base / 2.0) * unit,
        };
        std::time::Duration::from_millis(millis.round() as u64)
    }

    /// The per-attempt execution deadline, if any.
    pub fn timeout(&self) -> Option<std::time::Duration> {
        self.timeout_ms
            .filter(|ms| *ms > 0)
            .map(std::time::Duration::from_millis)
    }

    /// The grace period after the deadline before the attempt is abandoned.
    pub fn timeout_grace(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.timeout_grace_ms)
    }
}

impl Default for TaskConfig {
    fn default() -> Self {
        Self {
            queue: DEFAULT_QUEUE.to_owned(),
            priority: DEFAULT_PRIORITY,
            max_retries: 0,
            retry_for_errors: Vec::new(),
            concurrency_control: ConcurrencyControlType::Unlimited,
            running_concurrency: None,
            cache_results: false,
            key_arguments: Vec::new(),
            disable_cache_args: Vec::new(),
            on_diff_non_key_args_raise: false,
            parallel_batch_size: 100,
            is_workflow_task: false,
            blocking: false,
            retry_delay_ms: 0,
            retry_max_delay_ms: DEFAULT_RETRY_MAX_DELAY_MS,
            retry_backoff: DEFAULT_RETRY_BACKOFF,
            retry_jitter: RetryJitter::Equal,
            timeout_ms: None,
            retry_on_timeout: true,
            timeout_grace_ms: DEFAULT_TIMEOUT_GRACE_MS,
            max_recoveries: None,
            on_concurrency_limit: OnConcurrencyLimit::Skip,
            rate_limit: None,
            rate_limit_by: RateLimitBy::Task,
            rate_limit_burst: None,
        }
    }
}

/// Global application configuration.
#[derive(Config, Debug, Clone, Serialize, Deserialize)]
#[config(prefix = "RUSTVELLO", group = "app")]
#[non_exhaustive]
pub struct AppConfig {
    /// Unique identifier for this application instance
    #[config(default = "rustvello")]
    pub app_id: String,
    /// Logical queues accepted by the broker. `default` is always present.
    #[config(default = vec!["default".to_owned()])]
    pub broker_queues: Vec<String>,
    /// Queues consumed by runners. Empty means all broker queues.
    #[config(default = vec![])]
    pub runner_queues: Vec<String>,
    /// Selection strategy when a runner consumes multiple queues.
    #[config(default = QueueSelectionStrategy::RoundRobin)]
    pub queue_selection_strategy: QueueSelectionStrategy,
    /// Task-ID wildcard rules. The highest matching priority overrides task config.
    #[config(default = vec![])]
    pub priority_rules: Vec<BrokerPriorityRule>,
    /// Force synchronous task execution (for development/testing)
    #[config(default = false)]
    pub dev_mode_force_sync: bool,
    /// Maximum time an invocation can be pending before recovery (seconds)
    #[config(default = 300u64)]
    pub max_pending_seconds: u64,
    /// Heartbeat interval for runners (seconds)
    #[config(default = 30u64)]
    pub heartbeat_interval_seconds: u64,
    /// Runners without a heartbeat for this long are considered dead (seconds).
    /// At least twice `heartbeat_interval_seconds`; see [`Self::check_heartbeat`].
    #[config(default = 300u64)]
    pub runner_dead_after_seconds: u64,
    /// How often to scan for stale invocations (seconds)
    #[config(default = 60u64)]
    pub recovery_check_interval_seconds: u64,
    /// Recoveries after which an invocation fails with `RecoveryLimitExceeded`
    /// instead of being re-queued again (a task whose worker dies every time).
    /// `0` recovers without limit.
    #[config(default = 3u32)]
    pub max_invocation_recoveries: u32,
    /// Whether to display arguments in logs
    #[config(default = true)]
    pub print_arguments: bool,
    /// How arguments are displayed in logs/monitoring
    #[config(default = ArgumentPrintMode::Truncated)]
    pub argument_print_mode: ArgumentPrintMode,
    /// Maximum length for truncated argument display
    #[config(default = 32usize)]
    pub truncate_arguments_length: usize,
    /// Cron expression for recovering pending invocations (empty = disabled)
    #[config(default = "*/5 * * * *")]
    pub recover_pending_cron: String,
    /// Cron expression for recovering running invocations from dead runners (empty = disabled)
    #[config(default = "*/15 * * * *")]
    pub recover_running_cron: String,
    /// Module paths to scan for trigger task registration
    #[config(default = vec![])]
    pub trigger_task_modules: Vec<String>,
    /// TTL for cached invocation status checks (seconds, 0 = no cache)
    #[config(default = 0.0f64)]
    pub cached_status_time_seconds: f64,
    /// Logging level (trace, debug, info, warn, error)
    #[config(default = "info")]
    pub logging_level: String,
    /// Log output format (Text or Json)
    #[config(default = LogFormat::Text)]
    pub log_format: LogFormat,
    /// Whether to use ANSI colors in text format (None = auto-detect TTY)
    pub log_use_colors: Option<bool>,
    /// Whether to show compact context (abbreviated names, truncated IDs)
    #[config(default = true)]
    pub compact_log_context: bool,
    /// Blocking control — whether orchestrator uses blocking/waiting semantics
    #[config(default = true)]
    pub blocking_control: bool,
    /// Hours after which finished invocations are purged (default 168 = 7 days;
    /// 0 keeps them forever)
    #[config(default = 168.0f64)]
    pub auto_final_invocation_purge_hours: f64,
    /// Scheduler evaluation interval in seconds (trigger scheduler)
    #[config(default = 60u64)]
    pub scheduler_interval_seconds: u64,
    /// Whether the scheduler is enabled
    #[config(default = true)]
    pub enable_scheduler: bool,
    /// Total cycle interval for atomic global services (triggers, recovery, etc.)
    /// in minutes. The interval is divided equally among all active runners.
    #[config(default = 5.0f64)]
    pub atomic_service_interval_minutes: f64,
    /// Safety margin (minutes) subtracted from each runner's time slot to prevent
    /// overlapping execution of atomic services across distributed runners.
    #[config(default = 1.0f64)]
    pub atomic_service_spread_margin_minutes: f64,
    /// How frequently an individual runner checks if it should execute atomic
    /// global services (minutes). Should be less than `atomic_service_interval_minutes`.
    #[config(default = 0.5f64)]
    pub atomic_service_check_interval_minutes: f64,
    /// How often a worker re-reads the status of an invocation it is running
    /// to notice a user cancellation (seconds; 0 disables the check).
    #[config(default = 1.0f64)]
    #[serde(default = "default_cancellation_check_interval_seconds")]
    pub cancellation_check_interval_seconds: f64,
    /// Most extra slots one worker lends to task bodies that wait for other
    /// runs. `0` lends none: a waiting body then keeps a normal slot from the
    /// runs it waits for. `None` (default): 256 with threads, 4 times
    /// `num_processes` with worker processes.
    #[serde(default)]
    pub max_lent_slots: Option<u32>,
}

fn default_cancellation_check_interval_seconds() -> f64 {
    1.0
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            app_id: "rustvello".to_string(),
            broker_queues: vec![DEFAULT_QUEUE.to_owned()],
            runner_queues: Vec::new(),
            queue_selection_strategy: QueueSelectionStrategy::RoundRobin,
            priority_rules: Vec::new(),
            dev_mode_force_sync: false,
            max_pending_seconds: 300,
            heartbeat_interval_seconds: 30,
            runner_dead_after_seconds: 300,
            recovery_check_interval_seconds: 60,
            max_invocation_recoveries: 3,
            print_arguments: true,
            argument_print_mode: ArgumentPrintMode::Truncated,
            truncate_arguments_length: 32,
            recover_pending_cron: "*/5 * * * *".to_owned(),
            recover_running_cron: "*/15 * * * *".to_owned(),
            trigger_task_modules: Vec::new(),
            cached_status_time_seconds: 0.0,
            logging_level: "info".to_string(),
            log_format: LogFormat::Text,
            log_use_colors: None,
            compact_log_context: true,
            blocking_control: true,
            auto_final_invocation_purge_hours: 168.0,
            scheduler_interval_seconds: 60,
            enable_scheduler: true,
            atomic_service_interval_minutes: 5.0,
            atomic_service_spread_margin_minutes: 1.0,
            atomic_service_check_interval_minutes: 0.5,
            cancellation_check_interval_seconds: 1.0,
            max_lent_slots: None,
        }
    }
}

impl AppConfig {
    pub fn new(app_id: impl Into<String>) -> Self {
        Self {
            app_id: app_id.into(),
            ..Default::default()
        }
    }

    /// Refuse a `runner_dead_after_seconds` that living workers cannot keep.
    ///
    /// A worker sleeps for the interval and then writes its heartbeat, so two
    /// heartbeats are always a little more than one interval apart. With less than
    /// two intervals, one slow write makes a living worker count as dead, and its
    /// runs start a second time elsewhere.
    pub fn check_heartbeat(&self) -> Result<(), ConfigParseError> {
        let dead_after = self.runner_dead_after_seconds;
        // Runners never send heartbeats faster than once a second.
        let interval = self.heartbeat_interval_seconds.max(1);
        let least = interval.saturating_mul(2);
        if dead_after >= least {
            return Ok(());
        }
        let or_faster = match dead_after / 2 {
            0 => String::new(),
            most => format!(", or heartbeat_interval_seconds to at most {most}"),
        };
        Err(ConfigParseError(format!(
            "runner_dead_after_seconds is {dead_after} and heartbeat_interval_seconds is \
             {interval}: living workers would count as dead between two heartbeats. Set \
             runner_dead_after_seconds to at least {least} (two heartbeats){or_faster}"
        )))
    }
}

/// Configuration of the payload layer: where values go and how big they
/// may be.
///
/// A value (argument, result, retry carry, workflow data) whose serialized
/// form is at least `inline_threshold` bytes is compressed and kept in the
/// payload store; the record holds a reference. Nothing larger than
/// `max_payload_size` is accepted.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PayloadConfig {
    /// Values of this many bytes or more go to the payload store (default
    /// 64 KiB).
    pub inline_threshold: usize,
    /// Largest value accepted, in bytes (default 1 GiB). A larger one fails
    /// before anything is written.
    pub max_payload_size: usize,
    /// Bytes of opened values each process keeps in memory (default 256 MiB).
    pub cache_bytes: usize,
    /// Zstandard compression level (default 3).
    pub compression_level: i32,
    /// A stored value no record holds is deleted once it has not been used
    /// for this long (default one hour). Covers a value stored just before
    /// the record that holds it.
    pub sweep_grace_secs: u64,
}

impl PayloadConfig {
    /// Default `inline_threshold`: 64 KiB.
    pub const DEFAULT_INLINE_THRESHOLD: usize = 64 * 1024;
    /// Default `max_payload_size`: 1 GiB.
    pub const DEFAULT_MAX_PAYLOAD_SIZE: usize = 1024 * 1024 * 1024;

    /// Builder-style setter for `inline_threshold`.
    #[must_use]
    pub fn with_inline_threshold(mut self, bytes: usize) -> Self {
        self.inline_threshold = bytes;
        self
    }

    /// Builder-style setter for `max_payload_size`.
    #[must_use]
    pub fn with_max_payload_size(mut self, bytes: usize) -> Self {
        self.max_payload_size = bytes;
        self
    }

    /// Builder-style setter for `cache_bytes`.
    #[must_use]
    pub fn with_cache_bytes(mut self, bytes: usize) -> Self {
        self.cache_bytes = bytes;
        self
    }

    /// Builder-style setter for `compression_level`.
    #[must_use]
    pub fn with_compression_level(mut self, level: i32) -> Self {
        self.compression_level = level;
        self
    }

    /// Builder-style setter for `sweep_grace_secs`.
    #[must_use]
    pub fn with_sweep_grace_secs(mut self, secs: u64) -> Self {
        self.sweep_grace_secs = secs;
        self
    }
}

impl Default for PayloadConfig {
    fn default() -> Self {
        Self {
            inline_threshold: Self::DEFAULT_INLINE_THRESHOLD,
            max_payload_size: Self::DEFAULT_MAX_PAYLOAD_SIZE,
            cache_bytes: 256 * 1024 * 1024,
            compression_level: 3,
            sweep_grace_secs: 3600,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_config_defaults() {
        let tc = TaskConfig::default();
        assert_eq!(tc.queue, DEFAULT_QUEUE);
        assert_eq!(tc.priority, DEFAULT_PRIORITY);
        assert_eq!(tc.max_retries, 0);
        assert_eq!(tc.concurrency_control, ConcurrencyControlType::Unlimited);
        assert!(tc.running_concurrency.is_none());
        assert!(!tc.cache_results);
        assert!(tc.key_arguments.is_empty());
        assert!(!tc.is_workflow_task);
        assert_eq!(tc.on_concurrency_limit, OnConcurrencyLimit::Skip);
    }

    #[test]
    fn app_config_defaults() {
        let ac = AppConfig::default();
        assert_eq!(ac.app_id, "rustvello");
        assert!(!ac.dev_mode_force_sync);
        assert_eq!(ac.max_pending_seconds, 300);
        assert_eq!(ac.heartbeat_interval_seconds, 30);
    }

    #[test]
    fn a_worker_may_miss_one_heartbeat() {
        let check = |heartbeat, dead_after| {
            let config = AppConfig {
                heartbeat_interval_seconds: heartbeat,
                runner_dead_after_seconds: dead_after,
                ..AppConfig::default()
            };
            config.check_heartbeat().map_err(|error| error.to_string())
        };
        assert!(AppConfig::default().check_heartbeat().is_ok());
        assert!(check(30, 60).is_ok());
        assert!(check(1, 2).is_ok());

        let error = check(30, 4).unwrap_err();
        for part in [
            "runner_dead_after_seconds is 4",
            "heartbeat_interval_seconds is 30",
            "at least 60",
            "at most 2",
        ] {
            assert!(error.contains(part), "{part}: {error}");
        }
        assert!(check(30, 59).is_err());
        assert!(!check(1, 1).unwrap_err().contains("at most"));
        assert!(check(u64::MAX, 300).is_err());
    }

    #[test]
    fn app_config_new() {
        let ac = AppConfig::new("my-app");
        assert_eq!(ac.app_id, "my-app");
        assert!(!ac.dev_mode_force_sync);
    }

    #[test]
    fn serde_round_trip_task_config() {
        let tc = TaskConfig {
            queue: "critical".to_string(),
            priority: 12.5,
            max_retries: 3,
            retry_for_errors: vec!["TimeoutError".to_string()],
            concurrency_control: ConcurrencyControlType::Task,
            running_concurrency: Some(5),
            cache_results: true,
            key_arguments: vec!["order_id".to_string()],
            disable_cache_args: vec!["timestamp".to_string()],
            on_diff_non_key_args_raise: true,
            parallel_batch_size: 50,
            is_workflow_task: true,
            blocking: false,
            retry_delay_ms: 250,
            retry_max_delay_ms: 10_000,
            retry_backoff: 3.0,
            retry_jitter: RetryJitter::Full,
            timeout_ms: Some(1_500),
            retry_on_timeout: false,
            timeout_grace_ms: 250,
            max_recoveries: Some(0),
            on_concurrency_limit: OnConcurrencyLimit::Wait,
            rate_limit: Some("10/m".parse().unwrap()),
            rate_limit_by: RateLimitBy::Keys,
            rate_limit_burst: Some(3),
        };
        let json = serde_json::to_string(&tc).unwrap();
        let back: TaskConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(back.queue, "critical");
        assert_eq!(back.priority, 12.5);
        assert_eq!(back.max_retries, 3);
        assert_eq!(back.concurrency_control, ConcurrencyControlType::Task);
        assert_eq!(back.running_concurrency, Some(5));
        assert!(back.cache_results);
        assert_eq!(back.key_arguments, vec!["order_id"]);
        assert!(back.is_workflow_task);
        assert_eq!(back.on_concurrency_limit, OnConcurrencyLimit::Wait);
        assert!(!back.blocking);
        assert_eq!(back.retry_delay_ms, 250);
        assert_eq!(back.retry_max_delay_ms, 10_000);
        assert_eq!(back.retry_backoff, 3.0);
        assert_eq!(back.retry_jitter, RetryJitter::Full);
        assert_eq!(back.timeout_ms, Some(1_500));
        assert!(!back.retry_on_timeout);
        assert_eq!(back.timeout_grace_ms, 250);
        assert_eq!(back.rate_limit, tc.rate_limit);
        assert_eq!(back.rate_limit_by, RateLimitBy::Keys);
        assert_eq!(back.rate_limit_burst, Some(3));
    }

    #[test]
    #[allow(clippy::field_reassign_with_default)]
    fn rate_policy_checks_the_options_together() {
        let mut tc = TaskConfig::default();
        tc.rate_limit_by = RateLimitBy::Keys;
        tc.rate_limit_burst = Some(0);
        assert_eq!(tc.rate_policy(), Ok(None), "no limit: nothing to check");

        tc.rate_limit = Some("10/m".parse().unwrap());
        assert_eq!(tc.rate_policy(), Err(RateLimitError::KeysWithoutArguments));
        tc.key_arguments = vec!["customer_id".to_owned()];
        assert_eq!(tc.rate_policy(), Err(RateLimitError::Burst(0)));
        tc.rate_limit_burst = None;
        assert_eq!(tc.rate_policy().unwrap().unwrap().burst(), 1);

        tc.concurrency_control = ConcurrencyControlType::Task;
        assert_eq!(
            tc.rate_policy(),
            Err(RateLimitError::KeysWithTaskConcurrency)
        );
        tc.concurrency_control = ConcurrencyControlType::Argument;
        assert!(tc.rate_policy().unwrap().is_some());
        tc.concurrency_control = ConcurrencyControlType::Task;
        tc.rate_limit_by = RateLimitBy::Task;
        assert!(tc.rate_policy().unwrap().is_some());
    }

    /// Configs written by an older version have no rate limit and lend slots.
    #[test]
    fn configs_without_the_new_fields_keep_their_defaults() {
        let mut task = serde_json::to_value(TaskConfig::default()).unwrap();
        for key in ["rate_limit", "rate_limit_by", "rate_limit_burst"] {
            task.as_object_mut().unwrap().remove(key).unwrap();
        }
        let task: TaskConfig = serde_json::from_value(task).unwrap();
        assert_eq!(task.rate_policy(), Ok(None));
        let mut app = serde_json::to_value(AppConfig::default()).unwrap();
        app.as_object_mut()
            .unwrap()
            .remove("max_lent_slots")
            .unwrap();
        let app: AppConfig = serde_json::from_value(app).unwrap();
        assert_eq!(app.max_lent_slots, None);
    }

    /// Configs serialized before retry backoff and deadlines existed keep
    /// today's behaviour: immediate retries and no execution deadline.
    #[test]
    fn legacy_task_config_json_keeps_immediate_retries_and_no_deadline() {
        let mut legacy = serde_json::to_value(TaskConfig::default()).unwrap();
        let object = legacy.as_object_mut().unwrap();
        for key in [
            "retry_delay_ms",
            "retry_max_delay_ms",
            "retry_backoff",
            "retry_jitter",
            "timeout_ms",
            "retry_on_timeout",
            "timeout_grace_ms",
        ] {
            object.remove(key).unwrap();
        }
        let back: TaskConfig = serde_json::from_value(legacy).unwrap();
        assert_eq!(back.retry_delay_ms, 0);
        assert_eq!(back.retry_delay(0, 0.5), std::time::Duration::ZERO);
        assert_eq!(back.timeout(), None);
        assert!(back.retry_on_timeout);
        assert_eq!(back.timeout_grace_ms, DEFAULT_TIMEOUT_GRACE_MS);
        assert_eq!(back.retry_jitter, RetryJitter::Equal);
    }

    #[test]
    fn on_concurrency_limit_parses_and_defaults_to_skip() {
        assert_eq!(
            "wait".parse::<OnConcurrencyLimit>().unwrap(),
            OnConcurrencyLimit::Wait
        );
        assert_eq!(
            "SKIP".parse::<OnConcurrencyLimit>().unwrap(),
            OnConcurrencyLimit::Skip
        );
        assert!("reroute".parse::<OnConcurrencyLimit>().is_err());
        assert_eq!(OnConcurrencyLimit::Wait.to_string(), "wait");
        let mut json = serde_json::to_value(TaskConfig::default()).unwrap();
        json.as_object_mut().unwrap().remove("on_concurrency_limit");
        let back: TaskConfig = serde_json::from_value(json).unwrap();
        assert_eq!(back.on_concurrency_limit, OnConcurrencyLimit::Skip);
    }

    #[test]
    #[allow(clippy::field_reassign_with_default)]
    fn retry_delay_grows_exponentially_and_is_capped() {
        let mut tc = TaskConfig::default();
        tc.retry_delay_ms = 100;
        tc.retry_max_delay_ms = 1_000;
        tc.retry_jitter = RetryJitter::None;
        let ms = |n| tc.retry_delay(n, 0.3).as_millis();
        assert_eq!(
            [ms(0), ms(1), ms(2), ms(3), ms(4), ms(40)],
            [100, 200, 400, 800, 1_000, 1_000]
        );
        tc.retry_backoff = 0.5; // below 1.0: constant delay
        assert_eq!(tc.retry_delay(5, 0.0).as_millis(), 100);
    }

    #[test]
    #[allow(clippy::field_reassign_with_default)]
    fn retry_jitter_bounds() {
        let mut tc = TaskConfig::default();
        tc.retry_delay_ms = 1_000;
        tc.retry_jitter = RetryJitter::Full;
        assert_eq!(tc.retry_delay(0, 0.0).as_millis(), 0);
        assert_eq!(tc.retry_delay(0, 1.0).as_millis(), 1_000);
        tc.retry_jitter = RetryJitter::Equal;
        assert_eq!(tc.retry_delay(0, 0.0).as_millis(), 500);
        assert_eq!(tc.retry_delay(0, 0.5).as_millis(), 750);
        assert_eq!(tc.retry_delay(0, f64::NAN).as_millis(), 500);
        assert_eq!("FULL".parse::<RetryJitter>().unwrap(), RetryJitter::Full);
        assert!("decorrelated".parse::<RetryJitter>().is_err());
    }

    #[test]
    #[allow(clippy::field_reassign_with_default)]
    fn timeout_zero_means_no_deadline() {
        let mut tc = TaskConfig::default();
        tc.timeout_ms = Some(0);
        assert_eq!(tc.timeout(), None);
        tc.timeout_ms = Some(20);
        assert_eq!(tc.timeout(), Some(std::time::Duration::from_millis(20)));
    }

    #[test]
    fn serde_round_trip_app_config() {
        let ac = AppConfig::new("test");
        let json = serde_json::to_string(&ac).unwrap();
        let back: AppConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(back.app_id, "test");
    }

    #[test]
    fn payload_config_defaults() {
        let c = PayloadConfig::default();
        assert_eq!(c.inline_threshold, 64 * 1024);
        assert_eq!(c.max_payload_size, 1024 * 1024 * 1024);
        assert_eq!(c.compression_level, 3);
        assert_eq!(c.sweep_grace_secs, 3600);
    }

    #[test]
    fn serde_round_trip_payload_config() {
        let c = PayloadConfig::default().with_inline_threshold(512);
        let json = serde_json::to_string(&c).unwrap();
        let back: PayloadConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(back.inline_threshold, 512);
    }
}
