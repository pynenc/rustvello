//! Rate limits from the submission to the start, on memory (the engine queues the
//! runs that are called) and on SQLite (its publication does).
//!
//! The limit is one start an hour, so nothing comes due by itself: a test moves the
//! stored times into the past instead.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustvello_core::broker::Broker;
use rustvello_core::error::RustvelloError;
use rustvello_core::history_note::HistoryNote;
use rustvello_core::observability::{EventEmitter, EventLevel, RateLimitEvent, RateLimitKind};
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::payload::PayloadManager;
use rustvello_core::rate::{
    waited_since, RateKey, RateLimitQuery, RateLimitStore, RateWait, RatedClaim,
};
use rustvello_core::runner::Runner;
use rustvello_core::state_backend::StateBackend;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::{AppConfig, PayloadConfig, TaskConfig};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::rate::RateLimitBy;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};
use rustvello_test_suite::whole::WholeState;

use super::RustvelloApp;
use crate::orchestration::Candidate;
use crate::runner::TaskRunner;

const HOUR: Duration = Duration::from_secs(3600);
/// Past the next start, and past the time after which a call counts as lost: the
/// queue in memory keeps its own times, so there maintenance has to call again.
const LATER: Duration = Duration::from_secs(3600 + 120);

/// One store, for several apps with other task options.
#[derive(Clone)]
struct Backends {
    broker: Arc<dyn Broker>,
    control: Arc<dyn InvocationControlBackend>,
    state: Arc<dyn StateBackend>,
    payloads: Arc<PayloadManager>,
}

fn memory() -> Backends {
    use rustvello_mem::{
        broker::MemBroker, orchestrator::MemOrchestrator, payload_store::MemPayloadStore,
        state_backend::MemStateBackend,
    };
    Backends {
        broker: Arc::new(MemBroker::new()),
        control: Arc::new(MemOrchestrator::new()),
        state: Arc::new(MemStateBackend::new()),
        payloads: Arc::new(PayloadManager::new(
            Arc::new(MemPayloadStore::new()),
            PayloadConfig::default(),
        )),
    }
}

#[cfg(feature = "sqlite")]
fn sqlite() -> Backends {
    use rustvello_sqlite::{
        broker::SqliteBroker, db::Database, orchestrator::SqliteOrchestrator,
        payload_store::SqlitePayloadStore, state_backend::SqliteStateBackend,
    };
    let db = Arc::new(Database::in_memory().unwrap());
    Backends {
        broker: Arc::new(SqliteBroker::new(Arc::clone(&db))),
        control: Arc::new(SqliteOrchestrator::new(Arc::clone(&db))),
        state: Arc::new(SqliteStateBackend::new(Arc::clone(&db))),
        payloads: Arc::new(PayloadManager::new(
            Arc::new(SqlitePayloadStore::new(db)),
            PayloadConfig::default(),
        )),
    }
}

#[cfg(feature = "sqlite")]
fn all_backends() -> Vec<Backends> {
    vec![memory(), sqlite()]
}

#[cfg(not(feature = "sqlite"))]
fn all_backends() -> Vec<Backends> {
    vec![memory()]
}

fn limited() -> TaskId {
    TaskId::new("tests", "limited")
}

fn plain() -> TaskId {
    TaskId::new("tests", "plain")
}

fn key() -> RateKey {
    RateKey::new(limited(), "")
}

fn hourly() -> TaskConfig {
    let mut config = TaskConfig::default();
    config.rate_limit = Some("1/h".parse().unwrap());
    config.max_retries = 1;
    config
}

/// Arguments of a run that fails at every attempt.
fn failing() -> SerializedArguments {
    let mut arguments = SerializedArguments::new();
    arguments.insert("fail", "true");
    arguments
}

impl Backends {
    /// An app in which the task `limited` has the options `config`.
    fn app(&self, config: TaskConfig) -> RustvelloApp {
        let mut app = RustvelloApp::with_backends(
            AppConfig::new("rate-tests"),
            Arc::clone(&self.broker),
            Arc::clone(&self.control),
            Arc::clone(&self.state),
            Arc::clone(&self.payloads),
        );
        for (task_id, config) in [(limited(), config), (plain(), TaskConfig::default())] {
            app.register_task(
                task_id,
                config,
                Arc::new(|arguments: String| {
                    if arguments.contains("fail") {
                        return Err(RustvelloError::runner_err("asked to fail".to_owned()));
                    }
                    Ok("null".to_owned())
                }),
            )
            .unwrap();
        }
        app
    }

    fn store(&self) -> Arc<dyn RateLimitStore> {
        self.control.rate_limits().unwrap()
    }

    async fn status(&self, id: &InvocationId) -> InvocationStatus {
        self.control.get_invocation_status(id).await.unwrap().status
    }

    async fn wait(&self, id: &InvocationId) -> Option<RateWait> {
        let ids = std::slice::from_ref(id);
        self.store().rate_waits(ids).await.unwrap().pop()
    }

    /// Go on to the next start.
    async fn later(&self, app: &RustvelloApp) {
        self.store().age_for_testing(&key(), LATER).await.unwrap();
        maintain(app, TaskLanguage::Rust).await;
    }
}

async fn submit(app: &RustvelloApp) -> InvocationId {
    submit_with(app, SerializedArguments::new()).await
}

async fn submit_with(app: &RustvelloApp, arguments: SerializedArguments) -> InvocationId {
    app.submit(&limited(), arguments).await.unwrap()
}

async fn maintain(app: &RustvelloApp, language: TaskLanguage) {
    app.orchestrator
        .maintain_rate_limits(&app.config, &app.task_catalog, language)
        .await;
}

/// Offer the worker everything its queue has now.
async fn drain(runner: &TaskRunner) {
    for _ in 0..20 {
        if !runner.run_one().await.unwrap() {
            return;
        }
    }
    panic!("a run is offered again and again");
}

async fn claim_waited(app: &RustvelloApp, id: &InvocationId) -> Option<Candidate> {
    app.orchestrator
        .claim_waited(
            &app.config,
            &app.task_catalog,
            TaskLanguage::Rust,
            std::slice::from_ref(id),
            true,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn runs_start_one_by_one_in_the_order_they_came() {
    for backends in all_backends() {
        let app = backends.app(hourly());
        let runner = backends.app(hourly()).into_runner();
        let mut runs = Vec::new();
        for _ in 0..3 {
            runs.push(submit(&app).await);
        }
        for started in 1..=3 {
            drain(&runner).await;
            for (index, id) in runs.iter().enumerate() {
                let expected = if index < started {
                    InvocationStatus::Success
                } else {
                    InvocationStatus::Registered
                };
                assert_eq!(backends.status(id).await, expected);
            }
            backends.later(&app).await;
        }

        // The timeline still shows how long the last one waited.
        let history = backends.state.get_history(&runs[2]).await.unwrap();
        let since = history
            .iter()
            .filter_map(|entry| entry.message.as_deref())
            .find_map(waited_since)
            .unwrap();
        assert!(chrono::Utc::now() - since >= chrono::Duration::hours(2));
    }
}

#[tokio::test]
async fn a_retry_goes_behind_the_line() {
    for backends in all_backends() {
        let app = backends.app(hourly());
        let runner = backends.app(hourly()).into_runner();
        let fails = submit_with(&app, failing()).await;
        let next = submit(&app).await;

        drain(&runner).await;
        assert_eq!(backends.status(&fails).await, InvocationStatus::Retry);
        assert_eq!(backends.wait(&fails).await.unwrap().due, None);
        assert!(backends.wait(&next).await.unwrap().due.is_some());

        backends.later(&app).await;
        drain(&runner).await;
        assert_eq!(backends.status(&next).await, InvocationStatus::Success);
        assert_eq!(backends.status(&fails).await, InvocationStatus::Retry);

        backends.later(&app).await;
        drain(&runner).await;
        assert_eq!(backends.status(&fails).await, InvocationStatus::Failed);
    }
}

/// Nothing is limited any more: the runs in the line start, and the key goes.
#[tokio::test]
async fn a_removed_limit_releases_its_line() {
    for backends in all_backends() {
        let app = backends.app(hourly());
        let mut runs = Vec::new();
        for _ in 0..3 {
            runs.push(submit(&app).await);
        }

        let free = backends.app(TaskConfig::default());
        maintain(&free, TaskLanguage::Python).await;
        let waits = backends.store().rate_waits(&runs).await.unwrap();
        assert_eq!(waits.len(), 3, "not the task of that runner");

        maintain(&free, TaskLanguage::Rust).await;
        let waits = backends.store().rate_waits(&runs).await.unwrap();
        assert!(waits.is_empty(), "{waits:?}");
        drain(&backends.app(TaskConfig::default()).into_runner()).await;
        for id in &runs {
            assert_eq!(backends.status(id).await, InvocationStatus::Success);
        }

        let store = backends.store();
        store.age_for_testing(&key(), 2 * HOUR).await.unwrap();
        // Another process: this one looked a moment ago.
        maintain(&backends.app(TaskConfig::default()), TaskLanguage::Rust).await;
        assert!(store.get_rate_limit(&key()).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn a_task_unknown_here_keeps_its_line() {
    for backends in all_backends() {
        let id = submit(&backends.app(hourly())).await;
        let mut other = backends.app(TaskConfig::default());
        assert!(other.unregister_task(&limited()));
        maintain(&other, TaskLanguage::Rust).await;
        assert!(backends.wait(&id).await.is_some());
    }
}

#[tokio::test]
async fn a_cancelled_run_lets_the_next_one_start() {
    for backends in all_backends() {
        let app = backends.app(hourly());
        let (first, second) = (submit(&app).await, submit(&app).await);
        assert!(app.cancel(&first).await.unwrap().was_cancelled());
        assert!(backends.wait(&first).await.is_none());

        drain(&backends.app(hourly()).into_runner()).await;
        assert_eq!(backends.status(&first).await, InvocationStatus::Cancelled);
        assert_eq!(backends.status(&second).await, InvocationStatus::Success);
    }
}

/// The slot lent to a body that waits takes runs past the others, but not past
/// their rate limit.
#[tokio::test]
async fn a_lent_slot_respects_the_limit() {
    for backends in all_backends() {
        let app = backends.app(hourly());
        let (_, in_line) = (submit(&app).await, submit(&app).await);
        drain(&backends.app(hourly()).into_runner()).await;
        assert!(claim_waited(&app, &in_line).await.is_none());

        // Queued without joining the line, as by a version without rate limits.
        let queued = submit(&backends.app(TaskConfig::default())).await;
        let candidate = claim_waited(&app, &queued).await.unwrap();
        assert!(candidate.rate.is_some());
        let claim = app
            .orchestrator
            .take(&candidate, &RunnerId::new())
            .await
            .unwrap();
        assert!(matches!(claim, RatedClaim::Waiting { .. }), "{claim:?}");
        assert_eq!(
            backends.status(&queued).await,
            InvocationStatus::Registered,
            "it was not taken"
        );
        assert!(backends.wait(&queued).await.is_some());
        assert!(claim_waited(&app, &queued).await.is_none());
    }
}

#[tokio::test]
async fn a_refused_run_keeps_its_concurrency_place() {
    for backends in all_backends() {
        let mut config = hourly();
        config.concurrency_control = ConcurrencyControlType::Task;
        config.running_concurrency = Some(1);
        let mut unrated = config.clone();
        unrated.rate_limit = None;

        let runner = backends.app(config.clone()).into_runner();
        submit(&backends.app(config.clone())).await;
        drain(&runner).await;
        let refused = submit(&backends.app(unrated)).await;
        drain(&runner).await;
        assert_eq!(
            backends.status(&refused).await,
            InvocationStatus::Registered
        );

        let arguments = crate::task_config::concurrency_arguments(
            config.concurrency_control,
            &config.key_arguments,
            &SerializedArguments::new(),
        );
        let has_place = backends
            .control
            .try_acquire_concurrency_slot(
                &InvocationId::new(),
                &limited(),
                &config,
                arguments.as_ref(),
            )
            .await
            .unwrap();
        assert!(!has_place, "the refused run has the only one");
    }
}

#[tokio::test]
async fn every_key_has_its_own_limit() {
    for backends in all_backends() {
        let mut config = hourly();
        config.rate_limit_by = RateLimitBy::Keys;
        config.key_arguments = vec!["customer".to_owned()];
        let app = backends.app(config.clone());
        let mut runs = Vec::new();
        for customer in ["\"a\"", "\"b\"", "\"a\""] {
            let mut arguments = SerializedArguments::new();
            arguments.insert("customer", customer);
            runs.push(submit_with(&app, arguments).await);
        }
        drain(&backends.app(config.clone()).into_runner()).await;
        assert_eq!(backends.status(&runs[0]).await, InvocationStatus::Success);
        assert_eq!(backends.status(&runs[1]).await, InvocationStatus::Success);
        assert_eq!(
            backends.status(&runs[2]).await,
            InvocationStatus::Registered
        );

        let page = app.rate_limits(&RateLimitQuery::default()).await.unwrap();
        let waiting: Vec<u64> = page.rate_limits.iter().map(|view| view.waiting).collect();
        assert_eq!(waiting, [1, 0]);
        for view in &page.rate_limits {
            assert!(view.label.contains("customer"), "{}", view.label);
        }

        // The wait has one name, while it lasts and after it.
        let wait = backends.wait(&runs[2]).await.unwrap();
        assert_eq!(wait.key_words().as_deref(), Some("customer a"));
        let store = backends.store();
        store.age_for_testing(&wait.key, LATER).await.unwrap();
        maintain(&app, TaskLanguage::Rust).await;
        drain(&backends.app(config).into_runner()).await;
        let history = backends.state.get_history(&runs[2]).await.unwrap();
        let key = history
            .iter()
            .filter_map(|entry| HistoryNote::parse(entry.message.as_deref()?))
            .find_map(|note| match note {
                HistoryNote::Rated { key, .. } => key,
                _ => None,
            });
        assert_eq!(key, wait.key_words());
    }
}

#[derive(Clone, Default)]
struct Events(Arc<Mutex<Vec<RateLimitKind>>>);

impl EventEmitter for Events {
    fn on_rate_limit(&self, event: &RateLimitEvent) {
        assert_eq!(event.task_id, limited());
        self.0.lock().unwrap().push(event.kind);
    }
}

#[tokio::test]
async fn a_delay_and_its_end_are_reported() {
    for backends in all_backends() {
        let events = Events::default();
        let level = EventLevel::QueueConcurrency;
        let app = backends
            .app(hourly())
            .with_event_emitter(level, events.clone());
        let runner = backends
            .app(hourly())
            .with_event_emitter(level, events.clone())
            .into_runner();
        submit(&app).await;
        submit(&app).await;
        assert_eq!(*events.0.lock().unwrap(), [RateLimitKind::Delayed]);

        drain(&runner).await;
        backends.later(&app).await;
        drain(&runner).await;
        let events = events.0.lock().unwrap();
        assert_eq!(events.len(), 3, "{events:?}");
        assert!(
            matches!(events[2], RateLimitKind::Started { waited } if waited >= HOUR),
            "{events:?}"
        );
    }
}

/// A task without a limit is not looked up anywhere and leaves nothing behind.
#[tokio::test]
async fn a_task_without_a_limit_is_left_alone() {
    for backends in all_backends() {
        let app = backends.app(hourly());
        app.submit(&plain(), SerializedArguments::new())
            .await
            .unwrap();
        let candidate = app
            .orchestrator
            .claim_next(&app.config, &app.task_catalog, TaskLanguage::Rust, || false)
            .await
            .unwrap()
            .unwrap();
        assert!(candidate.rate.is_none());
        let page = app.rate_limits(&RateLimitQuery::default()).await.unwrap();
        assert!(page.rate_limits.is_empty());
    }
}

/// Without the check the task would run without the limit somebody asked for.
#[tokio::test]
async fn a_bad_option_stops_the_runner_at_the_start() {
    let mut config = hourly();
    config.rate_limit_by = RateLimitBy::Keys;
    let runner = memory().app(config).into_runner();
    let error = tokio::time::timeout(Duration::from_secs(20), runner.run())
        .await
        .expect("the runner started")
        .unwrap_err();
    assert!(
        matches!(&error, RustvelloError::Configuration { message } if message.contains("limited")),
        "{error}"
    );
}
