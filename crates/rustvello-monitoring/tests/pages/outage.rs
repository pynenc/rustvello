//! What the monitor answers while a backend does not.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rustvello_core::broker::Broker;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::common::{create_test_app, seed_invocations, start_test_server, InProcess};

/// A queue that cannot be reached: it says so at once, or it never answers.
pub(crate) struct Away {
    pub(crate) silent: bool,
}

impl Away {
    async fn answer<T>(&self) -> RustvelloResult<T> {
        if self.silent {
            std::future::pending::<()>().await;
        }
        Err(RustvelloError::connection_err("the queue is away"))
    }
}

#[async_trait]
impl Broker for Away {
    async fn route_invocation_with_options(
        &self,
        _: &InvocationId,
        _: Option<&TaskId>,
        _: &str,
        _: f64,
    ) -> RustvelloResult<()> {
        self.answer().await
    }

    async fn retrieve_invocation_from_queue(
        &self,
        _: &str,
        _: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.answer().await
    }

    async fn retrieve_invocation_for_language_from_queue(
        &self,
        _: TaskLanguage,
        _: &str,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.answer().await
    }

    async fn count_invocations_in_queues(
        &self,
        _: &[String],
        _: Option<&TaskId>,
    ) -> RustvelloResult<usize> {
        self.answer().await
    }

    async fn route_invocation(&self, _: &InvocationId) -> RustvelloResult<()> {
        self.answer().await
    }

    async fn route_invocation_for_task(&self, _: &InvocationId, _: &TaskId) -> RustvelloResult<()> {
        self.answer().await
    }

    async fn retrieve_invocation(
        &self,
        _: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.answer().await
    }

    async fn retrieve_invocation_for_language(
        &self,
        _: TaskLanguage,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.answer().await
    }

    async fn count_invocations(&self, _: Option<&TaskId>) -> RustvelloResult<usize> {
        self.answer().await
    }

    async fn purge(&self, _: Option<&TaskId>) -> RustvelloResult<()> {
        self.answer().await
    }
}

/// 503 for the program that watches the monitor, and in the body which part it is.
#[tokio::test]
async fn health_and_metrics_say_that_a_backend_is_away() {
    let mut setup = create_test_app("test-away");
    setup.broker = Arc::new(Away { silent: false });
    let server = start_test_server(setup).await;

    for path in ["/health", "/api/health"] {
        let (status, body) = server.get(path).await;
        assert_eq!(status, 503, "{path}: {body}");
        let report: serde_json::Value = serde_json::from_str(&body).expect("JSON");
        assert_eq!(report["status"], "error");
        let components = &report["components"];
        assert_eq!(components["broker"]["status"], "error");
        let error = components["broker"]["error"].as_str().expect("its error");
        assert!(error.contains("the queue is away"), "{error}");
        for other in [
            "orchestrator",
            "state_backend",
            "payload_store",
            "trigger_store",
        ] {
            assert_eq!(components[other]["status"], "ok", "{other}");
        }
        let problem = report["problems"][0].as_str().expect("a problem");
        assert!(problem.starts_with("broker: "), "{problem}");
    }

    // 200, or Prometheus throws the answer away. And no number is better than a wrong
    // one: an autoscaler would believe a zero.
    let text = server.page("/metrics").await;
    assert!(text.contains("rustvello_up{app_id=\"test-away\"} 0\n"));
    assert!(!text.contains("rustvello_queue_waiting"), "{text}");

    server.finish().await;
}

/// A probe and Prometheus get an answer before they give up, and the numbers of an app
/// that is well are in it.
#[tokio::test(start_paused = true)]
async fn a_backend_that_never_answers_holds_up_nobody() {
    let mut away = create_test_app("test-silent");
    away.broker = Arc::new(Away { silent: true });
    let monitor = InProcess::new(vec![away, create_test_app("test-well")]);

    let (status, body, took) = monitor.get("/health").await;
    assert_eq!(status, 503, "{body}");
    assert!(body.contains("broker: no answer in 2 s"), "{body}");
    assert!(took < Duration::from_secs(3), "/health took {took:?}");

    let (status, text, took) = monitor.get("/metrics").await;
    assert_eq!(status, 200, "{text}");
    assert!(took < Duration::from_secs(4), "/metrics took {took:?}");
    for line in [
        "rustvello_up{app_id=\"test-silent\"} 0",
        "rustvello_up{app_id=\"test-well\"} 1",
        "rustvello_queue_waiting{app_id=\"test-well\",queue=\"default\"} 0",
    ] {
        assert!(text.lines().any(|found| found == line), "{line}\n{text}");
    }
}

/// Many brokers count a queue line by line. The page shows the runs that it knows of, and
/// says that there can be more.
#[tokio::test(start_paused = true)]
async fn the_queues_do_not_wait_for_a_count() {
    let mut setup = create_test_app("test-slow-count");
    seed_invocations(&setup.app, 3).await.expect("seed");
    setup.broker = Arc::new(Away { silent: true });
    let monitor = InProcess::new(vec![setup]);

    let (status, page, took) = monitor.get("/broker").await;
    assert_eq!(status, 200, "{page}");
    assert!(took < Duration::from_secs(5), "/broker took {took:?}");
    assert!(page.contains("3+ runs wait in the queues"), "{page}");
    let why = "The runs in the queue default were not counted: no answer in 2 s.";
    assert!(page.contains(why), "{page}");

    let (status, part, _) = monitor.get("/broker/refresh").await;
    assert_eq!(status, 200, "{part}");
    assert!(!part.contains("no run waits"), "nobody knows that: {part}");
}

/// A script must not take an unknown number for a zero.
#[tokio::test]
async fn the_numbers_of_the_queues_are_never_guessed() {
    let mut setup = create_test_app("test-no-total");
    setup.config.broker_queues.clear();
    setup.broker = Arc::new(Away { silent: false });
    let monitor = InProcess::new(vec![setup]);
    let (status, body, _) = monitor.get("/api/queues").await;
    assert_eq!(status, 503, "{body}");
    assert!(body.contains("the queue is away"), "{body}");
}
