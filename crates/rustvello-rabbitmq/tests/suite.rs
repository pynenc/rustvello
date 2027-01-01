//! Integration tests using testcontainers to run broker suite tests against real RabbitMQ.
//!
//! RabbitMQ only implements the `Broker` trait, so only the broker suite is wired.
//! These tests require Docker to be running. Run with:
//!
//! ```bash
//! cargo test -p rustvello-rabbitmq -- --ignored          # only Docker tests
//! cargo test -p rustvello-rabbitmq -- --include-ignored   # all tests
//! ```
//!
//! Each test starts a server, unless `RUSTVELLO_RABBITMQ_URI` names one to share.

use rustvello_proto::identifiers::RunnerId;
use rustvello_rabbitmq::prelude::*;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::rabbitmq::RabbitMq;

/// Keeps a started container alive; `None` when reusing a server.
type Guard = Option<testcontainers::ContainerAsync<RabbitMq>>;

/// The server named by `RUSTVELLO_RABBITMQ_URI`, or a freshly started container.
async fn rabbitmq_uri() -> (Guard, String) {
    if let Ok(uri) = std::env::var("RUSTVELLO_RABBITMQ_URI") {
        return (None, uri);
    }
    let container = RabbitMq::default().start().await.unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5672).await.unwrap();
    let uri = format!("amqp://{host}:{port}");
    (Some(container), uri)
}

/// A prefix that no other test has, so tests that share a server share no queue.
fn new_prefix() -> String {
    format!("suite-{}", RunnerId::new())
}

async fn make_broker() -> (Guard, RabbitMqBroker) {
    let (guard, uri) = rabbitmq_uri().await;
    (guard, RabbitMqBroker::new(&uri, &new_prefix()))
}

mod broker_suite {
    use super::*;
    rustvello_test_suite::async_broker_suite!(make_broker());
}

mod delivery {
    use std::time::{Duration, Instant};

    use super::*;
    use rustvello_core::broker::Broker;
    use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

    async fn queued(broker: &RabbitMqBroker) -> InvocationId {
        let id = InvocationId::new();
        broker
            .route_invocation_for_task(&id, &TaskId::new("rabbit", "delivery"))
            .await
            .unwrap();
        id
    }

    async fn deliver(broker: &RabbitMqBroker) -> Option<(InvocationId, i64)> {
        let delivery = broker
            .deliver_for_language_from_queue(TaskLanguage::Rust, "default")
            .await
            .unwrap()?;
        Some((delivery.invocation_id, delivery.entry.unwrap()))
    }

    /// Poll until something is delivered.
    async fn next(broker: &RabbitMqBroker) -> (InvocationId, i64) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(delivery) = deliver(broker).await {
                return delivery;
            }
            assert!(Instant::now() < deadline, "no message came back");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// End the worker `broker` with one message that it did not settle. RabbitMQ
    /// gives that one back, and with it every other that the worker still had.
    async fn end(broker: RabbitMqBroker, uri: &str, prefix: &str) -> RabbitMqBroker {
        let open = queued(&broker).await;
        assert_eq!(deliver(&broker).await.unwrap().0, open);
        drop(broker);
        let last = RabbitMqBroker::new(uri, prefix);
        assert_eq!(next(&last).await.0, open);
        last
    }

    /// A worker that dies before it took the run gives the message back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker"]
    async fn a_delivery_that_is_not_settled_comes_back() {
        let ((_guard, uri), prefix) = (rabbitmq_uri().await, new_prefix());
        let survivor = RabbitMqBroker::new(&uri, &prefix);
        let id = queued(&survivor).await;

        let dead = RabbitMqBroker::new(&uri, &prefix);
        assert_eq!(deliver(&dead).await.unwrap().0, id);
        assert!(deliver(&survivor).await.is_none(), "handed out once");
        drop(dead);

        let (again, entry) = next(&survivor).await;
        assert_eq!(again, id);

        survivor.settle(&id, entry).await.unwrap();
        // Settled twice, or by a worker that is late: nothing happens.
        survivor.settle(&id, entry).await.unwrap();
        let last = end(survivor, &uri, &prefix).await;
        assert!(deliver(&last).await.is_none(), "it is gone");
    }

    /// Callers of the plain methods never settle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker"]
    async fn a_plain_retrieval_removes_the_message() {
        let ((_guard, uri), prefix) = (rabbitmq_uri().await, new_prefix());
        let broker = RabbitMqBroker::new(&uri, &prefix);
        let id = queued(&broker).await;
        assert_eq!(broker.retrieve_invocation(None).await.unwrap(), Some(id));
        let last = end(broker, &uri, &prefix).await;
        assert!(deliver(&last).await.is_none());
    }
}
