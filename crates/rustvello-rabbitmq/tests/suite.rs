//! Integration tests using testcontainers to run broker suite tests against real RabbitMQ.
//!
//! RabbitMQ only implements the `Broker` trait, so only the broker suite is wired.
//! These tests require Docker to be running. Run with:
//!
//! ```bash
//! cargo test -p rustvello-rabbitmq -- --ignored          # only Docker tests
//! cargo test -p rustvello-rabbitmq -- --include-ignored   # all tests
//! ```

use rustvello_rabbitmq::prelude::*;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::rabbitmq::RabbitMq;

/// Start a RabbitMQ container and return the AMQP URI.
async fn rabbitmq_uri() -> (testcontainers::ContainerAsync<RabbitMq>, String) {
    let container = RabbitMq::default().start().await.unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5672).await.unwrap();
    let uri = format!("amqp://{host}:{port}");
    (container, uri)
}

async fn make_broker() -> (testcontainers::ContainerAsync<RabbitMq>, RabbitMqBroker) {
    let (c, uri) = rabbitmq_uri().await;
    (c, RabbitMqBroker::new(&uri, "test"))
}

mod broker_suite {
    use super::*;
    rustvello_test_suite::async_broker_suite!(make_broker());
}

mod delivery {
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

    /// A worker that dies before it took the run gives the message back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker"]
    async fn a_delivery_that_is_not_settled_comes_back() {
        let (_guard, uri) = rabbitmq_uri().await;
        let survivor = RabbitMqBroker::new(&uri, "test");
        let id = queued(&survivor).await;

        let dead = RabbitMqBroker::new(&uri, "test");
        assert_eq!(deliver(&dead).await.unwrap().0, id);
        assert!(deliver(&survivor).await.is_none(), "handed out once");
        drop(dead);

        let mut found = None;
        for _ in 0..100 {
            found = deliver(&survivor).await;
            if found.is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let (again, entry) = found.expect("the message came back");
        assert_eq!(again, id);

        survivor.settle(&id, entry).await.unwrap();
        // Settled twice, or by a worker that is late: nothing happens.
        survivor.settle(&id, entry).await.unwrap();
        drop(survivor);
        let last = RabbitMqBroker::new(&uri, "test");
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(deliver(&last).await.is_none(), "it is gone");
    }

    /// Callers of the plain methods never settle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker"]
    async fn a_plain_retrieval_removes_the_message() {
        let (_guard, uri) = rabbitmq_uri().await;
        let broker = RabbitMqBroker::new(&uri, "test");
        let id = queued(&broker).await;
        assert_eq!(broker.retrieve_invocation(None).await.unwrap(), Some(id));
        drop(broker);
        let last = RabbitMqBroker::new(&uri, "test");
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(deliver(&last).await.is_none());
    }
}
