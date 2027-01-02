use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

use async_trait::async_trait;
use lapin::message::Delivery as Message;
use lapin::options::{
    BasicAckOptions, BasicGetOptions, BasicNackOptions, BasicPublishOptions, QueueDeclareOptions,
    QueuePurgeOptions,
};
use lapin::protocol::{AMQPErrorKind, AMQPSoftError};

use lapin::types::{AMQPValue, FieldTable, ShortString};
use lapin::{BasicProperties, Confirmation, ErrorKind};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, Duration};

use rustvello_core::broker::{validate_routing, Broker, Delivery, DEFAULT_QUEUE};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::failpoints::grace;
use rustvello_proto::config::{MAX_PRIORITY, MIN_PRIORITY};
use rustvello_proto::identifiers::{InvocationId, TaskId, TaskLanguage};

use crate::connection::AmqpConnection;

const MAX_RABBITMQ_PRIORITY: u8 = 255;

/// AMQP delivery mode of messages written to disk.
const PERSISTENT: u8 = 2;

/// How long a message handed to a worker waits for [`Broker::settle`] before it
/// goes back to its queue. RabbitMQ returns it at once when the process dies.
const DELIVERY_LEASE: Duration = Duration::from_secs(60);

/// Number of delay buckets: 2^(k/2) seconds for k = 0..=40.
const DELAY_BUCKETS: u32 = 41;

/// Length of delay bucket `k` in milliseconds: 2^(k/2) seconds, rounded to
/// the millisecond.
fn bucket_ms(k: u32) -> u64 {
    (2_f64.powf(f64::from(k) / 2.0) * 1000.0).round() as u64
}

/// The bucket a delay is rounded up to, in milliseconds; `None` above the
/// largest bucket.
fn delay_bucket_ms(delay: Duration) -> Option<u64> {
    let delay_ms = delay.as_micros().div_ceil(1000);
    (0..DELAY_BUCKETS)
        .map(bucket_ms)
        .find(|&bucket| u128::from(bucket) >= delay_ms)
}

fn broker_err(error: lapin::Error) -> RustvelloError {
    RustvelloError::broker_err(format!("RabbitMQ error: {error}"))
}

fn is_not_found(error: &lapin::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::ProtocolError(amqp)
            if *amqp.kind() == AMQPErrorKind::Soft(AMQPSoftError::NOTFOUND)
    )
}

#[derive(Debug, Serialize, Deserialize)]
struct MessageEnvelope {
    invocation_id: String,
    task_id: Option<String>,
    priority: f64,
}

/// RabbitMQ broker using one native priority queue per language and logical queue.
///
/// Pynenc/Rustvello float priorities are normalized into RabbitMQ's 256
/// integer levels. Language routing happens when publishing, so a worker reads
/// directly from its own physical queue without scanning or requeueing work
/// owned by another runtime. Queues are durable and messages persistent.
///
/// ## Delayed delivery
///
/// Delays need no plugin. Each target queue gets durable *wait queues*,
/// declared when first used, one per delay bucket. A wait queue has a
/// queue-level message TTL (time to live) equal to its bucket and dead-letters
/// expired messages into the target queue. Every message in one wait queue
/// lives equally long, so messages expire in arrival order and a long delay
/// never holds back a shorter one. The message keeps its priority.
///
/// Buckets are 2^(k/2) seconds, rounded to milliseconds, for k = 0..=40:
/// 1 s, 1.414 s, 2 s, 2.828 s, ... up to 2^20 s (about 12 days). A delay is
/// rounded **up** to the next bucket ([`RabbitMqBroker::delay_bucket`]): a
/// message is never delivered early and at most about 41 % late, a delay
/// under one second waits one second, and a delay above the largest bucket
/// is refused with an error. Waiting messages are invisible to retrieval and
/// counts; [`Broker::purge`] clears them too.
///
/// ## Delivery
///
/// A message handed to a worker is confirmed only when its run is safe without it
/// ([`Broker::settle`]). Until then RabbitMQ keeps it, and gives it to another worker
/// when the connection of this one closes. The `retrieve_*` methods confirm at once.
#[non_exhaustive]
pub struct RabbitMqBroker {
    conn: AmqpConnection,
    prefix: String,
    logical_queues: tokio::sync::Mutex<HashSet<String>>,
    /// Messages handed to a worker and not confirmed yet, by [`Delivery::entry`].
    unsettled: Mutex<HashMap<i64, Unsettled>>,
    next_entry: AtomicI64,
}

struct Unsettled {
    message: Message,
    since: Instant,
}

/// What to do with the message that was found.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Take {
    /// Confirm it: it is gone from RabbitMQ.
    Remove,
    /// Keep it unconfirmed until [`Broker::settle`].
    Lease,
}

impl RabbitMqBroker {
    pub fn new(uri: &str, prefix: &str) -> Self {
        Self {
            conn: AmqpConnection::new(uri),
            prefix: prefix.to_owned(),
            logical_queues: tokio::sync::Mutex::new(HashSet::from([DEFAULT_QUEUE.to_owned()])),
            unsettled: Mutex::default(),
            next_entry: AtomicI64::new(0),
        }
    }

    fn unsettled(&self) -> std::sync::MutexGuard<'_, HashMap<i64, Unsettled>> {
        self.unsettled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Give back the messages whose worker did not settle them in time.
    async fn return_unsettled(&self, held_for: Duration) {
        let late: Vec<Message> = self
            .unsettled()
            .extract_if(|_, held| held.since.elapsed() >= held_for)
            .map(|(_, held)| held.message)
            .collect();
        for message in late {
            // An error means a closed channel, and RabbitMQ has them back already.
            if let Err(error) = Self::requeue(vec![message]).await {
                tracing::debug!(%error, "late message not returned");
            }
        }
    }

    fn queue_name(&self, logical_queue: &str, language: TaskLanguage) -> String {
        format!(
            "{}_rustvello_broker_{}_{}",
            self.prefix, language, logical_queue
        )
    }

    /// The delay bucket a delay is rounded up to, or `None` when the delay
    /// is above the largest bucket (2^20 seconds, about 12 days).
    ///
    /// Buckets are 2^(k/2) seconds for k = 0..=40, rounded to milliseconds.
    /// Rounding up means a delayed message is never delivered early, and at
    /// most about 41 % late; a delay under one second uses the 1 s bucket.
    pub fn delay_bucket(delay: Duration) -> Option<Duration> {
        delay_bucket_ms(delay).map(Duration::from_millis)
    }

    fn wait_queue_name(target: &str, bucket_ms: u64) -> String {
        format!("{target}_delay_{bucket_ms}ms")
    }

    fn priority_rank(priority: f64) -> u8 {
        let normalized = (priority - MIN_PRIORITY) / (MAX_PRIORITY - MIN_PRIORITY);
        (normalized * f64::from(MAX_RABBITMQ_PRIORITY)).round() as u8
    }

    async fn ensure_queue(
        &self,
        logical_queue: &str,
        language: TaskLanguage,
    ) -> RustvelloResult<u32> {
        let queue_name = self.queue_name(logical_queue, language);
        let mut arguments = FieldTable::default();
        arguments.insert(
            ShortString::from("x-max-priority"),
            AMQPValue::ShortShortUInt(MAX_RABBITMQ_PRIORITY),
        );
        let channel = self.conn.channel().await.map_err(broker_err)?;
        let state = channel
            .queue_declare(
                queue_name.as_str().into(),
                QueueDeclareOptions {
                    durable: true,
                    ..QueueDeclareOptions::default()
                },
                arguments,
            )
            .await
            .map_err(broker_err)?;
        self.logical_queues
            .lock()
            .await
            .insert(logical_queue.to_owned());
        Ok(state.message_count())
    }

    /// Declare the wait queue of one delay bucket for a target queue and
    /// return its name. Expired messages are dead-lettered, through the
    /// default exchange, into the target queue.
    async fn ensure_wait_queue(&self, target: &str, bucket_ms: u64) -> RustvelloResult<String> {
        let wait_queue = Self::wait_queue_name(target, bucket_ms);
        let mut arguments = FieldTable::default();
        arguments.insert(
            ShortString::from("x-message-ttl"),
            AMQPValue::LongLongInt(i64::try_from(bucket_ms).unwrap_or(i64::MAX)),
        );
        arguments.insert(
            ShortString::from("x-dead-letter-exchange"),
            AMQPValue::LongString("".into()),
        );
        arguments.insert(
            ShortString::from("x-dead-letter-routing-key"),
            AMQPValue::LongString(target.into()),
        );
        let channel = self.conn.channel().await.map_err(broker_err)?;
        channel
            .queue_declare(
                wait_queue.as_str().into(),
                QueueDeclareOptions {
                    durable: true,
                    ..QueueDeclareOptions::default()
                },
                arguments,
            )
            .await
            .map_err(broker_err)?;
        Ok(wait_queue)
    }

    /// Publish one persistent message through the default exchange.
    async fn publish(
        &self,
        routing_key: &str,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        priority: f64,
    ) -> RustvelloResult<()> {
        let envelope = serde_json::to_vec(&MessageEnvelope {
            invocation_id: invocation_id.to_string(),
            task_id: task_id.map(ToString::to_string),
            priority,
        })
        .map_err(|error| RustvelloError::broker_err(error.to_string()))?;
        let channel = self.conn.channel().await.map_err(broker_err)?;
        // Mandatory: RabbitMQ sends back a message that no queue takes.
        let options = BasicPublishOptions {
            mandatory: true,
            ..BasicPublishOptions::default()
        };
        let confirmation = channel
            .basic_publish(
                "".into(),
                routing_key.into(),
                options,
                &envelope,
                BasicProperties::default()
                    .with_priority(Self::priority_rank(priority))
                    .with_delivery_mode(PERSISTENT),
            )
            .await
            .map_err(broker_err)?
            .await
            .map_err(broker_err)?;
        if confirmation == Confirmation::Ack(None) {
            return Ok(());
        }
        Err(RustvelloError::broker_err(format!(
            "RabbitMQ did not take the message of invocation {invocation_id} for queue \
             {routing_key}: {confirmation:?}"
        )))
    }

    /// Clear the wait queues of one target queue: every delayed message, or
    /// only those of one task.
    ///
    /// Wait queues are declared on first use, possibly by another process,
    /// so each bucket is probed with a passive declare. That closes the
    /// channel when the queue is missing, hence one scratch channel per probe.
    async fn purge_wait_queues(&self, target: &str, task_id: Option<&str>) -> RustvelloResult<()> {
        for k in 0..DELAY_BUCKETS {
            let wait_queue = Self::wait_queue_name(target, bucket_ms(k));
            let channel = self.conn.scratch_channel().await.map_err(broker_err)?;
            let state = match channel
                .queue_declare(
                    wait_queue.as_str().into(),
                    QueueDeclareOptions {
                        passive: true,
                        ..QueueDeclareOptions::default()
                    },
                    FieldTable::default(),
                )
                .await
            {
                Ok(state) => state,
                Err(error) if is_not_found(&error) => continue,
                Err(error) => return Err(broker_err(error)),
            };
            let Some(task_id) = task_id else {
                channel
                    .queue_purge(wait_queue.as_str().into(), QueuePurgeOptions::default())
                    .await
                    .map_err(broker_err)?;
                continue;
            };
            let mut held = Vec::new();
            for _ in 0..state.message_count() {
                let Some(message) = channel
                    .basic_get(
                        wait_queue.as_str().into(),
                        BasicGetOptions { no_ack: false },
                    )
                    .await
                    .map_err(broker_err)?
                else {
                    break;
                };
                let delivery = message.delivery;
                let matches = serde_json::from_slice::<MessageEnvelope>(&delivery.data)
                    .is_ok_and(|envelope| envelope.task_id.as_deref() == Some(task_id));
                if matches {
                    delivery
                        .ack(BasicAckOptions::default())
                        .await
                        .map_err(broker_err)?;
                } else {
                    held.push(delivery);
                }
            }
            // Requeued messages keep their original expiry time.
            Self::requeue(held).await?;
        }
        Ok(())
    }

    async fn requeue(deliveries: Vec<Message>) -> RustvelloResult<()> {
        for delivery in deliveries {
            delivery
                .nack(BasicNackOptions {
                    multiple: false,
                    requeue: true,
                })
                .await
                .map_err(broker_err)?;
        }
        Ok(())
    }

    async fn wait_for_requeued_messages(
        &self,
        logical_queue: &str,
        language: TaskLanguage,
        expected_count: u32,
    ) -> RustvelloResult<()> {
        // Basic.Nack has no synchronous server acknowledgement. A short,
        // bounded poll avoids exposing a transient empty queue after a
        // task/language scan has requeued deliveries.
        for _ in 0..20 {
            if self.ensure_queue(logical_queue, language).await? >= expected_count {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }

    async fn take_matching<F>(
        &self,
        logical_queue: &str,
        language: TaskLanguage,
        take: Take,
        matches: F,
    ) -> RustvelloResult<Option<Delivery>>
    where
        F: Fn(&MessageEnvelope) -> bool + Send,
    {
        let message_count = self.ensure_queue(logical_queue, language).await?;
        let channel = self.conn.channel().await.map_err(broker_err)?;
        let queue_name = self.queue_name(logical_queue, language);
        let mut held = Vec::new();
        for _ in 0..message_count {
            let Some(message) = channel
                .basic_get(
                    queue_name.as_str().into(),
                    BasicGetOptions { no_ack: false },
                )
                .await
                .map_err(broker_err)?
            else {
                break;
            };
            let delivery = message.delivery;
            let envelope: MessageEnvelope = match serde_json::from_slice(&delivery.data) {
                Ok(envelope) => envelope,
                Err(error) => {
                    delivery
                        .nack(BasicNackOptions {
                            multiple: false,
                            requeue: true,
                        })
                        .await
                        .map_err(broker_err)?;
                    Self::requeue(held).await?;
                    return Err(RustvelloError::broker_err(format!(
                        "invalid RabbitMQ broker envelope: {error}"
                    )));
                }
            };
            if matches(&envelope) {
                let entry = if take == Take::Lease {
                    let entry = self.next_entry.fetch_add(1, Ordering::Relaxed);
                    let since = Instant::now();
                    let message = delivery;
                    self.unsettled().insert(entry, Unsettled { message, since });
                    Some(entry)
                } else {
                    delivery
                        .ack(BasicAckOptions::default())
                        .await
                        .map_err(broker_err)?;
                    None
                };
                Self::requeue(held).await?;
                self.wait_for_requeued_messages(logical_queue, language, message_count - 1)
                    .await?;
                let id = InvocationId::from_string(envelope.invocation_id);
                return Ok(Some(Delivery::new(id, entry)));
            }
            held.push(delivery);
        }
        Self::requeue(held).await?;
        self.wait_for_requeued_messages(logical_queue, language, message_count)
            .await?;
        Ok(None)
    }

    async fn count_matching<F>(
        &self,
        logical_queue: &str,
        language: TaskLanguage,
        matches: F,
    ) -> RustvelloResult<usize>
    where
        F: Fn(&MessageEnvelope) -> bool + Send,
    {
        let message_count = self.ensure_queue(logical_queue, language).await?;
        let channel = self.conn.channel().await.map_err(broker_err)?;
        let queue_name = self.queue_name(logical_queue, language);
        let mut deliveries = Vec::new();
        let mut count = 0;
        for _ in 0..message_count {
            let Some(message) = channel
                .basic_get(
                    queue_name.as_str().into(),
                    BasicGetOptions { no_ack: false },
                )
                .await
                .map_err(broker_err)?
            else {
                break;
            };
            let delivery = message.delivery;
            let envelope: MessageEnvelope = match serde_json::from_slice(&delivery.data) {
                Ok(envelope) => envelope,
                Err(error) => {
                    delivery
                        .nack(BasicNackOptions {
                            multiple: false,
                            requeue: true,
                        })
                        .await
                        .map_err(broker_err)?;
                    Self::requeue(deliveries).await?;
                    return Err(RustvelloError::broker_err(format!(
                        "invalid RabbitMQ broker envelope: {error}"
                    )));
                }
            };
            count += usize::from(matches(&envelope));
            deliveries.push(delivery);
        }
        Self::requeue(deliveries).await?;
        self.wait_for_requeued_messages(logical_queue, language, message_count)
            .await?;
        Ok(count)
    }
}

#[async_trait]
impl Broker for RabbitMqBroker {
    fn backend_name(&self) -> &'static str {
        "RabbitMQ"
    }

    fn rounds_delays_up(&self) -> bool {
        true
    }

    async fn route_invocation_with_options(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
    ) -> RustvelloResult<()> {
        validate_routing(queue_name, priority)?;
        // The legacy task-less API predates language-qualified TaskIds. Keep it
        // on the Rust lane; normal application submission always supplies a task.
        let language = task_id.map_or(TaskLanguage::Rust, TaskId::language);
        self.ensure_queue(queue_name, language).await?;
        self.publish(
            &self.queue_name(queue_name, language),
            invocation_id,
            task_id,
            priority,
        )
        .await
    }

    fn supports_delayed_delivery(&self) -> bool {
        true
    }

    /// Publishes to the wait queue of the delay's bucket (the delay rounded
    /// up, see [`RabbitMqBroker::delay_bucket`]). When the bucket's TTL
    /// expires, RabbitMQ moves the message into the target queue. Both queues
    /// are durable and the message is persistent, so a worker restart during
    /// the delay neither loses nor duplicates it.
    async fn route_invocation_after(
        &self,
        invocation_id: &InvocationId,
        task_id: Option<&TaskId>,
        queue_name: &str,
        priority: f64,
        delay: Duration,
    ) -> RustvelloResult<()> {
        validate_routing(queue_name, priority)?;
        if delay.is_zero() {
            return self
                .route_invocation_with_options(invocation_id, task_id, queue_name, priority)
                .await;
        }
        let bucket = delay_bucket_ms(delay).ok_or_else(|| RustvelloError::Configuration {
            message: format!(
                "RabbitMQ delayed delivery supports delays up to {} ms; got {} ms",
                bucket_ms(DELAY_BUCKETS - 1),
                delay.as_millis()
            ),
        })?;
        let language = task_id.map_or(TaskLanguage::Rust, TaskId::language);
        // The target must exist when the first message expires into it.
        self.ensure_queue(queue_name, language).await?;
        let target = self.queue_name(queue_name, language);
        let wait_queue = self.ensure_wait_queue(&target, bucket).await?;
        self.publish(&wait_queue, invocation_id, task_id, priority)
            .await
    }

    async fn route_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        self.route_invocation_with_options(invocation_id, None, DEFAULT_QUEUE, 0.0)
            .await
    }

    async fn route_invocation_for_task(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
    ) -> RustvelloResult<()> {
        self.route_invocation_with_options(invocation_id, Some(task_id), DEFAULT_QUEUE, 0.0)
            .await
    }

    async fn retrieve_invocation_from_queue(
        &self,
        queue_name: &str,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        validate_routing(queue_name, 0.0)?;
        if let Some(task_id) = task_id {
            let language = task_id.language();
            let task_id = task_id.to_string();
            let delivery = self
                .take_matching(queue_name, language, Take::Remove, move |envelope| {
                    envelope.task_id.as_ref() == Some(&task_id)
                })
                .await?;
            return Ok(delivery.map(|delivery| delivery.invocation_id));
        }

        // Language-agnostic administrative retrieval has no cross-language
        // ordering guarantee. Worker paths always use the language API below.
        for language in TaskLanguage::ALL {
            let delivery = self
                .take_matching(queue_name, language, Take::Remove, |_| true)
                .await?;
            if let Some(delivery) = delivery {
                return Ok(Some(delivery.invocation_id));
            }
        }
        Ok(None)
    }

    async fn retrieve_invocation(
        &self,
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.retrieve_invocation_from_queue(DEFAULT_QUEUE, task_id)
            .await
    }

    async fn retrieve_invocation_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<InvocationId>> {
        validate_routing(queue_name, 0.0)?;
        let delivery = self
            .take_matching(queue_name, language, Take::Remove, |_| true)
            .await?;
        Ok(delivery.map(|delivery| delivery.invocation_id))
    }

    async fn deliver_for_language_from_queue(
        &self,
        language: TaskLanguage,
        queue_name: &str,
    ) -> RustvelloResult<Option<Delivery>> {
        validate_routing(queue_name, 0.0)?;
        self.return_unsettled(grace(DELIVERY_LEASE)).await;
        self.take_matching(queue_name, language, Take::Lease, |_| true)
            .await
    }

    async fn settle(&self, invocation_id: &InvocationId, entry: i64) -> RustvelloResult<()> {
        let held = self.unsettled().remove(&entry);
        let Some(Unsettled { message, .. }) = held else {
            return Ok(());
        };
        // An error means a closed channel: RabbitMQ gives the message to a worker
        // again, and the run refuses it.
        if let Err(error) = message.ack(BasicAckOptions::default()).await {
            tracing::debug!(%invocation_id, %error, "message of a taken run not confirmed");
        }
        Ok(())
    }

    async fn retrieve_invocation_for_language(
        &self,
        language: TaskLanguage,
    ) -> RustvelloResult<Option<InvocationId>> {
        self.retrieve_invocation_for_language_from_queue(language, DEFAULT_QUEUE)
            .await
    }

    async fn count_invocations_in_queues(
        &self,
        queue_names: &[String],
        task_id: Option<&TaskId>,
    ) -> RustvelloResult<usize> {
        let queues = if queue_names.is_empty() {
            self.logical_queues.lock().await.iter().cloned().collect()
        } else {
            queue_names.to_vec()
        };
        let mut total = 0;
        for queue_name in queues {
            validate_routing(&queue_name, 0.0)?;
            if let Some(task_id) = task_id {
                let language = task_id.language();
                let task_id = task_id.to_string();
                total += self
                    .count_matching(&queue_name, language, move |envelope| {
                        envelope.task_id.as_ref() == Some(&task_id)
                    })
                    .await?;
            } else {
                for language in TaskLanguage::ALL {
                    total += self.ensure_queue(&queue_name, language).await? as usize;
                }
            }
        }
        Ok(total)
    }

    async fn count_invocations(&self, task_id: Option<&TaskId>) -> RustvelloResult<usize> {
        self.count_invocations_in_queues(&[], task_id).await
    }

    /// Removes ready and delayed messages alike. Wait queues are cleared
    /// first, so a message that expires meanwhile is caught in its target.
    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()> {
        let queues: Vec<String> = self.logical_queues.lock().await.iter().cloned().collect();
        if let Some(task_id) = task_id {
            let task = task_id.to_string();
            for queue_name in queues {
                self.purge_wait_queues(
                    &self.queue_name(&queue_name, task_id.language()),
                    Some(&task),
                )
                .await?;
                while self
                    .retrieve_invocation_from_queue(&queue_name, Some(task_id))
                    .await?
                    .is_some()
                {}
            }
            return Ok(());
        }
        let channel = self.conn.channel().await.map_err(broker_err)?;
        for queue_name in queues {
            for language in TaskLanguage::ALL {
                self.ensure_queue(&queue_name, language).await?;
                self.purge_wait_queues(&self.queue_name(&queue_name, language), None)
                    .await?;
                channel
                    .queue_purge(
                        self.queue_name(&queue_name, language).into(),
                        QueuePurgeOptions::default(),
                    )
                    .await
                    .map_err(broker_err)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn priority_normalization_boundaries() {
        assert_eq!(RabbitMqBroker::priority_rank(-100.0), 0);
        assert_eq!(RabbitMqBroker::priority_rank(0.0), 128);
        assert_eq!(RabbitMqBroker::priority_rank(100.0), 255);
    }

    #[test]
    fn delay_buckets_grow_by_square_root_of_two_from_one_second() {
        assert_eq!(bucket_ms(0), 1_000);
        assert_eq!(bucket_ms(1), 1_414);
        assert_eq!(bucket_ms(2), 2_000);
        assert_eq!(bucket_ms(3), 2_828);
        assert_eq!(bucket_ms(40), 1_048_576_000);
        for k in 1..DELAY_BUCKETS {
            assert!(bucket_ms(k) > bucket_ms(k - 1));
        }
    }

    #[test]
    fn delay_is_rounded_up_to_the_next_bucket() {
        let bucket = |ms| RabbitMqBroker::delay_bucket(Duration::from_millis(ms));
        // Under one second waits one second.
        assert_eq!(
            RabbitMqBroker::delay_bucket(Duration::from_micros(1)),
            Some(Duration::from_millis(1_000))
        );
        assert_eq!(bucket(500), Some(Duration::from_millis(1_000)));
        // Exact bucket lengths are kept.
        assert_eq!(bucket(1_000), Some(Duration::from_millis(1_000)));
        assert_eq!(bucket(1_414), Some(Duration::from_millis(1_414)));
        assert_eq!(bucket(2_000), Some(Duration::from_millis(2_000)));
        // Anything above a bucket goes to the next one, never below the delay.
        assert_eq!(bucket(1_001), Some(Duration::from_millis(1_414)));
        assert_eq!(bucket(1_415), Some(Duration::from_millis(2_000)));
        assert_eq!(
            RabbitMqBroker::delay_bucket(Duration::from_micros(1_000_001)),
            Some(Duration::from_millis(1_414))
        );
        assert_eq!(bucket(60_000), Some(Duration::from_millis(64_000)));
        // The largest bucket is accepted; anything above it is refused.
        assert_eq!(
            bucket(1_048_576_000),
            Some(Duration::from_millis(1_048_576_000))
        );
        assert_eq!(bucket(1_048_576_001), None);
    }

    #[test]
    fn rounding_is_never_early_and_at_most_41_percent_late() {
        for ms in (1_000..2_000_000).step_by(997) {
            let delay = Duration::from_millis(ms);
            let bucket = RabbitMqBroker::delay_bucket(delay).unwrap();
            assert!(bucket >= delay, "{delay:?} rounded down to {bucket:?}");
            assert!(
                bucket.as_secs_f64() <= delay.as_secs_f64() * 1.415,
                "{delay:?} rounded up too far, to {bucket:?}"
            );
        }
    }

    #[test]
    fn wait_queue_name_names_target_and_bucket() {
        assert_eq!(
            RabbitMqBroker::wait_queue_name("test_rustvello_broker_rust_default", 1_414),
            "test_rustvello_broker_rust_default_delay_1414ms"
        );
    }

    #[test]
    fn physical_queue_includes_language_and_logical_queue() {
        let broker = RabbitMqBroker::new("amqp://localhost", "test");
        assert_eq!(
            broker.queue_name("payments", TaskLanguage::Rust),
            "test_rustvello_broker_rust_payments"
        );
        assert_eq!(
            broker.queue_name("payments", TaskLanguage::Python),
            "test_rustvello_broker_python_payments"
        );
    }
}
