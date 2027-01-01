//! The gauges of an application as OTLP metrics.

use opentelemetry::KeyValue;
use opentelemetry_proto::tonic::metrics::v1::{number_data_point::Value, ResourceMetrics};
use opentelemetry_proto::transform::common::tonic::ResourceAttributesWithSchema;
use opentelemetry_sdk::Resource;
use rustvello_core::gauges::{
    AppGauges, ACTIVE_RUNNERS_METRIC, QUEUE_OLDEST_WAITING_METRIC, QUEUE_WAITING_METRIC,
    RUNS_RUNNING_METRIC,
};

use crate::system_time;
use crate::transport::{worker_metric, Observation};

/// One metric with one data point for each number that is known, so that the
/// receiver's count of rejected points can be compared with what was sent.
///
/// The resource is the application, not the worker that measured: the next worker
/// goes on with the same series.
pub(super) fn metrics(gauges: &AppGauges) -> Result<Vec<ResourceMetrics>, String> {
    let resource = Resource::builder_empty()
        .with_attributes(app_attributes(&gauges.app_id))
        .build();
    let resource: ResourceAttributesWithSchema = (&resource).into();
    let time = system_time(gauges.measured_at)?;
    let metric = |name: &str, about: &str, unit: &str, queue: Option<&str>, value: Value| {
        let mut attributes = vec![KeyValue::new("rustvello.app.id", gauges.app_id.clone())];
        if let Some(queue) = queue {
            attributes.push(KeyValue::new("rustvello.queue", queue.to_owned()));
        }
        let data = Observation::new(attributes, (time, time))?.gauge(value);
        Ok::<_, String>(worker_metric(&resource, name, about, unit, data))
    };

    let mut metrics = Vec::with_capacity(2 * gauges.queues.len() + 2);
    for queue in &gauges.queues {
        metrics.push(metric(
            QUEUE_WAITING_METRIC,
            "Runs a worker could take now",
            "{run}",
            Some(&queue.queue),
            whole(queue.waiting),
        )?);
        if let Some(oldest) = queue.oldest_waiting {
            metrics.push(metric(
                QUEUE_OLDEST_WAITING_METRIC,
                "How long the oldest waiting run waits",
                "s",
                Some(&queue.queue),
                Value::AsDouble(oldest.as_secs_f64()),
            )?);
        }
    }
    if let Some(running) = gauges.running {
        metrics.push(metric(
            RUNS_RUNNING_METRIC,
            "Runs that are running",
            "{run}",
            None,
            whole(running),
        )?);
    }
    if let Some(runners) = gauges.active_runners {
        metrics.push(metric(
            ACTIVE_RUNNERS_METRIC,
            "Runners with a recent heartbeat",
            "{runner}",
            None,
            whole(runners),
        )?);
    }
    Ok(metrics)
}

fn whole(count: usize) -> Value {
    Value::AsInt(i64::try_from(count).unwrap_or(i64::MAX))
}

/// The attributes that every metric of an application has on its resource.
pub(super) fn app_attributes(app_id: &str) -> [KeyValue; 3] {
    [
        KeyValue::new("service.name", "rustvello"),
        KeyValue::new("service.namespace", app_id.to_owned()),
        KeyValue::new("rustvello.app.id", app_id.to_owned()),
    ]
}
