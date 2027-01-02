//! What a store tells that looks after itself: its events as log records, how its
//! keepers do as gauges.

use opentelemetry::logs::{AnyValue, LogRecord, Logger, Severity};
use opentelemetry::{Key, KeyValue};
use opentelemetry_proto::tonic::metrics::v1::{number_data_point::Value, ResourceMetrics};
use opentelemetry_proto::transform::common::tonic::ResourceAttributesWithSchema;
use opentelemetry_sdk::logs::{SdkLogRecord, SdkLogger};
use opentelemetry_sdk::Resource;
use rustvello_core::gauges::{
    footing_level, risk_level, StoreGauges, STORE_FLUSH_METRIC, STORE_FOOTING_METRIC,
    STORE_REFUGE_METRIC, STORE_RISK_METRIC,
};
use rustvello_core::observability::{StoreEvent, StoreSource};
use rustvello_core::store_story::{Footing, Risk};

use crate::transport::{worker_metric, Observation};
use crate::{system_time, SystemTime, MAPPING_REVISION};

/// The keeper process. `more` comes from the settings of the exporter and wins.
pub(super) fn resource(
    source: &StoreSource,
    more: &[(String, String)],
) -> ResourceAttributesWithSchema {
    let own = [
        KeyValue::new("service.name", "rustvello"),
        KeyValue::new("service.instance.id", source.keeper.clone()),
        KeyValue::new("host.name", source.host.clone()),
        KeyValue::new("process.pid", i64::from(source.pid)),
    ];
    let more = more
        .iter()
        .map(|(name, value)| KeyValue::new(name.clone(), value.clone()));
    // Of two with one name the later one stays.
    let resource = Resource::builder_empty()
        .with_attributes(own)
        .with_attributes(more)
        .build();
    (&resource).into()
}

fn footing_name(footing: Footing) -> &'static str {
    match footing {
        Footing::Disk => "disk",
        Footing::Memory => "memory",
        Footing::CatchingUp => "catching_up",
        Footing::Nothing => "nothing",
        _ => "unknown",
    }
}

fn text(name: &'static str, value: impl Into<String>) -> (Key, AnyValue) {
    let value: String = value.into();
    (Key::new(name), AnyValue::from(value))
}

/// One event as a log record: its name says what happened, its facts are
/// attributes `rustvello.store.<fact>`, whole numbers as numbers.
pub(super) fn log(logger: &SdkLogger, told: &StoreEvent) -> Result<SdkLogRecord, String> {
    let event = &told.event;
    let name = event.kind.event_name();
    let (severity, risk) = match event.risk {
        Risk::None => (Severity::Info, "none"),
        Risk::Watch => (Severity::Warn, "watch"),
        Risk::High => (Severity::Error, "high"),
    };
    let mut attributes = vec![
        text("telemetry.mapping.revision", MAPPING_REVISION),
        text("rustvello.store.told_by", told.source.keeper.clone()),
        text("rustvello.store.footing", footing_name(told.footing)),
        text("rustvello.store.risk", risk),
    ];
    if !told.source.store.is_empty() {
        attributes.push(text("rustvello.store.id", told.source.store.clone()));
    }
    // Without it the event is about the whole store.
    if let Some(keeper) = &event.keeper {
        attributes.push(text("rustvello.store.keeper", keeper.clone()));
    }
    attributes.extend(event.facts.iter().map(|(name, value)| {
        let value = value
            .parse::<i64>()
            .map_or_else(|_| AnyValue::from(value.clone()), AnyValue::from);
        (Key::from(format!("rustvello.store.{name}")), value)
    }));
    let mut record = logger.create_log_record();
    record.set_event_name(name);
    record.set_body(event.text.clone().into());
    record.set_timestamp(system_time(event.at)?);
    record.set_observed_timestamp(SystemTime::now());
    record.set_severity_number(severity);
    record.set_severity_text(severity.name());
    record.add_attributes(attributes);
    Ok(record)
}

/// One metric with one data point for each number that is known.
pub(super) fn metrics(
    gauges: &StoreGauges,
    resource: &ResourceAttributesWithSchema,
) -> Result<Vec<ResourceMetrics>, String> {
    let time = system_time(gauges.measured_at)?;
    let metric = |name: &str, about: &str, unit: &str, value: Value| {
        let keeper = KeyValue::new("rustvello.store.keeper", gauges.source.keeper.clone());
        let data = Observation::new(vec![keeper], (time, time))?.gauge(value);
        Ok::<_, String>(worker_metric(resource, name, about, unit, data))
    };
    let mut metrics = Vec::with_capacity(4);
    if let Some(level) = footing_level(gauges.footing) {
        metrics.push(metric(
            STORE_FOOTING_METRIC,
            "What answers stand on: 0 the disk, 1 memory while the disk catches up, 2 memory",
            "1",
            Value::AsInt(i64::from(level)),
        )?);
    }
    metrics.push(metric(
        STORE_REFUGE_METRIC,
        "What only the memory of the machine has",
        "By",
        Value::AsInt(i64::try_from(gauges.refuge_bytes).unwrap_or(i64::MAX)),
    )?);
    if let Some(flush) = gauges.flush {
        metrics.push(metric(
            STORE_FLUSH_METRIC,
            "Mean time of a flush to the disk since the last measurement",
            "s",
            Value::AsDouble(flush.as_secs_f64()),
        )?);
    }
    metrics.push(metric(
        STORE_RISK_METRIC,
        "0 none, 1 one more fault can lose something, 2 something is lost or on one memory only",
        "1",
        Value::AsInt(i64::from(risk_level(gauges.risk))),
    )?);
    Ok(metrics)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use opentelemetry_proto::tonic::common::v1::{any_value, KeyValue as Attribute};
    use opentelemetry_proto::tonic::metrics::v1::metric;
    use rustvello_core::observability::LifecycleEvent;
    use rustvello_core::store_story::{StoryEvent, StoryKind};

    use crate::{OtlpLifecycleConfig, OtlpLifecycleExporter};

    use super::*;

    fn source() -> StoreSource {
        StoreSource {
            store: "store-1".to_owned(),
            keeper: "a:7717".to_owned(),
            host: "keeper-1.example.org".to_owned(),
            pid: 7,
        }
    }

    fn event(kind: StoryKind, risk: Risk, footing: Footing) -> LifecycleEvent {
        LifecycleEvent::Store(Box::new(StoreEvent {
            source: source(),
            footing,
            event: StoryEvent {
                at: chrono::DateTime::from_timestamp(1_798_000_000, 0).unwrap(),
                keeper: Some("a:7717".to_owned()),
                kind,
                risk,
                text: "The disk is slow.".to_owned(),
                facts: vec![
                    ("bytes".to_owned(), "4096".to_owned()),
                    ("why".to_owned(), "a flush takes 4 s".to_owned()),
                ],
            },
        }))
    }

    fn get<'a>(attributes: &'a [Attribute], name: &str) -> Option<&'a any_value::Value> {
        let found = attributes.iter().find(|attribute| attribute.key == name);
        found?.value.as_ref()?.value.as_ref()
    }

    fn is_text(value: Option<&any_value::Value>, wanted: &str) -> bool {
        matches!(value, Some(any_value::Value::StringValue(text)) if text == wanted)
    }

    /// Nothing listens there and nothing is sent: the tests look at what waits.
    fn exporter() -> OtlpLifecycleExporter {
        let mut config = OtlpLifecycleConfig::new("http://127.0.0.1:1", "token");
        config.resource = vec![("service.name".to_owned(), "shop-store".to_owned())];
        OtlpLifecycleExporter::new(config).unwrap()
    }

    #[test]
    fn a_time_without_a_disk_is_three_records_with_their_severity() {
        let mut exporter = exporter();
        for told in [
            event(StoryKind::OnMemory, Risk::High, Footing::Memory),
            event(StoryKind::DiskBack, Risk::Watch, Footing::CatchingUp),
            event(StoryKind::Reconciled, Risk::None, Footing::Disk),
        ] {
            exporter.map(&told).unwrap();
        }
        let logs = &exporter.pending.logs;
        let records: Vec<_> = logs
            .iter()
            .map(|one| &one.scope_logs[0].log_records[0])
            .collect();
        let names: Vec<_> = records
            .iter()
            .map(|record| (record.event_name.as_str(), record.severity_text.as_str()))
            .collect();
        assert_eq!(
            names,
            [
                ("rustvello.store.on_memory", "ERROR"),
                ("rustvello.store.disk_back", "WARN"),
                ("rustvello.store.reconciled", "INFO"),
            ]
        );
        let attributes = &records[0].attributes;
        assert!(is_text(
            get(attributes, "rustvello.store.footing"),
            "memory"
        ));
        assert!(is_text(get(attributes, "rustvello.store.keeper"), "a:7717"));
        assert!(is_text(
            get(attributes, "rustvello.store.why"),
            "a flush takes 4 s"
        ));
        assert!(matches!(
            get(attributes, "rustvello.store.bytes"),
            Some(any_value::Value::IntValue(4_096))
        ));
        let resource = &logs[0].resource.as_ref().unwrap().attributes;
        assert!(is_text(get(resource, "service.name"), "shop-store"));
        assert!(is_text(get(resource, "service.instance.id"), "a:7717"));
    }

    #[test]
    fn gauges_tell_only_what_is_known() {
        let mut exporter = exporter();
        let mut gauges = StoreGauges {
            source: source(),
            measured_at: chrono::DateTime::from_timestamp(1_798_000_000, 0).unwrap(),
            footing: Footing::Memory,
            risk: Risk::Watch,
            refuge_bytes: 4_096,
            flush: Some(Duration::from_millis(250)),
        };
        let told = LifecycleEvent::StoreGauges(Box::new(gauges.clone()));
        exporter.map(&told).unwrap();
        let points: Vec<(String, Value)> = std::mem::take(&mut exporter.pending.metrics)
            .into_iter()
            .map(|one| {
                let found = one.scope_metrics[0].metrics[0].clone();
                let Some(metric::Data::Gauge(gauge)) = found.data else {
                    panic!("expected a gauge")
                };
                (found.name, gauge.data_points[0].value.unwrap())
            })
            .collect();
        let wanted = [
            (STORE_FOOTING_METRIC, Value::AsInt(2)),
            (STORE_REFUGE_METRIC, Value::AsInt(4_096)),
            (STORE_FLUSH_METRIC, Value::AsDouble(0.25)),
            (STORE_RISK_METRIC, Value::AsInt(1)),
        ];
        assert_eq!(points, wanted.map(|(name, value)| (name.to_owned(), value)));

        gauges.footing = Footing::Nothing;
        gauges.flush = None;
        let told = LifecycleEvent::StoreGauges(Box::new(gauges));
        exporter.map(&told).unwrap();
        assert_eq!(exporter.pending.metrics.len(), 2);
    }
}
