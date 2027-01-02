//! The exporter as the usual variables of OpenTelemetry say.

use std::time::Duration;

use crate::OtlpLifecycleConfig;

impl OtlpLifecycleConfig {
    /// From `OTEL_EXPORTER_OTLP_ENDPOINT`, `_HEADERS`, `_TIMEOUT` (milliseconds) and
    /// `_PROTOCOL`, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` and
    /// `OTEL_SDK_DISABLED`. `None`: there is no endpoint, or it is switched off.
    ///
    /// The service name and the resource attributes count for what a store tells;
    /// workers say themselves who they are.
    pub fn from_env() -> Result<Option<Self>, String> {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    fn from_vars(var: impl Fn(&str) -> Option<String>) -> Result<Option<Self>, String> {
        // An empty one counts as not set.
        let var = |name: &str| {
            var(name)
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        if var("OTEL_SDK_DISABLED").is_some_and(|value| value.eq_ignore_ascii_case("true")) {
            return Ok(None);
        }
        let Some(endpoint) = var("OTEL_EXPORTER_OTLP_ENDPOINT") else {
            return Ok(None);
        };
        let protocol = var("OTEL_EXPORTER_OTLP_PROTOCOL");
        if let Some(other) = protocol.filter(|protocol| protocol != "http/protobuf") {
            return Err(format!(
                "OTEL_EXPORTER_OTLP_PROTOCOL is {other}: only http/protobuf is spoken here"
            ));
        }
        let mut config = Self::new(endpoint, "");
        let headers = var("OTEL_EXPORTER_OTLP_HEADERS").unwrap_or_default();
        // An error names the variable only: the value can be a secret.
        config.headers =
            Some(pairs(&headers).ok_or("OTEL_EXPORTER_OTLP_HEADERS is no list of name=value")?);
        if let Some(timeout) = var("OTEL_EXPORTER_OTLP_TIMEOUT") {
            let millis = timeout.parse::<u64>().ok().filter(|millis| *millis > 0);
            config.export_timeout = Duration::from_millis(
                millis.ok_or("OTEL_EXPORTER_OTLP_TIMEOUT is no number of milliseconds")?,
            );
        }
        let resource = var("OTEL_RESOURCE_ATTRIBUTES").unwrap_or_default();
        config.resource =
            pairs(&resource).ok_or("OTEL_RESOURCE_ATTRIBUTES is no list of name=value")?;
        let service = var("OTEL_SERVICE_NAME").map(|name| ("service.name".to_owned(), name));
        config.resource.extend(service);
        config.validate()?;
        Ok(Some(config))
    }
}

/// `name=value,name=value`, with `%20` and the like in the values.
fn pairs(list: &str) -> Option<Vec<(String, String)>> {
    let parts = list.split(',').map(str::trim);
    parts
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (name, value) = part.split_once('=')?;
            let name = name.trim();
            (!name.is_empty()).then_some(())?;
            Some((name.to_owned(), decoded(value.trim())?))
        })
        .collect()
}

fn decoded(text: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.bytes();
    while let Some(byte) = rest.next() {
        if byte != b'%' {
            bytes.push(byte);
            continue;
        }
        let high = char::from(rest.next()?).to_digit(16)?;
        let low = char::from(rest.next()?).to_digit(16)?;
        bytes.push(u8::try_from(high * 16 + low).ok()?);
    }
    String::from_utf8(bytes).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(vars: &[(&str, &str)]) -> Result<Option<OtlpLifecycleConfig>, String> {
        OtlpLifecycleConfig::from_vars(|name| {
            let found = vars.iter().find(|(known, _)| *known == name);
            found.map(|(_, value)| (*value).to_owned())
        })
    }

    #[test]
    fn nothing_is_exported_without_an_endpoint() {
        assert!(read(&[]).unwrap().is_none());
        assert!(read(&[("OTEL_EXPORTER_OTLP_ENDPOINT", " ")])
            .unwrap()
            .is_none());
        let off = [
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318"),
            ("OTEL_SDK_DISABLED", "true"),
        ];
        assert!(read(&off).unwrap().is_none());
    }

    #[test]
    fn the_usual_variables_are_read_and_headers_stay_secret() {
        let config = read(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318/"),
            (
                "OTEL_EXPORTER_OTLP_HEADERS",
                "authorization=Bearer%20hush, x-team=shop",
            ),
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "2500"),
            ("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment=test"),
            ("OTEL_SERVICE_NAME", "shop-store"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(config.endpoint, "http://127.0.0.1:4318");
        assert_eq!(config.export_timeout, Duration::from_millis(2_500));
        let pair = |name: &str, value: &str| (name.to_owned(), value.to_owned());
        assert_eq!(
            config.headers,
            Some(vec![
                pair("authorization", "Bearer hush"),
                pair("x-team", "shop"),
            ])
        );
        assert_eq!(
            config.resource,
            [
                pair("deployment.environment", "test"),
                pair("service.name", "shop-store"),
            ]
        );
        assert!(!format!("{config:?}").contains("hush"));
    }

    #[test]
    fn what_cannot_be_understood_is_an_error_without_the_value() {
        let endpoint = ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318");
        for (name, value) in [
            ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
            ("OTEL_EXPORTER_OTLP_HEADERS", "hush"),
            ("OTEL_EXPORTER_OTLP_HEADERS", "bad name=hush"),
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "soon"),
        ] {
            let error = read(&[endpoint, (name, value)]).unwrap_err();
            assert!(!error.contains("hush"), "{error}");
        }
    }
}
