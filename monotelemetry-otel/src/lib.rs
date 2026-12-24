use monotelemetry::__private::Origin;
use monotelemetry::Baggage;
use monotelemetry::Event;
use monotelemetry::Sink;
pub use opentelemetry;
use opentelemetry::InstrumentationScope;
use opentelemetry::KeyValue;
use opentelemetry::logs::AnyValue;
use opentelemetry::logs::LogRecord as _;
use opentelemetry::logs::Logger as _;
use opentelemetry::logs::LoggerProvider as _;
use opentelemetry::logs::Severity;
use opentelemetry::trace::TraceContextExt as _;
pub use opentelemetry_sdk;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::SdkLogger;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::resource::EnvResourceDetector;
use serde_json::Value;

#[cfg(feature = "otlp")]
mod http;

#[cfg(feature = "trace")]
mod span;
#[cfg(feature = "trace")]
pub use span::SpanEvents;

#[derive(Clone, Debug)]
pub struct OtelSink {
    logger: SdkLogger,
    provider: SdkLoggerProvider,
}

impl OtelSink {
    pub fn new(scope: InstrumentationScope, provider: SdkLoggerProvider) -> Self {
        Self {
            logger: provider.logger_with_scope(scope),
            provider,
        }
    }

    pub fn flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        self.provider.force_flush()
    }

    pub fn shutdown(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        self.provider.shutdown()
    }
}

pub fn resource(source: &Baggage) -> Resource {
    let mut attributes = Vec::new();
    for (key, name) in [
        ("service", "service.name"),
        ("version", "service.version"),
        ("instance_id", "service.instance.id"),
        ("env", "deployment.environment.name"),
        ("region", "cloud.region"),
        ("zone", "cloud.availability_zone"),
        ("host", "host.name"),
        ("process_id", "process.pid"),
        ("cluster", "k8s.cluster.name"),
        ("namespace", "k8s.namespace.name"),
        ("pod", "k8s.pod.name"),
        ("container", "k8s.container.name"),
    ] {
        let value = match (source.get(name), source.get(key)) {
            (Some(value), _) => value,
            (None, Some("prod")) if key == "env" => "production",
            (None, Some(value)) => value,
            (None, None) => continue,
        };
        if key == "process_id" {
            if value.bytes().all(|c| c.is_ascii_digit())
                && let Ok(pid) = value.parse::<i64>()
                && pid > 0
            {
                attributes.push(KeyValue::new(name, pid));
            }
        } else if !value.is_empty() {
            attributes.push(KeyValue::new(name, value.to_owned()));
        }
    }
    let mut builder = Resource::builder()
        .with_attributes(attributes)
        .with_detector(Box::new(EnvResourceDetector::new()));
    if let Ok(name) = std::env::var("OTEL_SERVICE_NAME")
        && !name.is_empty()
    {
        builder = builder.with_service_name(name);
    }
    builder.build()
}

impl Sink for OtelSink {
    fn enabled(&self, _name: &str) -> bool {
        !opentelemetry::Context::is_current_telemetry_suppressed()
    }

    fn emit(&self, event: &Event<'_>) {
        const MAX_DEPTH: u8 = 24;

        let mut record = self.logger.create_log_record();
        record.set_timestamp(event.time.into());
        record.set_event_name(event.name);

        let origin = monotelemetry::__private::origin(event);
        let mut body = std::collections::HashMap::with_capacity(event.body.len());
        for (key, field) in event.body.unique() {
            body.insert(
                opentelemetry::Key::new(key.to_owned()),
                any_value(field.to_owned_value(), MAX_DEPTH),
            );
        }
        if let Origin::Log { level, error_key } = origin {
            record.set_severity_text(level);
            if let Some(number) = severity(level) {
                record.set_severity_number(number);
            }
            if let Some(message) = body.get("message") {
                record.set_body(message.clone());
            }
            if let Some(key) = error_key
                && let Some(message) = body.get(key.as_ref())
            {
                record.add_attribute("exception.message", message.clone());
            }
            if let Some(component) = event.source.get("component") {
                record.set_target(component.to_owned());
            }
        }
        let context = opentelemetry::Context::current();
        #[cfg(feature = "trace")]
        let original = context.get::<span::Original>();
        let location = event.source.get("location");
        #[cfg(feature = "trace")]
        let location = match original {
            Some(original) => {
                let attrs = match (original.flat, body.get("attributes")) {
                    (true, _) => Some(&body),
                    (false, Some(AnyValue::Map(attrs))) => Some(attrs.as_ref()),
                    _ => None,
                };
                if let Some(attrs) = attrs {
                    for (key, value) in attrs {
                        if !matches!(key.as_str(), "mtel.body" | "mtel.source" | "mtel.context") {
                            record.add_attribute(key.clone(), value.clone());
                        }
                    }
                }
                None
            }
            None => location,
        };
        record.add_attribute("mtel.body", AnyValue::Map(Box::new(body)));
        for (name, fields) in [
            ("mtel.source", event.source),
            ("mtel.context", event.context),
        ] {
            let values: AnyValue = fields
                .iter()
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect();
            record.add_attribute(name, values);
        }

        if let Some(location) = location
            && let Some((file, suffix)) = location.rsplit_once(':')
            && !file.trim().is_empty()
            && !file
                .rsplit_once(':')
                .is_some_and(|(_, n)| n.bytes().all(|b| b.is_ascii_digit()))
            && suffix.bytes().all(|b| b.is_ascii_digit())
            && let Ok(line) = suffix.parse::<u32>()
            && line > 0
        {
            record.add_attribute("code.file.path", file.to_owned());
            record.add_attribute("code.line.number", i64::from(line));
        }
        let span = context.span();
        let active = span.span_context();
        let _guard;
        if active.is_valid() {
            record.set_trace_context(
                active.trace_id(),
                active.span_id(),
                Some(active.trace_flags()),
            );
        } else if context.has_active_span() {
            _guard = opentelemetry::Context::new().attach();
        }
        #[cfg(feature = "trace")]
        if let Some(original) = original {
            let logger = self.provider.logger_with_scope(original.scope.clone());
            logger.emit(record);
            return;
        }
        self.logger.emit(record);
    }
}

fn severity(text: &str) -> Option<Severity> {
    match text {
        "TRACE" => Some(Severity::Trace),
        "DEBUG" => Some(Severity::Debug),
        "INFO" => Some(Severity::Info),
        "WARN" => Some(Severity::Warn),
        "ERROR" => Some(Severity::Error),
        _ => None,
    }
}

fn any_value(value: Value, depth: u8) -> AnyValue {
    match value {
        Value::Null => "null".into(),
        Value::Bool(value) => value.into(),
        Value::String(value) => value.into(),
        Value::Number(value) => {
            if let Some(n) = value.as_i64() {
                return n.into();
            }
            if value.is_f64()
                && let Some(n) = value.as_f64()
            {
                return n.into();
            }
            value.to_string().into()
        }
        Value::Array(_) | Value::Object(_) if depth == 0 => "null".into(),
        Value::Array(items) => items.into_iter().map(|v| any_value(v, depth - 1)).collect(),
        Value::Object(map) => map
            .into_iter()
            .map(|(k, v)| (k, any_value(v, depth - 1)))
            .collect(),
    }
}
