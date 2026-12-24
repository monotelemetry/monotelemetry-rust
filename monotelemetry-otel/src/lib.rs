use monotelemetry::Baggage;
use monotelemetry::Event;
use monotelemetry::Sink;
pub use opentelemetry;
use opentelemetry::InstrumentationScope;
use opentelemetry::KeyValue;
use opentelemetry::SpanId;
use opentelemetry::TraceFlags;
use opentelemetry::TraceId;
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
use serde_json::Value;

#[cfg(feature = "otlp")]
mod http;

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
    let attributes = source
        .iter()
        .filter(|(key, _)| !matches!(*key, "component" | "location"))
        .map(|(key, value)| {
            let key = match key {
                "service" if source.get("service.name").is_none() => "service.name",
                "version" if source.get("service.version").is_none() => "service.version",
                "instance_id" if source.get("service.instance.id").is_none() => {
                    "service.instance.id"
                }
                "env"
                    if source.get("deployment.environment.name").is_none()
                        && source.get("deployment.environment").is_none() =>
                {
                    "deployment.environment.name"
                }
                "region" if source.get("cloud.region").is_none() => "cloud.region",
                key => key,
            };
            KeyValue::new(key.to_owned(), value.to_owned())
        });
    Resource::builder().with_attributes(attributes).build()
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

        if let Some(raw) = hex(event.context.get("trace_id"), 32)
            && let Ok(id) = TraceId::from_hex(raw)
            && id != TraceId::INVALID
        {
            let trace = id;
            let mut flags = None;
            if let Some(raw) = hex(event.context.get("trace_flags"), 2)
                && let Ok(bits) = u8::from_str_radix(raw, 16)
            {
                flags = Some(TraceFlags::new(bits));
            }
            opentelemetry::Context::map_current(|context| {
                let span = context.span();
                let active = span.span_context();
                if active.is_valid() && !active.is_remote() && active.trace_id() == trace {
                    record.set_trace_context(trace, active.span_id(), Some(active.trace_flags()));
                } else {
                    record.set_trace_context(trace, SpanId::INVALID, flags);
                }
            });
        }

        let mut body = std::collections::HashMap::with_capacity(event.body.len());
        for (key, field) in event.body.unique() {
            let value = field.to_owned_value();
            if key == "message"
                && let Value::String(message) = &value
            {
                record.set_body(message.clone().into());
            }
            if key == "level"
                && let Some(level) = severity(&value)
            {
                record.set_severity_number(level);
                record.set_severity_text(level.name());
            }
            body.insert(key.to_owned().into(), any_value(value, MAX_DEPTH));
        }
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

        if let Some(location) = event.source.get("location") {
            if let Some((file, suffix)) = location.rsplit_once(':')
                && let Ok(line) = suffix.parse::<u32>()
            {
                if !file.is_empty() {
                    record.add_attribute("code.file.path", file.to_owned());
                }
                record.add_attribute("code.line.number", i64::from(line));
            } else {
                record.add_attribute("code.file.path", location.to_owned());
            }
        }
        self.logger.emit(record);
    }
}

fn hex(value: Option<&str>, len: usize) -> Option<&str> {
    value.filter(|s| s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn severity(value: &Value) -> Option<Severity> {
    match value.as_str()? {
        "trace" => Some(Severity::Trace),
        "debug" => Some(Severity::Debug),
        "info" => Some(Severity::Info),
        "warn" => Some(Severity::Warn),
        "error" => Some(Severity::Error),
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
