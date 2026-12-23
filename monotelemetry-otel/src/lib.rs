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

#[derive(Clone, Debug)]
pub struct OtelSink {
    logger: SdkLogger,
}

impl OtelSink {
    pub fn new(scope: InstrumentationScope, provider: SdkLoggerProvider) -> Self {
        Self {
            logger: provider.logger_with_scope(scope),
        }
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

        let mut trace = TraceId::INVALID;
        let mut flags = None;
        if let Some(raw) = hex(event.context.get("trace_id"), 32)
            && let Ok(id) = TraceId::from_hex(raw)
            && id != TraceId::INVALID
        {
            trace = id;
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

        for (key, field) in event.body.unique() {
            let value = field.to_owned_value();
            if key == "message"
                && let Value::String(message) = value
            {
                record.set_body(message.into());
                continue;
            }
            if key == "level"
                && let Some(level) = severity(&value)
            {
                record.set_severity_number(level);
                record.set_severity_text(level.name());
                continue;
            }
            record.add_attribute(key.to_owned(), any_value(value, MAX_DEPTH));
        }
        let component = event.source.get("component");
        let (file, line) = match event.source.get("location") {
            Some(location) => {
                if let Some((file, suffix)) = location.rsplit_once(':')
                    && let Ok(line) = suffix.parse::<u32>()
                {
                    ((!file.is_empty()).then_some(file), Some(line))
                } else {
                    (Some(location), None)
                }
            }
            None => (None, None),
        };
        if let Some(component) = component
            && event.body.get("component").is_none()
        {
            record.add_attribute("component", component.to_owned());
        }
        if let Some(file) = file
            && event.body.get("code.file.path").is_none()
        {
            record.add_attribute("code.file.path", file.to_owned());
        }
        if let Some(line) = line
            && event.body.get("code.line.number").is_none()
        {
            record.add_attribute("code.line.number", i64::from(line));
        }
        for (key, value) in event.context.iter() {
            if event.body.get(key).is_some() {
                continue;
            }
            match key {
                "trace_id" if trace != TraceId::INVALID => {}
                "trace_flags" if flags.is_some() => {}
                "component" if component.is_some() => {}
                "code.file.path" if file.is_some() => {}
                "code.line.number" if line.is_some() => {}
                _ => record.add_attribute(key.to_owned(), value.to_owned()),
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
