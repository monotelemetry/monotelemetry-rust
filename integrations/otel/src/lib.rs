// Copyright 2026 MonoTelemetry Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

use std::collections::HashMap;

use monotelemetry::__private::Origin;
use monotelemetry::Event;
use monotelemetry::Sink;
pub use opentelemetry;
use opentelemetry::InstrumentationScope;
use opentelemetry::Key;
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
use serde_json::Map;
use serde_json::Value;

#[cfg(feature = "trace")]
mod span;
#[cfg(feature = "trace")]
pub use self::span::SpanEvents;

#[cfg(feature = "otlp")]
mod http;

#[derive(Clone, Debug)]
pub struct OtelSink {
    logger: SdkLogger,
    provider: SdkLoggerProvider,
    resource: Option<Resource>,
}

impl OtelSink {
    pub fn new(scope: InstrumentationScope, provider: SdkLoggerProvider) -> Self {
        Self {
            logger: provider.logger_with_scope(scope),
            provider,
            resource: None,
        }
    }

    pub fn with_resource(mut self, resource: Resource) -> Self {
        self.resource = Some(resource);
        self
    }

    pub fn flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        self.provider.force_flush()
    }

    pub fn shutdown(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        self.provider.shutdown()
    }
}

const RESOURCE_KEYS: &[(&str, &str)] = &[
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
];

fn resource_value(key: &str, value: &Value) -> Option<opentelemetry::Value> {
    match key {
        "process_id" | "process.pid" => {
            let pid = match value {
                Value::Number(n) => n.as_i64()?,
                Value::String(text) if text.bytes().all(|b| b.is_ascii_digit()) => {
                    text.parse().ok()?
                }
                _ => return None,
            };
            (pid > 0).then(|| pid.into())
        }
        "env" if value == "prod" => Some("production".into()),
        _ => {
            let text = value.as_str()?;
            (!text.trim().is_empty()).then(|| text.to_owned().into())
        }
    }
}

pub fn resource(source: &Map<String, Value>) -> Resource {
    let mut attributes = Vec::new();
    for &(key, name) in RESOURCE_KEYS {
        for field in [name, key] {
            if let Some(value) = source.get(field)
                && let Some(value) = resource_value(field, value)
            {
                attributes.push(KeyValue::new(name, value));
                break;
            }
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
        record.set_body(event.name.into());

        let origin = monotelemetry::__private::origin();
        let mut body = HashMap::with_capacity(event.body.len());
        for (key, field) in event.body.unique() {
            body.insert(
                Key::new(key.to_owned()),
                any_value(field.to_owned_value(), MAX_DEPTH),
            );
        }
        let mut source = HashMap::with_capacity(event.source.len());
        for (key, field) in event.source.unique() {
            let value = field.to_owned_value();
            if let Some(resource) = &self.resource
                && let Some(&(_, name)) = RESOURCE_KEYS
                    .iter()
                    .find(|&&(alias, name)| key == alias || key == name)
                && let Some(mapped) = resource_value(key, &value)
                && resource.get(&Key::new(name)).as_ref() == Some(&mapped)
            {
                continue;
            }
            source.insert(Key::new(key.to_owned()), any_value(value, MAX_DEPTH));
        }
        if let Origin::Log { level, error_key } = origin {
            record.set_severity_text(level);
            if let Some(number) = severity(level) {
                record.set_severity_number(number);
            }
            if matches!(body.get("level"), Some(AnyValue::String(value)) if value.as_str().eq_ignore_ascii_case(level))
            {
                body.remove("level");
            }
            if let Some(key) = error_key
                && let Some(message) = body.remove(key.as_ref())
            {
                record.add_attribute("exception.message", message);
            }
            if let Some(message) = body.remove("message") {
                record.set_body(message);
            }
            if let Some(AnyValue::String(component)) = source.get("component")
                && !component.as_str().is_empty()
            {
                record.set_target(component.as_str().to_owned());
                source.remove("component");
            }
        }
        let context = opentelemetry::Context::current();
        #[cfg(feature = "trace")]
        let original = context.get::<span::Original>();
        #[cfg(feature = "trace")]
        if let Some(original) = original {
            if matches!(source.get("component"), Some(AnyValue::String(value)) if value.as_str() == original.scope.name())
            {
                source.remove("component");
            }
            let attrs = if original.flat {
                Some(&mut body)
            } else if let Some(AnyValue::Map(attrs)) = body.get_mut("attributes") {
                Some(attrs.as_mut())
            } else {
                None
            };
            if let Some(attrs) = attrs {
                for (key, value) in attrs
                    .extract_if(|key, _| !matches!(key.as_str(), "body" | "source" | "context"))
                {
                    record.add_attribute(key, value);
                }
                if !original.flat && attrs.is_empty() {
                    body.remove("attributes");
                }
            }
        }
        if let Some(AnyValue::String(location)) = source.get("location")
            && let Some((file, suffix)) = location.as_str().rsplit_once(':')
            && !file.trim().is_empty()
            && !file
                .rsplit_once(':')
                .is_some_and(|(_, n)| n.bytes().all(|b| b.is_ascii_digit()))
            && suffix.bytes().all(|b| b.is_ascii_digit())
            && let Ok(line) = suffix.parse::<u32>()
            && line > 0
        {
            let mut mapped = true;
            for (name, value) in [
                ("code.file.path", AnyValue::from(file.to_owned())),
                ("code.line.number", AnyValue::Int(i64::from(line))),
            ] {
                let existing = record
                    .attributes_iter()
                    .find(|(key, _)| key.as_str() == name);
                if let Some((_, stored)) = existing {
                    mapped &= stored == &value;
                } else {
                    record.add_attribute(name, value);
                }
            }
            if mapped {
                source.remove("location");
            }
        }
        record.add_attribute("body", AnyValue::Map(Box::new(body)));
        record.add_attribute("source", AnyValue::Map(Box::new(source)));
        let span = context.span();
        let active = span.span_context();
        let mut fields = HashMap::with_capacity(event.context.len());
        for (key, value) in event.context.iter() {
            if active.is_valid()
                && ((key == "trace_id" && value == active.trace_id().to_string())
                    || (key == "span_id" && value == active.span_id().to_string()))
            {
                continue;
            }
            fields.insert(Key::new(key.to_owned()), AnyValue::from(value.to_owned()));
        }
        record.add_attribute("context", AnyValue::Map(Box::new(fields)));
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
