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

use std::borrow::Cow;
use std::collections::HashMap;

use monotelemetry_core::__private::Origin;
use monotelemetry_core::Event;
use monotelemetry_core::Sink;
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
use serde_json::Map;
use serde_json::Value;

#[cfg(feature = "trace")]
mod span;
#[cfg(feature = "trace")]
pub use self::span::SpanEvents;

#[derive(Clone, Debug)]
pub struct OpenTelemetrySink {
    logger: SdkLogger,
    #[cfg(feature = "trace")]
    provider: SdkLoggerProvider,
    resource: Option<Resource>,
}

impl OpenTelemetrySink {
    pub fn new(provider: SdkLoggerProvider) -> Self {
        Self::with_scope(
            InstrumentationScope::builder("monotelemetry").build(),
            provider,
        )
    }

    pub fn with_scope(scope: InstrumentationScope, provider: SdkLoggerProvider) -> Self {
        Self {
            logger: provider.logger_with_scope(scope),
            #[cfg(feature = "trace")]
            provider,
            resource: None,
        }
    }

    pub fn with_resource(mut self, resource: Resource) -> Self {
        self.resource = Some(resource);
        self
    }
}

const RESOURCE_KEYS: &[(&str, &str)] = &[
    ("service", "service.name"),
    ("service_version", "service.version"),
    ("service_instance_id", "service.instance.id"),
    ("environment", "deployment.environment.name"),
    ("cloud_region", "cloud.region"),
    ("cloud_availability_zone", "cloud.availability_zone"),
    ("host", "host.name"),
    ("process_id", "process.pid"),
    ("k8s_cluster", "k8s.cluster.name"),
    ("k8s_namespace", "k8s.namespace.name"),
    ("k8s_pod", "k8s.pod.name"),
    ("k8s_container", "k8s.container.name"),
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
    Resource::builder_empty()
        .with_attributes(attributes)
        .build()
}

impl Sink for OpenTelemetrySink {
    fn enabled(&self, _name: &str) -> bool {
        !opentelemetry::Context::is_current_telemetry_suppressed()
    }

    fn emit(&self, event: &Event<'_>) {
        const MAX_DEPTH: u8 = 24;

        let origin = monotelemetry_core::__private::origin();
        if matches!(origin, Origin::Log { .. })
            && std::thread::current().name() == Some("reqwest-internal-sync-runtime")
        {
            return;
        }
        let mut record = self.logger.create_log_record();
        record.set_timestamp(event.time.into());
        match &event.name {
            Cow::Borrowed(name) => {
                record.set_event_name(name);
                record.set_body((*name).into());
            }
            Cow::Owned(name) => {
                record.set_event_name("span.event");
                record.set_body(name.clone().into());
            }
        }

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
        if let Origin::Log {
            level,
            explicit_level,
            formatted_message,
            error_key,
        } = origin
        {
            record.set_severity_text(level);
            if let Some(number) = severity(level) {
                record.set_severity_number(number);
            }
            if !explicit_level {
                body.remove("level");
            }
            if let Some(key) = error_key
                && let Some(message) = body.remove(key.as_ref())
            {
                record.add_attribute("exception.message", message);
            }
            if let Some(message) = formatted_message {
                record.set_body(message.to_string().into());
            } else if let Some(message) = body.remove("message") {
                record.set_body(message);
            }
            if let Some(AnyValue::String(component)) = source.get("component")
                && !component.as_str().is_empty()
            {
                record.set_target(component.as_str().to_owned());
                source.remove("component");
            }
        }
        let mut attrs = HashMap::new();
        let context = opentelemetry::Context::current();
        #[cfg(feature = "trace")]
        let original = context.get::<span::Original>();
        #[cfg(feature = "trace")]
        if let Some(original) = original {
            if matches!(source.get("component"), Some(AnyValue::String(value)) if value.as_str() == original.scope.name())
            {
                source.remove("component");
            }
            if original.event.is_none() && context.span().span_context().is_valid() {
                body.remove("trace_flags");
            }
            let captured = if original.event.is_some() {
                Some(&mut body)
            } else if let Some(AnyValue::Map(items)) = body.get_mut("attributes") {
                Some(items.as_mut())
            } else {
                None
            };
            if let Some(captured) = captured {
                attrs.extend(captured.extract_if(|key, _| {
                    let name = key.as_str();
                    if original
                        .event
                        .as_ref()
                        .is_some_and(|event| event.generated.contains(&name))
                    {
                        return false;
                    }
                    !matches!(name, "" | "body" | "source" | "context" | "body.attributes")
                        && !name
                            .strip_prefix("source.")
                            .is_some_and(|k| source.contains_key(k))
                        && !name
                            .strip_prefix("context.")
                            .is_some_and(|k| event.context.get(k).is_some())
                }));
                if original.event.is_none() && captured.is_empty() {
                    body.remove("attributes");
                }
            }
            if let Some(event) = &original.event {
                for (key, value) in &event.shadowed {
                    attrs
                        .entry(Key::new(format!("body.{key}")))
                        .or_insert_with(|| any_value(value.clone(), MAX_DEPTH));
                }
            }
        }
        if let Some(AnyValue::String(location)) = source.get("code_location")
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
                if let Some(stored) = attrs.get(name) {
                    mapped &= stored == &value;
                } else {
                    attrs.insert(Key::new(name), value);
                }
            }
            if mapped {
                source.remove("code_location");
            }
        }
        for (key, value) in body {
            attrs
                .entry(Key::new(format!("body.{}", key.as_str())))
                .or_insert(value);
        }
        for (key, value) in source {
            attrs.insert(Key::new(format!("source.{}", key.as_str())), value);
        }
        let span = context.span();
        let active = span.span_context();
        for (key, value) in event.context.iter() {
            if active.is_valid()
                && ((key == "trace_id" && value == active.trace_id().to_string())
                    || (key == "span_id" && value == active.span_id().to_string()))
            {
                continue;
            }
            attrs.insert(
                Key::new(format!("context.{key}")),
                AnyValue::from(value.to_owned()),
            );
        }
        record.add_attributes(attrs);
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
