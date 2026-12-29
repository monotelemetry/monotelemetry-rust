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
#![deny(missing_docs)]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

use std::borrow::Cow;
use std::collections::HashMap;

use monotelemetry_core::__private::CAPTURE_SPAN;
use monotelemetry_core::__private::Origin;
use monotelemetry_core::__private::Route;
use monotelemetry_core::__private::SpanIds;
use monotelemetry_core::__private::origin;
use monotelemetry_core::Context;
use monotelemetry_core::Drain;
use monotelemetry_core::Event;
use monotelemetry_core::Sink;
pub use opentelemetry;
use opentelemetry::InstrumentationScope;
use opentelemetry::Key;
use opentelemetry::KeyValue;
use opentelemetry::SpanId;
use opentelemetry::TraceFlags;
use opentelemetry::TraceId;
use opentelemetry::logs::AnyValue;
use opentelemetry::logs::LogRecord as _;
use opentelemetry::logs::Logger as _;
use opentelemetry::logs::LoggerProvider as _;
use opentelemetry::logs::Severity;
use opentelemetry::trace::SpanContext;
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

fn register_span_capture() {
    let _ = CAPTURE_SPAN.set(|| {
        opentelemetry::Context::map_current(|cx| {
            let span = cx.span();
            let active = span.span_context();
            active.is_valid().then(|| SpanIds {
                trace_id: active.trace_id().to_bytes(),
                span_id: active.span_id().to_bytes(),
                flags: active.trace_flags().to_u8(),
            })
        })
    });
}

fn original_span(origin: &Origin) -> Option<SpanContext> {
    match origin {
        Origin::Span(Some(ids)) => Some(SpanContext::new(
            TraceId::from_bytes(ids.trace_id),
            SpanId::from_bytes(ids.span_id),
            TraceFlags::new(ids.flags),
            false,
            Default::default(),
        )),
        Origin::Span(None) => Some(SpanContext::NONE),
        _ => None,
    }
}

fn current_span_ids(fields: Context) -> Context {
    opentelemetry::Context::map_current(|cx| with_span_ids(fields, cx.span().span_context()))
}

fn with_span_ids(fields: Context, span: &SpanContext) -> Context {
    if !span.is_valid() {
        return fields;
    }
    match (fields.get("trace_id"), fields.get("span_id")) {
        (None, None) => fields
            .with("trace_id", span.trace_id())
            .with("span_id", span.span_id()),
        (Some(id), None) if id == span.trace_id().to_string() => {
            fields.with("span_id", span.span_id())
        }
        (None, Some(id)) if id == span.span_id().to_string() => {
            fields.with("trace_id", span.trace_id())
        }
        _ => fields,
    }
}

/// Fills missing `context.trace_id` and `context.span_id` from the active OpenTelemetry span.
/// If either ID conflicts or the span is invalid, both fields stay unchanged.
///
/// ```rust
/// use monotelemetry::TerminalSink;
/// use monotelemetry_opentelemetry::SpanContextSink;
///
/// let output = SpanContextSink::new(TerminalSink::new());
/// monotelemetry::init("uploads", output).unwrap();
/// ```
#[derive(Clone, Debug)]
pub struct SpanContextSink<S>(S);

impl<S: Sink> SpanContextSink<S> {
    /// Wraps a sink. If wrappers are nested, the outer one gets the first opportunity to add a
    /// trace ID.
    ///
    /// ```rust
    /// use monotelemetry::TerminalSink;
    /// use monotelemetry_opentelemetry::SpanContextSink;
    ///
    /// let output = SpanContextSink::new(TerminalSink::new());
    /// let prefer_incoming = monotelemetry::TraceIdSink::new(output);
    /// ```
    pub fn new(sink: S) -> Self {
        register_span_capture();
        Self(sink)
    }

    fn enrich(event: &mut Event) {
        if event.context.get("trace_id").is_some() && event.context.get("span_id").is_some() {
            return;
        }
        let fields = std::mem::take(&mut event.context);
        event.context = match original_span(&origin()) {
            Some(span) => with_span_ids(fields, &span),
            None => current_span_ids(fields),
        };
    }
}

impl<S: Sink> Sink for SpanContextSink<S> {
    fn enabled(&self, name: &str) -> bool {
        self.0.enabled(name)
    }

    fn select(&self, name: &str, route: &mut Route) -> bool {
        self.0.select(name, route)
    }

    fn emit(&self, mut event: Event) {
        Self::enrich(&mut event);
        self.0.emit(event);
    }

    fn deliver(&self, mut event: Event, route: &mut Route) {
        Self::enrich(&mut event);
        self.0.deliver(event, route);
    }

    fn drain<'a>(&'a self, drain: &mut Drain<'a>) {
        self.0.drain(drain);
    }
}

/// Sends events as OpenTelemetry log records. The caller owns the provider and shuts it down after
/// the last event.
///
/// ```rust
/// use monotelemetry_opentelemetry::OpenTelemetrySink;
/// use monotelemetry_opentelemetry::opentelemetry_sdk::logs::SdkLoggerProvider;
///
/// fn configure(provider: &SdkLoggerProvider) -> monotelemetry::Emitter {
///     let output = OpenTelemetrySink::new(provider.clone());
///     monotelemetry::Emitter::builder().sink(output).build()
/// }
/// ```
#[derive(Clone, Debug)]
pub struct OpenTelemetrySink {
    logger: SdkLogger,
    #[cfg(feature = "trace")]
    provider: SdkLoggerProvider,
    resource: Option<Resource>,
}

impl OpenTelemetrySink {
    /// Uses the `monotelemetry` instrumentation scope with the supplied logger provider.
    ///
    /// ```rust
    /// use monotelemetry_opentelemetry::OpenTelemetrySink;
    /// use monotelemetry_opentelemetry::opentelemetry_sdk::logs::SdkLoggerProvider;
    ///
    /// let provider = SdkLoggerProvider::builder().build();
    /// let sink = OpenTelemetrySink::new(provider.clone());
    /// provider.shutdown().unwrap();
    /// ```
    pub fn new(provider: SdkLoggerProvider) -> Self {
        Self::with_scope(
            InstrumentationScope::builder("monotelemetry").build(),
            provider,
        )
    }

    /// Uses a custom OpenTelemetry instrumentation scope to identify the emitting library.
    ///
    /// ```rust
    /// use monotelemetry_opentelemetry::OpenTelemetrySink;
    /// use monotelemetry_opentelemetry::opentelemetry::InstrumentationScope;
    /// use monotelemetry_opentelemetry::opentelemetry_sdk::logs::SdkLoggerProvider;
    ///
    /// let provider = SdkLoggerProvider::builder().build();
    /// let scope = InstrumentationScope::builder("uploads").build();
    /// let sink = OpenTelemetrySink::with_scope(scope, provider.clone());
    /// provider.shutdown().unwrap();
    /// ```
    pub fn with_scope(scope: InstrumentationScope, provider: SdkLoggerProvider) -> Self {
        register_span_capture();
        Self {
            logger: provider.logger_with_scope(scope),
            #[cfg(feature = "trace")]
            provider,
            resource: None,
        }
    }

    /// Omits source attributes already represented by the same value on the provider’s resource.
    /// Supply the resource used to build the provider.
    ///
    /// ```rust
    /// use monotelemetry_opentelemetry::OpenTelemetrySink;
    /// use monotelemetry_opentelemetry::opentelemetry_sdk::logs::SdkLoggerProvider;
    /// use monotelemetry_opentelemetry::resource;
    ///
    /// let builder = monotelemetry::Emitter::builder().source("service", "uploads");
    /// let origin = resource(builder.source_fields());
    /// let provider = SdkLoggerProvider::builder()
    ///     .with_resource(origin.clone())
    ///     .build();
    /// let sink = OpenTelemetrySink::new(provider.clone()).with_resource(origin);
    /// let app = builder.sink(sink).build();
    /// monotelemetry::event!(app, "file.uploaded");
    /// provider.shutdown().unwrap();
    /// ```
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

/// Maps recognized source fields such as `service` to resource attributes such as `service.name`. A
/// valid OpenTelemetry name takes precedence over its short form.
///
/// ```rust
/// use monotelemetry_opentelemetry::resource;
///
/// let app = monotelemetry::Emitter::builder().source("service", "uploads");
/// let origin = resource(app.source_fields());
/// assert_eq!(origin.len(), 1);
/// ```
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

    fn emit(&self, event: Event) {
        const MAX_DEPTH: u8 = 24;

        let origin = origin();
        let saved = original_span(&origin);
        if matches!(origin, Origin::Log { .. })
            && std::thread::current().name() == Some("reqwest-internal-sync-runtime")
        {
            return;
        }
        let mut record = self.logger.create_log_record();
        record.set_timestamp(event.time.into());
        if let Cow::Borrowed(name) = event.name {
            record.set_event_name(name);
        }
        record.set_body(event.name.into());

        let mut body = HashMap::with_capacity(event.body.len());
        for (key, field) in event.body {
            body.insert(Key::new(key), any_value(field, MAX_DEPTH));
        }
        let mut source = HashMap::with_capacity(event.source.len());
        for (key, value) in event.source.configured_fields() {
            let key = key.as_str();
            if let Some(resource) = &self.resource
                && let Some(&(_, name)) = RESOURCE_KEYS
                    .iter()
                    .find(|&&(alias, name)| key == alias || key == name)
                && let Some(mapped) = resource_value(key, value)
                && resource.get(&Key::new(name)).as_ref() == Some(&mapped)
            {
                continue;
            }
            source.insert(
                Key::new(key.to_owned()),
                any_value(value.clone(), MAX_DEPTH),
            );
        }
        let mut static_file = None;
        for (key, value) in event.source.callsite() {
            if key == "code_location"
                && let Cow::Borrowed(text) = value
            {
                static_file = text.rsplit_once(':').map(|(file, _)| file);
            }
            source.insert(Key::new(key), AnyValue::from(value.clone()));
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
            let reserved = |name: &str| {
                matches!(name, "" | "body" | "source" | "context" | "body.attributes")
                    || name
                        .strip_prefix("source.")
                        .is_some_and(|k| source.contains_key(k))
                    || name
                        .strip_prefix("context.")
                        .is_some_and(|k| event.context.get(k).is_some())
            };
            match original.kind {
                span::Kind::Span => {
                    if context.span().span_context().is_valid() {
                        body.remove("trace_flags");
                    }
                    let mut captured = body.remove("attributes");
                    if let Some(AnyValue::Map(items)) = &mut captured {
                        attrs.extend(items.extract_if(|key, _| {
                            let name = key.as_str();
                            !reserved(name)
                                && !name
                                    .strip_prefix("body.")
                                    .is_some_and(|k| body.contains_key(k))
                        }));
                        if items.is_empty() {
                            captured = None;
                        }
                    }
                    if let Some(value) = captured {
                        body.insert(Key::new("attributes"), value);
                    }
                }
                span::Kind::Event { dropped_attributes } => {
                    if dropped_attributes > 0 {
                        attrs.insert(
                            Key::new("dropped_attributes_count"),
                            AnyValue::Int(i64::from(dropped_attributes)),
                        );
                    }
                    attrs.extend(body.extract_if(|key, _| {
                        !reserved(key.as_str())
                            && (dropped_attributes == 0
                                || key.as_str() != "dropped_attributes_count")
                    }));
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
            let path = match static_file {
                Some(file) => AnyValue::from(file),
                None => AnyValue::from(file.to_owned()),
            };
            let mut mapped = true;
            for (name, value) in [
                ("code.file.path", path),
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
            let mut name = format!("body.{}", key.as_str());
            while attrs.contains_key(name.as_str()) {
                name.insert_str(0, "body.");
            }
            attrs.insert(Key::new(name), value);
        }
        for (key, value) in source {
            attrs.insert(Key::new(format!("source.{}", key.as_str())), value);
        }
        let span = context.span();
        let active = saved.as_ref().unwrap_or_else(|| span.span_context());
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
