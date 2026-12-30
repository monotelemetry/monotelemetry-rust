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

#![deny(missing_docs)]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

use std::borrow::Cow;

use monotelemetry::Context;
use monotelemetry::Event;
use monotelemetry::Scope;
use monotelemetry::Sink;
use monotelemetry::sink::Drain;
use monotelemetry_tracing::Translator;
pub use opentelemetry;
use opentelemetry::InstrumentationScope;
use opentelemetry::Key;
use opentelemetry::KeyValue;
use opentelemetry::logs::AnyValue;
use opentelemetry::logs::LogRecord;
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
use tracing::Subscriber;
pub use tracing_opentelemetry;
use tracing_subscriber::Layer;
use tracing_subscriber::registry::LookupSpan;

/// Combines MonoTelemetry capture with an existing `tracing-opentelemetry` layer.
/// Register the pair once. [SpanContextSink] and [OpenTelemetrySink] see the closing
/// span’s own IDs during delivery, or no active IDs if the layer filtered it out.
///
/// ```rust
/// use monotelemetry_opentelemetry::opentelemetry;
/// use monotelemetry_opentelemetry::tracing_layer;
/// use monotelemetry_opentelemetry::tracing_opentelemetry;
/// use tracing_subscriber::layer::SubscriberExt;
///
/// let tracer = opentelemetry::global::tracer("uploads");
/// let otel = tracing_opentelemetry::layer().with_tracer(tracer);
/// let subscriber = tracing_subscriber::registry().with(tracing_layer(otel));
/// tracing::subscriber::with_default(subscriber, || {
///     let _span = tracing::info_span!("upload").entered();
///     tracing::info!("upload accepted");
/// });
/// ```
pub fn tracing_layer<S>(otel: impl Layer<S>) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a> + 'static,
{
    Translator::new()
        .layer_with_span_context(|dispatch| {
            let dispatch = dispatch.downgrade();
            move |id| {
                let context = dispatch.upgrade().and_then(|dispatch| {
                    Scope::suppress(|| tracing_opentelemetry::get_otel_context(id, &dispatch))
                });
                let ids = match context {
                    Some(cx) => cx.span().span_context().clone(),
                    None => SpanContext::NONE,
                };
                let current = opentelemetry::Context::current();
                (ids.is_valid() || current.has_active_span())
                    .then(|| current.with_remote_span_context(ids).attach())
            }
        })
        .and_then(otel)
}

fn current_span_ids(fields: Context) -> Context {
    if monotelemetry_tracing::is_unbound_span() {
        return fields;
    }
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
/// use monotelemetry::sink::TerminalSink;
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
    /// use monotelemetry::sink::TerminalSink;
    /// use monotelemetry_opentelemetry::SpanContextSink;
    ///
    /// let output = SpanContextSink::new(TerminalSink::new());
    /// let prefer_incoming = monotelemetry::sink::TraceIdSink::new(output);
    /// ```
    pub fn new(sink: S) -> Self {
        Self(sink)
    }
}

impl<S: Sink> Sink for SpanContextSink<S> {
    fn enabled(&self, name: &str) -> bool {
        self.0.enabled(name)
    }

    fn emit(&self, mut event: Event) {
        if event.context.get("trace_id").is_none() || event.context.get("span_id").is_none() {
            event.context = current_span_ids(std::mem::take(&mut event.context));
        }
        self.0.emit(event);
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
    use_component: bool,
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
        Self {
            logger: provider.logger("monotelemetry"),
            use_component: true,
            resource: None,
        }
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
        Self {
            logger: provider.logger_with_scope(scope),
            use_component: false,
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

        if event.name == "log"
            && std::thread::current().name() == Some("reqwest-internal-sync-runtime")
            && (event.source.configured_fields().contains_key("component")
                || event.source.get_str("component").is_some_and(|name| {
                    matches!(
                        name.split("::").next(),
                        Some(
                            "hyper" | "hyper_util" | "reqwest" | "h2" | "rustls" | "tokio" | "mio"
                        )
                    )
                }))
        {
            return;
        }
        let target = self.use_component
            && (event.body.contains_key("level") || event.body.contains_key("message"));
        let error_field = event.source.get_str("error_field");

        let mut record = self.logger.create_log_record();
        let elapsed = std::time::Duration::from_nanos(event.time.unsigned_abs());
        record.set_timestamp(if event.time < 0 {
            std::time::UNIX_EPOCH - elapsed
        } else {
            std::time::UNIX_EPOCH + elapsed
        });
        if let Cow::Borrowed(name) = event.name {
            record.set_event_name(name);
        }

        let mut message = None;
        for (key, value) in event.body {
            if let Value::String(text) = value {
                if key == "level"
                    && let Some((text, number)) = severity(&text)
                {
                    record.set_severity_text(text);
                    record.set_severity_number(number);
                } else if Some(key.as_ref()) == error_field {
                    if key == "message" {
                        message = Some(text.clone());
                    }
                    record.add_attribute("exception.message", text);
                } else if key == "message" {
                    message = Some(text);
                } else {
                    record.add_attribute(format!("body.{key}"), text);
                }
            } else {
                record.add_attribute(format!("body.{key}"), any_value(value, MAX_DEPTH));
            }
        }
        if let Cow::Owned(name) = &event.name {
            record.add_attribute("event.name", name.clone());
        }
        if let Some(message) = message {
            record.set_body(message.into());
        } else {
            record.set_body(event.name.into());
        }

        for (key, value) in event.source.configured_fields() {
            let key = key.as_str();
            if key == "error_field" && error_field.is_some() {
                continue;
            }
            if let Some(resource) = &self.resource
                && let Some(&(_, name)) = RESOURCE_KEYS
                    .iter()
                    .find(|&&(alias, name)| key == alias || key == name)
                && let Some(mapped) = resource_value(key, value)
                && resource.get(&Key::new(name)).as_ref() == Some(&mapped)
            {
                continue;
            }
            if let Value::String(text) = value {
                set_source(&mut record, target, key, text.clone().into());
            } else {
                record.add_attribute(format!("source.{key}"), any_value(value.clone(), MAX_DEPTH));
            }
        }
        for (key, value) in event.source.callsite() {
            set_source(&mut record, target, key, value.clone());
        }

        let context = opentelemetry::Context::current();
        let span = context.span();
        let active = if monotelemetry_tracing::is_unbound_span() {
            &SpanContext::NONE
        } else {
            span.span_context()
        };
        for (key, value) in event.context.iter() {
            if active.is_valid()
                && ((key == "trace_id" && value == active.trace_id().to_string())
                    || (key == "span_id" && value == active.span_id().to_string()))
            {
                continue;
            }
            record.add_attribute(format!("context.{key}"), value.to_owned());
        }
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
        self.logger.emit(record);
    }
}

fn set_source(record: &mut impl LogRecord, target: bool, key: &str, value: Cow<'static, str>) {
    if target && key == "component" && !value.is_empty() {
        record.set_target(value);
        return;
    }
    if key == "code_location"
        && let Some((file, suffix)) = value.rsplit_once(':')
        && !file.trim().is_empty()
        && !file
            .rsplit_once(':')
            .is_some_and(|(_, part)| part.bytes().all(|b| b.is_ascii_digit()))
        && suffix.bytes().all(|b| b.is_ascii_digit())
        && let Ok(line) = suffix.parse::<u32>()
        && line > 0
    {
        let path = match &value {
            Cow::Borrowed(location) => AnyValue::from(&location[..file.len()]),
            Cow::Owned(_) => AnyValue::from(file.to_owned()),
        };
        record.add_attribute("code.file.path", path);
        record.add_attribute("code.line.number", i64::from(line));
        return;
    }
    record.add_attribute(format!("source.{key}"), value);
}

fn severity(text: &str) -> Option<(&'static str, Severity)> {
    [
        ("TRACE", Severity::Trace),
        ("DEBUG", Severity::Debug),
        ("INFO", Severity::Info),
        ("WARN", Severity::Warn),
        ("ERROR", Severity::Error),
    ]
    .into_iter()
    .find(|(name, _)| text.eq_ignore_ascii_case(name))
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
