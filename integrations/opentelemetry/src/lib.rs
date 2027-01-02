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

use std::sync::OnceLock;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Event;
use monotelemetry::Sink;
use monotelemetry::event::Source;
use monotelemetry::event::Value;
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
use opentelemetry::trace::SpanId;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry::trace::TraceFlags;
use opentelemetry::trace::TraceId;
pub use opentelemetry_sdk;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::LoggerProviderBuilder;
use opentelemetry_sdk::logs::SdkLogger;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use tracing::Dispatch;
use tracing::Subscriber;
use tracing::dispatcher::WeakDispatch;
use tracing::span::Id;
pub use tracing_opentelemetry;
use tracing_subscriber::Layer;
use tracing_subscriber::layer;
use tracing_subscriber::registry::LookupSpan;

/// Combines MonoTelemetry capture with an existing `tracing-opentelemetry` layer.
/// The closing span supplies its own trace ID and span ID to every sink.
/// Register this combination once, in place of the two separate layers.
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
    capture_layer(otel, None)
}

/// Routes captured events to a separate emitter while leaving the native
/// OpenTelemetry layer and the active MonoTelemetry scope unchanged.
///
/// ```rust
/// use monotelemetry_opentelemetry::opentelemetry;
/// use monotelemetry_opentelemetry::tracing_layer_for;
/// use monotelemetry_opentelemetry::tracing_opentelemetry;
/// use tracing_subscriber::layer::SubscriberExt;
///
/// let logs = monotelemetry::Emitter::builder()
///     .sink(monotelemetry::sink::TerminalSink::new())
///     .build();
/// let otel = tracing_opentelemetry::layer().with_tracer(opentelemetry::global::tracer("uploads"));
/// let subscriber = tracing_subscriber::registry().with(tracing_layer_for(otel, logs));
/// ```
pub fn tracing_layer_for<S>(otel: impl Layer<S>, emitter: Emitter) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a> + 'static,
{
    capture_layer(otel, Some(emitter))
}

fn capture_layer<S>(otel: impl Layer<S>, emitter: Option<Emitter>) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a> + 'static,
{
    let capture =
        monotelemetry_tracing::layer_with_span_context(emitter, |id, dispatch, fields| {
            let Some(span) = dispatch.downcast_ref::<S>().and_then(|s| s.span(id)) else {
                return;
            };
            if let Some(ClosingSpan(context)) = span.extensions().get::<ClosingSpan>() {
                fill_span_ids(fields, context);
            }
        });
    CaptureIds::default().and_then(otel).and_then(capture)
}

struct ClosingSpan(SpanContext);

#[derive(Default)]
struct CaptureIds(OnceLock<WeakDispatch>);

impl<S> Layer<S> for CaptureIds
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_register_dispatch(&self, dispatch: &Dispatch) {
        self.0.get_or_init(|| dispatch.downgrade());
    }

    fn on_close(&self, id: Id, ctx: layer::Context<'_, S>) {
        if let Some(dispatch) = self.0.get().and_then(WeakDispatch::upgrade)
            && let Some(context) = tracing_opentelemetry::get_otel_context(&id, &dispatch)
            && let Some(span) = ctx.span(&id)
        {
            let _ = span
                .extensions_mut()
                .replace(ClosingSpan(context.span().span_context().clone()));
        }
    }
}

fn fill_span_ids(fields: &mut Context, span: &SpanContext) {
    if !span.is_valid() {
        return;
    }
    let trace_id = span.trace_id().to_string();
    let span_id = span.span_id().to_string();
    if fields.get("trace_id").is_some_and(|id| id != trace_id)
        || fields.get("span_id").is_some_and(|id| id != span_id)
    {
        return;
    }
    if !fields.contains_key("trace_id") {
        fields.insert("trace_id", trace_id);
    }
    if !fields.contains_key("span_id") {
        fields.insert("span_id", span_id);
    }
}

fn is_span_summary(event: &Event) -> bool {
    event.name == "span"
        && event
            .body
            .get("span_name")
            .and_then(Value::as_str)
            .is_some()
        && event.body.get("kind").and_then(Value::as_str).is_some()
}

fn event_trace(
    event: &Event,
    active: &SpanContext,
    summary: bool,
) -> Option<(TraceId, SpanId, Option<TraceFlags>)> {
    let trace = event.context.get("trace_id");
    let span = event.context.get("span_id");
    if trace.is_none() && span.is_none() && !summary && active.is_valid() {
        return Some((
            active.trace_id(),
            active.span_id(),
            Some(active.trace_flags()),
        ));
    }
    let (trace, span) = (trace?, span?);
    if trace.len() != 32
        || span.len() != 16
        || trace
            .bytes()
            .chain(span.bytes())
            .any(|b| !matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    let trace = TraceId::from_hex(trace).ok()?;
    let span = SpanId::from_hex(span).ok()?;
    if trace == TraceId::INVALID || span == SpanId::INVALID {
        return None;
    }
    let flags = if summary {
        event
            .body
            .get("trace_flags")
            .and_then(Value::as_u64)
            .and_then(|n| u8::try_from(n).ok())
            .map(TraceFlags::new)
    } else if active.trace_id() == trace && active.span_id() == span {
        Some(active.trace_flags())
    } else {
        None
    };
    Some((trace, span, flags))
}

/// Fills missing `context.trace_id` and `context.span_id` from the active OpenTelemetry span.
/// Completed spans keep their recorded IDs. If either ID conflicts or the active
/// span is invalid, both fields stay unchanged.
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
    /// let prefer_incoming = monotelemetry_tracecontext::TraceIdSink::new(output);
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
        if !is_span_summary(&event)
            && (!event.context.contains_key("trace_id") || !event.context.contains_key("span_id"))
        {
            fill_span_ids(
                &mut event.context,
                opentelemetry::Context::current().span().span_context(),
            );
        }
        self.0.emit(event);
    }
}

/// Sends events as OpenTelemetry log records. A valid pair of context IDs takes precedence over
/// the active span. Partial or invalid IDs stay as attributes without a trace link.
/// The caller owns the provider and shuts it down after the last event.
///
/// The event name populates `EventName` and serves as the default log body.
/// When the body contains `level` or `message`, a nonempty `source.component` string
/// becomes the log target for direct events and captured logs alike. Setting
/// [`Self::with_scope`] keeps the component as an attribute.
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
    provider: SdkLoggerProvider,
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
            provider,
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
    /// let sink = OpenTelemetrySink::new(provider.clone()).with_scope(scope);
    /// provider.shutdown().unwrap();
    /// ```
    pub fn with_scope(mut self, scope: InstrumentationScope) -> Self {
        self.logger = self.provider.logger_with_scope(scope);
        self.use_component = false;
        self
    }

    /// Builds a provider with resource attributes from the emitter's source. Only matching
    /// values are omitted from individual log records. Shut down the returned provider last.
    ///
    /// ```rust
    /// use monotelemetry_opentelemetry::OpenTelemetrySink;
    /// use monotelemetry_opentelemetry::opentelemetry_sdk::logs::SdkLoggerProvider;
    ///
    /// let builder = monotelemetry::Emitter::builder().source("service", "uploads");
    /// let (sink, provider) =
    ///     OpenTelemetrySink::from_source(builder.as_ref(), SdkLoggerProvider::builder());
    /// let app = builder.sink(sink).build();
    /// monotelemetry::event!(app, "file.uploaded");
    /// provider.shutdown().unwrap();
    /// ```
    pub fn from_source(
        source: &Source,
        builder: LoggerProviderBuilder,
    ) -> (Self, SdkLoggerProvider) {
        let resource = resource(source);
        let provider = builder.with_resource(resource.clone()).build();
        let mut sink = Self::new(provider.clone());
        sink.resource = Some(resource);
        (sink, provider)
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
            let pid = if let Some(text) = value.as_str() {
                if !text.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                text.parse().ok()?
            } else {
                value.as_i64()?
            };
            (pid > 0).then(|| pid.into())
        }
        _ => {
            let text = value.as_str()?;
            (!text.trim().is_empty()).then(|| text.to_owned().into())
        }
    }
}

fn resource(source: &Source) -> Resource {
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
        let summary = is_span_summary(&event);
        let trace = opentelemetry::Context::map_current(|cx| {
            event_trace(&event, cx.span().span_context(), summary)
        });
        let target = self.use_component
            && (event.body.contains_key("level") || event.body.contains_key("message"));

        let mut record = self.logger.create_log_record();
        let elapsed = std::time::Duration::from_nanos(event.time.unsigned_abs());
        record.set_timestamp(if event.time < 0 {
            std::time::UNIX_EPOCH - elapsed
        } else {
            std::time::UNIX_EPOCH + elapsed
        });
        record.set_event_name(event.name);

        let mut message = None;
        for (key, value) in event.body.iter() {
            if summary && key == "trace_flags" && matches!(trace, Some((_, _, Some(_)))) {
                continue;
            }
            if let Some(text) = value.as_str() {
                if key == "level"
                    && let Some((text, number)) = severity(text)
                {
                    record.set_severity_text(text);
                    record.set_severity_number(number);
                } else if key == "error" {
                    record.add_attribute("exception.message", text.to_owned());
                } else if key == "message" {
                    message = Some(text);
                } else {
                    record.add_attribute(format!("body.{key}"), text.to_owned());
                }
            } else {
                record.add_attribute(format!("body.{key}"), any_value(value));
            }
        }
        if let Some(message) = message {
            record.set_body(message.to_owned().into());
        } else {
            record.set_body(event.name.into());
        }

        for (key, value) in event.source.iter() {
            if let Some(resource) = &self.resource
                && let Some(&(_, name)) = RESOURCE_KEYS
                    .iter()
                    .find(|&&(alias, name)| key == alias || key == name)
                && let Some(mapped) = resource_value(key, value)
                && resource.get(&Key::new(name)).as_ref() == Some(&mapped)
            {
                continue;
            }
            if let Some(text) = value.as_str() {
                set_source(&mut record, target, key, text.to_owned());
            } else {
                record.add_attribute(format!("source.{key}"), any_value(value));
            }
        }
        for (key, value) in event.context.iter() {
            if trace.is_some() && matches!(key, "trace_id" | "span_id") {
                continue;
            }
            record.add_attribute(format!("context.{key}"), value.to_owned());
        }
        let _guard;
        if let Some((trace_id, span_id, flags)) = trace {
            record.set_trace_context(trace_id, span_id, flags);
        } else if opentelemetry::Context::map_current(|cx| cx.has_active_span()) {
            _guard = opentelemetry::Context::new().attach();
        }
        self.logger.emit(record);
    }
}

fn set_source(record: &mut impl LogRecord, target: bool, key: &str, mut value: String) {
    if key == "component" {
        if target && !value.is_empty() {
            record.set_target(value);
        } else {
            record.add_attribute("source.component", value);
        }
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
        let end = file.len();
        value.truncate(end);
        record.add_attribute("code.file.path", value);
        record.add_attribute("code.line.number", i64::from(line));
        return;
    }
    if key == "code_location" {
        record.add_attribute("source.code_location", value);
    } else {
        record.add_attribute(format!("source.{key}"), value);
    }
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

fn any_value(value: &Value) -> AnyValue {
    match value {
        Value::Null => "null".into(),
        Value::Bool(b) => (*b).into(),
        Value::String(s) => s.as_str().to_owned().into(),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.into()
            } else if let Some(u) = n.as_u64() {
                u.to_string().into()
            } else {
                n.as_f64().into()
            }
        }
        Value::Array(items) => items.iter().map(any_value).collect(),
        Value::Object(fields) => fields
            .iter()
            .map(|(k, v)| (k.to_owned(), any_value(v)))
            .collect(),
    }
}
