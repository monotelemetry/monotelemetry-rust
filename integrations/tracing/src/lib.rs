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

use std::collections::BTreeMap;
use std::fmt;
use std::time::Instant;

use monotelemetry_core::__private::Origin;
use monotelemetry_core::__private::current_or_parent;
use monotelemetry_core::Context;
use monotelemetry_core::Fields;
use monotelemetry_core::Scope;
use monotelemetry_core::Timestamp;
use monotelemetry_core::Value;
use serde_json::Map;
use serde_json::Value as JsonValue;
use tracing_core::Dispatch;
use tracing_core::Level;
use tracing_core::Metadata;
use tracing_core::Subscriber;
use tracing_core::dispatcher::SetGlobalDefaultError;
use tracing_core::field::Field;
use tracing_core::field::Visit;
use tracing_core::span;
use tracing_log::AsLog as _;
use tracing_log::AsTrace as _;
use tracing_log::NormalizeEvent as _;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::dynamic_filter_fn;
use tracing_subscriber::layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::registry::SpanRef;

/// Capture `tracing` events and completed spans using the active MonoTelemetry emitter.
///
/// ```rust
/// use monotelemetry_tracing::Translator;
///
/// monotelemetry::init("uploads", monotelemetry::TerminalSink::new()).unwrap();
/// Translator::new().install().unwrap();
/// tracing::info!(size_bytes = 4096, "upload accepted");
/// ```
#[derive(Clone, Copy, Default)]
pub struct Translator;

impl Translator {
    /// Creates a translator without installing a global subscriber.
    ///
    /// ```rust
    /// let translator = monotelemetry_tracing::Translator::new();
    /// translator.install().unwrap();
    /// ```
    pub const fn new() -> Self {
        Self
    }

    /// Creates a layer to add to an existing subscriber. Its filter applies only to this layer.
    ///
    /// ```rust
    /// use monotelemetry_tracing::Translator;
    /// use tracing_subscriber::layer::SubscriberExt;
    ///
    /// let subscriber = tracing_subscriber::registry().with(Translator::new().layer());
    /// tracing::subscriber::with_default(subscriber, || tracing::info!("upload accepted"));
    /// ```
    pub fn layer<S>(self) -> impl Layer<S>
    where
        S: Subscriber + for<'a> LookupSpan<'a> + 'static,
    {
        TranslationLayer.with_filter(dynamic_filter_fn(enabled))
    }

    /// Installs a global registry that forwards events and completed spans. Returns an error if a
    /// global subscriber already exists.
    ///
    /// ```rust
    /// monotelemetry::init("uploads", monotelemetry::TerminalSink::new()).unwrap();
    /// monotelemetry_tracing::Translator::new().install().unwrap();
    /// tracing::info!(size_bytes = 4096, "upload accepted");
    /// ```
    pub fn install(self) -> Result<(), SetGlobalDefaultError> {
        let subscriber = tracing_subscriber::registry()
            .with(TranslationLayer)
            .with(dynamic_filter_fn(enabled));
        tracing_core::dispatcher::set_global_default(Dispatch::new(subscriber))
    }
}

fn span_scope<'a, S: LookupSpan<'a>>(span: Option<SpanRef<'a, S>>) -> Option<Scope> {
    span?
        .extensions()
        .get::<ActiveSpan>()
        .map(|active| active.scope.clone())
}

fn enabled<S>(meta: &Metadata<'_>, ctx: &layer::Context<'_, S>) -> bool
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    let Some(scope) = current_or_parent(|| span_scope(ctx.lookup_current())) else {
        return false;
    };
    meta.is_span() || scope.prepare(event_name(meta)).is_some()
}

#[derive(Default)]
struct Recorded {
    values: BTreeMap<&'static str, JsonValue>,
    message_field: Option<JsonValue>,
    error: Option<&'static str>,
}

impl Recorded {
    fn take_tag(&mut self, key: &str, values: &[&'static str]) -> Option<&'static str> {
        let text = self.values.get(key)?.as_str()?;
        let value = values
            .iter()
            .copied()
            .find(|value| value.eq_ignore_ascii_case(text))?;
        self.values.remove(key);
        Some(value)
    }

    fn insert(&mut self, field: &Field, value: impl FnOnce() -> JsonValue) {
        let key = field.name();
        if key == "message" && self.values.contains_key(key) {
            self.message_field = Some(value());
            return;
        }
        if self.error == Some(key) {
            self.error = None;
        }
        self.values.insert(key, value());
    }
}

impl Visit for Recorded {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.insert(field, || value.into());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.insert(field, || value.into());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.insert(field, || value.into());
    }

    fn record_i128(&mut self, field: &Field, value: i128) {
        self.insert(field, || {
            serde_json::to_value(value).unwrap_or_else(|_| value.to_string().into())
        });
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        self.insert(field, || {
            serde_json::to_value(value).unwrap_or_else(|_| value.to_string().into())
        });
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field, || value.into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, || value.into());
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.insert(field, || value.to_string().into());
        if self.error.is_none() && !(field.name() == "message" && self.message_field.is_some()) {
            self.error = Some(field.name());
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.insert(field, || format!("{value:?}").into());
    }
}

struct Keys(Vec<&'static str>);

impl Visit for Keys {
    fn record_debug(&mut self, field: &Field, _: &dyn fmt::Debug) {
        self.0.push(field.name());
    }
}

struct ActiveSpan {
    scope: Scope,
    context: Context,
    time: Timestamp,
    started: Instant,
}

impl ActiveSpan {
    fn emit(self, meta: &Metadata<'_>, mut fields: Recorded) {
        let duration = self.started.elapsed();
        let Some(pending) = self.scope.prepare("span") else {
            return;
        };
        let kind = fields.take_tag(
            "otel.kind",
            &["internal", "client", "server", "producer", "consumer"],
        );
        let status = fields.take_tag("otel.status_code", &["unset", "ok", "error"]);
        let mut body = Map::new();
        body.insert("span_name".into(), meta.name().into());
        body.insert("kind".into(), kind.unwrap_or("internal").into());
        body.insert("duration_s".into(), duration.as_secs_f64().into());
        body.insert("status".into(), status.unwrap_or("unset").into());
        if fields
            .values
            .get("otel.status_message")
            .is_some_and(JsonValue::is_string)
            && let Some(message) = fields.values.remove("otel.status_message")
        {
            body.insert("status_message".into(), message);
        }
        let attributes = fields
            .values
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect();
        body.insert("attributes".into(), JsonValue::Object(attributes));
        let component = if meta.target().is_empty() {
            meta.module_path().unwrap_or_default()
        } else {
            meta.target()
        };
        let location = match (meta.file(), meta.line()) {
            (file, Some(line)) => Some(format!("{}:{line}", file.unwrap_or_default())),
            (Some(file), None) if !file.is_empty() => Some(file.to_owned()),
            _ => None,
        };
        monotelemetry_core::__private::emit_at(
            pending,
            self.context,
            self.time,
            component,
            location,
            body,
        );
    }
}

struct TranslationLayer;

impl<S> Layer<S> for TranslationLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let Some(scope) = current_or_parent(|| span_scope(span.parent())) else {
            return;
        };
        if span.extensions().get::<Recorded>().is_some() {
            return;
        }
        let active = ActiveSpan {
            context: monotelemetry_core::__private::event_context(&scope),
            scope,
            time: Timestamp::now(),
            started: Instant::now(),
        };
        let mut fields = Recorded::default();
        Scope::suppress(|| attrs.record(&mut fields));
        let mut extensions = span.extensions_mut();
        extensions.insert(active);
        extensions.insert(fields);
    }

    fn on_close(&self, id: span::Id, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(&id) else {
            return;
        };
        let mut extensions = span.extensions_mut();
        let Some(active) = extensions.remove::<ActiveSpan>() else {
            return;
        };
        let fields = extensions.remove::<Recorded>().unwrap_or_default();
        drop(extensions);
        active.emit(span.metadata(), fields);
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        if current_or_parent(|| span_scope(ctx.span(id))).is_none() {
            let mut keys = Keys(Vec::new());
            values.record(&mut keys);
            if let Some(fields) = span.extensions_mut().get_mut::<Recorded>() {
                for key in keys.0 {
                    fields.values.remove(key);
                }
            }
            return;
        }
        let mut delta = Recorded::default();
        Scope::suppress(|| values.record(&mut delta));
        let mut extensions = span.extensions_mut();
        if let Some(fields) = extensions.get_mut::<Recorded>() {
            fields.values.append(&mut delta.values);
        } else {
            extensions.insert(delta);
        }
    }

    fn on_event(&self, event: &tracing_core::Event<'_>, ctx: layer::Context<'_, S>) {
        let Some(scope) = current_or_parent(|| span_scope(ctx.event_span(event))) else {
            return;
        };
        let normalized = event.normalized_metadata();
        let meta = normalized.as_ref().unwrap_or_else(|| event.metadata());
        let Some(pending) = scope.prepare(event_name(meta)) else {
            return;
        };
        let mut fields = Recorded::default();
        Scope::suppress(|| event.record(&mut fields));
        if normalized.is_some() {
            fields.values.retain(|key, _| !key.starts_with("log."));
        }
        if let Some(scope) = ctx.event_scope(event) {
            for span in scope {
                let extensions = span.extensions();
                let Some(parent) = extensions.get::<Recorded>() else {
                    continue;
                };
                for (&key, value) in &parent.values {
                    if !matches!(key, "message" | "level") {
                        fields.values.entry(key).or_insert_with(|| value.clone());
                    }
                }
            }
        }
        let mut body = Vec::with_capacity(fields.values.len() + 1);
        let formatted_message = fields.message_field.and_then(|message| {
            let original = fields.values.insert("message", message)?;
            original.as_str().map(Into::into)
        });
        for (&key, value) in &fields.values {
            body.push((key, Value::from(value)));
        }
        let level = match *meta.level() {
            Level::ERROR => "error",
            Level::WARN => "warn",
            Level::INFO => "info",
            Level::DEBUG => "debug",
            Level::TRACE => "trace",
        };
        let explicit_level = fields.values.contains_key("level");
        if !explicit_level {
            body.push(("level", Value::Str(level)));
        }
        monotelemetry_core::__private::emit_record(
            pending,
            Origin::Log {
                level: meta.level().as_str(),
                explicit_level,
                formatted_message,
                error_key: fields
                    .error
                    .filter(|key| fields.values.contains_key(key))
                    .map(Into::into),
            },
            meta.target(),
            meta.module_path(),
            meta.file(),
            meta.line(),
            Fields(&body),
        );
    }
}

fn event_name(meta: &Metadata<'_>) -> &'static str {
    let name = meta.name();
    if name.is_empty()
        || is_generated_event_name(name, meta)
        || meta.callsite() == meta.as_log().as_trace().callsite()
    {
        return "log";
    }
    name
}

fn is_generated_event_name(name: &str, meta: &Metadata<'_>) -> bool {
    let Some(rest) = name.strip_prefix("event ") else {
        return false;
    };
    let (Some(file), Some(line)) = (meta.file(), meta.line()) else {
        return false;
    };
    let Some(line_str) = rest.strip_prefix(file).and_then(|s| s.strip_prefix(':')) else {
        return false;
    };
    !line_str.is_empty() && line_str.parse::<u32>().ok() == Some(line)
}
