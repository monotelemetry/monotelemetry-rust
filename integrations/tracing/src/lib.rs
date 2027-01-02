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
use std::collections::btree_map::Entry;
use std::fmt;
use std::time::Instant;

use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry::event::Body;
use monotelemetry::event::Source;
use monotelemetry::event::Text;
use monotelemetry::event::Value;
use monotelemetry::event::capture;
use monotelemetry::scope::Binding;
use monotelemetry::suppress;
use monotelemetry_core::dispatch::prepare;
use tracing_core::Dispatch;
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

/// Creates a layer to add to an existing subscriber. Its filter applies only to this layer.
///
/// ```rust
/// use tracing_subscriber::layer::SubscriberExt;
///
/// let subscriber = tracing_subscriber::registry().with(monotelemetry_tracing::layer());
/// tracing::subscriber::with_default(subscriber, || tracing::info!("upload accepted"));
/// ```
pub fn layer<S>() -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a> + 'static,
{
    TranslationLayer::new(None).filtered()
}

/// Routes tracing events and span summaries to a fixed emitter, preserving the
/// IDs active at each event or span close.
///
/// ```rust
/// use tracing_subscriber::layer::SubscriberExt;
///
/// let logs = monotelemetry::Emitter::builder()
///     .sink(monotelemetry::sink::TerminalSink::new())
///     .build();
/// let subscriber = tracing_subscriber::registry().with(monotelemetry_tracing::layer_for(logs));
/// ```
pub fn layer_for<S>(emitter: Emitter) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a> + 'static,
{
    TranslationLayer::new(Some(emitter)).filtered()
}

/// Adds context fields to the completion event from the closing span.
/// With `None`, the emitter is selected from the scope active at close.
/// The callback runs after the emitter accepts the name `"span"` and before
/// event filters inspect the completed record. It leaves the active scope unchanged.
///
/// Register only one capture layer. The OpenTelemetry integration's
/// `tracing_layer` and `tracing_layer_for` already capture events and span summaries.
///
/// ```rust
/// use tracing_subscriber::layer::SubscriberExt;
///
/// struct JobId(String);
/// let capture = monotelemetry_tracing::layer_with_close_hook(None, |span, context| {
///     if let Some(id) = span.extensions().get::<JobId>() {
///         context.insert("job_id", id.0.clone());
///     }
/// });
/// let subscriber = tracing_subscriber::registry().with(capture);
/// ```
pub fn layer_with_close_hook<S>(
    emitter: Option<Emitter>,
    enrich: impl Fn(&SpanRef<'_, S>, &mut Context) + Send + Sync + 'static,
) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a> + 'static,
{
    TranslationLayer {
        emitter: emitter.map(Binding::from),
        enrich: Some(Box::new(enrich)),
    }
    .filtered()
}

/// Installs the translator on a global registry. Returns an error if a
/// global subscriber already exists.
///
/// ```rust
/// monotelemetry::init("uploads", monotelemetry::sink::TerminalSink::new()).unwrap();
/// monotelemetry_tracing::install().unwrap();
/// tracing::info!(size_bytes = 4096, "upload accepted");
/// ```
pub fn install() -> Result<(), SetGlobalDefaultError> {
    let subscriber = tracing_subscriber::registry()
        .with(TranslationLayer::new(None))
        .with(dynamic_filter_fn(|meta, _| enabled(meta, None)));
    tracing_core::dispatcher::set_global_default(Dispatch::new(subscriber))
}

fn enabled(meta: &Metadata<'_>, emitter: Option<&Binding>) -> bool {
    if meta.is_span() {
        return true;
    }
    let _emitter = emitter.cloned().map(Scope::bind);
    prepare(event_name(meta)).is_some()
}

#[derive(Clone, Default)]
struct Recorded {
    values: BTreeMap<&'static str, Value>,
}

impl Recorded {
    fn summary(mut self, meta: &Metadata<'_>, started: Instant) -> Body {
        let duration = started.elapsed();
        let kind = self.take_tag(
            "otel.kind",
            &["internal", "client", "server", "producer", "consumer"],
        );
        let status = self.take_tag("otel.status_code", &["unset", "ok", "error"]);
        let name = self
            .take_text("otel.name")
            .unwrap_or_else(|| Value::String(Text::from_static(meta.name())));
        let mut body = Body::from_iter([
            ("span_name", name),
            (
                "kind",
                Value::String(Text::from_static(kind.unwrap_or("internal"))),
            ),
            ("duration_s", duration.as_secs_f64().into()),
            (
                "status",
                Value::String(Text::from_static(status.unwrap_or("unset"))),
            ),
        ]);
        if let Some(message) = self.take_text("otel.status_message") {
            body.insert("status_message", message);
        }
        body.insert("attributes", self.values.into_iter().collect());
        body
    }

    fn take_text(&mut self, key: &'static str) -> Option<Value> {
        match self.values.entry(key) {
            Entry::Occupied(entry) if entry.get().as_str().is_some() => Some(entry.remove()),
            _ => None,
        }
    }

    fn take_tag(&mut self, key: &str, values: &[&'static str]) -> Option<&'static str> {
        let text = self.values.get(key)?.as_str()?;
        let value = values
            .iter()
            .copied()
            .find(|value| value.eq_ignore_ascii_case(text))?;
        self.values.remove(key);
        Some(value)
    }

    fn insert(&mut self, field: &Field, value: Value) {
        self.values.insert(field.name(), value);
    }
}

impl Visit for Recorded {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.insert(field, value.into());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.insert(field, value.into());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.insert(field, value.into());
    }

    fn record_i128(&mut self, field: &Field, value: i128) {
        self.insert(field, capture(&value));
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        self.insert(field, capture(&value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field, value.into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, value.into());
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.insert(field, value.to_string().into());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.insert(field, format!("{value:?}").into());
    }
}

fn set_source(source: &mut Source, meta: &Metadata<'_>) {
    if !source.contains_key("component") {
        let target = meta.target();
        let component = if target.is_empty() {
            meta.module_path().unwrap_or_default()
        } else {
            target
        };
        if !component.is_empty() {
            source.insert("component", component.into());
        }
    }
    if !source.contains_key("code_location") {
        let file = meta.file().unwrap_or_default();
        if let Some(line) = meta.line() {
            source.insert("code_location", format!("{file}:{line}").into());
        } else if !file.is_empty() {
            source.insert("code_location", file.into());
        }
    }
}

struct ActiveSpan {
    layers: usize,
    started: Instant,
    fields: Recorded,
}

type Enrich<S> = dyn Fn(&SpanRef<'_, S>, &mut Context) + Send + Sync;

struct TranslationLayer<S: for<'a> LookupSpan<'a>> {
    emitter: Option<Binding>,
    enrich: Option<Box<Enrich<S>>>,
}

impl<S> TranslationLayer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a> + 'static,
{
    fn new(emitter: Option<Emitter>) -> Self {
        Self {
            emitter: emitter.map(Binding::from),
            enrich: None,
        }
    }

    fn filtered(self) -> impl Layer<S> {
        let emitter = self.emitter.clone();
        self.with_filter(dynamic_filter_fn(move |meta, _| {
            enabled(meta, emitter.as_ref())
        }))
    }
}

impl<S> Layer<S> for TranslationLayer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        if let Some(active) = span.extensions_mut().get_mut::<ActiveSpan>() {
            active.layers += 1;
            return;
        }
        let mut active = ActiveSpan {
            layers: 1,
            started: Instant::now(),
            fields: Recorded::default(),
        };
        suppress(|| attrs.record(&mut active.fields));
        span.extensions_mut().insert(active);
    }

    fn on_close(&self, id: span::Id, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(&id) else {
            return;
        };
        let (fields, started) = {
            let mut extensions = span.extensions_mut();
            let Some(active) = extensions.get_mut::<ActiveSpan>() else {
                return;
            };
            active.layers -= 1;
            let fields = if active.layers == 0 {
                std::mem::take(&mut active.fields)
            } else {
                active.fields.clone()
            };
            (fields, active.started)
        };
        let _emitter = self.emitter.clone().map(Scope::bind);
        let Some(pending) = prepare("span") else {
            return;
        };
        let body = fields.summary(span.metadata(), started);
        pending.emit(|source, context| {
            set_source(source, span.metadata());
            if let Some(enrich) = &self.enrich {
                enrich(&span, context);
            }
            body
        });
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: layer::Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let mut delta = Recorded::default();
        suppress(|| values.record(&mut delta));
        if let Some(active) = span.extensions_mut().get_mut::<ActiveSpan>() {
            active.fields.values.append(&mut delta.values);
        }
    }

    fn on_event(&self, event: &tracing_core::Event<'_>, _: layer::Context<'_, S>) {
        let _emitter = self.emitter.clone().map(Scope::bind);
        let normalized = event.normalized_metadata();
        let meta = normalized.as_ref().unwrap_or_else(|| event.metadata());
        let Some(pending) = prepare(event_name(meta)) else {
            return;
        };
        let mut fields = Recorded::default();
        suppress(|| event.record(&mut fields));
        if normalized.is_some() {
            fields.values.retain(|key, _| !key.starts_with("log."));
        }
        fields
            .values
            .entry("level")
            .or_insert_with(|| meta.level().as_str().to_ascii_lowercase().into());
        pending.emit(|source, _| {
            set_source(source, meta);
            fields.values.into_iter().collect()
        });
    }
}

fn event_name(meta: &Metadata<'_>) -> &'static str {
    let name = meta.name();
    if name.is_empty()
        || is_generated_location(meta)
        || meta.callsite() == meta.as_log().as_trace().callsite()
    {
        return "log";
    }
    name
}

fn is_generated_location(meta: &Metadata<'_>) -> bool {
    let Some(file) = meta.file() else {
        return false;
    };
    let Some(line) = meta.line() else {
        return false;
    };
    meta.name()
        .strip_prefix("event ")
        .and_then(|name| name.strip_prefix(file))
        .and_then(|s| s.strip_prefix(':'))
        .is_some_and(|s| s.parse::<u32>() == Ok(line))
}
